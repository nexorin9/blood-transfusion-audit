"""配置层：凭据位与启动自检。

**凭据全部来自环境变量，源码里一个硬编码都不留。** 八个凭据位与它们该去哪个
系统取，写在 :data:`CREDENTIAL_SPECS` 一张表里；启动自检按这张表逐项核对，
缺哪几项就报哪几项，并说明**该找谁要**——信息科排障时最怕的是「连不上」，
最需要的是「缺什么、从哪拿」。

三档启动姿态（:data:`START_MODES`）：

===============  =========================================================
``full``        默认。九个外部对接位（FHIR / 只读视图 / EMR / 院内消息）全要
                齐，缺一即拒绝启动。
``degraded``    显式降级。只用床旁文件投递（③）这一条路，其余位缺失只告警。
                现场拿不到账号时能先把台跑起来，但要自己知道自己在降级。
``check``       只跑自检并打印报告，不启动任何服务。
===============  =========================================================
"""

from __future__ import annotations

import argparse
import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Mapping, Sequence

__all__ = [
    "CREDENTIAL_SPECS",
    "CheckItem",
    "CheckReport",
    "ConfigError",
    "CredentialSpec",
    "Settings",
    "START_MODES",
    "check_report_text",
    "enforce_ready",
    "load_settings",
    "main",
    "runtime_checks",
    "self_check",
]

#: 启动姿态
START_MODES: tuple[str, ...] = ("full", "degraded", "check")


@dataclass(frozen=True)
class CredentialSpec:
    """一个凭据位：环境变量名、中文说明、该去哪个系统取、是否必需。"""

    env_key: str
    label: str
    source_hint: str
    required: bool = True
    secret: bool = True

    def missing_line(self) -> str:
        return f"  - {self.env_key}（{self.label}）：未设置 → 请从{self.source_hint}取"

    def masked(self, value: str) -> str:
        """给日志看的掩码值：只留前后各 2 位。"""
        if not value:
            return "<空>"
        if not self.secret or len(value) <= 8:
            return "***"
        return f"{value[:2]}***{value[-2:]}"


#: 八个凭据位 + 一个哈希盐。凭据位与 spec.md「部署与集成」一节一致。
CREDENTIAL_SPECS: tuple[CredentialSpec, ...] = (
    CredentialSpec(
        env_key="FHIR_BASE_URL",
        label="院内 FHIR 服务器地址",
        source_hint="院内 FHIR 服务器（信息科接口岗）",
        secret=False,
    ),
    CredentialSpec(
        env_key="FHIR_CLIENT_TOKEN",
        label="FHIR 客户端令牌",
        source_hint="院内 FHIR 服务器（信息科接口岗）",
    ),
    CredentialSpec(
        env_key="BLOOD_DB_DSN",
        label="输血科台账库只读连接串",
        source_hint="输血科台账库（信息科数据库管理员）",
        secret=False,
    ),
    CredentialSpec(
        env_key="BLOOD_DB_USER",
        label="台账库只读账号",
        source_hint="输血科台账库（信息科数据库管理员）",
        secret=False,
    ),
    CredentialSpec(
        env_key="BLOOD_DB_PASSWORD",
        label="台账库只读账号口令",
        source_hint="输血科台账库（信息科数据库管理员）",
    ),
    CredentialSpec(
        env_key="EMR_BASE_URL",
        label="电子病历写回地址",
        source_hint="电子病历系统接口岗",
        secret=False,
    ),
    CredentialSpec(
        env_key="EMR_API_TOKEN",
        label="电子病历写回令牌",
        source_hint="电子病历系统接口岗",
    ),
    CredentialSpec(
        env_key="WECOM_WEBHOOK",
        label="院内消息群机器人地址",
        source_hint="院内消息群（信息科 / 行政）",
    ),
)

#: 哈希盐不是凭据，但同样只能来自环境变量（换盐会让历史 patient_ref 变化）
SALT_SPEC = CredentialSpec(
    env_key="BLOOD_REF_SALT",
    label="脱敏哈希盐",
    source_hint="信息科运维（固定后不得随意更换）",
    required=False,
    secret=False,
)


class ConfigError(RuntimeError):
    """配置不满足启动条件。"""

    code = "E_CONFIG"


#: 配置层的固定错误码（码 → 含义 + 处置建议）。全系统总表
#: （:mod:`blood_audit.audit.error_registry`）把各表汇总成一张。
CONFIG_ERROR_CODES: dict[str, dict[str, str]] = {
    "E_CONFIG": {
        "含义": "配置不满足启动条件（缺必填凭据，或状态库不可用）",
        "处置": "按启动自检逐项提示补齐环境变量后重启；缺哪项、从哪个系统取，"
        "自检里已经写明",
    },
}


@dataclass(frozen=True)
class Settings:
    """进程配置。凭据位一律来自环境变量。"""

    credentials: dict[str, str] = field(default_factory=dict)
    ref_salt: str = ""
    start_mode: str = "full"
    inbox_dir: Path = Path("data/inbox")
    stage_config_path: Path = Path("src/blood_audit/chain/stages.yaml")
    #: 值班表路径（院内排班另置一份时用 ``BLOOD_DUTY_TABLE`` 指过去）。
    #: ``None`` = 用随包分发的那份。责任方跟班次走：白班下班了，夜班的人自然接手。
    duty_table_path: Path | None = None
    #: 兜底路由配置路径（院内另置一份时用 ``BLOOD_FALLBACK_CONFIG`` 指过去）。
    #: ``None`` = 用随包分发的那份。没人可派时按哪条顺序找人、几跳之后升级。
    fallback_config_path: Path | None = None
    #: 三级升级链配置路径（院内另置一份时用 ``BLOOD_ESCALATION_CONFIG`` 指过去）。
    #: ``None`` = 用随包分发的那份。告警没人管时按哪几级往上找、各级几十分钟
    #: 没响应就升一级。
    escalation_config_path: Path | None = None
    ingest_primary: str = "fhir"
    ingest_fallback: str = "file"
    #: 受理台自己的落库连接串（袋链状态 + 事件链）。
    #: **不是** ``BLOOD_DB_DSN``——那个是输血科台账库的**只读**账号，本产品
    #: 要写自己的状态库，不能拿只读账号去写。
    audit_db_url: str = "sqlite:///data/blood_audit.db"
    #: 输血科**常规**在途袋次上限。超限的申请先拒收，不静默排队。
    #: 这是运营口径（输血科说能接多少），不是凭据，因此不进凭据位表。
    admission_capacity: int = 200
    #: 输血科**急救**在途额度。急救插队但有独立天花板。
    emergency_capacity: int = 60
    #: 准入口径版本。拒绝台账里要写清「当时按哪一版口径拒的」——上限会调，
    #: 只记「超限」不记「按哪一版」，事后没法解释。
    admission_policy_version: str = "admission-2026.12.03-1"
    #: 认领租约的缺省长度（秒）。**租约时长随环节时限取**，这个是环节时限
    #: 查不到时的兜底。
    lease_default_seconds: int = 900
    #: 认领租约的上下限（秒）。下限保证「来不及反应」，上限保证「几天没人管」。
    lease_min_seconds: int = 60
    lease_max_seconds: int = 3600
    #: 责任方续租（心跳）的建议周期（秒）。界面按它给「该续租了」的提示。
    lease_heartbeat_seconds: int = 60
    #: 常驻服务每隔多久巡检一次在途袋次，把**租约已到期**的认领收回来。
    lease_sweep_seconds: float = 30.0
    #: 常驻服务每隔多久巡检一次在途袋次，把**超了时**的环节判成漏环。
    #: 比租约巡检稀——漏环是给人看的告警，按分钟刷屏没人看。
    missed_sweep_seconds: float = 60.0
    #: 常驻服务每隔多久巡检一次升级单，把**超时未响应**的升到下一级。
    #: 比漏环巡检密——升级单的时间单位是分钟，巡检太稀就升得慢。
    escalation_sweep_seconds: float = 30.0
    #: 告警出站的**限频窗口**（秒）。同一袋次同一环节在窗口内只发一条群
    #: 消息——常驻巡检每分钟跑一次，不合并的话工作群会被同一个漏环刷屏。
    notify_window_seconds: int = 300
    #: 院内消息通道**连续失败多少次**置哨兵（并把告警转投备份通道）。
    notify_failure_threshold: int = 3
    #: 备份通道地址（院内消息群机器人 webhook）。**可选**：主通道连续失败
    #: 置哨兵后，告警转投这里；没配就明确记「没发出去」，不静默丢弃。
    notify_backup_webhook: str = ""
    #: 告警消息里的受理台链接基址。点进去直接落到那一袋。
    console_base_url: str = "http://127.0.0.1:8080/console/"
    #: 告警出站的结构化日志路径（JSON 行）。**不写日志等于失败不可见**。
    notify_log_path: Path = Path("logs/notify.log")
    #: 受理台自己的结构化日志路径（JSON 行）。与告警日志分开：一个是
    #: **进程级事件流**，一个是**出站告警台账**，混在一起两边都难查。
    log_path: Path = Path("logs/blood-audit.jsonl")
    #: 通道存活探针**连续失败多少次**置哨兵。默认 3 次：偶发一次失败是网络
    #: 抖动，不该惊动全院；连着三次还不通，才当故障处理。
    sentinel_threshold: int = 3
    #: 实时通道单个客户端的缓冲深度（帧）。塞满即进背压——宁可让客户端知道
    #: 「你读得慢」，也不要悄悄少给几条。
    sse_buffer_size: int = 256
    #: 单次补发的条数上界。超过就截断并发 resync 提示，客户端翻页补齐——
    #: 一次补发淹没连接，比慢一点更糟。
    sse_resend_limit: int = 200
    #: 写回待办队列的**退避基准间隔**（秒）。第一次重试等这么久。
    writeback_retry_base_seconds: int = 30
    #: 退避间隔的上限（秒）。封顶后不再无限增长——对端长时间故障时，
    #: 无上限的退避等于永不重试。
    writeback_retry_cap_seconds: int = 1800
    #: 自动重试**最多**几次。用尽即转人工处理队列，不再自动重试。
    writeback_max_retries: int = 5
    #: 退避抖动比例（0–1）。一批写回同时失败时，抖动避免它们挤在同一秒重发。
    writeback_retry_jitter_ratio: float = 0.2
    #: 常驻服务每隔多久巡检一次写回待办队列，把**到点该重发**的那几条发出去。
    writeback_retry_sweep_seconds: float = 60.0

    def get(self, env_key: str, default: str = "") -> str:
        return self.credentials.get(env_key, default)

    def masked_credentials(self) -> dict[str, str]:
        """给日志与运行摘要用的掩码视图。"""
        masked: dict[str, str] = {}
        for spec in CREDENTIAL_SPECS:
            masked[spec.env_key] = spec.masked(self.credentials.get(spec.env_key, ""))
        masked[SALT_SPEC.env_key] = "***" if self.ref_salt else "<空>"
        return masked


@dataclass(frozen=True)
class CheckItem:
    """一项运行期自检结论。

    属性
    ----
    name:
        这一项查的是什么（人读，如「受理台状态库」）。
    ok:
        查过了没有毛病。
    blocking:
        **这一项缺了要不要拒绝启动**。只有「受理台自己都落不了盘」这种
        阻断项才为真——取数通道探不通有降级路径（切床旁投递），不该把
        受理台一起拉黑：正因为取数不通，界面才必须活着告诉人「降级中」。
    detail:
        查到了什么（人读，可直接念出来）。
    source_hint:
        出问题该找谁 / 该改哪个配置。
    category:
        归类：``database`` / ``ingest`` / ``directory``。
    """

    name: str
    ok: bool
    blocking: bool = False
    detail: str = ""
    source_hint: str = ""
    category: str = ""

    def to_dict(self) -> dict[str, object]:
        return {
            "name": self.name,
            "ok": self.ok,
            "blocking": self.blocking,
            "detail": self.detail,
            "source_hint": self.source_hint,
            "category": self.category,
        }


@dataclass
class CheckReport:
    """启动自检结论。"""

    ok: bool
    mode: str
    missing: list[CredentialSpec] = field(default_factory=list)
    warnings: list[CredentialSpec] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)
    #: 运行期自检项（数据库连通性 / 取数形态可达性 / 目录可写性）。
    checks: list[CheckItem] = field(default_factory=list)

    def to_dict(self) -> dict[str, object]:
        return {
            "ok": self.ok,
            "mode": self.mode,
            "missing": [spec.env_key for spec in self.missing],
            "warnings": [spec.env_key for spec in self.warnings],
            "notes": list(self.notes),
            "checks": [item.to_dict() for item in self.checks],
        }


def load_settings(env: Mapping[str, str] | None = None) -> Settings:
    """从环境变量装配配置。**不读 .env 文件**——部署时由 systemd 的
    EnvironmentFile 或容器编排注入，进程只认环境变量，避免"配置从哪来"的歧义。"""
    source = os.environ if env is None else env

    def _get(key: str, default: str = "") -> str:
        value = source.get(key)
        return value.strip() if isinstance(value, str) else default

    credentials = {
        spec.env_key: _get(spec.env_key) for spec in CREDENTIAL_SPECS
    }
    mode = _get("BLOOD_START_MODE", "full") or "full"
    if mode not in START_MODES:
        mode = "full"

    # 值班表：空 = 用随包分发的那份；院内另置排班表时指过去（指错了直接报错，
    # 不静默退回默认表——排班错了，交出去的棒就交错了人）。
    raw_duty = _get("BLOOD_DUTY_TABLE", "")
    duty_table_path = Path(raw_duty) if raw_duty else None

    # 兜底路由配置：空 = 用随包分发的那份。指错了直接报错，不静默退回默认
    # 阶梯——兜底顺序错了，链就会派给不该派的人。
    raw_fallback = _get("BLOOD_FALLBACK_CONFIG", "")
    fallback_config_path = Path(raw_fallback) if raw_fallback else None

    # 三级升级链配置：空 = 用随包分发的那份。指错了直接报错，不静默退回默认
    # 级别——升级口径错了，等于告警发给了不该发的人。
    raw_escalation = _get("BLOOD_ESCALATION_CONFIG", "")
    escalation_config_path = Path(raw_escalation) if raw_escalation else None

    return Settings(
        credentials=credentials,
        ref_salt=_get(SALT_SPEC.env_key) or "",
        start_mode=mode,
        inbox_dir=Path(_get("BLOOD_INBOX_DIR", "data/inbox") or "data/inbox"),
        stage_config_path=Path(
            _get("BLOOD_STAGE_CONFIG", "src/blood_audit/chain/stages.yaml")
            or "src/blood_audit/chain/stages.yaml"
        ),
        duty_table_path=duty_table_path,
        fallback_config_path=fallback_config_path,
        escalation_config_path=escalation_config_path,
        ingest_primary=_get("BLOOD_INGEST_MODE", "fhir") or "fhir",
        ingest_fallback=_get("BLOOD_INGEST_FALLBACK", "file") or "file",
        audit_db_url=_get("BLOOD_AUDIT_DB_URL", "sqlite:///data/blood_audit.db")
        or "sqlite:///data/blood_audit.db",
        admission_capacity=int(_get("BLOOD_ADMISSION_CAPACITY", "") or 200),
        emergency_capacity=int(_get("BLOOD_EMERGENCY_CAPACITY", "") or 60),
        admission_policy_version=_get(
            "BLOOD_ADMISSION_POLICY_VERSION", "admission-2026.12.03-1"
        )
        or "admission-2026.12.03-1",
        lease_default_seconds=int(_get("BLOOD_LEASE_DEFAULT_SECONDS", "") or 900),
        lease_min_seconds=int(_get("BLOOD_LEASE_MIN_SECONDS", "") or 60),
        lease_max_seconds=int(_get("BLOOD_LEASE_MAX_SECONDS", "") or 3600),
        lease_heartbeat_seconds=int(_get("BLOOD_LEASE_HEARTBEAT_SECONDS", "") or 60),
        lease_sweep_seconds=float(_get("BLOOD_LEASE_SWEEP_SECONDS", "") or 30.0),
        missed_sweep_seconds=float(_get("BLOOD_MISSED_SWEEP_SECONDS", "") or 60.0),
        escalation_sweep_seconds=float(
            _get("BLOOD_ESCALATION_SWEEP_SECONDS", "") or 30.0
        ),
        # 告警出站：限频窗口、连续失败阈值、备份通道、受理台链接基址与日志路径。
        # **凭据一律从环境变量读**——备份通道的地址本身带密钥，源码里不留。
        notify_window_seconds=int(_get("BLOOD_NOTIFY_RATE_LIMIT_SECONDS", "") or 300),
        notify_failure_threshold=int(
            _get("BLOOD_NOTIFY_FAILURE_THRESHOLD", "") or 3
        ),
        notify_backup_webhook=_get("BLOOD_NOTIFY_BACKUP_WEBHOOK", ""),
        console_base_url=(
            _get("BLOOD_CONSOLE_BASE_URL", "") or "http://127.0.0.1:8080/console/"
        ),
        notify_log_path=Path(_get("BLOOD_NOTIFY_LOG", "") or "logs/notify.log"),
        log_path=Path(_get("BLOOD_LOG_PATH", "") or "logs/blood-audit.jsonl"),
        sentinel_threshold=int(_get("BLOOD_SENTINEL_THRESHOLD", "") or 3),
        sse_buffer_size=int(_get("BLOOD_SSE_BUFFER_SIZE", "") or 256),
        sse_resend_limit=int(_get("BLOOD_SSE_RESEND_LIMIT", "") or 200),
        # 写回待办队列：退避基准、上限、最大重试次数、抖动与巡检周期。
        writeback_retry_base_seconds=int(
            _get("BLOOD_WRITEBACK_RETRY_BASE_SECONDS", "") or 30
        ),
        writeback_retry_cap_seconds=int(
            _get("BLOOD_WRITEBACK_RETRY_CAP_SECONDS", "") or 1800
        ),
        writeback_max_retries=int(_get("BLOOD_WRITEBACK_MAX_RETRIES", "") or 5),
        writeback_retry_jitter_ratio=float(
            _get("BLOOD_WRITEBACK_RETRY_JITTER_RATIO", "") or 0.2
        ),
        writeback_retry_sweep_seconds=float(
            _get("BLOOD_WRITEBACK_RETRY_SWEEP_SECONDS", "") or 60.0
        ),
    )


def _nearest_existing_dir(path: Path) -> Path | None:
    """往上找第一个已存在的祖先目录（找不到返回 ``None``）。"""
    probe = path
    while True:
        if probe.exists():
            return probe
        if probe.parent == probe:
            return None
        probe = probe.parent


def _sqlite_target(url: str) -> Path | None:
    """从 sqlite 连接串里取出文件路径（内存库返回 ``None``）。"""
    marker = "sqlite:///"
    if not url.startswith(marker):
        return None
    raw = url[len(marker) :].split("?", 1)[0]
    if not raw or raw == ":memory:":
        return None
    return Path(raw)


def _check_database(settings: Settings) -> CheckItem:
    """受理台状态库能不能落盘（**唯一会因运行期问题阻断启动的一项**）。

    受理台自己都写不进库，链状态、事件链、租约、待办队列全都没有——
    这种状态起了服务也是白起，不如当场退出并说清该找谁。
    """
    url = settings.audit_db_url
    target = _sqlite_target(url)
    if target is not None:
        parent = target.parent if str(target.parent) else Path(".")
        if parent.exists() and not parent.is_dir():
            return CheckItem(
                name="受理台状态库",
                ok=False,
                blocking=True,
                detail=f"状态库路径上有一个同名文件，不是目录：{parent}",
                source_hint="删掉该同名文件或把 BLOOD_AUDIT_DB_URL 指到真正的目录上",
                category="database",
            )
        probe = _nearest_existing_dir(parent)
        if probe is None:
            return CheckItem(
                name="受理台状态库",
                ok=False,
                blocking=True,
                detail=f"状态库目录所在路径找不到可写位置：{parent}",
                source_hint="请信息科开通状态库目录的写权限，或改 BLOOD_AUDIT_DB_URL 指向可写位置",
                category="database",
            )
        if not os.access(probe, os.W_OK):
            return CheckItem(
                name="受理台状态库",
                ok=False,
                blocking=True,
                detail=f"状态库目录不可写：{probe}",
                source_hint="请信息科开通状态库目录的写权限（受理台要写链状态与事件链）",
                category="database",
            )
        created = "" if parent.exists() else "（目录尚未建立，启动时会自动创建）"
        return CheckItem(
            name="受理台状态库",
            ok=True,
            blocking=False,
            detail=f"状态库可写：{target}{created}",
            category="database",
        )

    # 非 sqlite：真连一下。连不上才是阻断项——不能靠猜。
    try:
        import sqlalchemy
    except ImportError:  # pragma: no cover - sqlalchemy 是运行依赖
        return CheckItem(
            name="受理台状态库",
            ok=False,
            blocking=False,
            detail="未安装数据库驱动，自检阶段无法验证连通性",
            source_hint="请在状态库所在服务器补装驱动后再启动",
            category="database",
        )
    try:
        engine = sqlalchemy.create_engine(url, connect_args={"connect_timeout": 3})
    except Exception:
        engine = sqlalchemy.create_engine(url)
    try:
        with engine.connect() as conn:
            conn.exec_driver_sql("SELECT 1")
    except Exception as exc:
        return CheckItem(
            name="受理台状态库",
            ok=False,
            blocking=True,
            detail=f"状态库连不上：{exc}",
            source_hint="请信息科数据库管理员确认 BLOOD_AUDIT_DB_URL 指向的库已建好且本机可连",
            category="database",
        )
    finally:
        try:
            engine.dispose()
        except Exception:  # pragma: no cover - 释放失败不影响结论
            pass
    return CheckItem(
        name="受理台状态库",
        ok=True,
        blocking=False,
        detail="状态库连通正常",
        category="database",
    )


def _check_ingest(settings: Settings) -> CheckItem:
    """三条取数形态此刻哪条能用（**不阻断启动**）。

    探不通有降级路径：切床旁文件投递。正因为取数不通，界面才必须活着
    告诉人「降级中」——把它一起拉黑，受理台就再也没机会说这句话了。
    """
    from .ingest.health import ChannelHealth

    health = ChannelHealth(
        primary=settings.ingest_primary, fallback=settings.ingest_fallback
    )
    try:
        snapshot = health.probe(settings)
    except Exception as exc:  # pragma: no cover - 探活自身出错不拖垮自检
        return CheckItem(
            name="取数形态可达性",
            ok=False,
            blocking=False,
            detail=f"探活本身出错：{exc}",
            source_hint="请信息科接口岗按 debug 级别日志核对配置",
            category="ingest",
        )
    active = snapshot.get("active")
    problems = health.degraded_channels()
    if active:
        detail = f"当前通道：{active}"
        notes = [str(item.get("note", "")) for item in problems if item.get("note")]
        if notes:
            detail += f"；其余通道有问题：{'；'.join(notes)}"
        return CheckItem(
            name="取数形态可达性",
            ok=True,
            blocking=False,
            detail=detail,
            category="ingest",
        )
    return CheckItem(
        name="取数形态可达性",
        ok=False,
        blocking=False,
        detail="三条取数通道此刻都探不通（受理台会标「降级中」）",
        source_hint="请信息科接口岗逐条核对：正式接口地址与令牌、只读视图连接串、床旁投递目录权限",
        category="ingest",
    )


def _check_directory(path: Path, name: str, hint: str) -> CheckItem:
    """目录能不能写（**不阻断启动**）。"""
    probe = _nearest_existing_dir(path)
    if probe is None:
        return CheckItem(
            name=name,
            ok=False,
            blocking=False,
            detail=f"找不到可用的上级目录：{path}",
            source_hint=hint,
            category="directory",
        )
    if not os.access(probe, os.W_OK):
        return CheckItem(
            name=name,
            ok=False,
            blocking=False,
            detail=f"目录不可写：{probe}",
            source_hint=hint,
            category="directory",
        )
    created = "" if path.exists() else "（尚未建立，启动时会自动创建）"
    return CheckItem(
        name=name,
        ok=True,
        blocking=False,
        detail=f"可写：{probe}{created}",
        category="directory",
    )


def runtime_checks(settings: Settings) -> list[CheckItem]:
    """运行期自检：数据库连通性 · 取数形态可达性 · 目录可写性。

    与凭据位自检分开：凭据位是「填没填」，这里是「填了之后到底通不通」。
    """
    return [
        _check_database(settings),
        _check_ingest(settings),
        _check_directory(
            Path(settings.inbox_dir),
            "床旁投递目录",
            "请信息科开通投递目录的写权限（床旁回传全靠它）",
        ),
        _check_directory(
            Path(settings.log_path).parent,
            "日志目录",
            "请信息科开通日志目录的写权限（不写日志等于失败不可见）",
        ),
    ]


def self_check(settings: Settings, *, runtime: bool = True) -> CheckReport:
    """逐项核对凭据位，缺哪几项就报哪几项，并说明该从哪个系统取。

    ``full`` 模式下九个对接位全为必需；``degraded`` 模式下只有床旁投递这条路
    需要外部凭据（它不需要），其余位缺失记为告警而不是拒绝启动。

    ``runtime=True``（默认）时**追加**运行期自检：状态库连通性、取数形态
    可达性、目录可写性。凭据齐了但状态库写不进去，照样拒绝启动——
    起了也落不了链。
    """
    missing: list[CredentialSpec] = []
    warnings: list[CredentialSpec] = []
    notes: list[str] = []

    mode = settings.start_mode
    if mode == "degraded":
        notes.append(
            "启动姿态=degraded：只用床旁文件投递（③）这一条路，"
            "其余外部对接位缺失只告警，受理台会标「降级中」。"
        )

    for spec in CREDENTIAL_SPECS:
        if settings.get(spec.env_key):
            continue
        if mode == "degraded":
            warnings.append(spec)
        else:
            missing.append(spec)

    if not settings.ref_salt:
        warnings.append(SALT_SPEC)
        notes.append(
            "BLOOD_REF_SALT 未设置：patient_ref 会退回内置默认盐，"
            "重启不丢但换机后哈希会变，生产请固定一个盐。"
        )

    checks: list[CheckItem] = []
    if runtime:
        checks = runtime_checks(settings)
        blocked = [item for item in checks if item.blocking and not item.ok]
        for item in blocked:
            notes.append(
                f"运行期自检不通过：{item.name}——{item.detail}；{item.source_hint}"
            )

    return CheckReport(
        ok=not missing and not [item for item in checks if item.blocking and not item.ok],
        mode=mode,
        missing=missing,
        warnings=warnings,
        notes=notes,
        checks=checks,
    )


def check_report_text(report: CheckReport) -> str:
    """把自检结论渲染成一段能直接贴进工作群的话。"""
    lines: list[str] = []
    if report.ok:
        lines.append(f"配置自检通过（姿态={report.mode}）。")
    else:
        lines.append(
            f"配置自检不通过：缺 {len(report.missing)} 项必填凭据，拒绝启动。"
        )
        lines.extend(spec.missing_line() for spec in report.missing)
    if report.warnings:
        lines.append(f"告警 {len(report.warnings)} 项：")
        lines.extend(
            f"  - {spec.env_key}（{spec.label}）：未设置 → {spec.source_hint}"
            for spec in report.warnings
        )
    if report.checks:
        lines.append("运行期自检：")
        for item in report.checks:
            mark = "通过" if item.ok else ("阻断" if item.blocking else "提示")
            lines.append(f"  [{mark}] {item.name}：{item.detail}")
            if not item.ok and item.source_hint:
                lines.append(f"        → {item.source_hint}")
    lines.extend(report.notes)
    lines.append("键位清单见 .env.example（与 src/blood_audit/.env.example 同内容）。")
    return "\n".join(lines)


def enforce_ready(settings: Settings) -> CheckReport:
    """启动闸门：配置不齐就地报错退出，并列清缺哪几项、该从哪取。"""
    report = self_check(settings)
    if not report.ok:
        raise ConfigError(check_report_text(report))
    return report


def _main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m blood_audit.config",
        description="临床用血审核闭环系统 · 配置自检",
    )
    parser.add_argument(
        "--mode",
        choices=START_MODES,
        default=None,
        help="start 姿态：full（默认，九个对接位全要）/ degraded（只用床旁投递）/ check（只看自检）",
    )
    args = parser.parse_args(list(argv) if argv is not None else None)

    settings = load_settings()
    if args.mode:
        settings = Settings(
            credentials=settings.credentials,
            ref_salt=settings.ref_salt,
            start_mode=args.mode,
            inbox_dir=settings.inbox_dir,
            stage_config_path=settings.stage_config_path,
            duty_table_path=settings.duty_table_path,
            fallback_config_path=settings.fallback_config_path,
            ingest_primary=settings.ingest_primary,
            ingest_fallback=settings.ingest_fallback,
            audit_db_url=settings.audit_db_url,
            admission_capacity=settings.admission_capacity,
            emergency_capacity=settings.emergency_capacity,
            admission_policy_version=settings.admission_policy_version,
            notify_window_seconds=settings.notify_window_seconds,
            notify_failure_threshold=settings.notify_failure_threshold,
            notify_backup_webhook=settings.notify_backup_webhook,
            console_base_url=settings.console_base_url,
            notify_log_path=settings.notify_log_path,
        )

    report = self_check(settings)
    print(check_report_text(report))
    return 0 if report.ok else 2


def main(argv: Sequence[str] | None = None) -> int:
    return _main(argv)


if __name__ == "__main__":
    raise SystemExit(main())
