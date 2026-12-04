"""失败路径清单：把散在各处的失败语义收成**一张可核对的表**。

前面几十条任务把失败路径一条条实现了出来——受理三种取数形态各有各的失败
方式（正式接口回 401 / 只读视图改了列名 / 投递表认不出表头），出站四条通道
也各有各的失败方式（EMR 写回、院内消息告警、待办重试队列、写回对账）。
每条都有**固定错误码**，但这些码登记在七八张分散的表里：改一处处置文案，
没人说得清还有哪几处没跟着改；某个码悄悄改掉，历史失败记录就对不上账。

这一层做三件事：

1. **收口**：把各模块登记的失败码汇成一张清单，每条补上**触发条件**——
   什么情况下会走到这条失败路径（错误码表里已有「含义」与「处置动作」，
   这里补的是第三块：现场到底遇上了什么）；
2. **对齐**：清单与错误码注册表**双向核对**——清单里的码必须在册，册上的码
   必须进清单。语义变了而清单没跟上，:func:`check_manifest_alignment`
   立刻报出漂移，回归套件因此会红；
3. **可读**：:func:`render_manifest_markdown` 渲染成一张人读的表
   （``reports/failure-modes.md``），供现场对着处置动作一步步做。

**这一层不产生任何新的错误码**：码只在它原本的模块里登记，这里只引用。
「登记」归第 47 条的集中注册表管，本模块跟着它走。
"""

from __future__ import annotations

import importlib
from dataclasses import dataclass
from typing import Any, Mapping

__all__ = [
    "FAILURE_PATHS",
    "REGISTRY_SOURCES",
    "SURFACE_LABELS",
    "FailurePath",
    "check_manifest_alignment",
    "failure_manifest_rows",
    "registry_tables",
    "render_manifest_markdown",
]


#: 清单条目：一条失败路径。
@dataclass(frozen=True)
class FailurePath:
    """一条失败路径的登记项。

    属性
    ----
    code:
        固定错误码（**只在原模块登记**，这里引用）。
    surface:
        这条失败出现在哪条通道/取数形态上（见 :data:`SURFACE_LABELS`）。
    registry:
        该码登记在哪张错误码表里（见 :data:`REGISTRY_SOURCES`）。
    trigger:
        **触发条件**：什么情况下会走到这条失败路径。现场拿这张表对号入座，
        看完就知道「我这是哪一种」。
    """

    code: str
    surface: str
    registry: str
    trigger: str


#: 通道/取数形态 → 人读的名字。清单按这个分组渲染。
SURFACE_LABELS: dict[str, str] = {
    "ingest": "受理层通用与形态切换",
    "fhir": "① 正式接口 FHIR",
    "sql": "② 只读视图 SQL",
    "file": "③ 床旁文件投递",
    "field": "字段级必填校验",
    "service": "受理台服务层",
    "outbound": "出站通用层（EMR / 院内消息）",
    "writeback": "EMR 写回报文层",
    "pending": "写回待办队列",
    "reconcile": "写回对账通道",
    "notify": "院内消息告警通道",
}

#: 错误码注册表：登记名 → （模块路径，表名）。
#:
#: **清单只引用、不复制**：码的含义与处置动作仍在原表里，改文案改原表，
#: 清单这边跟着对齐（漂移会被回归套件抓出来）。
REGISTRY_SOURCES: dict[str, tuple[str, str]] = {
    "ingest_registry": ("blood_audit.errors", "INGEST_ERROR_CODES"),
    "service_registry": ("blood_audit.errors", "SERVICE_ERROR_CODES"),
    "outbound_registry": ("blood_audit.outbound", "OUTBOUND_ERROR_CODES"),
    "writeback_registry": ("blood_audit.writeback.emr", "WRITEBACK_ERROR_CODES"),
    "pending_registry": ("blood_audit.writeback.queue", "PENDING_ERROR_CODES"),
    "reconcile_registry": ("blood_audit.writeback.reconcile", "RECONCILE_ERROR_CODES"),
    "notify_registry": ("blood_audit.sentinel.notify", "NOTIFY_ERROR_CODES"),
}


def _p(code: str, surface: str, registry: str, trigger: str) -> FailurePath:
    return FailurePath(code=code, surface=surface, registry=registry, trigger=trigger)


#: 全部失败路径清单。**顺序按通道分组**，便于现场从上往下查。
FAILURE_PATHS: tuple[FailurePath, ...] = (
    # —— 受理层通用 ——
    _p(
        "E_INGEST",
        "ingest",
        "ingest_registry",
        "受理层抛出的错误还没归入具体类别（兜底码，不该常态化出现）",
    ),
    _p(
        "E_DECODE",
        "ingest",
        "ingest_registry",
        "文件字节流按 UTF-8 与 GB18030 都解不出来，或工作簿结构认不出",
    ),
    # —— ① 正式接口 FHIR ——
    _p(
        "E_FHIR_UNAUTHORIZED",
        "fhir",
        "ingest_registry",
        "FHIR 服务器回 401：令牌缺失、过期或尚未生效",
    ),
    _p(
        "E_FHIR_FORBIDDEN",
        "fhir",
        "ingest_registry",
        "FHIR 服务器回 403：令牌有效，但没有该资源类型的读权限",
    ),
    _p(
        "E_FHIR_NOT_FOUND",
        "fhir",
        "ingest_registry",
        "FHIR 服务器回 404：资源不存在，或已被撤回",
    ),
    _p(
        "E_FHIR_CONFLICT",
        "fhir",
        "ingest_registry",
        "FHIR 服务器回 409：该袋次已被占用（同一袋二次发血）",
    ),
    _p(
        "E_FHIR_TIMEOUT",
        "fhir",
        "ingest_registry",
        "拉 FHIR 超过配置的超时时限（连接或读取都没回来）",
    ),
    _p(
        "E_FHIR_UNREACHABLE",
        "fhir",
        "ingest_registry",
        "FHIR 服务器连不上：地址不通、服务没起或网络策略拦了",
    ),
    _p(
        "E_FHIR_SERVER_ERROR",
        "fhir",
        "ingest_registry",
        "FHIR 服务器回 5xx（服务端故障）",
    ),
    _p(
        "E_FHIR_REJECTED",
        "fhir",
        "ingest_registry",
        "FHIR 返回的资源被对端拒绝（返回体不是本轮能受理的资源）",
    ),
    _p(
        "E_FHIR_MALFORMED",
        "fhir",
        "ingest_registry",
        "FHIR 回的正文不是合法 JSON，或不是 Bundle（常见于网关错误页）",
    ),
    _p(
        "E_FHIR_PROPERTY_MISSING",
        "fhir",
        "ingest_registry",
        "血袋资源里没有 ABO / RhD 属性（缺属性的袋次不得进相容性比对）",
    ),
    _p(
        "E_ISBT_UNRECOGNIZED",
        "fhir",
        "ingest_registry",
        "血袋产品编码不是可识别的 ISBT 128 形态（本轮只提示，不判定）",
    ),
    _p(
        "E_FHIR_UNBAGGED",
        "fhir",
        "ingest_registry",
        "FHIR 资源里找不到 bag-no 扩展，归不到具体袋次（挂起等人裁定）",
    ),
    # —— ② 只读视图 SQL ——
    _p(
        "E_SQL_UNREACHABLE",
        "sql",
        "ingest_registry",
        "只读视图库连不上：地址、网络或库本身不存在",
    ),
    _p(
        "E_SQL_PERMISSION_DENIED",
        "sql",
        "ingest_registry",
        "只读账号被拒：认证失败或未授权该视图",
    ),
    _p(
        "E_SQL_COLUMN_UNKNOWN",
        "sql",
        "ingest_registry",
        "视图列名与列名映射配置对不上（视图改了名或缺了必填列）",
    ),
    _p(
        "E_SQL_COLUMN_TYPE_CHANGED",
        "sql",
        "ingest_registry",
        "视图列的类型与列名映射配置声明的不一致",
    ),
    _p(
        "E_SQL_SCHEMA_DRIFT",
        "sql",
        "ingest_registry",
        "探列结果与列名映射配置整体漂移：新增列、缺失列、类型变化并存",
    ),
    _p(
        "E_SQL_VIEW_MISSING",
        "sql",
        "ingest_registry",
        "列名映射配置里那个视图在库里根本不存在",
    ),
    _p(
        "E_SQL_ENCODING",
        "sql",
        "ingest_registry",
        "视图返回的数据不是 UTF-8（字符集没统一）",
    ),
    _p(
        "E_SQL_NOT_READONLY",
        "sql",
        "ingest_registry",
        "取数通道尝试执行 SELECT 以外的语句（写语句在执行前就被挡下）",
    ),
    # —— ③ 床旁文件投递 ——
    _p(
        "E_FILE_COLUMN_MISSING",
        "file",
        "ingest_registry",
        "投递表缺少必需列（至少要有「袋号」栏）",
    ),
    _p(
        "E_FILE_HEADER_AMBIGUOUS",
        "file",
        "ingest_registry",
        "表里有两行以上都像字段行，认不准该取哪一行",
    ),
    _p(
        "E_FILE_UNSUPPORTED_FORMAT",
        "file",
        "ingest_registry",
        "投递文件不是 xlsx / csv（扩展名不认识）",
    ),
    _p(
        "E_FILE_INBOX_UNAVAILABLE",
        "file",
        "ingest_registry",
        "床旁投递目录不存在或不可写",
    ),
    _p(
        "E_INBOX_BATCH_CONFLICT",
        "file",
        "ingest_registry",
        "同一批次号带来的表内容与上次收的不一样（两份表都留挂起等人核对）",
    ),
    _p(
        "E_INBOX_FILE_UNSTABLE",
        "file",
        "ingest_registry",
        "投递文件还在写入中：连续几轮扫描大小都在变",
    ),
    _p(
        "E_INBOX_INGEST_FAILED",
        "file",
        "ingest_registry",
        "投递表收到了，但袋子接不进主链",
    ),
    # —— 取数形态切换 ——
    _p(
        "E_INGEST_DEGRADED",
        "ingest",
        "ingest_registry",
        "正式接口不可达，已按降级规则切到床旁文件投递",
    ),
    _p(
        "E_INGEST_MODE_UNKNOWN",
        "ingest",
        "ingest_registry",
        "配置的取数形态不认识（BLOOD_INGEST_MODE / BLOOD_INGEST_FALLBACK 取值错）",
    ),
    # —— 字段级必填校验 ——
    _p(
        "E_FIELD_COLUMN_ABSENT",
        "field",
        "ingest_registry",
        "这一来源根本没有这一栏：这一环不由本来源作证（床旁表本就不带）",
    ),
    _p(
        "E_FIELD_TYPE_MISMATCH",
        "field",
        "ingest_registry",
        "字段值形态与字段规格不符：时间写法、数值或布尔不对",
    ),
    _p(
        "E_FIELD_VALUE_EMPTY",
        "field",
        "ingest_registry",
        "必填字段这一格是空的",
    ),
    _p(
        "E_FIELD_UNIT_MISSING",
        "field",
        "ingest_registry",
        "带单位的字段没标明单位（ml 与 L 混着填的来源）",
    ),
    _p(
        "E_FIELD_REQUIRED_MISSING",
        "field",
        "ingest_registry",
        "某一环节的必填项没齐（按环节归集成一条，不逐字段刷屏）",
    ),
    # —— 受理台服务层 ——
    _p(
        "E_CHAIN_EXISTS",
        "service",
        "service_registry",
        "同一袋号已经在链上：本次是重复受理",
    ),
    _p(
        "E_SERVICE",
        "service",
        "service_registry",
        "受理台服务层抛出的错误还没归入具体类别（兜底码）",
    ),
    _p(
        "E_INTERNAL",
        "service",
        "service_registry",
        "受理台内部未预期的异常（回给浏览器的是脱敏后的一句话，不带堆栈）",
    ),
    _p(
        "E_CHAIN_NOT_FOUND",
        "service",
        "service_registry",
        "按袋号查不到这条链（尚未进链，或已从在途列表移出）",
    ),
    _p(
        "E_REQUEST_INVALID",
        "service",
        "service_registry",
        "请求体不合法：缺袋号，或字段类型不对",
    ),
    _p(
        "E_EVENT_RANGE_INVALID",
        "service",
        "service_registry",
        "补发事件的起点不合法：after 不是不小于 0 的整数",
    ),
    _p(
        "E_QUERY_INVALID",
        "service",
        "service_registry",
        "总览表查询参数不合法：状态值、排序方式、页码或每页条数",
    ),
    _p(
        "E_ADMISSION_CAPACITY_EXCEEDED",
        "service",
        "service_registry",
        "在途袋次已达输血科承接上限，本次申请先拒收（不静默排队）",
    ),
    _p(
        "E_ADMISSION_EMERGENCY_CAPACITY_EXCEEDED",
        "service",
        "service_registry",
        "急救在途袋次已达急救额度上限",
    ),
    # —— 出站通用层 ——
    _p(
        "E_OUTBOUND_TIMEOUT",
        "outbound",
        "outbound_registry",
        "出站请求超过时限：连接超时或读取超时",
    ),
    _p(
        "E_OUTBOUND_UNREACHABLE",
        "outbound",
        "outbound_registry",
        "出站连不上：地址不通、服务未起或网络不通",
    ),
    _p(
        "E_OUTBOUND_SERVER_ERROR",
        "outbound",
        "outbound_registry",
        "对端返回 5xx（服务端故障）",
    ),
    _p(
        "E_OUTBOUND_REJECTED",
        "outbound",
        "outbound_registry",
        "对端返回 4xx：报文本身不合法，重试没有意义",
    ),
    _p(
        "E_OUTBOUND_DUPLICATE",
        "outbound",
        "outbound_registry",
        "幂等键重复：对端已存在同键记录（按已写回处理，不阻断闭环）",
    ),
    _p(
        "E_OUTBOUND_RATE_LIMITED",
        "outbound",
        "outbound_registry",
        "对端回 429：请求过快被限频",
    ),
    _p(
        "E_OUTBOUND_CHANNEL_REMOVED",
        "outbound",
        "outbound_registry",
        "院内消息机器人已被移出群聊（webhook 通道专有）",
    ),
    _p(
        "E_OUTBOUND_UNKNOWN",
        "outbound",
        "outbound_registry",
        "出站失败但没能归到具体分类（失败报告本身缺失）",
    ),
    _p(
        "E_OUTBOUND_NOT_CONFIGURED",
        "outbound",
        "outbound_registry",
        "出站地址或凭据未配置",
    ),
    # —— EMR 写回报文层 ——
    _p(
        "E_WRITEBACK_FIELD_MISSING",
        "writeback",
        "writeback_registry",
        "写回报文缺必填字段（按字段规范逐项核对）",
    ),
    _p(
        "E_WRITEBACK_FIELD_TYPE",
        "writeback",
        "writeback_registry",
        "写回报文某个字段的形态与字段规范不符",
    ),
    _p(
        "E_WRITEBACK_SCOPE_VIOLATION",
        "writeback",
        "writeback_registry",
        "写回内容越界：出现诊断或治疗建议，或混入患者标识",
    ),
    _p(
        "E_WRITEBACK_TYPE_UNKNOWN",
        "writeback",
        "writeback_registry",
        "写回类型不认识：既不是输后管理也不是不良反应",
    ),
    _p(
        "E_WRITEBACK_PENDING",
        "writeback",
        "writeback_registry",
        "这一笔写回还欠着（在待办队列里，等退避到点重发）",
    ),
    _p(
        "E_WRITEBACK_NOT_CONFIGURED",
        "writeback",
        "writeback_registry",
        "EMR 写回地址或令牌未配置",
    ),
    _p(
        "E_WRITEBACK_CREDENTIAL_INVALID",
        "writeback",
        "writeback_registry",
        "EMR 写回令牌含非 ASCII 字符，放不进 HTTP 请求头",
    ),
    _p(
        "E_WRITEBACK_RESPONSE_INVALID",
        "writeback",
        "writeback_registry",
        "回读对端记录时对端回了 2xx，但正文不是可认的记录列表",
    ),
    _p(
        "E_WRITEBACK_NO_PENDING",
        "writeback",
        "writeback_registry",
        "人工重放时找不到这笔写回欠账（已写回成功，或还没到写回的时候）",
    ),
    # —— 写回待办队列 ——
    _p(
        "E_WRITEBACK_QUEUED",
        "pending",
        "pending_registry",
        "写回失败已进待办队列，按指数退避自动重试",
    ),
    _p(
        "E_WRITEBACK_NOT_RETRYABLE",
        "pending",
        "pending_registry",
        "报文被对端判字段校验失败（4xx），自动重试没有意义",
    ),
    _p(
        "E_WRITEBACK_MAX_RETRIES",
        "pending",
        "pending_registry",
        "自动重试次数已用尽，该条转人工处理队列",
    ),
    _p(
        "E_WRITEBACK_RETRY_SUCCEEDED",
        "pending",
        "pending_registry",
        "退避重试成功，写回已落到对端",
    ),
    # —— 写回对账通道 ——
    _p(
        "E_RECONCILE_NOT_CONFIGURED",
        "reconcile",
        "reconcile_registry",
        "对账通道未配置：EMR 写回地址或令牌缺失",
    ),
    _p(
        "E_RECONCILE_EMR_UNREACHABLE",
        "reconcile",
        "reconcile_registry",
        "回读 EMR 侧记录失败：连不上、超时或对端报错",
    ),
    _p(
        "E_RECONCILE_EMR_REJECTED",
        "reconcile",
        "reconcile_registry",
        "对端拒收了对账请求（4xx：令牌无权、路径不对或参数不合法）",
    ),
    _p(
        "E_RECONCILE_RESPONSE_INVALID",
        "reconcile",
        "reconcile_registry",
        "对端回了 2xx，但正文不是可认的记录列表",
    ),
    # —— 院内消息告警通道 ——
    _p(
        "E_NOTIFY_MERGED",
        "notify",
        "notify_registry",
        "同一袋次同一环节的告警在限频窗口内已发过，本次合并不重发",
    ),
    _p(
        "E_NOTIFY_WEBHOOK_NOT_CONFIGURED",
        "notify",
        "notify_registry",
        "院内消息告警地址未配置",
    ),
    _p(
        "E_NOTIFY_BACKUP_NOT_CONFIGURED",
        "notify",
        "notify_registry",
        "主告警通道连续失败达阈值已置哨兵，但没配备份通道",
    ),
    _p(
        "E_NOTIFY_CHANNEL_SENTINEL",
        "notify",
        "notify_registry",
        "院内消息通道连续失败达阈值，已置哨兵（告警已转投备份通道）",
    ),
    _p(
        "E_NOTIFY_SEND_FAILED",
        "notify",
        "notify_registry",
        "院内消息告警发送失败",
    ),
)


def registry_tables(
    tables: Mapping[str, Mapping[str, Mapping[str, str]]] | None = None,
) -> dict[str, dict[str, dict[str, str]]]:
    """把各模块登记的错误码表取回来（登记名 → 码 → 含义与处置）。

    参数 ``tables`` 用于**注入替身表**——回归套件靠它验证漂移检测真的有牙
    （把一张表改坏，看 :func:`check_manifest_alignment` 会不会报出来）。
    """
    if tables is not None:
        return {name: dict(table) for name, table in tables.items()}
    collected: dict[str, dict[str, dict[str, str]]] = {}
    for name, (module_path, attribute) in REGISTRY_SOURCES.items():
        module = importlib.import_module(module_path)
        table = getattr(module, attribute)
        collected[name] = dict(table)
    return collected


def failure_manifest_rows(
    tables: Mapping[str, Mapping[str, Mapping[str, str]]] | None = None,
) -> list[dict[str, str]]:
    """清单渲染成行：码、通道、触发条件、含义、处置动作、登记在哪张表。

    含义与处置动作**从错误码表取**，不在清单里另抄一份——避免两处文案打架。
    """
    registry = registry_tables(tables)
    rows: list[dict[str, str]] = []
    for path in FAILURE_PATHS:
        item = registry.get(path.registry, {}).get(path.code, {})
        rows.append(
            {
                "code": path.code,
                "surface": path.surface,
                "surface_label": SURFACE_LABELS.get(path.surface, path.surface),
                "registry": path.registry,
                "trigger": path.trigger,
                "meaning": item.get("含义", ""),
                "disposition": item.get("处置", ""),
            }
        )
    return rows


def check_manifest_alignment(
    tables: Mapping[str, Mapping[str, Mapping[str, str]]] | None = None,
    paths: tuple[FailurePath, ...] | None = None,
) -> list[str]:
    """核对清单与错误码注册表是否对得上，返回**漂移说明**（空列表 = 对得上）。

    三类漂移：

    * **清单里有码、表里没登记** —— 清单指向了一个不存在的码，这条失败路径
      现场根本对不上任何处置动作；
    * **表里有码、清单里没有** —— 新登记的失败码没进清单，说明没人给它写
      触发条件，现场问起来答不上；
    * **同一个码在清单里出现多次** —— 清单本身重了，渲染出来会重复。

    语义（含义 / 处置动作）本身不在这里比——它在错误码表里，表一改，
    渲染出来的报告跟着变，报告与清单的一致性由回归套件守。

    参数 ``tables`` / ``paths`` 用于**注入替身**：回归套件靠它们验证漂移
    检测真的有牙（把表改坏、把清单写重，看会不会被报出来）。
    """
    registry = registry_tables(tables)
    manifest = FAILURE_PATHS if paths is None else paths
    drift: list[str] = []

    seen: dict[str, int] = {}
    for path in manifest:
        seen[path.code] = seen.get(path.code, 0) + 1
    for code, count in sorted(seen.items()):
        if count > 1:
            drift.append(f"清单里码 {code} 出现了 {count} 次，应只登记一次")

    listed_by_registry: dict[str, set[str]] = {}
    for path in manifest:
        listed_by_registry.setdefault(path.registry, set()).add(path.code)
        table = registry.get(path.registry, {})
        if path.code not in table:
            drift.append(
                f"清单里的码 {path.code} 没在错误码表 {path.registry} 登记"
            )

    for name, table in sorted(registry.items()):
        listed = listed_by_registry.get(name, set())
        for code in sorted(table):
            if code not in listed:
                drift.append(f"错误码表 {name} 里的码 {code} 没进失败路径清单")

    return drift


def render_manifest_markdown() -> str:
    """渲染成一张人读的表（``reports/failure-modes.md``）。"""
    rows = failure_manifest_rows()
    drift = check_manifest_alignment()
    surfaces = list(SURFACE_LABELS)

    lines: list[str] = []
    lines.append("# 失败路径清单 · 受理台出错了该怎么办")
    lines.append("")
    lines.append(
        "> 这一张表把受理台各条通道的失败路径收在一处：左边是**错误码**，"
        "中间是**什么情况下会遇上**、**这条码什么意思**，右边是**下一步谁做什么**。"
        "现场遇到报错，先按错误码对到表里，再照处置动作做。"
    )
    lines.append("")
    lines.append(
        f"清单共 **{len(rows)} 条**，覆盖 {len(surfaces)} 条通道与取数形态；"
        f"与错误码注册表的对齐状态：**{'一致' if not drift else '存在漂移'}**。"
    )
    lines.append("")
    lines.append(
        "错误码**只登记在原模块**（受理层、出站层、写回层各一张表），"
        "本清单只引用——码与处置动作以注册表为准，本表是现场查用视图。"
    )
    lines.append("")
    lines.append("## 1. 按通道速查")
    lines.append("")
    lines.append("| 通道 / 取数形态 | 条数 | 错误码 |")
    lines.append("|---|---|---|")
    for surface in surfaces:
        subset = [row for row in rows if row["surface"] == surface]
        if not subset:
            continue
        codes = "、".join(f"`{row['code']}`" for row in subset)
        lines.append(
            f"| {SURFACE_LABELS[surface]} | {len(subset)} | {codes} |"
        )
    lines.append("")
    lines.append("## 2. 逐条明细")
    lines.append("")
    for surface in surfaces:
        subset = [row for row in rows if row["surface"] == surface]
        if not subset:
            continue
        lines.append(f"### {SURFACE_LABELS[surface]}")
        lines.append("")
        lines.append("| 错误码 | 触发条件 | 含义 | 处置动作 |")
        lines.append("|---|---|---|---|")
        for row in subset:
            lines.append(
                f"| `{row['code']}` | {row['trigger']} | {row['meaning']} "
                f"| {row['disposition']} |"
            )
        lines.append("")
    lines.append("## 3. 对齐状态")
    lines.append("")
    if not drift:
        lines.append(
            "清单与错误码注册表**逐条对齐**：清单里的码都在册，册上的码都进了清单。"
        )
    else:
        lines.append("清单与错误码注册表**存在漂移**，逐条列出：")
        lines.append("")
        for item in drift:
            lines.append(f"- {item}")
    lines.append("")
    return "\n".join(lines)
