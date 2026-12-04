"""M11 部署物料：systemd 单元、Dockerfile、配置样例与院内安装说明。

这一条任务交付的是**给信息科和运维用的物料**，不是跑在测试里的代码。
所以这里断言的不是「函数返回了什么」，而是：

- 单元文件真的以**非 root** 跑、真的读环境文件、真的优雅停机；
- 镜像里**一个密钥都没有**，也不以 root 跑；
- 配置样例**把全部键位写全了**，每个键都标了默认值或「必填」，
  且与源码里真正被读的键位**一一对应**（多一个死键、少一个漏键都不行）；
- 安装说明真的把「端口占用 / 凭据缺失 / 数据库连不上」三类现场故障写全了。

物料写错了不会报 Python 异常，只会在院内上线那天出事——所以这些东西必须有断言守着。
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from blood_audit.config import CREDENTIAL_SPECS

ROOT = Path(__file__).parent.parent
SRC = ROOT / "src" / "blood_audit"

SERVICE = ROOT / "deploy" / "blood-audit.service"
DOCKERFILE = ROOT / "Dockerfile"
DOCKERIGNORE = ROOT / ".dockerignore"
ENV_EXAMPLE = ROOT / ".env.example"
ENV_EXAMPLE_IN_PACKAGE = SRC / ".env.example"
INSTALL_DOC = ROOT / "docs" / "install.md"

#: 八个必填凭据位（与 Task 5 的凭据位表一致）
CREDENTIAL_KEYS = tuple(spec.env_key for spec in CREDENTIAL_SPECS)

#: 全部配置键位（凭据位 + 运行参数 + 可选覆盖表）。
#: 这是**部署契约**：源码读得到的键，必须在这里有一行。
RUNTIME_KEYS = (
    # 凭据位
    "FHIR_BASE_URL",
    "FHIR_CLIENT_TOKEN",
    "BLOOD_DB_DSN",
    "BLOOD_DB_USER",
    "BLOOD_DB_PASSWORD",
    "EMR_BASE_URL",
    "EMR_API_TOKEN",
    "WECOM_WEBHOOK",
    # 脱敏盐
    "BLOOD_REF_SALT",
    # 受理台自身
    "BLOOD_START_MODE",
    "BLOOD_INBOX_DIR",
    "BLOOD_AUDIT_DB_URL",
    "BLOOD_INGEST_MODE",
    "BLOOD_INGEST_FALLBACK",
    # 准入
    "BLOOD_ADMISSION_CAPACITY",
    "BLOOD_EMERGENCY_CAPACITY",
    "BLOOD_ADMISSION_POLICY_VERSION",
    # 租约与巡检
    "BLOOD_LEASE_DEFAULT_SECONDS",
    "BLOOD_LEASE_MIN_SECONDS",
    "BLOOD_LEASE_MAX_SECONDS",
    "BLOOD_LEASE_HEARTBEAT_SECONDS",
    "BLOOD_LEASE_SWEEP_SECONDS",
    "BLOOD_MISSED_SWEEP_SECONDS",
    "BLOOD_ESCALATION_SWEEP_SECONDS",
    # 哨兵与升级
    "BLOOD_SENTINEL_THRESHOLD",
    "BLOOD_ESCALATION_CONFIG",
    # 路由
    "BLOOD_DUTY_TABLE",
    "BLOOD_FALLBACK_CONFIG",
    "BLOOD_STAGE_CONFIG",
    # 实时通道
    "BLOOD_SSE_BUFFER_SIZE",
    "BLOOD_SSE_RESEND_LIMIT",
    # 告警出站
    "BLOOD_NOTIFY_BACKUP_WEBHOOK",
    "BLOOD_NOTIFY_RATE_LIMIT_SECONDS",
    "BLOOD_NOTIFY_FAILURE_THRESHOLD",
    "BLOOD_CONSOLE_BASE_URL",
    "BLOOD_NOTIFY_LOG",
    "BLOOD_LOG_PATH",
    # 写回重试
    "BLOOD_WRITEBACK_RETRY_BASE_SECONDS",
    "BLOOD_WRITEBACK_RETRY_CAP_SECONDS",
    "BLOOD_WRITEBACK_MAX_RETRIES",
    "BLOOD_WRITEBACK_RETRY_JITTER_RATIO",
    "BLOOD_WRITEBACK_RETRY_SWEEP_SECONDS",
    # 脱敏与别名
    "BLOOD_ALIAS_MAP",
    "BLOOD_DUPLICATE_HINT_THRESHOLD",
    # 界面令牌
    "BLOOD_TOKENS_PATH",
    # 规模数据（开发期）
    "PUBLIC_DATASET_URLS",
)

#: 留空即用内置默认值的键（可选键）
OPTIONAL_KEYS = (
    "BLOOD_NOTIFY_BACKUP_WEBHOOK",
    "BLOOD_ESCALATION_CONFIG",
    "BLOOD_DUTY_TABLE",
    "BLOOD_FALLBACK_CONFIG",
    "BLOOD_STAGE_CONFIG",
    "BLOOD_ALIAS_MAP",
    "BLOOD_TOKENS_PATH",
    "PUBLIC_DATASET_URLS",
)


def _env_pairs(text: str) -> dict[str, str]:
    """从 env 文本里取出 ``KEY=VALUE`` 赋值。"""
    pairs: dict[str, str] = {}
    for line in text.splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#") or "=" not in stripped:
            continue
        key, _, value = stripped.partition("=")
        pairs[key.strip()] = value.strip()
    return pairs


def _comment_above(text: str, key: str) -> str:
    """取某个键上面紧挨着的注释块（用来读「必填 / 可选」标记）。"""
    lines = text.splitlines()
    for index, line in enumerate(lines):
        if line.strip().startswith(f"{key}="):
            above: list[str] = []
            cursor = index - 1
            while cursor >= 0 and lines[cursor].strip().startswith("#"):
                above.append(lines[cursor])
                cursor -= 1
            return "\n".join(reversed(above))
    return ""


# ---------------------------------------------------------------------------
# systemd 单元
# ---------------------------------------------------------------------------


def test_service_unit_exists_and_is_readable():
    assert SERVICE.exists(), "deploy/blood-audit.service 缺失"
    assert SERVICE.read_text(encoding="utf-8").strip()


def test_service_unit_runs_as_non_root_user():
    text = SERVICE.read_text(encoding="utf-8")
    assert re.search(r"^User=\w+", text, re.MULTILINE)
    assert not re.search(r"^User=root\s*$", text, re.MULTILINE)
    assert re.search(r"^Group=\w+", text, re.MULTILINE)


def test_service_unit_reads_environment_file_for_credentials():
    """凭据不进单元文件；由 EnvironmentFile 注入。"""
    text = SERVICE.read_text(encoding="utf-8")
    assert re.search(r"^EnvironmentFile=/etc/blood-audit/blood-audit\.env\s*$", text, re.MULTILINE)
    # 单元里不许出现任何凭据键
    for key in CREDENTIAL_KEYS:
        assert key not in text, f"{key} 不该出现在单元文件里"


def test_service_unit_binds_internal_address_with_configurable_port():
    text = SERVICE.read_text(encoding="utf-8")
    assert "Environment=BLOOD_BIND_HOST=" in text
    assert "Environment=BLOOD_BIND_PORT=" in text
    assert "-m blood_audit.serve" in text
    assert "--host ${BLOOD_BIND_HOST}" in text
    assert "--port ${BLOOD_BIND_PORT}" in text


def test_service_unit_shuts_down_gracefully():
    text = SERVICE.read_text(encoding="utf-8")
    assert re.search(r"^KillSignal=SIGTERM\s*$", text, re.MULTILINE)
    assert re.search(r"^TimeoutStopSec=\d+", text, re.MULTILINE)
    assert re.search(r"^KillMode=mixed\s*$", text, re.MULTILINE)


def test_service_unit_hardens_the_process():
    text = SERVICE.read_text(encoding="utf-8")
    for directive in (
        "NoNewPrivileges=true",
        "ProtectSystem=strict",
        "PrivateTmp=true",
        "RestrictAddressFamilies=",
    ):
        assert directive in text, f"缺少加固项 {directive}"
    # 只放开数据与日志两处可写目录
    readwrite = re.findall(r"^ReadWritePaths=(.*)$", text, re.MULTILINE)
    assert readwrite, "没写 ReadWritePaths"
    assert "/opt/blood-audit/data" in readwrite[0]
    assert "/opt/blood-audit/logs" in readwrite[0]


def test_service_unit_runs_startup_selfcheck_before_serving():
    """缺凭据就在启动前退出，不带病上岗。"""
    text = SERVICE.read_text(encoding="utf-8")
    assert "ExecStartPre=" in text
    assert "selfcheck" in text


# ---------------------------------------------------------------------------
# Dockerfile
# ---------------------------------------------------------------------------


def test_dockerfile_uses_python_311_slim():
    text = DOCKERFILE.read_text(encoding="utf-8")
    assert re.search(r"^FROM python:3\.11-slim", text, re.MULTILINE)


def test_dockerfile_runs_as_non_root():
    text = DOCKERFILE.read_text(encoding="utf-8")
    assert re.search(r"^USER\s+(?!root)\S+", text, re.MULTILINE)
    assert "useradd" in text


def test_dockerfile_exposes_port_and_declares_data_volumes():
    text = DOCKERFILE.read_text(encoding="utf-8")
    assert re.search(r"^EXPOSE 8080", text, re.MULTILINE)
    assert re.search(r"^VOLUME \[.*?/app/data.*?\]", text, re.MULTILINE | re.DOTALL)
    assert "/app/logs" in text


def test_dockerfile_bakes_no_credentials():
    """镜像里一个密钥都没有——凭据只从运行时注入。"""
    text = DOCKERFILE.read_text(encoding="utf-8")
    for key in CREDENTIAL_KEYS + ("BLOOD_REF_SALT",):
        # 允许出现键名（说明「这个键要从运行时注入」），但不许出现赋值
        assert not re.search(rf"{key}=[^\s\"']+", text), f"{key} 被写进了镜像"
    # 也不能有 base64 之类的密文块
    assert not re.search(r"^\s*(RUN|COPY)\s+.*(curl|wget).*https?://", text, re.MULTILINE)


def test_dockerfile_has_healthcheck_against_healthz():
    text = DOCKERFILE.read_text(encoding="utf-8")
    assert "HEALTHCHECK" in text
    assert "/healthz" in text


def test_dockerignore_excludes_secrets_and_runtime_data():
    text = DOCKERIGNORE.read_text(encoding="utf-8")
    for pattern in (".env", "data/", "logs/", "out/", "reports/"):
        assert pattern in text, f".dockerignore 没排除 {pattern}"


# ---------------------------------------------------------------------------
# 配置样例
# ---------------------------------------------------------------------------


def test_env_example_at_root_and_in_package_are_identical():
    assert ENV_EXAMPLE.exists(), "根目录缺 .env.example"
    assert ENV_EXAMPLE_IN_PACKAGE.exists()
    assert ENV_EXAMPLE.read_text(encoding="utf-8") == ENV_EXAMPLE_IN_PACKAGE.read_text(
        encoding="utf-8"
    ), "两份 .env.example 内容不一致，现场会拿到两份不同的键位表"


def test_env_example_lists_every_runtime_key():
    pairs = _env_pairs(ENV_EXAMPLE.read_text(encoding="utf-8"))
    missing = [key for key in RUNTIME_KEYS if key not in pairs]
    assert missing == [], f".env.example 漏了键位：{missing}"
    extra = [
        key
        for key in pairs
        if key not in RUNTIME_KEYS
    ]
    assert extra == [], f".env.example 里有代码不读的死键：{extra}"


def test_every_runtime_key_is_actually_read_by_the_source():
    """键位表不能自说自话：每个键源码里都得真的读得到。"""
    source = "\n".join(
        path.read_text(encoding="utf-8")
        for path in sorted(SRC.rglob("*.py"))
        if path.is_file()
    )
    missing = [key for key in RUNTIME_KEYS if key not in source]
    assert missing == [], f"这些键源码里没读：{missing}"


def test_credential_keys_are_left_empty_and_marked_required():
    text = ENV_EXAMPLE.read_text(encoding="utf-8")
    pairs = _env_pairs(text)
    for key in CREDENTIAL_KEYS:
        assert pairs[key] == "", f"{key} 的样例值必须留空，不能带示例口令"
        assert "【必填】" in _comment_above(text, key), f"{key} 没标【必填】"


def test_salt_is_marked_required():
    text = ENV_EXAMPLE.read_text(encoding="utf-8")
    pairs = _env_pairs(text)
    assert pairs["BLOOD_REF_SALT"] == ""
    assert "【必填】" in _comment_above(text, "BLOOD_REF_SALT")


def test_optional_keys_may_be_empty_and_are_marked_optional():
    text = ENV_EXAMPLE.read_text(encoding="utf-8")
    pairs = _env_pairs(text)
    for key in OPTIONAL_KEYS:
        assert pairs[key] == "", f"{key} 应当留空（留空即用内置默认值）"
        assert "【可选】" in _comment_above(text, key), f"{key} 没标【可选】"


def test_non_optional_keys_carry_a_default_value():
    """没有标记的键必须给出默认值——现场不该猜。"""
    text = ENV_EXAMPLE.read_text(encoding="utf-8")
    pairs = _env_pairs(text)
    for key in RUNTIME_KEYS:
        if key in CREDENTIAL_KEYS or key in OPTIONAL_KEYS or key == "BLOOD_REF_SALT":
            continue
        assert pairs[key], f"{key} 应当给出默认值"


def test_env_example_carries_no_secret_literal():
    text = ENV_EXAMPLE.read_text(encoding="utf-8")
    for key in CREDENTIAL_KEYS + ("BLOOD_REF_SALT",):
        assert not re.search(rf"{key}=.+\S", text), f"{key} 带上了示例值"


# ---------------------------------------------------------------------------
# 院内安装说明
# ---------------------------------------------------------------------------


def test_install_doc_exists_with_sections():
    assert INSTALL_DOC.exists(), "docs/install.md 缺失"
    text = INSTALL_DOC.read_text(encoding="utf-8")
    for heading in (
        "交付物清单",
        "前置条件",
        "安装步骤",
        "验收清单",
        "常见故障排查",
        "升级与回滚",
        "安全边界",
    ):
        assert heading in text, f"安装说明缺「{heading}」"


def test_install_doc_covers_the_three_field_failures():
    text = INSTALL_DOC.read_text(encoding="utf-8")
    assert "端口占用" in text
    assert "凭据缺失" in text
    assert "数据库连不上" in text


def test_install_doc_covers_postgres_init_and_credentials():
    text = INSTALL_DOC.read_text(encoding="utf-8")
    assert "CREATE DATABASE" in text
    assert "BLOOD_AUDIT_DB_URL" in text
    for key in CREDENTIAL_KEYS:
        assert key in text, f"安装说明没提凭据位 {key}"


def test_install_doc_covers_autostart_and_verification():
    text = INSTALL_DOC.read_text(encoding="utf-8")
    assert "systemctl enable" in text
    assert "/healthz" in text
    assert "/console/" in text
    assert "docker build" in text
    assert "--env-file" in text


def test_install_doc_is_readable_as_a_guide():
    """安装说明是给人照着敲的：得有表格、有可复制的命令块。"""
    text = INSTALL_DOC.read_text(encoding="utf-8")
    assert text.count("```") >= 20, "可复制命令块太少，照着敲不下去"
    assert len(re.findall(r"^\|.*\|$", text, re.MULTILINE)) >= 40, "表格太少"


@pytest.mark.parametrize(
    "artifact",
    [SERVICE, DOCKERFILE, DOCKERIGNORE, ENV_EXAMPLE, INSTALL_DOC],
    ids=lambda p: p.name,
)
def test_artifacts_are_utf8_without_trailing_whitespace(artifact):
    """交付给院方的文件不该带行尾空白——diff 与巡检脚本都受影响。"""
    text = artifact.read_text(encoding="utf-8")
    offenders = [
        index
        for index, line in enumerate(text.splitlines(), 1)
        if line != line.rstrip()
    ]
    assert offenders == [], f"{artifact.name} 第 {offenders} 行有行尾空白"
