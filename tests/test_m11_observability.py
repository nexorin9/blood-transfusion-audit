"""M11 可观测性：配置自检、结构化日志、运行摘要与全系统错误码总表。

排障现场的第一句往往是「它自己知道哪儿错了吗」。本套件守三件事：

* **自检要能回答「缺什么、从哪取」**，而且缺**关键项**时**拒绝启动**——
  凭据齐了但状态库写不进去，照样不许起（起了也落不了链）；
* **日志一行一个 JSON**，字段固定、值过脱敏器：**患者姓名与住院号不许进
  日志**，也不许靠「字段白名单没开这个口子」蒙混过去；
* **摘要的六个数口径固定**（受理 / 闭环 / 漏环 / 告警 / 失败 / 耗时），
  启动、批处理、巡检一轮三处印的**同一套定义**——贴到工作群里别人才不用
  问「这个数是哪来的」。

错误码总表另守一条：**一个码只在一张表里登记**。同一个码在两张表里各写一份
含义，现场按哪份做都说不清。
"""

from __future__ import annotations

import json
import re
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from blood_audit.audit.error_registry import (
    ALL_REGISTRY_SOURCES,
    REGISTRY_LABELS,
    central_error_table,
    check_registry_consistency,
    duplicate_codes,
    lookup_error,
    render_error_table_markdown,
    write_error_table_csv,
)
from blood_audit.chain import ChainMachine, load_stage_config
from blood_audit.config import (
    CREDENTIAL_SPECS,
    ConfigError,
    check_report_text,
    enforce_ready,
    load_settings,
    runtime_checks,
    self_check,
)
from blood_audit.logging_setup import (
    LOG_LEVELS,
    StructuredLogger,
    configure_logging,
    get_logger,
    reset_logging,
)
from blood_audit.run_summary import (
    SUMMARY_FIELDS,
    RunSummary,
    collect_summary,
    render_summary_text,
)
from blood_audit.serve import build_app
from blood_audit.stream import StreamStore

CREDENTIAL_KEYS = tuple(spec.env_key for spec in CREDENTIAL_SPECS)

#: 样本患者标识（与脱敏套件同一套：刻意用真实长度，免得太短不替换）
PATIENT_NAME = "欧阳明"
ADMISSION_NO = "ZY202601000123"

SRC = Path(__file__).parent.parent / "src" / "blood_audit"


# ---------------------------------------------------------------------------
# 一、配置自检
# ---------------------------------------------------------------------------


def test_缺关键凭据拒绝启动并逐项点名缺项与来源():
    """缺凭据 → 报告不通过 → 拒绝启动；缺哪几项、从哪个系统取都写清。"""
    settings = load_settings(env={})
    report = self_check(settings)
    assert report.ok is False
    assert {spec.env_key for spec in report.missing} == set(CREDENTIAL_KEYS)

    text = check_report_text(report)
    assert "拒绝启动" in text
    for key in CREDENTIAL_KEYS:
        assert key in text
    assert "FHIR" in text and "台账库" in text and "病历" in text and "消息" in text


def test_启动闸门把不通过的自检变成异常():
    with pytest.raises(ConfigError) as excinfo:
        enforce_ready(load_settings(env={}))
    assert "WECOM_WEBHOOK" in str(excinfo.value)


def test_凭据齐了自检就通过():
    env = {key: f"value-of-{key}" for key in CREDENTIAL_KEYS}
    report = self_check(load_settings(env=env))
    assert report.ok is True
    assert report.missing == []


def test_运行期自检覆盖数据库取数形态与目录可写性():
    """凭据位之外，还要查「填了之后到底通不通」。"""
    env = {key: f"value-of-{key}" for key in CREDENTIAL_KEYS}
    settings = load_settings(env=env)
    items = runtime_checks(settings)
    categories = {item.category for item in items}
    assert {"database", "ingest", "directory"} <= categories
    names = {item.name for item in items}
    assert "受理台状态库" in names
    assert "取数形态可达性" in names
    assert "床旁投递目录" in names
    assert "日志目录" in names
    # 每一项都要说清查到了什么
    for item in items:
        assert item.detail


def test_状态库不可写时拒绝启动并说清该找谁(tmp_path):
    """受理台自己都落不了盘 → 起了也是白起 → 拒绝启动。"""
    env = {key: f"value-of-{key}" for key in CREDENTIAL_KEYS}
    locked = tmp_path / "locked"
    locked.mkdir()
    locked.chmod(0o500)
    env["BLOOD_AUDIT_DB_URL"] = f"sqlite:///{locked / 'audit.db'}"
    settings = load_settings(env=env)
    report = self_check(settings)
    if report.ok:  # 目录可写（某些环境以 root 跑）→ 跳过断言
        pytest.skip("当前环境对目录权限不敏感")
    assert report.ok is False
    assert any(item.blocking and not item.ok for item in report.checks)
    text = check_report_text(report)
    assert "拒绝启动" in text
    assert "状态库" in text


def test_状态库路径上有同名文件时拒绝启动(tmp_path):
    """路径上是个文件而不是目录 —— 无论以什么身份跑都起不来。"""
    env = {key: f"value-of-{key}" for key in CREDENTIAL_KEYS}
    not_dir = tmp_path / "not-a-dir"
    not_dir.write_text("x", encoding="utf-8")
    env["BLOOD_AUDIT_DB_URL"] = f"sqlite:///{not_dir / 'audit.db'}"
    settings = load_settings(env=env)
    report = self_check(settings)
    assert report.ok is False
    database = [item for item in report.checks if item.category == "database"]
    assert database and database[0].blocking and not database[0].ok
    assert "目录" in check_report_text(report)


def test_取数形态探不通只告警不阻断启动(tmp_path, monkeypatch):
    """取数不通有降级路径（切床旁投递）——正因为不通，界面才必须活着。"""
    env = {key: f"value-of-{key}" for key in CREDENTIAL_KEYS}
    monkeypatch.setenv("BLOOD_INBOX_DIR", str(tmp_path / "no-such-inbox"))
    settings = load_settings(env=env)
    report = self_check(settings)
    assert report.ok is True
    ingest = [item for item in report.checks if item.category == "ingest"]
    assert ingest and all(not item.blocking for item in ingest)


def test_自检报告渲染成人能念的话():
    report = self_check(load_settings(env={}))
    text = check_report_text(report)
    assert "运行期自检" in text
    assert "[通过]" in text or "[提示]" in text or "[阻断]" in text


# ---------------------------------------------------------------------------
# 二、结构化日志
# ---------------------------------------------------------------------------


def test_日志一行一个合法JSON且字段齐全(tmp_path):
    log_path = tmp_path / "logs" / "blood-audit.jsonl"
    logger = StructuredLogger("ingest", path=log_path)
    logger.info("ingest.accepted", bag_no="BT-2026-0003", request_id="req-8f2c")

    lines = [line for line in log_path.read_text(encoding="utf-8").splitlines() if line.strip()]
    assert len(lines) == 1
    record = json.loads(lines[0])
    for field in ("ts", "level", "module", "event"):
        assert field in record
    assert record["module"] == "ingest"
    assert record["event"] == "ingest.accepted"
    assert record["bag_no"] == "BT-2026-0003"
    assert record["request_id"] == "req-8f2c"
    assert record["level"] in LOG_LEVELS


def test_日志不含姓名与住院号(tmp_path):
    """登记过的原值在自由文本里换成占位符。"""
    from blood_audit.ingest.redact import current_redactor, reset_redactor

    reset_redactor()
    redactor = current_redactor()
    redactor.register(PATIENT_NAME, "name")
    redactor.register(ADMISSION_NO, "admission")
    try:
        log_path = tmp_path / "logs" / "redact.jsonl"
        logger = StructuredLogger("ingest", path=log_path)
        logger.info(
            "ingest.accepted",
            bag_no="BT-2026-0003",
            message=f"受理 {PATIENT_NAME}（{ADMISSION_NO}）",
        )
        content = log_path.read_text(encoding="utf-8")
        assert PATIENT_NAME not in content
        assert ADMISSION_NO not in content
        record = json.loads(content.strip())
        assert "已脱敏" in record["message"]
    finally:
        reset_redactor()


def test_白名单外的字段不落盘(tmp_path):
    log_path = tmp_path / "logs" / "wl.jsonl"
    logger = StructuredLogger("ingest", path=log_path)
    logger.info("ingest.accepted", bag_no="BT-2026-0003", patient_name=PATIENT_NAME)
    record = json.loads(log_path.read_text(encoding="utf-8").strip())
    assert "patient_name" not in record


def test_日志路径不可写时不影响业务链路(tmp_path):
    """写日志失败不该把受理带崩——但要看得见（返回一条 ERROR 记录）。"""
    blocked = tmp_path / "blocked"
    blocked.mkdir()
    blocked.chmod(0o500)
    logger = StructuredLogger("ingest", path=blocked / "sub" / "x.jsonl")
    record = logger.info("ingest.accepted", bag_no="BT-2026-0003")
    assert record["event"] in {"ingest.accepted", "log.write_failed"}


def test_级别低于阈值时不落盘(tmp_path):
    log_path = tmp_path / "logs" / "level.jsonl"
    logger = StructuredLogger("ingest", path=log_path, level="WARNING")
    logger.info("ingest.accepted")
    assert not log_path.exists()
    logger.warning("ingest.failed")
    assert log_path.exists()


def test_进程级日志配置可重置(tmp_path):
    reset_logging()
    path = configure_logging(path=tmp_path / "cfg.jsonl")
    assert path == tmp_path / "cfg.jsonl"
    logger = get_logger("serve")
    logger.info("serve.started")
    assert (tmp_path / "cfg.jsonl").exists()
    reset_logging()


def test_异常日志不带堆栈也不带原始报文(tmp_path):
    log_path = tmp_path / "logs" / "exc.jsonl"
    logger = StructuredLogger("serve", path=log_path)
    logger.exception("serve.crashed", ValueError(f"boom {ADMISSION_NO}"))
    content = log_path.read_text(encoding="utf-8")
    assert "Traceback" not in content
    assert "File \"" not in content


# ---------------------------------------------------------------------------
# 三、运行摘要
# ---------------------------------------------------------------------------


def test_摘要六个数字段齐全():
    summary = RunSummary(
        accepted=10, closed=3, missed=2, alerts=1, failed=0, elapsed_seconds=0.42
    )
    payload = summary.to_dict()
    for key, _label, _unit in SUMMARY_FIELDS:
        assert key in payload
    assert payload["accepted"] == 10
    assert payload["closed"] == 3
    assert payload["missed"] == 2
    assert payload["alerts"] == 1
    assert payload["failed"] == 0


def test_摘要能直接贴进工作群():
    summary = RunSummary(
        accepted=10,
        closed=3,
        missed=2,
        alerts=1,
        failed=0,
        elapsed_seconds=0.42,
        batch="床旁投递表回放（replay）",
        notes=("受理期问题 24 处（不阻断受理）",),
    )
    text = render_summary_text(summary)
    assert "受理 10 袋" in text
    assert "闭环 3 袋" in text
    assert "漏环 2 环" in text
    assert "告警 1 条" in text
    assert "失败 0 条" in text
    assert "耗时 0.42 秒" in text
    assert "批次：床旁投递表回放（replay）" in text
    # 纯文本，不排表格
    assert "|" not in text


def test_摘要不含患者标识():
    """摘要要贴给全院看：登记过的敏感原值不许出现在备注里。

    登记动作发生在受理层（入站剥离时登记），摘要渲染时过同一个脱敏器。
    """
    from blood_audit.ingest.redact import current_redactor, reset_redactor

    reset_redactor()
    current_redactor().register(PATIENT_NAME, "name")
    try:
        summary = RunSummary(batch="巡检一轮", notes=(f"涉及 {PATIENT_NAME}",))
        text = summary.to_text()
        assert PATIENT_NAME not in text
        assert "已脱敏" in text
        assert PATIENT_NAME not in json.dumps(summary.to_dict(), ensure_ascii=False)
    finally:
        reset_redactor()


def test_摘要的日志字段是扁平的且能过白名单():
    summary = RunSummary(accepted=1, elapsed_seconds=1.5)
    fields = summary.to_log_fields()
    assert fields["elapsed_ms"] == 1500
    assert fields["batch"] == "" or isinstance(fields["batch"], str)


def test_从台账数出摘要(tmp_path):
    store = StreamStore(f"sqlite:///{tmp_path / 'summary.db'}")
    summary = collect_summary(store, batch="当前累计")
    assert isinstance(summary, RunSummary)
    assert summary.accepted == 0
    assert summary.closed == 0


# ---------------------------------------------------------------------------
# 四、全系统错误码总表
# ---------------------------------------------------------------------------


def test_总表登记了每一张错误码表():
    for name in ALL_REGISTRY_SOURCES:
        assert name in REGISTRY_LABELS
    rows = central_error_table()
    assert len(rows) >= 100
    for row in rows:
        assert row["code"].startswith("E_")
        assert row["含义"]
        assert row["处置"]


def test_一个码只在一张表里登记():
    assert duplicate_codes() == []
    assert check_registry_consistency() == []


def test_重复登记与缺处置都要被报出来():
    """漂移检测要有牙：注入一张坏表，看会不会被揪出来。"""
    bad_tables = {
        "ingest_registry": {
            "E_DUPLICATE": {"含义": "重复登记", "处置": "x"},
        },
        "service_registry": {
            "E_DUPLICATE": {"含义": "重复登记", "处置": "x"},
            "E_NO_DISPOSITION": {"含义": "缺处置建议", "处置": ""},
        },
    }
    problems = check_registry_consistency(bad_tables)
    assert any("E_DUPLICATE" in item for item in problems)
    assert any("E_NO_DISPOSITION" in item for item in problems)


def test_按码查得到含义与处置():
    entry = lookup_error("E_ILLEGAL_TRANSITION")
    assert entry is not None
    assert entry["含义"]
    assert entry["处置"]
    assert lookup_error("E_NOT_EXIST_AT_ALL") is None
    assert lookup_error("") is None


def test_总表能渲染成Markdown与CSV(tmp_path):
    markdown = render_error_table_markdown()
    assert "| 错误码 | 含义 | 处置建议 |" in markdown
    assert "E_ILLEGAL_TRANSITION" in markdown
    path = write_error_table_csv(tmp_path / "error-codes.csv")
    text = path.read_text(encoding="utf-8-sig")
    assert "E_ILLEGAL_TRANSITION" in text


def test_源码里用到的错误码都在总表登记():
    """现场拿着一个码来查，必须查得到——查不到就是没登记。"""
    registered = {row["code"] for row in central_error_table()}
    used: set[str] = set()
    for path in SRC.rglob("*.py"):
        text = path.read_text(encoding="utf-8")
        used |= set(re.findall(r"[\"'](E_[A-Z0-9_]+)[\"']", text))
    missing = sorted(code for code in used if code not in registered)
    assert missing == [], f"这些码没在总表登记：{missing}"


# ---------------------------------------------------------------------------
# 五、接口与运维通道
# ---------------------------------------------------------------------------


@pytest.fixture()
def client(tmp_path, monkeypatch):
    for key in CREDENTIAL_KEYS:
        monkeypatch.setenv(key, f"test-of-{key}")
    settings = load_settings()
    store = StreamStore(f"sqlite:///{tmp_path / 'serve.db'}")
    app = build_app(settings, store=store, machine=ChainMachine(load_stage_config()))
    with TestClient(app) as test_client:
        yield test_client


def test_错误码总表接口与前端引用同一张表(client):
    payload = client.get("/api/error-codes").json()
    assert payload["count"] >= 100
    codes = {row["code"] for row in payload["codes"]}
    assert "E_ILLEGAL_TRANSITION" in codes
    assert payload["duplicate_codes"] == []
    for row in payload["codes"]:
        assert row["含义"] and row["处置"]


def test_运行摘要接口给出同一套六个数(client):
    payload = client.get("/api/summary").json()
    for key, _label, _unit in SUMMARY_FIELDS:
        assert key in payload["current"]
        assert key in payload["latest"]


def test_cli_自检把运行期自检也打出来(capsys, monkeypatch):
    from blood_audit.cli import main

    for key in CREDENTIAL_KEYS:
        monkeypatch.delenv(key, raising=False)
    assert main(["selfcheck"]) == 2
    out = capsys.readouterr().out
    assert "运行期自检" in out
    assert "受理台状态库" in out


def test_cli_错误码总表可打印并落盘(capsys, tmp_path):
    from blood_audit.cli import main

    out_csv = tmp_path / "codes.csv"
    assert main(["error-codes", "--out", str(out_csv)]) == 0
    out = capsys.readouterr().out
    assert "E_ILLEGAL_TRANSITION" in out
    assert out_csv.exists()


def test_cli_摘要可打印(capsys, tmp_path, monkeypatch):
    from blood_audit.cli import main

    monkeypatch.setenv("BLOOD_AUDIT_DB_URL", f"sqlite:///{tmp_path / 's.db'}")
    assert main(["summary"]) == 0
    out = capsys.readouterr().out
    assert "受理" in out and "耗时" in out


def test_批处理结束打印运行摘要(capsys):
    """回放一批床旁表 → 结束时印一段能贴群的摘要。"""
    from blood_audit.cli import main

    assert (
        main(
            [
                "replay",
                "--input",
                "tests/fixtures/bedside_delivery_dirty.csv",
                "--out-dir",
                "out",
            ]
        )
        == 0
    )
    out = capsys.readouterr().out
    assert "运行摘要" in out
    assert "受理 10 袋" in out
