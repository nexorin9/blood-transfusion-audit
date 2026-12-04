"""M10 失败路径汇总回归 + ``tests/stress/`` 压力集纪律。

前面几十条任务把失败路径一条条实现了出来——受理三种取数形态各有各的失败
方式，出站四条通道也各有各的失败方式。这一条只做**收口**：

* **清单**：把各条失败路径汇成一张表（错误码 / 触发条件 / 含义 / 处置动作），
  落在 :mod:`blood_audit.audit.failure_manifest`；
* **对齐**：清单与错误码注册表**双向核对**——语义变了而清单没跟上，
  :func:`check_manifest_alignment` 立刻报漂移，本套件因此会红；
* **逐条回归**：每条失败路径都**真跑一遍**，断言码固定、文案可读、处置动作
  说清下一步谁做什么；
* **鲁棒性**：畸形输入集逐个灌进受理层——不崩溃、不静默改数据、错误可读；
* **纪律**：压力集与人工标注金标准**物理分开**，报告里的准确率数字只来自
  金标准。

**压力集不参与通过判定**：``tests/stress/`` 里的数据是生成器造的，
造题的按同一套规则出答案，判卷的自然全过——那种「准确率」没有意义。
本套件只拿它回答两个问题：**扛不扛得住**、**坏数据会不会把受理层打崩**。
"""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

import httpx
import pytest
from sqlalchemy import create_engine, text

from blood_audit.audit.failure_manifest import (
    FAILURE_PATHS,
    REGISTRY_SOURCES,
    SURFACE_LABELS,
    check_manifest_alignment,
    failure_manifest_rows,
    registry_tables,
    render_manifest_markdown,
)
from blood_audit.drill.admission import AdmissionGate, AdmissionPolicy, AdmissionRequest
from blood_audit.errors import IngestError
from blood_audit.ingest.file_adapter import build_chains, read_delivery_table
from blood_audit.ingest.fhir_adapter import (
    FhirAdapter,
    FhirConfig,
    HttpResponse,
)
from blood_audit.ingest.sql_adapter import (
    SqlAdapter,
    SqlConfig,
    assert_read_only_statement,
    load_mapping,
)
from blood_audit.outbound import (
    CHANNEL_EMR,
    CHANNEL_WECOM,
    Deliverer,
    HttpOutboundTransport,
    OutboundRequest,
)
from outbound_stub import StubServer

TESTS_DIR = Path(__file__).parent
PROJECT_DIR = TESTS_DIR.parent
STRESS_DIR = TESTS_DIR / "stress"
MALFORMED_DIR = STRESS_DIR / "malformed"
GOLD_DIR = TESTS_DIR / "gold"
REPORTS_DIR = PROJECT_DIR / "reports"

#: 现场处置动作里应该出现的动词——处置动作要能照着做，不能只写「已处理」。
_ACTIONABLE = (
    "重试",
    "核对",
    "联系",
    "补齐",
    "人工",
    "拉进群",
    "更新",
    "确认",
    "请",
    "先查",
    "不要",
)


# ---------------------------------------------------------------------------
# 公共断言
# ---------------------------------------------------------------------------


def _assert_chinese(text: str) -> None:
    assert any("一" <= ch <= "鿿" for ch in text), f"要用中文写清楚，实得：{text!r}"


def _assert_registered(code: str) -> None:
    """这条码必须在错误码表里登记，也必须在失败路径清单里。"""
    tables = registry_tables()
    assert any(code in table for table in tables.values()), f"{code} 没在任何错误码表里登记"
    row = next((row for row in failure_manifest_rows() if row["code"] == code), None)
    assert row is not None, f"{code} 没进失败路径清单"
    assert row["meaning"].strip(), f"{code} 在清单里缺含义"
    assert row["disposition"].strip(), f"{code} 在清单里缺处置动作"
    assert row["trigger"].strip(), f"{code} 在清单里缺触发条件"


def _assert_readable(reason: str, disposition: str) -> None:
    """失败原因与处置动作必须是人能直接念出来、直接照着做的话。"""
    assert reason.strip(), "失败原因不能为空"
    assert disposition.strip(), "处置动作不能为空"
    _assert_chinese(reason)
    _assert_chinese(disposition)
    assert any(word in disposition for word in _ACTIONABLE), (
        f"处置动作要说清下一步谁做什么，实得：{disposition}"
    )


def _assert_ingest_error(exc: IngestError, code: str) -> None:
    """受理层错误：错误码固定 + 字段路径 + 值回显 + 出处坐标，缺一不可。

    出处坐标有两种形态：``source``（投递表行号 / 视图列名 / 资源 id）与
    ``target_type``（出错的目标类型）——两者至少要有一个，否则现场只看到
    「失败了」，不知道是哪儿失败。
    """
    assert exc.code == code
    _assert_registered(code)
    assert exc.field_path, "错误要指到字段路径"
    assert exc.source or exc.target_type, "错误要指到出处坐标"
    _assert_chinese(exc.message)
    assert exc.render().startswith(f"[{code}]")


# ---------------------------------------------------------------------------
# 一、清单本身
# ---------------------------------------------------------------------------


def test_manifest_covers_three_ingest_shapes_and_every_outbound_channel():
    """清单要覆盖三条取数形态与出站四条通道，少一条就有人问不着。"""
    surfaces = {path.surface for path in FAILURE_PATHS}
    for required in ("fhir", "sql", "file", "outbound", "writeback", "pending", "reconcile", "notify"):
        assert required in surfaces, f"清单少了 {required} 这一条通道"
    for surface in surfaces:
        assert surface in SURFACE_LABELS, f"通道 {surface} 没有中文名"


def test_manifest_has_at_least_fifteen_failure_paths():
    """失败路径条数下限：少于 15 条说明收口没做够。"""
    assert len(FAILURE_PATHS) >= 15


def test_every_manifest_entry_is_complete_and_readable():
    """每条都有码、通道、登记表与触发条件；触发条件要说清「遇上了什么」。"""
    for path in FAILURE_PATHS:
        assert path.code.startswith("E_"), f"{path.code} 不像固定错误码"
        assert path.surface in SURFACE_LABELS
        assert path.registry in REGISTRY_SOURCES
        assert path.trigger.strip(), f"{path.code} 缺触发条件"
        assert len(path.trigger) >= 8, f"{path.code} 的触发条件太短，说不清"
        _assert_chinese(path.trigger)
        assert "None" not in path.trigger, f"{path.code} 的触发条件里混进了 None"


def test_manifest_codes_are_unique():
    """同一个码只登记一次——重复登记说明有人抄了表格。"""
    codes = [path.code for path in FAILURE_PATHS]
    duplicates = {code for code in codes if codes.count(code) > 1}
    assert not duplicates, f"清单里这些码重复了：{sorted(duplicates)}"


def test_manifest_rows_carry_meaning_and_disposition_from_the_registries():
    """含义与处置动作从错误码表取，不在清单里另抄一份。"""
    for row in failure_manifest_rows():
        assert row["meaning"].strip(), f"{row['code']} 在清单里没有含义"
        assert row["disposition"].strip(), f"{row['code']} 在清单里没有处置动作"
        _assert_chinese(row["meaning"])
        _assert_chinese(row["disposition"])


# ---------------------------------------------------------------------------
# 二、与错误码注册表的对齐（漂移检测）
# ---------------------------------------------------------------------------


def test_manifest_and_error_code_registries_are_aligned():
    """清单与注册表逐条对齐：这是本条任务的核心闸门。"""
    drift = check_manifest_alignment()
    assert not drift, "失败路径清单与错误码注册表漂移：\n" + "\n".join(drift)


def test_every_registry_code_is_covered_and_every_manifest_code_is_registered():
    """双向覆盖：册上的码都进清单，清单里的码都在册。"""
    tables = registry_tables()
    listed = {path.code for path in FAILURE_PATHS}
    for name, table in tables.items():
        for code in table:
            assert code in listed, f"{name} 里的 {code} 没进失败路径清单"
    for path in FAILURE_PATHS:
        assert path.code in tables[path.registry], (
            f"{path.code} 不在 {path.registry} 里登记"
        )


def test_drift_is_detected_when_a_registry_gains_a_new_code():
    """错误码表多了一个码而清单没跟上 → 漂移必须被报出来。"""
    tables = registry_tables()
    mutated = {name: dict(table) for name, table in tables.items()}
    mutated["ingest_registry"]["E_BRAND_NEW_FAILURE"] = {
        "含义": "新登记的失败",
        "处置": "照新处置动作做",
    }
    drift = check_manifest_alignment(mutated)
    assert any("E_BRAND_NEW_FAILURE" in item for item in drift), (
        f"注册表多出的码没被报成漂移：{drift}"
    )


def test_drift_is_detected_when_a_manifest_code_is_not_registered():
    """清单指向了一个没登记的码 → 现场对不上任何处置动作，必须报漂移。"""
    tables = registry_tables()
    mutated = {name: dict(table) for name, table in tables.items()}
    mutated["outbound_registry"].pop("E_OUTBOUND_TIMEOUT")
    drift = check_manifest_alignment(mutated)
    assert any("E_OUTBOUND_TIMEOUT" in item for item in drift), (
        f"清单里没登记的码没被报成漂移：{drift}"
    )


def test_drift_is_detected_when_a_code_is_listed_twice():
    """同一个码在清单里登记两次 → 漂移必须被报出来。"""
    from blood_audit.audit.failure_manifest import FailurePath

    first = FAILURE_PATHS[0]
    duplicated = FAILURE_PATHS + (
        FailurePath(
            code=first.code,
            surface=first.surface,
            registry=first.registry,
            trigger="重复登记的一次",
        ),
    )
    drift = check_manifest_alignment(paths=duplicated)
    assert any(first.code in item and "出现了" in item for item in drift), (
        f"清单里重复登记的码没被报成漂移：{drift}"
    )


def test_rendered_report_on_disk_matches_the_current_manifest():
    """落盘的清单报告必须与当前清单逐字节一致——语义变了要重新生成。"""
    report = REPORTS_DIR / "failure-modes.md"
    assert report.exists(), "失败路径清单报告还没生成（python -m blood_audit.cli failure-modes）"
    assert report.read_text(encoding="utf-8") == render_manifest_markdown(), (
        "清单报告与当前清单对不上：改了触发条件或错误码文案后要重新生成报告"
    )


def test_cli_failure_modes_command_checks_alignment(capsys):
    """运维通道：一条命令核对清单与注册表有没有漂移。"""
    from blood_audit.cli import main

    assert main(["failure-modes", "--check"]) == 0
    output = capsys.readouterr().out
    assert "失败路径清单" in output
    assert "对齐" in output


# ---------------------------------------------------------------------------
# 三、逐条驱动的失败路径
# ---------------------------------------------------------------------------


class _FakeTransport:
    """FHIR 出站替身：按状态码或异常回话，行为与真实 httpx 一致。"""

    def __init__(self, *, status: int = 200, payload=None, text: str = "", raises=None):
        self.status = status
        self.payload = payload
        self.text = text
        self.raises = raises
        self.calls: list[str] = []

    def get(self, url, *, params=None, headers=None, timeout=10.0):
        self.calls.append(url)
        if self.raises is not None:
            raise self.raises
        return HttpResponse(status_code=self.status, payload=self.payload, text=self.text)


class _PermissionDeniedEngine:
    """只读账号被拒的替身引擎。"""

    def connect(self):
        raise RuntimeError("Access denied for user 'blood_ro' (SQLSTATE 42501)")


def _sql_engine(script: str):
    engine = create_engine("sqlite://")
    with engine.connect() as connection:
        for statement in script.split(";"):
            if statement.strip():
                connection.execute(text(statement))
        connection.commit()
    return engine


# —— ① 正式接口 FHIR ——


@pytest.mark.parametrize(
    "status,code",
    [
        (401, "E_FHIR_UNAUTHORIZED"),
        (403, "E_FHIR_FORBIDDEN"),
        (404, "E_FHIR_NOT_FOUND"),
        (409, "E_FHIR_CONFLICT"),
        (500, "E_FHIR_SERVER_ERROR"),
    ],
)
def test_fhir_status_codes_are_fixed_and_actionable(status, code):
    """FHIR 五个状态码 → 固定码 + 处置动作说清找谁。"""
    adapter = FhirAdapter(
        FhirConfig(base_url="https://fhir.example.local/fhir", token="t"),
        transport=_FakeTransport(status=status, payload={"resourceType": "OperationOutcome"}),
    )
    with pytest.raises(IngestError) as excinfo:
        adapter.fetch()
    _assert_ingest_error(excinfo.value, code)
    assert excinfo.value.value == status  # 值回显：现场看得见是哪个状态码
    row = next(r for r in failure_manifest_rows() if r["code"] == code)
    _assert_readable(row["meaning"], row["disposition"])


@pytest.mark.parametrize(
    "raises,code",
    [
        (httpx.TimeoutException("read timeout"), "E_FHIR_TIMEOUT"),
        (httpx.ConnectError("connection refused"), "E_FHIR_UNREACHABLE"),
    ],
)
def test_fhir_transport_failures_are_fixed(raises, code):
    """FHIR 超时与连不上 → 固定码。"""
    adapter = FhirAdapter(
        FhirConfig(base_url="https://fhir.example.local/fhir"),
        transport=_FakeTransport(raises=raises),
    )
    with pytest.raises(IngestError) as excinfo:
        adapter.fetch()
    _assert_ingest_error(excinfo.value, code)


def test_fhir_malformed_body_is_reported_not_swallowed():
    """FHIR 回的不是 Bundle → 固定码，不当普通错误吞掉。"""
    adapter = FhirAdapter(
        FhirConfig(base_url="https://fhir.example.local/fhir"),
        transport=_FakeTransport(status=200, payload="<html>网关错误页</html>"),
    )
    with pytest.raises(IngestError) as excinfo:
        adapter.fetch()
    _assert_ingest_error(excinfo.value, "E_FHIR_MALFORMED")


# —— ② 只读视图 SQL ——


def test_sql_unreachable_is_fixed():
    """只读视图连不上 → 固定码，并点名该看哪个环境变量。"""
    adapter = SqlAdapter(SqlConfig(dsn="sqlite:////nonexistent-dir-xyz/blood.db"))
    with pytest.raises(IngestError) as excinfo:
        adapter.fetch()
    _assert_ingest_error(excinfo.value, "E_SQL_UNREACHABLE")
    assert "BLOOD_DB_DSN" in excinfo.value.source


def test_sql_permission_denied_is_fixed():
    """只读账号被拒 → 固定码。"""
    adapter = SqlAdapter(
        SqlConfig(dsn="sqlite://"),
        mapping=load_mapping(),
        engine=_PermissionDeniedEngine(),
    )
    with pytest.raises(IngestError) as excinfo:
        adapter.fetch()
    _assert_ingest_error(excinfo.value, "E_SQL_PERMISSION_DENIED")


def test_sql_renamed_column_is_fixed():
    """视图改了列名 → 固定码，并点名对不上的那一列。"""
    renamed = """
    CREATE VIEW blood_request (
        bag_no, request_no, request_dept, priority, reason_code, emergency,
        request_at, consent_signed_at, consent_signed_by,
        indication_approved_by, indication_approved_at
    ) AS SELECT
        'BT-2026-0101', 'BL-2026-0101', '血液内科', '常规', 'I-13', 0,
        '2026-01-05 07:50', NULL, NULL, NULL, NULL;
    """
    adapter = SqlAdapter(
        SqlConfig(dsn="sqlite://"),
        mapping=load_mapping(),
        engine=_sql_engine(renamed),
    )
    with pytest.raises(IngestError) as excinfo:
        adapter.fetch()
    _assert_ingest_error(excinfo.value, "E_SQL_COLUMN_UNKNOWN")
    assert "requesting_dept" in str(excinfo.value.value)


def test_sql_missing_view_is_fixed():
    """视图不存在 → 固定码。"""
    adapter = SqlAdapter(
        SqlConfig(dsn="sqlite://"), mapping=load_mapping(), engine=create_engine("sqlite://")
    )
    with pytest.raises(IngestError) as excinfo:
        adapter.fetch()
    _assert_ingest_error(excinfo.value, "E_SQL_VIEW_MISSING")


def test_sql_non_utf8_data_is_fixed():
    """视图返回非 UTF-8 数据 → 固定码，不在受理层静默转码。"""
    script = """
    CREATE TABLE t_bad (
        bag_no TEXT, request_no TEXT, requesting_dept TEXT, priority TEXT,
        reason_code TEXT, emergency INTEGER, request_at TEXT,
        consent_signed_at TEXT, consent_signed_by TEXT,
        indication_approved_by TEXT, indication_approved_at TEXT,
        voided_at TEXT, voided_by TEXT, void_reason TEXT, duplicate_request_no TEXT
    );
    INSERT INTO t_bad VALUES (
        'BT-2026-0101', 'BL-2026-0101', CAST(x'41FF42' AS TEXT), '常规', 'I-13', 0,
        '2026-01-05 07:50', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL
    );
    CREATE VIEW blood_request (
        bag_no, request_no, requesting_dept, priority, reason_code, emergency,
        request_at, consent_signed_at, consent_signed_by,
        indication_approved_by, indication_approved_at,
        voided_at, voided_by, void_reason, duplicate_request_no
    ) AS SELECT
        bag_no, request_no, requesting_dept, priority, reason_code, emergency,
        request_at, consent_signed_at, consent_signed_by,
        indication_approved_by, indication_approved_at,
        voided_at, voided_by, void_reason, duplicate_request_no FROM t_bad;
    """
    adapter = SqlAdapter(
        SqlConfig(dsn="sqlite://"),
        mapping=load_mapping(),
        engine=_sql_engine(script),
    )
    with pytest.raises(IngestError) as excinfo:
        adapter.fetch()
    _assert_ingest_error(excinfo.value, "E_SQL_ENCODING")


def test_sql_write_statements_are_refused():
    """只读通道不写库：非 SELECT 语句在执行前就被挡下。"""
    with pytest.raises(IngestError) as excinfo:
        assert_read_only_statement("UPDATE blood_request SET priority = '急救'")
    _assert_ingest_error(excinfo.value, "E_SQL_NOT_READONLY")


# —— ③ 床旁文件投递 ——


def test_file_missing_required_column_is_fixed(tmp_path):
    """投递表缺必需列 → 固定码，并点名缺哪一列。"""
    path = tmp_path / "no_bag_no.csv"
    path.write_text(
        "床旁输血记录回传单\n"
        "血袋信息\n"
        "血型ABO,血型RhD,输血开始时间\n"
        "A,Positive,2026-01-03 09:10\n",
        encoding="utf-8",
    )
    with pytest.raises(IngestError) as excinfo:
        read_delivery_table(path)
    _assert_ingest_error(excinfo.value, "E_FILE_COLUMN_MISSING")
    assert "袋号" in str(excinfo.value.value)


def test_file_ambiguous_header_is_fixed(tmp_path):
    """多行都像字段行 → 固定码（认错一行比导不进来更糟）。"""
    path = tmp_path / "two_headers.csv"
    path.write_text(
        "袋号,血型ABO,血型RhD\n"
        "输血开始时间,输血结束时间,知情同意签署时间\n"
        "BT-2026-0001,A,Positive\n",
        encoding="utf-8",
    )
    with pytest.raises(IngestError) as excinfo:
        read_delivery_table(path)
    _assert_ingest_error(excinfo.value, "E_FILE_HEADER_AMBIGUOUS")


def test_file_unsupported_format_is_fixed(tmp_path):
    """不是 xlsx / csv → 固定码。"""
    path = tmp_path / "delivery.pdf"
    path.write_bytes(b"%PDF-1.4")
    with pytest.raises(IngestError) as excinfo:
        read_delivery_table(path)
    _assert_ingest_error(excinfo.value, "E_FILE_UNSUPPORTED_FORMAT")


def test_file_undecodable_bytes_are_fixed():
    """字节流解不出来 → 固定码，带字节位置与值回显。"""
    bad = TESTS_DIR / "fixtures" / "undecodable_delivery.csv"
    with pytest.raises(IngestError) as excinfo:
        read_delivery_table(bad)
    _assert_ingest_error(excinfo.value, "E_DECODE")
    assert excinfo.value.field_path.startswith("file.bytes[")
    assert excinfo.value.value


# —— 出站四条通道 ——


@pytest.fixture(scope="module")
def stub():
    with StubServer() as server:
        yield server


@pytest.fixture(scope="module")
def deliverer():
    return Deliverer(HttpOutboundTransport())


def _outbound_request(base: str, marker: str, *, channel: str = CHANNEL_EMR, timeout: float = 5.0):
    return OutboundRequest(
        channel=channel,
        url=f"{base}{marker}",
        method="POST",
        headers={"Content-Type": "application/json"},
        body={"bag_no": "BT-2026-0401", "writeback_type": "输后管理"},
        idempotency_key="BT-2026-0401:输后管理",
        timeout_seconds=timeout,
    )


@pytest.mark.parametrize(
    "marker,channel,code",
    [
        ("/timeout", CHANNEL_EMR, "E_OUTBOUND_TIMEOUT"),
        ("/server-error", CHANNEL_EMR, "E_OUTBOUND_SERVER_ERROR"),
        ("/client-reject", CHANNEL_EMR, "E_OUTBOUND_REJECTED"),
        ("/duplicate", CHANNEL_EMR, "E_OUTBOUND_DUPLICATE"),
        ("/rate-limited", CHANNEL_WECOM, "E_OUTBOUND_RATE_LIMITED"),
        ("/channel-removed", CHANNEL_WECOM, "E_OUTBOUND_CHANNEL_REMOVED"),
    ],
)
def test_outbound_failures_are_fixed_and_actionable(deliverer, stub, marker, channel, code):
    """出站六类失败：码固定、原因说清哪一次、处置动作说清下一步。"""
    outcome = deliverer.deliver(_outbound_request(stub.base_url, marker, channel=channel, timeout=0.3))
    assert outcome.ok is False
    assert outcome.failure is not None
    assert outcome.failure.code == code
    _assert_registered(code)
    _assert_readable(outcome.reason, outcome.disposition)


def test_outbound_unreachable_is_fixed(deliverer):
    """出站连不上 → 固定码（用保留域 .invalid，保证一定解析不出来）。"""
    outcome = deliverer.deliver(_outbound_request("http://emr.invalid", "", timeout=5.0))
    assert outcome.ok is False
    assert outcome.failure is not None
    assert outcome.failure.code == "E_OUTBOUND_UNREACHABLE"
    _assert_registered("E_OUTBOUND_UNREACHABLE")
    _assert_readable(outcome.reason, outcome.disposition)


def test_duplicate_outbound_does_not_block_closure(deliverer, stub):
    """幂等键重复 → 按「已写回」处理，不阻断闭环（口径不许被改坏）。"""
    outcome = deliverer.deliver(_outbound_request(stub.base_url, "/duplicate"))
    assert outcome.written is True
    assert outcome.blocks_closure is False


def test_admission_capacity_exceeded_is_fixed_and_explained():
    """在途超上限 → 固定码，且说清当前在途多少、上限多少、接下来找谁。"""
    gate = AdmissionGate(
        AdmissionPolicy(capacity=1, emergency_capacity=1),
        in_flight_provider=lambda: 1,
    )
    decision = gate.check_admission(
        AdmissionRequest(bag_no="BT-2026-9501", request_no="REQ-2026-9501", requesting_dept="普外科")
    )
    assert decision.admitted is False
    assert decision.code == "E_ADMISSION_CAPACITY_EXCEEDED"
    _assert_registered(decision.code)
    _assert_readable(decision.reason, _disposition_of(decision.code))


def test_emergency_admission_capacity_exceeded_is_fixed():
    """急救额度用尽 → 固定码（急救不是无限插队）。"""
    gate = AdmissionGate(
        AdmissionPolicy(capacity=10, emergency_capacity=1),
        in_flight_provider=lambda: 0,
    )
    gate.check_admission(
        AdmissionRequest(bag_no="BT-2026-9502", requesting_dept="普外科", emergency=True)
    )
    decision = gate.check_admission(
        AdmissionRequest(bag_no="BT-2026-9503", requesting_dept="普外科", emergency=True)
    )
    assert decision.admitted is False
    assert decision.code == "E_ADMISSION_EMERGENCY_CAPACITY_EXCEEDED"
    _assert_registered(decision.code)
    _assert_readable(decision.reason, _disposition_of(decision.code))


def _disposition_of(code: str) -> str:
    row = next(r for r in failure_manifest_rows() if r["code"] == code)
    return row["disposition"]


# ---------------------------------------------------------------------------
# 四、畸形输入鲁棒性（tests/stress/malformed/）
# ---------------------------------------------------------------------------


MALFORMED_FILES = sorted(path.name for path in MALFORMED_DIR.glob("*.csv"))


def test_malformed_set_covers_the_five_shapes():
    """畸形集覆盖：超长字段 / 生僻字 / 空行 / 缺列 / 重复行。"""
    assert MALFORMED_FILES == [
        "blank_lines.csv",
        "duplicate_rows.csv",
        "missing_columns.csv",
        "overlong_field.csv",
        "rare_gb18030.csv",
    ]


@pytest.mark.parametrize("name", MALFORMED_FILES)
def test_malformed_input_never_crashes_with_an_unexpected_exception(name):
    """坏数据灌进受理层：要么收下，要么抛**受理层自己的错**——不崩。"""
    path = MALFORMED_DIR / name
    try:
        chains, table = build_chains(path)
    except IngestError as exc:
        assert exc.code.startswith("E_")
        assert exc.field_path, "错误要指到字段路径"
        assert exc.message.strip()
        return
    assert isinstance(chains, list)
    assert table.encoding in {"utf-8-sig", "gb18030", "xlsx"}


def test_overlong_fields_are_kept_verbatim_not_truncated():
    """超长字段：原样保留，不截断、不改写（截断了就是静默改数据）。"""
    chains, _ = build_chains(MALFORMED_DIR / "overlong_field.csv")
    long_chain = next(chain for chain in chains if len(chain.bag_no) > 1000)
    assert len(long_chain.bag_no) == 4999  # 归一只去分隔符，长度不变
    observation = long_chain.observations[0]
    assert observation.value is not None
    assert len(observation.value) == 20000, "超长观察值被截断了"
    # 同行里正常的袋次不受影响
    assert any(chain.bag_no == "BT-2026-0902" for chain in chains)


def test_gb18030_rare_characters_are_preserved_verbatim():
    """GB18030 生僻字：按 GB18030 解码，原样保留，不静默转码不丢字。"""
    chains, table = build_chains(MALFORMED_DIR / "rare_gb18030.csv")
    assert table.encoding == "gb18030", "生僻字表没按 GB18030 解出来"
    recorders = {observation.recorder for chain in chains for observation in chain.observations}
    assert "㵘护士" in recorders
    assert "龘靐护士" in recorders
    depts = {chain.fields.get("dept") for chain in chains}
    assert "㑇疗区" in depts


def test_blank_lines_are_skipped_without_fabricating_rows():
    """空行跳过：不凭空造行，也不为纯空行记一条「没袋号」。"""
    chains, _ = build_chains(MALFORMED_DIR / "blank_lines.csv")
    assert [chain.bag_no for chain in chains] == ["BT-2026-0905", "BT-2026-0906"]
    codes = {issue.code for chain in chains for issue in chain.issues}
    assert "E_ROW_NO_BAG_NO" not in codes, "纯空行不该被记成问题行"
    # 物理行号可回溯：审核岗能翻到原表那一行
    assert chains[0].source_rows == [5]
    assert chains[1].source_rows == [8]


def test_missing_required_column_fails_with_a_readable_error():
    """缺必需列 → 硬失败，且说清缺哪一列。"""
    with pytest.raises(IngestError) as excinfo:
        read_delivery_table(MALFORMED_DIR / "missing_columns.csv")
    _assert_ingest_error(excinfo.value, "E_FILE_COLUMN_MISSING")
    assert "袋号" in str(excinfo.value.value)
    assert "袋号" in excinfo.value.expected


def test_duplicate_rows_do_not_create_a_second_chain():
    """同一袋重复投递：合成一条链，物理行号全部留痕，字段值不被改写。"""
    chains, _ = build_chains(MALFORMED_DIR / "duplicate_rows.csv")
    assert [chain.bag_no for chain in chains] == ["BT-2026-0907", "BT-2026-0908"]
    duplicate = chains[0]
    assert duplicate.source_rows == [4, 5, 6], "重复行的物理行号要全部留痕"
    assert len(duplicate.bag_no_raw) == 3
    # 字段值逐字等于第一行写的（受理层不替现场改写，也不猜）
    assert duplicate.fields["procedure_started_at"].strftime("%Y-%m-%d %H:%M") == (
        "2026-01-03 09:10"
    )


# ---------------------------------------------------------------------------
# 五、纪律：压力集不参与通过判定
# ---------------------------------------------------------------------------


def test_stress_and_gold_are_physically_separated():
    """两套数据物理分开：不许互相借用。"""
    assert GOLD_DIR.is_dir() and STRESS_DIR.is_dir()
    assert GOLD_DIR.resolve() != STRESS_DIR.resolve()
    gold_files = {path.resolve() for path in GOLD_DIR.rglob("*") if path.is_file()}
    stress_files = {path.resolve() for path in STRESS_DIR.rglob("*") if path.is_file()}
    assert not (gold_files & stress_files), "金标准与压力集里有同一个文件"


def test_stress_set_carries_no_labelled_truth():
    """压力集里不能有人工标注的答案字段——否则就是自己给自己判卷。"""
    truth_fields = ("expected_verdict", "expected_basis", "is_negative", "case_id")
    for path in STRESS_DIR.rglob("*"):
        if not path.is_file():
            continue
        text = path.read_text(encoding="utf-8", errors="ignore")
        for field in truth_fields:
            assert field not in text, f"{path.name} 里混进了标注字段 {field}"


def test_no_test_modules_are_collected_from_the_stress_set():
    """压力集里不放测试模块：它只提供数据，判定由金标准那边做。"""
    collected = sorted(path.name for path in STRESS_DIR.rglob("test_*.py"))
    assert not collected, f"压力集里不该有测试模块：{collected}"


def test_accuracy_numbers_in_reports_trace_back_to_the_gold_set():
    """报告里的准确率数字只能来自人工标注集。"""
    reports = sorted(REPORTS_DIR.glob("*.md"))
    assert reports, "reports/ 下没有报告可比对"
    for report in reports:
        text = report.read_text(encoding="utf-8")
        if any(key in text for key in ("precision", "recall", "召回率", "准确率")):
            assert "tests/gold" in text, (
                f"{report.name} 里有准确率数字却没写清数据来源（应是 tests/gold/ 人工标注集）"
            )


def test_gold_set_is_the_only_source_of_the_reported_matrix():
    """混淆矩阵报告必须写明它跑的是人工标注集，并带上夹具指纹。"""
    text = (REPORTS_DIR / "gold-matrix.md").read_text(encoding="utf-8")
    assert "tests/gold/cases.tsv" in text
    assert "sha256" in text
    assert "压力集" in text or "生成" in text, "报告要写明压力集不参与判定"


def test_stress_readme_states_the_separation_rule():
    """压力集目录自带说明：这套数据不进准确率。"""
    readme = STRESS_DIR / "README.md"
    assert readme.exists()
    text = readme.read_text(encoding="utf-8")
    assert "不参与通过判定" in text
    assert "tests/gold/" in text


def test_malformed_set_has_its_own_readme():
    """畸形集要写清每个文件在试什么，免得以后没人敢改。"""
    readme = MALFORMED_DIR / "README.md"
    assert readme.exists()
    text = readme.read_text(encoding="utf-8")
    for name in MALFORMED_FILES:
        assert name in text, f"畸形集说明里没提 {name}"


# ---------------------------------------------------------------------------
# 六、清单报告能被运维命令重新生成
# ---------------------------------------------------------------------------


def test_cli_regenerates_the_same_report():
    """同一条命令重跑，产物逐字节一致（清单是产物，不是手工维护的文档）。"""
    result = subprocess.run(
        [sys.executable, "-m", "blood_audit.cli", "failure-modes", "--check"],
        cwd=str(PROJECT_DIR),
        capture_output=True,
        text=True,
        env={"PYTHONPATH": str(PROJECT_DIR / "src"), "PATH": "/usr/bin:/bin:/usr/local/bin"},
    )
    assert result.returncode == 0, result.stderr
    assert "失败路径清单" in result.stdout
