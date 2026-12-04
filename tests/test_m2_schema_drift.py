"""M2 只读视图：列名映射与 schema drift 适配。

院内视图改列名是常态，不是异常。本轮把这件事提到**取数之前**：

* **探列**只发元数据 ``SELECT``（一条写语句都不发）；
* 拿探到的列与 ``sql_mapping.yaml`` 逐列比，列出**新增列 / 缺失列 / 类型变化
  / 疑似改名列**；
* 缺**必填列**（或必填列类型变了）→ 该视图**不予受理**，报错点名
  **缺哪一列、该向谁要、改哪个文件**，不用默认值蒙混；
* 新增列这类非阻断漂移**忽略但记账**，写一条配置漂移事件供信息科回填映射；
* 映射配置的版本号记进事件链，事后说得清「这一袋是按哪一版映射判的」。

三种漂移各有用例：改列名、改类型、删必填列；另加新增列、只读纪律与
配置版本留痕。
"""

from __future__ import annotations

from pathlib import Path

import pytest
from sqlalchemy import create_engine, event, text

from blood_audit.errors import INGEST_ERROR_CODES, IngestError
from blood_audit.ingest.schema_drift import (
    EVENT_CONFIG_DRIFT,
    EVENT_MAPPING_VERSION,
    canonical_db_type,
    detect_drift,
    probe_view_columns,
)
from blood_audit.ingest.sql_adapter import (
    SqlAdapter,
    SqlConfig,
    load_mapping,
)

FIXTURES = Path(__file__).parent / "fixtures" / "adapters"
VIEWS_SQL = FIXTURES / "sample_views.sql"

#: 视图改名后的列：新列名经**别名表**能折回同一个规范字段 → 疑似改名
RENAMED_REQUEST_VIEW = """
CREATE VIEW blood_request (
    bag_no, apply_no, requesting_dept, priority, reason_code, emergency,
    request_at, consent_signed_at, consent_signed_by,
    indication_approved_by, indication_approved_at,
    voided_at, voided_by, void_reason, duplicate_request_no
) AS SELECT
    bag_no, request_no AS apply_no, requesting_dept, priority, reason_code, emergency,
    request_at, consent_signed_at, consent_signed_by,
    indication_approved_by, indication_approved_at,
    voided_at, voided_by, void_reason, duplicate_request_no
FROM t_blood_request;
"""

#: 类型变了：配血结果列从文本列变成数字列
TYPE_CHANGED_ISSUE_VIEW = """
CREATE VIEW blood_issue (
    bag_no, product_code, abo, rhd, volume_ml, crossmatch_result,
    issued_at, issued_by, sibling_bag_no
) AS SELECT
    bag_no, product_code, abo, rhd, volume_ml, CAST(crossmatch_result AS INTEGER),
    issued_at, issued_by, sibling_bag_no
FROM t_blood_issue;
"""

#: 删必填列：发血时间这一列没了
MISSING_REQUIRED_ISSUE_VIEW = """
CREATE VIEW blood_issue (
    bag_no, product_code, abo, rhd, volume_ml, crossmatch_result,
    issued_by, sibling_bag_no
) AS SELECT
    bag_no, product_code, abo, rhd, volume_ml, crossmatch_result,
    issued_by, sibling_bag_no
FROM t_blood_issue;
"""

#: 新增列：库里多出配置没声明的一列
ADDED_COLUMN_REQUEST_VIEW = """
CREATE VIEW blood_request (
    bag_no, request_no, requesting_dept, priority, reason_code, emergency,
    request_at, consent_signed_at, consent_signed_by,
    indication_approved_by, indication_approved_at,
    voided_at, voided_by, void_reason, duplicate_request_no, blood_bank_note
) AS SELECT
    bag_no, request_no, requesting_dept, priority, reason_code, emergency,
    request_at, consent_signed_at, consent_signed_by,
    indication_approved_by, indication_approved_at,
    voided_at, voided_by, void_reason, duplicate_request_no, '样例备注'
FROM t_blood_request;
"""


def _engine(sql: str | None = None) -> object:
    engine = create_engine("sqlite://")
    script = sql if sql is not None else VIEWS_SQL.read_text(encoding="utf-8")
    with engine.connect() as connection:
        for statement in script.split(";"):
            if statement.strip():
                connection.execute(text(statement))
        connection.commit()
    return engine


def _adapter(engine: object) -> SqlAdapter:
    return SqlAdapter(
        SqlConfig(dsn="sqlite://"),
        mapping=load_mapping(),
        engine=engine,
    )


def _statements(sql: str) -> list[str]:
    return [statement.strip() for statement in sql.split(";") if statement.strip()]


def _standard_views() -> dict[str, str]:
    """从标准样例里取出三个视图的定义（视图名 → 建视图语句）。"""
    views: dict[str, str] = {}
    for statement in _statements(VIEWS_SQL.read_text(encoding="utf-8")):
        if statement.upper().startswith("CREATE VIEW"):
            views[statement.split()[2]] = statement
    return views


def _engine_with(**overrides: str) -> object:
    """标准样例的表与数据 + 被「改过」的视图定义。

    SQLite 不允许同名视图重建，所以把样例里的视图定义摘出来，按需替换。
    """
    base = [
        statement
        for statement in _statements(VIEWS_SQL.read_text(encoding="utf-8"))
        if not statement.upper().startswith("CREATE VIEW")
    ]
    views = _standard_views()
    views.update(overrides)
    engine = create_engine("sqlite://")
    with engine.connect() as connection:
        for statement in base + list(views.values()):
            connection.execute(text(statement))
        connection.commit()
    return engine


# ---------------------------------------------------------------------------
# 探列：只读
# ---------------------------------------------------------------------------


def test_probe_columns_only_issues_select_statements():
    """探列只发元数据 SELECT——一条写语句都不发。"""
    engine = _engine()
    statements: list[str] = []
    event.listen(
        engine,
        "before_cursor_execute",
        lambda conn, cursor, statement, parameters, context, executemany: statements.append(
            statement
        ),
    )
    probed = probe_view_columns(engine, "blood_request")
    assert probed, "探不到列"
    assert all(statement.strip().lower().startswith("select") for statement in statements), (
        f"探列发了非 SELECT 语句：{statements}"
    )


def test_fetch_and_probe_never_write_to_the_database():
    """探列 + 取数全程不写库（只读纪律：受理层只 SELECT）。"""
    engine = _engine()
    statements: list[str] = []
    event.listen(
        engine,
        "before_cursor_execute",
        lambda conn, cursor, statement, parameters, context, executemany: statements.append(
            statement
        ),
    )
    chains = _adapter(engine).fetch()
    assert chains
    assert statements, "没抓到语句"
    for statement in statements:
        head = statement.strip().lower().split(None, 1)[0]
        assert head == "select", f"受理层发了非只读语句：{statement[:80]}"
    for keyword in ("insert", "update", "delete", "create", "drop", "alter"):
        assert not any(keyword in statement.lower() for statement in statements)


def test_probe_columns_reads_types_from_the_view():
    """探到的列带类型：数字列与文本列分得开。"""
    probed = probe_view_columns(_engine(), "blood_issue")
    assert probed["volume_ml"].canonical_type == "int"
    assert probed["crossmatch_result"].canonical_type == "text"


# ---------------------------------------------------------------------------
# 漂移一：改列名
# ---------------------------------------------------------------------------


def test_renamed_column_is_reported_as_suspected_rename_with_action():
    """列改了名 → 报「疑似改名」，并给出改成哪个列名的动作。"""
    engine = _engine_with(blood_request=RENAMED_REQUEST_VIEW)
    reports = _adapter(engine).probe_schema(enforce=False)
    report = next(item for item in reports if item.view == "blood_request")
    renamed = report.renamed
    assert len(renamed) == 1
    assert renamed[0].column == "request_no"
    assert renamed[0].paired_column == "apply_no"
    # 建议动作里要有：旧列名、新列名、该找谁、改哪个文件
    assert "request_no" in renamed[0].suggestion
    assert "apply_no" in renamed[0].suggestion
    assert "sql_mapping.yaml" in renamed[0].suggestion
    assert "输血科台账维护人" in renamed[0].suggestion


def test_renamed_required_column_blocks_acceptance_and_names_the_column():
    """必填列改名 → 该视图不予受理，错误点名缺哪一列、该向谁要。"""
    engine = _engine_with(blood_request=RENAMED_REQUEST_VIEW)
    with pytest.raises(IngestError) as excinfo:
        _adapter(engine).fetch()
    error = excinfo.value
    assert error.code == "E_SQL_COLUMN_UNKNOWN"
    assert "request_no" in str(error.value)
    assert "apply_no" in error.message
    assert "输血科台账维护人" in error.message
    assert "sql_mapping.yaml" in error.message
    assert "sql_mapping.yaml" in error.source


# ---------------------------------------------------------------------------
# 漂移二：改类型
# ---------------------------------------------------------------------------


def test_type_changed_column_is_reported_with_expected_and_actual():
    """列还在但类型变了 → 报「配置声明什么、库里是什么」。"""
    engine = _engine_with(blood_issue=TYPE_CHANGED_ISSUE_VIEW)
    reports = _adapter(engine).probe_schema(enforce=False)
    report = next(item for item in reports if item.view == "blood_issue")
    changes = report.type_changes
    assert len(changes) == 1
    assert changes[0].column == "crossmatch_result"
    assert changes[0].expected == "text"
    assert changes[0].actual == "int"
    assert "crossmatch_result" in changes[0].suggestion
    assert "text" in changes[0].suggestion
    assert "int" in changes[0].suggestion


def test_type_changed_required_column_blocks_acceptance_with_fixed_code():
    """必填列类型变了 → 不予受理，错误码固定可断言。"""
    engine = _engine_with(blood_issue=TYPE_CHANGED_ISSUE_VIEW)
    with pytest.raises(IngestError) as excinfo:
        _adapter(engine).fetch()
    error = excinfo.value
    assert error.code == "E_SQL_COLUMN_TYPE_CHANGED"
    assert "crossmatch_result" in str(error.value)
    assert "crossmatch_result" in error.message
    assert "sql_mapping.yaml" in error.message


def test_type_changed_optional_column_is_warning_not_blocking():
    """非必填列类型变了 → 只警告，不拦受理。"""
    engine = _engine_with(
        blood_issue="""
        CREATE VIEW blood_issue (
            bag_no, product_code, abo, rhd, volume_ml, crossmatch_result,
            issued_at, issued_by, sibling_bag_no
        ) AS SELECT
            bag_no, product_code, abo, rhd, CAST(volume_ml AS TEXT),
            crossmatch_result, issued_at, issued_by, sibling_bag_no
        FROM t_blood_issue;
        """
    )
    reports = _adapter(engine).probe_schema(enforce=False)
    report = next(item for item in reports if item.view == "blood_issue")
    changes = report.type_changes
    assert [item.column for item in changes] == ["volume_ml"]
    assert changes[0].severity == "warning"
    assert not report.blocking


# ---------------------------------------------------------------------------
# 漂移三：删必填列
# ---------------------------------------------------------------------------


def test_missing_required_column_blocks_acceptance_and_says_who_to_ask():
    """必填列没了 → 该视图不予受理，点名缺哪一列、该向谁要、改哪个文件。"""
    engine = _engine_with(blood_issue=MISSING_REQUIRED_ISSUE_VIEW)
    with pytest.raises(IngestError) as excinfo:
        _adapter(engine).fetch()
    error = excinfo.value
    assert error.code == "E_SQL_COLUMN_UNKNOWN"
    assert "issued_at" in str(error.value)
    assert "issued_at" in error.message
    assert "输血科台账维护人" in error.message
    assert "sql_mapping.yaml" in error.message
    assert "不予受理" in error.message


def test_missing_required_column_keeps_structured_drift_report():
    """拒收时带一份结构化漂移清单，前端不必从文案里抠列名。"""
    engine = _engine_with(blood_issue=MISSING_REQUIRED_ISSUE_VIEW)
    with pytest.raises(IngestError) as excinfo:
        _adapter(engine).fetch()
    report = excinfo.value.report
    assert report.view == "blood_issue"
    assert [item.column for item in report.missing] == ["issued_at"]
    assert report.owner == "输血科台账维护人（信息科数据库管理员）"
    assert report.mapping_version


def test_missing_optional_column_is_warning_only():
    """非必填列没了 → 只警告，这一环少一栏作证但不拦受理。"""
    engine = _engine_with(
        blood_issue="""
        CREATE VIEW blood_issue (
            bag_no, product_code, abo, rhd, volume_ml, crossmatch_result,
            issued_at, issued_by
        ) AS SELECT
            bag_no, product_code, abo, rhd, volume_ml, crossmatch_result,
            issued_at, issued_by
        FROM t_blood_issue;
        """
    )
    reports = _adapter(engine).probe_schema(enforce=False)
    report = next(item for item in reports if item.view == "blood_issue")
    missing = report.missing
    assert [item.column for item in missing] == ["sibling_bag_no"]
    assert missing[0].severity == "warning"
    assert not report.blocking


# ---------------------------------------------------------------------------
# 漂移四：新增列——忽略但记账
# ---------------------------------------------------------------------------


def test_added_column_is_ignored_but_recorded_as_config_drift_event():
    """新增列不落袋链，但写一条配置漂移事件，供信息科回填映射。"""
    engine = _engine_with(blood_request=ADDED_COLUMN_REQUEST_VIEW)
    adapter = _adapter(engine)
    reports = adapter.probe_schema()
    report = next(item for item in reports if item.view == "blood_request")
    assert [item.column for item in report.added] == ["blood_bank_note"]
    assert report.added[0].severity == "info"
    assert "sql_mapping.yaml" in report.added[0].suggestion

    chains = adapter.fetch()
    assert chains, "新增列不该拦受理"
    drift_events = [
        event for event in chains[0].events if event.kind == EVENT_CONFIG_DRIFT
    ]
    assert drift_events, "链上没有配置漂移事件"
    detail = drift_events[0].detail
    assert detail["view"] == "blood_request"
    assert "blood_bank_note" in detail["added"]
    # 新增列不落袋链：字段里没有它
    assert "blood_bank_note" not in chains[0].fields


def test_config_drift_event_carries_no_patient_identifiers():
    """配置漂移事件只记列名与坐标，不记原始值。"""
    engine = _engine_with(blood_request=ADDED_COLUMN_REQUEST_VIEW)
    chains = _adapter(engine).fetch()
    for chain in chains:
        for record in chain.events:
            if record.kind == EVENT_CONFIG_DRIFT:
                text_blob = str(record.detail)
                assert "BT-2026-0101" not in text_blob
                assert "住院" not in text_blob


# ---------------------------------------------------------------------------
# 配置版本留痕
# ---------------------------------------------------------------------------


def test_mapping_version_is_recorded_in_the_chain_event_log():
    """这一条链是按哪一版列名映射取的 → 记在链自己的事件链里。"""
    engine = _engine()
    chains = _adapter(engine).fetch()
    assert chains
    version_events = [
        event for event in chains[0].events if event.kind == EVENT_MAPPING_VERSION
    ]
    assert version_events, "链上没有映射配置版本事件"
    detail = version_events[0].detail
    assert detail["mapping_version"] == load_mapping().version
    assert detail["view_count"] == 3
    assert detail["column_count"] > 0
    assert "blood_request" in detail["views"]


def test_each_chain_carries_its_own_mapping_version_event():
    """每条链各自带一份（事后逐袋说得清）。"""
    engine = _engine()
    chains = _adapter(engine).fetch()
    assert len(chains) >= 3
    for chain in chains:
        kinds = [event.kind for event in chain.events]
        assert EVENT_MAPPING_VERSION in kinds
        assert kinds.count(EVENT_MAPPING_VERSION) == 1


# ---------------------------------------------------------------------------
# 无漂移时不多事
# ---------------------------------------------------------------------------


def test_healthy_view_reports_no_drift_and_no_drift_event():
    """结构与配置一致 → 不报漂移，也不写漂移事件（不制造噪声）。"""
    engine = _engine()
    adapter = _adapter(engine)
    reports = adapter.probe_schema()
    assert all(not report.has_drift for report in reports)
    chains = adapter.fetch()
    assert chains
    assert not [
        event for event in chains[0].events if event.kind == EVENT_CONFIG_DRIFT
    ]


def test_canonical_db_type_is_conservative():
    """认不出来的类型归 other——宁可漏报也不添假警报。"""
    assert canonical_db_type("VARCHAR2(64)") == "text"
    assert canonical_db_type("NUMBER(10,0)") == "number"
    assert canonical_db_type("INTEGER") == "int"
    assert canonical_db_type("DATETIME") == "timestamp"
    assert canonical_db_type("BOOLEAN") == "bool"
    assert canonical_db_type("SOMETHING_WEIRD") == "other"
    assert canonical_db_type("") == "other"


def test_detect_drift_on_a_view_without_columns_is_empty():
    """没探到列时不做断言（视图可能压根不存在）。"""
    view = load_mapping().view("blood_request")
    report = detect_drift(view, {}, mapping_version="test")
    assert not report.items


# ---------------------------------------------------------------------------
# 错误码与固定口径
# ---------------------------------------------------------------------------


def test_drift_error_codes_are_registered():
    """漂移用到的错误码都在册（前端与导出物引用同一张表）。"""
    for code in (
        "E_SQL_COLUMN_UNKNOWN",
        "E_SQL_COLUMN_TYPE_CHANGED",
        "E_SQL_SCHEMA_DRIFT",
    ):
        assert code in INGEST_ERROR_CODES
        assert INGEST_ERROR_CODES[code]["处置"]


# ---------------------------------------------------------------------------
# 运维通道：一条命令查结构
# ---------------------------------------------------------------------------


def test_cli_sql_drift_reports_clean_schema(tmp_path, capsys):
    """结构与配置一致 → 命令退出码 0，说清「没差异」。"""
    import sqlite3

    from blood_audit.cli import main

    db_path = tmp_path / "blood.db"
    con = sqlite3.connect(db_path)
    for statement in _statements(VIEWS_SQL.read_text(encoding="utf-8")):
        con.execute(statement)
    con.commit()
    con.close()

    code = main(
        [
            "sql-drift",
            "--dsn",
            f"sqlite:///{db_path}",
            "--out-dir",
            str(tmp_path / "out"),
        ]
    )
    assert code == 0
    printed = capsys.readouterr().out
    assert "0 条结构差异" in printed
    assert (tmp_path / "out" / "sql-drift.json").exists()


def test_cli_sql_drift_reports_missing_column_and_exits_nonzero(tmp_path, capsys):
    """缺必填列 → 命令退出码 2，输出点名缺哪一列、该向谁要。"""
    import sqlite3

    from blood_audit.cli import main

    db_path = tmp_path / "blood.db"
    con = sqlite3.connect(db_path)
    for statement in _statements(VIEWS_SQL.read_text(encoding="utf-8")):
        if statement.upper().startswith("CREATE VIEW BLOOD_ISSUE"):
            continue
        con.execute(statement)
    con.execute(
        """
        CREATE VIEW blood_issue (
            bag_no, product_code, abo, rhd, volume_ml, crossmatch_result,
            issued_by, sibling_bag_no
        ) AS SELECT
            bag_no, product_code, abo, rhd, volume_ml, crossmatch_result,
            issued_by, sibling_bag_no
        FROM t_blood_issue
        """
    )
    con.commit()
    con.close()

    code = main(
        [
            "sql-drift",
            "--dsn",
            f"sqlite:///{db_path}",
            "--out-dir",
            str(tmp_path / "out"),
        ]
    )
    assert code == 2
    printed = capsys.readouterr().out
    assert "issued_at" in printed
    assert "输血科台账维护人" in printed
    assert "sql_mapping.yaml" in printed
