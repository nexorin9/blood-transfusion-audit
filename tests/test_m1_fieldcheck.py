"""M1 字段级必填校验与缺失诊断。

现场只说「导入失败」是不够的。要回答的是**四件具体的事**，而且三种取数形态
（正式接口 / 只读视图 / 床旁投递表）**各答各的**：

* **缺列** —— 这一栏这个来源根本没有（床旁表本就不带「适应证判断签字」，
  那是临床侧系统的事；说成「没填」会变成天天响的假警报）；
* **值空** —— 栏在，但这一格没填；
* **类型不符** —— 栏在、值也在，但写法不对（``2026/1/3`` 不是 ISO8601 时间）；
* **单位缺失** —— 容量这一栏的单位写没写清楚（ml 与 L 混着填的来源）。

另外两条纪律：

* **按环节归集，不逐字段刷屏**：一环缺三项就归成一条，字段细节挂在下面——
  「配血：血型ABO（值空）、配血结果（类型不符）」一句话能看完；
* **错误对象统一**：每条诊断都能落成 :class:`~blood_audit.errors.IngestError`，
  带**袋号**、字段路径、期望形态、实际值回显与来源坐标（FHIR 资源 id /
  视图列名 / 投递表行号）。
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from sqlalchemy import create_engine, text

from blood_audit.chain.rules import STAGE_CHECKS
from blood_audit.errors import INGEST_ERROR_CODES, IngestError
from blood_audit.ingest.fieldcheck import (
    CODE_COLUMN_ABSENT,
    CODE_REQUIRED_MISSING,
    CODE_TYPE_MISMATCH,
    CODE_UNIT_MISSING,
    CODE_VALUE_EMPTY,
    STAGE_REQUIRED_FIELDS,
    SourceLayout,
    validate_chain,
)
from blood_audit.ingest.fieldmap import (
    ALIAS_MAP_ENV,
    BUILTIN_ALIAS_VERSION,
    clear_alias_map_cache,
    load_alias_map,
)
from blood_audit.ingest.file_adapter import build_chains, source_layout as file_layout
from blood_audit.ingest.fhir_adapter import (
    build_chains_from_resources,
    source_layout as fhir_layout,
)
from blood_audit.ingest.normalize import FHIR_EXTENSION_BASE
from blood_audit.ingest.sql_adapter import SqlAdapter, SqlConfig, load_mapping

EXT = FHIR_EXTENSION_BASE


# ---------------------------------------------------------------------------
# 小工具
# ---------------------------------------------------------------------------


def _gap(report, field: str):
    matches = [gap for gap in report.gaps if gap.field == field]
    assert matches, f"{field} 没有诊断出来；现有：{[g.field for g in report.gaps]}"
    return matches[0]


def _stage_gap(report, stage: str):
    matches = [item for item in report.stage_gaps if item.stage == stage]
    assert matches, f"{stage} 没有归集成一条"
    return matches[0]


def _write_delivery(path: Path, header: list[str], rows: list[list[str]]) -> Path:
    """写一张床旁投递表（标题行 + 分组行 + 字段行 + 数据行，同现场形态）。"""
    width = len(header)
    lines = [
        "床旁输血记录回传单" + "," * width,
        "血袋信息" + "," * width,
        ",".join(header),
    ]
    for row in rows:
        lines.append(",".join(row))
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return path


#: 一张齐备的床旁表头（够三条已知列名，表头识别认得出来）
FULL_HEADER = [
    "袋号",
    "血型ABO",
    "血型RhD",
    "容量(ml)",
    "配血结果",
    "发血时间",
    "输血开始时间",
    "输血结束时间",
    "知情同意签署时间",
    "申请单号",
    "申请科室",
]

FULL_ROW = [
    "BT-2026-0201",
    "A",
    "Positive",
    "400",
    "相合",
    "2026-01-06 09:10",
    "2026-01-06 10:20",
    "2026-01-06 11:50",
    "2026-01-06 08:00",
    "BL-2026-0201",
    "普外科",
]


def _validate_file(path: Path):
    chains, table = build_chains(path)
    layout = file_layout(table)
    return chains[0], validate_chain(chains[0], layout=layout)


# ---------------------------------------------------------------------------
# ③ 床旁文件投递：四类字段级失败
# ---------------------------------------------------------------------------


def test_file_missing_column_is_reported_as_column_absent(tmp_path):
    """这一栏这个来源根本没有 → 缺列（不是「没填」）。"""
    header = [name for name in FULL_HEADER if name not in {"申请单号", "申请科室"}]
    row = [
        value
        for name, value in zip(FULL_HEADER, FULL_ROW)
        if name not in {"申请单号", "申请科室"}
    ]
    path = _write_delivery(tmp_path / "no_request.csv", header, [row])

    chain, report = _validate_file(path)

    gap = _gap(report, "request_no")
    assert gap.code == CODE_COLUMN_ABSENT
    assert gap.stage == "用血申请"
    assert gap.field_path == "header.request_no"
    assert gap.severity == "warn"  # 这一环不由本来源作证，不据此下缺项结论
    assert "没有这一列" in gap.message
    assert "投递表" in gap.source
    # 缺列不会被当成「值空」——两码不能混
    assert not report.gaps_of(CODE_VALUE_EMPTY)


def test_file_type_mismatch_reports_expected_and_actual(tmp_path):
    """填了但写法不对 → 类型不符，期望与实得都摆出来。"""
    row = list(FULL_ROW)
    row[5] = "2026/1/6 09:10"  # 发血时间不是 ISO8601
    path = _write_delivery(tmp_path / "dirty_time.csv", FULL_HEADER, [row])

    chain, report = _validate_file(path)

    gap = _gap(report, "issued_at")
    assert gap.code == CODE_TYPE_MISMATCH
    assert gap.value == "2026/1/6 09:10"
    assert "ISO8601" in gap.expected
    assert "ISO8601" in gap.message and "2026/1/6 09:10" in gap.message
    assert gap.field_path.startswith("rows[")
    assert gap.severity == "error"


def test_file_empty_value_is_reported(tmp_path):
    """栏在、这一格空着 → 值空。"""
    row = list(FULL_ROW)
    row[4] = ""  # 配血结果没填
    path = _write_delivery(tmp_path / "empty_crossmatch.csv", FULL_HEADER, [row])

    chain, report = _validate_file(path)

    gap = _gap(report, "crossmatch_result")
    assert gap.code == CODE_VALUE_EMPTY
    assert gap.stage == "配血"
    assert gap.value == ""
    assert gap.field_path.startswith("rows[")
    assert gap.severity == "error"


def test_file_missing_unit_is_reported(tmp_path):
    """栏名没写单位（只写「容量」）→ 单位缺失。"""
    header = ["袋号", "血型ABO", "血型RhD", "容量"] + FULL_HEADER[4:]
    row = FULL_ROW[:3] + ["400"] + FULL_ROW[4:]
    path = _write_delivery(tmp_path / "no_unit.csv", header, [row])

    chain, report = _validate_file(path)

    gap = _gap(report, "volume_ml")
    assert gap.code == CODE_UNIT_MISSING
    assert gap.expected == "单位 ml"
    assert "单位没标明" in gap.message
    assert gap.severity == "error"


# ---------------------------------------------------------------------------
# ② 只读视图：四类字段级失败
# ---------------------------------------------------------------------------

MAPPING_YAML = """
version: "test-mapping-1"
views:
  blood_request:
    label: "用血申请视图"
    key: bag_no
    columns:
      bag_no:
        field: bag_no
        type: text
        required: true
      requesting_dept:
        field: requesting_dept
        type: text
        required: true
  blood_issue:
    label: "配血发血视图"
    key: bag_no
    columns:
      bag_no:
        field: bag_no
        type: text
        required: true
      abo:
        field: abo
        type: text
        required: true
      rhd:
        field: rhd
        type: text
        required: true
      volume_ml:
        field: volume_ml
        type: int
        required: false
      crossmatch_result:
        field: crossmatch_result
        type: text
        required: true
      issued_at:
        field: issued_at
        type: timestamp
        required: true
  transfusion_record:
    label: "输血记录视图"
    key: bag_no
    columns:
      bag_no:
        field: bag_no
        type: text
        required: true
      procedure_started_at:
        field: procedure_started_at
        type: timestamp
        required: true
      procedure_ended_at:
        field: procedure_ended_at
        type: timestamp
        required: false
"""

VIEWS_SQL = """
CREATE VIEW blood_request AS
  SELECT 'BT-2026-0201' AS bag_no, '普外科' AS requesting_dept;
CREATE VIEW blood_issue AS
  SELECT 'BT-2026-0201' AS bag_no, 'A' AS abo, 'Positive' AS rhd,
         400 AS volume_ml, '相合' AS crossmatch_result,
         '2026/1/6 09:10' AS issued_at;
CREATE VIEW transfusion_record AS
  SELECT 'BT-2026-0201' AS bag_no, '2026-01-06 10:20' AS procedure_started_at,
         NULL AS procedure_ended_at;
"""


def _sql_report(tmp_path):
    mapping_path = tmp_path / "mapping.yaml"
    mapping_path.write_text(MAPPING_YAML, encoding="utf-8")
    mapping = load_mapping(mapping_path)

    engine = create_engine("sqlite://")
    with engine.connect() as connection:
        for statement in VIEWS_SQL.split(";"):
            if statement.strip():
                connection.execute(text(statement))
        connection.commit()

    adapter = SqlAdapter(SqlConfig(dsn="sqlite://"), mapping=mapping, engine=engine)
    chains = adapter.fetch()
    return chains[0], validate_chain(chains[0], layout=adapter.source_layout())


def test_sql_missing_column_is_reported_as_column_absent(tmp_path):
    """映射里没声明的栏 → 缺列（来源坐标指向这个来源）。"""
    chain, report = _sql_report(tmp_path)

    gap = _gap(report, "request_no")
    assert gap.code == CODE_COLUMN_ABSENT
    assert gap.stage == "用血申请"
    assert gap.source == "只读视图"
    assert gap.field_path == "header.request_no"
    assert gap.severity == "warn"


def test_sql_type_mismatch_reports_expected_and_actual(tmp_path):
    chain, report = _sql_report(tmp_path)

    gap = _gap(report, "issued_at")
    assert gap.code == CODE_TYPE_MISMATCH
    assert gap.value == "2026/1/6 09:10"
    assert "ISO8601" in gap.expected
    assert gap.source.startswith("视图 blood_issue")


def test_sql_empty_value_is_reported(tmp_path):
    chain, report = _sql_report(tmp_path)

    # 这一版映射里 transfusion_record 只给开始时间 → 结束时间为空
    gap = _gap(report, "procedure_ended_at")
    assert gap.code == CODE_VALUE_EMPTY
    assert gap.stage == "临床输血"
    assert gap.severity == "error"


def test_sql_missing_unit_is_reported(tmp_path):
    """映射里没写 ``unit:`` → 容量这一栏单位不明。"""
    chain, report = _sql_report(tmp_path)

    gap = _gap(report, "volume_ml")
    assert gap.code == CODE_UNIT_MISSING
    assert gap.expected == "单位 ml"


def test_sql_mapping_declares_unit_so_no_unit_gap(tmp_path):
    """同一份数据，单位在映射里写明了就不再报。"""
    mapping_path = tmp_path / "mapping.yaml"
    mapping_path.write_text(
        MAPPING_YAML.replace(
            "      volume_ml:\n        field: volume_ml\n        type: int\n        required: false\n",
            "      volume_ml:\n        field: volume_ml\n        type: int\n        required: false\n        unit: ml\n",
        ),
        encoding="utf-8",
    )
    mapping = load_mapping(mapping_path)

    engine = create_engine("sqlite://")
    with engine.connect() as connection:
        for statement in VIEWS_SQL.split(";"):
            if statement.strip():
                connection.execute(text(statement))
        connection.commit()

    adapter = SqlAdapter(SqlConfig(dsn="sqlite://"), mapping=mapping, engine=engine)
    chains = adapter.fetch()
    report = validate_chain(chains[0], layout=adapter.source_layout())

    assert not report.gaps_of(CODE_UNIT_MISSING)


# ---------------------------------------------------------------------------
# ① 正式接口：四类字段级失败
# ---------------------------------------------------------------------------


def _fhir_resources(*, volume_unit: str | None = "ml", crossmatch: str = "相合"):
    quantity: dict[str, object] = {"value": 400}
    if volume_unit is not None:
        quantity["unit"] = volume_unit
    return [
        {
            "resourceType": "ServiceRequest",
            "id": "sr-1",
            "identifier": [
                {"system": f"{EXT}request-no", "value": "BL-2026-0201"}
            ],
            "authoredOn": "2026-01-06 08:00",
            "extension": [
                {"url": f"{EXT}requesting-dept", "valueString": "普外科"},
                {"url": f"{EXT}consent-signed-at", "valueDateTime": "2026-01-06 08:10"},
            ],
        },
        {
            "resourceType": "BiologicallyDerivedProduct",
            "id": "bdp-1",
            "identifier": [{"system": f"{EXT}bag-no", "value": "BT-2026-0201"}],
            "basedOn": [{"reference": "ServiceRequest/sr-1"}],
            "property": [
                {"code": {"text": "ABO"}, "valueCodeableConcept": {"text": "A"}},
                {"code": {"text": "RhD"}, "valueCodeableConcept": {"text": "Positive"}},
            ],
            "collection": {"quantity": quantity},
        },
        {
            "resourceType": "BiologicallyDerivedProductDispense",
            "id": "disp-1",
            "basedOn": [{"reference": "BiologicallyDerivedProduct/bdp-1"}],
            "extension": [
                {"url": f"{EXT}crossmatch-result", "valueString": crossmatch},
                {"url": f"{EXT}issued-at", "valueDateTime": "2026/1/6 09:10"},
            ],
        },
    ]


def _validate_fhir(resources):
    chains = build_chains_from_resources(resources)
    layout = fhir_layout(resources)
    return chains[0], validate_chain(chains[0], layout=layout)


def test_fhir_missing_column_is_reported_as_column_absent():
    """Bundle 里没有 Procedure 资源 → 临床输血那一环这一来源不作证。"""
    resources = _fhir_resources()
    chain, report = _validate_fhir(resources)

    gap = _gap(report, "procedure_started_at")
    assert gap.code == CODE_COLUMN_ABSENT
    assert gap.stage == "临床输血"
    assert gap.severity == "warn"
    assert gap.field_path == "header.procedure_started_at"


def test_fhir_type_mismatch_reports_expected_and_actual():
    resources = _fhir_resources()
    chain, report = _validate_fhir(resources)

    gap = _gap(report, "issued_at")
    assert gap.code == CODE_TYPE_MISMATCH
    assert gap.value == "2026/1/6 09:10"
    assert "ISO8601" in gap.expected
    assert gap.source.startswith("FHIR BiologicallyDerivedProduct")


def test_fhir_empty_value_is_reported():
    resources = _fhir_resources(crossmatch="")
    chain, report = _validate_fhir(resources)

    gap = _gap(report, "crossmatch_result")
    assert gap.code == CODE_VALUE_EMPTY
    assert gap.stage == "配血"


def test_fhir_missing_unit_is_reported():
    """Quantity 不带 unit → 容量这一栏单位不明。"""
    resources = _fhir_resources(volume_unit=None)
    chain, report = _validate_fhir(resources)

    gap = _gap(report, "volume_ml")
    assert gap.code == CODE_UNIT_MISSING
    assert gap.expected == "单位 ml"
    assert gap.source.startswith("FHIR BiologicallyDerivedProduct")


# ---------------------------------------------------------------------------
# 按环节归集 · 统一错误对象 · 错误码在册
# ---------------------------------------------------------------------------


def test_missing_fields_are_grouped_by_stage_not_one_error_per_field(tmp_path):
    """缺项按环节归集：一个环节一条，字段细节挂在下面。"""
    row = list(FULL_ROW)
    row[4] = ""  # 配血结果空
    path = _write_delivery(tmp_path / "grouped.csv", FULL_HEADER, [row])
    chain, report = _validate_file(path)

    stage_gap = _stage_gap(report, "配血")
    assert stage_gap.labels == ("配血结果",)
    assert stage_gap.blocking is True
    assert "「配血」缺 1 项" in stage_gap.message

    # 环节缺口条数 **少于** 字段问题条数：归集生效了
    assert len(report.stage_gaps) < len(report.gaps)
    # 缺列（warn）不单独成一条错误；只有「这一格坏了」才成错误
    blocking_stages = [item for item in report.stage_gaps if item.blocking]
    assert len(blocking_stages) == 1


def test_errors_are_ingest_errors_with_bag_no_field_path_and_value(tmp_path):
    """诊断落成统一错误对象：袋号 / 字段路径 / 期望 / 值回显 / 来源坐标。"""
    row = list(FULL_ROW)
    row[5] = "2026/1/6 09:10"
    path = _write_delivery(tmp_path / "err.csv", FULL_HEADER, [row])
    chain, report = _validate_file(path)

    errors = report.errors
    assert errors, "有问题的链必须给出错误对象"
    error = errors[0]
    assert isinstance(error, IngestError)
    assert error.code == CODE_REQUIRED_MISSING
    assert error.bag_no == "BT-2026-0201"
    assert error.field_path.startswith("stage.")
    assert "2026/1/6 09:10" in str(error.value)
    assert error.source
    assert error.to_dict()["bag_no"] == "BT-2026-0201"
    # 渲染出来能念给现场听
    assert "袋号=BT-2026-0201" in error.render()


def test_all_field_level_codes_are_registered():
    """错误码必须在册（前端、导出物、失败路径清单引用同一张表）。"""
    for code in (
        CODE_COLUMN_ABSENT,
        CODE_TYPE_MISMATCH,
        CODE_VALUE_EMPTY,
        CODE_UNIT_MISSING,
        CODE_REQUIRED_MISSING,
    ):
        assert code in INGEST_ERROR_CODES, f"{code} 没登记"
        assert INGEST_ERROR_CODES[code]["含义"]
        assert INGEST_ERROR_CODES[code]["处置"]


# ---------------------------------------------------------------------------
# 字段名兼容：映射表可配置，且记入事件链
# ---------------------------------------------------------------------------


def test_site_alias_map_is_configurable_and_folds_new_column_names(
    tmp_path, monkeypatch
):
    """院内加一条别名 → 那一栏折成规范字段名。"""
    alias_path = tmp_path / "field_aliases.yaml"
    alias_path.write_text(
        'version: "aliases-site-2"\n'
        "aliases:\n"
        "  血袋编号: bag_no\n"
        "  申请单: request_no\n",
        encoding="utf-8",
    )

    alias_map = load_alias_map(alias_path)
    assert alias_map.version == "aliases-site-2"
    assert alias_map.is_default is False
    assert alias_map.canonical("血袋编号") == "bag_no"
    assert alias_map.canonical("袋号") == "bag_no"  # 内置表仍在
    assert alias_map.folds(["血袋编号", "申请单", "袋号"]) == {
        "血袋编号": "bag_no",
        "申请单": "request_no",
        "袋号": "bag_no",
    }


def test_alias_map_pointing_at_unknown_field_is_rejected(tmp_path):
    """映射表写错字段名 → 报错，不静默把数据折到不存在的字段上。"""
    alias_path = tmp_path / "bad_aliases.yaml"
    alias_path.write_text(
        "aliases:\n  袋号: bag_noo\n", encoding="utf-8"
    )

    with pytest.raises(IngestError) as excinfo:
        load_alias_map(alias_path)
    error = excinfo.value
    assert error.code == "E_ALIAS_MAP_INVALID"
    assert "bag_noo" in str(error.value)


def test_configured_alias_map_is_recorded_in_the_event_chain(tmp_path, monkeypatch):
    """院内配了别名表 → 折列结果进事件链，事后说得清这袋从哪列来。"""
    alias_path = tmp_path / "field_aliases.yaml"
    alias_path.write_text(
        'version: "aliases-site-3"\n'
        "aliases:\n"
        "  血袋编号: bag_no\n",
        encoding="utf-8",
    )
    monkeypatch.setenv(ALIAS_MAP_ENV, str(alias_path))
    clear_alias_map_cache()

    header = ["血袋编号"] + FULL_HEADER[1:]
    row = [FULL_ROW[0]] + FULL_ROW[1:]
    path = _write_delivery(tmp_path / "aliased.csv", header, [row])

    chains, _ = build_chains(path)
    chain = chains[0]

    # 折列生效：那一栏认得出来，链上仍然是规范字段名
    assert chain.bag_no == "BT-2026-0201"
    assert chain.fields.get("bag_no") == "BT-2026-0201"

    # 留痕：事件链里有一条别名映射事件
    events = [event for event in chain.events if event.kind == "ingest.alias_map"]
    assert len(events) == 1
    detail = events[0].detail
    assert detail["alias_map_version"] == "aliases-site-3"
    assert detail["folds"]["血袋编号"] == "bag_no"
    assert detail["fold_count"] >= 1
    assert events[0].bag_no == "BT-2026-0201"


def test_builtin_alias_map_leaves_no_trace_event(tmp_path, monkeypatch):
    """内置表不刷事件（三十多条折列抄一遍只是噪声）。"""
    monkeypatch.delenv(ALIAS_MAP_ENV, raising=False)
    clear_alias_map_cache()

    path = _write_delivery(
        tmp_path / "plain.csv", FULL_HEADER, [list(FULL_ROW)]
    )
    chains, _ = build_chains(path)

    assert not [e for e in chains[0].events if e.kind == "ingest.alias_map"]
    assert load_alias_map().version == BUILTIN_ALIAS_VERSION


# ---------------------------------------------------------------------------
# 受理层口径与判定内核口径不打架
# ---------------------------------------------------------------------------


def test_judgement_stage_requirements_are_a_subset_of_ingest_requirements():
    """判定内核每个环节的必填项，受理层这一层也得盯（两套口径不许打架）。"""
    for stage, check in STAGE_CHECKS.items():
        if stage == "输血中观察":
            continue  # 观察条目不是袋链字段，另算
        required = STAGE_REQUIRED_FIELDS.get(stage, ())
        missing = [name for name in check.fields if name not in required]
        assert not missing, f"{stage} 环节：受理层没盯 {missing}"


def test_report_is_json_serialisable(tmp_path):
    """诊断结果能落盘（导出物与运行摘要共用）。"""
    row = list(FULL_ROW)
    row[4] = ""
    path = _write_delivery(tmp_path / "json.csv", FULL_HEADER, [row])
    chain, report = _validate_file(path)

    payload = json.dumps(report.to_dict(), ensure_ascii=False, sort_keys=True)
    assert "配血" in payload
    assert CODE_VALUE_EMPTY in payload
