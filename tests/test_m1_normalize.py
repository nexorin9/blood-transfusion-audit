"""M1 统一编解码：三种取数形态 → 同一个内部结构。

这是受理层的核心承诺：**同一袋血，从 FHIR 资源来、从只读视图行来、从床旁投递
表来，落下来的袋链必须逐字段相等**。三个形态的字段名长得完全不一样（FHIR 是
嵌套资源 + 扩展，视图是一行扁平的列，投递表是中文表头），值是一样的。

另外两条纪律：

* **解码失败**带字段路径与值回显（不是一句"导入失败"）；
* **值脏不静默纠正**——原值留着、问题进清单、解析值置空。
"""

from __future__ import annotations

from pathlib import Path

import pytest

from blood_audit.errors import DecodeError
from blood_audit.ingest.normalize import (
    FHIR_EXTENSION_BASE,
    canonical_name,
    decode_text,
    merge_flat,
    normalize_bdp,
    normalize_chain,
    normalize_procedure,
    normalize_service_request,
)

FIXTURES = Path(__file__).parent / "fixtures"
UNDECODABLE = FIXTURES / "undecodable_delivery.csv"

# --- ② 只读视图：一行扁平的列 -----------------------------------------------
SQL_ROW = {
    "bag_no": "BT-2026-0101",
    "product_code": "E-1234-5678-9012",
    "abo": "A",
    "rhd": "Positive",
    "volume_ml": 400,
    "request_no": "BL-2026-0101",
    "requesting_dept": "血液内科",
    "priority": "常规",
    "reason_code": "I-13",
    "emergency": False,
    "request_at": "2026-01-05 07:50",
    "consent_signed_at": "2026-01-05 08:00",
    "consent_signed_by": "S-0431",
    "indication_approved_by": "S-0431",
    "indication_approved_at": "2026-01-05 08:40",
    "crossmatch_result": "相合",
    "issued_at": "2026-01-05 09:10",
    "issued_by": "S-0102",
    "procedure_started_at": "2026-01-05 10:20",
    "procedure_ended_at": "2026-01-05 11:50",
    "procedure_performed_by": "N-0233",
    "post_management_at": "2026-01-05 13:05",
    "post_management_by": "N-0233",
}

# --- ③ 床旁投递表：中文表头 -------------------------------------------------
DELIVERY_ROW = {
    "袋号": "BT-2026-0101",
    "产品编码": "E-1234-5678-9012",
    "血型ABO": "A",
    "血型RhD": "Positive",
    "容量(ml)": "400",
    "申请单号": "BL-2026-0101",
    "申请科室": "血液内科",
    "优先级": "常规",
    "适应证码": "I-13",
    "急救标志": "否",
    "申请时间": "2026-01-05 07:50",
    "知情同意签署时间": "2026-01-05 08:00",
    "知情同意签署人": "S-0431",
    "适应证判断签字": "S-0431",
    "适应证判断时间": "2026-01-05 08:40",
    "配血结果": "相合",
    "发血时间": "2026-01-05 09:10",
    "发血人": "S-0102",
    "输血开始时间": "2026-01-05 10:20",
    "输血结束时间": "2026-01-05 11:50",
    "输血执行人": "N-0233",
    "输后管理时间": "2026-01-05 13:05",
    "输后管理人": "N-0233",
}

# --- ① FHIR 正式接口：嵌套资源 + 本院扩展 ---------------------------------
SERVICE_REQUEST = {
    "resourceType": "ServiceRequest",
    "identifier": [{"system": "http://blood-audit.local/request-no", "value": "BL-2026-0101"}],
    "status": "active",
    "priority": "常规",
    "reasonCode": "I-13",
    "authoredOn": "2026-01-05 07:50",
    "requester": {"display": "血液内科"},
    "extension": [
        {"url": FHIR_EXTENSION_BASE + "requesting-dept", "valueString": "血液内科"},
        {"url": FHIR_EXTENSION_BASE + "emergency", "valueBoolean": False},
    ],
}

BIOLOGICALLY_DERIVED_PRODUCT = {
    "resourceType": "BiologicallyDerivedProduct",
    "identifier": [{"system": "http://blood-audit.local/bag-no", "value": "BT-2026-0101"}],
    "productCode": {"text": "E-1234-5678-9012"},
    "property": [
        {"code": {"text": "ABO"}, "valueCodeableConcept": {"text": "A"}},
        {"code": {"text": "RhD"}, "valueCodeableConcept": {"text": "Positive"}},
    ],
    "collection": {"quantity": {"value": 400}},
    "extension": [
        {"url": FHIR_EXTENSION_BASE + "consent-signed-at", "valueDateTime": "2026-01-05 08:00"},
        {"url": FHIR_EXTENSION_BASE + "consent-signed-by", "valueString": "S-0431"},
        {"url": FHIR_EXTENSION_BASE + "indication-approved-by", "valueString": "S-0431"},
        {"url": FHIR_EXTENSION_BASE + "indication-approved-at", "valueDateTime": "2026-01-05 08:40"},
        {"url": FHIR_EXTENSION_BASE + "crossmatch-result", "valueString": "相合"},
        {"url": FHIR_EXTENSION_BASE + "issued-at", "valueDateTime": "2026-01-05 09:10"},
        {"url": FHIR_EXTENSION_BASE + "issued-by", "valueString": "S-0102"},
        {"url": FHIR_EXTENSION_BASE + "post-management-at", "valueDateTime": "2026-01-05 13:05"},
        {"url": FHIR_EXTENSION_BASE + "post-management-by", "valueString": "N-0233"},
    ],
}

PROCEDURE = {
    "resourceType": "Procedure",
    "performedPeriod": {"start": "2026-01-05 10:20", "end": "2026-01-05 11:50"},
    "performer": [{"actor": {"display": "N-0233"}}],
}


def _fhir_flat() -> dict[str, object]:
    return merge_flat(
        normalize_service_request(SERVICE_REQUEST),
        normalize_bdp(BIOLOGICALLY_DERIVED_PRODUCT),
        normalize_procedure(PROCEDURE),
    )


def test_three_ingest_shapes_produce_the_same_internal_structure():
    """同一袋血，三条取数路径 → 逐字段相等的袋链。"""
    from_sql = normalize_chain(SQL_ROW, source_kind="sql")
    from_delivery = normalize_chain(DELIVERY_ROW, source_kind="delivery")
    from_fhir = normalize_chain(_fhir_flat(), source_kind="fhir")

    assert from_sql.fields == from_delivery.fields
    assert from_sql.fields == from_fhir.fields
    assert from_sql.bag == from_delivery.bag == from_fhir.bag
    assert from_sql.request == from_delivery.request == from_fhir.request
    assert from_sql.consent == from_delivery.consent == from_fhir.consent
    assert from_sql.dispense == from_delivery.dispense == from_fhir.dispense
    assert from_sql.procedure == from_delivery.procedure == from_fhir.procedure
    assert from_sql.bag_no == from_delivery.bag_no == from_fhir.bag_no == "BT-2026-0101"


def test_aliases_fold_into_one_vocabulary():
    assert canonical_name("袋号") == "bag_no"
    assert canonical_name("血袋号") == "bag_no"
    assert canonical_name("unit_number") == "bag_no"
    assert canonical_name("blood_no") == "bag_no"
    assert canonical_name("Bag_No") == "bag_no"
    assert canonical_name("知情同意签署时间") == "consent_signed_at"
    assert canonical_name("不认识的一栏") == "不认识的一栏"  # 认不出不猜


def test_unknown_columns_are_kept_not_dropped():
    chain = normalize_chain({**SQL_ROW, "备用备注": "留观"})
    assert chain.fields["备用备注"] == "留观"


def test_dirty_value_is_reported_not_silently_corrected():
    chain = normalize_chain({**SQL_ROW, "issued_at": "2026/1/3 14:00"})
    assert chain.fields.get("issued_at") is None  # 不静默纠正
    assert chain.fields_raw["issued_at"] == "2026/1/3 14:00"  # 原值留着
    issues = [i for i in chain.issues if i.code == "E_VALUE_FORMAT"]
    assert issues, "脏值必须进问题清单"
    assert issues[0].value == "2026/1/3 14:00"
    assert issues[0].expected and "ISO8601" in issues[0].expected


def test_undecodable_bytes_raise_with_field_path_and_value():
    with pytest.raises(DecodeError) as excinfo:
        decode_text(
            UNDECODABLE.read_bytes(),
            source=UNDECODABLE.name,
            target_type="bedside_delivery_table",
            label="投递表",
        )
    error = excinfo.value
    assert error.code == "E_DECODE"
    assert error.field_path.startswith("file.bytes[")
    assert error.value  # 值回显不能为空
    assert error.target_type == "bedside_delivery_table"
    assert "投递表" in error.message


def test_merge_flat_keeps_first_value_and_skips_blanks():
    merged = merge_flat({"a": "1", "b": ""}, {"a": "2", "c": "3"})
    assert merged == {"a": "1", "c": "3"}
