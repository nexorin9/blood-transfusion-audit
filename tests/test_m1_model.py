"""M1 统一袋链模型：环节状态机、子结构与脱敏落库。

断言的是**可核对的约束**，不是"对象能建起来"：

* 11 个环节状态齐备，终态与待确认态各就各位；
* 七个子结构从同一份 ``fields`` 投影出来（三种取数形态的共同落点）；
* 姓名与住院号**无处可放**：模型里没有这两个字段，明细表列白名单与索引清单里
  也没有，落库前还有一道兜底断言；
* ``patient_ref`` 稳定、可核对、不碰撞。
"""

from __future__ import annotations

from datetime import datetime

import pytest

from blood_audit.ingest.normalize import CANONICAL_FIELDS, normalize_chain
from blood_audit.models import (
    IDENTIFIER_FIELDS,
    PERSISTED_CHAIN_COLUMNS,
    PERSISTED_INDEXES,
    PERSISTED_STATISTICS_KEYS,
    EventRecord,
    RedactionError,
    ResponsibleParty,
    StageNode,
    StageState,
    assert_redacted,
    make_patient_ref,
)


def _full_row() -> dict[str, object]:
    """一份三形态都会给出的同一袋血（字段名不同，值相同）。"""
    return {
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


# ---------------------------------------------------------------------------
# 环节状态机
# ---------------------------------------------------------------------------


def test_eleven_stage_states_are_defined():
    assert len(StageState) == 11
    labels = StageState.values()
    for expected in (
        "申请",
        "待确认",
        "审批",
        "配血",
        "取血发血",
        "临床输血",
        "输中观察",
        "输后管理",
        "不良反应处置中",
        "已闭环",
        "已作废",
    ):
        assert expected in labels
    assert StageState.CLOSED.is_terminal
    assert StageState.VOIDED.is_terminal
    assert not StageState.REQUESTED.is_terminal


def test_stage_node_carries_responsible_party_and_anchor():
    node = StageNode(
        seq=2,
        stage="审批",
        state=StageState.PENDING_CONFIRM,
        responsible=ResponsibleParty(staff_id="S-0431", dept="血液内科", shift="白班"),
        idempotency_key="BT-2026-0101#2",
        source_anchor="投递表第 42 行 · 知情同意签署时间",
    )
    payload = node.to_dict()
    assert payload["state"] == "待确认"
    assert payload["responsible"]["staff_id"] == "S-0431"
    assert payload["responsible"]["dept"] == "血液内科"
    assert payload["idempotency_key"] == "BT-2026-0101#2"
    assert "第 42 行" in payload["source_anchor"]


def test_event_record_only_keeps_coordinates_not_values():
    event = EventRecord(
        seq=7,
        kind="环节推进",
        bag_no="BT-2026-0101",
        at=datetime(2026, 1, 5, 9, 10),
        subject="S-0102",
        source_hash="9f2c",
        field_path="rows[42].issued_at",
    )
    payload = event.to_dict()
    assert payload["seq"] == 7
    assert payload["field_path"] == "rows[42].issued_at"
    assert "value" not in payload  # 只存坐标，不存原始值


# ---------------------------------------------------------------------------
# 七个子结构
# ---------------------------------------------------------------------------


def test_substructures_are_projected_from_one_field_set():
    chain = normalize_chain(_full_row(), source_kind="sql")
    assert chain.bag.unit_number == "BT-2026-0101"
    assert chain.bag.abo == "A"
    assert chain.bag.rhd == "Positive"
    assert chain.bag.collection_volume == 400
    assert chain.request.request_no == "BL-2026-0101"
    assert chain.request.requesting_dept == "血液内科"
    assert chain.request.priority == "常规"
    assert chain.consent.signed_by == "S-0431"
    assert chain.consent.signed_at is not None
    assert chain.indication.approved_by == "S-0431"
    assert chain.dispense.crossmatch_result == "相合"
    assert chain.dispense.issued_at is not None
    assert chain.procedure.started_at is not None
    assert chain.procedure.ended_at is not None
    assert chain.adverse_event.occurred_at is None


# ---------------------------------------------------------------------------
# 脱敏
# ---------------------------------------------------------------------------


def test_patient_ref_is_stable_and_keeps_last_four_digits():
    first = make_patient_ref("ZY20260315", salt="salt-a")
    second = make_patient_ref("ZY20260315", salt="salt-a")
    assert first == second
    assert first.startswith("0315-")
    # 不同住院号不碰撞
    assert make_patient_ref("ZY20260316", salt="salt-a") != first
    # 换盐后哈希变化（盐必须固定）
    assert make_patient_ref("ZY20260315", salt="salt-b") != first


def test_name_and_admission_number_never_reach_the_chain():
    chain = normalize_chain(
        {**_full_row(), "患者姓名": "张三", "住院号": "ZY20260315"},
        source_kind="delivery",
    )
    # 模型里根本没有放它们的字段
    assert "患者姓名" not in chain.fields
    assert "住院号" not in chain.fields
    assert not hasattr(chain, "patient_name")
    assert not hasattr(chain, "admission_no")
    # 只剩脱敏标识
    assert chain.patient_ref and chain.patient_ref.startswith("0315-")
    assert "张三" not in str(chain.to_dict())


def test_persisted_columns_and_indexes_carry_no_patient_identifier():
    assert not (set(PERSISTED_CHAIN_COLUMNS) & IDENTIFIER_FIELDS)
    for name, columns in PERSISTED_INDEXES:
        assert not (set(columns) & IDENTIFIER_FIELDS), f"索引 {name} 建在了患者标识上"
    assert "patient_ref" in PERSISTED_CHAIN_COLUMNS


def test_statistics_keys_aggregate_by_dept_and_stage_only():
    """统计口径只回答"哪个科室哪一环容易掉"，不回答"哪一袋血的哪位患者"。"""
    assert not (set(PERSISTED_STATISTICS_KEYS) & IDENTIFIER_FIELDS)
    assert "bag_no" not in PERSISTED_STATISTICS_KEYS
    assert "patient_ref" not in PERSISTED_STATISTICS_KEYS
    assert {"requesting_dept", "stage"} <= set(PERSISTED_STATISTICS_KEYS)


def test_persisted_row_has_no_patient_identifier():
    chain = normalize_chain(
        {**_full_row(), "患者姓名": "张三", "住院号": "ZY20260315"},
        source_kind="delivery",
    )
    row = chain.to_persisted_dict()
    assert set(row) == set(PERSISTED_CHAIN_COLUMNS)
    assert "张三" not in str(row)
    assert "ZY20260315" not in str(row)
    assert row["patient_ref"].startswith("0315-")


def test_assert_redacted_blocks_identifier_fields():
    with pytest.raises(RedactionError):
        assert_redacted({"bag_no": "BT-1", "住院号": "ZY20260315"})
    with pytest.raises(RedactionError):
        assert_redacted({"chains": [{"患者姓名": "张三"}]})
    assert_redacted({"bag_no": "BT-1", "patient_ref": "0315-abc"})


def test_chain_dump_fails_loudly_if_identifier_leaks_into_fields():
    chain = normalize_chain(_full_row(), source_kind="sql")
    chain.fields["患者姓名"] = "张三"  # 模拟有人绕过受理层直接塞字段
    with pytest.raises(RedactionError):
        chain.to_dict()


# ---------------------------------------------------------------------------
# 与金标准夹具对齐（夹具是 truth，模型向它靠）
# ---------------------------------------------------------------------------

#: 夹具里的结构性键（不落字段，只作坐标或容器）
GOLD_STRUCTURAL_KEYS = {"record_ref", "observations", "bag_no_raw"}


def _gold_cases():
    import sys
    from pathlib import Path

    sys.path.insert(0, str(Path(__file__).parent))
    from gold_loader import load_gold_cases

    return load_gold_cases()


def test_every_gold_fixture_field_is_known_to_the_model():
    """夹具里出现的每个字段，模型都接得住（键名向夹具对齐）。"""
    known = set(CANONICAL_FIELDS) | GOLD_STRUCTURAL_KEYS
    unknown: dict[str, int] = {}
    for case in _gold_cases():
        for key in case.chain:
            if key in known:
                continue
            unknown[key] = unknown.get(key, 0) + 1
    assert unknown == {}, f"夹具里有模型不认识的字段：{unknown}"


def test_gold_chains_survive_the_model_without_leaking_identifiers():
    for case in _gold_cases():
        chain = case.to_bag_chain()
        payload = chain.to_dict()  # 脱敏兜底断言在 to_dict 里
        assert payload["bag_no"] == case.chain["bag_no"]
        row = chain.to_persisted_dict()
        assert row["bag_no"] == case.chain["bag_no"]


def test_adverse_event_object_drives_the_disposition_branch():
    """不良反应：处置记录空白 → 分支不关闭（R4）。"""
    case = next(c for c in _gold_cases() if "adverse_event" in c.chain)
    chain = case.to_bag_chain()
    assert chain.adverse_event.event_type == "输血后发热"
    assert chain.adverse_event.occurred_at is not None
    assert chain.adverse_event.reported_to_dept == "输血科"
    assert chain.adverse_event.disposition_measure == ""
    assert chain.adverse_event.handled is False


def test_two_dispense_events_are_both_kept():
    """一袋两发：同一袋号两条发血事件，第二条的时间可点。"""
    case = next(c for c in _gold_cases() if c.chain.get("dispense_events"))
    chain = case.to_bag_chain()
    assert len(chain.dispense.events) == 2
    assert chain.dispense.events[0].event_no != chain.dispense.events[1].event_no
    assert chain.dispense.duplicate_issued_at == chain.dispense.events[1].issued_at
    assert chain.to_persisted_dict()["dispense_event_count"] == 2


def test_void_handover_skip_and_abo_land_in_the_model():
    void_case = next(c for c in _gold_cases() if "voided_at" in c.chain)
    void_chain = void_case.to_bag_chain()
    assert void_chain.void_info.voided_at is not None
    assert void_chain.void_info.voided_by == "T-0077"
    assert void_chain.void_info.reason

    handover_case = next(c for c in _gold_cases() if "handover" in c.chain)
    handover_chain = handover_case.to_bag_chain()
    assert handover_chain.handover.from_staff == "N-0233"
    assert handover_chain.handover.to_staff == "N-0455"
    assert handover_chain.handover.at is not None

    skip_case = next(c for c in _gold_cases() if "skip_reason" in c.chain)
    skip_chain = skip_case.to_bag_chain()
    assert skip_chain.skip.complete is True  # 理由与审批人都在，跳环成立

    abo_case = next(c for c in _gold_cases() if "requested_abo" in c.chain)
    abo_chain = abo_case.to_bag_chain()
    assert abo_chain.request.requested_abo == "O"
    assert abo_chain.bag.abo == "A"  # 只比对不判定


def test_per_segment_patient_refs_are_carried_for_arbitration():
    case = next(c for c in _gold_cases() if "request_patient_ref" in c.chain)
    chain = case.to_bag_chain()
    assert chain.request.patient_ref != chain.patient_ref  # 同袋两套患者 → 待裁定
