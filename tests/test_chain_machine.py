"""M4 环节状态机：九环节配置 · 11 状态迁移 · 必审与确认点 · 幂等 · 两条分支。

这一层管的是**这条链能不能这么走**。断言三件事：

* **配置**：九环节清单来自国卫医发〔2018〕8号 十七（二）2，版本号随每次迁移
  记进事件链；配置非法（序号跳号、时限非正）拒绝装载，不静默按默认值跑。
* **迁移**：非法迁移（往回走、必审环节被跳）被拒并返回**固定错误码**；两处
  院内确认点缺任一，链**停在待确认**，不自动放行；跳环必须留痕（理由 + 审批人）。
* **幂等与分支**：重复回传只登记一次（重复事实进事件链，不是丢弃）；同袋二次
  发血被唯一键拒绝并留痕；作废后链不再推进；不良反应强制开处置分支，未填处置
  记录分支不关闭。
"""

from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path

import pytest

from blood_audit.chain.arbitration import (
    SIDE_BEDSIDE,
    SIDE_BLOOD_BANK,
    STATUS_CONFLICT,
    STATUS_RESOLVED,
    Candidate,
    ContestedItem,
    arbitrate,
)
from blood_audit.chain.deadline import evaluate_missed, remaining_seconds
from blood_audit.chain.machine import (
    CHAIN_ERROR_CODES,
    EVENT_DISPENSE_REJECTED,
    EVENT_STAGE_ADVANCED,
    EVENT_STAGE_DUPLICATE,
    EVENT_STAGE_HELD,
    EVENT_STAGE_SKIPPED,
    STATUS_ADVANCED,
    STATUS_DUPLICATE,
    STATUS_HELD,
    ChainMachine,
    ChainTransitionError,
    StageState,
    load_stage_config,
)
from blood_audit.ingest.normalize import normalize_chain

BASE_FIELDS: dict[str, object] = {
    "bag_no": "BT-2026-0201",
    "request_no": "BL-2026-0201",
    "requesting_dept": "普外科",
    "priority": "常规",
    "request_at": "2026-03-01 08:00",
    "consent_signed_at": "2026-03-01 08:20",
    "consent_signed_by": "S-0431",
    "indication_approved_at": "2026-03-01 08:40",
    "indication_approved_by": "S-0431",
    "crossmatch_result": "相合",
    "issued_at": "2026-03-01 09:10",
    "issued_by": "T-0001",
    "procedure_started_at": "2026-03-01 10:20",
    "procedure_ended_at": "2026-03-01 11:50",
    "post_management_at": "2026-03-01 13:05",
    "post_management_by": "N-0233",
    "patient_ref": "ref-4c81",
}


def make_chain(**overrides):
    """造一条统一袋链（字段形态与三种取数形态归一后的结构一致）。"""
    raw = dict(BASE_FIELDS)
    for key, value in overrides.items():
        if value is None:
            raw.pop(key, None)
        else:
            raw[key] = value
    return normalize_chain(raw, source_row=42, source_kind="bedside_delivery")


@pytest.fixture()
def machine() -> ChainMachine:
    return ChainMachine()


# ---------------------------------------------------------------------------
# 环节配置
# ---------------------------------------------------------------------------


def test_nine_stages_loaded_with_basis_and_version() -> None:
    config = load_stage_config()
    assert len(config.stages) == 9
    assert [spec.seq for spec in config.stages] == list(range(1, 10))
    assert config.version
    assert config.basis.startswith("国卫医发〔2018〕8号")
    names = [spec.stage for spec in config.stages]
    # 环节名一律用**制度原文的措辞**（国卫医发〔2018〕8号 十七（二）2：
    # 「……临床输血、输血中观察和输血后管理等环节」），导出物、界面与
    # 人工标注集的落点环节才对得上。
    assert names == [
        "用血申请",
        "输血治疗知情同意",
        "适应证判断",
        "配血",
        "取血发血",
        "临床输血",
        "输血中观察",
        "输血后管理",
        "临床用血审核",
    ]
    # 每环都带责任方、时限与必审标记；制度依据逐环标注
    for spec in config.stages:
        assert spec.role
        assert spec.deadline_minutes > 0
        assert spec.basis.startswith("国卫医发〔2018〕8号")
    assert config.by_seq(2).confirmation_point == "consent"
    assert config.by_seq(3).confirmation_point == "indication"


def test_invalid_stage_config_is_rejected(tmp_path: Path) -> None:
    bad = tmp_path / "stages.yaml"
    bad.write_text(
        "version: 'x-1'\n"
        "stages:\n"
        "  - {seq: 1, stage: 用血申请, state: 申请, role: 临床医师,\n"
        "     dept_from: request_dept, deadline_minutes: 0, required: true,\n"
        "     allow_skip: false, confirmation_point: ''}\n",
        encoding="utf-8",
    )
    with pytest.raises(ChainTransitionError) as excinfo:
        load_stage_config(bad)
    assert excinfo.value.code == "E_CHAIN_CONFIG_INVALID"
    assert "deadline_minutes" in excinfo.value.field_path


# ---------------------------------------------------------------------------
# 迁移合法性
# ---------------------------------------------------------------------------


def test_illegal_transition_backwards_is_rejected(machine: ChainMachine) -> None:
    chain = make_chain()
    machine.start(chain)
    machine.advance(chain, 2)
    with pytest.raises(ChainTransitionError) as excinfo:
        machine.advance(chain, 1)
    assert excinfo.value.code == "E_ILLEGAL_TRANSITION"
    assert "不能往回走" in excinfo.value.message


def test_required_stage_cannot_be_skipped(machine: ChainMachine) -> None:
    """适应证判断是必审环节：跳不过去（缺这一环的记录，底稿上补不回来）。"""
    chain = make_chain()
    machine.start(chain)
    machine.advance(chain, 2)
    with pytest.raises(ChainTransitionError) as excinfo:
        machine.advance(chain, 4, skip_reason="急诊先发血", skip_approved_by="科主任")
    assert excinfo.value.code == "E_SKIP_FORBIDDEN"
    assert "必审环节" in excinfo.value.message


def test_skip_without_trace_holds_at_pending_confirm(machine: ChainMachine) -> None:
    """配血允许跳，但必须留痕（理由 + 审批人）；留痕不全链停在待确认。"""
    chain = make_chain()
    machine.start(chain)
    machine.advance(chain, 2)
    machine.advance(chain, 3)
    outcome = machine.advance(chain, 5)  # 从第 3 环直接要第 5 环 = 跳过配血
    assert outcome.status == STATUS_HELD
    assert outcome.code == "E_SKIP_TRACE_MISSING"
    assert chain.state == StageState.PENDING_CONFIRM
    assert chain.stages[-1].seq == 3  # 没有往前推
    held = [event for event in chain.events if event.kind == EVENT_STAGE_HELD]
    assert held and held[-1].detail["code"] == "E_SKIP_TRACE_MISSING"
    assert held[-1].detail["skipped"] == [{"seq": 4, "stage": "配血"}]


def test_skip_with_reason_and_approver_advances(machine: ChainMachine) -> None:
    chain = make_chain()
    machine.start(chain)
    machine.advance(chain, 2)
    machine.advance(chain, 3)
    outcome = machine.skip_stage(
        chain, 5, reason="急诊先取血后补配血", approved_by="输血科主任"
    )
    assert outcome.status == STATUS_ADVANCED
    assert outcome.seq == 5
    skipped = [event for event in chain.events if event.kind == EVENT_STAGE_SKIPPED]
    assert len(skipped) == 1
    assert skipped[0].detail["skip_reason"] == "急诊先取血后补配血"
    assert skipped[0].detail["skip_approved_by"] == "输血科主任"
    # 跳环留痕写在链上节点里，导出时能点回
    node = [item for item in chain.stages if item.seq == 4][0]
    assert "跳环" in node.note
    assert "输血科主任" in node.note


def test_missing_confirmation_holds_chain(machine: ChainMachine) -> None:
    """知情同意缺签 → 链停在待确认，不自动放行后续环节。"""
    chain = make_chain(consent_signed_at=None, consent_signed_by=None)
    machine.start(chain)
    outcome = machine.advance(chain, 2)
    assert outcome.status == STATUS_ADVANCED
    assert outcome.state == StageState.PENDING_CONFIRM
    assert "待确认" in outcome.reason

    blocked = machine.advance(chain, 3)
    assert blocked.status == STATUS_HELD
    assert blocked.code == "E_CONFIRMATION_MISSING"
    assert chain.state == StageState.PENDING_CONFIRM
    assert chain.stages[-1].seq == 2  # 没有自动往前推


def test_missing_indication_signature_holds_chain(machine: ChainMachine) -> None:
    chain = make_chain(indication_approved_by=None, indication_approved_at=None)
    machine.start(chain)
    machine.advance(chain, 2)
    outcome = machine.advance(chain, 3)
    assert outcome.state == StageState.PENDING_CONFIRM
    blocked = machine.advance(chain, 4)
    assert blocked.status == STATUS_HELD
    assert blocked.code == "E_CONFIRMATION_MISSING"
    assert "适应证判断" in blocked.reason


def test_order_inversion_holds_chain(machine: ChainMachine) -> None:
    """输后管理早于输血结束 → 环节时序反转，链停住转人工。"""
    chain = make_chain(post_management_at="2026-03-01 11:00")
    machine.start(chain)
    for seq in (2, 3, 4, 5, 6, 7):
        machine.advance(chain, seq)
    outcome = machine.advance(chain, 8)
    assert outcome.status == STATUS_HELD
    assert outcome.code == "E_STAGE_ORDER_INVERTED"
    assert "时序反转" in outcome.reason


def test_config_version_is_recorded_in_event_chain(machine: ChainMachine) -> None:
    chain = make_chain()
    machine.start(chain)
    machine.advance(chain, 2)
    advanced = [event for event in chain.events if event.kind == EVENT_STAGE_ADVANCED]
    assert advanced
    assert advanced[-1].detail["config_version"] == machine.version
    # 事件链只增不改：序号连续、不重
    assert [event.seq for event in chain.events] == list(
        range(1, len(chain.events) + 1)
    )


# ---------------------------------------------------------------------------
# 幂等
# ---------------------------------------------------------------------------


def test_duplicate_return_registers_only_once(machine: ChainMachine) -> None:
    chain = make_chain()
    machine.start(chain)
    machine.advance(chain, 2)
    nodes_before = len(chain.stages)
    again = machine.advance(chain, 2)
    assert again.status == STATUS_DUPLICATE
    assert again.duplicate_count == 1
    assert len(chain.stages) == nodes_before  # 不产生第二个节点
    duplicates = [event for event in chain.events if event.kind == EVENT_STAGE_DUPLICATE]
    assert len(duplicates) == 1
    assert duplicates[0].detail["idempotency_key"] == f"{chain.bag_no}:stage:2"


def test_same_dispense_event_twice_is_idempotent(machine: ChainMachine) -> None:
    chain = make_chain()
    machine.start(chain)
    first = machine.record_dispense(
        chain, event_no="DS-2026-0101", issued_at=datetime(2026, 3, 1, 9, 10)
    )
    assert first.recorded
    second = machine.record_dispense(
        chain, event_no="DS-2026-0101", issued_at=datetime(2026, 3, 1, 9, 10)
    )
    assert second.status == STATUS_DUPLICATE
    assert len(chain.dispense.events) == 1


def test_second_dispense_of_same_bag_is_rejected_with_trace(
    machine: ChainMachine,
) -> None:
    """一袋两发：唯一键拒绝并留痕，链不自动推进。"""
    chain = make_chain()
    machine.start(chain)
    machine.record_dispense(
        chain, event_no="DS-2026-0101", issued_at=datetime(2026, 3, 1, 9, 10)
    )
    with pytest.raises(ChainTransitionError) as excinfo:
        machine.record_dispense(
            chain, event_no="DS-2026-0102", issued_at=datetime(2026, 3, 1, 9, 16)
        )
    assert excinfo.value.code == "E_DUPLICATE_DISPENSE"
    rejected = [
        event for event in chain.events if event.kind == EVENT_DISPENSE_REJECTED
    ]
    assert len(rejected) == 1
    assert rejected[0].detail["existing_event_nos"] == ["DS-2026-0101"]


# ---------------------------------------------------------------------------
# 歧义：挂起等人裁定，不猜
# ---------------------------------------------------------------------------


def test_duplicate_request_binding_is_flagged_as_ambiguity(
    machine: ChainMachine,
) -> None:
    chain = make_chain(duplicate_request_no="BL-2026-0169")
    machine.start(chain)
    items = machine.detect_ambiguity(chain)
    codes = {item.code for item in items}
    assert "E_AMBIGUOUS_REQUEST_BINDING" in codes
    assert "BL-2026-0169" in items[0].reason


def test_patient_ref_mismatch_is_flagged_as_ambiguity(machine: ChainMachine) -> None:
    chain = make_chain(request_patient_ref="ref-80c5")
    machine.start(chain)
    items = machine.detect_ambiguity(chain)
    codes = {item.code for item in items}
    assert "E_PATIENT_REF_MISMATCH" in codes


def test_two_bags_without_split_basis_is_flagged(machine: ChainMachine) -> None:
    chain = make_chain()
    machine.start(chain)
    machine.record_dispense(
        chain, event_no="DS-2026-0101", issued_at=datetime(2026, 3, 1, 9, 10)
    )
    chain.fields["dispense_events"] = [
        {"event_no": "DS-2026-0101", "issued_at": "2026-03-01 09:10"},
        {"event_no": "DS-2026-0102", "issued_at": "2026-03-01 09:16"},
    ]
    items = machine.detect_ambiguity(chain)
    codes = {item.code for item in items}
    assert "E_AMBIGUOUS_BAG_SPLIT" in codes


# ---------------------------------------------------------------------------
# 作废与不良反应分支
# ---------------------------------------------------------------------------


def test_void_stops_the_chain(machine: ChainMachine) -> None:
    chain = make_chain()
    machine.start(chain)
    machine.advance(chain, 2)
    outcome = machine.void(chain, reason="申请撤销", voided_by="S-0431")
    assert outcome.status == STATUS_ADVANCED
    assert chain.state == StageState.VOIDED
    assert chain.void_info.voided_by == "S-0431"
    assert chain.void_info.reason == "申请撤销"
    with pytest.raises(ChainTransitionError) as excinfo:
        machine.advance(chain, 3)
    assert excinfo.value.code == "E_CHAIN_VOIDED"


def test_void_requires_reason_and_operator(machine: ChainMachine) -> None:
    chain = make_chain()
    machine.start(chain)
    with pytest.raises(ChainTransitionError) as excinfo:
        machine.void(chain, reason="", voided_by="")
    assert excinfo.value.code == "E_SKIP_TRACE_MISSING"


def test_adverse_branch_opens_and_pauses_regular_stages(
    machine: ChainMachine,
) -> None:
    chain = make_chain()
    machine.start(chain)
    machine.advance(chain, 2)
    opened = machine.open_adverse_branch(chain, reason="患者出现寒战")
    assert opened.status == STATUS_ADVANCED
    assert chain.state == StageState.ADVERSE_HANDLING
    with pytest.raises(ChainTransitionError) as excinfo:
        machine.advance(chain, 3)
    assert excinfo.value.code == "E_ADVERSE_OPEN"


def test_adverse_branch_needs_disposition_to_close(machine: ChainMachine) -> None:
    # 发现时间与发现人都要在链上（发现人是「谁发现的」，没有发现人的处置记录
    # 补齐了措施与转归也不算数——审核底稿上要能查到是谁发现的）
    chain = make_chain(adverse_event_at="2026-03-01 11:00", adverse_event_by="N-0233")
    machine.start(chain)
    machine.advance(chain, 2)
    machine.open_adverse_branch(chain, reason="患者出现寒战")
    with pytest.raises(ChainTransitionError) as excinfo:
        machine.close_adverse_branch(chain)
    assert excinfo.value.code == "E_ADVERSE_NOT_HANDLED"

    chain.fields["adverse_event_measures"] = "停止输血、对症处理"
    chain.fields["adverse_event_disposition_at"] = datetime(2026, 3, 1, 12, 0)
    chain.fields["adverse_event_outcome"] = "好转"
    closed = machine.close_adverse_branch(chain)
    assert closed.status == STATUS_ADVANCED
    assert chain.state != StageState.ADVERSE_HANDLING


# ---------------------------------------------------------------------------
# 时限与漏环归属
# ---------------------------------------------------------------------------


def test_overdue_stage_is_attributed_to_dept_with_staff_unassigned(
    machine: ChainMachine,
) -> None:
    """还在链上的环节到期未回传 → 判漏环，归属到科室、**人未定**。

    口径按「这一环**什么时候做完**」判：已经按时做完的环节不算漏环
    （详见 ``tests/test_m4_deadline_kernel.py``），还在链上的才算。
    """
    chain = make_chain()
    started = datetime(2026, 3, 1, 8, 0)
    machine.start(chain, at=started)
    config = machine.config
    now = started + timedelta(hours=6)
    missed = evaluate_missed(chain, config, now=now)
    assert missed
    first = missed[0]
    assert first.seq == 1
    assert first.dept == "普外科"
    assert first.staff_id == ""  # 找不到当班人：人未定
    assert first.staff_unassigned
    assert first.overdue_seconds > 0
    assert first.config_version == config.version


def test_multiple_overdue_stages_are_not_merged(machine: ChainMachine) -> None:
    """多环节同时超时：按环节序号依次判，不合并成一条。"""
    chain = make_chain()
    started = datetime(2026, 3, 1, 8, 0)
    machine.start(chain, at=started)
    # 第 1 环 08:45 才做完（时限 08:30）→ 超时完成
    machine.advance(chain, 2, at=started + timedelta(minutes=45))
    # 第 2 环 10:00 才做完（时限 09:45）→ 超时完成
    machine.advance(chain, 3, at=started + timedelta(minutes=120))
    now = started + timedelta(hours=6)
    missed = evaluate_missed(chain, machine.config, now=now)
    assert len(missed) >= 2
    assert [item.seq for item in missed] == sorted(item.seq for item in missed)
    assert len({item.seq for item in missed}) == len(missed)


def test_deadline_is_not_reset_by_handover(machine: ChainMachine) -> None:
    """跨班交接的是责任，不是时限。"""
    chain = make_chain()
    started = datetime(2026, 3, 1, 8, 0)
    machine.start(chain, at=started)
    before = chain.stages[-1].due_at
    chain.fields["handover"] = {"from": "N-0233", "to": "N-0455", "at": started}
    assert chain.stages[-1].due_at == before
    assert remaining_seconds(chain.stages[-1], started) == 30 * 60


def test_emergency_bag_uses_shorter_deadline(machine: ChainMachine) -> None:
    chain = make_chain(priority="急救", emergency=True)
    started = datetime(2026, 3, 1, 8, 0)
    machine.start(chain, at=started)
    assert remaining_seconds(chain.stages[-1], started) == 10 * 60  # 急救 10 分钟


# ---------------------------------------------------------------------------
# 跨段口径仲裁
# ---------------------------------------------------------------------------


def test_arbitration_takes_blood_bank_before_dispense() -> None:
    item = ContestedItem(
        stage="取血发血",
        field_name="issued_at",
        blood_bank=Candidate(SIDE_BLOOD_BANK, datetime(2026, 3, 1, 9, 10), "09:10"),
        bedside=Candidate(SIDE_BEDSIDE, datetime(2026, 3, 1, 10, 20), "10:20"),
    )
    result = arbitrate(item, issued_at=datetime(2026, 3, 1, 11, 0))
    assert result.status == STATUS_RESOLVED
    assert result.chosen_side == SIDE_BLOOD_BANK
    assert result.chosen_value == "09:10"


def test_arbitration_takes_bedside_after_dispense() -> None:
    item = ContestedItem(
        stage="临床输血",
        field_name="procedure_started_at",
        blood_bank=Candidate(SIDE_BLOOD_BANK, datetime(2026, 3, 1, 12, 30), "12:30"),
        bedside=Candidate(SIDE_BEDSIDE, datetime(2026, 3, 1, 13, 20), "13:20"),
    )
    result = arbitrate(item, issued_at=datetime(2026, 3, 1, 11, 0))
    assert result.status == STATUS_RESOLVED
    assert result.chosen_side == SIDE_BEDSIDE


def test_arbitration_cross_boundary_conflicts_and_does_not_pick() -> None:
    item = ContestedItem(
        stage="取血发血",
        field_name="issued_at",
        blood_bank=Candidate(SIDE_BLOOD_BANK, datetime(2026, 3, 1, 9, 10), "09:10"),
        bedside=Candidate(SIDE_BEDSIDE, datetime(2026, 3, 1, 12, 30), "12:30"),
    )
    result = arbitrate(item, issued_at=datetime(2026, 3, 1, 11, 0))
    assert result.status == STATUS_CONFLICT
    assert result.code == "E_ARBITRATION_CONFLICT"
    assert result.chosen_side == ""  # 不自动取一边
    assert result.chosen_value is None


def test_arbitration_without_dispense_time_conflicts() -> None:
    item = ContestedItem(
        stage="配血",
        field_name="crossmatch_result",
        blood_bank=Candidate(SIDE_BLOOD_BANK, datetime(2026, 3, 1, 9, 0), "相合"),
        bedside=Candidate(SIDE_BEDSIDE, datetime(2026, 3, 1, 9, 40), "可疑"),
    )
    result = arbitrate(item, issued_at=None)
    assert result.status == STATUS_CONFLICT


# ---------------------------------------------------------------------------
# 错误码固定
# ---------------------------------------------------------------------------


def test_chain_error_codes_are_fixed() -> None:
    for code in (
        "E_CHAIN_CONFIG_INVALID",
        "E_ILLEGAL_TRANSITION",
        "E_SKIP_FORBIDDEN",
        "E_SKIP_TRACE_MISSING",
        "E_CONFIRMATION_MISSING",
        "E_STAGE_ORDER_INVERTED",
        "E_DUPLICATE_DISPENSE",
        "E_CHAIN_VOIDED",
        "E_ADVERSE_OPEN",
        "E_ADVERSE_NOT_HANDLED",
        "E_AMBIGUOUS_REQUEST_BINDING",
        "E_AMBIGUOUS_BAG_SPLIT",
        "E_PATIENT_REF_MISMATCH",
    ):
        assert code in CHAIN_ERROR_CODES
        assert CHAIN_ERROR_CODES[code]["含义"]
        assert CHAIN_ERROR_CODES[code]["处置"]
