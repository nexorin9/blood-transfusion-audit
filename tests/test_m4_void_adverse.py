"""M4 两条旁路：作废分支与不良反应分支（任务 29）。

九环主线之外，链上只开两条旁路，两条都是临床上真实会发生的事。这一层管四件事：

* **作废分两类**：撤销未发血的申请 / 误发袋次作废。类别必须与链上的事实对得上
  ——已经发过血的链不能写成「撤销申请」（血已经出去了），没发过血的袋次也
  谈不上「误发」。类别选错一律被拒，**不自动改类别、不改写事实**。
* **作废不可逆**：作废后任何回传都被拒，而且**拒绝这件事要留在事件链里**——
  「作废之后还有人往这条链上回传」正是误发袋次还在床旁的信号。
* **不良反应强制开分支**：链上出现不良反应即中止常规推进，并上报输血科；
  开分支不因记录不齐而阻塞（缺项记进事件链）。
* **处置记录没填齐，分支不关闭**：发现时间 / 发现人 / 处置措施 / 处置时间 /
  转归，缺一样都不关，缺哪几样逐项列出来。
"""

from __future__ import annotations

from datetime import datetime

import pytest

from blood_audit.chain.branches import (
    ADVERSE_REPORT_DEPT,
    VOID_KIND_BAG_DISPENSED_WRONG,
    VOID_KIND_REQUEST_WITHDRAWN,
    adverse_record,
    missing_adverse_fields,
)
from blood_audit.chain.machine import (
    CHAIN_ERROR_CODES,
    EVENT_ADVERSE_CLOSED,
    EVENT_ADVERSE_DISPOSITION_RECORDED,
    EVENT_ADVERSE_HELD,
    EVENT_ADVERSE_OPENED,
    EVENT_ADVERSE_REPORTED,
    EVENT_VOIDED,
    EVENT_VOID_REJECTED,
    STATUS_ADVANCED,
    ChainMachine,
    ChainTransitionError,
    StageState,
)
from blood_audit.ingest.normalize import normalize_chain

BASE_FIELDS: dict[str, object] = {
    "bag_no": "BT-2026-0291",
    "request_no": "BL-2026-0291",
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


def events_of(chain, kind: str) -> list:
    return [event for event in chain.events if event.kind == kind]


# ---------------------------------------------------------------------------
# 作废分支：撤销未发血的申请
# ---------------------------------------------------------------------------


def test_unissued_request_can_be_withdrawn(machine: ChainMachine) -> None:
    """还没发血的申请可以撤销：链标作废，作废人 / 时间 / 理由 / 类别都留痕。"""
    chain = make_chain(issued_at=None)
    machine.start(chain)
    outcome = machine.void(
        chain,
        reason="患者改期手术，申请撤回",
        voided_by="S-0431",
        kind=VOID_KIND_REQUEST_WITHDRAWN,
        at=datetime(2026, 3, 1, 8, 50),
    )
    assert outcome.status == STATUS_ADVANCED
    assert chain.state == StageState.VOIDED
    assert chain.void_info.voided_by == "S-0431"
    assert chain.void_info.reason == "患者改期手术，申请撤回"
    assert chain.void_info.voided_at == datetime(2026, 3, 1, 8, 50)
    # 类别也留痕：事后能分清「撤销申请」与「误发作废」——两者现场含义不同
    assert chain.fields["void_kind"] == VOID_KIND_REQUEST_WITHDRAWN
    assert "撤销未发血的申请" in chain.stages[-1].note

    voided = events_of(chain, EVENT_VOIDED)
    assert len(voided) == 1
    detail = voided[0].detail
    assert detail["void_kind"] == VOID_KIND_REQUEST_WITHDRAWN
    assert detail["void_kind_label"] == "撤销未发血的申请"
    assert detail["voided_by"] == "S-0431"
    assert detail["voided_at"] == datetime(2026, 3, 1, 8, 50).isoformat(sep=" ")
    assert detail["reason"] == "患者改期手术，申请撤回"
    assert detail["had_dispense"] is False


def test_withdrawing_after_dispense_is_rejected(machine: ChainMachine) -> None:
    """已发血的链不能按「撤销未发血的申请」作废——血已经出去了。"""
    chain = make_chain()
    machine.start(chain)
    before = len(chain.events)
    with pytest.raises(ChainTransitionError) as excinfo:
        machine.void(
            chain,
            reason="不做了",
            voided_by="S-0431",
            kind=VOID_KIND_REQUEST_WITHDRAWN,
        )
    assert excinfo.value.code == "E_VOID_DISPENSED"
    # 被拒的作废**不得**把链改成作废状态，也不得留下作废事件
    assert chain.state != StageState.VOIDED
    assert not events_of(chain, EVENT_VOIDED)
    assert len(chain.events) == before


def test_wrong_void_kind_on_undispensed_chain_is_rejected(
    machine: ChainMachine,
) -> None:
    """没发过血的袋次谈不上「误发」：类别与事实对不上就拒。"""
    chain = make_chain(issued_at=None)
    machine.start(chain)
    with pytest.raises(ChainTransitionError) as excinfo:
        machine.void(
            chain,
            reason="发错了",
            voided_by="T-0001",
            kind=VOID_KIND_BAG_DISPENSED_WRONG,
        )
    assert excinfo.value.code == "E_VOID_KIND_MISMATCH"
    assert chain.state != StageState.VOIDED


def test_unknown_void_kind_is_rejected(machine: ChainMachine) -> None:
    """不认识的作废类别拒收，不静默按默认处理。"""
    chain = make_chain(issued_at=None)
    machine.start(chain)
    with pytest.raises(ChainTransitionError) as excinfo:
        machine.void(chain, reason="撤了", voided_by="S-0431", kind="whatever")
    assert excinfo.value.code == "E_VOID_KIND_UNKNOWN"
    assert excinfo.value.code in CHAIN_ERROR_CODES


def test_void_kind_inferred_when_not_given(machine: ChainMachine) -> None:
    """没指定类别时按链上事实推断，推断结果同样写进链上。"""
    chain = make_chain()
    machine.start(chain)
    machine.void(chain, reason="血袋贴错标签，发错科室", voided_by="T-0001")
    assert chain.fields["void_kind"] == VOID_KIND_BAG_DISPENSED_WRONG
    assert chain.void_info.reason == "血袋贴错标签，发错科室"


# ---------------------------------------------------------------------------
# 作废分支：误发袋次作废
# ---------------------------------------------------------------------------


def test_wrongly_dispensed_bag_can_be_voided(machine: ChainMachine) -> None:
    """误发袋次作废：血已发出，允许作废，但类别与「已发血」的事实要对上。"""
    chain = make_chain()
    machine.start(chain)
    machine.advance(chain, 2)
    outcome = machine.void(
        chain,
        reason="发错科室，召回未输",
        voided_by="T-0001",
        kind=VOID_KIND_BAG_DISPENSED_WRONG,
        at=datetime(2026, 3, 1, 9, 40),
    )
    assert outcome.status == STATUS_ADVANCED
    assert chain.state == StageState.VOIDED
    assert outcome.detail["void_kind"] == VOID_KIND_BAG_DISPENSED_WRONG
    assert outcome.detail["had_dispense"] is True
    detail = events_of(chain, EVENT_VOIDED)[0].detail
    assert detail["had_dispense"] is True
    assert detail["void_kind_label"] == "误发袋次作废"


def test_void_requires_reason_and_operator(machine: ChainMachine) -> None:
    """作废必须写明理由与作废人——没有理由的作废不予受理。"""
    chain = make_chain(issued_at=None)
    machine.start(chain)
    with pytest.raises(ChainTransitionError) as excinfo:
        machine.void(chain, reason="", voided_by="")
    assert excinfo.value.code == "E_SKIP_TRACE_MISSING"
    assert chain.state != StageState.VOIDED


def test_void_after_closure_is_rejected(machine: ChainMachine) -> None:
    """已闭环的链不能再作废：审核底稿已经出了，抹不得。"""
    chain = make_chain()
    machine.start(chain)
    for seq in range(2, 10):
        machine.advance(chain, seq)
    assert chain.state == StageState.CLOSED
    with pytest.raises(ChainTransitionError) as excinfo:
        machine.void(chain, reason="补记一条", voided_by="S-0431")
    assert excinfo.value.code == "E_VOID_AFTER_CLOSED"


def test_void_after_transfusion_is_rejected(machine: ChainMachine) -> None:
    """血已经输进患者不能作废：改走不良反应处置分支。"""
    chain = make_chain()
    machine.start(chain)
    for seq in range(2, 7):
        machine.advance(chain, seq)
    assert chain.state == StageState.TRANSFUSED
    with pytest.raises(ChainTransitionError) as excinfo:
        machine.void(chain, reason="记错了", voided_by="S-0431")
    assert excinfo.value.code == "E_VOID_AFTER_TRANSFUSION"


def test_void_is_irreversible(machine: ChainMachine) -> None:
    """作废不可逆：作废后再作废一次直接被拒。"""
    chain = make_chain(issued_at=None)
    machine.start(chain)
    machine.void(chain, reason="撤回", voided_by="S-0431")
    with pytest.raises(ChainTransitionError) as excinfo:
        machine.void(chain, reason="再撤一次", voided_by="S-0431")
    assert excinfo.value.code == "E_CHAIN_VOIDED"


# ---------------------------------------------------------------------------
# 作废不可逆：回传被拒，并且拒绝要留痕
# ---------------------------------------------------------------------------


def test_return_after_void_is_rejected_and_traced(machine: ChainMachine) -> None:
    """作废后回传被拒，且**拒绝的事实与原因留在事件链里**。"""
    chain = make_chain(issued_at=None)
    machine.start(chain)
    machine.void(
        chain,
        reason="患者改期手术，申请撤回",
        voided_by="S-0431",
        at=datetime(2026, 3, 1, 8, 50),
    )
    with pytest.raises(ChainTransitionError) as excinfo:
        machine.advance(chain, 2, at=datetime(2026, 3, 1, 9, 10))
    assert excinfo.value.code == "E_CHAIN_VOIDED"

    rejected = events_of(chain, EVENT_VOID_REJECTED)
    assert len(rejected) == 1
    detail = rejected[0].detail
    assert detail["action"] == "advance"
    assert "已作废" in detail["reason"]
    assert detail["void_kind"] == VOID_KIND_REQUEST_WITHDRAWN
    assert detail["voided_by"] == "S-0431"
    assert detail["voided_at"] == datetime(2026, 3, 1, 8, 50).isoformat(sep=" ")
    assert detail["void_reason"] == "患者改期手术，申请撤回"


def test_dispense_after_void_is_rejected_and_traced(machine: ChainMachine) -> None:
    """作废的链不能再落发血事实（此前这条路是敞着的）。"""
    chain = make_chain(issued_at=None)
    machine.start(chain)
    machine.void(chain, reason="申请撤回", voided_by="S-0431")
    with pytest.raises(ChainTransitionError) as excinfo:
        machine.record_dispense(
            chain,
            event_no="disp-9",
            issued_at=datetime(2026, 3, 1, 9, 30),
            issued_by="T-0001",
        )
    assert excinfo.value.code == "E_CHAIN_VOIDED"
    # 链上不能多出第二条发血事实
    assert not (chain.fields.get("dispense_events") or [])
    rejected = events_of(chain, EVENT_VOID_REJECTED)
    assert len(rejected) == 1
    assert rejected[0].detail["action"] == "record_dispense"


def test_adverse_branch_cannot_open_on_voided_chain(machine: ChainMachine) -> None:
    """已作废的链不能再开不良反应分支（否则等于把作废又绕回来）。"""
    chain = make_chain(issued_at=None)
    machine.start(chain)
    machine.void(chain, reason="申请撤回", voided_by="S-0431")
    with pytest.raises(ChainTransitionError) as excinfo:
        machine.open_adverse_branch(chain, reason="患者出现寒战")
    assert excinfo.value.code == "E_CHAIN_VOIDED"
    rejected = events_of(chain, EVENT_VOID_REJECTED)
    assert rejected[0].detail["action"] == "open_adverse_branch"


def test_event_chain_only_grows_after_void_rejection(machine: ChainMachine) -> None:
    """事件链只增不改：被拒的留痕是**追加**，前面的事件逐字段不变。"""
    chain = make_chain(issued_at=None)
    machine.start(chain)
    machine.void(chain, reason="申请撤回", voided_by="S-0431")
    before = [event.to_dict() for event in chain.events]
    with pytest.raises(ChainTransitionError):
        machine.advance(chain, 2)
    after = [event.to_dict() for event in chain.events]
    assert after[: len(before)] == before
    assert [event.seq for event in chain.events] == list(range(1, len(after) + 1))


# ---------------------------------------------------------------------------
# 不良反应分支
# ---------------------------------------------------------------------------


def test_adverse_event_forces_branch_and_pauses_stages(machine: ChainMachine) -> None:
    """链上出现不良反应即强制开分支，常规环节暂停。"""
    chain = make_chain(adverse_event_at="2026-03-01 11:00", adverse_event_by="N-0233")
    machine.start(chain)
    machine.advance(chain, 2)
    opened = machine.open_adverse_branch(
        chain,
        reason="患者输注中出现寒战、发热",
        subject="N-0233",
        event_type="发热反应",
        occurred_at=datetime(2026, 3, 1, 11, 0),
        reported_by="N-0233",
    )
    assert opened.status == STATUS_ADVANCED
    assert chain.state == StageState.ADVERSE_HANDLING

    with pytest.raises(ChainTransitionError) as excinfo:
        machine.advance(chain, 3)
    assert excinfo.value.code == "E_ADVERSE_OPEN"

    opened_events = events_of(chain, EVENT_ADVERSE_OPENED)
    assert len(opened_events) == 1
    detail = opened_events[0].detail
    assert detail["event_type"] == "发热反应"
    assert detail["reported_by"] == "N-0233"
    assert detail["occurred_at"] == datetime(2026, 3, 1, 11, 0).isoformat(sep=" ")


def test_adverse_branch_reports_to_blood_bank(machine: ChainMachine) -> None:
    """开分支即上报输血科：上报对象 / 上报时间 / 上报人落在链上。"""
    chain = make_chain()
    machine.start(chain)
    machine.advance(chain, 2)
    machine.open_adverse_branch(
        chain,
        reason="患者出现寒战",
        subject="N-0233",
        reported_by="N-0233",
    )
    reported = events_of(chain, EVENT_ADVERSE_REPORTED)
    assert len(reported) == 1
    detail = reported[0].detail
    assert detail["reported_to_dept"] == ADVERSE_REPORT_DEPT == "输血科"
    assert detail["reported_by"] == "N-0233"
    assert detail["reported_at"]
    # 上报这件事也落在链上，事后能查到「什么时候报的、报给谁」
    assert chain.adverse_event.reported_to_dept == "输血科"


def test_adverse_branch_opens_even_when_record_incomplete(
    machine: ChainMachine,
) -> None:
    """记录不齐**不阻塞**开分支（不良反应要先处置），缺项记进事件链。"""
    chain = make_chain()
    machine.start(chain)
    machine.advance(chain, 2)
    machine.open_adverse_branch(chain, reason="患者出现寒战", subject="N-0233")
    assert chain.state == StageState.ADVERSE_HANDLING
    detail = events_of(chain, EVENT_ADVERSE_OPENED)[0].detail
    # 发现时间 / 发现人没登记 → 缺项列出来，处置措施 / 处置时间 / 转归更没填
    assert "发现时间" in detail["missing"]
    assert "转归" in detail["missing"]


def test_adverse_branch_not_closed_without_full_disposition(
    machine: ChainMachine,
) -> None:
    """处置记录没填齐 → 分支不关闭，缺哪几样逐项列出来。"""
    chain = make_chain(adverse_event_at="2026-03-01 11:00", adverse_event_by="N-0233")
    machine.start(chain)
    machine.advance(chain, 2)
    machine.open_adverse_branch(chain, reason="患者出现寒战", subject="N-0233")

    with pytest.raises(ChainTransitionError) as excinfo:
        machine.close_adverse_branch(chain)
    assert excinfo.value.code == "E_ADVERSE_NOT_HANDLED"
    missing = excinfo.value.value
    assert isinstance(missing, list)
    assert "处置措施" in missing
    assert "转归" in missing
    # 分支没关，链还在处置中
    assert chain.state == StageState.ADVERSE_HANDLING
    # 拒绝也留痕：谁想关、缺什么
    held = events_of(chain, EVENT_ADVERSE_HELD)
    assert len(held) == 1
    assert held[0].detail["missing"] == missing


def test_adverse_branch_needs_discoverer_too(machine: ChainMachine) -> None:
    """补了措施与转归、但没有发现人 → 仍不关闭（记录缺一样都不行）。"""
    chain = make_chain(adverse_event_at="2026-03-01 11:00")
    machine.start(chain)
    machine.advance(chain, 2)
    # 开分支的人没登记（subject 留空）→ 记录里没有「发现人」这一项
    machine.open_adverse_branch(chain, reason="患者出现寒战")
    with pytest.raises(ChainTransitionError) as excinfo:
        machine.close_adverse_branch(
            chain,
            disposition_measure="停止输血、对症处理",
            disposition_at=datetime(2026, 3, 1, 12, 0),
            outcome="好转",
        )
    assert excinfo.value.code == "E_ADVERSE_NOT_HANDLED"
    assert "发现人" in excinfo.value.value
    assert chain.state == StageState.ADVERSE_HANDLING


def test_adverse_branch_closes_with_full_record_and_resumes(
    machine: ChainMachine,
) -> None:
    """处置记录五项齐 → 分支关闭，链续走主链下一环。"""
    chain = make_chain(adverse_event_at="2026-03-01 11:00", adverse_event_by="N-0233")
    machine.start(chain)
    machine.advance(chain, 2)
    machine.open_adverse_branch(
        chain,
        reason="患者出现寒战",
        subject="N-0233",
        event_type="发热反应",
    )
    closed = machine.close_adverse_branch(
        chain,
        subject="N-0233",
        disposition_measure="停止输血、报告输血科、对症处理",
        disposition_at=datetime(2026, 3, 1, 12, 0),
        outcome="好转",
    )
    assert closed.status == STATUS_ADVANCED
    assert chain.state != StageState.ADVERSE_HANDLING

    recorded = events_of(chain, EVENT_ADVERSE_DISPOSITION_RECORDED)
    assert len(recorded) == 1
    detail = recorded[0].detail
    assert detail["occurred_at"] == datetime(2026, 3, 1, 11, 0).isoformat(sep=" ")
    assert detail["reported_by"] == "N-0233"
    assert detail["disposition_measure"].startswith("停止输血")
    assert detail["disposition_at"] == datetime(2026, 3, 1, 12, 0).isoformat(sep=" ")
    assert detail["outcome"] == "好转"

    closed_events = events_of(chain, EVENT_ADVERSE_CLOSED)
    assert len(closed_events) == 1
    assert closed_events[0].detail["outcome"] == "好转"
    # 记录落在链上，导出审核底稿时能直接取
    record = adverse_record(chain)
    assert record["event_type"] == "发热反应"
    assert record["outcome"] == "好转"
    assert missing_adverse_fields(chain) == []


def test_adverse_branch_cannot_close_when_not_open(machine: ChainMachine) -> None:
    """不在处置分支上时不能关分支（免得把普通链误关）。"""
    chain = make_chain()
    machine.start(chain)
    with pytest.raises(ChainTransitionError) as excinfo:
        machine.close_adverse_branch(chain)
    assert excinfo.value.code == "E_ILLEGAL_TRANSITION"


def test_adverse_branch_cannot_be_opened_twice(machine: ChainMachine) -> None:
    """分支已开时再开一次被拒——处置分支同一袋次只开一次。"""
    chain = make_chain()
    machine.start(chain)
    machine.advance(chain, 2)
    machine.open_adverse_branch(chain, reason="患者出现寒战", subject="N-0233")
    with pytest.raises(ChainTransitionError) as excinfo:
        machine.open_adverse_branch(chain, reason="又来一次", subject="N-0233")
    assert excinfo.value.code == "E_ADVERSE_OPEN"
    assert len(events_of(chain, EVENT_ADVERSE_OPENED)) == 1
