"""M4 跨段口径仲裁与歧义挂起到人工裁定。

血库与床旁两套记录对不上时，**系统不替人挑一边**。这一层断言四件事：

* **发血前取血库**、**发血后取床旁**——边界清楚时按边界取，并写回链上；
* **跨界冲突挂起**：两条记录跨在发血时间两侧 → 这一环**不推进**，链上标
  「待裁定」，裁定请求带着责任科室落进台账；
* **裁定后解除**：人工裁定把选中的那一份写回链上，记裁定人、时间与理由，
  冲突解除，链继续往前走。

外加两条工程约束：**同一条冲突不重复开裁定请求**、**同一条冲突不重复裁定**
（重复裁定会被拒），以及**裁定必须写理由**（只有结论没有理由的裁定，事后
没法复核，接口直接拒收）。
"""

from __future__ import annotations

from datetime import datetime
from pathlib import Path

import pytest

from blood_audit.chain import ChainMachine, load_stage_config
from blood_audit.chain.adjudication import (
    ADJUDICATION_CODES,
    SIDE_BEDSIDE,
    SIDE_BLOOD_BANK,
    AdjudicationError,
    AdjudicationLedger,
    apply_choice,
    arbitrate_chain,
    build_contested_items,
    collect_cross_records,
)
from blood_audit.chain.arbitration import STATUS_CONFLICT
from blood_audit.ingest.normalize import normalize_chain
from blood_audit.outbound import Deliverer, HttpOutboundTransport
from blood_audit.routing import Dispatcher, default_registry, load_route_table
from blood_audit.stream import (
    KIND_ARBITRATION_APPLIED,
    KIND_ARBITRATION_REQUESTED,
    KIND_ARBITRATION_RESOLVED,
)
from blood_audit.wiring import ChainWiring

NOW = datetime(2026, 3, 1, 14, 0)

#: 发血时间——**跨段口径仲裁的分界**
ISSUED_AT = datetime(2026, 3, 1, 9, 10)

BASE_FIELDS: dict[str, object] = {
    "bag_no": "BT-2026-0701",
    "request_no": "BL-2026-0701",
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
}


def make_chain(**overrides):
    raw = dict(BASE_FIELDS)
    for key, value in overrides.items():
        if value is None:
            raw.pop(key, None)
        else:
            raw[key] = value
    return normalize_chain(raw, source_row=42, source_kind="bedside_delivery")


def cross(field_path: str, side: str, at: str, value: str = "", anchor: str = "") -> dict:
    """造一条跨段记录（血库侧或床旁侧各一份）。"""
    return {
        "field_path": field_path,
        "side": side,
        "at": at,
        "value": value or at,
        "source_anchor": anchor or f"视图 {side} · {field_path}",
    }


@pytest.fixture()
def registry():
    return default_registry()


@pytest.fixture()
def wiring(registry) -> ChainWiring:
    return ChainWiring(
        machine=ChainMachine(load_stage_config()),
        dispatcher=Dispatcher(registry, load_route_table()),
        registry=registry,
        deliverer=Deliverer(HttpOutboundTransport()),
        emr_base_url="",
        emr_token="test-token",
        sentinel_threshold=3,
    )


def drive_to(chain, wiring: ChainWiring, target_seq: int) -> None:
    """把链一路推进到第 ``target_seq`` 环（经接线层，路上该派发就派发）。"""
    for seq in range(1, target_seq + 1):
        wiring.advance(chain, seq, at=NOW, subject="S-0431")


# ---------------------------------------------------------------------------
# 仲裁口径：发血前取血库、发血后取床旁
# ---------------------------------------------------------------------------


def test_before_issue_time_takes_the_blood_bank_side() -> None:
    """两条记录都在发血时间之前 → 以血库为准（发血前发生的事血库说了算）。"""
    chain = make_chain()
    chain.fields["cross_records"] = [
        cross("procedure_started_at", SIDE_BLOOD_BANK, "2026-03-01 08:50"),
        cross("procedure_started_at", SIDE_BEDSIDE, "2026-03-01 08:55"),
    ]

    report = arbitrate_chain(chain)

    assert report.has_conflicts is False
    assert len(report.applied) == 1
    applied = report.applied[0]
    assert applied["chosen_side"] == SIDE_BLOOD_BANK
    assert applied["dropped_side"] == SIDE_BEDSIDE
    # 取边的那一份**写回链上**了
    assert chain.procedure.started_at == datetime(2026, 3, 1, 8, 50)


def test_after_issue_time_takes_the_bedside_side() -> None:
    """两条记录都在发血时间之后 → 以床旁为准（东西到床旁后床旁记的是执行）。"""
    chain = make_chain()
    chain.fields["cross_records"] = [
        cross("procedure_started_at", SIDE_BLOOD_BANK, "2026-03-01 10:30"),
        cross("procedure_started_at", SIDE_BEDSIDE, "2026-03-01 10:40"),
    ]

    report = arbitrate_chain(chain)

    assert report.has_conflicts is False
    assert report.applied[0]["chosen_side"] == SIDE_BEDSIDE
    assert chain.procedure.started_at == datetime(2026, 3, 1, 10, 40)


def test_two_sides_within_tolerance_are_the_same_event() -> None:
    """时间差在容差内（5 分钟）→ 视为同一事件，不判冲突。"""
    chain = make_chain()
    chain.fields["cross_records"] = [
        cross("procedure_started_at", SIDE_BLOOD_BANK, "2026-03-01 10:20"),
        cross("procedure_started_at", SIDE_BEDSIDE, "2026-03-01 10:23"),
    ]

    report = arbitrate_chain(chain)

    assert report.has_conflicts is False
    assert len(report.applied) == 1


def test_single_side_record_needs_no_arbitration() -> None:
    """只有一侧有记录 → 无须仲裁，取那侧。"""
    chain = make_chain()
    chain.fields["cross_records"] = [
        cross("procedure_ended_at", SIDE_BEDSIDE, "2026-03-01 11:50"),
    ]

    report = arbitrate_chain(chain)

    assert report.has_conflicts is False
    assert report.applied[0]["chosen_side"] == SIDE_BEDSIDE


# ---------------------------------------------------------------------------
# 跨界冲突：挂起等人裁定
# ---------------------------------------------------------------------------


def test_cross_boundary_conflict_is_not_guessed() -> None:
    """跨在发血时间两侧 → 判冲突，**不自动取一边**，也不写回链上。"""
    chain = make_chain()
    chain.fields["cross_records"] = [
        cross("procedure_started_at", SIDE_BLOOD_BANK, "2026-03-01 08:50"),
        cross("procedure_started_at", SIDE_BEDSIDE, "2026-03-01 10:40"),
    ]
    before = chain.procedure.started_at

    report = arbitrate_chain(chain)

    assert report.has_conflicts is True
    assert len(report.conflicts) == 1
    assert report.conflicts[0].status == STATUS_CONFLICT
    assert report.applied == []
    # **没写回**：值还是原来那个，系统没替人选边
    assert chain.procedure.started_at == before


def test_conflict_opens_one_request_for_the_responsible_dept(wiring: ChainWiring) -> None:
    """冲突 → 开一条待裁定请求，**带着责任科室**落进台账。"""
    chain = make_chain()
    chain.fields["cross_records"] = [
        cross("procedure_started_at", SIDE_BLOOD_BANK, "2026-03-01 08:50"),
        cross("procedure_started_at", SIDE_BEDSIDE, "2026-03-01 10:40"),
    ]

    outcome = wiring.arbitrate_chain(chain, at=NOW)

    assert outcome.pending is True
    assert outcome.code == "E_ARBITRATION_PENDING"
    assert len(outcome.requests) == 1
    request = outcome.requests[0]
    assert request.stage == "临床输血"
    assert request.field_name == "procedure_started_at"
    assert request.label == "输血开始时间"
    assert request.responsible_dept == "普外科"
    # 两边各一份的说法都在请求里——裁定的人得看得见两边各说了什么
    assert request.blood_bank["value"] == "2026-03-01 08:50:00"
    assert request.bedside["value"] == "2026-03-01 10:40:00"
    assert request.blood_bank["side_label"] == "血库"
    assert request.bedside["side_label"] == "床旁"


def test_conflict_marks_the_chain_as_pending_adjudication(wiring: ChainWiring) -> None:
    """链上标「待裁定」，总览据此标黄。"""
    chain = make_chain()
    chain.fields["cross_records"] = [
        cross("procedure_started_at", SIDE_BLOOD_BANK, "2026-03-01 08:50"),
        cross("procedure_started_at", SIDE_BEDSIDE, "2026-03-01 10:40"),
    ]

    wiring.arbitrate_chain(chain, at=NOW)

    state = chain.fields.get("arbitration") or {}
    assert state.get("pending") is True
    assert state.get("count") == 1
    item = state["items"][0]
    assert item["field_name"] == "procedure_started_at"
    assert item["responsible_dept"] == "普外科"
    assert item["blood_bank"]["value"] == "2026-03-01 08:50:00"
    assert item["bedside"]["value"] == "2026-03-01 10:40:00"


def test_conflicting_stage_does_not_advance(wiring: ChainWiring) -> None:
    """冲突的那一环**不推进**——别的环节照走。"""
    chain = make_chain()
    chain.fields["cross_records"] = [
        cross("procedure_started_at", SIDE_BLOOD_BANK, "2026-03-01 08:50"),
        cross("procedure_started_at", SIDE_BEDSIDE, "2026-03-01 10:40"),
    ]
    drive_to(chain, wiring, 5)

    report = wiring.advance(chain, 6, at=NOW, subject="S-0431")

    assert report.status == "held"
    assert report.code == "E_ARBITRATION_PENDING"
    assert "输血开始时间" in report.reason
    # 链停在推进之前：还没进第 6 环
    assert chain.stages[-1].seq == 5


def test_arbitration_events_reach_the_event_stream(wiring: ChainWiring) -> None:
    """挂起与取边都进事件链（写回也留痕，**不静默合并**）。"""
    chain = make_chain()
    chain.fields["cross_records"] = [
        cross("procedure_started_at", SIDE_BLOOD_BANK, "2026-03-01 08:50"),
        cross("procedure_started_at", SIDE_BEDSIDE, "2026-03-01 10:40"),
        cross("procedure_ended_at", SIDE_BLOOD_BANK, "2026-03-01 11:40"),
        cross("procedure_ended_at", SIDE_BEDSIDE, "2026-03-01 11:50"),
    ]

    outcome = wiring.arbitrate_chain(chain, at=NOW)

    kinds = [event.kind for event in outcome.events]
    assert KIND_ARBITRATION_REQUESTED in kinds
    assert KIND_ARBITRATION_APPLIED in kinds
    applied_event = next(
        event for event in outcome.events if event.kind == KIND_ARBITRATION_APPLIED
    )
    assert applied_event.detail["applied"][0]["field_name"] == "procedure_ended_at"
    assert applied_event.detail["applied"][0]["chosen_side"] == SIDE_BEDSIDE


def test_same_conflict_does_not_open_a_second_request(wiring: ChainWiring) -> None:
    """同一条冲突重复仲裁 → 只留一条待裁定请求（``request_id`` 稳定）。"""
    chain = make_chain()
    chain.fields["cross_records"] = [
        cross("procedure_started_at", SIDE_BLOOD_BANK, "2026-03-01 08:50"),
        cross("procedure_started_at", SIDE_BEDSIDE, "2026-03-01 10:40"),
    ]

    wiring.arbitrate_chain(chain, at=NOW)
    wiring.arbitrate_chain(chain, at=NOW)

    pending = wiring.adjudications.pending(chain.bag_no)
    assert len(pending) == 1


# ---------------------------------------------------------------------------
# 裁定回写：冲突解除，链继续走
# ---------------------------------------------------------------------------


def test_adjudication_writes_the_chosen_side_back_to_the_chain(
    wiring: ChainWiring,
) -> None:
    """裁定取哪一侧，就把那一份**写回链上**，并记裁定人、时间与理由。"""
    chain = make_chain()
    chain.fields["cross_records"] = [
        cross("procedure_started_at", SIDE_BLOOD_BANK, "2026-03-01 08:50"),
        cross("procedure_started_at", SIDE_BEDSIDE, "2026-03-01 10:40"),
    ]
    wiring.arbitrate_chain(chain, at=NOW)
    request = wiring.adjudications.pending(chain.bag_no)[0]

    outcome = wiring.adjudicate(
        chain.bag_no,
        request.request_id,
        chosen_side=SIDE_BEDSIDE,
        adjudicator="YW-2001",
        adjudicator_dept="医务科",
        reason="床旁记录有护理签名，血库台账那一栏是补录的",
        at=NOW,
    )

    assert outcome.status == "resolved"
    assert chain.procedure.started_at == datetime(2026, 3, 1, 10, 40)
    decision = outcome.decision
    assert decision["adjudicator"] == "YW-2001"
    assert decision["adjudicator_dept"] == "医务科"
    assert decision["at"] == "2026-03-01 14:00:00"
    assert "床旁记录有护理签名" in decision["reason"]
    assert decision["chosen_side"] == SIDE_BEDSIDE
    # 冲突解除：这一环不再挂着待裁定
    assert wiring.adjudications.pending(chain.bag_no) == []
    assert not (chain.fields.get("arbitration") or {}).get("pending")


def test_adjudication_records_the_decision_on_the_chain(wiring: ChainWiring) -> None:
    """裁定结论写进链上事件链（事后能复核「谁裁的、为什么裁」）。"""
    chain = make_chain()
    chain.fields["cross_records"] = [
        cross("procedure_started_at", SIDE_BLOOD_BANK, "2026-03-01 08:50"),
        cross("procedure_started_at", SIDE_BEDSIDE, "2026-03-01 10:40"),
    ]
    wiring.arbitrate_chain(chain, at=NOW)
    request = wiring.adjudications.pending(chain.bag_no)[0]

    wiring.adjudicate(
        chain.bag_no,
        request.request_id,
        chosen_side=SIDE_BLOOD_BANK,
        adjudicator="YW-2001",
        reason="血库台账是事后补录，实际发血时间以台账为准",
        at=NOW,
    )

    resolved = [
        event for event in chain.events if event.kind == "arbitration.resolved"
    ]
    assert len(resolved) == 1
    detail = resolved[0].detail
    assert detail["adjudicator"] == "YW-2001"
    assert detail["chosen_side"] == SIDE_BLOOD_BANK
    assert "补录" in detail["reason"]


def test_chain_can_advance_after_the_conflict_is_adjudicated(
    wiring: ChainWiring,
) -> None:
    """裁定后冲突解除 → 同一环能继续推进。"""
    chain = make_chain()
    chain.fields["cross_records"] = [
        cross("procedure_started_at", SIDE_BLOOD_BANK, "2026-03-01 08:50"),
        cross("procedure_started_at", SIDE_BEDSIDE, "2026-03-01 10:40"),
    ]
    drive_to(chain, wiring, 5)
    held = wiring.advance(chain, 6, at=NOW, subject="S-0431")
    assert held.status == "held"

    request = wiring.adjudications.pending(chain.bag_no)[0]
    wiring.adjudicate(
        chain.bag_no,
        request.request_id,
        chosen_side=SIDE_BEDSIDE,
        adjudicator="YW-2001",
        reason="床旁记录有护理签名",
        at=NOW,
    )

    report = wiring.advance(chain, 6, at=NOW, subject="S-0431")
    assert report.status == "advanced"
    assert chain.stages[-1].seq == 6


def test_repeated_adjudication_is_rejected(wiring: ChainWiring) -> None:
    """同一条冲突重复裁定 → 拒（``E_ARBITRATION_ALREADY_RESOLVED``）。"""
    chain = make_chain()
    chain.fields["cross_records"] = [
        cross("procedure_started_at", SIDE_BLOOD_BANK, "2026-03-01 08:50"),
        cross("procedure_started_at", SIDE_BEDSIDE, "2026-03-01 10:40"),
    ]
    wiring.arbitrate_chain(chain, at=NOW)
    request = wiring.adjudications.pending(chain.bag_no)[0]
    wiring.adjudicate(
        chain.bag_no,
        request.request_id,
        chosen_side=SIDE_BEDSIDE,
        adjudicator="YW-2001",
        reason="床旁记录有护理签名",
        at=NOW,
    )

    with pytest.raises(AdjudicationError) as excinfo:
        wiring.adjudicate(
            chain.bag_no,
            request.request_id,
            chosen_side=SIDE_BLOOD_BANK,
            adjudicator="YW-2002",
            reason="换个说法再裁一次",
            at=NOW,
        )

    assert excinfo.value.code == "E_ARBITRATION_ALREADY_RESOLVED"
    assert "已经裁定过" in str(excinfo.value)


def test_adjudication_rejects_an_unknown_side(wiring: ChainWiring) -> None:
    """裁定只能选血库侧或床旁侧。"""
    chain = make_chain()
    chain.fields["cross_records"] = [
        cross("procedure_started_at", SIDE_BLOOD_BANK, "2026-03-01 08:50"),
        cross("procedure_started_at", SIDE_BEDSIDE, "2026-03-01 10:40"),
    ]
    wiring.arbitrate_chain(chain, at=NOW)
    request = wiring.adjudications.pending(chain.bag_no)[0]

    with pytest.raises(AdjudicationError) as excinfo:
        wiring.adjudicate(
            chain.bag_no,
            request.request_id,
            chosen_side="whoever_says_so",
            adjudicator="YW-2001",
            reason="随手选一个",
            at=NOW,
        )

    assert excinfo.value.code == "E_ARBITRATION_SIDE_INVALID"


def test_adjudication_requires_a_reason(wiring: ChainWiring) -> None:
    """只有结论没有理由的裁定 → 拒收（事后没法复核）。"""
    chain = make_chain()
    chain.fields["cross_records"] = [
        cross("procedure_started_at", SIDE_BLOOD_BANK, "2026-03-01 08:50"),
        cross("procedure_started_at", SIDE_BEDSIDE, "2026-03-01 10:40"),
    ]
    wiring.arbitrate_chain(chain, at=NOW)
    request = wiring.adjudications.pending(chain.bag_no)[0]

    with pytest.raises(AdjudicationError) as excinfo:
        wiring.adjudicate(
            chain.bag_no,
            request.request_id,
            chosen_side=SIDE_BEDSIDE,
            adjudicator="YW-2001",
            reason="   ",
            at=NOW,
        )

    assert "理由" in str(excinfo.value)


def test_adjudication_of_an_unknown_request_is_rejected(wiring: ChainWiring) -> None:
    """没有这条待裁定 → 拒（不静默接受）。"""
    with pytest.raises(AdjudicationError) as excinfo:
        wiring.adjudicate(
            "BT-2026-9999",
            "BT-2026-9999:arbitration:临床输血:procedure_started_at",
            chosen_side=SIDE_BEDSIDE,
            adjudicator="YW-2001",
            reason="随便裁一条",
            at=NOW,
        )

    assert excinfo.value.code == "E_ARBITRATION_NO_REQUEST"


# ---------------------------------------------------------------------------
# 台账与错误码
# ---------------------------------------------------------------------------


def test_ledger_keeps_pending_and_resolved_apart() -> None:
    """台账分得清「还在等裁定」与「已经裁完」。"""
    ledger = AdjudicationLedger()
    from blood_audit.chain.adjudication import ArbitrationRequest

    request = ArbitrationRequest(
        request_id="BT-1:arbitration:临床输血:procedure_started_at",
        bag_no="BT-1",
        stage="临床输血",
        field_name="procedure_started_at",
        label="输血开始时间",
        reason="两边对不上",
    )
    ledger.open(request)
    assert ledger.pending_count() == 1
    assert ledger.decisions() == []

    from blood_audit.chain.adjudication import AdjudicationDecision

    ledger.resolve(
        request.request_id,
        AdjudicationDecision(
            request_id=request.request_id,
            bag_no="BT-1",
            stage="临床输血",
            field_name="procedure_started_at",
            label="输血开始时间",
            chosen_side=SIDE_BEDSIDE,
            chosen_value="2026-03-01 10:40",
            chosen_at=None,
            adjudicator="YW-2001",
            adjudicator_dept="医务科",
            at=NOW,
            reason="床旁记录有签名",
        ),
    )
    assert ledger.pending_count() == 0
    assert len(ledger.decisions()) == 1
    assert ledger.decisions()[0].adjudicator == "YW-2001"


def test_arbitration_error_codes_are_registered() -> None:
    """裁定层的固定错误码在册（码固定，文案可改）。"""
    for code in (
        "E_ARBITRATION_PENDING",
        "E_ARBITRATION_NO_REQUEST",
        "E_ARBITRATION_ALREADY_RESOLVED",
        "E_ARBITRATION_SIDE_INVALID",
        "E_ARBITRATION_CHAIN_MISSING",
    ):
        assert code in ADJUDICATION_CODES
        assert ADJUDICATION_CODES[code]["含义"]
        assert ADJUDICATION_CODES[code]["处置"]


def test_cross_records_are_read_from_the_chain() -> None:
    """跨段记录从袋链上读（两边各一份，值不覆盖）。"""
    chain = make_chain()
    chain.fields["cross_records"] = [
        cross("procedure_started_at", SIDE_BLOOD_BANK, "2026-03-01 08:50"),
        cross("procedure_started_at", SIDE_BEDSIDE, "2026-03-01 10:40"),
    ]

    records = collect_cross_records(chain)
    items = build_contested_items(chain)

    assert len(records) == 2
    assert len(items) == 1
    assert items[0].field_name == "procedure_started_at"
    assert items[0].blood_bank is not None
    assert items[0].bedside is not None
    assert items[0].blood_bank.value == datetime(2026, 3, 1, 8, 50)
    assert items[0].bedside.value == datetime(2026, 3, 1, 10, 40)


def test_apply_choice_only_writes_known_fields() -> None:
    """裁定只写链上真有落点的字段（写不回去的字段不进仲裁表）。"""
    chain = make_chain()
    assert apply_choice(chain, "procedure_started_at", value=datetime(2026, 3, 1, 10, 40)) is True
    assert chain.procedure.started_at == datetime(2026, 3, 1, 10, 40)
    assert apply_choice(chain, "no_such_field", value="x") is False


# ---------------------------------------------------------------------------
# 取数侧：同一字段两侧各记一份 → **不静默合并**
# ---------------------------------------------------------------------------


def _sql_engine_with_conflict(sql: str):
    from sqlalchemy import create_engine, text

    engine = create_engine("sqlite://")
    with engine.connect() as connection:
        for statement in sql.split(";"):
            if statement.strip():
                connection.execute(text(statement))
        connection.commit()
    return engine


def _conflicted_sql_fixture() -> str:
    """样例视图：把床旁的「取血接收时间」改到**发血时间之前**。

    护理记录说「09 点前就把血接过来了」，血库台账说「09:10 才发血」——
    两边说法跨在发血时间两侧，正是要人裁定的那种冲突。
    """
    fixture = (
        Path(__file__).parent / "fixtures" / "adapters" / "sample_views.sql"
    ).read_text(encoding="utf-8")
    return fixture.replace(
        "'2026-01-05 09:10',\n     '2026-01-05 13:05'",
        "'2026-01-05 08:50',\n     '2026-01-05 13:05'",
    )


def test_sql_views_keep_both_sides_instead_of_silently_merging() -> None:
    """血库台账与床旁视图各记一份「发血时刻」且值不同 → **两份都留着**。

    静默合并会把「两边说法不一样」这件事吃掉——事后没人知道有过两种说法。
    """
    from blood_audit.ingest.sql_adapter import SqlAdapter, SqlConfig, load_mapping

    engine = _sql_engine_with_conflict(_conflicted_sql_fixture())
    adapter = SqlAdapter(
        SqlConfig(dsn="sqlite://"),
        mapping=load_mapping(),
        engine=engine,
    )

    chains = adapter.fetch()
    chain = next(item for item in chains if item.bag_no == "BT-2026-0101")

    records = collect_cross_records(chain)
    sides = {record.side for record in records}
    assert sides == {SIDE_BLOOD_BANK, SIDE_BEDSIDE}
    issued = [record for record in records if record.field_path == "issued_at"]
    assert len(issued) == 2
    values = {record.side: record.value for record in issued}
    assert values[SIDE_BLOOD_BANK] == datetime(2026, 1, 5, 9, 10)
    assert values[SIDE_BEDSIDE] == datetime(2026, 1, 5, 8, 50)
    # 链上的规范字段仍取**先到的那一侧**（血库），床旁那份没被静默覆盖
    assert chain.dispense.issued_at == datetime(2026, 1, 5, 9, 10)


def test_sql_conflict_is_arbitrated_and_held_for_adjudication() -> None:
    """跨段记录进仲裁：跨在发血时间两侧 → 判冲突，挂起等人裁定。"""
    from blood_audit.ingest.sql_adapter import SqlAdapter, SqlConfig, load_mapping

    engine = _sql_engine_with_conflict(_conflicted_sql_fixture())
    adapter = SqlAdapter(
        SqlConfig(dsn="sqlite://"),
        mapping=load_mapping(),
        engine=engine,
    )
    chain = next(
        item for item in adapter.fetch() if item.bag_no == "BT-2026-0101"
    )

    report = arbitrate_chain(chain)

    assert report.has_conflicts is True
    conflict = report.conflicts[0]
    assert conflict.field_name == "issued_at"
    assert "挂起等人裁定" in conflict.reason


# ---------------------------------------------------------------------------
# 受理台接口：待裁定清单 + 裁定提交
# ---------------------------------------------------------------------------


@pytest.fixture()
def serve_ctx(tmp_path, monkeypatch):
    """受理台测试实例：独立库文件 + 全套凭据。"""
    from blood_audit.config import CREDENTIAL_SPECS, load_settings
    from blood_audit.serve import build_app
    from blood_audit.stream import StreamStore
    from fastapi.testclient import TestClient

    for key in (spec.env_key for spec in CREDENTIAL_SPECS):
        monkeypatch.setenv(key, f"test-of-{key}")
    settings = load_settings()
    store = StreamStore(f"sqlite:///{tmp_path / 'adjudication.db'}")
    machine = ChainMachine(load_stage_config())
    app = build_app(settings, store=store, machine=machine)
    with TestClient(app) as test_client:
        yield test_client, store


def test_adjudication_endpoint_lists_pending_conflicts(serve_ctx) -> None:
    """待裁定清单接口：给的是「哪袋血、哪一环、两边各说了什么、等谁裁」。"""
    client, _ = serve_ctx
    payload = client.get("/api/adjudications")
    assert payload.status_code == 200
    assert payload.json()["pending"] == []


def test_adjudication_endpoint_rejects_a_missing_reason(serve_ctx) -> None:
    """裁定必须带理由——接口直接拒收（422）。"""
    client, _ = serve_ctx
    response = client.post(
        "/api/chains/BT-2026-0701/adjudicate",
        json={
            "request_id": "BT-2026-0701:arbitration:临床输血:procedure_started_at",
            "chosen_side": "bedside",
            "adjudicator": "YW-2001",
            "reason": "",
        },
    )
    assert response.status_code == 422


def test_adjudication_endpoint_rejects_an_unknown_request(serve_ctx) -> None:
    """没有这条待裁定 → 409 与固定码（不静默接受）。"""
    client, _ = serve_ctx
    response = client.post(
        "/api/chains/BT-2026-0701/adjudicate",
        json={
            "request_id": "BT-2026-0701:arbitration:临床输血:procedure_started_at",
            "chosen_side": "bedside",
            "adjudicator": "YW-2001",
            "reason": "床旁记录有护理签名",
        },
    )
    assert response.status_code == 409
    body = response.json()
    assert body["code"] == "E_ARBITRATION_NO_REQUEST"
    assert body["message"]


# ---------------------------------------------------------------------------
# 运维通道：CLI 查待裁定 / 裁定回写
# ---------------------------------------------------------------------------


def test_cli_lists_pending_conflicts_and_refuses_a_second_adjudication(
    tmp_path, monkeypatch
) -> None:
    """受理台没起也能查、也能裁；**同一条冲突不重复裁**。"""
    from blood_audit.cli import adjudicate, arbitration, main
    from blood_audit.stream import StreamStore

    db_url = f"sqlite:///{tmp_path / 'cli.db'}"
    monkeypatch.setenv("BLOOD_AUDIT_DB_URL", db_url)

    store = StreamStore(db_url)
    chain = make_chain()
    chain.fields["cross_records"] = [
        cross("procedure_started_at", SIDE_BLOOD_BANK, "2026-03-01 08:50"),
        cross("procedure_started_at", SIDE_BEDSIDE, "2026-03-01 10:40"),
    ]
    chain.fields["arbitration"] = {
        "pending": True,
        "count": 1,
        "at": "2026-03-01 14:00:00",
        "items": [
            {
                "request_id": f"{chain.bag_no}:arbitration:临床输血:procedure_started_at",
                "stage": "临床输血",
                "field_name": "procedure_started_at",
                "label": "输血开始时间",
                "reason": "两边跨在发血时间两侧",
                "responsible_dept": "普外科",
                "responsible_staff": "LC-3001",
                "created_at": "2026-03-01 14:00:00",
                "blood_bank": {"value": "2026-03-01 08:50:00", "side_label": "血库"},
                "bedside": {"value": "2026-03-01 10:40:00", "side_label": "床旁"},
            }
        ],
    }
    store.save_chain(chain)

    payload = arbitration()
    assert payload["count"] == 1
    item = payload["pending"][0]
    assert item["bag_no"] == chain.bag_no
    assert item["responsible_dept"] == "普外科"
    assert item["blood_bank"]["value"] == "2026-03-01 08:50:00"

    result = adjudicate(
        chain.bag_no,
        "procedure_started_at",
        chosen_side=SIDE_BEDSIDE,
        adjudicator="YW-2001",
        adjudicator_dept="医务科",
        reason="床旁记录有护理签名",
    )
    assert result["chosen_side"] == SIDE_BEDSIDE
    assert result["adjudicator"] == "YW-2001"

    # 再裁一次 → 拒（退出码 2，文案说清怎么办）
    code = main(
        [
            "adjudicate",
            "--bag-no",
            chain.bag_no,
            "--field",
            "procedure_started_at",
            "--side",
            "blood_bank",
            "--by",
            "YW-2002",
            "--reason",
            "换个说法再裁一次",
        ]
    )
    assert code == 2
