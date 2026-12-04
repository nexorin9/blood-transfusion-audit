"""M4 幂等键与重复回传去重：键的定义 · 重复登记 · 重复事实留痕 · 内容冲突待裁定。

床旁网络不好就会重发。这一层断言四件事：

* **键的定义**：回传 = 袋号 + 环节序号，发血 = 袋号 + 发血事件号；键上落
  **唯一索引**（库里同一把键只能有一行）。
* **重复登记**：同键同内容**不产生第二个节点**，返回**首次登记的节点标识**。
* **重复事实留痕**：重复次数与**两次到达的时间差**记进事件链（不是丢弃），
  超阈值给提示。
* **内容冲突**：同键但内容对不上（两次观察值不一样）→ 判冲突，链挂起等人工
  裁定，**系统不自动取任何一边**。
"""

from __future__ import annotations

import threading
from datetime import datetime, timedelta

import pytest

from blood_audit.chain.idempotency import (
    CONFLICT_CODE,
    DUPLICATE_HINT_THRESHOLD,
    IDEMPOTENCY_CODES,
    KIND_DISPENSE,
    KIND_STAGE,
    REGISTRY_KEY,
    STATUS_CONFLICT,
    STATUS_DUPLICATE,
    STATUS_REGISTERED,
    IdempotencyRegistry,
    content_hash,
    dispense_key,
    duplicate_hint,
    observation_digest,
    stage_content,
    stage_key,
)
from blood_audit.chain.machine import (
    CHAIN_ERROR_CODES,
    EVENT_IDEMPOTENCY_CONFLICT,
    EVENT_IDEMPOTENCY_RESOLVED,
    EVENT_STAGE_DUPLICATE,
    STATUS_DUPLICATE,
    STATUS_HELD,
    ChainMachine,
    ChainTransitionError,
    StageState,
)
from blood_audit.ingest.normalize import normalize_chain
from blood_audit.models import Observation
from blood_audit.stream.store import StreamStore

BASE_FIELDS: dict[str, object] = {
    "bag_no": "BT-2026-0281",
    "request_no": "BL-2026-0281",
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
# 键的定义
# ---------------------------------------------------------------------------


def test_idempotency_key_definitions() -> None:
    """回传 = 袋号 + 环节序号；发血 = 袋号 + 发血事件号。"""
    assert stage_key("BT-2026-0281", 7) == "BT-2026-0281:stage:7"
    assert dispense_key("BT-2026-0281", "DS-2026-0101") == (
        "BT-2026-0281:dispense:DS-2026-0101"
    )


def test_machine_key_helpers_match_module() -> None:
    machine = ChainMachine()
    chain = make_chain()
    assert machine.stage_idempotency_key(chain, 3) == stage_key(chain.bag_no, 3)
    assert machine.dispense_idempotency_key(chain, "DS-1") == dispense_key(
        chain.bag_no, "DS-1"
    )


def test_content_hash_is_stable_and_sensitive() -> None:
    same = content_hash({"a": 1, "b": ["x", "y"]})
    reordered = content_hash({"b": ["x", "y"], "a": 1})
    changed = content_hash({"a": 1, "b": ["x", "z"]})
    assert same == reordered  # 键序不影响指纹
    assert same != changed  # 值变了指纹就变
    assert len(same) == 16


# ---------------------------------------------------------------------------
# 重复登记：同键同内容不产生第二节点
# ---------------------------------------------------------------------------


def test_same_key_same_content_does_not_create_second_node(machine: ChainMachine) -> None:
    chain = make_chain()
    machine.start(chain)
    machine.advance(chain, 2)
    nodes_before = len(chain.stages)

    again = machine.advance(chain, 2)

    assert again.status == STATUS_DUPLICATE
    assert again.duplicate_count == 1
    assert len(chain.stages) == nodes_before  # 不产生第二个节点
    assert [node.seq for node in chain.stages] == [1, 2]


def test_duplicate_returns_first_registration_node_id(machine: ChainMachine) -> None:
    """重复回传返回**首次登记的节点标识**——审核岗能点回第一次那一环。"""
    chain = make_chain()
    machine.start(chain)
    first = machine.advance(chain, 2)
    first_node_id = first.node.node_id
    assert first_node_id

    again = machine.advance(chain, 2)

    assert again.detail["first_node_id"] == first_node_id
    assert again.detail["idempotency_key"] == stage_key(chain.bag_no, 2)


def test_duplicate_facts_are_traced_in_event_chain(machine: ChainMachine) -> None:
    """重复次数与两次到达的时间差记进事件链（不是丢弃）。"""
    chain = make_chain()
    machine.start(chain)
    machine.advance(chain, 2, at=datetime(2026, 3, 1, 8, 30))
    machine.advance(chain, 2, at=datetime(2026, 3, 1, 8, 47))

    duplicates = [e for e in chain.events if e.kind == EVENT_STAGE_DUPLICATE]
    assert len(duplicates) == 1
    detail = duplicates[0].detail
    assert detail["repeat_count"] == 1
    assert detail["arrival_delta_seconds"] == 17 * 60  # 两次到达相隔 17 分钟
    assert detail["first_seen_at"] == "2026-03-01 08:30:00"
    assert detail["last_seen_at"] == "2026-03-01 08:47:00"
    assert detail["first_node_id"]
    assert detail["content_hash"]


def test_duplicate_count_accumulates_over_three_arrivals(machine: ChainMachine) -> None:
    chain = make_chain()
    machine.start(chain)
    machine.advance(chain, 2)
    for index in range(3):
        outcome = machine.advance(chain, 2, at=datetime(2026, 3, 1, 9, index))
        assert outcome.status == STATUS_DUPLICATE
    assert outcome.duplicate_count == 3
    assert len(chain.stages) == 2  # 仍然只有一个节点


def test_duplicate_beyond_threshold_carries_hint(machine: ChainMachine) -> None:
    """超阈值给提示；没超不给（不刷屏）。"""
    chain = make_chain()
    machine.start(chain)
    machine.advance(chain, 2)
    hints: list[str] = []
    for index in range(DUPLICATE_HINT_THRESHOLD):
        outcome = machine.advance(chain, 2, at=datetime(2026, 3, 1, 9, index))
        hints.append(outcome.detail.get("hint", ""))
    assert hints[-1], "超过阈值的那一次必须带提示"
    assert str(DUPLICATE_HINT_THRESHOLD) in hints[-1]
    assert "重复回传" in hints[-1]
    assert all(hint == "" for hint in hints[:-1])


def test_duplicate_hint_helper_respects_threshold() -> None:
    assert duplicate_hint(1) == ""
    assert duplicate_hint(DUPLICATE_HINT_THRESHOLD, threshold=3)
    assert duplicate_hint(3, threshold=3)
    assert duplicate_hint(2, threshold=3) == ""


# ---------------------------------------------------------------------------
# 内容冲突：同键异内容 → 挂起等人工裁定
# ---------------------------------------------------------------------------


def test_same_key_different_content_is_held_for_adjudication(machine: ChainMachine) -> None:
    """同键异内容 → 判内容冲突，链挂起等人工裁定。"""
    chain = make_chain()
    machine.start(chain)
    machine.advance(chain, 2)

    # 同一环（知情同意），同意书上的签署人换了 → 内容对不上
    chain.fields["consent_signed_by"] = "S-0999"
    outcome = machine.advance(chain, 2, at=datetime(2026, 3, 1, 9, 0))

    assert outcome.status == STATUS_HELD
    assert outcome.code == CONFLICT_CODE
    assert "不自动取任何一边" in outcome.reason
    assert chain.state == StageState.PENDING_CONFIRM


def test_content_conflict_is_traced_with_two_fingerprints(machine: ChainMachine) -> None:
    chain = make_chain()
    machine.start(chain)
    machine.advance(chain, 2)
    chain.fields["consent_signed_by"] = "S-0999"
    machine.advance(chain, 2, at=datetime(2026, 3, 1, 9, 0))

    conflicts = [e for e in chain.events if e.kind == EVENT_IDEMPOTENCY_CONFLICT]
    assert len(conflicts) == 1
    detail = conflicts[0].detail
    assert detail["code"] == CONFLICT_CODE
    assert detail["first_content_hash"] != detail["conflict_content_hash"]
    assert detail["request_id"]
    assert detail["repeat_count"] == 1
    assert detail["responsible_dept"] == "普外科"


def test_conflict_is_recorded_as_pending_request(machine: ChainMachine) -> None:
    chain = make_chain()
    machine.start(chain)
    machine.advance(chain, 2)
    chain.fields["consent_signed_by"] = "S-0999"
    machine.advance(chain, 2)

    registry = machine.idempotency_registry(chain)
    pending = registry.pending_conflicts()
    assert len(pending) == 1
    conflict = pending[0]
    assert conflict.key == stage_key(chain.bag_no, 2)
    assert conflict.pending
    assert conflict.responsible_dept == "普外科"
    assert conflict.first_content_hash != conflict.conflict_content_hash


def test_adjudication_resolves_the_conflict(machine: ChainMachine) -> None:
    """裁定后冲突解除，链可以继续往前走；裁定结论进事件链。"""
    chain = make_chain()
    machine.start(chain)
    machine.advance(chain, 2)
    chain.fields["consent_signed_by"] = "S-0999"
    machine.advance(chain, 2)

    decision = machine.resolve_idempotency_conflict(
        chain,
        stage_key(chain.bag_no, 2),
        keep="latest",
        decided_by="S-0431",
        reason="以床旁签署的 S-0999 为准，原件漏改",
        at=datetime(2026, 3, 1, 9, 30),
    )

    assert decision.record.status == STATUS_REGISTERED
    resolved = [e for e in chain.events if e.kind == EVENT_IDEMPOTENCY_RESOLVED]
    assert len(resolved) == 1
    assert resolved[0].detail["decided_by"] == "S-0431"
    assert "S-0999" in resolved[0].detail["reason"]
    assert not machine.idempotency_registry(chain).pending_conflicts()

    # 裁定后同内容再回传 → 只算重复，不再判冲突
    again = machine.advance(chain, 2, at=datetime(2026, 3, 1, 9, 40))
    assert again.status == STATUS_DUPLICATE


def test_adjudication_requires_decider_and_reason(machine: ChainMachine) -> None:
    chain = make_chain()
    machine.start(chain)
    machine.advance(chain, 2)
    chain.fields["consent_signed_by"] = "S-0999"
    machine.advance(chain, 2)

    with pytest.raises(ValueError):
        machine.resolve_idempotency_conflict(
            chain, stage_key(chain.bag_no, 2), decided_by="", reason="无理由"
        )
    with pytest.raises(ValueError):
        machine.resolve_idempotency_conflict(
            chain, stage_key(chain.bag_no, 2), decided_by="S-0431", reason="  "
        )


# ---------------------------------------------------------------------------
# 观察值：重复登记去重，内容变化才判冲突
# ---------------------------------------------------------------------------


def test_observation_digest_ignores_repeated_identical_entries() -> None:
    """同一份观察重复登记（重发）不改变指纹。"""
    chain = make_chain()
    chain.observations.append(
        Observation(
            item="心率",
            value="78",
            observed_at=datetime(2026, 3, 1, 11, 0),
            recorder="N-0233",
            source_row=12,
        )
    )
    first = observation_digest(chain)
    chain.observations.append(
        Observation(
            item="心率",
            value="78",
            observed_at=datetime(2026, 3, 1, 11, 0),
            recorder="N-0233",
            source_row=13,  # 同一份观察落在另一行
        )
    )
    assert observation_digest(chain) == first


def test_observation_value_change_triggers_conflict(machine: ChainMachine) -> None:
    """两次观察值不一样 → 判内容冲突，不当成重发。"""
    chain = make_chain()
    machine.start(chain)
    for seq in (2, 3, 4, 5, 6):
        machine.advance(chain, seq)
    chain.observations.append(
        Observation(
            item="心率",
            value="78",
            observed_at=datetime(2026, 3, 1, 11, 0),
            recorder="N-0233",
            source_row=12,
        )
    )
    machine.advance(chain, 7, at=datetime(2026, 3, 1, 11, 5))

    chain.observations.append(
        Observation(
            item="心率",
            value="112",
            observed_at=datetime(2026, 3, 1, 11, 10),
            recorder="N-0233",
            source_row=14,
        )
    )
    outcome = machine.advance(chain, 7, at=datetime(2026, 3, 1, 11, 15))

    assert outcome.status == STATUS_HELD
    assert outcome.code == CONFLICT_CODE
    assert outcome.stage == "输血中观察"


# ---------------------------------------------------------------------------
# 发血幂等
# ---------------------------------------------------------------------------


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


def test_same_dispense_event_with_different_content_is_held(
    machine: ChainMachine,
) -> None:
    """同一发血事件号、发血时间对不上 → 内容冲突，链挂起。"""
    chain = make_chain()
    machine.start(chain)
    machine.record_dispense(
        chain, event_no="DS-2026-0101", issued_at=datetime(2026, 3, 1, 9, 10)
    )
    outcome = machine.record_dispense(
        chain, event_no="DS-2026-0101", issued_at=datetime(2026, 3, 1, 9, 26)
    )
    assert outcome.status == STATUS_HELD
    assert outcome.code == CONFLICT_CODE
    assert len(chain.dispense.events) == 1  # 不追加第二条发血事件


def test_second_dispense_event_of_same_bag_is_still_rejected(
    machine: ChainMachine,
) -> None:
    """一袋两发（另一个事件号）仍被唯一键拒绝——本条不改变既有口径。"""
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


# ---------------------------------------------------------------------------
# 台账跟着链走 + 唯一索引
# ---------------------------------------------------------------------------


def test_registry_travels_with_the_chain(machine: ChainMachine) -> None:
    """台账落在链上，跟着链序列化走；重启后重复回传仍命中同一把键。"""
    chain = make_chain()
    machine.start(chain)
    machine.advance(chain, 2)
    machine.advance(chain, 2)

    assert REGISTRY_KEY in chain.fields
    payload = chain.fields[REGISTRY_KEY]
    assert stage_key(chain.bag_no, 2) in payload["records"]

    # 序列化 → 复原：台账不丢
    restored = normalize_chain({}, source_row=1, source_kind="bedside_delivery")
    restored.bag_no = chain.bag_no
    restored.fields[REGISTRY_KEY] = payload
    registry = IdempotencyRegistry(restored.fields[REGISTRY_KEY])
    record = registry.get(stage_key(chain.bag_no, 2))
    assert record is not None
    assert record.repeat_count == 1


def test_registry_serialisation_round_trip() -> None:
    registry = IdempotencyRegistry()
    moment = datetime(2026, 3, 1, 9, 0)
    registry.register(
        "BT-1:stage:2",
        kind=KIND_STAGE,
        bag_no="BT-1",
        content={"consent_signed_by": "S-1"},
        at=moment,
        seq=2,
        node_id="BT-1:node:2",
    )
    registry.register(
        "BT-1:stage:2",
        kind=KIND_STAGE,
        bag_no="BT-1",
        content={"consent_signed_by": "S-1"},
        at=moment + timedelta(minutes=5),
        seq=2,
    )
    payload = registry.to_payload()
    restored = IdempotencyRegistry(payload)
    record = restored.get("BT-1:stage:2")
    assert record.repeat_count == 1
    assert record.arrivals == ["2026-03-01 09:00:00", "2026-03-01 09:05:00"]
    assert record.node_id == "BT-1:node:2"


def test_store_keeps_one_row_per_key_with_unique_index(tmp_path) -> None:
    """键落唯一索引：同一把键在库里只能有一行。"""
    store = StreamStore(f"sqlite:///{tmp_path / 'idem.db'}")
    moment = datetime(2026, 3, 1, 9, 0)

    claimed, row = store.claim_idempotency_key(
        key="BT-1:stage:2",
        bag_no="BT-1",
        kind=KIND_STAGE,
        seq=2,
        content_hash="abc123",
        node_id="BT-1:node:2",
        at=moment,
    )
    assert claimed is True
    assert row["key"] == "BT-1:stage:2"

    claimed_again, existing = store.claim_idempotency_key(
        key="BT-1:stage:2",
        bag_no="BT-1",
        kind=KIND_STAGE,
        seq=2,
        content_hash="def456",
        at=moment,
    )
    assert claimed_again is False  # 第二次登记不上：唯一索引挡下了
    assert existing["content_hash"] == "abc123"  # 先登记的那份算数
    assert len(store.idempotency_keys("BT-1")) == 1

    from sqlalchemy import inspect

    inspected = inspect(store.engine).get_indexes("idempotency_key")
    unique_names = {item["name"] for item in inspected if item.get("unique")}
    assert "ux_idempotency_key" in unique_names
    store.close()


def test_store_bump_counts_duplicates_only_upwards(tmp_path) -> None:
    store = StreamStore(f"sqlite:///{tmp_path / 'idem2.db'}")
    store.claim_idempotency_key(key="BT-1:stage:2", bag_no="BT-1", kind=KIND_STAGE)
    assert store.bump_idempotency_key("BT-1:stage:2") == 1
    assert store.bump_idempotency_key("BT-1:stage:2") == 2
    assert store.get_idempotency_key("BT-1:stage:2")["repeat_count"] == 2
    assert store.bump_idempotency_key("BT-1:stage:999") == 0  # 没登记过的键不凭空计数
    store.close()


def test_chain_apply_syncs_keys_into_the_store(tmp_path, machine: ChainMachine) -> None:
    """链落库时幂等键同步进表，重复计数只增不减。"""
    store = StreamStore(f"sqlite:///{tmp_path / 'idem3.db'}")
    chain = make_chain()
    machine.start(chain)
    machine.advance(chain, 2)
    machine.advance(chain, 2)
    store.apply_chain(chain, [])

    rows = store.idempotency_keys(chain.bag_no)
    keys = {row["key"] for row in rows}
    assert stage_key(chain.bag_no, 1) in keys
    assert stage_key(chain.bag_no, 2) in keys
    second = [row for row in rows if row["key"] == stage_key(chain.bag_no, 2)][0]
    assert second["repeat_count"] == 1
    assert second["node_id"]
    store.close()


# ---------------------------------------------------------------------------
# 并发与错误码
# ---------------------------------------------------------------------------


def test_concurrent_registration_of_same_key_registers_once() -> None:
    """并发登记同一把键：只有一条首次登记，其余都是重复。"""
    registry = IdempotencyRegistry()
    results: list[str] = []
    lock = threading.Lock()

    def worker() -> None:
        decision = registry.register(
            "BT-1:stage:2",
            kind=KIND_STAGE,
            bag_no="BT-1",
            content={"consent_signed_by": "S-1"},
            at=datetime(2026, 3, 1, 9, 0),
            seq=2,
        )
        with lock:
            results.append(decision.status)

    threads = [threading.Thread(target=worker) for _ in range(20)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert results.count(STATUS_REGISTERED) == 1
    assert results.count(STATUS_DUPLICATE) == 19


def test_conflict_code_is_registered_in_both_tables() -> None:
    assert CONFLICT_CODE in CHAIN_ERROR_CODES
    assert CONFLICT_CODE in IDEMPOTENCY_CODES
    assert IDEMPOTENCY_CODES[CONFLICT_CODE]["action"] == "挂起待裁定"
    assert "裁定" in CHAIN_ERROR_CODES[CONFLICT_CODE]["处置"]


def test_registry_statuses_are_distinct() -> None:
    assert STATUS_REGISTERED == "registered"
    assert STATUS_DUPLICATE == "duplicate"
    assert STATUS_CONFLICT == "conflict"
    assert KIND_DISPENSE == "dispense"


def test_stage_content_uses_business_facts_only(machine: ChainMachine) -> None:
    """内容指纹只算业务事实：到达时间、来源行号、节点备注不算。"""
    chain = make_chain()
    spec = machine.config.by_seq(2)
    content = stage_content(chain, spec)
    assert content["consent_signed_at"] == "2026-03-01 08:20:00"
    assert content["consent_signed_by"] == "S-0431"
    # 节点备注与来源行号不参与指纹
    assert "note" not in content
    assert "source_anchor" not in content
