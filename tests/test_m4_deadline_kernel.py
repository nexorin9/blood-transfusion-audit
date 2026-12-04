"""M4 时限与漏环判定内核：剩余时间 · 超时判定 · 责任归属 · 急救单列。

漏环是本产品要消灭的对象，所以这一层单独做厚，断言六件事：

* **剩余时间**：按环节时限算；时限在节点落下那一刻定死，**跨班不重置**。
* **超时判定**：一个环节**什么时候做完**说了算——已经过去的环节按下一个
  环节落下的那一刻算，还在链上的环节按「还没做完」算；完成时刻晚于时限
  即判漏环。**按时做完的环节不算漏环**（假警报会把值班的人逼到无视告警）。
* **留痕**：漏环事件带环节、责任科室、责任人工号、已超时时长与**时限依据
  （配置版本）**——事后能复核「当时按哪一版口径判的」。
* **责任归属**：按环节配置的责任岗位解析到科室与当班人工号；找不到人时
  **归属到科室并注明人未定**，不猜人。已经做完的环节按**当时记下的**责任
  方归属，不让今天当班的人背上周的锅。
* **多环节同时超时**：按环节序号**依次**判，**不合并**成一条。
* **急救单列**：急救袋次的超时**照样计入总数**，但**单列**——急救通道堵
  没堵是另一回事。

另加两条工程约束：**同一环节只判一次**（重复巡检不刷屏）与**已闭环 /
已作废的链不再判**。
"""

from __future__ import annotations

import dataclasses
from datetime import datetime, timedelta

import pytest

from blood_audit.chain.deadline import (
    MISSED_EVENT_KIND,
    MissedVerdict,
    completed_at_for,
    describe_missed,
    duty_resolver,
    effective_config,
    evaluate_missed,
    judge_missed,
    remaining_seconds,
    summarize,
)
from blood_audit.chain.machine import ChainMachine, StageState, load_stage_config
from blood_audit.ingest.normalize import normalize_chain
from blood_audit.models import ResponsibleParty
from blood_audit.routing.duty import HandoverItem, HandoverRecord, apply_handover, load_duty_table

BASE_FIELDS: dict[str, object] = {
    "bag_no": "BT-2026-0601",
    "request_no": "BL-2026-0601",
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

START = datetime(2026, 3, 1, 8, 0)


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
# 剩余时间与时限口径
# ---------------------------------------------------------------------------


def test_remaining_time_uses_the_deadline_fixed_on_the_node(machine: ChainMachine) -> None:
    """剩余时间只认节点上落下的时限：不按查看时刻重算。"""
    chain = make_chain()
    machine.start(chain, at=START)
    node = chain.stages[-1]
    assert node.due_at == START + timedelta(minutes=30)
    assert remaining_seconds(node, START) == 30 * 60
    assert remaining_seconds(node, START + timedelta(minutes=10)) == 20 * 60
    # 已经过去的时刻算出负数 = 已超时
    assert remaining_seconds(node, START + timedelta(minutes=45)) == -15 * 60


def test_emergency_bag_takes_the_shortened_deadline(machine: ChainMachine) -> None:
    """急救袋次的时限取缩短值（口径来自版本化环节配置，不另编一套）。"""
    chain = make_chain(priority="急救", emergency=True)
    machine.start(chain, at=START)
    assert chain.stages[-1].due_at == START + timedelta(minutes=10)


# ---------------------------------------------------------------------------
# 超时判定
# ---------------------------------------------------------------------------


def test_overdue_open_stage_is_judged_and_recorded_with_evidence(
    machine: ChainMachine,
) -> None:
    """还在链上的环节到期未回传 → 判漏环，事件带环节/科室/人/时长/依据。"""
    chain = make_chain()
    machine.start(chain, at=START)
    now = START + timedelta(minutes=45)

    verdict = judge_missed(chain, machine.config, now=now)

    assert isinstance(verdict, MissedVerdict)
    assert verdict.overdue
    assert len(verdict.missed) == 1
    item = verdict.missed[0]
    assert item.seq == 1
    assert item.stage == "用血申请"
    assert item.dept == "普外科"
    assert item.staff_unassigned
    assert item.still_open is True
    assert item.late_completion is False
    assert item.overdue_seconds == 15 * 60
    assert item.overdue_minutes == 15
    assert item.config_version == machine.config.version

    # 留痕：事件链里有一条漏环记录，六个要素齐全
    assert len(verdict.emitted) == 1
    event = verdict.emitted[0]
    assert event.kind == MISSED_EVENT_KIND
    detail = event.detail
    assert detail["stage"] == "用血申请"
    assert detail["dept"] == "普外科"
    assert detail["staff_unassigned"] is True
    assert detail["overdue_seconds"] == 15 * 60
    assert detail["deadline_minutes"] == 30
    assert detail["config_version"] == machine.config.version
    assert detail["still_open"] is True
    assert detail["due_at"] == "2026-03-01 08:30:00"


def test_stage_completed_on_time_is_not_judged_as_missed(machine: ChainMachine) -> None:
    """按时做完的环节**不算漏环**——假警报会把值班的人逼到无视告警。"""
    chain = make_chain()
    machine.start(chain, at=START)  # 第 1 环 08:00 起，时限 08:30
    machine.advance(chain, 2, at=START + timedelta(minutes=10))  # 08:10 就做完了
    now = START + timedelta(hours=6)

    missed = evaluate_missed(chain, machine.config, now=now)

    # 第 1 环 08:10 完成（早于 08:30）→ 不算漏环；第 2 环还在链上且已过期
    assert [item.seq for item in missed] == [2]
    assert missed[0].stage == "输血治疗知情同意"
    assert missed[0].still_open is True


def test_multiple_overdue_stages_are_judged_in_order_and_not_merged(
    machine: ChainMachine,
) -> None:
    """同一袋次多环节同时超时：按环节序号依次判，不合并成一条。"""
    chain = make_chain()
    machine.start(chain, at=START)  # 第 1 环：08:00 起，时限 08:30
    machine.advance(chain, 2, at=START + timedelta(minutes=45))  # 08:45 才做完 → 超时 15 分钟
    machine.advance(chain, 3, at=START + timedelta(minutes=120))  # 10:00 才做完 → 超时 15 分钟
    now = START + timedelta(minutes=190)  # 11:10

    missed = evaluate_missed(chain, machine.config, now=now)

    seqs = [item.seq for item in missed]
    assert seqs == sorted(seqs)
    assert len(set(seqs)) == len(seqs)
    assert seqs == [1, 2, 3]
    stages = [item.stage for item in missed]
    assert len(set(stages)) == len(stages)
    # 不合并：每条各带自己的超时时长与依据
    assert len({item.overdue_seconds for item in missed}) >= 2
    assert all(item.config_version == machine.config.version for item in missed)
    # 第 1、2 环是「做完时就已经超了」，第 3 环是「还在链上没回传」
    assert [item.late_completion for item in missed] == [True, True, False]
    assert [item.still_open for item in missed] == [False, False, True]


def test_closed_and_voided_chains_are_not_judged(machine: ChainMachine) -> None:
    """已闭环 / 已作废的链不再判漏环——历史既成事实，不再追着人催。"""
    chain = make_chain()
    machine.start(chain, at=START)
    machine.void(chain, reason="误申请", voided_by="T-0001", at=START)
    assert chain.state == StageState.VOIDED
    assert evaluate_missed(chain, machine.config, now=START + timedelta(hours=6)) == []


# ---------------------------------------------------------------------------
# 责任归属
# ---------------------------------------------------------------------------


def test_missing_owner_is_attributed_to_dept_with_staff_unassigned(
    machine: ChainMachine,
) -> None:
    """找不到责任人 → 归属到科室并注明人未定，不猜人。"""
    chain = make_chain()
    machine.start(chain, at=START)
    now = START + timedelta(minutes=45)

    verdict = judge_missed(chain, machine.config, now=now)

    item = verdict.missed[0]
    assert item.dept == "普外科"
    assert item.staff_id == ""
    assert item.staff_unassigned is True
    assert verdict.stats.staff_unassigned == 1
    # 人读的告警文案要写明「当班人未定」
    assert "当班人未定" in describe_missed(item)


def test_owner_is_resolved_from_the_duty_roster(machine: ChainMachine) -> None:
    """值班表接上后，漏环归属到**此刻当班的人**。"""
    chain = make_chain()
    machine.start(chain, at=START)
    duty = load_duty_table()
    resolver = duty_resolver(duty, at=START + timedelta(minutes=45))

    verdict = judge_missed(
        chain,
        machine.config,
        now=START + timedelta(minutes=45),
        resolver=resolver,
    )

    item = verdict.missed[0]
    assert item.dept == "普外科"
    assert item.staff_id == "LC-3001"  # 普外科 · 临床医师 · 白班
    assert item.staff_unassigned is False
    assert verdict.stats.staff_unassigned == 0


def test_finished_stage_is_attributed_to_the_owner_recorded_at_that_time(
    machine: ChainMachine,
) -> None:
    """已经做完的环节按**当时记下的**责任方归属，不让今天当班的人背锅。"""
    chain = make_chain()
    machine.start(chain, at=START)
    # 这一环当时记下的责任方是 LC-2001（值班表与节点上都记着）
    chain.stages[0].responsible = ResponsibleParty(staff_id="LC-2001", dept="普外科")
    machine.advance(chain, 2, at=START + timedelta(minutes=40))
    now = START + timedelta(hours=6)
    # 值班表此刻当班的是 LC-3001，但这一环是 LC-2001 做的
    duty = load_duty_table()
    resolver = duty_resolver(duty, at=now)

    missed = evaluate_missed(chain, machine.config, now=now, resolver=resolver)

    first = [item for item in missed if item.seq == 1][0]
    assert first.late_completion is True
    assert first.staff_id == "LC-2001"
    assert first.completed_at == START + timedelta(minutes=40)
    assert first.overdue_seconds == 10 * 60


# ---------------------------------------------------------------------------
# 急救单列
# ---------------------------------------------------------------------------


def test_emergency_timeout_is_counted_and_listed_separately(
    machine: ChainMachine,
) -> None:
    """急救袋次的超时照样计入总数，但**单列**出来。"""
    emergency = make_chain(bag_no="BT-2026-0602", priority="急救", emergency=True)
    regular = make_chain(bag_no="BT-2026-0603")
    machine.start(emergency, at=START)
    machine.start(regular, at=START)
    now = START + timedelta(minutes=45)

    emergency_verdict = judge_missed(emergency, machine.config, now=now)
    regular_verdict = judge_missed(regular, machine.config, now=now)

    assert emergency_verdict.stats.total == 1
    assert emergency_verdict.stats.emergency == 1
    assert emergency_verdict.stats.regular == 0
    assert emergency_verdict.emergency is True
    assert emergency_verdict.missed[0].emergency is True

    assert regular_verdict.stats.total == 1
    assert regular_verdict.stats.emergency == 0
    assert regular_verdict.stats.regular == 1
    assert regular_verdict.emergency is False

    # 两个袋次合起来的统计口径：总数 2、急救 1、常规 1
    merged = summarize([*emergency_verdict.missed, *regular_verdict.missed])
    assert merged.total == 2
    assert merged.emergency == 1
    assert merged.regular == 1
    assert round(merged.emergency_rate, 4) == 0.5


# ---------------------------------------------------------------------------
# 跨班不重置时限
# ---------------------------------------------------------------------------


def test_handover_does_not_reset_the_deadline(machine: ChainMachine) -> None:
    """跨班交接的是责任，不是时限。"""
    chain = make_chain()
    machine.start(chain, at=START)
    node = chain.stages[-1]
    due_before = node.due_at
    left_before = remaining_seconds(node, START)

    record = HandoverRecord(
        handover_id="HO-2026-03-01-1",
        dept="普外科",
        role="临床医师",
        from_staff_id="LC-3001",
        to_staff_id="LC-3101",
        from_shift="白班",
        to_shift="夜班",
        boundary_at=START + timedelta(minutes=5),
        at=START + timedelta(minutes=5),
        duty_version="duty-2026.12.03-1",
        items=(
            HandoverItem(
                bag_no=chain.bag_no,
                seq=node.seq,
                stage=node.stage,
                state=node.state.value,
                todo="回传知情同意签署",
                dept="普外科",
                role="临床医师",
                from_staff_id="LC-3001",
                to_staff_id="LC-3101",
                from_shift="白班",
                to_shift="夜班",
                due_at=due_before,
            ),
        ),
    )
    apply_handover([record], [chain], at=START + timedelta(minutes=5))

    # 棒交到下一班了，**时限一动不动**
    assert chain.stages[-1].responsible.staff_id == "LC-3101"
    assert chain.stages[-1].due_at == due_before
    assert remaining_seconds(chain.stages[-1], START) == left_before
    # 交班前 30 分钟交班，第 1 环 08:30 到期，08:35 仍未回传 → 判漏环
    verdict = judge_missed(chain, machine.config, now=START + timedelta(minutes=35))
    assert verdict.overdue
    assert verdict.missed[0].overdue_seconds == 5 * 60


# ---------------------------------------------------------------------------
# 时限依据：配置版本
# ---------------------------------------------------------------------------


def test_deadline_follows_the_config_version_snapshotted_on_the_chain(
    machine: ChainMachine,
) -> None:
    """在途链按**受理时快照**的配置版本判时限——院里改配置不影响在跑的链。"""
    from blood_audit.chain.config_registry import StageConfigRegistry

    current = load_stage_config()
    # 老版本：第 1 环时限 90 分钟（当前版本是 30，两版能分出高下）
    old = dataclasses.replace(
        current,
        version="stages-2026.12.03-0",
        stages=(
            dataclasses.replace(current.stages[0], deadline_minutes=90),
            *current.stages[1:],
        ),
    )
    registry = StageConfigRegistry(current, versions=(old,))

    chain = make_chain()
    machine.start(chain, at=START)  # 节点上的时限按当时的配置落：30 分钟
    assert chain.stages[-1].due_at == START + timedelta(minutes=30)
    # 这条链在老版本生效时受理（快照版本 = 老版本）
    chain.fields["config_version"] = old.version

    # 按快照版本取到的是 90 分钟的那一版 → 时限依据记的是老版本
    resolved = effective_config(chain, current, registry)
    assert resolved.version == "stages-2026.12.03-0"
    assert resolved.by_seq(1).deadline_minutes == 90

    verdict = judge_missed(
        chain, current, now=START + timedelta(minutes=45), registry=registry
    )
    assert verdict.overdue is True
    assert verdict.config_version == "stages-2026.12.03-0"
    # 节点上定死的那把尺子不动：实际生效的时限仍是 30 分钟
    assert verdict.missed[0].deadline_minutes == 30
    assert verdict.missed[0].due_at == START + timedelta(minutes=30)

    # 不带注册表判 → 时限依据退到当前版本（事后看得清当时按哪一版口径）
    loose = judge_missed(chain, current, now=START + timedelta(minutes=45))
    assert loose.config_version == current.version


# ---------------------------------------------------------------------------
# 只判一次 + 完成时刻
# ---------------------------------------------------------------------------


def test_repeated_sweep_does_not_emit_duplicate_events(machine: ChainMachine) -> None:
    """同一环节只判一次：常驻巡检每分钟跑一次，不去重就会刷屏。"""
    chain = make_chain()
    machine.start(chain, at=START)
    now = START + timedelta(minutes=45)

    first = judge_missed(chain, machine.config, now=now)
    second = judge_missed(chain, machine.config, now=now + timedelta(minutes=1))

    assert len(first.emitted) == 1
    assert len(second.emitted) == 0
    # 判定结论照旧给得出（屏上仍然看得到「超了时」）
    assert second.overdue is True
    assert second.missed[0].overdue_seconds == first.missed[0].overdue_seconds + 60
    # 链上事件链里只有一条漏环记录
    assert len([e for e in chain.events if e.kind == MISSED_EVENT_KIND]) == 1


def test_completion_moment_is_the_next_stage_arrival(machine: ChainMachine) -> None:
    """一个环节**做完的时刻** = 下一个环节落下的那一刻。"""
    chain = make_chain()
    machine.start(chain, at=START)
    machine.advance(chain, 2, at=START + timedelta(minutes=10))
    assert completed_at_for(chain, 0) == START + timedelta(minutes=10)
    # 最后一个环节还在链上 → 还没做完
    assert completed_at_for(chain, 1) is None


# ---------------------------------------------------------------------------
# 接线与常驻巡检
# ---------------------------------------------------------------------------


def _wired(tmp_path):
    """接线层：责任通道表、派发器、出站投递口、落库口都接上。"""
    from blood_audit.outbound import Deliverer, HttpOutboundTransport
    from blood_audit.routing import Dispatcher, default_registry, load_route_table
    from blood_audit.stream import StreamStore
    from blood_audit.wiring import ChainWiring

    store = StreamStore(f"sqlite:///{tmp_path}/missed.db")
    registry = default_registry()
    wiring = ChainWiring(
        machine=ChainMachine(load_stage_config()),
        dispatcher=Dispatcher(registry, load_route_table()),
        registry=registry,
        deliverer=Deliverer(HttpOutboundTransport()),
        store=store,
        emr_base_url="http://127.0.0.1:1/emr",
        emr_token="test-token",
        sentinel_threshold=3,
    )
    return wiring, store


def test_wiring_pushes_the_missed_ring_event_to_the_stream(tmp_path) -> None:
    """接线层：判出的漏环转成 ``missed.ring`` 回流事件并落库。"""
    from blood_audit.stream import KIND_MISSED_RING

    wiring, store = _wired(tmp_path)
    chain = make_chain()
    ChainMachine(load_stage_config()).start(chain, at=START)
    wiring.track(chain)

    verdict = wiring.judge_missed_stages(chain, at=START + timedelta(minutes=45))

    assert verdict.overdue
    kinds = [event.kind for event in store.events_after(0)]
    assert KIND_MISSED_RING in kinds
    ring = [event for event in store.events_after(0) if event.kind == KIND_MISSED_RING][0]
    assert ring.bag_no == chain.bag_no
    assert ring.detail["stage"] == "用血申请"
    assert ring.detail["dept"] == "普外科"
    assert ring.detail["overdue_seconds"] == 15 * 60
    assert ring.detail["config_version"] == machine_version(chain)


def machine_version(chain) -> str:
    """链上快照的环节配置版本（时限依据）。"""
    return str((chain.fields or {}).get("config_version") or "")


def test_sweep_reports_only_newly_judged_chains(tmp_path) -> None:
    """巡检：只把**新判出**漏环的链报出来，不重复刷屏。"""
    wiring, _store = _wired(tmp_path)
    chain = make_chain()
    ChainMachine(load_stage_config()).start(chain, at=START)
    wiring.track(chain)

    first = wiring.sweep_missed_stages([chain], at=START + timedelta(minutes=45))
    assert len(first) == 1
    assert first[0].overdue

    second = wiring.sweep_missed_stages([chain], at=START + timedelta(minutes=46))
    assert second == []


def test_api_missed_lists_overdue_stages_and_separates_emergency(tmp_path) -> None:
    """受理台 ``/api/missed``：给出此刻的漏环，急救单列。"""
    from fastapi.testclient import TestClient

    from blood_audit.config import load_settings
    from blood_audit.serve import build_app
    from blood_audit.stream import StreamStore

    store = StreamStore(f"sqlite:///{tmp_path}/api.db")
    app = build_app(load_settings({"BLOOD_START_MODE": "degraded"}), store=store)
    client = TestClient(app)

    machine = ChainMachine(load_stage_config())
    regular = make_chain(bag_no="BT-2026-0611")
    emergency = make_chain(bag_no="BT-2026-0612", priority="急救", emergency=True)
    for chain, at in ((regular, START), (emergency, START)):
        machine.start(chain, at=at)
        # 回拨到「已经超时」的时点上：把节点的起点改早，due_at 随之变早
        chain.stages[-1].started_at = at - timedelta(minutes=60)
        chain.stages[-1].due_at = chain.stages[-1].started_at + timedelta(minutes=30)
        app.state.wiring.track(chain)

    payload = client.get("/api/missed").json()

    assert payload["count"] == 2
    assert payload["emergency"] == 1
    assert payload["regular"] == 1
    assert {item["bag_no"] for item in payload["missed"]} == {
        "BT-2026-0611",
        "BT-2026-0612",
    }
    # 值班表接上了 → 归属到此刻当班的普外科临床医师，不是「人未定」
    from blood_audit.routing.duty import load_duty_table

    on_duty = load_duty_table().resolve("普外科", "临床医师", datetime.now())
    assert on_duty.staff_id
    assert all(item["staff_id"] == on_duty.staff_id for item in payload["missed"])
    assert all(item["staff_unassigned"] is False for item in payload["missed"])
    assert all(item["dept"] == "普外科" for item in payload["missed"])
