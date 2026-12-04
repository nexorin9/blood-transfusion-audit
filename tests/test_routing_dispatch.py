"""M3 责任通道注册与派发：注册表、路由与 claim 锁。

这一层管的是**棒交给谁**。链按环节往前走，每一棒都要落到一个真实可联系的
责任方身上；交重了就是串单，交空了就是漏环。

本文件断言三件事：

* **注册**：四类责任岗位登记在册，工号 / 科室 / 值班时段 / 在线状态齐全；
  身份重复、岗位不认识、缺工号缺科室都当场报错。**人不在岗**（排班）与
  **通道不可达**（故障）分开记，哨兵只归后者。
* **路由**：按版本化环节配置解析到具体通道，每次派发都留痕——命中的配置
  版本、责任方工号与科室，事后能复核「当时派给谁了」。没人可派时**停在原地
  并标红**，**不自动派给旁岗**。
* **claim 锁**：一条链同一时刻只有一个责任方领得到；并发 20 次派发只有一条
  claim 成功，其余转下一棒并写进事件链；**事件链只增不改**。
"""

from __future__ import annotations

import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from pathlib import Path

import pytest

from blood_audit.models import BagChain, EventRecord, StageNode, StageState
from blood_audit.routing.dispatch import (
    EVENT_ALL_OFFLINE,
    EVENT_CLAIM_CONFLICT,
    EVENT_DISPATCHED,
    EVENT_NO_CHANNEL,
    ROUTE_ERROR_CODES,
    STATUS_DISPATCHED,
    STATUS_STAYED,
    STATUS_SUPERSEDED,
    DispatchError,
    Dispatcher,
    describe,
    load_route_table,
)
from blood_audit.routing.registry import (
    CHANNEL_ROLES,
    ChannelRole,
    RegistryError,
    ResponsibleChannel,
    ResponsibilityRegistry,
    default_registry,
)

ROUTE_TABLE = Path(__file__).parent.parent / "src" / "blood_audit" / "routing" / "route_table.yaml"

NOW = datetime(2026, 12, 3, 9, 30, 0)


# ---------------------------------------------------------------------------
# 夹具
# ---------------------------------------------------------------------------


def make_chain(bag_no: str = "BT-2026-0201", dept: str = "普外科") -> BagChain:
    chain = BagChain(bag_no=bag_no)
    chain.fields["request_no"] = "REQ-2026-0201"
    chain.fields["requesting_dept"] = dept
    chain.fields["priority"] = "常规"
    return chain


def make_registry() -> ResponsibilityRegistry:
    """四类责任岗位各一名在岗人员（普外科申请）。"""
    return ResponsibilityRegistry(
        [
            ResponsibleChannel(
                channel_id="CH-PB-01",
                role=ChannelRole.BLOOD_BANK,
                staff_id="SX-1001",
                dept="输血科",
                shift="全天",
            ),
            ResponsibleChannel(
                channel_id="CH-LC-01",
                role=ChannelRole.CLINICIAN,
                staff_id="LC-3001",
                dept="普外科",
                shift="白班",
            ),
            ResponsibleChannel(
                channel_id="CH-BS-01",
                role=ChannelRole.BEDSIDE,
                staff_id="HL-4001",
                dept="普外科",
                shift="白班",
            ),
            ResponsibleChannel(
                channel_id="CH-YW-01",
                role=ChannelRole.MEDICAL_AFFAIRS,
                staff_id="YW-2001",
                dept="医务科",
                shift="常白班",
            ),
        ]
    )


@pytest.fixture()
def routes():
    return load_route_table(ROUTE_TABLE)


@pytest.fixture()
def dispatcher(routes):
    return Dispatcher(make_registry(), routes)


# ---------------------------------------------------------------------------
# 注册表
# ---------------------------------------------------------------------------


def test_registry_registers_four_roles():
    registry = make_registry()
    assert set(CHANNEL_ROLES) == {"配血岗", "临床医师", "床旁护理", "医务科"}
    assert len(registry.online_ids()) == 4
    channel = registry.get("CH-LC-01")
    assert channel.staff_id == "LC-3001"
    assert channel.dept == "普外科"
    assert channel.shift == "白班"
    assert channel.online is True


def test_registry_rejects_duplicate_identity():
    registry = make_registry()
    with pytest.raises(RegistryError) as excinfo:
        registry.register(
            ResponsibleChannel(
                channel_id="CH-LC-01",
                role=ChannelRole.CLINICIAN,
                staff_id="LC-9999",
                dept="普外科",
            )
        )
    assert "身份重复" in str(excinfo.value)


def test_registry_rejects_unknown_role_and_missing_fields():
    registry = ResponsibilityRegistry()
    with pytest.raises(RegistryError):
        registry.register(
            ResponsibleChannel(
                channel_id="CH-X-01",
                role="药剂科",
                staff_id="X-1",
                dept="药剂科",
            )
        )
    with pytest.raises(RegistryError):
        registry.register(
            ResponsibleChannel(
                channel_id="CH-X-02", role=ChannelRole.CLINICIAN, staff_id="", dept="普外科"
            )
        )
    with pytest.raises(RegistryError):
        registry.register(
            ResponsibleChannel(
                channel_id="CH-X-03", role=ChannelRole.CLINICIAN, staff_id="X-3", dept=""
            )
        )


def test_unreachable_channel_goes_sentinel_not_merely_offline():
    """通道不可达 = 故障（哨兵）；人不在岗 = 排班。两者处置路径不同，分开记。"""
    registry = make_registry()
    registry.mark_unreachable("CH-BS-01", NOW, reason="床旁回传通道超时")
    channel = registry.get("CH-BS-01")
    assert channel.sentinel is True
    assert channel.online is False
    assert channel.failure_count == 1
    assert channel.last_error == "床旁回传通道超时"
    assert "CH-BS-01" in registry.sentinel_ids()
    assert "CH-BS-01" not in registry.online_ids()


def test_probe_recovers_channel_from_sentinel():
    registry = make_registry()
    registry.probe("CH-BS-01", ok=False, at=NOW, reason="超时")
    assert registry.get("CH-BS-01").sentinel is True
    registry.probe("CH-BS-01", ok=True, at=NOW)
    channel = registry.get("CH-BS-01")
    assert channel.sentinel is False
    assert channel.online is True
    assert channel.failure_count == 0


def test_set_online_does_not_touch_sentinel():
    registry = make_registry()
    registry.mark_unreachable("CH-BS-01", NOW, reason="通道挂了")
    registry.set_online("CH-BS-01", online=True, at=NOW)
    assert registry.get("CH-BS-01").sentinel is True


# ---------------------------------------------------------------------------
# 路由表（版本化配置）
# ---------------------------------------------------------------------------


def test_route_table_is_versioned_and_has_nine_stages(routes):
    assert routes.version
    assert len(routes.rules) == 9
    assert [rule.seq for rule in routes.rules] == list(range(1, 10))
    assert routes.by_seq(9).role == ChannelRole.MEDICAL_AFFAIRS


def test_route_table_rejects_invalid_config(tmp_path):
    bad_role = tmp_path / "bad_role.yaml"
    bad_role.write_text(
        "version: v1\nstages:\n  - {seq: 1, stage: 用血申请, role: 药剂科, dept_from: fixed, dept: 药剂科}\n",
        encoding="utf-8",
    )
    with pytest.raises(DispatchError) as excinfo:
        load_route_table(bad_role)
    assert excinfo.value.code == "E_ROUTE_CONFIG_INVALID"

    gap = tmp_path / "gap.yaml"
    gap.write_text(
        "version: v1\nstages:\n  - {seq: 1, stage: 用血申请, role: 临床医师, dept_from: request_dept}\n"
        "  - {seq: 3, stage: 配血, role: 配血岗, dept_from: fixed, dept: 输血科}\n",
        encoding="utf-8",
    )
    with pytest.raises(DispatchError) as excinfo:
        load_route_table(gap)
    assert "连续" in str(excinfo.value)

    missing_dept = tmp_path / "missing_dept.yaml"
    missing_dept.write_text(
        "version: v1\nstages:\n  - {seq: 1, stage: 配血, role: 配血岗, dept_from: fixed}\n",
        encoding="utf-8",
    )
    with pytest.raises(DispatchError) as excinfo:
        load_route_table(missing_dept)
    assert excinfo.value.code == "E_ROUTE_CONFIG_INVALID"


# ---------------------------------------------------------------------------
# 路由解析
# ---------------------------------------------------------------------------


def test_resolve_uses_request_dept_and_fixed_dept(dispatcher):
    chain = make_chain()
    # 临床输血（seq 6）按申请科室解析到床旁护理
    bedside = dispatcher.candidates(chain, 6)
    assert [c.channel_id for c in bedside] == ["CH-BS-01"]
    assert bedside[0].dept == "普外科"
    # 配血（seq 4）按写死科室解析到输血科
    blood_bank = dispatcher.candidates(chain, 4)
    assert [c.channel_id for c in blood_bank] == ["CH-PB-01"]
    assert blood_bank[0].dept == "输血科"


def test_resolve_is_department_scoped(dispatcher):
    """普外科的临床医师不是骨科的临床医师——不能串单。"""
    ortho = make_chain("BT-2026-0202", dept="骨科")
    assert dispatcher.candidates(ortho, 1) == []


def test_dispatch_records_config_version_staff_and_dept(dispatcher):
    chain = make_chain()
    outcome = dispatcher.dispatch(chain, 6, at=NOW)
    assert outcome.status == STATUS_DISPATCHED
    assert outcome.decision is not None
    assert outcome.decision.staff_id == "HL-4001"
    assert outcome.decision.dept == "普外科"
    assert outcome.decision.role == ChannelRole.BEDSIDE
    assert outcome.decision.config_version == dispatcher.route_table.version
    assert outcome.decision.source_anchor.startswith("route_table.yaml#")
    assert "seq=6" in outcome.decision.source_anchor
    # 派发记录写进事件链：版本、工号、科室都在
    dispatched = [e for e in chain.events if e.kind == EVENT_DISPATCHED]
    assert len(dispatched) == 1
    detail = dispatched[0].detail
    assert detail["config_version"] == dispatcher.route_table.version
    assert detail["staff_id"] == "HL-4001"
    assert detail["dept"] == "普外科"
    assert detail["channel_id"] == "CH-BS-01"
    assert dispatched[0].subject == "HL-4001"


def test_dispatch_writes_responsible_back_to_chain_node(dispatcher):
    chain = make_chain()
    chain.add_stage(StageNode(seq=6, stage="临床输血", state=StageState.TRANSFUSED))
    dispatcher.dispatch(chain, 6, at=NOW)
    node = chain.stages[-1]
    assert node.responsible is not None
    assert node.responsible.staff_id == "HL-4001"
    assert node.responsible.dept == "普外科"


# ---------------------------------------------------------------------------
# 没人可派：停在原地并标红，不派给旁岗
# ---------------------------------------------------------------------------


def test_no_one_online_stays_and_flags_red(dispatcher):
    registry = dispatcher.registry
    registry.set_online("CH-BS-01", online=False, at=NOW, reason="下班")
    chain = make_chain()
    outcome = dispatcher.dispatch(chain, 6, at=NOW)
    assert outcome.status == STATUS_STAYED
    assert outcome.alert_level == "red"
    assert outcome.reason_code == "E_ROUTE_ALL_OFFLINE"
    assert "无人可派" in outcome.reason
    assert outcome.decision is None
    assert [e.kind for e in chain.events] == [EVENT_ALL_OFFLINE]


def test_unreachable_channel_is_not_dispatched_to(dispatcher):
    registry = dispatcher.registry
    registry.mark_unreachable("CH-BS-01", NOW, reason="床旁通道不可达")
    chain = make_chain()
    outcome = dispatcher.dispatch(chain, 6, at=NOW)
    assert outcome.status == STATUS_STAYED
    assert outcome.alert_level == "red"
    assert outcome.reason_code == "E_ROUTE_ALL_OFFLINE"
    # 不自动派给旁岗：没有任何别的岗位的人被派上
    assert outcome.decision is None
    assert all(attempt.staff_id == "" for attempt in outcome.attempts)


def test_stuck_stage_is_not_handed_to_a_side_post(dispatcher):
    """床旁护理不在岗时，不能把活派给配血岗或医务科——那等于没人真处理。"""
    registry = dispatcher.registry
    registry.set_online("CH-BS-01", online=False, at=NOW, reason="下班")
    chain = make_chain()
    dispatcher.dispatch(chain, 6, at=NOW)
    event = chain.events[-1]
    assert event.detail["role"] == ChannelRole.BEDSIDE
    assert event.detail["dept"] == "普外科"
    assert event.detail["candidates"][0]["role_label"] == "床旁护理"


def test_missing_channel_for_department_stays_red(dispatcher):
    chain = make_chain("BT-2026-0203", dept="骨科")
    outcome = dispatcher.dispatch(chain, 6, at=NOW)
    assert outcome.status == STATUS_STAYED
    assert outcome.alert_level == "red"
    assert outcome.reason_code == "E_ROUTE_NO_CHANNEL"
    assert [e.kind for e in chain.events] == [EVENT_NO_CHANNEL]


def test_missing_request_dept_stays_red(dispatcher):
    chain = BagChain(bag_no="BT-2026-0204")
    outcome = dispatcher.dispatch(chain, 1, at=NOW)
    assert outcome.status == STATUS_STAYED
    assert outcome.reason_code == "E_ROUTE_NO_CHANNEL"
    assert "申请科室缺失" in outcome.reason


def test_describe_renders_a_readable_line(dispatcher):
    chain = make_chain()
    outcome = dispatcher.dispatch(chain, 6, at=NOW)
    text = describe(outcome)
    assert "临床输血" in text
    assert "HL-4001" in text
    assert dispatcher.route_table.version in text


# ---------------------------------------------------------------------------
# claim 锁
# ---------------------------------------------------------------------------


def test_second_dispatch_on_same_stage_is_superseded(dispatcher):
    chain = make_chain()
    first = dispatcher.dispatch(chain, 6, at=NOW)
    second = dispatcher.dispatch(chain, 6, at=NOW)
    assert first.status == STATUS_DISPATCHED
    assert second.status == STATUS_SUPERSEDED
    assert second.reason_code == "E_CLAIM_CONFLICT"
    # 棒不重复派出：持有人还是第一个
    holder = dispatcher.holder(chain.bag_no)
    assert holder is not None
    assert holder.staff_id == "HL-4001"
    assert holder.seq == 6


def test_conflict_is_written_into_event_chain(dispatcher):
    chain = make_chain()
    dispatcher.dispatch(chain, 6, at=NOW)
    dispatcher.dispatch(chain, 6, at=NOW)
    conflicts = [e for e in chain.events if e.kind == EVENT_CLAIM_CONFLICT]
    assert len(conflicts) == 1
    assert conflicts[0].detail["handover"] == "转下一棒"
    assert conflicts[0].detail["holder_staff_id"] == "HL-4001"
    assert conflicts[0].detail["code"] == "E_CLAIM_CONFLICT"


def test_claim_moves_to_next_stage_and_releases_previous(dispatcher):
    """链往前走一环时，上一环的认领自动释放，不占着棒。"""
    chain = make_chain()
    dispatcher.dispatch(chain, 6, at=NOW)
    assert dispatcher.holder(chain.bag_no).seq == 6
    outcome = dispatcher.dispatch(chain, 7, at=NOW)
    assert outcome.status == STATUS_DISPATCHED
    assert outcome.released_stage == 6
    assert dispatcher.holder(chain.bag_no).seq == 7


def test_release_frees_the_chain(dispatcher):
    chain = make_chain()
    dispatcher.dispatch(chain, 6, at=NOW)
    assert dispatcher.release(chain.bag_no) is True
    assert dispatcher.holder(chain.bag_no) is None
    again = dispatcher.dispatch(chain, 6, at=NOW)
    assert again.status == STATUS_DISPATCHED


# ---------------------------------------------------------------------------
# 并发：20 次派发同一链，只有一条 claim 成功
# ---------------------------------------------------------------------------


def test_concurrent_dispatch_claims_exactly_once(dispatcher):
    chain = make_chain("BT-2026-0301")
    barrier = threading.Barrier(20)

    def worker() -> str:
        barrier.wait(timeout=10)
        return dispatcher.dispatch(chain, 6, at=NOW).status

    with ThreadPoolExecutor(max_workers=20) as pool:
        statuses = list(pool.map(lambda _: worker(), range(20)))

    assert statuses.count(STATUS_DISPATCHED) == 1
    assert statuses.count(STATUS_SUPERSEDED) == 19

    holder = dispatcher.holder(chain.bag_no)
    assert holder is not None
    assert holder.staff_id == "HL-4001"

    dispatched = [e for e in chain.events if e.kind == EVENT_DISPATCHED]
    conflicts = [e for e in chain.events if e.kind == EVENT_CLAIM_CONFLICT]
    assert len(dispatched) == 1
    assert len(conflicts) == 19


def test_concurrent_dispatch_event_chain_only_grows(dispatcher):
    chain = make_chain("BT-2026-0302")
    chain.events.append(
        EventRecord(
            seq=1,
            kind="chain.accepted",
            bag_no=chain.bag_no,
            at=NOW,
            subject="SX-1001",
        )
    )
    before = [event.to_dict() for event in chain.events]
    barrier = threading.Barrier(20)

    def worker() -> None:
        barrier.wait(timeout=10)
        dispatcher.dispatch(chain, 6, at=NOW)

    with ThreadPoolExecutor(max_workers=20) as pool:
        list(pool.map(lambda _: worker(), range(20)))

    after = [event.to_dict() for event in chain.events]
    # 只增不改：原有那一条逐字段不变，新事件只往后追加
    assert after[: len(before)] == before
    assert len(after) > len(before)
    assert len(after) == 1 + 20
    # 序号连续、不重不乱
    assert [event["seq"] for event in after] == list(range(1, len(after) + 1))


def test_concurrent_dispatch_does_not_double_assign_same_channel(dispatcher):
    """并发派发不得把同一条链同时落到两个责任方身上。"""
    chain = make_chain("BT-2026-0303")
    barrier = threading.Barrier(20)
    seen: list[str] = []

    def worker() -> None:
        barrier.wait(timeout=10)
        outcome = dispatcher.dispatch(chain, 6, at=NOW)
        if outcome.decision is not None:
            seen.append(outcome.decision.staff_id)

    with ThreadPoolExecutor(max_workers=20) as pool:
        list(pool.map(lambda _: worker(), range(20)))

    assert seen == ["HL-4001"]


# ---------------------------------------------------------------------------
# 错误码表
# ---------------------------------------------------------------------------


def test_route_error_codes_are_registered():
    for code in ("E_ROUTE_CONFIG_INVALID", "E_ROUTE_NO_CHANNEL",
                 "E_ROUTE_ALL_OFFLINE", "E_CLAIM_CONFLICT"):
        assert code in ROUTE_ERROR_CODES
        assert ROUTE_ERROR_CODES[code]["含义"]
        assert ROUTE_ERROR_CODES[code]["处置"]


def test_default_registry_is_usable(routes):
    dispatcher = Dispatcher(default_registry(), routes)
    chain = make_chain()
    outcome = dispatcher.dispatch(chain, 6, at=NOW)
    assert outcome.status == STATUS_DISPATCHED
    assert outcome.decision.staff_id == "HL-4001"
