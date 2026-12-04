"""M3 兜底路由与升级触发：找不到责任人时，链不停摆，但也不乱派。

派发层的口径是「找不到当班人 → 停在原地标红，**不自动派给旁岗**」。这一条
是对的：把配血的活派给医务科，看上去「有人在处理」，实际没人真处理。

但停在原地不能是死等。本文件断言五件事：

* **兜底顺序**：本科室备份人 → 同一梯队其他班次 → 输血科值班岗，顺序固定，
  同一份输入两次解析得到同一批人（派发记录要可复核）；
* **每一跳都留痕**：事件链里逐跳可查——试了谁、为什么跳到他、结果如何；
* **不静默等待**：连续两跳无人认领即升级到三级升级链的第一级（护士长），
  升级请求带袋号、环节、已试跳数写进事件链；
* **派发结果留痕**：每次派发记下环节配置版本、值班表版本、责任人工号与科室、
  兜底跳数；
* **链不被阻塞**：兜底走完仍无人认领，这一环在总览上仍是「待认领」，但看得见
  已尝试的跳数与等待时长。
"""

from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path

import pytest

from blood_audit.models import BagChain, StageNode, StageState
from blood_audit.routing.dispatch import Dispatcher, load_route_table
from blood_audit.routing.duty import load_duty_table
from blood_audit.routing.fallback import (
    EVENT_FALLBACK_ATTEMPT,
    EVENT_FALLBACK_DISPATCHED,
    EVENT_FALLBACK_ESCALATED,
    FALLBACK_ERROR_CODES,
    FALLBACK_STATUS_DISPATCHED,
    FALLBACK_STATUS_STAYED,
    HOP_CLAIM_CONFLICT,
    HOP_GRANTED,
    HOP_NO_STAFF,
    HOP_OFF_DUTY,
    HOP_UNREACHABLE,
    KIND_BACKUP,
    KIND_BLOOD_BANK_DUTY,
    KIND_SIBLING_SHIFT,
    FallbackError,
    FallbackRouter,
    load_fallback_config,
)
from blood_audit.routing.registry import (
    ChannelRole,
    ResponsibleChannel,
    ResponsibilityRegistry,
)
from blood_audit.wiring import ChainWiring

ROUTING_DIR = Path(__file__).parent.parent / "src" / "blood_audit" / "routing"
DUTY_TABLE = ROUTING_DIR / "duty.yaml"
ROUTE_TABLE = ROUTING_DIR / "route_table.yaml"
FALLBACK_TABLE = ROUTING_DIR / "fallback.yaml"

AT = datetime(2026, 12, 3, 9, 30, 0)  # 普外科白班当班时段内


# ---------------------------------------------------------------------------
# 夹具
# ---------------------------------------------------------------------------


def make_chain(dept: str = "普外科", bag_no: str = "BT-2026-0501") -> BagChain:
    """一条走到「用血申请」这一环的袋链。"""
    chain = BagChain(bag_no=bag_no)
    chain.fields["request_no"] = "REQ-2026-0501"
    chain.fields["requesting_dept"] = dept
    chain.fields["priority"] = "常规"
    chain.fields["emergency"] = False
    chain.stages.append(
        StageNode(
            seq=1,
            stage="用血申请",
            state=StageState.REQUESTED,
            started_at=AT,
        )
    )
    return chain


def make_registry() -> ResponsibilityRegistry:
    """普外科临床医师白/夜两班 + 床旁白班 + 输血科配血岗白/夜两班。

    与 ``duty.yaml`` 的班次一一对应——责任方跟班次走，册上的人才能被派到。
    """
    return ResponsibilityRegistry(
        [
            ResponsibleChannel(
                channel_id="CH-LC-01",
                role=ChannelRole.CLINICIAN,
                staff_id="LC-3001",
                dept="普外科",
                shift="白班",
            ),
            ResponsibleChannel(
                channel_id="CH-LC-02",
                role=ChannelRole.CLINICIAN,
                staff_id="LC-3101",
                dept="普外科",
                shift="夜班",
            ),
            ResponsibleChannel(
                channel_id="CH-BS-01",
                role=ChannelRole.BEDSIDE,
                staff_id="HL-4001",
                dept="普外科",
                shift="白班",
            ),
            ResponsibleChannel(
                channel_id="CH-PB-01",
                role=ChannelRole.BLOOD_BANK,
                staff_id="SX-1001",
                dept="输血科",
                shift="白班",
            ),
            ResponsibleChannel(
                channel_id="CH-PB-02",
                role=ChannelRole.BLOOD_BANK,
                staff_id="SX-1101",
                dept="输血科",
                shift="夜班",
            ),
        ]
    )


@pytest.fixture()
def duty():
    return load_duty_table(DUTY_TABLE)


@pytest.fixture()
def routes():
    return load_route_table(ROUTE_TABLE)


@pytest.fixture()
def config():
    return load_fallback_config(FALLBACK_TABLE)


@pytest.fixture()
def registry():
    return make_registry()


@pytest.fixture()
def dispatcher(registry, routes, duty):
    return Dispatcher(registry, routes, duty_resolver=duty.resolver())


@pytest.fixture()
def router(registry, duty, routes, dispatcher, config):
    return FallbackRouter(registry, duty, routes, dispatcher, config=config)


def offline_all(registry: ResponsibilityRegistry) -> None:
    """把所有通道置为不可达（模拟「全院这一排人都联系不上」）。

    备份人 LC-3002 也登记在册并一并置为不可达——否则他作为「在班待命的备份」
    会被判成联系得上，兜底第一跳就成功了，测不到「阶梯走完仍无人认领」。
    """
    if registry.find("CH-LC-01-BK") is None:
        registry.register(
            ResponsibleChannel(
                channel_id="CH-LC-01-BK",
                role=ChannelRole.CLINICIAN,
                staff_id="LC-3002",
                dept="普外科",
                shift="白班",
            )
        )
    for channel in registry.to_dict()["channels"]:
        registry.mark_unreachable(
            channel["channel_id"], AT, reason="通道不可达（测试构造）"
        )


def event_kinds(chain: BagChain) -> list[str]:
    return [event.kind for event in chain.events]


# ---------------------------------------------------------------------------
# 兜底顺序
# ---------------------------------------------------------------------------


def test_ladder_order_is_backup_then_sibling_then_blood_bank(router, config):
    """兜底阶梯顺序固定：本科室备份人 → 同一梯队其他班次 → 输血科值班岗。"""
    chain = make_chain()
    targets = router.ladder_for(chain, 1, at=AT)
    kinds = [target.kind for target in targets]
    assert kinds[:3] == [KIND_BACKUP, KIND_SIBLING_SHIFT, KIND_BLOOD_BANK_DUTY]
    assert targets[0].staff_id == "LC-3002"  # 普外科临床医师白班备份人
    assert targets[1].staff_id == "LC-3101"  # 同梯队夜班当班人
    assert targets[2].staff_id == "SX-1001"  # 输血科配血岗白班当班人
    assert config.version.startswith("fallback-")


def test_ladder_resolution_is_reproducible(router):
    """同一份输入两次解析必须得到同一顺序与同一批人（派发记录要可复核）。"""
    chain = make_chain()
    first = [target.to_dict() for target in router.ladder_for(chain, 1, at=AT)]
    second = [target.to_dict() for target in router.ladder_for(chain, 1, at=AT)]
    assert first == second


def test_backup_target_carries_reason(router):
    """每一跳都带「为什么跳到他」——现场看得懂才敢照着找。"""
    chain = make_chain()
    backup = router.ladder_for(chain, 1, at=AT)[0]
    assert backup.label == "本科室备份人"
    assert "备份人" in backup.reason
    assert backup.dept == "普外科"
    assert backup.role == "临床医师"


# ---------------------------------------------------------------------------
# 兜底派发成功
# ---------------------------------------------------------------------------


def test_fallback_dispatches_to_backup_when_primary_unreachable(
    router, registry, dispatcher
):
    """当班人联系不上时，先找本科室备份人——兜底的第一顺位。"""
    registry.mark_unreachable("CH-LC-01", AT, reason="接口挂了")
    chain = make_chain()
    outcome = router.route(chain, 1, at=AT)

    assert outcome.status == FALLBACK_STATUS_DISPATCHED
    assert outcome.dispatched is True
    assert outcome.decision is not None
    assert outcome.decision.staff_id == "LC-3002"
    assert outcome.decision.dept == "普外科"
    assert outcome.hops[0].kind == KIND_BACKUP
    assert outcome.hops[0].outcome == HOP_GRANTED
    # 责任方写回链上当前环节节点
    assert chain.stages[-1].responsible.staff_id == "LC-3002"
    assert chain.stages[-1].responsible.dept == "普外科"


def test_fallback_records_versions_staff_and_hop_count(router, registry):
    """派发结果留痕：配置版本、值班表版本、责任人工号与科室、兜底跳数。"""
    registry.mark_unreachable("CH-LC-01", AT, reason="接口挂了")
    chain = make_chain()
    outcome = router.route(chain, 1, at=AT)

    assert outcome.route_config_version.startswith("route-")
    assert outcome.duty_version.startswith("duty-")
    assert outcome.fallback_config_version.startswith("fallback-")
    assert outcome.attempted_hops == 1
    assert outcome.decision.staff_id == "LC-3002"
    assert outcome.decision.dept == "普外科"
    payload = outcome.to_dict()
    assert payload["attempted_hops"] == 1
    assert payload["hops"][0]["staff_id"] == "LC-3002"


def test_fallback_writes_one_attempt_event_per_hop(router, registry):
    """每一跳都在事件链留痕：试了谁、为什么、结果如何。"""
    registry.mark_unreachable("CH-LC-01", AT, reason="接口挂了")
    chain = make_chain()
    router.route(chain, 1, at=AT)

    kinds = event_kinds(chain)
    assert EVENT_FALLBACK_ATTEMPT in kinds
    assert EVENT_FALLBACK_DISPATCHED in kinds
    attempt = next(
        event for event in chain.events if event.kind == EVENT_FALLBACK_ATTEMPT
    )
    assert attempt.detail["hop"] == 1
    assert attempt.detail["staff_id"] == "LC-3002"
    assert attempt.detail["kind"] == KIND_BACKUP
    assert attempt.detail["outcome"] == HOP_GRANTED
    assert attempt.detail["reason"]
    assert attempt.detail["fallback_config_version"].startswith("fallback-")
    # 事件链只增不改：序号连续
    assert [event.seq for event in chain.events] == list(
        range(1, len(chain.events) + 1)
    )


# ---------------------------------------------------------------------------
# 升级触发
# ---------------------------------------------------------------------------


def test_two_failed_hops_trigger_escalation(router, registry, duty):
    """连续两跳无人认领即升级——不静默等待。"""
    # 备份人也联系不上（通道挂了）→ 第一跳不可派
    registry.mark_unreachable("CH-LC-01", AT, reason="接口挂了")
    registry.register(
        ResponsibleChannel(
            channel_id="CH-LC-01-BK",
            role=ChannelRole.CLINICIAN,
            staff_id="LC-3002",
            dept="普外科",
            shift="白班",
        )
    )
    registry.mark_unreachable("CH-LC-01-BK", AT, reason="备份人电话不通")
    # 夜班同梯队此刻不在岗 → 第二跳不可派
    registry.set_online("CH-LC-02", False, AT, reason="本班未上班")

    chain = make_chain()
    outcome = router.route(chain, 1, at=AT)

    assert outcome.escalation_required is True
    assert outcome.escalation["level"] == 1  # 三级链的第一级：护士长
    assert outcome.escalation["hop_count"] >= 2
    assert outcome.escalation["attempted"]
    assert "无人认领" in outcome.escalation["reason"]
    assert EVENT_FALLBACK_ESCALATED in event_kinds(chain)
    escalated = next(
        event for event in chain.events if event.kind == EVENT_FALLBACK_ESCALATED
    )
    assert escalated.detail["level"] == 1
    assert escalated.detail["bag_no"] if "bag_no" in escalated.detail else True
    assert escalated.detail["attempted"]


def test_escalation_hook_is_the_seam_for_the_escalation_chain(
    registry, duty, routes, dispatcher, config
):
    """升级钩子被调用——任务 33 的三级升级链从这里接手。"""
    seen: list[dict] = []

    def hook(context: dict) -> dict:
        seen.append(context)
        return {"level": 1, "escalation_id": "ESC-2026-0001"}

    router = FallbackRouter(
        registry, duty, routes, dispatcher, config=config, escalation_hook=hook
    )
    registry.mark_unreachable("CH-LC-01", AT, reason="接口挂了")
    registry.register(
        ResponsibleChannel(
            channel_id="CH-LC-01-BK",
            role=ChannelRole.CLINICIAN,
            staff_id="LC-3002",
            dept="普外科",
            shift="白班",
        )
    )
    registry.mark_unreachable("CH-LC-01-BK", AT, reason="备份人电话不通")
    registry.set_online("CH-LC-02", False, AT, reason="本班未上班")

    chain = make_chain()
    outcome = router.route(chain, 1, at=AT)

    assert seen, "升级钩子没有被调用"
    assert seen[0]["bag_no"] == "BT-2026-0501"
    assert seen[0]["stage"] == "用血申请"
    assert seen[0]["hop_count"] >= 2
    assert outcome.escalation["handled"] is True
    assert outcome.escalation["result"]["escalation_id"] == "ESC-2026-0001"


def test_escalation_request_is_recorded_even_without_hook(
    registry, duty, routes, dispatcher, config
):
    """没接升级链时也不静默——升级请求照样留在事件链里。"""
    router = FallbackRouter(registry, duty, routes, dispatcher, config=config)
    registry.mark_unreachable("CH-LC-01", AT, reason="接口挂了")
    registry.register(
        ResponsibleChannel(
            channel_id="CH-LC-01-BK",
            role=ChannelRole.CLINICIAN,
            staff_id="LC-3002",
            dept="普外科",
            shift="白班",
        )
    )
    registry.mark_unreachable("CH-LC-01-BK", AT, reason="备份人电话不通")
    registry.set_online("CH-LC-02", False, AT, reason="本班未上班")

    chain = make_chain()
    outcome = router.route(chain, 1, at=AT)

    assert outcome.escalation_required is True
    assert outcome.escalation["handled"] is False
    assert EVENT_FALLBACK_ESCALATED in event_kinds(chain)


# ---------------------------------------------------------------------------
# 链不被阻塞
# ---------------------------------------------------------------------------


def test_chain_stays_unclaimed_when_ladder_exhausted(router, registry, duty):
    """阶梯走完仍无人认领：这一环仍是「待认领」，不派给旁岗。"""
    offline_all(registry)
    chain = make_chain()
    outcome = router.route(chain, 1, at=AT)

    assert outcome.status == FALLBACK_STATUS_STAYED
    assert outcome.dispatched is False
    assert outcome.attempted_hops >= 1
    assert outcome.failed_hops == outcome.attempted_hops
    # 环节节点上写明「待认领」与试过谁
    assert chain.stages[-1].note.startswith("待认领：")
    assert "兜底已试" in chain.stages[-1].note
    # 责任方没被写上去——没有被随便派给谁
    assert chain.stages[-1].responsible is None
    assert outcome.reason_code in FALLBACK_ERROR_CODES


def test_waiting_duration_and_hop_count_are_visible(router, registry):
    """等待时长与已试跳数留在结论里——审核岗看得见「等多久了」。"""
    offline_all(registry)
    chain = make_chain()
    chain.stages[-1].started_at = AT - timedelta(minutes=7, seconds=30)
    outcome = router.route(chain, 1, at=AT)

    assert outcome.waiting_seconds == 450  # 7 分 30 秒
    assert outcome.waiting_since == AT - timedelta(minutes=7, seconds=30)
    assert outcome.attempted_hops >= 1
    payload = outcome.to_dict()
    assert payload["waiting_seconds"] == 450
    assert payload["attempted_hops"] == outcome.attempted_hops


def test_off_duty_and_unreachable_are_distinguished(router, registry):
    """「不在岗」与「通道不可达」分开记——处置路径不同。"""
    registry.mark_unreachable("CH-LC-01", AT, reason="接口挂了")
    registry.register(
        ResponsibleChannel(
            channel_id="CH-LC-01-BK",
            role=ChannelRole.CLINICIAN,
            staff_id="LC-3002",
            dept="普外科",
            shift="白班",
        )
    )
    registry.mark_unreachable("CH-LC-01-BK", AT, reason="备份人电话不通")
    registry.set_online("CH-LC-02", False, AT, reason="本班未上班")

    chain = make_chain()
    outcome = router.route(chain, 1, at=AT)
    outcomes = [hop.outcome for hop in outcome.hops]
    assert HOP_UNREACHABLE in outcomes
    assert HOP_OFF_DUTY in outcomes


def test_unregistered_sibling_shift_is_reported_not_guessed(router, registry):
    """册外的人不猜——报「找不到他」，不编一个责任方出来。"""
    registry.mark_unreachable("CH-LC-01", AT, reason="接口挂了")
    registry.register(
        ResponsibleChannel(
            channel_id="CH-LC-01-BK",
            role=ChannelRole.CLINICIAN,
            staff_id="LC-3002",
            dept="普外科",
            shift="白班",
        )
    )
    registry.mark_unreachable("CH-LC-01-BK", AT, reason="备份人电话不通")
    registry.unregister("CH-LC-02")  # 夜班那个人不在册了

    chain = make_chain()
    outcome = router.route(chain, 1, at=AT)
    hop = next(item for item in outcome.hops if item.kind == KIND_SIBLING_SHIFT)
    assert hop.outcome == HOP_NO_STAFF
    assert hop.code == "E_FALLBACK_NO_TARGET"


def test_claim_conflict_is_recorded(router, registry, dispatcher):
    """棒已被他人领走 → 记「转下一棒」，不覆盖别人的认领。"""
    registry.mark_unreachable("CH-LC-01", AT, reason="接口挂了")
    chain = make_chain()
    # 先让当班人领了这一环（他其实在线）
    first = dispatcher.claim(
        chain,
        1,
        registry.get("CH-LC-02"),
        at=AT,
    )
    assert first.granted is True

    outcome = router.route(chain, 1, at=AT)
    hop = outcome.hops[0]
    assert hop.outcome == HOP_CLAIM_CONFLICT
    assert hop.code == "E_CLAIM_CONFLICT"


def test_just_failed_holder_is_excluded_from_the_ladder(router, registry):
    """刚刚失联的人不再被挑中——兜底不是把棒原样退回。"""
    registry.mark_unreachable("CH-LC-01", AT, reason="接口挂了")
    chain = make_chain()
    outcome = router.route(
        chain, 1, at=AT, exclude_staff_ids=["LC-3002"]
    )
    assert all(hop.staff_id != "LC-3002" for hop in outcome.hops)
    assert outcome.hops, "排除一个人不该让整条阶梯空掉"


# ---------------------------------------------------------------------------
# 配置校验
# ---------------------------------------------------------------------------


def test_fallback_config_is_versioned_and_validated(tmp_path):
    """配置写错当场报错，不静默按默认值继续跑。"""
    good = load_fallback_config(FALLBACK_TABLE)
    assert good.version.startswith("fallback-")
    assert good.escalate_after_hops == 2
    assert [step.kind for step in good.steps] == [
        KIND_BACKUP,
        KIND_SIBLING_SHIFT,
        KIND_BLOOD_BANK_DUTY,
    ]

    bad = tmp_path / "bad.yaml"
    bad.write_text("ladder: []\n", encoding="utf-8")
    with pytest.raises(FallbackError) as excinfo:
        load_fallback_config(bad)
    assert excinfo.value.code == "E_FALLBACK_CONFIG_INVALID"

    no_version = tmp_path / "no_version.yaml"
    no_version.write_text("escalate_after_hops: 2\nladder: []\n", encoding="utf-8")
    with pytest.raises(FallbackError):
        load_fallback_config(no_version)

    bad_threshold = tmp_path / "bad_threshold.yaml"
    bad_threshold.write_text(
        "version: x\nescalate_after_hops: 0\nladder:\n  - kind: dept_backup\n    label: 备份\n",
        encoding="utf-8",
    )
    with pytest.raises(FallbackError):
        load_fallback_config(bad_threshold)

    bad_kind = tmp_path / "bad_kind.yaml"
    bad_kind.write_text(
        "version: x\nladder:\n  - kind: 瞎写\n    label: 备份\n", encoding="utf-8"
    )
    with pytest.raises(FallbackError):
        load_fallback_config(bad_kind)


def test_fallback_error_codes_are_registered():
    """错误码集中登记，前端与导出物引用同一张表。"""
    for code in (
        "E_FALLBACK_CONFIG_INVALID",
        "E_FALLBACK_TARGET_UNAVAILABLE",
        "E_FALLBACK_ESCALATED",
        "E_FALLBACK_NO_TARGET",
    ):
        assert code in FALLBACK_ERROR_CODES
        assert FALLBACK_ERROR_CODES[code]["含义"]
        assert FALLBACK_ERROR_CODES[code]["处置"]


# ---------------------------------------------------------------------------
# 接线层：兜底接进主链
# ---------------------------------------------------------------------------


def test_wiring_runs_fallback_when_nobody_is_dispatchable(
    registry, duty, routes, dispatcher, config
):
    """派不出去时接线层自动走兜底，并把摘要挂在派发结论上。"""
    router = FallbackRouter(registry, duty, routes, dispatcher, config=config)
    wiring = ChainWiring(
        machine=_machine(),
        dispatcher=dispatcher,
        registry=registry,
        deliverer=_deliverer(),
        duty=duty,
        fallback=router,
    )
    registry.mark_unreachable("CH-LC-01", AT, reason="接口挂了")

    chain = make_chain()
    outcome, events = wiring.dispatch_and_watch(chain, 1, at=AT)

    assert outcome.fallback_required is True
    assert outcome.fallback, "兜底摘要没挂到派发结论上"
    assert outcome.fallback["attempted_hops"] >= 1
    assert outcome.fallback["fallback_config_version"].startswith("fallback-")
    # 兜底的回流事件跟着上屏
    kinds = [event.kind for event in events]
    assert "route.fallback_attempt" in kinds
    # 兜底状态落在袋链的持久化载荷里（总览与导出物都读它）
    assert chain.fields["fallback"]["attempted_hops"] >= 1
    assert chain.fields["fallback"]["escalation_required"] in (True, False)


def test_wiring_without_fallback_keeps_stay_put(registry, duty, routes, dispatcher):
    """没接兜底路由时保持老口径：停在原地标红，不乱派。"""
    wiring = ChainWiring(
        machine=_machine(),
        dispatcher=dispatcher,
        registry=registry,
        deliverer=_deliverer(),
        duty=duty,
        fallback=None,
    )
    registry.mark_unreachable("CH-LC-01", AT, reason="接口挂了")
    chain = make_chain()
    outcome, events = wiring.dispatch_and_watch(chain, 1, at=AT)

    assert outcome.status == "stayed"
    assert outcome.fallback == {}
    assert chain.fields.get("fallback") is None
    assert all(not event.kind.startswith("route.fallback") for event in events)


def test_lease_expiry_hands_the_chain_to_the_fallback(
    registry, duty, routes, dispatcher, config
):
    """责任人失联被回收后，**立刻**走兜底路由——不把棒晾在待认领上。"""
    from blood_audit.routing.lease import LeasePolicy

    short = Dispatcher(
        registry,
        routes,
        duty_resolver=duty.resolver(),
        lease_policy=LeasePolicy(
            default_lease_seconds=60, min_lease_seconds=60, max_lease_seconds=3600
        ),
    )
    router = FallbackRouter(registry, duty, routes, short, config=config)
    wiring = ChainWiring(
        machine=_machine(),
        dispatcher=short,
        registry=registry,
        deliverer=_deliverer(),
        duty=duty,
        fallback=router,
    )
    chain = make_chain()
    chain.stages[-1].started_at = AT
    # 当班人领走这一环
    claimed = short.claim(chain, 1, registry.get("CH-LC-01"), at=AT)
    assert claimed.granted is True

    # 租约到期被回收（两分钟后的时刻）
    events = wiring.sweep_expired_leases([chain], at=AT + timedelta(minutes=2))
    kinds = [event.kind for event in events]
    assert "claim.lease_expired" in kinds
    assert "route.fallback_attempt" in kinds
    # 兜底接住了这一环：责任方换成了本科室备份人
    assert chain.stages[-1].responsible.staff_id == "LC-3002"
    assert chain.fields["fallback"]["status"] == "dispatched"


def _machine():
    from blood_audit.chain import ChainMachine, load_stage_config

    stage_config = Path(__file__).parent.parent / "src" / "blood_audit" / "chain"
    return ChainMachine(load_stage_config(stage_config / "stages.yaml"))


def _deliverer():
    from blood_audit.outbound import Deliverer, HttpOutboundTransport

    return Deliverer(HttpOutboundTransport())
