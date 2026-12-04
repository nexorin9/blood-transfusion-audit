"""M3 认领租约与过期回收：锁不解决宕机，租约解决。

第七条任务把 claim 从「一把锁」升级成「一份租约」。锁只解决并发——同一链同一
时刻只有一个责任方领得到；**锁不解决宕机**：责任人领了活就断线，锁会永远挂着，
这一环在总览上看着「有人在做」，实际没人做，漏环也一直没人负责。

本文件断言五件事：

* **领锁即签租约**——认领时写下责任人工号、租约到期时间与心跳时间戳；租约
  时长**随环节时限取**（急救袋次走缩短后的时限）；
* **续租**——责任方处理中按周期续一次，续租失败即视为失联；
* **过期回收**——租约到期未续，认领自动释放，环节回到待认领，交兜底路由接手；
* **回收不静默**——释放与回收都在事件链留痕：前一责任人工号、租约时长、原因；
* **原责任人不能再写这一环**——棒已经不在他手上了，他再提交就是替别人签字。
"""

from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from blood_audit.chain import ChainMachine, load_stage_config
from blood_audit.chain.deadline import deadline_seconds
from blood_audit.config import CREDENTIAL_SPECS, load_settings
from blood_audit.models import BagChain, StageNode, StageState
from blood_audit.routing.dispatch import (
    EVENT_CLAIM_RELEASED,
    EVENT_LEASE_EXPIRED,
    Dispatcher,
    load_route_table,
)
from blood_audit.routing.lease import (
    LEASE_ERROR_CODES,
    ClaimLease,
    LeaseError,
    LeasePolicy,
)
from blood_audit.routing.registry import (
    ChannelRole,
    ResponsibleChannel,
    ResponsibilityRegistry,
)
from blood_audit.serve import build_app
from blood_audit.stream import StreamStore
from blood_audit.wiring import ChainWiring

ROUTE_TABLE = (
    Path(__file__).parent.parent / "src" / "blood_audit" / "routing" / "route_table.yaml"
)

CREDENTIAL_KEYS = tuple(spec.env_key for spec in CREDENTIAL_SPECS)

NOW = datetime(2026, 12, 3, 9, 30, 0)


# ---------------------------------------------------------------------------
# 夹具
# ---------------------------------------------------------------------------


def make_chain(bag_no: str = "BT-2026-0401", dept: str = "普外科") -> BagChain:
    chain = BagChain(bag_no=bag_no)
    chain.fields["request_no"] = "REQ-2026-0401"
    chain.fields["requesting_dept"] = dept
    chain.fields["priority"] = "常规"
    chain.fields["emergency"] = False
    return chain


def make_registry() -> ResponsibilityRegistry:
    return ResponsibilityRegistry(
        [
            ResponsibleChannel(
                channel_id="CH-BS-01",
                role=ChannelRole.BEDSIDE,
                staff_id="HL-4001",
                dept="普外科",
                shift="白班",
            ),
            ResponsibleChannel(
                channel_id="CH-LC-01",
                role=ChannelRole.CLINICIAN,
                staff_id="LC-3001",
                dept="普外科",
                shift="白班",
            ),
        ]
    )


@pytest.fixture()
def routes():
    return load_route_table(ROUTE_TABLE)


@pytest.fixture()
def dispatcher(routes):
    """派发器：认领即签租约，租约时长取缺省口径。"""
    return Dispatcher(make_registry(), routes)


@pytest.fixture()
def short_lease_dispatcher(routes):
    """派发器：租约只有 60 秒（环节时限 1 分钟），便于测过期回收。"""
    return Dispatcher(
        make_registry(),
        routes,
        lease_policy=LeasePolicy(
            default_lease_seconds=60, min_lease_seconds=60, max_lease_seconds=3600
        ),
        deadline_resolver=lambda chain, seq: 60,
    )


def claimed_chain(dispatcher: Dispatcher, seq: int = 6, at: datetime = NOW):
    """领一环并把节点补上（回收要在节点上写「待认领：责任人失联」）。"""
    chain = make_chain()
    chain.stages.append(
        StageNode(
            seq=seq,
            stage="临床输血",
            state=StageState.TRANSFUSED,
            started_at=at,
        )
    )
    outcome = dispatcher.dispatch(chain, seq, at=at)
    assert outcome.status == "dispatched"
    return chain


# ---------------------------------------------------------------------------
# 租约口径
# ---------------------------------------------------------------------------


def test_lease_duration_follows_the_stage_deadline(routes):
    """租约时长随环节时限取：环节 30 分钟走完，租约也是 30 分钟。"""
    dispatcher = Dispatcher(
        make_registry(), routes, deadline_resolver=lambda chain, seq: 30 * 60
    )
    chain = claimed_chain(dispatcher)
    lease = dispatcher.holder(chain.bag_no).lease
    assert lease.lease_seconds == 1800
    assert lease.expires_at == NOW + timedelta(seconds=1800)


def test_lease_duration_is_clamped_to_the_policy_bounds(routes):
    """租约有上下限：太短的时限不至于让人来不及反应，太长的不至于几天没人管。"""
    policy = LeasePolicy(min_lease_seconds=60, max_lease_seconds=3600)
    assert policy.lease_seconds_for(5) == 60
    assert policy.lease_seconds_for(99999) == 3600
    assert policy.lease_seconds_for(1200) == 1200


def test_lease_falls_back_to_the_default_when_the_deadline_is_unknown(dispatcher):
    """环节时限查不到时取缺省租约，不猜。"""
    chain = claimed_chain(dispatcher)
    lease = dispatcher.holder(chain.bag_no).lease
    assert lease.lease_seconds == LeasePolicy().default_lease_seconds


def test_emergency_chain_gets_the_shorter_deadline():
    """急救袋次走缩短后的时限——租约也跟着短，急救等不得。"""
    machine = ChainMachine(load_stage_config())
    chain = make_chain()
    chain.fields["emergency"] = True
    spec = machine.config.by_seq(1)
    assert deadline_seconds(chain, spec) == spec.emergency_deadline_minutes * 60
    chain.fields["emergency"] = False
    assert deadline_seconds(chain, spec) == spec.deadline_minutes * 60


# ---------------------------------------------------------------------------
# 领锁即签租约
# ---------------------------------------------------------------------------


def test_claim_records_holder_lease_expiry_and_heartbeat(dispatcher):
    chain = claimed_chain(dispatcher)
    lease = dispatcher.holder(chain.bag_no).lease
    assert lease is not None
    assert lease.staff_id == "HL-4001"
    assert lease.dept == "普外科"
    assert lease.claimed_at == NOW
    assert lease.heartbeat_at == NOW
    assert lease.expires_at > NOW
    assert lease.renew_count == 0


def test_lease_carries_the_route_config_version_and_anchor(dispatcher):
    """租约带路由表版本与来源坐标——事后复核「当时按哪一版口径派的」。"""
    chain = claimed_chain(dispatcher)
    lease = dispatcher.holder(chain.bag_no).lease
    assert lease.config_version == dispatcher.route_table.version
    assert lease.source_anchor.endswith("/stages/seq=6")


def test_claim_payload_exposes_the_lease(dispatcher):
    chain = claimed_chain(dispatcher)
    payload = dispatcher.holder(chain.bag_no).to_dict(NOW)
    assert payload["lease"]["staff_id"] == "HL-4001"
    assert payload["lease"]["expired"] is False
    assert payload["lease"]["remaining_seconds"] == payload["lease"]["lease_seconds"]


# ---------------------------------------------------------------------------
# 续租（心跳）
# ---------------------------------------------------------------------------


def test_renew_extends_the_lease_and_counts_the_heartbeat(dispatcher):
    chain = claimed_chain(dispatcher)
    later = NOW + timedelta(seconds=30)
    outcome = dispatcher.renew(chain.bag_no, "HL-4001", at=later)
    assert outcome.ok is True
    assert outcome.code == ""
    assert outcome.renew_count == 1
    lease = dispatcher.holder(chain.bag_no).lease
    assert lease.heartbeat_at == later
    assert lease.expires_at == later + timedelta(seconds=lease.lease_seconds)


def test_renew_by_another_staff_is_refused_with_a_fixed_code(dispatcher):
    """不是持有人续租 → 拒。固定码，不让前端靠文案判断。"""
    chain = claimed_chain(dispatcher)
    outcome = dispatcher.renew(chain.bag_no, "LC-3001", at=NOW)
    assert outcome.ok is False
    assert outcome.code == "E_LEASE_NOT_HOLDER"
    assert outcome.code in LEASE_ERROR_CODES
    assert "HL-4001" in outcome.reason


def test_renew_after_the_lease_expired_is_treated_as_lost_contact(short_lease_dispatcher):
    """租约已过期还来续租 → 视为失联（lost_contact），不是普通失败。"""
    dispatcher = short_lease_dispatcher
    chain = claimed_chain(dispatcher)
    outcome = dispatcher.renew(
        chain.bag_no, "HL-4001", at=NOW + timedelta(seconds=61)
    )
    assert outcome.ok is False
    assert outcome.code == "E_LEASE_EXPIRED"
    assert outcome.lost_contact is True


def test_renew_without_a_claim_is_refused_with_a_fixed_code(dispatcher):
    outcome = dispatcher.renew("BT-2026-9999", "HL-4001", at=NOW)
    assert outcome.ok is False
    assert outcome.code == "E_LEASE_NOT_FOUND"


def test_renew_does_not_write_to_the_event_chain(dispatcher):
    """心跳不是业务事实——写进事件链会把审计凭据冲垮。"""
    chain = claimed_chain(dispatcher)
    before = len(chain.events)
    dispatcher.renew(chain.bag_no, "HL-4001", at=NOW + timedelta(seconds=10))
    dispatcher.renew(chain.bag_no, "HL-4001", at=NOW + timedelta(seconds=20))
    assert len(chain.events) == before


# ---------------------------------------------------------------------------
# 过期回收
# ---------------------------------------------------------------------------


def test_expired_lease_is_reclaimed_and_the_claim_is_released(short_lease_dispatcher):
    dispatcher = short_lease_dispatcher
    chain = claimed_chain(dispatcher)
    assert dispatcher.holder(chain.bag_no) is not None

    outcome = dispatcher.reclaim_expired(chain, at=NOW + timedelta(seconds=61))
    assert outcome is not None
    assert outcome.ok is True
    assert outcome.action == "reclaim"
    assert outcome.staff_id == "HL-4001"
    assert dispatcher.holder(chain.bag_no) is None


def test_reclaim_writes_a_lost_contact_event_with_the_previous_holder(short_lease_dispatcher):
    """回收留痕：前一责任人工号、租约时长、回收原因都在事件链里。"""
    dispatcher = short_lease_dispatcher
    chain = claimed_chain(dispatcher)
    dispatcher.reclaim_expired(chain, at=NOW + timedelta(seconds=61))

    expired = [e for e in chain.events if e.kind == EVENT_LEASE_EXPIRED]
    assert len(expired) == 1
    detail = expired[0].detail
    assert detail["previous_staff_id"] == "HL-4001"
    assert detail["previous_dept"] == "普外科"
    assert detail["lease_seconds"] == 60
    assert "责任人失联" in detail["reason"]
    assert detail["code"] == "E_LEASE_EXPIRED"


def test_reclaim_marks_the_stage_as_pending_claim_on_the_node(short_lease_dispatcher):
    """环节回到待认领——节点上写明为什么，不是一个光秃秃的「待认领」。"""
    dispatcher = short_lease_dispatcher
    chain = claimed_chain(dispatcher)
    dispatcher.reclaim_expired(chain, at=NOW + timedelta(seconds=61))
    node = chain.stages[-1]
    assert node.note.startswith("待认领：")
    assert "责任人失联" in node.note


def test_a_live_lease_is_never_touched(short_lease_dispatcher):
    """租约没到期就不动——不把还在干活的人的棒抢走。"""
    dispatcher = short_lease_dispatcher
    chain = claimed_chain(dispatcher)
    assert dispatcher.reclaim_expired(chain, at=NOW + timedelta(seconds=30)) is None
    assert dispatcher.holder(chain.bag_no) is not None
    assert [e for e in chain.events if e.kind == EVENT_LEASE_EXPIRED] == []


def test_reclaim_signals_the_fallback_route(short_lease_dispatcher):
    """回收把这一环交给兜底路由（第 24 条接手）：带原因，不静默等待。"""
    dispatcher = short_lease_dispatcher
    chain = claimed_chain(dispatcher)
    outcome = dispatcher.reclaim_expired(chain, at=NOW + timedelta(seconds=61))
    assert outcome.fallback_required is True
    assert "责任人失联" in outcome.fallback_reason


def test_reclaim_keeps_a_ledger_of_what_was_reclaimed(short_lease_dispatcher):
    dispatcher = short_lease_dispatcher
    chain = claimed_chain(dispatcher)
    dispatcher.reclaim_expired(chain, at=NOW + timedelta(seconds=61))
    record = dispatcher.reclaimed(chain.bag_no)
    assert record is not None
    assert record.staff_id == "HL-4001"
    assert record.lease_seconds == 60
    assert record.lost_contact is True
    assert len(dispatcher.reclaimed_records()) == 1


def test_expire_claims_lists_the_expired_leases_without_releasing(short_lease_dispatcher):
    """派发器不知道链对象，因此这一层只判「哪些到期了」，释放交给上层。"""
    dispatcher = short_lease_dispatcher
    chain = claimed_chain(dispatcher)
    expired = dispatcher.expire_claims(at=NOW + timedelta(seconds=61))
    assert len(expired) == 1
    assert expired[0].staff_id == "HL-4001"
    # 只列不释放：真正的释放要写事件链
    assert dispatcher.holder(chain.bag_no) is not None


# ---------------------------------------------------------------------------
# 写入门禁：原责任人不能再写这一环
# ---------------------------------------------------------------------------


def test_the_lease_holder_may_write_the_stage(dispatcher):
    chain = claimed_chain(dispatcher)
    holder = dispatcher.require_holder(chain.bag_no, "HL-4001", seq=6, at=NOW)
    assert holder.staff_id == "HL-4001"


def test_the_previous_holder_cannot_write_after_the_lease_was_reclaimed(
    short_lease_dispatcher,
):
    """租约一回收，原责任人的写入当场被拒——棒已经不在他手上了。"""
    dispatcher = short_lease_dispatcher
    chain = claimed_chain(dispatcher)
    dispatcher.reclaim_expired(chain, at=NOW + timedelta(seconds=61))
    with pytest.raises(LeaseError) as excinfo:
        dispatcher.require_holder(
            chain.bag_no, "HL-4001", seq=6, at=NOW + timedelta(seconds=62)
        )
    assert excinfo.value.code == "E_LEASE_EXPIRED"
    assert "HL-4001" in excinfo.value.message


def test_another_staff_cannot_write_the_stage(dispatcher):
    chain = claimed_chain(dispatcher)
    with pytest.raises(LeaseError) as excinfo:
        dispatcher.require_holder(chain.bag_no, "LC-3001", seq=6, at=NOW)
    assert excinfo.value.code == "E_LEASE_NOT_HOLDER"


def test_writing_a_stage_you_do_not_hold_is_refused_by_seq(dispatcher):
    """你持有的是第 6 环，不能写第 7 环。"""
    chain = claimed_chain(dispatcher)
    with pytest.raises(LeaseError) as excinfo:
        dispatcher.require_holder(chain.bag_no, "HL-4001", seq=7, at=NOW)
    assert excinfo.value.code == "E_LEASE_NOT_HOLDER"
    assert "第 6 环" in excinfo.value.message


def test_writing_without_any_claim_is_refused(dispatcher):
    with pytest.raises(LeaseError) as excinfo:
        dispatcher.require_holder("BT-2026-9999", "HL-4001", at=NOW)
    assert excinfo.value.code == "E_LEASE_NOT_FOUND"


def test_the_reclaimed_stage_can_be_claimed_by_someone_else(short_lease_dispatcher):
    """回收之后可以重新派发——棒回到待认领，不是这条路彻底断了。"""
    dispatcher = short_lease_dispatcher
    chain = claimed_chain(dispatcher)
    dispatcher.reclaim_expired(chain, at=NOW + timedelta(seconds=61))
    again = dispatcher.dispatch(chain, 6, at=NOW + timedelta(seconds=62))
    assert again.status == "dispatched"
    holder = dispatcher.holder(chain.bag_no)
    assert holder.staff_id == "HL-4001"
    assert holder.lease.renew_count == 0


# ---------------------------------------------------------------------------
# 释放也留痕
# ---------------------------------------------------------------------------


def test_release_traces_the_previous_holder_and_the_reason(dispatcher):
    chain = claimed_chain(dispatcher)
    assert dispatcher.release(chain.bag_no, reason="环节做完了", chain=chain) is True
    released = [e for e in chain.events if e.kind == EVENT_CLAIM_RELEASED]
    assert len(released) == 1
    detail = released[0].detail
    assert detail["previous_staff_id"] == "HL-4001"
    assert detail["lease_seconds"] > 0
    assert detail["reason"] == "环节做完了"


def test_release_without_a_chain_does_not_break(dispatcher):
    """不给链就只释放、不留痕（老调用方兼容）。"""
    chain = claimed_chain(dispatcher)
    assert dispatcher.release(chain.bag_no) is True
    assert dispatcher.holder(chain.bag_no) is None


# ---------------------------------------------------------------------------
# 接线层：巡检回收 + 写入门禁接到主链上
# ---------------------------------------------------------------------------


def make_wiring(dispatcher: Dispatcher, *, store=None) -> ChainWiring:
    machine = ChainMachine(load_stage_config())
    return ChainWiring(
        machine=machine,
        dispatcher=dispatcher,
        registry=dispatcher.registry,
        deliverer=None,
        store=store,
    )


def test_sweep_reclaims_expired_leases_and_emits_a_stream_event(short_lease_dispatcher):
    """巡检把到期的租约收回来，并产出一条回流事件让屏上当场标红。"""
    dispatcher = short_lease_dispatcher
    wiring = make_wiring(dispatcher)
    chain = claimed_chain(dispatcher)
    wiring.track(chain)

    events = wiring.sweep_expired_leases([chain], at=NOW + timedelta(seconds=61))
    assert len(events) == 1
    event = events[0]
    assert event.kind == "claim.lease_expired"
    assert event.detail["previous_staff_id"] == "HL-4001"
    assert event.detail["lease_seconds"] == 60
    assert event.detail["fallback_required"] is True
    assert dispatcher.holder(chain.bag_no) is None


def test_sweep_leaves_live_leases_alone(short_lease_dispatcher):
    dispatcher = short_lease_dispatcher
    wiring = make_wiring(dispatcher)
    chain = claimed_chain(dispatcher)
    events = wiring.sweep_expired_leases([chain], at=NOW + timedelta(seconds=10))
    assert events == []
    assert dispatcher.holder(chain.bag_no) is not None


def test_advance_refuses_a_writer_without_the_lease(short_lease_dispatcher):
    """写入门禁接在主链上：没有租约的人推进不了这一环。"""
    dispatcher = short_lease_dispatcher
    wiring = make_wiring(dispatcher)
    chain = make_chain()
    chain.stages.append(
        StageNode(seq=1, stage="用血申请", state=StageState.REQUESTED, started_at=NOW)
    )
    with pytest.raises(LeaseError):
        wiring.advance(chain, 2, at=NOW, staff_id="HL-4001")


# ---------------------------------------------------------------------------
# 常驻受理台：认领租约接口
# ---------------------------------------------------------------------------


@pytest.fixture()
def serve_ctx(tmp_path, monkeypatch):
    for key in CREDENTIAL_KEYS:
        monkeypatch.setenv(key, f"test-of-{key}")
    settings = load_settings()
    store = StreamStore(f"sqlite:///{tmp_path / 'lease.db'}")
    machine = ChainMachine(load_stage_config())
    app = build_app(settings, store=store, machine=machine)
    with TestClient(app) as client:
        yield client, store


def test_claim_endpoint_reports_the_holder_and_the_lease(serve_ctx):
    client, _ = serve_ctx
    receipt = client.post(
        "/api/requests",
        json={
            "bag_no": "BT-2026-0501",
            "request_no": "REQ-2026-0501",
            "requesting_dept": "普外科",
            "priority": "常规",
            "abo": "O",
            "rhd": "Positive",
            "volume_ml": 400,
            "subject": "LC-3001",
            "subject_dept": "普外科",
        },
    )
    assert receipt.status_code == 201

    response = client.get("/api/chains/BT-2026-0501/claim")
    assert response.status_code == 200
    body = response.json()
    assert body["bag_no"] == "BT-2026-0501"
    assert body["claim"]["staff_id"]
    assert body["claim"]["lease"]["lease_seconds"] > 0
    assert body["lease_policy"]["heartbeat_seconds"] > 0


def test_renew_endpoint_extends_the_lease(serve_ctx):
    client, _ = serve_ctx
    client.post(
        "/api/requests",
        json={
            "bag_no": "BT-2026-0502",
            "request_no": "REQ-2026-0502",
            "requesting_dept": "普外科",
            "priority": "常规",
            "abo": "O",
            "rhd": "Positive",
            "volume_ml": 400,
            "subject": "LC-3001",
            "subject_dept": "普外科",
        },
    )
    claim = client.get("/api/chains/BT-2026-0502/claim").json()["claim"]
    response = client.post(
        "/api/chains/BT-2026-0502/claim/renew", json={"staff_id": claim["staff_id"]}
    )
    assert response.status_code == 200
    body = response.json()
    assert body["ok"] is True
    assert body["renew_count"] == 1


def test_renew_endpoint_refuses_a_staff_that_does_not_hold_the_lease(serve_ctx):
    client, _ = serve_ctx
    client.post(
        "/api/requests",
        json={
            "bag_no": "BT-2026-0503",
            "request_no": "REQ-2026-0503",
            "requesting_dept": "普外科",
            "priority": "常规",
            "abo": "O",
            "rhd": "Positive",
            "volume_ml": 400,
            "subject": "LC-3001",
            "subject_dept": "普外科",
        },
    )
    response = client.post(
        "/api/chains/BT-2026-0503/claim/renew", json={"staff_id": "不存在的工号"}
    )
    assert response.status_code == 409
    assert response.json()["code"] == "E_LEASE_NOT_HOLDER"


def test_release_endpoint_frees_the_claim_and_traces_it(serve_ctx):
    client, _ = serve_ctx
    client.post(
        "/api/requests",
        json={
            "bag_no": "BT-2026-0504",
            "request_no": "REQ-2026-0504",
            "requesting_dept": "普外科",
            "priority": "常规",
            "abo": "O",
            "rhd": "Positive",
            "volume_ml": 400,
            "subject": "LC-3001",
            "subject_dept": "普外科",
        },
    )
    claim = client.get("/api/chains/BT-2026-0504/claim").json()["claim"]
    response = client.post(
        "/api/chains/BT-2026-0504/claim/release",
        json={"staff_id": claim["staff_id"], "reason": "环节做完了"},
    )
    assert response.status_code == 200
    assert response.json()["released"] is True
    after = client.get("/api/chains/BT-2026-0504/claim").json()
    assert after["claim"] is None


def test_release_endpoint_refuses_a_staff_that_does_not_hold_the_lease(serve_ctx):
    """不是持有人不能替别人放手——棒在谁手上就由谁交出去。"""
    client, _ = serve_ctx
    client.post(
        "/api/requests",
        json={
            "bag_no": "BT-2026-0505",
            "request_no": "REQ-2026-0505",
            "requesting_dept": "普外科",
            "priority": "常规",
            "abo": "O",
            "rhd": "Positive",
            "volume_ml": 400,
            "subject": "LC-3001",
            "subject_dept": "普外科",
        },
    )
    response = client.post(
        "/api/chains/BT-2026-0505/claim/release",
        json={"staff_id": "不存在的工号", "reason": "抢别人的活"},
    )
    assert response.status_code == 409
    assert response.json()["code"] == "E_LEASE_NOT_HOLDER"
    # 认领还在：没有被人抢走
    assert client.get("/api/chains/BT-2026-0505/claim").json()["claim"] is not None


def test_release_leaves_a_trace_in_the_persisted_chain(serve_ctx):
    """释放留痕要**落库**——只在内存里留等于没留。"""
    client, _ = serve_ctx
    client.post(
        "/api/requests",
        json={
            "bag_no": "BT-2026-0506",
            "request_no": "REQ-2026-0506",
            "requesting_dept": "普外科",
            "priority": "常规",
            "abo": "O",
            "rhd": "Positive",
            "volume_ml": 400,
            "subject": "LC-3001",
            "subject_dept": "普外科",
        },
    )
    claim = client.get("/api/chains/BT-2026-0506/claim").json()["claim"]
    client.post(
        "/api/chains/BT-2026-0506/claim/release",
        json={"staff_id": claim["staff_id"], "reason": "环节做完了"},
    )
    detail = client.get("/api/chains/BT-2026-0506").json()
    released = [
        item
        for item in detail["events"]
        if item["kind"] == "claim.released"
    ]
    assert len(released) == 1
    assert released[0]["detail"]["previous_staff_id"] == claim["staff_id"]
    assert released[0]["detail"]["reason"] == "环节做完了"
    assert released[0]["detail"]["lease_seconds"] > 0


def test_lease_policy_is_configurable_from_the_environment(monkeypatch):
    """租约口径是运营配置（不是凭据），但也走环境变量——院内要能调。"""
    monkeypatch.setenv("BLOOD_LEASE_HEARTBEAT_SECONDS", "45")
    monkeypatch.setenv("BLOOD_LEASE_MAX_SECONDS", "1200")
    monkeypatch.setenv("BLOOD_LEASE_MIN_SECONDS", "30")
    monkeypatch.setenv("BLOOD_LEASE_DEFAULT_SECONDS", "300")
    monkeypatch.setenv("BLOOD_LEASE_SWEEP_SECONDS", "15")
    settings = load_settings()
    assert settings.lease_heartbeat_seconds == 45
    assert settings.lease_max_seconds == 1200
    assert settings.lease_min_seconds == 30
    assert settings.lease_default_seconds == 300
    assert settings.lease_sweep_seconds == 15.0


def test_the_serve_app_uses_the_configured_lease_policy(monkeypatch, tmp_path):
    """受理台装配出来的派发器，用的就是环境变量里那套租约口径。"""
    for key in CREDENTIAL_KEYS:
        monkeypatch.setenv(key, f"test-of-{key}")
    monkeypatch.setenv("BLOOD_LEASE_HEARTBEAT_SECONDS", "45")
    settings = load_settings()
    store = StreamStore(f"sqlite:///{tmp_path / 'policy.db'}")
    app = build_app(settings, store=store, machine=ChainMachine(load_stage_config()))
    policy = app.state.wiring.dispatcher.lease_policy
    assert policy.heartbeat_seconds == 45
    assert policy.to_dict()["heartbeat_seconds"] == 45


def test_lease_error_codes_are_registered():
    """固定码表要齐：前端与导出物引用同一张表。"""
    for code in (
        "E_LEASE_NOT_FOUND",
        "E_LEASE_NOT_HOLDER",
        "E_LEASE_EXPIRED",
    ):
        assert code in LEASE_ERROR_CODES
        assert LEASE_ERROR_CODES[code]["含义"]
        assert LEASE_ERROR_CODES[code]["处置"]


def test_lease_record_serialises_without_patient_identifiers():
    """租约只记坐标与工号，不带患者标识。"""
    lease = ClaimLease(
        bag_no="BT-2026-0505",
        seq=6,
        channel_id="CH-BS-01",
        staff_id="HL-4001",
        dept="普外科",
        lease_seconds=1800,
        claimed_at=NOW,
        heartbeat_at=NOW,
        expires_at=NOW + timedelta(seconds=1800),
    )
    payload = lease.to_dict(NOW)
    assert payload["staff_id"] == "HL-4001"
    assert "patient" not in str(payload)
    assert "姓名" not in str(payload)
