"""M6 失联哨兵：通道不可达即标红，切备用，恢复自愈。

哨兵这一层解决的是一个很具体的现场问题：**屏上不能还写着「正常」**。
责任通道的接口挂了、床旁工作站断网了，链就卡在那儿；可如果总览上一片绿，
下一班的人根本不会想到去翻台账——漏环于是被拖到月度汇总才发现。

本文件断言六件事：

* **阈值**：连续失败达阈值才置哨兵。偶发一次失败是网络抖动，不该惊动全院；
* **标红**：置哨兵时受影响的袋次在总览上标红，详情给最后成功时间与失败次数；
* **切备用**：按兜底顺序（本科室备份人 → 同梯队其他班次 → 输血科值班岗）
  把棒切给备用通道，**切换动作留痕**；
* **恢复自愈**：探针恢复后自动解除哨兵，受影响的袋次**重新纳入派发队列**，
  恢复动作留痕；
* **两类探针**：责任通道与床旁回传通道各一条探针，床旁不通只影响卡在
  床旁环节的链；
* **口径唯一**：探针计数、注册表哨兵标记、链上红标、接口台账说的是同一件事。

对应源产品客户端 crate 导出面上的 ``pub use transport::ENGINE_CORE_DEAD_SENTINEL``
（失联哨兵常量在导出面可核验；源 ``transport.rs`` 实现本轮未摘录，只作语义
参照 + 本轮自实现 + 自测）。
"""

from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path

import pytest

from blood_audit.chain import ChainMachine, load_stage_config
from blood_audit.console_query import filter_items, sentinel_state
from blood_audit.models import BagChain, StageNode, StageState
from blood_audit.outbound import Deliverer, HttpOutboundTransport
from blood_audit.routing.dispatch import Dispatcher, load_route_table
from blood_audit.routing.duty import load_duty_table
from blood_audit.routing.fallback import FallbackRouter, load_fallback_config
from blood_audit.routing.registry import (
    ChannelRole,
    ResponsibleChannel,
    ResponsibilityRegistry,
)
from blood_audit.sentinel.probe import (
    BEDSIDE_RETURN_CHANNEL,
    PROBE_KIND_BEDSIDE,
    PROBE_KIND_RESPONSIBILITY,
    LivenessProbe,
    SENTINEL_ERROR_CODES,
    SentinelProbeError,
)
from blood_audit.stream.events import (
    KIND_SENTINEL,
    KIND_SENTINEL_RECOVERED,
    KIND_SENTINEL_SWITCHED,
    STREAM_EVENT_KINDS,
)
from blood_audit.wiring import ChainWiring

ROUTING_DIR = Path(__file__).parent.parent / "src" / "blood_audit" / "routing"

AT = datetime(2026, 12, 3, 9, 30, 0)  # 普外科白班当班时段内


# ---------------------------------------------------------------------------
# 夹具
# ---------------------------------------------------------------------------


def make_chain(
    dept: str = "普外科", bag_no: str = "BT-2026-0501", seq: int = 1
) -> BagChain:
    """一条停在某一环的袋链。

    ``seq`` 决定它停在哪一环：1 = 用血申请（责任方是临床医师），
    6 = 临床输血 / 7 = 输中观察（责任方是床旁护理）。
    """
    stage_by_seq = {
        1: ("用血申请", StageState.REQUESTED),
        6: ("临床输血", StageState.TRANSFUSED),
        7: ("输中观察", StageState.OBSERVED),
    }
    stage, state = stage_by_seq[seq]
    chain = BagChain(bag_no=bag_no)
    chain.fields["request_no"] = f"REQ-{bag_no}"
    chain.fields["requesting_dept"] = dept
    chain.fields["priority"] = "常规"
    chain.fields["emergency"] = False
    chain.fields["request_at"] = AT.strftime("%Y-%m-%d %H:%M")
    chain.stages.append(
        StageNode(seq=seq, stage=stage, state=state, started_at=AT)
    )
    return chain


def make_registry() -> ResponsibilityRegistry:
    """普外科临床医师白/夜两班 + 床旁白/夜两班 + 输血科配血岗白班。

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
                channel_id="CH-BS-02",
                role=ChannelRole.BEDSIDE,
                staff_id="HL-4101",
                dept="普外科",
                shift="夜班",
            ),
            ResponsibleChannel(
                channel_id="CH-PB-01",
                role=ChannelRole.BLOOD_BANK,
                staff_id="SX-1001",
                dept="输血科",
                shift="白班",
            ),
        ]
    )


@pytest.fixture()
def registry():
    return make_registry()


@pytest.fixture()
def duty():
    return load_duty_table(ROUTING_DIR / "duty.yaml")


@pytest.fixture()
def routes():
    return load_route_table(ROUTING_DIR / "route_table.yaml")


@pytest.fixture()
def dispatcher(registry, routes, duty):
    return Dispatcher(registry, routes, duty_resolver=duty.resolver())


@pytest.fixture()
def router(registry, duty, routes, dispatcher):
    return FallbackRouter(
        registry,
        duty,
        routes,
        dispatcher,
        config=load_fallback_config(ROUTING_DIR / "fallback.yaml"),
    )


@pytest.fixture()
def wiring(registry, dispatcher, router):
    """接线层：责任通道表、派发器、兜底路由都接上。"""
    return ChainWiring(
        machine=ChainMachine(load_stage_config()),
        dispatcher=dispatcher,
        registry=registry,
        deliverer=Deliverer(HttpOutboundTransport()),
        duty=router.duty_table,
        fallback=router,
        sentinel_threshold=3,
    )


@pytest.fixture()
def wiring_without_fallback(registry, dispatcher):
    """不接兜底路由的接线层：用来单独验「恢复后重新入队」这一段。"""
    return ChainWiring(
        machine=ChainMachine(load_stage_config()),
        dispatcher=dispatcher,
        registry=registry,
        deliverer=Deliverer(HttpOutboundTransport()),
        sentinel_threshold=3,
    )


def chain_event_kinds(chain: BagChain) -> list[str]:
    return [event.kind for event in chain.events]


# ---------------------------------------------------------------------------
# 哨兵检测：连续失败达阈值才置哨兵
# ---------------------------------------------------------------------------


def test_probe_below_the_threshold_does_not_raise_the_sentinel(wiring, registry):
    """偶发一次失败是网络抖动——不到阈值不置哨兵，链也不标红。"""
    chain = make_chain()
    wiring.track(chain)

    for index in range(2):
        outcome = wiring.probe_channel(
            "CH-LC-01", ok=False, at=AT, reason="接口抖了一下"
        )
        assert outcome.triggered is False
        assert outcome.failure_count == index + 1

    assert registry.get("CH-LC-01").sentinel is False
    assert "sentinel" not in chain.fields


def test_consecutive_failures_reach_the_threshold_and_mark_the_chain_red(
    wiring, registry
):
    """**连续失败达阈值即置哨兵并标红**（本任务的主断言之一）。

    屏上不能还写着「正常」——这一行必须当场变红，并写清最后成功时间与
    失败次数，审核岗才知道该找谁。
    """
    chain = make_chain()
    wiring.track(chain)

    for _ in range(3):
        outcome = wiring.probe_channel(
            "CH-LC-01", ok=False, at=AT, reason="HIS 接口断了"
        )
    assert outcome.triggered is True
    assert outcome.failure_count == 3

    # 通道在注册表里置为不可达 → 派发绕开它
    assert registry.get("CH-LC-01").sentinel is True
    assert registry.get("CH-LC-01").is_available is False

    # 受影响的链标红：红标写清是哪条通道、失败几次、最后成功是什么时候
    state = chain.fields.get("sentinel")
    assert state is not None
    assert state["status"] == "触发"
    assert state["channel_id"] == "CH-LC-01"
    assert state["failure_count"] == 3
    assert state["stage"] == "用血申请"
    assert state["last_success_at"] == ""  # 从没通过，屏上写「—」而不是编一个
    # 当前环节节点上写明是通道不可达（不是超时的锅）
    assert "通道不可达" in chain.stages[-1].note
    assert "CH-LC-01" in chain.stages[-1].note

    # 总览口径：这一行被判为「通道不可达」，且被「只看哨兵」这一筛保留
    item = {
        "bag_no": chain.bag_no,
        "requesting_dept": "普外科",
        "sentinel": state,
        "remaining_seconds": 600,
    }
    assert sentinel_state(item) is not None
    kept = filter_items([item, {"bag_no": "BT-2026-9999"}], sentinel_only=True)
    assert [row["bag_no"] for row in kept] == [chain.bag_no]


def test_sentinel_is_not_raised_twice_for_the_same_channel(wiring):
    """连续失败超过阈值也不重复标红、重复切备用——一条链只红一次。"""
    chain = make_chain()
    wiring.track(chain)

    for _ in range(5):
        outcome = wiring.probe_channel(
            "CH-LC-01", ok=False, at=AT, reason="HIS 接口断了"
        )
    assert outcome.triggered is False
    assert outcome.failure_count == 5

    triggers = [
        event for event in chain.events if event.kind == "sentinel.triggered"
    ]
    assert len(triggers) == 1


# ---------------------------------------------------------------------------
# 切备用：按兜底顺序交给备用通道，切换动作留痕
# ---------------------------------------------------------------------------


def test_sentinel_switches_to_the_backup_channel_and_leaves_a_trace(wiring):
    """哨兵触发时按兜底顺序切到备用通道，**切换动作留痕**。

    兜底顺序复用第 24 条：本科室备份人 → 同一梯队其他班次 → 输血科值班岗。
    切的动作要能复核「棒交给了谁」——事件链与回流事件都留一份。
    """
    chain = make_chain()
    wiring.track(chain)

    for _ in range(3):
        outcome = wiring.probe_channel(
            "CH-LC-01", ok=False, at=AT, reason="HIS 接口断了"
        )

    assert outcome.switched, "哨兵触发后应当切到备用通道"
    switch = outcome.switched[0]
    assert switch["from_channel"] == "CH-LC-01"
    assert switch["staff_id"] == "LC-3002"  # 普外科临床医师白班备份人
    assert switch["kind"] == "dept_backup"

    # 链上留痕：切换动作进事件链（只增不改）
    assert "sentinel.switched" in chain_event_kinds(chain)
    switched = [e for e in chain.events if e.kind == "sentinel.switched"]
    assert switched[0].detail["from_channel"] == "CH-LC-01"
    assert switched[0].detail["staff_id"] == "LC-3002"
    assert switched[0].detail["seq"] == 1

    # 回流事件也有一条（受理台据此给提示）
    kinds = [event.kind for event in outcome.events]
    assert KIND_SENTINEL_SWITCHED in kinds
    assert KIND_SENTINEL in kinds

    # 切了以后棒确实在备用人手上
    assert chain.stages[-1].responsible is not None
    assert chain.stages[-1].responsible.staff_id == "LC-3002"


def test_switch_is_not_recorded_when_no_backup_can_take_the_chain(
    wiring_without_fallback,
):
    """没切成就不留痕——不假装切过。"""
    chain = make_chain()
    wiring_without_fallback.track(chain)

    for _ in range(3):
        outcome = wiring_without_fallback.probe_channel(
            "CH-LC-01", ok=False, at=AT, reason="HIS 接口断了"
        )
    assert outcome.switched == []
    assert "sentinel.switched" not in chain_event_kinds(chain)


# ---------------------------------------------------------------------------
# 恢复自愈：解除哨兵并把受影响链重新纳入派发队列
# ---------------------------------------------------------------------------


def test_probe_recovery_clears_the_sentinel_and_requeues_the_chain(
    wiring_without_fallback, registry
):
    """**恢复后自动解除并把受影响链重新入队**（本任务的另一条主断言）。

    通道修好了不能还红着，也不能让人手动去点一遍——探针一通，红标撤掉，
    链重新进派发队列，责任人重新落到链上。
    """
    chain = make_chain()
    wiring_without_fallback.track(chain)

    for _ in range(3):
        wiring_without_fallback.probe_channel(
            "CH-LC-01", ok=False, at=AT, reason="HIS 接口断了"
        )
    assert chain.fields["sentinel"]["status"] == "触发"

    recovered_at = AT + timedelta(minutes=5)
    outcome = wiring_without_fallback.probe_channel(
        "CH-LC-01", ok=True, at=recovered_at, reason="接口恢复"
    )
    assert outcome.recovered is True
    assert outcome.requeued == [chain.bag_no]

    # 哨兵解除：注册表恢复可派
    assert registry.get("CH-LC-01").sentinel is False
    assert registry.get("CH-LC-01").is_available is True

    # 链上的红标撤掉（但留痕：状态改成「已恢复」，不是抹掉）
    state = chain.fields["sentinel"]
    assert state["status"] == "已恢复"
    assert state["recovered_at"].startswith("2026-12-03 09:35")
    assert state["last_success_at"].startswith("2026-12-03 09:35")

    # 重新纳入派发队列：这一环重新派出去，责任人回到链上
    assert chain.stages[-1].responsible is not None
    assert chain.stages[-1].responsible.staff_id == "LC-3001"
    assert chain.stages[-1].responsible.dept == "普外科"

    # 恢复动作留痕
    assert "sentinel.recovered" in chain_event_kinds(chain)
    recovered = [e for e in chain.events if e.kind == "sentinel.recovered"]
    assert recovered[0].detail["channel_id"] == "CH-LC-01"
    assert recovered[0].detail["failure_count"] == 3
    kinds = [event.kind for event in outcome.events]
    assert KIND_SENTINEL_RECOVERED in kinds


def test_recovery_keeps_the_chain_with_the_backup_who_already_took_it(wiring):
    """切给备份人之后通道恢复：**不把正在干活的人的棒抢回来**。

    兜底已经有人接手时，恢复只是撤红标 + 留痕；棒仍在 backup 手上——
    抢回来反而打断正在处理的人。
    """
    chain = make_chain()
    wiring.track(chain)

    for _ in range(3):
        wiring.probe_channel("CH-LC-01", ok=False, at=AT, reason="HIS 接口断了")
    assert chain.stages[-1].responsible.staff_id == "LC-3002"

    outcome = wiring.probe_channel(
        "CH-LC-01", ok=True, at=AT + timedelta(minutes=5), reason="接口恢复"
    )
    assert outcome.recovered is True
    assert chain.fields["sentinel"]["status"] == "已恢复"
    assert chain.stages[-1].responsible.staff_id == "LC-3002"
    assert "sentinel.recovered" in chain_event_kinds(chain)


# ---------------------------------------------------------------------------
# 两类探针：责任通道与床旁回传通道
# ---------------------------------------------------------------------------


def test_bedside_return_channel_only_affects_the_bedside_stages(wiring):
    """床旁回传通道不通 → 只影响卡在**床旁环节**的链。

    回传通路不通时，「临床输血 / 输中观察」这两环的记录回不来；还在
    「用血申请」那一环的链跟床旁没关系，不该跟着一起红。
    """
    bedside_chain = make_chain(bag_no="BT-2026-0601", seq=7)
    early_chain = make_chain(bag_no="BT-2026-0602", seq=1)
    wiring.track(bedside_chain)
    wiring.track(early_chain)

    for _ in range(3):
        outcome = wiring.probe_channel(
            BEDSIDE_RETURN_CHANNEL,
            ok=False,
            at=AT,
            reason="床旁工作站断网",
            kind=PROBE_KIND_BEDSIDE,
        )

    assert outcome.affected == [bedside_chain.bag_no]
    assert "sentinel" in bedside_chain.fields
    assert "sentinel" not in early_chain.fields


def test_bedside_probe_does_not_touch_the_responsibility_registry(wiring, registry):
    """床旁回传通道不是「某个人」——它不进责任通道注册表，也不影响派发。"""
    for _ in range(3):
        wiring.probe_channel(
            BEDSIDE_RETURN_CHANNEL,
            ok=False,
            at=AT,
            reason="床旁工作站断网",
            kind=PROBE_KIND_BEDSIDE,
        )
    assert registry.find(BEDSIDE_RETURN_CHANNEL) is None
    assert registry.get("CH-LC-01").sentinel is False


def test_probe_kind_is_validated(wiring):
    """探针种类不认识 → 拒收，不静默按默认处理。"""
    with pytest.raises(SentinelProbeError) as excinfo:
        wiring.probe_channel("CH-LC-01", ok=False, at=AT, kind="胡写的种类")
    assert excinfo.value.code == "E_SENTINEL_KIND_UNKNOWN"
    assert "E_SENTINEL_KIND_UNKNOWN" in SENTINEL_ERROR_CODES


def test_invalid_threshold_is_rejected():
    """阈值非正 → 构造即拒：探针永远不触发的哨兵比没有哨兵更危险。"""
    with pytest.raises(SentinelProbeError) as excinfo:
        LivenessProbe(threshold=0)
    assert excinfo.value.code == "E_SENTINEL_THRESHOLD_INVALID"
    assert excinfo.value.field_path == "sentinel.threshold"


# ---------------------------------------------------------------------------
# 口径唯一与事件登记
# ---------------------------------------------------------------------------


def test_probe_ledger_and_registry_agree_on_the_same_state(wiring, registry):
    """探针台账与注册表说的是同一件事——两本账迟早会对上。"""
    for _ in range(3):
        wiring.probe_channel("CH-LC-01", ok=False, at=AT, reason="接口断了")

    state = wiring.probe.state("CH-LC-01")
    assert state is not None
    assert state.sentinel is True
    assert state.failure_count == 3
    assert registry.get("CH-LC-01").sentinel is True

    ledger = wiring.sentinel_state()
    assert ledger["threshold"] == 3
    assert ledger["sentinel"] == 1
    assert ledger["sentinel_channels"] == ["CH-LC-01"]
    assert ledger["probes"][0]["channel_id"] == "CH-LC-01"


def test_new_event_kinds_are_registered():
    """两类新事件进事件类型总表——前端按类型订阅，后端按类型补发。"""
    assert KIND_SENTINEL_SWITCHED in STREAM_EVENT_KINDS
    assert KIND_SENTINEL_RECOVERED in STREAM_EVENT_KINDS


def test_responsibility_channel_probe_uses_the_responsibility_kind(wiring):
    """责任通道探针的种类写明是「责任通道」——两类探针不混。"""
    outcome = wiring.probe_channel("CH-LC-01", ok=False, at=AT, reason="接口断了")
    assert outcome.kind == PROBE_KIND_RESPONSIBILITY
    assert wiring.probe.state("CH-LC-01").kind == PROBE_KIND_RESPONSIBILITY


# ---------------------------------------------------------------------------
# 接口层：受理台能查到同一份账
# ---------------------------------------------------------------------------


def test_sentinel_api_reports_the_ledger_and_marks_the_overview(tmp_path):
    """受理台接口：哨兵台账、探针回报、总览标红——说的是同一件事。"""
    from fastapi.testclient import TestClient

    from blood_audit.config import load_settings
    from blood_audit.serve import build_app
    from blood_audit.stream import StreamStore

    store = StreamStore(f"sqlite:///{tmp_path}/sentinel.db")
    app = build_app(load_settings({"BLOOD_START_MODE": "degraded"}), store=store)
    client = TestClient(app)

    client.post(
        "/api/requests",
        json={
            "bag_no": "BT-2026-7001",
            "request_no": "REQ-2026-7001",
            "requesting_dept": "普外科",
            "subject": "HL-4001",
        },
    )

    for _ in range(3):
        response = client.post(
            "/api/sentinels/probe",
            json={
                "channel_id": "CH-LC-01",
                "ok": False,
                "reason": "HIS 接口断了",
            },
        )
        assert response.status_code == 200
    payload = response.json()
    assert payload["changed"] == "触发"
    assert payload["failure_count"] == 3
    assert payload["affected"] == ["BT-2026-7001"]

    # 哨兵台账：屏上写着的红，接口里查得到同样的账
    ledger = client.get("/api/sentinels").json()
    assert ledger["sentinel"] >= 1
    probes = {item["channel_id"]: item for item in ledger["probes"]}
    assert probes["CH-LC-01"]["sentinel"] is True
    assert probes["CH-LC-01"]["failure_count"] == 3

    # 总览：这一行带哨兵状态，且能被「只看哨兵」筛出来
    rows = client.get("/api/chains").json()["chains"]
    assert rows[0]["sentinel"]["status"] == "触发"
    assert rows[0]["sentinel"]["channel_id"] == "CH-LC-01"
    filtered = client.get("/api/chains?sentinel=true").json()
    assert filtered["total"] == 1
    assert filtered["filters"]["sentinel"] is True

    # 恢复：红标撤掉，台账归零
    recovered = client.post(
        "/api/sentinels/probe",
        json={"channel_id": "CH-LC-01", "ok": True, "reason": "接口恢复"},
    ).json()
    assert recovered["changed"] == "恢复"
    assert client.get("/api/chains").json()["chains"][0]["sentinel"]["status"] == (
        "已恢复"
    )
