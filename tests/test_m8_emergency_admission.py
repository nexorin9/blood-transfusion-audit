"""M8 急救优先队列与前置准入拒绝（可复核口径）。

第 12 条把急救优先与前置准入做成**第一版**；本条把它做厚到「事后能解释」：

* **急救插队插到队首**：队列位次可复核（列得出每个人的位次），时限取
  环节配置里的**缩短值**，且急救**不占常规额度**（急救有独立天花板）；
* **超限先拒收**：超限时先拒，不静默排队——拒绝原因里说清**当时的在途数
  与上限**；
* **急救豁免留痕**：豁免的前置审批在节点备注与事件链里都写明「因急救标志
  豁免」**与依据**，不留空白；
* **拒绝可复核**（本条新增的那一层）：每一次拒收都落一条**只增不改**的
  台账凭据——**依据**、**当时的在途数**、**被拒袋号**三样齐全，并发一条
  拒收事件上屏。被拒的申请不在链上，链上看不到它，这本台账就是唯一的解释。

源产品主路径对应 ``github_ref/vllm/vllm/engine/protocol.py::EngineClient.check_admission``：
源产品在**响应还没开始之前**先做准入检查，超出队列上限就先拒，而且这次拒绝
**能带 HTTP 状态码**（注释里写明：一旦流式响应开始了就带不了了）。本产品把
同一件事落到输血科：在途袋次有上限，超了先拒收并说清原因，不静默排队。
"""

from __future__ import annotations

from datetime import datetime

import pytest
from fastapi.testclient import TestClient

from blood_audit.chain import ChainMachine, load_stage_config
from blood_audit.config import load_settings
from blood_audit.drill import (
    E_ADMISSION_CAPACITY_EXCEEDED,
    E_ADMISSION_EMERGENCY_CAPACITY_EXCEEDED,
    AdmissionGate,
    AdmissionPolicy,
    AdmissionRejectionLedger,
    AdmissionRequest,
)
from blood_audit.errors import service_error_code_table
from blood_audit.serve import build_app
from blood_audit.stream import StreamStore

BASE_AT = datetime(2026, 1, 5, 8, 0)


# ---------------------------------------------------------------------------
# 工具
# ---------------------------------------------------------------------------


def _machine() -> ChainMachine:
    return ChainMachine(load_stage_config())


def _gate(
    store: StreamStore,
    machine: ChainMachine | None = None,
    *,
    capacity: int = 200,
    emergency_capacity: int = 60,
    ledger: AdmissionRejectionLedger | None = None,
) -> AdmissionGate:
    config = machine.config if machine is not None else load_stage_config()
    return AdmissionGate(
        AdmissionPolicy(
            capacity=capacity,
            emergency_capacity=emergency_capacity,
        ),
        in_flight_provider=lambda: store.chain_count(),
        config=config,
        ledger=ledger,
    )


def _client(
    tmp_path,
    *,
    capacity: int = 200,
    emergency_capacity: int = 60,
) -> tuple[TestClient, StreamStore, AdmissionGate]:
    settings = load_settings()
    store = StreamStore(f"sqlite:///{tmp_path / 'serve.db'}")
    gate = _gate(
        store,
        None,
        capacity=capacity,
        emergency_capacity=emergency_capacity,
    )
    # **不传状态机**：让受理台装配它自己的那个（豁免开关是开的）——
    # 走的就是生产路径。
    app = build_app(settings, store=store, gate=gate)
    return TestClient(app), store, gate


def _request(bag_no: str, *, emergency: bool = False, dept: str = "普外科") -> dict:
    return {
        "bag_no": bag_no,
        "request_no": f"ZY20260100{abs(hash(bag_no)) % 1000:03d}",
        "requesting_dept": dept,
        "priority": "急救" if emergency else "常规",
        "emergency": emergency,
    }


def _rebuild(store: StreamStore, bag_no: str):
    """从落库快照重建这条链（受理台重启后走的也是这条路）。"""
    from blood_audit.wiring import rebuild_chain

    snapshot = store.get_chain(bag_no)
    assert snapshot is not None, f"袋次 {bag_no} 不在链上"
    return rebuild_chain(snapshot)


# ---------------------------------------------------------------------------
# 急救优先队列：插到队首 · 时限缩短 · 不占常规额度
# ---------------------------------------------------------------------------


def test_emergency_request_jumps_to_the_head_of_the_queue():
    """急救插到队首：常规先到，急救后到，急救仍排第 1 位。"""
    machine = _machine()
    gate = _gate(StreamStore("sqlite://"), machine)

    routine = gate.check_admission(
        AdmissionRequest(bag_no="BT-2026-0701", requesting_dept="普外科"),
        at=BASE_AT,
    )
    emergency = gate.check_admission(
        AdmissionRequest(
            bag_no="BT-2026-0702",
            requesting_dept="普外科",
            priority="急救",
            emergency=True,
        ),
        at=BASE_AT,
    )

    assert routine.admitted is True
    assert routine.queue_position == 1
    assert emergency.admitted is True
    # 急救插到队首：它排在常规前面，哪怕它是后到的
    assert emergency.queue_position == 1
    snapshot = gate.queue_snapshot()
    assert [item["bag_no"] for item in snapshot] == ["BT-2026-0702", "BT-2026-0701"]
    assert [item["position"] for item in snapshot] == [1, 2]
    assert snapshot[0]["emergency"] is True
    assert snapshot[1]["emergency"] is False


def test_emergency_gets_the_shorter_deadline_from_the_stage_config():
    """急救的时限取环节配置里的缩短值（不是另编一套数字）。"""
    machine = _machine()
    gate = _gate(StreamStore("sqlite://"), machine)

    routine = gate.check_admission(
        AdmissionRequest(bag_no="BT-2026-0703"), at=BASE_AT
    )
    emergency = gate.check_admission(
        AdmissionRequest(
            bag_no="BT-2026-0704", priority="急救", emergency=True
        ),
        at=BASE_AT,
    )

    # 第 1 环（用血申请）：常规 30 分钟、急救 10 分钟
    assert routine.deadline_minutes == 30
    assert emergency.deadline_minutes == 10
    assert emergency.deadline_minutes < routine.deadline_minutes
    # 急救走优先通道的依据（供后续环节豁免用）
    assert "国卫医发〔2018〕8号" in emergency.exemption_basis
    assert routine.exemption_basis == ""


def test_emergency_does_not_consume_the_regular_capacity():
    """急救有独立额度：插队不占常规名额，常规仍按自己的上限算。"""
    store = StreamStore("sqlite://")
    machine = _machine()
    gate = _gate(store, machine, capacity=1, emergency_capacity=5)

    emergency = gate.check_admission(
        AdmissionRequest(
            bag_no="BT-2026-0705", priority="急救", emergency=True
        ),
        at=BASE_AT,
    )
    assert emergency.admitted is True
    # 急救占的是急救额度，常规额度没被动过
    assert gate.emergency_in_flight() == 1
    assert emergency.in_flight == 0

    routine = gate.check_admission(
        AdmissionRequest(bag_no="BT-2026-0706"), at=BASE_AT
    )
    assert routine.admitted is True
    assert routine.queue_position == 2


def test_emergency_capacity_is_rejected_separately_with_its_own_basis():
    """急救额度也满了，照样先拒——但用的是急救自己的额度与依据。"""
    machine = _machine()
    gate = _gate(StreamStore("sqlite://"), machine, capacity=200, emergency_capacity=1)

    first = gate.check_admission(
        AdmissionRequest(
            bag_no="BT-2026-0707", priority="急救", emergency=True
        ),
        at=BASE_AT,
    )
    assert first.admitted is True

    second = gate.check_admission(
        AdmissionRequest(
            bag_no="BT-2026-0708", priority="急救", emergency=True
        ),
        at=BASE_AT,
    )
    assert second.admitted is False
    assert second.code == E_ADMISSION_EMERGENCY_CAPACITY_EXCEEDED
    assert second.limit == 1
    assert "急救额度" in second.basis
    assert second.policy_version


# ---------------------------------------------------------------------------
# 超限先拒收：原因说得清在途数与上限
# ---------------------------------------------------------------------------


def test_over_capacity_request_is_rejected_with_a_reason(tmp_path):
    """超限申请在接口上被拒：429 + 固定错误码 + 说清在途数与上限。"""
    client, _store, _gate = _client(tmp_path, capacity=1)

    with client:
        first = client.post("/api/requests", json=_request("BT-2026-0801"))
        assert first.status_code == 201

        second = client.post("/api/requests", json=_request("BT-2026-0802"))
        assert second.status_code == 429
        body = second.json()
        assert body["code"] == E_ADMISSION_CAPACITY_EXCEEDED
        # 原因里说得清：当时在途多少、上限多少
        assert "1 条" in body["message"]
        assert "上限 1 条" in body["message"]
        assert body["value"] == 1


def test_rejection_codes_are_registered_in_the_error_code_table():
    """两个拒绝码都在错误码注册表里在册（前端与导出物引用同一张表）。"""
    table = {row["code"]: row for row in service_error_code_table()}
    assert E_ADMISSION_CAPACITY_EXCEEDED in table
    assert E_ADMISSION_EMERGENCY_CAPACITY_EXCEEDED in table
    assert table[E_ADMISSION_CAPACITY_EXCEEDED]["处置"]


# ---------------------------------------------------------------------------
# 拒绝可复核：依据 · 当时的在途数 · 被拒袋号
# ---------------------------------------------------------------------------


def test_rejection_is_recorded_with_basis_in_flight_count_and_bag_no(tmp_path):
    """被拒的申请不在链上——台账要说得清它为什么没进来。"""
    client, store, _gate = _client(tmp_path, capacity=1)

    with client:
        assert (
            client.post("/api/requests", json=_request("BT-2026-0810")).status_code
            == 201
        )
        rejected = client.post("/api/requests", json=_request("BT-2026-0811"))
        assert rejected.status_code == 429

    rows = store.list_admission_rejections()
    assert len(rows) == 1
    row = rows[0]
    # 被拒袋号
    assert row["bag_no"] == "BT-2026-0811"
    # 当时的在途数
    assert row["in_flight"] == 1
    assert row["limit"] == 1
    # 依据：按哪一版口径、上限多少
    assert "院内运营口径" in row["basis"]
    assert "上限 1 条" in row["basis"]
    assert row["policy_version"]
    # 拒收编号可追
    assert row["rejection_no"].startswith("ADJ-")
    # 链上确实没有这一袋（它没进来）
    assert store.get_chain("BT-2026-0811") is None


def test_rejection_ledger_is_readable_through_the_api(tmp_path):
    """审核岗在受理台上查得到这本台账。"""
    client, _store, _gate = _client(tmp_path, capacity=1)

    with client:
        client.post("/api/requests", json=_request("BT-2026-0820"))
        client.post("/api/requests", json=_request("BT-2026-0821"))

        listing = client.get("/api/admissions/rejections")
        assert listing.status_code == 200
        payload = listing.json()
        assert payload["count"] == 1
        assert payload["capacity"] == 1
        assert payload["policy_version"]
        only = payload["rejections"][0]
        assert only["bag_no"] == "BT-2026-0821"
        assert only["in_flight"] == 1
        assert only["basis"]

        # 按袋号筛：查不到别的袋次
        empty = client.get("/api/admissions/rejections", params={"bag_no": "BT-2026-0000"})
        assert empty.json()["count"] == 0


def test_rejection_is_not_rewritten_when_recorded_twice(tmp_path):
    """台账只增不改：同一笔拒收重复登记不会变成两条。"""
    client, store, _gate = _client(tmp_path, capacity=1)

    with client:
        client.post("/api/requests", json=_request("BT-2026-0830"))
        client.post("/api/requests", json=_request("BT-2026-0831"))

    rows = store.list_admission_rejections()
    assert len(rows) == 1
    record = rows[0]
    # 同一份凭据再登记一次：仍然只有一条，且内容不变
    store.record_admission_rejection(record)
    store.record_admission_rejection(record)
    again = store.list_admission_rejections()
    assert len(again) == 1
    assert again[0] == record


def test_rejection_event_reaches_the_event_stream(tmp_path):
    """拒收也上屏：被拒的人不在链上，只有这条事件与台账说得清。"""
    client, _store, _gate = _client(tmp_path, capacity=1)

    with client:
        client.post("/api/requests", json=_request("BT-2026-0840"))
        client.post("/api/requests", json=_request("BT-2026-0841"))

        events = client.get("/events", params={"after": 0}).json()["events"]
        rejected = [e for e in events if e["kind"] == "admission.rejected"]
        assert len(rejected) == 1
        detail = rejected[0]["detail"]
        assert rejected[0]["bag_no"] == "BT-2026-0841"
        assert detail["in_flight"] == 1
        assert detail["limit"] == 1
        assert detail["basis"]
        assert detail["rejection_no"].startswith("ADJ-")


def test_rejected_response_carries_the_reviewable_record(tmp_path):
    """被拒的一方当场就能拿到凭据，不必再发一次请求去查。"""
    client, _store, _gate = _client(tmp_path, capacity=1)

    with client:
        client.post("/api/requests", json=_request("BT-2026-0850"))
        rejected = client.post("/api/requests", json=_request("BT-2026-0851"))

    body = rejected.json()
    record = body["rejection"]
    assert record["bag_no"] == "BT-2026-0851"
    assert record["in_flight"] == 1
    assert record["basis"]
    assert body["admission"]["admitted"] is False


def test_ledger_only_records_rejections():
    """只有被拒的申请才登记台账（受理的不登记）。"""
    ledger = AdmissionRejectionLedger()
    machine = _machine()
    gate = _gate(StreamStore("sqlite://"), machine, ledger=ledger)

    admitted = gate.check_admission(
        AdmissionRequest(bag_no="BT-2026-0860"), at=BASE_AT
    )
    with pytest.raises(ValueError):
        ledger.record(admitted)

    rejected = gate.check_admission(
        AdmissionRequest(bag_no="BT-2026-0861"),
        at=BASE_AT,
    )
    assert rejected.admitted is True
    assert ledger.count() == 0


# ---------------------------------------------------------------------------
# 界面订阅：拒收事件要能上屏
# ---------------------------------------------------------------------------


def test_console_subscribes_to_the_rejection_event():
    """拒收事件要能被受理台收到——不然这条告警只在日志里。"""
    from pathlib import Path

    root = Path(__file__).resolve().parents[1]
    js = (root / "src" / "blood_audit" / "web" / "app.js").read_text(encoding="utf-8")
    sprite = (root / "src" / "blood_audit" / "web" / "icons.svg").read_text(
        encoding="utf-8"
    )

    assert "admission.rejected" in js
    # 图标取自雪碧图，不用 emoji
    assert "icon-circle-x" in js
    assert 'id="icon-circle-x"' in sprite

    # 界面订阅的事件类型必须是后端注册表里的真类型（不订不存在的类型）
    from blood_audit.stream.events import STREAM_EVENT_KINDS

    block = js.split("var EVENT_KINDS = [", 1)[1].split("];", 1)[0]
    subscribed = [
        line.strip().strip(",").strip('"')
        for line in block.splitlines()
        if line.strip().startswith('"')
    ]
    assert subscribed, "没能从 app.js 里读出事件订阅表"
    assert "admission.rejected" in subscribed
    unknown = [kind for kind in subscribed if kind not in STREAM_EVENT_KINDS]
    assert unknown == [], f"界面订阅了后端没有的事件类型：{unknown}"


# ---------------------------------------------------------------------------
# 急救豁免留痕：节点备注与事件链里都写明「因急救标志豁免」与依据
# ---------------------------------------------------------------------------


def test_emergency_exemption_is_traced_on_the_node_and_in_the_event_chain(tmp_path):
    """豁免必须留痕：事后审核要能看出这一环为什么没签字。

    豁免发生在**确认点环节**（输血治疗知情同意 / 适应证判断），因此这条用例
    走受理台的生产路径：受理 → 推进到第 2 环 → 看节点备注与链上事件链里写没
    写明「因急救标志豁免」**与依据**。
    """
    settings = load_settings()
    store = StreamStore(f"sqlite:///{tmp_path / 'serve.db'}")
    gate = _gate(store)
    # **不传状态机**：让受理台装配它自己的那个（豁免开关是开的）
    app = build_app(settings, store=store, gate=gate)

    with TestClient(app) as client:
        response = client.post(
            "/api/requests", json=_request("BT-2026-0870", emergency=True)
        )
        assert response.status_code == 201
        body = response.json()
        # 急救袋次的受理回执带豁免依据
        assert body["admission"]["emergency"] is True
        assert "国卫医发〔2018〕8号" in body["admission"]["exemption_basis"]

    # 受理台装配出来的状态机：**豁免开关是开的**（急救等不得签字走完）
    assert app.state.machine._exempt_emergency_confirmation is True

    chain = _rebuild(store, "BT-2026-0870")
    assert chain.request.is_emergency is True
    report = app.state.wiring.advance(
        chain, 2, at=BASE_AT, subject="普外科·LC-3001"
    )
    assert report.status == "advanced"

    node = chain.stages[-1]
    assert node.stage == "输血治疗知情同意"
    # 节点备注写明豁免与依据，不留空白
    assert "因急救标志豁免" in node.note
    assert "国卫医发〔2018〕8号" in node.note

    # 链上事件链里同样留痕
    exempted = [
        event
        for event in chain.events
        if event.detail.get("emergency_exemption")
    ]
    assert exempted, "急救豁免没有在链上事件链里留痕"
    note = exempted[0].detail["emergency_exemption"]
    assert "因急救标志豁免" in note
    assert "国卫医发〔2018〕8号" in note

    # 落库之后仍然查得到（进程重启也不丢）
    snapshot = store.get_chain("BT-2026-0870")
    assert snapshot is not None
    persisted = [
        event
        for event in snapshot.payload.get("events", [])
        if event.get("detail", {}).get("emergency_exemption")
    ]
    assert persisted, "急救豁免没有落库"
    assert "因急救标志豁免" in persisted[0]["detail"]["emergency_exemption"]

    # 豁免的**实际效果**：确认点不再拦这一环，链能往下走
    onward = app.state.wiring.advance(
        chain, 3, at=BASE_AT, subject="普外科·LC-3001"
    )
    assert onward.status == "advanced"


def test_regular_bag_is_not_exempted(tmp_path):
    """常规袋次不豁免：豁免只对急救标志生效（该签字还得签）。"""
    settings = load_settings()
    store = StreamStore(f"sqlite:///{tmp_path / 'serve.db'}")
    gate = _gate(store)
    # **不传状态机**：让受理台装配它自己的那个（豁免开关是开的）
    app = build_app(settings, store=store, gate=gate)

    with TestClient(app) as client:
        response = client.post("/api/requests", json=_request("BT-2026-0871"))
        assert response.status_code == 201
        assert response.json()["admission"]["exemption_basis"] == ""

    chain = _rebuild(store, "BT-2026-0871")
    assert chain.request.is_emergency is False
    app.state.wiring.advance(chain, 2, at=BASE_AT, subject="普外科·LC-3001")

    exempted = [
        event for event in chain.events if event.detail.get("emergency_exemption")
    ]
    assert exempted == []
    # 节点备注里也没有「豁免」二字——常规袋次的确认点该拦还是拦
    assert "豁免" not in chain.stages[-1].note

    # 确认点缺签字 → 链**卡在待确认**，不自动放行后续环节
    blocked = app.state.wiring.advance(
        chain, 3, at=BASE_AT, subject="普外科·LC-3001"
    )
    assert blocked.status == "held"
    assert blocked.code == "E_CONFIRMATION_MISSING"
