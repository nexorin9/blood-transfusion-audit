"""M5 增量回流第一层：事件语义、原文锚点与常驻受理入口。

这一层要守住的四件事：

* 事件**有主体、有时间、有来源报文哈希、有原文锚点**——缺一项，事后就说
  不清「谁在什么时候动了哪一环」；
* 锚点**只存坐标不存原始值**——事件链里不留患者姓名与住院号；
* 链状态与事件**同事务**落库——不留「链推进了但事件丢了」的半条状态；
* 事件按**全局序号**顺序读回，**不重不漏**——补发接口靠它。

常驻入口另外守一条：缺凭据**拒绝启动**，并逐项点名该从哪个系统取。
"""

from __future__ import annotations

import asyncio
from datetime import datetime

import pytest
from fastapi.testclient import TestClient

from blood_audit.chain import ChainMachine, load_stage_config
from blood_audit.config import CREDENTIAL_SPECS, load_settings
from blood_audit.models import BagChain
from blood_audit.serve import _sse_generator, build_app
from blood_audit.stream import (
    KIND_MISSED_RING,
    KIND_REQUEST_ACCEPTED,
    KIND_STAGE_ADVANCED,
    STREAM_EVENT_KINDS,
    SourceAnchor,
    StreamEvent,
    StreamStore,
    request_accepted_event,
    stage_advanced_event,
)

#: 全部凭据位（自检要逐项点名）
CREDENTIAL_KEYS = tuple(spec.env_key for spec in CREDENTIAL_SPECS)


# ---------------------------------------------------------------------------
# 事件语义
# ---------------------------------------------------------------------------


def test_five_event_kinds_are_registered():
    """九环节推进 / 漏环告警 / 升级 / 回写四类齐备，外加受理回执一类。"""
    assert KIND_REQUEST_ACCEPTED in STREAM_EVENT_KINDS
    assert KIND_STAGE_ADVANCED in STREAM_EVENT_KINDS
    assert KIND_MISSED_RING in STREAM_EVENT_KINDS
    assert "sentinel.escalation" in STREAM_EVENT_KINDS
    assert "writeback.result" in STREAM_EVENT_KINDS


def test_unknown_event_kind_is_refused():
    with pytest.raises(ValueError):
        StreamEvent(kind="not.a.kind", bag_no="BT-1", at=datetime(2026, 12, 3, 9, 0))


def test_event_carries_subject_time_source_hash_and_anchor():
    event = request_accepted_event(
        "BT-2026-0101",
        at=datetime(2026, 12, 3, 9, 30),
        subject="HL-4001",
        subject_dept="普外科",
        request_no="REQ-2026-0001",
        stage="用血申请",
        state="申请",
        config_version="stage-2026.12.03-1",
        anchor=SourceAnchor(source_kind="manual", resource_id="受理台"),
        source_hash="abc123",
    )
    assert event.subject == "HL-4001"
    assert event.subject_dept == "普外科"
    assert event.at == datetime(2026, 12, 3, 9, 30)
    assert event.source_hash == "abc123"
    assert event.anchor is not None and event.anchor.source_kind == "manual"
    # 分组默认取袋号：同一分组内的事件逐条送达，不合并
    assert event.group == "BT-2026-0101"


def test_anchor_points_back_to_the_original_record_without_copying_values():
    """锚点要能点回原始记录，但**不抄原始值**。"""
    anchor = SourceAnchor(
        source_kind="file",
        field_path="知情同意签署时间",
        row_no=9,
    )
    assert anchor.display() == "投递表第 9 行 · 知情同意签署时间"
    assert "9" in anchor.to_dict()["display"]

    fhir_anchor = SourceAnchor(
        source_kind="fhir", resource_id="BiologicallyDerivedProduct/123", field_path="issuedAt"
    )
    assert fhir_anchor.display() == "FHIR 资源 BiologicallyDerivedProduct/123 · issuedAt"

    sql_anchor = SourceAnchor(source_kind="sql", resource_id="blood_issue", field_path="issued_at")
    assert sql_anchor.display() == "视图 blood_issue · issued_at"

    # 锚点里没有「值」这个位——坐标之外的东西无处可填
    assert set(anchor.to_dict()) == {
        "source_kind",
        "resource_id",
        "field_path",
        "row_no",
        "display",
    }


def test_missed_ring_event_carries_who_is_responsible():
    from blood_audit.stream import missed_ring_event

    event = missed_ring_event(
        "BT-2026-0102",
        at=datetime(2026, 12, 3, 10, 0),
        seq=6,
        stage="输中观察",
        dept="血液内科",
        staff_id="",
        overdue_seconds=1500,
        deadline_minutes=20,
        config_version="stage-2026.12.03-1",
    )
    assert event.kind == KIND_MISSED_RING
    assert event.subject_dept == "血液内科"
    # 人未定：责任仍归到科室，锅不能因为找不到人就消失
    assert event.detail["staff_unassigned"] is True
    assert event.detail["overdue_minutes"] == 25


# ---------------------------------------------------------------------------
# 事件落库
# ---------------------------------------------------------------------------


def _store(tmp_path) -> StreamStore:
    return StreamStore(f"sqlite:///{tmp_path / 'events.db'}")


def test_events_are_read_back_in_sequence_without_gap_or_duplicate(tmp_path):
    store = _store(tmp_path)
    for index in range(1, 6):
        store.append_event(
            stage_advanced_event(
                f"BT-2026-010{index}",
                at=datetime(2026, 12, 3, 9, index),
                seq=index,
                stage=f"第{index}环",
                state="申请",
            )
        )

    events = store.events_after(0)
    assert [event.seq for event in events] == [1, 2, 3, 4, 5]
    assert store.last_seq() == 5

    # 补发：取 after 之后的事件，不重不漏
    tail = store.events_after(3)
    assert [event.seq for event in tail] == [4, 5]
    assert store.events_after(5) == []


def test_chain_state_and_events_land_in_one_transaction(tmp_path, monkeypatch):
    """事件写失败时，链状态**不能**留下半条。"""
    store = _store(tmp_path)
    chain = BagChain(bag_no="BT-2026-0201")
    chain.fields.update({"request_no": "REQ-2026-0002", "requesting_dept": "普外科"})

    def _boom(_event):
        raise RuntimeError("事件写不进去")

    monkeypatch.setattr(store, "_to_event_row", _boom)
    with pytest.raises(RuntimeError):
        store.apply_chain(
            chain,
            [request_accepted_event("BT-2026-0201", at=datetime(2026, 12, 3, 9, 0))],
        )
    assert store.get_chain("BT-2026-0201") is None
    assert store.count_events() == 0

    # 恢复正常后同事务写入：链状态与事件一起落
    monkeypatch.undo()
    stored = store.apply_chain(
        chain,
        [request_accepted_event("BT-2026-0201", at=datetime(2026, 12, 3, 9, 0))],
    )
    assert stored[0].seq == 1
    snapshot = store.get_chain("BT-2026-0201")
    assert snapshot is not None
    assert snapshot.request_no == "REQ-2026-0002"


def test_chain_state_is_saved_without_terminating_the_chain(tmp_path):
    store = _store(tmp_path)
    machine = ChainMachine(load_stage_config())
    chain = BagChain(bag_no="BT-2026-0202")
    chain.fields.update({"request_no": "REQ-2026-0003", "requesting_dept": "血液内科"})
    machine.start(chain, at=datetime(2026, 12, 3, 9, 0), subject="HL-4001")
    store.save_chain(chain)

    snapshot = store.get_chain("BT-2026-0202")
    assert snapshot is not None
    assert snapshot.stage == "用血申请"
    assert snapshot.state == "申请"
    assert snapshot.is_terminal is False
    assert store.chain_count() == 1


# ---------------------------------------------------------------------------
# 常驻受理入口
# ---------------------------------------------------------------------------


@pytest.fixture()
def serve_ctx(tmp_path, monkeypatch):
    """受理台测试实例：独立库文件 + 全套凭据。"""
    for key in CREDENTIAL_KEYS:
        monkeypatch.setenv(key, f"test-of-{key}")
    settings = load_settings()
    store = StreamStore(f"sqlite:///{tmp_path / 'serve.db'}")
    machine = ChainMachine(load_stage_config())
    app = build_app(settings, store=store, machine=machine)
    with TestClient(app) as test_client:
        yield test_client, store


@pytest.fixture()
def client(serve_ctx):
    return serve_ctx[0]


def test_healthz_and_metrics_are_exposed(client):
    health = client.get("/healthz")
    assert health.status_code == 200
    assert health.json()["status"] == "ok"

    metrics = client.get("/metrics")
    assert metrics.status_code == 200
    body = metrics.text
    assert "blood_audit_events_total" in body
    assert "blood_audit_chains_in_flight" in body
    # 指标标签不带袋号——高位基数会把采集端打爆
    assert "BT-2026-" not in body


def test_accept_request_returns_receipt_and_appends_request_event(client):
    response = client.post(
        "/api/requests",
        json={
            "bag_no": "BT-2026-0301",
            "request_no": "REQ-2026-0007",
            "requesting_dept": "普外科",
            "priority": "常规",
            "abo": "O",
            "rhd": "Positive",
            "volume_ml": 400,
            "subject": "HL-4001",
            "subject_dept": "普外科",
        },
    )
    assert response.status_code == 201
    receipt = response.json()
    assert receipt["accepted"] is True
    assert receipt["bag_no"] == "BT-2026-0301"
    assert receipt["request_no"] == "REQ-2026-0007"
    assert receipt["stage"] == "用血申请"
    assert receipt["state"] == "申请"
    assert receipt["config_version"]

    kinds = [event["kind"] for event in receipt["events"]]
    assert kinds == [KIND_REQUEST_ACCEPTED, KIND_STAGE_ADVANCED]

    # 事件确实落库了
    persisted = client.get("/events?after=0").json()["events"]
    assert [event["kind"] for event in persisted] == kinds
    assert persisted[0]["bag_no"] == "BT-2026-0301"
    assert persisted[0]["subject"] == "HL-4001"
    assert persisted[0]["anchor"]["field_path"] == "request_no"
    # 来源报文哈希：同一份报文重复到达能被认出
    assert persisted[0]["source_hash"]
    assert persisted[0]["source_hash"] == persisted[1]["source_hash"]


def test_admission_number_is_hashed_and_never_persisted(client):
    response = client.post(
        "/api/requests",
        json={
            "bag_no": "BT-2026-0302",
            "request_no": "REQ-2026-0008",
            "admission_no": "0001234567",
            "requesting_dept": "血液内科",
        },
    )
    assert response.status_code == 201
    receipt = response.json()
    assert receipt["patient_ref"].startswith("4567-")
    assert "0001234567" not in receipt["patient_ref"]

    detail = client.get("/api/chains/BT-2026-0302").text
    assert "0001234567" not in detail
    assert "4567-" in detail


def test_duplicate_bag_is_refused_with_a_fixed_code(client):
    payload = {
        "bag_no": "BT-2026-0303",
        "request_no": "REQ-2026-0009",
        "requesting_dept": "普外科",
    }
    assert client.post("/api/requests", json=payload).status_code == 201
    again = client.post("/api/requests", json=payload)
    assert again.status_code == 409
    assert again.json()["code"] == "E_CHAIN_EXISTS"
    assert "BT-2026-0303" in again.json()["value"]


def test_in_flight_list_shows_the_accepted_bag(client):
    client.post(
        "/api/requests",
        json={"bag_no": "BT-2026-0304", "request_no": "REQ-2026-0010", "requesting_dept": "普外科"},
    )
    listing = client.get("/api/chains").json()
    assert listing["count"] == 1
    row = listing["chains"][0]
    assert row["bag_no"] == "BT-2026-0304"
    assert row["stage"] == "用血申请"
    assert row["state"] == "申请"
    assert "remaining_seconds" in row


def test_missing_chain_returns_a_fixed_code(client):
    response = client.get("/api/chains/BT-2026-9999")
    assert response.status_code == 404
    assert response.json()["code"] == "E_CHAIN_NOT_FOUND"


def test_events_endpoint_replays_from_a_given_seq(client):
    for index in range(3):
        client.post(
            "/api/requests",
            json={
                "bag_no": f"BT-2026-04{index:02d}",
                "request_no": f"REQ-2026-01{index:02d}",
                "requesting_dept": "普外科",
            },
        )
    whole = client.get("/events?after=0").json()
    assert whole["count"] == 6
    assert whole["last_seq"] == 6

    tail = client.get("/events?after=4").json()
    assert [event["seq"] for event in tail["events"]] == [5, 6]

    bad = client.get("/events?after=-1")
    assert bad.status_code == 400
    assert bad.json()["code"] == "E_EVENT_RANGE_INVALID"


def test_sse_frames_deliver_each_event_separately(serve_ctx):
    """同一分组内的多个事件**逐条**送达，不合并成一条。"""
    client, _store = serve_ctx
    client.post(
        "/api/requests",
        json={"bag_no": "BT-2026-0501", "request_no": "REQ-2026-0201", "requesting_dept": "普外科"},
    )

    class _FakeRequest:
        async def is_disconnected(self) -> bool:
            return False

    generator = _sse_generator(_FakeRequest(), _store, 0)
    loop = asyncio.new_event_loop()
    try:
        first = loop.run_until_complete(generator.__anext__())
        loop.run_until_complete(generator.aclose())
    finally:
        loop.close()

    assert first.count("data: ") == 1  # 一帧一条，不合并
    assert "id: 1" in first
    assert "event: request.accepted" in first
    assert "group: BT-2026-0501" in first


def test_startup_without_credentials_refuses_to_run(monkeypatch, capsys):
    """缺凭据**拒绝启动**，并逐项点名该从哪个系统取。"""
    from blood_audit import serve

    for key in CREDENTIAL_KEYS:
        monkeypatch.delenv(key, raising=False)
    monkeypatch.delenv("BLOOD_REF_SALT", raising=False)
    monkeypatch.setenv("BLOOD_START_MODE", "full")

    assert serve.main([]) == 2
    captured = capsys.readouterr()
    assert "拒绝启动" in captured.err
    for key in CREDENTIAL_KEYS:
        assert key in captured.err
    assert "WECOM_WEBHOOK" in captured.err
