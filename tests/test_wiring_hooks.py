"""M6/M7 接线：哨兵触发、写回触发、闭环口径，以及「不重复触发」。

接线层回答三个问题，每条都有**可断言**的口径：

* **谁卡住了**——链停在当前环节没人认领，且责任通道**不可达**（不是人下班）
  → 置哨兵；床旁回传通道**连续失败达阈值**同样触发。
* **写没写回**——链进入输后管理触发一次写回；链上有不良反应时写不良反应
  记录**取代**输后管理记录，两类不并列。
* **算不算闭环**——「已回写 EMR」才算闭环。回写没成功，链停在输后管理并标
  「待回写」，**不进已闭环**。

外加一条硬约束：**同一袋次同一环节只触发一次哨兵、一次写回**——重复触发
不重复发请求、不重复写事件。
"""

from __future__ import annotations

from datetime import datetime

import pytest
from outbound_stub import StubServer, recorded_requests, reset_requests

from blood_audit.chain import ChainMachine, load_stage_config
from blood_audit.ingest.normalize import normalize_chain
from blood_audit.models import StageState
from blood_audit.outbound import Deliverer, HttpOutboundTransport
from blood_audit.routing import Dispatcher, default_registry, load_route_table
from blood_audit.stream import KIND_SENTINEL, KIND_WRITEBACK
from blood_audit.wiring import (
    WRITEBACK_TYPE_ADVERSE,
    WRITEBACK_TYPE_POST,
    ChainWiring,
)

NOW = datetime(2026, 3, 1, 14, 0)

BASE_FIELDS: dict[str, object] = {
    "bag_no": "BT-2026-0501",
    "request_no": "BL-2026-0501",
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
    """造一条统一袋链（字段形态与三种取数形态归一后的结构一致）。"""
    raw = dict(BASE_FIELDS)
    for key, value in overrides.items():
        if value is None:
            raw.pop(key, None)
        else:
            raw[key] = value
    return normalize_chain(raw, source_row=42, source_kind="bedside_delivery")


@pytest.fixture(scope="module")
def stub():
    with StubServer() as server:
        yield server


@pytest.fixture()
def registry():
    return default_registry()


@pytest.fixture()
def wiring(stub, registry):
    """接线层：责任通道表、派发器、出站投递口都接上。"""
    return ChainWiring(
        machine=ChainMachine(load_stage_config()),
        dispatcher=Dispatcher(registry, load_route_table()),
        registry=registry,
        deliverer=Deliverer(HttpOutboundTransport()),
        emr_base_url=stub.base_url,
        emr_token="test-token",
        sentinel_threshold=3,
    )


def drive_to(chain, wiring: ChainWiring, target_seq: int) -> None:
    """把链一路推进到第 ``target_seq`` 环（经接线层，路上该派发就派发）。"""
    for seq in range(1, target_seq + 1):
        wiring.advance(chain, seq, at=NOW, subject="S-0431")


# ---------------------------------------------------------------------------
# 接线点一：哨兵
# ---------------------------------------------------------------------------


def test_unreachable_channel_on_a_stuck_stage_triggers_the_sentinel(
    wiring, registry
) -> None:
    """链停在待认领 + 责任通道不可达 → 置哨兵。"""
    chain = make_chain()
    registry.probe("CH-LC-01", False, NOW, "HIS 接口断了")
    outcome = wiring.dispatcher.dispatch(chain, 1, at=NOW)
    assert outcome.status == "stayed"

    events = wiring.note_dispatch(chain, outcome, at=NOW)
    assert len(events) == 1
    assert events[0].kind == KIND_SENTINEL
    assert events[0].detail["channel_id"] == "CH-LC-01"
    assert events[0].detail["stage"] == "用血申请"
    assert len(wiring.sentinels.records()) == 1
    record = wiring.sentinels.records()[0]
    assert record.bag_no == chain.bag_no
    assert record.stage_seq == 1
    assert "不可达" in record.reason


def test_offline_shift_is_not_a_sentinel(wiring, registry) -> None:
    """**人不在岗**不是哨兵——那是排班问题，不该惊动信息科。"""
    chain = make_chain()
    registry.set_online("CH-LC-01", False, NOW, "下班了")
    outcome = wiring.dispatcher.dispatch(chain, 1, at=NOW)
    assert outcome.status == "stayed"

    events = wiring.note_dispatch(chain, outcome, at=NOW)
    assert events == []
    assert wiring.sentinels.records() == []


def test_bedside_channel_triggers_only_after_consecutive_failures(wiring) -> None:
    """床旁回传通道**连续失败达阈值**才触发哨兵——偶发一次是网络抖动。"""
    bag_no = "BT-2026-0502"
    assert (
        wiring.note_channel_failure(
            "CH-BS-01", ok=False, at=NOW, reason="床旁工作站断网",
            bag_no=bag_no, stage_seq=7, stage="输中观察",
        )
        is None
    )
    assert (
        wiring.note_channel_failure(
            "CH-BS-01", ok=False, at=NOW, reason="床旁工作站断网",
            bag_no=bag_no, stage_seq=7, stage="输中观察",
        )
        is None
    )
    record = wiring.note_channel_failure(
        "CH-BS-01", ok=False, at=NOW, reason="床旁工作站断网",
        bag_no=bag_no, stage_seq=7, stage="输中观察",
    )
    assert record is not None
    assert record.channel_id == "CH-BS-01"
    assert record.failure_count == 3
    assert "连续失败 3 次" in record.reason
    # 通道在注册表里被置为不可达（哨兵状态），界面标红靠这个
    assert wiring.registry.get("CH-BS-01").sentinel is True


def test_sentinel_is_not_triggered_twice_for_the_same_bag_and_stage(wiring) -> None:
    """同一袋次同一环节只触发一次哨兵。"""
    bag_no = "BT-2026-0503"
    # 前两次没过阈值（连续失败 3 次才置哨兵）
    assert (
        wiring.note_channel_failure(
            "CH-BS-01", ok=False, at=NOW, reason="断网",
            bag_no=bag_no, stage_seq=7, stage="输中观察",
        )
        is None
    )
    assert (
        wiring.note_channel_failure(
            "CH-BS-01", ok=False, at=NOW, reason="断网",
            bag_no=bag_no, stage_seq=7, stage="输中观察",
        )
        is None
    )
    # 第三次达到阈值 → 触发
    third = wiring.note_channel_failure(
        "CH-BS-01", ok=False, at=NOW, reason="断网",
        bag_no=bag_no, stage_seq=7, stage="输中观察",
    )
    assert third is not None
    # 第四次再失败 → 已触发过，不重复触发
    fourth = wiring.note_channel_failure(
        "CH-BS-01", ok=False, at=NOW, reason="断网",
        bag_no=bag_no, stage_seq=7, stage="输中观察",
    )
    assert fourth is None
    assert len(wiring.sentinels.records()) == 1
    # 重复触发只留计数，不新开一条记录
    assert wiring.sentinels.records()[0].repeat_count == 1


# ---------------------------------------------------------------------------
# 接线点二：写回
# ---------------------------------------------------------------------------


def test_entering_post_management_triggers_one_writeback(wiring, stub) -> None:
    """链进入输后管理 → 触发一次写回（类型：输后管理）。"""
    reset_requests()
    chain = make_chain()
    drive_to(chain, wiring, 8)

    assert chain.state is StageState.POST_MANAGED
    record = wiring.writebacks.latest(chain.bag_no)
    assert record is not None
    assert record.writeback_type == WRITEBACK_TYPE_POST
    assert record.status == "written"
    assert record.ok is True
    assert record.written is True
    assert record.target_resource_id == "EMR-REC-0001"
    assert record.idempotency_key == f"{chain.bag_no}:post-management"
    # 真的发出去了（一次）
    assert len(recorded_requests()) == 1


def test_adverse_event_replaces_the_post_management_writeback(wiring, stub) -> None:
    """链上有不良反应 → 写**不良反应**记录，取代输后管理记录（两类不并列）。"""
    reset_requests()
    chain = make_chain()
    chain.fields["adverse_event_type"] = "发热"
    chain.fields["adverse_event_at"] = "2026-03-01 12:00"
    drive_to(chain, wiring, 8)

    record = wiring.writebacks.latest(chain.bag_no)
    assert record is not None
    assert record.writeback_type == WRITEBACK_TYPE_ADVERSE
    assert record.status == "written"
    # 只有一条写回记录：输后管理那条**没有**另写
    assert len(wiring.writebacks.records()) == 1
    assert len(recorded_requests()) == 1
    body = recorded_requests()[0]["body"]
    assert "adverse_event" in body
    assert "发热" in body


def test_writeback_is_not_triggered_twice_for_the_same_bag_and_stage(
    wiring, stub
) -> None:
    """同一袋次同一环节只写一次回——不重复发请求、不重复写事件。"""
    reset_requests()
    chain = make_chain()
    drive_to(chain, wiring, 8)
    assert len(recorded_requests()) == 1

    again = wiring.note_stage_advanced(chain, at=NOW, subject="S-0431")
    assert again is None
    assert len(recorded_requests()) == 1
    assert len(wiring.writebacks.records()) == 1
    assert wiring.writebacks.attempt_count(chain.bag_no, WRITEBACK_TYPE_POST) == 2


def test_writeback_body_carries_no_patient_identifier(wiring, stub) -> None:
    """写回报文里没有患者姓名与住院号——连 patient_ref 都不带。"""
    reset_requests()
    chain = make_chain(patient_ref="4567-9f2ab1c4d8e")
    drive_to(chain, wiring, 8)

    body = recorded_requests()[0]["body"]
    assert "patient_ref" not in body
    assert "4567" not in body
    assert "9f2ab1c4d8e" not in body
    assert chain.bag_no in body


# ---------------------------------------------------------------------------
# 接线点三：闭环口径
# ---------------------------------------------------------------------------


def test_chain_cannot_close_before_the_writeback_succeeded(stub, registry) -> None:
    """回写失败 → 链**不许**进已闭环，停在输后管理并标「待回写」。"""
    wiring = ChainWiring(
        machine=ChainMachine(load_stage_config()),
        dispatcher=Dispatcher(registry, load_route_table()),
        registry=registry,
        deliverer=Deliverer(HttpOutboundTransport()),
        # 写回地址指向一条必失败的路径 → 写回不成功
        emr_base_url=f"{stub.base_url}/server-error",
        emr_token="test-token",
    )
    chain = make_chain()
    drive_to(chain, wiring, 8)

    record = wiring.writebacks.latest(chain.bag_no)
    assert record is not None
    assert record.status == "failed"
    assert record.written is False

    report = wiring.advance(chain, 9, at=NOW, subject="YW-2001")
    assert report.blocked is True
    assert report.code == "E_WRITEBACK_PENDING"
    assert chain.state is StageState.POST_MANAGED
    assert len(chain.stages) == 8
    assert "待回写" in chain.stages[-1].note
    assert "写回未成功" in chain.stages[-1].note
    # 不静默改数据：链上没有第 9 环，也没有闭环事件
    assert not any(event.kind == "closure.held" and event.detail.get("code") == "" for event in chain.events)


def test_chain_closes_after_a_successful_writeback(wiring) -> None:
    """回写成功后，链才能进已闭环。"""
    chain = make_chain()
    drive_to(chain, wiring, 8)

    report = wiring.advance(chain, 9, at=NOW, subject="YW-2001")
    assert report.advanced is True
    assert chain.state is StageState.CLOSED
    assert len(chain.stages) == 9


def test_duplicate_idempotency_key_still_counts_as_written(stub, registry) -> None:
    """幂等键重复（记录已在对端）→ 按**已写回**处理，允许闭环。"""
    wiring = ChainWiring(
        machine=ChainMachine(load_stage_config()),
        dispatcher=Dispatcher(registry, load_route_table()),
        registry=registry,
        deliverer=Deliverer(HttpOutboundTransport()),
        emr_base_url=f"{stub.base_url}/duplicate",
        emr_token="test-token",
    )
    chain = make_chain()
    drive_to(chain, wiring, 8)

    record = wiring.writebacks.latest(chain.bag_no)
    assert record is not None
    assert record.status == "duplicate"
    assert record.written is True

    report = wiring.advance(chain, 9, at=NOW, subject="YW-2001")
    assert report.advanced is True
    assert chain.state is StageState.CLOSED


def test_missing_emr_endpoint_is_a_visible_failure_not_a_silent_skip(
    stub, registry
) -> None:
    """写回地址没配 → 记成失败（不静默跳过），链因此进不了已闭环。"""
    wiring = ChainWiring(
        machine=ChainMachine(load_stage_config()),
        dispatcher=Dispatcher(registry, load_route_table()),
        registry=registry,
        deliverer=Deliverer(HttpOutboundTransport()),
        emr_base_url="",
    )
    chain = make_chain()
    drive_to(chain, wiring, 8)

    record = wiring.writebacks.latest(chain.bag_no)
    assert record is not None
    assert record.status == "failed"
    assert record.error == "E_OUTBOUND_NOT_CONFIGURED"
    assert record.written is False
    report = wiring.advance(chain, 9, at=NOW, subject="YW-2001")
    assert report.blocked is True


# ---------------------------------------------------------------------------
# 接线不重复触发（汇总断言）
# ---------------------------------------------------------------------------


def test_wiring_does_not_repeat_sentinel_or_writeback(wiring, stub) -> None:
    """汇总断言：同一袋次同一环节，一次哨兵、一次写回。"""
    reset_requests()
    chain = make_chain()

    # 哨兵：连着触发三次，只留一条记录
    for _ in range(3):
        wiring.note_channel_failure(
            "CH-BS-01", ok=False, at=NOW, reason="断网",
            bag_no=chain.bag_no, stage_seq=7, stage="输中观察",
        )
    assert len(wiring.sentinels.for_bag(chain.bag_no)) == 1

    # 写回：推进到输后管理后再手动触发一次，只发一次请求
    drive_to(chain, wiring, 8)
    wiring.note_stage_advanced(chain, at=NOW, subject="S-0431")
    writebacks = [r for r in wiring.writebacks.records() if r.bag_no == chain.bag_no]
    assert len(writebacks) == 1
    assert len(recorded_requests()) == 1


def test_writeback_result_reaches_the_event_stream(wiring, tmp_path) -> None:
    """写回结果进事件流（前端据此把链标成「已回写」）。"""
    from blood_audit.stream import StreamStore

    store = StreamStore(f"sqlite:///{tmp_path}/wiring.db")
    wired = ChainWiring(
        machine=ChainMachine(load_stage_config()),
        dispatcher=Dispatcher(wiring.registry, load_route_table()),
        registry=wiring.registry,
        deliverer=wiring.deliverer,
        store=store,
        emr_base_url=wiring.emr_base_url,
        emr_token="test-token",
    )
    chain = make_chain()
    drive_to(chain, wired, 8)

    kinds = [event.kind for event in store.events_after(0)]
    assert KIND_WRITEBACK in kinds


def test_accept_path_dispatches_and_persists_the_responsible_party(tmp_path) -> None:
    """受理台受理一条申请 → 顺着接线层把棒派出去，责任人落到链上。

    总览表上那一行的「责任人」要真的有名字——派发结果没落库，审核岗看到的
    就是一条没人负责的链。

    **当班人随班次走**（白班 LC-3001 / 夜班 LC-3101），所以期望值按**当前
    时刻**从值班表解析，而不是写死一个工号——写死会让这条用例在夜里跑必挂。
    """
    from fastapi.testclient import TestClient

    from blood_audit.config import load_settings
    from blood_audit.routing.duty import load_duty_table
    from blood_audit.serve import build_app
    from blood_audit.stream import StreamStore

    store = StreamStore(f"sqlite:///{tmp_path}/accept.db")
    app = build_app(load_settings({"BLOOD_START_MODE": "degraded"}), store=store)
    client = TestClient(app)

    on_duty = load_duty_table().resolve("普外科", "临床医师", datetime.now())
    expected = f"普外科·{on_duty.staff_id}"

    receipt = client.post(
        "/api/requests",
        json={
            "bag_no": "BT-2026-9004",
            "request_no": "REQ-2026-9004",
            "requesting_dept": "普外科",
            "subject": "HL-4001",
        },
    ).json()
    assert receipt["dispatch"]["status"] == "dispatched"
    assert receipt["responsible"] == expected

    rows = client.get("/api/chains").json()["chains"]
    assert len(rows) == 1
    assert rows[0]["responsible"] == expected
    assert rows[0]["stage"] == "用血申请"
