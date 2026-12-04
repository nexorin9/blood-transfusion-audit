"""M5 事件总线：分组不合并、顺序交付、断线续传、背压不静默丢弃。

总线是**投递层**。它只回答四个问题：

* 同一分组里的多条事件，是不是**逐条**送到（而不是压成一条）；
* 送到的顺序，是不是与产生的顺序一致；
* 断了线重连，是不是**不重不漏**；
* 客户端读得太慢把缓冲塞满时，是不是**说一声**（而不是悄悄少给几条）。

最后一条最容易做错：静默丢弃 = 审核岗以为那一环没人动，实际上事件发生了。
所以背压必须留痕：一条「事件积压」提示 + 一个丢弃计数。
"""

from __future__ import annotations

import asyncio
from dataclasses import replace
from datetime import datetime
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from blood_audit.config import CREDENTIAL_SPECS, load_settings
from blood_audit.serve import _sse_generator, build_app
from blood_audit.stream import (
    FRAME_BACKLOG,
    FRAME_EVENT,
    FRAME_RESYNC,
    StreamEventBus,
    StreamStore,
    render_sse_frame,
    stage_advanced_event,
)

CREDENTIAL_KEYS = tuple(spec.env_key for spec in CREDENTIAL_SPECS)


# ---------------------------------------------------------------------------
# 工具
# ---------------------------------------------------------------------------


def _store(tmp_path: Path) -> StreamStore:
    return StreamStore(f"sqlite:///{tmp_path / 'bus.db'}")


def _event(bag_no: str, seq: int, *, group: str = "", at: datetime | None = None):
    """造一条事件。序号只是**详情里的环节序号**，全局序号由落库时给出。"""
    event = stage_advanced_event(
        bag_no,
        at=at or datetime(2026, 12, 3, 9, 0, seq % 60),
        seq=seq,
        stage=f"第 {seq} 环",
        state="申请",
    )
    return replace(event, group=group) if group else event


def _frames(subscriber):
    return subscriber.drain()


# ---------------------------------------------------------------------------
# 分组不合并 + 顺序交付
# ---------------------------------------------------------------------------


def test_events_in_one_group_are_delivered_one_by_one_and_in_order(tmp_path):
    """同一分组内的多个事件**逐条**送达，顺序与产生顺序一致。"""
    store = _store(tmp_path)
    for seq in range(1, 7):
        group = f"BT-2026-{(seq + 1) // 2:04d}"
        store.append_event(_event(group, seq, group=group))

    bus = StreamEventBus(store)
    subscriber = bus.subscribe(0)
    bus.pump()
    frames = _frames(subscriber)

    # 一条事件一帧，不合并
    assert [frame.type for frame in frames] == [FRAME_EVENT] * 6
    assert [frame.event.seq for frame in frames] == [1, 2, 3, 4, 5, 6]
    # 分组只用来告诉消费方「这批属于同一条链」，不改变条的粒度
    assert [frame.event.group for frame in frames] == [
        "BT-2026-0001",
        "BT-2026-0001",
        "BT-2026-0002",
        "BT-2026-0002",
        "BT-2026-0003",
        "BT-2026-0003",
    ]
    # 同一分组的两条是两条独立的帧
    assert frames[0].event.seq == 1 and frames[1].event.seq == 2
    assert frames[0].event.kind == frames[1].event.kind


def test_delivery_order_matches_production_order_across_groups(tmp_path):
    """跨分组也是按全局序号单调递增——上屏顺序不能乱。"""
    store = _store(tmp_path)
    for seq in range(1, 11):
        store.append_event(_event(f"BT-2026-{seq:04d}", seq))

    bus = StreamEventBus(store)
    subscriber = bus.subscribe(0)
    bus.pump()
    seqs = [frame.event.seq for frame in _frames(subscriber) if frame.type == FRAME_EVENT]

    assert seqs == sorted(seqs) == list(range(1, 11))


def test_new_events_are_pushed_to_an_already_connected_client(tmp_path):
    """连着的时候新产生的事件**推**过去，不用等重连。"""
    store = _store(tmp_path)
    bus = StreamEventBus(store)
    subscriber = bus.subscribe(0)
    assert _frames(subscriber) == []

    store.append_event(_event("BT-2026-0201", 1))
    assert bus.pump() == 1
    frames = _frames(subscriber)
    assert [frame.event.seq for frame in frames] == [1]


def test_a_client_that_joined_late_does_not_receive_the_same_event_twice(tmp_path):
    """补发与推送重叠时不重复投递：每个客户端按自己的游标去重。"""
    store = _store(tmp_path)
    bus = StreamEventBus(store)
    early = bus.subscribe(0)
    store.append_event(_event("BT-2026-0202", 1))
    bus.pump()
    assert [f.event.seq for f in _frames(early)] == [1]

    # 后来的客户端从 0 开始补发，拿到同一条
    late = bus.subscribe(0)
    assert [f.event.seq for f in _frames(late)] == [1]

    # 再产生一条：两边各得一条，谁都不重复
    store.append_event(_event("BT-2026-0202", 2))
    bus.pump()
    assert [f.event.seq for f in _frames(early)] == [2]
    assert [f.event.seq for f in _frames(late)] == [2]


# ---------------------------------------------------------------------------
# 断线续传
# ---------------------------------------------------------------------------


def test_reconnect_resumes_from_the_last_seq_without_gap_or_duplicate(tmp_path):
    """断线重连：带上最后序号，服务端只补发之后的，**不重不漏**。"""
    store = _store(tmp_path)
    for seq in range(1, 4):
        store.append_event(_event("BT-2026-0301", seq))

    bus = StreamEventBus(store)
    first = bus.subscribe(0)
    delivered = [f.event.seq for f in _frames(first) if f.type == FRAME_EVENT]
    assert delivered == [1, 2, 3]
    bus.unsubscribe(first)

    # 断线期间又产生两条
    for seq in range(4, 6):
        store.append_event(_event("BT-2026-0301", seq))

    again = bus.subscribe(3)
    bus.pump()
    resumed = [f.event.seq for f in _frames(again) if f.type == FRAME_EVENT]
    assert resumed == [4, 5]
    # 1..3 一条都不重复
    assert not set(resumed) & {1, 2, 3}


def test_resend_is_bounded_and_tells_the_client_to_page(tmp_path):
    """补发区间有上界：截断时发一条 resync 提示，让客户端翻页补齐。"""
    store = _store(tmp_path)
    for seq in range(1, 11):
        store.append_event(_event("BT-2026-0302", seq))

    bus = StreamEventBus(store, resend_limit=4)
    subscriber = bus.subscribe(0)
    frames = _frames(subscriber)

    kinds = [frame.type for frame in frames]
    assert kinds[:4] == [FRAME_EVENT] * 4
    assert FRAME_RESYNC in kinds

    resync = [frame for frame in frames if frame.type == FRAME_RESYNC][0]
    assert resync.payload["next_after"] == 4
    assert resync.payload["remaining"] == 6
    assert resync.payload["limit"] == 4
    assert "/events?after=4" in resync.payload["action"]
    # 补齐用的数据**一条没少**：库里 10 条还在
    assert len(store.events_after(0)) == 10


# ---------------------------------------------------------------------------
# 背压：不静默丢弃
# ---------------------------------------------------------------------------


def test_slow_client_gets_a_backlog_notice_instead_of_silent_drops(tmp_path):
    """缓冲塞满时不静默丢弃：发一条「事件积压」提示，并记账。"""
    store = _store(tmp_path)
    bus = StreamEventBus(store, buffer_size=2)
    subscriber = bus.subscribe(0)

    for seq in range(1, 6):
        store.append_event(_event("BT-2026-0401", seq))
    bus.pump()

    assert subscriber.dropped == 3
    frames = _frames(subscriber)
    event_frames = [frame for frame in frames if frame.type == FRAME_EVENT]
    backlog_frames = [frame for frame in frames if frame.type == FRAME_BACKLOG]

    assert len(event_frames) == 2
    assert len(backlog_frames) == 1

    backlog = backlog_frames[0]
    assert backlog.payload["dropped"] == 3
    assert backlog.payload["dropped_from"] == 3
    assert backlog.payload["dropped_to"] == 5
    # 从哪一条续上：客户端按这个序号调补发接口就能补齐
    assert backlog.payload["resume_after"] == 2
    assert "/events?after=2" in backlog.payload["action"]
    # 丢的是投递不是数据：库里五条一条不少
    assert len(store.events_after(0)) == 5


def test_drop_count_is_recorded_for_metrics(tmp_path):
    """丢弃计数进指标（运维一眼看得见压掉了几条）。"""
    store = _store(tmp_path)
    bus = StreamEventBus(store, buffer_size=1)
    subscriber = bus.subscribe(0)
    for seq in range(1, 4):
        store.append_event(_event("BT-2026-0402", seq))
    bus.pump()

    stats = bus.stats()
    assert stats["dropped_total"] == 2
    assert stats["subscribers"] == 1
    # 提示发出去之后，这一轮的丢弃记账清零（下一轮重新计）
    _frames(subscriber)
    assert bus.stats()["dropped_total"] == 2
    assert subscriber.dropped == 0


def test_backlog_notice_is_sent_once_per_overflow_not_per_dropped_event(tmp_path):
    """挤掉三条只发一条提示——提示是流水，不是刷屏。"""
    store = _store(tmp_path)
    bus = StreamEventBus(store, buffer_size=1)
    subscriber = bus.subscribe(0)
    for seq in range(1, 5):
        store.append_event(_event("BT-2026-0403", seq))
    bus.pump()

    frames = _frames(subscriber)
    backlog_frames = [frame for frame in frames if frame.type == FRAME_BACKLOG]
    assert len(backlog_frames) == 1
    assert backlog_frames[0].payload["dropped"] == 3


# ---------------------------------------------------------------------------
# SSE 帧渲染
# ---------------------------------------------------------------------------


def test_sse_frame_carries_id_event_group_and_one_data_line(tmp_path):
    store = _store(tmp_path)
    store.append_event(_event("BT-2026-0501", 1, group="BT-2026-0501"))
    bus = StreamEventBus(store)
    subscriber = bus.subscribe(0)
    frame = _frames(subscriber)[0]

    text = render_sse_frame(frame)
    assert text.startswith("id: 1\n")
    assert "event: stage.advanced\n" in text
    assert "group: BT-2026-0501\n" in text
    assert text.count("data: ") == 1  # 一帧一条，不合并
    assert text.endswith("\n\n")


def test_transport_notices_do_not_move_the_browser_cursor(tmp_path):
    """积压与补发提示**不带 id**：它们的序号不是业务事件序号，带上去会让
    浏览器的续传游标走偏。"""
    store = _store(tmp_path)
    bus = StreamEventBus(store, buffer_size=1)
    subscriber = bus.subscribe(0)
    for seq in range(1, 3):
        store.append_event(_event("BT-2026-0502", seq))
    bus.pump()
    frames = _frames(subscriber)
    for frame in frames:
        if frame.type in (FRAME_BACKLOG, FRAME_RESYNC):
            text = render_sse_frame(frame)
            assert "id:" not in text
            assert text.count("data: ") == 1
            assert "event: stream." in text


# ---------------------------------------------------------------------------
# 常驻受理台接线
# ---------------------------------------------------------------------------


@pytest.fixture()
def serve_ctx(tmp_path, monkeypatch):
    for key in CREDENTIAL_KEYS:
        monkeypatch.setenv(key, f"test-of-{key}")
    settings = load_settings()
    store = StreamStore(f"sqlite:///{tmp_path / 'serve.db'}")
    app = build_app(settings, store=store)
    with TestClient(app) as client:
        yield client, store, app


def test_app_wires_the_event_bus(serve_ctx):
    _client, _store, app = serve_ctx
    assert app.state.bus is not None
    assert app.state.bus.stats()["subscribers"] == 0


def test_metrics_expose_the_stream_drop_counter(serve_ctx):
    client, _store, _app = serve_ctx
    body = client.get("/metrics").text
    assert "blood_audit_stream_events_dropped" in body
    assert "blood_audit_stream_subscribers" in body
    # 标签不带袋号——高位基数会把采集端打爆
    assert "BT-2026-" not in body


def test_sse_generator_delivers_events_over_the_bus(serve_ctx):
    """受理台产生的事件经总线推到 SSE 帧上，顺序与落库一致。"""
    client, store, app = serve_ctx
    client.post(
        "/api/requests",
        json={
            "bag_no": "BT-2026-0601",
            "request_no": "REQ-2026-0601",
            "requesting_dept": "普外科",
        },
    )

    class _FakeRequest:
        async def is_disconnected(self) -> bool:
            return False

    generator = _sse_generator(_FakeRequest(), store, 0, bus=app.state.bus)
    loop = asyncio.new_event_loop()
    try:
        frames = []
        for _ in range(2):
            frames.append(loop.run_until_complete(generator.__anext__()))
        loop.run_until_complete(generator.aclose())
    finally:
        loop.close()

    assert "id: 1" in frames[0]
    assert "event: request.accepted" in frames[0]
    assert "group: BT-2026-0601" in frames[0]
    # 两条事件两条帧，不合并
    assert "id: 2" in frames[1]
    assert "event: stage.advanced" in frames[1]


def test_frontend_surfaces_backlog_and_resync_notices(serve_ctx):
    """前端必须看见这两条提示——不看见就等于静默丢弃。"""
    client, _store, _app = serve_ctx
    js = (Path(__file__).parent.parent / "src/blood_audit/web/app.js").read_text(
        encoding="utf-8"
    )
    assert 'source.addEventListener("stream.backlog"' in js
    assert 'source.addEventListener("stream.resync"' in js
    # 补齐时按序号去重：补发与推送可能重叠
    assert "event.seq <= state.lastSeq" in js
