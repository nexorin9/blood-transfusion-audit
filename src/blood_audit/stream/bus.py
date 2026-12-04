"""SSE 事件总线：分组不合并、顺序交付、断线续传、背压不静默丢弃。

这一层是**投递层**：事件本身在 :mod:`blood_audit.stream.events` 定义、在
:mod:`blood_audit.stream.store` 落库，总线只管「把已落库的事件送到浏览器」。

四条硬约束：

* **分组不合并**——同一分组（默认袋号）内的多个事件**逐条**送达。一条袋次的
  九环节不能被压成「这条链推进过了」：压了，审核岗就看不出是哪一环慢。
* **顺序交付**——全局序号单调递增，投递顺序与产生顺序一致。序号是事件表的
  自增主键，因此「顺序」不是约定，是存储层保证的。
* **断线续传**——客户端带最后序号重连，服务端只补发之后的事件；**补发区间
  有上界**：一次补发淹没连接时先截断，并发一条 resync 提示，让客户端翻页补齐。
* **背压不静默丢弃**——慢客户端把缓冲塞满时，新到的事件**送不出去**；这时
  不静默扔掉，而是记账、发一条「事件积压」提示，并告诉客户端从哪一条续上。

**丢弃的是投递，不是数据**：被挤掉的事件仍在事件表里，客户端按提示调
``/events?after=<seq>`` 就能补齐。补发与推送可能重叠，前端按序号去重
（``state.lastSeq`` 守卫），因此重复不会把界面刷乱。

对应源产品客户端 crate 导出面上的 ``EngineCoreStreamDelivery``：**分组不合并、
顺序交付**是那条主路径上的类型职责（源 ``client/stream.rs`` 本轮未摘录，
语义参照 + 本轮自实现 + 自测）。
"""

from __future__ import annotations

import json
import threading
from collections import deque
from dataclasses import dataclass, field
from typing import Any, Iterable, Mapping

from .events import StreamEvent

__all__ = [
    "BusFrame",
    "DEFAULT_BUFFER_SIZE",
    "DEFAULT_RESEND_LIMIT",
    "FRAME_BACKLOG",
    "FRAME_EVENT",
    "FRAME_HEARTBEAT",
    "FRAME_RESYNC",
    "PUMP_BATCH",
    "StreamEventBus",
    "Subscriber",
    "render_sse_frame",
]

#: 帧类型：一条业务事件 / 积压提示 / 补发截断提示 / 心跳
FRAME_EVENT = "event"
FRAME_BACKLOG = "backlog"
FRAME_RESYNC = "resync"
FRAME_HEARTBEAT = "heartbeat"

#: 单个客户端的默认缓冲深度（帧）。塞满即进入背压。
DEFAULT_BUFFER_SIZE = 256
#: 单次补发的条数上界。超过就截断并发 resync 提示——一次补发淹没连接，
#: 比慢一点更糟。
DEFAULT_RESEND_LIMIT = 200
#: 单次从库里捞事件的条数（泵的批大小）。
PUMP_BATCH = 500


@dataclass(frozen=True)
class BusFrame:
    """一帧。

    三类帧：业务事件（带 ``event``）、积压提示与补发截断提示（只带
    ``payload``）。积压与截断**不是业务事件**——它们是投递层的通知，不进
    事件表，因此不带业务 ``kind``。
    """

    type: str
    seq: int = 0
    event: StreamEvent | None = None
    payload: dict[str, Any] = field(default_factory=dict)


class Subscriber:
    """一个连着的客户端。

    缓冲是**有界**的：塞满说明这个客户端读得慢。再来的事件送不出去，于是
    记账并留一条积压提示——**不静默丢弃**。
    """

    def __init__(
        self,
        subscriber_id: int,
        *,
        after: int = 0,
        buffer_size: int = DEFAULT_BUFFER_SIZE,
    ) -> None:
        self.subscriber_id = subscriber_id
        #: 客户端断线时带来的最后序号
        self.after = max(0, int(after))
        #: 已**送达**客户端的最大序号（补发与推送都算）。断线重连就带它。
        self.last_seq = self.after
        #: 已**入队**的最大序号。用来去重：补发已经给过的，泵不再重复给。
        self.queued_seq = self.after
        self.buffer_size = max(1, int(buffer_size))
        self.dropped = 0
        self.dropped_first_seq = 0
        self.dropped_last_seq = 0
        self.closed = False
        self._queue: deque[BusFrame] = deque()
        self._lock = threading.Lock()

    # -- 入队 -------------------------------------------------------------

    def enqueue(self, frame: BusFrame) -> bool:
        """把一帧放进缓冲。缓冲满时返回 ``False``（**这一条没送出去**）。"""
        with self._lock:
            if self.closed:
                return False
            if len(self._queue) >= self.buffer_size:
                # 缓冲满了：这条送不出去。记账——丢的是**投递**，不是数据，
                # 事件还在表里，客户端按积压提示去补发接口取。
                self.dropped += 1
                if not self.dropped_first_seq:
                    self.dropped_first_seq = frame.seq
                self.dropped_last_seq = frame.seq
                return False
            self._queue.append(frame)
            if frame.type == FRAME_EVENT and frame.seq > self.queued_seq:
                self.queued_seq = frame.seq
            return True

    def mark_queued(self, seq: int) -> None:
        """记下「这一条已经给过这个客户端」（用于泵侧去重）。"""
        with self._lock:
            if seq > self.queued_seq:
                self.queued_seq = seq

    # -- 取帧 -------------------------------------------------------------

    def drain(self) -> list[BusFrame]:
        """取出当前可交付的帧。

        积压提示排在**本批最后**：被挤掉的事件比队列里这些**更新**（队列满
        时新来的才挤掉），所以先把队列里的旧事件送完，再告诉客户端「后面
        那几条你漏了，从 seq=X 续上」。
        """
        with self._lock:
            frames = list(self._queue)
            self._queue.clear()
            dropped = self.dropped
            first = self.dropped_first_seq
            last = self.dropped_last_seq
            self.dropped = 0
            self.dropped_first_seq = 0
            self.dropped_last_seq = 0

        for frame in frames:
            if frame.type == FRAME_EVENT and frame.seq > self.last_seq:
                self.last_seq = frame.seq

        if dropped:
            frames.append(
                BusFrame(
                    type=FRAME_BACKLOG,
                    seq=self.last_seq,
                    payload={
                        "dropped": dropped,
                        "dropped_from": first,
                        "dropped_to": last,
                        "resume_after": self.last_seq,
                        "reason": "你读得慢，缓冲已满，这几条没能及时送到",
                        "action": (
                            f"请调用 /events?after={self.last_seq} 补齐后再继续"
                        ),
                    },
                )
            )
        return frames

    def close(self) -> None:
        with self._lock:
            self.closed = True
            self._queue.clear()

    def to_dict(self) -> dict[str, Any]:
        return {
            "subscriber_id": self.subscriber_id,
            "after": self.after,
            "last_seq": self.last_seq,
            "queued_seq": self.queued_seq,
            "buffer_size": self.buffer_size,
            "pending": len(self._queue),
            "dropped": self.dropped,
        }


class StreamEventBus:
    """事件总线：订阅、分组投递、顺序交付、断线续传、背压记账。

    事件从**事件表**取——表的自增主键就是全局序号，因此「顺序」由存储层
    保证而不是由总线约定。泵（:meth:`pump`）把表里新增的事件按序号顺序
    投给所有订阅者；每个订阅者带自己的去重游标，所以「后连上的客户端已经
    通过补发拿到的事件」不会被重复投递。
    """

    def __init__(
        self,
        store: Any,
        *,
        buffer_size: int = DEFAULT_BUFFER_SIZE,
        resend_limit: int = DEFAULT_RESEND_LIMIT,
    ) -> None:
        self._store = store
        self._buffer_size = max(1, int(buffer_size))
        self._resend_limit = max(1, int(resend_limit))
        self._lock = threading.RLock()
        self._subscribers: dict[int, Subscriber] = {}
        self._next_id = 1
        #: 泵的读游标：已从事件表读到的最大序号。
        self._read_cursor = 0
        self._dropped_total = 0
        self._published_total = 0

    # -- 订阅 -------------------------------------------------------------

    def subscribe(self, after: int = 0, *, buffer_size: int | None = None) -> Subscriber:
        """订阅：带上断线时最后一个序号，只补发之后的事件。

        补发**有上界**：条数超过 ``resend_limit`` 时只补前一段，并发一条
        resync 提示告诉客户端「还有多少条、请翻页补齐」——一次补发淹没
        连接，比慢一点更糟。
        """
        cursor = max(0, int(after))
        with self._lock:
            subscriber_id = self._next_id
            self._next_id += 1
            subscriber = Subscriber(
                subscriber_id,
                after=cursor,
                buffer_size=buffer_size or self._buffer_size,
            )
            self._subscribers[subscriber_id] = subscriber

        events = self._store.events_after(cursor, limit=self._resend_limit + 1)
        truncated = len(events) > self._resend_limit
        batch = events[: self._resend_limit]
        for event in batch:
            subscriber.enqueue(BusFrame(type=FRAME_EVENT, seq=event.seq, event=event))
        if batch:
            subscriber.mark_queued(batch[-1].seq)

        if truncated:
            next_after = batch[-1].seq if batch else cursor
            # 剩余条数按**库里最后一条序号**算，不按这一批的长度算——一批只
            # 取到 limit+1 条，按批次算会把「还差多少」说少。
            remaining = max(0, self._store.last_seq() - next_after)
            # 截断的剩余部分**不由推送补**（否则与 resync 提示自相矛盾），
            # 统一走 /events?after= 翻页。事件仍在表里，不会丢。
            subscriber.mark_queued(max(next_after, self._store.last_seq()))
            subscriber.enqueue(
                BusFrame(
                    type=FRAME_RESYNC,
                    seq=next_after,
                    payload={
                        "next_after": next_after,
                        "remaining": remaining,
                        "limit": self._resend_limit,
                        "reason": "补发区间有上界，避免一次补发淹没连接",
                        "action": f"请继续调用 /events?after={next_after} 逐页补齐",
                    },
                )
            )
        return subscriber

    def unsubscribe(self, subscriber: Subscriber) -> None:
        with self._lock:
            self._subscribers.pop(subscriber.subscriber_id, None)
        subscriber.close()

    def subscriber_count(self) -> int:
        with self._lock:
            return len(self._subscribers)

    # -- 投递 -------------------------------------------------------------

    def pump(self) -> int:
        """把事件表里新增的事件按序号顺序投给所有订阅者。

        返回本次投递的条数。**每个订阅者按自己的游标去重**：补发已经给过
        的事件不再重复给。
        """
        with self._lock:
            if not self._subscribers:
                return 0
            after = self._read_cursor

        events = self._store.events_after(after, limit=PUMP_BATCH)
        published = 0
        for event in events:
            with self._lock:
                if event.seq <= self._read_cursor:
                    continue
                self._read_cursor = event.seq
                targets = [
                    sub
                    for sub in self._subscribers.values()
                    if event.seq > sub.queued_seq
                ]
            frame = BusFrame(type=FRAME_EVENT, seq=event.seq, event=event)
            for subscriber in targets:
                if subscriber.enqueue(frame):
                    subscriber.mark_queued(event.seq)
                else:
                    self._count_drop()
            published += 1
            self._published_total += 1
        return published

    def _count_drop(self) -> None:
        with self._lock:
            self._dropped_total += 1

    # -- 观测 -------------------------------------------------------------

    def stats(self) -> dict[str, Any]:
        """运行期统计（供指标渲染用）。

        ``dropped_total`` 是**累计**的投递丢弃数——背压压掉了几条，运维
        一眼看得见。标签不进指标（袋号是高位基数），只在这里以计数形式
        暴露。
        """
        with self._lock:
            return {
                "subscribers": len(self._subscribers),
                "dropped_total": self._dropped_total,
                "published_total": self._published_total,
                "read_cursor": self._read_cursor,
                "buffer_size": self._buffer_size,
                "resend_limit": self._resend_limit,
            }


def render_sse_frame(frame: BusFrame) -> str:
    """把一帧渲染成 SSE 文本。

    业务事件带 ``id: <seq>``——浏览器重连时自动把它当 ``Last-Event-ID``
    带回来，断线续传靠的就是这个序号。积压与补发提示**不带 id**：它们的
    序号不是业务事件序号，带上去会让浏览器的续传游标走偏。
    """
    if frame.type == FRAME_EVENT and frame.event is not None:
        payload = json.dumps(frame.event.to_dict(), ensure_ascii=False)
        return (
            f"id: {frame.seq}\n"
            f"event: {frame.event.kind}\n"
            f"group: {frame.event.group}\n"
            f"data: {payload}\n\n"
        )
    if frame.type == FRAME_BACKLOG:
        payload = json.dumps(frame.payload, ensure_ascii=False)
        return f"event: stream.backlog\ndata: {payload}\n\n"
    if frame.type == FRAME_RESYNC:
        payload = json.dumps(frame.payload, ensure_ascii=False)
        return f"event: stream.resync\ndata: {payload}\n\n"
    return ": keep-alive\n\n"
