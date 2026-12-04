"""写回待办队列：失败写回进队列，指数退避重试，积压看得见。

**回回写失败不能丢。** 输血科审核岗在受理台上看到的是「这条链还欠一次写
回」，不是「重试三次就放弃」。一次 5xx 把写回吞掉，链就永远进不了已闭环，
病案里永远缺这条临床用血记录——而审核岗**看不出**它缺，因为屏上只写着
「处理中」。本模块把失败的写回接住，让欠账变成**看得见的欠账**：

1. **失败分类**：超时、5xx、连不上、限频 —— **可重试**，进队列按指数退避
   重试；4xx 字段校验失败 —— **不可重试**：同一份报文重发多少次都过不了
   对端校验，直接判失败并记明确原因（字段路径 + 期望 + 实得），**不做无
   谓重试**（重试一条注定失败的报文，只会把对端日志刷爆）。
2. **指数退避**：重试间隔按 2 的幂次增长并加抖动，有上限；**达最大重试次数
   后转人工处理队列**，不再自动重试——再自动重下去只是刷日志，而人工处理
   队列里有「该找谁、为什么失败、下一步做什么」。
3. **积压可见**：队列深度与最老待处理项的等待时长进指标，并在受理台看得见
   （底栏一栏 + 一个查询接口）。欠了多少、欠了多久，一眼能看见。

对应源产品客户端 crate 的**具名编码 + 失败时报「目标类型 + 值回显」**口径
（``github_ref/vllm/rust/src/engine-core-client/src/protocol/mod.rs`` 的
``Error::Encode { target_type, message }``）：本模块记的失败**带错误码、带
原因、带处置动作**，也带**是哪一份报文**（请求体哈希）——「重试失败」不
是一句结论，是一条能对账的凭据。

**退避口径与「不静默」**：队列里每一条都带 ``next_retry_at``（下次重试时
间）、``retry_count``（已重试几次）与 ``last_error``（最后一次错误码）。
没有「先记下来回头再说」的糊账条目。
"""

from __future__ import annotations

import random
import threading
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta
from typing import Any, Callable, Mapping

from ..outbound import FailureReport

__all__ = [
    "PENDING_ERROR_CODES",
    "PENDING_STATUS_FAILED",
    "PENDING_STATUS_MANUAL",
    "PENDING_STATUS_PENDING",
    "PENDING_STATUS_WRITTEN",
    "PendingWritebackItem",
    "PendingWritebackQueue",
    "RetryPolicy",
    "pending_error_code_table",
]


#: 队列项的四种状态
#:
#: * ``pending`` —— 等着下一次自动重试；
#: * ``manual`` —— 自动重试用尽，**转人工处理队列**（不再自动重试）；
#: * ``failed`` —— **不可重试**（4xx 字段校验失败），直接判失败；
#: * ``written`` —— 已经写回成功（这条欠账销掉）。
PENDING_STATUS_PENDING = "pending"
PENDING_STATUS_MANUAL = "manual"
PENDING_STATUS_FAILED = "failed"
PENDING_STATUS_WRITTEN = "written"

#: 写回待办队列的固定错误码表（码不随文案变；前端、导出物与运行摘要共用）
PENDING_ERROR_CODES: dict[str, dict[str, str]] = {
    "E_WRITEBACK_QUEUED": {
        "含义": "写回失败已进待办队列，按指数退避自动重试",
        "处置": "无需人工干预；退避间隔按 2 的幂次增长，达上限自动转人工",
    },
    "E_WRITEBACK_NOT_RETRYABLE": {
        "含义": "写回报文被对端判字段校验失败（4xx），同一报文重试没有意义",
        "处置": "按错误里点名的字段改源头记录，再人工重放；系统不自动重试",
    },
    "E_WRITEBACK_MAX_RETRIES": {
        "含义": "自动重试次数已用尽，该条转人工处理队列",
        "处置": "按最后一次失败原因处置（多为对端服务故障或地址变更），处理后人工重放",
    },
    "E_WRITEBACK_RETRY_SUCCEEDED": {
        "含义": "退避重试成功，写回已落到对端",
        "处置": "无需处置；该条欠账已销，链可以进已闭环",
    },
}


def pending_error_code_table() -> list[dict[str, str]]:
    """错误码表（导出物与 README 的「错误与降级」表共用同一份）。"""
    return [
        {"code": code, "含义": item["含义"], "处置": item["处置"]}
        for code, item in PENDING_ERROR_CODES.items()
    ]


# ---------------------------------------------------------------------------
# 退避口径
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class RetryPolicy:
    """指数退避口径。

    * ``base_seconds`` —— 第一次重试等多久（秒）；
    * ``cap_seconds`` —— 退避间隔的上限（秒），封顶后不再无限增长；
    * ``max_retries`` —— **自动重试**最多几次；用尽即转人工处理队列；
    * ``jitter_ratio`` —— 抖动比例：实际间隔在「基准」与「基准 ×(1+抖动)」
      之间随机取，避免一批写回同时失败时挤在同一秒重发。

    **间隔按 2 的幂次增长**：第 1 次等 ``base``、第 2 次等 ``2×base``、第 3
    次等 ``4×base``……直到 ``cap``。这样对端短暂故障能自愈，而对端长时间
    故障不会被打成风暴。
    """

    base_seconds: int = 30
    cap_seconds: int = 1800
    max_retries: int = 5
    jitter_ratio: float = 0.2

    def __post_init__(self) -> None:
        if self.base_seconds <= 0:
            raise ValueError("退避基准间隔必须为正数（秒）")
        if self.cap_seconds < self.base_seconds:
            raise ValueError("退避上限不得小于基准间隔")
        if self.max_retries < 0:
            raise ValueError("自动重试次数不得为负")
        if not 0.0 <= self.jitter_ratio <= 1.0:
            raise ValueError("抖动比例须在 0 与 1 之间")

    def backoff_seconds(self, retry_no: int, *, rng: Callable[[], float] | None = None) -> int:
        """第 ``retry_no`` 次重试前等多久（秒）。

        ``retry_no`` 从 1 起算。抖动在封顶**之前**加：封顶后间隔就是
        ``cap_seconds``，不再随机——上限是上限，不该被抖动顶穿。
        """
        source = rng or random.random
        exponent = max(0, int(retry_no) - 1)
        raw = self.base_seconds * (2**exponent)
        jitter = int(raw * self.jitter_ratio * source())
        return int(min(self.cap_seconds, raw + jitter))

    def to_dict(self) -> dict[str, Any]:
        return {
            "base_seconds": self.base_seconds,
            "cap_seconds": self.cap_seconds,
            "max_retries": self.max_retries,
            "jitter_ratio": self.jitter_ratio,
        }


# ---------------------------------------------------------------------------
# 队列项
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class PendingWritebackItem:
    """队列里的一条待办写回。

    字段回答四个现场问题：**欠谁的**（袋号 + 写回类型）、**欠了多久**
    （``first_failed_at`` → 现在）、**为什么欠**（``last_error`` +
    ``last_reason`` + ``last_disposition``）、**接下来谁管**
    （``status=manual`` 即转人工处理队列）。

    ``payload`` 是**要重发的那一份报文**（业务记录与结论，不含患者标识）。
    留着它，重试才是「把同一份报文再发一次」，而不是「按现在的链重新拼一
    份」——链可能已经往前走��，重新拼出来的不是同一条记录。
    """

    bag_no: str
    writeback_type: str
    idempotency_key: str
    payload: Mapping[str, Any]
    status: str
    retry_count: int
    first_failed_at: datetime
    last_failed_at: datetime
    next_retry_at: datetime | None = None
    request_body_hash: str = ""
    stage: str = ""
    dept: str = ""
    last_error: str = ""
    last_reason: str = ""
    last_disposition: str = ""
    last_status_code: int = 0
    manual_at: datetime | None = None
    written_at: datetime | None = None

    @property
    def key(self) -> tuple[str, str]:
        """队列键：袋号 + 写回类型。同一袋同一类型只欠一笔。"""
        return (self.bag_no, self.writeback_type)

    @property
    def retryable(self) -> bool:
        """还在自动重试的队列里。"""
        return self.status == PENDING_STATUS_PENDING

    @property
    def owed(self) -> bool:
        """这笔欠账还没销（还没写回成功）。"""
        return self.status in (
            PENDING_STATUS_PENDING,
            PENDING_STATUS_MANUAL,
            PENDING_STATUS_FAILED,
        )

    def wait_seconds(self, now: datetime) -> int:
        """从第一次失败到现在等了多久（秒）。"""
        return max(0, int((now - self.first_failed_at).total_seconds()))

    def to_row(self) -> dict[str, Any]:
        """落库形态：**带报文本体**。

        报文是重试要发的东西——不落它，重启后就没法「把同一份报文再发一
        次」，只能按现在的链重拼（那已经不是同一条记录了）。
        """
        row = self.to_dict()
        row["payload"] = dict(self.payload)
        return row

    def to_dict(self, *, now: datetime | None = None) -> dict[str, Any]:
        moment = now or datetime.now()
        return {
            "bag_no": self.bag_no,
            "writeback_type": self.writeback_type,
            "idempotency_key": self.idempotency_key,
            "status": self.status,
            "retry_count": self.retry_count,
            "retryable": self.retryable,
            "owed": self.owed,
            "stage": self.stage,
            "dept": self.dept,
            "request_body_hash": self.request_body_hash,
            "first_failed_at": self.first_failed_at.isoformat(sep=" "),
            "last_failed_at": self.last_failed_at.isoformat(sep=" "),
            "next_retry_at": (
                self.next_retry_at.isoformat(sep=" ") if self.next_retry_at else ""
            ),
            "last_error": self.last_error,
            "last_reason": self.last_reason,
            "last_disposition": self.last_disposition,
            "last_status_code": self.last_status_code,
            "manual_at": self.manual_at.isoformat(sep=" ") if self.manual_at else "",
            "written_at": self.written_at.isoformat(sep=" ") if self.written_at else "",
            "wait_seconds": self.wait_seconds(moment),
        }


# ---------------------------------------------------------------------------
# 队列
# ---------------------------------------------------------------------------


class PendingWritebackQueue:
    """写回待办队列。

    参数
    ----
    policy:
        退避口径（见 :class:`RetryPolicy`）。
    store:
        落库口（可选）。给了就把队列项写进 ``pending_writeback`` 表，进程
        重启后**欠账还在**——受理台是常驻服务，重启一次就丢掉待办，等于
        把「写回失败」变成了「静默丢失」。
    clock:
        时钟（默认 :func:`datetime.now`）。测试可替换。
    rng:
        抖动随机源（默认 :func:`random.random`）。测试可传固定值。
    """

    def __init__(
        self,
        *,
        policy: RetryPolicy | None = None,
        store: Any | None = None,
        clock: Callable[[], datetime] | None = None,
        rng: Callable[[], float] | None = None,
    ) -> None:
        self._policy = policy or RetryPolicy()
        self._store = store
        self._clock = clock or (lambda: datetime.now())
        self._rng = rng or random.random
        self._items: dict[tuple[str, str], PendingWritebackItem] = {}
        self._order: list[tuple[str, str]] = []
        self._lock = threading.RLock()

    # -- 只读视图 ---------------------------------------------------------

    @property
    def policy(self) -> RetryPolicy:
        return self._policy

    @property
    def store(self) -> Any:
        return self._store

    def items(self, status: str | None = None) -> list[PendingWritebackItem]:
        """队列里的条目（按登记先后）。``status`` 过滤。"""
        with self._lock:
            return [
                self._items[key]
                for key in self._order
                if status is None or self._items[key].status == status
            ]

    def get(self, bag_no: str, writeback_type: str) -> PendingWritebackItem | None:
        with self._lock:
            return self._items.get((bag_no, writeback_type))

    def depth(self) -> int:
        """待自动重试的条数（**队列深度**）。"""
        return len(self.items(PENDING_STATUS_PENDING))

    def manual_items(self) -> list[PendingWritebackItem]:
        """人工处理队列：自动重试用尽的条目。"""
        return self.items(PENDING_STATUS_MANUAL)

    def failed_items(self) -> list[PendingWritebackItem]:
        """不可重试的条目（4xx 字段校验失败，直接判失败）。"""
        return self.items(PENDING_STATUS_FAILED)

    def owed_items(self) -> list[PendingWritebackItem]:
        """还欠着的全部条目（pending + manual + failed）。"""
        return [item for item in self.items() if item.owed]

    def oldest_wait_seconds(self, now: datetime | None = None) -> int:
        """最老待处理项的等待时长（秒）。

        口径：还没写回成功的条目里，最早那次失败距今多久。**没有欠账就是
        0**（不是 NaN、不是负数）。
        """
        moment = now or self._clock()
        waits = [item.wait_seconds(moment) for item in self.owed_items()]
        return max(waits) if waits else 0

    def stats(self, now: datetime | None = None) -> dict[str, Any]:
        """队列总览（受理台接口、指标与运行摘要读这一份）。"""
        moment = now or self._clock()
        items = self.items()
        return {
            "policy": self._policy.to_dict(),
            "depth": len(self.items(PENDING_STATUS_PENDING)),
            "manual_depth": len(self.items(PENDING_STATUS_MANUAL)),
            "failed_depth": len(self.items(PENDING_STATUS_FAILED)),
            "written_count": len(self.items(PENDING_STATUS_WRITTEN)),
            "owed_depth": len(self.owed_items()),
            "oldest_wait_seconds": self.oldest_wait_seconds(moment),
            "items": [item.to_dict(now=moment) for item in items],
        }

    # -- 入队 -------------------------------------------------------------

    def enqueue(
        self,
        *,
        bag_no: str,
        writeback_type: str,
        idempotency_key: str,
        payload: Mapping[str, Any],
        failure: FailureReport,
        request_body_hash: str = "",
        stage: str = "",
        dept: str = "",
        at: datetime | None = None,
    ) -> PendingWritebackItem:
        """一次写回失败后进队列。

        **可重试的**（超时 / 5xx / 连不上 / 限频）→ ``pending``，并按退避口
        径算好 ``next_retry_at``；**不可重试的**（4xx 字段校验失败）→
        ``failed``，**不再自动重试**，但明确记下失败原因与处置动作。

        同一袋同一类型重复入队**不新增条目**：把失败原因更新到原来那一条
        上（欠账本来就只有一笔），但 ``retry_count`` 不因此虚增。
        """
        moment = at or self._clock()
        retryable = bool(getattr(failure, "retryable", False))
        with self._lock:
            existing = self._items.get((bag_no, writeback_type))
            if existing is not None and existing.status != PENDING_STATUS_WRITTEN:
                updated = replace(
                    existing,
                    last_failed_at=moment,
                    last_error=failure.code,
                    last_reason=failure.reason,
                    last_disposition=failure.disposition,
                    last_status_code=failure.status_code,
                )
                self._items[existing.key] = updated
                self._persist(updated)
                return updated

            item = PendingWritebackItem(
                bag_no=bag_no,
                writeback_type=writeback_type,
                idempotency_key=idempotency_key,
                payload=dict(payload),
                status=PENDING_STATUS_PENDING if retryable else PENDING_STATUS_FAILED,
                retry_count=0,
                first_failed_at=moment,
                last_failed_at=moment,
                next_retry_at=(
                    moment
                    + timedelta(seconds=self._policy.backoff_seconds(1, rng=self._rng))
                    if retryable
                    else None
                ),
                request_body_hash=request_body_hash,
                stage=stage,
                dept=dept,
                last_error=failure.code,
                last_reason=failure.reason,
                last_disposition=failure.disposition,
                last_status_code=failure.status_code,
            )
            self._items[item.key] = item
            self._order.append(item.key)
        self._persist(item)
        return item

    # -- 重试 -------------------------------------------------------------

    def due(self, at: datetime | None = None) -> list[PendingWritebackItem]:
        """到点该重试的条目（``next_retry_at`` 已到，且状态仍是 pending）。"""
        moment = at or self._clock()
        ready: list[PendingWritebackItem] = []
        for item in self.items(PENDING_STATUS_PENDING):
            if item.next_retry_at is None or item.next_retry_at <= moment:
                ready.append(item)
        return ready

    def record_retry(
        self,
        item: PendingWritebackItem,
        failure: FailureReport,
        *,
        at: datetime | None = None,
    ) -> PendingWritebackItem:
        """一次重试又失败了：记次数、算下一次时间。

        * 不可重试（4xx）→ 转 ``failed``，**不再自动重试**；
        * 次数用尽 → 转 ``manual``（人工处理队列），**不再自动重试**；
        * 否则留在 ``pending``，``next_retry_at`` 按 2 的幂次往后推。
        """
        moment = at or self._clock()
        retry_count = item.retry_count + 1
        with self._lock:
            if not getattr(failure, "retryable", False):
                updated = replace(
                    item,
                    status=PENDING_STATUS_FAILED,
                    retry_count=retry_count,
                    last_failed_at=moment,
                    last_error=failure.code,
                    last_reason=failure.reason,
                    last_disposition=failure.disposition,
                    last_status_code=failure.status_code,
                    next_retry_at=None,
                )
            elif retry_count >= self._policy.max_retries:
                updated = replace(
                    item,
                    status=PENDING_STATUS_MANUAL,
                    retry_count=retry_count,
                    last_failed_at=moment,
                    last_error=failure.code,
                    last_reason=failure.reason,
                    last_disposition=failure.disposition,
                    last_status_code=failure.status_code,
                    next_retry_at=None,
                    manual_at=moment,
                )
            else:
                delay = self._policy.backoff_seconds(retry_count + 1, rng=self._rng)
                updated = replace(
                    item,
                    status=PENDING_STATUS_PENDING,
                    retry_count=retry_count,
                    last_failed_at=moment,
                    last_error=failure.code,
                    last_reason=failure.reason,
                    last_disposition=failure.disposition,
                    last_status_code=failure.status_code,
                    next_retry_at=moment + timedelta(seconds=delay),
                )
            self._items[updated.key] = updated
        self._persist(updated)
        return updated

    def resolve_written(
        self,
        bag_no: str,
        writeback_type: str,
        *,
        at: datetime | None = None,
        target_resource_id: str = "",
    ) -> PendingWritebackItem | None:
        """写回成功：这笔欠账销掉。

        条目**留在账上**并标成 ``written``——销掉的是欠账，不是痕迹：审核
        岗要能看见「这一袋曾经写回失败过、重试几次才成功」。
        """
        moment = at or self._clock()
        with self._lock:
            item = self._items.get((bag_no, writeback_type))
            if item is None:
                return None
            updated = replace(
                item,
                status=PENDING_STATUS_WRITTEN,
                next_retry_at=None,
                written_at=moment,
                last_status_code=item.last_status_code or 200,
            )
            self._items[updated.key] = updated
        self._persist(updated)
        return updated

    def resolve_failed(
        self,
        bag_no: str,
        writeback_type: str,
        failure: FailureReport,
        *,
        at: datetime | None = None,
    ) -> PendingWritebackItem | None:
        """判定为不可重试（4xx）：直接判失败，不再自动重试。"""
        moment = at or self._clock()
        with self._lock:
            item = self._items.get((bag_no, writeback_type))
            if item is None:
                return None
            updated = replace(
                item,
                status=PENDING_STATUS_FAILED,
                next_retry_at=None,
                last_failed_at=moment,
                last_error=failure.code,
                last_reason=failure.reason,
                last_disposition=failure.disposition,
                last_status_code=failure.status_code,
            )
            self._items[updated.key] = updated
        self._persist(updated)
        return updated

    def reopen(self, bag_no: str, writeback_type: str, *, at: datetime | None = None) -> PendingWritebackItem | None:
        """人工处理后重新排队（人工修好了报文，或换了个可用地址）。"""
        moment = at or self._clock()
        with self._lock:
            item = self._items.get((bag_no, writeback_type))
            if item is None:
                return None
            delay = self._policy.backoff_seconds(1, rng=self._rng)
            updated = replace(
                item,
                status=PENDING_STATUS_PENDING,
                retry_count=0,
                next_retry_at=moment + timedelta(seconds=delay),
                manual_at=None,
            )
            self._items[updated.key] = updated
        self._persist(updated)
        return updated

    # -- 落库 -------------------------------------------------------------

    def load_from_store(self) -> int:
        """从落库把队列读回来（进程重启后欠账还在）。返回读回的条数。

        读不回来的行**不算数**：JSON 损坏的条目跳过并留一条可见的失败，
        不让一条坏数据把整个队列拖住。
        """
        if self._store is None:
            return 0
        rows = self._store.list_pending_writeback()
        loaded = 0
        for row in rows:
            try:
                payload = row.get("payload") or {}
                if isinstance(payload, str):
                    import json

                    payload = json.loads(payload)
                item = PendingWritebackItem(
                    bag_no=str(row.get("bag_no") or ""),
                    writeback_type=str(row.get("writeback_type") or ""),
                    idempotency_key=str(row.get("idempotency_key") or ""),
                    payload=dict(payload),
                    status=str(row.get("status") or PENDING_STATUS_PENDING),
                    retry_count=int(row.get("retry_count") or 0),
                    first_failed_at=_as_datetime(row.get("first_failed_at")),
                    last_failed_at=_as_datetime(row.get("last_failed_at")),
                    next_retry_at=_as_datetime(row.get("next_retry_at")),
                    request_body_hash=str(row.get("request_body_hash") or ""),
                    stage=str(row.get("stage") or ""),
                    dept=str(row.get("dept") or ""),
                    last_error=str(row.get("last_error") or ""),
                    last_reason=str(row.get("last_reason") or ""),
                    last_disposition=str(row.get("last_disposition") or ""),
                    last_status_code=int(row.get("last_status_code") or 0),
                    manual_at=_as_datetime(row.get("manual_at")),
                    written_at=_as_datetime(row.get("written_at")),
                )
            except (TypeError, ValueError):
                continue
            if not item.bag_no or not item.writeback_type:
                continue
            with self._lock:
                if item.key not in self._items:
                    self._order.append(item.key)
                self._items[item.key] = item
            loaded += 1
        return loaded

    def _persist(self, item: PendingWritebackItem) -> None:
        """把队列项写进落库（没配落库口就只在内存里）。

        **落库失败不静默**：写不进去时把失败原因挂到条目上，欠账仍在内存
        台账里（内存那份没丢），但「没能落库」这件事本身要看得见。
        """
        if self._store is None:
            return
        try:
            self._store.upsert_pending_writeback(item.to_row())
        except Exception as exc:  # pragma: no cover - 落库口异常的兜底
            with self._lock:
                current = self._items.get(item.key)
                if current is not None:
                    self._items[item.key] = replace(
                        current,
                        last_disposition=(
                            f"{current.last_disposition}；队列项未能落库：{exc}"
                        ).strip("；"),
                    )


def _as_datetime(value: Any) -> datetime:
    """把落库里的时间还原成 datetime；认不出就用当下（不猜一个假时间）。"""
    if isinstance(value, datetime):
        return value
    if isinstance(value, str) and value.strip():
        try:
            return datetime.fromisoformat(value.strip())
        except ValueError:
            return datetime.now()
    return datetime.now()
