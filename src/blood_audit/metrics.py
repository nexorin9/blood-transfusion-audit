"""四类运行指标：队列深度 / 环节超时率 / 通道失败率 / 回写积压。

指标的口径**固定**：同一个指标名，任何时候读出来的都是同一个意思。审核岗
看板上的数字、院里监控采集端抓的数字、事后对账复算的数字，三者必须对得上——
因此每个指标的口径都写在下面，不散落在各处。

============================  =========================================
**队列深度**                  还有多少袋血在链上没走完，按当前环节与责任科室分组
**环节超时率**                哪些环节在拖后腿：超时次数（累计）与当前超时占比
**通道失败率**                责任通道与出站通道的失败比例
**回写积压**                  写回 EMR 失败、还欠着的袋次
============================  =========================================

**标签基数受控**：标签只有 ``stage``（环节）与 ``dept``（责任科室）两个。
袋号是高基数——放进标签会把采集端打爆，因此**结构上就不给袋号留位置**：
构造指标时标签名写死，传别的标签名引擎直接报错，代码层再加一道
:func:`check_label_cardinality` 兜底。

渲染口径对应源产品 ``rust/src/metrics/src/lib.rs::Metrics::render``：**计数器在
渲染时自动补 ``_total`` 后缀**（注册时用基本名，不带后缀）——源代码里明确写了
这条约定（``prometheus-client`` 会自动加），本项目照抄：注册计数器用基本名，
``/metrics`` 上看到的是带 ``_total`` 的名字。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Callable, Mapping

import prometheus_client
from prometheus_client import CollectorRegistry, Counter, Gauge, generate_latest

from .stream.events import (
    KIND_MISSED_RING,
    KIND_SENTINEL,
    KIND_WRITEBACK,
)

__all__ = [
    "CHANNEL_FAILURE_RATE",
    "FAMILY_CHANNEL_FAILURE",
    "FAMILY_CHANNEL_FAILURE_RATE",
    "FAMILY_QUEUE_DEPTH",
    "FAMILY_STAGE_TIMEOUT",
    "FAMILY_STAGE_TIMEOUT_RATE",
    "FAMILY_STREAM_DROPPED",
    "FAMILY_STREAM_SUBSCRIBERS",
    "FAMILY_WRITEBACK_BACKLOG",
    "FAMILY_WRITEBACK_PENDING_DEPTH",
    "FAMILY_WRITEBACK_PENDING_OLDEST_WAIT",
    "FORBIDDEN_LABEL_KEYS",
    "LABEL_NAMES",
    "METRIC_FAMILIES",
    "STREAM_LABEL_NAMES",
    "GroupStats",
    "MetricsCollector",
    "MetricsLabelError",
    "check_label_cardinality",
    "check_stream_label_cardinality",
]

# 计数器在渲染时自动补 ``_total`` 后缀，因此**注册名不带后缀**（与源产品的
# prometheus-client 约定一致）。
prometheus_client.disable_created_metrics()

#: 指标标签名。**只有这两个**——环节与责任科室。
LABEL_NAMES: tuple[str, ...] = ("stage", "dept")

#: 明确禁止进标签的高基数字段。袋号、住院号、申请单号、工号一律不行：
#: 采集端按标签建时间序列，这些字段一进去就把采集端打爆。
FORBIDDEN_LABEL_KEYS: frozenset[str] = frozenset(
    {
        "bag_no",
        "bag",
        "unit_number",
        "patient_ref",
        "admission_no",
        "request_no",
        "staff_id",
        "subject",
        "idempotency_key",
    }
)

FAMILY_QUEUE_DEPTH = "blood_audit_queue_depth"
FAMILY_STAGE_TIMEOUT = "blood_audit_stage_timeout"
FAMILY_STAGE_TIMEOUT_RATE = "blood_audit_stage_timeout_rate"
FAMILY_CHANNEL_FAILURE = "blood_audit_channel_failure"
FAMILY_CHANNEL_FAILURE_RATE = "blood_audit_channel_failure_rate"
FAMILY_WRITEBACK_BACKLOG = "blood_audit_writeback_backlog"
#: 写回待办队列的**深度**：还有多少笔写回欠着、等自动重试。
FAMILY_WRITEBACK_PENDING_DEPTH = "blood_audit_writeback_pending_depth"
#: 写回待办队列里**最老待处理项的等待时长**（秒）。
FAMILY_WRITEBACK_PENDING_OLDEST_WAIT = "blood_audit_writeback_pending_oldest_wait_seconds"
#: 实时通道的投递丢弃计数。**这是运行期事实，不是事件链里能重算出来的东西**
#: ——被背压挤掉的是「投递」，事件本身还在表里，所以它不进上面那张四类表。
FAMILY_STREAM_DROPPED = "blood_audit_stream_events_dropped"
#: 当前连着的实时通道数。
FAMILY_STREAM_SUBSCRIBERS = "blood_audit_stream_subscribers"

#: 实时通道指标的标签名。只有一个：``channel``（取值固定为 ``sse``）。
#: 袋号这类高基数字段仍然进不来——见 :func:`check_stream_label_cardinality`。
STREAM_LABEL_NAMES: tuple[str, ...] = ("channel",)

#: 四类指标 → 该类下的指标族。测试按这张表逐类断言「至少一条样本」。
METRIC_FAMILIES: dict[str, tuple[str, ...]] = {
    "队列深度": (FAMILY_QUEUE_DEPTH,),
    "环节超时率": (FAMILY_STAGE_TIMEOUT, FAMILY_STAGE_TIMEOUT_RATE),
    "通道失败率": (FAMILY_CHANNEL_FAILURE, FAMILY_CHANNEL_FAILURE_RATE),
    "回写积压": (
        FAMILY_WRITEBACK_BACKLOG,
        FAMILY_WRITEBACK_PENDING_DEPTH,
        FAMILY_WRITEBACK_PENDING_OLDEST_WAIT,
    ),
}

HELP_QUEUE_DEPTH = "在途袋次数（按当前环节与责任科室分组）"
HELP_STAGE_TIMEOUT = "累计判漏环次数（按环节与责任科室分组）"
HELP_STAGE_TIMEOUT_RATE = "当前超时袋次占该组在途袋次的比例（0–1）"
HELP_CHANNEL_FAILURE = "累计通道失败次数（哨兵触发 + 写回失败）"
HELP_CHANNEL_FAILURE_RATE = "通道失败次数占通道调用总次数的比例（0–1）"
HELP_WRITEBACK_BACKLOG = "写回未成功、仍欠着的袋次数"
HELP_WRITEBACK_PENDING_DEPTH = "写回待办队列里等自动重试的条数"
HELP_WRITEBACK_PENDING_OLDEST_WAIT = "写回待办队列里最老待处理项的等待时长（秒）"
HELP_STREAM_DROPPED = "实时通道因客户端读得慢而没送出的事件条数（累计）"
HELP_STREAM_SUBSCRIBERS = "当前连着的实时通道连接数"

#: 环节与科室都取不到时的占位标签值。**留空比编一个值诚实**——采集端看得到
#: 「这一组还没归属到人」，而不是一个看起来像真科室的假名字。
UNKNOWN_STAGE = "未归属环节"
UNKNOWN_DEPT = "未归属科室"


#: 指标层的固定错误码（码 → 含义 + 处置建议）。全系统总表
#: （:mod:`blood_audit.audit.error_registry`）把各表汇总成一张。
METRICS_ERROR_CODES: dict[str, dict[str, str]] = {
    "E_METRICS_LABEL_FORBIDDEN": {
        "含义": "指标标签里塞了高基数字段（如袋号），会打爆采集端",
        "处置": "只保留环节与责任科室两个标签；要按袋号查，去受理台总览表查",
    },
}


class MetricsLabelError(ValueError):
    """标签越界：想把袋号这类高基数字段塞进指标标签。"""

    code = "E_METRICS_LABEL_FORBIDDEN"


def check_label_cardinality(labels: Mapping[str, str]) -> dict[str, str]:
    """检查标签键：只允许 ``stage`` 与 ``dept`` 两个。

    越界直接抛 :class:`MetricsLabelError`——不是默默丢掉那个键（默默丢掉会
    让两个不同的分组在采集端合成一条，看板上分不出来）。
    """
    extra = sorted(set(labels) - set(LABEL_NAMES))
    if extra:
        raise MetricsLabelError(
            f"指标标签只允许 {list(LABEL_NAMES)}，多出 {extra}；"
            "袋号、住院号这类高基数字段不能进标签"
        )
    forbidden = sorted(set(labels) & FORBIDDEN_LABEL_KEYS)
    if forbidden:
        raise MetricsLabelError(
            f"指标标签里出现了禁止的高基数字段 {forbidden}"
        )
    return {str(key): str(value) for key, value in labels.items()}


def check_stream_label_cardinality(labels: Mapping[str, str]) -> dict[str, str]:
    """实时通道指标的标签检查：只允许 ``channel``。

    这套指标与上面四类业务指标**不是一回事**：它量的是投递通道本身
    （连着几个客户端、背压压掉了几条），跟环节与科室无关，因此用自己的一
    个标签位。但「袋号不许进标签」的红线照样管着——高基数字段进标签会把
    采集端打爆。
    """
    extra = sorted(set(labels) - set(STREAM_LABEL_NAMES))
    if extra:
        raise MetricsLabelError(
            f"实时通道指标标签只允许 {list(STREAM_LABEL_NAMES)}，多出 {extra}"
        )
    forbidden = sorted(set(labels) & FORBIDDEN_LABEL_KEYS)
    if forbidden:
        raise MetricsLabelError(
            f"实时通道指标标签里出现了禁止的高基数字段 {forbidden}"
        )
    return {str(key): str(value) for key, value in labels.items()}


@dataclass
class GroupStats:
    """一个 ``(环节, 责任科室)`` 分组的指标账。"""

    stage: str
    dept: str
    in_flight: int = 0
    overdue: int = 0
    timeout_events: int = 0
    channel_failures: int = 0
    channel_successes: int = 0
    writeback_backlog: int = 0
    #: 写回待办队列：等自动重试的条数。
    pending_depth: int = 0
    #: 该组里最老待处理项的等待时长（秒）。
    pending_oldest_wait: int = 0

    @property
    def timeout_rate(self) -> float:
        """当前超时占比。该组没有在途袋次时为 0（不是 NaN）。"""
        if self.in_flight <= 0:
            return 0.0
        return self.overdue / self.in_flight

    @property
    def channel_failure_rate(self) -> float:
        """通道失败占比 = 失败次数 ÷ (失败 + 成功) 次数。"""
        total = self.channel_failures + self.channel_successes
        if total <= 0:
            return 0.0
        return self.channel_failures / total

    def to_dict(self) -> dict[str, Any]:
        return {
            "stage": self.stage,
            "dept": self.dept,
            "in_flight": self.in_flight,
            "overdue": self.overdue,
            "timeout_events": self.timeout_events,
            "timeout_rate": self.timeout_rate,
            "channel_failures": self.channel_failures,
            "channel_successes": self.channel_successes,
            "channel_failure_rate": self.channel_failure_rate,
            "writeback_backlog": self.writeback_backlog,
            "pending_depth": self.pending_depth,
            "pending_oldest_wait": self.pending_oldest_wait,
        }


class MetricsCollector:
    """从袋链状态与事件流**重算**四类指标。

    为什么不增量计数：事件链是**只增不改**的凭据，指标从它重算，进程重启后
    数字不会归零，也不会因为漏了一次 ``inc()`` 而永远错下去。代价是每次采集
    扫一遍事件——院内在途量级（几十到几千袋）完全扛得住。
    """

    def __init__(
        self,
        store: Any,
        *,
        clock: Callable[[], datetime] | None = None,
        stream_stats: Callable[[], Mapping[str, Any]] | None = None,
        pending_stats: Callable[[], Mapping[str, Any]] | None = None,
    ) -> None:
        self._store = store
        self._clock = clock or (lambda: datetime.now())
        #: 实时通道的运行期统计口（事件总线提供）。没有就不渲染那一族。
        self._stream_stats = stream_stats
        #: 写回待办队列的统计口（队列提供）。没有就不渲染积压那一族。
        self._pending_stats = pending_stats

    # -- 采集 -------------------------------------------------------------

    def collect(self) -> dict[tuple[str, str], GroupStats]:
        """按 ``(环节, 责任科室)`` 分组重算四类指标。"""
        now = self._clock()
        chains = self._store.load_chains(include_terminal=True)
        in_flight = [item for item in chains if not item.is_terminal]
        by_bag = {item.bag_no: (item.stage, item.responsible_dept) for item in chains}

        groups: dict[tuple[str, str], GroupStats] = {}

        def group_of(stage: str, dept: str) -> GroupStats:
            key = (str(stage or UNKNOWN_STAGE), str(dept or UNKNOWN_DEPT))
            if key not in groups:
                groups[key] = GroupStats(stage=key[0], dept=key[1])
            return groups[key]

        for item in in_flight:
            stats = group_of(item.stage, item.responsible_dept)
            stats.in_flight += 1
            if item.due_at is not None and item.due_at < now:
                stats.overdue += 1

        events = self._store.events_after(0, limit=100000)
        last_writeback: dict[str, bool] = {}
        for event in events:
            detail = event.detail or {}
            if event.kind == KIND_MISSED_RING:
                stats = group_of(
                    str(detail.get("stage") or event.subject_dept),
                    str(detail.get("dept") or event.subject_dept),
                )
                stats.timeout_events += 1
            elif event.kind == KIND_SENTINEL:
                stats = group_of(
                    str(detail.get("stage") or ""),
                    str(detail.get("dept") or event.subject_dept),
                )
                stats.channel_failures += 1
            elif event.kind == KIND_WRITEBACK:
                ok = bool(detail.get("ok"))
                stage, dept = by_bag.get(event.bag_no, ("", ""))
                stats = group_of(stage, dept)
                if ok:
                    stats.channel_successes += 1
                else:
                    stats.channel_failures += 1
                # 同一袋次的写回结果按发生顺序覆盖——最后一条说了算
                last_writeback[event.bag_no] = ok

        for bag_no, ok in last_writeback.items():
            if ok:
                continue
            stage, dept = by_bag.get(bag_no, ("", ""))
            group_of(stage, dept).writeback_backlog += 1

        # 写回待办队列：欠着的写回按「哪一环、哪个科室」分组。队列项自带
        # 环节与科室（入队那一刻记下的），不靠链状态反查——链可能已经往前
        # 走，欠账却还挂着。
        for raw in self._pending_items():
            status = str(raw.get("status") or "")
            if status not in ("pending", "manual", "failed"):
                continue
            stage = str(raw.get("stage") or "") or UNKNOWN_STAGE
            dept = str(raw.get("dept") or "") or UNKNOWN_DEPT
            stats = group_of(stage, dept)
            if status == "pending":
                stats.pending_depth += 1
            stats.pending_oldest_wait = max(
                stats.pending_oldest_wait, int(raw.get("wait_seconds") or 0)
            )

        return groups

    def _pending_items(self) -> list[Mapping[str, Any]]:
        """写回待办队列的条目（没有队列口就是空的）。"""
        if self._pending_stats is None:
            return []
        raw = self._pending_stats() or {}
        items = raw.get("items") or []
        return [item for item in items if isinstance(item, Mapping)]

    # -- 渲染 -------------------------------------------------------------

    def render(self) -> str:
        """渲染成 Prometheus 文本格式。

        每次采集**新建一个注册表**——分组集合会随现场变化，旧分组不该留在
        采集端的历史里。
        """
        registry = CollectorRegistry()
        depth = Gauge(
            FAMILY_QUEUE_DEPTH, HELP_QUEUE_DEPTH, LABEL_NAMES, registry=registry
        )
        timeout = Counter(
            FAMILY_STAGE_TIMEOUT, HELP_STAGE_TIMEOUT, LABEL_NAMES, registry=registry
        )
        timeout_rate = Gauge(
            FAMILY_STAGE_TIMEOUT_RATE,
            HELP_STAGE_TIMEOUT_RATE,
            LABEL_NAMES,
            registry=registry,
        )
        failure = Counter(
            FAMILY_CHANNEL_FAILURE,
            HELP_CHANNEL_FAILURE,
            LABEL_NAMES,
            registry=registry,
        )
        failure_rate = Gauge(
            FAMILY_CHANNEL_FAILURE_RATE,
            HELP_CHANNEL_FAILURE_RATE,
            LABEL_NAMES,
            registry=registry,
        )
        backlog = Gauge(
            FAMILY_WRITEBACK_BACKLOG,
            HELP_WRITEBACK_BACKLOG,
            LABEL_NAMES,
            registry=registry,
        )
        pending_depth = Gauge(
            FAMILY_WRITEBACK_PENDING_DEPTH,
            HELP_WRITEBACK_PENDING_DEPTH,
            LABEL_NAMES,
            registry=registry,
        )
        pending_wait = Gauge(
            FAMILY_WRITEBACK_PENDING_OLDEST_WAIT,
            HELP_WRITEBACK_PENDING_OLDEST_WAIT,
            LABEL_NAMES,
            registry=registry,
        )

        for (stage, dept), stats in sorted(self.collect().items()):
            labels = check_label_cardinality({"stage": stage, "dept": dept})
            depth.labels(**labels).set(stats.in_flight)
            timeout.labels(**labels).inc(stats.timeout_events)
            timeout_rate.labels(**labels).set(stats.timeout_rate)
            failure.labels(**labels).inc(stats.channel_failures)
            failure_rate.labels(**labels).set(stats.channel_failure_rate)
            backlog.labels(**labels).set(stats.writeback_backlog)
            pending_depth.labels(**labels).set(stats.pending_depth)
            pending_wait.labels(**labels).set(stats.pending_oldest_wait)

        # 实时通道：投递丢弃数与在线连接数。**运行期事实**，不从事件链重算。
        if self._stream_stats is not None:
            dropped = Counter(
                FAMILY_STREAM_DROPPED, HELP_STREAM_DROPPED, STREAM_LABEL_NAMES, registry=registry
            )
            subscribers = Gauge(
                FAMILY_STREAM_SUBSCRIBERS,
                HELP_STREAM_SUBSCRIBERS,
                STREAM_LABEL_NAMES,
                registry=registry,
            )
            raw = self._stream_stats() or {}
            labels = check_stream_label_cardinality({"channel": "sse"})
            dropped.labels(**labels).inc(int(raw.get("dropped_total") or 0))
            subscribers.labels(**labels).set(int(raw.get("subscribers") or 0))

        return generate_latest(registry).decode("utf-8")
