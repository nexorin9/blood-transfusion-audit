"""M6/M7 接线层：把哨兵、回写与闭环口径接到主链上。

前面几条任务把零件都做出来了——责任通道注册表与派发（谁接棒）、环节状态机
（链能不能这么走）、出站通用层（发出去成没成）。但零件摆在地上不会自己干活。
本模块是**接线的那一层**：链每推进一步，这里决定要不要点哨兵、要不要写回
EMR、写回没成能不能闭环。

三个接线点：

============================  ==========================================
**接线点一 · 哨兵**            链停在当前环节没人认领（待认领），且该环节的
                              责任通道**不可达**（接口挂了、机器断网）→ 置
                              哨兵。床旁回传通道**连续失败达阈值**同样触发。
                              *人不在岗*（下班）不是哨兵——那是排班问题，
                              处置路径完全不同。
**接线点二 · 写回**            链进入**输后管理**时触发一次写回；链上有
                              **不良反应**时写不良反应记录**取代**输后管理
                              记录（两条不并列）。
**接线点三 · 闭环口径**        「**已回写 EMR** 才算闭环」。回写没成功，链
                              停在输后管理并标「待回写」，**不进已闭环**。
============================  ==========================================

**不重复触发**：同一袋次同一环节只触发**一次**哨兵、**一次**写回。哨兵与写回
都记账（:class:`SentinelLedger` / :class:`WritebackLedger`），重复触发会被
挡在记账口上——不重复发请求，也不重复写事件。

对应源产品客户端 crate 导出面上的两项职责：``pub use transport::{
ENGINE_CORE_DEAD_SENTINEL, …}``（失联哨兵）与 ``pub use client::{AbortCause,
EngineCoreClient, …}``（在途可取消）——**在途任务能不能被中止**与**节点失联
要不要告警**放在同一条客户端主路径上；本轮按同一职责划分自实现（源
``client.rs`` / ``transport.rs`` 本轮未摘录，只作语义参照）。
"""

from __future__ import annotations

import hashlib
import json
import threading
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Mapping, Sequence

from .chain.adjudication import (
    SIDE_BEDSIDE,
    SIDE_BLOOD_BANK,
    AdjudicationDecision,
    AdjudicationLedger,
    AdjudicationOutcome,
    ArbitrationRequest,
    apply_choice,
    arbitrate_chain,
    make_request,
    record_decision,
)
from .chain.deadline import MissedVerdict, judge_missed
from .chain.machine import ChainMachine, StageSpec
from .models import BagChain, EventRecord, StageState
from .outbound import (
    CHANNEL_EMR,
    OUTBOUND_ERROR_CODES,
    Deliverer,
    DeliveryOutcome,
    FailureKind,
    OutboundRequest,
)
from .routing.dispatch import (
    STATUS_STAYED,
    DispatchOutcome,
    Dispatcher,
)
from .routing.fallback import FallbackOutcome, FallbackRouter
from .routing.lease import LeaseError, LeaseOutcome
from .routing.registry import ResponsibilityRegistry
from .sentinel.escalation import EscalationChain, EscalationError, EscalationOutcome
from .sentinel.notify import (
    NOTIFY_STATUS_DIVERTED,
    NOTIFY_STATUS_FAILED,
    NOTIFY_STATUS_MERGED,
    NOTIFY_STATUS_SENT,
    AlertNotice,
    NotifyOutcome,
    Notifier,
)
from .sentinel.probe import (
    BEDSIDE_RETURN_CHANNEL,
    PROBE_KIND_BEDSIDE,
    PROBE_KIND_RESPONSIBILITY,
    LivenessProbe,
    ProbeVerdict,
)
from .stream.events import (
    KIND_WRITEBACK,
    KIND_WRITEBACK_RETRIED,
    arbitration_applied_event,
    arbitration_requested_event,
    arbitration_resolved_event,
    claim_lease_expired_event,
    escalation_event,
    fallback_attempt_event,
    fallback_dispatched_event,
    fallback_escalated_event,
    missed_ring_event,
    notify_diverted_event,
    notify_failed_event,
    notify_merged_event,
    notify_sent_event,
    sentinel_recovered_event,
    sentinel_switched_event,
    sentinel_triggered_event,
    writeback_event,
    writeback_pending_event,
    writeback_retried_event,
)
from .writeback.emr import (
    EMR_WRITEBACK_PATH,
    WRITEBACK_TYPE_ADVERSE,
    WRITEBACK_TYPE_CODES,
    WRITEBACK_TYPE_POST,
    EmrWritebackClient,
    idempotency_key_for,
    stage_payload,
)
from .writeback.queue import (
    PENDING_STATUS_FAILED,
    PENDING_STATUS_MANUAL,
    PENDING_STATUS_PENDING,
    PENDING_STATUS_WRITTEN,
    PendingWritebackItem,
    PendingWritebackQueue,
)

__all__ = [
    "EMR_WRITEBACK_PATH",
    "WRITEBACK_TYPE_ADVERSE",
    "WRITEBACK_TYPE_CODES",
    "WRITEBACK_TYPE_POST",
    "AdvanceReport",
    "AdjudicationOutcome",
    "ChainWiring",
    "ClosureDecision",
    "EscalationOutcome",
    "PendingWritebackItem",
    "PendingWritebackQueue",
    "SentinelLedger",
    "SentinelOutcome",
    "SentinelRecord",
    "WritebackLedger",
    "WritebackRecord",
    "idempotency_key_for",
]


#: 写回 EMR 的资源路径、两种写回类型与幂等键的拼法，**真源在
#: :mod:`blood_audit.writeback.emr`**（字段规范、幂等键与请求留痕都在那里）。
#: 本层只负责「什么时候写」——触发、记账与闭环口径。


# ---------------------------------------------------------------------------
# 哨兵记账
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class SentinelRecord:
    """一次哨兵触发：哪个通道不可达、把哪条链的哪一环卡住了。"""

    bag_no: str
    stage_seq: int
    stage: str
    channel_id: str
    dept: str
    reason: str
    triggered_at: datetime
    failure_count: int = 0
    #: 同一袋次同一环节被重复触发过几次（重复触发**不再发请求、不再写事件**，
    #: 只在这里留个计数，让人知道这条链被卡了几回）。
    repeat_count: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "bag_no": self.bag_no,
            "stage_seq": self.stage_seq,
            "stage": self.stage,
            "channel_id": self.channel_id,
            "dept": self.dept,
            "reason": self.reason,
            "triggered_at": self.triggered_at.isoformat(sep=" "),
            "failure_count": self.failure_count,
            "repeat_count": self.repeat_count,
        }


class SentinelLedger:
    """哨兵记账：通道连续失败次数 + 已触发的哨兵。

    **去重口径**：一条链的同一环节只记一次哨兵。同一环节第二次被卡住时，
    返回 ``None``（不重复触发），只把计数加一。

    **失败计数不在这里另起一本账**：连续失败次数由存活探针
    (:class:`blood_audit.sentinel.probe.LivenessProbe`) 记，本类只做转发。
    两本账迟早会对不上——所以只有一本。
    """

    def __init__(
        self, threshold: int = 3, probe: LivenessProbe | None = None
    ) -> None:
        self._threshold = max(1, int(threshold))
        self._probe = probe or LivenessProbe(threshold=self._threshold)
        self._records: list[SentinelRecord] = []
        self._by_key: dict[tuple[str, int], int] = {}

    @property
    def threshold(self) -> int:
        return self._threshold

    @property
    def probe(self) -> LivenessProbe:
        return self._probe

    # -- 通道失败计数（转发到探针） ---------------------------------------

    def note_failure(
        self,
        channel_id: str,
        at: datetime,
        reason: str = "",
        kind: str = PROBE_KIND_BEDSIDE,
    ) -> int:
        """记一次通道失败，返回**连续**失败次数。"""
        verdict = self._probe.report(
            channel_id, False, at=at, reason=reason, kind=kind
        )
        return verdict.failure_count

    def note_success(
        self, channel_id: str, at: datetime, kind: str = PROBE_KIND_BEDSIDE
    ) -> None:
        """探活成功：连续失败计数归零。"""
        self._probe.report(channel_id, True, at=at, kind=kind)

    def failure_count(self, channel_id: str) -> int:
        state = self._probe.state(channel_id)
        return state.failure_count if state is not None else 0

    def is_sentinel(self, channel_id: str) -> bool:
        """该通道是否已达哨兵阈值。"""
        state = self._probe.state(channel_id)
        return bool(state and state.sentinel)

    # -- 哨兵触发 ---------------------------------------------------------

    def trigger(
        self,
        *,
        bag_no: str,
        stage_seq: int,
        stage: str,
        channel_id: str,
        dept: str,
        reason: str,
        at: datetime,
        failure_count: int = 0,
    ) -> SentinelRecord | None:
        """触发哨兵。**同一袋次同一环节只触发一次**；重复触发返回 ``None``。"""
        key = (bag_no, stage_seq)
        index = self._by_key.get(key)
        if index is not None:
            existing = self._records[index]
            self._records[index] = SentinelRecord(
                bag_no=existing.bag_no,
                stage_seq=existing.stage_seq,
                stage=existing.stage,
                channel_id=existing.channel_id,
                dept=existing.dept,
                reason=existing.reason,
                triggered_at=existing.triggered_at,
                failure_count=existing.failure_count,
                repeat_count=existing.repeat_count + 1,
            )
            return None
        record = SentinelRecord(
            bag_no=bag_no,
            stage_seq=stage_seq,
            stage=stage,
            channel_id=channel_id,
            dept=dept,
            reason=reason,
            triggered_at=at,
            failure_count=failure_count,
        )
        self._by_key[key] = len(self._records)
        self._records.append(record)
        return record

    def records(self) -> list[SentinelRecord]:
        return list(self._records)

    def for_bag(self, bag_no: str) -> list[SentinelRecord]:
        return [item for item in self._records if item.bag_no == bag_no]


@dataclass
class SentinelOutcome:
    """一次探针回报的整体结论（哨兵触发 / 恢复都走这一个出口）。

    三个字段是「看得见」的关键：

    * ``affected`` —— 这次哨兵影响了哪几条袋次（屏上标红的那些）；
    * ``switched`` —— 切给了谁（按兜底顺序找的备用通道）；
    * ``requeued`` —— 恢复后重新纳入派发队列的袋次。
    """

    channel_id: str
    kind: str
    ok: bool
    sentinel: bool
    changed: str
    failure_count: int
    reason: str = ""
    last_success_at: datetime | None = None
    last_failure_at: datetime | None = None
    affected: list[str] = field(default_factory=list)
    switched: list[dict[str, Any]] = field(default_factory=list)
    requeued: list[str] = field(default_factory=list)
    events: list[Any] = field(default_factory=list)

    @property
    def triggered(self) -> bool:
        """刚置哨兵（状态翻转的那一次）。"""
        return self.changed == "触发"

    @property
    def recovered(self) -> bool:
        """刚解除哨兵（探针恢复的那一次）。"""
        return self.changed == "恢复"

    def to_dict(self) -> dict[str, Any]:
        return {
            "channel_id": self.channel_id,
            "kind": self.kind,
            "ok": self.ok,
            "sentinel": self.sentinel,
            "changed": self.changed,
            "failure_count": self.failure_count,
            "reason": self.reason,
            "last_success_at": (
                self.last_success_at.isoformat(sep=" ")
                if self.last_success_at
                else ""
            ),
            "last_failure_at": (
                self.last_failure_at.isoformat(sep=" ")
                if self.last_failure_at
                else ""
            ),
            "affected": list(self.affected),
            "switched": [dict(item) for item in self.switched],
            "requeued": list(self.requeued),
            "event_count": len(self.events),
        }


# ---------------------------------------------------------------------------
# 写回记账
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class WritebackRecord:
    """一次写回的记账。

    ``status`` 四态：``pending``（已登记待发）/ ``written``（写成功）/
    ``duplicate``（幂等键重复，记录已存在）/ ``failed``（写失败，附失败原因
    与处置动作）。
    """

    bag_no: str
    writeback_type: str
    status: str
    ok: bool
    written: bool
    idempotency_key: str
    at: datetime
    status_code: int = 0
    target_resource_id: str = ""
    error: str = ""
    reason: str = ""
    disposition: str = ""
    #: **请求体哈希**：这一份报文的对账凭据（同一份报文永远同一个哈希）。
    request_body_hash: str = ""
    #: **发起时间**：这次写回是什么时候发出去的。
    started_at: datetime | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "bag_no": self.bag_no,
            "writeback_type": self.writeback_type,
            "status": self.status,
            "ok": self.ok,
            "written": self.written,
            "idempotency_key": self.idempotency_key,
            "at": self.at.isoformat(sep=" "),
            "status_code": self.status_code,
            "target_resource_id": self.target_resource_id,
            "error": self.error,
            "reason": self.reason,
            "disposition": self.disposition,
            "request_body_hash": self.request_body_hash,
            "started_at": (
                self.started_at.isoformat(sep=" ") if self.started_at else ""
            ),
        }


class WritebackLedger:
    """写回记账：每袋每种写回只做一次。

    **去重口径**：``(袋号, 写回类型)`` 是唯一的触发键。同一个键第二次触发
    返回 ``None``——不重复发请求、不重复写事件。
    """

    def __init__(self) -> None:
        self._records: dict[tuple[str, str], WritebackRecord] = {}
        self._attempts: dict[tuple[str, str], int] = {}
        self._order: list[tuple[str, str]] = []

    def begin(
        self,
        bag_no: str,
        writeback_type: str,
        *,
        at: datetime,
        idempotency_key: str,
    ) -> WritebackRecord | None:
        """登记一次写回触发。重复触发返回 ``None``。"""
        key = (bag_no, writeback_type)
        if key in self._attempts:
            self._attempts[key] += 1
            return None
        self._attempts[key] = 1
        self._order.append(key)
        record = WritebackRecord(
            bag_no=bag_no,
            writeback_type=writeback_type,
            status="pending",
            ok=False,
            written=False,
            idempotency_key=idempotency_key,
            at=at,
            reason="已登记写回，待发出",
            disposition="",
        )
        self._records[key] = record
        return record

    def settle(
        self,
        bag_no: str,
        writeback_type: str,
        outcome: DeliveryOutcome,
        *,
        request_body_hash: str = "",
        started_at: datetime | None = None,
    ) -> WritebackRecord:
        """把出站结论落到账上。

        ``request_body_hash`` 与 ``started_at`` 是**可追溯留痕**：对账（任务
        37）与审核底稿（任务 40）要靠它们回答「这一份报文发出去没有、
        对端存的是哪一条」。
        """
        key = (bag_no, writeback_type)
        record = self._records.get(key)
        at = record.at if record else datetime.now()
        if outcome.ok:
            status = "written"
        elif outcome.failure is not None and outcome.failure.kind is FailureKind.DUPLICATE:
            status = "duplicate"
        else:
            status = "failed"
        settled = WritebackRecord(
            bag_no=bag_no,
            writeback_type=writeback_type,
            status=status,
            ok=outcome.ok,
            written=outcome.written,
            idempotency_key=outcome.idempotency_key,
            at=at,
            status_code=outcome.status_code,
            target_resource_id=outcome.target_resource_id,
            error=outcome.failure.code if outcome.failure else "",
            reason=outcome.reason,
            disposition=outcome.disposition,
            request_body_hash=request_body_hash,
            started_at=started_at,
        )
        self._records[key] = settled
        return settled

    def latest(self, bag_no: str, writeback_type: str | None = None) -> WritebackRecord | None:
        """取某袋最近一条写回记录（可按类型过滤）。"""
        found: WritebackRecord | None = None
        for key in self._order:
            if key[0] != bag_no:
                continue
            if writeback_type is not None and key[1] != writeback_type:
                continue
            found = self._records.get(key)
        return found

    def written(self, bag_no: str, writeback_type: str | None = None) -> bool:
        """这条链是否**已经写回**（幂等重复也算——记录已经在对端了）。"""
        record = self.latest(bag_no, writeback_type)
        return bool(record and record.written)

    def attempt_count(self, bag_no: str, writeback_type: str) -> int:
        """同一袋同一类型的触发次数（>1 说明被重复触发过，但只发了一次）。"""
        return self._attempts.get((bag_no, writeback_type), 0)

    def records(self) -> list[WritebackRecord]:
        return [self._records[key] for key in self._order]


# ---------------------------------------------------------------------------
# 结论
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class ClosureDecision:
    """闭环口径的判定结论：这条链能不能置「已闭环」。"""

    allowed: bool
    reason: str
    code: str = ""
    writeback_type: str = ""
    status: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "allowed": self.allowed,
            "reason": self.reason,
            "code": self.code,
            "writeback_type": self.writeback_type,
            "status": self.status,
        }


@dataclass
class AdvanceReport:
    """一次「推进 + 接线」的整体结论。"""

    bag_no: str
    seq: int
    stage: str
    status: str
    code: str = ""
    reason: str = ""
    state: str = ""
    dispatch: DispatchOutcome | None = None
    writeback: WritebackRecord | None = None
    sentinel: SentinelRecord | None = None
    events: list[Any] = field(default_factory=list)

    @property
    def advanced(self) -> bool:
        return self.status == "advanced"

    @property
    def blocked(self) -> bool:
        """因回写未成功而不许闭环。"""
        return self.status == "blocked"

    def to_dict(self) -> dict[str, Any]:
        return {
            "bag_no": self.bag_no,
            "seq": self.seq,
            "stage": self.stage,
            "status": self.status,
            "code": self.code,
            "reason": self.reason,
            "state": self.state,
            "dispatch": self.dispatch.to_dict() if self.dispatch else None,
            "writeback": self.writeback.to_dict() if self.writeback else None,
            "sentinel": self.sentinel.to_dict() if self.sentinel else None,
            "event_count": len(self.events),
        }


# ---------------------------------------------------------------------------
# 接线层
# ---------------------------------------------------------------------------


class ChainWiring:
    """把哨兵、回写与闭环口径接到主链上。

    参数
    ----
    machine:
        环节状态机。
    dispatcher:
        派发器（谁接棒、没人接棒时停在原地）。
    registry:
        责任通道注册表（谁在线、谁不可达）。
    deliverer:
        出站投递口（写回 EMR 走这里）。
    store:
        事件与链状态落库口。为 ``None`` 时只接线不落库（回放与演练用）。
    emr_base_url / emr_token:
        写回地址与令牌。**由调用方从环境变量读出来传进来**——本模块不读环境
        变量，也不留任何凭据字面量。
    sentinel_threshold:
        床旁回传通道**连续失败多少次**置哨兵。
    duty:
        可选的值班表（``blood_audit.routing.duty.DutyTable``）。接上后每次
        派发前先按当前时刻刷新注册表——**责任方跟班次走**，白班下班了夜班
        的人自然接手；未接入时（``None``）只看注册表里的在线状态。
    fallback:
        可选的兜底路由（``blood_audit.routing.fallback.FallbackRouter``）。
        接上后**没人可派**时不再停在原地干等——按兜底阶梯逐跳找人
        （本科室备份人 → 同一梯队其他班次 → 输血科值班岗），每跳留痕，
        连续两跳无人认领即升级；未接入时（``None``）保持「停在原地标红」。
    probe:
        可选的存活探针（``blood_audit.sentinel.probe.LivenessProbe``）。
        接上后通道失联会**立刻变成屏上的红**：触发即标红并按兜底顺序切备用，
        探针恢复即解除并把受影响的袋次重新纳入派发队列。未接入时（``None``）
        按 ``sentinel_threshold`` 现造一条探针。
    escalation:
        可选的三级升级链（``blood_audit.sentinel.escalation.EscalationChain``）。
        接上后**漏环判出来**与**兜底两跳无人认领**都会开一条升级单
        （护士长 → 输血科 → 医务科），超时未响应自动升下一级，响应即关闭。
        未接入时（``None``）升级请求仍留在事件链里，但不往上流转。
    notifier:
        可选的告警出站客户端（``blood_audit.sentinel.notify.Notifier``）。
        接上后**漏环与超时告警会真的发到院内消息群**（出站 ⑤）：限频合并、
        失败可见、连续失败置哨兵并转投备份通道。未接入时（``None``）漏环
        只在屏上与事件链里，**不发群消息**。
    """

    def __init__(
        self,
        *,
        machine: ChainMachine,
        dispatcher: Dispatcher,
        registry: ResponsibilityRegistry,
        deliverer: Deliverer,
        store: Any | None = None,
        audit_store: Any | None = None,
        emr_base_url: str = "",
        emr_token: str = "",
        sentinel_threshold: int = 3,
        timeout_seconds: float = 10.0,
        duty: Any | None = None,
        fallback: FallbackRouter | None = None,
        probe: LivenessProbe | None = None,
        escalation: EscalationChain | None = None,
        notifier: Notifier | None = None,
        pending_queue: PendingWritebackQueue | None = None,
    ) -> None:
        self._machine = machine
        self._dispatcher = dispatcher
        self._registry = registry
        self._deliverer = deliverer
        self._store = store
        self._audit_store = audit_store
        self._emr_base_url = emr_base_url.strip()
        self._emr_token = emr_token.strip()
        self._timeout = timeout_seconds
        #: 存活探针：通道联不联得上。**探针状态与注册表的哨兵标记同一口径**——
        #: 探针置哨兵 → 注册表标不可达 → 派发绕开它；探针恢复 → 注册表解除。
        self._probe = probe or LivenessProbe(
            threshold=sentinel_threshold, registry=registry
        )
        self._sentinels = SentinelLedger(threshold=sentinel_threshold, probe=self._probe)
        self._writebacks = WritebackLedger()
        #: 写回客户端（字段规范、幂等键与请求留痕的真源在
        #: :mod:`blood_audit.writeback.emr`）。本层只管「什么时候写」。
        self._writeback_client = EmrWritebackClient(
            deliverer,
            self._emr_base_url,
            self._emr_token,
            timeout_seconds=self._timeout,
        )
        #: 写回待办队列：**写回失败不能丢**。超时与 5xx 进队列按指数退避重试，
        #: 4xx 字段校验失败直接判失败（同一报文重试没有意义），自动重试用尽
        #: 转人工处理队列。给了落库口，进程重启后欠账还在。
        self._pending_queue = pending_queue or PendingWritebackQueue(store=store)
        #: 待裁定台账：跨段口径冲突挂起时，谁在等裁定、裁完说了什么。
        self._adjudications = AdjudicationLedger()
        #: 三级升级链：告警没人管时往上找。漏环与兜底升级共用同一条。
        self._escalation = escalation
        #: 告警出站：漏环与超时真的发到院内消息群（出站 ⑤）。
        self._notifier = notifier
        self._duty = duty
        self._fallback = fallback
        #: 在途链的活体登记（受理台用来巡检租约到期）。
        #:
        #: 落库的是**快照**，巡检要的是**活链**——回收要往链上追加事件、要在
        #: 环节节点上写明「待认领：责任人失联」，这些都写在活对象上。
        self._live: dict[str, BagChain] = {}
        self._live_lock = threading.RLock()
        # 兜底路由的升级钩子接在本层：**兜底两跳无人认领**与**漏环判出**走
        # 同一条升级单（键是袋号 + 环节序号），不会因为两个入口各开一条。
        if self._fallback is not None:
            self._fallback.bind_escalation_hook(self._fallback_escalation_hook)

    # -- 只读视图 ---------------------------------------------------------

    @property
    def machine(self) -> ChainMachine:
        return self._machine

    @property
    def dispatcher(self) -> Dispatcher:
        return self._dispatcher

    @property
    def registry(self) -> ResponsibilityRegistry:
        return self._registry

    @property
    def sentinels(self) -> SentinelLedger:
        return self._sentinels

    @property
    def writebacks(self) -> WritebackLedger:
        return self._writebacks

    @property
    def writeback_client(self) -> EmrWritebackClient:
        """写回客户端（字段规范 / 幂等键 / 请求留痕）。"""
        return self._writeback_client

    @property
    def pending_queue(self) -> PendingWritebackQueue:
        """写回待办队列（失败写回的欠账台账）。"""
        return self._pending_queue

    @property
    def deliverer(self) -> Deliverer:
        return self._deliverer

    @property
    def store(self) -> Any | None:
        """落库口（事件流与链状态）。未接落库层时为 ``None``。

        端到端回归要核对「事件流里有没有这条」时用得上——链上事件链与
        运行态事件流是**两份账**，对不上就是漏了。
        """
        return self._store

    @property
    def emr_base_url(self) -> str:
        return self._emr_base_url

    @property
    def fallback(self) -> FallbackRouter | None:
        """兜底路由（没接上时为 ``None``——保持「停在原地标红」的老口径）。"""
        return self._fallback

    @property
    def duty(self) -> Any | None:
        """值班表（没接上时为 ``None``）。漏环归属按它解析当班人。"""
        return self._duty

    @property
    def adjudications(self) -> AdjudicationLedger:
        """待裁定台账（谁在等裁定、等哪一条、裁完说了什么）。"""
        return self._adjudications

    @property
    def probe(self) -> LivenessProbe:
        """存活探针（通道此刻联不联得上）。"""
        return self._probe

    @property
    def escalation(self) -> EscalationChain | None:
        """三级升级链（没接上时为 ``None``——升级请求仍留在事件链里）。"""
        return self._escalation

    @property
    def notifier(self) -> Notifier | None:
        """告警出站客户端（没接上时为 ``None``——漏环只在屏上，不发群消息）。"""
        return self._notifier

    # -- 接线点七：告警出站到院内消息（出站 ⑤）--------------------------

    def notify_missed(
        self,
        chain: BagChain,
        missed: Any,
        *,
        at: datetime | None = None,
        escalation_id: str = "",
    ) -> list[Any]:
        """把一条漏环 / 超时告警**真的发出去**（院内消息群）。

        屏上标红不等于责任科室知道了——他们不盯着别人的受理台。本方法把告警
        发到院内消息群（出站 ⑤），并把**发不出去**也变成看得见的事件：

        * ``notify.sent`` —— 主通道送达；
        * ``notify.merged`` —— 限频窗口内已发过，本次合并不重发（计数 +1）；
        * ``notify.diverted`` —— 主通道连续失败已置哨兵，转投备份通道送达；
        * ``notify.failed`` —— 告警没发出去（带失败码与处置动作）。

        未接告警出站客户端时（``notifier=None``）是空操作——漏环仍会在屏上
        与事件链里出现，只是不发群消息。
        """
        if self._notifier is None:
            return []
        moment = at or datetime.now()
        timing = (
            f"超时 {missed.overdue_minutes} 分钟"
            if missed.overdue_minutes > 0
            else "已到时限"
        )
        notice = AlertNotice(
            bag_no=missed.bag_no,
            stage_seq=missed.seq,
            stage=missed.stage,
            dept=missed.dept,
            staff_id=missed.staff_id,
            role=getattr(missed, "role", "") or "",
            overdue_seconds=missed.overdue_seconds,
            deadline_minutes=missed.deadline_minutes,
            due_at=missed.due_at,
            reason=(
                f"{missed.stage}{timing}未回传"
                f"（时限 {missed.deadline_minutes} 分钟，依据 {missed.config_version}）"
            ),
            emergency=missed.emergency,
            source_anchor=missed.source_anchor,
            config_version=missed.config_version,
            escalation_id=escalation_id,
            still_open=getattr(missed, "still_open", True),
        )
        outcome = self._notifier.notify(notice, at=moment)
        events = self._notify_events(chain, outcome, at=moment)
        if events:
            # 链上事件链也留一条（只增不改）：事后能复核「这条漏环报没报出去、
            # 报出去没有、被合并了几次」——告警出站是审计凭据的一部分。
            _append_chain_event(
                chain,
                f"chain.notify.{outcome.status}",
                at=moment,
                subject=notice.staff_id,
                field_path=f"notify/{notice.bag_no}#{notice.stage_seq}",
                detail={
                    "seq": notice.stage_seq,
                    "stage": notice.stage,
                    "dept": notice.dept,
                    "status": outcome.status,
                    "code": outcome.code,
                    "reason": outcome.reason,
                    "channel_id": outcome.channel_id,
                    "delivered": outcome.delivered,
                    "merged_count": outcome.merged_count,
                    "failure_count": outcome.failure_count,
                    "sentinel": outcome.sentinel,
                },
            )
            self._persist(chain, events, at=moment)
        return events

    def _notify_events(
        self, chain: BagChain, outcome: NotifyOutcome, *, at: datetime
    ) -> list[Any]:
        """告警出站结论 → 回流事件（上屏用）。"""
        if outcome.status == NOTIFY_STATUS_SENT:
            return [
                notify_sent_event(
                    chain.bag_no,
                    at=at,
                    seq=outcome.stage_seq,
                    stage=outcome.stage,
                    dept=outcome.dept,
                    staff_id=chain.stages[-1].responsible.staff_id
                    if chain.stages and chain.stages[-1].responsible
                    else "",
                    channel_id=outcome.channel_id,
                    status_code=outcome.status_code,
                    request_id=outcome.request_id,
                    overdue_seconds=0,
                    reason=outcome.reason,
                )
            ]
        if outcome.status == NOTIFY_STATUS_MERGED:
            return [
                notify_merged_event(
                    chain.bag_no,
                    at=at,
                    seq=outcome.stage_seq,
                    stage=outcome.stage,
                    dept=outcome.dept,
                    channel_id=outcome.channel_id,
                    merged_count=outcome.merged_count,
                    window_seconds=self._notifier.window_seconds
                    if self._notifier
                    else 0,
                    reason=outcome.reason,
                )
            ]
        if outcome.status == NOTIFY_STATUS_DIVERTED:
            return [
                notify_diverted_event(
                    chain.bag_no,
                    at=at,
                    seq=outcome.stage_seq,
                    stage=outcome.stage,
                    dept=outcome.dept,
                    channel_id=outcome.channel_id,
                    primary_code=outcome.primary_code,
                    primary_reason=outcome.primary_reason,
                    reason=outcome.reason,
                    status_code=outcome.status_code,
                    failure_count=outcome.failure_count,
                )
            ]
        if outcome.status == NOTIFY_STATUS_FAILED:
            return [
                notify_failed_event(
                    chain.bag_no,
                    at=at,
                    seq=outcome.stage_seq,
                    stage=outcome.stage,
                    dept=outcome.dept,
                    channel_id=outcome.channel_id,
                    code=outcome.code,
                    reason=outcome.reason,
                    disposition=outcome.disposition,
                    status_code=outcome.status_code,
                    failure_count=outcome.failure_count,
                    sentinel=outcome.sentinel,
                    primary_code=outcome.primary_code,
                )
            ]
        return []

    def notify_state(self) -> dict[str, Any]:
        """告警出站台账（受理台接口与运行摘要读这一份）。"""
        if self._notifier is None:
            return {
                "configured": False,
                "total": 0,
                "sent": 0,
                "merged": 0,
                "diverted": 0,
                "failed": 0,
                "records": [],
            }
        return self._notifier.stats()

    # -- 接线点六：三级升级链（告警没人管就往上找）--------------------------

    def open_escalation(
        self,
        chain: BagChain,
        seq: int,
        *,
        reason: str,
        dept: str = "",
        missed: dict[str, Any] | None = None,
        at: datetime | None = None,
    ) -> list[Any]:
        """给这一环开一条升级单，返回回流事件（上屏用）。

        **同一漏环不重复开**：升级链按「袋号 + 环节序号」去重，已经有单就返回
        原单（``action="existing"``），不再发第二条请求。
        """
        if self._escalation is None:
            return []
        moment = at or datetime.now()
        outcome = self._escalation.open(
            bag_no=chain.bag_no,
            seq=seq,
            stage=self._stage_name(chain, seq),
            dept=dept or chain.request.requesting_dept,
            reason=reason,
            missed=missed or {},
            at=moment,
        )
        self._record_escalation_state(chain, outcome, at=moment)
        return self._escalation_events(chain, outcome, at=moment)

    def sweep_escalations(
        self,
        chains: Sequence[BagChain] | None = None,
        *,
        at: datetime | None = None,
    ) -> list[Any]:
        """巡检在途升级单：超时未响应**自动升下一级**。

        巡检名单默认取在途活链（``self._live``）；没接升级链时是空操作。
        """
        if self._escalation is None:
            return []
        moment = at or datetime.now()
        events: list[Any] = []
        for outcome in self._escalation.sweep(at=moment):
            chain = self._live_chain_of(outcome.bag_no, chains)
            if chain is None:
                continue
            self._record_escalation_state(chain, outcome, at=moment)
            chain_events = self._escalation_events(chain, outcome, at=moment)
            events.extend(chain_events)
            self._persist(chain, chain_events, at=moment)
        return events

    def respond_escalation(
        self,
        escalation_id: str,
        *,
        responder: str,
        response: str,
        dept: str = "",
        at: datetime | None = None,
    ) -> EscalationOutcome:
        """接收方响应：记响应人与响应结果，**关闭这条升级**。"""
        if self._escalation is None:
            raise EscalationError(
                "本实例未接升级链，无法响应升级",
                code="E_ESCALATION_NOT_FOUND",
                field_path="escalation.escalation_id",
                value=escalation_id,
            )
        moment = at or datetime.now()
        outcome = self._escalation.respond(
            escalation_id,
            responder=responder,
            response=response,
            dept=dept,
            at=moment,
        )
        chain = self._live_chain_of(outcome.bag_no)
        if chain is not None:
            self._record_escalation_state(chain, outcome, at=moment)
        return outcome

    def escalation_state(self) -> dict[str, Any]:
        """升级台账（受理台接口与运行摘要读这一份）。"""
        if self._escalation is None:
            return {"config_version": "", "total": 0, "open": 0, "closed": 0, "cases": []}
        return self._escalation.to_dict()

    def _fallback_escalation_hook(self, context: dict[str, Any]) -> dict[str, Any]:
        """兜底路由的升级钩子（接缝在第 24 条任务留好）。

        兜底连续两跳无人认领 → **开同一条升级单**（键是袋号 + 环节序号），
        和漏环判定升级收敛到一处，不会因为两个入口各开一条把审核岗淹了。
        """
        if self._escalation is None:
            return {}
        bag_no = str(context.get("bag_no") or "")
        seq = int(context.get("seq") or 0)
        chain = self._live_chain_of(bag_no)
        if chain is None:
            return {}
        events = self.open_escalation(
            chain,
            seq,
            reason=str(context.get("reason") or "兜底阶梯走完仍无人认领"),
            dept=str(context.get("dept") or chain.request.requesting_dept),
            missed={
                "stage": str(context.get("stage") or ""),
                "dept": str(context.get("dept") or ""),
                "hop_count": context.get("hop_count"),
                "attempted": context.get("attempted") or [],
            },
            at=datetime.fromisoformat(str(context["at"]))
            if context.get("at")
            else None,
        )
        if events:
            self._persist(chain, events, at=datetime.now())
        outcome = self._escalation.case(
            f"ESC-{bag_no}-{seq:02d}"
        )
        return outcome.to_dict() if outcome is not None else {}

    def _escalation_events(
        self, chain: BagChain, outcome: EscalationOutcome, *, at: datetime
    ) -> list[Any]:
        """升级结论 → 回流事件（``sentinel.escalation``）。"""
        record = outcome.record
        event = escalation_event(
            chain.bag_no,
            at=at,
            level=outcome.level,
            to_dept=outcome.to_dept,
            to_staff=outcome.to_staff,
            reason=outcome.reason,
            stage=outcome.stage,
            escalation_id=outcome.escalation_id,
            label=outcome.label,
            to_role=record.to_role if record else "",
            action=outcome.action,
            due_at=outcome.due_at,
            status=record.status if record else "",
            responded_at=record.responded_at if record else None,
            response=record.response if record else "",
            response_seconds=record.response_seconds if record else 0,
            responder=record.responder if record else "",
            escalated_from=record.escalated_from if record else 0,
            missed=record.missed if record else {},
        )
        return [event]

    def _record_escalation_state(
        self, chain: BagChain, outcome: EscalationOutcome, *, at: datetime
    ) -> None:
        """把升级状态落到链上（落库后总览与导出物都看得见）。

        存在 ``chain.fields["escalation"]`` 里——袋号、工号与科室都不是患者
        信息，脱敏口径不受影响。
        """
        case = outcome.case
        chain.fields["escalation"] = {
            "escalation_id": outcome.escalation_id,
            "action": outcome.action,
            "status": case.status if case else "",
            "seq": outcome.seq,
            "stage": outcome.stage,
            "level": outcome.level,
            "label": outcome.label,
            "to_dept": outcome.to_dept,
            "to_staff": outcome.to_staff,
            "reason": outcome.reason,
            "due_at": outcome.due_at.isoformat(sep=" ") if outcome.due_at else "",
            "config_version": self._escalation.config.version if self._escalation else "",
            "updated_at": at.isoformat(sep=" "),
        }

    def _live_chain_of(
        self, bag_no: str, chains: Sequence[BagChain] | None = None
    ) -> BagChain | None:
        """按袋号取活链（先在传入名单里找，再在在途登记里找）。"""
        for chain in chains or ():
            if chain.bag_no == bag_no:
                return chain
        return self.live_chain(bag_no)

    @staticmethod
    def _stage_name(chain: BagChain, seq: int) -> str:
        """这一环的名字（链上找不到就空着）。"""
        for node in chain.stages:
            if node.seq == seq:
                return node.stage
        return ""

    def sentinel_state(self) -> dict[str, Any]:
        """哨兵台账：探针状态 + 受影响的在途袋次。

        受理台「通道不可达」那一块与运维排障都读这一份——**屏上写着的红，
        必须能在接口里查到同样的账**（最后成功时间、连续失败次数、影响哪几条）。
        """
        ledger = self._probe.to_dict()
        affected: dict[str, list[str]] = {}
        for chain in self.live_chains():
            state = chain.fields.get("sentinel")
            if not isinstance(state, dict):
                continue
            if str(state.get("status") or "") != "触发":
                continue
            channel_id = str(state.get("channel_id") or "")
            affected.setdefault(channel_id, []).append(chain.bag_no)
        ledger["affected"] = {
            key: sorted(value) for key, value in sorted(affected.items())
        }
        ledger["affected_count"] = sum(len(value) for value in affected.values())
        ledger["sentinel_channels"] = self._registry.sentinel_ids()
        return ledger

    # -- 哨兵生命周期：探针 → 标红 → 切备用 → 恢复自愈 ----------------------

    def probe_channel(
        self,
        channel_id: str,
        *,
        ok: bool,
        at: datetime | None = None,
        reason: str = "",
        kind: str = PROBE_KIND_RESPONSIBILITY,
    ) -> SentinelOutcome:
        """回报一次通道探针结果——**哨兵生命周期的唯一入口**。

        三件事按顺序发生：

        1. **置哨兵 / 解除哨兵**：连续失败达阈值即置哨兵，探活成功即解除
           （计数与状态由存活探针记，与注册表的哨兵标记同一口径）；
        2. **标红**：受影响的袋次在总览上标红，详情抽屉给出最后成功时间与
           失败次数；
        3. **切备用 / 恢复自愈**：置哨兵时按兜底顺序（备份人 → 同梯队其他
           班次 → 输血科值班岗）把棒切给备用通道并留痕；探针恢复时解除红标，
           把受影响的袋次**重新纳入派发队列**并留痕。

        返回的 :class:`SentinelOutcome` 带 ``affected`` / ``switched`` /
        ``requeued`` 三样——「标红了哪些、切给了谁、恢复后哪些重新入队」都能
        复核，不只是屏上一个红。
        """
        moment = at or datetime.now()
        verdict = self._probe.report(
            channel_id, ok, at=moment, reason=reason, kind=kind
        )
        outcome = SentinelOutcome(
            channel_id=channel_id,
            kind=kind,
            ok=ok,
            sentinel=verdict.sentinel,
            changed=verdict.changed,
            failure_count=verdict.failure_count,
            reason=verdict.reason,
            last_success_at=verdict.last_success_at,
            last_failure_at=verdict.last_failure_at,
        )
        if verdict.triggered:
            events, affected, switched = self._on_sentinel_triggered(
                channel_id, kind, verdict, at=moment
            )
            outcome.events = events
            outcome.affected = affected
            outcome.switched = switched
        elif verdict.recovered:
            events, requeued = self._on_sentinel_recovered(
                channel_id, kind, verdict, at=moment
            )
            outcome.events = events
            outcome.requeued = requeued
        return outcome

    def _on_sentinel_triggered(
        self,
        channel_id: str,
        kind: str,
        verdict: ProbeVerdict,
        *,
        at: datetime,
    ) -> tuple[list[Any], list[str], list[dict[str, Any]]]:
        """哨兵置起：标红 + 切备用（每条受影响的链各留一次痕）。"""
        events: list[Any] = []
        affected: list[str] = []
        switched: list[dict[str, Any]] = []
        for chain in self._chains_for_channel(channel_id, kind, at=at):
            seq = self._machine.current_seq(chain)
            stage = chain.stages[-1].stage if chain.stages else ""
            reason = verdict.reason or (
                f"{kind}连续失败 {verdict.failure_count} 次，通道不可达"
            )
            state = {
                "status": "触发",
                "channel_id": channel_id,
                "kind": kind,
                "seq": seq,
                "stage": stage,
                "reason": reason,
                "failure_count": verdict.failure_count,
                "last_success_at": _iso(verdict.last_success_at),
                "last_failure_at": _iso(verdict.last_failure_at),
                "triggered_at": at.isoformat(sep=" "),
            }
            chain.fields["sentinel"] = state
            node = chain.stages[-1] if chain.stages else None
            if node is not None:
                node.note = (
                    f"通道不可达：{channel_id}（连续失败 {verdict.failure_count} 次）"
                )
            chain_events: list[Any] = []

            # **切备用**：按兜底顺序找人（本科室备份人 → 同梯队其他班次 →
            # 输血科值班岗）。切的动作要留痕——事后能复核「棒交给了谁」。
            chain_events.extend(self.fallback_route(chain, seq, at=at))
            switch = self._switch_summary(chain, channel_id)
            if switch:
                state["switched_to"] = switch
                switched.append({"bag_no": chain.bag_no, **switch})
                chain_events.append(
                    sentinel_switched_event(
                        chain.bag_no,
                        at=at,
                        seq=seq,
                        stage=stage,
                        from_channel=channel_id,
                        to_channel=str(switch.get("channel_id") or ""),
                        to_staff=str(switch.get("staff_id") or ""),
                        to_dept=str(switch.get("dept") or ""),
                        hops=int(switch.get("hops") or 0),
                        reason=reason,
                        kind_label=str(switch.get("label") or ""),
                    )
                )
                # 切换动作进链上事件链（只增不改）：事后能复核「棒交给了谁」。
                _append_chain_event(
                    chain,
                    "sentinel.switched",
                    at=at,
                    subject=str(switch.get("staff_id") or ""),
                    field_path=f"channel/{channel_id}",
                    detail={
                        "seq": seq,
                        "stage": stage,
                        "from_channel": channel_id,
                        "to_channel": str(switch.get("channel_id") or ""),
                        "staff_id": str(switch.get("staff_id") or ""),
                        "dept": str(switch.get("dept") or ""),
                        "label": str(switch.get("label") or ""),
                        "kind": str(switch.get("kind") or ""),
                        "hops": int(switch.get("hops") or 0),
                        "reason": reason,
                    },
                )
            chain_events.append(
                sentinel_triggered_event(
                    chain.bag_no,
                    at=at,
                    seq=seq,
                    stage=stage,
                    channel_id=channel_id,
                    dept=chain.request.requesting_dept,
                    reason=reason,
                    failure_count=verdict.failure_count,
                )
            )
            _append_chain_event(
                chain,
                "sentinel.triggered",
                at=at,
                subject=channel_id,
                field_path=f"channel/{channel_id}",
                detail=dict(state),
            )
            self._persist(chain, chain_events, at=at)
            events.extend(chain_events)
            affected.append(chain.bag_no)
        return events, affected, switched

    def _on_sentinel_recovered(
        self,
        channel_id: str,
        kind: str,
        verdict: ProbeVerdict,
        *,
        at: datetime,
    ) -> tuple[list[Any], list[str]]:
        """探针恢复：解除红标 + 把受影响的袋次重新纳入派发队列。"""
        events: list[Any] = []
        requeued: list[str] = []
        for chain in self.live_chains():
            state = chain.fields.get("sentinel")
            if not isinstance(state, dict):
                continue
            if str(state.get("channel_id") or "") != channel_id:
                continue
            seq = self._machine.current_seq(chain)
            stage = chain.stages[-1].stage if chain.stages else ""
            recovered = dict(state)
            recovered["status"] = "已恢复"
            recovered["recovered_at"] = at.isoformat(sep=" ")
            recovered["last_success_at"] = _iso(verdict.last_success_at)
            chain.fields["sentinel"] = recovered
            node = chain.stages[-1] if chain.stages else None
            if node is not None and node.note.startswith("通道不可达"):
                node.note = "通道已恢复，重新纳入派发队列"
            chain_events: list[Any] = []

            # **重新纳入派发队列**：通道通了，这条链重新派一次。
            dispatch_outcome, dispatch_events = self.dispatch_and_watch(
                chain, seq, at=at
            )
            chain_events.extend(dispatch_events)
            chain_events.append(
                sentinel_recovered_event(
                    chain.bag_no,
                    at=at,
                    seq=seq,
                    stage=stage,
                    channel_id=channel_id,
                    failure_count=verdict.failure_count,
                    last_success_at=verdict.last_success_at,
                    requeued=bool(dispatch_outcome.dispatched),
                    reason="探针恢复，哨兵解除，受影响袋次重新纳入派发队列",
                )
            )
            _append_chain_event(
                chain,
                "sentinel.recovered",
                at=at,
                subject=channel_id,
                field_path=f"channel/{channel_id}",
                detail=dict(recovered),
            )
            self._persist(chain, chain_events, at=at)
            events.extend(chain_events)
            requeued.append(chain.bag_no)
        return events, requeued

    def _chains_for_channel(
        self, channel_id: str, kind: str, *, at: datetime
    ) -> list[BagChain]:
        """这条通道失联影响到了哪几条在途袋次。

        * **责任通道**：它是这条链当前环节**可能的责任人**（同岗位同科室）→
          受影响；
        * **床旁回传通道**：这条链正卡在床旁环节（临床输血 / 输中观察）→
          受影响——回传通路不通，回传就回不来。

        **不看此刻谁当班**：这条链之所以被卡住，正是因为**这个通道该接**却
        接不上——如果按「此刻当班的人」过滤，夜班时白班通道挂了就查不出受
        影响的链，红标反而标不出来。要问的是「这条通道是不是这一环该找的人」。
        """
        affected: list[BagChain] = []
        for chain in self.live_chains():
            seq = self._machine.current_seq(chain)
            if seq <= 0:
                continue
            rule = self._dispatcher.resolve_rule(seq)
            if kind == PROBE_KIND_BEDSIDE:
                if rule.role == "床旁护理":
                    affected.append(chain)
                continue
            dept = rule.resolve_dept(chain)
            if not dept:
                continue
            candidates = self._registry.candidates(rule.role, dept)
            if any(item.channel_id == channel_id for item in candidates):
                affected.append(chain)
        return affected

    def _switch_summary(
        self, chain: BagChain, from_channel: str
    ) -> dict[str, Any]:
        """兜底切备用的结论（切给了谁、试了几跳）。

        兜底路由把结论写在链的 ``fields["fallback"]`` 里——本方法只是把它
        读成一段可留痕的摘要。没派出去（阶梯走完仍无人认领）时返回空字典：
        **没切成就不留痕**，不假装切过。
        """
        summary = chain.fields.get("fallback")
        if not isinstance(summary, dict):
            return {}
        if str(summary.get("status") or "") != "dispatched":
            return {}
        hops = summary.get("hops") or []
        granted = next(
            (hop for hop in hops if isinstance(hop, dict) and hop.get("outcome") == "granted"),
            None,
        )
        if granted is None:
            return {}
        return {
            "from_channel": from_channel,
            "channel_id": str(granted.get("channel_id") or ""),
            "staff_id": str(granted.get("staff_id") or ""),
            "dept": str(granted.get("dept") or ""),
            "label": str(granted.get("label") or ""),
            "kind": str(granted.get("kind") or ""),
            "hops": int(summary.get("attempted_hops") or 0),
        }

    # -- 接线点四：跨段仲裁与人工裁定 ----------------------------------------

    def arbitrate_chain(
        self,
        chain: BagChain,
        *,
        at: datetime | None = None,
        subject: str = "",
    ) -> AdjudicationOutcome:
        """按发血时间分界仲裁这条链，冲突条目**挂起等人裁定**。

        调用点是**推进之前**：链上有跨段冲突时，这一环不推进——先等人裁定。
        边界清楚的那一份按口径写回链上，并留一条 ``arbitration.applied``
        事件（**不静默合并**）。
        """
        moment = at or datetime.now()
        report = arbitrate_chain(chain)
        events: list[Any] = []
        requests: list[ArbitrationRequest] = []
        # 登记为在途活链：裁定动作要能找回这条链（进程重启后从落库快照重建）。
        self.track(chain)

        if report.has_conflicts:
            dept, staff = self._adjudication_responsible(chain)
            for item, result in zip(report.items, report.results):
                if not result.conflict:
                    continue
                request = make_request(
                    chain,
                    item,
                    result,
                    responsible_dept=dept,
                    responsible_staff=staff,
                    at=moment,
                )
                opened = self._adjudications.open(request)
                requests.append(opened)
                events.append(
                    arbitration_requested_event(
                        chain.bag_no,
                        at=moment,
                        request_id=opened.request_id,
                        stage=opened.stage,
                        field_name=opened.field_name,
                        label=opened.label,
                        reason=opened.reason,
                        dept=dept,
                        staff_id=staff,
                        blood_bank=opened.blood_bank,
                        bedside=opened.bedside,
                    )
                )
            self._mark_pending(chain, requests, at=moment)
        else:
            chain.fields.pop("arbitration", None)

        if report.applied:
            events.append(
                arbitration_applied_event(
                    chain.bag_no,
                    at=moment,
                    applied=report.applied,
                )
            )

        if events:
            self._persist(chain, events, at=moment)

        if requests:
            return AdjudicationOutcome(
                bag_no=chain.bag_no,
                status="pending",
                code="E_ARBITRATION_PENDING",
                reason="；".join(item.reason for item in requests),
                requests=requests,
                applied=report.applied,
                events=events,
            )
        return AdjudicationOutcome(
            bag_no=chain.bag_no,
            status="applied",
            reason="跨段口径按发血时间分界已取边，无待裁定冲突",
            applied=report.applied,
            events=events,
        )

    def adjudicate(
        self,
        bag_no: str,
        request_id: str,
        *,
        chosen_side: str,
        adjudicator: str,
        adjudicator_dept: str = "",
        reason: str = "",
        at: datetime | None = None,
    ) -> AdjudicationOutcome:
        """人工裁定：把选中的那一份写回链上，记裁定人、时间与理由。

        **裁定前链不推进**；裁定后冲突解除，链继续往前走。同一条冲突重复裁定
        会被拒（``E_ARBITRATION_ALREADY_RESOLVED``）。
        """
        from .chain.adjudication import AdjudicationError

        moment = at or datetime.now()
        request = self._adjudications.get(request_id)
        if request is None or request.bag_no != bag_no:
            raise AdjudicationError(
                f"袋次 {bag_no} 上没有待裁定的跨段冲突（{request_id}）",
                code="E_ARBITRATION_NO_REQUEST",
                field_path="request_id",
                value=request_id,
            )
        if not request.pending:
            raise AdjudicationError(
                f"这条跨段冲突已经裁定过了（裁定人 {request.decision.get('adjudicator', '')}）",
                code="E_ARBITRATION_ALREADY_RESOLVED",
                field_path="request_id",
                value=request_id,
            )
        if chosen_side not in (SIDE_BLOOD_BANK, SIDE_BEDSIDE):
            raise AdjudicationError(
                f"裁定只能选血库侧或床旁侧，收到的来源侧是 {chosen_side!r}",
                code="E_ARBITRATION_SIDE_INVALID",
                field_path="chosen_side",
                value=chosen_side,
            )
        if not str(reason).strip():
            raise AdjudicationError(
                "裁定必须写明理由：只有结论没有理由的裁定，事后没法复核",
                code="E_ARBITRATION_NO_REQUEST",
                field_path="reason",
                value=reason,
            )

        chain = self._chain_for(bag_no)
        if chain is None:
            raise AdjudicationError(
                f"找不到袋次 {bag_no}",
                code="E_ARBITRATION_CHAIN_MISSING",
                field_path="bag_no",
                value=bag_no,
            )

        payload = request.side_payload(chosen_side)
        applied = apply_choice(
            chain,
            request.field_name,
            value=payload.get("value"),
            at=_as_datetime(payload.get("at")),
        )
        record_decision(
            chain,
            request.field_name,
            chosen_side=chosen_side,
            adjudicator=adjudicator,
            adjudicator_dept=adjudicator_dept,
            reason=reason,
            at=moment,
        )
        decision = AdjudicationDecision(
            request_id=request.request_id,
            bag_no=bag_no,
            stage=request.stage,
            field_name=request.field_name,
            label=request.label,
            chosen_side=chosen_side,
            chosen_value=payload.get("value"),
            chosen_at=_as_datetime(payload.get("at")),
            adjudicator=adjudicator,
            adjudicator_dept=adjudicator_dept,
            at=moment,
            reason=reason,
        )
        self._adjudications.resolve(request.request_id, decision)

        events: list[Any] = []
        events.append(
            arbitration_resolved_event(
                bag_no,
                at=moment,
                request_id=request.request_id,
                stage=request.stage,
                field_name=request.field_name,
                label=request.label,
                chosen_side=chosen_side,
                chosen_value=decision.chosen_value,
                adjudicator=adjudicator,
                adjudicator_dept=adjudicator_dept,
                reason=reason,
            )
        )
        _append_chain_event(
            chain,
            "arbitration.resolved",
            at=moment,
            subject=adjudicator,
            field_path=request.field_name,
            detail={
                "request_id": request.request_id,
                "stage": request.stage,
                "field_name": request.field_name,
                "chosen_side": chosen_side,
                "chosen_side_label": decision.chosen_side_label,
                "adjudicator": adjudicator,
                "adjudicator_dept": adjudicator_dept,
                "reason": reason,
                "applied": applied,
            },
        )

        pending = self._adjudications.pending(bag_no)
        if pending:
            self._mark_pending(chain, pending, at=moment)
        else:
            chain.fields.pop("arbitration", None)
            node = chain.stages[-1] if chain.stages else None
            if node is not None and node.note.startswith("待裁定："):
                node.note = f"已裁定：{request.label}按{decision.chosen_side_label}侧"

        self._persist(chain, events, at=moment)
        return AdjudicationOutcome(
            bag_no=bag_no,
            status="resolved",
            code="",
            reason=reason,
            requests=pending,
            applied=[{"field_name": request.field_name, "chosen_side": chosen_side}],
            decision=decision.to_dict(),
            events=events,
        )

    def _adjudication_responsible(self, chain: BagChain) -> tuple[str, str]:
        """裁定请求发给谁：当前环节的责任方；没有就落到申请科室。"""
        node = chain.stages[-1] if chain.stages else None
        if node is not None and node.responsible is not None:
            return node.responsible.dept, node.responsible.staff_id
        return chain.request.requesting_dept, ""

    def _mark_pending(
        self,
        chain: BagChain,
        requests: Sequence[ArbitrationRequest],
        *,
        at: datetime,
    ) -> None:
        """把链标成「待裁定」：节点上写明原因，袋链上留下待裁定台账。"""
        node = chain.stages[-1] if chain.stages else None
        labels = "、".join(f"{item.label}（{item.stage}）" for item in requests)
        if node is not None:
            node.note = f"待裁定：{labels}"
        chain.fields["arbitration"] = {
            "pending": True,
            "count": len(requests),
            "at": at.isoformat(sep=" "),
            "items": [
                {
                    "request_id": item.request_id,
                    "stage": item.stage,
                    "field_name": item.field_name,
                    "label": item.label,
                    "reason": item.reason,
                    "responsible_dept": item.responsible_dept,
                    "responsible_staff": item.responsible_staff,
                    "created_at": item.created_at.isoformat(sep=" "),
                    "blood_bank": dict(item.blood_bank),
                    "bedside": dict(item.bedside),
                }
                for item in requests
            ],
        }

    def _chain_for(self, bag_no: str) -> BagChain | None:
        """取一条活链；进程重启后在途链不在内存里，就从落库的快照重建。"""
        chain = self._live.get(bag_no)
        if chain is not None:
            return chain
        if self._store is None:
            return None
        snapshot = self._store.get_chain(bag_no)
        if snapshot is None:
            return None
        return rebuild_chain(snapshot)

    # -- 接线点一：哨兵 ----------------------------------------------------

    def note_channel_failure(
        self,
        channel_id: str,
        *,
        ok: bool,
        at: datetime | None = None,
        reason: str = "",
        bag_no: str = "",
        stage_seq: int = 0,
        stage: str = "",
        kind: str = PROBE_KIND_BEDSIDE,
    ) -> SentinelRecord | None:
        """床旁回传通道的成功/失败回报。

        **连续失败达阈值**才置哨兵——偶发一次失败是网络抖动，不该惊动全院。
        达到阈值时：把通道置为不可达（注册表里落哨兵状态），并在链上触发
        一次哨兵。同一袋次同一环节只触发一次。

        计数与置哨兵都走存活探针（:meth:`probe_channel` 是同一份口径），
        本方法只额外登记**这条链这一环**的哨兵记录。
        """
        moment = at or datetime.now()
        outcome = self.probe_channel(
            channel_id, ok=ok, at=moment, reason=reason, kind=kind
        )
        count = outcome.failure_count
        if count < self._sentinels.threshold:
            return None
        if not bag_no:
            return None
        channel = self._registry.find(channel_id)
        dept = channel.dept if channel is not None else ""
        label = channel.label if channel is not None else channel_id
        return self._sentinels.trigger(
            bag_no=bag_no,
            stage_seq=stage_seq,
            stage=stage,
            channel_id=channel_id,
            dept=dept,
            reason=(
                f"责任通道不可达：{label}（连续失败 {count} 次）"
                + (f"；{reason}" if reason else "")
            ),
            at=moment,
            failure_count=count,
        )

    def note_dispatch(
        self,
        chain: BagChain,
        outcome: DispatchOutcome,
        *,
        at: datetime | None = None,
    ) -> list[Any]:
        """派发停在原地时，看是不是**通道不可达**卡住的。

        停在原地有两种原因：**人不在岗**（排班问题，等人上班）与**通道不可达**
        （接口挂了，要走哨兵）。只有第二种触发哨兵——把「下班」误报成「系统
        故障」，值班护士长会很快就不看这个标红了。

        通道派不出去是**探针的失败信号**：这里回报给探针，由探针统一决定
        何时置哨兵、何时标红、何时切备用。本方法只额外登记**这条链这一环**
        的哨兵记录（同一环只记一次）。
        """
        moment = at or datetime.now()
        if outcome.status != STATUS_STAYED:
            return []
        unreachable = [
            channel
            for channel in self._dispatcher.candidates(chain, outcome.seq, at=moment)
            if channel.sentinel
        ]
        if not unreachable:
            return []
        channel = unreachable[0]
        events = list(
            self.probe_channel(
                channel.channel_id,
                ok=False,
                at=moment,
                reason=outcome.reason,
                kind=PROBE_KIND_RESPONSIBILITY,
            ).events
        )
        record = self._sentinels.trigger(
            bag_no=chain.bag_no,
            stage_seq=outcome.seq,
            stage=outcome.stage,
            channel_id=channel.channel_id,
            dept=channel.dept,
            reason=(
                f"责任通道不可达：{channel.label}（{outcome.reason}）"
            ),
            at=moment,
            failure_count=channel.failure_count,
        )
        if record is None:
            return events
        already = any(
            getattr(event, "kind", "") == "sentinel.triggered"
            and getattr(event, "bag_no", "") == chain.bag_no
            for event in events
        )
        if already:
            return events
        events.append(
            sentinel_triggered_event(
                chain.bag_no,
                at=moment,
                seq=outcome.seq,
                stage=outcome.stage,
                channel_id=channel.channel_id,
                dept=channel.dept,
                reason=record.reason,
                failure_count=channel.failure_count,
            )
        )
        return events

    # -- 接线点二：写回 ----------------------------------------------------

    def note_stage_advanced(
        self,
        chain: BagChain,
        *,
        at: datetime | None = None,
        subject: str = "",
    ) -> WritebackRecord | None:
        """链进入输后管理（或不良反应分支）时触发一次写回。

        * 链上**没有**不良反应 → 写**输后管理**记录；
        * 链上**有**不良反应 → 写**不良反应**记录，**取代**输后管理记录
          （两条不并列：同一袋次同一环节只写一条）。

        同一袋次同一类型重复触发时返回 ``None``——不重复发请求。
        """
        moment = at or datetime.now()
        writeback_type = self._writeback_type(chain)
        if not writeback_type:
            return None

        idempotency_key = idempotency_key_for(chain.bag_no, writeback_type)
        pending = self._writebacks.begin(
            chain.bag_no,
            writeback_type,
            at=moment,
            idempotency_key=idempotency_key,
        )
        if pending is None:
            return None

        # 报文怎么拼、幂等键怎么算、留什么痕，都在写回客户端里（字段规范是
        # 那里的真源）。**报文不合规也是一次看得见的失败**——链因此进不了
        # 已闭环，失败原因里点名缺哪个字段。
        result = self._writeback_client.write_or_report(
            chain, writeback_type, at=moment
        )
        settled = self._writebacks.settle(
            chain.bag_no,
            writeback_type,
            result.outcome,
            request_body_hash=result.request_body_hash,
            started_at=result.trace.started_at,
        )
        if not settled.written:
            # **写回失败不能丢**：进待办队列。超时与 5xx 按指数退避重试；
            # 4xx 字段校验失败直接判失败（同一报文重试没有意义）。
            self._enqueue_failed_writeback(chain, writeback_type, result, at=moment)
        return settled

    def _enqueue_failed_writeback(
        self,
        chain: BagChain,
        writeback_type: str,
        result: Any,
        *,
        at: datetime,
    ) -> PendingWritebackItem | None:
        """把一次失败的写回接进待办队列。

        **为什么这一步不能省**：写回失败如果只是记一笔日志，这条链就永远
        欠着一次写回，而链已经走到输后管理、屏上看着「快闭环了」——审核岗
        看不出它欠账，病案里却永远缺这条记录。进队列 = 欠账看得见、可重试、
        可对账。
        """
        failure = result.outcome.failure
        if failure is None:
            return None
        node = chain.stages[-1] if chain.stages else None
        stage = node.stage if node is not None else ""
        dept = ""
        if node is not None and node.responsible is not None:
            dept = node.responsible.dept
        if not dept:
            dept = chain.request.requesting_dept
        return self._pending_queue.enqueue(
            bag_no=chain.bag_no,
            writeback_type=writeback_type,
            idempotency_key=result.idempotency_key,
            payload=result.payload,
            failure=failure,
            request_body_hash=result.request_body_hash,
            stage=stage,
            dept=dept,
            at=at,
        )

    def retry_pending_writebacks(
        self, *, at: datetime | None = None
    ) -> list[PendingWritebackItem]:
        """退避重试：**到点该重发的那几条**（常驻巡检的固定动作）。

        重发的是队列里存下的**同一份报文**，不是按现在的链重拼一份——
        链可能已经往前走，重拼出来的不是同一条记录。幂等键照旧带在请求头
        里，对端据此判重，重发不会长出第二份记录。

        重试结论照旧**留痕**：成功的销账并把链的闭环口径放开；失败的记次
        数、按 2 的幂次把下一次时间往后推；次数用尽转人工处理队列；4xx
        字段校验失败直接判失败，不再自动重试。
        """
        moment = at or datetime.now()
        # 先把落库里的待办读回来：床旁投递监听是**另一个进程**，它也往同一
        # 张待办表里写。那一笔欠账若只有内存里那份知道，就永远轮不到重试。
        self._pending_queue.load_from_store()
        settled: list[PendingWritebackItem] = []
        for item in self._pending_queue.due(moment):
            result = self._writeback_client.replay_or_report(
                item.bag_no,
                item.writeback_type,
                item.payload,
                at=moment,
            )
            if result.outcome.written:
                self._pending_queue.resolve_written(
                    item.bag_no,
                    item.writeback_type,
                    at=moment,
                    target_resource_id=result.target_resource_id,
                )
                # 写回台账同步销账：闭环口径读的是台账，不是队列
                self._writebacks.settle(
                    item.bag_no,
                    item.writeback_type,
                    result.outcome,
                    request_body_hash=result.request_body_hash,
                    started_at=result.trace.started_at,
                )
                updated = (
                    self._pending_queue.get(item.bag_no, item.writeback_type) or item
                )
                settled.append(updated)
                self._emit(
                    writeback_retried_event(
                        item.bag_no,
                        at=moment,
                        writeback_type=item.writeback_type,
                        ok=True,
                        status=updated.status,
                        retry_count=updated.retry_count,
                        target_resource_id=result.target_resource_id,
                        subject=item.dept,
                        subject_dept=item.dept,
                    )
                )
                continue
            failure = result.outcome.failure
            if failure is None:
                continue
            updated = self._pending_queue.record_retry(item, failure, at=moment)
            settled.append(updated)
            self._emit(
                writeback_retried_event(
                    item.bag_no,
                    at=moment,
                    writeback_type=item.writeback_type,
                    ok=False,
                    status=updated.status,
                    retry_count=updated.retry_count,
                    error=failure.code,
                    reason=failure.reason,
                    next_retry_at=_iso(updated.next_retry_at),
                    subject=item.dept,
                    subject_dept=item.dept,
                )
            )
        return settled

    # -- 人工处理队列的入口：人工重放 ---------------------------------------

    def replay_writeback_now(
        self,
        bag_no: str,
        writeback_type: str = "",
        *,
        subject: str = "",
        reason: str = "",
        at: datetime | None = None,
        requeue_only: bool = False,
    ) -> dict[str, Any]:
        """人工触发一次写回重放（人工处理队列与对账清单的处置入口）。

        自动退避重试用尽后，欠账转**人工处理队列**——到这一步就该由人接手
        了：人可能刚修好报文、可能刚换了可用地址、也可能刚跟对端核完账。
        本方法给这条人工路径一个**能按下去的按钮**：

        * 先把队列项**重新排队**（:meth:`PendingWritebackQueue.reopen`：
          重试次数归零、下次重试时间重新起算）；
        * ``requeue_only=False``（默认）时**当场重发**同一份报文——
          幂等键照旧，对端据此判重，**不会长出第二份记录**；
        * 成功则销账并把写回台账结清（**闭环口径读的是台账**，这一步之后
          那条链才具备进「已闭环」的资格）；失败则按失败类型记账，退避
          时钟继续走。

        **不改链状态**：链要不要进「已闭环」由主链的推进路径决定，这里
        只把写回这件事做掉。对账清单说「重放写回」，指的就是这一步。

        返回值是**结论**，不是异常：找不到欠账、报文已写回过、对端拒收，
        各自给一个能读懂的结果与处置办法，不抛栈给调用方。
        """
        moment = at or datetime.now()
        # 待办表是**另一个进程**也在写的：先把落库里的欠账读回来。
        self._pending_queue.load_from_store()

        if not writeback_type:
            owed = self._pending_queue.owed_items()
            for item in owed:
                if item.bag_no == bag_no:
                    writeback_type = item.writeback_type
                    break
        if not writeback_type:
            # 待办里没有这一袋的欠账：**链上写回过、但病历里那条记录没了**
            # （日对账清单里的「链已闭环但 EMR 无记录」）走另一条路——按链
            # 重拼一份报文再发。
            return self._replay_from_chain(
                bag_no,
                "",
                subject=subject,
                reason=reason,
                at=moment,
            )

        item = self._pending_queue.get(bag_no, writeback_type)
        if item is None:
            # 没有待办欠账，还有第二种可能：**链上写回过，但病历里那条记录
            # 没了**（日对账清单里的「链已闭环但 EMR 无记录」）。这一种没有
            # 待办可重放，**按链重拼一份报文**再发——幂等键照旧，对端据此
            # 判重，不会长出第二份。
            return self._replay_from_chain(
                bag_no,
                writeback_type,
                subject=subject,
                reason=reason,
                at=moment,
            )

        # 重新排队：重试次数归零，退避时钟重新起算。
        reopened = self._pending_queue.reopen(bag_no, writeback_type, at=moment)
        if reopened is None:
            return {
                "ok": False,
                "code": "E_WRITEBACK_NO_PENDING",
                "bag_no": bag_no,
                "writeback_type": writeback_type,
                "message": f"袋 {bag_no} 的「{writeback_type}」欠账重新排队失败",
                "disposition": "查待办表是否被并发改动",
            }

        if requeue_only:
            return {
                "ok": True,
                "code": "",
                "bag_no": bag_no,
                "writeback_type": writeback_type,
                "replayed": False,
                "requeued": True,
                "status": reopened.status,
                "retry_count": reopened.retry_count,
                "next_retry_at": _iso(reopened.next_retry_at),
                "idempotency_key": reopened.idempotency_key,
                "subject": subject,
                "reason": reason,
                "message": (
                    f"袋 {bag_no} 的「{writeback_type}」写回已重新排队，"
                    "等常驻巡检按退避节奏重发"
                ),
            }

        result = self._writeback_client.replay_or_report(
            bag_no,
            writeback_type,
            reopened.payload,
            at=moment,
        )
        if result.outcome.written:
            self._pending_queue.resolve_written(
                bag_no,
                writeback_type,
                at=moment,
                target_resource_id=result.target_resource_id,
            )
            self._writebacks.settle(
                bag_no,
                writeback_type,
                result.outcome,
                request_body_hash=result.request_body_hash,
                started_at=result.trace.started_at,
            )
            settled = (
                self._pending_queue.get(bag_no, writeback_type) or reopened
            )
            self._emit(
                writeback_retried_event(
                    bag_no,
                    at=moment,
                    writeback_type=writeback_type,
                    ok=True,
                    status=settled.status,
                    retry_count=settled.retry_count,
                    target_resource_id=result.target_resource_id,
                    subject=subject or reopened.dept,
                    subject_dept=reopened.dept,
                )
            )
            return {
                "ok": True,
                "code": "",
                "bag_no": bag_no,
                "writeback_type": writeback_type,
                "replayed": True,
                "requeued": False,
                "status": settled.status,
                "retry_count": settled.retry_count,
                "target_resource_id": result.target_resource_id,
                "idempotency_key": reopened.idempotency_key,
                "subject": subject,
                "reason": reason,
                "message": (
                    f"袋 {bag_no} 的「{writeback_type}」写回已重放成功"
                    f"（目标资源 {result.target_resource_id}）"
                    "——闭环口径已放开，链推进由主链路径决定"
                ),
            }

        failure = result.outcome.failure
        updated = (
            self._pending_queue.record_retry(reopened, failure, at=moment)
            if failure is not None
            else reopened
        )
        self._emit(
            writeback_retried_event(
                bag_no,
                at=moment,
                writeback_type=writeback_type,
                ok=False,
                status=updated.status,
                retry_count=updated.retry_count,
                error=failure.code if failure is not None else "E_OUTBOUND_UNKNOWN",
                reason=failure.reason if failure is not None else "",
                next_retry_at=_iso(updated.next_retry_at),
                subject=subject or reopened.dept,
                subject_dept=reopened.dept,
            )
        )
        return {
            "ok": False,
            "code": failure.code if failure is not None else "E_OUTBOUND_UNKNOWN",
            "bag_no": bag_no,
            "writeback_type": writeback_type,
            "replayed": True,
            "requeued": False,
            "status": updated.status,
            "retry_count": updated.retry_count,
            "next_retry_at": _iso(updated.next_retry_at),
            "idempotency_key": reopened.idempotency_key,
            "subject": subject,
            "reason": reason,
            "message": (
                f"袋 {bag_no} 的「{writeback_type}」重放仍失败："
                f"{failure.reason if failure is not None else '未知原因'}"
            ),
            "disposition": (
                failure.disposition if failure is not None else "查对端返回与网络"
            ),
        }

    def _written_writeback_type(self, bag_no: str) -> str:
        """这条袋**曾经写回成功过**吗？是哪一种记录？

        **凭据在事件链里，不在写回台账里**：写回台账是进程内的投影，命令
        行另起一个进程时它是空的；事件链是落库的，**重启一次还在**。

        只认 ``ok=true`` 的写回事件——失败的那次不算「写过」。
        """
        if self._store is None:
            return ""
        try:
            events = self._store.events_after(0, limit=100000)
        except Exception:  # pragma: no cover - 落库口异常的兜底
            return ""
        for event in events:
            if event.bag_no != bag_no:
                continue
            if event.kind not in (KIND_WRITEBACK, KIND_WRITEBACK_RETRIED):
                continue
            detail = dict(event.detail or {})
            if not detail.get("ok"):
                continue
            written_type = str(detail.get("writeback_type") or "")
            if written_type:
                return written_type
        return ""

    def _replay_from_chain(
        self,
        bag_no: str,
        writeback_type: str,
        *,
        subject: str,
        reason: str,
        at: datetime,
    ) -> dict[str, Any]:
        """没有待办欠账时：**按链重拼一份报文**再发。

        这是日对账清单里「链已闭环但 EMR 无记录」那一条的处置动作：链上写回
        成功过（台账里写着），但病历里那条记录没了。没有待办可重放，就按链
        现在的内容重拼一份发过去——**幂等键照旧**（袋号 + 写回类型），对端
        据此判重，**不会长出第二份记录**。

        与「重发队列里存下的那一份」的区别要说清楚：队列那份是**逐字节
        相同**的报文；这里这一份是**按链重拼**的，链若已往前走，内容可能与
        首次发出的略有出入（如写入时刻）。对端按幂等键判重，收到的仍是同一
        条记录。
        """
        chain = self._chain_for(bag_no)
        if chain is None:
            return {
                "ok": False,
                "code": "E_WRITEBACK_NO_PENDING",
                "bag_no": bag_no,
                "writeback_type": writeback_type,
                "message": (
                    f"袋 {bag_no} 既没有待重放的写回欠账，也找不到这条链"
                ),
                "disposition": (
                    "先查写回台账与链状态表，确认这条链在不在、写过没有"
                ),
            }

        if not writeback_type:
            written_type = self._written_writeback_type(bag_no)
            if written_type:
                writeback_type = written_type
        if not writeback_type:
            return {
                "ok": False,
                "code": "E_WRITEBACK_NO_PENDING",
                "bag_no": bag_no,
                "writeback_type": "",
                "message": (
                    f"袋 {bag_no} 这条链上没有写过回记录，无从重放"
                ),
                "disposition": (
                    "先查写回台账与链状态表，确认这条链在不在、写过没有"
                ),
            }

        try:
            payload = self.build_writeback_body(
                chain, writeback_type, at=at
            )
        except Exception as exc:  # 报文不合规 → 一次看得见的失败
            return {
                "ok": False,
                "code": "E_WRITEBACK_FIELD_MISSING",
                "bag_no": bag_no,
                "writeback_type": writeback_type,
                "message": f"袋 {bag_no} 的写回报文拼不出来：{exc}",
                "disposition": "按报文里点名的字段补齐源头记录后重发",
            }

        result = self._writeback_client.replay(
            bag_no, writeback_type, payload, at=at
        )
        if result.outcome.written:
            self._writebacks.settle(
                bag_no,
                writeback_type,
                result.outcome,
                request_body_hash=result.request_body_hash,
                started_at=result.trace.started_at,
            )
            self._emit(
                writeback_retried_event(
                    bag_no,
                    at=at,
                    writeback_type=writeback_type,
                    ok=True,
                    status=PENDING_STATUS_WRITTEN,
                    retry_count=0,
                    target_resource_id=result.target_resource_id,
                    subject=subject or chain.request.requesting_dept,
                    subject_dept=chain.request.requesting_dept,
                )
            )
            return {
                "ok": True,
                "code": "",
                "bag_no": bag_no,
                "writeback_type": writeback_type,
                "replayed": True,
                "requeued": False,
                "status": PENDING_STATUS_WRITTEN,
                "retry_count": 0,
                "target_resource_id": result.target_resource_id,
                "idempotency_key": result.idempotency_key,
                "subject": subject,
                "reason": reason,
                "message": (
                    f"袋 {bag_no} 的「{writeback_type}」写回已重放成功"
                    f"（目标资源 {result.target_resource_id}）"
                    "——对账清单里的这一条应当在下一次对账时消失"
                ),
            }

        failure = result.outcome.failure
        return {
            "ok": False,
            "code": failure.code if failure is not None else "E_OUTBOUND_UNKNOWN",
            "bag_no": bag_no,
            "writeback_type": writeback_type,
            "replayed": True,
            "requeued": False,
            "status": "",
            "retry_count": 0,
            "idempotency_key": result.idempotency_key,
            "subject": subject,
            "reason": reason,
            "message": (
                f"袋 {bag_no} 的「{writeback_type}」重放仍失败："
                f"{failure.reason if failure is not None else '未知原因'}"
            ),
            "disposition": (
                failure.disposition if failure is not None else "查对端返回与网络"
            ),
        }

    def _emit(self, event: Any) -> None:
        """把一条事件落进事件流（落库口缺席时只留在内存里）。

        重试结论**必须留痕**：一条欠账重试了几次、什么时候转的人工，都得
        能事后查——否则「为什么这条链还欠着写回」没人答得上。
        """
        if self._store is None:
            return
        try:
            self._store.append_event(event)
        except Exception:  # pragma: no cover - 落库口异常的兜底
            pass

    def _writeback_type(self, chain: BagChain) -> str:
        """这一条链现在该写哪种记录。空串表示**还不到写回的时候**。"""
        adverse = chain.adverse_event
        has_adverse = bool(adverse.event_type.strip() or adverse.occurred_at)
        if chain.state is StageState.ADVERSE_HANDLING:
            return WRITEBACK_TYPE_ADVERSE
        if chain.state is StageState.POST_MANAGED:
            return WRITEBACK_TYPE_ADVERSE if has_adverse else WRITEBACK_TYPE_POST
        return ""

    def build_writeback_request(
        self,
        chain: BagChain,
        writeback_type: str,
        *,
        at: datetime,
    ) -> OutboundRequest:
        """拼出写回请求。

        **报文与请求头都由写回客户端生成**（字段规范、幂等键与凭据头的真源
        在 :mod:`blood_audit.writeback.emr`）：报文里**只有业务记录与结论**
        ——袋号、申请单号、申请科室、环节时间线、观察条目、处置结论。
        **不含患者姓名与住院号**，连 ``patient_ref`` 都不带（它是住院号后四位
        加哈希，带出去等于带出去住院号片段）。
        """
        return self._writeback_client.build_request(
            chain, writeback_type, at=at
        )

    def build_writeback_body(
        self,
        chain: BagChain,
        writeback_type: str,
        *,
        at: datetime,
    ) -> dict[str, Any]:
        """写回报文本体（不含任何患者标识）。

        由**字段规范**生成：规范里没有的键不会出现，规范里写了的键一定在。
        """
        return self._writeback_client.build_payload(
            chain, writeback_type, at=at
        )

    # -- 接线点三：闭环口径 ------------------------------------------------

    def settle_closure(
        self,
        chain: BagChain,
        *,
        at: datetime | None = None,
    ) -> ClosureDecision:
        """这条链能不能置「已闭环」。

        **「已回写 EMR」才算闭环，仅在屏上亮过不算。** 回写没成功（失败、
        还在排队、压根没触发），链都**不许**进已闭环。
        """
        moment = at or datetime.now()
        record = self._writebacks.latest(chain.bag_no)
        if record is not None and record.written:
            return ClosureDecision(
                allowed=True,
                reason=f"已回写（{record.writeback_type}）",
                code="",
                writeback_type=record.writeback_type,
                status=record.status,
            )
        if record is None:
            reason = "尚未触发写回，链不进已闭环"
        else:
            reason = (
                f"写回未成功（{record.writeback_type} · {record.status}）："
                f"{record.reason or record.error}；{record.disposition}"
            )
        return ClosureDecision(
            allowed=False,
            reason=reason,
            code="E_WRITEBACK_PENDING",
            writeback_type=record.writeback_type if record else "",
            status=record.status if record else "",
        )

    # -- 主路径入口 --------------------------------------------------------

    # -- 接线点四：认领租约（第七条任务）------------------------------------

    def renew_claim(
        self,
        bag_no: str,
        staff_id: str,
        *,
        at: datetime | None = None,
    ) -> LeaseOutcome:
        """续租（心跳）：责任方处理中按周期续一次。

        **续租失败即视为失联**——租约已过期时结论带 ``lost_contact=True``，
        调用方（受理台的巡检）据此触发回收。

        **续租成功即视为通道恢复**：心跳回了，说明这条责任通道的工作站又通了。
        这条信号交给探针——探针据此解除哨兵，把受影响的袋次重新纳入派发队列
        （**恢复自愈**不靠人记得点一下）。
        """
        moment = at or datetime.now()
        outcome = self._dispatcher.renew(bag_no, staff_id, at=moment)
        if outcome.ok:
            claim = self._dispatcher.holder(bag_no)
            channel_id = str(getattr(claim, "channel_id", "") or "")
            if channel_id:
                self.probe_channel(
                    channel_id, ok=True, at=moment, reason="心跳续租成功"
                )
        return outcome

    def track(self, chain: BagChain) -> BagChain:
        """登记一条在途链（受理台用来巡检租约到期）。"""
        with self._live_lock:
            self._live[chain.bag_no] = chain
        return chain

    def release_claim(
        self,
        bag_no: str,
        staff_id: str,
        *,
        reason: str = "",
        at: datetime | None = None,
    ) -> bool:
        """释放这一环的认领，并**把留痕落库**。

        * 只有当前持有人能释放自己的认领（不是持有人 → 拒）；
        * 释放后事件链上多一条 ``claim.released``，带前一责任人工号、租约时长
          与释放原因——事后查得到这一环在谁手上待过、多久、为什么换人。

        落库这一步不能省：事件链是**审计凭据**，只在内存里留痕等于没留。
        """
        moment = at or datetime.now()
        chain = self.live_chain(bag_no)
        claim = self._dispatcher.holder(bag_no)
        if claim is not None and claim.staff_id != staff_id:
            raise LeaseError(
                f"本环由 {claim.dept}·{claim.staff_id} 认领，{staff_id} 不能释放",
                code="E_LEASE_NOT_HOLDER",
                field_path=f"chain.bag_no={bag_no}/claim.staff_id",
                value=staff_id,
                source=claim.source_anchor,
            )
        released = self._dispatcher.release(
            bag_no,
            reason=reason or "责任方主动释放",
            chain=chain,
            at=moment,
        )
        if released and chain is not None and self._store is not None:
            self._store.save_chain(chain, at=moment)
        return released
        with self._live_lock:
            self._live[chain.bag_no] = chain
        return chain

    def forget(self, bag_no: str) -> None:
        """链已闭环或作废：从巡检名单里摘掉。"""
        with self._live_lock:
            self._live.pop(bag_no, None)

    def live_chains(self) -> list[BagChain]:
        """当前在途的活链（巡检名单）。"""
        with self._live_lock:
            return list(self._live.values())

    def live_chain(self, bag_no: str) -> BagChain | None:
        """按袋号取一条活链（没有则 ``None``）。"""
        with self._live_lock:
            return self._live.get(bag_no)

    def claim_lease(self, bag_no: str) -> dict[str, Any] | None:
        """这条链当前的认领与租约（屏上「谁接了、还剩多久」那一格）。"""
        claim = self._dispatcher.holder(bag_no)
        if claim is None:
            return None
        return claim.to_dict()

    def sweep_expired_leases(
        self,
        chains: Sequence[BagChain],
        *,
        at: datetime | None = None,
    ) -> list[Any]:
        """巡检在途袋次，把**租约已到期**的认领收回来。

        回收做三件事，一件都不少：

        1. **释放认领**——棒回到待认领，**立刻交兜底路由接手**（备份人 → 同梯队
           → 输血科值班岗，见第 24 条）；
        2. **事件链留痕**——「责任人失联」，带前一责任人工号、租约时长与原因；
        3. **回流事件上屏**——受理台那一行当场标红，现场立刻知道这一环没人管。

        **租约没到期就不动**——宁可让人多占一会儿，也不把还在干活的人的棒抢走。
        """
        moment = at or datetime.now()
        events: list[Any] = []
        for chain in chains:
            outcome = self._dispatcher.reclaim_expired(chain, at=moment)
            if outcome is None:
                continue
            event = self._lease_expired_event(chain, outcome, at=moment)
            # 责任人失联 → 这一环又没人接了：**立刻走兜底路由**，不把棒晾在
            # 「待认领」上等人来问。刚失联的那个人被排除——不能把棒原样退回。
            fallback_events = self.fallback_route(
                chain,
                outcome.seq,
                at=moment,
                exclude_staff_ids=[outcome.staff_id] if outcome.staff_id else None,
            )
            chain_events = [event, *fallback_events]
            events.extend(chain_events)
            self._persist(chain, chain_events, at=moment)
        return events

    def _lease_expired_event(
        self,
        chain: BagChain,
        outcome: LeaseOutcome,
        *,
        at: datetime,
    ) -> Any:
        """租约回收的回流事件（屏上据此标红）。"""
        claim = self._dispatcher.reclaimed(chain.bag_no)
        return claim_lease_expired_event(
            chain.bag_no,
            at=at,
            seq=outcome.seq,
            stage=claim.stage if claim else "",
            previous_staff_id=outcome.staff_id,
            previous_dept=outcome.dept,
            channel_id=claim.channel_id if claim else "",
            lease_seconds=outcome.lease_seconds,
            expires_at=outcome.expires_at,
            renew_count=outcome.renew_count,
            reason=outcome.reason,
            fallback_required=outcome.fallback_required,
            fallback_reason=outcome.fallback_reason,
        )

    # -- 接线点四：漏环判定 -------------------------------------------------

    def judge_missed_stages(
        self,
        chain: BagChain,
        *,
        at: datetime | None = None,
        resolver: Any | None = None,
    ) -> MissedVerdict:
        """判这条链超了哪些环，并把新判出来的漏环推上屏。

        漏环判定内核（:func:`blood_audit.chain.deadline.judge_missed`）负责
        「判」：按环节时限算完成时刻、超了时就算漏环、按责任方归属到科室与
        当班人、急救袋次单列统计。

        本方法负责「接」：把内核新判出来的漏环转成回流事件
        （``missed.ring``）、落库、交给受理台。**同一条链的同一环节只判
        一次**——常驻巡检每分钟跑一次，不去重的话告警会按分钟刷屏。
        """
        moment = at or datetime.now()
        verdict = judge_missed(
            chain,
            self._machine.config_for(chain),
            now=moment,
            resolver=resolver,
            registry=self._machine.registry,
        )
        if not verdict.emitted:
            return verdict
        emitted_seqs = {record.detail.get("seq") for record in verdict.emitted}
        events = [
            missed_ring_event(
                chain.bag_no,
                at=moment,
                seq=item.seq,
                stage=item.stage,
                dept=item.dept,
                staff_id=item.staff_id,
                overdue_seconds=item.overdue_seconds,
                deadline_minutes=item.deadline_minutes,
                config_version=item.config_version,
                emergency=item.emergency,
            )
            for item in verdict.missed
            if item.seq in emitted_seqs
        ]
        self._persist(chain, events, at=moment)
        # 漏环判出来就**开升级**：告警发出去没人管不是结束，是要往上找。
        # 升级请求带漏环详情（环节 / 责任科室 / 已超时时长 / 时限依据）。
        for item in verdict.missed:
            if item.seq not in emitted_seqs:
                continue
            escalation_events = self.open_escalation(
                chain,
                item.seq,
                reason=(
                    f"{item.stage}超时 {item.overdue_minutes} 分钟未回传"
                    f"（时限 {item.deadline_minutes} 分钟，依据 {item.config_version}）"
                ),
                dept=item.dept,
                missed={
                    "stage": item.stage,
                    "seq": item.seq,
                    "dept": item.dept,
                    "staff_id": item.staff_id,
                    "staff_unassigned": item.staff_unassigned,
                    "overdue_seconds": item.overdue_seconds,
                    "overdue_minutes": item.overdue_minutes,
                    "deadline_minutes": item.deadline_minutes,
                    "config_version": item.config_version,
                    "emergency": item.emergency,
                    "source_anchor": item.source_anchor,
                },
                at=moment,
            )
            if escalation_events:
                events.extend(escalation_events)
                self._persist(chain, escalation_events, at=moment)
            # 告警**真的发出去**（出站 ⑤）：屏上标红不等于责任科室知道了。
            # 漏环与超时告警发到院内消息群，带袋号 / 环节 / 责任科室 / 超时
            # 时长与受理台链接；限频合并、失败可见都在出站层处理。
            escalation_id = ""
            for event in escalation_events:
                detail = getattr(event, "detail", None) or {}
                if isinstance(detail, dict) and detail.get("escalation_id"):
                    escalation_id = str(detail["escalation_id"])
                    break
            notify_events = self.notify_missed(
                chain, item, at=moment, escalation_id=escalation_id
            )
            if notify_events:
                events.extend(notify_events)
        return verdict

    def sweep_missed_stages(
        self,
        chains: Sequence[BagChain],
        *,
        at: datetime | None = None,
        resolver: Any | None = None,
    ) -> list[MissedVerdict]:
        """巡检在途袋次，把**超了时**的环节判成漏环。

        与租约巡检是同一件事的两面：租约管「领了活的人还在不在」，漏环管
        「这一环到底有没有按时做完」。两个巡检都在常驻服务里跑。

        只返回**新判出**漏环的链（``verdict.emitted`` 非空的那些）——已经
        判过的不会重复上屏。
        """
        moment = at or datetime.now()
        verdicts: list[MissedVerdict] = []
        for chain in chains:
            verdict = self.judge_missed_stages(chain, at=moment, resolver=resolver)
            if verdict.emitted:
                verdicts.append(verdict)
        return verdicts

    def dispatch_and_watch(
        self,
        chain: BagChain,
        seq: int,
        *,
        at: datetime | None = None,
    ) -> tuple[DispatchOutcome, list[Any]]:
        """把棒派出去，并顺手看一眼要不要置哨兵、要不要走兜底。

        受理台与床旁回传都走这一处——派发、哨兵判定与兜底只有一份实现，不会
        出现「受理那条路查了哨兵、床旁那条路没查」的口径分裂。
        """
        moment = at or datetime.now()
        self.refresh_duty(moment)
        outcome = self._dispatcher.dispatch(chain, seq, at=moment)
        events = self.note_dispatch(chain, outcome, at=moment)
        if outcome.fallback_required:
            fallback_events = self.fallback_route(chain, seq, at=moment)
            events.extend(fallback_events)
            summary = chain.fields.get("fallback")
            if isinstance(summary, dict):
                outcome.fallback = dict(summary)
        return outcome, events

    # -- 接线点五：兜底路由（找不到责任人时的例外处置）--------------------

    def fallback_route(
        self,
        chain: BagChain,
        seq: int,
        *,
        at: datetime | None = None,
        exclude_staff_ids: Sequence[str] | None = None,
    ) -> list[Any]:
        """没人可派时走兜底阶梯。

        返回的是**回流事件**（上屏用）：每一跳一条
        ``route.fallback_attempt``、兜底成功一条 ``route.fallback_dispatched``、
        升级一条 ``route.fallback_escalated``。兜底层的每跳细节同时写进链上
        的事件链（审计凭据），两处同源。

        ``exclude_staff_ids`` 是**刚刚失联的人**——租约到期被回收后不能再把棒
        递回他手上，那不是兜底，那是原样退回。

        **链不被阻塞**：兜底走完仍无人认领，这一环在总览上仍是「待认领」，
        但看得见已尝试的跳数与等待时长——兜底不是把人派给旁岗，是把「找不到
        人」变成一条看得见的例外。
        """
        if self._fallback is None:
            return []
        moment = at or datetime.now()
        outcome = self._fallback.route(
            chain, seq, at=moment, exclude_staff_ids=exclude_staff_ids
        )
        self._record_fallback_state(chain, outcome, at=moment)
        events = self._fallback_events(chain, outcome, at=moment)
        return events

    def _fallback_events(
        self, chain: BagChain, outcome: FallbackOutcome, *, at: datetime
    ) -> list[Any]:
        """兜底结论 → 回流事件。"""
        events: list[Any] = []
        for hop in outcome.hops:
            events.append(
                fallback_attempt_event(
                    chain.bag_no,
                    at=hop.at or at,
                    hop=hop.hop,
                    kind=hop.kind,
                    label=hop.label,
                    dept=hop.dept,
                    role=hop.role,
                    staff_id=hop.staff_id,
                    outcome=hop.outcome,
                    reason=hop.reason,
                    channel_id=hop.channel_id,
                    shift=hop.shift,
                    code=hop.code,
                )
            )
        if outcome.dispatched and outcome.decision is not None:
            granted = next(
                (hop for hop in outcome.hops if hop.outcome == "granted"), None
            )
            events.append(
                fallback_dispatched_event(
                    chain.bag_no,
                    at=at,
                    hop=granted.hop if granted else 0,
                    kind=granted.kind if granted else "",
                    label=granted.label if granted else "",
                    dept=outcome.decision.dept,
                    role=outcome.decision.role,
                    staff_id=outcome.decision.staff_id,
                    seq=outcome.seq,
                    stage=outcome.stage,
                    channel_id=outcome.decision.channel_id,
                    shift=outcome.decision.shift,
                )
            )
        if outcome.escalation_required:
            events.append(
                fallback_escalated_event(
                    chain.bag_no,
                    at=at,
                    level=int(outcome.escalation.get("level") or 1),
                    hop_count=outcome.escalation.get("hop_count")
                    or outcome.attempted_hops,
                    reason=str(outcome.escalation.get("reason") or outcome.reason),
                    stage=outcome.stage,
                    dept=chain.request.requesting_dept,
                    attempted=outcome.escalation.get("attempted") or [],
                )
            )
        return events

    def _record_fallback_state(
        self, chain: BagChain, outcome: FallbackOutcome, *, at: datetime
    ) -> None:
        """把兜底状态落到链上（落库后总览与导出物都看得见）。

        存在 ``chain.fields["fallback"]`` 里——那是袋链的持久化载荷，总览表
        的「状态」列直接读它。**不含患者标识**：袋号与工号都不是患者信息。
        """
        chain.fields["fallback"] = {
            "status": outcome.status,
            "seq": outcome.seq,
            "stage": outcome.stage,
            "attempted_hops": outcome.attempted_hops,
            "failed_hops": outcome.failed_hops,
            "hops": [hop.to_dict() for hop in outcome.hops],
            "escalation_required": outcome.escalation_required,
            "escalation_level": int(outcome.escalation.get("level") or 0),
            "waiting_since": (
                outcome.waiting_since.isoformat(sep=" ")
                if outcome.waiting_since
                else ""
            ),
            "waiting_seconds": outcome.waiting_seconds,
            "route_config_version": outcome.route_config_version,
            "duty_version": outcome.duty_version,
            "fallback_config_version": outcome.fallback_config_version,
            "updated_at": at.isoformat(sep=" "),
        }

    def refresh_duty(self, at: datetime) -> list[dict[str, Any]]:
        """按当前时刻刷新值班表（在班的人在线，下班的离线）。

        **只动排班，不动哨兵**：通道不可达是故障，刷多少次值班表都不会让它
        恢复。没接值班表时是空操作。
        """
        if self._duty is None:
            return []
        return self._duty.refresh_registry(self._registry, at)

    def advance(
        self,
        chain: BagChain,
        seq: int,
        *,
        at: datetime | None = None,
        subject: str = "",
        source_anchor: str = "",
        staff_id: str = "",
    ) -> AdvanceReport:
        """推进一环，并把三个接线点串起来。

        顺序：**先验认领 → 再查闭环口径 → 再推进 → 再派发 → 再看要不要写回**。
        闭环口径放在最前面，是因为「回写没成不许闭环」是硬红线——链一旦进了
        已闭环，后面再发现回写没成功，状态就改不回来了（事件链只增不改）。

        ``staff_id`` 传了就**验明正身**：只有当前持认领租约的人能写这一环。
        租约一过期回收，原责任人的写入当场被拒——棒已经不在他手上了，他再
        提交就是替别人签字。不传（床旁投递表这种「不是某个人的动作」）则跳过
        这一道。
        """
        moment = at or datetime.now()
        spec = self._machine.spec(seq)

        if staff_id:
            current_seq = chain.stages[-1].seq if chain.stages else seq
            self._dispatcher.require_holder(
                chain.bag_no, staff_id, seq=current_seq, at=moment
            )

        if spec.state is StageState.CLOSED:
            decision = self.settle_closure(chain, at=moment)
            if not decision.allowed:
                self._hold_for_writeback(chain, spec, decision, at=moment, subject=subject)
                return AdvanceReport(
                    bag_no=chain.bag_no,
                    seq=seq,
                    stage=spec.stage,
                    status="blocked",
                    code=decision.code,
                    reason=decision.reason,
                    state=chain.state.value,
                )

        # 跨段口径仲裁：**这一环的两套记录跨在发血时间两侧时，这一环不推进**，
        # 挂起等人裁定。别的环节的冲突不挡这一环——挡的是它自己那一环。
        arbitration = self.arbitrate_chain(chain, at=moment, subject=subject)
        blocking = [item for item in arbitration.requests if item.stage == spec.stage]
        if blocking:
            reason = "；".join(
                f"{item.label}（{item.stage}）：{item.reason}" for item in blocking
            )
            return AdvanceReport(
                bag_no=chain.bag_no,
                seq=seq,
                stage=spec.stage,
                status="held",
                code="E_ARBITRATION_PENDING",
                reason=reason,
                state=chain.state.value,
            )

        outcome = self._machine.advance(
            chain,
            seq,
            at=moment,
            subject=subject,
            source_anchor=source_anchor,
        )
        if outcome.status != "advanced":
            return AdvanceReport(
                bag_no=chain.bag_no,
                seq=outcome.seq,
                stage=outcome.stage,
                status=outcome.status,
                code=outcome.code,
                reason=outcome.reason,
                state=outcome.state.value,
            )

        events: list[Any] = []
        dispatch_outcome, dispatch_events = self.dispatch_and_watch(
            chain, seq, at=moment
        )
        events.extend(dispatch_events)

        writeback: WritebackRecord | None = None
        if self._writeback_type(chain):
            writeback = self.note_stage_advanced(chain, at=moment, subject=subject)
            if writeback is not None:
                events.append(self._writeback_event(chain, writeback, at=moment))
                pending = self._pending_queue.get(
                    chain.bag_no, writeback.writeback_type
                )
                if pending is not None:
                    events.append(
                        self._pending_writeback_event(chain, pending, at=moment)
                    )

        self._persist(chain, events, at=moment)

        return AdvanceReport(
            bag_no=chain.bag_no,
            seq=outcome.seq,
            stage=outcome.stage,
            status="advanced",
            code=outcome.code,
            reason=outcome.reason,
            state=chain.state.value,
            dispatch=dispatch_outcome,
            writeback=writeback,
            events=events,
        )

    # -- 内部件 ------------------------------------------------------------

    def _writeback_event(
        self,
        chain: BagChain,
        record: WritebackRecord,
        *,
        at: datetime,
    ) -> Any:
        """写回结果事件（前端据此把这条链标成「已回写」）。"""
        return writeback_event(
            chain.bag_no,
            at=at,
            writeback_type=record.writeback_type,
            ok=record.ok,
            target_resource_id=record.target_resource_id,
            status_code=record.status_code,
            error=record.error,
            idempotency_key=record.idempotency_key,
            subject=chain.request.requesting_dept,
            subject_dept=chain.request.requesting_dept,
        )

    def _pending_writeback_event(
        self,
        chain: BagChain,
        item: PendingWritebackItem,
        *,
        at: datetime,
    ) -> Any:
        """写回失败进待办队列的事件（欠账留痕）。"""
        return writeback_pending_event(
            chain.bag_no,
            at=at,
            writeback_type=item.writeback_type,
            status=item.status,
            error=item.last_error,
            reason=item.last_reason,
            disposition=item.last_disposition,
            retry_count=item.retry_count,
            next_retry_at=_iso(item.next_retry_at),
            retryable=item.status == PENDING_STATUS_PENDING,
            stage=item.stage,
            dept=item.dept,
            idempotency_key=item.idempotency_key,
            request_body_hash=item.request_body_hash,
            subject=chain.request.requesting_dept,
            subject_dept=chain.request.requesting_dept,
        )

    def _hold_for_writeback(
        self,
        chain: BagChain,
        spec: StageSpec,
        decision: ClosureDecision,
        *,
        at: datetime,
        subject: str,
    ) -> None:
        """回写未成功 → 链停在当前环节并标「待回写」。

        **不进已闭环**：11 个状态里没有「待回写」这一档，所以「待回写」由三样
        东西合起来表达——链仍停在输后管理、当前环节节点上写着待回写的原因、
        回写台账里那条 failed/pending 记录。审核岗在总览上看到的是「卡在
        输后管理、待回写」，而不是一条已经闭环的链。
        """
        node = chain.stages[-1] if chain.stages else None
        if node is not None:
            node.note = f"待回写：{decision.reason}"
        _append_chain_event(
            chain,
            "closure.held",
            at=at,
            subject=subject,
            field_path=spec.anchor(self._machine.version),
            detail={
                "target_seq": spec.seq,
                "target_stage": spec.stage,
                "code": decision.code,
                "reason": decision.reason,
                "writeback_type": decision.writeback_type,
                "writeback_status": decision.status,
                "config_version": self._machine.version,
            },
        )

    def _persist(self, chain: BagChain, events: Sequence[Any], *, at: datetime) -> None:
        """链状态、事件与审计记录**同事务**落库（落库口缺席时只接线不落库）。

        审计链是**只增不改**的那一份凭据：链状态与运行态事件写进去的同时，
        审计记录也写进同一个事务——不留「链推进了但审计记录丢了」的半条状态。
        """
        if self._store is None:
            return
        if self._audit_store is None:
            self._store.apply_chain(chain, list(events), at=at)
            return
        from .audit.chain_store import records_from_events

        with self._store.session() as session, session.begin():
            self._store.apply_chain(chain, list(events), at=at, session=session)
            self._audit_store.apply_transition(
                chain,
                records_from_events(list(events)),
                at=at,
                session=session,
            )


# ---------------------------------------------------------------------------
# 小工具
# ---------------------------------------------------------------------------


def _iso(value: datetime | None) -> str:
    return value.isoformat(sep=" ") if value else ""


def _stage_payload(node: Any) -> dict[str, Any]:
    """环节节点的上屏/写回形态（不带患者标识）。

    真源在写回模块（:func:`blood_audit.writeback.emr.stage_payload`）——
    上屏与写回用的是**同一份**环节形态，两边不会各写各的。
    """
    return stage_payload(node)


def _append_chain_event(
    chain: BagChain,
    kind: str,
    *,
    at: datetime,
    subject: str,
    detail: dict[str, Any],
    field_path: str = "",
) -> EventRecord:
    """往链上事件链追加一条记录（只增不改，序号连续）。"""
    payload = dict(detail)
    payload.setdefault("at", at.isoformat(sep=" "))
    digest = hashlib.sha256(
        json.dumps(payload, ensure_ascii=False, sort_keys=True).encode("utf-8")
    ).hexdigest()[:16]
    record = EventRecord(
        seq=len(chain.events) + 1,
        kind=kind,
        bag_no=chain.bag_no,
        at=at,
        subject=subject,
        source_hash=digest,
        field_path=field_path,
        detail=payload,
    )
    chain.add_event(record)
    return record


def rebuild_chain(snapshot: Any) -> BagChain:
    """从落库的链状态快照**重建**一条袋链。

    进程重启后，在途链不在内存里了，但裁定、续租这些动作还要能做——所以从
    ``chain_state`` 的载荷（``fields`` / ``stages`` / ``events``）把链原样
    装回来。重建的是**当前状态**，历史仍在审计链里。
    """
    from .ingest.normalize import normalize_chain
    from .models import ResponsibleParty, StageNode

    payload = dict(getattr(snapshot, "payload", None) or {})
    fields = dict(payload.get("fields") or {})
    chain = normalize_chain(fields, source_kind=getattr(snapshot, "source_kind", "") or "manual")
    bag_no = getattr(snapshot, "bag_no", "") or str(fields.get("bag_no") or "")
    chain.bag_no = bag_no
    chain.fields["bag_no"] = bag_no
    if getattr(snapshot, "config_version", ""):
        chain.fields.setdefault("config_version", snapshot.config_version)

    # **来源坐标**：落库的载荷里带着行号与字段行号，重建时必须装回来——否则
    # 从库里导出的审核底稿就少了「哪一行」这一半，底稿上的依据点不回原始
    # 记录。链上已有的坐标不覆盖（重建只补缺的）。
    for raw_row in payload.get("source_rows") or []:
        try:
            row_no = int(raw_row)
        except (TypeError, ValueError):
            continue
        if row_no and row_no not in chain.source_rows:
            chain.source_rows.append(row_no)
    raw_field_rows = payload.get("field_rows")
    if isinstance(raw_field_rows, Mapping):
        for field_name, row_no in raw_field_rows.items():
            try:
                chain.field_rows.setdefault(str(field_name), int(row_no))
            except (TypeError, ValueError):
                continue

    for raw in payload.get("stages") or []:
        if not isinstance(raw, dict):
            continue
        responsible = raw.get("responsible")
        party = None
        if isinstance(responsible, dict):
            party = ResponsibleParty(
                staff_id=str(responsible.get("staff_id") or ""),
                dept=str(responsible.get("dept") or ""),
                shift=str(responsible.get("shift") or ""),
            )
        chain.stages.append(
            StageNode(
                seq=int(raw.get("seq") or 0),
                stage=str(raw.get("stage") or ""),
                state=StageState(raw.get("state") or StageState.REQUESTED.value),
                responsible=party,
                started_at=_as_datetime(raw.get("started_at")),
                ended_at=_as_datetime(raw.get("ended_at")),
                due_at=_as_datetime(raw.get("due_at")),
                idempotency_key=str(raw.get("idempotency_key") or ""),
                source_anchor=str(raw.get("source_anchor") or ""),
                note=str(raw.get("note") or ""),
            )
        )
    for raw in payload.get("events") or []:
        if not isinstance(raw, dict):
            continue
        chain.events.append(
            EventRecord(
                seq=int(raw.get("seq") or 0),
                kind=str(raw.get("kind") or ""),
                bag_no=bag_no,
                at=_as_datetime(raw.get("at")) or datetime.now(),
                subject=str(raw.get("subject") or ""),
                source_hash=str(raw.get("source_hash") or ""),
                field_path=str(raw.get("field_path") or ""),
                detail=dict(raw.get("detail") or {}),
            )
        )
    return chain


def _as_datetime(value: Any) -> datetime | None:
    """把快照里的时间字符串还原成 ``datetime``（认不得就返回 ``None``）。"""
    if isinstance(value, datetime):
        return value
    text = str(value or "").strip()
    if not text:
        return None
    try:
        return datetime.fromisoformat(text)
    except ValueError:
        return None
