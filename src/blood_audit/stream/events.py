"""增量回流的事件语义：事件类型、原文锚点结构与可审计元数据。

链按环节推进时**每推进一步产出一条事件**。事件的四条硬约束：

* **有主体**：谁干的（工号 + 科室），不是「系统处理了」；
* **有时间**：事件发生的时刻，不是入库时刻；
* **有来源报文哈希**：同一份报文重复到达能被认出（去重与对账都靠它）；
* **有原文锚点**：指向原始记录的**坐标**，不抄原始值——事件链里不留患者
  姓名与住院号。

五类事件对应产品里的五件事（源产品的客户端 crate 把这条主路径上的
「分组不合并、顺序交付」落在输出流类型上；本项目自己实现并自测）：

======================  ==============================================
``request.accepted``   用血申请进链，产出受理回执
``stage.advanced``     九环节推进（哪一环、由谁、到哪一步）
``missed.ring``        漏环告警（超时未回传，责任科室是谁）
``sentinel.triggered`` 失联哨兵（责任通道不可达，链被卡在哪一环）
``sentinel.escalation`` 升级（护士长 → 输血科 → 医务科）
``writeback.result``   回写结果（写回 EMR 成没成）
======================  ==============================================

**分组不合并**的语义在这一层先落成字段：事件带一个 ``group``（默认袋号）。
同一分组内的多个事件**逐条**送达，不合并成一条——一条袋次的九环节不能被
压成「这条链推进过了」；分组只用来告诉消费方「这批事件属于同一条链」。
真正的总线（续传、背压、分组投递顺序）在增量回流任务里做厚。
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Mapping

__all__ = [
    "KIND_ADMISSION_REJECTED",
    "KIND_ARBITRATION_APPLIED",
    "KIND_ARBITRATION_REQUESTED",
    "KIND_ARBITRATION_RESOLVED",
    "KIND_CLAIM_LEASE_EXPIRED",
    "KIND_ESCALATION",
    "KIND_INGEST_DUPLICATE_DISPENSE",
    "KIND_INGEST_DUPLICATE_RESOURCE",
    "KIND_INGEST_PULL_FAILED",
    "KIND_INGEST_RESOURCE",
    "KIND_INGEST_RESOURCE_MISSING",
    "KIND_FALLBACK_ATTEMPT",
    "KIND_FALLBACK_DISPATCHED",
    "KIND_FALLBACK_ESCALATED",
    "KIND_MISSED_RING",
    "KIND_NOTIFY_DIVERTED",
    "KIND_NOTIFY_FAILED",
    "KIND_NOTIFY_MERGED",
    "KIND_NOTIFY_SENT",
    "KIND_REQUEST_ACCEPTED",
    "KIND_SENTINEL",
    "KIND_SENTINEL_RECOVERED",
    "KIND_SENTINEL_SWITCHED",
    "KIND_STAGE_ADVANCED",
    "KIND_WRITEBACK",
    "KIND_WRITEBACK_PENDING",
    "KIND_WRITEBACK_RETRIED",
    "SOURCE_LABELS",
    "STREAM_EVENT_KINDS",
    "SourceAnchor",
    "StreamEvent",
    "admission_rejected_event",
    "arbitration_applied_event",
    "arbitration_requested_event",
    "arbitration_resolved_event",
    "claim_lease_expired_event",
    "escalation_event",
    "fallback_attempt_event",
    "fallback_dispatched_event",
    "fallback_escalated_event",
    "hash_payload",
    "ingest_duplicate_dispense_event",
    "ingest_duplicate_resource_event",
    "ingest_pull_failed_event",
    "ingest_resource_event",
    "ingest_resource_missing_event",
    "missed_ring_event",
    "notify_diverted_event",
    "notify_failed_event",
    "notify_merged_event",
    "notify_sent_event",
    "request_accepted_event",
    "sentinel_recovered_event",
    "sentinel_switched_event",
    "sentinel_triggered_event",
    "stage_advanced_event",
    "writeback_event",
    "writeback_pending_event",
    "writeback_retried_event",
]

#: 用血申请进链（受理回执）
KIND_REQUEST_ACCEPTED = "request.accepted"
#: 九环节推进
KIND_STAGE_ADVANCED = "stage.advanced"
#: 漏环告警
KIND_MISSED_RING = "missed.ring"
#: 失联哨兵：责任通道不可达，链被卡在某一环
KIND_SENTINEL = "sentinel.triggered"
#: 哨兵触发后按兜底顺序切到备用责任通道（切换动作留痕）
KIND_SENTINEL_SWITCHED = "sentinel.switched"
#: 探针恢复：解除哨兵，受影响的袋次重新纳入派发队列（恢复动作留痕）
KIND_SENTINEL_RECOVERED = "sentinel.recovered"
#: 升级（护士长 → 输血科 → 医务科）
KIND_ESCALATION = "sentinel.escalation"
#: 回写结果（写回 EMR）
KIND_WRITEBACK = "writeback.result"
#: 写回失败进待办队列（**欠账留痕**：欠了哪一袋、为什么欠、下次什么时候重试）
KIND_WRITEBACK_PENDING = "writeback.pending"
#: 退避重试的结论（重试成功销账 / 仍失败继续退避 / 次数用尽转人工处理队列）
KIND_WRITEBACK_RETRIED = "writeback.retried"
#: 增量拉取：一条资源入库（正式接口）
KIND_INGEST_RESOURCE = "ingest.resource"
#: 增量拉取：同一资源重复到达（幂等命中，**不产生第二条链上节点**）
KIND_INGEST_DUPLICATE_RESOURCE = "ingest.duplicate_resource"
#: 增量拉取：同袋第二条发血 / 服务器回 409「袋已被占用」
KIND_INGEST_DUPLICATE_DISPENSE = "ingest.duplicate_dispense"
#: 增量拉取：资源已被撤回（404），链上标「资源缺失」
KIND_INGEST_RESOURCE_MISSING = "ingest.resource_missing"
#: 增量拉取：这条资源没拉下来，落失败清单待重放
KIND_INGEST_PULL_FAILED = "ingest.pull_failed"
#: 认领租约到期回收：责任人失联，认领自动释放，环节回到待认领
KIND_CLAIM_LEASE_EXPIRED = "claim.lease_expired"
#: 兜底路由的一次尝试（试了谁、为什么跳到他、结果如何）
KIND_FALLBACK_ATTEMPT = "route.fallback_attempt"
#: 兜底路由派发成功（棒交到兜底对象手上）
KIND_FALLBACK_DISPATCHED = "route.fallback_dispatched"
#: 兜底连续无人认领 → 发起升级
KIND_FALLBACK_ESCALATED = "route.fallback_escalated"
#: 跨段口径冲突 → 挂起等人裁定（链停在当前环节，不自动取一边）
KIND_ARBITRATION_REQUESTED = "arbitration.requested"
#: 人工裁定完成 → 冲突解除，链继续往前走
KIND_ARBITRATION_RESOLVED = "arbitration.resolved"
#: 边界清楚、按发血时间口径取的那一份已写回链上（**不静默合并**：写回也留痕）
KIND_ARBITRATION_APPLIED = "arbitration.applied"
#: 漏环 / 超时告警**已发到院内消息群**（主通道送达）
KIND_NOTIFY_SENT = "notify.sent"
#: 告警在限频窗口内被**合并**（同一袋次同一环节，窗口内只发一条）
KIND_NOTIFY_MERGED = "notify.merged"
#: 告警**没发出去**（主通道失败且未转投成功）——失败必须看得见
KIND_NOTIFY_FAILED = "notify.failed"
#: 主通道连续失败已置哨兵，告警**转投备份通道**并送达
KIND_NOTIFY_DIVERTED = "notify.diverted"
#: 准入拒收：超出输血科承接能力，**先拒收**（不静默排队）
KIND_ADMISSION_REJECTED = "admission.rejected"

#: 全系统事件类型。前端按类型订阅，后端按类型补发。
STREAM_EVENT_KINDS: tuple[str, ...] = (
    KIND_REQUEST_ACCEPTED,
    KIND_STAGE_ADVANCED,
    KIND_MISSED_RING,
    KIND_SENTINEL,
    KIND_SENTINEL_SWITCHED,
    KIND_SENTINEL_RECOVERED,
    KIND_ESCALATION,
    KIND_WRITEBACK,
    KIND_WRITEBACK_PENDING,
    KIND_WRITEBACK_RETRIED,
    KIND_INGEST_RESOURCE,
    KIND_INGEST_DUPLICATE_RESOURCE,
    KIND_INGEST_DUPLICATE_DISPENSE,
    KIND_INGEST_RESOURCE_MISSING,
    KIND_INGEST_PULL_FAILED,
    KIND_CLAIM_LEASE_EXPIRED,
    KIND_FALLBACK_ATTEMPT,
    KIND_FALLBACK_DISPATCHED,
    KIND_FALLBACK_ESCALATED,
    KIND_ARBITRATION_REQUESTED,
    KIND_ARBITRATION_RESOLVED,
    KIND_ARBITRATION_APPLIED,
    KIND_NOTIFY_SENT,
    KIND_NOTIFY_MERGED,
    KIND_NOTIFY_FAILED,
    KIND_NOTIFY_DIVERTED,
    KIND_ADMISSION_REJECTED,
)

#: 取数来源的现场叫法（原文锚点前缀用）
SOURCE_LABELS: dict[str, str] = {
    "file": "投递表",
    "sql": "视图",
    "fhir": "FHIR 资源",
    "manual": "手工登记",
}


def hash_payload(payload: Any) -> str:
    """来源报文哈希。

    对**结构**求摘要而不是对原始字节求摘要——同一份报文换个字段顺序不改变
    哈希值，这样「重复回传」与「不同内容」才分得开。
    """
    text = json.dumps(payload, ensure_ascii=False, sort_keys=True, default=str)
    return hashlib.sha256(text.encode("utf-8")).hexdigest()[:16]


def _scrub_detail(detail: Mapping[str, Any]) -> dict[str, Any]:
    """事件详情过脱敏器（**只改值，不动键名**）。

    延迟导入 :mod:`blood_audit.ingest.redact`（受理层与事件层互相不 import，
    这里用延迟导入断开环）。
    """
    from ..ingest.redact import scrub_values

    return dict(scrub_values(detail))


@dataclass(frozen=True)
class SourceAnchor:
    """原文锚点：这条事件说的是原始记录里的哪一处。

    **只存坐标，不存原始值**——字段名与行号能让人点回原始记录，但患者姓名
    与住院号不会因此落进事件链。
    """

    source_kind: str = "manual"
    resource_id: str = ""
    field_path: str = ""
    row_no: int | None = None

    @property
    def label(self) -> str:
        return SOURCE_LABELS.get(self.source_kind, self.source_kind)

    def display(self) -> str:
        """人读的锚点文案，格式与判定依据一致（可直接拼进审核记录）。"""
        if self.source_kind == "file" and self.row_no:
            base = f"{self.label}第 {self.row_no} 行"
        elif self.source_kind == "sql":
            base = f"{self.label} {self.resource_id}" if self.resource_id else self.label
        elif self.source_kind == "fhir":
            base = f"{self.label} {self.resource_id}" if self.resource_id else self.label
        else:
            base = self.resource_id or self.label
        if self.field_path:
            base = f"{base} · {self.field_path}"
        return base

    def to_dict(self) -> dict[str, Any]:
        return {
            "source_kind": self.source_kind,
            "resource_id": self.resource_id,
            "field_path": self.field_path,
            "row_no": self.row_no,
            "display": self.display(),
        }

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> "SourceAnchor":
        row = payload.get("row_no")
        return cls(
            source_kind=str(payload.get("source_kind") or "manual"),
            resource_id=str(payload.get("resource_id") or ""),
            field_path=str(payload.get("field_path") or ""),
            row_no=int(row) if isinstance(row, int) else None,
        )


@dataclass(frozen=True)
class StreamEvent:
    """一条回流事件。

    ``seq`` 是**全局**序号（跨袋次单调递增），补发接口 ``/events?after=<seq>``
    按它取；``group`` 是分组键（默认袋号），同一分组内的事件**逐条**送达，
    不合并。
    """

    kind: str
    bag_no: str
    at: datetime
    subject: str = ""
    subject_dept: str = ""
    group: str = ""
    source_hash: str = ""
    anchor: SourceAnchor | None = None
    detail: dict[str, Any] = field(default_factory=dict)
    seq: int = 0

    def __post_init__(self) -> None:
        if self.kind not in STREAM_EVENT_KINDS:
            raise ValueError(f"未知事件类型：{self.kind}")
        if not self.group:
            object.__setattr__(self, "group", self.bag_no)
        # 事件详情过脱敏器：事件链、审计链与 SSE 帧**都从这一份载荷出**，
        # 在这里过一道，三处就都干净了。
        object.__setattr__(self, "detail", _scrub_detail(self.detail))

    def to_dict(self) -> dict[str, Any]:
        """落盘与上屏共用的载荷形态。"""
        return {
            "seq": self.seq,
            "kind": self.kind,
            "bag_no": self.bag_no,
            "group": self.group,
            "at": self.at.isoformat(sep=" "),
            "subject": self.subject,
            "subject_dept": self.subject_dept,
            "source_hash": self.source_hash,
            "anchor": self.anchor.to_dict() if self.anchor else None,
            "detail": dict(self.detail),
        }

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> "StreamEvent":
        at = payload.get("at")
        moment = (
            datetime.fromisoformat(str(at))
            if isinstance(at, str) and at
            else datetime.now()
        )
        anchor = payload.get("anchor")
        detail = payload.get("detail")
        return cls(
            kind=str(payload.get("kind") or ""),
            bag_no=str(payload.get("bag_no") or ""),
            at=moment,
            subject=str(payload.get("subject") or ""),
            subject_dept=str(payload.get("subject_dept") or ""),
            group=str(payload.get("group") or ""),
            source_hash=str(payload.get("source_hash") or ""),
            anchor=SourceAnchor.from_dict(anchor) if isinstance(anchor, Mapping) else None,
            detail=dict(detail) if isinstance(detail, Mapping) else {},
            seq=int(payload.get("seq") or 0),
        )


def request_accepted_event(
    chain_bag_no: str,
    *,
    at: datetime,
    subject: str = "",
    subject_dept: str = "",
    request_no: str = "",
    stage: str = "",
    state: str = "",
    config_version: str = "",
    anchor: SourceAnchor | None = None,
    source_hash: str = "",
) -> StreamEvent:
    """用血申请进链（受理回执事件）。"""
    return StreamEvent(
        kind=KIND_REQUEST_ACCEPTED,
        bag_no=chain_bag_no,
        at=at,
        subject=subject,
        subject_dept=subject_dept,
        source_hash=source_hash,
        anchor=anchor,
        detail={
            "request_no": request_no,
            "stage": stage,
            "state": state,
            "config_version": config_version,
        },
    )


def stage_advanced_event(
    chain_bag_no: str,
    *,
    at: datetime,
    seq: int,
    stage: str,
    state: str,
    subject: str = "",
    subject_dept: str = "",
    config_version: str = "",
    responsible: str = "",
    due_at: datetime | None = None,
    anchor: SourceAnchor | None = None,
    source_hash: str = "",
    extra: dict[str, Any] | None = None,
) -> StreamEvent:
    """九环节推进。``extra`` 带走环相关的细节（跳环理由、幂等命中次数等）。"""
    detail: dict[str, Any] = {
        "seq": seq,
        "stage": stage,
        "state": state,
        "config_version": config_version,
        "responsible": responsible,
        "due_at": due_at.isoformat(sep=" ") if due_at else None,
    }
    if extra:
        detail.update(extra)
    return StreamEvent(
        kind=KIND_STAGE_ADVANCED,
        bag_no=chain_bag_no,
        at=at,
        subject=subject,
        subject_dept=subject_dept,
        source_hash=source_hash,
        anchor=anchor,
        detail=detail,
    )


def missed_ring_event(
    chain_bag_no: str,
    *,
    at: datetime,
    seq: int,
    stage: str,
    dept: str,
    staff_id: str = "",
    overdue_seconds: int = 0,
    deadline_minutes: int = 0,
    config_version: str = "",
    emergency: bool = False,
    anchor: SourceAnchor | None = None,
) -> StreamEvent:
    """漏环告警：哪一环超了时、算谁头上。"""
    return StreamEvent(
        kind=KIND_MISSED_RING,
        bag_no=chain_bag_no,
        at=at,
        subject=staff_id,
        subject_dept=dept,
        anchor=anchor,
        detail={
            "seq": seq,
            "stage": stage,
            "dept": dept,
            "staff_id": staff_id,
            "staff_unassigned": not staff_id.strip(),
            "overdue_seconds": overdue_seconds,
            "overdue_minutes": overdue_seconds // 60,
            "deadline_minutes": deadline_minutes,
            "config_version": config_version,
            "emergency": emergency,
        },
    )


def notify_sent_event(
    chain_bag_no: str,
    *,
    at: datetime,
    seq: int,
    stage: str,
    dept: str,
    staff_id: str = "",
    channel_id: str = "",
    status_code: int = 0,
    request_id: str = "",
    overdue_seconds: int = 0,
    reason: str = "",
) -> StreamEvent:
    """告警已送达院内消息群（出站 ⑤ 真的把消息发出去了）。"""
    return StreamEvent(
        kind=KIND_NOTIFY_SENT,
        bag_no=chain_bag_no,
        at=at,
        subject=staff_id,
        subject_dept=dept,
        detail={
            "seq": seq,
            "stage": stage,
            "dept": dept,
            "staff_id": staff_id,
            "channel_id": channel_id,
            "status_code": status_code,
            "request_id": request_id,
            "overdue_seconds": overdue_seconds,
            "reason": reason,
            "delivered": True,
        },
    )


def notify_merged_event(
    chain_bag_no: str,
    *,
    at: datetime,
    seq: int,
    stage: str,
    dept: str,
    staff_id: str = "",
    channel_id: str = "",
    merged_count: int = 0,
    window_seconds: int = 0,
    reason: str = "",
) -> StreamEvent:
    """告警在限频窗口内被**合并**（窗口内只发一条，计数 +1）。

    **不是失败**：这条告警早发过了，群里已经有人看见。但它**留痕**——
    「这条漏环被合并了几次」本身就是要看的数。
    """
    return StreamEvent(
        kind=KIND_NOTIFY_MERGED,
        bag_no=chain_bag_no,
        at=at,
        subject=staff_id,
        subject_dept=dept,
        detail={
            "seq": seq,
            "stage": stage,
            "dept": dept,
            "staff_id": staff_id,
            "channel_id": channel_id,
            "merged_count": merged_count,
            "window_seconds": window_seconds,
            "reason": reason,
            "delivered": False,
        },
    )


def notify_failed_event(
    chain_bag_no: str,
    *,
    at: datetime,
    seq: int,
    stage: str,
    dept: str,
    staff_id: str = "",
    channel_id: str = "",
    code: str = "",
    reason: str = "",
    disposition: str = "",
    status_code: int = 0,
    failure_count: int = 0,
    sentinel: bool = False,
    primary_code: str = "",
) -> StreamEvent:
    """告警**没发出去**——失败必须看得见，不能静默吞掉。"""
    return StreamEvent(
        kind=KIND_NOTIFY_FAILED,
        bag_no=chain_bag_no,
        at=at,
        subject=staff_id,
        subject_dept=dept,
        detail={
            "seq": seq,
            "stage": stage,
            "dept": dept,
            "staff_id": staff_id,
            "channel_id": channel_id,
            "code": code,
            "reason": reason,
            "disposition": disposition,
            "status_code": status_code,
            "failure_count": failure_count,
            "sentinel": sentinel,
            "primary_code": primary_code,
            "delivered": False,
        },
    )


def notify_diverted_event(
    chain_bag_no: str,
    *,
    at: datetime,
    seq: int,
    stage: str,
    dept: str,
    staff_id: str = "",
    channel_id: str = "",
    primary_code: str = "",
    primary_reason: str = "",
    reason: str = "",
    status_code: int = 0,
    failure_count: int = 0,
) -> StreamEvent:
    """主通道连续失败已置哨兵，告警**转投备份通道**并送达。"""
    return StreamEvent(
        kind=KIND_NOTIFY_DIVERTED,
        bag_no=chain_bag_no,
        at=at,
        subject=staff_id,
        subject_dept=dept,
        detail={
            "seq": seq,
            "stage": stage,
            "dept": dept,
            "staff_id": staff_id,
            "channel_id": channel_id,
            "primary_code": primary_code,
            "primary_reason": primary_reason,
            "reason": reason,
            "status_code": status_code,
            "failure_count": failure_count,
            "sentinel": True,
            "delivered": True,
        },
    )


def sentinel_triggered_event(
    chain_bag_no: str,
    *,
    at: datetime,
    seq: int,
    stage: str,
    channel_id: str,
    dept: str = "",
    reason: str = "",
    failure_count: int = 0,
) -> StreamEvent:
    """失联哨兵：哪个通道不可达，把哪条链的哪一环卡住了。

    与 :func:`escalation_event` 分开是刻意的：**哨兵**是「通道挂了，链卡住了」
    这个事实，**升级**是「没人管，于是往上找」这个动作。两者都发到同一条
    事件流上，但现场看的是两件事。
    """
    return StreamEvent(
        kind=KIND_SENTINEL,
        bag_no=chain_bag_no,
        at=at,
        subject=channel_id,
        subject_dept=dept,
        detail={
            "seq": seq,
            "stage": stage,
            "channel_id": channel_id,
            "dept": dept,
            "reason": reason,
            "failure_count": failure_count,
        },
    )


def sentinel_switched_event(
    chain_bag_no: str,
    *,
    at: datetime,
    seq: int,
    stage: str,
    from_channel: str,
    to_channel: str,
    to_staff: str = "",
    to_dept: str = "",
    hops: int = 0,
    reason: str = "",
    kind_label: str = "",
) -> StreamEvent:
    """哨兵触发后的**切换动作**：棒从不可达的通道切到备用通道。

    与 :func:`sentinel_triggered_event` 分开是刻意的：**哨兵**是「通道挂了」
    这个事实，**切换**是「于是把棒交给了谁」这个动作。两者都发到同一条事件
    流上，但现场看的是两件事——审核岗要能复核「切给谁、为什么切」。
    """
    return StreamEvent(
        kind=KIND_SENTINEL_SWITCHED,
        bag_no=chain_bag_no,
        at=at,
        subject=to_staff or to_channel,
        subject_dept=to_dept,
        detail={
            "seq": seq,
            "stage": stage,
            "from_channel": from_channel,
            "to_channel": to_channel,
            "to_staff": to_staff,
            "to_dept": to_dept,
            "hops": hops,
            "reason": reason,
            "kind_label": kind_label,
        },
    )


def sentinel_recovered_event(
    chain_bag_no: str,
    *,
    at: datetime,
    seq: int,
    stage: str,
    channel_id: str,
    failure_count: int = 0,
    last_success_at: datetime | None = None,
    requeued: bool = False,
    reason: str = "",
) -> StreamEvent:
    """探针恢复：哨兵解除，受影响的袋次重新纳入派发队列。

    **恢复也要留痕**：一条链被标红过、后来又绿了，中间发生了什么、什么时候
    恢复的，都得能查——否则「这段时间漏了几环」永远说不清。
    """
    return StreamEvent(
        kind=KIND_SENTINEL_RECOVERED,
        bag_no=chain_bag_no,
        at=at,
        subject=channel_id,
        detail={
            "seq": seq,
            "stage": stage,
            "channel_id": channel_id,
            "failure_count": failure_count,
            "last_success_at": (
                last_success_at.isoformat(sep=" ") if last_success_at else ""
            ),
            "requeued": requeued,
            "reason": reason,
        },
    )


def escalation_event(
    chain_bag_no: str,
    *,
    at: datetime,
    level: int,
    to_dept: str,
    to_staff: str = "",
    reason: str = "",
    stage: str = "",
    anchor: SourceAnchor | None = None,
    escalation_id: str = "",
    label: str = "",
    to_role: str = "",
    action: str = "",
    due_at: datetime | None = None,
    status: str = "",
    responded_at: datetime | None = None,
    response: str = "",
    response_seconds: int = 0,
    responder: str = "",
    escalated_from: int = 0,
    missed: Mapping[str, Any] | None = None,
) -> StreamEvent:
    """升级：第几级、升给谁、因为什么。

    事件里带**漏环详情**（环节 / 责任科室 / 已超时时长 / 时限依据）——升级
    请求就是靠这一条发到对应科室的，只说「升级了」对方不知道要管什么。
    """
    return StreamEvent(
        kind=KIND_ESCALATION,
        bag_no=chain_bag_no,
        at=at,
        subject=to_staff,
        subject_dept=to_dept,
        anchor=anchor,
        detail={
            "level": level,
            "to_dept": to_dept,
            "to_staff": to_staff,
            "reason": reason,
            "stage": stage,
            "escalation_id": escalation_id,
            "label": label,
            "to_role": to_role,
            "action": action,
            "due_at": due_at.isoformat(sep=" ") if due_at else None,
            "status": status,
            "responded_at": (
                responded_at.isoformat(sep=" ") if responded_at else ""
            ),
            "response": response,
            "response_seconds": response_seconds,
            "responder": responder,
            "escalated_from": escalated_from,
            "missed": dict(missed or {}),
        },
    )


def admission_rejected_event(
    bag_no: str,
    *,
    at: datetime,
    code: str,
    reason: str,
    basis: str,
    in_flight: int,
    limit: int,
    capacity: int = 0,
    emergency: bool = False,
    emergency_in_flight: int = 0,
    rejection_no: str = "",
    request_no: str = "",
    requesting_dept: str = "",
    priority: str = "常规",
    policy_version: str = "",
    subject: str = "",
    subject_dept: str = "",
    anchor: SourceAnchor | None = None,
) -> StreamEvent:
    """准入拒收：这条申请没进来。

    事件里带**依据**（按哪一版口径、上限多少）、**当时的在途数**与**被拒袋号**
    ——被拒的人不在链上，链上看不到他，只有这条事件与拒绝台账说得清「为什么
    没进来」。
    """
    return StreamEvent(
        kind=KIND_ADMISSION_REJECTED,
        bag_no=bag_no,
        at=at,
        subject=subject,
        subject_dept=subject_dept,
        anchor=anchor,
        detail={
            "code": code,
            "reason": reason,
            "basis": basis,
            "in_flight": in_flight,
            "limit": limit,
            "capacity": capacity,
            "emergency": emergency,
            "emergency_in_flight": emergency_in_flight,
            "rejection_no": rejection_no,
            "request_no": request_no,
            "requesting_dept": requesting_dept,
            "priority": priority,
            "policy_version": policy_version,
        },
    )


def writeback_event(
    chain_bag_no: str,
    *,
    at: datetime,
    writeback_type: str,
    ok: bool,
    target_resource_id: str = "",
    status_code: int = 0,
    error: str = "",
    idempotency_key: str = "",
    subject: str = "",
    subject_dept: str = "",
    anchor: SourceAnchor | None = None,
) -> StreamEvent:
    """回写结果：写回 EMR 成没成、成在哪条记录上。"""
    return StreamEvent(
        kind=KIND_WRITEBACK,
        bag_no=chain_bag_no,
        at=at,
        subject=subject,
        subject_dept=subject_dept,
        anchor=anchor,
        detail={
            "writeback_type": writeback_type,
            "ok": ok,
            "target_resource_id": target_resource_id,
            "status_code": status_code,
            "error": error,
            "idempotency_key": idempotency_key,
        },
    )


def writeback_pending_event(
    chain_bag_no: str,
    *,
    at: datetime,
    writeback_type: str,
    status: str,
    error: str = "",
    reason: str = "",
    disposition: str = "",
    retry_count: int = 0,
    next_retry_at: str = "",
    retryable: bool = True,
    stage: str = "",
    dept: str = "",
    idempotency_key: str = "",
    request_body_hash: str = "",
    subject: str = "",
    subject_dept: str = "",
    anchor: SourceAnchor | None = None,
) -> StreamEvent:
    """写回失败进待办队列：**欠账留痕**。

    带「欠了哪一袋、为什么欠、下次什么时候重试、还能不能自动重试」四件事。
    少了「还能不能自动重试」，人工处理队列里的人会一直等系统重试；
    少了「下次什么时候重试」，他就不知道该什么时候来看结果。
    """
    return StreamEvent(
        kind=KIND_WRITEBACK_PENDING,
        bag_no=chain_bag_no,
        at=at,
        subject=subject,
        subject_dept=subject_dept,
        anchor=anchor,
        detail={
            "writeback_type": writeback_type,
            "status": status,
            "error": error,
            "reason": reason,
            "disposition": disposition,
            "retry_count": retry_count,
            "next_retry_at": next_retry_at,
            "retryable": retryable,
            "stage": stage,
            "dept": dept,
            "idempotency_key": idempotency_key,
            "request_body_hash": request_body_hash,
        },
    )


def writeback_retried_event(
    chain_bag_no: str,
    *,
    at: datetime,
    writeback_type: str,
    ok: bool,
    status: str,
    retry_count: int = 0,
    error: str = "",
    reason: str = "",
    next_retry_at: str = "",
    target_resource_id: str = "",
    subject: str = "",
    subject_dept: str = "",
    anchor: SourceAnchor | None = None,
) -> StreamEvent:
    """退避重试的结论：销账 / 继续退避 / 转人工处理队列。"""
    return StreamEvent(
        kind=KIND_WRITEBACK_RETRIED,
        bag_no=chain_bag_no,
        at=at,
        subject=subject,
        subject_dept=subject_dept,
        anchor=anchor,
        detail={
            "writeback_type": writeback_type,
            "ok": ok,
            "status": status,
            "retry_count": retry_count,
            "error": error,
            "reason": reason,
            "next_retry_at": next_retry_at,
            "target_resource_id": target_resource_id,
        },
    )


# ---------------------------------------------------------------------------
# 增量拉取事件（正式接口）
# ---------------------------------------------------------------------------


def ingest_resource_event(
    chain_bag_no: str,
    *,
    at: datetime,
    resource_type: str,
    resource_id: str,
    resource_key: str,
    idempotency_key: str = "",
    last_updated: str = "",
    subject: str = "",
    anchor: SourceAnchor | None = None,
    source_hash: str = "",
) -> StreamEvent:
    """一条资源入库（增量拉取）。"""
    return StreamEvent(
        kind=KIND_INGEST_RESOURCE,
        bag_no=chain_bag_no,
        at=at,
        subject=subject,
        anchor=anchor,
        source_hash=source_hash,
        detail={
            "resource_type": resource_type,
            "resource_id": resource_id,
            "resource_key": resource_key,
            "idempotency_key": idempotency_key,
            "last_updated": last_updated,
        },
    )


def ingest_duplicate_resource_event(
    chain_bag_no: str,
    *,
    at: datetime,
    resource_type: str,
    resource_id: str,
    resource_key: str,
    idempotency_key: str = "",
    repeat_count: int = 0,
    anchor: SourceAnchor | None = None,
    source_hash: str = "",
) -> StreamEvent:
    """同一资源重复到达：幂等命中，**只登记一次**（重复事实留痕，不吞掉）。"""
    return StreamEvent(
        kind=KIND_INGEST_DUPLICATE_RESOURCE,
        bag_no=chain_bag_no,
        at=at,
        anchor=anchor,
        source_hash=source_hash,
        detail={
            "resource_type": resource_type,
            "resource_id": resource_id,
            "resource_key": resource_key,
            "idempotency_key": idempotency_key,
            "repeat_count": repeat_count,
            "reason": "同一资源重复拉取，只登记一次，不产生第二条链上节点",
        },
    )


def ingest_duplicate_dispense_event(
    chain_bag_no: str,
    *,
    at: datetime,
    event_no: str,
    idempotency_key: str = "",
    existing_event_nos: list[str] | None = None,
    status_code: int = 0,
    reason: str = "",
    anchor: SourceAnchor | None = None,
    source_hash: str = "",
) -> StreamEvent:
    """重复发血：服务器回 409「袋已被占用」，或同袋来了第二条发血事件。

    这两条**都判为重复发血并留痕**，不当作普通错误吞掉——是否真的一袋两发，
    由输血科人工裁定。
    """
    return StreamEvent(
        kind=KIND_INGEST_DUPLICATE_DISPENSE,
        bag_no=chain_bag_no,
        at=at,
        anchor=anchor,
        source_hash=source_hash,
        detail={
            "event_no": event_no,
            "idempotency_key": idempotency_key,
            "existing_event_nos": list(existing_event_nos or []),
            "status_code": status_code,
            "reason": reason or "袋已被占用，判为重复发血并留痕，转输血科人工裁定",
        },
    )


def ingest_resource_missing_event(
    chain_bag_no: str,
    *,
    at: datetime,
    resource_type: str,
    resource_id: str,
    resource_key: str,
    status_code: int = 404,
    reason: str = "",
    anchor: SourceAnchor | None = None,
    source_hash: str = "",
) -> StreamEvent:
    """资源已被撤回（404）：链上标「资源缺失」，不静默丢弃。"""
    return StreamEvent(
        kind=KIND_INGEST_RESOURCE_MISSING,
        bag_no=chain_bag_no,
        at=at,
        anchor=anchor,
        source_hash=source_hash,
        detail={
            "resource_type": resource_type,
            "resource_id": resource_id,
            "resource_key": resource_key,
            "status_code": status_code,
            "reason": reason or "资源已被撤回，链上标「资源缺失」",
        },
    )


def ingest_pull_failed_event(
    chain_bag_no: str,
    *,
    at: datetime,
    resource_type: str,
    resource_id: str,
    resource_key: str,
    code: str,
    message: str,
    attempts: int = 1,
    anchor: SourceAnchor | None = None,
) -> StreamEvent:
    """这条资源没拉下来：落失败清单待重放（已成功的部分**不整批回滚**）。"""
    return StreamEvent(
        kind=KIND_INGEST_PULL_FAILED,
        bag_no=chain_bag_no,
        at=at,
        anchor=anchor,
        detail={
            "resource_type": resource_type,
            "resource_id": resource_id,
            "resource_key": resource_key,
            "code": code,
            "message": message,
            "attempts": attempts,
            "reason": "本条拉取失败，落失败清单待重放；同批已成功的部分已入库",
        },
    )


# ---------------------------------------------------------------------------
# 租约事件（认领到期回收）
# ---------------------------------------------------------------------------


def claim_lease_expired_event(
    chain_bag_no: str,
    *,
    at: datetime,
    seq: int,
    stage: str,
    previous_staff_id: str,
    previous_dept: str,
    lease_seconds: int,
    expires_at: datetime | None = None,
    renew_count: int = 0,
    reason: str = "",
    channel_id: str = "",
    fallback_required: bool = True,
    fallback_reason: str = "",
    anchor: SourceAnchor | None = None,
) -> StreamEvent:
    """认领租约到期回收：责任人失联，认领自动释放，环节回到待认领。

    与 :func:`sentinel_triggered_event` 分开是刻意的：**哨兵**是「通道不可达」
    这个故障，**租约到期**是「人还在登记上、但人已经联系不上了」——处置路径
    不同（前者切备用通道，后者先回收认领再走兜底路由）。
    """
    return StreamEvent(
        kind=KIND_CLAIM_LEASE_EXPIRED,
        bag_no=chain_bag_no,
        at=at,
        subject=previous_staff_id,
        subject_dept=previous_dept,
        anchor=anchor,
        detail={
            "seq": seq,
            "stage": stage,
            "previous_staff_id": previous_staff_id,
            "previous_dept": previous_dept,
            "channel_id": channel_id,
            "lease_seconds": lease_seconds,
            "expires_at": expires_at.isoformat(sep=" ") if expires_at else None,
            "renew_count": renew_count,
            "reason": reason or "责任人失联，认领租约到期未续，已回收",
            "code": "E_LEASE_EXPIRED",
            "fallback_required": fallback_required,
            "fallback_reason": fallback_reason,
        },
    )


# ---------------------------------------------------------------------------
# 兜底路由事件（找不到责任人时的例外处置）
# ---------------------------------------------------------------------------


def fallback_attempt_event(
    chain_bag_no: str,
    *,
    at: datetime,
    hop: int,
    kind: str,
    label: str,
    dept: str,
    role: str,
    staff_id: str,
    outcome: str,
    reason: str = "",
    channel_id: str = "",
    shift: str = "",
    code: str = "",
    anchor: SourceAnchor | None = None,
) -> StreamEvent:
    """兜底路由的一次尝试：第几跳、试了谁、结果如何。

    **每一跳都发一条**——「找过谁」是这件事的全部价值，合并成一条就看不出
    跳过了谁、为什么跳过。
    """
    return StreamEvent(
        kind=KIND_FALLBACK_ATTEMPT,
        bag_no=chain_bag_no,
        at=at,
        subject=staff_id,
        subject_dept=dept,
        anchor=anchor,
        detail={
            "hop": hop,
            "kind": kind,
            "label": label,
            "dept": dept,
            "role": role,
            "staff_id": staff_id,
            "channel_id": channel_id,
            "shift": shift,
            "outcome": outcome,
            "reason": reason,
            "code": code,
        },
    )


def fallback_dispatched_event(
    chain_bag_no: str,
    *,
    at: datetime,
    hop: int,
    kind: str,
    label: str,
    dept: str,
    role: str,
    staff_id: str,
    seq: int = 0,
    stage: str = "",
    channel_id: str = "",
    shift: str = "",
    anchor: SourceAnchor | None = None,
) -> StreamEvent:
    """兜底派发成功：棒从「没人认领」交到了兜底对象手上。"""
    return StreamEvent(
        kind=KIND_FALLBACK_DISPATCHED,
        bag_no=chain_bag_no,
        at=at,
        subject=staff_id,
        subject_dept=dept,
        anchor=anchor,
        detail={
            "hop": hop,
            "kind": kind,
            "label": label,
            "dept": dept,
            "role": role,
            "staff_id": staff_id,
            "channel_id": channel_id,
            "shift": shift,
            "seq": seq,
            "stage": stage,
        },
    )


def fallback_escalated_event(
    chain_bag_no: str,
    *,
    at: datetime,
    level: int,
    hop_count: int,
    reason: str = "",
    stage: str = "",
    dept: str = "",
    attempted: list | None = None,
    anchor: SourceAnchor | None = None,
) -> StreamEvent:
    """兜底连续无人认领 → 发起升级。

    与 :func:`escalation_event` 分开是刻意的：``sentinel.escalation`` 是
    **升级链**自己在流转（谁接了、几级、什么时候关），``route.fallback_escalated``
    是**兜底路由**发出的升级请求（为什么找人、试过谁）。前者由升级模块写，
    后者由兜底模块写。
    """
    return StreamEvent(
        kind=KIND_FALLBACK_ESCALATED,
        bag_no=chain_bag_no,
        at=at,
        subject=dept,
        subject_dept=dept,
        anchor=anchor,
        detail={
            "level": level,
            "hop_count": hop_count,
            "reason": reason,
            "stage": stage,
            "dept": dept,
            "attempted": list(attempted or []),
        },
    )


def arbitration_requested_event(
    chain_bag_no: str,
    *,
    at: datetime,
    request_id: str,
    stage: str,
    field_name: str,
    label: str,
    reason: str,
    dept: str = "",
    staff_id: str = "",
    blood_bank: Mapping[str, Any] | None = None,
    bedside: Mapping[str, Any] | None = None,
    anchor: SourceAnchor | None = None,
) -> StreamEvent:
    """跨段口径冲突 → **挂起等人裁定**。

    事件里带**两边各一份的说法**（血库侧 / 床旁侧）与责任科室——裁定请求
    就是靠这一条发到对应责任科室的。
    """
    return StreamEvent(
        kind=KIND_ARBITRATION_REQUESTED,
        bag_no=chain_bag_no,
        at=at,
        subject=staff_id,
        subject_dept=dept,
        anchor=anchor,
        detail={
            "request_id": request_id,
            "stage": stage,
            "field_name": field_name,
            "label": label,
            "reason": reason,
            "dept": dept,
            "staff_id": staff_id,
            "blood_bank": dict(blood_bank or {}),
            "bedside": dict(bedside or {}),
        },
    )


def arbitration_resolved_event(
    chain_bag_no: str,
    *,
    at: datetime,
    request_id: str,
    stage: str,
    field_name: str,
    label: str,
    chosen_side: str,
    chosen_value: Any = None,
    adjudicator: str = "",
    adjudicator_dept: str = "",
    reason: str = "",
    anchor: SourceAnchor | None = None,
) -> StreamEvent:
    """人工裁定完成 → 冲突解除，链继续往前走。

    **裁定人 + 裁定时间 + 裁定理由**三样都进事件链——只有结论没有理由的裁定
    事后没法复核。
    """
    return StreamEvent(
        kind=KIND_ARBITRATION_RESOLVED,
        bag_no=chain_bag_no,
        at=at,
        subject=adjudicator,
        subject_dept=adjudicator_dept,
        anchor=anchor,
        detail={
            "request_id": request_id,
            "stage": stage,
            "field_name": field_name,
            "label": label,
            "chosen_side": chosen_side,
            "chosen_value": chosen_value,
            "adjudicator": adjudicator,
            "adjudicator_dept": adjudicator_dept,
            "reason": reason,
        },
    )


def arbitration_applied_event(
    chain_bag_no: str,
    *,
    at: datetime,
    applied: list,
    anchor: SourceAnchor | None = None,
) -> StreamEvent:
    """边界清楚的那一份已按口径写回链上（**写回也留痕，不静默合并**）。"""
    return StreamEvent(
        kind=KIND_ARBITRATION_APPLIED,
        bag_no=chain_bag_no,
        at=at,
        subject="",
        subject_dept="",
        anchor=anchor,
        detail={"applied": [dict(item) for item in applied]},
    )
