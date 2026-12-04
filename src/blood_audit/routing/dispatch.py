"""环节 → 下一棒的路由与 claim 锁。

一条袋链走到某个环节时，棒要交给**一个人**——不是"某个岗位"，是"这个班次上的
那个工号"。本模块做三件事：

1. **解析**：按版本化环节配置（``route_table.yaml``）找到该环节的责任岗位，再按
   申请科室或写死科室解析到具体通道，最后按值班与在线状态筛出当前可派的人。
2. **派发 + claim 锁**：把棒交出去之前先领锁（claim）。一条链同一时刻**只有
   一个**责任方领得到；并发双派发时只有一条 claim 成功，其余的**转下一棒**
   （棒已经在别人手上，本次不再重复派出）并写进事件链。
3. **租约**（第七条任务）：锁只管并发，不管宕机。责任人领了活就断线，锁会永远
   挂着——界面上看着"有人在做"，实际没人做。因此每次 claim 都带一份**租约**
   （到期时间 + 心跳时间），到期没续就自动回收，环节回到待认领并进入兜底路由。

**没人可派时不停摆、也不乱派**：找不到人，该环节停在原地、界面上标红，等人上线
或走兜底路由（任务 24）。**不自动派给旁岗**——把配血的活派给医务科，看上去
"有人在处理"，实际是没人真处理。

对应源产品客户端 crate 导出面上的**协调派发**职责（``pub use client::{CoordinatorMode,
EngineCoreClient, …}``）：身份先登记清楚，协调派发才有对象可派；派发要有唯一归属，
不能一条链同时落在两个人身上。租约部分对应同一条主路径上的**在途可中止**
（``pub use client::AbortCause``）与**失联即告警**
（``pub use transport::ENGINE_CORE_DEAD_SENTINEL``）。
"""

from __future__ import annotations

import hashlib
import json
import threading
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Callable, Sequence

from ..models import BagChain, EventRecord, ResponsibleParty
from .lease import (
    ClaimLease,
    LeaseError,
    LeaseOutcome,
    LeasePolicy,
    ReclaimRecord,
)
from .registry import (
    CHANNEL_ROLES,
    ResponsibleChannel,
    ResponsibilityRegistry,
)

__all__ = [
    "DEFAULT_ROUTE_TABLE_PATH",
    "EVENT_ALL_OFFLINE",
    "EVENT_CLAIM_CONFLICT",
    "EVENT_CLAIM_RELEASED",
    "EVENT_DISPATCHED",
    "EVENT_LEASE_EXPIRED",
    "EVENT_NO_CHANNEL",
    "EVENT_NO_ON_DUTY",
    "ROUTE_ERROR_CODES",
    "STATUS_DISPATCHED",
    "STATUS_STAYED",
    "STATUS_SUPERSEDED",
    "Claim",
    "ClaimOutcome",
    "DispatchError",
    "DispatchOutcome",
    "Dispatcher",
    "RouteDecision",
    "RouteRule",
    "RouteTable",
    "describe",
    "load_route_table",
]

#: 路由表配置的默认位置（随包分发，院内可另置一份用环境变量覆盖）
DEFAULT_ROUTE_TABLE_PATH = Path(__file__).parent / "route_table.yaml"

#: 派发事件类型（写进事件链的 kind）
EVENT_DISPATCHED = "route.dispatched"
EVENT_CLAIM_CONFLICT = "route.claim_conflict"
EVENT_NO_CHANNEL = "route.no_channel"
EVENT_ALL_OFFLINE = "route.all_offline"
EVENT_NO_ON_DUTY = "route.no_on_duty"
#: 租约到期回收：认领自动释放，责任人视为失联（第七条任务）
EVENT_LEASE_EXPIRED = "claim.lease_expired"
#: 认领主动释放（环节做完、链作废、交班）——释放也要留痕
EVENT_CLAIM_RELEASED = "claim.released"

#: 派发结论状态
STATUS_DISPATCHED = "dispatched"  # 派发成功，棒已交到某人手上
STATUS_SUPERSEDED = "superseded"  # 本棒已被他人领走，转下一棒
STATUS_STAYED = "stayed"  # 停在当前环节（无可派责任方），界面标红

#: 派发失败与冲突的固定错误码（码不随文案变，前端与导出物引用同一张表）
ROUTE_ERROR_CODES: dict[str, dict[str, str]] = {
    "E_ROUTE_CONFIG_INVALID": {
        "含义": "环节路由配置非法（岗位不认识、序号跳号或写死科室缺值）",
        "处置": "核对 routing/route_table.yaml 的 role / seq / dept 三处配置",
    },
    "E_ROUTE_NO_CHANNEL": {
        "含义": "该环节在配置里找不到对应岗位或科室的责任通道",
        "处置": "确认申请科室与 route_table.yaml 的 dept_from 配置是否一致",
    },
    "E_ROUTE_ALL_OFFLINE": {
        "含义": "该环节的责任通道当前全员不可派（下班或通道不可达）",
        "处置": "等待当班人上线；连续无人认领按兜底路由升级",
    },
    "E_ROUTE_NO_ON_DUTY": {
        "含义": "该环节的责任通道都在，但此刻没有当班人（排班空档）",
        "处置": "按值班表等下一个班次；无人认领则走兜底路由（备份人 → 同梯队 → 输血科值班岗）",
    },
    "E_CLAIM_CONFLICT": {
        "含义": "该环节已被另一名责任方领走",
        "处置": "不必重复处理；以事件链里认领记录为准",
    },
}


class DispatchError(RuntimeError):
    """路由层硬失败：配置非法或路由表找不到该环节。

    错误码固定（见 :data:`ROUTE_ERROR_CODES`），错误里带来源坐标——错在哪个
    版本的配置的哪一条，现场能当场翻到。
    """

    def __init__(
        self,
        message: str,
        *,
        code: str = "E_ROUTE_CONFIG_INVALID",
        field_path: str = "",
        value: Any = None,
        source: str = "",
    ) -> None:
        self.code = code
        self.message = message
        self.field_path = field_path
        self.value = value
        self.source = source
        super().__init__(self.render())

    def render(self) -> str:
        parts = [f"[{self.code}] {self.message}"]
        if self.field_path:
            parts.append(f"字段路径={self.field_path}")
        if self.value is not None:
            parts.append(f"实际值={self.value!r}")
        if self.source:
            parts.append(f"来源={self.source}")
        return "；".join(parts)

    def to_dict(self) -> dict[str, Any]:
        return {
            "code": self.code,
            "message": self.message,
            "field_path": self.field_path,
            "value": self.value,
            "source": self.source,
        }


# ---------------------------------------------------------------------------
# 环节路由表（版本化配置）
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class RouteRule:
    """一个环节该把棒交给谁。

    ``dept_from`` 两种取值：

    * ``request_dept`` —— 取申请单上的科室（临床与床旁环节：谁申请谁接）；
    * ``fixed`` —— 取配置里写死的科室（配血岗在输血科、医务科在医务科）。
    """

    seq: int
    stage: str
    role: str
    dept_from: str
    dept: str = ""

    def resolve_dept(self, chain: BagChain) -> str:
        """解析这一环该落到哪个科室。"""
        if self.dept_from == "request_dept":
            return chain.request.requesting_dept
        return self.dept

    def to_dict(self) -> dict[str, Any]:
        return {
            "seq": self.seq,
            "stage": self.stage,
            "role": self.role,
            "dept_from": self.dept_from,
            "dept": self.dept,
        }


@dataclass(frozen=True)
class RouteTable:
    """版本化的环节路由表。

    ``version`` 随每次派发记进事件链——事后能复核「当时是按哪一版口径派的」。
    本院增减环节时改配置并升版本号，不改码。
    """

    version: str
    rules: tuple[RouteRule, ...]
    source_path: str = ""

    def by_seq(self, seq: int) -> RouteRule:
        for rule in self.rules:
            if rule.seq == seq:
                return rule
        raise DispatchError(
            f"路由表 {self.version} 里没有序号为 {seq} 的环节",
            code="E_ROUTE_CONFIG_INVALID",
            field_path=f"stages.seq={seq}",
            value=seq,
            source=self.source_path,
        )

    def by_stage(self, stage: str) -> RouteRule:
        for rule in self.rules:
            if rule.stage == stage:
                return rule
        raise DispatchError(
            f"路由表 {self.version} 里没有环节 {stage!r}",
            code="E_ROUTE_CONFIG_INVALID",
            field_path=f"stages.stage={stage}",
            value=stage,
            source=self.source_path,
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "version": self.version,
            "source_path": self.source_path,
            "rules": [rule.to_dict() for rule in self.rules],
        }


def load_route_table(path: Path | str | None = None) -> RouteTable:
    """读并校验环节路由表。

    校验不通过一律 :class:`DispatchError`（``E_ROUTE_CONFIG_INVALID``），
    **不静默按默认值继续跑**——路由口径错了，派出去的棒就是错的。
    """
    import yaml

    config_path = Path(path) if path else DEFAULT_ROUTE_TABLE_PATH
    if not config_path.exists():
        raise DispatchError(
            f"环节路由配置不存在：{config_path}",
            code="E_ROUTE_CONFIG_INVALID",
            field_path="route_table.file",
            value=str(config_path),
            source=str(config_path),
        )
    raw = yaml.safe_load(config_path.read_text(encoding="utf-8")) or {}
    version = str(raw.get("version") or "").strip()
    if not version:
        raise DispatchError(
            "环节路由配置缺 version",
            code="E_ROUTE_CONFIG_INVALID",
            field_path="route_table.version",
            value=raw.get("version"),
            source=str(config_path),
        )
    entries = list(raw.get("stages") or [])
    if not entries:
        raise DispatchError(
            "环节路由配置里一个环节都没有",
            code="E_ROUTE_CONFIG_INVALID",
            field_path="route_table.stages",
            value=[],
            source=str(config_path),
        )

    rules: list[RouteRule] = []
    for index, item in enumerate(entries):
        where = f"route_table.stages[{index}]"
        seq = item.get("seq")
        stage = str(item.get("stage") or "").strip()
        role = str(item.get("role") or "").strip()
        dept_from = str(item.get("dept_from") or "").strip()
        dept = str(item.get("dept") or "").strip()
        if not isinstance(seq, int) or seq <= 0:
            raise DispatchError(
                f"环节序号非法：{seq!r}",
                code="E_ROUTE_CONFIG_INVALID",
                field_path=f"{where}.seq",
                value=seq,
                source=str(config_path),
            )
        if not stage:
            raise DispatchError(
                f"环节 {seq} 缺 stage",
                code="E_ROUTE_CONFIG_INVALID",
                field_path=f"{where}.stage",
                value=stage,
                source=str(config_path),
            )
        if role not in CHANNEL_ROLES:
            raise DispatchError(
                f"环节 {stage} 的责任岗位 {role!r} 不认识，认识的有：{'、'.join(CHANNEL_ROLES)}",
                code="E_ROUTE_CONFIG_INVALID",
                field_path=f"{where}.role",
                value=role,
                source=str(config_path),
            )
        if dept_from not in {"request_dept", "fixed"}:
            raise DispatchError(
                f"环节 {stage} 的 dept_from 取值 {dept_from!r} 不认识（只允许 request_dept 或 fixed）",
                code="E_ROUTE_CONFIG_INVALID",
                field_path=f"{where}.dept_from",
                value=dept_from,
                source=str(config_path),
            )
        if dept_from == "fixed" and not dept:
            raise DispatchError(
                f"环节 {stage} 的 dept_from=fixed，必须写死 dept",
                code="E_ROUTE_CONFIG_INVALID",
                field_path=f"{where}.dept",
                value=dept,
                source=str(config_path),
            )
        rules.append(
            RouteRule(
                seq=seq, stage=stage, role=role, dept_from=dept_from, dept=dept
            )
        )

    seqs = sorted(rule.seq for rule in rules)
    if len(set(seqs)) != len(seqs):
        raise DispatchError(
            f"环节序号重复：{seqs}",
            code="E_ROUTE_CONFIG_INVALID",
            field_path="route_table.stages.seq",
            value=seqs,
            source=str(config_path),
        )
    if seqs != list(range(1, len(seqs) + 1)):
        raise DispatchError(
            f"环节序号必须从 1 连续排下去，实得 {seqs}",
            code="E_ROUTE_CONFIG_INVALID",
            field_path="route_table.stages.seq",
            value=seqs,
            source=str(config_path),
        )
    rules.sort(key=lambda rule: rule.seq)
    return RouteTable(
        version=version, rules=tuple(rules), source_path=str(config_path)
    )


# ---------------------------------------------------------------------------
# 派发结论
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class RouteDecision:
    """一次路由决策：棒交给谁、按哪一版配置判的。

    字段全部可复核——``config_version`` 是路由表版本，``source_anchor`` 指向
    配置里的具体那一条，``staff_id`` 与 ``dept`` 是责任方。事后问「这棒当时
    派给谁了」，看这条记录就够了。
    """

    seq: int
    stage: str
    role: str
    dept: str
    channel_id: str
    staff_id: str
    shift: str
    config_version: str
    resolved_at: datetime
    source_anchor: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "seq": self.seq,
            "stage": self.stage,
            "role": self.role,
            "dept": self.dept,
            "channel_id": self.channel_id,
            "staff_id": self.staff_id,
            "shift": self.shift,
            "config_version": self.config_version,
            "resolved_at": self.resolved_at.isoformat(sep=" "),
            "source_anchor": self.source_anchor,
        }


@dataclass
class Claim:
    """一条链当前的认领凭据。

    **一条链同一时刻只有一个 claim**：桶号是主键，责任方随环节推进换人。

    ``lease`` 是这份认领的**租约**（到期时间 + 心跳时间）。锁只解决并发，
    租约解决宕机：责任人断线不续租，租约到期即被回收，棒回到待认领。
    """

    bag_no: str
    seq: int
    channel_id: str
    staff_id: str
    dept: str
    role: str
    shift: str
    claimed_at: datetime
    config_version: str = ""
    source_anchor: str = ""
    lease: ClaimLease | None = None

    def to_dict(self, at: datetime | None = None) -> dict[str, Any]:
        return {
            "bag_no": self.bag_no,
            "seq": self.seq,
            "channel_id": self.channel_id,
            "staff_id": self.staff_id,
            "dept": self.dept,
            "role": self.role,
            "shift": self.shift,
            "claimed_at": self.claimed_at.isoformat(sep=" "),
            "config_version": self.config_version,
            "source_anchor": self.source_anchor,
            "lease": self.lease.to_dict(at) if self.lease else None,
        }


@dataclass
class ClaimOutcome:
    """一次领锁尝试的结果。"""

    granted: bool
    channel_id: str
    staff_id: str
    dept: str
    reason: str = ""
    code: str = ""
    holder_staff_id: str = ""
    claim: Claim | None = None
    released_stage: int | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "granted": self.granted,
            "channel_id": self.channel_id,
            "staff_id": self.staff_id,
            "dept": self.dept,
            "reason": self.reason,
            "code": self.code,
            "holder_staff_id": self.holder_staff_id,
            "released_stage": self.released_stage,
            "claim": self.claim.to_dict() if self.claim else None,
        }


@dataclass
class DispatchOutcome:
    """一次派发的完整结论。"""

    bag_no: str
    seq: int
    stage: str
    status: str
    reason_code: str
    reason: str
    config_version: str
    alert_level: str = "none"
    decision: RouteDecision | None = None
    attempts: list[ClaimOutcome] = field(default_factory=list)
    released_stage: int | None = None
    #: 停在原地且无人可派 —— 交给兜底路由接手（任务 24）
    fallback_required: bool = False
    #: 兜底路由的触发理由，写清楚「为什么没人接」
    fallback_reason: str = ""
    #: 兜底路由跑完后的摘要（试了几跳、升没升级、等了多久）。空字典表示
    #: 没走过兜底。**只存摘要不存对象**——派发层不 import 兜底层。
    fallback: dict[str, Any] = field(default_factory=dict)

    @property
    def dispatched(self) -> bool:
        return self.status == STATUS_DISPATCHED

    @property
    def needs_attention(self) -> bool:
        """需要在总览上标红（停在原地，没人可派）。"""
        return self.status == STATUS_STAYED

    def to_dict(self) -> dict[str, Any]:
        return {
            "bag_no": self.bag_no,
            "seq": self.seq,
            "stage": self.stage,
            "status": self.status,
            "reason_code": self.reason_code,
            "reason": self.reason,
            "alert_level": self.alert_level,
            "config_version": self.config_version,
            "decision": self.decision.to_dict() if self.decision else None,
            "attempts": [attempt.to_dict() for attempt in self.attempts],
            "released_stage": self.released_stage,
            "fallback_required": self.fallback_required,
            "fallback_reason": self.fallback_reason,
            "fallback": dict(self.fallback),
        }


def describe(outcome: DispatchOutcome) -> str:
    """把派发结论渲染成一句现场能直接念出来的话。"""
    if outcome.status == STATUS_DISPATCHED and outcome.decision is not None:
        decision = outcome.decision
        return (
            f"{outcome.stage}：棒已交给 {decision.dept}·{decision.staff_id}"
            f"（按路由表 {decision.config_version} 派发）"
        )
    if outcome.status == STATUS_SUPERSEDED:
        return f"{outcome.stage}：棒已由他人领走，本次不再重复派出"
    return f"{outcome.stage}：停在当前环节（{outcome.reason}）"


# ---------------------------------------------------------------------------
# 派发器
# ---------------------------------------------------------------------------


class Dispatcher:
    """把棒交到下一位责任人手上，并用 claim 锁 + 租约保证不串单、不挂死。

    **线程安全**：派发可能同时来自事件流、界面上的「立即派发」按钮和定时巡检，
    三条路会同时对同一条链发派发。claim 锁就是为这件事存在的——同一链同一时刻
    只允许一个责任方领到，其余的转下一棒。

    **租约**（第七条任务）：每次 claim 都带一份租约，时长**随环节时限取**。
    责任人处理中按周期续租；到期没续即被回收，环节回到待认领，交给兜底路由。

    参数
    ----
    registry:
        责任通道注册表（谁在线、谁在哪个科室、值班时段、哨兵状态）。
    route_table:
        版本化环节路由表。
    duty_resolver:
        可选的值班解析钩子，签名 ``(channel, at) -> bool``，返回该通道在给定
        时刻是否当班。接入值班表（:mod:`blood_audit.routing.duty`）后由它决定
        跨班与交接；未接入时（``None``）只看注册表里的在线状态。
    lease_policy:
        租约口径（租约多长、心跳多久一次）。未接入时用缺省口径。
    deadline_resolver:
        可选的环节时限解析钩子，签名 ``(chain, seq) -> int``，返回该环节的
        时限秒数。接入环节配置（``stages.yaml``）后租约时长随环节时限取；
        未接入时（``None``）租约取缺省长度。
    """

    def __init__(
        self,
        registry: ResponsibilityRegistry,
        route_table: RouteTable,
        *,
        duty_resolver: Callable[[ResponsibleChannel, datetime], bool] | None = None,
        lease_policy: LeasePolicy | None = None,
        deadline_resolver: Callable[[BagChain, int], int] | None = None,
    ) -> None:
        self._registry = registry
        self._routes = route_table
        self._duty_resolver = duty_resolver
        self._lease_policy = lease_policy or LeasePolicy()
        self._deadline_resolver = deadline_resolver
        self._lock = threading.RLock()
        self._claims: dict[str, Claim] = {}
        #: 回收台账：被回收过的认领留痕，键为袋号（一条链同时只有一个认领）
        self._reclaimed: dict[str, ReclaimRecord] = {}

    # -- 只读视图 ---------------------------------------------------------

    @property
    def registry(self) -> ResponsibilityRegistry:
        return self._registry

    @property
    def route_table(self) -> RouteTable:
        return self._routes

    @property
    def lease_policy(self) -> LeasePolicy:
        return self._lease_policy

    def holder(self, bag_no: str) -> Claim | None:
        """当前领着这条链的责任方；没人领则 ``None``。"""
        with self._lock:
            return self._claims.get(bag_no)

    def holders(self) -> dict[str, Claim]:
        with self._lock:
            return dict(self._claims)

    # -- 解析 -------------------------------------------------------------

    def resolve_rule(self, seq: int) -> RouteRule:
        return self._routes.by_seq(seq)

    def candidates(
        self,
        chain: BagChain,
        seq: int,
        *,
        at: datetime | None = None,
        shift: str = "",
    ) -> list[ResponsibleChannel]:
        """解析出该环节的候选责任通道（已按值班与在岗筛过）。

        顺序稳定：可派的在前，其后按 ``channel_id`` 排——同一份输入两次解析
        必须得到同一顺序，派发记录才可复核。
        """
        moment = at or datetime.now()
        matched = self._matched(chain, seq, shift=shift)
        if self._duty_resolver is not None:
            matched = [
                channel
                for channel in matched
                if self._duty_resolver(channel, moment)
            ]
        return matched

    def _matched(
        self, chain: BagChain, seq: int, *, shift: str = ""
    ) -> list[ResponsibleChannel]:
        """按环节配置与科室解析出**登记在册**的候选通道（不含值班过滤）。

        与 :meth:`candidates` 分开，是为了让派发能分清两种「没人接」：

        * 一个通道都没登记 → ``E_ROUTE_NO_CHANNEL``（该科室该岗位压根没通道）；
        * 通道在、但此刻没当班人 → ``E_ROUTE_NO_ON_DUTY``（排班空档，等下一班
          或走兜底路由）。
        """
        rule = self._routes.by_seq(seq)
        dept = rule.resolve_dept(chain)
        if not dept:
            return []
        matched = self._registry.candidates(rule.role, dept)
        if shift:
            matched = [channel for channel in matched if channel.shift == shift]
        return matched

    # -- claim 锁 ---------------------------------------------------------

    def claim(
        self,
        chain: BagChain,
        seq: int,
        channel: ResponsibleChannel,
        *,
        at: datetime | None = None,
    ) -> ClaimOutcome:
        """领锁：把这条链这一环认领到某个通道名下。

        * 没人领 → 领到，返回 ``granted=True``；
        * 已被人领了**同一环** → 领不到（``E_CLAIM_CONFLICT``），本次转下一棒；
        * 已有人领了**更早的环节**（那一环已经做完，链往前走）→ 先释放旧认领，
          再领当前环。

        领到手的同时**签下一份租约**：到期时间按环节时限算，心跳时间记为领取
        时刻。租约到期没续，认领会被自动回收——锁不会自己解，租约会。
        """
        moment = at or datetime.now()
        rule = self._routes.by_seq(seq)
        with self._lock:
            existing = self._claims.get(chain.bag_no)
            released_stage: int | None = None
            if existing is not None:
                if existing.seq == seq:
                    return ClaimOutcome(
                        granted=False,
                        channel_id=channel.channel_id,
                        staff_id=channel.staff_id,
                        dept=channel.dept,
                        reason=(
                            f"本环已由 {existing.dept}·{existing.staff_id} 认领，"
                            "棒不重复派出"
                        ),
                        code="E_CLAIM_CONFLICT",
                        holder_staff_id=existing.staff_id,
                    )
                if existing.seq < seq:
                    released_stage = existing.seq
                    del self._claims[chain.bag_no]
                else:
                    return ClaimOutcome(
                        granted=False,
                        channel_id=channel.channel_id,
                        staff_id=channel.staff_id,
                        dept=channel.dept,
                        reason=(
                            f"本链已认领到更靠后的环节 {existing.seq}，"
                            "不能往回认领"
                        ),
                        code="E_CLAIM_CONFLICT",
                        holder_staff_id=existing.staff_id,
                    )
            anchor = _anchor(self._routes, rule)
            lease_seconds = self.lease_seconds_for(chain, seq)
            lease = ClaimLease(
                bag_no=chain.bag_no,
                seq=seq,
                channel_id=channel.channel_id,
                staff_id=channel.staff_id,
                dept=channel.dept,
                lease_seconds=lease_seconds,
                claimed_at=moment,
                heartbeat_at=moment,
                expires_at=moment + timedelta(seconds=lease_seconds),
                config_version=self._routes.version,
                source_anchor=anchor,
            )
            claim = Claim(
                bag_no=chain.bag_no,
                seq=seq,
                channel_id=channel.channel_id,
                staff_id=channel.staff_id,
                dept=channel.dept,
                role=channel.role,
                shift=channel.shift,
                claimed_at=moment,
                config_version=self._routes.version,
                source_anchor=anchor,
                lease=lease,
            )
            self._claims[chain.bag_no] = claim
        return ClaimOutcome(
            granted=True,
            channel_id=channel.channel_id,
            staff_id=channel.staff_id,
            dept=channel.dept,
            reason="认领成功",
            code="",
            claim=claim,
            released_stage=released_stage,
        )

    # -- 租约 -------------------------------------------------------------

    def lease_seconds_for(self, chain: BagChain, seq: int) -> int:
        """这一环的租约多长：**随环节时限取**。

        环节时限解析不到（未接环节配置）时取缺省租约长度。
        """
        deadline_seconds: int | None = None
        if self._deadline_resolver is not None:
            deadline_seconds = self._deadline_resolver(chain, seq)
        return self._lease_policy.lease_seconds_for(deadline_seconds)

    def renew(
        self,
        bag_no: str,
        staff_id: str,
        *,
        at: datetime | None = None,
    ) -> LeaseOutcome:
        """续租（心跳）：责任方处理中按周期续一次。

        三种拒绝，各有固定码：

        * ``E_LEASE_NOT_FOUND`` —— 这条链没有生效的认领（还没人领或已被回收）；
        * ``E_LEASE_NOT_HOLDER`` —— 持租约的不是你；
        * ``E_LEASE_EXPIRED`` —— 租约已到期，**责任人视为失联**（``lost_contact``
          为真，调用方据此触发回收与升级）。

        续租成功不写事件链——**心跳不是业务事实**，写进去会把事件链冲垮；真正
        要留痕的是回收与释放。
        """
        moment = at or datetime.now()
        with self._lock:
            claim = self._claims.get(bag_no)
            if claim is None or claim.lease is None:
                return LeaseOutcome(
                    action="renew",
                    ok=False,
                    bag_no=bag_no,
                    staff_id=staff_id,
                    reason="这条链当前没有生效的认领租约，续租无处可续",
                    code="E_LEASE_NOT_FOUND",
                )
            lease = claim.lease
            if lease.staff_id != staff_id:
                return LeaseOutcome(
                    action="renew",
                    ok=False,
                    bag_no=bag_no,
                    seq=lease.seq,
                    staff_id=staff_id,
                    dept=lease.dept,
                    reason=(
                        f"本环由 {lease.dept}·{lease.staff_id} 认领，"
                        f"{staff_id} 不能续租"
                    ),
                    code="E_LEASE_NOT_HOLDER",
                    lease_seconds=lease.lease_seconds,
                    expires_at=lease.expires_at,
                    renew_count=lease.renew_count,
                )
            if lease.is_expired(moment):
                return LeaseOutcome(
                    action="renew",
                    ok=False,
                    bag_no=bag_no,
                    seq=lease.seq,
                    staff_id=staff_id,
                    dept=lease.dept,
                    reason=(
                        f"租约已于 {lease.expires_at.strftime('%Y-%m-%d %H:%M:%S')} "
                        "到期未续，责任人视为失联"
                    ),
                    code="E_LEASE_EXPIRED",
                    lease_seconds=lease.lease_seconds,
                    expires_at=lease.expires_at,
                    renew_count=lease.renew_count,
                    lost_contact=True,
                )
            lease.renew(moment)
            return LeaseOutcome(
                action="renew",
                ok=True,
                bag_no=bag_no,
                seq=lease.seq,
                staff_id=lease.staff_id,
                dept=lease.dept,
                reason="续租成功",
                code="",
                lease_seconds=lease.lease_seconds,
                expires_at=lease.expires_at,
                renew_count=lease.renew_count,
            )

    def reclaim_expired(
        self,
        chain: BagChain,
        *,
        at: datetime | None = None,
    ) -> LeaseOutcome | None:
        """回收这条链上**已到期**的认领。

        回收做三件事，缺一件都不算回收：

        1. **释放认领**——棒回到待认领，交给兜底路由（第 24 条）；
        2. **事件链留痕**——记一条「责任人失联」，带前一责任人工号、租约时长与
           回收原因；
        3. **节点上写明**——当前环节节点备注写清「待认领：责任人失联」，界面上
           不会只看到一个光秃秃的「待认领」。

        租约**没到期就不动**——宁可让人多占一会儿，也不把还在干活的人的棒抢走。
        """
        moment = at or datetime.now()
        with self._lock:
            claim = self._claims.get(chain.bag_no)
            if claim is None or claim.lease is None:
                return None
            lease = claim.lease
            if not lease.is_expired(moment):
                return None
            stage = self._safe_stage(chain, claim.seq)
            reason = (
                f"责任人失联：{lease.dept}·{lease.staff_id} 的认领租约"
                f"（{lease.lease_seconds} 秒）于 "
                f"{lease.expires_at.strftime('%Y-%m-%d %H:%M:%S')} 到期未续"
            )
            record = ReclaimRecord(
                bag_no=chain.bag_no,
                seq=claim.seq,
                stage=stage,
                channel_id=lease.channel_id,
                staff_id=lease.staff_id,
                dept=lease.dept,
                lease_seconds=lease.lease_seconds,
                claimed_at=lease.claimed_at,
                expired_at=lease.expires_at,
                reclaimed_at=moment,
                reason=reason,
            )
            del self._claims[chain.bag_no]
            self._reclaimed[chain.bag_no] = record

        self._append_event(
            chain,
            EVENT_LEASE_EXPIRED,
            subject=record.staff_id,
            at=moment,
            detail={
                "seq": record.seq,
                "stage": record.stage,
                "previous_staff_id": record.staff_id,
                "previous_dept": record.dept,
                "previous_channel_id": record.channel_id,
                "lease_seconds": record.lease_seconds,
                "claimed_at": record.claimed_at.isoformat(sep=" "),
                "expires_at": record.expired_at.isoformat(sep=" "),
                "reclaimed_at": record.reclaimed_at.isoformat(sep=" "),
                "renew_count": lease.renew_count,
                "reason": record.reason,
                "code": record.code,
                "config_version": self._routes.version,
                "fallback_required": True,
                "fallback_reason": record.reason,
            },
        )
        node = self._current_node(chain)
        if node is not None and node.seq == record.seq:
            node.note = f"待认领：{record.reason}"

        return LeaseOutcome(
            action="reclaim",
            ok=True,
            bag_no=chain.bag_no,
            seq=record.seq,
            staff_id=record.staff_id,
            dept=record.dept,
            reason=record.reason,
            code=record.code,
            lease_seconds=record.lease_seconds,
            expires_at=record.expired_at,
            renew_count=lease.renew_count,
            lost_contact=True,
            fallback_required=True,
            fallback_reason=record.reason,
        )

    def expire_claims(self, *, at: datetime | None = None) -> list[ReclaimRecord]:
        """扫描所有认领，把**已到期**的挑出来（不释放，供上层逐条处理）。

        派发器自己不知道链对象（链在受理层），因此这一层只做「哪些租约到期了」
        的判定与回收，真正的释放与留痕由上层拿着链来做。
        """
        moment = at or datetime.now()
        with self._lock:
            expired: list[ReclaimRecord] = []
            for bag_no, claim in list(self._claims.items()):
                lease = claim.lease
                if lease is None or not lease.is_expired(moment):
                    continue
                expired.append(
                    ReclaimRecord(
                        bag_no=bag_no,
                        seq=claim.seq,
                        stage="",
                        channel_id=lease.channel_id,
                        staff_id=lease.staff_id,
                        dept=lease.dept,
                        lease_seconds=lease.lease_seconds,
                        claimed_at=lease.claimed_at,
                        expired_at=lease.expires_at,
                        reclaimed_at=moment,
                        reason=(
                            f"责任人失联：{lease.dept}·{lease.staff_id} 的认领租约"
                            f"（{lease.lease_seconds} 秒）于 "
                            f"{lease.expires_at.strftime('%Y-%m-%d %H:%M:%S')} 到期未续"
                        ),
                    )
                )
        return expired

    def require_holder(
        self,
        bag_no: str,
        staff_id: str,
        *,
        seq: int | None = None,
        at: datetime | None = None,
    ) -> Claim:
        """验明正身：**只有当前持租约的人能写这一环**。

        租约一回收，原责任人的写入就被拒——棒已经不在他手上了，他再提交就是
        替别人签字。三种拒绝各有固定码：

        * ``E_LEASE_NOT_FOUND`` —— 没有生效认领（还没人领）；
        * ``E_LEASE_NOT_HOLDER`` —— 持租约的是别人；
        * ``E_LEASE_EXPIRED`` —— 租约已到期回收（**原责任人**），或持有者本人
          租约已过期（失联）。
        """
        moment = at or datetime.now()
        with self._lock:
            claim = self._claims.get(bag_no)
            if claim is None or claim.lease is None:
                reclaimed = self._reclaimed.get(bag_no)
                if reclaimed is not None:
                    raise LeaseError(
                        f"本环的认领租约已到期回收（原责任人 "
                        f"{reclaimed.dept}·{reclaimed.staff_id}），不能再写这一环",
                        code="E_LEASE_EXPIRED",
                        field_path=f"chain.bag_no={bag_no}/claim",
                        value=reclaimed.staff_id,
                        source=reclaimed.reason,
                    )
                raise LeaseError(
                    "这条链当前没有生效的认领租约，先认领再操作",
                    code="E_LEASE_NOT_FOUND",
                    field_path=f"chain.bag_no={bag_no}/claim",
                    value=bag_no,
                    source=self._routes.source_path,
                )
            lease = claim.lease
            if seq is not None and claim.seq != seq:
                raise LeaseError(
                    f"你持有的是第 {claim.seq} 环的认领，不能写第 {seq} 环",
                    code="E_LEASE_NOT_HOLDER",
                    field_path=f"chain.bag_no={bag_no}/claim.seq",
                    value=seq,
                    source=claim.source_anchor,
                )
            if lease.staff_id != staff_id:
                raise LeaseError(
                    f"本环由 {lease.dept}·{lease.staff_id} 认领，"
                    f"{staff_id} 不能写这一环",
                    code="E_LEASE_NOT_HOLDER",
                    field_path=f"chain.bag_no={bag_no}/claim.staff_id",
                    value=staff_id,
                    source=claim.source_anchor,
                )
            if lease.is_expired(moment):
                raise LeaseError(
                    f"认领租约已于 {lease.expires_at.strftime('%Y-%m-%d %H:%M:%S')} "
                    "到期未续，责任人视为失联，不能再写这一环",
                    code="E_LEASE_EXPIRED",
                    field_path=f"chain.bag_no={bag_no}/claim.expires_at",
                    value=lease.expires_at,
                    source=claim.source_anchor,
                )
            return claim

    def reclaimed(self, bag_no: str) -> ReclaimRecord | None:
        """这条链最近一次被回收的认领（没有则 ``None``）。"""
        with self._lock:
            return self._reclaimed.get(bag_no)

    def reclaimed_records(self) -> list[ReclaimRecord]:
        with self._lock:
            return list(self._reclaimed.values())

    def release(
        self,
        bag_no: str,
        *,
        reason: str = "",
        chain: BagChain | None = None,
        at: datetime | None = None,
    ) -> bool:
        """释放一条链的认领（环节做完、链作废或交班时调用）。

        **释放也留痕**：给了链就把「前一责任人工号、租约时长、释放原因」写进
        事件链——事后查得到这一环在谁手上待过、多久、为什么换人。
        """
        moment = at or datetime.now()
        with self._lock:
            claim = self._claims.pop(bag_no, None)
        if claim is None:
            return False
        lease = claim.lease
        if chain is not None:
            self._append_event(
                chain,
                EVENT_CLAIM_RELEASED,
                subject=claim.staff_id,
                at=moment,
                detail={
                    "seq": claim.seq,
                    "previous_staff_id": claim.staff_id,
                    "previous_dept": claim.dept,
                    "previous_channel_id": claim.channel_id,
                    "lease_seconds": lease.lease_seconds if lease else 0,
                    "renew_count": lease.renew_count if lease else 0,
                    "reason": reason or "认领已释放",
                    "config_version": self._routes.version,
                },
            )
        return True

    def _safe_stage(self, chain: BagChain, seq: int) -> str:
        """取环节名（配置里查不到就留空，不猜）。"""
        try:
            return self._routes.by_seq(seq).stage
        except DispatchError:
            node = next((item for item in chain.stages if item.seq == seq), None)
            return node.stage if node is not None else ""

    # -- 派发 -------------------------------------------------------------

    def dispatch(
        self,
        chain: BagChain,
        seq: int,
        *,
        at: datetime | None = None,
        shift: str = "",
    ) -> DispatchOutcome:
        """把棒派给下一位责任人。

        三种结论：

        * ``dispatched`` —— 派出去了，棒在某个人手上；
        * ``superseded`` —— 棒已被别人领走，**转下一棒**（本次不再重复派出）；
        * ``stayed`` —— 停在当前环节并标红：没人可派（离线或通道不可达），
          或者配置里根本没有这个岗位的通道。**不自动派给旁岗**。
        """
        moment = at or datetime.now()
        rule = self._routes.by_seq(seq)
        dept = rule.resolve_dept(chain)
        version = self._routes.version

        if not dept:
            outcome = DispatchOutcome(
                bag_no=chain.bag_no,
                seq=seq,
                stage=rule.stage,
                status=STATUS_STAYED,
                reason_code="E_ROUTE_NO_CHANNEL",
                reason=(
                    "申请科室缺失，无法定位责任通道"
                    if rule.dept_from == "request_dept"
                    else "路由配置未写死科室"
                ),
                config_version=version,
                alert_level="red",
            )
            self._append_event(
                chain,
                EVENT_NO_CHANNEL,
                subject="",
                at=moment,
                detail={
                    "seq": seq,
                    "stage": rule.stage,
                    "role": rule.role,
                    "reason": outcome.reason,
                    "config_version": version,
                },
            )
            self._mark_stayed(chain, outcome.reason)
            return outcome

        candidates = self._matched(chain, seq, shift=shift)
        if not candidates:
            outcome = DispatchOutcome(
                bag_no=chain.bag_no,
                seq=seq,
                stage=rule.stage,
                status=STATUS_STAYED,
                reason_code="E_ROUTE_NO_CHANNEL",
                reason=f"{dept} 没有登记 {rule.role} 通道",
                config_version=version,
                alert_level="red",
                fallback_required=True,
                fallback_reason=f"{dept} 没有登记 {rule.role} 通道",
            )
            self._append_event(
                chain,
                EVENT_NO_CHANNEL,
                subject="",
                at=moment,
                detail={
                    "seq": seq,
                    "stage": rule.stage,
                    "role": rule.role,
                    "dept": dept,
                    "reason": outcome.reason,
                    "config_version": version,
                    "fallback_required": True,
                },
            )
            self._mark_stayed(chain, outcome.reason)
            return outcome

        # 值班表过滤：通道在册，但此刻没有当班人（排班空档）
        on_duty = candidates
        if self._duty_resolver is not None:
            on_duty = [
                channel for channel in candidates if self._duty_resolver(channel, moment)
            ]
        if not on_duty:
            reason = f"{dept} 的 {rule.role} 此刻没有当班人（按值班表）"
            outcome = DispatchOutcome(
                bag_no=chain.bag_no,
                seq=seq,
                stage=rule.stage,
                status=STATUS_STAYED,
                reason_code="E_ROUTE_NO_ON_DUTY",
                reason=reason,
                config_version=version,
                alert_level="red",
                fallback_required=True,
                fallback_reason=reason,
            )
            self._append_event(
                chain,
                EVENT_NO_ON_DUTY,
                subject="",
                at=moment,
                detail={
                    "seq": seq,
                    "stage": rule.stage,
                    "role": rule.role,
                    "dept": dept,
                    "reason": reason,
                    "candidates": [channel.to_dict() for channel in candidates],
                    "config_version": version,
                    "fallback_required": True,
                },
            )
            self._mark_stayed(chain, outcome.reason)
            return outcome

        available = [channel for channel in on_duty if channel.is_available]
        if not available:
            detail_reasons = [
                f"{channel.label}（"
                + ("通道不可达" if channel.sentinel else "不在岗")
                + "）"
                for channel in on_duty
            ]
            reason = f"{dept} 的 {rule.role} 当前无人可派：" + "、".join(detail_reasons)
            outcome = DispatchOutcome(
                bag_no=chain.bag_no,
                seq=seq,
                stage=rule.stage,
                status=STATUS_STAYED,
                reason_code="E_ROUTE_ALL_OFFLINE",
                reason=reason,
                config_version=version,
                alert_level="red",
                fallback_required=True,
                fallback_reason=reason,
            )
            self._append_event(
                chain,
                EVENT_ALL_OFFLINE,
                subject="",
                at=moment,
                detail={
                    "seq": seq,
                    "stage": rule.stage,
                    "role": rule.role,
                    "dept": dept,
                    "reason": outcome.reason,
                    "candidates": [channel.to_dict() for channel in on_duty],
                    "config_version": version,
                    "fallback_required": True,
                },
            )
            self._mark_stayed(chain, outcome.reason)
            return outcome

        attempts: list[ClaimOutcome] = []
        released_stage: int | None = None
        for channel in available:
            attempt = self.claim(chain, seq, channel, at=moment)
            attempts.append(attempt)
            if attempt.granted and attempt.claim is not None:
                released_stage = attempt.released_stage
                decision = RouteDecision(
                    seq=seq,
                    stage=rule.stage,
                    role=channel.role,
                    dept=channel.dept,
                    channel_id=channel.channel_id,
                    staff_id=channel.staff_id,
                    shift=channel.shift,
                    config_version=version,
                    resolved_at=moment,
                    source_anchor=attempt.claim.source_anchor,
                )
                outcome = DispatchOutcome(
                    bag_no=chain.bag_no,
                    seq=seq,
                    stage=rule.stage,
                    status=STATUS_DISPATCHED,
                    reason_code="",
                    reason=f"棒已交给 {channel.dept}·{channel.staff_id}",
                    config_version=version,
                    alert_level="none",
                    decision=decision,
                    attempts=attempts,
                    released_stage=released_stage,
                )
                self._append_event(
                    chain,
                    EVENT_DISPATCHED,
                    subject=channel.staff_id,
                    at=moment,
                    field_path=decision.source_anchor,
                    detail={
                        "seq": seq,
                        "stage": rule.stage,
                        "role": channel.role,
                        "dept": channel.dept,
                        "staff_id": channel.staff_id,
                        "channel_id": channel.channel_id,
                        "shift": channel.shift,
                        "config_version": version,
                        "source_anchor": decision.source_anchor,
                        "released_stage": released_stage,
                    },
                )
                self._mark_dispatched(chain, decision)
                return outcome

            # 领不到：棒已在别人手上 → 转下一棒，并写进事件链
            self._append_event(
                chain,
                EVENT_CLAIM_CONFLICT,
                subject=attempt.holder_staff_id,
                at=moment,
                detail={
                    "seq": seq,
                    "stage": rule.stage,
                    "dept": dept,
                    "role": rule.role,
                    "attempted_channel": channel.channel_id,
                    "attempted_staff_id": channel.staff_id,
                    "holder_staff_id": attempt.holder_staff_id,
                    "reason": attempt.reason,
                    "code": attempt.code,
                    "config_version": version,
                    "handover": "转下一棒",
                },
            )

        outcome = DispatchOutcome(
            bag_no=chain.bag_no,
            seq=seq,
            stage=rule.stage,
            status=STATUS_SUPERSEDED,
            reason_code="E_CLAIM_CONFLICT",
            reason="棒已由他人领走，转下一棒",
            config_version=version,
            alert_level="none",
            attempts=attempts,
        )
        return outcome

    # -- 事件链 -----------------------------------------------------------

    def _append_event(
        self,
        chain: BagChain,
        kind: str,
        *,
        subject: str,
        at: datetime,
        detail: dict[str, Any],
        field_path: str = "",
    ) -> EventRecord:
        """往事件链追加一条记录。

        **只增不改**：事件链是审计凭据，历史不可改写。序号在锁内分配，保证
        并发派发时序号不重不乱。
        """
        payload = dict(detail)
        payload.setdefault("at", at.isoformat(sep=" "))
        digest = hashlib.sha256(
            json.dumps(payload, ensure_ascii=False, sort_keys=True).encode("utf-8")
        ).hexdigest()[:16]
        with self._lock:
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

    # -- 链上回写 ---------------------------------------------------------

    def _current_node(self, chain: BagChain):
        return chain.stages[-1] if chain.stages else None

    def _mark_dispatched(self, chain: BagChain, decision: RouteDecision) -> None:
        """派发成功后，把责任方写回链上当前环节节点。"""
        node = self._current_node(chain)
        if node is None:
            return
        node.responsible = ResponsibleParty(
            staff_id=decision.staff_id,
            dept=decision.dept,
            shift=decision.shift,
        )

    def _mark_stayed(self, chain: BagChain, reason: str) -> None:
        """停在原地时，在当前环节节点上留一句人能看懂的话。"""
        node = self._current_node(chain)
        if node is None:
            return
        node.note = f"待认领：{reason}"


def _anchor(routes: RouteTable, rule: RouteRule) -> str:
    """路由配置的来源坐标：配置文件 + 版本 + 环节序号。

    事件锚点只存坐标、不存原始值——和受理层一个口径。
    """
    name = Path(routes.source_path).name if routes.source_path else "route_table.yaml"
    return f"{name}#{routes.version}/stages/seq={rule.seq}"
