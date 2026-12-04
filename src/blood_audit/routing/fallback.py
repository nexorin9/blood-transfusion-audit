"""兜底路由：找不到责任人时，链不停摆，但也不乱派。

上一层派发的口径是「找不到当班人 → 停在原地标红，**不自动派给旁岗**」。
这是对的：把配血的活派给医务科，看上去「有人在处理」，实际没人真处理。

但**停在原地不能是死等**。一条用血申请卡在「输血治疗知情同意」这一环，
界面上一行红字，没人知道该找谁、找了没有、等了多久——这正是「输血全程有没有
漏环」被拖到月度汇总才发现的老毛病。本模块把「找不到责任人」从**静默等待**
变成**可见的、有时限的、有记录的例外**：

1. **兜底阶梯**（``fallback.yaml``，版本化）——本科室备份人 → 同一梯队其他
   班次 → 输血科值班岗。**顺序即优先级**，逐跳尝试。
2. **每一跳都留痕**——尝试了谁、为什么跳到他、结果如何（领到 / 通道不可达 /
   不在岗 / 已被他人领走），写进事件链，事后能逐跳复核。
3. **不静默等待**——连续两跳无人认领即**升级**到三级升级链（护士长 → 输血科
   → 医务科，见任务 33）。本模块只负责**触发**并把升级请求记进事件链；
   升级链本身的配置与流转由任务 33 落地，接缝是 :attr:`FallbackRouter.escalation_hook`。
4. **链不被阻塞**——兜底期间这一环在总览上仍是「待认领」，但**看得见已尝试
   的跳数与等待时长**；兜底成功后责任方照常写回环节节点。

**谁能接兜底**（三条规则，逐跳判断）：

* **在册的通道**：有责任通道就按通道状态判——通道不可达（哨兵）或此刻不在岗，
  这一跳就算没人；
* **本科室备份人**：备份人**在班待命**，不在岗是正常的（他本来就不是当班人），
  只有通道真的挂了（哨兵）才算联系不上；册外没登记通道时按**临时通道**处理
  ——备份人在班、随时可联系，但不能记成一笔没有通道的派发；
* **其余对象**（同梯队其他班次、输血科值班岗）**必须在册**：不在责任通道
  注册表里的人，派了也没人接得住。

对应源产品客户端 crate 导出面上的**协调派发**职责（``pub use client::{CoordinatorMode,
EngineCoreClient, …}``）——同一个客户端里「协调派发」与「失联哨兵」
（``pub use transport::ENGINE_CORE_DEAD_SENTINEL``）是并排的两件事：派发出去
没人接，就转成哨兵与升级，而不是无声消失。本轮按同一职责划分自实现（源
``client.rs`` / ``transport.rs`` 本轮未摘录，只作语义参照）。
"""

from __future__ import annotations

import hashlib
import json
import threading
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any, Callable, Iterable

from ..models import BagChain, EventRecord, ResponsibleParty
from .dispatch import Dispatcher, RouteDecision, RouteTable
from .duty import DutyShift, DutyTable
from .registry import ResponsibleChannel, ResponsibilityRegistry

__all__ = [
    "DEFAULT_FALLBACK_CONFIG_PATH",
    "ESCALATION_LEVEL_NURSE_LEAD",
    "EVENT_FALLBACK_ATTEMPT",
    "EVENT_FALLBACK_DISPATCHED",
    "EVENT_FALLBACK_ESCALATED",
    "FALLBACK_ERROR_CODES",
    "FALLBACK_STATUS_DISPATCHED",
    "FALLBACK_STATUS_STAYED",
    "HOP_CLAIM_CONFLICT",
    "HOP_GRANTED",
    "HOP_NO_STAFF",
    "HOP_OFF_DUTY",
    "HOP_UNREACHABLE",
    "KIND_BACKUP",
    "KIND_BLOOD_BANK_DUTY",
    "KIND_SIBLING_SHIFT",
    "FallbackConfig",
    "FallbackError",
    "FallbackHop",
    "FallbackOutcome",
    "FallbackRouter",
    "FallbackTarget",
    "load_fallback_config",
]


#: 兜底路由配置的默认位置（随包分发，院内可另置一份用环境变量覆盖）
DEFAULT_FALLBACK_CONFIG_PATH = Path(__file__).parent / "fallback.yaml"

#: 兜底相关的事件类型（写进事件链的 kind）
EVENT_FALLBACK_ATTEMPT = "route.fallback_attempt"
EVENT_FALLBACK_DISPATCHED = "route.fallback_dispatched"
EVENT_FALLBACK_ESCALATED = "route.fallback_escalated"

#: 兜底阶梯的三跳
KIND_BACKUP = "dept_backup"  # 本科室备份人
KIND_SIBLING_SHIFT = "sibling_shift"  # 同一梯队其他班次
KIND_BLOOD_BANK_DUTY = "blood_bank_duty"  # 输血科值班岗

#: 单跳尝试的结果
HOP_GRANTED = "granted"  # 领到了，这一环有人接
HOP_NO_STAFF = "no_staff"  # 册外查无此人（不在责任通道注册表里）
HOP_OFF_DUTY = "off_duty"  # 在册，但此刻不在岗
HOP_UNREACHABLE = "unreachable"  # 在册，但通道不可达（哨兵）
HOP_CLAIM_CONFLICT = "claim_conflict"  # 棒已被他人领走

#: 兜底整体结论
FALLBACK_STATUS_DISPATCHED = "dispatched"  # 兜底成功，棒交到人手上
FALLBACK_STATUS_STAYED = "stayed"  # 走完阶梯仍无人认领，停在原地

#: 升级的级别：三级链的第一级（护士长）。升级链本身由任务 33 落地。
ESCALATION_LEVEL_NURSE_LEAD = 1

#: 兜底层固定错误码（码不随文案变，前端与导出物引用同一张表）
FALLBACK_ERROR_CODES: dict[str, dict[str, str]] = {
    "E_FALLBACK_CONFIG_INVALID": {
        "含义": "兜底路由配置非法（版本缺失、阶梯为空、升级阈值非正）",
        "处置": "核对 routing/fallback.yaml 的 version / ladder / escalate_after_hops 三处配置",
    },
    "E_FALLBACK_TARGET_UNAVAILABLE": {
        "含义": "兜底阶梯上的这一跳当前不可派（不在岗或通道不可达）",
        "处置": "按阶梯继续往下跳；连续两跳不可派即升级到护士长",
    },
    "E_FALLBACK_ESCALATED": {
        "含义": "连续两跳无人认领，已升级到三级升级链的第一级",
        "处置": "由护士长接手盯这一环；升级链的自动升级与关闭见升级模块",
    },
    "E_FALLBACK_NO_TARGET": {
        "含义": "兜底阶梯走完，一个可用对象都没找到",
        "处置": "核对值班表排班与责任通道注册表；确认这一环的责任岗位有人",
    },
}


class FallbackError(RuntimeError):
    """兜底层硬失败：配置非法。

    错误码固定（见 :data:`FALLBACK_ERROR_CODES`），错误里带来源坐标——错在哪
    一版配置的哪一条，现场能当场翻到。
    """

    def __init__(
        self,
        message: str,
        *,
        code: str = "E_FALLBACK_CONFIG_INVALID",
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
# 配置
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class FallbackLadderStep:
    """兜底阶梯上的一跳（配置形态）。"""

    kind: str
    label: str
    dept: str = ""
    role: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "kind": self.kind,
            "label": self.label,
            "dept": self.dept,
            "role": self.role,
        }


@dataclass(frozen=True)
class FallbackConfig:
    """版本化的兜底路由配置。

    ``version`` 随每次兜底记进事件链——事后能复核「当时是按哪一版口径找的人」。
    """

    version: str
    steps: tuple[FallbackLadderStep, ...]
    escalate_after_hops: int = 2
    source_path: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "version": self.version,
            "source_path": self.source_path,
            "escalate_after_hops": self.escalate_after_hops,
            "steps": [step.to_dict() for step in self.steps],
        }


def load_fallback_config(path: Path | str | None = None) -> FallbackConfig:
    """读并校验兜底路由配置。

    校验不通过一律 :class:`FallbackError`（``E_FALLBACK_CONFIG_INVALID``），
    **不静默按默认值继续跑**——兜底口径错了，链就会派给不该派的人。
    """
    import yaml

    config_path = Path(path) if path else DEFAULT_FALLBACK_CONFIG_PATH
    if not config_path.exists():
        raise FallbackError(
            f"兜底路由配置不存在：{config_path}",
            field_path="fallback.file",
            value=str(config_path),
            source=str(config_path),
        )
    raw = yaml.safe_load(config_path.read_text(encoding="utf-8")) or {}
    version = str(raw.get("version") or "").strip()
    if not version:
        raise FallbackError(
            "兜底路由配置缺 version",
            field_path="fallback.version",
            value=raw.get("version"),
            source=str(config_path),
        )
    threshold = raw.get("escalate_after_hops", 2)
    if not isinstance(threshold, int) or isinstance(threshold, bool) or threshold <= 0:
        raise FallbackError(
            f"升级阈值非法：{threshold!r}（应为正整数）",
            field_path="fallback.escalate_after_hops",
            value=threshold,
            source=str(config_path),
        )
    entries = list(raw.get("ladder") or [])
    if not entries:
        raise FallbackError(
            "兜底路由配置里一个阶梯都没有",
            field_path="fallback.ladder",
            value=[],
            source=str(config_path),
        )
    steps: list[FallbackLadderStep] = []
    for index, item in enumerate(entries):
        where = f"fallback.ladder[{index}]"
        kind = str(item.get("kind") or "").strip()
        label = str(item.get("label") or "").strip()
        dept = str(item.get("dept") or "").strip()
        role = str(item.get("role") or "").strip()
        if kind not in (KIND_BACKUP, KIND_SIBLING_SHIFT, KIND_BLOOD_BANK_DUTY):
            raise FallbackError(
                f"兜底阶梯第 {index + 1} 跳的 kind {kind!r} 不认识，"
                f"认识的有：{'、'.join((KIND_BACKUP, KIND_SIBLING_SHIFT, KIND_BLOOD_BANK_DUTY))}",
                field_path=f"{where}.kind",
                value=kind,
                source=str(config_path),
            )
        if not label:
            raise FallbackError(
                f"兜底阶梯第 {index + 1} 跳缺 label",
                field_path=f"{where}.label",
                value=item.get("label"),
                source=str(config_path),
            )
        if kind == KIND_BLOOD_BANK_DUTY and (not dept or not role):
            raise FallbackError(
                f"兜底阶梯第 {index + 1} 跳是输血科值班岗，必须写死 dept 与 role",
                field_path=f"{where}.dept|role",
                value={"dept": dept, "role": role},
                source=str(config_path),
            )
        steps.append(
            FallbackLadderStep(kind=kind, label=label, dept=dept, role=role)
        )
    return FallbackConfig(
        version=version,
        steps=tuple(steps),
        escalate_after_hops=int(threshold),
        source_path=str(config_path),
    )


# ---------------------------------------------------------------------------
# 结论
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class FallbackTarget:
    """兜底阶梯上要试的一个人。

    ``staff_id`` 是**工号**——兜底找的是「这个班次上的那个人」，不是岗位。
    """

    kind: str
    label: str
    dept: str
    role: str
    staff_id: str
    shift: str = ""
    channel_id: str = ""
    reason: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "kind": self.kind,
            "label": self.label,
            "dept": self.dept,
            "role": self.role,
            "staff_id": self.staff_id,
            "shift": self.shift,
            "channel_id": self.channel_id,
            "reason": self.reason,
        }


@dataclass(frozen=True)
class FallbackHop:
    """一次兜底尝试的留痕。

    这一跳**尝试了谁、为什么跳到他、结果如何**都要能复核——事后问「这一环
    到底找过谁」，看这串记录就够了。
    """

    hop: int
    kind: str
    label: str
    dept: str
    role: str
    staff_id: str
    channel_id: str
    shift: str
    reason: str
    outcome: str
    code: str = ""
    at: datetime | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "hop": self.hop,
            "kind": self.kind,
            "label": self.label,
            "dept": self.dept,
            "role": self.role,
            "staff_id": self.staff_id,
            "channel_id": self.channel_id,
            "shift": self.shift,
            "reason": self.reason,
            "outcome": self.outcome,
            "code": self.code,
            "at": self.at.isoformat(sep=" ") if self.at else "",
        }


@dataclass
class FallbackOutcome:
    """一次兜底路由的完整结论。"""

    bag_no: str
    seq: int
    stage: str
    status: str
    reason_code: str
    reason: str
    hops: list[FallbackHop] = field(default_factory=list)
    decision: RouteDecision | None = None
    escalation_required: bool = False
    escalation: dict[str, Any] = field(default_factory=dict)
    waiting_since: datetime | None = None
    waiting_seconds: int = 0
    route_config_version: str = ""
    duty_version: str = ""
    fallback_config_version: str = ""

    @property
    def dispatched(self) -> bool:
        return self.status == FALLBACK_STATUS_DISPATCHED

    @property
    def attempted_hops(self) -> int:
        return len(self.hops)

    @property
    def failed_hops(self) -> int:
        return len([hop for hop in self.hops if hop.outcome != HOP_GRANTED])

    def to_dict(self) -> dict[str, Any]:
        return {
            "bag_no": self.bag_no,
            "seq": self.seq,
            "stage": self.stage,
            "status": self.status,
            "reason_code": self.reason_code,
            "reason": self.reason,
            "hops": [hop.to_dict() for hop in self.hops],
            "attempted_hops": self.attempted_hops,
            "failed_hops": self.failed_hops,
            "decision": self.decision.to_dict() if self.decision else None,
            "escalation_required": self.escalation_required,
            "escalation": dict(self.escalation),
            "waiting_since": (
                self.waiting_since.isoformat(sep=" ") if self.waiting_since else ""
            ),
            "waiting_seconds": self.waiting_seconds,
            "route_config_version": self.route_config_version,
            "duty_version": self.duty_version,
            "fallback_config_version": self.fallback_config_version,
        }


# ---------------------------------------------------------------------------
# 兜底路由
# ---------------------------------------------------------------------------


class FallbackRouter:
    """没人在线时的兜底路由：逐跳找人，找不到就升级。

    参数
    ----
    registry:
        责任通道注册表（谁在线、谁的通道不可达）。
    duty_table:
        版本化值班表（当班人、备份人、其他班次）。
    route_table:
        版本化环节路由表（这一环本该归哪个科室哪个岗位）。
    dispatcher:
        派发器（认领用它的 claim 锁——兜底不另开一把锁）。
    config:
        兜底阶梯配置。缺省读随包分发的 ``fallback.yaml``。
    escalation_hook:
        升级钩子，签名 ``(context: dict) -> dict | None``。**任务 33 的接缝**：
        连续两跳无人认领时调用它发起升级；未接入时（``None``）只把升级请求记
        进事件链，等升级链落地后由它接手流转。
    """

    def __init__(
        self,
        registry: ResponsibilityRegistry,
        duty_table: DutyTable,
        route_table: RouteTable,
        dispatcher: Dispatcher,
        *,
        config: FallbackConfig | None = None,
        escalation_hook: Callable[[dict[str, Any]], dict[str, Any] | None] | None = None,
    ) -> None:
        self._registry = registry
        self._duty = duty_table
        self._routes = route_table
        self._dispatcher = dispatcher
        self._config = config or load_fallback_config()
        self._escalation_hook = escalation_hook
        self._lock = threading.RLock()
        #: 每一环开始等人的时刻（用于算「已经等了多久」）
        self._waiting_since: dict[tuple[str, int], datetime] = {}

    # -- 只读视图 ---------------------------------------------------------

    @property
    def config(self) -> FallbackConfig:
        return self._config

    def bind_escalation_hook(
        self, hook: Callable[[dict[str, Any]], dict[str, Any] | None] | None
    ) -> None:
        """接上升级钩子（构造之后也能接）。

        接线层是后装的：兜底路由先建，接线层拿到它之后才把升级链接上。接上后
        连续两跳无人认领会**真的开出升级单**，而不是只把升级请求记在事件链里。
        """
        self._escalation_hook = hook

    @property
    def duty_table(self) -> DutyTable:
        return self._duty

    @property
    def route_table(self) -> RouteTable:
        return self._routes

    def waiting_since(self, bag_no: str, seq: int) -> datetime | None:
        with self._lock:
            return self._waiting_since.get((bag_no, seq))

    # -- 阶梯解析 ---------------------------------------------------------

    def ladder_for(
        self,
        chain: BagChain,
        seq: int,
        *,
        at: datetime | None = None,
        exclude_staff_ids: Iterable[str] | None = None,
    ) -> list[FallbackTarget]:
        """解析兜底阶梯：这一环依次该找谁。

        顺序固定：**本科室备份人 → 同一梯队其他班次 → 输血科值班岗**。
        同一份输入两次解析必须得到同一顺序与同一批人，派发记录才可复核。

        ``exclude_staff_ids`` 是**刚刚失联的人**：租约到期被回收后，不能又把
        棒递回他手上——那不是兜底，那是原样退回。
        """
        moment = at or datetime.now()
        rule = self._routes.by_seq(seq)
        dept = rule.resolve_dept(chain)
        role = rule.role
        excluded = {item for item in (exclude_staff_ids or ()) if item}
        targets: list[FallbackTarget] = []
        seen: set[str] = set()

        for step in self._config.steps:
            for target in self._targets_for_step(step, dept, role, at=moment):
                if not target.staff_id or target.staff_id in seen:
                    continue
                if target.staff_id in excluded:
                    continue
                seen.add(target.staff_id)
                targets.append(target)
        return targets

    def _targets_for_step(
        self, step: FallbackLadderStep, dept: str, role: str, *, at: datetime
    ) -> list[FallbackTarget]:
        """按一跳的种类解析出要试的人。"""
        if step.kind == KIND_BACKUP:
            return self._backup_targets(dept, role, at=at)
        if step.kind == KIND_SIBLING_SHIFT:
            return self._sibling_targets(dept, role, at=at)
        return self._blood_bank_targets(step, at=at)

    def _backup_targets(
        self, dept: str, role: str, *, at: datetime
    ) -> list[FallbackTarget]:
        """本科室备份人：同科室同岗位的备份工号。

        排班空档（本班压根没人）时取**最近一个班次**的备份人——空档不等于没人
        可找，备份人就是那个空档里的兜底。
        """
        resolution = self._duty.resolve(dept, role, at)
        staff_id = resolution.backup_staff_id
        shift = resolution.shift
        reason = "本班当班人不可派，先找本科室备份人"
        if not staff_id:
            nearest = self._nearest_shift(dept, role, at)
            if nearest is None:
                return []
            staff_id = nearest.backup_staff_id
            shift = nearest.shift
            reason = (
                f"{dept} 的 {role} 此刻排班空档，取最近班次"
                f"（{nearest.shift}）的备份人"
            )
        if not staff_id:
            return []
        channel = self._registered_channel(dept, role, staff_id)
        return [
            FallbackTarget(
                kind=KIND_BACKUP,
                label="本科室备份人",
                dept=dept,
                role=role,
                staff_id=staff_id,
                shift=shift,
                channel_id=channel.channel_id if channel else "",
                reason=reason,
            )
        ]

    def _sibling_targets(
        self, dept: str, role: str, *, at: datetime
    ) -> list[FallbackTarget]:
        """同一梯队其他班次：同科室同岗位的其他班次当班人。

        梯队内的活梯队内的人先接——比跨科室乱派人靠谱。当前当班的那一班
        不算「其他班次」。
        """
        resolution = self._duty.resolve(dept, role, at)
        current_shift = resolution.shift
        targets: list[FallbackTarget] = []
        for shift in self._duty.shifts_for(dept, role):
            if shift.shift == current_shift:
                continue
            if not shift.staff_id:
                continue
            channel = self._registered_channel(dept, role, shift.staff_id)
            targets.append(
                FallbackTarget(
                    kind=KIND_SIBLING_SHIFT,
                    label="同一梯队其他班次",
                    dept=dept,
                    role=role,
                    staff_id=shift.staff_id,
                    shift=shift.shift,
                    channel_id=channel.channel_id if channel else "",
                    reason=f"同一梯队（{dept}·{role}）的{shift.shift}当班人",
                )
            )
        return targets

    def _blood_bank_targets(
        self, step: FallbackLadderStep, *, at: datetime
    ) -> list[FallbackTarget]:
        """输血科值班岗：全院兜底的最后一道。

        输血科是这条业务链上唯一 24 小时在的科室——它的值班岗是「实在没人
        认领时唯一还接得住」的那一个。
        """
        resolution = self._duty.resolve(step.dept, step.role, at)
        staff_id = resolution.staff_id
        reason = f"{step.dept} {step.role}值班岗（全院兜底）"
        if not staff_id:
            nearest = self._nearest_shift(step.dept, step.role, at)
            if nearest is None:
                return []
            staff_id = nearest.staff_id
            reason = (
                f"{step.dept} {step.role}此刻无人值班，取最近班次"
                f"（{nearest.shift}）当班人（全院兜底）"
            )
        if not staff_id:
            return []
        channel = self._registered_channel(step.dept, step.role, staff_id)
        return [
            FallbackTarget(
                kind=KIND_BLOOD_BANK_DUTY,
                label=step.label,
                dept=step.dept,
                role=step.role,
                staff_id=staff_id,
                shift=resolution.shift,
                channel_id=channel.channel_id if channel else "",
                reason=reason,
            )
        ]

    def _registered_channel(
        self, dept: str, role: str, staff_id: str
    ) -> ResponsibleChannel | None:
        """注册表里这个人的通道（没有则 ``None``）。"""
        for channel in self._registry.candidates(role, dept):
            if channel.staff_id == staff_id:
                return channel
        return None

    def _nearest_shift(self, dept: str, role: str, at: datetime) -> DutyShift | None:
        """离 ``at`` 最近的班次（优先未来那一班）。"""
        spans: list[tuple[datetime, DutyShift]] = []
        for shift in self._duty.shifts_for(dept, role):
            for begin, _finish in shift.occurrences(at):
                spans.append((begin, shift))
        if not spans:
            return None
        spans.sort(key=lambda item: (abs((item[0] - at).total_seconds()), item[0] < at))
        return spans[0][1]

    # -- 兜底主路径 -------------------------------------------------------

    def route(
        self,
        chain: BagChain,
        seq: int,
        *,
        at: datetime | None = None,
        exclude_staff_ids: Iterable[str] | None = None,
    ) -> FallbackOutcome:
        """走兜底阶梯：逐跳找人，找到就把棒交出去。

        三种结论：

        * ``dispatched`` —— 某一跳领到了，这一环有人接；
        * ``stayed`` —— 阶梯走完仍无人认领，**停在原地**（不静默等待：
          已尝试的跳数与等待时长都留在结论里，升级请求已发出）。

        每跳都写一条事件链记录（``route.fallback_attempt``），领到了再补一条
        ``route.fallback_dispatched``，升级了再补一条 ``route.fallback_escalated``。

        ``exclude_staff_ids`` 排除**刚刚失联的人**——租约到期被回收后不能再把
        棒递回他手上。
        """
        moment = at or datetime.now()
        rule = self._routes.by_seq(seq)
        dept = rule.resolve_dept(chain)
        version = self._config.version
        duty_version = self._duty.version

        waiting_since = self._register_waiting(chain, seq, moment)

        hops: list[FallbackHop] = []
        escalation: dict[str, Any] = {}
        escalated = False
        targets = self.ladder_for(
            chain, seq, at=moment, exclude_staff_ids=exclude_staff_ids
        )

        for index, target in enumerate(targets, start=1):
            channel, blocked_outcome, blocked_code = self._resolve_channel(target)
            if blocked_outcome is not None:
                hop = FallbackHop(
                    hop=index,
                    kind=target.kind,
                    label=target.label,
                    dept=target.dept,
                    role=target.role,
                    staff_id=target.staff_id,
                    channel_id=channel.channel_id if channel else target.channel_id,
                    shift=target.shift,
                    reason=target.reason,
                    outcome=blocked_outcome,
                    code=blocked_code,
                    at=moment,
                )
                hops.append(hop)
                self._append_attempt(chain, hop)
            else:
                attempt = self._dispatcher.claim(chain, seq, channel, at=moment)
                if attempt.granted and attempt.claim is not None:
                    hop = FallbackHop(
                        hop=index,
                        kind=target.kind,
                        label=target.label,
                        dept=target.dept,
                        role=target.role,
                        staff_id=target.staff_id,
                        channel_id=channel.channel_id,
                        shift=target.shift,
                        reason=target.reason,
                        outcome=HOP_GRANTED,
                        at=moment,
                    )
                    hops.append(hop)
                    self._append_attempt(chain, hop)
                    decision = self._decision(chain, seq, rule, channel, attempt, moment)
                    self._append_dispatched(chain, hop, decision)
                    self._mark_responsible(chain, decision)
                    self._clear_waiting(chain, seq)
                    if escalated:
                        escalation = dict(escalation)
                        escalation["resolved_by"] = channel.staff_id
                        escalation["resolved_at"] = moment.isoformat(sep=" ")
                    return FallbackOutcome(
                        bag_no=chain.bag_no,
                        seq=seq,
                        stage=rule.stage,
                        status=FALLBACK_STATUS_DISPATCHED,
                        reason_code="",
                        reason=(
                            f"兜底第 {index} 跳派给 {channel.dept}·{channel.staff_id}"
                            f"（{target.label}）"
                        ),
                        hops=hops,
                        decision=decision,
                        escalation_required=escalated,
                        escalation=escalation,
                        waiting_since=waiting_since,
                        waiting_seconds=self._waited(waiting_since, moment),
                        route_config_version=self._routes.version,
                        duty_version=duty_version,
                        fallback_config_version=version,
                    )
                hop = FallbackHop(
                    hop=index,
                    kind=target.kind,
                    label=target.label,
                    dept=target.dept,
                    role=target.role,
                    staff_id=target.staff_id,
                    channel_id=channel.channel_id,
                    shift=target.shift,
                    reason=target.reason,
                    outcome=HOP_CLAIM_CONFLICT,
                    code=attempt.code,
                    at=moment,
                )
                hops.append(hop)
                self._append_attempt(chain, hop)

            # 连续几跳无人认领即升级——**不静默等待**
            if (
                not escalated
                and len([item for item in hops if item.outcome != HOP_GRANTED])
                >= self._config.escalate_after_hops
            ):
                escalated = True
                escalation = self._trigger_escalation(chain, seq, rule, hops, at=moment)

        # 阶梯走完仍无人认领：停在原地，但不是静默等待
        self._mark_stayed(chain, hops)
        reason = (
            f"兜底阶梯走完（{len(hops)} 跳）仍无人认领"
            + ("，已升级" if escalated else "")
        )
        return FallbackOutcome(
            bag_no=chain.bag_no,
            seq=seq,
            stage=rule.stage,
            status=FALLBACK_STATUS_STAYED,
            reason_code="E_FALLBACK_ESCALATED" if escalated else "E_FALLBACK_NO_TARGET",
            reason=reason,
            hops=hops,
            escalation_required=escalated,
            escalation=escalation,
            waiting_since=waiting_since,
            waiting_seconds=self._waited(waiting_since, moment),
            route_config_version=self._routes.version,
            duty_version=duty_version,
            fallback_config_version=version,
        )

    # -- 内部件 ------------------------------------------------------------

    def _resolve_channel(
        self, target: FallbackTarget
    ) -> tuple[ResponsibleChannel | None, str | None, str]:
        """这一跳能不能派。

        返回 ``(通道, 不可派时的结果, 错误码)``——通道为 ``None`` 且结果也是
        ``None`` 表示**可派**，调用方直接去 claim。
        """
        channel = self._registered_channel(target.dept, target.role, target.staff_id)
        if channel is not None:
            if channel.sentinel:
                return channel, HOP_UNREACHABLE, "E_FALLBACK_TARGET_UNAVAILABLE"
            if not channel.online and target.kind != KIND_BACKUP:
                # 备份人不在岗是正常的（他本来就不是当班人）；其余对象不在岗
                # 就是真的没人接。
                return channel, HOP_OFF_DUTY, "E_FALLBACK_TARGET_UNAVAILABLE"
            return channel, None, ""
        if target.kind == KIND_BACKUP:
            # 册外的备份人：备份人在班待命，随时可联系。给一条**临时通道**——
            # 不能记成一笔没有通道的派发。
            return (
                ResponsibleChannel(
                    channel_id=target.channel_id or _virtual_channel_id(target),
                    role=target.role,
                    staff_id=target.staff_id,
                    dept=target.dept,
                    shift=target.shift,
                    online=True,
                ),
                None,
                "",
            )
        # 其余对象不在册：派了也没人接得住。
        return None, HOP_NO_STAFF, "E_FALLBACK_NO_TARGET"

    def _register_waiting(
        self, chain: BagChain, seq: int, moment: datetime
    ) -> datetime:
        """记下「这一环从什么时候开始等人」。"""
        with self._lock:
            key = (chain.bag_no, seq)
            waiting_since = self._waiting_since.get(key)
            if waiting_since is None:
                node = chain.stages[-1] if chain.stages else None
                started = getattr(node, "started_at", None) if node else None
                waiting_since = started or moment
                self._waiting_since[key] = waiting_since
            return waiting_since

    def _clear_waiting(self, chain: BagChain, seq: int) -> None:
        """这一环有人接了，等待计时结束。"""
        with self._lock:
            self._waiting_since.pop((chain.bag_no, seq), None)

    def _decision(
        self,
        chain: BagChain,
        seq: int,
        rule: Any,
        channel: ResponsibleChannel,
        attempt: Any,
        moment: datetime,
    ) -> RouteDecision:
        """兜底派发成功的决策记录（与常规派发同一形状）。"""
        anchor = attempt.claim.source_anchor if attempt.claim else ""
        return RouteDecision(
            seq=seq,
            stage=rule.stage,
            role=channel.role,
            dept=channel.dept,
            channel_id=channel.channel_id,
            staff_id=channel.staff_id,
            shift=channel.shift,
            config_version=self._routes.version,
            resolved_at=moment,
            source_anchor=anchor,
        )

    def _trigger_escalation(
        self,
        chain: BagChain,
        seq: int,
        rule: Any,
        hops: list[FallbackHop],
        *,
        at: datetime,
    ) -> dict[str, Any]:
        """连续两跳无人认领 → 发起升级。

        本条只负责**触发**：升级请求带漏环详情、袋号、责任科室与已尝试的跳数，
        写进事件链；升级链本身的配置与流转由任务 33 落地（接缝是
        :attr:`escalation_hook`）。**没接升级链时也不静默**——升级请求照样
        留在事件链里，审核岗看得见「这一环已经往上找人了」。
        """
        context = {
            "bag_no": chain.bag_no,
            "seq": seq,
            "stage": rule.stage,
            "dept": rule.resolve_dept(chain),
            "role": rule.role,
            "at": at.isoformat(sep=" "),
            "hop_count": len(hops),
            "attempted": [hop.to_dict() for hop in hops],
            "route_config_version": self._routes.version,
            "duty_version": self._duty.version,
            "fallback_config_version": self._config.version,
            "reason": (
                f"{rule.stage}连续 {len(hops)} 跳无人认领，"
                "按兜底阶梯已找过："
                + "、".join(f"{hop.label}·{hop.staff_id}" for hop in hops)
            ),
        }
        result: dict[str, Any] = {}
        if self._escalation_hook is not None:
            handled = self._escalation_hook(context)
            result = dict(handled or {})
        record = {
            "level": ESCALATION_LEVEL_NURSE_LEAD,
            "requested_at": context["at"],
            "hop_count": len(hops),
            "attempted": context["attempted"],
            "reason": context["reason"],
            "duty_version": self._duty.version,
            "route_config_version": self._routes.version,
            "fallback_config_version": self._config.version,
            "handled": bool(result),
            "result": result,
        }
        self._append_escalated(chain, record, at=at)
        return record

    def _append_attempt(self, chain: BagChain, hop: FallbackHop) -> EventRecord:
        """一跳尝试写进事件链（只增不改）。"""
        return self._append_event(
            chain,
            EVENT_FALLBACK_ATTEMPT,
            at=hop.at or datetime.now(),
            subject=hop.staff_id,
            detail={
                "hop": hop.hop,
                "kind": hop.kind,
                "label": hop.label,
                "dept": hop.dept,
                "role": hop.role,
                "staff_id": hop.staff_id,
                "channel_id": hop.channel_id,
                "shift": hop.shift,
                "reason": hop.reason,
                "outcome": hop.outcome,
                "code": hop.code,
                "route_config_version": self._routes.version,
                "duty_version": self._duty.version,
                "fallback_config_version": self._config.version,
            },
        )

    def _append_dispatched(
        self, chain: BagChain, hop: FallbackHop, decision: RouteDecision
    ) -> EventRecord:
        """兜底派发成功写进事件链。"""
        return self._append_event(
            chain,
            EVENT_FALLBACK_DISPATCHED,
            at=hop.at or datetime.now(),
            subject=decision.staff_id,
            field_path=decision.source_anchor,
            detail={
                "hop": hop.hop,
                "kind": hop.kind,
                "label": hop.label,
                "dept": decision.dept,
                "role": decision.role,
                "staff_id": decision.staff_id,
                "channel_id": decision.channel_id,
                "shift": decision.shift,
                "seq": decision.seq,
                "stage": decision.stage,
                "source_anchor": decision.source_anchor,
                "route_config_version": decision.config_version,
                "duty_version": self._duty.version,
                "fallback_config_version": self._config.version,
            },
        )

    def _append_escalated(
        self, chain: BagChain, record: dict[str, Any], *, at: datetime
    ) -> EventRecord:
        """升级请求写进事件链。"""
        return self._append_event(
            chain,
            EVENT_FALLBACK_ESCALATED,
            at=at,
            subject=chain.request.requesting_dept,
            detail=dict(record),
        )

    def _append_event(
        self,
        chain: BagChain,
        kind: str,
        *,
        at: datetime,
        subject: str,
        detail: dict[str, Any],
        field_path: str = "",
    ) -> EventRecord:
        """往事件链追加一条记录（**只增不改**，序号连续）。"""
        payload = dict(detail)
        payload.setdefault("at", at.isoformat(sep=" "))
        digest = hashlib.sha256(
            json.dumps(payload, ensure_ascii=False, sort_keys=True, default=str).encode(
                "utf-8"
            )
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

    def _mark_responsible(self, chain: BagChain, decision: RouteDecision) -> None:
        """兜底成功后，把责任方写回链上当前环节节点。"""
        node = chain.stages[-1] if chain.stages else None
        if node is None:
            return
        node.responsible = ResponsibleParty(
            staff_id=decision.staff_id,
            dept=decision.dept,
            shift=decision.shift,
        )

    def _mark_stayed(self, chain: BagChain, hops: list[FallbackHop]) -> None:
        """停在原地时，在当前环节节点上留一句人能看懂的话。

        节点备注里写清**试过谁**——界面上不能只剩一个光秃秃的「待认领」。
        """
        node = chain.stages[-1] if chain.stages else None
        if node is None:
            return
        tried = "、".join(f"{hop.label}·{hop.staff_id}" for hop in hops) or "（无可派对象）"
        node.note = f"待认领：兜底已试 {len(hops)} 跳（{tried}），仍无人认领"

    @staticmethod
    def _waited(since: datetime | None, now: datetime) -> int:
        if since is None:
            return 0
        return max(0, int((now - since).total_seconds()))


def _virtual_channel_id(target: FallbackTarget) -> str:
    """兜底对象没有登记通道时的临时身份（可复算、可追）。"""
    payload = json.dumps(
        {
            "kind": target.kind,
            "dept": target.dept,
            "role": target.role,
            "staff_id": target.staff_id,
        },
        ensure_ascii=False,
        sort_keys=True,
    )
    digest = hashlib.sha256(payload.encode("utf-8")).hexdigest()[:8]
    return f"CH-FB-{digest}"
