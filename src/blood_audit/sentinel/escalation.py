"""三级升级链：护士长 → 输血科 → 医务科。

**告警发出去没人管，等于没发。** 漏环判出来了、通道失联了、兜底阶梯走完仍
无人认领——这些事都会停在一个人身上：「已经报了，但没人管」。上一班的人以为
下一班会看见，下一班的人以为系统会提醒——最后还是月度汇总翻台账才发现漏了
环。本模块把「没人管」变成**有状态、有时限、有记录的流转**：

1. **三级找人顺序写成配置**（``escalation.yaml``，版本化）：护士长 → 输血科 →
   医务科。每级带**响应时限**——发出去多久没人应答，自动升下一级。
2. **每一跳都留痕**：时间、事由、接收方（科室 + 岗位 + 工号）、响应结果与
   响应时长。**记录不可改写**——升级台账是审计凭据，改写等于毁证。
3. **同一漏环不重复开多条**：键是「袋号 + 环节序号」，同一个漏环只开一条
   升级；兜底路由升级与漏环判定升级**收敛到同一条**。
4. **响应即闭环**：接收方确认或处理完成后该条升级关闭，记录响应人与响应
   时刻。没响应就一直挂着并按时限往上走——不会「升到顶就没人管了」。

**为什么不静默**：
:class:`EscalationChain` 只提供追加接口（``open`` / ``respond`` / ``sweep``），
没有改写、没有删除。升级台账里留下的每一行都是「当时真的发生过」。

对应源产品客户端 crate 导出面上的**失联即异常**与**协调派发**职责
（``pub use transport::ENGINE_CORE_DEAD_SENTINEL`` 与 ``pub use client::{
CoordinatorMode, EngineCoreClient, …}``——把一件事交出去等人应答，不应答就走
异常路径；源 ``transport.rs`` / ``client.rs`` 本轮未摘录，只作语义参照）：
本轮按同一职责划分自实现并自测——**请求发出 → 等应答 → 超时走异常路径 → 应答
即闭环**，四段各自留痕。
"""

from __future__ import annotations

import threading
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Mapping

__all__ = [
    "CASE_CLOSED",
    "CASE_OPEN",
    "DEFAULT_ESCALATION_CONFIG_PATH",
    "ESCALATION_ERROR_CODES",
    "ESCALATION_LEVEL_BLOOD_BANK",
    "ESCALATION_LEVEL_MEDICAL_AFFAIRS",
    "ESCALATION_LEVEL_NURSE_LEAD",
    "RECORD_OPEN",
    "RECORD_RESPONDED",
    "RECORD_TIMEOUT",
    "EscalationCase",
    "EscalationChain",
    "EscalationConfig",
    "EscalationError",
    "EscalationLevel",
    "EscalationOutcome",
    "EscalationRecord",
    "load_escalation_config",
]


#: 升级链配置的默认位置（随包分发，院内可另置一份用环境变量覆盖）
DEFAULT_ESCALATION_CONFIG_PATH = Path(__file__).parent / "escalation.yaml"

#: 一级：责任科室的护士长
ESCALATION_LEVEL_NURSE_LEAD = 1
#: 二级：输血科
ESCALATION_LEVEL_BLOOD_BANK = 2
#: 三级：医务科
ESCALATION_LEVEL_MEDICAL_AFFAIRS = 3

#: 升级记录的状态
RECORD_OPEN = "open"  # 已发出，等响应
RECORD_TIMEOUT = "timeout"  # 这一级超时未响应（已升下一级 / 已到顶）
RECORD_RESPONDED = "responded"  # 接收方已响应（升级关闭）

#: 升级单的状态
CASE_OPEN = "open"  # 还在流转中
CASE_CLOSED = "closed"  # 已响应关闭


#: 升级层固定错误码（码不随文案变，前端与导出物引用同一张表）
ESCALATION_ERROR_CODES: dict[str, dict[str, str]] = {
    "E_ESCALATION_CONFIG_INVALID": {
        "含义": "升级链配置非法（版本缺失、级别缺失、响应时限非正、级别不连续）",
        "处置": "核对 sentinel/escalation.yaml 的 version / levels / response_minutes",
    },
    "E_ESCALATION_NOT_FOUND": {
        "含义": "找不到这条升级记录",
        "处置": "核对升级编号；升级单在受理台「升级台账」里可查",
    },
    "E_ESCALATION_ALREADY_CLOSED": {
        "含义": "这条升级已经关闭，不能再响应",
        "处置": "闭环的升级不再重复响应；需要重新升级请发起新的漏环或告警",
    },
    "E_ESCALATION_RESPONSE_REQUIRED": {
        "含义": "响应必须写明结果（确认 / 处理完成 / 无法处理及原因）",
        "处置": "响应正文填清楚处理结论；只有结论没有说明的响应事后没法复核",
    },
    "E_ESCALATION_RECORD_IMMUTABLE": {
        "含义": "升级记录不可改写",
        "处置": "升级台账只增不改；写错了另开一条说明，不要改旧记录",
    },
}


class EscalationError(RuntimeError):
    """升级层硬失败。

    错误码固定（见 :data:`ESCALATION_ERROR_CODES`），错误里带来源坐标——
    错在哪一版配置的哪一条，现场能当场翻到。
    """

    def __init__(
        self,
        message: str,
        *,
        code: str = "E_ESCALATION_CONFIG_INVALID",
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
class EscalationLevel:
    """升级链上的一级（配置形态）。

    ``dept`` 留空表示**跟着责任科室走**——护士长属于科室，不属于全院。
    ``staff_id`` 留空表示**按值班表解析当班人**；写死则优先于值班表。
    """

    level: int
    label: str
    role: str
    dept: str = ""
    staff_id: str = ""
    response_minutes: int = 15

    def to_dict(self) -> dict[str, Any]:
        return {
            "level": self.level,
            "label": self.label,
            "role": self.role,
            "dept": self.dept,
            "staff_id": self.staff_id,
            "response_minutes": self.response_minutes,
        }


@dataclass(frozen=True)
class EscalationConfig:
    """版本化的升级链配置。"""

    version: str
    levels: tuple[EscalationLevel, ...]
    source_path: str = ""

    @property
    def max_level(self) -> int:
        return max((item.level for item in self.levels), default=0)

    def level(self, level: int) -> EscalationLevel | None:
        """按级别取一级（没有就是 ``None``）。"""
        for item in self.levels:
            if item.level == level:
                return item
        return None

    def next_level(self, level: int) -> EscalationLevel | None:
        """下一个级别（已到顶返回 ``None``）。"""
        for item in sorted(self.levels, key=lambda entry: entry.level):
            if item.level > level:
                return item
        return None

    def to_dict(self) -> dict[str, Any]:
        return {
            "version": self.version,
            "source_path": self.source_path,
            "max_level": self.max_level,
            "levels": [item.to_dict() for item in self.levels],
        }


def load_escalation_config(path: Path | str | None = None) -> EscalationConfig:
    """读并校验升级链配置。

    校验不通过一律 :class:`EscalationError`（``E_ESCALATION_CONFIG_INVALID``），
    **不静默按默认值继续跑**——升级口径错了，等于告警发给了不该发的人。
    """
    import yaml

    config_path = Path(path) if path else DEFAULT_ESCALATION_CONFIG_PATH
    if not config_path.exists():
        raise EscalationError(
            f"升级链配置不存在：{config_path}",
            field_path="escalation.file",
            value=str(config_path),
            source=str(config_path),
        )
    raw = yaml.safe_load(config_path.read_text(encoding="utf-8")) or {}
    version = str(raw.get("version") or "").strip()
    if not version:
        raise EscalationError(
            "升级链配置缺 version",
            field_path="escalation.version",
            value=raw.get("version"),
            source=str(config_path),
        )
    entries = list(raw.get("levels") or [])
    if not entries:
        raise EscalationError(
            "升级链配置里一个级别都没有",
            field_path="escalation.levels",
            value=[],
            source=str(config_path),
        )
    levels: list[EscalationLevel] = []
    for index, item in enumerate(entries):
        where = f"escalation.levels[{index}]"
        level_no = item.get("level")
        if not isinstance(level_no, int) or isinstance(level_no, bool) or level_no <= 0:
            raise EscalationError(
                f"升级级别非法：{level_no!r}（应为正整数）",
                field_path=f"{where}.level",
                value=level_no,
                source=str(config_path),
            )
        label = str(item.get("label") or "").strip()
        if not label:
            raise EscalationError(
                f"升级第 {level_no} 级缺 label",
                field_path=f"{where}.label",
                value=item.get("label"),
                source=str(config_path),
            )
        role = str(item.get("role") or "").strip()
        if not role:
            raise EscalationError(
                f"升级第 {level_no} 级缺 role（接收岗位）",
                field_path=f"{where}.role",
                value=item.get("role"),
                source=str(config_path),
            )
        minutes = item.get("response_minutes", 15)
        if not isinstance(minutes, int) or isinstance(minutes, bool) or minutes <= 0:
            raise EscalationError(
                f"升级第 {level_no} 级的响应时限非法：{minutes!r}（应为正整数分钟）",
                field_path=f"{where}.response_minutes",
                value=minutes,
                source=str(config_path),
            )
        levels.append(
            EscalationLevel(
                level=level_no,
                label=label,
                role=role,
                dept=str(item.get("dept") or "").strip(),
                staff_id=str(item.get("staff_id") or "").strip(),
                response_minutes=int(minutes),
            )
        )
    numbers = sorted(item.level for item in levels)
    if numbers != list(range(1, len(numbers) + 1)):
        raise EscalationError(
            f"升级级别必须从 1 起连续：{numbers}",
            field_path="escalation.levels",
            value=numbers,
            source=str(config_path),
        )
    return EscalationConfig(
        version=version,
        levels=tuple(sorted(levels, key=lambda item: item.level)),
        source_path=str(config_path),
    )


# ---------------------------------------------------------------------------
# 记录与升级单
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class EscalationRecord:
    """升级链上的一跳（不可改写）。

    **每一跳都带齐五样**：时间（发出与到期）、事由、接收方（科室 + 岗位 +
    工号）、响应结果、响应时长。没响应的写 ``status=timeout``——**不响应的
    事实本身就是要留的痕**。
    """

    seq: int
    level: int
    label: str
    to_dept: str
    to_role: str
    to_staff: str
    reason: str
    requested_at: datetime
    due_at: datetime
    status: str = RECORD_OPEN
    responded_at: datetime | None = None
    response: str = ""
    response_seconds: int = 0
    responder: str = ""
    escalated_from: int = 0
    missed: dict[str, Any] = field(default_factory=dict)
    config_version: str = ""

    @property
    def staff_unassigned(self) -> bool:
        """接收人是否还没定（只到岗位，人待定）。"""
        return not self.to_staff.strip()

    @property
    def overdue_seconds(self) -> int:
        """发出到到期之间隔了多久（秒）。"""
        return max(0, int((self.due_at - self.requested_at).total_seconds()))

    def to_dict(self) -> dict[str, Any]:
        return {
            "seq": self.seq,
            "level": self.level,
            "label": self.label,
            "to_dept": self.to_dept,
            "to_role": self.to_role,
            "to_staff": self.to_staff,
            "staff_unassigned": self.staff_unassigned,
            "reason": self.reason,
            "requested_at": self.requested_at.isoformat(sep=" "),
            "due_at": self.due_at.isoformat(sep=" "),
            "status": self.status,
            "responded_at": (
                self.responded_at.isoformat(sep=" ") if self.responded_at else ""
            ),
            "response": self.response,
            "response_seconds": self.response_seconds,
            "responder": self.responder,
            "escalated_from": self.escalated_from,
            "missed": dict(self.missed),
            "config_version": self.config_version,
        }


@dataclass
class EscalationCase:
    """一条升级单：一个漏环（或一条待处置告警）从发出到关闭的全过程。

    ``records`` **只增不改**——升级台账是审计凭据。
    """

    escalation_id: str
    bag_no: str
    seq: int
    stage: str
    dept: str
    reason: str
    created_at: datetime
    config_version: str = ""
    missed: dict[str, Any] = field(default_factory=dict)
    records: list[EscalationRecord] = field(default_factory=list)
    status: str = CASE_OPEN
    closed_at: datetime | None = None
    closed_by: str = ""

    # -- 只读视图 ---------------------------------------------------------

    @property
    def is_open(self) -> bool:
        return self.status == CASE_OPEN

    @property
    def current(self) -> EscalationRecord | None:
        """当前这一跳（最后一条记录）。"""
        return self.records[-1] if self.records else None

    @property
    def pending_level(self) -> int:
        """还在等人响应的那一级（0 = 没有在等的，已超时或已关闭）。"""
        current = self.current
        if current is None or current.status != RECORD_OPEN:
            return 0
        return current.level

    @property
    def at_top_level(self) -> bool:
        """是否已经升到最高一级。"""
        current = self.current
        return current is not None and current.level >= self.max_level_hint

    #: 最高一级（由 :class:`EscalationChain` 在装配时写入）
    max_level_hint: int = ESCALATION_LEVEL_MEDICAL_AFFAIRS

    @property
    def waiting_seconds(self) -> int:
        """从发出到此刻等了多久（秒）。"""
        current = self.current
        if current is None:
            return 0
        return max(0, int((datetime.now() - current.requested_at).total_seconds()))

    def to_dict(self) -> dict[str, Any]:
        return {
            "escalation_id": self.escalation_id,
            "bag_no": self.bag_no,
            "seq": self.seq,
            "stage": self.stage,
            "dept": self.dept,
            "reason": self.reason,
            "status": self.status,
            "created_at": self.created_at.isoformat(sep=" "),
            "closed_at": self.closed_at.isoformat(sep=" ") if self.closed_at else "",
            "closed_by": self.closed_by,
            "current_level": self.pending_level,
            "max_level": self.max_level_hint,
            "at_top_level": self.at_top_level,
            "config_version": self.config_version,
            "missed": dict(self.missed),
            "records": [record.to_dict() for record in self.records],
        }


@dataclass(frozen=True)
class EscalationOutcome:
    """一次升级动作的结论。

    ``action`` 三档：

    * ``opened`` —— 新开了一条升级单；
    * ``existing`` —— 这一漏环已经有升级单了，**不重复开**（原单返回）；
    * ``escalated`` —— 上一级超时，自动升到了下一级；
    * ``top_level`` —— 已经升到最高一级且无人响应，**转人工处理**；
    * ``responded`` —— 接收方响应，升级关闭。
    """

    action: str
    escalation_id: str
    bag_no: str
    seq: int
    stage: str
    level: int = 0
    label: str = ""
    to_dept: str = ""
    to_staff: str = ""
    reason: str = ""
    due_at: datetime | None = None
    record: EscalationRecord | None = None
    case: EscalationCase | None = None

    @property
    def created(self) -> bool:
        return self.action == "opened"

    def to_dict(self) -> dict[str, Any]:
        return {
            "action": self.action,
            "escalation_id": self.escalation_id,
            "bag_no": self.bag_no,
            "seq": self.seq,
            "stage": self.stage,
            "level": self.level,
            "label": self.label,
            "to_dept": self.to_dept,
            "to_staff": self.to_staff,
            "reason": self.reason,
            "due_at": self.due_at.isoformat(sep=" ") if self.due_at else "",
            "record": self.record.to_dict() if self.record else None,
        }


# ---------------------------------------------------------------------------
# 升级链
# ---------------------------------------------------------------------------


class EscalationChain:
    """三级升级链的登记处。

    参数
    ----
    config:
        版本化升级链配置。缺省读随包分发的 ``escalation.yaml``。
    duty_table:
        可选的值班表（``blood_audit.routing.duty.DutyTable``）。接上之后按
        「科室 + 岗位」解析当班人；解析不到就只到岗位（人待定），**照样升级**——
        找人不到不能变成不找。
    """

    def __init__(self, config: EscalationConfig | None = None, duty_table: Any | None = None) -> None:
        self._config = config or load_escalation_config()
        self._duty = duty_table
        self._cases: dict[str, EscalationCase] = {}
        self._by_key: dict[tuple[str, int], str] = {}
        self._lock = threading.RLock()

    # -- 只读视图 ---------------------------------------------------------

    @property
    def config(self) -> EscalationConfig:
        return self._config

    @property
    def duty_table(self) -> Any | None:
        return self._duty

    def case(self, escalation_id: str) -> EscalationCase | None:
        with self._lock:
            return self._cases.get(escalation_id)

    def cases(self, status: str = "") -> list[EscalationCase]:
        """升级台账（按创建时间排序，稳定）。"""
        with self._lock:
            items = list(self._cases.values())
        if status:
            items = [item for item in items if item.status == status]
        return sorted(items, key=lambda item: (item.created_at, item.escalation_id))

    def to_dict(self) -> dict[str, Any]:
        """升级台账总览（供受理台接口与运行摘要引用）。"""
        cases = self.cases()
        return {
            "config_version": self._config.version,
            "total": len(cases),
            "open": len([item for item in cases if item.is_open]),
            "closed": len([item for item in cases if not item.is_open]),
            "cases": [item.to_dict() for item in cases],
        }

    # -- 开升级 ------------------------------------------------------------

    def open(
        self,
        *,
        bag_no: str,
        seq: int,
        stage: str,
        dept: str,
        reason: str,
        missed: Mapping[str, Any] | None = None,
        at: datetime | None = None,
    ) -> EscalationOutcome:
        """为一条漏环（或一条待处置告警）开升级单。

        **同一漏环不重复开**：键是「袋号 + 环节序号」，已经有升级单就返回原单
        （``action="existing"``）。兜底路由升级与漏环判定升级因此收敛到同一条，
        不会因为两个入口各开一条把审核岗淹了。
        """
        moment = at or datetime.now()
        key = (bag_no, seq)
        with self._lock:
            existing_id = self._by_key.get(key)
            if existing_id is not None:
                case = self._cases[existing_id]
                current = case.current
                return EscalationOutcome(
                    action="existing",
                    escalation_id=case.escalation_id,
                    bag_no=bag_no,
                    seq=seq,
                    stage=stage,
                    level=case.pending_level,
                    label=current.label if current else "",
                    to_dept=current.to_dept if current else "",
                    to_staff=current.to_staff if current else "",
                    reason=case.reason,
                    due_at=current.due_at if current else None,
                    record=current,
                    case=case,
                )

            level = self._config.level(ESCALATION_LEVEL_NURSE_LEAD)
            if level is None:
                raise EscalationError(
                    "升级链配置里没有第 1 级（护士长）",
                    code="E_ESCALATION_CONFIG_INVALID",
                    field_path="escalation.levels",
                    value=[item.to_dict() for item in self._config.levels],
                    source=self._config.source_path,
                )
            snapshot = dict(missed or {})
            case = EscalationCase(
                escalation_id=self._escalation_id(bag_no, seq),
                bag_no=bag_no,
                seq=seq,
                stage=stage,
                dept=dept,
                reason=reason,
                created_at=moment,
                config_version=self._config.version,
                missed=snapshot,
                max_level_hint=self._config.max_level,
            )
            record = self._append_open_record(
                case, level, dept=case.dept, reason=reason, missed=snapshot, at=moment
            )
            self._cases[case.escalation_id] = case
            self._by_key[key] = case.escalation_id
            return EscalationOutcome(
                action="opened",
                escalation_id=case.escalation_id,
                bag_no=bag_no,
                seq=seq,
                stage=stage,
                level=record.level,
                label=record.label,
                to_dept=record.to_dept,
                to_staff=record.to_staff,
                reason=reason,
                due_at=record.due_at,
                record=record,
                case=case,
            )

    # -- 响应闭环 ---------------------------------------------------------

    def respond(
        self,
        escalation_id: str,
        *,
        responder: str,
        response: str,
        dept: str = "",
        at: datetime | None = None,
    ) -> EscalationOutcome:
        """接收方响应：记响应人与响应结果，**关闭这条升级**。

        响应正文不能为空——只有「知道了」没有结论的响应，事后没法复核。
        """
        moment = at or datetime.now()
        with self._lock:
            case = self._cases.get(escalation_id)
            if case is None:
                raise EscalationError(
                    f"找不到升级单 {escalation_id!r}",
                    code="E_ESCALATION_NOT_FOUND",
                    field_path="escalation.escalation_id",
                    value=escalation_id,
                )
            if not case.is_open:
                raise EscalationError(
                    f"升级单 {escalation_id} 已关闭，不能重复响应",
                    code="E_ESCALATION_ALREADY_CLOSED",
                    field_path="escalation.status",
                    value=case.status,
                )
            if not response.strip():
                raise EscalationError(
                    "响应必须写明结果",
                    code="E_ESCALATION_RESPONSE_REQUIRED",
                    field_path="escalation.response",
                    value=response,
                )
            current = case.current
            if current is None:
                raise EscalationError(
                    f"升级单 {escalation_id} 没有任何记录",
                    code="E_ESCALATION_NOT_FOUND",
                    field_path="escalation.records",
                    value=[],
                )
            record = EscalationRecord(
                seq=len(case.records) + 1,
                level=current.level,
                label=current.label,
                to_dept=dept or current.to_dept,
                to_role=current.to_role,
                to_staff=current.to_staff,
                reason=current.reason,
                requested_at=current.requested_at,
                due_at=current.due_at,
                status=RECORD_RESPONDED,
                responded_at=moment,
                response=response.strip(),
                response_seconds=max(
                    0, int((moment - current.requested_at).total_seconds())
                ),
                responder=responder,
                escalated_from=current.escalated_from,
                missed=dict(case.missed),
                config_version=case.config_version,
            )
            case.records.append(record)
            case.status = CASE_CLOSED
            case.closed_at = moment
            case.closed_by = responder
            return EscalationOutcome(
                action="responded",
                escalation_id=case.escalation_id,
                bag_no=case.bag_no,
                seq=case.seq,
                stage=case.stage,
                level=record.level,
                label=record.label,
                to_dept=record.to_dept,
                to_staff=record.to_staff,
                reason=case.reason,
                due_at=record.due_at,
                record=record,
                case=case,
            )

    # -- 超时自动升级 ------------------------------------------------------

    def sweep(self, *, at: datetime | None = None) -> list[EscalationOutcome]:
        """巡检在途升级单：超时未响应就**自动升下一级**。

        已到最高一级仍无人响应时不再往上（没有第四级），**转人工处理**——
        升级单还开着、还挂着最后一条超时记录，等人来处理。**不静默丢弃**。
        """
        moment = at or datetime.now()
        outcomes: list[EscalationOutcome] = []
        with self._lock:
            for case in list(self._cases.values()):
                if not case.is_open:
                    continue
                current = case.current
                if current is None or current.status != RECORD_OPEN:
                    # 上一级已经超时留痕，等人处理，不重复刷记录
                    continue
                if moment < current.due_at:
                    continue
                overdue = max(0, int((moment - current.due_at).total_seconds()))
                timeout_record = EscalationRecord(
                    seq=len(case.records) + 1,
                    level=current.level,
                    label=current.label,
                    to_dept=current.to_dept,
                    to_role=current.to_role,
                    to_staff=current.to_staff,
                    reason=current.reason,
                    requested_at=current.requested_at,
                    due_at=current.due_at,
                    status=RECORD_TIMEOUT,
                    response=f"超过响应时限 {current.overdue_seconds // 60} 分钟未响应（已超时 {overdue} 秒）",
                    response_seconds=overdue,
                    responder="",
                    escalated_from=current.escalated_from,
                    missed=dict(case.missed),
                    config_version=case.config_version,
                )
                case.records.append(timeout_record)
                following = self._config.next_level(current.level)
                if following is None:
                    outcomes.append(
                        EscalationOutcome(
                            action="top_level",
                            escalation_id=case.escalation_id,
                            bag_no=case.bag_no,
                            seq=case.seq,
                            stage=case.stage,
                            level=current.level,
                            label=current.label,
                            to_dept=current.to_dept,
                            to_staff=current.to_staff,
                            reason=case.reason,
                            due_at=current.due_at,
                            record=timeout_record,
                            case=case,
                        )
                    )
                    continue
                opened = self._append_open_record(
                    case,
                    following,
                    dept=case.dept,
                    reason=case.reason,
                    missed=case.missed,
                    at=moment,
                    escalated_from=current.level,
                )
                outcomes.append(
                    EscalationOutcome(
                        action="escalated",
                        escalation_id=case.escalation_id,
                        bag_no=case.bag_no,
                        seq=case.seq,
                        stage=case.stage,
                        level=opened.level,
                        label=opened.label,
                        to_dept=opened.to_dept,
                        to_staff=opened.to_staff,
                        reason=case.reason,
                        due_at=opened.due_at,
                        record=opened,
                        case=case,
                    )
                )
        return outcomes

    # -- 内部件 ------------------------------------------------------------

    def _append_open_record(
        self,
        case: EscalationCase,
        level: EscalationLevel,
        *,
        dept: str,
        reason: str,
        missed: Mapping[str, Any],
        at: datetime,
        escalated_from: int = 0,
    ) -> EscalationRecord:
        """追加一条「已发出、等响应」的记录。"""
        to_dept, to_role, to_staff = self._resolve_receiver(level, dept, at)
        record = EscalationRecord(
            seq=len(case.records) + 1,
            level=level.level,
            label=level.label,
            to_dept=to_dept,
            to_role=to_role,
            to_staff=to_staff,
            reason=reason,
            requested_at=at,
            due_at=at + timedelta(minutes=level.response_minutes),
            status=RECORD_OPEN,
            escalated_from=escalated_from,
            missed=dict(missed),
            config_version=self._config.version,
        )
        case.records.append(record)
        return record

    def _resolve_receiver(
        self, level: EscalationLevel, dept: str, at: datetime
    ) -> tuple[str, str, str]:
        """解析这一级发给谁：返回 ``(科室, 岗位, 工号)``。

        顺序：**配置写死的工号 → 值班表当班人 → 只到岗位（人待定）**。

        人待定**不阻断升级**：找不到人不能变成不找——升级单照样发出去，
        屏幕上写「普外科·护士长（人待定）」，让看的人知道该找谁。
        """
        target_dept = level.dept or dept
        staff_id = level.staff_id
        if not staff_id and self._duty is not None:
            resolution = self._duty.resolve(target_dept, level.role, at)
            staff_id = resolution.staff_id or ""
        return target_dept, level.role, staff_id

    @staticmethod
    def _escalation_id(bag_no: str, seq: int) -> str:
        """升级单编号：可读、可复算（袋号 + 环节序号）。"""
        return f"ESC-{bag_no}-{seq:02d}"
