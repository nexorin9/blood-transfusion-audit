"""值班表与跨班交接：责任方是「这个班次上的那个人」。

上一层的注册表把**身份**登记清楚了（谁在哪个科室、什么岗位、在线与否），
派发层把棒交到某个通道手上。但这两层都默认「这个人一直都在」——现实里
责任方是**跟班次走的**：白班的医师和夜班的医师不是同一个人，医务科夜里
根本没人值班。

本模块把排班做成**版本化配置**（``duty.yaml``），并在三个地方兑现这件事：

1. **按当前时间解析在岗责任方**（:meth:`DutyTable.resolve`）。同一个科室
   同一个岗位，17:20 是白班的 LC-3001，17:35 就换成夜班的 LC-3101。
2. **跨班交接**（:func:`plan_handover` / :func:`apply_handover`）。班次边界
   **前后各留 15 分钟交接窗**：边界前 15 分钟离班的人把在途袋次按环节列成
   交接清单交给下一班（清单含袋号、环节、待办、接收人工号）；边界后 15 分钟
   棒切到下一班，责任方换成接班的人，两件事都写进事件链。
3. **无人在岗时不停摆、也不乱派**（:meth:`DutyTable.refresh_registry` 配合
   派发层的 ``E_ROUTE_NO_ON_DUTY``）。此刻没有当班人，该环节**停在原地并标红**，
   交给兜底路由（任务 24）处理——**不自动派给旁岗**。把配血的活派给医务科，
   看上去「有人在处理」，实际是没人真处理。

交接口径与派发层一致：**事件链只增不改**，事件只存坐标不存原始值，值班表
版本随每次交接记进事件详情。
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from datetime import datetime, time, timedelta
from pathlib import Path
from typing import Any, Callable, Iterable, Sequence

from ..models import BagChain, EventRecord, ResponsibleParty, StageState
from .registry import CHANNEL_ROLES, ResponsibleChannel, ResponsibilityRegistry

__all__ = [
    "DEFAULT_DUTY_TABLE_PATH",
    "DUTY_ERROR_CODES",
    "EVENT_DUTY_HANDOVER",
    "EVENT_DUTY_HANDOVER_PREPARE",
    "EVENT_DUTY_NO_ON_DUTY",
    "PHASE_HANDOVER_DONE",
    "PHASE_HANDOVER_PENDING",
    "PHASE_LABELS",
    "PHASE_NO_ON_DUTY",
    "PHASE_ON_DUTY",
    "DutyError",
    "DutyResolution",
    "DutyShift",
    "DutyTable",
    "HandoverItem",
    "HandoverRecord",
    "apply_handover",
    "load_duty_table",
    "plan_handover",
]


#: 值班表配置的默认位置（随包分发，院内可另置一份用环境变量覆盖）
DEFAULT_DUTY_TABLE_PATH = Path(__file__).parent / "duty.yaml"

#: 值班与交接相关的事件类型（写进事件链的 kind）
EVENT_DUTY_HANDOVER = "route.duty_handover"
EVENT_DUTY_HANDOVER_PREPARE = "route.duty_handover_prepare"
EVENT_DUTY_NO_ON_DUTY = "route.duty_no_on_duty"

#: 在岗状态的四个阶段
PHASE_ON_DUTY = "on_duty"  # 正常在岗
PHASE_HANDOVER_PENDING = "handover_pending"  # 边界前 15 分钟：离班准备交接
PHASE_HANDOVER_DONE = "handover_done"  # 边界后 15 分钟：棒已切到下一班
PHASE_NO_ON_DUTY = "no_on_duty"  # 此刻无人在岗（排班空档或该岗无排班）

#: 在岗状态的界面中文名（总览、交接清单、导出物共用一张表）
PHASE_LABELS: dict[str, str] = {
    PHASE_ON_DUTY: "在岗",
    PHASE_HANDOVER_PENDING: "交班准备中",
    PHASE_HANDOVER_DONE: "已交班",
    PHASE_NO_ON_DUTY: "无人在岗",
}

#: 值班层固定错误码（码不随文案变，前端与导出物引用同一张表）
DUTY_ERROR_CODES: dict[str, dict[str, str]] = {
    "E_DUTY_CONFIG_INVALID": {
        "含义": "值班表配置非法（版本缺失、班次时段写错、岗位不认识或通道身份重复）",
        "处置": "核对 routing/duty.yaml 的 version / start / end / role / channel_id 五处配置",
    },
    "E_DUTY_NO_ON_DUTY": {
        "含义": "该科室该岗位此刻没有当班人（排班空档，或该岗位根本没排班）",
        "处置": "等待当班人上线；连续无人认领按兜底路由升级到护士长与输血科值班岗",
    },
    "E_DUTY_NO_HANDOFF_TARGET": {
        "含义": "交接窗内找不到接班班次（排班表缺下一班）",
        "处置": "补排下一班（duty.yaml 里加一条同科室同岗位的班次），别让棒悬在边界上",
    },
}


class DutyError(RuntimeError):
    """值班层硬失败：配置非法。错误带来源坐标——错在哪一版的哪一条，现场能翻到。"""

    def __init__(
        self,
        message: str,
        *,
        code: str = "E_DUTY_CONFIG_INVALID",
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
# 班次
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class DutyShift:
    """一个班次：谁在、什么时段、归哪个科室的哪个岗位。

    ``end <= start`` 表示跨零点（夜班 17:30 → 08:00）。
    """

    dept: str
    role: str
    shift: str
    start: str
    end: str
    staff_id: str
    backup_staff_id: str = ""
    channel_id: str = ""

    @property
    def key(self) -> tuple[str, str]:
        return (self.dept, self.role)

    def _times(self) -> tuple[time, time]:
        return _parse_hhmm(self.start), _parse_hhmm(self.end)

    def occurrences(self, at: datetime) -> list[tuple[datetime, datetime]]:
        """候选班次区间（含跨零点），覆盖 ``at`` 前一天、当天、后一天。

        返回 ``[(开始, 结束), …]``，按开始时间升序。
        """
        start_t, end_t = self._times()
        base_date = at.date()
        spans: list[tuple[datetime, datetime]] = []
        for offset in (-1, 0, 1):
            day = base_date + timedelta(days=offset)
            begin = datetime.combine(day, start_t)
            if end_t > start_t:
                finish = datetime.combine(day, end_t)
            else:
                finish = datetime.combine(day + timedelta(days=1), end_t)
            spans.append((begin, finish))
        spans.sort(key=lambda pair: pair[0])
        return spans

    def to_dict(self) -> dict[str, Any]:
        return {
            "dept": self.dept,
            "role": self.role,
            "shift": self.shift,
            "start": self.start,
            "end": self.end,
            "staff_id": self.staff_id,
            "backup_staff_id": self.backup_staff_id,
            "channel_id": self.channel_id,
        }


# ---------------------------------------------------------------------------
# 在岗解析结果
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class DutyResolution:
    """某一时刻、某一科室某一岗位的在岗情况。

    ``staff_id`` 是**此刻真正该接棒的人**。交接窗内它已切到接班人；空串表示
    此刻无人在岗（:data:`PHASE_NO_ON_DUTY`）。
    """

    dept: str
    role: str
    at: datetime
    phase: str
    staff_id: str
    shift: str
    channel_id: str = ""
    backup_staff_id: str = ""
    has_roster: bool = False
    duty_version: str = ""
    boundary_at: datetime | None = None
    outgoing_staff_id: str = ""
    outgoing_shift: str = ""
    incoming_staff_id: str = ""
    incoming_shift: str = ""
    window_minutes: int = 15

    @property
    def on_duty(self) -> bool:
        """此刻有没有当班人。"""
        return self.phase in (PHASE_ON_DUTY, PHASE_HANDOVER_PENDING, PHASE_HANDOVER_DONE)

    @property
    def in_handover_window(self) -> bool:
        return self.phase in (PHASE_HANDOVER_PENDING, PHASE_HANDOVER_DONE)

    def to_dict(self) -> dict[str, Any]:
        return {
            "dept": self.dept,
            "role": self.role,
            "at": self.at.isoformat(sep=" "),
            "phase": self.phase,
            "staff_id": self.staff_id,
            "shift": self.shift,
            "channel_id": self.channel_id,
            "backup_staff_id": self.backup_staff_id,
            "has_roster": self.has_roster,
            "duty_version": self.duty_version,
            "boundary_at": (
                self.boundary_at.isoformat(sep=" ") if self.boundary_at else None
            ),
            "outgoing_staff_id": self.outgoing_staff_id,
            "outgoing_shift": self.outgoing_shift,
            "incoming_staff_id": self.incoming_staff_id,
            "incoming_shift": self.incoming_shift,
            "window_minutes": self.window_minutes,
        }


# ---------------------------------------------------------------------------
# 跨班交接
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class HandoverItem:
    """交接清单上的一条：一个袋次、一个环节、一件待办。

    清单要能直接念给下一班听：**哪一袋、卡在哪一环、要干什么、交给谁**。
    """

    bag_no: str
    seq: int
    stage: str
    state: str
    todo: str
    dept: str
    role: str
    from_staff_id: str
    to_staff_id: str
    from_shift: str
    to_shift: str
    due_at: datetime | None = None
    source_anchor: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "bag_no": self.bag_no,
            "seq": self.seq,
            "stage": self.stage,
            "state": self.state,
            "todo": self.todo,
            "dept": self.dept,
            "role": self.role,
            "from_staff_id": self.from_staff_id,
            "to_staff_id": self.to_staff_id,
            "from_shift": self.from_shift,
            "to_shift": self.to_shift,
            "due_at": self.due_at.isoformat(sep=" ") if self.due_at else None,
            "source_anchor": self.source_anchor,
        }


@dataclass(frozen=True)
class HandoverRecord:
    """一次跨班交接：交出方 → 接班方，附在途袋次的交接清单。"""

    handover_id: str
    dept: str
    role: str
    from_staff_id: str
    to_staff_id: str
    from_shift: str
    to_shift: str
    boundary_at: datetime
    at: datetime
    duty_version: str
    phase: str = PHASE_HANDOVER_DONE
    items: tuple[HandoverItem, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "handover_id": self.handover_id,
            "dept": self.dept,
            "role": self.role,
            "from_staff_id": self.from_staff_id,
            "to_staff_id": self.to_staff_id,
            "from_shift": self.from_shift,
            "to_shift": self.to_shift,
            "boundary_at": self.boundary_at.isoformat(sep=" "),
            "at": self.at.isoformat(sep=" "),
            "duty_version": self.duty_version,
            "phase": self.phase,
            "items": [item.to_dict() for item in self.items],
        }


# ---------------------------------------------------------------------------
# 值班表
# ---------------------------------------------------------------------------


class DutyTable:
    """版本化的值班表：按当前时间解析在岗责任方，并管跨班交接。

    线程安全：解析是只读的，交接写事件链时各自加锁。
    """

    def __init__(
        self,
        version: str,
        shifts: Iterable[DutyShift],
        *,
        handover_window_minutes: int = 15,
        source_path: str = "",
    ) -> None:
        self.version = version
        self.shifts: tuple[DutyShift, ...] = tuple(shifts)
        self.handover_window_minutes = handover_window_minutes
        self.source_path = source_path
        self._groups: dict[tuple[str, str], tuple[DutyShift, ...]] = {}
        grouped: dict[tuple[str, str], list[DutyShift]] = {}
        for shift in self.shifts:
            grouped.setdefault(shift.key, []).append(shift)
        for key, items in grouped.items():
            self._groups[key] = tuple(
                sorted(items, key=lambda s: (_parse_hhmm(s.start), s.shift))
            )

    # -- 只读视图 ---------------------------------------------------------

    def groups(self) -> dict[tuple[str, str], tuple[DutyShift, ...]]:
        """按 (科室, 岗位) 分组的班次。"""
        return dict(self._groups)

    def shifts_for(self, dept: str, role: str) -> tuple[DutyShift, ...]:
        return self._groups.get((dept, role), ())

    def to_dict(self) -> dict[str, Any]:
        return {
            "version": self.version,
            "source_path": self.source_path,
            "handover_window_minutes": self.handover_window_minutes,
            "shifts": [shift.to_dict() for shift in self.shifts],
        }

    # -- 解析 -------------------------------------------------------------

    def resolve(self, dept: str, role: str, at: datetime) -> DutyResolution:
        """解析某一时刻该科室该岗位的在岗情况。

        四个阶段：

        * ``on_duty`` —— 正常在岗；
        * ``handover_pending`` —— 班次边界前 15 分钟，责任方仍是本班，
          正在准备交接；
        * ``handover_done`` —— 班次边界后 15 分钟，棒已切到下一班，
          责任方是接班的人；
        * ``no_on_duty`` —— 此刻无人在岗（排班空档，或该岗位根本没排班）。
        """
        group = self.shifts_for(dept, role)
        window = timedelta(minutes=self.handover_window_minutes)
        base = DutyResolution(
            dept=dept,
            role=role,
            at=at,
            phase=PHASE_NO_ON_DUTY,
            staff_id="",
            shift="",
            has_roster=bool(group),
            duty_version=self.version,
            window_minutes=self.handover_window_minutes,
        )
        if not group:
            return base

        spans: list[tuple[datetime, datetime, DutyShift]] = []
        for shift in group:
            for begin, finish in shift.occurrences(at):
                spans.append((begin, finish, shift))
        spans.sort(key=lambda item: item[0])

        current: tuple[datetime, datetime, DutyShift] | None = None
        for begin, finish, shift in spans:
            if begin <= at < finish:
                if current is None or begin > current[0]:
                    current = (begin, finish, shift)

        past = [item for item in spans if item[0] <= at]
        future = [item for item in spans if item[0] > at]
        last_start = past[-1] if past else None
        next_start = future[0] if future else None

        # 刚跨过边界：棒已切到接班班次
        if current is not None and last_start is not None and last_start[0] == current[0]:
            if at - current[0] < window:
                outgoing = self._shift_ending_at(spans, current[0])
                return DutyResolution(
                    dept=dept,
                    role=role,
                    at=at,
                    phase=PHASE_HANDOVER_DONE,
                    staff_id=current[2].staff_id,
                    shift=current[2].shift,
                    channel_id=current[2].channel_id,
                    backup_staff_id=current[2].backup_staff_id,
                    has_roster=True,
                    duty_version=self.version,
                    boundary_at=current[0],
                    outgoing_staff_id=outgoing[2].staff_id if outgoing else "",
                    outgoing_shift=outgoing[2].shift if outgoing else "",
                    incoming_staff_id=current[2].staff_id,
                    incoming_shift=current[2].shift,
                    window_minutes=self.handover_window_minutes,
                )

        # 即将到边界：离班的人准备交接
        if current is not None and next_start is not None and next_start[0] - at < window:
            return DutyResolution(
                dept=dept,
                role=role,
                at=at,
                phase=PHASE_HANDOVER_PENDING,
                staff_id=current[2].staff_id,
                shift=current[2].shift,
                channel_id=current[2].channel_id,
                backup_staff_id=current[2].backup_staff_id,
                has_roster=True,
                duty_version=self.version,
                boundary_at=next_start[0],
                outgoing_staff_id=current[2].staff_id,
                outgoing_shift=current[2].shift,
                incoming_staff_id=next_start[2].staff_id,
                incoming_shift=next_start[2].shift,
                window_minutes=self.handover_window_minutes,
            )

        if current is None:
            # 排班空档：此刻没人。下一次上班是什么时候，说清楚——界面标红时
            # 现场要知道「等多久有人」。
            upcoming = next_start[2] if next_start else None
            return DutyResolution(
                dept=dept,
                role=role,
                at=at,
                phase=PHASE_NO_ON_DUTY,
                staff_id="",
                shift="",
                has_roster=True,
                duty_version=self.version,
                boundary_at=next_start[0] if next_start else None,
                incoming_staff_id=upcoming.staff_id if upcoming else "",
                incoming_shift=upcoming.shift if upcoming else "",
                window_minutes=self.handover_window_minutes,
            )

        return DutyResolution(
            dept=dept,
            role=role,
            at=at,
            phase=PHASE_ON_DUTY,
            staff_id=current[2].staff_id,
            shift=current[2].shift,
            channel_id=current[2].channel_id,
            backup_staff_id=current[2].backup_staff_id,
            has_roster=True,
            duty_version=self.version,
            window_minutes=self.handover_window_minutes,
        )

    @staticmethod
    def _shift_ending_at(
        spans: Sequence[tuple[datetime, datetime, DutyShift]], boundary: datetime
    ) -> tuple[datetime, datetime, DutyShift] | None:
        """找在 ``boundary`` 时刻下班的那个班次。"""
        for begin, finish, shift in spans:
            if finish == boundary:
                return (begin, finish, shift)
        return None

    # -- 与注册表接线 -----------------------------------------------------

    def resolver(self) -> Callable[[ResponsibleChannel, datetime], bool]:
        """给派发层用的在岗判定钩子：``(channel, at) -> 是否当班``。

        派发层只认「这个通道此刻是不是当班的那一个」——工号与班次都对得上
        才算。没刷新过注册表时，旧班次的人会被判成不当班，棒自然落到新班的人。
        """

        def _resolve(channel: ResponsibleChannel, at: datetime) -> bool:
            resolution = self.resolve(channel.dept, channel.role, at)
            if not resolution.on_duty:
                return False
            if channel.staff_id and resolution.staff_id:
                return channel.staff_id == resolution.staff_id
            return channel.shift == resolution.shift

        return _resolve

    def refresh_registry(
        self, registry: ResponsibilityRegistry, at: datetime
    ) -> list[dict[str, Any]]:
        """按当前时刻刷新注册表：把在班的人置在线，其余置离线。

        刷新只动**排班**（``online``）与**当班人**（``staff_id``），**不动哨兵**
        ——通道不可达是故障，不是排班。不可达的通道刷新后仍不可派。
        """
        results: list[dict[str, Any]] = []
        for (dept, role) in sorted(self.groups()):
            resolution = self.resolve(dept, role, at)
            for channel in registry.candidates(role, dept):
                registry.set_online(
                    channel.channel_id,
                    online=False,
                    at=at,
                    reason="本班次已下班，等交接",
                )
            if not resolution.on_duty:
                results.append(
                    {
                        "dept": dept,
                        "role": role,
                        "status": PHASE_NO_ON_DUTY,
                        "staff_id": "",
                        "shift": "",
                        "channel_id": "",
                        "next_staff_id": resolution.incoming_staff_id,
                        "next_shift": resolution.incoming_shift,
                        "duty_version": self.version,
                    }
                )
                continue
            target = self._shift_of(resolution)
            channel = registry.find(target.channel_id) if target.channel_id else None
            if channel is None:
                channel = registry.register(
                    ResponsibleChannel(
                        channel_id=target.channel_id or f"CH-{dept}-{role}",
                        role=role,
                        staff_id=resolution.staff_id,
                        dept=dept,
                        shift=resolution.shift,
                    )
                )
            else:
                channel.staff_id = resolution.staff_id
                channel.shift = resolution.shift
                registry.set_online(channel.channel_id, online=True, at=at)
            results.append(
                {
                    "dept": dept,
                    "role": role,
                    "status": resolution.phase,
                    "staff_id": resolution.staff_id,
                    "shift": resolution.shift,
                    "channel_id": channel.channel_id,
                    "next_staff_id": resolution.incoming_staff_id,
                    "next_shift": resolution.incoming_shift,
                    "duty_version": self.version,
                }
            )
        return results

    def _shift_of(self, resolution: DutyResolution) -> DutyShift:
        """按解析结果找回对应的班次配置。"""
        for shift in self.shifts_for(resolution.dept, resolution.role):
            if shift.staff_id == resolution.staff_id and shift.shift == resolution.shift:
                return shift
        group = self.shifts_for(resolution.dept, resolution.role)
        return group[0]


# ---------------------------------------------------------------------------
# 装载
# ---------------------------------------------------------------------------


def _parse_hhmm(raw: str) -> time:
    """``"08:00"`` → ``time(8, 0)``。写错就报错，不静默取默认值。"""
    text = str(raw or "").strip()
    parts = text.split(":")
    if len(parts) != 2:
        raise DutyError(
            f"班次时段写法非法：{raw!r}（应为 HH:MM）",
            field_path="duty.shifts.start|end",
            value=raw,
        )
    try:
        hour = int(parts[0])
        minute = int(parts[1])
    except ValueError as exc:
        raise DutyError(
            f"班次时段写法非法：{raw!r}（应为 HH:MM）",
            field_path="duty.shifts.start|end",
            value=raw,
        ) from exc
    if not (0 <= hour <= 23 and 0 <= minute <= 59):
        raise DutyError(
            f"班次时段越界：{raw!r}",
            field_path="duty.shifts.start|end",
            value=raw,
        )
    return time(hour=hour, minute=minute)


def load_duty_table(path: Path | str | None = None) -> DutyTable:
    """读并校验值班表。

    校验不通过一律 :class:`DutyError`（``E_DUTY_CONFIG_INVALID``），**不静默按
    默认值继续跑**——排班错了，交出去的棒就交错了人。
    """
    import yaml

    config_path = Path(path) if path else DEFAULT_DUTY_TABLE_PATH
    if not config_path.exists():
        raise DutyError(
            f"值班表配置不存在：{config_path}",
            field_path="duty.file",
            value=str(config_path),
            source=str(config_path),
        )
    raw = yaml.safe_load(config_path.read_text(encoding="utf-8")) or {}
    version = str(raw.get("version") or "").strip()
    if not version:
        raise DutyError(
            "值班表配置缺 version",
            field_path="duty.version",
            value=raw.get("version"),
            source=str(config_path),
        )
    window = raw.get("handover_window_minutes", 15)
    if not isinstance(window, int) or isinstance(window, bool) or window <= 0:
        raise DutyError(
            f"交接窗分钟数非法：{window!r}（应为正整数）",
            field_path="duty.handover_window_minutes",
            value=window,
            source=str(config_path),
        )

    entries = list(raw.get("shifts") or [])
    if not entries:
        raise DutyError(
            "值班表配置里一个班次都没有",
            field_path="duty.shifts",
            value=[],
            source=str(config_path),
        )

    shifts: list[DutyShift] = []
    seen_channels: dict[str, int] = {}
    seen_starts: set[tuple[str, str, str]] = set()
    for index, item in enumerate(entries):
        where = f"duty.shifts[{index}]"
        dept = str(item.get("dept") or "").strip()
        role = str(item.get("role") or "").strip()
        shift = str(item.get("shift") or "").strip()
        start = str(item.get("start") or "").strip()
        end = str(item.get("end") or "").strip()
        staff_id = str(item.get("staff_id") or "").strip()
        backup = str(item.get("backup_staff_id") or "").strip()
        channel_id = str(item.get("channel_id") or "").strip()
        if not dept:
            raise DutyError(
                f"第 {index + 1} 条班次缺 dept",
                field_path=f"{where}.dept",
                value=item.get("dept"),
                source=str(config_path),
            )
        if role not in CHANNEL_ROLES:
            raise DutyError(
                f"班次 {shift!r} 的责任岗位 {role!r} 不认识，认识的有：{'、'.join(CHANNEL_ROLES)}",
                field_path=f"{where}.role",
                value=role,
                source=str(config_path),
            )
        if not shift:
            raise DutyError(
                f"第 {index + 1} 条班次缺 shift",
                field_path=f"{where}.shift",
                value=item.get("shift"),
                source=str(config_path),
            )
        if not staff_id:
            raise DutyError(
                f"班次 {shift!r} 缺当班人工号",
                field_path=f"{where}.staff_id",
                value=item.get("staff_id"),
                source=str(config_path),
            )
        try:
            _parse_hhmm(start)
            _parse_hhmm(end)
        except DutyError as exc:
            raise DutyError(
                exc.message,
                code=exc.code,
                field_path=f"{where}.start|end",
                value=exc.value,
                source=str(config_path),
            ) from exc
        start_key = (dept, role, start)
        if start_key in seen_starts:
            raise DutyError(
                f"{dept} 的 {role} 有两个班次都从 {start} 开始，排班表冲突",
                field_path=f"{where}.start",
                value=start,
                source=str(config_path),
            )
        seen_starts.add(start_key)
        if channel_id:
            if channel_id in seen_channels:
                raise DutyError(
                    f"责任通道身份重复：{channel_id}"
                    f"（第 {seen_channels[channel_id] + 1} 条与第 {index + 1} 条班次共用）",
                    field_path=f"{where}.channel_id",
                    value=channel_id,
                    source=str(config_path),
                )
            seen_channels[channel_id] = index
        shifts.append(
            DutyShift(
                dept=dept,
                role=role,
                shift=shift,
                start=start,
                end=end,
                staff_id=staff_id,
                backup_staff_id=backup,
                channel_id=channel_id,
            )
        )

    return DutyTable(
        version,
        shifts,
        handover_window_minutes=window,
        source_path=str(config_path),
    )


# ---------------------------------------------------------------------------
# 跨班交接
# ---------------------------------------------------------------------------


#: 各状态对应的待办文案（现场能直接念出来的话）
_TODO_BY_STATE: dict[str, str] = {
    StageState.REQUESTED.value: "补齐用血申请要素并提交",
    StageState.PENDING_CONFIRM.value: "补齐人工确认点（知情同意签署 / 适应证判断签字）",
    StageState.APPROVED.value: "完成审批并推进下一环",
    StageState.CROSSMATCHED.value: "完成配血并取血发血",
    StageState.DISPENSED.value: "取血发血未完成，请到输血科取血",
    StageState.TRANSFUSED.value: "回传输血起止时间",
    StageState.OBSERVED.value: "回传输中观察记录",
    StageState.POST_MANAGED.value: "完成输后管理并回写",
    StageState.ADVERSE_HANDLING.value: "不良反应处置中，补齐处置记录与转归",
}


def _todo_for(state: StageState, stage: str) -> str:
    return _TODO_BY_STATE.get(state.value, f"{stage}：待{state.label}")


def _pending_node(chain: BagChain):
    """链上还没走完的最后一个环节节点。已闭环 / 已作废的链没有待办。"""
    for node in reversed(chain.stages):
        if node.state.is_terminal:
            continue
        return node
    return None


def plan_handover(
    chains: Iterable[BagChain],
    duty_table: DutyTable,
    route_table: Any,
    *,
    at: datetime,
) -> list[HandoverRecord]:
    """按班次边界把在途袋次列成交接清单。

    产出两条记录：

    * ``handover_pending`` —— 边界前 15 分钟：离班的人**准备交接**，清单先算好；
    * ``handover_done`` —— 边界后 15 分钟：棒**已切到下一班**，清单落定。

    清单每条含**袋号、环节、待办、接收人工号**——这四项是下一班接得住手的
    最低要求。
    """
    buckets: dict[tuple[str, str], list[tuple[BagChain, Any, Any]]] = {}
    for chain in chains:
        node = _pending_node(chain)
        if node is None:
            continue
        try:
            rule = route_table.by_seq(node.seq)
        except Exception:  # 路由表里没有这一环（配置与链不同步）
            continue
        dept = rule.resolve_dept(chain)
        buckets.setdefault((dept, rule.role), []).append((chain, node, rule))

    records: list[HandoverRecord] = []
    for (dept, role), entries in sorted(buckets.items()):
        resolution = duty_table.resolve(dept, role, at)
        if not resolution.in_handover_window:
            continue
        items: list[HandoverItem] = []
        for chain, node, _rule in entries:
            items.append(
                HandoverItem(
                    bag_no=chain.bag_no,
                    seq=node.seq,
                    stage=node.stage,
                    state=node.state.value,
                    todo=_todo_for(node.state, node.stage),
                    dept=dept,
                    role=role,
                    from_staff_id=resolution.outgoing_staff_id,
                    to_staff_id=resolution.incoming_staff_id,
                    from_shift=resolution.outgoing_shift,
                    to_shift=resolution.incoming_shift,
                    due_at=node.due_at,
                    source_anchor=node.source_anchor,
                )
            )
        records.append(
            HandoverRecord(
                handover_id=_handover_id(dept, role, resolution, at),
                dept=dept,
                role=role,
                from_staff_id=resolution.outgoing_staff_id,
                to_staff_id=resolution.incoming_staff_id,
                from_shift=resolution.outgoing_shift,
                to_shift=resolution.incoming_shift,
                boundary_at=resolution.boundary_at or at,
                at=at,
                duty_version=duty_table.version,
                phase=resolution.phase,
                items=tuple(items),
            )
        )
    return records


def apply_handover(
    records: Iterable[HandoverRecord],
    chains: Iterable[BagChain],
    *,
    at: datetime,
) -> list[dict[str, Any]]:
    """把交接落进链上：责任方切到下一班，交接记录写进事件链。

    **只增不改**：事件链是审计凭据，历史不可改写。
    """
    by_bag = {chain.bag_no: chain for chain in chains}
    applied: list[dict[str, Any]] = []
    for record in records:
        touched: list[str] = []
        for item in record.items:
            chain = by_bag.get(item.bag_no)
            if chain is None:
                continue
            node = _pending_node(chain)
            if node is None or node.seq != item.seq:
                continue
            if record.phase == PHASE_HANDOVER_DONE:
                # 棒切到下一班：责任方换成接班人
                node.responsible = ResponsibleParty(
                    staff_id=record.to_staff_id,
                    dept=record.dept,
                    shift=record.to_shift,
                )
            kind = (
                EVENT_DUTY_HANDOVER
                if record.phase == PHASE_HANDOVER_DONE
                else EVENT_DUTY_HANDOVER_PREPARE
            )
            _append_event(
                chain,
                kind,
                at=at,
                subject=record.from_staff_id,
                detail={
                    "handover_id": record.handover_id,
                    "dept": record.dept,
                    "role": record.role,
                    "from_staff_id": record.from_staff_id,
                    "to_staff_id": record.to_staff_id,
                    "from_shift": record.from_shift,
                    "to_shift": record.to_shift,
                    "boundary_at": record.boundary_at.isoformat(sep=" "),
                    "phase": record.phase,
                    "duty_version": record.duty_version,
                    "seq": item.seq,
                    "stage": item.stage,
                    "todo": item.todo,
                },
            )
            touched.append(item.bag_no)
        applied.append(
            {
                "handover_id": record.handover_id,
                "phase": record.phase,
                "dept": record.dept,
                "role": record.role,
                "from_staff_id": record.from_staff_id,
                "to_staff_id": record.to_staff_id,
                "boundary_at": record.boundary_at.isoformat(sep=" "),
                "bags": touched,
                "items": len(record.items),
            }
        )
    return applied


def _handover_id(
    dept: str, role: str, resolution: DutyResolution, at: datetime
) -> str:
    """交接单号：同一科室岗位同一班次边界，编号唯一且可复算。"""
    payload = json.dumps(
        {
            "dept": dept,
            "role": role,
            "boundary": resolution.boundary_at.isoformat(sep=" ")
            if resolution.boundary_at
            else "",
            "version": resolution.duty_version,
        },
        ensure_ascii=False,
        sort_keys=True,
    )
    digest = hashlib.sha256(payload.encode("utf-8")).hexdigest()[:10]
    return f"HO-{digest}"


def _append_event(
    chain: BagChain,
    kind: str,
    *,
    at: datetime,
    subject: str,
    detail: dict[str, Any],
) -> EventRecord:
    """往事件链追加一条记录（只增不改，序号在链上连续）。"""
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
        field_path="",
        detail=payload,
    )
    chain.add_event(record)
    return record
