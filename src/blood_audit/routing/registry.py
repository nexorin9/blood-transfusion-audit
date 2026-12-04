"""责任通道注册表：谁在线、谁接哪一段。

链按环节推进，每一棒都要落到一个**真实可联系的责任方**——工号 + 科室 + 值班
时段，缺一样就等于这条链停在半路上没人认。本模块是那个「谁在哪」的登记处，
对应源产品客户端 crate 导出面上的**后端身份注册**职责（`EngineId` 那一类：
先把身份登记清楚，协调派发才有对象可派）。

四类责任岗位（:data:`CHANNEL_ROLES`）：

======================  ==========================================
配血岗                  输血科配血与发血
临床医师                发起申请、知情同意、适应证判断、输后管理
床旁护理                输血执行与输中观察
医务科                  临床用血审核与质控巡查
======================  ==========================================

**注册表按 (岗位, 科室) 索引**：临床与床旁通道是**按申请科室逐科注册**的——
普外科的临床医师不是骨科的临床医师，这一条决定了派发会不会串单。

**在线状态与哨兵是两回事**：

* ``online=False`` —— 人不在岗（下班、休息），这是**排班**问题；
* ``sentinel=True`` —— 通道**不可达**（接口挂了、机器断网），这是**故障**
  问题，界面要标红、要走兜底路由（后续任务落地）。

两者都导致「当前不可派」，但处置路径不同，所以分开记。
"""

from __future__ import annotations

import threading
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Iterable

__all__ = [
    "CHANNEL_ROLES",
    "ROLE_LABELS",
    "RegistryError",
    "ResponsibleChannel",
    "ResponsibilityRegistry",
    "default_registry",
]


class RegistryError(ValueError):
    """注册表层的硬失败：身份重复、身份不存在、岗位不认识。"""


class ChannelRole:
    """责任岗位类型（字符串常量，便于配置文件按名引用）。"""

    BLOOD_BANK = "配血岗"
    CLINICIAN = "临床医师"
    BEDSIDE = "床旁护理"
    MEDICAL_AFFAIRS = "医务科"


#: 系统认识的四类责任岗位
CHANNEL_ROLES: tuple[str, ...] = (
    ChannelRole.BLOOD_BANK,
    ChannelRole.CLINICIAN,
    ChannelRole.BEDSIDE,
    ChannelRole.MEDICAL_AFFAIRS,
)

#: 岗位类型 → 界面与导出物用的中文名
ROLE_LABELS: dict[str, str] = {
    ChannelRole.BLOOD_BANK: "配血岗",
    ChannelRole.CLINICIAN: "临床医师",
    ChannelRole.BEDSIDE: "床旁护理",
    ChannelRole.MEDICAL_AFFAIRS: "医务科",
}


@dataclass
class ResponsibleChannel:
    """一个责任通道：身份 + 人 + 在哪 + 此刻能不能派。

    ``channel_id`` 是通道的**唯一身份**（派发、认领、事件链都用它指认），
    ``staff_id`` 是当班人的工号。两者不混：同一岗位每班换人，但通道身份不变，
    值班表任务落地后由值班表刷新 ``staff_id`` 与 ``shift``。
    """

    channel_id: str
    role: str
    staff_id: str
    dept: str
    shift: str = ""
    online: bool = True
    sentinel: bool = False
    failure_count: int = 0
    last_probe_at: datetime | None = None
    last_success_at: datetime | None = None
    last_error: str = ""

    @property
    def label(self) -> str:
        role = ROLE_LABELS.get(self.role, self.role)
        return f"{self.dept}·{role}·{self.staff_id}"

    @property
    def is_available(self) -> bool:
        """此刻能不能派：人在线，且通道不是哨兵状态。"""
        return self.online and not self.sentinel

    def mark_online(self, at: datetime) -> None:
        """探活成功：恢复在线，解除哨兵。"""
        self.online = True
        self.sentinel = False
        self.failure_count = 0
        self.last_probe_at = at
        self.last_success_at = at
        self.last_error = ""

    def mark_unreachable(self, at: datetime, reason: str = "") -> None:
        """通道不可达：置哨兵状态，记失败次数与原因。"""
        self.online = False
        self.sentinel = True
        self.failure_count += 1
        self.last_probe_at = at
        self.last_error = reason

    def to_dict(self) -> dict[str, Any]:
        return {
            "channel_id": self.channel_id,
            "role": self.role,
            "role_label": ROLE_LABELS.get(self.role, self.role),
            "staff_id": self.staff_id,
            "dept": self.dept,
            "shift": self.shift,
            "online": self.online,
            "sentinel": self.sentinel,
            "available": self.is_available,
            "failure_count": self.failure_count,
            "last_probe_at": (
                self.last_probe_at.isoformat(sep=" ") if self.last_probe_at else None
            ),
            "last_success_at": (
                self.last_success_at.isoformat(sep=" ") if self.last_success_at else None
            ),
            "last_error": self.last_error,
        }


class ResponsibilityRegistry:
    """责任通道注册表：登记身份、查当班人、记在线与哨兵状态。

    线程安全：派发线程与探活线程会同时读写本表。
    """

    def __init__(self, channels: Iterable[ResponsibleChannel] = ()) -> None:
        self._channels: dict[str, ResponsibleChannel] = {}
        self._lock = threading.RLock()
        for channel in channels:
            self.register(channel)

    # -- 登记 -------------------------------------------------------------

    def register(self, channel: ResponsibleChannel) -> ResponsibleChannel:
        """登记一个责任通道。身份重复直接报错——重复身份会让派发指错人。"""
        if not channel.channel_id:
            raise RegistryError("责任通道必须有 channel_id")
        if channel.role not in CHANNEL_ROLES:
            raise RegistryError(
                f"责任通道 {channel.channel_id} 的岗位 {channel.role!r} 不认识，"
                f"认识的岗位有：{'、'.join(CHANNEL_ROLES)}"
            )
        if not channel.staff_id:
            raise RegistryError(f"责任通道 {channel.channel_id} 缺工号")
        if not channel.dept:
            raise RegistryError(f"责任通道 {channel.channel_id} 缺科室")
        with self._lock:
            if channel.channel_id in self._channels:
                raise RegistryError(
                    f"责任通道身份重复：{channel.channel_id}"
                    f"（已登记为 {self._channels[channel.channel_id].label}）"
                )
            self._channels[channel.channel_id] = channel
        return channel

    def unregister(self, channel_id: str) -> None:
        """注销一个通道（离岗且不再承接新链）。"""
        with self._lock:
            self._channels.pop(channel_id, None)

    # -- 查询 -------------------------------------------------------------

    def get(self, channel_id: str) -> ResponsibleChannel:
        """按身份取通道；不存在直接报错（不返回 None 让调用方猜）。"""
        with self._lock:
            channel = self._channels.get(channel_id)
        if channel is None:
            raise RegistryError(f"责任通道 {channel_id!r} 未登记")
        return channel

    def find(self, channel_id: str) -> ResponsibleChannel | None:
        with self._lock:
            return self._channels.get(channel_id)

    def candidates(self, role: str, dept: str) -> list[ResponsibleChannel]:
        """某岗位在某科室的候选通道。

        排序稳定：可派的在前，其后按 ``channel_id`` 排——同一份输入两次解析
        必须得到同一顺序，派发记录才可复核。
        """
        with self._lock:
            matched = [
                c for c in self._channels.values() if c.role == role and c.dept == dept
            ]
        return sorted(matched, key=lambda c: (not c.is_available, c.channel_id))

    def available_candidates(self, role: str, dept: str) -> list[ResponsibleChannel]:
        """候选里当前可派的那些。"""
        return [c for c in self.candidates(role, dept) if c.is_available]

    def online_ids(self) -> list[str]:
        with self._lock:
            return sorted(
                c.channel_id for c in self._channels.values() if c.is_available
            )

    def sentinel_ids(self) -> list[str]:
        """处于哨兵状态（不可达）的通道身份。"""
        with self._lock:
            return sorted(c.channel_id for c in self._channels.values() if c.sentinel)

    # -- 状态变更 ---------------------------------------------------------

    def set_online(
        self, channel_id: str, online: bool, at: datetime, reason: str = ""
    ) -> ResponsibleChannel:
        """排班上下线。**不动哨兵状态**——人不在岗不等于通道故障。"""
        channel = self.get(channel_id)
        with self._lock:
            channel.online = online
            channel.last_probe_at = at
            if not online:
                channel.last_error = reason or channel.last_error
        return channel

    def mark_unreachable(
        self, channel_id: str, at: datetime, reason: str = ""
    ) -> ResponsibleChannel:
        """通道不可达 → 置哨兵状态。"""
        channel = self.get(channel_id)
        with self._lock:
            channel.mark_unreachable(at, reason)
        return channel

    def probe(
        self, channel_id: str, ok: bool, at: datetime, reason: str = ""
    ) -> ResponsibleChannel:
        """探活：成功则恢复并解除哨兵，失败则置哨兵。"""
        channel = self.get(channel_id)
        with self._lock:
            if ok:
                channel.mark_online(at)
            else:
                channel.mark_unreachable(at, reason)
        return channel

    def to_dict(self) -> dict[str, Any]:
        with self._lock:
            channels = [c.to_dict() for c in self._channels.values()]
        return {
            "total": len(channels),
            "online": len([c for c in channels if c["available"]]),
            "sentinel": len([c for c in channels if c["sentinel"]]),
            "channels": sorted(channels, key=lambda c: c["channel_id"]),
        }


def default_registry() -> ResponsibilityRegistry:
    """默认注册表：四类岗位各一条代表性通道。

    临床与床旁通道按**申请科室**逐科注册（这里以普外科为例）；本院各科室的
    通道由值班表任务（任务 22）按班次批量注册与刷新，接口是同一个
    :meth:`ResponsibilityRegistry.register`。
    """
    return ResponsibilityRegistry(
        [
            ResponsibleChannel(
                channel_id="CH-PB-01",
                role=ChannelRole.BLOOD_BANK,
                staff_id="SX-1001",
                dept="输血科",
                shift="全天",
            ),
            ResponsibleChannel(
                channel_id="CH-LC-01",
                role=ChannelRole.CLINICIAN,
                staff_id="LC-3001",
                dept="普外科",
                shift="白班",
            ),
            ResponsibleChannel(
                channel_id="CH-BS-01",
                role=ChannelRole.BEDSIDE,
                staff_id="HL-4001",
                dept="普外科",
                shift="白班",
            ),
            ResponsibleChannel(
                channel_id="CH-YW-01",
                role=ChannelRole.MEDICAL_AFFAIRS,
                staff_id="YW-2001",
                dept="医务科",
                shift="常白班",
            ),
        ]
    )
