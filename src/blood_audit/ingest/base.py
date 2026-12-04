"""取数通道的共同契约。

三种取数形态（① 正式接口 / ② 只读视图 / ③ 床旁文件投递）在业务上是三件事，
在受理层上是**同一件事**：把院内系统里的用血记录取回来，落成**同一个**袋链
内部结构。为了让上层（降级切换、指标、受理台）不必为每种形态写一遍分支，
这里定一份最小契约：

* :class:`IngestChannel` —— 一个通道能干什么：自称形态、取数、探活；
* :class:`ChannelState` —— 一个通道此刻的状态：通不通、失败几次、上次成功
  是什么时候、现在是不是在降级；
* :class:`IngestOutcome` —— 一次取数的产出：袋链 + 用的哪个通道 + 是不是降级来的。

**降级纪律**：正式接口不可达时**不静默改数**，而是切到床旁文件投递，并在链上
标「降级中」（:data:`~blood_audit.errors.INGEST_ERROR_CODES` 里的
``E_INGEST_DEGRADED``），同时记失败次数与最后成功时间。恢复后自动回切。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from typing import Protocol, runtime_checkable

from ..models import BagChain

__all__ = [
    "CHANNEL_KINDS",
    "ChannelState",
    "IngestChannel",
    "IngestOutcome",
]

#: 三种取数形态的固定名（配置、指标标签、界面文案都引用这三个）
CHANNEL_KINDS: tuple[str, ...] = ("fhir", "sql", "file")

#: 形态的中文名（界面与导出物用）
CHANNEL_LABELS: dict[str, str] = {
    "fhir": "正式接口",
    "sql": "只读视图",
    "file": "床旁文件投递",
}


@dataclass
class ChannelState:
    """一个取数通道此刻的状态。

    ``failure_count`` 与 ``last_success_at`` 是降级判定的两个依据：连续失败到
    阈值就切走；切走之后靠 ``probe`` 探活，恢复即回切。

    **配置面与取数面分开记**（2026-11-24 起）：

    * ``configured`` —— 这条通道在本院到底接没接。凭据位没填就是**还没启用**，
      不是「坏了」，因此 ``configured=False`` **不计入** ``failure_count``；
    * ``reachable`` / ``probe_error_*`` —— 刚才探活通没通、卡在哪儿。探活
      **不是取数**，所以它不写 ``last_success_at``（那是取数成功的时刻，
      探活冒充不得），也不累加 ``failure_count``；
    * ``failure_count`` / ``last_error_*`` —— **真取数**时发生了什么。这两个
      数字是受理台错态面板上「已连续失败 N 次」与「最后一次错误码」的出处。
    """

    kind: str
    available: bool = True
    configured: bool = True
    reachable: bool = True
    failure_count: int = 0
    success_count: int = 0
    last_success_at: datetime | None = None
    last_failure_at: datetime | None = None
    last_error_code: str = ""
    last_error_message: str = ""
    probe_error_code: str = ""
    probe_error_message: str = ""
    degraded_from: str = ""

    @property
    def label(self) -> str:
        return CHANNEL_LABELS.get(self.kind, self.kind)

    def record_success(self, at: datetime) -> None:
        self.available = True
        self.failure_count = 0
        self.success_count += 1
        self.last_success_at = at
        self.last_error_code = ""
        self.last_error_message = ""

    def record_failure(self, at: datetime, code: str, message: str) -> None:
        self.failure_count += 1
        self.last_failure_at = at
        self.last_error_code = code
        self.last_error_message = message

    def to_dict(self) -> dict[str, object]:
        return {
            "kind": self.kind,
            "label": self.label,
            "available": self.available,
            "configured": self.configured,
            "reachable": self.reachable,
            "failure_count": self.failure_count,
            "success_count": self.success_count,
            "last_success_at": self.last_success_at.isoformat(sep=" ")
            if self.last_success_at
            else None,
            "last_failure_at": self.last_failure_at.isoformat(sep=" ")
            if self.last_failure_at
            else None,
            "last_error_code": self.last_error_code,
            "last_error_message": self.last_error_message,
            "probe_error_code": self.probe_error_code,
            "probe_error_message": self.probe_error_message,
            "degraded_from": self.degraded_from,
        }


@dataclass
class IngestOutcome:
    """一次取数的产出。"""

    chains: list[BagChain] = field(default_factory=list)
    channel_kind: str = ""
    degraded: bool = False
    degraded_from: str = ""
    degraded_reason: str = ""
    states: dict[str, ChannelState] = field(default_factory=dict)

    def to_dict(self) -> dict[str, object]:
        return {
            "channel_kind": self.channel_kind,
            "channel_label": CHANNEL_LABELS.get(self.channel_kind, self.channel_kind),
            "bags": len(self.chains),
            "degraded": self.degraded,
            "degraded_from": self.degraded_from,
            "degraded_reason": self.degraded_reason,
            "states": {k: v.to_dict() for k, v in self.states.items()},
        }


@runtime_checkable
class IngestChannel(Protocol):
    """一个取数通道。"""

    kind: str

    def fetch(self) -> list[BagChain]:
        """取数并落成统一袋链。失败时抛 :class:`~blood_audit.errors.IngestError`。"""
        ...

    def probe(self) -> bool:
        """探活：这条通道此刻能不能用。"""
        ...
