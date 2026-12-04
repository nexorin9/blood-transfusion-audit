"""存活探针：这条通道此刻联不联得上。

**为什么要有探针**：界面上的「正常」不能靠人记得去问。责任通道的接口挂了、
床旁工作站断网了，链就卡在那儿——但如果屏上还是绿的，下一班的人会以为系统
没问题，直到月度汇总翻台账才发现漏了环。探针把「联不上」变成**一条随时可查
的状态**：连续失败达阈值即置哨兵（标红），恢复即解除（自愈）。

**两类探针**：

======================  ====================================================
责任通道探针            注册表里的每一条责任通道（配血岗 / 临床医师 /
                        床旁护理 / 医务科）。信号来自真实派发与回传：
                        派不出去、续租不上、回传超时都算失败。
床旁回传通道探针        床旁记录回到系统的这条通路（固定身份
                        ``CH-BEDSIDE-RETURN``）。它不通时，**所有正卡在
                        床旁环节的袋次**同时受影响——不是某一个人的问题，
                        是整条回传路径的问题。
======================  ====================================================

（第三类探针「院内消息通道」见 :mod:`blood_audit.sentinel.notify`：那是
**告警出站**这条通路，同样按「连续失败达阈值置哨兵」记账。）

**判定口径**：

* **连续**失败达阈值才置哨兵。偶发一次失败是网络抖动，不该惊动全院——
  阈值默认 3 次（``BLOOD_SENTINEL_THRESHOLD`` 可调）。
* 探针成功一次即**连续失败计数归零**。恢复不是「再观察一会儿」，是真的通了。
* 恢复时**解除哨兵**：通道重新可派，挂在它上面的袋次重新纳入派发队列
  （重新入队由接线层做，见 :mod:`blood_audit.wiring`）。

**不静默**：探针状态随时可查（``to_dict``），最后成功时间与失败次数都留在
账上——审查看的不是「红不红」，是「红多久了、最后什么时候通过一次」。
"""

from __future__ import annotations

import threading
from dataclasses import dataclass
from datetime import datetime
from typing import Any

__all__ = [
    "BEDSIDE_RETURN_CHANNEL",
    "LivenessProbe",
    "PROBE_KIND_BEDSIDE",
    "PROBE_KIND_NOTIFY",
    "PROBE_KIND_RESPONSIBILITY",
    "PROBE_KINDS",
    "ProbeState",
    "ProbeVerdict",
    "SENTINEL_ERROR_CODES",
    "SentinelProbeError",
]


#: 责任通道探针：注册表里的每条责任通道各一条。
PROBE_KIND_RESPONSIBILITY = "责任通道"
#: 床旁回传通道探针：床旁记录回到系统的这条通路，整条通路一条。
PROBE_KIND_BEDSIDE = "床旁回传通道"
#: 院内消息通道探针：告警出站（⑤）这条通路一条。它不是「某个人」，是
#: 「群机器人还在不在这个群里」——机器人被踢了，漏环告警就发不出去了。
PROBE_KIND_NOTIFY = "院内消息通道"

#: 系统认识的探针种类
PROBE_KINDS: tuple[str, ...] = (
    PROBE_KIND_RESPONSIBILITY,
    PROBE_KIND_BEDSIDE,
    PROBE_KIND_NOTIFY,
)

#: 床旁回传通道的固定身份。它**不在**责任通道注册表里——它不是「某个人」，
#: 是「某条通路」，所以注册表里没有它的通道行，探针单独记它一份。
BEDSIDE_RETURN_CHANNEL = "CH-BEDSIDE-RETURN"

#: 哨兵层固定错误码（码不随文案变，前端与导出物引用同一张表）
SENTINEL_ERROR_CODES: dict[str, dict[str, str]] = {
    "E_SENTINEL_THRESHOLD_INVALID": {
        "含义": "哨兵阈值非法（应为正整数）",
        "处置": "核对 BLOOD_SENTINEL_THRESHOLD 的取值；阈值非正会让探针永远不触发",
    },
    "E_SENTINEL_KIND_UNKNOWN": {
        "含义": "探针种类不认识",
        "处置": "只用责任通道与床旁回传通道两类探针；新增种类前先在本表登记",
    },
    "E_SENTINEL_CHANNEL_UNREGISTERED": {
        "含义": "这条责任通道没有登记在册，探针结果无处落账",
        "处置": "先在责任通道注册表登记该通道，再回报探针结果",
    },
}


class SentinelProbeError(RuntimeError):
    """哨兵层硬失败：阈值非法、探针种类不认识。"""

    def __init__(
        self,
        message: str,
        *,
        code: str = "E_SENTINEL_THRESHOLD_INVALID",
        field_path: str = "",
        value: Any = None,
    ) -> None:
        self.code = code
        self.message = message
        self.field_path = field_path
        self.value = value
        super().__init__(self.render())

    def render(self) -> str:
        parts = [f"[{self.code}] {self.message}"]
        if self.field_path:
            parts.append(f"字段路径={self.field_path}")
        if self.value is not None:
            parts.append(f"实际值={self.value!r}")
        return "；".join(parts)

    def to_dict(self) -> dict[str, Any]:
        return {
            "code": self.code,
            "message": self.message,
            "field_path": self.field_path,
            "value": self.value,
        }


@dataclass(frozen=True)
class ProbeState:
    """一条通道的探针状态（不可变快照）。

    ``failure_count`` 是**连续**失败次数；``last_success_at`` 是最后一次
    探通时刻——屏上「最后成功时间」与「已连续失败 N 次」两格直接读它。
    """

    channel_id: str
    kind: str
    threshold: int
    failure_count: int = 0
    last_success_at: datetime | None = None
    last_failure_at: datetime | None = None
    last_error: str = ""
    sentinel: bool = False
    triggered_at: datetime | None = None
    recovered_at: datetime | None = None
    total_failures: int = 0

    @property
    def label(self) -> str:
        return f"{self.kind}·{self.channel_id}"

    def to_dict(self) -> dict[str, Any]:
        return {
            "channel_id": self.channel_id,
            "kind": self.kind,
            "label": self.label,
            "threshold": self.threshold,
            "failure_count": self.failure_count,
            "last_success_at": (
                self.last_success_at.isoformat(sep=" ") if self.last_success_at else ""
            ),
            "last_failure_at": (
                self.last_failure_at.isoformat(sep=" ") if self.last_failure_at else ""
            ),
            "last_error": self.last_error,
            "sentinel": self.sentinel,
            "triggered_at": (
                self.triggered_at.isoformat(sep=" ") if self.triggered_at else ""
            ),
            "recovered_at": (
                self.recovered_at.isoformat(sep=" ") if self.recovered_at else ""
            ),
            "total_failures": self.total_failures,
        }


@dataclass(frozen=True)
class ProbeVerdict:
    """一次探针回报的结论。

    ``changed`` 取三档：``"触发"``（刚置哨兵）/ ``"恢复"``（刚解除哨兵）/
    ``""``（状态未变）。
    """

    channel_id: str
    kind: str
    ok: bool
    sentinel: bool
    changed: str
    failure_count: int
    last_success_at: datetime | None = None
    last_failure_at: datetime | None = None
    reason: str = ""
    state: ProbeState | None = None

    @property
    def triggered(self) -> bool:
        return self.changed == "触发"

    @property
    def recovered(self) -> bool:
        return self.changed == "恢复"

    def to_dict(self) -> dict[str, Any]:
        return {
            "channel_id": self.channel_id,
            "kind": self.kind,
            "ok": self.ok,
            "sentinel": self.sentinel,
            "changed": self.changed,
            "failure_count": self.failure_count,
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
            "reason": self.reason,
        }


class LivenessProbe:
    """通道存活探针的登记处。

    参数
    ----
    threshold:
        **连续**失败多少次置哨兵。默认 3 次。
    registry:
        责任通道注册表（可选）。接上之后，探针状态与注册表里的
        ``sentinel`` 标记**同一份口径**：探针置哨兵 → 注册表标不可达 →
        派发绕开它；探针恢复 → 注册表解除 → 它重新可派。
        没接注册表时探针照样记账，只是不影响派发。
    """

    def __init__(self, threshold: int = 3, registry: Any | None = None) -> None:
        try:
            value = int(threshold)
        except (TypeError, ValueError) as exc:
            raise SentinelProbeError(
                f"哨兵阈值必须是整数，收到 {threshold!r}",
                field_path="sentinel.threshold",
                value=threshold,
            ) from exc
        if value <= 0:
            raise SentinelProbeError(
                f"哨兵阈值必须大于 0，收到 {value}",
                code="E_SENTINEL_THRESHOLD_INVALID",
                field_path="sentinel.threshold",
                value=value,
            )
        self._threshold = value
        self._registry = registry
        self._states: dict[str, ProbeState] = {}
        self._lock = threading.RLock()

    # -- 只读视图 ---------------------------------------------------------

    @property
    def threshold(self) -> int:
        return self._threshold

    @property
    def registry(self) -> Any | None:
        return self._registry

    def state(self, channel_id: str) -> ProbeState | None:
        """这条通道的探针状态（没探过就是 ``None``）。"""
        with self._lock:
            return self._states.get(channel_id)

    def sentinel_states(self) -> list[ProbeState]:
        """当前处于哨兵状态的通道（按身份排序，稳定）。"""
        with self._lock:
            states = [state for state in self._states.values() if state.sentinel]
        return sorted(states, key=lambda item: item.channel_id)

    def to_dict(self) -> dict[str, Any]:
        """探针台账（供受理台接口与运行摘要引用）。"""
        with self._lock:
            states = [self._states[key] for key in sorted(self._states)]
        return {
            "threshold": self._threshold,
            "total": len(states),
            "sentinel": len([state for state in states if state.sentinel]),
            "probes": [state.to_dict() for state in states],
        }

    # -- 探针回报 ---------------------------------------------------------

    def report(
        self,
        channel_id: str,
        ok: bool,
        *,
        at: datetime | None = None,
        reason: str = "",
        kind: str = PROBE_KIND_RESPONSIBILITY,
    ) -> ProbeVerdict:
        """回报一次探针结果。

        * 成功：连续失败计数归零；若此前处于哨兵状态 → **解除哨兵**（恢复）；
        * 失败：连续失败计数 +1；达阈值 → **置哨兵**（触发）。

        返回的 :class:`ProbeVerdict` 带上 ``changed``，调用方据此决定要不要
        走「切备用 / 重新入队」那两条重活。
        """
        if kind not in PROBE_KINDS:
            raise SentinelProbeError(
                f"探针种类 {kind!r} 不认识，认识的有：{'、'.join(PROBE_KINDS)}",
                code="E_SENTINEL_KIND_UNKNOWN",
                field_path="sentinel.probe.kind",
                value=kind,
            )
        moment = at or datetime.now()
        with self._lock:
            previous = self._states.get(channel_id)
            if previous is None:
                previous = ProbeState(
                    channel_id=channel_id, kind=kind, threshold=self._threshold
                )
            if ok:
                changed = "恢复" if previous.sentinel else ""
                state = ProbeState(
                    channel_id=channel_id,
                    kind=kind,
                    threshold=self._threshold,
                    failure_count=0,
                    last_success_at=moment,
                    last_failure_at=previous.last_failure_at,
                    last_error="",
                    sentinel=False,
                    triggered_at=previous.triggered_at,
                    recovered_at=moment if changed else previous.recovered_at,
                    total_failures=previous.total_failures,
                )
            else:
                failures = previous.failure_count + 1
                sentinel = failures >= self._threshold
                changed = "触发" if sentinel and not previous.sentinel else ""
                state = ProbeState(
                    channel_id=channel_id,
                    kind=kind,
                    threshold=self._threshold,
                    failure_count=failures,
                    last_success_at=previous.last_success_at,
                    last_failure_at=moment,
                    last_error=reason or previous.last_error,
                    sentinel=sentinel,
                    triggered_at=moment if changed else previous.triggered_at,
                    recovered_at=previous.recovered_at,
                    total_failures=previous.total_failures + 1,
                )
            self._states[channel_id] = state

        self._sync_registry(channel_id, ok, moment, reason, state)
        return ProbeVerdict(
            channel_id=channel_id,
            kind=kind,
            ok=ok,
            sentinel=state.sentinel,
            changed=changed,
            failure_count=state.failure_count,
            last_success_at=state.last_success_at,
            last_failure_at=state.last_failure_at,
            reason=reason or state.last_error,
            state=state,
        )

    # -- 内部件 ------------------------------------------------------------

    def _sync_registry(
        self,
        channel_id: str,
        ok: bool,
        at: datetime,
        reason: str,
        state: ProbeState,
    ) -> None:
        """把探针结论同步到责任通道注册表。

        **只在状态翻转时动注册表**：置哨兵那一次标不可达，恢复那一次解除。
        中间的失败计数留在探针自己的账上——注册表的 ``failure_count`` 记的是
        「置哨兵这件事发生过几次」，两本账不混。
        """
        if self._registry is None:
            return
        channel = self._registry.find(channel_id)
        if channel is None:
            # 床旁回传通道不在责任通道注册表里——它不是「某个人」，是「某条
            # 通路」，注册表里没有它的行，这是正常的。
            return
        if ok:
            if state.sentinel is False and channel.sentinel:
                self._registry.probe(channel_id, True, at, "探活恢复")
            return
        if state.sentinel and not channel.sentinel:
            self._registry.probe(channel_id, False, at, reason or "连续失败达阈值")
