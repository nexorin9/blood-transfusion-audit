"""取数形态的配置与降级切换。

现场的现实是：正式接口说好用着好用，说不通就不通——FHIR 服务器维护、只读账号
被回收、前置机重启。受理台不能因为一条通道断了就停摆，也不能**假装没事**。

本模块定的是这条纪律：

* **不静默改数**：正式接口取不到就切到床旁文件投递，但产出的每一条袋链上都要
  标「降级中」（``E_INGEST_DEGRADED``），并带上降级原因；
* **失败要留痕**：每个通道记失败次数、最后成功时间、最后一次错误码；
* **恢复自动回切**：探活通过即回到首选通道，不必人工干预；
* **切换本身可复核**：每次切换写一条状态快照，界面与导出物引用同一份。

降级只影响**取数**，不影响判定：降级期取回的袋链照样走同一套九环节判定，
只是来源标成「床旁文件投递」并带降级标记。
"""

from __future__ import annotations

from datetime import datetime
from typing import Callable, Sequence

from ..errors import IngestError
from ..models import ChainIssue
from .base import CHANNEL_KINDS, ChannelState, IngestChannel, IngestOutcome
from .health import ChannelHealth

__all__ = [
    "DEFAULT_FAILURE_THRESHOLD",
    "IngestRouter",
    "validate_kinds",
]

#: 连续失败多少次就切走（一次抖动不算断通道）
DEFAULT_FAILURE_THRESHOLD = 2


class IngestRouter:
    """按配置选通道，失败自动降级，恢复自动回切。"""

    def __init__(
        self,
        channels: Sequence[IngestChannel],
        primary: str = "fhir",
        fallback: str = "file",
        failure_threshold: int = DEFAULT_FAILURE_THRESHOLD,
        clock: Callable[[], datetime] | None = None,
        health: ChannelHealth | None = None,
    ) -> None:
        self._channels: dict[str, IngestChannel] = {}
        self._order: list[str] = []
        for channel in channels:
            self._channels[channel.kind] = channel
            self._order.append(channel.kind)
        self.primary = primary
        self.fallback = fallback
        self.failure_threshold = max(1, int(failure_threshold))
        self._clock = clock or datetime.now
        #: 通道健康台账。取数成功失败都记在这里，受理台错态面板引用同一份。
        self.health = health or ChannelHealth(
            kinds=self._order,
            clock=self._clock,
            primary=primary,
            fallback=fallback,
        )
        self.states: dict[str, ChannelState] = self.health.states
        self.switch_log: list[dict[str, str]] = []

    # -- 通道选择 ---------------------------------------------------------

    def _candidates(self) -> list[str]:
        """首选 → 兜底 → 其余（按配置顺序）。"""
        ordered: list[str] = []
        for kind in (self.primary, self.fallback):
            if kind in self._channels and kind not in ordered:
                ordered.append(kind)
        for kind in self._order:
            if kind not in ordered:
                ordered.append(kind)
        return ordered

    def active_channel(self) -> str | None:
        """当前该用哪条通道：首选可用就用首选，否则用第一个可用的兜底。"""
        for kind in self._candidates():
            state = self.states.get(kind)
            if state is not None and state.available:
                return kind
        return None

    # -- 取数 -------------------------------------------------------------

    def fetch(self) -> IngestOutcome:
        """取一次数。首选失败就降级到兜底，兜底也失败才抛错。"""
        last_error: IngestError | None = None
        degraded_from = ""

        for kind in self._candidates():
            channel = self._channels[kind]
            state = self.states[kind]
            if not state.available:
                # 这条通道已经不可用了：首选不可用即进入降级
                if kind == self.primary and not degraded_from:
                    degraded_from = kind
                continue
            try:
                chains = channel.fetch()
            except IngestError as exc:
                self._record_failure(kind, exc)
                last_error = exc
                if kind == self.primary and not degraded_from:
                    degraded_from = kind
                continue
            self._record_success(kind)
            if degraded_from and kind != degraded_from:
                self._mark_degraded(chains, degraded_from, last_error)
            return IngestOutcome(
                chains=chains,
                channel_kind=kind,
                degraded=bool(degraded_from),
                degraded_from=degraded_from,
                degraded_reason=last_error.message if last_error else "",
                states=self.states,
            )

        if last_error is not None:
            raise last_error
        raise IngestError(
            "没有任何可用的取数通道",
            code="E_INGEST_MODE_UNKNOWN",
            field_path="router.channels",
            value="、".join(self._order),
            expected="至少一条可用通道",
            target_type="ingest_router",
        )

    def probe_all(self) -> dict[str, bool]:
        """逐条探活，更新通道状态。"""
        result: dict[str, bool] = {}
        for kind, channel in self._channels.items():
            alive = bool(channel.probe())
            result[kind] = alive
            state = self.states[kind]
            if alive:
                self._record_success(kind)
            else:
                state.available = False
                state.failure_count += 1
        return result

    def recover_if_possible(self) -> str | None:
        """首选通道恢复即回切；返回回切后的通道名（没回切回 None）。"""
        primary = self._channels.get(self.primary)
        if primary is None:
            return None
        if not primary.probe():
            return None
        was_degraded = self.active_channel() != self.primary
        self._record_success(self.primary)
        if was_degraded:
            self.switch_log.append(
                {
                    "at": self._clock().isoformat(sep=" "),
                    "from": self.fallback,
                    "to": self.primary,
                    "reason": "首选通道恢复，自动回切",
                }
            )
        return self.primary

    # -- 状态记账 ---------------------------------------------------------

    def _record_success(self, kind: str) -> None:
        state = self.states[kind]
        state.record_success(self._clock())

    def _record_failure(self, kind: str, exc: IngestError) -> None:
        state = self.states[kind]
        state.record_failure(self._clock(), exc.code, exc.message)
        if state.failure_count >= self.failure_threshold and state.available:
            state.available = False
            self.switch_log.append(
                {
                    "at": self._clock().isoformat(sep=" "),
                    "from": kind,
                    "to": "",
                    "reason": f"连续失败 {state.failure_count} 次（{exc.code}），置为不可用",
                }
            )

    def _mark_degraded(
        self,
        chains: list,
        degraded_from: str,
        error: IngestError | None,
    ) -> None:
        """给降级期取回的每条链标「降级中」，并写明降级原因。"""
        reason = error.message if error else ""
        for chain in chains:
            chain.degraded = True
            chain.degraded_from = degraded_from
            chain.add_issue(
                ChainIssue(
                    code="E_INGEST_DEGRADED",
                    field_path="ingest.channel",
                    message=(
                        f"{degraded_from} 通道不可用，已降级到床旁文件投递"
                        + (f"：{reason}" if reason else "")
                    ),
                    value=degraded_from,
                    expected="首选通道可用",
                    severity="warn",
                )
            )
        state = self.states.get(degraded_from)
        if state is not None:
            state.degraded_from = self.fallback

    def snapshot(self) -> dict[str, object]:
        """通道状态快照（界面与运行摘要共用一份）。"""
        snapshot = self.health.snapshot()
        snapshot["switches"] = list(self.switch_log)
        return snapshot


def validate_kinds(kinds: Sequence[str]) -> None:
    """配置里的取数形态名必须认识。"""
    for kind in kinds:
        if kind not in CHANNEL_KINDS:
            raise IngestError(
                f"不认识的取数形态：{kind}",
                code="E_INGEST_MODE_UNKNOWN",
                field_path="ingest.mode",
                value=kind,
                expected="、".join(CHANNEL_KINDS),
                target_type="ingest_router",
            )
