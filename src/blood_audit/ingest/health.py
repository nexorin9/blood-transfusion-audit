"""取数通道健康台账：受理台错态文案与「最后成功时间 / 失败次数」的数据源。

界面上的错态面板要写两句话：

    「已连续失败 3 次，最后一次成功 08:12:33。」

这两句话里的数字**不是前端自己数的**——浏览器数出来的次数一刷新就没了，
也没法跟排障时的运行摘要对上。这份台账是服务端唯一的出处：取数成功一次记
一次，失败一次记一次，谁在什么时候、在哪条通道上出的问题，一笔一笔留着。

**三类信息分开记，别混**：

=====================  ========================================================
``configured``         这条通道在本院**接没接**。凭据位没填 = 还没启用，
                       不是「坏了」，因此不计入失败次数。
``reachable``          刚才**探活**通没通。探活不是取数，所以它不写
                       ``last_success_at``（那是取数成功的时刻），也不累加
                       ``failure_count``——否则受理台每 15 秒轮询一次，
                       失败次数就凭空涨一。
``failure_count``      **真取数**时连续失败了几次。最后一次成功是什么时候、
                       最后一次错误码是哪个。
=====================  ========================================================

探活查的都是**当下能查真东西**：凭据位填了没有、地址写没写对、床旁投递
目录在不在、能不能写、里面躺着的投递表缺不缺列。缺列这件事现在就说，别等
到受理那一刻才发现——那时候现场只会得到一句「导入失败」。
"""

from __future__ import annotations

import os
from datetime import datetime
from pathlib import Path
from typing import Any, Callable, Iterable, Mapping

from ..errors import IngestError
from .base import CHANNEL_KINDS, CHANNEL_LABELS, ChannelState
from .file_adapter import read_delivery_table

__all__ = [
    "ChannelHealth",
    "DELIVERY_SUFFIXES",
]

#: 床旁投递目录里认的扩展名（与 file_adapter 一致）
DELIVERY_SUFFIXES: frozenset[str] = frozenset({".csv", ".xlsx"})


class ChannelHealth:
    """三条取数通道的健康台账。

    取数路径上失败的记账走 :meth:`record_failure`；探活走 :meth:`probe`。
    两者写的是同一份 :class:`~blood_audit.ingest.base.ChannelState`，但写的
    字段不同，因此界面上「探活失败」与「取数失败」不会互相冒充。
    """

    def __init__(
        self,
        kinds: Iterable[str] = CHANNEL_KINDS,
        *,
        clock: Callable[[], datetime] | None = None,
        primary: str = "fhir",
        fallback: str = "file",
    ) -> None:
        self._clock = clock or datetime.now
        self.primary = primary
        self.fallback = fallback
        self.states: dict[str, ChannelState] = {
            kind: ChannelState(kind=kind) for kind in kinds
        }
        #: 每条通道「为什么没接」的说明（未配置 / 尚未启用）
        self.notes: dict[str, str] = {}

    # -- 记账（真取数） ---------------------------------------------------

    def record_success(self, kind: str, at: datetime | None = None) -> ChannelState | None:
        """取数成功一次。"""
        state = self.states.get(kind)
        if state is None:
            return None
        state.record_success(at or self._clock())
        state.configured = True
        state.reachable = True
        state.probe_error_code = ""
        state.probe_error_message = ""
        return state

    def record_failure(
        self,
        kind: str,
        code: str,
        message: str,
        at: datetime | None = None,
    ) -> ChannelState | None:
        """取数失败一次。失败次数与最后错误码记在这里。"""
        state = self.states.get(kind)
        if state is None:
            return None
        state.record_failure(at or self._clock(), code, message)
        state.configured = True
        return state

    # -- 配置面 -----------------------------------------------------------

    def mark_configured(self, kind: str) -> ChannelState | None:
        state = self.states.get(kind)
        if state is not None:
            state.configured = True
        return state

    def mark_unconfigured(self, kind: str, note: str) -> ChannelState | None:
        """标成「还没接」——**不是坏了**，所以不动失败次数。"""
        state = self.states.get(kind)
        if state is None:
            return None
        state.configured = False
        state.available = False
        self.notes[kind] = note
        return state

    def _set_probe_error(self, kind: str, code: str, message: str) -> ChannelState | None:
        """探活失败：只写探活字段，不碰失败次数。"""
        state = self.states.get(kind)
        if state is None:
            return None
        state.reachable = False
        state.probe_error_code = code
        state.probe_error_message = message
        return state

    def _clear_probe_error(self, kind: str) -> None:
        state = self.states.get(kind)
        if state is None:
            return
        state.reachable = True
        state.probe_error_code = ""
        state.probe_error_message = ""

    # -- 探活 -------------------------------------------------------------

    def probe(self, settings: Any) -> dict[str, Any]:
        """按配置与现场文件探三条通道，返回通道快照。

        探活只回答「这条通道此刻能不能用」，**不写** ``last_success_at``：
        探活不是取数，冒充一次成功会让界面上的「最后一次成功」说谎。
        """
        self._probe_fhir(settings)
        self._probe_sql(settings)
        self._probe_file(settings)
        return self.snapshot()

    def _probe_fhir(self, settings: Any) -> None:
        base = str(settings.get("FHIR_BASE_URL") or "").strip()
        token = str(settings.get("FHIR_CLIENT_TOKEN") or "").strip()
        if not base:
            self.mark_unconfigured("fhir", "未配置 FHIR_BASE_URL（院内 FHIR 服务器地址）")
            return
        self.mark_configured("fhir")
        self.notes.pop("fhir", None)
        if not token:
            self._set_probe_error(
                "fhir",
                "E_FHIR_UNAUTHORIZED",
                "FHIR_CLIENT_TOKEN 未设置或已失效，正式接口取不到数据",
            )
            return
        if not base.lower().startswith(("http://", "https://")):
            self._set_probe_error(
                "fhir",
                "E_FHIR_UNREACHABLE",
                f"FHIR_BASE_URL 不是可用的 http(s) 地址：{base}",
            )
            return
        self._clear_probe_error("fhir")

    def _probe_sql(self, settings: Any) -> None:
        dsn = str(settings.get("BLOOD_DB_DSN") or "").strip()
        if not dsn:
            self.mark_unconfigured("sql", "未配置 BLOOD_DB_DSN（输血科台账库只读连接串）")
            return
        self.mark_configured("sql")
        self.notes.pop("sql", None)
        user = str(settings.get("BLOOD_DB_USER") or "").strip()
        password = str(settings.get("BLOOD_DB_PASSWORD") or "").strip()
        if not user or not password:
            self._set_probe_error(
                "sql",
                "E_SQL_UNREACHABLE",
                "只读视图连接串不完整（缺 BLOOD_DB_USER 或 BLOOD_DB_PASSWORD）",
            )
            return
        self._clear_probe_error("sql")

    def _probe_file(self, settings: Any) -> None:
        inbox = Path(getattr(settings, "inbox_dir", Path("data/inbox")))
        if not inbox.exists():
            self.mark_unconfigured("file", f"床旁投递目录尚未建立：{inbox}")
            return
        self.mark_configured("file")
        self.notes.pop("file", None)
        if not os.access(inbox, os.W_OK):
            self._set_probe_error(
                "file",
                "E_FILE_INBOX_UNAVAILABLE",
                f"床旁投递目录不可写：{inbox}",
            )
            return
        # 目录里躺着的投递表缺列，现在就说——别等受理那一刻才发现。
        try:
            pending = sorted(inbox.iterdir())
        except OSError as exc:  # pragma: no cover - 目录权限异常
            self._set_probe_error("file", "E_FILE_INBOX_UNAVAILABLE", f"床旁投递目录读不出来：{exc}")
            return
        for path in pending:
            if path.suffix.lower() not in DELIVERY_SUFFIXES or not path.is_file():
                continue
            try:
                read_delivery_table(path)
            except IngestError as exc:
                self._set_probe_error(
                    "file",
                    exc.code,
                    f"{path.name}：{exc.message}",
                )
                return
        self._clear_probe_error("file")

    # -- 快照 -------------------------------------------------------------

    def active_channel(self) -> str | None:
        """当前该用哪条通道：首选可用就用首选，否则第一个可用的兜底。"""
        ordered: list[str] = []
        for kind in (self.primary, self.fallback):
            if kind in self.states and kind not in ordered:
                ordered.append(kind)
        for kind in self.states:
            if kind not in ordered:
                ordered.append(kind)
        for kind in ordered:
            state = self.states[kind]
            if state.configured and state.reachable and state.available:
                return kind
        return None

    def snapshot(self) -> dict[str, Any]:
        """通道状态快照（受理台错态面板与运行摘要共用一份）。"""
        return {
            "primary": self.primary,
            "fallback": self.fallback,
            "active": self.active_channel(),
            "checked_at": self._clock().isoformat(sep=" "),
            "channels": {k: v.to_dict() for k, v in self.states.items()},
            "notes": dict(self.notes),
            "labels": dict(CHANNEL_LABELS),
        }

    def degraded_channels(self) -> list[dict[str, Any]]:
        """眼下**真的有问题**的通道（配置齐了但探不通 / 取数失败过）。

        没配置的通道不算问题——那是「还没接」，界面应当显示「降级中」而不是
        报错，否则一台刚装好的机器会满屏红色，没人敢用。
        """
        problems: list[dict[str, Any]] = []
        for kind, state in self.states.items():
            if not state.configured:
                continue
            if state.reachable and state.failure_count == 0:
                continue
            problems.append(state.to_dict())
        return problems
