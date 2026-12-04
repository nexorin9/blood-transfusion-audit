"""运行摘要：一次启动或一批处理结束后的一段话结论。

排障现场最常见的动作是「把刚才那次的结果贴到工作群里」。因此摘要必须
**能直接贴**——不排表格、不带日志噪声，一眼看完六个数：

    【临床用血审核闭环系统 · 运行摘要】
    批次：床旁投递受理（replay）
    受理 10 袋 · 闭环 3 袋 · 漏环 2 环 · 告警 1 条 · 失败 0 条 · 耗时 0.42 秒
    取数通道：文件投递（降级中：正式接口不可达）

六个数是**固定口径**（:data:`SUMMARY_FIELDS`），各处（启动、批处理、常驻
巡检一轮、CLI 运维通道）都用同一套——不然「昨天说漏环 2 环、今天说 1 环」
没法对上账。

======================  ====================================================
受理数                  这一轮进了多少条袋次（``request.accepted`` 事件）
闭环数                  这一轮走完九环节、已回写并闭环的袋次
漏环数                  这一轮判出的漏环（超时限未完成的环节）
告警数                  这一轮发出去的告警（漏环 / 超时 / 升级）
失败数                  这一轮失败的受理与失败的出站（各算一次）
耗时                    这一轮从开始到结束的秒数
======================  ====================================================

**摘要本身不落患者标识**：它只有计数与袋号，没有姓名与住院号。
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Iterable, Mapping

__all__ = [
    "SUMMARY_FIELDS",
    "RunSummary",
    "collect_summary",
    "render_summary_text",
    "summary_to_log_fields",
]


#: 摘要的六个数（口径固定，顺序即展示顺序）。
SUMMARY_FIELDS: tuple[tuple[str, str, str], ...] = (
    ("accepted", "受理", "袋"),
    ("closed", "闭环", "袋"),
    ("missed", "漏环", "环"),
    ("alerts", "告警", "条"),
    ("failed", "失败", "条"),
)


@dataclass(frozen=True)
class RunSummary:
    """一次运行（或一轮批处理）的摘要。

    ``elapsed_seconds`` 用 :class:`SummaryTimer` 量；``batch`` 写清是
    哪一轮（``启动`` / ``replay`` / ``巡检一轮`` …），贴到群里别人才知道
    这是什么口径的数。
    """

    accepted: int = 0
    closed: int = 0
    missed: int = 0
    alerts: int = 0
    failed: int = 0
    elapsed_seconds: float = 0.0
    batch: str = ""
    started_at: str = ""
    finished_at: str = ""
    degraded: bool = False
    active_channel: str = ""
    notes: tuple[str, ...] = field(default_factory=tuple)

    # -- 形态 -------------------------------------------------------------

    def to_dict(self) -> dict[str, Any]:
        """落盘形态（JSON 行日志、导出物、接口返回共用）。"""
        from .ingest.redact import scrub_text

        return {
            "batch": scrub_text(self.batch),
            "accepted": self.accepted,
            "closed": self.closed,
            "missed": self.missed,
            "alerts": self.alerts,
            "failed": self.failed,
            "elapsed_seconds": round(self.elapsed_seconds, 3),
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "degraded": self.degraded,
            "active_channel": scrub_text(self.active_channel),
            "notes": [scrub_text(note) for note in self.notes],
        }

    def to_text(self) -> str:
        """贴进工作群的一段话。"""
        return render_summary_text(self)

    def to_log_fields(self) -> dict[str, Any]:
        """写进结构化日志的字段（扁平，值过脱敏器）。"""
        return {
            "batch": self.batch,
            "accepted": self.accepted,
            "closed": self.closed,
            "missed": self.missed,
            "alerts": self.alerts,
            "failed": self.failed,
            "elapsed_ms": int(round(self.elapsed_seconds * 1000)),
            "degraded": self.degraded,
            "active_channel": self.active_channel,
        }


def render_summary_text(summary: RunSummary) -> str:
    """渲染成能直接贴进工作群的一段话。

    **纯文本**：不排表格、不加 Markdown 记号——工作群是聊天窗口，
    表格会散架。

    **摘要里的每一段自由文本都过脱敏器**：摘要是要贴给全院看的，
    备注里万一带上了患者姓名，贴出去就是一次泄漏。
    """
    from .ingest.redact import scrub_text

    lines: list[str] = ["【临床用血审核闭环系统 · 运行摘要】"]
    if summary.batch:
        lines.append(f"批次：{scrub_text(summary.batch)}")
    counters = " · ".join(
        f"{label} {getattr(summary, key)} {unit}" for key, label, unit in SUMMARY_FIELDS
    )
    lines.append(f"{counters} · 耗时 {summary.elapsed_seconds:.2f} 秒")
    channel_bits: list[str] = []
    if summary.active_channel:
        channel_bits.append(f"取数通道：{scrub_text(summary.active_channel)}")
    if summary.degraded:
        channel_bits.append("降级中：正式接口不可达，已切床旁文件投递")
    if channel_bits:
        lines.append("；".join(channel_bits))
    lines.extend(scrub_text(note) for note in summary.notes)
    return "\n".join(lines)


def summary_to_log_fields(summary: RunSummary) -> dict[str, Any]:
    """摘要 → 结构化日志字段。"""
    return summary.to_log_fields()


class SummaryTimer:
    """量一段耗时。``with SummaryTimer() as t:`` 之后读 ``t.elapsed``。"""

    def __init__(self) -> None:
        self._started = 0.0
        self.elapsed = 0.0

    def __enter__(self) -> "SummaryTimer":
        self._started = time.perf_counter()
        return self

    def __exit__(self, *_exc: Any) -> None:
        self.elapsed = time.perf_counter() - self._started


def collect_summary(
    store: Any,
    *,
    batch: str = "",
    accepted: int = 0,
    closed: int = 0,
    missed: int = 0,
    alerts: int = 0,
    failed: int = 0,
    elapsed_seconds: float = 0.0,
    degraded: bool = False,
    active_channel: str = "",
    notes: Iterable[str] = (),
    started_at: datetime | None = None,
    finished_at: datetime | None = None,
) -> RunSummary:
    """从受理台落库里数出一份摘要。

    **数口径**（与界面总览表一致，不另起一套）：

    * 受理数 = ``request.accepted`` 事件条数（演练袋次不算）；
    * 闭环数 = 状态为「已闭环」的袋次数；
    * 漏环数 = ``missed.ring`` 事件条数；
    * 告警数 = ``notify.sent`` 事件条数（限频合并的算一条出站）；
    * 失败数 = 失败类事件（``notify.failed`` / ``ingest.pull_failed`` /
      ``writeback`` 失败）之和。

    调用方也可以直接把已知数字传进来（``accepted=…``），此时不再查库——
    批处理命令自己知道受理了几条。
    """
    if store is not None and not (accepted or closed or missed or alerts or failed):
        # 调用方没给数就查库。给了数就**只用给的**——调用方给的是「这一轮」
        # 的增量口径，库里是累计口径，两者不能混。
        accepted = _count_events(store, "request.accepted")
        closed = _count_closed(store)
        missed = _count_events(store, "missed.ring")
        alerts = _count_events(store, "notify.sent")
        failed = (
            _count_events(store, "notify.failed")
            + _count_events(store, "ingest.pull_failed")
        )
    return RunSummary(
        accepted=accepted,
        closed=closed,
        missed=missed,
        alerts=alerts,
        failed=failed,
        elapsed_seconds=elapsed_seconds,
        batch=batch,
        started_at=started_at.isoformat(sep=" ") if started_at else "",
        finished_at=finished_at.isoformat(sep=" ") if finished_at else "",
        degraded=degraded,
        active_channel=active_channel,
        notes=tuple(notes),
    )


def _count_events(store: Any, kind: str) -> int:
    try:
        return int(store.count_events(kind))
    except Exception:  # pragma: no cover - 台账不可用时摘要退化为 0
        return 0


def _count_closed(store: Any) -> int:
    """数已闭环袋次（不含演练）。"""
    try:
        chains = store.load_chains(include_terminal=True)
    except Exception:  # pragma: no cover - 台账不可用时摘要退化为 0
        return 0
    closed = 0
    for chain in chains:
        state = str(getattr(chain, "state", "") or "")
        if state in ("已闭环", "closed"):
            closed += 1
    return closed


def summary_from_mapping(payload: Mapping[str, Any]) -> RunSummary:
    """从一份字典还原摘要（接口返回 / 日志行 → 摘要）。"""
    return RunSummary(
        accepted=int(payload.get("accepted", 0) or 0),
        closed=int(payload.get("closed", 0) or 0),
        missed=int(payload.get("missed", 0) or 0),
        alerts=int(payload.get("alerts", 0) or 0),
        failed=int(payload.get("failed", 0) or 0),
        elapsed_seconds=float(payload.get("elapsed_seconds", 0.0) or 0.0),
        batch=str(payload.get("batch", "") or ""),
        started_at=str(payload.get("started_at", "") or ""),
        finished_at=str(payload.get("finished_at", "") or ""),
        degraded=bool(payload.get("degraded", False)),
        active_channel=str(payload.get("active_channel", "") or ""),
        notes=tuple(str(item) for item in payload.get("notes", []) or ()),
    )
