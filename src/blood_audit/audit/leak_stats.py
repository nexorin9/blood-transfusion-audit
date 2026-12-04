"""漏环统计口径：底稿上「这个月漏在哪、算谁头上」的那几个数。

审核岗每月要把一份底稿交给医务科，底稿上除了每袋的九环节时间线，还得回答
三个问题：

* **漏在哪**——按环节看，哪一环最容易漏；
* **算谁头上**——按责任科室看，超时集中在哪个科室；
* **漏了多久**——超时的时长分布，决定催办优先级。

口径一句话，写在底稿上，也写在这里：

    **只取已闭环链与已超时链。** 在途未超时的挂起链既不计入漏环，也不计入
    分母——它还没到判的时候。把它算成「没漏」是粉饰，把它算成「漏了」是冤枉。

已作废的袋次（误发作废、撤销未发血的申请）与演练记录**不参与**本次统计：
它们不是真实用血单，混进来底稿就废了。

**统计只按科室与环节聚合**：不出现袋号，也不出现患者标识。底稿的统计段是
给科主任看的分布，不是点名册。

**数从哪儿来**：与受理台日常告警同一把尺子（:func:`blood_audit.chain.deadline.
evaluate_missed`），但**已闭环的链也补判一次**——链闭环了没人可催，但
「这一环做晚了」是审核底稿必须写进去的事实。补判只在底稿口径下进行，
不改变链状态、不改运行时告警。

**留痕**：每次统计往链上事件链写一条 ``chain.leak.audited``（只增不改），
记这条链在底稿口径下漏了哪几环。底稿上印出来的数，随时可以从事件链
**重算**出来——数与账对得上，才是底稿。
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Iterable, Sequence

from ..chain.deadline import MissedStage, evaluate_missed
from ..chain.machine import StageConfig, load_stage_config
from ..drill_scope import is_drill_record
from ..models import BagChain, EventRecord

__all__ = [
    "LEAK_AUDIT_EVENT_KIND",
    "OVERDUE_BUCKETS",
    "SCOPE_NOTE",
    "LeakStatistics",
    "StatBucket",
    "audit_missed_stages",
    "compute_leak_statistics",
    "partition_chains",
    "record_leak_audit",
    "tally_leak_events",
]


#: 统计口径说明（印在底稿上，评审时对着看）。
SCOPE_NOTE = (
    "统计口径：只取已闭环链与已超时链；在途未超时的挂起链既不计入漏环，"
    "也不计入分母（还没到判的时候）。已作废与演练记录不参与本次统计。"
)

#: 审核口径的漏环留痕事件（链上事件链，只增不改）。
LEAK_AUDIT_EVENT_KIND = "chain.leak.audited"

#: 超时时长分档（下界含、上界含；最后一档上界为空表示不限）。
OVERDUE_BUCKETS: tuple[tuple[int, int | None, str], ...] = (
    (0, 15, "≤15 分钟"),
    (16, 60, "16–60 分钟"),
    (61, 240, "61–240 分钟"),
    (241, None, "＞240 分钟"),
)

#: 责任科室留空时的占位（找不到归属不等于没人负责，但底稿上得有个说法）。
UNKNOWN_DEPT = "未归属科室"


def _overdue_bucket(minutes: int) -> str:
    """超时时长落在哪一档。"""
    for low, high, label in OVERDUE_BUCKETS:
        if minutes >= low and (high is None or minutes <= high):
            return label
    return OVERDUE_BUCKETS[-1][2]


# ---------------------------------------------------------------------------
# 统计对象
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class StatBucket:
    """统计里的一格：某个环节 / 科室 / 时长档上的次数与占比。"""

    label: str
    count: int
    share: float = 0.0
    detail: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "label": self.label,
            "count": self.count,
            "share": round(self.share, 4),
            "detail": self.detail,
        }


@dataclass(frozen=True)
class LeakStatistics:
    """漏环统计：总数 + 分布 + 口径说明。

    **只含聚合结果**：没有袋号，没有患者标识。``scoped_chains`` 与
    ``pending_chains`` 说明分母怎么来的（范围内几条、挂起几条不算）。
    """

    scoped_chains: int = 0
    pending_chains: int = 0
    missed_total: int = 0
    emergency: int = 0
    regular: int = 0
    late_completion: int = 0
    still_open: int = 0
    by_stage: tuple[StatBucket, ...] = ()
    by_dept: tuple[StatBucket, ...] = ()
    overdue: tuple[StatBucket, ...] = ()
    scope_note: str = SCOPE_NOTE
    config_version: str = ""

    @property
    def clean(self) -> bool:
        """范围内一条链都没漏。"""
        return self.missed_total == 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "scoped_chains": self.scoped_chains,
            "pending_chains": self.pending_chains,
            "missed_total": self.missed_total,
            "emergency": self.emergency,
            "regular": self.regular,
            "late_completion": self.late_completion,
            "still_open": self.still_open,
            "by_stage": [item.to_dict() for item in self.by_stage],
            "by_dept": [item.to_dict() for item in self.by_dept],
            "overdue": [item.to_dict() for item in self.overdue],
            "scope_note": self.scope_note,
            "config_version": self.config_version,
        }


# ---------------------------------------------------------------------------
# 判定与分区
# ---------------------------------------------------------------------------


def audit_missed_stages(
    chain: BagChain,
    config: StageConfig,
    *,
    now: datetime | None = None,
) -> list[MissedStage]:
    """底稿口径下这条链漏了哪几环。

    与受理台告警同一把尺子（:func:`evaluate_missed`），区别只有一处：
    **已闭环的链也补判**——链闭环了没人可催，但「这一环做晚了」是底稿必须
    写进去的事实。已作废的链仍然不判（不是真实用血单）。

    补判只读不改：不写运行时告警、不动链状态。
    """
    return evaluate_missed(chain, config, now=now, include_closed=True)


def partition_chains(
    chains: Sequence[BagChain],
    config: StageConfig,
    *,
    now: datetime | None = None,
    include_drill: bool = False,
) -> tuple[list[tuple[BagChain, list[MissedStage]]], list[BagChain], list[BagChain]]:
    """把链分成三份。

    返回 ``(参与统计的链与其漏环, 在途挂起的链, 不参与统计的链)``：

    * **参与统计**：已闭环的链，或已经有超时段落的链；
    * **在途挂起**：还在链上、还没超时的链——不算漏环，也不进分母；
    * **不参与**：已作废、演练、还没进链的（连环节节点都没有）。
    """
    scoped: list[tuple[BagChain, list[MissedStage]]] = []
    pending: list[BagChain] = []
    excluded: list[BagChain] = []
    for chain in chains:
        if not include_drill and is_drill_record(
            {"bag_no": chain.bag_no, "source_kind": chain.source_kind}
        ):
            excluded.append(chain)
            continue
        if chain.state.value == "已作废":
            excluded.append(chain)
            continue
        if not chain.stages:
            excluded.append(chain)
            continue
        missed = audit_missed_stages(chain, config, now=now)
        if chain.state.value == "已闭环" or missed:
            scoped.append((chain, missed))
        else:
            pending.append(chain)
    return scoped, pending, excluded


def _stage_order(config: StageConfig) -> dict[str, int]:
    return {spec.stage: spec.seq for spec in config.stages}


def _buckets(
    counts: dict[str, int],
    total: int,
    *,
    order: dict[str, int] | None = None,
    details: dict[str, str] | None = None,
) -> tuple[StatBucket, ...]:
    """把计数变成带占比的分档（次数降序，同次数按环节序号 / 名称排）。"""

    def sort_key(item: tuple[str, int]) -> tuple[int, int, str]:
        label, count = item
        rank = order.get(label, 99) if order else 99
        return (-count, rank, label)

    rows: list[StatBucket] = []
    for label, count in sorted(counts.items(), key=sort_key):
        share = (count / total) if total else 0.0
        rows.append(
            StatBucket(
                label=label,
                count=count,
                share=share,
                detail=(details or {}).get(label, ""),
            )
        )
    return tuple(rows)


def compute_leak_statistics(
    chains: Sequence[BagChain],
    config: StageConfig,
    *,
    now: datetime | None = None,
    include_drill: bool = False,
) -> LeakStatistics:
    """算这次的漏环统计。

    **纯函数**：只读，不写事件链、不改链状态。留痕由
    :func:`record_leak_audit` 单独做（写与算分开，便于复核）。
    """
    scoped, pending, _excluded = partition_chains(
        chains, config, now=now, include_drill=include_drill
    )
    stage_counts: dict[str, int] = {}
    dept_counts: dict[str, int] = {}
    bucket_counts: dict[str, int] = {}
    stage_emergency: dict[str, int] = {}
    total = 0
    emergency = 0
    still_open = 0
    late = 0

    for _chain, missed in scoped:
        for item in missed:
            total += 1
            stage_counts[item.stage] = stage_counts.get(item.stage, 0) + 1
            dept = item.dept.strip() or UNKNOWN_DEPT
            dept_counts[dept] = dept_counts.get(dept, 0) + 1
            bucket = _overdue_bucket(item.overdue_minutes)
            bucket_counts[bucket] = bucket_counts.get(bucket, 0) + 1
            if item.emergency:
                emergency += 1
                stage_emergency[item.stage] = stage_emergency.get(item.stage, 0) + 1
            if item.still_open:
                still_open += 1
            else:
                late += 1

    # 时长分档按固定档序排（不按次数——档位本身有先后含义）
    bucket_rows: list[StatBucket] = []
    for _low, _high, label in OVERDUE_BUCKETS:
        count = bucket_counts.get(label, 0)
        bucket_rows.append(
            StatBucket(
                label=label,
                count=count,
                share=(count / total) if total else 0.0,
            )
        )

    stage_details = {
        label: (f"其中急救 {stage_emergency[label]} 条" if stage_emergency.get(label) else "")
        for label in stage_counts
    }

    return LeakStatistics(
        scoped_chains=len(scoped),
        pending_chains=len(pending),
        missed_total=total,
        emergency=emergency,
        regular=total - emergency,
        late_completion=late,
        still_open=still_open,
        by_stage=_buckets(
            stage_counts, total, order=_stage_order(config), details=stage_details
        ),
        by_dept=_buckets(dept_counts, total),
        overdue=tuple(bucket_rows),
        scope_note=SCOPE_NOTE,
        config_version=config.version,
    )


# ---------------------------------------------------------------------------
# 留痕与重算
# ---------------------------------------------------------------------------


def _missed_payload(item: MissedStage) -> dict[str, Any]:
    """一条漏环的留痕内容。**只存坐标与数字，不存原始值。**"""
    return {
        "seq": item.seq,
        "stage": item.stage,
        "dept": item.dept,
        "overdue_minutes": item.overdue_minutes,
        "deadline_minutes": item.deadline_minutes,
        "still_open": item.still_open,
        "late_completion": item.late_completion,
        "emergency": item.emergency,
        "role": item.role,
        "due_at": item.due_at.isoformat(sep=" ") if item.due_at else "",
        "completed_at": (
            item.completed_at.isoformat(sep=" ") if item.completed_at else ""
        ),
        "config_version": item.config_version,
    }


def record_leak_audit(
    chains: Sequence[BagChain],
    config: StageConfig,
    *,
    now: datetime | None = None,
    subject: str = "审核底稿",
) -> int:
    """把本次统计口径写进链上事件链（只增不改），返回写入条数。

    每条参与统计或在途挂起的链写一条 ``chain.leak.audited``：里面是这条链
    在底稿口径下的结论（参与统计没参与、漏了哪几环、每环超时多久）。

    **同一袋多次导出就多条**：事件链只增不改，最新一条为准——底稿上印的
    数，随时能从事件链重算出来。
    """
    moment = now or datetime.now()
    scoped, pending, _excluded = partition_chains(
        chains, config, now=moment, include_drill=True
    )
    written = 0
    for chain, missed in scoped:
        _append_audit_event(chain, config, moment, subject, True, missed)
        written += 1
    for chain in pending:
        _append_audit_event(chain, config, moment, subject, False, [])
        written += 1
    return written


def _append_audit_event(
    chain: BagChain,
    config: StageConfig,
    at: datetime,
    subject: str,
    scoped: bool,
    missed: Sequence[MissedStage],
) -> EventRecord:
    payload = {
        "scoped": scoped,
        "chain_state": chain.state.value,
        "config_version": config.version,
        "missed": [_missed_payload(item) for item in missed],
    }
    digest = hashlib.sha256(
        json.dumps(payload, ensure_ascii=False, sort_keys=True, default=str).encode(
            "utf-8"
        )
    ).hexdigest()[:16]
    record = EventRecord(
        seq=len(chain.events) + 1,
        kind=LEAK_AUDIT_EVENT_KIND,
        bag_no=chain.bag_no,
        at=at,
        subject=subject,
        source_hash=digest,
        field_path=f"stages.yaml#{config.version}",
        detail=payload,
    )
    chain.add_event(record)
    return record


def _latest_audit_events(chains: Iterable[BagChain]) -> dict[str, EventRecord]:
    """每条链**最新一条**审核留痕。"""
    latest: dict[str, EventRecord] = {}
    for chain in chains:
        best: EventRecord | None = None
        for event in chain.events:
            if event.kind != LEAK_AUDIT_EVENT_KIND:
                continue
            if best is None or event.seq > best.seq:
                best = event
        if best is not None:
            latest[chain.bag_no] = best
    return latest


def tally_leak_events(
    chains: Sequence[BagChain],
    config: StageConfig | None = None,
) -> LeakStatistics:
    """**从事件链重算**统计：不再判定，只读已留痕的口径。

    这是底稿数字的「另一条路」——审核人拿到底稿，可以拿事件链自己核一遍，
    编排层也用它在测试里对拍（底稿上印的数必须与事件链重算的数一致）。
    """
    cfg = config or load_stage_config()
    latest = _latest_audit_events(chains)
    stage_counts: dict[str, int] = {}
    dept_counts: dict[str, int] = {}
    bucket_counts: dict[str, int] = {}
    stage_emergency: dict[str, int] = {}
    total = 0
    emergency = 0
    still_open = 0
    late = 0
    scoped_chains = 0
    pending_chains = 0

    for record in latest.values():
        detail = record.detail or {}
        missed = list(detail.get("missed") or [])
        if detail.get("scoped"):
            scoped_chains += 1
        else:
            pending_chains += 1
        for item in missed:
            if not isinstance(item, dict):
                continue
            total += 1
            stage = str(item.get("stage") or "")
            dept = str(item.get("dept") or "").strip() or UNKNOWN_DEPT
            stage_counts[stage] = stage_counts.get(stage, 0) + 1
            dept_counts[dept] = dept_counts.get(dept, 0) + 1
            minutes = int(item.get("overdue_minutes") or 0)
            bucket = _overdue_bucket(minutes)
            bucket_counts[bucket] = bucket_counts.get(bucket, 0) + 1
            if item.get("emergency"):
                emergency += 1
                stage_emergency[stage] = stage_emergency.get(stage, 0) + 1
            if item.get("still_open"):
                still_open += 1
            else:
                late += 1

    bucket_rows: list[StatBucket] = []
    for _low, _high, label in OVERDUE_BUCKETS:
        count = bucket_counts.get(label, 0)
        bucket_rows.append(
            StatBucket(
                label=label,
                count=count,
                share=(count / total) if total else 0.0,
            )
        )

    stage_details = {
        label: (f"其中急救 {stage_emergency[label]} 条" if stage_emergency.get(label) else "")
        for label in stage_counts
    }

    return LeakStatistics(
        scoped_chains=scoped_chains,
        pending_chains=pending_chains,
        missed_total=total,
        emergency=emergency,
        regular=total - emergency,
        late_completion=late,
        still_open=still_open,
        by_stage=_buckets(
            stage_counts, total, order=_stage_order(cfg), details=stage_details
        ),
        by_dept=_buckets(dept_counts, total),
        overdue=tuple(bucket_rows),
        scope_note=SCOPE_NOTE,
        config_version=cfg.version,
    )
