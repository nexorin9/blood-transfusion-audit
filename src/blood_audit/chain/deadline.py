"""时限判定与漏环归属内核：还剩多久、超了算谁的。

「漏环」是本产品要消灭的对象，所以这一层单独做厚：

* **剩余时间**：按环节配置的时限算。时限在节点落下的那一刻就定死
  （``due_at`` 存在节点上），**跨班不重置**——交接的是责任，不是时限；
  交班不重置时限，否则一个夜班能把所有超时都躲过去。
* **超时判定**：一个环节算不算超了时，看的是**它什么时候真正做完**——
  已经过去的环节，完成时刻就是下一个环节落下的那一刻；还在链上的环节，
  完成时刻是「还没有」。完成时刻晚于 ``due_at`` 即判漏环。
  漏环记录带环节、责任科室、责任人工号、已超时时长与**时限依据
  （配置版本）**——事后能复核「当时按哪一版口径判的」。
* **责任归属**：按环节配置的责任岗位解析到科室与当班人工号；找不到人时
  **归属到科室并注明人未定**，不猜人、不把锅甩给一个查无此人的工号。
  已经完成的环节按**当时记在节点上的**责任方归属——上一周完成的环节，
  不该让今天当班的人背锅；还在链上的环节按**此刻当班的人**归属——
  现在该催谁就报谁。
* **多环节同时超时**：按环节序号**依次**判，不合并成一条——两个科室各漏
  一环，就是两条漏环、两个责任科室。
* **急救袋次**：时限取缩短后的（急救优先队列 Task 39 是这一口径的权威
  来源，本模块只消费配置里的缺省值）；急救袋次的超时**照样计入统计**，
  但单列出来，便于事后看急救通道本身有没有堵。

本模块只回答「超时没有、算谁的」，**不自动补环节、不替人签字**。
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Callable

from ..models import BagChain, EventRecord, ResponsibleParty, StageNode
from .machine import StageConfig, StageSpec

__all__ = [
    "MISSED_EVENT_KIND",
    "DeadlineSnapshot",
    "MissedStage",
    "MissedStats",
    "MissedVerdict",
    "attribute",
    "completed_at_for",
    "deadline_seconds",
    "describe_missed",
    "duty_resolver",
    "effective_config",
    "evaluate_missed",
    "judge_missed",
    "remaining_seconds",
    "snapshot",
    "summarize",
]

#: 漏环在**链上事件链**里的事件类型（只增不改）
MISSED_EVENT_KIND = "chain.missed.detected"

#: 责任方解析钩子：签名 ``(chain, spec) -> ResponsibleParty | None``。
#: 值班表与兜底路由接入后由它给出当班人；本模块在钩子缺席时只归属到科室。
Resolver = Callable[[BagChain, StageSpec], ResponsibleParty | None]


@dataclass(frozen=True)
class DeadlineSnapshot:
    """一个环节的时限快照（不改动链，只回答「还剩多久」）。"""

    seq: int
    stage: str
    state: str
    due_at: datetime | None
    deadline_minutes: int
    config_version: str
    emergency: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "seq": self.seq,
            "stage": self.stage,
            "state": self.state,
            "due_at": self.due_at.isoformat(sep=" ") if self.due_at else None,
            "deadline_minutes": self.deadline_minutes,
            "config_version": self.config_version,
            "emergency": self.emergency,
        }


@dataclass(frozen=True)
class MissedStage:
    """一条漏环：哪个环节、超了多久、算谁头上。

    ``staff_id`` 为空表示**人未定**（当班人查不到），此时归属只到科室——
    责任到科室仍然成立，锅不能因为找不到人就消失。

    两种漏环分开标：

    * ``still_open=True`` —— 这一环**还在链上**，到期了还没回传（当前环节）；
    * ``late_completion=True`` —— 这一环**已经做完**，但做完的时刻晚于时限。
    """

    bag_no: str
    seq: int
    stage: str
    dept: str
    staff_id: str
    due_at: datetime
    overdue_seconds: int
    deadline_minutes: int
    config_version: str
    emergency: bool = False
    source_anchor: str = ""
    role: str = ""
    still_open: bool = False
    late_completion: bool = False
    completed_at: datetime | None = None

    @property
    def staff_unassigned(self) -> bool:
        return not self.staff_id.strip()

    @property
    def overdue_minutes(self) -> int:
        return self.overdue_seconds // 60

    def to_dict(self) -> dict[str, Any]:
        return {
            "bag_no": self.bag_no,
            "seq": self.seq,
            "stage": self.stage,
            "dept": self.dept,
            "staff_id": self.staff_id,
            "staff_unassigned": self.staff_unassigned,
            "due_at": self.due_at.isoformat(sep=" "),
            "completed_at": self.completed_at.isoformat(sep=" ")
            if self.completed_at
            else None,
            "overdue_seconds": self.overdue_seconds,
            "overdue_minutes": self.overdue_minutes,
            "deadline_minutes": self.deadline_minutes,
            "config_version": self.config_version,
            "emergency": self.emergency,
            "role": self.role,
            "still_open": self.still_open,
            "late_completion": self.late_completion,
            "source_anchor": self.source_anchor,
        }


@dataclass(frozen=True)
class MissedStats:
    """漏环统计：总数 + **急救单列** + 按科室 / 环节分桶。

    急救袋次的超时**照样计入总数**（不能因为是急救就不算数），但**单列**
    出来——急救通道堵没堵，是两回事，混在一个数里看不出来。
    """

    total: int = 0
    emergency: int = 0
    regular: int = 0
    staff_unassigned: int = 0
    still_open: int = 0
    late_completion: int = 0
    max_overdue_seconds: int = 0
    by_dept: dict[str, int] = field(default_factory=dict)
    by_stage: dict[str, int] = field(default_factory=dict)

    @property
    def emergency_rate(self) -> float:
        """急救袋次在漏环里的占比（没有漏环时为 0，不是 NaN）。"""
        if self.total <= 0:
            return 0.0
        return self.emergency / self.total

    def to_dict(self) -> dict[str, Any]:
        return {
            "total": self.total,
            "emergency": self.emergency,
            "regular": self.regular,
            "emergency_rate": round(self.emergency_rate, 4),
            "staff_unassigned": self.staff_unassigned,
            "still_open": self.still_open,
            "late_completion": self.late_completion,
            "max_overdue_seconds": self.max_overdue_seconds,
            "max_overdue_minutes": self.max_overdue_seconds // 60,
            "by_dept": dict(self.by_dept),
            "by_stage": dict(self.by_stage),
        }


@dataclass(frozen=True)
class MissedVerdict:
    """漏环判定内核的一次结论。"""

    bag_no: str
    config_version: str
    missed: tuple[MissedStage, ...] = ()
    stats: MissedStats = field(default_factory=MissedStats)
    emitted: tuple[EventRecord, ...] = ()

    @property
    def overdue(self) -> bool:
        return bool(self.missed)

    @property
    def emergency(self) -> bool:
        """这条袋次是不是急救袋次。"""
        return any(item.emergency for item in self.missed)

    def to_dict(self) -> dict[str, Any]:
        return {
            "bag_no": self.bag_no,
            "config_version": self.config_version,
            "overdue": self.overdue,
            "missed": [item.to_dict() for item in self.missed],
            "stats": self.stats.to_dict(),
            "emitted": len(self.emitted),
        }


def remaining_seconds(node: StageNode, now: datetime) -> int:
    """还剩多少秒。负数表示已经超时。

    **只看节点上落下的 ``due_at``**，不按当前时间重算——时限不因查看的时刻
    或跨班而改变。
    """
    if node.due_at is None:
        return 0
    return int((node.due_at - now).total_seconds())


def deadline_seconds(chain: BagChain, spec: StageSpec) -> int:
    """这一环的时限有多长（秒）。急救袋次取缩短后的时限。

    这是**时限的唯一算法**——认领租约的时长（第七条任务）按它取，两把尺子
    一致：环节多久要走完，租约就多久不续就回收。
    """
    minutes = (
        spec.emergency_deadline_minutes
        if chain.request.emergency
        else spec.deadline_minutes
    )
    return max(0, int(minutes) * 60)


def effective_config(
    chain: BagChain,
    config: StageConfig,
    registry: Any | None = None,
) -> StageConfig:
    """这条链按哪一版环节配置判时限。

    在途链按**受理时快照**的配置版本判定——院里改配置、升版本号，不影响
    已经在跑的链。注册表里找不到快照版本时退回当前版本，并把实际生效的
    版本号照实写进漏环记录，不假装还是老口径。
    """
    if registry is None:
        return config
    snapshot = str((chain.fields or {}).get("config_version") or "").strip()
    if not snapshot:
        return config
    resolved = registry.by_version(snapshot)
    return resolved if resolved is not None else config


def completed_at_for(chain: BagChain, index: int) -> datetime | None:
    """第 ``index`` 个环节**真正做完**的时刻。

    * 已经过去的环节：做完的时刻 = **下一个环节落下的那一刻**（下一个环节
      出现，说明这一环的记录已经在链上了）；
    * 还在链上的环节（最后一个）：**还没有做完**，返回 ``None``。
    """
    nodes = chain.stages
    if index < 0 or index >= len(nodes):
        return None
    if index + 1 < len(nodes):
        nxt = nodes[index + 1]
        return nxt.started_at or nxt.ended_at
    return None


def snapshot(
    chain: BagChain,
    node: StageNode,
    config: StageConfig,
) -> DeadlineSnapshot:
    """给一个环节节点拍一张时限快照。"""
    spec = config.by_seq(node.seq)
    deadline = deadline_seconds(chain, spec) // 60
    return DeadlineSnapshot(
        seq=node.seq,
        stage=node.stage,
        state=node.state.value,
        due_at=node.due_at,
        deadline_minutes=deadline,
        config_version=config.version,
        emergency=chain.request.emergency,
    )


def attribute(
    chain: BagChain,
    spec: StageSpec,
    *,
    resolver: Resolver | None = None,
    node: StageNode | None = None,
) -> tuple[str, str]:
    """解析这一环的责任归属：``(科室, 工号)``。

    找不到当班人时返回的工号是**空串**——调用方据此写「人未定」。

    * ``node`` 给的是这一环**当时记下的**责任方（最准）；
    * ``resolver`` 给的是**此刻当班的人**——只对还在链上的环节有意义。
    """
    dept = spec.resolve_dept(chain)
    staff_id = ""
    if node is not None and node.responsible is not None:
        dept = node.responsible.dept or dept
        staff_id = node.responsible.staff_id
    if resolver is not None:
        resolved = resolver(chain, spec)
        if resolved is not None:
            dept = resolved.dept or dept
            staff_id = resolved.staff_id or staff_id
    if not dept:
        last = chain.stages[-1] if chain.stages else None
        if last is not None and last.responsible is not None:
            dept = last.responsible.dept
            staff_id = staff_id or last.responsible.staff_id
    return dept, staff_id


def duty_resolver(duty_table: Any, *, at: datetime | None = None) -> Resolver:
    """把值班表接到漏环归属上：按环节配置的责任科室与责任岗位解析当班人。

    值班表缺席、科室没排班、或此刻无人在岗时，返回 ``None``——调用方据此
    归属到科室并注明**人未定**，**不猜人**。
    """
    moment = at

    def resolve(chain: BagChain, spec: StageSpec) -> ResponsibleParty | None:
        dept = spec.resolve_dept(chain)
        if not dept or not spec.role:
            return None
        when = moment or datetime.now()
        try:
            resolution = duty_table.resolve(dept, spec.role, when)
        except Exception:  # pragma: no cover - 值班表异常由装载期挡住
            return None
        if not resolution.on_duty or not resolution.staff_id.strip():
            return None
        return ResponsibleParty(
            staff_id=resolution.staff_id,
            dept=dept,
            shift=resolution.shift,
        )

    return resolve


def evaluate_missed(
    chain: BagChain,
    config: StageConfig,
    *,
    now: datetime | None = None,
    resolver: Resolver | None = None,
    registry: Any | None = None,
    include_closed: bool = False,
) -> list[MissedStage]:
    """判定一条链上所有超时的环节。

    * 只看**当前还开着**的环节（未闭环、已作废的链不再判漏环）；
    * 一个环节**什么时候做完**说了算：已经过去的环节按下一个环节落下的
      那一刻算，**还在链上的环节**按「现在还没做完」算——完成时刻晚于
      ``due_at`` 就是超了时；
    * 同一袋次多个环节同时超时 → **按环节序号依次**返回，**不合并**；
    * 急救袋次照样计入，只是单列（``emergency=True``）。

    判定口径与 :func:`judge_missed` 一致；本函数是**纯函数**（不写事件链），
    :func:`judge_missed` 在它之上补「判完留痕」。

    ``include_closed=True`` 时**已闭环的链也补判一次**：链闭环了没人可催，
    但「这一环做晚了」是月度审核底稿必须写进去的事实。补判只读不改——不写
    运行时告警、不动链状态（审核统计口径见
    :mod:`blood_audit.audit.leak_stats`）。已作废的链任何情况下都不判。
    """
    moment = now or datetime.now()
    if chain.state.value == "已作废":
        return []
    if chain.state.value == "已闭环" and not include_closed:
        return []
    cfg = effective_config(chain, config, registry)
    nodes = chain.stages
    missed: list[MissedStage] = []
    for index, node in enumerate(nodes):
        if node.due_at is None:
            continue
        if node.state.value in {"已闭环", "已作废"}:
            continue
        completed_at = completed_at_for(chain, index)
        if completed_at is None:
            # 还在链上的环节：到期还没回传
            if moment <= node.due_at:
                continue
            overdue = int((moment - node.due_at).total_seconds())
            still_open = True
        else:
            # 已经过去的环节：做完的时刻晚于时限才算超时完成
            if completed_at <= node.due_at:
                continue
            overdue = int((completed_at - node.due_at).total_seconds())
            still_open = False
        try:
            spec = cfg.by_seq(node.seq)
        except Exception:  # pragma: no cover - 配置与链不同步时的护栏
            continue
        # 还在链上的环节按**此刻当班的人**归属；已经做完的环节按**当时记在
        # 节点上的**责任方归属——上一周做完的环节不该让今天当班的人背锅。
        dept, staff_id = attribute(
            chain,
            spec,
            resolver=resolver if still_open else None,
            node=node,
        )
        missed.append(
            MissedStage(
                bag_no=chain.bag_no,
                seq=node.seq,
                stage=node.stage,
                dept=dept,
                staff_id=staff_id,
                due_at=node.due_at,
                overdue_seconds=overdue,
                deadline_minutes=_applied_deadline_minutes(chain, node, spec),
                config_version=cfg.version,
                emergency=chain.request.emergency,
                source_anchor=node.source_anchor,
                role=spec.role,
                still_open=still_open,
                late_completion=not still_open,
                completed_at=completed_at,
            )
        )
    missed.sort(key=lambda item: item.seq)
    return missed


def summarize(missed: list[MissedStage]) -> MissedStats:
    """把漏环列表汇成统计口径：总数 + 急救单列 + 按科室 / 环节分桶。"""
    by_dept: dict[str, int] = {}
    by_stage: dict[str, int] = {}
    emergency = 0
    unassigned = 0
    still_open = 0
    late = 0
    worst = 0
    for item in missed:
        by_dept[item.dept] = by_dept.get(item.dept, 0) + 1
        by_stage[item.stage] = by_stage.get(item.stage, 0) + 1
        if item.emergency:
            emergency += 1
        if item.staff_unassigned:
            unassigned += 1
        if item.still_open:
            still_open += 1
        else:
            late += 1
        worst = max(worst, item.overdue_seconds)
    total = len(missed)
    return MissedStats(
        total=total,
        emergency=emergency,
        regular=total - emergency,
        staff_unassigned=unassigned,
        still_open=still_open,
        late_completion=late,
        max_overdue_seconds=worst,
        by_dept=by_dept,
        by_stage=by_stage,
    )


def judge_missed(
    chain: BagChain,
    config: StageConfig,
    *,
    now: datetime | None = None,
    resolver: Resolver | None = None,
    registry: Any | None = None,
    subject: str = "",
    emit: bool = True,
) -> MissedVerdict:
    """漏环判定内核：**判了还得留痕**。

    判完超时的环节，往链上事件链里追加一条 ``chain.missed.detected``——
    带环节、责任科室、责任人工号、已超时时长与时限依据（配置版本）。事件链
    **只增不改**，同一条链的同一环节**只判一次**（重复巡检不会刷屏）。

    返回的 :class:`MissedVerdict` 里带着本次**新写入**的事件，调用方据此
    转成回流事件（``missed.ring``）推给受理台。
    """
    moment = now or datetime.now()
    cfg = effective_config(chain, config, registry)
    missed = evaluate_missed(chain, cfg, now=moment, resolver=resolver)
    emitted: list[EventRecord] = []
    if emit:
        already = _emitted_seqs(chain)
        for item in missed:
            if item.seq in already:
                continue
            emitted.append(_append_missed_event(chain, item, at=moment, subject=subject))
    return MissedVerdict(
        bag_no=chain.bag_no,
        config_version=cfg.version,
        missed=tuple(missed),
        stats=summarize(missed),
        emitted=tuple(emitted),
    )


def describe_missed(item: MissedStage) -> str:
    """把漏环渲染成一句能直接发到责任科室的话。"""
    who = (
        f"{item.dept}·{item.staff_id}"
        if item.staff_id.strip()
        else f"{item.dept}（当班人未定）"
    )
    emergency = "（急救袋次）" if item.emergency else ""
    if item.still_open:
        what = f"{item.stage}{emergency}到期未回传，已超时限 {item.overdue_minutes} 分钟"
    else:
        what = (
            f"{item.stage}{emergency}完成时已超时限 {item.overdue_minutes} 分钟"
            f"（完成于 {item.completed_at:%Y-%m-%d %H:%M}）"
            if item.completed_at
            else f"{item.stage}{emergency}完成时已超时限 {item.overdue_minutes} 分钟"
        )
    return f"{what}，责任方 {who}；时限依据 {item.config_version}"


# ---------------------------------------------------------------------------
# 内部件
# ---------------------------------------------------------------------------


def _applied_deadline_minutes(
    chain: BagChain,
    node: StageNode,
    spec: StageSpec,
) -> int:
    """这一环**实际生效**的时限（分钟）。

    取节点上落下的那把尺子（``due_at - started_at``）——那是当时真正用的
    时限。配置改了也不重算：记录里写的是「当时按哪一把尺子量的」。
    节点上没有起点（极旧的历史数据）时才退回配置里的缺省值。
    """
    if node.due_at is not None and node.started_at is not None:
        return max(0, int((node.due_at - node.started_at).total_seconds()) // 60)
    return deadline_seconds(chain, spec) // 60


def _emitted_seqs(chain: BagChain) -> set[int]:
    """这条链上**已经**判过的环节序号。

    判过就不再判第二次——常驻巡检每分钟跑一次，不去重的话一条链的告警会
    按分钟刷屏，值班的人干脆就不看了。
    """
    seen: set[int] = set()
    for event in chain.events:
        if event.kind != MISSED_EVENT_KIND:
            continue
        seq = (event.detail or {}).get("seq")
        if isinstance(seq, int):
            seen.add(seq)
    return seen


def _append_missed_event(
    chain: BagChain,
    item: MissedStage,
    *,
    at: datetime,
    subject: str,
) -> EventRecord:
    """往链上事件链追加一条漏环记录（只增不改）。"""
    payload = item.to_dict()
    payload["at"] = at.isoformat(sep=" ")
    payload["reason"] = describe_missed(item)
    digest = hashlib.sha256(
        json.dumps(payload, ensure_ascii=False, sort_keys=True, default=str).encode(
            "utf-8"
        )
    ).hexdigest()[:16]
    record = EventRecord(
        seq=len(chain.events) + 1,
        kind=MISSED_EVENT_KIND,
        bag_no=chain.bag_no,
        at=at,
        subject=subject or item.staff_id,
        source_hash=digest,
        field_path=item.source_anchor,
        detail=payload,
    )
    chain.add_event(record)
    return record
