"""M4 两条旁路：作废分支与不良反应分支。

九环主线之外，链上只开两条旁路，两条都是临床上真实会发生的事：

* **作废分支**：撤销未发血的申请、误发袋次作废。作废**不可逆**——作废之后
  任何回传都被拒（``E_CHAIN_VOIDED``），拒绝的事实与原因留在事件链里。
* **不良反应分支**：链上出现不良反应即**强制中止常规推进**（常规环节暂停），
  同时上报输血科；处置记录没填齐，分支不关闭。

本模块只放**规则**：怎么算「已发血」、这次作废该归哪一类、处置记录齐没齐。
落事件、落链由 :mod:`blood_audit.chain.machine` 负责——分层与时限层
(:mod:`blood_audit.chain.deadline`)、仲裁层 (:mod:`blood_audit.chain.arbitration`)
一致：规则归规则，状态机归状态机。
"""

from __future__ import annotations

from datetime import datetime
from typing import Any, Mapping

from .errors import ChainTransitionError

__all__ = [
    "ADVERSE_DISCOVERY_FIELDS",
    "ADVERSE_DISPOSITION_FIELDS",
    "ADVERSE_REPORT_DEPT",
    "ADVERSE_RECORD_FIELDS",
    "VOID_KINDS",
    "VOID_KIND_BAG_DISPENSED_WRONG",
    "VOID_KIND_LABELS",
    "VOID_KIND_REQUEST_WITHDRAWN",
    "adverse_record",
    "adverse_record_complete",
    "chain_dispensed",
    "classify_void_kind",
    "merge_adverse_record",
    "missing_adverse_fields",
    "resolve_void_kind",
    "void_kind_label",
]


# ---------------------------------------------------------------------------
# 作废分支
# ---------------------------------------------------------------------------

#: 作废类别一：**撤销未发血的申请**（申请还没拿到血就撤了）
VOID_KIND_REQUEST_WITHDRAWN = "request_withdrawn"

#: 作废类别二：**误发袋次作废**（血已经发出去，发错了）
VOID_KIND_BAG_DISPENSED_WRONG = "bag_dispensed_wrong"

#: 合法作废类别
VOID_KINDS: tuple[str, ...] = (
    VOID_KIND_REQUEST_WITHDRAWN,
    VOID_KIND_BAG_DISPENSED_WRONG,
)

#: 作废类别的中文说法（导出物、界面、事件详情共用）
VOID_KIND_LABELS: dict[str, str] = {
    VOID_KIND_REQUEST_WITHDRAWN: "撤销未发血的申请",
    VOID_KIND_BAG_DISPENSED_WRONG: "误发袋次作废",
}


def void_kind_label(kind: str) -> str:
    """作废类别的人话说法。"""
    return VOID_KIND_LABELS.get(str(kind or ""), str(kind or ""))


def chain_dispensed(chain: Any) -> bool:
    """这条链是否**已经发过血**。

    判据：链上有发血时间，或链上登记过发血事件——两个都来自正式取数形态
    归一后的同一份内部结构，不看哪一段记录先到。
    """
    if chain.fields.get("issued_at"):
        return True
    events = chain.fields.get("dispense_events")
    return bool(events)


def classify_void_kind(chain: Any) -> str:
    """按链上的事实推断这次作废属于哪一类。

    * 已经发过血 → **误发袋次作废**（申请已经拿到血了，撤的不是申请）；
    * 还没发血 → **撤销未发血的申请**。

    推断出来的类别同样写进链上——事后能复核「这一袋到底是按撤销申请作废的，
    还是按误发作废的」，两者的现场含义不一样。
    """
    if chain_dispensed(chain):
        return VOID_KIND_BAG_DISPENSED_WRONG
    return VOID_KIND_REQUEST_WITHDRAWN


def resolve_void_kind(chain: Any, requested: str = "") -> str:
    """定这次作废属于哪一类，并核对该类别与链上的事实对不对得上。

    * 类别不认 → ``E_VOID_KIND_UNKNOWN``；
    * 选了「撤销未发血的申请」但链**已经发过血** → ``E_VOID_DISPENSED``——
      血已经出去了，这时候写「撤销申请」等于把发出去的血说成没发；
    * 选了「误发袋次作废」但链**还没发血** → ``E_VOID_KIND_MISMATCH``——
      没发过血的袋次谈不上误发。

    类别与事实对不上时**不改写链上的事实、不自动改类别**：要作废的人得自己说清
    这一袋到底出了什么事。
    """
    kind = (requested or "").strip() or classify_void_kind(chain)
    if kind not in VOID_KINDS:
        raise ChainTransitionError(
            f"作废类别 {kind!r} 不认识（只允许 {list(VOID_KINDS)}）",
            code="E_VOID_KIND_UNKNOWN",
            field_path="void.kind",
            value=kind,
            source="",
        )
    dispensed = chain_dispensed(chain)
    if kind == VOID_KIND_REQUEST_WITHDRAWN and dispensed:
        raise ChainTransitionError(
            "这条链已经发过血，不能按「撤销未发血的申请」作废："
            "请改用「误发袋次作废」并写明误发原因",
            code="E_VOID_DISPENSED",
            field_path="void.kind",
            value=kind,
            source="",
        )
    if kind == VOID_KIND_BAG_DISPENSED_WRONG and not dispensed:
        raise ChainTransitionError(
            "这条链还没发过血，不存在「误发」：请改用「撤销未发血的申请」",
            code="E_VOID_KIND_MISMATCH",
            field_path="void.kind",
            value=kind,
            source="",
        )
    return kind


# ---------------------------------------------------------------------------
# 不良反应分支
# ---------------------------------------------------------------------------

#: 不良反应的上报科室：处置与上报是输血科的事（**院内口径，依据待补**）
ADVERSE_REPORT_DEPT = "输血科"

#: 发现段字段（谁在什么时候发现的）—— 开分支时登记
ADVERSE_DISCOVERY_FIELDS: tuple[tuple[str, str], ...] = (
    ("occurred_at", "发现时间"),
    ("reported_by", "发现人"),
)

#: 处置段字段（做了什么、什么时候做的、最后怎么了）—— 关分支前必须齐
ADVERSE_DISPOSITION_FIELDS: tuple[tuple[str, str], ...] = (
    ("disposition_measure", "处置措施"),
    ("disposition_at", "处置时间"),
    ("outcome", "转归"),
)

#: 处置记录的全量字段（关分支前一个都不能少）
ADVERSE_RECORD_FIELDS: tuple[tuple[str, str], ...] = (
    ADVERSE_DISCOVERY_FIELDS + ADVERSE_DISPOSITION_FIELDS
)

#: 规范字段名 → 扁平字段名（三形态归一后的落点；对象形态优先）
_FLAT_KEYS: dict[str, str] = {
    "event_type": "adverse_event_reaction",
    "occurred_at": "adverse_event_at",
    "reported_by": "adverse_event_by",
    "reported_to_dept": "adverse_event_reported_to_dept",
    "disposition_measure": "adverse_event_measures",
    "disposition_at": "adverse_event_disposition_at",
    "outcome": "adverse_event_outcome",
}


def _filled(value: Any) -> bool:
    """一个字段算不算「填了」。空串、空白、None 都不算。"""
    if value is None:
        return False
    if isinstance(value, str):
        return bool(value.strip())
    return True


def adverse_record(chain: Any) -> dict[str, Any]:
    """取链上的不良反应记录（规范字段名）。

    对象形态（``fields["adverse_event"]``）优先，退回扁平字段——三种取数形态
    归一后可能落成任一种，判定口径必须一样。
    """
    record: dict[str, Any] = {}
    payload = chain.fields.get("adverse_event")
    if isinstance(payload, Mapping):
        record.update(dict(payload))
    for key, flat_key in _FLAT_KEYS.items():
        if key in record:
            continue
        if flat_key in chain.fields:
            record[key] = chain.fields[flat_key]
        elif key == "event_type" and "adverse_event_type" in chain.fields:
            record[key] = chain.fields["adverse_event_type"]
    return record


def merge_adverse_record(chain: Any, **updates: Any) -> dict[str, Any]:
    """把不良反应记录并到链上（对象形态），返回合并后的记录。

    **只补不覆盖**：已有值不被空值冲掉——床旁先报了「发现时间」，输血科后补
    「处置措施」，两个动作都得留在链上。空串与 None 一律当作「没填」。
    """
    record = adverse_record(chain)
    for key, value in updates.items():
        if not _filled(value):
            continue
        record[key] = value
    chain.fields["adverse_event"] = record
    return record


def missing_adverse_fields(chain: Any) -> list[str]:
    """处置记录还缺哪几样（人话标签，按缺项顺序）。全齐返回空列表。

    缺项清单是给人看的：审核岗看到的不是「E_ADVERSE_NOT_HANDLED」一个码，
    而是「还缺 发现人、转归」这样的补齐清单。
    """
    record = adverse_record(chain)
    return [
        label
        for key, label in ADVERSE_RECORD_FIELDS
        if not _filled(record.get(key))
    ]


def adverse_record_complete(chain: Any) -> bool:
    """处置记录是否填齐（齐了才允许关分支）。"""
    return not missing_adverse_fields(chain)


def iso(value: Any) -> str:
    """时间 → ``YYYY-MM-DD HH:MM`` 文本；不是时间就照原样留字符串。"""
    if isinstance(value, datetime):
        return value.isoformat(sep=" ")
    if value is None:
        return ""
    return str(value)
