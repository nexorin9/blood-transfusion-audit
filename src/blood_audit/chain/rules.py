"""环节判定规则集 —— **判定内核**。

一条袋链进来，内核给出**至多一条**判定：结论 + 落点环节 + 原文锚点（能点回
投递表第几行 / FHIR 哪个资源）+ 规则号。三件事必须说清：

**一、判的是「记录齐备性」，不是「时限」。**
缺某一环的记录 → 漏环；某环的记录在链上的时点倒挂 → 环节顺序颠倒。还没走完
时限的在途链由**时限内核**（:mod:`.deadline`）判超时，两件事在受理台上合成
一行，不互相顶替。

**二、首报原则。**
一条袋次在受理台上只占一行，行上的状态取**优先级最高的那条判定**；同一袋
次还有别的毛病，进明细，不丢，也不叠成一屏。

**三、判不了的不硬判。**
三件事本轮**不猜**，一律**拒判**并转人工，理由分三类：

============================  ==========================================
拒判类别                      什么时候出现
============================  ==========================================
``字段缺失``                  该判的字段这一条链上没有，或值脏到不可解析
``口径冲突``                  两个来源说法打架（串单、血型对不上）
``需临床判断``                适应证的临床合理性（R9）
============================  ==========================================

**规则依据与参与形态**见 :data:`RULE_META`：R3（急救标志口径）、R6（适应证
码表）、R7（相容性依据）在语料里**没有官方条款**，本轮只比对、只提示，**不
参与通过判定**——它们产出的要么是「缺项」这一条结论，要么是「挂起等人裁定」，
不出「合不合规」的结论。
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Any, Callable, Mapping, Sequence

from ..models import FIELD_LABELS, BagChain, Verdict, parse_iso_datetime
from .machine import StageConfig, StageSpec, load_stage_config

__all__ = [
    "ASSESSMENT",
    "PHYSICIAN_STAFF_PREFIXES",
    "REFUSAL_CLINICAL",
    "REFUSAL_CONFLICT",
    "REFUSAL_FIELD_MISSING",
    "REFUSAL_REASON_CLASSES",
    "RULES",
    "RULE_BOOK",
    "RULE_META",
    "STAGE_CHECKS",
    "VERDICT_ADVERSE_MISSING",
    "VERDICT_ADVERSE_OPEN",
    "VERDICT_CLEAN",
    "VERDICT_DOUBLE_DISPENSE",
    "VERDICT_MISSING_RING",
    "VERDICT_NEEDS_ARBITRATION",
    "VERDICT_NO_CONSENT",
    "VERDICT_NO_INDICATION",
    "VERDICT_ORDER_INVERTED",
    "VERDICT_SKIP_UNTRACED",
    "VERDICT_VOIDED_THEN_DISPENSED",
    "Assessment",
    "Refusal",
    "StageCheck",
    "assess",
    "evaluate_chain",
    "rule_book",
    "stage_states",
]

# ---------------------------------------------------------------------------
# 判定口径（登记簿：导出物、界面、报告共用一份）
# ---------------------------------------------------------------------------

#: 干净链：九个环节都齐、没有时序倒挂、没有绑定歧义
VERDICT_CLEAN = "无异常"
#: 某一环没有留下可核对的记录（R1）
VERDICT_MISSING_RING = "漏环"
#: 输血治疗知情同意没签（R5）
VERDICT_NO_CONSENT = "缺知情同意"
#: 适应证判断没医师签字（R6）
VERDICT_NO_INDICATION = "缺适应证判断"
#: 环节时点倒挂（R1 / R5）
VERDICT_ORDER_INVERTED = "环节顺序颠倒"
#: 跳过了某一环且没留痕（R2）
VERDICT_SKIP_UNTRACED = "跳环未留痕"
#: 床旁记录了不良反应表现，链上却没有不良反应记录（R4）
VERDICT_ADVERSE_MISSING = "不良反应漏报"
#: 不良反应处置记录没填齐，处置分支不关闭（R4）
VERDICT_ADVERSE_OPEN = "不良反应未闭环"
#: 同一袋号两条发血事件（R8）
VERDICT_DOUBLE_DISPENSE = "一袋两发"
#: 已作废的袋次仍发了血（R8）
VERDICT_VOIDED_THEN_DISPENSED = "作废后仍发血"
#: 两个来源说法打架，**不猜**，挂起等人裁定（R7 / R8）
VERDICT_NEEDS_ARBITRATION = "待人工裁定"

#: 拒判的三类理由
REFUSAL_FIELD_MISSING = "字段缺失"
REFUSAL_CONFLICT = "口径冲突"
REFUSAL_CLINICAL = "需临床判断"
REFUSAL_REASON_CLASSES: tuple[str, ...] = (
    REFUSAL_FIELD_MISSING,
    REFUSAL_CONFLICT,
    REFUSAL_CLINICAL,
)

#: 院内工号前缀：S=医师、N=护理、T=输血科。
#:
#: **经验推断**：语料里没有工号编码的官方口径，这一条按本院工号前缀判
#: 「适应证判断」的签字主体是不是医师。口径变了改这里（并在报告的待确认
#: 清单里留痕），不改判定结构。
PHYSICIAN_STAFF_PREFIXES: tuple[str, ...] = ("S-",)

#: 输中观察里提示「可能有不良反应」的表现词（**经验推断，依据待补**）。
#:
#: 床旁观察「患者反应」栏写了这些词、而链上又没有不良反应记录 → 漏报。
#: 词表由本院定；改口径改这张表。
ADVERSE_REACTION_KEYWORDS: tuple[str, ...] = (
    "发热",
    "寒战",
    "畏寒",
    "皮疹",
    "过敏",
    "溶血",
    "寒热",
    "气促",
    "胸闷",
    "抽搐",
    "酱油色",
    "血红蛋白尿",
    "腰痛",
)

#: 「患者反应」栏里表示**没有**反应的值（不算漏报）
NORMAL_REACTION_VALUES: frozenset[str] = frozenset(
    {"无", "正常", "未见异常", "无异常", "无反应", "-", "—", "/"}
)


# ---------------------------------------------------------------------------
# 规则登记簿
# ---------------------------------------------------------------------------

#: 规则登记簿：规则号 → 说明。导出物与事件链引用同一份，不各写一套。
RULE_BOOK: dict[str, dict[str, str]] = {
    "R1": {
        "name": "九环节齐备并全程记录",
        "basis": "国卫医发〔2018〕8号 十七（二）2（临床用血审核环节……并全程记录，保障信息可追溯）",
        "operator": "环节清单驱动；每环须有可核对的记录，缺一环即判漏环",
        "stage": "按落点环节",
        "verdict": VERDICT_MISSING_RING,
    },
    "R2": {
        "name": "跳环必须留痕",
        "basis": "国卫医发〔2018〕8号 十七（二）2（后半句「全程记录」）",
        "operator": "可跳环节被跳过且后续环节有记录 → 须带跳过理由 + 审批人",
        "stage": "按落点环节",
        "verdict": VERDICT_SKIP_UNTRACED,
    },
    "R3": {
        "name": "急救用血有优先通道与流程",
        "basis": "国卫医发〔2018〕8号 十七（二）3（完善急救用血管理制度和流程，保障急救治疗需要）",
        "operator": "带急救标志 → 优先队列 + 缩短时限 + 豁免前置审批",
        "stage": "不产出判定",
        "verdict": "（不产出判定结论）",
    },
    "R4": {
        "name": "输血不良反应须有监测与处置流程",
        "basis": "国卫医发〔2018〕8号 十七（二）2 末句（输血不良反应监测和处置流程）",
        "operator": "链上出现不良反应 → 强制开处置分支；处置记录未填齐 → 分支不关闭",
        "stage": "输血不良反应处置",
        "verdict": VERDICT_ADVERSE_MISSING,
    },
    "R5": {
        "name": "输血治疗知情同意",
        "basis": "国卫医发〔2018〕8号 十七（二）2（环节之一）",
        "operator": "同意签署时间 ≤ 输血开始时间；缺签署时间 → 缺知情同意",
        "stage": "输血治疗知情同意",
        "verdict": VERDICT_NO_CONSENT,
    },
    "R6": {
        "name": "适应证判断",
        "basis": "国卫医发〔2018〕8号 十七（二）2（环节之一）",
        "operator": "审批节点存在 + 签字主体是医师",
        "stage": "适应证判断",
        "verdict": VERDICT_NO_INDICATION,
    },
    "R7": {
        "name": "血型 / 相容性核对",
        "basis": "语料无 WS/T 203《输血技术规范》→ 依据待补",
        "operator": "袋 property(ABO) 与申请单 ABO 一致性；不一致 → 挂起等人裁定",
        "stage": "配血",
        "verdict": VERDICT_NEEDS_ARBITRATION,
    },
    "R8": {
        "name": "袋号唯一、防重复发血、重复回传幂等",
        "basis": "工程不变量（经验推断，无直接条款）",
        "operator": "袋号唯一索引；同袋二次发血被拒；各段患者绑定必须一致",
        "stage": "取血发血",
        "verdict": VERDICT_DOUBLE_DISPENSE,
    },
    "R9": {
        "name": "输血适应证的临床合理性",
        "basis": "—",
        "operator": "—",
        "stage": "不产出判定",
        "verdict": "（不可判定，转人工）",
    },
}

#: 规则的**依据状态**与**本轮参与形态**。
#:
#: 「参与通过判定」= 这条规则的结论进混淆矩阵、参与 precision / recall 的
#: 计算。R3 / R6 / R7 依据待补或属经验推断：R3 完全不产出结论（只用来
#: 豁免前置审批）；R6 只以「缺项」形态参与（码表比对属需临床判断，转人工）；
#: R7 只以「挂起等人裁定」形态参与（只比对，不出合不合规的结论）。
RULE_META: dict[str, dict[str, str]] = {
    "R1": {
        "依据状态": "可判定",
        "参与通过判定": "是",
        "参与形态": "缺环 → 漏环；时序倒挂 → 环节顺序颠倒",
    },
    "R2": {
        "依据状态": "可判定",
        "参与通过判定": "是",
        "参与形态": "跳过可跳环节且无留痕 → 跳环未留痕",
    },
    "R3": {
        "依据状态": "经验推断（急救标志口径）",
        "参与通过判定": "否",
        "参与形态": "只用于优先队列与豁免前置审批，不产出判定结论",
    },
    "R4": {
        "依据状态": "可判定",
        "参与通过判定": "是",
        "参与形态": "漏报 → 不良反应漏报；处置未填齐 → 不良反应未闭环",
    },
    "R5": {
        "依据状态": "可判定",
        "参与通过判定": "是",
        "参与形态": "缺签 → 缺知情同意；签得太晚 → 环节顺序颠倒",
    },
    "R6": {
        "依据状态": "经验推断（适应证码表）",
        "参与通过判定": "部分",
        "参与形态": "只报「缺适应证判断」缺项；码表比对需临床判断 → 拒判转人工",
    },
    "R7": {
        "依据状态": "依据待补（无 WS/T 203 原文）",
        "参与通过判定": "部分",
        "参与形态": "只比对；不一致 → 挂起等人裁定，不出合不合规结论",
    },
    "R8": {
        "依据状态": "工程不变量（经验推断）",
        "参与通过判定": "是",
        "参与形态": "一袋两发 / 作废后仍发血 / 串单挂起",
    },
    "R9": {
        "依据状态": "不可判定（需临床判断）",
        "参与通过判定": "否",
        "参与形态": "本轮不出结论；只做缺项 / 时限 / 顺序提示并转人工",
    },
}


#: 判定层的固定错误码：码 → 含义 + 处置建议。
#:
#: 与状态机层的码**分表登记**（一个码只在一张表里，避免两处文案打架），
#: 全系统总表（:mod:`blood_audit.audit.error_registry`）把各表汇总成一张。
RULE_ERROR_CODES: dict[str, dict[str, str]] = {
    "E_AMBIGUOUS_PATIENT_BINDING": {
        "含义": "同一袋次各段落的脱敏患者标识对不上（串单）",
        "处置": "由责任科室核对挂错的是哪一段记录，更正后重新回传；系统不自动取任何一边",
    },
    "E_ABO_COMPARISON_INCOMPLETE": {
        "含义": "血型属性不全，相容性比对做不了",
        "处置": "补齐 ABO 与 RhD 属性；属性不全的袋次本轮只提示不判定",
    },
    "E_ABO_MISMATCH": {
        "含义": "血型与申请单上的血型对不上",
        "处置": "立即联系输血科核对发血记录；本轮只提示，不代临床下结论",
    },
    "E_CLINICAL_REASONABILITY": {
        "含义": "适应证码与申请码不一致，临床合理性需人工判断",
        "处置": "转人工核对（需临床判断，本轮不出结论）；由申请医师确认适应证后补录",
    },
    "E_FIELD_UNPARSABLE": {
        "含义": "字段读出来了但解析不出该有的形态",
        "处置": "按提示的期望形态改这一格；受理层不静默纠正",
    },
}


# ---------------------------------------------------------------------------
# 结论对象
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class Refusal:
    """一次**拒判**：内核不猜，把球交给人。

    ``reason_class`` 是三类之一：字段缺失 / 口径冲突 / 需临床判断。
    """

    code: str
    reason_class: str
    reason: str
    rule_id: str = ""
    field_path: str = ""
    source_anchor: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "code": self.code,
            "reason_class": self.reason_class,
            "reason": self.reason,
            "rule_id": self.rule_id,
            "field_path": self.field_path,
            "source_anchor": self.source_anchor,
        }


@dataclass(frozen=True)
class Assessment:
    """一次判定的完整结论：判定（或没有）+ 拒判（或没有）。"""

    verdict: Verdict | None = None
    refusal: Refusal | None = None
    rule_id: str = ""
    stage: str = ""

    @property
    def clean(self) -> bool:
        return self.verdict is None and self.refusal is None

    def to_dict(self) -> dict[str, Any]:
        return {
            "verdict": self.verdict.to_row() if self.verdict else None,
            "refusal": self.refusal.to_dict() if self.refusal else None,
            "rule_id": self.rule_id,
            "stage": self.stage,
        }


@dataclass(frozen=True)
class StageCheck:
    """一个环节的「齐备」判据。"""

    fields: tuple[str, ...] = ()
    observation_items: bool = False
    signer_prefixes: tuple[str, ...] = ()
    missing_verdict: str = VERDICT_MISSING_RING
    missing_rule: str = "R1"


#: 环节 → 齐备判据（与 stages.yaml 的九环节同名）
STAGE_CHECKS: dict[str, StageCheck] = {
    "用血申请": StageCheck(fields=("request_no", "requesting_dept")),
    "输血治疗知情同意": StageCheck(
        fields=("consent_signed_at",),
        missing_verdict=VERDICT_NO_CONSENT,
        missing_rule="R5",
    ),
    "适应证判断": StageCheck(
        fields=("indication_approved_by", "indication_approved_at"),
        signer_prefixes=PHYSICIAN_STAFF_PREFIXES,
        missing_verdict=VERDICT_NO_INDICATION,
        missing_rule="R6",
    ),
    "配血": StageCheck(fields=("crossmatch_result",)),
    "取血发血": StageCheck(fields=("issued_at",)),
    "临床输血": StageCheck(fields=("procedure_started_at", "procedure_ended_at")),
    "输血中观察": StageCheck(observation_items=True),
    "输血后管理": StageCheck(fields=("post_management_at",)),
}


# ---------------------------------------------------------------------------
# 小工具
# ---------------------------------------------------------------------------


def _as_dt(value: Any) -> datetime | None:
    """宽松取时间：已经是 datetime 的直接用，字符串按 ISO 解析，解析不了给 None。"""
    if isinstance(value, datetime):
        return value
    if isinstance(value, str) and value.strip():
        return parse_iso_datetime(value)
    return None


def _record_ref(chain: BagChain) -> Mapping[str, Any]:
    """这条链在原始记录里的坐标（投递表行号 / FHIR 资源 id）。"""
    payload = chain.fields.get("record_ref")
    return payload if isinstance(payload, Mapping) else {}


def _source_prefix(chain: BagChain) -> str:
    """原文锚点的前缀：投递表第 N 行 / FHIR 资源 id。"""
    ref = _record_ref(chain)
    row = ref.get("row")
    if isinstance(row, int):
        return f"投递表第 {row} 行"
    resource = ref.get("resource")
    if resource:
        return f"FHIR {resource}"
    if chain.source_rows:
        return f"投递表第 {chain.source_rows[0]} 行"
    return "链上记录"


def _source_row(chain: BagChain, field: str = "") -> int:
    """这条判定对应的物理行号（能给就给，给不了给 0）。"""
    if field:
        row = chain.field_rows.get(field)
        if isinstance(row, int) and row:
            return row
    if chain.source_rows:
        return chain.source_rows[0]
    return 0


def _anchor(chain: BagChain, label: str, detail: str = "") -> str:
    """拼一条能点回原始记录的锚点。"""
    text = f"{_source_prefix(chain)} · {label}"
    if detail:
        text += f"（{detail}）"
    return text


def _label(field: str) -> str:
    """字段名 → 院内看懂的叫法。"""
    return FIELD_LABELS.get(field, field)


def _is_emergency(chain: BagChain) -> bool:
    """这一袋是不是急救用血（R3：只用于豁免前置审批，不产出判定）。"""
    if chain.request.emergency:
        return True
    return chain.request.priority.strip() in {"急救", "紧急"}


def _blank(value: Any) -> bool:
    return value is None or (isinstance(value, str) and not value.strip())


# ---------------------------------------------------------------------------
# 各条规则（按优先级排列，第一条命中即为首报）
# ---------------------------------------------------------------------------


def _r8_binding_ambiguity(chain: BagChain) -> Assessment | None:
    """R8 · 各段患者绑定不一致 / 同一袋号两条申请单 → 挂起等人裁定。

    **不猜**：一条链挂错了病人、或者一袋血对两张申请单，系统认不出来，
    就把球交给输血科裁定——而不是自己挑一个「大概率对」的。

    拒判类别：口径冲突。
    """
    bag_ref = chain.patient_ref or ""
    segments = (
        ("申请段", chain.request.patient_ref, "request_patient_ref", "用血申请"),
        ("输血段", chain.procedure.patient_ref, "procedure_patient_ref", "临床输血"),
        (
            "输血中观察段",
            str(chain.fields.get("observation_patient_ref") or ""),
            "observation_patient_ref",
            "输血中观察",
        ),
    )
    for label, other_ref, field, stage in segments:
        if not other_ref or not bag_ref or other_ref == bag_ref:
            continue
        anchor = _anchor(
            chain,
            f"{field}（{label}脱敏标识与袋级不一致）",
            f"{other_ref} ≠ {bag_ref}",
        )
        return Assessment(
            verdict=Verdict(
                bag_no=chain.bag_no,
                verdict=VERDICT_NEEDS_ARBITRATION,
                stage=stage,
                basis_anchor=anchor,
                source_row=_source_row(chain, field),
                rule_id="R8",
                detail="各段记录挂的不是同一条链，挂起等输血科裁定，系统不自动取一条",
            ),
            refusal=Refusal(
                code="E_AMBIGUOUS_PATIENT_BINDING",
                reason_class=REFUSAL_CONFLICT,
                reason=f"{label}的脱敏患者标识与袋级不一致，认不出这条链属于谁",
                rule_id="R8",
                field_path=field,
                source_anchor=anchor,
            ),
            rule_id="R8",
            stage=stage,
        )

    duplicate = chain.request.duplicate_request_no
    if duplicate:
        anchor = _anchor(
            chain,
            "duplicate_request_no（同一袋号对两张申请单）",
            f"{chain.request.request_no} / {duplicate}",
        )
        return Assessment(
            verdict=Verdict(
                bag_no=chain.bag_no,
                verdict=VERDICT_NEEDS_ARBITRATION,
                stage="用血申请",
                basis_anchor=anchor,
                source_row=_source_row(chain, "duplicate_request_no"),
                rule_id="R8",
                detail="袋号与申请单号绑定不唯一，挂起等输血科裁定",
            ),
            refusal=Refusal(
                code="E_AMBIGUOUS_REQUEST_BINDING",
                reason_class=REFUSAL_CONFLICT,
                reason="同一袋号对应两条用血申请，绑定不唯一",
                rule_id="R8",
                field_path="request.duplicate_request_no",
                source_anchor=anchor,
            ),
            rule_id="R8",
            stage="用血申请",
        )
    return None


def _r7_abo_mismatch(chain: BagChain) -> Assessment | None:
    """R7 · 袋血型与申请血型不一致 → 只比对、挂起等人裁定。

    **只比对不判定**：语料里没有 WS/T 203《输血技术规范》原文，本轮**不出**
    「不合规」的结论，只把对不上的两处摆出来，请人裁定。拒判类别：口径冲突。
    """
    requested = str(chain.fields.get("requested_abo") or "").strip()
    actual = str(chain.bag.abo or "").strip()
    if not requested:
        return None
    if not actual:
        anchor = _anchor(chain, "abo（血袋血型）", "这一栏没填，比对不了")
        return Assessment(
            refusal=Refusal(
                code="E_ABO_COMPARISON_INCOMPLETE",
                reason_class=REFUSAL_FIELD_MISSING,
                reason="申请单写了血型、血袋这一栏没填，比对不了，转人工",
                rule_id="R7",
                field_path="abo",
                source_anchor=anchor,
            ),
            rule_id="R7",
            stage="配血",
        )
    if requested == actual:
        return None
    anchor = _anchor(
        chain,
        "requested_abo 与 abo（申请血型与血袋血型不一致）",
        f"{requested} ≠ {actual}",
    )
    return Assessment(
        verdict=Verdict(
            bag_no=chain.bag_no,
            verdict=VERDICT_NEEDS_ARBITRATION,
            stage="配血",
            basis_anchor=anchor,
            source_row=_source_row(chain, "requested_abo"),
            rule_id="R7",
            detail="两处血型对不上，只比对不判定，挂起等输血科核对",
        ),
        refusal=Refusal(
            code="E_ABO_MISMATCH",
            reason_class=REFUSAL_CONFLICT,
            reason=f"申请单血型 {requested} 与血袋血型 {actual} 对不上",
            rule_id="R7",
            field_path="requested_abo",
            source_anchor=anchor,
        ),
        rule_id="R7",
        stage="配血",
    )


def _r8_double_dispense(chain: BagChain) -> Assessment | None:
    """R8 · 同一袋号两条发血事件 → 一袋两发。

    同一申请的**另一袋**（``sibling_bag_no``）不算一袋两发——那是有分单依据的
    正常情形。
    """
    events = [
        item
        for item in (chain.fields.get("dispense_events") or [])
        if isinstance(item, Mapping)
    ]
    if len(events) < 2 or chain.bag.sibling_bag_no:
        return None
    numbers = [str(item.get("event_no") or "") for item in events]
    anchor = _anchor(
        chain,
        "dispense_events（同一袋号第 2 条发血事件）",
        f"event_no={numbers[-1]}",
    )
    return Assessment(
        verdict=Verdict(
            bag_no=chain.bag_no,
            verdict=VERDICT_DOUBLE_DISPENSE,
            stage="取血发血",
            basis_anchor=anchor,
            source_row=_source_row(chain, "issued_at"),
            rule_id="R8",
            detail="同一袋号出现第二条发血事件，唯一键拒绝，请输血科核对这袋血发给了谁",
        ),
        rule_id="R8",
        stage="取血发血",
    )


def _r8_voided_then_dispensed(chain: BagChain) -> Assessment | None:
    """R8 · 已作废的袋次仍发了血 → 作废后仍发血。

    作废分支不可逆：已撤销的申请不该再出库，真出了库就是流程事故。
    """
    voided = _as_dt(chain.void_info.voided_at)
    issued = _as_dt(chain.dispense.issued_at)
    if voided is None or issued is None or issued <= voided:
        return None
    anchor = _anchor(
        chain,
        "issued_at（发血时间晚于作废时间）",
        f"{issued:%Y-%m-%d %H:%M} > 作废 {voided:%Y-%m-%d %H:%M}",
    )
    return Assessment(
        verdict=Verdict(
            bag_no=chain.bag_no,
            verdict=VERDICT_VOIDED_THEN_DISPENSED,
            stage="取血发血",
            basis_anchor=anchor,
            source_row=_source_row(chain, "issued_at"),
            rule_id="R8",
            detail="申请已撤销却仍发了血，请输血科核对并留痕",
        ),
        rule_id="R8",
        stage="取血发血",
    )


def _r5_consent_signed_after_transfusion(chain: BagChain) -> Assessment | None:
    """R5 · 知情同意签署时间晚于输血开始时间 → 环节顺序颠倒。

    依据：国卫医发〔2018〕8号 十七（二）2「临床用血审核包括但不限于用血申请、
    输血治疗知情同意、适应证判断、配血、取血发血、临床输血、输血中观察和
    输血后管理等环节，**并全程记录，保障信息可追溯**」。

    判定算子：知情同意签署时间 ≤ 输血开始时间。签署时间晚于输血开始时间，
    说明这一袋血是**先输后签**——顺序颠倒，依据锚点指向投递表那一行与那一栏，
    现场可以当场翻到原始记录核对。

    签了没签（缺知情同意）与签得太晚是两回事：缺签是缺项，签得太晚是顺序
    问题。两者都要能点回原文。
    """
    signed = _as_dt(chain.get("consent_signed_at"))
    started = _as_dt(chain.get("procedure_started_at"))
    if signed is None or started is None or signed <= started:
        return None

    signed_row = chain.field_rows.get("consent_signed_at")
    started_row = chain.field_rows.get("procedure_started_at")
    signed_label = FIELD_LABELS.get("consent_signed_at", "知情同意签署时间")
    started_label = FIELD_LABELS.get("procedure_started_at", "输血开始时间")
    anchor = (
        f"{_source_prefix(chain)} · {signed_label}={signed:%Y-%m-%d %H:%M}，"
        f"晚于第 {started_row} 行 · {started_label}={started:%Y-%m-%d %H:%M}"
    )
    return Assessment(
        verdict=Verdict(
            bag_no=chain.bag_no,
            verdict=VERDICT_ORDER_INVERTED,
            stage="输血治疗知情同意",
            basis_anchor=anchor,
            source_row=_source_row(chain, "consent_signed_at"),
            rule_id="R5",
            detail="先输血后补签知情同意，环节顺序颠倒，须由责任科室核实并补正",
        ),
        rule_id="R5",
        stage="输血治疗知情同意",
    )


def _r1_observation_after_transfusion(chain: BagChain) -> Assessment | None:
    """R1 · 输中观察的时点晚于输血结束 → 环节顺序颠倒。

    输血都结束了才补观察记录，这一环的时点挂在链尾上——审核底稿上时间线
    会出现「先结束、后观察」，必须当场点出来。
    """
    ended = _as_dt(chain.get("procedure_ended_at"))
    if ended is None:
        return None
    late = [obs for obs in chain.observations if obs.observed_at and obs.observed_at > ended]
    if not late:
        return None
    latest = max(obs.observed_at for obs in late if obs.observed_at)
    anchor = _anchor(
        chain,
        "observations[].observation_at（观察时点晚于输血结束）",
        f"{latest:%Y-%m-%d %H:%M} > 输血结束 {ended:%Y-%m-%d %H:%M}",
    )
    return Assessment(
        verdict=Verdict(
            bag_no=chain.bag_no,
            verdict=VERDICT_ORDER_INVERTED,
            stage="输血中观察",
            basis_anchor=anchor,
            source_row=_source_row(chain),
            rule_id="R1",
            detail="输中观察的时点晚于输血结束，环节时序反转，须由责任科室核实",
        ),
        rule_id="R1",
        stage="输血中观察",
    )


def _r1_post_management_before_transfusion(chain: BagChain) -> Assessment | None:
    """R1 · 输后管理早于输血结束 → 环节顺序颠倒。

    输后管理是输完血之后的事；记在输血结束之前，说明时点录错了或串了记录。
    """
    ended = _as_dt(chain.get("procedure_ended_at"))
    post = _as_dt(chain.get("post_management_at"))
    if ended is None or post is None or post >= ended:
        return None
    anchor = _anchor(
        chain,
        "post_management_at（输后管理早于输血结束）",
        f"{post:%Y-%m-%d %H:%M} < 输血结束 {ended:%Y-%m-%d %H:%M}",
    )
    return Assessment(
        verdict=Verdict(
            bag_no=chain.bag_no,
            verdict=VERDICT_ORDER_INVERTED,
            stage="输血后管理",
            basis_anchor=anchor,
            source_row=_source_row(chain, "post_management_at"),
            rule_id="R1",
            detail="输后管理记录时点早于输血结束，环节时序反转，须由责任科室核实",
        ),
        rule_id="R1",
        stage="输血后管理",
    )


def _r9_clinical_reasonability(chain: BagChain) -> Assessment | None:
    """R9 · 适应证的临床合理性 → **本轮不出结论**，转人工。

    语料里没有可引的判定依据，临床合理性也不是规则能算出来的。系统只把
    「申请码与适应证码对不上」这件事摆出来，请医师看——不出结论、不下判断。

    拒判类别：需临床判断。
    """
    request_code = str(chain.fields.get("reason_code") or "").strip()
    indication_code = str(chain.fields.get("indication_reason_code") or "").strip()
    if not request_code or not indication_code or request_code == indication_code:
        return None
    anchor = _anchor(
        chain,
        "indication_reason_code（适应证码与申请码不一致）",
        f"{indication_code} ≠ {request_code}",
    )
    return Assessment(
        refusal=Refusal(
            code="E_CLINICAL_REASONABILITY",
            reason_class=REFUSAL_CLINICAL,
            reason="适应证码与申请码对不上，是否合理需临床判断，本系统不出结论",
            rule_id="R9",
            field_path="indication_reason_code",
            source_anchor=anchor,
        ),
        rule_id="R9",
    )


# -- 环节齐备（R1 / R2 / R5 / R6） ------------------------------------------


def _observation_gaps(chain: BagChain, spec: StageSpec) -> tuple[list[str], list[str]]:
    """输中观察的缺项：``(缺哪几项, 哪几项填了但值是空的)``。

    重复回传同一项、内容相同 → **幂等**，不产生第二项，也不算漏项。
    """
    required = spec.required_observation_items
    observed: dict[str, str] = {}
    for obs in chain.observations:
        item = obs.item.strip()
        if not item:
            continue
        observed[item] = obs.value
    missing = [item for item in required if item not in observed]
    blank = [item for item in required if item in observed and not observed[item].strip()]
    return missing, blank


def _stage_state(chain: BagChain, spec: StageSpec) -> tuple[str, list[str]]:
    """这一环的齐备状态：``("齐备" | "缺项" | "不判" | "值脏", 明细)``。"""
    check = STAGE_CHECKS.get(spec.stage)
    if check is None:
        return "不判", []
    if check.observation_items:
        if not chain.covers_field("observation_item"):
            return "不判", []
        missing, blank = _observation_gaps(chain, spec)
        if missing or blank:
            return "缺项", missing + blank
        return "齐备", []

    judged = [name for name in check.fields if chain.covers_field(name)]
    if not judged:
        return "不判", []
    missing: list[str] = []
    dirty: list[str] = []
    for name in judged:
        if not _blank(chain.get(name)):
            continue
        raw = chain.fields_raw.get(name, "")
        if raw.strip():
            dirty.append(name)
        else:
            missing.append(name)
    if dirty:
        return "值脏", dirty
    if missing:
        return "缺项", missing
    if check.signer_prefixes:
        signer = str(chain.indication.approved_by or "").strip()
        if signer and not signer.startswith(tuple(check.signer_prefixes)):
            return "缺项", ["indication_approved_by"]
    return "齐备", []


def _r1_stage_completeness(chain: BagChain, config: StageConfig) -> Assessment | None:
    """R1 / R2 / R5 / R6 · 逐环查齐备性，落点取**第一个**不齐备的环节。

    * 环节缺记录 → **漏环**（用血申请 / 临床输血 / 输中观察 / 输后管理）；
    * 知情同意没签 → **缺知情同意**；
    * 适应证判断没医师签字 → **缺适应证判断**（急救袋次豁免前置审批）；
    * 可跳的环节（配血 / 取血发血）被跳过、后面还有环节有记录、又没有跳环
      留痕 → **跳环未留痕**；留痕齐了就不判。
    """
    specs = [spec for spec in config.stages if spec.stage in STAGE_CHECKS]
    states: dict[str, tuple[str, list[str]]] = {}
    for spec in specs:
        states[spec.stage] = _stage_state(chain, spec)

    for index, spec in enumerate(specs):
        state, detail = states[spec.stage]
        if state == "齐备":
            continue
        if state == "不判":
            # 这一环不由本来源作证 → 不下「缺项」结论
            continue
        if state == "值脏":
            anchor = _anchor(
                chain,
                "、".join(detail),
                "值不可解析，判不了，转人工核对",
            )
            return Assessment(
                refusal=Refusal(
                    code="E_FIELD_UNPARSABLE",
                    reason_class=REFUSAL_FIELD_MISSING,
                    reason=f"「{'、'.join(detail)}」的值不可解析，判不了，转人工核对",
                    rule_id="R1",
                    field_path="、".join(detail),
                    source_anchor=anchor,
                ),
                rule_id="R1",
                stage=spec.stage,
            )

        check = STAGE_CHECKS[spec.stage]
        # 急救用血豁免前置审批（R3）：只豁免，不产出判定结论
        if spec.stage == "适应证判断" and _is_emergency(chain):
            continue

        later_evidence = any(
            states[other.stage][0] == "齐备" for other in specs[index + 1 :]
        )
        if spec.allow_skip:
            if chain.skip.complete:
                continue  # 跳环留痕齐了（理由 + 审批人），不算问题
            if later_evidence:
                anchor = _anchor(
                    chain,
                    f"{check.fields[0] if check.fields else spec.stage}（跳过这一环却没有留痕）",
                    "链上没有跳过理由与审批人",
                )
                return Assessment(
                    verdict=Verdict(
                        bag_no=chain.bag_no,
                        verdict=VERDICT_SKIP_UNTRACED,
                        stage=spec.stage,
                        basis_anchor=anchor,
                        source_row=_source_row(chain),
                        rule_id="R2",
                        detail="跳过这一环却没有留下跳过理由与审批人，请补齐留痕",
                    ),
                    rule_id="R2",
                    stage=spec.stage,
                )

        missing_label = "、".join(
            _label(name) for name in detail
        ) or spec.missing_consequence or spec.stage
        anchor = _anchor(chain, f"{missing_label}（这一环没有留下可核对的记录）")
        return Assessment(
            verdict=Verdict(
                bag_no=chain.bag_no,
                verdict=check.missing_verdict,
                stage=spec.stage,
                basis_anchor=anchor,
                source_row=_source_row(chain),
                rule_id=check.missing_rule,
                detail=f"「{spec.stage}」缺记录（{missing_label}），须由责任科室补齐",
            ),
            rule_id=check.missing_rule,
            stage=spec.stage,
        )
    return None


# -- 不良反应（R4） ---------------------------------------------------------


def _adverse_payload(chain: BagChain) -> Mapping[str, Any]:
    payload = chain.fields.get("adverse_event")
    return payload if isinstance(payload, Mapping) else {}


def _adverse_handled(chain: BagChain) -> bool:
    """不良反应处置记录填齐了没有（措施 + 时间 + 转归，**同一口径**）。

    口径在 :attr:`blood_audit.models.AdverseEventInfo.handled`，判定内核与
    状态机共用一份，不各写一套。
    """
    return chain.adverse_event.handled


def _reaction_signs(chain: BagChain) -> list[str]:
    """输中观察「患者反应」栏里出现的**不良反应表现词**。"""
    signs: list[str] = []
    for obs in chain.observations:
        item = obs.item.strip()
        if item != "患者反应":
            continue
        value = obs.value.strip()
        if not value or value in NORMAL_REACTION_VALUES:
            continue
        for keyword in ADVERSE_REACTION_KEYWORDS:
            if keyword in value:
                signs.append(value)
                break
    return signs


def _r4_adverse(chain: BagChain) -> Assessment | None:
    """R4 · 不良反应的监测与处置。

    * 链上有不良反应记录、处置记录没填齐 → **不良反应未闭环**（分支不关闭）；
    * 床旁观察写了反应表现、链上却没有不良反应记录 → **不良反应漏报**。
    """
    payload = _adverse_payload(chain)
    has_event = bool(
        str(payload.get("event_type") or "").strip()
        or str(payload.get("occurred_at") or "").strip()
    )
    if has_event:
        if _adverse_handled(chain):
            return None
        anchor = _anchor(
            chain,
            "adverse_event.disposition_measure（处置记录未填齐）",
            "处置措施与处置时间缺一不可",
        )
        return Assessment(
            verdict=Verdict(
                bag_no=chain.bag_no,
                verdict=VERDICT_ADVERSE_OPEN,
                stage="输血不良反应处置",
                basis_anchor=anchor,
                source_row=_source_row(chain),
                rule_id="R4",
                detail="不良反应处置记录未填齐，处置分支不关闭，须补齐措施与时间",
            ),
            rule_id="R4",
            stage="输血不良反应处置",
        )

    signs = _reaction_signs(chain)
    if not signs:
        return None
    anchor = _anchor(
        chain,
        "adverse_event（床旁记了反应表现，链上无不良反应记录）",
        f"患者反应={signs[0]}",
    )
    return Assessment(
        verdict=Verdict(
            bag_no=chain.bag_no,
            verdict=VERDICT_ADVERSE_MISSING,
            stage="输血后管理",
            basis_anchor=anchor,
            source_row=_source_row(chain),
            rule_id="R4",
            detail="床旁观察记录了反应表现，链上却没有不良反应记录，属漏报",
        ),
        rule_id="R4",
        stage="输血后管理",
    )


# ---------------------------------------------------------------------------
# 判定内核入口
# ---------------------------------------------------------------------------

#: 规则执行顺序即优先级：绑定歧义 → 流程违规 → 时序 → 环节齐备 → 不良反应。
#: 第一条命中即**首报**。
RuleFn = Callable[[BagChain], Assessment | None]

RULES: tuple[RuleFn, ...] = (
    _r8_binding_ambiguity,
    _r7_abo_mismatch,
    _r8_double_dispense,
    _r8_voided_then_dispensed,
    _r5_consent_signed_after_transfusion,
    _r1_observation_after_transfusion,
    _r1_post_management_before_transfusion,
    _r9_clinical_reasonability,
)


def _config() -> StageConfig:
    """读版本化的九环节配置（带缓存；配置改了进程重启即可生效）。"""
    global _CONFIG_CACHE
    if _CONFIG_CACHE is None:
        _CONFIG_CACHE = load_stage_config()
    return _CONFIG_CACHE


_CONFIG_CACHE: StageConfig | None = None


def assess(chain: BagChain, config: StageConfig | None = None) -> Assessment:
    """对一条袋链跑判定内核，给出**至多一条**判定（外加可能的拒判）。"""
    stage_config = config or _config()
    for rule in RULES:
        outcome = rule(chain)
        if outcome is not None:
            return outcome
    outcome = _r1_stage_completeness(chain, stage_config)
    if outcome is not None:
        return outcome
    return _r4_adverse(chain) or Assessment()


def stage_states(
    chain: BagChain, config: StageConfig | None = None
) -> dict[str, tuple[str, list[str]]]:
    """逐环的齐备性（公开口径）：环节名 → ``(状态, 明细)``。

    状态三选一：

    * ``齐备`` —— 这一环留下了可核对的记录；
    * ``不判`` —— 这一环**不由本来源作证**（该来源没有这一栏），不能据此说
      「没做」；
    * ``值脏`` —— 值在，但解析不出来，判不了，转人工核对。

    导出物（审核底稿的环节明细）、界面与判定内核共用这一份——**不各写一套**，
    否则底稿上的「齐备」与受理台上的「齐备」迟早对不上。
    """
    stage_config = config or _config()
    specs = [spec for spec in stage_config.stages if spec.stage in STAGE_CHECKS]
    return {spec.stage: _stage_state(chain, spec) for spec in specs}


def evaluate_chain(chain: BagChain) -> list[Verdict]:
    """对一条袋链跑全部已注册规则，返回判定列表（**空或一条**）。

    首报原则：受理台上一个袋次只占一行，行上的状态取优先级最高的那条判定；
    同一袋次还有别的毛病，进明细，不叠成一屏。
    """
    assessment = assess(chain)
    return [assessment.verdict] if assessment.verdict is not None else []


def rule_book() -> list[dict[str, str]]:
    """返回规则登记簿（导出物、错误码表、README 表格共用一份）。"""
    return [
        dict(item, rule_id=rule_id, **RULE_META.get(rule_id, {}))
        for rule_id, item in RULE_BOOK.items()
    ]
