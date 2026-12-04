"""床旁回传接进主链：把一张投递表能证明的环节，推进到九环节状态机里。

床旁回传表只证明得了**一部分**环节：血发出去没有、输完没有、观察记了没有、
同意签了没有——但申请单号、适应证判断签字这些往往在 HIS 侧。本模块的纪律是
一句话：

**床旁表能证明哪一环，就推到哪一环；证明不了的不猜、不代签。**

推不上去的那一刻**不是失败，是结论**：链停在待确认，界面上写清缺哪一环、
缺什么、该找谁补。审核底稿上缺的那一环，事后补不回来——盯住它正是本产品
存在的理由。

三条边界：

* **不回填缺项。** 床旁表没有的栏就是没有，不用别的来源的值凑；
* **不代签。** 人工确认点（知情同意签署、适应证判断签字）缺任一，链停在
  待确认，**由 :class:`~blood_audit.chain.machine.ChainMachine` 自己拦**，
  本模块不绕开它；
* **表能证明但链没放行的环节，记成问题而不是伪造审批。** 床旁表记着「已发血」
  而链因缺签署人停在知情同意，这条事实进 :class:`~blood_audit.models.ChainIssue`
  （码 ``E_BEDSIDE_EVIDENCE_PENDING``），**不进环节节点**——没有审批人的
  「已发血」节点是假的，审核底稿上不能这么写。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Sequence

from ..chain.machine import (
    AdvanceOutcome,
    ChainMachine,
    ChainTransitionError,
)
from ..models import BagChain, ChainIssue
from ..stream.events import SourceAnchor, StreamEvent, stage_advanced_event

__all__ = [
    "BEDSIDE_EVIDENCE",
    "BedsideAdvanceReport",
    "EVIDENCE_PENDING_CODE",
    "advance_bedside_chain",
    "evidence_for_stage",
    "has_bedside_evidence",
]


#: 观察项作证的环节（输中观察看的是有没有观察条目，不是某一栏）。
OBSERVATIONS_MARKER = "__observations__"

#: 人工审核环节（临床用血审核是医务科的动作，不由床旁回传推进）。
AUDIT_MARKER = "__audit__"

#: 「表里记了、但链没放行」的固定码。
EVIDENCE_PENDING_CODE = "E_BEDSIDE_EVIDENCE_PENDING"

#: 床旁通道的固定错误码（码 → 含义 + 处置建议）。全系统总表
#: （:mod:`blood_audit.audit.error_registry`）把各表汇总成一张。
BEDSIDE_ERROR_CODES: dict[str, dict[str, str]] = {
    EVIDENCE_PENDING_CODE: {
        "含义": "表里记了这一环，但缺审批人这类证据，链不放行这一环",
        "处置": "由责任科室补齐审批人签字后重新回传；系统不代签、不替人放行",
    },
}

#: 每一环在**床旁回传表**里由哪一栏作证。
#:
#: 键是环节序号，值是规范字段名（与 :data:`blood_audit.ingest.normalize.
#: CANONICAL_FIELDS` 同一套），两个特殊值见上面的标记常量。
#:
#: 这张表是**院内口径**：本院的床旁回传单记哪几栏，决定了床旁通道能证明到
#: 哪一环。院内改床旁单据改这张表，不改码（与环节配置同一路数）。
BEDSIDE_EVIDENCE: dict[int, str] = {
    1: "request_at",
    2: "consent_signed_at",
    3: "indication_approved_at",
    4: "crossmatch_result",
    5: "issued_at",
    6: "procedure_started_at",
    7: OBSERVATIONS_MARKER,
    8: "post_management_at",
    9: AUDIT_MARKER,
}


def evidence_for_stage(seq: int) -> str:
    """这一环在床旁回传表里由哪一栏作证（空串 = 床旁表不作证）。"""
    return BEDSIDE_EVIDENCE.get(seq, "")


def has_bedside_evidence(chain: BagChain, seq: int) -> bool:
    """这张床旁表**能不能证明**这一环。

    「能不能证明」与「做没做」是两回事：表里没有这一栏，只能说这一环不由
    床旁作证（可能在 HIS 侧已经做了），**不能**据此说这一环没做。
    """
    key = BEDSIDE_EVIDENCE.get(seq, "")
    if not key or key == AUDIT_MARKER:
        return False
    if key == OBSERVATIONS_MARKER:
        return bool(chain.observations)
    value = chain.fields.get(key)
    if value is None:
        return False
    if isinstance(value, str):
        return bool(value.strip())
    if isinstance(value, (list, tuple, dict)):
        return bool(value)
    return True


@dataclass
class BedsideAdvanceReport:
    """一条袋链接进主链的结果。"""

    bag_no: str
    file_name: str = ""
    batch_id: str = ""
    source_row: int = 0
    outcomes: list[AdvanceOutcome] = field(default_factory=list)
    reached_seq: int = 0
    reached_stage: str = ""
    state: str = ""
    stopped_reason: str = ""
    unevidenced_stages: list[str] = field(default_factory=list)
    pending_evidence: list[str] = field(default_factory=list)

    @property
    def advanced(self) -> int:
        """推进了几个环节。"""
        return len(self.outcomes)

    @property
    def entered_chain(self) -> bool:
        """有没有真的进链（进了链才谈得上后面的事）。"""
        return self.reached_seq > 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "bag_no": self.bag_no,
            "file_name": self.file_name,
            "batch_id": self.batch_id,
            "source_row": self.source_row,
            "entered_chain": self.entered_chain,
            "advanced": self.advanced,
            "reached_seq": self.reached_seq,
            "reached_stage": self.reached_stage,
            "state": self.state,
            "stopped_reason": self.stopped_reason,
            "unevidenced_stages": list(self.unevidenced_stages),
            "pending_evidence": list(self.pending_evidence),
            "outcomes": [item.to_dict() for item in self.outcomes],
        }


def _anchor_for(chain: BagChain, stage: str) -> SourceAnchor:
    """原文锚点：投递表第几行 · 哪一环。**只存坐标，不存原始值。**"""
    return SourceAnchor(
        source_kind="file",
        row_no=chain.source_rows[0] if chain.source_rows else None,
        field_path=stage,
    )


def advance_bedside_chain(
    chain: BagChain,
    machine: ChainMachine,
    *,
    at: datetime | None = None,
    subject: str = "床旁投递",
    subject_dept: str = "",
    file_name: str = "",
    batch_id: str = "",
) -> BedsideAdvanceReport:
    """把一条床旁袋链推进到状态机允许的位置。

    * 逐环推进，**只推表里能证明的环**；
    * 推不动就停（缺人工确认点、缺证据、非法迁移），把原因带回来；
    * 表里记了但链没放行的环节，记成 :class:`ChainIssue`
      （码 ``E_BEDSIDE_EVIDENCE_PENDING``），**不伪造审批、不进节点**。
    """
    moment = at or datetime.now()
    config = machine.config
    report = BedsideAdvanceReport(
        bag_no=chain.bag_no,
        file_name=file_name,
        batch_id=batch_id,
        source_row=chain.source_rows[0] if chain.source_rows else 0,
    )

    for seq in range(config.first.seq, config.last.seq + 1):
        spec = config.by_seq(seq)
        evidenced = has_bedside_evidence(chain, seq)

        # 第一环不要求表里有「申请时间」：袋子确实躺在床旁回传单上，
        # 它就该在受理台露脸。缺哪一栏由字段级体检报，不在这一步拦。
        if seq != config.first.seq and not evidenced:
            report.unevidenced_stages.append(spec.stage)
            report.stopped_reason = f"「{spec.stage}」这一环床旁回传表里没有记录"
            break

        anchor = _anchor_for(chain, spec.stage)
        try:
            outcome = machine.advance(
                chain,
                seq,
                at=moment,
                source_anchor=anchor.display(),
                subject=subject,
            )
        except ChainTransitionError as exc:
            report.stopped_reason = exc.render()
            break

        report.outcomes.append(outcome)
        report.reached_seq = outcome.seq
        report.reached_stage = outcome.stage
        report.state = outcome.state.value

        if not outcome.ok:
            report.stopped_reason = outcome.reason
            break
        if outcome.code == "E_CONFIRMATION_MISSING":
            # 落节点了但停在待确认：人工确认点没落实，**不自动放行后续环节**
            report.stopped_reason = outcome.reason
            break

    # 表里记了、但链没走到的那几环：记成问题，不伪造审批
    _record_pending_evidence(chain, machine, report)

    return report


def _record_pending_evidence(
    chain: BagChain,
    machine: ChainMachine,
    report: BedsideAdvanceReport,
) -> None:
    """表里有证据、链却没放行的环节 → 记成一条可核对的问题。

    这条问题不是「这一环没做」，而是「这一环在床旁表上有记录，但链因前置
    确认点缺失没走到这里」。底稿上写清楚，现场才知道该去补哪一环。
    """
    reached = report.reached_seq
    if reached <= 0:
        return
    for seq in range(reached + 1, machine.config.last.seq + 1):
        spec = machine.config.by_seq(seq)
        if not has_bedside_evidence(chain, seq):
            continue
        report.pending_evidence.append(spec.stage)
        chain.add_issue(
            ChainIssue(
                code=EVIDENCE_PENDING_CODE,
                field_path=f"stages.seq={seq}",
                message=(
                    f"床旁回传表记着「{spec.stage}」，但链停在第 {reached} 环"
                    f"（{report.reached_stage}）没走到这一环"
                ),
                value=spec.stage,
                expected=spec.stage,
                source_row=report.source_row or None,
                severity="warn",
            )
        )


def build_stage_events(
    chain: BagChain,
    report: BedsideAdvanceReport,
    *,
    at: datetime,
    config_version: str = "",
    subject: str = "床旁投递",
    subject_dept: str = "",
    source_hash: str = "",
) -> list[StreamEvent]:
    """把这次推进落成回流事件（**逐条，不合并**）。

    一环一条 ``stage.advanced``：上屏时按环节顺序看得见链条怎么走的，
    断在第几环也一眼看得出来。
    """
    events: list[StreamEvent] = []
    for outcome in report.outcomes:
        node = outcome.node
        anchor = _anchor_for(chain, outcome.stage)
        events.append(
            stage_advanced_event(
                chain.bag_no,
                at=at,
                seq=outcome.seq,
                stage=outcome.stage,
                state=outcome.state.value,
                subject=subject,
                subject_dept=subject_dept,
                config_version=config_version,
                responsible=node.responsible.display if node and node.responsible else "",
                due_at=node.due_at if node else None,
                anchor=anchor,
                source_hash=source_hash,
                extra={
                    "source": "bedside_delivery",
                    "file_name": report.file_name,
                    "batch_id": report.batch_id,
                },
            )
        )
    return events
