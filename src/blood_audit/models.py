"""统一袋链内部结构（受理层模型）。

三种取数形态（FHIR 正式接口 / 只读视图 / 床旁文件投递）都必须产出**同一个**
袋链结构。本文件是那个结构的唯一定义处：

* **环节状态机**：11 个状态（见 :class:`StageState`），每一环由一个
  :class:`StageNode` 承载，带责任方、时限、幂等键与原文锚点。
* **事件链**：每次状态迁移产生一条 :class:`EventRecord`，只增不改。
* **七个子结构**：申请 / 知情同意 / 适应证判断 / 配血发血 / 临床输血 / 输中观察 /
  不良反应，外加血袋本身。

**脱敏硬约束（验收项）**：患者姓名与住院号**不落明细表、不建索引、不进统计
口径**，只在受理瞬间算出一个 ``patient_ref``（住院号后 4 位 + 稳定哈希）供链上
引用。本模型**根本没有**存放姓名与住院号的字段——不是"记得别填"，是"无处可填"。
明细表列与索引清单（:data:`PERSISTED_CHAIN_COLUMNS` / :data:`PERSISTED_INDEXES`）
因此永远不含患者标识，:func:`assert_redacted` 在落盘前再兜一道。
"""

from __future__ import annotations

import hashlib
import re
from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from collections.abc import Mapping as MappingABC
from typing import Any, Mapping

__all__ = [
    "ADMISSION_NO_FIELDS",
    "AdverseEventInfo",
    "BagChain",
    "BagInfo",
    "ChainIssue",
    "ConsentInfo",
    "DEFAULT_REF_SALT",
    "DispenseEvent",
    "DispenseInfo",
    "EventRecord",
    "FIELD_LABELS",
    "HandoverInfo",
    "IDENTIFIER_FIELDS",
    "IndicationInfo",
    "Observation",
    "PERSISTED_CHAIN_COLUMNS",
    "PERSISTED_INDEXES",
    "PERSISTED_STATISTICS_KEYS",
    "PATIENT_NAME_FIELDS",
    "ProcedureInfo",
    "RequestInfo",
    "RedactionError",
    "ResponsibleParty",
    "SkipInfo",
    "StageNode",
    "StageState",
    "Verdict",
    "VoidInfo",
    "assert_redacted",
    "make_patient_ref",
    "parse_iso_datetime",
]

#: 统一字段名 → 院内看懂的字段名（导出物、界面、原文锚点共用一张表）
FIELD_LABELS: dict[str, str] = {
    "bag_no": "袋号",
    "abo": "血型ABO",
    "rhd": "血型RhD",
    "volume_ml": "容量(ml)",
    "product_code": "产品编码",
    "request_no": "申请单号",
    "requesting_dept": "申请科室",
    "request_at": "申请时间",
    "priority": "优先级",
    "reason_code": "适应证码",
    "emergency": "急救标志",
    "crossmatch_result": "配血结果",
    "issued_at": "发血时间",
    "issued_by": "发血人",
    "procedure_started_at": "输血开始时间",
    "procedure_ended_at": "输血结束时间",
    "procedure_performed_by": "输血执行人",
    "consent_signed_at": "知情同意签署时间",
    "consent_signed_by": "知情同意签署人",
    "indication_approved_by": "适应证判断签字",
    "indication_approved_at": "适应证判断时间",
    "post_management_at": "输后管理时间",
    "post_management_by": "输后管理人",
    "adverse_event_at": "不良反应发现时间",
    "adverse_event_by": "不良反应发现人",
    "adverse_event_reaction": "不良反应表现",
    "adverse_event_measures": "处置措施",
    "adverse_event_outcome": "转归",
    "patient_ref": "脱敏患者标识",
    "dept": "记录科室",
    "recorder": "记录人",
}


# ---------------------------------------------------------------------------
# 环节状态机（11 状态）
# ---------------------------------------------------------------------------


class StageState(str, Enum):
    """一条袋链在某一时刻的状态。

    九个流程环节 + 两个分支终态 + 一个待确认态，共 11 个：

    * 九环节：申请 → 审批 → 配血 → 取血发血 → 临床输血 → 输中观察 → 输后管理
      （知情同意与适应证判断签字是**审批环内的两处人工确认点**，确认点缺任一
      时链停在 :attr:`PENDING_CONFIRM`，不自动放行后续环节）
    * 分支终态：不良反应处置中、已作废
    * 流程终态：已闭环
    """

    REQUESTED = "申请"
    PENDING_CONFIRM = "待确认"
    APPROVED = "审批"
    CROSSMATCHED = "配血"
    DISPENSED = "取血发血"
    TRANSFUSED = "临床输血"
    OBSERVED = "输中观察"
    POST_MANAGED = "输后管理"
    ADVERSE_HANDLING = "不良反应处置中"
    CLOSED = "已闭环"
    VOIDED = "已作废"

    @property
    def label(self) -> str:
        return self.value

    @property
    def is_terminal(self) -> bool:
        """终态：链不再向前推进。"""
        return self in _TERMINAL_STATES

    @classmethod
    def values(cls) -> tuple[str, ...]:
        return tuple(item.value for item in cls)


_TERMINAL_STATES: frozenset[StageState] = frozenset(
    {StageState.CLOSED, StageState.VOIDED}
)


@dataclass
class ResponsibleParty:
    """责任方：工号 + 科室（+ 值班时段）。

    责任方不是"某个人"，是"这个班次上的那个人"——值班表在后续任务落，本结构
    先把"工号 + 科室"两个必填位定死。
    """

    staff_id: str
    dept: str
    shift: str = ""

    @property
    def display(self) -> str:
        return f"{self.dept}·{self.staff_id}" if self.dept else self.staff_id

    def to_dict(self) -> dict[str, Any]:
        return {
            "staff_id": self.staff_id,
            "dept": self.dept,
            "shift": self.shift,
        }


@dataclass
class StageNode:
    """链上的一个环节节点。"""

    seq: int
    stage: str
    state: StageState
    responsible: ResponsibleParty | None = None
    started_at: datetime | None = None
    ended_at: datetime | None = None
    due_at: datetime | None = None
    idempotency_key: str = ""
    source_anchor: str = ""
    note: str = ""
    #: 节点标识（袋号 + 环节序号）。
    #:
    #: **幂等命中时返回的就是它**：审核岗在受理台上看到「重复回传」时，
    #: 能直接点回首次登记的那一环，而不是只看到一个键。
    node_id: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "seq": self.seq,
            "stage": self.stage,
            "state": self.state.value,
            "responsible": self.responsible.to_dict() if self.responsible else None,
            "started_at": _iso(self.started_at),
            "ended_at": _iso(self.ended_at),
            "due_at": _iso(self.due_at),
            "idempotency_key": self.idempotency_key,
            "source_anchor": self.source_anchor,
            "note": self.note,
            "node_id": self.node_id,
        }


@dataclass
class EventRecord:
    """事件链上的一条记录（只增不改）。

    每次状态迁移记：主体工号、时间、来源报文哈希、原文锚点（字段路径）。
    事件里**不存原始值**——只存坐标，坐标指向哪里由导出物去点。
    """

    seq: int
    kind: str
    bag_no: str
    at: datetime
    subject: str = ""
    source_hash: str = ""
    field_path: str = ""
    detail: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "seq": self.seq,
            "kind": self.kind,
            "bag_no": self.bag_no,
            "at": _iso(self.at),
            "subject": self.subject,
            "source_hash": self.source_hash,
            "field_path": self.field_path,
            "detail": dict(self.detail),
        }


# ---------------------------------------------------------------------------
# 七个子结构
# ---------------------------------------------------------------------------


@dataclass
class BagInfo:
    """血袋本身：袋号（主键）/ ISBT 128 编码 / 血型 / 容量。"""

    unit_number: str
    product_code: str = ""
    abo: str = ""
    rhd: str = ""
    collection_volume: int | None = None
    sibling_bag_no: str = ""  # 同一申请出的另一袋（有分单依据，不是一袋两发）

    def to_dict(self) -> dict[str, Any]:
        return {
            "unit_number": self.unit_number,
            "product_code": self.product_code,
            "abo": self.abo,
            "rhd": self.rhd,
            "collection_volume": self.collection_volume,
            "sibling_bag_no": self.sibling_bag_no,
        }


@dataclass
class RequestInfo:
    """用血申请：申请单号 / 申请科室 / 优先级（含急救标志）。"""

    request_no: str = ""
    requesting_dept: str = ""
    priority: str = "常规"
    reason_code: str = ""
    requested_at: datetime | None = None
    emergency: bool = False
    requested_abo: str = ""  # 申请单上的血型（相容性**只比对不判定**）
    patient_ref: str = ""  # 申请段自带的脱敏标识（与袋级不一致 → 待人工裁定）
    duplicate_request_no: str = ""  # 同一袋号对应的另一张申请单号

    @property
    def is_emergency(self) -> bool:
        """这一袋是不是急救用血。

        依据 R3（国卫医发〔2018〕8号 十七（二）3「医疗机构应当完善急救用血
        管理制度和流程，保障急救治疗需要」）：急救用血走优先通道并豁免前置
        审批。**急救标志字段本身属经验推断（待确认）**，因此这里只做行为
        分流（插队、缩短时限、豁免前置审批），**不产出判定结论**。
        """
        if self.emergency:
            return True
        return self.priority.strip() in {"急救", "紧急"}

    def to_dict(self) -> dict[str, Any]:
        return {
            "request_no": self.request_no,
            "requesting_dept": self.requesting_dept,
            "priority": self.priority,
            "reason_code": self.reason_code,
            "requested_at": _iso(self.requested_at),
            "emergency": self.emergency,
            "requested_abo": self.requested_abo,
            "patient_ref": self.patient_ref,
            "duplicate_request_no": self.duplicate_request_no,
        }


@dataclass
class ConsentInfo:
    """输血治疗知情同意（人工确认点 ①）。"""

    signed_at: datetime | None = None
    signed_by: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {"signed_at": _iso(self.signed_at), "signed_by": self.signed_by}


@dataclass
class IndicationInfo:
    """适应证判断（人工确认点 ②，医师签字）。"""

    approved_by: str = ""
    approved_at: datetime | None = None
    reason_code: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "approved_by": self.approved_by,
            "approved_at": _iso(self.approved_at),
            "reason_code": self.reason_code,
        }


@dataclass
class DispenseEvent:
    """一次发血事件。一袋两发时同一袋号会有两条。"""

    event_no: str = ""
    issued_at: datetime | None = None
    issued_by: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "event_no": self.event_no,
            "issued_at": _iso(self.issued_at),
            "issued_by": self.issued_by,
        }


@dataclass
class DispenseInfo:
    """配血与发血：配血结果 / 发血时间（**发血时间是跨段口径仲裁的分界**）。"""

    crossmatch_result: str = ""
    issued_at: datetime | None = None
    issued_by: str = ""
    events: list[DispenseEvent] = field(default_factory=list)

    @property
    def duplicate_issued_at(self) -> datetime | None:
        """第二袋血的发血时间（一袋两发判定用）。"""
        return self.events[1].issued_at if len(self.events) > 1 else None

    def to_dict(self) -> dict[str, Any]:
        return {
            "crossmatch_result": self.crossmatch_result,
            "issued_at": _iso(self.issued_at),
            "issued_by": self.issued_by,
            "events": [e.to_dict() for e in self.events],
        }


@dataclass
class ProcedureInfo:
    """临床输血执行：起止时间与执行人。"""

    started_at: datetime | None = None
    ended_at: datetime | None = None
    performed_by: str = ""
    patient_ref: str = ""  # 输血段自带的脱敏标识（与袋级不一致 → 待人工裁定）

    def to_dict(self) -> dict[str, Any]:
        return {
            "started_at": _iso(self.started_at),
            "ended_at": _iso(self.ended_at),
            "performed_by": self.performed_by,
            "patient_ref": self.patient_ref,
        }


@dataclass
class AdverseEventInfo:
    """输血不良反应：出现即强制开处置分支。

    **处置记录未填 → 分支不关闭**（R4）：`handled` 是算出来的，不是填出来的。
    """

    event_type: str = ""
    occurred_at: datetime | None = None
    reported_by: str = ""
    reported_to_dept: str = ""
    disposition_measure: str = ""
    disposition_at: datetime | None = None
    outcome: str = ""

    @property
    def handled(self) -> bool:
        """处置记录填齐了，分支才算关闭。

        三样都要有：**处置措施 + 处置时间 + 转归**。少转归这一样，审核底稿
        上就看不出这袋血最后怎么了——本院口径（金标准第 3 轮由输血科主任
        裁定）：处置措施填了但转归空白，分支不关闭。
        """
        return bool(
            self.disposition_measure.strip()
            and self.disposition_at
            and self.outcome.strip()
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "event_type": self.event_type,
            "occurred_at": _iso(self.occurred_at),
            "reported_by": self.reported_by,
            "reported_to_dept": self.reported_to_dept,
            "disposition_measure": self.disposition_measure,
            "disposition_at": _iso(self.disposition_at),
            "outcome": self.outcome,
            "handled": self.handled,
        }


@dataclass
class VoidInfo:
    """作废留痕：作废人 / 时间 / 理由。作废不可逆。"""

    voided_at: datetime | None = None
    voided_by: str = ""
    reason: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "voided_at": _iso(self.voided_at),
            "voided_by": self.voided_by,
            "reason": self.reason,
        }


@dataclass
class HandoverInfo:
    """跨班交接：交班人 / 接班人 / 交接时间。

    责任方变了 ≠ 漏环——有交接记录的责任转移不判超时。
    """

    from_staff: str = ""
    to_staff: str = ""
    at: datetime | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "from_staff": self.from_staff,
            "to_staff": self.to_staff,
            "at": _iso(self.at),
        }


@dataclass
class SkipInfo:
    """跳环留痕：理由 + 审批人。两者缺任一，跳环不成立（R2）。"""

    reason: str = ""
    approved_by: str = ""

    @property
    def complete(self) -> bool:
        return bool(self.reason.strip() and self.approved_by.strip())

    def to_dict(self) -> dict[str, Any]:
        return {"reason": self.reason, "approved_by": self.approved_by}


@dataclass
class ChainIssue:
    """受理期问题：字段路径 + 实际值回显 + 来源坐标。

    行级脏数据不抛异常也不静默丢弃，统一收成问题清单，在产物与界面里可见。
    """

    code: str
    field_path: str
    message: str
    value: Any = None
    expected: str | None = None
    source_row: int | None = None
    severity: str = "warn"

    def to_dict(self) -> dict[str, Any]:
        return {
            "code": self.code,
            "field_path": self.field_path,
            "message": self.message,
            "value": self.value,
            "expected": self.expected,
            "source_row": self.source_row,
            "severity": self.severity,
        }


@dataclass
class Observation:
    """输中观察条目（床旁回传）。"""

    item: str
    value: str
    observed_at: datetime | None
    recorder: str
    source_row: int
    patient_ref: str = ""  # 观察段自带的脱敏标识（挂错人 → 待人工裁定）

    def to_dict(self) -> dict[str, Any]:
        return {
            "observation_item": self.item,
            "observation_value": self.value,
            "observation_at": _iso(self.observed_at),
            "recorder": self.recorder,
            "source_row": self.source_row,
            "patient_ref": self.patient_ref,
        }


@dataclass
class Verdict:
    """一条判定：结论 + 环节 + 原文锚点 + 来源行号。

    依据必须能点回原始记录：``basis_anchor`` 形如
    ``投递表第 9 行 · 知情同意签署时间``，``source_row`` 是物理行号。
    """

    bag_no: str
    verdict: str
    stage: str
    basis_anchor: str
    source_row: int
    rule_id: str = ""
    detail: str = ""

    def to_row(self) -> dict[str, Any]:
        return {
            "bag_no": self.bag_no,
            "verdict": self.verdict,
            "stage": self.stage,
            "basis_anchor": self.basis_anchor,
            "source_row": self.source_row,
            "rule_id": self.rule_id,
            "detail": self.detail,
        }


@dataclass
class BagChain:
    """一条袋链：主键是袋号，其余环节按字段挂载。

    ``fields`` 是**唯一事实来源**（适配器往里落规范化后的值），``bag`` /
    ``request`` / ``consent`` / ``indication`` / ``dispense`` / ``procedure`` /
    ``adverse_event`` 是从它投影出来的**只读视图**——这样三种取数形态无论字段
    名怎么叫，最后都落在同一份内部结构上。
    """

    bag_no: str
    bag_no_raw: list[str] = field(default_factory=list)
    source_rows: list[int] = field(default_factory=list)
    fields: dict[str, Any] = field(default_factory=dict)
    fields_raw: dict[str, str] = field(default_factory=dict)
    field_rows: dict[str, int] = field(default_factory=dict)
    observations: list[Observation] = field(default_factory=list)
    issues: list[ChainIssue] = field(default_factory=list)
    patient_ref: str | None = None
    stages: list[StageNode] = field(default_factory=list)
    events: list[EventRecord] = field(default_factory=list)
    source_kind: str = ""
    #: 本链的来源**能作证**的规范字段（缺项判断只对这些字段下）。
    #:
    #: 床旁投递表本就不带「适应证判断签字」「申请单号」这些栏——那是临床侧
    #: 系统的事。拿一张床旁表就判「缺适应证判断」，等于把**这一栏不存在**
    #: 误报成**这一栏没填**，现场会被这种假警报淹掉。所以受理层要把自己
    #: 带了哪些栏登记下来，判定内核只对登记在册的字段下「缺项」结论。
    #:
    #: 空集 = 未声明覆盖范围（按**完整袋链**处理，九个环节都可判）。
    covered_fields: frozenset[str] = frozenset()
    #: 取数降级标记：正式接口不可达、改走床旁文件投递时为 True。
    #: **不静默改数**——降级期的袋链照样判，但必须让审核岗看得见来源变了。
    degraded: bool = False
    degraded_from: str = ""

    # -- 只读视图 ---------------------------------------------------------

    def get(self, name: str) -> Any:
        return self.fields.get(name)

    def covers_field(self, name: str) -> bool:
        """本来源是否为这一字段作证。

        未声明覆盖范围（``covered_fields`` 为空）时按**完整袋链**处理——
        判定内核对九个环节都可下「缺项」结论。
        """
        if not self.covered_fields:
            return True
        return name in self.covered_fields

    @property
    def bag(self) -> BagInfo:
        return BagInfo(
            unit_number=self.bag_no,
            product_code=str(self.fields.get("product_code") or ""),
            abo=str(self.fields.get("abo") or ""),
            rhd=str(self.fields.get("rhd") or ""),
            collection_volume=_as_int(self.fields.get("volume_ml")),
            sibling_bag_no=str(self.fields.get("sibling_bag_no") or ""),
        )

    @property
    def request(self) -> RequestInfo:
        return RequestInfo(
            request_no=str(self.fields.get("request_no") or ""),
            requesting_dept=str(
                self.fields.get("requesting_dept") or self.fields.get("dept") or ""
            ),
            priority=str(self.fields.get("priority") or "常规"),
            reason_code=str(self.fields.get("reason_code") or ""),
            requested_at=_as_dt(self.fields.get("request_at")),
            emergency=_as_bool(self.fields.get("emergency")),
            requested_abo=str(self.fields.get("requested_abo") or ""),
            patient_ref=str(self.fields.get("request_patient_ref") or ""),
            duplicate_request_no=str(self.fields.get("duplicate_request_no") or ""),
        )

    @property
    def consent(self) -> ConsentInfo:
        return ConsentInfo(
            signed_at=_as_dt(self.fields.get("consent_signed_at")),
            signed_by=str(self.fields.get("consent_signed_by") or ""),
        )

    @property
    def indication(self) -> IndicationInfo:
        return IndicationInfo(
            approved_by=str(self.fields.get("indication_approved_by") or ""),
            approved_at=_as_dt(self.fields.get("indication_approved_at")),
            reason_code=str(
                self.fields.get("indication_reason_code")
                or self.fields.get("reason_code")
                or ""
            ),
        )

    @property
    def dispense(self) -> DispenseInfo:
        return DispenseInfo(
            crossmatch_result=str(self.fields.get("crossmatch_result") or ""),
            issued_at=_as_dt(self.fields.get("issued_at")),
            issued_by=str(self.fields.get("issued_by") or ""),
            events=_dispense_events(self.fields.get("dispense_events")),
        )

    @property
    def procedure(self) -> ProcedureInfo:
        return ProcedureInfo(
            started_at=_as_dt(self.fields.get("procedure_started_at")),
            ended_at=_as_dt(self.fields.get("procedure_ended_at")),
            performed_by=str(self.fields.get("procedure_performed_by") or ""),
            patient_ref=str(self.fields.get("procedure_patient_ref") or ""),
        )

    @property
    def adverse_event(self) -> AdverseEventInfo:
        """不良反应：优先读对象形态（``adverse_event``），退回扁平字段。"""
        payload = self.fields.get("adverse_event")
        if isinstance(payload, MappingABC):
            return AdverseEventInfo(
                event_type=str(payload.get("event_type") or ""),
                occurred_at=_as_dt(payload.get("occurred_at")),
                reported_by=str(payload.get("reported_by") or ""),
                reported_to_dept=str(payload.get("reported_to_dept") or ""),
                disposition_measure=str(payload.get("disposition_measure") or ""),
                disposition_at=_as_dt(payload.get("disposition_at")),
                outcome=str(payload.get("outcome") or ""),
            )
        return AdverseEventInfo(
            event_type=str(self.fields.get("adverse_event_type") or ""),
            occurred_at=_as_dt(self.fields.get("adverse_event_at")),
            reported_by=str(self.fields.get("adverse_event_by") or ""),
            reported_to_dept=str(self.fields.get("adverse_event_reported_to_dept") or ""),
            disposition_measure=str(self.fields.get("adverse_event_measures") or ""),
            disposition_at=_as_dt(self.fields.get("adverse_event_disposition_at")),
            outcome=str(self.fields.get("adverse_event_outcome") or ""),
        )

    @property
    def void_info(self) -> VoidInfo:
        """作废留痕（撤销未发血的申请 / 误发袋次作废）。"""
        return VoidInfo(
            voided_at=_as_dt(self.fields.get("voided_at")),
            voided_by=str(self.fields.get("voided_by") or ""),
            reason=str(self.fields.get("void_reason") or ""),
        )

    @property
    def handover(self) -> HandoverInfo:
        """跨班交接记录（有交接记录的责任转移不判漏环）。"""
        payload = self.fields.get("handover")
        if isinstance(payload, MappingABC):
            return HandoverInfo(
                from_staff=str(payload.get("from") or ""),
                to_staff=str(payload.get("to") or ""),
                at=_as_dt(payload.get("at")),
            )
        return HandoverInfo(
            from_staff=str(self.fields.get("handover_from") or ""),
            to_staff=str(self.fields.get("handover_to") or ""),
            at=_as_dt(self.fields.get("handover_at")),
        )

    @property
    def skip(self) -> SkipInfo:
        """跳环留痕：理由 + 审批人（R2）。"""
        return SkipInfo(
            reason=str(self.fields.get("skip_reason") or ""),
            approved_by=str(self.fields.get("skip_approved_by") or ""),
        )

    @property
    def stage(self) -> str:
        """当前环节名（最后推进到的那个节点）。"""
        return self.stages[-1].stage if self.stages else ""

    @property
    def state(self) -> StageState:
        """当前状态。链还没起步时是「申请」。"""
        return self.stages[-1].state if self.stages else StageState.REQUESTED

    # -- 落库 -------------------------------------------------------------

    def add_issue(self, issue: ChainIssue) -> None:
        self.issues.append(_scrub_issue(issue))

    def add_stage(self, node: StageNode) -> StageNode:
        self.stages.append(node)
        return node

    def add_event(self, event: EventRecord) -> EventRecord:
        self.events.append(event)
        return event

    def to_persisted_dict(self) -> dict[str, Any]:
        """明细表一行（袋链主表）。

        **只含** :data:`PERSISTED_CHAIN_COLUMNS` 白名单里的列——患者姓名与住院号
        结构上无处可放。这里再过一道 :func:`assert_redacted` 兜底。
        """
        row: dict[str, Any] = {
            "bag_no": self.bag_no,
            "request_no": self.request.request_no,
            "requesting_dept": self.request.requesting_dept,
            "priority": self.request.priority,
            "emergency": self.request.emergency,
            "abo": self.bag.abo,
            "rhd": self.bag.rhd,
            "requested_abo": self.request.requested_abo,
            "volume_ml": self.bag.collection_volume,
            "product_code": self.bag.product_code,
            "sibling_bag_no": self.bag.sibling_bag_no,
            "crossmatch_result": self.dispense.crossmatch_result,
            "issued_at": _iso(self.dispense.issued_at),
            "issued_by": self.dispense.issued_by,
            "dispense_event_count": len(self.dispense.events),
            "duplicate_issued_at": _iso(self.dispense.duplicate_issued_at),
            "consent_signed_at": _iso(self.consent.signed_at),
            "consent_signed_by": self.consent.signed_by,
            "indication_approved_by": self.indication.approved_by,
            "indication_approved_at": _iso(self.indication.approved_at),
            "procedure_started_at": _iso(self.procedure.started_at),
            "procedure_ended_at": _iso(self.procedure.ended_at),
            "post_management_at": _iso(_as_dt(self.fields.get("post_management_at"))),
            "post_management_by": str(self.fields.get("post_management_by") or ""),
            "adverse_event_at": _iso(self.adverse_event.occurred_at),
            "adverse_event_type": self.adverse_event.event_type,
            "adverse_event_disposition_at": _iso(self.adverse_event.disposition_at),
            "adverse_event_handled": self.adverse_event.handled,
            "voided_at": _iso(self.void_info.voided_at),
            "voided_by": self.void_info.voided_by,
            "void_reason": self.void_info.reason,
            "skip_reason": self.skip.reason,
            "skip_approved_by": self.skip.approved_by,
            "handover_from": self.handover.from_staff,
            "handover_to": self.handover.to_staff,
            "handover_at": _iso(self.handover.at),
            "patient_ref": self.patient_ref or "",
            "stage": self.stage,
            "stage_seq": self.stages[-1].seq if self.stages else 0,
            "closed_at": _iso(
                self.stages[-1].ended_at if self.stages else None
            ),
        }
        missing = [c for c in PERSISTED_CHAIN_COLUMNS if c not in row]
        if missing:  # pragma: no cover - 白名单与实现不同步时的护栏
            raise RedactionError(f"明细表列白名单与实现不同步，缺列：{missing}")
        assert_redacted(row)
        return row

    def to_dict(self) -> dict[str, Any]:
        payload = {
            "bag_no": self.bag_no,
            "bag_no_raw": self.bag_no_raw,
            "source_rows": self.source_rows,
            "source_kind": self.source_kind,
            "degraded": self.degraded,
            "degraded_from": self.degraded_from,
            "patient_ref": self.patient_ref,
            "fields": {
                k: (v.isoformat(sep=" ") if isinstance(v, datetime) else v)
                for k, v in self.fields.items()
            },
            "fields_raw": self.fields_raw,
            "field_rows": self.field_rows,
            "observations": [o.to_dict() for o in self.observations],
            "issues": [i.to_dict() for i in self.issues],
            "stages": [s.to_dict() for s in self.stages],
            "events": [e.to_dict() for e in self.events],
            "stages_view": {
                "bag": self.bag.to_dict(),
                "request": self.request.to_dict(),
                "consent": self.consent.to_dict(),
                "indication": self.indication.to_dict(),
                "dispense": self.dispense.to_dict(),
                "procedure": self.procedure.to_dict(),
                "adverse_event": self.adverse_event.to_dict(),
                "void": self.void_info.to_dict(),
                "handover": self.handover.to_dict(),
                "skip": self.skip.to_dict(),
            },
        }
        # 出口再兜一道：袋链的对外形态（接口响应、导出文件、事件载荷）里，
        # 登记过的患者原值一律换成占位符。
        payload = _scrub_payload(payload)
        assert_redacted(payload)
        return payload


# ---------------------------------------------------------------------------
# 脱敏
# ---------------------------------------------------------------------------

def _scrub_payload(payload: Any) -> Any:
    """把载荷里登记过的患者原值换成占位符（**只改值，不动键名**）。

    延迟导入 :mod:`blood_audit.ingest.redact`：受理层依赖本模块，脱敏器又
    要用本模块的字段表与哈希函数，直接互相 import 会成环。

    键名一律原样保留：键名命中患者标识说明有人绕过了受理层直接往袋链里塞
    字段，那是**结构性事故**，要由 :func:`assert_redacted` 大声报错，不能在
    这里被悄悄吞掉。
    """
    from .ingest.redact import scrub_values

    return scrub_values(payload)


def _scrub_issue(issue: ChainIssue) -> ChainIssue:
    """问题清单里的**值回显**也要过脱敏器。

    值回显是受理层最有用的诊断手段（「期望 ISO8601 时间，实得 2026/1/3」），
    但回显的那一格**有可能正好是患者姓名**——床旁表把姓名填进了科室栏，
    这时候回显原值等于把患者标识挂在了错误消息上。
    """
    from .ingest.redact import scrub_value

    issue.value = scrub_value(issue.value)
    issue.message = scrub_value(issue.message)
    return issue


#: 患者姓名字段（不得落库）
PATIENT_NAME_FIELDS: frozenset[str] = frozenset(
    {"patient_name", "姓名", "患者姓名", "病人姓名"}
)
#: 住院号字段（不得落库）
ADMISSION_NO_FIELDS: frozenset[str] = frozenset(
    {"admission_no", "inpatient_no", "adm_no", "住院号", "病案号"}
)
#: 一律不得落库的患者标识字段
IDENTIFIER_FIELDS: frozenset[str] = frozenset(
    PATIENT_NAME_FIELDS
    | ADMISSION_NO_FIELDS
    | {"id_card", "身份证号", "phone", "联系电话", "mobile", "手机号"}
)

#: 稳定哈希的默认盐。**生产必须用 BLOOD_REF_SALT 覆盖**（换盐会让历史
#: patient_ref 全部变化，跨轮对账会断）。
DEFAULT_REF_SALT = "blood-audit-default-salt"

_NON_DIGIT_RE = re.compile(r"\D")

#: 严格的时间形态（正则锚定；不静默把 2026/1/3 当成 2026-01-03）
_TIMESTAMP_RE = re.compile(r"^(\d{4})-(\d{2})-(\d{2})[ T](\d{2}):(\d{2})(?::(\d{2}))?$")


class RedactionError(ValueError):
    """载荷里出现了不该落库的患者标识。"""


def make_patient_ref(admission_no: str, salt: str = DEFAULT_REF_SALT) -> str:
    """算脱敏标识：住院号后 4 位 + 稳定哈希。

    * 同一个住院号，在同一个盐下，**永远**得到同一个 ``patient_ref``；
    * 不同住院号不碰撞（哈希取 8 位十六进制）；
    * 换盐后哈希变化（因此盐必须由环境变量固定并留档）；
    * 原住院号**不落库**，只留后 4 位用于人工核对。
    """
    raw = (admission_no or "").strip()
    digits = _NON_DIGIT_RE.sub("", raw)
    last4 = digits[-4:] if digits else ""
    digest = hashlib.sha256(f"{salt}|{raw}".encode("utf-8")).hexdigest()[:8]
    return f"{last4}-{digest}"


def assert_redacted(payload: Any, *, path: str = "") -> None:
    """递归检查载荷里没有患者标识字段；发现即抛 :class:`RedactionError`。

    只按**键名**判定：自由文本备注里碰巧出现姓名不误伤，但任何以姓名字段名
    落库的写法都会被拦下——这是"不落明细表、不建索引"的结构性保证。
    """
    if isinstance(payload, MappingABC):
        for key, value in payload.items():
            key_text = str(key)
            if key_text in IDENTIFIER_FIELDS:
                raise RedactionError(
                    f"载荷里出现患者标识字段 {key_text!r}"
                    f"（位置 {path or '<root>'}）：患者姓名与住院号不得落库"
                )
            assert_redacted(value, path=f"{path}.{key_text}" if path else key_text)
    elif isinstance(payload, (list, tuple, set)):
        for index, item in enumerate(payload):
            assert_redacted(item, path=f"{path}[{index}]")


#: 袋链明细表的列白名单（患者标识不在其中）
PERSISTED_CHAIN_COLUMNS: tuple[str, ...] = (
    "bag_no",
    "request_no",
    "requesting_dept",
    "priority",
    "emergency",
    "abo",
    "rhd",
    "requested_abo",
    "volume_ml",
    "product_code",
    "sibling_bag_no",
    "crossmatch_result",
    "issued_at",
    "issued_by",
    "dispense_event_count",
    "duplicate_issued_at",
    "consent_signed_at",
    "consent_signed_by",
    "indication_approved_by",
    "indication_approved_at",
    "procedure_started_at",
    "procedure_ended_at",
    "post_management_at",
    "post_management_by",
    "adverse_event_at",
    "adverse_event_type",
    "adverse_event_disposition_at",
    "adverse_event_handled",
    "voided_at",
    "voided_by",
    "void_reason",
    "skip_reason",
    "skip_approved_by",
    "handover_from",
    "handover_to",
    "handover_at",
    "patient_ref",
    "stage",
    "stage_seq",
    "closed_at",
)

#: 明细表上的索引（唯一键 + 查询键；**不含任何患者标识**）
PERSISTED_INDEXES: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("ux_bag_chain_bag_no", ("bag_no",)),
    ("ix_bag_chain_request_no", ("request_no",)),
    ("ix_bag_chain_dept_stage", ("requesting_dept", "stage")),
)

#: 统计口径允许的维度（漏环率、超时率按科室与环节聚合）。
#: **袋号与患者标识都不在其中**——统计只回答"哪个科室哪一环容易掉"，不回答
#: "哪一袋血的哪位患者"。
PERSISTED_STATISTICS_KEYS: tuple[str, ...] = (
    "requesting_dept",
    "stage",
    "state",
    "issued_at",
    "closed_at",
)


# ---------------------------------------------------------------------------
# 小工具
# ---------------------------------------------------------------------------


def _iso(value: datetime | None) -> str | None:
    return value.isoformat(sep=" ") if value else None


def parse_iso_datetime(text: str) -> datetime | None:
    """严格解析 ISO 时间；不合形态返回 ``None``（**不做静默纠正**）。

    受理层要报错、要回显原值，所以这里只回答"是不是这个形态"；要报错的地方
    由 :func:`blood_audit.ingest.normalize.parse_timestamp` 负责。
    """
    matched = _TIMESTAMP_RE.match((text or "").strip())
    if not matched:
        return None
    year, month, day, hour, minute, second = matched.groups()
    return datetime(
        int(year), int(month), int(day), int(hour), int(minute), int(second or 0)
    )


def _as_dt(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        return value
    if isinstance(value, str):
        return parse_iso_datetime(value)
    return None


def _as_int(value: Any) -> int | None:
    if isinstance(value, int):
        return value
    if isinstance(value, str) and value.strip().isdigit():
        return int(value.strip())
    return None


def _as_bool(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return bool(value)
    if isinstance(value, str):
        text = value.strip().lower()
        if text in {"是", "true", "1", "yes", "y", "急救"}:
            return True
        if text in {"", "否", "false", "0", "no", "n"}:
            return False
    return False


def _dispense_events(value: Any) -> list[DispenseEvent]:
    """把发血事件列表折成 :class:`DispenseEvent` 列表（一袋两发时两条）。"""
    if not isinstance(value, (list, tuple)):
        return []
    events: list[DispenseEvent] = []
    for item in value:
        if not isinstance(item, MappingABC):
            continue
        events.append(
            DispenseEvent(
                event_no=str(item.get("event_no") or ""),
                issued_at=_as_dt(item.get("issued_at")),
                issued_by=str(item.get("issued_by") or ""),
            )
        )
    return events
