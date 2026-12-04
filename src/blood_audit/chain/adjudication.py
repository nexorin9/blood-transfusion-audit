"""跨段口径仲裁的落地层：**冲突挂起等人裁定，裁定后回写、链继续往前走**。

仲裁规则本身在 :mod:`.arbitration`（**以发血时间为界**：发血前以血库为准、
发血后以床旁为准、跨界冲突不猜）。本模块补上仲裁规则缺的三件事：

1. **冲突条目单列**：两边各记一份的字段**不再被静默合并**——血库侧与床旁侧
   的时间与值都留在袋链上（``fields["cross_records"]``），谁也不覆盖谁；
2. **挂起等人裁定**：真冲突把链停在当前环节标成「待裁定」，裁定请求带着
   责任科室落进台账，总览上标黄；
3. **裁定回写**：人工裁定后把选中的那一份写回链上，记裁定人、时间与理由，
   冲突解除，链继续往前走。

**为什么不能自动取一边**：跨在发血时间两侧的两条记录，一边说的是「还没发血
时发生的事」，一边说的是「东西已经在床旁时发生的事」——系统手里没有第三条
信息能判断哪个是真的。猜错的那一次，就是一条错误的审核记录，而审核记录是要
拿给医务科和评审专家看的。

**谁裁定**：裁定请求发给**对应责任科室**（该环节的责任方）。裁定结论必须带
**裁定人 + 时间 + 理由**——只有结论没有理由的裁定，事后没法复核，等于没裁。
"""

from __future__ import annotations

import threading
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Callable, Mapping

from ..models import BagChain
from .arbitration import (
    DEFAULT_TOLERANCE_SECONDS,
    SIDE_BEDSIDE,
    SIDE_BLOOD_BANK,
    STATUS_CONFLICT,
    ArbitrationResult,
    Candidate,
    ContestedItem,
    arbitrate,
    boundary_of,
)

__all__ = [
    "ADJUDICATION_CODES",
    "CROSS_RECORDS_KEY",
    "SIDE_LABELS",
    "STATUS_PENDING",
    "STATUS_RESOLVED",
    "AdjudicationDecision",
    "AdjudicationError",
    "AdjudicationLedger",
    "AdjudicationOutcome",
    "ArbitrationReport",
    "ArbitrationRequest",
    "CHAIN_FIELDS",
    "ContestedField",
    "CrossRecord",
    "apply_choice",
    "arbitrate_chain",
    "build_contested_items",
    "collect_cross_records",
    "make_request",
]

#: 跨段记录在袋链上的存放位置（``chain.fields`` 里的键）
CROSS_RECORDS_KEY = "cross_records"

#: 已裁定结论在袋链上的存放位置（``chain.fields`` 里的键）。
#:
#: 裁定过的那一条**不再重判**——下一次仲裁时按裁定结论取值，而不是又拿回
#: 两条说法再吵一遍。
DECISIONS_KEY = "arbitration_decisions"

#: 两侧的现场叫法（界面与审核记录里用中文说）
SIDE_LABELS: dict[str, str] = {
    SIDE_BLOOD_BANK: "血库",
    SIDE_BEDSIDE: "床旁",
}

#: 裁定请求的状态
STATUS_PENDING = "pending"
STATUS_RESOLVED = "resolved"

#: 裁定层的固定错误码（与仲裁层的码分表，Task 47 合并成一张）
ADJUDICATION_CODES: dict[str, dict[str, str]] = {
    "E_ARBITRATION_PENDING": {
        "含义": "血库与床旁两套记录跨发血时间冲突，链停在当前环节等人裁定",
        "处置": "由责任科室在受理台上选一边并写明理由；裁定前系统不自动取一边",
    },
    "E_ARBITRATION_NO_REQUEST": {
        "含义": "该袋次上没有待裁定的跨段冲突",
        "处置": "确认袋号与环节；已裁定过的冲突不会重复开裁定请求",
    },
    "E_ARBITRATION_ALREADY_RESOLVED": {
        "含义": "这条跨段冲突已经被裁定过",
        "处置": "在裁定记录里查当时的裁定人与理由；同一冲突不重复裁定",
    },
    "E_ARBITRATION_SIDE_INVALID": {
        "含义": "裁定选的来源侧不存在",
        "处置": "只能选血库侧或床旁侧；选错来源会让链上多出一条没有依据的记录",
    },
    "E_ARBITRATION_CHAIN_MISSING": {
        "含义": "找不到要裁定的袋链",
        "处置": "确认袋号；该袋次可能尚未进链或已从在途列表移出",
    },
}


class AdjudicationError(RuntimeError):
    """裁定层的失败：码固定，处置动作可执行。"""

    def __init__(
        self,
        message: str,
        *,
        code: str,
        field_path: str = "",
        value: Any = None,
    ) -> None:
        self.code = code
        self.field_path = field_path
        self.value = value
        super().__init__(message)

    def to_dict(self) -> dict[str, Any]:
        return {
            "code": self.code,
            "message": str(self),
            "field_path": self.field_path,
            "value": self.value,
            "meaning": ADJUDICATION_CODES.get(self.code, {}).get("含义", ""),
            "action": ADJUDICATION_CODES.get(self.code, {}).get("处置", ""),
        }


# ---------------------------------------------------------------------------
# 跨段记录
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class CrossRecord:
    """一条跨段记录：同一个字段，血库侧与床旁侧各记了一份。

    ``value`` 与 ``at`` 都留着——**谁也不覆盖谁**。哪一份算数，由仲裁规则
    按发血时间说了算；算不出来就挂起等人裁定。
    """

    field_path: str
    side: str
    at: datetime | None = None
    value: Any = None
    source_anchor: str = ""
    staff_id: str = ""

    @property
    def side_label(self) -> str:
        return SIDE_LABELS.get(self.side, self.side)

    def to_dict(self) -> dict[str, Any]:
        return {
            "field_path": self.field_path,
            "side": self.side,
            "side_label": self.side_label,
            "at": self.at.isoformat(sep=" ") if isinstance(self.at, datetime) else self.at,
            "value": self.value.isoformat(sep=" ") if isinstance(self.value, datetime) else self.value,
            "source_anchor": self.source_anchor,
            "staff_id": self.staff_id,
        }

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> "CrossRecord":
        value = payload.get("value")
        at = payload.get("at")
        return cls(
            field_path=str(payload.get("field_path") or ""),
            side=str(payload.get("side") or ""),
            at=_as_dt(at),
            value=_as_dt(value) if isinstance(value, str) and _looks_like_time(value) else value,
            source_anchor=str(payload.get("source_anchor") or ""),
            staff_id=str(payload.get("staff_id") or ""),
        )


@dataclass(frozen=True)
class ContestedField:
    """一个**可回写**的袋链字段：它在链上的位置、属于哪一环、怎么读写。"""

    field_path: str
    stage: str
    label: str
    getter: Callable[[BagChain], Any]
    setter: Callable[[BagChain, Any], None]
    kind: str = "timestamp"

    def read(self, chain: BagChain) -> Any:
        return self.getter(chain)

    def write(self, chain: BagChain, value: Any) -> None:
        self.setter(chain, value)


#: 会被跨段仲裁的字段 → 它在链上的位置。
#:
#: 只有**链上真有这个字段**才可能被两边各记一份；没有落点的字段不进这张表
#: （裁定了也写不回去，等于白裁）。
#:
#: **读写都落在 ``chain.fields`` 上**：袋链的 ``bag`` / ``request`` /
#: ``procedure`` 这些是**只读投影**（每次访问都从 ``fields`` 现搭一份），
#: 往投影对象上写等于写进临时对象，改完就没了。
CHAIN_FIELDS: dict[str, ContestedField] = {
    "consent_signed_at": ContestedField(
        field_path="consent_signed_at",
        stage="输血治疗知情同意",
        label="知情同意签署时间",
        getter=lambda chain: chain.fields.get("consent_signed_at"),
        setter=lambda chain, value: chain.fields.__setitem__("consent_signed_at", value),
    ),
    "indication_approved_at": ContestedField(
        field_path="indication_approved_at",
        stage="适应证判断",
        label="适应证判断签字时间",
        getter=lambda chain: chain.fields.get("indication_approved_at"),
        setter=lambda chain, value: chain.fields.__setitem__(
            "indication_approved_at", value
        ),
    ),
    "crossmatch_result": ContestedField(
        field_path="crossmatch_result",
        stage="配血",
        label="配血结果",
        getter=lambda chain: chain.fields.get("crossmatch_result"),
        setter=lambda chain, value: chain.fields.__setitem__("crossmatch_result", value),
        kind="text",
    ),
    "issued_at": ContestedField(
        field_path="issued_at",
        stage="取血发血",
        label="发血时间",
        getter=lambda chain: chain.fields.get("issued_at"),
        setter=lambda chain, value: chain.fields.__setitem__("issued_at", value),
    ),
    "procedure_started_at": ContestedField(
        field_path="procedure_started_at",
        stage="临床输血",
        label="输血开始时间",
        getter=lambda chain: chain.fields.get("procedure_started_at"),
        setter=lambda chain, value: chain.fields.__setitem__("procedure_started_at", value),
    ),
    "procedure_ended_at": ContestedField(
        field_path="procedure_ended_at",
        stage="临床输血",
        label="输血结束时间",
        getter=lambda chain: chain.fields.get("procedure_ended_at"),
        setter=lambda chain, value: chain.fields.__setitem__("procedure_ended_at", value),
    ),
    "post_management_at": ContestedField(
        field_path="post_management_at",
        stage="输血后管理",
        label="输后管理时间",
        getter=lambda chain: chain.fields.get("post_management_at"),
        setter=lambda chain, value: chain.fields.__setitem__("post_management_at", value),
    ),
}


# ---------------------------------------------------------------------------
# 裁定请求与裁定结论
# ---------------------------------------------------------------------------


@dataclass
class ArbitrationRequest:
    """一条**待裁定**的跨段冲突。"""

    request_id: str
    bag_no: str
    stage: str
    field_name: str
    label: str
    reason: str
    code: str = "E_ARBITRATION_PENDING"
    issued_at: datetime | None = None
    blood_bank: dict[str, Any] = field(default_factory=dict)
    bedside: dict[str, Any] = field(default_factory=dict)
    responsible_dept: str = ""
    responsible_staff: str = ""
    created_at: datetime = field(default_factory=datetime.now)
    status: str = STATUS_PENDING
    resolved_at: datetime | None = None
    decision: dict[str, Any] = field(default_factory=dict)

    @property
    def pending(self) -> bool:
        return self.status == STATUS_PENDING

    def side_payload(self, side: str) -> dict[str, Any]:
        return dict(self.blood_bank if side == SIDE_BLOOD_BANK else self.bedside)

    def to_dict(self) -> dict[str, Any]:
        return {
            "request_id": self.request_id,
            "bag_no": self.bag_no,
            "stage": self.stage,
            "field_name": self.field_name,
            "label": self.label,
            "reason": self.reason,
            "code": self.code,
            "issued_at": self.issued_at.isoformat(sep=" ") if self.issued_at else None,
            "blood_bank": dict(self.blood_bank),
            "bedside": dict(self.bedside),
            "responsible_dept": self.responsible_dept,
            "responsible_staff": self.responsible_staff,
            "created_at": self.created_at.isoformat(sep=" "),
            "status": self.status,
            "resolved_at": self.resolved_at.isoformat(sep=" ") if self.resolved_at else None,
            "decision": dict(self.decision),
        }


@dataclass
class AdjudicationDecision:
    """人工裁定结论：选哪一边、谁裁的、什么时候裁的、为什么裁。"""

    request_id: str
    bag_no: str
    stage: str
    field_name: str
    label: str
    chosen_side: str
    chosen_value: Any
    chosen_at: datetime | None
    adjudicator: str
    adjudicator_dept: str
    at: datetime
    reason: str

    @property
    def chosen_side_label(self) -> str:
        return SIDE_LABELS.get(self.chosen_side, self.chosen_side)

    def to_dict(self) -> dict[str, Any]:
        return {
            "request_id": self.request_id,
            "bag_no": self.bag_no,
            "stage": self.stage,
            "field_name": self.field_name,
            "label": self.label,
            "chosen_side": self.chosen_side,
            "chosen_side_label": self.chosen_side_label,
            "chosen_value": self.chosen_value.isoformat(sep=" ")
            if isinstance(self.chosen_value, datetime)
            else self.chosen_value,
            "chosen_at": self.chosen_at.isoformat(sep=" ") if self.chosen_at else None,
            "adjudicator": self.adjudicator,
            "adjudicator_dept": self.adjudicator_dept,
            "at": self.at.isoformat(sep=" "),
            "reason": self.reason,
        }


@dataclass
class AdjudicationOutcome:
    """一次仲裁或裁定的结论（接口与台账共用这一种形态）。

    * ``applied`` —— 边界清楚、已按口径写回链上的字段；
    * ``requests`` —— 本次挂起的待裁定请求（带责任科室）；
    * ``decision`` —— 人工裁定的结论（裁定人 / 时间 / 理由）。
    """

    bag_no: str
    status: str
    code: str = ""
    reason: str = ""
    requests: list[ArbitrationRequest] = field(default_factory=list)
    applied: list[dict[str, Any]] = field(default_factory=list)
    decision: dict[str, Any] = field(default_factory=dict)
    events: list[Any] = field(default_factory=list)

    @property
    def pending(self) -> bool:
        """挂起等人裁定。"""
        return self.status == "pending"

    @property
    def ok(self) -> bool:
        """没有挂起（要么边界清楚，要么已裁定）。"""
        return self.status in {"applied", "resolved"}

    def to_dict(self) -> dict[str, Any]:
        return {
            "bag_no": self.bag_no,
            "status": self.status,
            "code": self.code,
            "reason": self.reason,
            "requests": [item.to_dict() for item in self.requests],
            "applied": [dict(item) for item in self.applied],
            "decision": dict(self.decision),
        }


# ---------------------------------------------------------------------------
# 待裁定台账
# ---------------------------------------------------------------------------


class AdjudicationLedger:
    """待裁定台账：谁在等裁定、等哪一条、等了多久、裁完说了什么。

    **只增不改**：裁定结论写进去就不改，重复裁定同一条会被拒。
    """

    def __init__(self) -> None:
        self._requests: dict[str, ArbitrationRequest] = {}
        self._decisions: dict[str, AdjudicationDecision] = {}
        self._lock = threading.RLock()

    def open(self, request: ArbitrationRequest) -> ArbitrationRequest:
        """开一条待裁定请求。

        **同一个冲突重复开只留一条**（``request_id`` 稳定）——重复回传不制造
        第二条待裁定记录。
        """
        with self._lock:
            existing = self._requests.get(request.request_id)
            if existing is not None:
                return existing
            self._requests[request.request_id] = request
            return request

    def get(self, request_id: str) -> ArbitrationRequest | None:
        with self._lock:
            return self._requests.get(request_id)

    def pending(self, bag_no: str = "") -> list[ArbitrationRequest]:
        with self._lock:
            return [
                item
                for item in self._requests.values()
                if item.pending and (not bag_no or item.bag_no == bag_no)
            ]

    def all(self, bag_no: str = "") -> list[ArbitrationRequest]:
        with self._lock:
            return [
                item for item in self._requests.values() if not bag_no or item.bag_no == bag_no
            ]

    def resolve(
        self, request_id: str, decision: AdjudicationDecision
    ) -> ArbitrationRequest:
        """裁定落账：结论写进去，冲突解除。"""
        with self._lock:
            request = self._requests.get(request_id)
            if request is None:
                raise AdjudicationError(
                    f"找不到待裁定的跨段冲突（{request_id}）",
                    code="E_ARBITRATION_NO_REQUEST",
                    field_path="request_id",
                    value=request_id,
                )
            if not request.pending:
                raise AdjudicationError(
                    f"这条跨段冲突已经裁定过了（裁定人 {request.decision.get('adjudicator', '')}）",
                    code="E_ARBITRATION_ALREADY_RESOLVED",
                    field_path="request_id",
                    value=request_id,
                )
            request.status = STATUS_RESOLVED
            request.resolved_at = decision.at
            request.decision = decision.to_dict()
            self._decisions[request_id] = decision
            return request

    def decisions(self, bag_no: str = "") -> list[AdjudicationDecision]:
        with self._lock:
            return [
                item
                for item in self._decisions.values()
                if not bag_no or item.bag_no == bag_no
            ]

    def pending_count(self, bag_no: str = "") -> int:
        return len(self.pending(bag_no))

    def to_dict(self, bag_no: str = "") -> dict[str, Any]:
        return {
            "pending": [item.to_dict() for item in self.pending(bag_no)],
            "decisions": [item.to_dict() for item in self.decisions(bag_no)],
        }


# ---------------------------------------------------------------------------
# 仲裁与回写
# ---------------------------------------------------------------------------


@dataclass
class ArbitrationReport:
    """一次仲裁的结论。

    * ``applied`` —— 边界清楚、**已经按口径写回链上**的字段；
    * ``conflicts`` —— 跨在发血时间两侧、**挂起等人裁定**的字段。
    """
    bag_no: str
    results: list[ArbitrationResult] = field(default_factory=list)
    items: list[ContestedItem] = field(default_factory=list)
    applied: list[dict[str, Any]] = field(default_factory=list)
    conflicts: list[ArbitrationResult] = field(default_factory=list)

    @property
    def has_conflicts(self) -> bool:
        return bool(self.conflicts)

    def to_dict(self) -> dict[str, Any]:
        return {
            "bag_no": self.bag_no,
            "applied": [dict(item) for item in self.applied],
            "conflicts": [item.to_dict() for item in self.conflicts],
            "results": [item.to_dict() for item in self.results],
        }


def collect_cross_records(chain: BagChain) -> list[CrossRecord]:
    """读出这条链上的跨段记录（两边各记一份的字段）。"""
    raw = chain.fields.get(CROSS_RECORDS_KEY)
    if not isinstance(raw, (list, tuple)):
        return []
    records: list[CrossRecord] = []
    for item in raw:
        if isinstance(item, CrossRecord):
            records.append(item)
        elif isinstance(item, Mapping):
            records.append(CrossRecord.from_dict(item))
    return records


def build_contested_items(chain: BagChain) -> list[ContestedItem]:
    """把跨段记录按字段归组：同一字段两边各一份 → 一个待仲裁条目。"""
    grouped: dict[str, dict[str, CrossRecord]] = {}
    order: list[str] = []
    for record in collect_cross_records(chain):
        if record.side not in (SIDE_BLOOD_BANK, SIDE_BEDSIDE):
            continue
        if record.field_path not in grouped:
            grouped[record.field_path] = {}
            order.append(record.field_path)
        grouped[record.field_path][record.side] = record

    items: list[ContestedItem] = []
    for field_path in order:
        sides = grouped[field_path]
        binding = CHAIN_FIELDS.get(field_path)
        items.append(
            ContestedItem(
                stage=binding.stage if binding else field_path,
                field_name=field_path,
                blood_bank=_candidate(sides.get(SIDE_BLOOD_BANK)),
                bedside=_candidate(sides.get(SIDE_BEDSIDE)),
            )
        )
    return items


def record_decision(
    chain: BagChain,
    field_name: str,
    *,
    chosen_side: str,
    adjudicator: str,
    adjudicator_dept: str = "",
    reason: str = "",
    at: datetime | None = None,
) -> dict[str, Any]:
    """把裁定结论记在链上（**这一条不再重判**）。

    记在袋链上而不是只记在内存台账里：进程重启后裁定结论还在，链不会被
    同一场冲突再挡一次。
    """
    decisions = dict(chain.fields.get(DECISIONS_KEY) or {})
    decisions[field_name] = {
        "chosen_side": chosen_side,
        "chosen_side_label": SIDE_LABELS.get(chosen_side, chosen_side),
        "adjudicator": adjudicator,
        "adjudicator_dept": adjudicator_dept,
        "reason": reason,
        "at": (at or datetime.now()).isoformat(sep=" "),
    }
    chain.fields[DECISIONS_KEY] = decisions
    return decisions[field_name]


def decided_fields(chain: BagChain) -> dict[str, Any]:
    """这条链上已经裁定过的字段（字段名 → 裁定结论）。"""
    decisions = chain.fields.get(DECISIONS_KEY)
    return dict(decisions) if isinstance(decisions, Mapping) else {}


def arbitrate_chain(
    chain: BagChain,
    *,
    tolerance_seconds: int = DEFAULT_TOLERANCE_SECONDS,
) -> ArbitrationReport:
    """按发血时间分界仲裁这条链上的跨段条目。

    **边界清楚的当场写回链上**（写的是裁定口径取的那一份，并带理由）；
    **跨界的挂起**——不写回、不取一边，交给人裁；**已经裁定过的**按裁定
    结论取值，不再重判。
    """
    issued_at = boundary_of(chain)
    items = build_contested_items(chain)
    decisions = decided_fields(chain)
    report = ArbitrationReport(bag_no=chain.bag_no, items=list(items))
    for item in items:
        decided = decisions.get(item.field_name)
        if isinstance(decided, Mapping):
            applied = _apply_decided(chain, item, decided)
            if applied is not None:
                report.applied.append(applied)
            continue
        result = arbitrate(item, issued_at=issued_at, tolerance_seconds=tolerance_seconds)
        report.results.append(result)
        if result.conflict:
            report.conflicts.append(result)
            continue
        binding = CHAIN_FIELDS.get(item.field_name)
        if binding is None:
            continue
        value = result.chosen_value
        if binding.kind == "timestamp" and not isinstance(value, datetime):
            value = result.chosen_at
        binding.write(chain, value)
        report.applied.append(
            {
                "field_name": item.field_name,
                "label": binding.label,
                "stage": binding.stage,
                "chosen_side": result.chosen_side,
                "chosen_side_label": SIDE_LABELS.get(result.chosen_side, result.chosen_side),
                "chosen_value": value.isoformat(sep=" ") if isinstance(value, datetime) else value,
                "dropped_side": result.dropped_side,
                "dropped_side_label": SIDE_LABELS.get(result.dropped_side, result.dropped_side),
                "reason": result.reason,
            }
        )
    return report


def _apply_decided(
    chain: BagChain,
    item: ContestedItem,
    decided: Mapping[str, Any],
) -> dict[str, Any] | None:
    """按已裁定的结论取值（不再重判这一条）。"""
    binding = CHAIN_FIELDS.get(item.field_name)
    if binding is None:
        return None
    side = str(decided.get("chosen_side") or "")
    chosen = item.blood_bank if side == SIDE_BLOOD_BANK else item.bedside
    if chosen is None:
        return None
    value = chosen.value
    if binding.kind == "timestamp" and not isinstance(value, datetime):
        value = chosen.at
    binding.write(chain, value)
    return {
        "field_name": item.field_name,
        "label": binding.label,
        "stage": binding.stage,
        "chosen_side": side,
        "chosen_side_label": SIDE_LABELS.get(side, side),
        "chosen_value": value.isoformat(sep=" ") if isinstance(value, datetime) else value,
        "dropped_side": "",
        "dropped_side_label": "",
        "reason": (
            f"已裁定（裁定人 {decided.get('adjudicator', '')}）：{decided.get('reason', '')}"
        ),
        "decided": True,
    }


def make_request(
    chain: BagChain,
    item: ContestedItem,
    result: ArbitrationResult,
    *,
    responsible_dept: str = "",
    responsible_staff: str = "",
    at: datetime | None = None,
) -> ArbitrationRequest:
    """把一条冲突做成**待裁定请求**（带两边各一份的说法与责任科室）。"""
    binding = CHAIN_FIELDS.get(item.field_name)
    label = binding.label if binding else item.field_name
    stage = binding.stage if binding else item.stage
    return ArbitrationRequest(
        request_id=f"{chain.bag_no}:arbitration:{stage}:{item.field_name}",
        bag_no=chain.bag_no,
        stage=stage,
        field_name=item.field_name,
        label=label,
        reason=result.reason,
        code=result.code or "E_ARBITRATION_PENDING",
        issued_at=boundary_of(chain),
        blood_bank=_side_payload(item.blood_bank),
        bedside=_side_payload(item.bedside),
        responsible_dept=responsible_dept,
        responsible_staff=responsible_staff,
        created_at=at or datetime.now(),
    )


def apply_choice(
    chain: BagChain,
    field_name: str,
    *,
    value: Any = None,
    at: datetime | None = None,
) -> bool:
    """把裁定选中的那一份写回链上。返回是否真的写进去了。"""
    binding = CHAIN_FIELDS.get(field_name)
    if binding is None:
        return False
    chosen = value
    if binding.kind == "timestamp" and not isinstance(chosen, datetime):
        chosen = at
    binding.write(chain, chosen)
    return True


# ---------------------------------------------------------------------------
# 小工具
# ---------------------------------------------------------------------------


def _candidate(record: CrossRecord | None) -> Candidate | None:
    if record is None:
        return None
    return Candidate(
        side=record.side,
        at=record.at,
        value=record.value,
        source_anchor=record.source_anchor,
        staff_id=record.staff_id,
    )


def _side_payload(candidate: Candidate | None) -> dict[str, Any]:
    if candidate is None:
        return {}
    return {
        "side": candidate.side,
        "side_label": SIDE_LABELS.get(candidate.side, candidate.side),
        "at": candidate.at.isoformat(sep=" ") if candidate.at else None,
        "value": candidate.value.isoformat(sep=" ")
        if isinstance(candidate.value, datetime)
        else candidate.value,
        "source_anchor": candidate.source_anchor,
        "staff_id": candidate.staff_id,
    }


def _as_dt(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        return value
    text = str(value or "").strip()
    if not text:
        return None
    try:
        return datetime.fromisoformat(text)
    except ValueError:
        return None


def _looks_like_time(text: str) -> bool:
    head = text.strip()[:10]
    return len(head) == 10 and head.count("-") == 2
