"""跨段口径仲裁：**以发血时间为界**，血库与床旁两套记录对不上时不猜。

同一个环节，血库记一套、床旁记一套，两边说的时间或结果不一样——这种事在
院内天天发生（血库按出库时间记账，床旁按回传时间记账）。本模块给出一条
**可复核的**仲裁口径：

* **发血时间之前**的记录 → **以血库为准**（那是发血之前发生的事，床旁没有
  发言权）；
* **发血时间之后**的记录 → **以床旁为准**（东西已经到床旁了，床旁记的是
  实际执行）；
* **跨界冲突**（血库那条落在发血前、床旁那条落在发血后，两边各认一边）
  → **挂起等人裁定**，链不推进，**不自动取一边**。

**边界上认不清的也不猜**：一边没有时间戳（放不进哪一侧）时同样判冲突。
时间差小于容差（默认 5 分钟）的两条记录视为**同一事件**，不判冲突。

裁定流程（发起裁定请求、裁定结果回写）由后续任务补齐；本模块只负责
**判定与挂起**，裁定结论是人工给的。
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Any, Iterable

from ..models import BagChain

__all__ = [
    "ARBITRATION_CODES",
    "DEFAULT_TOLERANCE_SECONDS",
    "SIDE_BLOOD_BANK",
    "SIDE_BEDSIDE",
    "STATUS_CONFLICT",
    "STATUS_RESOLVED",
    "STATUS_SINGLE_SOURCE",
    "ArbitrationResult",
    "Candidate",
    "ContestedItem",
    "arbitrate",
    "arbitrate_items",
    "boundary_of",
    "describe",
]

#: 仲裁两段：血库侧（发血之前的事实）与床旁侧（发血之后的事实）
SIDE_BLOOD_BANK = "blood_bank"
SIDE_BEDSIDE = "bedside"

#: 结论状态
STATUS_RESOLVED = "resolved"  # 边界清楚，按边界取一边
STATUS_CONFLICT = "conflict"  # 跨界冲突，挂起等人裁定
STATUS_SINGLE_SOURCE = "single_source"  # 只有一侧有记录，无需仲裁

#: 默认容差：两条记录相差在 5 分钟内视为同一事件
DEFAULT_TOLERANCE_SECONDS = 300

#: 仲裁层的固定错误码（与状态机层的码分表，Task 47 合并成一张）
ARBITRATION_CODES: dict[str, dict[str, str]] = {
    "E_ARBITRATION_CONFLICT": {
        "含义": "血库与床旁两套记录跨发血时间冲突",
        "处置": "挂起等人裁定；裁定前链不推进，系统不自动取一边",
    },
    "E_ARBITRATION_NO_TIME": {
        "含义": "一侧记录没有时间戳，放不进发血时间的两侧",
        "处置": "补齐该记录的时间戳后重新受理；系统不按值猜归属",
    },
}


@dataclass(frozen=True)
class Candidate:
    """一侧的一条记录（血库侧或床旁侧）。"""

    side: str
    at: datetime | None = None
    value: Any = None
    source_anchor: str = ""
    staff_id: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "side": self.side,
            "at": self.at.isoformat(sep=" ") if self.at else None,
            "value": self.value,
            "source_anchor": self.source_anchor,
            "staff_id": self.staff_id,
        }


@dataclass(frozen=True)
class ContestedItem:
    """一个双方都有说法、说法不一致的条目。"""

    stage: str
    field_name: str
    blood_bank: Candidate | None = None
    bedside: Candidate | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "stage": self.stage,
            "field_name": self.field_name,
            "blood_bank": self.blood_bank.to_dict() if self.blood_bank else None,
            "bedside": self.bedside.to_dict() if self.bedside else None,
        }


@dataclass
class ArbitrationResult:
    """一条仲裁结论。"""

    stage: str
    field_name: str
    status: str
    code: str
    reason: str
    chosen_side: str = ""
    chosen_value: Any = None
    chosen_at: datetime | None = None
    dropped_side: str = ""
    dropped_value: Any = None
    dropped_at: datetime | None = None

    @property
    def conflict(self) -> bool:
        return self.status == STATUS_CONFLICT

    @property
    def resolved(self) -> bool:
        return self.status in {STATUS_RESOLVED, STATUS_SINGLE_SOURCE}

    def to_dict(self) -> dict[str, Any]:
        return {
            "stage": self.stage,
            "field_name": self.field_name,
            "status": self.status,
            "code": self.code,
            "reason": self.reason,
            "chosen_side": self.chosen_side,
            "chosen_value": self.chosen_value,
            "chosen_at": self.chosen_at.isoformat(sep=" ") if self.chosen_at else None,
            "dropped_side": self.dropped_side,
            "dropped_value": self.dropped_value,
            "dropped_at": self.dropped_at.isoformat(sep=" ") if self.dropped_at else None,
        }


def boundary_of(chain: BagChain) -> datetime | None:
    """仲裁分界：**发血时间**。

    没有发血记录时（还没发血）返回 ``None``——此时链上只有血库侧的事实，
    不存在跨段冲突。
    """
    return chain.dispense.issued_at


def arbitrate_items(
    items: Iterable[ContestedItem],
    *,
    issued_at: datetime | None,
    tolerance_seconds: int = DEFAULT_TOLERANCE_SECONDS,
) -> list[ArbitrationResult]:
    """按发血时间分界仲裁一批条目。"""
    return [
        arbitrate(
            item,
            issued_at=issued_at,
            tolerance_seconds=tolerance_seconds,
        )
        for item in items
    ]


def arbitrate(
    item: ContestedItem,
    *,
    issued_at: datetime | None,
    tolerance_seconds: int = DEFAULT_TOLERANCE_SECONDS,
) -> ArbitrationResult:
    """仲裁一个条目。

    口径（顺序即优先级）：

    1. **只有一侧有记录** → 取那侧（``single_source``），无须仲裁；
    2. **两侧时间差在容差内** → 视为同一事件，取发血前的那侧（``resolved``）；
    3. **没有发血时间** → 无法分界，判冲突（``conflict``）；
    4. **两侧落在发血时间同侧** → 取边界规定的那侧（``resolved``）：
       发血前取血库、发血后取床旁；
    5. **两侧跨在发血时间两侧** → 判冲突，挂起等人裁定（``conflict``）。
    """
    bank = item.blood_bank
    bedside = item.bedside
    if bank is None and bedside is None:
        return ArbitrationResult(
            stage=item.stage,
            field_name=item.field_name,
            status=STATUS_CONFLICT,
            code="E_ARBITRATION_CONFLICT",
            reason="两侧都没有记录，无法判定",
        )
    if bank is None:
        assert bedside is not None
        return ArbitrationResult(
            stage=item.stage,
            field_name=item.field_name,
            status=STATUS_SINGLE_SOURCE,
            code="",
            reason="只有床旁侧有记录，按床旁侧取值",
            chosen_side=SIDE_BEDSIDE,
            chosen_value=bedside.value,
            chosen_at=bedside.at,
        )
    if bedside is None:
        return ArbitrationResult(
            stage=item.stage,
            field_name=item.field_name,
            status=STATUS_SINGLE_SOURCE,
            code="",
            reason="只有血库侧有记录，按血库侧取值",
            chosen_side=SIDE_BLOOD_BANK,
            chosen_value=bank.value,
            chosen_at=bank.at,
        )

    same_event = (
        bank.at is not None
        and bedside.at is not None
        and abs((bank.at - bedside.at).total_seconds()) <= tolerance_seconds
    )
    if same_event:
        # 同一事件：取发血前的那侧（发血后取床旁）
        if issued_at is not None and bedside.at is not None and bedside.at >= issued_at:
            chosen, dropped = bedside, bank
        else:
            chosen, dropped = bank, bedside
        return ArbitrationResult(
            stage=item.stage,
            field_name=item.field_name,
            status=STATUS_RESOLVED,
            code="",
            reason=(
                f"两侧时间差在容差内（{tolerance_seconds} 秒），视为同一事件，"
                f"取{'床旁' if chosen is bedside else '血库'}侧"
            ),
            chosen_side=chosen.side,
            chosen_value=chosen.value,
            chosen_at=chosen.at,
            dropped_side=dropped.side,
            dropped_value=dropped.value,
            dropped_at=dropped.at,
        )

    if issued_at is None:
        return ArbitrationResult(
            stage=item.stage,
            field_name=item.field_name,
            status=STATUS_CONFLICT,
            code="E_ARBITRATION_CONFLICT",
            reason="链上还没有发血时间，划不出跨段边界，挂起等人裁定",
            dropped_side="",
        )
    if bank.at is None or bedside.at is None:
        return ArbitrationResult(
            stage=item.stage,
            field_name=item.field_name,
            status=STATUS_CONFLICT,
            code="E_ARBITRATION_NO_TIME",
            reason=(
                "一侧记录没有时间戳，放不进发血时间的两侧，挂起等人裁定"
                "（不按值猜归属）"
            ),
            dropped_side="",
        )

    bank_before = bank.at < issued_at
    bedside_before = bedside.at < issued_at
    if bank_before == bedside_before:
        if bank_before:
            chosen, dropped = bank, bedside
            side_text = "发血前以血库为准"
        else:
            chosen, dropped = bedside, bank
            side_text = "发血后以床旁为准"
        return ArbitrationResult(
            stage=item.stage,
            field_name=item.field_name,
            status=STATUS_RESOLVED,
            code="",
            reason=f"{side_text}（发血时间 {issued_at:%Y-%m-%d %H:%M}）",
            chosen_side=chosen.side,
            chosen_value=chosen.value,
            chosen_at=chosen.at,
            dropped_side=dropped.side,
            dropped_value=dropped.value,
            dropped_at=dropped.at,
        )

    return ArbitrationResult(
        stage=item.stage,
        field_name=item.field_name,
        status=STATUS_CONFLICT,
        code="E_ARBITRATION_CONFLICT",
        reason=(
            f"血库侧 {bank.at:%Y-%m-%d %H:%M} 与床旁侧 {bedside.at:%Y-%m-%d %H:%M} "
            f"跨在发血时间 {issued_at:%Y-%m-%d %H:%M} 两侧，挂起等人裁定，"
            "不自动取一边"
        ),
        dropped_side="",
    )


def describe(result: ArbitrationResult) -> str:
    """把仲裁结论渲染成一句现场能直接念出来的话。"""
    if result.conflict:
        return f"{result.stage}·{result.field_name}：{result.reason}"
    if result.status == STATUS_SINGLE_SOURCE:
        return f"{result.stage}·{result.field_name}：{result.reason}"
    return (
        f"{result.stage}·{result.field_name}：取"
        f"{'床旁' if result.chosen_side == SIDE_BEDSIDE else '血库'}侧"
        f"（{result.reason}）"
    )
