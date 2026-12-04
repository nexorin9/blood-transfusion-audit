"""金标准夹具读取器（只读 ``tests/gold/cases.tsv``）。

**TSV 解析只有一份**：在 :mod:`blood_audit.audit.gold_matrix` 里（产品侧，
判定内核对拍与导出物都用它）。本模块只做**夹具自检**要的那几件事：

* 把产品侧的 :class:`~blood_audit.audit.gold_matrix.GoldRecord` 包成夹具自检
  惯用的 :class:`GoldCase`（``case.chain`` 是原始载荷）；
* 拒绝任何带生成标记的样例（防止压力集混进金标准）；
* 单例回放（按 ``case_id`` 取一例）。

金标准是**人工标注的 truth**：输血科审核岗与临床医师双人独立标注、分歧由
输血科主任裁定。它与两套数据严格分开：

* ``tests/gold/``     —— 人工标注，只参与通过判定（准确率只从这里出）。
* ``tests/stress/``  —— 生成器造的规模队列，只做压力与鲁棒性。
* ``tests/fixtures/``—— 单测边界样例（脏行、缺列、编码异常）。
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

from blood_audit.audit.gold_matrix import (
    ALL_FIELDS,
    EXTRA_FIELDS,
    GENERATED_MARKERS,
    REQUIRED_FIELDS,
    GoldRecord,
    load_gold_records,
)

__all__ = [
    "ALL_FIELDS",
    "EXTRA_FIELDS",
    "GENERATED_MARKERS",
    "GOLD_DIR",
    "CASES_FILE",
    "REQUIRED_FIELDS",
    "GoldCase",
    "load_gold_cases",
    "load_gold_case",
]

GOLD_DIR = Path(__file__).parent / "gold"
CASES_FILE = GOLD_DIR / "cases.tsv"


@dataclass(frozen=True)
class GoldCase:
    """一条人工标注的金标准样例（夹具自检用的外壳）。"""

    record: GoldRecord

    @property
    def case_id(self) -> str:
        return self.record.case_id

    @property
    def chain(self) -> dict[str, Any]:
        """``input`` 的原始载荷（统一袋链的扁平形态）。"""
        return dict(self.record.payload)

    @property
    def expected_verdict(self) -> str:
        return self.record.expected_verdict

    @property
    def expected_basis(self) -> str:
        return self.record.expected_basis

    @property
    def is_negative(self) -> bool:
        return self.record.is_negative

    @property
    def source(self) -> str:
        return self.record.source

    @property
    def category(self) -> str:
        return self.record.category

    @property
    def rule_id(self) -> str:
        return self.record.rule_id

    @property
    def stage(self) -> str:
        return self.record.stage

    @property
    def record_ref(self) -> dict[str, Any]:
        """这条样例在原始记录里的坐标（投递表行号 / FHIR 资源 id）。"""
        return dict(self.record.record_ref)

    @property
    def record_row(self) -> int | None:
        return self.record.record_row

    @property
    def record_resource(self) -> str | None:
        return self.record.record_resource

    def to_bag_chain(self):
        """把 ``input`` 还原成统一袋链内部结构（与三种取数形态产出的同一结构）。"""
        return self.record.to_bag_chain()


def load_gold_cases(path: Path | str | None = None) -> list[GoldCase]:
    """读出全部金标准样例，按 case_id 升序返回。"""
    source = Path(path) if path else CASES_FILE
    records = load_gold_records(source)
    for record in records:
        polluted = sorted(GENERATED_MARKERS & set(record.payload))
        if polluted:
            raise ValueError(
                f"{record.case_id} 带生成数据标记 {polluted}：生成队列只能进 tests/stress/"
            )
    return [GoldCase(record=record) for record in records]


def load_gold_case(case_id: str, path: Path | str | None = None) -> GoldCase:
    """按 case_id 取单例（pytest 单例回放用）。"""
    for case in load_gold_cases(path):
        if case.case_id == case_id:
            return case
    raise KeyError(f"金标准里没有这一例：{case_id}")
