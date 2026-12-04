"""判定内核 × 人工标注集 = **混淆矩阵**。

这一模块回答三个问题，每个都要有数字：

1. **判得对不对** —— 二分类混淆矩阵，给 precision / recall 与误报数；
2. **漏环抓得全不全** —— 漏环类负样本的召回率单列（本产品要消灭的就是
   漏环，所以这一项的门槛比总召回率更高）；
3. **有多少判不了** —— 拒判率，以及每一例拒判的理由（字段缺失 / 口径冲突 /
   需临床判断，三类分开统计）。

**数据纪律**：准确率数字只从人工标注集出。生成队列（``tests/stress/``）跑
出来的数**不得**写进任何对外材料——那是压力集，不是真值。

**可复现**：同一批用例跑两次，判定集合与逐项判定逐条一致，报告逐字节一致
（报告里不写时间戳，只写夹具文件的 sha256）。
"""

from __future__ import annotations

import csv
import hashlib
import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence

from ..chain.rules import (
    REFUSAL_REASON_CLASSES,
    RULE_META,
    VERDICT_CLEAN,
    VERDICT_NEEDS_ARBITRATION,
    Assessment,
    assess,
)
from ..ingest.normalize import normalize_chain
from ..models import BagChain

__all__ = [
    "ALL_FIELDS",
    "EXTRA_FIELDS",
    "GENERATED_MARKERS",
    "REQUIRED_FIELDS",
    "CaseOutcome",
    "GoldRecord",
    "Matrix",
    "load_gold_records",
    "render_markdown",
    "run_matrix",
    "to_bag_chain",
    "write_misjudged_csv",
]

#: 金标准 TSV 的必填列
REQUIRED_FIELDS: tuple[str, ...] = (
    "case_id",
    "input",
    "expected_verdict",
    "expected_basis",
    "is_negative",
    "source",
)
#: 为了让判定内核能直接消费，另加三列（不替代上面六列）
EXTRA_FIELDS: tuple[str, ...] = ("category", "rule_id", "stage")
ALL_FIELDS: tuple[str, ...] = REQUIRED_FIELDS + EXTRA_FIELDS

#: 生成数据标记：出现在金标准里即视为污染，直接拒绝加载
GENERATED_MARKERS: frozenset[str] = frozenset(
    {"generated_by", "synthetic", "is_generated", "generator"}
)

#: 「环节缺失族」的期望判定——某一环没留下可核对的记录
MISSING_RING_VERDICTS: frozenset[str] = frozenset(
    {"漏环", "缺知情同意", "缺适应证判断", "跳环未留痕"}
)
#: 「口径歧义族」——认不出这条链属于谁，只能挂起等人裁定
AMBIGUITY_VERDICTS: frozenset[str] = frozenset({VERDICT_NEEDS_ARBITRATION})

#: 阈值（写入 spec.md「金标准方案与验收阈值」）
THRESHOLDS: dict[str, float] = {
    "precision": 0.90,
    "recall": 0.85,
    "missing_ring_recall": 0.95,
}

#: 误判 CSV 的列
MISJUDGED_COLUMNS: tuple[str, ...] = (
    "case_id",
    "category",
    "expected_verdict",
    "actual_verdict",
    "expected_stage",
    "actual_stage",
    "difference_rule_id",
    "basis_anchor",
    "source",
    "note",
)


# ---------------------------------------------------------------------------
# 金标准记录
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class GoldRecord:
    """一条人工标注的金标准记录。"""

    case_id: str
    payload: Mapping[str, Any]
    expected_verdict: str
    expected_basis: str
    is_negative: bool
    source: str
    category: str = ""
    rule_id: str = ""
    stage: str = ""

    @property
    def record_ref(self) -> Mapping[str, Any]:
        payload = self.payload.get("record_ref")
        return payload if isinstance(payload, Mapping) else {}

    @property
    def record_row(self) -> int | None:
        row = self.record_ref.get("row")
        return int(row) if isinstance(row, int) else None

    @property
    def record_resource(self) -> str | None:
        resource = self.record_ref.get("resource")
        return str(resource) if resource else None

    def to_bag_chain(self) -> BagChain:
        """把 ``input`` 还原成统一袋链（与三种取数形态落下的同一结构）。"""
        return to_bag_chain(self.payload)


def to_bag_chain(payload: Mapping[str, Any]) -> BagChain:
    """金标准 ``input``（统一袋链的扁平形态）→ :class:`BagChain`。

    走受理层共用的一份编解码（:func:`blood_audit.ingest.normalize.normalize_chain`），
    所以金标准上的判定与真实来数（FHIR / 只读视图 / 床旁投递）走的是**同一条
    归一路径**——对拍出来的数才对得上线上表现。
    """
    flat = dict(payload)
    observations = list(flat.pop("observations", []) or [])
    bag_no_raw = flat.pop("bag_no_raw", None)
    ref = flat.get("record_ref")
    row = ref.get("row") if isinstance(ref, Mapping) else None
    source_row = int(row) if isinstance(row, int) else None

    chain = normalize_chain(
        flat,
        source_row=source_row,
        source=flat.get("record_ref"),
        source_kind="gold",
        observations=observations,
    )
    if isinstance(bag_no_raw, list):
        chain.bag_no_raw = [str(item) for item in bag_no_raw]
    # 人工标注集是**完整袋链**：九个环节都可判，缺项结论不受来源覆盖限制
    chain.covered_fields = frozenset(_COVERED_FIELDS)
    return chain


#: 完整袋链覆盖的规范字段（含观察四列）
_COVERED_FIELDS: tuple[str, ...] = (
    "bag_no",
    "product_code",
    "abo",
    "rhd",
    "volume_ml",
    "request_no",
    "requesting_dept",
    "dept",
    "priority",
    "reason_code",
    "request_at",
    "emergency",
    "consent_signed_at",
    "consent_signed_by",
    "indication_approved_by",
    "indication_approved_at",
    "crossmatch_result",
    "issued_at",
    "issued_by",
    "procedure_started_at",
    "procedure_ended_at",
    "procedure_performed_by",
    "post_management_at",
    "post_management_by",
    "adverse_event",
    "adverse_event_at",
    "adverse_event_by",
    "adverse_event_reaction",
    "adverse_event_measures",
    "adverse_event_outcome",
    "requested_abo",
    "voided_at",
    "voided_by",
    "void_reason",
    "skip_reason",
    "skip_approved_by",
    "handover",
    "dispense_events",
    "duplicate_request_no",
    "sibling_bag_no",
    "request_patient_ref",
    "procedure_patient_ref",
    "observation_patient_ref",
    "patient_ref",
    "observation_item",
    "observation_value",
    "observation_at",
    "recorder",
)


def _parse_bool(raw: str) -> bool:
    text = (raw or "").strip().lower()
    if text in {"true", "1", "yes", "是"}:
        return True
    if text in {"false", "0", "no", "否"}:
        return False
    raise ValueError(f"is_negative 取值非法：{raw!r}（只接受 true / false）")


def load_gold_records(path: Path | str) -> list[GoldRecord]:
    """读人工标注集（Tab 分隔）。

    带生成标记的样例**直接拒绝加载**——压力集不得混进金标准。
    """
    source = Path(path)
    if not source.exists():
        raise FileNotFoundError(f"金标准夹具不存在：{source}")
    lines = source.read_text(encoding="utf-8").splitlines()
    if not lines:
        raise ValueError(f"金标准夹具是空文件：{source}")

    header = lines[0].split("\t")
    missing = [name for name in REQUIRED_FIELDS if name not in header]
    if missing:
        raise ValueError(f"金标准夹具缺列：{missing}")

    records: list[GoldRecord] = []
    for number, line in enumerate(lines[1:], start=2):
        if not line.strip():
            continue
        cells = line.split("\t")
        if len(cells) != len(header):
            raise ValueError(
                f"{source.name} 第 {number} 行列数不对："
                f"期望 {len(header)} 列，实得 {len(cells)} 列"
            )
        row = dict(zip(header, cells))
        payload = json.loads(row["input"])
        if not isinstance(payload, dict):
            raise ValueError(f"{source.name} 第 {number} 行的 input 不是对象")
        polluted = sorted(GENERATED_MARKERS & set(payload))
        if polluted:
            raise ValueError(
                f"{row['case_id']} 带生成数据标记 {polluted}：生成队列只能进压力集"
            )
        records.append(
            GoldRecord(
                case_id=row["case_id"],
                payload=payload,
                expected_verdict=row["expected_verdict"],
                expected_basis=row["expected_basis"],
                is_negative=_parse_bool(row["is_negative"]),
                source=row["source"],
                category=row.get("category", ""),
                rule_id=row.get("rule_id", ""),
                stage=row.get("stage", ""),
            )
        )
    records.sort(key=lambda record: record.case_id)
    return records


# ---------------------------------------------------------------------------
# 矩阵
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class CaseOutcome:
    """一例的对拍结果。"""

    case_id: str
    category: str
    expected_verdict: str
    expected_stage: str
    expected_basis: str
    is_negative: bool
    source: str
    actual_verdict: str = VERDICT_CLEAN
    actual_stage: str = ""
    actual_rule_id: str = ""
    actual_basis: str = ""
    refusal_class: str = ""
    refusal_reason: str = ""
    difference_rule_id: str = ""
    note: str = ""

    @property
    def reported(self) -> bool:
        """内核有没有报出问题。"""
        return self.actual_verdict != VERDICT_CLEAN

    @property
    def verdict_matched(self) -> bool:
        return self.actual_verdict == self.expected_verdict

    @property
    def stage_matched(self) -> bool:
        if self.expected_verdict == VERDICT_CLEAN:
            # 干净链没有落点环节（标注里的 stage 列是「该规则不得误报」的提示）
            return not self.reported and not self.actual_stage
        return self.actual_stage == self.expected_stage

    @property
    def is_misjudged(self) -> bool:
        """误判：期望与实得不一致（含「该报没报」与「不该报却报了」）。"""
        return not self.verdict_matched

    def to_row(self) -> dict[str, str]:
        return {
            "case_id": self.case_id,
            "category": self.category,
            "expected_verdict": self.expected_verdict,
            "actual_verdict": self.actual_verdict or "（无判定）",
            "expected_stage": self.expected_stage,
            "actual_stage": self.actual_stage or "—",
            "rule_id": self.actual_rule_id or self.difference_rule_id,
            "basis_anchor": self.actual_basis or self.expected_basis,
            "hit": "命中" if self.verdict_matched else "未命中",
            "refusal": self.refusal_class or "—",
        }


@dataclass
class Matrix:
    """一次对拍的全部结果与统计。"""

    outcomes: list[CaseOutcome] = field(default_factory=list)
    source_path: str = ""
    source_sha256: str = ""
    config_version: str = ""

    # -- 二分类 ---------------------------------------------------------
    @property
    def true_positive(self) -> int:
        return sum(
            1
            for outcome in self.outcomes
            if outcome.is_negative and outcome.reported
        )

    @property
    def false_positive(self) -> int:
        return sum(
            1
            for outcome in self.outcomes
            if not outcome.is_negative and outcome.reported
        )

    @property
    def false_negative(self) -> int:
        return sum(
            1
            for outcome in self.outcomes
            if outcome.is_negative and not outcome.reported
        )

    @property
    def true_negative(self) -> int:
        return sum(
            1
            for outcome in self.outcomes
            if not outcome.is_negative and not outcome.reported
        )

    @property
    def precision(self) -> float:
        denominator = self.true_positive + self.false_positive
        return self.true_positive / denominator if denominator else 0.0

    @property
    def recall(self) -> float:
        denominator = self.true_positive + self.false_negative
        return self.true_positive / denominator if denominator else 0.0

    # -- 漏环召回 --------------------------------------------------------
    @property
    def missing_ring_cases(self) -> list[CaseOutcome]:
        """漏环类负样本：广义——除口径歧义外的全部缺陷族。"""
        return [
            outcome
            for outcome in self.outcomes
            if outcome.is_negative
            and outcome.expected_verdict not in AMBIGUITY_VERDICTS
        ]

    @property
    def missing_ring_recall(self) -> float:
        cases = self.missing_ring_cases
        if not cases:
            return 0.0
        hit = sum(1 for outcome in cases if outcome.reported)
        return hit / len(cases)

    @property
    def missing_ring_strict_recall(self) -> float:
        """狭义：期望判定就是「漏环」的那一族。"""
        cases = [
            outcome
            for outcome in self.outcomes
            if outcome.expected_verdict == "漏环"
        ]
        if not cases:
            return 0.0
        return sum(1 for outcome in cases if outcome.reported) / len(cases)

    @property
    def missing_field_recall(self) -> float:
        """中义：环节缺失族（漏环 / 缺知情同意 / 缺适应证判断 / 跳环未留痕）。"""
        cases = [
            outcome
            for outcome in self.outcomes
            if outcome.expected_verdict in MISSING_RING_VERDICTS
        ]
        if not cases:
            return 0.0
        return sum(1 for outcome in cases if outcome.reported) / len(cases)

    # -- 拒判 ------------------------------------------------------------
    @property
    def refusals(self) -> list[CaseOutcome]:
        return [outcome for outcome in self.outcomes if outcome.refusal_class]

    @property
    def refusal_rate(self) -> float:
        if not self.outcomes:
            return 0.0
        return len(self.refusals) / len(self.outcomes)

    def refusal_by_class(self) -> dict[str, int]:
        counts = {name: 0 for name in REFUSAL_REASON_CLASSES}
        for outcome in self.refusals:
            counts[outcome.refusal_class] = counts.get(outcome.refusal_class, 0) + 1
        return counts

    # -- 汇总 ------------------------------------------------------------
    @property
    def misjudged(self) -> list[CaseOutcome]:
        return [outcome for outcome in self.outcomes if outcome.is_misjudged]

    @property
    def stage_mismatches(self) -> list[CaseOutcome]:
        return [
            outcome
            for outcome in self.outcomes
            if outcome.verdict_matched and not outcome.stage_matched
        ]

    @property
    def total(self) -> int:
        return len(self.outcomes)

    def label_matrix(self) -> dict[str, dict[str, int]]:
        """按期望判定 × 实得判定的交叉表（判定标签逐条对齐）。"""
        table: dict[str, dict[str, int]] = {}
        for outcome in self.outcomes:
            row = table.setdefault(outcome.expected_verdict, {})
            key = outcome.actual_verdict or "（无判定）"
            row[key] = row.get(key, 0) + 1
        return table

    def thresholds_met(self) -> dict[str, bool]:
        return {
            "precision": self.precision >= THRESHOLDS["precision"],
            "recall": self.recall >= THRESHOLDS["recall"],
            "missing_ring_recall": (
                self.missing_ring_recall >= THRESHOLDS["missing_ring_recall"]
            ),
            "has_refusal": len(self.refusals) > 0,
        }


def run_matrix(
    records: Iterable[GoldRecord],
    *,
    source_path: str = "",
    source_sha256: str = "",
    config_version: str = "",
) -> Matrix:
    """在人工标注集上跑判定内核，产出矩阵。"""
    from ..chain.rules import _config

    matrix = Matrix(
        source_path=source_path,
        source_sha256=source_sha256,
        config_version=config_version or _config().version,
    )
    for record in records:
        chain = record.to_bag_chain()
        outcome: Assessment = assess(chain)
        actual = outcome.verdict
        matrix.outcomes.append(
            CaseOutcome(
                case_id=record.case_id,
                category=record.category,
                expected_verdict=record.expected_verdict,
                expected_stage=record.stage,
                expected_basis=record.expected_basis,
                is_negative=record.is_negative,
                source=record.source,
                actual_verdict=actual.verdict if actual else VERDICT_CLEAN,
                actual_stage=actual.stage if actual else "",
                actual_rule_id=actual.rule_id if actual else "",
                actual_basis=actual.basis_anchor if actual else "",
                refusal_class=outcome.refusal.reason_class if outcome.refusal else "",
                refusal_reason=outcome.refusal.reason if outcome.refusal else "",
                difference_rule_id=(
                    "" if actual else (record.rule_id or "")
                ),
                note=(
                    ""
                    if actual
                    else f"期望 {record.expected_verdict}，内核未报出问题"
                ),
            )
        )
    return matrix


# ---------------------------------------------------------------------------
# 产物
# ---------------------------------------------------------------------------


def write_misjudged_csv(matrix: Matrix, path: Path | str) -> Path:
    """落 ``reports/misjudged.csv``：每个误判一条，供人工复核。"""
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    with target.open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(MISJUDGED_COLUMNS))
        writer.writeheader()
        for outcome in matrix.misjudged:
            writer.writerow(
                {
                    "case_id": outcome.case_id,
                    "category": outcome.category,
                    "expected_verdict": outcome.expected_verdict,
                    "actual_verdict": outcome.actual_verdict or "（无判定）",
                    "expected_stage": outcome.expected_stage,
                    "actual_stage": outcome.actual_stage or "—",
                    "difference_rule_id": outcome.difference_rule_id
                    or outcome.actual_rule_id,
                    "basis_anchor": outcome.actual_basis or outcome.expected_basis,
                    "source": outcome.source,
                    "note": outcome.note,
                }
            )
    return target


def _ratio(hit: int, total: int) -> str:
    if not total:
        return "0/0（无样本）"
    return f"{hit}/{total} = {hit / total:.3f}"


def render_markdown(matrix: Matrix) -> str:
    """把矩阵渲染成 ``reports/gold-matrix.md``（**逐字节可复现**：不写时间戳）。"""
    lines: list[str] = []
    add = lines.append

    thresholds = matrix.thresholds_met()
    add("# 判定内核对拍人工标注集 · 混淆矩阵")
    add("")
    add(
        "> 这一份是**判得对**的唯一证据：判定内核在输血科审核岗与临床医师双人"
        "独立标注的用血记录上跑一遍，给出混淆矩阵、漏环召回率与拒判率。"
        "数字只从人工标注集出——生成队列跑出来的数不写进任何对外材料。"
    )
    add("")
    add("## 1. 数据来源与复现口径")
    add("")
    add("| 项 | 值 |")
    add("|---|---|")
    add(f"| 标注集 | `{matrix.source_path or 'tests/gold/cases.tsv'}` |")
    add(f"| 夹具 sha256 | `{matrix.source_sha256 or '（未记录）'}` |")
    add(f"| 判定内核 | `src/blood_audit/chain/rules.py` |")
    add(f"| 环节配置版本 | `{matrix.config_version}` |")
    add(f"| 用例总数 | {matrix.total} |")
    add(
        f"| 负样本（期望报出问题） | "
        f"{sum(1 for item in matrix.outcomes if item.is_negative)} |"
    )
    add(
        f"| 正样本（期望不报出问题） | "
        f"{sum(1 for item in matrix.outcomes if not item.is_negative)} |"
    )
    add("")
    add("复现命令：")
    add("")
    add("```bash")
    add(
        "python3 -m blood_audit.cli gold-matrix "
        "--gold tests/gold/cases.tsv --out-dir reports"
    )
    add("```")
    add("")
    add("**判定口径**：内核对一条袋次至多给一条判定（首报原则）。")
    add("「报出问题」= 实得判定不是「无异常」；拒判（待人工裁定）也计入")
    add("「报出问题」——它认出了这条链有毛病，只是**不猜**、交给人裁定。")
    add("")
    add("## 2. 混淆矩阵（二分类：这条链有没有问题）")
    add("")
    add("|  | 期望：有问题 | 期望：无问题 |")
    add("|---|---|---|")
    add(
        f"| **判定：报出问题** | 真阳 TP = {matrix.true_positive} "
        f"| 误报 FP = {matrix.false_positive} |"
    )
    add(
        f"| **判定：未报出问题** | 漏判 FN = {matrix.false_negative} "
        f"| 真阴 TN = {matrix.true_negative} |"
    )
    add("")
    add("| 指标 | 值 | 门槛 | 结论 |")
    add("|---|---|---|---|")
    add(
        f"| precision | {matrix.precision:.3f} | ≥ {THRESHOLDS['precision']:.2f} "
        f"| {'通过' if thresholds['precision'] else '未通过'} |"
    )
    add(
        f"| recall | {matrix.recall:.3f} | ≥ {THRESHOLDS['recall']:.2f} "
        f"| {'通过' if thresholds['recall'] else '未通过'} |"
    )
    add(
        f"| 漏环召回率（广义） | {matrix.missing_ring_recall:.3f} "
        f"| ≥ {THRESHOLDS['missing_ring_recall']:.2f} "
        f"| {'通过' if thresholds['missing_ring_recall'] else '未通过'} |"
    )
    add(
        f"| 误报数 | {matrix.false_positive} | 0 为最好 "
        f"| {'无误报' if matrix.false_positive == 0 else '有误报'} |"
    )
    add("")
    add("## 3. 漏环召回率（单列）")
    add("")
    add("「漏环类」的口径写在这里，三档都给，别混着用：")
    add("")
    add("| 口径 | 样本 | 命中 | 召回率 |")
    add("|---|---|---|---|")
    add(
        f"| 广义 · 缺陷族（除口径歧义外的全部负样本） | "
        f"{len(matrix.missing_ring_cases)} | "
        f"{sum(1 for item in matrix.missing_ring_cases if item.reported)} | "
        f"{matrix.missing_ring_recall:.3f} |"
    )
    add(
        f"| 中义 · 环节缺失族（漏环/缺知情同意/缺适应证判断/跳环未留痕） | "
        f"{sum(1 for item in matrix.outcomes if item.expected_verdict in MISSING_RING_VERDICTS)} | "
        f"{sum(1 for item in matrix.outcomes if item.expected_verdict in MISSING_RING_VERDICTS and item.reported)} | "
        f"{matrix.missing_field_recall:.3f} |"
    )
    narrow = [item for item in matrix.outcomes if item.expected_verdict == "漏环"]
    add(
        f"| 狭义 · 期望判定为「漏环」 | {len(narrow)} | "
        f"{sum(1 for item in narrow if item.reported)} | "
        f"{matrix.missing_ring_strict_recall:.3f} |"
    )
    add("")
    add("## 4. 拒判（内核不猜，转人工）")
    add("")
    add(
        f"拒判率 = {len(matrix.refusals)}/{matrix.total} = {matrix.refusal_rate:.3f}"
        f"（门槛：必须 > 0，即内核**要能拒判**，不许一律硬判）"
    )
    add("")
    add("| 拒判类别 | 例数 | 什么时候出现 |")
    add("|---|---|---|")
    counts = matrix.refusal_by_class()
    add(
        f"| 口径冲突 | {counts.get('口径冲突', 0)} "
        "| 两个来源说法打架（各段患者绑定不一致 / 袋血型与申请血型对不上） |"
    )
    add(
        f"| 字段缺失 | {counts.get('字段缺失', 0)} "
        "| 该判的字段这一条链上没有，或值脏到不可解析 |"
    )
    add(
        f"| 需临床判断 | {counts.get('需临床判断', 0)} "
        "| 适应证的临床合理性（R9，本轮不出结论） |"
    )
    add("")
    add(
        "> 计数为 0 **不代表这条路径没实现**：人工标注集里没有这两类用例"
        "（标注时没有采到），两条路径各有专门的用例守着——"
        "`tests/test_gold_matrix.py::test_field_missing_refusal_when_a_value_cannot_be_parsed`"
        " 与 `::test_clinical_refusal_when_indication_code_differs`。"
    )
    add("")
    if matrix.refusals:
        add("逐条拒判理由：")
        add("")
        add("| case_id | 类别 | 理由 |")
        add("|---|---|---|")
        for outcome in matrix.refusals:
            add(
                f"| {outcome.case_id} | {outcome.refusal_class} | "
                f"{outcome.refusal_reason} |"
            )
        add("")
    add("## 5. 逐例对拍")
    add("")
    add("| case_id | 类别 | 期望判定 | 实得判定 | 落点(期望/实得) | 命中 | 拒判 |")
    add("|---|---|---|---|---|---|---|")
    for outcome in matrix.outcomes:
        add(
            f"| {outcome.case_id} | {outcome.category} | "
            f"{outcome.expected_verdict} | "
            f"{outcome.actual_verdict or '（无判定）'} | "
            f"{outcome.expected_stage} / {outcome.actual_stage or '—'} | "
            f"{'命中' if outcome.verdict_matched else '**未命中**'} | "
            f"{outcome.refusal_class or '—'} |"
        )
    add("")
    add("## 6. 误判明细")
    add("")
    if matrix.misjudged:
        add(
            f"共 {len(matrix.misjudged)} 条，逐条见 "
            "`reports/misjudged.csv`（含 case_id、期望判定、实得判定、差异规则"
            "编号与原文锚点，供人工复核）。"
        )
        add("")
        add("| case_id | 期望 | 实得 | 差异规则 | 说明 |")
        add("|---|---|---|---|---|")
        for outcome in matrix.misjudged:
            add(
                f"| {outcome.case_id} | {outcome.expected_verdict} | "
                f"{outcome.actual_verdict or '（无判定）'} | "
                f"{outcome.difference_rule_id or outcome.actual_rule_id or '—'} | "
                f"{outcome.note or '判定与标注不一致'} |"
            )
    else:
        add("无误判。")
    add("")
    if matrix.stage_mismatches:
        add(
            f"另有 {len(matrix.stage_mismatches)} 例判定标签一致但**落点环节**"
            "与标注不一致，已在 `reports/misjudged.csv` 之外单列核对。"
        )
        add("")
    add("## 7. 待确认规则（本轮不参与通过判定）")
    add("")
    add("| 规则 | 依据状态 | 是否参与通过判定 | 本轮参与形态 |")
    add("|---|---|---|---|")
    for rule_id, meta in sorted(RULE_META.items()):
        add(
            f"| {rule_id} | {meta.get('依据状态', '')} | "
            f"{meta.get('参与通过判定', '')} | {meta.get('参与形态', '')} |"
        )
    add("")
    add(
        "R3（急救标志口径）、R6（适应证码表）、R7（相容性依据）在语料里**没有"
        "官方条款**：R3 完全不产出结论（只用来豁免前置审批）；R6 只以「缺项」"
        "这一形态参与；R7 只比对、不一致即挂起等人裁定。三者都不出「合不合规」"
        "的结论。"
    )
    add("")
    return "\n".join(lines) + "\n"


def file_sha256(path: Path | str) -> str:
    """夹具文件的 sha256（写进报告，让「哪一份夹具出的数」可核对）。"""
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()
