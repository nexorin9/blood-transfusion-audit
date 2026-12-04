"""判定内核对拍人工标注集：**混淆矩阵、漏环召回率、拒判率**。

这一组用例守住四件事：

1. **数字达标**：precision ≥ 0.90、recall ≥ 0.85、漏环召回率 ≥ 0.95、
   误报数 0、拒判率 > 0（内核要能拒判，不许一律硬判）。
2. **口径写清**：漏环召回率的三档口径、拒判的三类理由，在报告里都摆出来，
   不是只给一个总数。
3. **可复现**：同一批用例跑两次，判定集合与逐项判定逐条一致，报告逐字节
   一致。
4. **诚实**：误判逐条进 ``reports/misjudged.csv``；夹具里那一例自相矛盾的
   记录如实登记为已知漏判，不假装判对了。

**数据纪律**：这些数字只从 ``tests/gold/``（人工标注）出。压力集
（``tests/stress/``）跑出来的数不得写进报告——那是压力集，不是真值。
"""

from __future__ import annotations

import csv
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent))

from blood_audit.audit.gold_matrix import (  # noqa: E402
    MISSING_RING_VERDICTS,
    THRESHOLDS,
    file_sha256,
    load_gold_records,
    render_markdown,
    run_matrix,
    to_bag_chain,
    write_misjudged_csv,
)
from blood_audit.chain.rules import (  # noqa: E402
    REFUSAL_CLINICAL,
    REFUSAL_CONFLICT,
    REFUSAL_FIELD_MISSING,
    RULE_META,
    VERDICT_CLEAN,
    VERDICT_NEEDS_ARBITRATION,
    assess,
)

TESTS_DIR = Path(__file__).parent
PROJECT_DIR = TESTS_DIR.parent
GOLD_FILE = TESTS_DIR / "gold" / "cases.tsv"
REPORTS_DIR = PROJECT_DIR / "reports"
MATRIX_REPORT = REPORTS_DIR / "gold-matrix.md"
MISJUDGED_CSV = REPORTS_DIR / "misjudged.csv"

RECORDS = load_gold_records(GOLD_FILE)
MATRIX = run_matrix(
    RECORDS,
    source_path="tests/gold/cases.tsv",
    source_sha256=file_sha256(GOLD_FILE),
)


# ---------------------------------------------------------------------------
# 混淆矩阵
# ---------------------------------------------------------------------------


def test_matrix_covers_the_whole_gold_set():
    assert MATRIX.total == len(RECORDS) >= 50
    negatives = sum(1 for item in MATRIX.outcomes if item.is_negative)
    assert negatives / MATRIX.total >= 0.5, "负样本占比掉到 50% 以下了"


def test_precision_meets_the_threshold():
    assert MATRIX.precision >= THRESHOLDS["precision"], (
        f"precision 只有 {MATRIX.precision:.3f}，低于门槛 {THRESHOLDS['precision']}"
    )


def test_recall_meets_the_threshold():
    assert MATRIX.recall >= THRESHOLDS["recall"], (
        f"recall 只有 {MATRIX.recall:.3f}，低于门槛 {THRESHOLDS['recall']}"
    )


def test_no_false_positive_on_clean_chains():
    """干净链一条都不许报出问题——误报会打扰临床，代价最大。"""
    assert MATRIX.false_positive == 0, (
        "干净链被报了问题："
        f"{[item.case_id for item in MATRIX.outcomes if not item.is_negative and item.reported]}"
    )


def test_missing_ring_recall_is_reported_separately():
    """漏环召回率单列，且三档口径都算得出来。"""
    assert MATRIX.missing_ring_recall >= THRESHOLDS["missing_ring_recall"], (
        f"漏环召回率只有 {MATRIX.missing_ring_recall:.3f}，"
        f"低于门槛 {THRESHOLDS['missing_ring_recall']}"
    )
    assert MATRIX.missing_field_recall >= THRESHOLDS["missing_ring_recall"]
    assert MATRIX.missing_ring_strict_recall >= THRESHOLDS["missing_ring_recall"]
    # 广义口径的样本 = 全部缺陷族负样本（口径歧义不算漏环）
    expected = [
        item
        for item in MATRIX.outcomes
        if item.is_negative and item.expected_verdict != VERDICT_NEEDS_ARBITRATION
    ]
    assert len(MATRIX.missing_ring_cases) == len(expected)


def test_every_misjudgement_is_listed_with_its_evidence():
    """误判逐条可复核：case_id、期望、实得、差异规则、原文锚点。"""
    assert MATRIX.misjudged, "一份人工标注集一份都没判错？先确认夹具与内核对上了"
    for outcome in MATRIX.misjudged:
        assert outcome.case_id
        assert outcome.expected_verdict
        assert outcome.actual_verdict
        assert outcome.difference_rule_id or outcome.actual_rule_id
        assert outcome.expected_basis or outcome.actual_basis


def test_known_mismatch_is_the_fixture_inconsistency():
    """夹具里唯一对不上的一例：它的 expected_basis 引用的值在 input 里不存在。

    夹具是只读数据（不得改写真值），所以这一例如实记为已知漏判，由人复核
    决定要不要回炉重标——内核不去迁就一个数据里没有的值。
    """
    misjudged_ids = {item.case_id for item in MATRIX.misjudged}
    assert misjudged_ids == {"GOLD-0031"}, (
        f"误判集合变了：{sorted(misjudged_ids)}——新增误判要逐条说明，"
        "少一条也要说明原因"
    )
    case = next(item for item in MATRIX.outcomes if item.case_id == "GOLD-0031")
    assert "13:40" in case.expected_basis
    payload = next(r.payload for r in RECORDS if r.case_id == "GOLD-0031")
    observed = [item.get("observation_at") for item in payload.get("observations") or []]
    assert "2026-02-04 13:40" not in observed, (
        "夹具的 observations 里已经出现 13:40 了——那条已知漏判要重新评估"
    )


def test_label_matrix_matches_case_by_case():
    """逐例对拍：期望判定与实得判定逐条对齐（干净链不许报、缺陷链不许漏）。"""
    for outcome in MATRIX.outcomes:
        if outcome.expected_verdict == VERDICT_CLEAN:
            assert not outcome.reported, f"{outcome.case_id} 干净链被报了问题"
        elif outcome.case_id == "GOLD-0031":
            continue  # 已知漏判（夹具自相矛盾），上一条用例已经锁住
        else:
            assert outcome.verdict_matched, (
                f"{outcome.case_id} 期望 {outcome.expected_verdict}，"
                f"实得 {outcome.actual_verdict}"
            )
            assert outcome.stage_matched, (
                f"{outcome.case_id} 落点环节对不上："
                f"期望 {outcome.expected_stage}，实得 {outcome.actual_stage}"
            )


# ---------------------------------------------------------------------------
# 拒判
# ---------------------------------------------------------------------------


def test_refusal_rate_is_positive_and_reasons_are_classified():
    """内核要能拒判（不许一律硬判），且每一例拒判都有理由。"""
    assert len(MATRIX.refusals) > 0, "一份都没拒判——说明内核在硬猜"
    counts = MATRIX.refusal_by_class()
    assert set(counts) == {REFUSAL_FIELD_MISSING, REFUSAL_CONFLICT, REFUSAL_CLINICAL}
    assert sum(counts.values()) == len(MATRIX.refusals)
    for outcome in MATRIX.refusals:
        assert outcome.refusal_class in counts
        assert outcome.refusal_reason.strip(), "拒判必须写清理由"


def test_conflict_refusal_comes_from_the_gold_set():
    """口径冲突这一类由金标准里的挂起用例覆盖（串单 / 血型对不上）。"""
    conflicts = [
        item for item in MATRIX.refusals if item.refusal_class == REFUSAL_CONFLICT
    ]
    assert len(conflicts) == 10
    assert {item.actual_verdict for item in conflicts} == {VERDICT_NEEDS_ARBITRATION}


def test_field_missing_refusal_when_a_value_cannot_be_parsed():
    """字段缺失这一类：值脏到不可解析时**不硬判**，转人工。"""
    payload = {
        "bag_no": "BT-TEST-0001",
        "request_no": "BL-TEST-0001",
        "requesting_dept": "血液内科",
        "abo": "A",
        "rhd": "Positive",
        "crossmatch_result": "相合",
        "consent_signed_at": "2026-05-01 08:00",
        "indication_approved_by": "S-0431",
        "indication_approved_at": "2026-05-01 08:10",
        "issued_at": "2026/5/1 09:00",  # 值脏：不是 ISO8601
        "procedure_started_at": "2026-05-01 10:00",
        "procedure_ended_at": "2026-05-01 11:00",
        "observations": [
            {
                "observation_item": "输注速度",
                "observation_value": "60",
                "observation_at": "2026-05-01 10:30",
                "recorder": "N-0233",
            },
            {
                "observation_item": "患者反应",
                "observation_value": "无",
                "observation_at": "2026-05-01 10:40",
                "recorder": "N-0233",
            },
            {
                "observation_item": "血压",
                "observation_value": "120/80",
                "observation_at": "2026-05-01 10:50",
                "recorder": "N-0233",
            },
        ],
        "post_management_at": "2026-05-01 12:00",
        "post_management_by": "N-0233",
        "patient_ref": "ref-test",
    }
    outcome = assess(to_bag_chain(payload))
    assert outcome.verdict is None, "值脏时不该硬判出一条缺陷结论"
    assert outcome.refusal is not None
    assert outcome.refusal.reason_class == REFUSAL_FIELD_MISSING
    assert "issued_at" in outcome.refusal.field_path


def test_clinical_refusal_when_indication_code_differs():
    """需临床判断这一类：适应证码与申请码对不上，**本轮不出结论**。"""
    payload = {
        "bag_no": "BT-TEST-0002",
        "request_no": "BL-TEST-0002",
        "requesting_dept": "血液内科",
        "reason_code": "D59.9",
        "indication_reason_code": "D50.9",
        "abo": "A",
        "rhd": "Positive",
        "crossmatch_result": "相合",
        "consent_signed_at": "2026-05-02 08:00",
        "indication_approved_by": "S-0431",
        "indication_approved_at": "2026-05-02 08:10",
        "issued_at": "2026-05-02 09:00",
        "procedure_started_at": "2026-05-02 10:00",
        "procedure_ended_at": "2026-05-02 11:00",
        "observations": [
            {
                "observation_item": "输注速度",
                "observation_value": "60",
                "observation_at": "2026-05-02 10:30",
                "recorder": "N-0233",
            },
            {
                "observation_item": "患者反应",
                "observation_value": "无",
                "observation_at": "2026-05-02 10:40",
                "recorder": "N-0233",
            },
            {
                "observation_item": "血压",
                "observation_value": "120/80",
                "observation_at": "2026-05-02 10:50",
                "recorder": "N-0233",
            },
        ],
        "post_management_at": "2026-05-02 12:00",
        "post_management_by": "N-0233",
        "patient_ref": "ref-test",
    }
    outcome = assess(to_bag_chain(payload))
    assert outcome.verdict is None, "临床合理性本轮不出结论，不该硬判"
    assert outcome.refusal is not None
    assert outcome.refusal.reason_class == REFUSAL_CLINICAL
    assert outcome.refusal.rule_id == "R9"


# ---------------------------------------------------------------------------
# 待确认规则
# ---------------------------------------------------------------------------


def test_experience_inferred_rules_are_marked_as_not_participating():
    """R3 / R6 / R7 依据待补或属经验推断：只比对、只提示，不参与通过判定。"""
    assert RULE_META["R3"]["参与通过判定"] == "否"
    assert RULE_META["R6"]["参与通过判定"] == "部分"
    assert RULE_META["R7"]["参与通过判定"] == "部分"
    assert RULE_META["R9"]["参与通过判定"] == "否"
    for rule_id in ("R1", "R2", "R4", "R5", "R8"):
        assert RULE_META[rule_id]["参与通过判定"] == "是"


# ---------------------------------------------------------------------------
# 产物
# ---------------------------------------------------------------------------


def test_report_contains_the_three_numbers_and_the_rule_registry(tmp_path):
    report = render_markdown(MATRIX)
    assert f"{MATRIX.precision:.3f}" in report
    assert f"{MATRIX.recall:.3f}" in report
    assert f"{MATRIX.missing_ring_recall:.3f}" in report
    assert "拒判" in report
    for name in (REFUSAL_FIELD_MISSING, REFUSAL_CONFLICT, REFUSAL_CLINICAL):
        assert name in report
    for rule_id in RULE_META:
        assert rule_id in report
    assert "tests/gold/cases.tsv" in report
    assert file_sha256(GOLD_FILE) in report


def test_misjudged_csv_has_one_row_per_misjudgement(tmp_path):
    target = tmp_path / "misjudged.csv"
    write_misjudged_csv(MATRIX, target)
    with target.open(encoding="utf-8-sig") as handle:
        rows = list(csv.DictReader(handle))
    assert len(rows) == len(MATRIX.misjudged)
    for row in rows:
        assert row["case_id"]
        assert row["expected_verdict"]
        assert row["actual_verdict"]
        assert row["basis_anchor"]
        assert row["source"]


def test_committed_reports_match_a_fresh_run():
    """仓库里的报告必须是最近一次跑出来的（不手改、不过期）。"""
    assert MATRIX_REPORT.exists(), "reports/gold-matrix.md 不在"
    assert MISJUDGED_CSV.exists(), "reports/misjudged.csv 不在"
    fresh = render_markdown(MATRIX)
    assert MATRIX_REPORT.read_text(encoding="utf-8") == fresh, (
        "reports/gold-matrix.md 与一次新跑不一致——报告要重新生成"
    )
    with MISJUDGED_CSV.open(encoding="utf-8-sig") as handle:
        committed = list(csv.DictReader(handle))
    assert len(committed) == len(MATRIX.misjudged)


# ---------------------------------------------------------------------------
# 可复现
# ---------------------------------------------------------------------------


def test_two_runs_produce_identical_verdicts_and_report():
    """同一批用例跑两次：判定集合与逐项判定逐条一致。"""
    first = run_matrix(RECORDS)
    second = run_matrix(RECORDS)

    def fingerprint(matrix):
        return [
            (
                item.case_id,
                item.actual_verdict,
                item.actual_stage,
                item.actual_rule_id,
                item.actual_basis,
                item.refusal_class,
            )
            for item in matrix.outcomes
        ]

    assert fingerprint(first) == fingerprint(second)
    assert render_markdown(first) == render_markdown(second)
    assert (first.true_positive, first.false_positive) == (
        second.true_positive,
        second.false_positive,
    )


def test_gold_fixture_is_not_modified_by_the_matrix_run():
    """金标准是只读数据：对拍不得改写它。"""
    before = file_sha256(GOLD_FILE)
    run_matrix(RECORDS)
    assert file_sha256(GOLD_FILE) == before
    assert set(path.name for path in (TESTS_DIR / "gold").iterdir()) == {
        "cases.tsv",
        "README.md",
    }


def test_report_numbers_come_only_from_the_gold_set():
    """报告里的准确率数字只能来自人工标注集——压力集不得混进来。"""
    stress = TESTS_DIR / "stress"
    report = render_markdown(MATRIX)
    assert "tests/gold/cases.tsv" in report
    if stress.exists():
        assert "tests/stress" not in report
    assert MISSING_RING_VERDICTS  # 口径写死在代码里，不随夹具漂移
