"""金标准夹具的**自检**（不是判定内核的对拍，对拍在第 9 条任务）。

这一组用例守住四件事：

1. **量够**：≥ 50 例、负样本 ≥ 50%、九类必答负样本各 ≥ 3 例、九个环节各 ≥ 5 例。
2. **形对**：每例六个必填字段齐全；依据锚点能点回原始记录（投递表行号 / FHIR 资源 id）。
3. **不泄漏**：金标准里没有生成器产物——生成队列只准进 ``tests/stress/``。
4. **可回放**：``--gold-case-id GOLD-0029`` 单独回放某一例；已实现的规则当场对拍，
   尚未实现的规则必须在 :data:`PENDING_RULES` 里登记在案（登记漏了就测试失败）。
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent))

from blood_audit.chain.rules import evaluate_chain  # noqa: E402
from gold_loader import (  # noqa: E402
    CASES_FILE,
    EXTRA_FIELDS,
    GOLD_DIR,
    REQUIRED_FIELDS,
    GoldCase,
    load_gold_cases,
)

TESTS_DIR = Path(__file__).parent
GOLD_README = GOLD_DIR / "README.md"

#: spec.md 规则表里登记的规则号（依据列见 spec.md「规则表」）
SPEC_RULE_IDS = {"R1", "R2", "R3", "R4", "R5", "R6", "R7", "R8", "R9"}
#: 依据标「经验推断 / 待补」的规则：本轮只比对、只提示，不出判定结论
EXPERIENCE_INFERRED_RULES = {"R3", "R6", "R7"}

#: 九个环节（与 spec.md 最小数据格式、任务 8 的环节配置一致）
NINE_STAGES = (
    "用血申请",
    "输血治疗知情同意",
    "适应证判断",
    "配血",
    "取血发血",
    "临床输血",
    "输血中观察",
    "输血后管理",
    "输血不良反应处置",
)
#: 各环节在统一袋链里靠哪些字段判断「这一环有数据」
STAGE_FIELDS: dict[str, tuple[str, ...]] = {
    "用血申请": ("request_no", "requesting_dept"),
    "输血治疗知情同意": ("consent_signed_at",),
    "适应证判断": ("indication_approved_by", "indication_approved_at"),
    "配血": ("crossmatch_result",),
    "取血发血": ("issued_at",),
    "临床输血": ("procedure_started_at", "procedure_ended_at"),
    "输血中观察": ("observations",),
    "输血后管理": ("post_management_at",),
    "输血不良反应处置": ("adverse_event",),
}

#: 任务要求的九类必答负样本
MANDATED_CATEGORIES = (
    "缺知情同意",
    "发血后未回输血记录",
    "输中观察漏项",
    "不良反应漏报",
    "袋号重复一袋两发",
    "跨环节串单",
    "缺适应证判断",
    "环节顺序颠倒",
    "已作废袋次仍发血",
)

#: 全部合法的期望判定（判定内核只准产出这几种）
VERDICT_REGISTRY = {
    "无异常",
    "漏环",
    "缺知情同意",
    "缺适应证判断",
    "环节顺序颠倒",
    "跳环未留痕",
    "不良反应漏报",
    "不良反应未闭环",
    "一袋两发",
    "作废后仍发血",
    "待人工裁定",
}

#: 判定内核**已经实现**并能当场对拍的（规则号, 期望判定）
LIVE_RULES: dict[tuple[str, str], str] = {
    ("R1", "漏环"): "blood_audit.chain.rules._r1_stage_completeness",
    ("R1", "环节顺序颠倒"): "blood_audit.chain.rules._r1_observation_after_transfusion",
    ("R5", "缺知情同意"): "blood_audit.chain.rules._r1_stage_completeness",
    ("R5", "环节顺序颠倒"): "blood_audit.chain.rules._r5_consent_signed_after_transfusion",
    ("R6", "缺适应证判断"): "blood_audit.chain.rules._r1_stage_completeness",
    ("R2", "跳环未留痕"): "blood_audit.chain.rules._r1_stage_completeness",
    ("R4", "不良反应漏报"): "blood_audit.chain.rules._r4_adverse",
    ("R4", "不良反应未闭环"): "blood_audit.chain.rules._r4_adverse",
    ("R8", "一袋两发"): "blood_audit.chain.rules._r8_double_dispense",
    ("R8", "作废后仍发血"): "blood_audit.chain.rules._r8_voided_then_dispensed",
    ("R8", "待人工裁定"): "blood_audit.chain.rules._r8_binding_ambiguity",
    ("R7", "待人工裁定"): "blood_audit.chain.rules._r7_abo_mismatch",
}

#: 尚未实现的规则：必须登记在案并写明落地任务，登记漏了 = 夹具与内核口径漂移
PENDING_RULES: dict[tuple[str, str], str] = {}

#: **已知漏判**：夹具内部对不上的那几例。
#:
#: GOLD-0031 的 ``expected_basis`` 写「observations[].observation_at=
#: 2026-02-04 13:40 晚于 procedure.ended_at=2026-02-04 11:40」，但它自己的
#: ``input`` 里三条观察的时点是 11:00 / 11:10 / 11:15——**13:40 这个值在载荷里
#: 不存在**。按标注的口径（观察时点晚于输血结束 → 环节顺序颠倒），
#: 这一例在现有载荷上**判不出来**。
#:
#: 夹具是只读数据（``tests/gold/README.md``：任何任务都不得改写它的真值），
#: 所以这里如实登记为已知漏判：它进 ``reports/misjudged.csv``，由人复核
#: 决定要不要回炉重标，而不是让内核去迁就一个数据里没有的值。
KNOWN_MISSES: dict[str, str] = {
    "GOLD-0031": (
        "expected_basis 引用的 observations[].observation_at=2026-02-04 13:40 "
        "在 input 里不存在（实际为 11:00 / 11:10 / 11:15），按现有载荷判不出时序倒挂"
    ),
}

#: 依据锚点：要么是投递表行号，要么是 FHIR 资源坐标
ANCHOR_BEDSIDE = re.compile(r"投递表第\s*(\d+)\s*行")
ANCHOR_FHIR = re.compile(r"FHIR\s+([A-Za-z]+)/([A-Za-z0-9._-]+)")
#: 字段路径（含点号与方括号下标）
FIELD_TOKEN = re.compile(r"[A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z_][A-Za-z0-9_]*|\[[^\]]*\])*")
#: spec.md 的分组别名（依据锚点里可以写分组名，不必写全路径）
SPEC_GROUPS = {
    "bag",
    "request",
    "consent",
    "indication",
    "dispense",
    "procedure",
    "observation",
    "adverse_event",
    "stage",
}

ALL_CASES = load_gold_cases()
CASES_BY_ID = {case.case_id: case for case in ALL_CASES}


def _pytest_ids(cases: list[GoldCase]) -> list[str]:
    return [case.case_id for case in cases]


# ---------------------------------------------------------------- 规模与构成


def test_gold_set_has_at_least_fifty_cases():
    assert len(ALL_CASES) >= 50, f"金标准只有 {len(ALL_CASES)} 例，少于 50 例"


def test_negative_samples_are_at_least_half():
    negatives = [case for case in ALL_CASES if case.is_negative]
    ratio = len(negatives) / len(ALL_CASES)
    assert ratio >= 0.5, f"负样本占比只有 {ratio:.1%}，低于 50%"


def test_the_nine_mandated_negative_categories_are_all_covered():
    counts = {category: 0 for category in MANDATED_CATEGORIES}
    for case in ALL_CASES:
        if case.is_negative and case.category in counts:
            counts[case.category] += 1
    thin = {category: count for category, count in counts.items() if count < 3}
    assert not thin, f"这九类负样本各要 ≥ 3 例，实际不足：{thin}"


def test_nine_stages_are_each_covered_by_at_least_five_cases():
    """每个环节都要有足够多的样例练手：既要看数据覆盖，也要看判定落点。"""
    data_hits = {stage: 0 for stage in NINE_STAGES}
    landing_hits = {stage: 0 for stage in NINE_STAGES}
    for case in ALL_CASES:
        for stage, fields in STAGE_FIELDS.items():
            if any(case.chain.get(field) for field in fields):
                data_hits[stage] += 1
        if case.stage in landing_hits:
            landing_hits[case.stage] += 1

    thin_data = {stage: hit for stage, hit in data_hits.items() if hit < 5}
    thin_landing = {stage: hit for stage, hit in landing_hits.items() if hit < 5}
    assert not thin_data, f"这些环节的数据覆盖不足 5 例：{thin_data}"
    assert not thin_landing, f"这些环节的判定落点不足 5 例：{thin_landing}"


def test_case_ids_are_unique_and_sequential():
    ids = [case.case_id for case in ALL_CASES]
    assert len(ids) == len(set(ids)), "case_id 有重复"
    expected = [f"GOLD-{index:04d}" for index in range(1, len(ids) + 1)]
    assert ids == expected, "case_id 不是从 GOLD-0001 起连续编号"


# ---------------------------------------------------------------- 字段与锚点


def test_every_case_carries_the_six_required_fields():
    for case in ALL_CASES:
        assert case.case_id.strip(), "case_id 为空"
        assert case.expected_verdict.strip(), f"{case.case_id} 缺 expected_verdict"
        assert case.expected_basis.strip(), f"{case.case_id} 缺 expected_basis"
        assert case.source.strip(), f"{case.case_id} 缺 source"
        assert isinstance(case.is_negative, bool), f"{case.case_id} 的 is_negative 不是布尔"
        assert case.chain.get("bag_no"), f"{case.case_id} 的 input 缺袋号"


def test_expected_verdicts_come_from_the_registry():
    for case in ALL_CASES:
        assert case.expected_verdict in VERDICT_REGISTRY, (
            f"{case.case_id} 的期望判定 {case.expected_verdict!r} 不在登记簿里"
        )


def test_is_negative_agrees_with_expected_verdict():
    for case in ALL_CASES:
        expect_flag = case.expected_verdict != "无异常"
        assert case.is_negative == expect_flag, (
            f"{case.case_id}：期望判定 {case.expected_verdict} 与 is_negative={case.is_negative} 不一致"
        )


def test_expected_basis_points_back_to_the_record_coordinate():
    for case in ALL_CASES:
        basis = case.expected_basis
        bedside = ANCHOR_BEDSIDE.search(basis)
        fhir = ANCHOR_FHIR.search(basis)
        assert bedside or fhir, f"{case.case_id} 的依据没有指向原始记录坐标：{basis}"

        record = case.record_ref
        if record.get("form") == "bedside_delivery":
            assert bedside, f"{case.case_id} 是投递表来源，依据里却没有行号"
            assert bedside.group(1) == str(case.record_row), (
                f"{case.case_id} 的依据行号与 input.record_ref 对不上"
            )
        else:
            assert fhir, f"{case.case_id} 是 FHIR 来源，依据里却没有资源坐标"
            assert f"{fhir.group(1)}/{fhir.group(2)}" == case.record_resource, (
                f"{case.case_id} 的依据资源 id 与 input.record_ref 对不上"
            )


def test_expected_basis_names_a_field_path():
    for case in ALL_CASES:
        known = {key.lower() for key in case.chain}
        known |= SPEC_GROUPS
        hits = [
            token
            for token in FIELD_TOKEN.findall(case.expected_basis)
            if token.split(".")[0].split("[")[0].lower() in known
        ]
        assert hits, (
            f"{case.case_id} 的依据里没有指向统一袋链字段的路径：{case.expected_basis}"
        )


def test_rule_ids_are_declared_in_the_spec_rule_table():
    for case in ALL_CASES:
        if case.expected_verdict != "无异常":
            assert case.rule_id in SPEC_RULE_IDS, (
                f"{case.case_id} 的规则号 {case.rule_id!r} 不在 spec.md 规则表里"
            )
        elif case.rule_id:
            # 正例也可能挂规则号：意思是「该规则在本例上不得误报」
            assert case.rule_id in SPEC_RULE_IDS, (
                f"{case.case_id} 的规则号 {case.rule_id!r} 不在 spec.md 规则表里"
            )
        assert case.stage in NINE_STAGES or case.stage == "全程", (
            f"{case.case_id} 的判定落点 {case.stage!r} 不是九个环节之一"
        )


def test_experience_inferred_rules_only_prompt_never_judge():
    """R3 / R6 / R7 的官方依据待补：本轮只比对、只提示，不出判定结论。"""
    allowed = {
        "R3": {"无异常"},
        "R6": {"缺适应证判断"},
        "R7": {"待人工裁定"},
    }
    for case in ALL_CASES:
        if case.rule_id in EXPERIENCE_INFERRED_RULES:
            assert case.expected_verdict in allowed[case.rule_id], (
                f"{case.case_id}（{case.rule_id} 依据待补）只能产出 {allowed[case.rule_id]}，"
                f"实际是 {case.expected_verdict}"
            )


# ---------------------------------------------------------------- 防泄漏


def test_gold_set_contains_no_generated_data():
    for case in ALL_CASES:
        assert "generated_by" not in case.chain, f"{case.case_id} 带生成标记"
        assert not case.case_id.startswith(("SYN", "GEN")), f"{case.case_id} 像是生成样例"
        assert "生成器" not in case.source and "synthetic" not in case.source.lower()

    files = {path.name for path in GOLD_DIR.iterdir() if path.is_file()}
    assert files <= {"cases.tsv", "README.md"}, f"tests/gold/ 里混进了别的文件：{files}"

    stress = TESTS_DIR / "stress"
    if stress.exists():
        assert stress.is_dir() and not any(
            path.suffix == ".tsv" and "gold" in path.name for path in stress.iterdir()
        ), "压力集不得把金标准夹具收进去"


def test_gold_fixture_file_is_tab_separated_with_a_stable_header():
    header = CASES_FILE.read_text(encoding="utf-8").splitlines()[0].split("\t")
    assert header[: len(REQUIRED_FIELDS)] == list(REQUIRED_FIELDS)
    assert header[len(REQUIRED_FIELDS) :] == list(EXTRA_FIELDS)


# ---------------------------------------------------------------- README 统计对账


def test_readme_stats_match_the_fixture():
    text = GOLD_README.read_text(encoding="utf-8")

    stated_total = re.search(r"总例数\s*\*{0,2}(\d+)", text)
    stated_negative = re.search(r"负样本\s*\*{0,2}(\d+)\s*\*{0,2}\s*[（(]?([\d.]+)%", text)
    assert stated_total and stated_negative, "README 里没写清总例数与负样本占比"
    assert int(stated_total.group(1)) == len(ALL_CASES), "README 的总例数与夹具对不上"

    negatives = sum(1 for case in ALL_CASES if case.is_negative)
    assert int(stated_negative.group(1)) == negatives, "README 的负样本数与夹具对不上"
    assert abs(float(stated_negative.group(2)) - negatives / len(ALL_CASES) * 100) < 0.1

    counts: dict[str, int] = {}
    for case in ALL_CASES:
        counts[case.category] = counts.get(case.category, 0) + 1
    section = text.split("## 样本构成统计", 1)[-1].split("\n## ", 1)[0]
    table = dict(re.findall(r"^\|\s*([^|]+?)\s*\|\s*(\d+)\s*\|", section, re.MULTILINE))
    table = {key.strip(): int(value) for key, value in table.items() if key.strip() in counts}
    assert table == counts, f"README 的构成统计与夹具对不上：\nREADME={table}\n夹具={counts}"


def test_readme_records_the_annotation_protocol_and_leakage_rules():
    text = GOLD_README.read_text(encoding="utf-8")
    for keyword in ("标注规程", "双人独立标注", "裁定", "防泄漏", "tests/stress/"):
        assert keyword in text, f"README 里没有「{keyword}」这一节"


# ---------------------------------------------------------------- 单例回放


@pytest.mark.parametrize("case", ALL_CASES, ids=_pytest_ids(ALL_CASES))
def test_replay_case_against_engine(case: GoldCase, request):
    """回放某一例：已实现的规则当场对拍，未实现的必须登记在 :data:`PENDING_RULES`。

    已知漏判（夹具自身对不上的那几例）必须登记在 :data:`KNOWN_MISSES` 里，
    并断言它**确实**没被报出来——否则漏判会悄悄溜进报告。
    """
    selected = request.config.getoption("--gold-case-id")
    if selected and case.case_id != selected:
        pytest.skip("未选中该例")

    chain = case.to_bag_chain()
    verdicts = evaluate_chain(chain)

    if case.case_id in KNOWN_MISSES:
        assert verdicts == [], (
            f"{case.case_id} 登记为已知漏判（{KNOWN_MISSES[case.case_id]}），"
            f"内核却报了 {[item.to_row() for item in verdicts]}——登记与实现对不上"
        )
        return

    if case.expected_verdict == "无异常":
        assert verdicts == [], (
            f"{case.case_id} 是干净链，不该报出问题，却报了 "
            f"{[item.to_row() for item in verdicts]}"
        )
        return

    key = (case.rule_id, case.expected_verdict)
    if key in LIVE_RULES:
        assert len(verdicts) == 1, f"{case.case_id} 应恰好报一条，却报了 {len(verdicts)} 条"
        verdict = verdicts[0]
        assert verdict.verdict == case.expected_verdict
        assert verdict.rule_id == case.rule_id
        assert verdict.stage == case.stage
        if case.record_row is not None:
            assert str(case.record_row) in verdict.basis_anchor, "依据锚点必须带投递表行号"
        else:
            assert case.record_resource in verdict.basis_anchor, (
                "依据锚点必须带 FHIR 资源坐标"
            )
        return

    assert key in PENDING_RULES, (
        f"{case.case_id} 的 ({case.rule_id}, {case.expected_verdict}) 既没有实现，"
        f"也没登记在 PENDING_RULES 里——夹具与判定内核口径漂移了"
    )


def test_replay_is_not_vacuous():
    """回放必须真的跑到判定内核：至少有一批例例由已实现规则当场断言。"""
    live = [
        case
        for case in ALL_CASES
        if (case.rule_id, case.expected_verdict) in LIVE_RULES
        or case.expected_verdict == "无异常"
    ]
    assert len(live) >= 10, f"能当场对拍的例例只有 {len(live)} 条，回放形同虚设"
    assert any(
        (case.rule_id, case.expected_verdict) in LIVE_RULES for case in ALL_CASES
    ), "没有任何一例走到已实现规则上"
