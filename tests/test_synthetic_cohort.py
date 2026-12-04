"""规模队列生成器：确定性、降级、三形态同构、压力集与金标准的物理分离。

这一层回答的是「拿什么数据压测」：

* **确定性**：同 seed 重跑必须逐字节一致——否则 sha256 当不了证据，
  回归对比也无从谈起。
* **降级**：公开数据拉不到时**不许把整轮跑挂**，也不许悄悄假装拉到过。
* **三形态同构**：同一批袋次写成 FHIR / 只读视图 / 床旁投递表三份文件，
  读回来必须逐袋一致——不是「三份长得不一样的文件看着像」，是**真的同一件事**。
* **数据分层**：压力集（生成器造的）与金标准（人工标注的）必须物理分开。
  生成器造的数据**永远不是 truth**：它按已知形态造题，规则跑它等于自己
  给自己判卷。
"""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import pytest

from blood_audit.ingest.file_adapter import build_chains
from blood_audit.synth.cohort import (
    COHORT_REFERENCE_TIME,
    DEFAULT_SEED,
    SHAPE_LABELS,
    SHAPE_WEIGHTS,
    generate_bags,
    probe_public_sources,
    run_cohort,
    select_stress_subset,
    to_delivery_rows,
    to_fhir_bundle,
    to_view_rows,
    verify_isomorphic,
)

PROJECT_ROOT = Path(__file__).resolve().parents[1]
SCRIPT = PROJECT_ROOT / "scripts" / "gen_synthetic_cohort.py"
GOLD_DIR = PROJECT_ROOT / "tests" / "gold"
STRESS_DIR = PROJECT_ROOT / "tests" / "stress"
FIXTURES_DIR = PROJECT_ROOT / "tests" / "fixtures"


# ---------------------------------------------------------------------------
# 确定性
# ---------------------------------------------------------------------------


def test_same_seed_produces_identical_bags():
    """同 seed 生成的袋次逐字段一致。"""
    left = generate_bags(seed=20260101, count=120)
    right = generate_bags(seed=20260101, count=120)
    assert [bag.bag_no for bag in left] == [bag.bag_no for bag in right]
    assert left == right


def test_different_seed_produces_different_cohort():
    """换个 seed 就是另一批数据（不是把同一个模板复制两遍）。

    袋号是按序号编的，换 seed 也不变——它是标识符，不是数据。
    """
    left = generate_bags(seed=20260101, count=120)
    right = generate_bags(seed=20260202, count=120)
    assert [bag.dept for bag in left] != [bag.dept for bag in right]
    assert [bag.request_at for bag in left] != [bag.request_at for bag in right]
    assert [bag.shape for bag in left] != [bag.shape for bag in right]


def test_same_seed_writes_byte_identical_files(tmp_path):
    """同 seed 重跑产出逐字节一致——sha256 才能当证据。"""
    first = run_cohort(seed=7, count=80, out_dir=tmp_path / "a", stress_dir=None, offline=True)
    second = run_cohort(seed=7, count=80, out_dir=tmp_path / "b", stress_dir=None, offline=True)

    names = sorted(path.name for path in (tmp_path / "a").glob("*") if path.is_file())
    assert names, "生成器没有产出文件"
    for name in names:
        if name == "manifest.json":
            continue
        left = (tmp_path / "a" / name).read_bytes()
        right = (tmp_path / "b" / name).read_bytes()
        assert left == right, f"{name} 同 seed 重跑不一致"

    left_manifest = dict(first.manifest)
    right_manifest = dict(second.manifest)
    left_manifest.pop("volatile")
    right_manifest.pop("volatile")
    assert left_manifest == right_manifest, "manifest 除 volatile 外应逐字段一致"


def test_manifest_marks_the_volatile_block_explicitly(tmp_path):
    """易变字段单独放一块并写清：看的人知道哪几处每次都会变。"""
    result = run_cohort(seed=3, count=40, out_dir=tmp_path / "c", stress_dir=None, offline=True)
    volatile = result.manifest["volatile"]
    assert "generated_at" in volatile
    assert "note" in volatile
    assert "generated_at" not in json.dumps(
        {k: v for k, v in result.manifest.items() if k != "volatile"}, ensure_ascii=False
    )


# ---------------------------------------------------------------------------
# 公开数据探测与降级
# ---------------------------------------------------------------------------


def test_offline_mode_marks_degraded_and_still_succeeds(tmp_path):
    """断网演练：降级标记写进 manifest，生成照跑不误。"""
    result = run_cohort(seed=11, count=30, out_dir=tmp_path / "d", stress_dir=None, offline=True)
    manifest = result.manifest
    assert manifest["degraded"] is True
    assert manifest["degraded_reason"] == "E_PUBLIC_SOURCE_OFFLINE"
    assert manifest["source"] == "builtin-synthetic"
    assert manifest["counts"]["bags"] == 30
    for source in manifest["public_sources"]:
        assert source["status"] == "skipped"
        assert source["reason_code"] == "E_PUBLIC_SOURCE_OFFLINE"


def test_unreachable_public_source_is_recorded_not_fatal(tmp_path):
    """拉到不动的来源：记原因码继续跑，**不许把整轮跑挂**。"""
    results = probe_public_sources(
        offline=False,
        timeout=2.0,
        retries=1,
        save_dir=tmp_path / "public",
        env={"PUBLIC_DATASET_URLS": "https://127.0.0.1:9/nope.json"},
    )
    assert len(results) == 1
    assert results[0].status in {"unreachable", "rejected"}
    assert results[0].reason_code in {
        "E_PUBLIC_SOURCE_UNREACHABLE",
        "E_PUBLIC_SOURCE_TIMEOUT",
        "E_PUBLIC_SOURCE_HTTP_ERROR",
    }


def test_public_source_env_replaces_the_builtin_list(monkeypatch):
    """环境变量给的是**整体替换**，院内自建数据源不用改代码。"""
    monkeypatch.setenv("PUBLIC_DATASET_URLS", "https://a.example/x.json,https://b.example/y.zip")
    results = probe_public_sources(offline=True, env=None)
    assert [item.url for item in results] == [
        "https://a.example/x.json",
        "https://b.example/y.zip",
    ]
    assert results[0].reason_code == "E_PUBLIC_SOURCE_OFFLINE"


def test_manifest_records_public_source_details(tmp_path):
    """每个来源都要留下「能不能拉到、为什么、拉了多少条」。"""
    result = run_cohort(seed=5, count=20, out_dir=tmp_path / "e", stress_dir=None, offline=True)
    for source in result.manifest["public_sources"]:
        assert source["id"]
        assert source["url"].startswith("https://")
        assert source["purpose"]
        assert source["status"] in {"downloaded", "unreachable", "rejected", "skipped"}
        assert "attempts" in source


# ---------------------------------------------------------------------------
# 形态覆盖
# ---------------------------------------------------------------------------


def test_cohort_covers_every_anomaly_shape():
    """每类现场异常都要有样本——压测里没有这些形态，压出来的「扛得住」是假的。"""
    bags = generate_bags(seed=DEFAULT_SEED, count=1000)
    shapes = {bag.shape for bag in bags}
    for name, _ in SHAPE_WEIGHTS:
        assert name in shapes, f"缺形态 {name}"
    counts: dict[str, int] = {}
    for bag in bags:
        counts[bag.shape] = counts.get(bag.shape, 0) + 1
    for name, _ in SHAPE_WEIGHTS:
        if name == "normal":
            continue
        assert counts[name] >= 20, f"形态 {name} 只有 {counts[name]} 条，压不出问题"


def test_shape_labels_are_written_in_chinese():
    """形态说明要能被现场看懂，不是英文键名。"""
    for name, label in SHAPE_LABELS.items():
        assert label
        assert any("一" <= char <= "鿿" for char in label), f"{name} 的说明不是中文"


def test_overdue_shape_is_backdated_beyond_the_reference_time():
    """超期未回传的袋次必须真的落在基准时刻之前，不然「超期」是假的。"""
    bags = generate_bags(seed=DEFAULT_SEED, count=400)
    overdue = [bag for bag in bags if bag.shape == "overdue_no_callback"]
    assert overdue
    for bag in overdue:
        assert bag.request_at < COHORT_REFERENCE_TIME.strftime("%Y-%m-%d %H:%M")
        assert bag.issue_records and bag.issue_records[0].issued_at
        assert not bag.procedure_started_at, "超期未回传的袋次不该有输血开始时间"


def test_one_bag_two_issues_carries_two_issue_records():
    """一袋两发：同一袋号两条发血记录，两条形态都得数得出来。"""
    bags = generate_bags(seed=DEFAULT_SEED, count=400)
    doubled = [bag for bag in bags if bag.shape == "one_bag_two_issues"]
    assert doubled
    for bag in doubled:
        assert len(bag.issue_records) == 2
        assert bag.issue_records[0].issued_at != bag.issue_records[1].issued_at


# ---------------------------------------------------------------------------
# 三形态同构
# ---------------------------------------------------------------------------


def test_three_shapes_produce_identical_chains(tmp_path):
    """同一批袋次写成三份文件，读回来逐袋逐字段一致。"""
    result = run_cohort(seed=9, count=120, out_dir=tmp_path / "f", stress_dir=None, offline=True)
    verification = result.verification
    assert verification["isomorphic"], verification["problems"][:5]
    assert verification["bags"] == 120
    assert verification["fhir_chains"] == 120
    assert verification["sql_chains"] == 120
    assert verification["delivery_chains"] == 120


def test_xlsx_and_csv_delivery_read_the_same(tmp_path):
    """床旁换文件格式不换口径：xlsx 与 csv（GB18030）落下来一模一样。"""
    result = run_cohort(seed=13, count=60, out_dir=tmp_path / "g", stress_dir=None, offline=True)
    xlsx_chains, _ = build_chains(result.out_dir / "cohort_delivery.xlsx")
    csv_chains, table = build_chains(result.out_dir / "cohort_delivery.csv")
    assert table.encoding == "gb18030", "床旁 CSV 应走 GB18030 分支"
    assert [chain.bag_no for chain in xlsx_chains] == [chain.bag_no for chain in csv_chains]
    for left, right in zip(xlsx_chains, csv_chains):
        assert left.fields == right.fields


def test_cohort_carries_no_patient_identifiers(tmp_path):
    """合成队列同样不许带患者姓名与住院号。"""
    result = run_cohort(seed=17, count=60, out_dir=tmp_path / "h", stress_dir=None, offline=True)
    for path in result.out_dir.glob("*.csv"):
        text = path.read_text(encoding="utf-8", errors="replace")
        assert "住院号" not in text
        assert "患者姓名" not in text


# ---------------------------------------------------------------------------
# manifest 与压力集纪律
# ---------------------------------------------------------------------------


def test_manifest_records_counts_and_checksums(tmp_path):
    """manifest 要能当证据：条数、来源标记、降级原因、各文件 sha256 都在。"""
    result = run_cohort(seed=19, count=1000, out_dir=tmp_path / "i", stress_dir=None, offline=True)
    manifest = result.manifest
    assert manifest["schema"].startswith("blood-audit.synthetic-cohort/")
    assert manifest["counts"]["bags"] == 1000
    assert manifest["counts"]["view_rows"]["blood_request"] == 1000
    assert manifest["counts"]["delivery_rows"] >= 1000
    files = manifest["files"]
    assert files
    for item in files:
        assert len(item["sha256"]) == 64
        assert item["bytes"] > 0
        assert (result.out_dir / item["path"]).exists()


def test_stress_subset_covers_every_shape(tmp_path):
    """压力集子集：每类异常都要有，再补正常袋次。"""
    bags = generate_bags(seed=21, count=600)
    subset = select_stress_subset(bags)
    shapes = {bag.shape for bag in subset}
    for name, _ in SHAPE_WEIGHTS:
        assert name in shapes
    assert len(subset) <= 200
    assert len(subset) == len({bag.bag_no for bag in subset})


def test_stress_set_is_physically_separate_from_gold():
    """金标准与压力集物理分开：压力集里不许出现 cases.tsv。"""
    assert (GOLD_DIR / "cases.tsv").exists()
    assert not (STRESS_DIR / "cases.tsv").exists()
    assert not (STRESS_DIR / "gold").exists()
    gold_files = {path.name for path in GOLD_DIR.iterdir() if path.is_file()}
    assert "cases.tsv" in gold_files


def test_fixtures_are_not_used_as_scale_data():
    """规模数据不许混进单测夹具目录。"""
    offenders = [
        path.name
        for path in FIXTURES_DIR.rglob("*")
        if path.is_file() and path.stat().st_size > 200 * 1024
    ]
    assert not offenders, f"夹具目录里出现了大文件（疑似规模数据）：{offenders}"


def test_generated_data_is_not_marked_as_truth(tmp_path):
    """生成器造的数据不是 truth：压力集里不许出现 expected_verdict 之类的判定列。"""
    result = run_cohort(seed=23, count=60, out_dir=tmp_path / "j", stress_dir=None, offline=True)
    for path in result.out_dir.glob("*.csv"):
        header = path.read_text(encoding="utf-8", errors="replace").splitlines()[0]
        assert "expected_verdict" not in header
        assert "is_negative" not in header


# ---------------------------------------------------------------------------
# 脚本入口
# ---------------------------------------------------------------------------


def test_script_entrypoint_runs_and_reports(tmp_path):
    """脚本是单一入口：跑得通、退出码 0、把结论打在屏幕上。"""
    completed = subprocess.run(
        [
            sys.executable,
            str(SCRIPT),
            "--offline",
            "--bags",
            "40",
            "--out",
            str(tmp_path / "k"),
            "--stress-dir",
            "",
        ],
        cwd=PROJECT_ROOT,
        capture_output=True,
        text=True,
        timeout=300,
    )
    assert completed.returncode == 0, completed.stderr[-2000:]
    assert "三形态同构自检：通过" in completed.stdout
    assert (tmp_path / "k" / "manifest.json").exists()


def test_script_rejects_nothing_and_always_writes_a_manifest(tmp_path):
    """袋数为 0 也要给出一份 manifest（哪怕提示是空队列），不能无声失败。"""
    result = run_cohort(seed=1, count=0, out_dir=tmp_path / "l", stress_dir=None, offline=True)
    assert (result.out_dir / "manifest.json").exists()
    assert result.manifest["counts"]["bags"] == 0
