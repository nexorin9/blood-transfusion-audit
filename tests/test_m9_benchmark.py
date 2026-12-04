"""M9 benchmark：人工翻台账基线 vs 本产品告警时长。

「惊艳点」不能只是一句话，得有两个数站在旁边。这一条验收四件事：

* **三个数都在**：人工基线时长、本产品告警时长（及两者比值）、漏环召回率
  与误报数——报告里缺一个都不行；
* **本产品侧是真测出来的**：走真实 HTTP 受理接口、真常驻巡检、真 webhook
  出站、真 SSE 可见性；「超了时 → 告警送达」这一段不许把时限等待算进去
  充数（那是环节配置口径，不是产品的功劳）；
* **人工侧是估算，参数可追溯**：每个推出的数都能说清由哪个参数推来的，
  参数一改比值跟着改；
* **判定质量复用金标准**：precision / recall / 漏环召回率 / 误报数直接取
  人工标注集的对拍结果，不另造数。

真机那轮（真服务 + 真 webhook + 真巡检，约 6 分钟）由
``scripts/bench_alert_latency.py`` 跑，落 ``reports/benchmark.md``；本文件
验的是**口径算得对**、**报告落盘且含齐三块数**，以及报告里那些数与重跑
金标准对拍逐项一致。
"""

from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
SCRIPT = ROOT / "scripts" / "bench_alert_latency.py"


def _load_module():
    """把 benchmark 脚本当模块加载（它是脚本，不进包）。"""
    spec = importlib.util.spec_from_file_location("bench_alert_latency", SCRIPT)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


bench = _load_module()


# ---------------------------------------------------------------------------
# 人工基线模型
# ---------------------------------------------------------------------------
def test_manual_baseline_derivation_is_traceable() -> None:
    """每个推出的数都能说清由哪个参数推来的。"""
    manual = bench.estimate_manual_baseline(
        in_flight_per_shift=12,
        per_bag_minutes=6.0,
        shift_hours=8.0,
        reviews_per_day=2,
        monthly_review_days=30,
    )
    params = manual["params"]
    # 每班逐袋翻查时长 = 在途袋次 × 逐袋耗时
    assert manual["per_shift_review_minutes"] == pytest.approx(12 * 6.0)
    # 翻查间隔 = 班次时长 ÷ 每天轮次
    assert manual["review_interval_minutes"] == pytest.approx(8 * 60 / 2)
    # 发现滞后 = 等下一次翻查（间隔一半）+ 排在队列前面的袋（半数 × 逐袋耗时）
    assert manual["wait_minutes"] == pytest.approx(120.0)
    assert manual["queue_minutes"] == pytest.approx(36.0)
    assert manual["detect_minutes"] == pytest.approx(156.0)
    assert manual["detect_hours"] == pytest.approx(2.6, abs=0.01)
    assert manual["monthly_detect_days"] == 30
    assert params["in_flight_per_shift"] == 12


def test_manual_baseline_scales_with_parameters() -> None:
    """参数一改，推出的数跟着改——比值不是写死的。"""
    base = bench.estimate_manual_baseline(
        in_flight_per_shift=12,
        per_bag_minutes=6.0,
        shift_hours=8.0,
        reviews_per_day=2,
        monthly_review_days=30,
    )
    heavier = bench.estimate_manual_baseline(
        in_flight_per_shift=24,
        per_bag_minutes=6.0,
        shift_hours=8.0,
        reviews_per_day=2,
        monthly_review_days=30,
    )
    assert heavier["detect_minutes"] > base["detect_minutes"]
    faster = bench.estimate_manual_baseline(
        in_flight_per_shift=12,
        per_bag_minutes=3.0,
        shift_hours=8.0,
        reviews_per_day=2,
        monthly_review_days=30,
    )
    assert faster["detect_minutes"] < base["detect_minutes"]
    # 逐袋耗时只线性地放大「队列等待」那一段，等待那一段不动
    assert faster["wait_minutes"] == base["wait_minutes"]


# ---------------------------------------------------------------------------
# 统计口径
# ---------------------------------------------------------------------------
def test_summarize_uses_median_and_nearest_rank() -> None:
    summary = bench._summarize([1.0, 2.0, 3.0, 4.0, 100.0])
    assert summary["count"] == 5
    assert summary["median"] == 3.0
    assert summary["max"] == 100.0
    assert summary["min"] == 1.0
    # 最近秩 P95 = 实测第 95 百分位的那个样本（不是插值）
    assert summary["p95"] == 100.0


def test_summarize_handles_empty() -> None:
    summary = bench._summarize([])
    assert summary["count"] == 0
    assert summary["median"] == 0.0


def test_sample_splits_deadline_wait_from_detection() -> None:
    """「事件到达 → 送达」要含时限等待，「超了时 → 送达」不含。"""
    sample = bench.Sample(
        round_no=1,
        bag_no="BT-BENCH-0100",
        request_no="REQ-BENCH-0100",
        dept="普外科",
        stage="用血申请",
        seq=1,
        arrived_at=1000.0,
        due_at=1060.0,
        alerted_at=1061.0,
        ring_at=1060.5,
    )
    assert sample.total_seconds == pytest.approx(61.0)
    assert sample.detect_seconds == pytest.approx(1.0)
    assert sample.console_seconds == pytest.approx(60.5)


# ---------------------------------------------------------------------------
# 报告
# ---------------------------------------------------------------------------
@pytest.fixture(scope="module")
def report_pair() -> tuple[Path, dict]:
    md_path = ROOT / "reports" / "benchmark.md"
    json_path = ROOT / "reports" / "benchmark.json"
    if not md_path.is_file() or not json_path.is_file():
        pytest.skip(
            "还没跑过 benchmark：先跑 python3 scripts/bench_alert_latency.py"
        )
    payload = json.loads(json_path.read_text(encoding="utf-8"))
    return md_path, payload


def test_report_has_three_numbers(report_pair: tuple[Path, dict]) -> None:
    """三个数都在：人工基线时长 · 本产品时长与比值 · 漏环召回率与误报数。"""
    md_path, payload = report_pair
    text = md_path.read_text(encoding="utf-8")
    assert "人工翻台账" in text
    assert "比值" in text
    assert "漏环召回率" in text
    assert "误报" in text
    # 本产品侧：实测出来的三个时长指标
    assert payload["product"]["detect"]["count"] > 0, "本产品侧没有实测样本"
    assert payload["product"]["total"]["median"] > 0
    assert payload["product"]["console"]["count"] > 0
    # 比值：人工侧秒数 ÷ 本产品侧秒数
    manual_seconds = payload["manual"]["detect_minutes"] * 60
    assert payload["ratio_detect"] == pytest.approx(
        manual_seconds / payload["product"]["detect"]["median"], rel=1e-3
    )


def test_report_detect_is_shorter_than_total(report_pair: tuple[Path, dict]) -> None:
    """检测延迟必须比整段短——差的正好是时限等待那一段。"""
    _, payload = report_pair
    assert payload["product"]["detect"]["median"] < payload["product"]["total"]["median"]
    assert payload["manual"]["deadline_seconds"] == 60.0


def test_report_states_method_and_reproduction(report_pair: tuple[Path, dict]) -> None:
    """口径、命令、数据来源都写在报告里——别人照着能跑出同一组数。"""
    md_path, payload = report_pair
    text = md_path.read_text(encoding="utf-8")
    assert "python3 scripts/bench_alert_latency.py" in text
    assert "复现" in text
    assert "口径" in text
    assert "不确定性" in text
    assert payload["command"].startswith("python3 scripts/bench_alert_latency.py")
    assert "tests/gold/cases.tsv" in payload["data_source"]


def test_report_gold_numbers_match_a_fresh_rerun(report_pair: tuple[Path, dict]) -> None:
    """报告里的判定质量与现跑一次金标准对拍逐项一致（不另造数）。"""
    _, payload = report_pair
    fresh = bench.gold_section(ROOT / "tests" / "gold" / "cases.tsv")
    for key in (
        "total",
        "true_positive",
        "false_positive",
        "false_negative",
        "true_negative",
        "precision",
        "recall",
        "missing_ring_recall",
        "refusal_rate",
    ):
        assert payload["gold"][key] == fresh[key], key


def test_report_no_patient_identifier(report_pair: tuple[Path, dict]) -> None:
    """报告里不许出现患者标识（住院号 / 姓名）。"""
    md_path, _ = report_pair
    text = md_path.read_text(encoding="utf-8")
    assert "住院号" not in text
    assert "0123-53810f5a" not in text


def test_bench_stage_config_only_touches_first_stage(tmp_path: Path) -> None:
    """benchmark 配置只压第一环的时限，其余八环一字未动。"""
    target = bench.bench_stage_config(tmp_path / "stages.yaml")
    original = (
        bench.SRC / "blood_audit" / "chain" / "stages.yaml"
    ).read_text(encoding="utf-8")
    produced = target.read_text(encoding="utf-8")
    # 版本号与第一环时限被改了
    assert "stages-bench-1min" in produced
    assert "deadline_minutes: 1\n" in produced
    # 其余八环的时限原样保留
    for minutes in (60, 120, 240, 480, 1440):
        assert f"deadline_minutes: {minutes}\n" in produced
    # 原始配置没被就地改写
    assert "stages-bench-1min" not in original
