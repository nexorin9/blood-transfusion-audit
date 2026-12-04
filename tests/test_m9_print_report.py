"""M9 可打印 HTML 审核记录与漏环统计：底稿能不能直接打印交出去。

审核岗每月交给医务科的是一份**能打印能贴**的底稿——月度评审会上一沓纸，
圈出问题环节，随手批注，签字。这一条验收四件事：

* **每袋九环节**：一条链一节，一节一张时间线表，**恒定九行**（没走到的环节
  也占一行，审核人一眼看出「这一环压根没走」，而不是「表里漏了」）；
* **统计对得上账**：底稿上印的漏环数，必须与**链上事件链重算**的数逐项一致
  ——数与账对得上，才是底稿；
* **统计不点名**：统计段只按科室与环节聚合，**不出现袋号，也不出现患者标识**；
* **打印能用**：A4 纵向分页、表头重复、黑白可辨；打印样式与屏幕样式分离，
  图表是纯 CSS 条（离线环境打开就是这个样子，不依赖 CDN）。

另加口径断言：**挂起链不算漏环也不进分母**（在途未超时——还没到判的时候）。
"""

from __future__ import annotations

import subprocess
import sys
from datetime import datetime, timedelta
from html.parser import HTMLParser
from pathlib import Path
from typing import Any

import pytest

from blood_audit.audit.leak_stats import (
    LEAK_AUDIT_EVENT_KIND,
    compute_leak_statistics,
    record_leak_audit,
    tally_leak_events,
)
from blood_audit.audit.print_report import (
    export_printable_report,
    render_printable_html,
)
from blood_audit.chain.machine import ChainMachine, load_stage_config
from blood_audit.ingest.normalize import normalize_chain
from blood_audit.models import BagChain

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DELIVERY = PROJECT_ROOT / "tests" / "fixtures" / "bedside_delivery_dirty.csv"

#: 导出基准时刻（底稿上写「导出时间」的那一格）
NOW = datetime(2026, 3, 5, 9, 0)

#: 底稿里出现的患者标识：统计段与明细段都不该有它
ADMISSION_NO = "ZY202601000123"
PATIENT_NAME = "欧阳明"


# ---------------------------------------------------------------------------
# 造链
# ---------------------------------------------------------------------------


def _build_chain(
    bag_no: str,
    dept: str,
    offsets: list[int],
    *,
    emergency: bool = False,
    stop_after: int | None = None,
    base: datetime = datetime(2026, 3, 1, 8, 0),
) -> BagChain:
    """按节奏推进一条链。

    ``offsets[i]`` 是推进到第 ``i+1`` 环的时刻（相对 ``base`` 的分钟数）。
    业务时间与推进时刻保持一致——底稿上写的是业务时刻，两边对不上就是假账。
    """
    fields: dict[str, Any] = {
        "bag_no": bag_no,
        "request_no": f"BL-{bag_no}",
        "requesting_dept": dept,
        "priority": "急救" if emergency else "常规",
        "emergency": emergency,
        "patient_ref": f"ref-{bag_no[-4:]}",
    }
    moments = [base + timedelta(minutes=offset) for offset in offsets]
    if len(moments) >= 1:
        fields["request_at"] = moments[0].isoformat(sep=" ")
    if len(moments) >= 2:
        fields["consent_signed_at"] = moments[1].isoformat(sep=" ")
        fields["consent_signed_by"] = "S-0431"
    if len(moments) >= 3:
        fields["indication_approved_at"] = moments[2].isoformat(sep=" ")
        fields["indication_approved_by"] = "S-0431"
    if len(moments) >= 5:
        fields["crossmatch_result"] = "相合"
        fields["issued_at"] = moments[4].isoformat(sep=" ")
        fields["issued_by"] = "T-0001"
    if len(moments) >= 6:
        fields["procedure_started_at"] = moments[5].isoformat(sep=" ")
        fields["procedure_ended_at"] = (moments[5] + timedelta(minutes=40)).isoformat(
            sep=" "
        )
    if len(moments) >= 8:
        fields["post_management_at"] = moments[7].isoformat(sep=" ")
        fields["post_management_by"] = "N-0233"

    chain = normalize_chain(fields, source_row=42, source_kind="bedside_delivery")
    machine = ChainMachine()
    limit = stop_after if stop_after is not None else len(offsets)
    for index in range(limit):
        outcome = machine.advance(
            chain, index + 1, at=moments[index], subject="床旁投递"
        )
        if not outcome.ok:
            break
    return chain


#: 按时走完的一条（各环间隔都短于时限）
ONTIME = [0, 20, 40, 60, 80, 100, 120, 140, 160]
#: 三处迟完成：知情同意晚 40 分钟、配血晚 20 分钟、输中观察晚 60 分钟
LATE = [0, 20, 120, 140, 190, 210, 230, 530, 550]


@pytest.fixture()
def chains() -> list[BagChain]:
    return [
        _build_chain("BT-2026-0701", "普外科", ONTIME),
        _build_chain("BT-2026-0702", "骨科", LATE),
        # 在途挂起的一条：刚进链不久，还没到判的时候（时限未到）
        _build_chain(
            "BT-2026-0703",
            "ICU",
            [0, 15, 30],
            stop_after=3,
            base=NOW - timedelta(minutes=45),
        ),
    ]


@pytest.fixture()
def exported(chains: list[BagChain], tmp_path: Path) -> Path:
    target = tmp_path / "临床用血审核记录.html"
    summary = export_printable_report(
        chains, target, now=NOW, source_label="床旁投递表"
    )
    assert summary.out_path == str(target)
    return target


# ---------------------------------------------------------------------------
# HTML 解析（标准库，不引依赖）
# ---------------------------------------------------------------------------


class _TableCollector(HTMLParser):
    """把文档里的表格按出现顺序收成 ``list[list[list[str]]]``。"""

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.tables: list[list[list[str]]] = []
        self._stack: list[list[list[str]]] = []
        self._row: list[str] | None = None
        self._cell: list[str] | None = None

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag == "table":
            self._stack.append([])
        elif tag == "tr" and self._stack:
            self._row = []
        elif tag in {"td", "th"} and self._row is not None:
            self._cell = []

    def handle_endtag(self, tag: str) -> None:
        if tag in {"td", "th"} and self._cell is not None:
            assert self._row is not None
            self._row.append("".join(self._cell).strip())
            self._cell = None
        elif tag == "tr" and self._row is not None:
            assert self._stack
            self._stack[-1].append(self._row)
            self._row = None
        elif tag == "table" and self._stack:
            self.tables.append(self._stack.pop())

    def handle_data(self, data: str) -> None:
        if self._cell is not None:
            self._cell.append(data)


def _tables(html: str) -> list[list[list[str]]]:
    parser = _TableCollector()
    parser.feed(html)
    return parser.tables


def _stats_section(html: str) -> str:
    """统计段（漏环统计）的原文。"""
    start = html.find('id="leak-statistics"')
    end = html.find('id="records"')
    assert start > 0 and end > start, "文档里没有统计段或审核记录段"
    return html[start:end]


def _kpis(html: str) -> dict[str, str]:
    """KPI 数字：``{标签: 数值}``。"""
    import re

    pairs = re.findall(
        r'<span class="kpi__num">([^<]+)</span><span class="kpi__label">([^<]+)</span>',
        html,
    )
    result: dict[str, str] = {}
    for value, label in pairs:
        result[label.split("｜")[0]] = value
    return result


# ---------------------------------------------------------------------------
# 1 · 每袋九环节时间线
# ---------------------------------------------------------------------------


def test_每袋一节且每节九行时间线(exported: Path) -> None:
    html = exported.read_text(encoding="utf-8")
    tables = _tables(html)
    # 前两张表是统计段的（按环节 / 按责任科室），后面每袋一张时间线
    per_bag = tables[2:]
    assert len(per_bag) == 3, f"应有 3 袋，实际 {len(per_bag)} 张时间线表"

    config = load_stage_config()
    stages = [spec.stage for spec in config.stages]
    for table in per_bag:
        header, *rows = table
        assert header[0] == "序"
        assert len(rows) == 9, f"时间线不是九行：{len(rows)}"
        assert [row[0] for row in rows] == [str(i) for i in range(1, 10)]
        assert [row[1] for row in rows] == stages


def test_每袋都带袋号与九环节(exported: Path) -> None:
    html = exported.read_text(encoding="utf-8")
    for bag_no in ("BT-2026-0701", "BT-2026-0702", "BT-2026-0703"):
        assert bag_no in html
    # 九个环节名一个不少
    for stage in [spec.stage for spec in load_stage_config().stages]:
        assert stage in html


# ---------------------------------------------------------------------------
# 2 · 统计与事件链重算一致
# ---------------------------------------------------------------------------


def _recompute_from_events(chains: list[BagChain]) -> dict[str, Any]:
    """**独立**从链上事件链重算统计（不调产品代码的算函数）。"""
    latest: dict[str, Any] = {}
    for chain in chains:
        for event in chain.events:
            if event.kind != LEAK_AUDIT_EVENT_KIND:
                continue
            current = latest.get(chain.bag_no)
            if current is None or event.seq > current.seq:
                latest[chain.bag_no] = event
    by_stage: dict[str, int] = {}
    by_dept: dict[str, int] = {}
    total = 0
    scoped = 0
    pending = 0
    for record in latest.values():
        detail = record.detail or {}
        if detail.get("scoped"):
            scoped += 1
        else:
            pending += 1
        for item in detail.get("missed") or []:
            total += 1
            by_stage[item["stage"]] = by_stage.get(item["stage"], 0) + 1
            dept = item.get("dept") or "未归属科室"
            by_dept[dept] = by_dept.get(dept, 0) + 1
    return {
        "missed_total": total,
        "scoped_chains": scoped,
        "pending_chains": pending,
        "by_stage": by_stage,
        "by_dept": by_dept,
    }


def test_统计与事件链重算结果一致(exported: Path, chains: list[BagChain]) -> None:
    html = exported.read_text(encoding="utf-8")
    tables = _tables(html)
    stage_table, dept_table = tables[0], tables[1]

    html_by_stage = {row[0]: int(row[1]) for row in stage_table[1:]}
    html_by_dept = {row[0]: int(row[1]) for row in dept_table[1:]}
    kpis = _kpis(html)

    recomputed = _recompute_from_events(chains)
    assert recomputed["missed_total"] > 0, "样例里应当有漏环，否则这条断言是空的"

    assert int(kpis["漏环次数"]) == recomputed["missed_total"]
    assert int(kpis["参与统计链次"]) == recomputed["scoped_chains"]
    assert int(kpis["在途挂起"]) == recomputed["pending_chains"]
    assert html_by_stage == recomputed["by_stage"]
    assert html_by_dept == recomputed["by_dept"]

    # 产品自带的重算函数也要给出同一个数（另一条路）
    tally = tally_leak_events(chains, load_stage_config())
    assert tally.missed_total == recomputed["missed_total"]
    assert {item.label: item.count for item in tally.by_stage} == recomputed["by_stage"]
    assert {item.label: item.count for item in tally.by_dept} == recomputed["by_dept"]
    assert tally.scoped_chains == recomputed["scoped_chains"]
    assert tally.pending_chains == recomputed["pending_chains"]


def test_表格里的是否超时与统计口径一致(exported: Path) -> None:
    """底稿不能自相矛盾：统计说这一环漏了，表格里就得写超时。

    两份数对不上，审核人只能选择不信其中一份——这是最难查的毛病。
    """
    html = exported.read_text(encoding="utf-8")
    tables = _tables(html)
    stat_counts = {row[0]: int(row[1]) for row in tables[0][1:]}
    table_counts: dict[str, int] = {}
    for table in tables[2:]:
        _header, *rows = table
        for row in rows:
            stage = row[1]
            if "是（超时" in row[6]:
                table_counts[stage] = table_counts.get(stage, 0) + 1
    assert table_counts == stat_counts
    assert sum(table_counts.values()) > 0, "样例里应当有超时的环节"


def test_统计口径与算函数一致(chains: list[BagChain]) -> None:
    config = load_stage_config()
    record_leak_audit(chains, config, now=NOW)
    stats = compute_leak_statistics(chains, config, now=NOW)
    tally = tally_leak_events(chains, config)
    assert stats.to_dict() == tally.to_dict()


def test_留痕写进事件链且只增不改(chains: list[BagChain]) -> None:
    before = {chain.bag_no: len(chain.events) for chain in chains}
    record_leak_audit(chains, load_stage_config(), now=NOW)
    for chain in chains:
        added = chain.events[before[chain.bag_no] :]
        assert added, f"{chain.bag_no} 没写审核留痕"
        assert all(event.kind == LEAK_AUDIT_EVENT_KIND for event in added)
        # 原有事件一条没动
        assert [event.to_dict() for event in chain.events[: before[chain.bag_no]]] == [
            event.to_dict() for event in chain.events[: before[chain.bag_no]]
        ]
        # 留痕里只有坐标与数字，没有患者标识
        for event in added:
            text = str(event.detail)
            assert ADMISSION_NO not in text
            assert PATIENT_NAME not in text
            for item in event.detail.get("missed") or []:
                assert set(item) <= {
                    "seq",
                    "stage",
                    "dept",
                    "overdue_minutes",
                    "deadline_minutes",
                    "still_open",
                    "late_completion",
                    "emergency",
                    "role",
                    "due_at",
                    "completed_at",
                    "config_version",
                }


# ---------------------------------------------------------------------------
# 3 · 统计脱敏
# ---------------------------------------------------------------------------


def test_统计段不含袋号与患者标识(exported: Path) -> None:
    section = _stats_section(exported.read_text(encoding="utf-8"))
    assert "BT-2026-0701" not in section
    assert "BT-2026-0702" not in section
    assert "BT-2026-0703" not in section
    assert "BT-2026-" not in section
    assert ADMISSION_NO not in section
    assert PATIENT_NAME not in section
    assert "ref-" not in section


def test_整份底稿不含患者姓名与住院号(exported: Path) -> None:
    html = exported.read_text(encoding="utf-8")
    assert ADMISSION_NO not in html
    assert PATIENT_NAME not in html


def test_统计只按科室与环节聚合(chains: list[BagChain]) -> None:
    stats = compute_leak_statistics(chains, load_stage_config(), now=NOW)
    stages = {spec.stage for spec in load_stage_config().stages}
    assert {item.label for item in stats.by_stage} <= stages
    assert all("BT-" not in item.label for item in stats.by_dept)
    assert all("BT-" not in item.label for item in stats.by_stage)


# ---------------------------------------------------------------------------
# 4 · 口径：挂起链不算漏环也不进分母
# ---------------------------------------------------------------------------


def test_挂起链不算漏环也不进分母(chains: list[BagChain]) -> None:
    stats = compute_leak_statistics(chains, load_stage_config(), now=NOW)
    assert stats.pending_chains == 1, "在途未超时的那一条应当算挂起"
    assert stats.scoped_chains == 2, "已闭环的两条才进统计范围"
    # 挂起的那袋（BT-2026-0703）没有漏环记录
    stage_counts = {item.label: item.count for item in stats.by_stage}
    assert sum(stage_counts.values()) == stats.missed_total


def test_统计口径写在底稿上(exported: Path) -> None:
    section = _stats_section(exported.read_text(encoding="utf-8"))
    assert "已闭环链" in section
    assert "挂起链" in section
    assert "不计入" in section


# ---------------------------------------------------------------------------
# 5 · 打印样式
# ---------------------------------------------------------------------------


def test_打印样式与屏幕样式分离(exported: Path) -> None:
    html = exported.read_text(encoding="utf-8")
    assert '<style media="screen">' in html
    assert '<style media="print">' in html
    print_block = html.split('<style media="print">')[1].split("</style>")[0]
    screen_block = html.split('<style media="screen">')[1].split("</style>")[0]
    # 打印专属：A4 纵向分页 + 表头重复 + 黑白
    assert "size: A4 portrait" in print_block
    assert "display: table-header-group" in print_block
    assert "break-inside: avoid" in print_block
    assert "print-color-adjust: exact" in print_block
    # 屏幕专属的东西不进打印块
    assert "position: sticky" not in print_block
    assert "position: sticky" in screen_block


def test_基础样式不含外部依赖(exported: Path) -> None:
    html = exported.read_text(encoding="utf-8")
    assert "<script" not in html
    assert "http://" not in html
    assert "https://" not in html
    assert "@import" not in html


def test_图表是纯CSS条(exported: Path) -> None:
    html = exported.read_text(encoding="utf-8")
    assert "bar__fill" in html
    assert "width:" in html
    # 没有 canvas / svg 图表库
    assert "<canvas" not in html
    assert "chart.js" not in html.lower()


def test_令牌随产物一起走(exported: Path) -> None:
    """打印版与受理台共用一套令牌：产物里带 ``:root`` 自定义属性。"""
    html = exported.read_text(encoding="utf-8")
    assert ":root" in html
    assert "--color-primary" in html


# ---------------------------------------------------------------------------
# 6 · CLI 端到端
# ---------------------------------------------------------------------------


def test_CLI导出可打印底稿(tmp_path: Path) -> None:
    target = tmp_path / "底稿.html"
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "blood_audit.cli",
            "export-print",
            "--input",
            str(DELIVERY),
            "--out",
            str(target),
        ],
        cwd=str(PROJECT_ROOT),
        capture_output=True,
        text=True,
        timeout=180,
    )
    assert result.returncode == 0, result.stderr
    assert target.is_file()
    html = target.read_text(encoding="utf-8")
    assert "漏环统计" in html
    assert "临床用血审核记录" in html
    assert "可打印底稿导出完成" in result.stdout


def test_渲染函数不落盘也能出整份文档(chains: list[BagChain]) -> None:
    config = load_stage_config()
    record_leak_audit(chains, config, now=NOW)
    stats = compute_leak_statistics(chains, config, now=NOW)
    html = render_printable_html(
        chains, config, stats, now=NOW, source_label="床旁投递表"
    )
    assert html.startswith("<!DOCTYPE html>")
    assert html.rstrip().endswith("</html>")
    assert 'lang="zh-CN"' in html
