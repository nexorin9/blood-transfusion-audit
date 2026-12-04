"""可打印 HTML 版《临床用血审核记录》：A4 纵向、黑白可辨、能直接贴进底稿。

xlsx 那份是给信息科在电脑上核的；**医务科要的是能打印能贴的那一份**——
月度评审会上一沓纸，圈出问题环节，随手批注，签字。这份 HTML 就是为这个场景
做的：

* **A4 纵向分页**：``@page size: A4 portrait``，页边距按装订留够；
* **表头重复**：``thead { display: table-header-group }``——一页断了，下一页
  接着同一张表，表头照旧在顶上，审核人不会看着数据找不到列；
* **黑白可辨**：打印样式里所有色块转灰阶，条形图靠**长度**而不是颜色区分，
  每个条后面直接印次数与占比，复印成黑白也不丢信息；
* **打印样式与屏幕样式分离**：基础结构一份、屏幕专属一份、打印专属一份，
  三块互不掺杂——改打印版式不会碰屏上的受理台。

**统计段只按科室与环节聚合**：不出现袋号、不出现患者标识。漏环分布是给
科主任看的形状，不是点名册（口径见 :mod:`blood_audit.audit.leak_stats`）。

**不引图表库**：两张图（环节漏环分布、超时时长分布）用 CSS 宽度百分比画，
离线环境打开就是这个样子，不依赖任何 CDN。

**令牌沿用受理台那一套**：导出时把项目根 ``tokens.css`` 的 ``:root`` 块
嵌进产物里，打印版与屏上受理台共用一套颜色与字号；令牌文件不在时按中性色
回退（打印本来就是黑白的事，不能因为令牌缺席就导不出东西）。
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import datetime
from html import escape
from pathlib import Path
from typing import Any, Sequence

from ..chain.machine import StageConfig, load_stage_config
from ..drill_scope import is_drill_record
from ..models import BagChain
from .export import StageRow, stage_timeline
from .leak_stats import (
    LeakStatistics,
    StatBucket,
    audit_missed_stages,
    compute_leak_statistics,
    partition_chains,
    record_leak_audit,
)

__all__ = [
    "PrintSummary",
    "export_printable_report",
    "render_printable_html",
]


# ---------------------------------------------------------------------------
# 令牌
# ---------------------------------------------------------------------------


def _tokens_path() -> Path | None:
    """项目根 ``tokens.css`` 的位置（与受理台路由同一份真源）。"""
    candidates: list[Path] = []
    override = os.environ.get("BLOOD_TOKENS_PATH", "").strip()
    if override:
        candidates.append(Path(override).expanduser())
    here = Path(__file__).resolve()
    # src/blood_audit/audit/print_report.py → parents[3] 是项目根
    candidates.append(here.parents[3] / "tokens.css")
    for path in candidates:
        if path.is_file():
            return path
    return None


def _tokens_block() -> str:
    """把 ``tokens.css`` 的 ``:root`` 块抠出来嵌进产物。

    抠不到就返回空串——产物里所有颜色都写了中性色回退值，不会因为令牌
    文件缺席就变成不可读的裸样式。
    """
    path = _tokens_path()
    if path is None:
        return ""
    text = path.read_text(encoding="utf-8", errors="ignore")
    start = text.find(":root")
    if start < 0:
        return ""
    open_brace = text.find("{", start)
    if open_brace < 0:
        return ""
    depth = 0
    for index in range(open_brace, len(text)):
        char = text[index]
        if char == "{":
            depth += 1
        elif char == "}":
            depth -= 1
            if depth == 0:
                return text[start : index + 1]
    return ""


# ---------------------------------------------------------------------------
# 样式
# ---------------------------------------------------------------------------

#: 基础结构样式（屏幕与打印共用）：排版、表格、条形图。
BASE_CSS = """
* { box-sizing: border-box; }
body {
  margin: 0;
  color: var(--color-text, black);
  font-family: -apple-system, BlinkMacSystemFont, "PingFang SC", "Hiragino Sans GB",
    "Microsoft YaHei", "Source Han Sans SC", sans-serif;
  font-size: 1rem;
  line-height: 1.6;
}
.page { padding: 1.5rem 1.25rem 2.5rem; }
h1 { font-size: 1.5rem; margin: 0; letter-spacing: .02em; }
h2 { font-size: 1.125rem; margin: 2rem 0 .75rem; padding-left: .5rem; }
h3 { font-size: 1rem; margin: 1.25rem 0 .5rem; }
p { margin: .5rem 0; }
.doc-head__sub { margin: .25rem 0 0; color: var(--color-text-muted, gray); font-size: .875rem; }
.meta { display: grid; grid-template-columns: repeat(auto-fit, minmax(11rem, 1fr)); gap: .5rem 1.5rem; margin: 0; }
.meta dt { font-size: .75rem; color: var(--color-text-muted, gray); }
.meta dd { margin: 0; font-size: .875rem; font-variant-numeric: tabular-nums; }
.scope-note {
  font-size: .8125rem; color: var(--color-text-muted, gray);
  border: 1px solid var(--color-border, lightgray); border-radius: 6px; padding: .5rem .75rem;
}
.kpis { display: flex; flex-wrap: wrap; gap: .75rem; list-style: none; margin: 1rem 0; padding: 0; }
.kpis li { flex: 1 1 8rem; border: 1px solid var(--color-border, lightgray); border-radius: 8px; padding: .625rem .875rem; }
.kpi__num { display: block; font-size: 1.5rem; font-weight: 600; font-variant-numeric: tabular-nums; }
.kpi__label { font-size: .8125rem; color: var(--color-text-muted, gray); }
.chart { display: flex; flex-direction: column; gap: .375rem; margin: .5rem 0 1rem; }
.bar { display: grid; grid-template-columns: 9rem 1fr 9.5rem; align-items: center; gap: .5rem; font-size: .8125rem; }
.bar__track { background: var(--color-bg-subtle, whitesmoke); border: 1px solid var(--color-border, lightgray); border-radius: 4px; height: .875rem; overflow: hidden; }
.bar__fill { display: block; height: 100%; background: var(--color-primary, black); }
.bar__value { text-align: right; font-variant-numeric: tabular-nums; color: var(--color-text-muted, gray); }
table { width: 100%; border-collapse: collapse; font-size: .8125rem; }
th, td { border: 1px solid var(--color-border, lightgray); padding: .375rem .5rem; text-align: left; vertical-align: top; }
th { background: var(--color-bg-subtle, whitesmoke); font-weight: 600; }
td.num, th.num { text-align: right; font-variant-numeric: tabular-nums; }
.bag { margin: 1.25rem 0 2rem; }
.bag__title { font-size: .9375rem; margin: 0 0 .5rem; }
.bag__facts { margin: 0 0 .5rem; font-size: .8125rem; color: var(--color-text-muted, gray); }
.bag__facts span + span::before { content: " · "; }
.flag { font-weight: 600; }
.flag--late { color: var(--color-danger, black); }
.doc-foot { margin-top: 1.5rem; border-top: 1px solid var(--color-border, lightgray); padding-top: .5rem; font-size: .75rem; color: var(--color-text-muted, gray); }
"""

#: 屏幕专属样式：只在屏上看得到（打印时整块不生效）。
SCREEN_CSS = """
body { background: var(--color-bg-page, whitesmoke); }
.page { max-width: 210mm; margin: 0 auto; background: var(--color-bg-card, white); }
.doc-head { display: flex; flex-wrap: wrap; gap: 1rem; justify-content: space-between; align-items: flex-start; border-bottom: 2px solid var(--color-border-strong, darkgray); padding-bottom: 1rem; }
h2 { border-left: 4px solid var(--color-primary, black); }
.timeline thead th { position: sticky; top: 0; z-index: 1; }
tbody tr:hover { background: var(--color-bg-subtle, whitesmoke); }
.kpis li { background: var(--color-bg-card, white); box-shadow: 0 1px 2px var(--color-border, lightgray); }
"""

#: 打印专属样式：只在纸上生效（A4 分页、表头重复、黑白可辨）。
PRINT_CSS = """
@page { size: A4 portrait; margin: 14mm 12mm 16mm; }
body { background: white; }
.page { max-width: none; margin: 0; padding: 0; }
.doc-head { border-bottom: 1.5pt solid black; }
h2 { border-left: 3pt solid black; margin: 1.25rem 0 .5rem; }
h3 { margin: .875rem 0 .375rem; }
th { background: white; }
th, td { border-color: black; }
.bar__track { background: white; border-color: black; }
.bar__fill { background: black; -webkit-print-color-adjust: exact; print-color-adjust: exact; }
.bar { font-size: .75rem; }
.chart { gap: .25rem; margin: .375rem 0 .75rem; }
.flag--late { color: black; font-weight: 700; }
.kpis li { border-color: black; box-shadow: none; padding: .375rem .625rem; }
.kpi__num { font-size: 1.25rem; }
.scope-note { border-color: black; padding: .375rem .5rem; }
.bag { break-inside: avoid; page-break-inside: avoid; }
table { break-inside: auto; }
thead { display: table-header-group; }
tr { break-inside: avoid; page-break-inside: avoid; }
h2, h3 { break-after: avoid; page-break-after: avoid; }
.doc-foot { border-top-color: black; }
"""


# ---------------------------------------------------------------------------
# 小工具
# ---------------------------------------------------------------------------


def _esc(value: Any) -> str:
    return escape(str(value if value is not None else ""), quote=True)


def _pct(value: float) -> str:
    return f"{value * 100:.1f}%"


def _bar_rows(buckets: Sequence[StatBucket]) -> str:
    """两张图都用这一段：条的长度就是占比，条后面直接印次数与占比。"""
    if not buckets:
        return '<p class="scope-note">本次统计范围内没有漏环记录。</p>'
    peak = max((item.count for item in buckets), default=0) or 1
    rows: list[str] = []
    for item in buckets:
        width = (item.count / peak) * 100.0 if peak else 0.0
        rows.append(
            '<div class="bar">'
            f'<span class="bar__label">{_esc(item.label)}</span>'
            '<span class="bar__track">'
            f'<span class="bar__fill" style="width:{width:.1f}%"></span>'
            "</span>"
            f'<span class="bar__value">{item.count} 次 · {_pct(item.share)}</span>'
            "</div>"
        )
    return "".join(rows)


def _bucket_table(buckets: Sequence[StatBucket], headers: tuple[str, str, str]) -> str:
    head = "".join(f"<th>{_esc(name)}</th>" for name in headers)
    rows: list[str] = []
    for item in buckets:
        rows.append(
            "<tr>"
            f"<td>{_esc(item.label)}</td>"
            f'<td class="num">{item.count}</td>'
            f'<td class="num">{_pct(item.share)}</td>'
            f"<td>{_esc(item.detail)}</td>"
            "</tr>"
        )
    if not rows:
        rows.append('<tr><td colspan="4">本次统计范围内没有漏环记录。</td></tr>')
    return (
        "<table><thead><tr>"
        f"{head}<th>说明</th>"
        "</tr></thead><tbody>"
        + "".join(rows)
        + "</tbody></table>"
    )


# ---------------------------------------------------------------------------
# 片段
# ---------------------------------------------------------------------------


def _stats_section(stats: LeakStatistics) -> str:
    """漏环统计段。**只含科室与环节的聚合**：没有袋号，没有患者标识。"""
    kpis = [
        ("漏环次数", str(stats.missed_total), "范围内超时环节总数"),
        ("参与统计链次", str(stats.scoped_chains), "已闭环链 + 已超时链"),
        ("其中急救", str(stats.emergency), "急救袋次照样计入，单列"),
        ("在途挂起", str(stats.pending_chains), "还没超时，不计入本次统计"),
    ]
    kpi_html = "".join(
        "<li>"
        f'<span class="kpi__num">{_esc(num)}</span>'
        f'<span class="kpi__label">{_esc(label)}｜{_esc(note)}</span>'
        "</li>"
        for label, num, note in kpis
    )
    return (
        '<section class="section" id="leak-statistics">'
        "<h2>一、漏环统计</h2>"
        f'<p class="scope-note">{_esc(stats.scope_note)}</p>'
        f'<ul class="kpis">{kpi_html}</ul>'
        "<h3>1.1 环节漏环分布</h3>"
        f'<div class="chart">{_bar_rows(stats.by_stage)}</div>'
        "<h3>1.2 超时时长分布</h3>"
        f'<div class="chart">{_bar_rows(stats.overdue)}</div>'
        "<h3>1.3 按环节</h3>"
        + _bucket_table(stats.by_stage, ("环节", "漏环次数", "占比"))
        + "<h3>1.4 按责任科室</h3>"
        + _bucket_table(stats.by_dept, ("责任科室", "漏环次数", "占比"))
        + "</section>"
    )


def _timeline_table(rows: Sequence[StageRow], missed: Sequence[Any]) -> str:
    """每袋九环节的时间线。**恒定九行**：没走到的环节也占一行。

    「是否超时」这一列取的是**统计用的同一把尺子**（漏环判定内核），
    不是另算一套——底稿上「统计说这一环漏了、表格里却写没超时」是最难查的
    毛病：两份数对不上，审核人只能选择不信其中一份。
    """
    head = (
        "<thead><tr>"
        "<th>序</th><th>环节</th><th>责任方</th><th>开始</th><th>结束</th>"
        '<th class="num">时限(分钟)</th><th>是否超时</th><th>判定与依据</th>'
        "</tr></thead>"
    )
    late_by_seq = {item.seq: item for item in missed}
    body: list[str] = []
    for row in rows:
        late = late_by_seq.get(row.seq)
        if late is not None:
            timeout_text = f"是（超时 {late.overdue_minutes} 分钟）"
            timeout_cell = f'<span class="flag flag--late">{_esc(timeout_text)}</span>'
        else:
            timeout_cell = "否"
        basis = row.verdict or ""
        if row.basis_anchor:
            basis = f"{basis}（{row.basis_anchor}）" if basis else row.basis_anchor
        body.append(
            "<tr>"
            f'<td class="num">{row.seq}</td>'
            f"<td>{_esc(row.stage)}</td>"
            f"<td>{_esc(row.responsible_text())}</td>"
            f"<td>{_esc(row.start_text())}</td>"
            f"<td>{_esc(row.end_text())}</td>"
            f'<td class="num">{row.deadline_minutes}</td>'
            f"<td>{timeout_cell}</td>"
            f"<td>{_esc(basis)}</td>"
            "</tr>"
        )
    return f'<table class="timeline">{head}<tbody>{"".join(body)}</tbody></table>'


def _bag_section(chain: BagChain, rows: Sequence[StageRow], missed: Sequence[Any]) -> str:
    request = chain.request
    bag = chain.bag
    facts = [
        ("申请单号", request.request_no),
        ("申请科室", request.requesting_dept),
        ("患者脱敏标识", chain.patient_ref or ""),
        ("血型", f"{bag.abo or '—'} / {bag.rhd or '—'}"),
        ("优先级", request.priority),
        ("链状态", chain.state.value),
        ("环节配置版本", str(chain.fields.get("config_version") or "")),
    ]
    fact_html = "".join(
        f"<span>{_esc(name)}：{_esc(value) or '—'}</span>" for name, value in facts
    )
    return (
        '<article class="bag">'
        f'<h3 class="bag__title">袋号 {_esc(chain.bag_no)}</h3>'
        f'<p class="bag__facts">{fact_html}</p>'
        f"{_timeline_table(rows, missed)}"
        "</article>"
    )


# ---------------------------------------------------------------------------
# 渲染与导出
# ---------------------------------------------------------------------------


def render_printable_html(
    chains: Sequence[BagChain],
    config: StageConfig,
    statistics: LeakStatistics,
    *,
    now: datetime | None = None,
    source_label: str = "",
    excluded: int = 0,
    title: str = "临床用血审核记录",
) -> str:
    """把一批袋链渲染成一份可打印的 HTML 底稿。

    * ``statistics`` 由 :func:`blood_audit.audit.leak_stats.
      compute_leak_statistics` 算好（调用方负责先留痕再算）；它必须与本函数
      用的是**同一个** ``now`` 与**同一份**配置，否则表格里的「是否超时」与
      统计段会对不上；
    * 每袋一节，每节一张九环节时间线表；
    * 统计段在袋子明细**之前**——科主任先看形状，再看个案。
    """
    moment = now or datetime.now()
    tokens = _tokens_block()
    meta = [
        ("导出时间", moment.strftime("%Y-%m-%d %H:%M")),
        ("参与统计链次", f"{statistics.scoped_chains} 条"),
        ("在途挂起（不计）", f"{statistics.pending_chains} 条"),
        ("不参与统计", f"{excluded} 条"),
        ("环节配置版本", statistics.config_version or config.version),
        ("来源", source_label or "受理台"),
    ]
    meta_html = "".join(
        f"<div><dt>{_esc(name)}</dt><dd>{_esc(value)}</dd></div>" for name, value in meta
    )
    bags = "".join(
        _bag_section(
            chain,
            stage_timeline(chain, config, now=moment),
            audit_missed_stages(chain, config, now=moment),
        )
        for chain in chains
    )
    return (
        "<!DOCTYPE html>\n"
        '<html lang="zh-CN">\n<head>\n<meta charset="utf-8">\n'
        '<meta name="viewport" content="width=device-width, initial-scale=1">\n'
        f"<title>{_esc(title)}（可打印）</title>\n"
        f"<style>\n{tokens}\n{BASE_CSS}</style>\n"
        f'<style media="screen">\n{SCREEN_CSS}</style>\n'
        f'<style media="print">\n{PRINT_CSS}</style>\n'
        "</head>\n<body>\n"
        '<div class="page">\n'
        '<header class="doc-head">\n'
        "<div>"
        f"<h1>{_esc(title)}</h1>"
        '<p class="doc-head__sub">输血科 · 医务科月度审核底稿（可直接打印装订）</p>'
        "</div>\n"
        f'<dl class="meta">{meta_html}</dl>\n'
        "</header>\n"
        f"{_stats_section(statistics)}\n"
        '<section class="section" id="records">\n'
        "<h2>二、审核记录（每袋九环节）</h2>\n"
        f"{bags}\n"
        "</section>\n"
        '<footer class="doc-foot">\n'
        "<p>本底稿由临床用血审核闭环系统导出；每条判定带来源坐标，"
        "可点回原始记录核对。统计口径见第一节。</p>\n"
        "</footer>\n"
        "</div>\n</body>\n</html>\n"
    )


@dataclass(frozen=True)
class PrintSummary:
    """一次可打印导出的运行摘要。"""

    out_path: str
    bags: int = 0
    scoped_chains: int = 0
    pending_chains: int = 0
    excluded_chains: int = 0
    missed_total: int = 0
    emergency: int = 0
    audited_events: int = 0
    exported_at: str = ""
    config_version: str = ""
    source_label: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "out_path": self.out_path,
            "bags": self.bags,
            "scoped_chains": self.scoped_chains,
            "pending_chains": self.pending_chains,
            "excluded_chains": self.excluded_chains,
            "missed_total": self.missed_total,
            "emergency": self.emergency,
            "audited_events": self.audited_events,
            "exported_at": self.exported_at,
            "config_version": self.config_version,
            "source_label": self.source_label,
        }


def export_printable_report(
    chains: Sequence[BagChain],
    out_path: Path | str,
    *,
    now: datetime | None = None,
    config: StageConfig | None = None,
    source_label: str = "",
    include_drill: bool = False,
    title: str = "临床用血审核记录",
) -> PrintSummary:
    """导出可打印 HTML 版《临床用血审核记录》。

    顺序是刻意的：**先留痕、再算、后渲染**——

    1. :func:`record_leak_audit` 把本次统计口径写进链上事件链；
    2. :func:`compute_leak_statistics` 按同一口径算；
    3. 渲染时印出来的数，与事件链里留的数**逐项对得上**（可重算复核）。

    默认**排除演练袋次**：演练不是真实用血单，不该出现在审核底稿里。
    """
    moment = now or datetime.now()
    stage_config = config or load_stage_config()

    selected = [
        chain
        for chain in chains
        if include_drill
        or not is_drill_chain(chain)
    ]
    audited = record_leak_audit(
        selected, stage_config, now=moment, subject="审核底稿"
    )
    statistics = compute_leak_statistics(
        selected, stage_config, now=moment, include_drill=True
    )
    # 「不参与统计」按**全部输入**算：演练、已作废、还没进链的都在其中，
    # 底稿上写清楚这一栏，免得审核人以为少了几袋。
    _scoped, _pending, excluded = partition_chains(
        chains, stage_config, now=moment, include_drill=include_drill
    )

    html = render_printable_html(
        selected,
        stage_config,
        statistics,
        now=moment,
        source_label=source_label,
        excluded=len(excluded),
        title=title,
    )
    target = Path(out_path)
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(html, encoding="utf-8")

    return PrintSummary(
        out_path=str(target),
        bags=len(selected),
        scoped_chains=statistics.scoped_chains,
        pending_chains=statistics.pending_chains,
        excluded_chains=len(excluded),
        missed_total=statistics.missed_total,
        emergency=statistics.emergency,
        audited_events=audited,
        exported_at=moment.strftime("%Y-%m-%d %H:%M:%S"),
        config_version=stage_config.version,
        source_label=source_label,
    )


def is_drill_chain(chain: BagChain) -> bool:
    """这条链是不是演练记录（袋号前缀 / 来源类型两处都认）。"""
    return is_drill_record(
        {"bag_no": chain.bag_no, "source_kind": chain.source_kind}
    )
