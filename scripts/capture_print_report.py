#!/usr/bin/env python3
"""可打印 HTML 底稿真实截图：真数据导出 + Chromium 真渲染 + 打印样式预览。

为什么要有这个脚本：可打印底稿是本轮**最外层的产物**——医务科拿去打印装订。
截图必须是**真跑出来的那一份**：真链、真统计、真浏览器渲染，不能拿设计稿
或者手写 HTML 冒充。

流程：
    1. 造一批有真实节奏的袋链（按时走完的、三处迟完成的、刚进链的）；
    2. 用产品代码导出可打印 HTML（走的是线上那条导出路径）；
    3. Chromium 打开导出的文件，截**屏幕样式**一张；
    4. 切到**打印媒体**再截一张（看 A4 版式、黑白可辨、表头重复）；
    5. 另出一份 A4 PDF 落到 out/（不入库），证明分页真的按 A4 走。

用法：
    python3 scripts/capture_print_report.py
退出码 0 表示截图成功落盘。
"""

from __future__ import annotations

import argparse
import sys
from datetime import datetime, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SHOTS = ROOT / "docs" / "screenshots"
OUT = ROOT / "out"
SRC = ROOT / "src"

#: 导出基准时刻
NOW = datetime(2026, 3, 5, 9, 0)
#: 按时走完的一条
ONTIME = [0, 20, 40, 60, 80, 100, 120, 140, 160]
#: 三处迟完成：知情同意晚 40 分钟、配血晚 20 分钟、输中观察晚 60 分钟
LATE = [0, 20, 120, 140, 190, 210, 230, 530, 550]


def _build_chain(bag_no: str, dept: str, offsets: list[int], *, base: datetime, stop: int | None = None):
    """按节奏推进一条链（业务时间与推进时刻保持一致）。"""
    from blood_audit.chain.machine import ChainMachine
    from blood_audit.ingest.normalize import normalize_chain

    moments = [base + timedelta(minutes=offset) for offset in offsets]
    fields: dict[str, object] = {
        "bag_no": bag_no,
        "request_no": f"BL-{bag_no}",
        "requesting_dept": dept,
        "priority": "常规",
        "patient_ref": f"ref-{bag_no[-4:]}",
    }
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
        fields["procedure_ended_at"] = (moments[5] + timedelta(minutes=40)).isoformat(sep=" ")
    if len(moments) >= 8:
        fields["post_management_at"] = moments[7].isoformat(sep=" ")
        fields["post_management_by"] = "N-0233"

    chain = normalize_chain(fields, source_row=42, source_kind="bedside_delivery")
    machine = ChainMachine()
    limit = stop if stop is not None else len(offsets)
    for index in range(limit):
        outcome = machine.advance(chain, index + 1, at=moments[index], subject="床旁投递")
        if not outcome.ok:
            break
    return chain


def build_chains():
    """三袋：按时走完的、迟完成的、刚进链在途挂起的。"""
    base = datetime(2026, 3, 1, 8, 0)
    return [
        _build_chain("BT-2026-0701", "普外科", ONTIME, base=base),
        _build_chain("BT-2026-0702", "骨科", LATE, base=base),
        _build_chain(
            "BT-2026-0703",
            "ICU",
            [0, 15, 30],
            base=NOW - timedelta(minutes=45),
            stop=3,
        ),
    ]


def capture(html_path: Path, width: int, screen_png: Path, print_png: Path, pdf_path: Path) -> None:
    from playwright.sync_api import sync_playwright

    screen_png.parent.mkdir(parents=True, exist_ok=True)
    pdf_path.parent.mkdir(parents=True, exist_ok=True)
    url = html_path.resolve().as_uri()
    with sync_playwright() as p:
        browser = p.chromium.launch()
        page = browser.new_page(
            viewport={"width": width, "height": 1400}, device_scale_factor=2
        )
        page.goto(url, wait_until="load")
        page.wait_for_timeout(400)
        page.screenshot(path=str(screen_png), full_page=True)
        # 切到打印媒体：看 A4 版式、黑白可辨、表头重复
        page.emulate_media(media="print")
        page.wait_for_timeout(300)
        page.screenshot(path=str(print_png), full_page=True)
        page.pdf(path=str(pdf_path), format="A4", print_background=True)
        browser.close()


def main() -> int:
    ap = argparse.ArgumentParser(description="可打印底稿真实截图")
    ap.add_argument("--width", type=int, default=1440, help="视口宽度（默认 1440）")
    args = ap.parse_args()

    sys.path.insert(0, str(SRC))
    from blood_audit.audit.print_report import export_printable_report

    chains = build_chains()
    html_path = OUT / "临床用血审核记录.html"
    summary = export_printable_report(
        chains, html_path, now=NOW, source_label="床旁投递表"
    )
    print(
        f"底稿已导出：{summary.out_path}｜袋次 {summary.bags}｜"
        f"漏环 {summary.missed_total} 次（急救 {summary.emergency}）｜"
        f"参与统计 {summary.scoped_chains} 条｜挂起 {summary.pending_chains} 条"
    )

    capture(
        html_path,
        args.width,
        SHOTS / "print-report-screen-1440.png",
        SHOTS / "print-report-print-preview.png",
        OUT / "临床用血审核记录.pdf",
    )
    print(f"截图落盘：{SHOTS / 'print-report-screen-1440.png'}")
    print(f"截图落盘：{SHOTS / 'print-report-print-preview.png'}")
    print(f"A4 PDF 落盘：{OUT / '临床用血审核记录.pdf'}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
