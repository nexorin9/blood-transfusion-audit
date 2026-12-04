#!/usr/bin/env python3
"""受理台「待裁定」真实截图：血库与床旁两套记录对不上，屏上标黄。

为什么要有这个脚本：跨段口径仲裁的价值全在**看得见**——审核岗在总览上一眼
看出「这袋血卡在待裁定，等普外科裁」。这件事没法用设计稿证明，只能真跑出来看。

流程：
    1. 在临时目录建库，起 uvicorn（FastAPI 应用就是线上的那个）；
    2. 走**真实受理接口**提交一条用血申请（链是活的，接线层认它）；
    3. 给这条链装上**两侧各记一份**的跨段记录（血库台账说发血 09:10、床旁
       说 08:50——跨在发血时间两侧），走**真实仲裁接线层**跑一遍：这一环
       挂起、链上标「待裁定」、裁定请求带着责任科室落进台账；
    4. Chromium 打开 http://127.0.0.1:<port>/console/，等表格填上数据后截图，
       落到 docs/screenshots/。

用法：
    python3 scripts/capture_arbitration_state.py
退出码 0 表示截图成功落盘。
"""

from __future__ import annotations

import argparse
import json
import socket
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SHOTS = ROOT / "docs" / "screenshots"
SRC = ROOT / "src"

#: 待裁定场景的样例：袋号 / 申请单号 / 申请科室（全假数据，无患者姓名与住院号）
DEMO_BAG = ("BT-2026-8821", "REQ-2026-8821", "普外科")

#: 两侧各记一份的「输血开始时间」：血库台账 08:50（早于发血时间，不合理）、
#: 床旁记录 10:40（发血之后）。跨在发血时间两侧 → 必须等人裁定。
CROSS_RECORDS = [
    {
        "field_path": "procedure_started_at",
        "side": "blood_bank",
        "at": "2026-03-01 08:50:00",
        "value": "2026-03-01 08:50:00",
        "source_anchor": "视图 blood_issue · procedure_started_at",
    },
    {
        "field_path": "procedure_started_at",
        "side": "bedside",
        "at": "2026-03-01 10:40:00",
        "value": "2026-03-01 10:40:00",
        "source_anchor": "视图 transfusion_record · procedure_started_at",
    },
]


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def _post_json(url: str, payload: dict) -> dict:
    data = json.dumps(payload).encode("utf-8")
    request = urllib.request.Request(
        url, data=data, headers={"Content-Type": "application/json"}, method="POST"
    )
    with urllib.request.urlopen(request, timeout=10) as response:
        return json.loads(response.read().decode("utf-8"))


def _get_json(url: str) -> dict:
    with urllib.request.urlopen(url, timeout=10) as response:
        return json.loads(response.read().decode("utf-8"))


def _wait_healthy(base: str, timeout: float = 20.0) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with urllib.request.urlopen(base + "/healthz", timeout=2) as response:
                if response.status == 200:
                    return True
        except (urllib.error.URLError, OSError):
            time.sleep(0.2)
    return False


def capture(base: str, width: int, out_path: Path) -> Path:
    from playwright.sync_api import sync_playwright

    out_path.parent.mkdir(parents=True, exist_ok=True)
    with sync_playwright() as p:
        browser = p.chromium.launch()
        page = browser.new_page(
            viewport={"width": width, "height": 1000}, device_scale_factor=2
        )
        page.goto(base + "/console/", wait_until="load")
        page.wait_for_selector("#chain-rows tr", timeout=15000)
        page.wait_for_timeout(800)
        page.screenshot(path=str(out_path), full_page=False)
        browser.close()
    return out_path


def main() -> int:
    ap = argparse.ArgumentParser(description="受理台待裁定真实截图")
    ap.add_argument("--width", type=int, default=1440, help="视口宽度（默认 1440）")
    ap.add_argument(
        "--out",
        default="",
        help="输出文件（默认 docs/screenshots/console-arbitration-pending.png）",
    )
    args = ap.parse_args()

    sys.path.insert(0, str(SRC))
    from blood_audit.chain import ChainMachine, load_stage_config
    from blood_audit.config import load_settings
    from blood_audit.serve import build_app
    from blood_audit.stream import StreamStore

    workdir = Path(tempfile.mkdtemp(prefix="blood-arbitration-shot-"))
    store = StreamStore(f"sqlite:///{workdir / 'console.db'}")
    machine = ChainMachine(load_stage_config())
    settings = load_settings()
    Path(settings.inbox_dir).mkdir(parents=True, exist_ok=True)
    app = build_app(settings, store=store, machine=machine)

    import uvicorn

    port = _free_port()
    config = uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning")
    server = uvicorn.Server(config)
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()

    base = f"http://127.0.0.1:{port}"
    if not _wait_healthy(base):
        print("服务没起来，截图失败", file=sys.stderr)
        return 1

    try:
        bag_no, request_no, dept = DEMO_BAG
        receipt = _post_json(
            base + "/api/requests",
            {
                "bag_no": bag_no,
                "request_no": request_no,
                "requesting_dept": dept,
                "priority": "常规",
                "subject": "LC-3001",
                "subject_dept": dept,
            },
        )
        print(
            "受理回执："
            + f"袋号={receipt.get('bag_no')} 当前环节={receipt.get('stage')}"
        )

        # 装上两侧各记一份的跨段记录，走**真实仲裁接线层**跑一遍
        wiring = app.state.wiring
        chain = wiring.live_chain(bag_no)
        if chain is None:
            print("链不在活体登记里，待裁定截图失败", file=sys.stderr)
            return 1
        chain.fields["cross_records"] = [dict(item) for item in CROSS_RECORDS]
        chain.fields["issued_at"] = "2026-03-01 09:10:00"
        outcome = wiring.arbitrate_chain(chain)
        print(
            "仲裁结论："
            + f"状态={outcome.status} "
            + f"待裁定={len(outcome.requests)} 条 "
            + f"等={outcome.requests[0].responsible_dept if outcome.requests else '—'} 裁定"
        )

        pending = _get_json(base + "/api/adjudications")
        print(f"待裁定台账：{len(pending.get('pending') or [])} 条")

        time.sleep(0.4)
        out = (
            Path(args.out)
            if args.out
            else SHOTS / "console-arbitration-pending.png"
        )
        written = capture(base, args.width, out)
        print(f"已落盘：{written.relative_to(ROOT)}")
    finally:
        server.should_exit = True
        thread.join(timeout=10)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
