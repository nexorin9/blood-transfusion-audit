#!/usr/bin/env python3
"""失联哨兵的受理台真实截图：真服务 + 真探针回报 + Chromium 真渲染。

为什么要有这个脚本：哨兵这一层全部的价值在**屏上**——「通道不可达」当场标红，
详情抽屉给出最后成功时间与失败次数，恢复后红标撤掉、袋次重新入队。这些都得
在真浏览器里看见才算数，设计稿与静态样张不算数。

流程：
    1. 在临时目录建库，起 uvicorn（FastAPI 应用就是线上的那个）；
    2. 用受理接口灌一条**脱敏样例**袋次（袋号 / 申请单号，无患者姓名与住院号）；
    3. 用**真实的探针回报接口**连报三次失败 → 触发哨兵 → 这一行当场标红；
    4. Chromium 打开 http://127.0.0.1:<port>/console/，截两张：
       总览（红行）与详情抽屉（最后成功时间 / 失败次数）；
    5. 回报一次成功 → 哨兵解除，截第三张（红标撤掉）。

用法：
    python3 scripts/capture_sentinel_shot.py
退出码 0 表示截图成功落盘。
"""

from __future__ import annotations

import argparse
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

BAG_NO = "BT-2026-8901"
REQUEST_NO = "REQ-2026-8901"
DEPT = "普外科"


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def _post_json(url: str, payload: dict) -> dict:
    import json

    data = json.dumps(payload).encode("utf-8")
    request = urllib.request.Request(
        url, data=data, headers={"Content-Type": "application/json"}, method="POST"
    )
    with urllib.request.urlopen(request, timeout=10) as response:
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


def capture(base: str, width: int, out_path: Path, open_detail: bool) -> Path:
    from playwright.sync_api import sync_playwright

    out_path.parent.mkdir(parents=True, exist_ok=True)
    with sync_playwright() as p:
        browser = p.chromium.launch()
        page = browser.new_page(
            viewport={"width": width, "height": 1000}, device_scale_factor=2
        )
        page.goto(base + "/console/", wait_until="load")
        page.wait_for_selector("#chain-rows tr", timeout=15000)
        page.wait_for_timeout(600)
        if open_detail:
            page.locator("#chain-rows tr").first.click()
            page.wait_for_timeout(800)
        page.screenshot(path=str(out_path), full_page=False)
        browser.close()
    return out_path


def main() -> int:
    ap = argparse.ArgumentParser(description="失联哨兵受理台真实截图")
    ap.add_argument("--width", type=int, default=1440, help="视口宽度（默认 1440）")
    args = ap.parse_args()

    sys.path.insert(0, str(SRC))
    from blood_audit.chain import ChainMachine, load_stage_config
    from blood_audit.config import load_settings
    from blood_audit.serve import build_app
    from blood_audit.stream import StreamStore

    workdir = Path(tempfile.mkdtemp(prefix="blood-sentinel-shot-"))
    store = StreamStore(f"sqlite:///{workdir / 'sentinel.db'}")
    machine = ChainMachine(load_stage_config())
    app = build_app(load_settings(), store=store, machine=machine)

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
        # 受理一条脱敏样例袋次（真接口）
        _post_json(
            base + "/api/requests",
            {
                "bag_no": BAG_NO,
                "request_no": REQUEST_NO,
                "requesting_dept": DEPT,
                "subject": "HL-4001",
            },
        )
        time.sleep(0.3)
        # 真实探针回报：连报三次失败 → 触发哨兵
        for _ in range(3):
            _post_json(
                base + "/api/sentinels/probe",
                {
                    "channel_id": "CH-LC-01",
                    "ok": False,
                    "reason": "临床工作站断网",
                },
            )
        time.sleep(0.4)
        shot_red = capture(
            base, args.width, SHOTS / "console-sentinel-red.png", open_detail=False
        )
        shot_detail = capture(
            base, args.width, SHOTS / "console-sentinel-detail.png", open_detail=True
        )
        # 回报一次成功 → 哨兵解除，红标撤掉
        _post_json(
            base + "/api/sentinels/probe",
            {"channel_id": "CH-LC-01", "ok": True, "reason": "工作站恢复"},
        )
        time.sleep(0.4)
        shot_recovered = capture(
            base, args.width, SHOTS / "console-sentinel-recovered.png", open_detail=False
        )
        for path in (shot_red, shot_detail, shot_recovered):
            print(f"已落盘：{path.relative_to(ROOT)}")
    finally:
        server.should_exit = True
        thread.join(timeout=10)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
