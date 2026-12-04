#!/usr/bin/env python3
"""受理台「兜底待认领」真实截图：找过谁、等了多久、升没升级。

为什么要有这个脚本：兜底路由的价值全在**看得见**——审核岗在总览上一眼看出
「这一环找过 3 个人、等了 12 分钟、已经升级到护士长」。这件事没法用设计稿
证明，只能真跑出来看。

流程：
    1. 在临时目录建库，起 uvicorn（FastAPI 应用就是线上的那个）；
    2. 把普外科临床医师当班人、备份人、夜班同梯队与输血科值班岗**全部置为
       不可达**（模拟「这一排人一个都联系不上」）；
    3. 走**真实受理接口**提交一条用血申请——兜底在受理路径里自动跑完；
    4. Chromium 打开 http://127.0.0.1:<port>/console/，等表格填上数据后截图，
       落到 docs/screenshots/。

用法：
    python3 scripts/capture_fallback_state.py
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
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SHOTS = ROOT / "docs" / "screenshots"
SRC = ROOT / "src"

#: 兜底场景的样例：袋号 / 申请单号 / 申请科室（全假数据，无患者姓名与住院号）
DEMO_BAG = ("BT-2026-8811", "REQ-2026-8811", "普外科")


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


def block_every_channel(registry) -> list[str]:
    """把这一环可能兜底到的人全部置为不可达。

    * **当班人**（通道挂了）→ 第一跳之前就没人；
    * **本科室备份人**——备份人在班待命，册外会被判成联系得上，这里补登记
      一条通道并同样置为不可达（真实场景：备份人手机也打不通）；
    * **同梯队夜班**——此刻不在岗；
    * **输血科值班岗**——全院兜底的最后一道，也联系不上。
    """
    from blood_audit.routing.registry import ChannelRole, ResponsibleChannel

    blocked: list[str] = []
    if registry.find("CH-LC-01-BK") is None:
        registry.register(
            ResponsibleChannel(
                channel_id="CH-LC-01-BK",
                role=ChannelRole.CLINICIAN,
                staff_id="LC-3002",
                dept="普外科",
                shift="白班",
            )
        )
    now = datetime.now()
    for channel_id in ("CH-LC-01", "CH-LC-01-BK", "CH-PB-01"):
        if registry.find(channel_id) is None:
            continue
        registry.mark_unreachable(channel_id, now, reason="通道不可达（兜底截图构造）")
        blocked.append(channel_id)
    if registry.find("CH-LC-02") is not None:
        registry.set_online("CH-LC-02", False, now, reason="本班未上班")
        blocked.append("CH-LC-02")
    return blocked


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
    ap = argparse.ArgumentParser(description="受理台兜底待认领真实截图")
    ap.add_argument("--width", type=int, default=1440, help="视口宽度（默认 1440）")
    ap.add_argument(
        "--out", default="", help="输出文件（默认 docs/screenshots/console-fallback-pending.png）"
    )
    args = ap.parse_args()

    sys.path.insert(0, str(SRC))
    from blood_audit.chain import ChainMachine, load_stage_config
    from blood_audit.config import load_settings
    from blood_audit.serve import build_app
    from blood_audit.stream import StreamStore

    workdir = Path(tempfile.mkdtemp(prefix="blood-fallback-shot-"))
    store = StreamStore(f"sqlite:///{workdir / 'console.db'}")
    machine = ChainMachine(load_stage_config())
    settings = load_settings()
    # 床旁投递目录在真实部署里是存在的；没有它，取数通道台账会说「一条通道都
    # 不可用」，受理台就只剩错态面板，截不到总览表。
    Path(settings.inbox_dir).mkdir(parents=True, exist_ok=True)
    app = build_app(settings, store=store, machine=machine)

    blocked = block_every_channel(app.state.wiring.registry)
    print("已置为不可达的通道：" + "、".join(blocked))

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
        dispatch = receipt.get("dispatch") or {}
        fallback = dispatch.get("fallback") or {}
        print(
            "受理回执："
            + f"袋号={receipt.get('bag_no')} "
            + f"当前环节={receipt.get('stage')} "
            + f"兜底跳数={fallback.get('attempted_hops')} "
            + f"已升级={fallback.get('escalation_required')} "
            + f"等待秒数={fallback.get('waiting_seconds')}"
        )
        time.sleep(0.4)
        out = (
            Path(args.out)
            if args.out
            else SHOTS / "console-fallback-pending.png"
        )
        written = capture(base, args.width, out)
        print(f"已落盘：{written.relative_to(ROOT)}")
    finally:
        server.should_exit = True
        thread.join(timeout=10)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
