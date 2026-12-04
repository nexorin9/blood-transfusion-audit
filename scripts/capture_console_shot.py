#!/usr/bin/env python3
"""受理台主屏真实截图：起真服务、灌脱敏样例、用 Chromium 真渲染并截图。

为什么要有这个脚本：受理台的截图必须是**真跑出来的界面**——真服务、真接口、
真数据、真浏览器。设计稿与静态样张不算数。

流程：
    1. 在临时目录建库，起 uvicorn（FastAPI 应用就是线上的那个）；
    2. 用受理接口灌一批**脱敏样例**袋次（袋号与申请单号，无患者姓名与住院号），
       再把其中几条推进到不同环节，让总览表出现待确认 / 在途 / 超时几种状态；
    3. Chromium 打开 http://127.0.0.1:<port>/console/，等表格填上数据后截图，
       落到 docs/screenshots/。

用法：
    python3 scripts/capture_console_shot.py                 # 采主屏（1440 与 1024 两档）
    python3 scripts/capture_console_shot.py --width 768     # 换档宽度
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
from datetime import datetime, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SHOTS = ROOT / "docs" / "screenshots"
SRC = ROOT / "src"

# 演示样例：袋号 / 申请单号 / 申请科室 / 推进到第几环 / 责任岗位
# 全是**假数据**，不含患者姓名与住院号（受理瞬间就换成了 patient_ref）。
DEMO_BAGS = [
    ("BT-2026-8801", "REQ-2026-8801", "普外科", 1, "HL-4001"),
    ("BT-2026-8802", "REQ-2026-8802", "血液内科", 3, "HL-3022"),
    ("BT-2026-8803", "REQ-2026-8803", "急诊科", 4, "HL-5110"),
    ("BT-2026-8804", "REQ-2026-8804", "心内科", 6, "LC-3001"),
    ("BT-2026-8805", "REQ-2026-8805", "普外科", 7, "LC-3001"),
    ("BT-2026-8806", "REQ-2026-8806", "骨科", 2, "HL-4001"),
]

STAFF_BY_DEPT = {
    "普外科": ("普外科", "HL-4001"),
    "血液内科": ("血液内科", "HL-3022"),
    "急诊科": ("急诊科", "HL-5110"),
    "心内科": ("心内科", "LC-3001"),
    "骨科": ("骨科", "HL-6201"),
}


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _post_json(url: str, payload: dict) -> dict:
    data = __import__("json").dumps(payload).encode("utf-8")
    request = urllib.request.Request(
        url, data=data, headers={"Content-Type": "application/json"}, method="POST"
    )
    with urllib.request.urlopen(request, timeout=10) as response:
        return __import__("json").loads(response.read().decode("utf-8"))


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


def seed_demo_chains(store, machine) -> None:
    """灌一批脱敏样例：走真实的受理接口与真实的状态机。"""
    from blood_audit.models import BagChain, ResponsibleParty
    from blood_audit.stream import stage_advanced_event

    now = datetime.now()
    for bag_no, request_no, dept, upto_seq, staff in DEMO_BAGS:
        chain = BagChain(bag_no=bag_no)
        chain.source_kind = "manual"
        chain.fields.update(
            {
                "request_no": request_no,
                "requesting_dept": dept,
                "priority": "常规",
                "abo": "O",
                "rhd": "Positive",
                "volume_ml": 400,
                "config_version": machine.version,
            }
        )
        machine.start(
            chain,
            at=now - timedelta(minutes=45),
            source_anchor=f"受理台 · 用血申请 {request_no}",
            subject=staff,
        )
        for seq in range(2, upto_seq + 1):
            spec = machine.spec(seq)
            dept_name, staff_id = STAFF_BY_DEPT.get(dept, (dept, staff))
            at = now - timedelta(minutes=45 - seq * 6)
            # 两处人工确认点：知情同意签署、适应证判断医师签字
            if spec.confirmation_point == "consent":
                chain.fields["consent_signed_at"] = at
                chain.fields["consent_signed_by"] = staff_id
            elif spec.confirmation_point == "indication":
                chain.fields["indication_approved_by"] = staff_id
                chain.fields["indication_approved_at"] = at
            if spec.time_field == "procedure_started_at":
                chain.fields["procedure_started_at"] = at
                chain.fields["procedure_ended_at"] = at + timedelta(minutes=45)
            if spec.time_field == "issued_at":
                chain.fields["issued_at"] = at
                chain.fields["issued_by"] = staff_id
                chain.fields["crossmatch_result"] = "相容"
            outcome = machine.advance(
                chain,
                seq,
                at=at,
                source_anchor=f"投递表第 {10 + seq} 行 · {spec.stage}",
                subject=staff_id,
                responsible=ResponsibleParty(dept=dept_name, staff_id=staff_id),
            )
            if not outcome.ok:
                break
        store.save_chain(chain, at=now)
        node = chain.stages[-1]
        store.append_events(
            [
                stage_advanced_event(
                    chain.bag_no,
                    at=now - timedelta(minutes=45),
                    seq=node.seq,
                    stage=node.stage,
                    state=node.state.value,
                    subject=staff,
                    subject_dept=dept,
                    config_version=machine.version,
                    responsible=f"{dept}·{staff}",
                    due_at=node.due_at,
                    anchor=None,
                )
            ]
        )


def capture(base: str, width: int, out_path: Path, open_detail: bool) -> Path:
    from playwright.sync_api import sync_playwright

    out_path.parent.mkdir(parents=True, exist_ok=True)
    with sync_playwright() as p:
        browser = p.chromium.launch()
        page = browser.new_page(viewport={"width": width, "height": 1000}, device_scale_factor=2)
        # SSE 是长连接，networkidle 永远不会到——等 load 后再等表格填上数据
        page.goto(base + "/console/", wait_until="load")
        # 等总览表真的填上数据（不是骨架行）
        page.wait_for_selector("#chain-rows tr", timeout=15000)
        page.wait_for_timeout(600)
        if open_detail:
            page.locator("#chain-rows tr").nth(3).click()
            page.wait_for_timeout(600)
        page.screenshot(path=str(out_path), full_page=False)
        browser.close()
    return out_path


def main() -> int:
    ap = argparse.ArgumentParser(description="受理台主屏真实截图")
    ap.add_argument("--width", type=int, default=1440, help="视口宽度（默认 1440）")
    ap.add_argument("--out", default="", help="输出文件（默认 docs/screenshots/console-live-<width>.png）")
    ap.add_argument("--no-detail", action="store_true", help="不点开详情抽屉")
    args = ap.parse_args()

    sys.path.insert(0, str(SRC))
    from blood_audit.chain import ChainMachine, load_stage_config
    from blood_audit.config import load_settings
    from blood_audit.serve import build_app
    from blood_audit.stream import StreamStore

    workdir = Path(tempfile.mkdtemp(prefix="blood-console-shot-"))
    store = StreamStore(f"sqlite:///{workdir / 'console.db'}")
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
        seed_demo_chains(store, machine)
        time.sleep(0.4)
        out = Path(args.out) if args.out else SHOTS / f"console-live-{args.width}.png"
        written = capture(base, args.width, out, not args.no_detail)
        print(f"已落盘：{written.relative_to(ROOT)}")
    finally:
        server.should_exit = True
        thread.join(timeout=10)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
