#!/usr/bin/env python3
"""受理台三态真实截图：起真服务、用 Chromium 真渲染，截下加载 / 空 / 错 / 断线。

为什么要有这个脚本：受理台的三态是**出事的时候**才出现的界面，光看代码看不出
它长什么样、说不说得清人话。截图必须是**真跑出来的**——真服务、真接口、真
浏览器、真故障现场（断线是拦掉真 SSE 连接，缺列是真往投递目录里放一张缺列的
表），不是设计稿，也不是把面板切出来摆拍。

四个场景各起一次服务，因为**故障现场是环境决定的**（缺列要靠目录里真躺着一张
坏表，通道坏了要靠探活真探不通）：

    loading    拦住 /api/chains 让它慢几秒 → 骨架行 + 「正在取在途袋次」
    empty      服务起来但库里一袋也没有 → 空态 + 下一步动作
    error      投递目录里躺一张缺列的表 → 错态 + 「补齐缺列」
    reconnect  拦掉真 SSE 连接 → 「实时通道已断开，正在重连，第 N 次」

外加两档窄宽度（1024 / 768）的数据态，用来验表格与抽屉不塌。

用法：
    python3 scripts/capture_ui_states.py
退出码 0 表示全部截图成功落盘。
"""

from __future__ import annotations

import argparse
import os
import socket
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent.parent
SHOTS = ROOT / "docs" / "screenshots"
SRC = ROOT / "src"

sys.path.insert(0, str(SRC))

# 演示样例：袋号 / 申请单号 / 申请科室 / 推进到第几环 / 责任工号。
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

# 缺列的投递表：表头认得出来，但少了必需列「袋号」。
# 现场就是这样——床旁自己改了表头，缺了一列，导出来才发现。
BROKEN_DELIVERY = (
    "申请单号,申请科室,输血开始时间\nREQ-2026-9001,普外科,2026-01-03 14:00\n"
)


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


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


def seed_demo_chains(store: Any, machine: Any) -> None:
    """灌一批脱敏样例：走真实的状态机与真实的落库。"""
    from datetime import datetime, timedelta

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


class _SlowChains:
    """把 /api/chains 拖慢几秒的 ASGI 包装。

    加载态是「接口还没回」的那几秒。拦路由在 Playwright 同步 API 里会阻塞
    主线程，反而等不到加载态；让**服务端真的慢**才是现场的样子——输血科那
    台机器查一次在途袋次就是要好几秒。
    """

    def __init__(self, app: Any, seconds: float) -> None:
        self.app = app
        self.seconds = seconds

    async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
        if scope.get("type") == "http" and scope.get("path") == "/api/chains":
            import asyncio

            await asyncio.sleep(self.seconds)
        await self.app(scope, receive, send)


class Service:
    """起一次真服务（真 uvicorn + 真 FastAPI 应用），用完就停。"""

    def __init__(
        self,
        env: dict[str, str],
        seed: bool,
        slow_chains: float = 0.0,
        extra_env: dict[str, str] | None = None,
    ) -> None:
        self.env = dict(env)
        if extra_env:
            self.env.update(extra_env)
        self.seed = seed
        self.slow_chains = slow_chains
        self.server = None
        self.thread = None
        self.base = ""
        self.store = None

    def __enter__(self) -> "Service":
        saved = {key: os.environ.get(key) for key in self.env}
        os.environ.update(self.env)
        try:
            from blood_audit.chain import ChainMachine, load_stage_config
            from blood_audit.config import load_settings
            from blood_audit.serve import build_app
            from blood_audit.stream import StreamStore

            import uvicorn

            workdir = Path(tempfile.mkdtemp(prefix="blood-ui-states-"))
            store = StreamStore(f"sqlite:///{workdir / 'states.db'}")
            self.store = store
            machine = ChainMachine(load_stage_config())
            app = build_app(load_settings(), store=store, machine=machine)
            if self.seed:
                seed_demo_chains(store, machine)
            if self.slow_chains:
                # 院内接口慢是常事：让 /api/chains 真的慢几秒，加载态才拍得下来
                app = _SlowChains(app, self.slow_chains)

            port = _free_port()
            config = uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning")
            self.server = uvicorn.Server(config)
            self.thread = threading.Thread(target=self.server.run, daemon=True)
            self.thread.start()
            self.base = f"http://127.0.0.1:{port}"
            if not _wait_healthy(self.base):
                raise RuntimeError("服务没起来")
        finally:
            for key, value in saved.items():
                if value is None:
                    os.environ.pop(key, None)
                else:
                    os.environ[key] = value
        return self

    def __exit__(self, *exc: Any) -> None:
        if self.server is not None:
            self.server.should_exit = True
        if self.thread is not None:
            self.thread.join(timeout=10)


def _base_env(inbox: Path) -> dict[str, str]:
    """环境：正式接口与只读视图**故意不配**（那是「还没接」，不是「坏了」），
    床旁投递目录指到临时目录——真表放进去，假表不放。"""
    return {
        "FHIR_BASE_URL": "",
        "FHIR_CLIENT_TOKEN": "",
        "BLOOD_DB_DSN": "",
        "BLOOD_DB_USER": "",
        "BLOOD_DB_PASSWORD": "",
        "EMR_BASE_URL": "https://emr.example.internal",
        "EMR_API_TOKEN": "shot-token",
        "WECOM_WEBHOOK": "",
        "BLOOD_REF_SALT": "shot-salt",
        "BLOOD_INBOX_DIR": str(inbox),
        "BLOOD_STAGE_CONFIG": str(SRC / "blood_audit" / "chain" / "stages.yaml"),
    }


def _shot(page: Any, name: str, full_page: bool = True) -> Path:
    out = SHOTS / name
    out.parent.mkdir(parents=True, exist_ok=True)
    page.screenshot(path=str(out), full_page=full_page)
    print(f"已落盘：{out.relative_to(ROOT)}")
    return out


def capture_loading(base: str) -> None:
    """加载态：服务端真的慢几秒，骨架行就该在那儿等着。"""
    from playwright.sync_api import sync_playwright

    with sync_playwright() as p:
        browser = p.chromium.launch()
        page = browser.new_page(viewport={"width": 1440, "height": 1000}, device_scale_factor=2)
        page.goto(base + "/console/", wait_until="load")
        # 等加载面板真的露出来（不是藏在 DOM 里的那一份）
        page.wait_for_selector("[data-panel='loading']:not([hidden])", timeout=15000)
        assert page.locator("[data-panel='loading'] .skeleton-row").count() >= 3, "没截到骨架行"
        assert "正在取在途袋次" in page.locator("[data-panel='loading']").inner_text()
        _shot(page, "console-state-loading.png")
        browser.close()


def capture_empty(base: str) -> None:
    """空态：库里一袋也没有，屏上要给出下一步动作，不能是白屏。"""
    from playwright.sync_api import sync_playwright

    with sync_playwright() as p:
        browser = p.chromium.launch()
        page = browser.new_page(viewport={"width": 1440, "height": 1000}, device_scale_factor=2)
        page.goto(base + "/console/", wait_until="load")
        page.wait_for_selector("[data-panel='empty']:not([hidden])", timeout=15000)
        text = page.locator("[data-panel='empty']").inner_text()
        assert "查看最近已闭环" in text and "打开演练模式" in text
        _shot(page, "console-state-empty.png")
        browser.close()


def capture_error(base: str) -> None:
    """错态：投递目录里真躺着一张缺列的表，界面要说缺哪一列、该怎么办。"""
    from playwright.sync_api import sync_playwright

    with sync_playwright() as p:
        browser = p.chromium.launch()
        page = browser.new_page(viewport={"width": 1440, "height": 1000}, device_scale_factor=2)
        page.goto(base + "/console/", wait_until="load")
        page.wait_for_selector("[data-panel='error']:not([hidden])", timeout=15000)
        panel = page.locator("[data-panel='error']").inner_text()
        assert "补齐缺列" in panel, f"错态没给出处置办法：{panel}"
        assert "已连续失败" in panel, "错态没显示服务端记的失败次数"
        _shot(page, "console-state-error.png")
        browser.close()


def capture_reconnect(base: str) -> None:
    """断线：拦掉真 SSE 连接，屏上要说「第几次重连」并给手动重连按钮。"""
    from playwright.sync_api import sync_playwright

    with sync_playwright() as p:
        browser = p.chromium.launch()
        page = browser.new_page(viewport={"width": 1440, "height": 1000}, device_scale_factor=2)
        page.route("**/events/stream*", lambda route: route.abort())
        page.goto(base + "/console/", wait_until="load")
        page.wait_for_selector("#status-reconnect:not([hidden])", timeout=15000)
        page.wait_for_timeout(600)
        banner = page.locator("#status-reconnect").inner_text()
        assert "正在重连" in banner and "立即重连" in banner, f"断线提示不完整：{banner}"
        _shot(page, "console-state-reconnect.png")
        browser.close()


def capture_feedback(service: "Service") -> None:
    """即时反馈：服务端真发一条「回写未成功」，屏上要同时出现行内提示与顶部提示条。"""
    from datetime import datetime

    from playwright.sync_api import sync_playwright

    from blood_audit.stream import writeback_event

    with sync_playwright() as p:
        browser = p.chromium.launch()
        page = browser.new_page(viewport={"width": 1440, "height": 1000}, device_scale_factor=2)
        page.goto(service.base + "/console/", wait_until="load")
        page.wait_for_selector("#chain-rows tr", timeout=15000)
        row = page.locator('#chain-rows tr[data-bag="BT-2026-8804"]')
        row.click()
        page.wait_for_timeout(400)
        # 服务端真落一条回写失败事件，SSE 把它推给浏览器
        service.store.append_events(
            [
                writeback_event(
                    "BT-2026-8804",
                    at=datetime.now(),
                    writeback_type="输后管理",
                    ok=False,
                    error="EMR 返回 422：字段缺失",
                    subject="LC-3001",
                    subject_dept="心内科",
                )
            ]
        )
        page.wait_for_selector("#toast-host .toast", timeout=10000)
        page.wait_for_timeout(300)
        text = page.locator("#toast-host").inner_text()
        assert "回写未成功" in text, f"顶部提示条没说人话：{text}"
        assert page.locator(".row-hint:not([hidden])").count() >= 1, "行内提示没出现"
        _shot(page, "console-feedback-toast.png")
        browser.close()


def capture_claim_conflict(service: "Service") -> None:
    """认领冲突的即时反馈：链上真挂一条认领冲突事件，点开该袋次就要出提示。"""
    from datetime import datetime

    from playwright.sync_api import sync_playwright

    from blood_audit.models import EventRecord

    chain = service.store.get_chain("BT-2026-8802")
    assert chain is not None, "样例袋次没落库"
    payload = dict(chain.payload)
    events = list(payload.get("events", []))
    events.append(
        {
            "seq": len(events) + 1,
            "kind": "route.claim_conflict",
            "bag_no": "BT-2026-8802",
            "at": datetime.now().isoformat(sep=" "),
            "subject": "HL-3022",
            "source_hash": "shot-hash",
            "field_path": "route.claim",
            "detail": {"seq": 3, "stage": "配血"},
        }
    )
    payload["events"] = events
    # 袋链状态行里存的是链的投影 JSON：把这条链上事件挂上去
    import json

    from blood_audit.stream.store import ChainStateRow

    with service.store.session() as session, session.begin():
        row = session.get(ChainStateRow, "BT-2026-8802")
        assert row is not None, "袋链状态行不在"
        row.payload = json.dumps(payload, ensure_ascii=False, default=str)

    with sync_playwright() as p:
        browser = p.chromium.launch()
        page = browser.new_page(viewport={"width": 1440, "height": 1000}, device_scale_factor=2)
        page.goto(service.base + "/console/", wait_until="load")
        page.wait_for_selector("#chain-rows tr", timeout=15000)
        page.locator('#chain-rows tr[data-bag="BT-2026-8802"]').click()
        page.wait_for_selector("#toast-host .toast", timeout=10000)
        page.wait_for_timeout(300)
        text = page.locator("#toast-host").inner_text()
        assert "认领冲突" in text, f"认领冲突没提示：{text}"
        assert page.locator(".row-hint:not([hidden])").count() >= 1, "行内提示没出现"
        _shot(page, "console-feedback-claim-conflict.png")
        browser.close()


def capture_lease_expiry(service: "Service") -> None:
    """认领租约到期回收：责任人失联，这一环当场回到待认领。

    这一张是**真链路**：真受理一条申请（真签租约）→ 不发心跳 → 常驻巡检把
    到期的租约收回来 → SSE 把「责任人失联」推上屏。租约口径调成 2 秒，
    免得截图要等半小时。
    """
    import json
    import urllib.request

    from playwright.sync_api import sync_playwright

    payload = {
        "bag_no": "BT-2026-0912",
        "request_no": "REQ-2026-0912",
        "requesting_dept": "普外科",
        "priority": "常规",
        "abo": "O",
        "rhd": "Positive",
        "volume_ml": 400,
        "subject": "LC-3001",
        "subject_dept": "普外科",
    }
    request = urllib.request.Request(
        service.base + "/api/requests",
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(request, timeout=10) as response:
        assert response.status == 201, f"受理没成：{response.status}"

    with sync_playwright() as p:
        browser = p.chromium.launch()
        page = browser.new_page(viewport={"width": 1440, "height": 1000}, device_scale_factor=2)
        page.goto(service.base + "/console/", wait_until="load")
        # 等「责任人失联」这条告警真的被 SSE 推上来
        page.wait_for_selector("#alerts .alerts__item", timeout=20000)
        page.wait_for_timeout(500)
        text = page.locator("#alerts").inner_text()
        assert "责任人失联" in text, f"屏上没出现「责任人失联」：{text}"
        _shot(page, "console-state-lease-expired.png")
        browser.close()


def capture_narrow(base: str, width: int) -> None:
    """窄档：表格与抽屉不塌（横向滚动 + 列优先级隐藏）。"""
    from playwright.sync_api import sync_playwright

    with sync_playwright() as p:
        browser = p.chromium.launch()
        page = browser.new_page(viewport={"width": width, "height": 1000}, device_scale_factor=2)
        page.goto(base + "/console/", wait_until="load")
        page.wait_for_selector("#chain-rows tr", timeout=15000)
        page.locator("#chain-rows tr").nth(3).click()
        page.wait_for_timeout(500)
        _shot(page, f"console-live-{width}.png")
        browser.close()


def main() -> int:
    ap = argparse.ArgumentParser(description="受理台三态真实截图")
    ap.add_argument("--only", default="", help="只跑某几个场景（逗号分隔）")
    args = ap.parse_args()
    only = {item.strip() for item in args.only.split(",") if item.strip()}

    from playwright.sync_api import sync_playwright  # noqa: F401  (提前探浏览器可用性)

    workdir = Path(tempfile.mkdtemp(prefix="blood-ui-states-inbox-"))
    clean_inbox = workdir / "clean"
    clean_inbox.mkdir()
    broken_inbox = workdir / "broken"
    broken_inbox.mkdir()
    (broken_inbox / "床旁输血记录-20260103.csv").write_text(
        BROKEN_DELIVERY, encoding="utf-8"
    )

    def run(
        name: str,
        capture: Any,
        inbox: Path,
        seed: bool,
        slow: float = 0.0,
        extra_env: dict[str, str] | None = None,
    ) -> None:
        if only and name not in only:
            return
        with Service(_base_env(inbox), seed=seed, slow_chains=slow, extra_env=extra_env) as service:
            if capture in (capture_feedback, capture_claim_conflict, capture_lease_expiry):
                capture(service)
            else:
                capture(service.base)

    try:
        run("loading", capture_loading, clean_inbox, seed=True, slow=6.0)
        run("empty", capture_empty, clean_inbox, seed=False)
        run("error", capture_error, broken_inbox, seed=True)
        run("reconnect", capture_reconnect, clean_inbox, seed=True)
        run("feedback", capture_feedback, clean_inbox, seed=True)
        run("claimconflict", capture_claim_conflict, clean_inbox, seed=True)
        run(
            "leaseexpiry",
            capture_lease_expiry,
            clean_inbox,
            seed=False,
            # 租约口径调成 2 秒、巡检每秒一次：模拟「责任人领了活就断线」
            extra_env={
                "BLOOD_LEASE_MIN_SECONDS": "1",
                "BLOOD_LEASE_MAX_SECONDS": "2",
                "BLOOD_LEASE_DEFAULT_SECONDS": "2",
                "BLOOD_LEASE_SWEEP_SECONDS": "1",
            },
        )
        run("narrow1440", lambda base: capture_narrow(base, 1440), clean_inbox, seed=True)
        run("narrow1024", lambda base: capture_narrow(base, 1024), clean_inbox, seed=True)
        run("narrow768", lambda base: capture_narrow(base, 768), clean_inbox, seed=True)
    finally:
        import shutil

        shutil.rmtree(workdir, ignore_errors=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
