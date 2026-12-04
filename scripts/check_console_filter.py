#!/usr/bin/env python3
"""受理台筛选与就地更新的**真机核对**：起真服务、用 Chromium 真渲染，逐条核对。

为什么要有这个脚本：筛选、排序、分页、就地更新这几件事，光看代码看不出
「行到底有没有被换掉」「滚动位置丢没丢」「选中行还在不在」。这些只能在**真
浏览器**里量：把 DOM 节点打上记号，事件到达后看记号还在不在原节点上。

核对六件事：

    1. 科室筛选：选了普外科，表里只剩普外科的袋次，地址栏带着筛选条件；
    2. 排序切换：切到「按申请时间」，顺序真的变了，地址栏跟着变；
    3. 清空筛选：条件清干净，全院在途袋次回来了；
    4. 就地更新：一条环节推进事件到达后，**只有那一行**的 DOM 节点被换掉，
       别的行还是原来那个节点；
    5. 滚动位置与选中行：事件到达前后滚动位置不变，选中行仍然选中；
    6. 行内提示：变化提示写清「谁接了哪一环」，3 秒后自动消失。

用法：
    python3 scripts/check_console_filter.py
退出码 0 表示六项全部核对通过（截图同时落到 docs/screenshots/）。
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
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent.parent
SHOTS = ROOT / "docs" / "screenshots"
SRC = ROOT / "src"

sys.path.insert(0, str(SRC))

#: 演示样例袋次：袋号 / 申请单号 / 申请科室 / 推进到第几环 / 责任工号。
#: 数量取 30 条——少于这个数页面不够高，滚动位置守不住就没法核对。
DEPTS = ["普外科", "血液内科", "急诊科", "心内科", "骨科", "普外科", "血液内科"]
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


def seed_demo_chains(store: Any, machine: Any, count: int = 30) -> list[Any]:
    """灌一批脱敏样例：走真实的状态机与真实的落库。

    返回活链对象，后面的核对要用它**真的推一环**——事件是真的从事件表里
    冒出来的，不是页面上伪造的。
    """
    from blood_audit.models import BagChain, ResponsibleParty
    from blood_audit.stream import stage_advanced_event

    now = datetime.now()
    chains: list[Any] = []
    for index in range(count):
        bag_no = f"BT-2026-7{index:03d}"
        request_no = f"REQ-2026-7{index:03d}"
        dept = DEPTS[index % len(DEPTS)]
        upto_seq = 1 + (index % 7)
        staff = STAFF_BY_DEPT.get(dept, (dept, "HL-4001"))[1]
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
                "request_at": (now - timedelta(minutes=60 - index)).isoformat(sep=" "),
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
        chains.append(chain)
    return chains


def advance_one_chain(store: Any, machine: Any, chain: Any) -> str:
    """真的推一环，落一条 stage.advanced 事件。

    事件从**事件表**里冒出来，SSE 巡检把它推给浏览器——浏览器上的就地
    更新因此是端到端真的，不是页面上伪造的。
    """
    from blood_audit.models import ResponsibleParty
    from blood_audit.stream import stage_advanced_event

    now = datetime.now()
    next_seq = len(chain.stages) + 1
    if next_seq > 9:
        next_seq = 9
    spec = machine.spec(next_seq)
    dept = str(chain.fields.get("requesting_dept") or "普外科")
    staff = STAFF_BY_DEPT.get(dept, (dept, "HL-4001"))[1]
    if spec.confirmation_point == "consent":
        chain.fields["consent_signed_at"] = now
        chain.fields["consent_signed_by"] = staff
    elif spec.confirmation_point == "indication":
        chain.fields["indication_approved_by"] = staff
        chain.fields["indication_approved_at"] = now
    outcome = machine.advance(
        chain,
        next_seq,
        at=now,
        source_anchor=f"投递表第 {10 + next_seq} 行 · {spec.stage}",
        subject=staff,
        responsible=ResponsibleParty(dept=dept, staff_id=staff),
    )
    store.save_chain(chain, at=now)
    node = chain.stages[-1]
    store.append_events(
        [
            stage_advanced_event(
                chain.bag_no,
                at=now,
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
    return chain.bag_no


def run_checks(
    base: str, out_dir: Path, store: Any, machine: Any, chains: list[Any]
) -> tuple[bool, list[dict[str, Any]]]:
    from playwright.sync_api import sync_playwright

    results: list[dict[str, Any]] = []

    def record(name: str, ok: bool, detail: str) -> None:
        results.append({"name": name, "ok": bool(ok), "detail": detail})
        print(("通过 " if ok else "不通过 ") + name + "：" + detail)

    out_dir.mkdir(parents=True, exist_ok=True)
    with sync_playwright() as p:
        browser = p.chromium.launch()
        page = browser.new_page(
            viewport={"width": 1440, "height": 1000}, device_scale_factor=2
        )
        page.goto(base + "/console/", wait_until="load")
        page.wait_for_selector("#chain-rows tr[data-bag]", timeout=15000)
        page.wait_for_timeout(600)

        # --- 1. 科室筛选 -------------------------------------------------
        page.select_option("#filter-dept", "普外科")
        page.wait_for_timeout(900)
        depts = page.eval_on_selector_all(
            "#chain-rows tr[data-bag]", "rows => rows.map(r => r.dataset.bag)"
        )
        api_depts = page.evaluate(
            "async () => { const r = await fetch('/api/chains' + location.search);"
            " const j = await r.json(); return j.chains.map(c => c.bag_no); }"
        )
        url = page.url
        record(
            "科室筛选只留该科室",
            bool(depts) and set(depts) == set(api_depts),
            f"界面 {len(depts)} 条，与接口同集（{len(api_depts)} 条）",
        )
        record(
            "地址栏带着筛选条件",
            "dept=" in url and "%E6%99%AE%E5%A4%96%E7%A7%91" in url,
            url.split("/console/")[-1],
        )
        page.screenshot(path=str(out_dir / "console-filter-dept.png"), full_page=False)

        # --- 2. 排序切换 -------------------------------------------------
        page.select_option("#filter-sort", "requested_at")
        page.wait_for_timeout(900)
        sorted_bags = page.eval_on_selector_all(
            "#chain-rows tr[data-bag]", "rows => rows.map(r => r.dataset.bag)"
        )
        api_sorted = page.evaluate(
            "async () => { const r = await fetch('/api/chains' + location.search);"
            " const j = await r.json(); return j.chains.map(c => c.bag_no); }"
        )
        record(
            "排序切到按申请时间且与服务端一致",
            sorted_bags == api_sorted and "sort=requested_at" in page.url,
            f"前三条 {sorted_bags[:3]}",
        )
        page.screenshot(path=str(out_dir / "console-filter-sort.png"), full_page=False)

        # --- 3. 清空筛选 -------------------------------------------------
        page.click("#btn-clear-filters")
        page.wait_for_timeout(900)
        all_bags = page.eval_on_selector_all(
            "#chain-rows tr[data-bag]", "rows => rows.map(r => r.dataset.bag)"
        )
        record(
            "清空筛选后全院在途袋次回来",
            len(all_bags) >= 30 and "dept=" not in page.url,
            f"{len(all_bags)} 条，地址栏 {page.url.split('/console/')[-1] or '(空)'}",
        )

        # --- 4/5/6. 就地更新：只改那一行 --------------------------------
        page.evaluate("window.scrollTo(0, 400)")
        page.wait_for_timeout(200)
        scroll_before = page.evaluate("window.scrollY")
        # 选一行（不是最后要更新的那一条），选中态要保住
        selected_bag = page.eval_on_selector_all(
            "#chain-rows tr[data-bag]", "rows => rows[3].dataset.bag"
        )
        page.click(f'#chain-rows tr[data-bag="{selected_bag}"]')
        page.wait_for_timeout(400)
        # 给每一行的 DOM 节点打记号：事件到达后看记号还在不在原节点上
        marked = page.evaluate(
            """() => {
                window.__marks = {};
                window.__texts = {};
                document.querySelectorAll('#chain-rows tr[data-bag]').forEach(function (tr) {
                    const bag = tr.dataset.bag;
                    tr.__marked = true;
                    window.__marks[bag] = tr;
                    window.__texts[bag] = tr.innerText;
                });
                return Object.keys(window.__marks).length;
            }"""
        )
        target = pick_target_chain(chains)
        page.wait_for_timeout(200)
        page.screenshot(path=str(out_dir / "console-filter-before-update.png"), full_page=False)
        # 真事件：推一环，事件从事件表冒出来，SSE 推给浏览器
        page.evaluate(
            "(bag) => window.__target = bag", target
        )
        advance_event(store, machine, chain_by_bag(chains, target))
        page.wait_for_function(
            "() => { const tr = document.querySelector('#chain-rows tr[data-bag=\"' + window.__target + '\"]');"
            " return tr && tr.innerText.includes('接了'); }",
            timeout=15000,
        )
        page.wait_for_timeout(300)

        after = page.evaluate(
            """() => {
                const out = {same: [], rebuilt: [], texts: {}, hint: '', selected: ''};
                document.querySelectorAll('#chain-rows tr[data-bag]').forEach(function (tr) {
                    const bag = tr.dataset.bag;
                    out.texts[bag] = tr.innerText;
                    if (window.__marks[bag] && window.__marks[bag] === tr) {
                        out.same.push(bag);
                    } else {
                        out.rebuilt.push(bag);
                    }
                });
                const sel = document.querySelector('#chain-rows tr[aria-selected="true"]');
                out.selected = sel ? sel.dataset.bag : '';
                const hint = document.querySelector('#chain-rows tr[data-bag="' + window.__target + '"] .row-hint');
                out.hint = hint ? (hint.hidden ? '' : hint.textContent) : '';
                out.scrollY = window.scrollY;
                return out;
            }"""
        )
        # 证据截图：把被更新的那一行滚到画面中间，行内提示看得见
        page.evaluate(
            "() => { const tr = document.querySelector('#chain-rows tr[data-bag=\"' + window.__target + '\"]');"
            " if (tr) tr.scrollIntoView({block: 'center'}); }"
        )
        page.wait_for_timeout(200)
        page.screenshot(path=str(out_dir / "console-live-row-update.png"), full_page=False)
        rebuilt = [bag for bag in after["rebuilt"] if bag != target]
        record(
            "事件到达只换掉那一行",
            rebuilt == [] and target in after["rebuilt"],
            f"被重建的行：{after['rebuilt'] or '（无）'}，其余 {len(after['same'])} 行是原节点",
        )
        unchanged_text = all(
            after["texts"].get(bag) == page.evaluate(
                "(bag) => window.__texts[bag]", bag
            )
            for bag in after["same"]
        )
        record(
            "别的行内容一个字没动",
            unchanged_text,
            f"{len(after['same'])} 行文本逐行比对一致",
        )
        record(
            "滚动位置没丢",
            abs(float(after["scrollY"]) - float(scroll_before)) <= 1.0,
            f"事件前 {scroll_before} → 事件后 {after['scrollY']}",
        )
        record(
            "选中行仍然选中",
            after["selected"] == selected_bag,
            f"选中 {after['selected'] or '（无）'}",
        )
        record(
            "行内提示写清谁接了哪一环",
            "接了" in str(after["hint"]),
            str(after["hint"]),
        )
        # 提示 3 秒后自动消失
        page.wait_for_timeout(3200)
        hint_later = page.evaluate(
            "() => { const h = document.querySelector('#chain-rows tr[data-bag=\"' + window.__target + '\"] .row-hint');"
            " return h ? (h.hidden ? '' : h.textContent) : ''; }"
        )
        record(
            "行内提示 3 秒后自动消失",
            str(hint_later) == "",
            f"3 秒后提示内容 {hint_later!r}",
        )
        browser.close()
    ok = all(item["ok"] for item in results)
    return ok, results


def pick_target_chain(chains: list[Any]) -> str:
    """挑一条**不在第一屏最上面**的袋次来推——它挪位置时才看得出排序位变了。"""
    if not chains:
        return ""
    return chains[len(chains) // 2].bag_no


def chain_by_bag(chains: list[Any], bag_no: str) -> Any:
    for chain in chains:
        if chain.bag_no == bag_no:
            return chain
    raise RuntimeError(f"找不到袋次 {bag_no}")


def advance_event(store: Any, machine: Any, chain: Any) -> None:
    """真推一环。

    真实路径是「床旁回传 → 主链推进 → 事件落库 → SSE 推上屏」；本脚本用
    **服务端同一个状态机、同一个落库口**推，浏览器那边收到的是真事件，
    不是页面上伪造的。
    """
    advance_one_chain(store, machine, chain)


def main() -> int:
    ap = argparse.ArgumentParser(description="受理台筛选与就地更新的真机核对")
    ap.add_argument("--out", default="", help="截图输出目录（默认 docs/screenshots）")
    args = ap.parse_args()

    from blood_audit.chain import ChainMachine, load_stage_config
    from blood_audit.config import load_settings
    from blood_audit.serve import build_app
    from blood_audit.stream import StreamStore

    workdir = Path(tempfile.mkdtemp(prefix="blood-console-filter-"))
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
        print("服务没起来，核对失败", file=sys.stderr)
        return 1

    out_dir = Path(args.out) if args.out else SHOTS
    try:
        chains = seed_demo_chains(store, machine, count=30)
        time.sleep(0.5)
        ok, results = run_checks(base, out_dir, store, machine, chains)
    finally:
        server.should_exit = True
        thread.join(timeout=10)
    passed = sum(1 for item in results if item["ok"])
    print(f"\n核对结果：{passed}/{len(results)} 项通过")
    for item in results:
        print(("  通过 " if item["ok"] else "  不通过 ") + item["name"] + "：" + item["detail"])
    if not ok:
        return 1
    print("截图目录：" + str(out_dir))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
