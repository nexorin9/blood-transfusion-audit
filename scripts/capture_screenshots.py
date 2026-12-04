#!/usr/bin/env python3
"""真实截图采集：起本地静态服务，用 Playwright Chromium 在目标环境真跑并截图。

为什么先做这个：UI 体检（cf_ui_ref.py --audit）要求 docs/screenshots/ 里至少有真实截图，
设计稿与示意图不算数。本脚本采的是**真实浏览器渲染**的产物：
令牌样张页（docs/design-system-specimen.html）与真实交互态（键盘焦点环、悬停态）。

后续 Phase 4 任务 48 会把同一套采集流程扩展到受理台主屏与三态。

用法：
    python3 scripts/capture_screenshots.py                    # 采设计令牌样张
    python3 scripts/capture_screenshots.py --list             # 看本机可用浏览器
退出码 0 表示截图成功落盘。
"""
from __future__ import annotations

import argparse
import functools
import http.server
import socket
import sys
import threading
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SHOTS = ROOT / "docs" / "screenshots"

# 页面在本地 HTTP 上跑：外链 SVG 雪碧图与 @import 令牌在 file:// 下会被浏览器按跨源拦掉
PAGE_SPECIMEN = "/docs/design-system-specimen.html"
PAGE_CONSOLE = "/src/blood_audit/web/index.html"


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class _QuietHandler(http.server.SimpleHTTPRequestHandler):
    def log_message(self, *args):  # noqa: D102 - 静默访问日志
        pass


def serve() -> tuple[http.server.ThreadingHTTPServer, int]:
    port = _free_port()
    handler = functools.partial(_QuietHandler, directory=str(ROOT))
    httpd = http.server.ThreadingHTTPServer(("127.0.0.1", port), handler)
    threading.Thread(target=httpd.serve_forever, daemon=True).start()
    return httpd, port


def _pad(box: dict, pad: int = 28) -> dict:
    """给元素截图留一点边距，免得只剩一个按钮看不出上下文。"""
    return {
        "x": max(0, box["x"] - pad),
        "y": max(0, box["y"] - pad),
        "width": box["width"] + pad * 2,
        "height": box["height"] + pad * 2,
    }


def capture_specimen(base: str) -> list[Path]:
    from playwright.sync_api import sync_playwright

    written: list[Path] = []
    with sync_playwright() as p:
        browser = p.chromium.launch()
        page = browser.new_page(viewport={"width": 1440, "height": 1200}, device_scale_factor=2)
        page.goto(base + PAGE_SPECIMEN, wait_until="networkidle")
        page.wait_for_timeout(400)

        target = SHOTS / "design-tokens-specimen.png"
        page.screenshot(path=str(target), full_page=True)
        written.append(target)

        # 焦点可见态：真实聚焦到按钮上再按元素位置截取
        page.keyboard.press("Tab")
        page.wait_for_timeout(200)
        btn = page.locator("button.btn--primary").first
        btn.scroll_into_view_if_needed()
        btn.focus()
        page.wait_for_timeout(200)
        focused = SHOTS / "design-tokens-focus-ring.png"
        page.screenshot(path=str(focused), clip=_pad(btn.bounding_box()))
        written.append(focused)

        # 悬停态：真实鼠标移到按钮上再截
        hover_btn = page.locator("button.btn").first
        hover_btn.scroll_into_view_if_needed()
        hover_btn.hover()
        page.wait_for_timeout(250)
        hover = SHOTS / "design-tokens-hover-state.png"
        page.screenshot(path=str(hover), clip=_pad(hover_btn.bounding_box()))
        written.append(hover)

        browser.close()
    return written


def capture_console(base: str) -> list[Path]:
    """受理台主屏骨架：三档宽度 + 四种视图态 + 七态对照台，全部真渲染。

    用视口截图而不是整页截图：顶栏是 position: sticky，整页截图会把吸顶元素
    画在页面中段，看起来像布局错位，实则不是。
    """
    from playwright.sync_api import sync_playwright

    written: list[Path] = []
    widths = ((1440, 1200), (1024, 1100), (768, 1100))
    with sync_playwright() as p:
        browser = p.chromium.launch()
        for width, height in widths:
            page = browser.new_page(viewport={"width": width, "height": height}, device_scale_factor=2)
            page.goto(base + PAGE_CONSOLE, wait_until="networkidle")
            page.wait_for_timeout(300)
            target = SHOTS / f"console-skeleton-{width}.png"
            page.screenshot(path=str(target))
            written.append(target)
            page.close()

        # 四种视图态各截一张（点视图态切换按钮，真实触发 DOM 切换）
        page = browser.new_page(viewport={"width": 1440, "height": 1200}, device_scale_factor=2)
        page.goto(base + PAGE_CONSOLE, wait_until="networkidle")
        for view in ("loading", "empty", "error"):
            page.locator(f'[data-view-target="{view}"]').click()
            page.wait_for_timeout(250)
            target = SHOTS / f"console-skeleton-state-{view}.png"
            page.screenshot(path=str(target))
            written.append(target)

        # 七态对照台单独整块截（它是骨架自检区，不在主屏视口内）
        board = page.locator(".stateboard")
        board.scroll_into_view_if_needed()
        # 焦点可见态：先按一次 Tab 建立「键盘导航」上下文，再把焦点落到目标按钮上，
        # Chromium 才会给按钮匹配 :focus-visible（纯程序化 focus 不匹配）。
        page.keyboard.press("Tab")
        page.locator("#stateboard-focus-demo").focus()
        page.wait_for_timeout(250)
        target = SHOTS / "console-stateboard-seven-states.png"
        page.screenshot(path=str(target), clip=_pad(board.bounding_box()))
        written.append(target)
        page.close()

        browser.close()
    return written


def main() -> int:
    ap = argparse.ArgumentParser(description="采集真实运行截图")
    ap.add_argument("--list", action="store_true", help="只检查浏览器可用性")
    ap.add_argument("--console", action="store_true", help="采受理台主屏骨架（含三档宽度与四种视图态）")
    args = ap.parse_args()

    try:
        from playwright.sync_api import sync_playwright
    except ImportError:
        print("FAIL: 缺少 playwright，先装：pip install playwright && playwright install chromium")
        return 1

    with sync_playwright() as p:
        try:
            b = p.chromium.launch()
            print(f"浏览器可用：Chromium {b.version}")
            b.close()
        except Exception as exc:  # noqa: BLE001
            print(f"FAIL: 浏览器不可用：{exc}")
            return 1
    if args.list:
        return 0

    SHOTS.mkdir(parents=True, exist_ok=True)
    httpd, port = serve()
    base = f"http://127.0.0.1:{port}"
    try:
        written = capture_specimen(base) if not args.console else capture_console(base)
    finally:
        httpd.shutdown()

    for path in written:
        size = path.stat().st_size
        print(f"已截图：{path.relative_to(ROOT)}（{size} 字节）")
    return 0


if __name__ == "__main__":
    sys.exit(main())
