#!/usr/bin/env python3
"""部署验收截图：对着**已部署**的受理台开浏览器，确认首屏真的能打开。

为什么单独写一个脚本：其余截图脚本都是自己起服务、自己灌数据，
验的是「代码能跑」；这个脚本**只连一个已经跑起来的地址**，验的是
「按 docs/install.md 装完的这套东西，浏览器打开是不是真的有一屏东西」。

用法：
    # 先按 docs/install.md 把服务起起来，然后：
    python3 scripts/capture_deploy_shot.py --base-url http://127.0.0.1:8080
    python3 scripts/capture_deploy_shot.py --base-url http://10.0.0.8:8080 \
        --out docs/screenshots/deploy-cleanroom-console.png

退出码 0 表示首屏渲染成功并已截图；非 0 表示打开失败（会打印原因）。
"""

from __future__ import annotations

import argparse
import sys
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SHOTS = ROOT / "docs" / "screenshots"


def _http_status(url: str, timeout: float = 5.0) -> int:
    try:
        with urllib.request.urlopen(url, timeout=timeout) as response:
            return response.status
    except urllib.error.HTTPError as exc:
        return exc.code
    except (urllib.error.URLError, OSError) as exc:
        raise RuntimeError(f"连不上 {url}：{exc}") from exc


def main() -> int:
    parser = argparse.ArgumentParser(description="部署验收：受理台首屏真实渲染截图")
    parser.add_argument(
        "--base-url",
        default="http://127.0.0.1:8080",
        help="已部署的受理台基址（默认 http://127.0.0.1:8080）",
    )
    parser.add_argument("--width", type=int, default=1440, help="视口宽度（默认 1440）")
    parser.add_argument("--out", default="", help="输出文件（默认 docs/screenshots/deploy-console-<width>.png）")
    args = parser.parse_args()

    base = args.base_url.rstrip("/")
    out_path = (
        Path(args.out)
        if args.out
        else SHOTS / f"deploy-console-{args.width}.png"
    )

    # 先用 HTTP 探一遍：服务没起来就别开浏览器了，省时间也省得出一张报错页
    for path in ("/healthz", "/console/", "/tokens.css"):
        try:
            status = _http_status(base + path)
        except RuntimeError as exc:
            print(f"[部署验收] {exc}", file=sys.stderr)
            return 2
        print(f"[部署验收] {path} -> {status}")
        if status != 200:
            print(f"[部署验收] {path} 不是 200，部署未就绪", file=sys.stderr)
            return 2

    from playwright.sync_api import sync_playwright

    out_path.parent.mkdir(parents=True, exist_ok=True)
    with sync_playwright() as p:
        browser = p.chromium.launch()
        page = browser.new_page(
            viewport={"width": args.width, "height": 1000}, device_scale_factor=2
        )
        page.goto(base + "/console/", wait_until="load")
        # SSE 是长连接，networkidle 永远等不到；等表格真的填上数据
        try:
            page.wait_for_selector("#chain-rows tr", timeout=15000)
        except Exception:  # noqa: BLE001 - 空态也算首屏打开了
            pass
        page.wait_for_timeout(600)
        page.screenshot(path=str(out_path), full_page=False)
        browser.close()

    print(f"[部署验收] 首屏截图落盘：{out_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
