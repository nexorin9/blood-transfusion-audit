#!/usr/bin/env python3
"""把 assets/lucide/*.svg 合成一个内联雪碧图 src/blood_audit/web/icons.svg。

院内网出不去，所以图标必须本地打包：源码级 SVG 逐个转成 <symbol>，
页面用 <svg class="icon"><use href="icons.svg#icon-xxx"></use></svg> 引用。

用法：
    python3 scripts/build_icon_sprite.py            # 生成雪碧图
    python3 scripts/build_icon_sprite.py --check    # 只校验雪碧图与源码是否同步

许可：Lucide 图标为 ISC 许可（见 assets/lucide/LICENSE）。仓库内不做任何联网请求，
雪碧图可离线重建。
"""
from __future__ import annotations

import argparse
import hashlib
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SRC_DIR = ROOT / "assets" / "lucide"
OUT = ROOT / "src" / "blood_audit" / "web" / "icons.svg"

# <svg ...> ... </svg> 里的子元素原样搬进 <symbol>
_SVG_RE = re.compile(r"<svg\b(?P<attrs>[^>]*)>(?P<body>.*)</svg>", re.S)
_ATTR_RE = re.compile(r'([\w:-]+)\s*=\s*"([^"]*)"')
# 只保留 stroke 体系需要的属性，其余（class、width、height）丢掉
_KEEP_ATTRS = ("viewBox", "fill", "stroke", "stroke-width", "stroke-linecap", "stroke-linejoin")


def _inner(svg_text: str) -> str:
    m = _SVG_RE.search(svg_text)
    if not m:
        raise ValueError("不是合法的 SVG 文件")
    return m.group("body").strip()


def _attrs(svg_text: str) -> dict:
    m = _SVG_RE.search(svg_text)
    if not m:
        raise ValueError("不是合法的 SVG 文件")
    raw = dict(_ATTR_RE.findall(m.group("attrs")))
    return {k: v for k, v in raw.items() if k in _KEEP_ATTRS}


def build() -> str:
    files = sorted(SRC_DIR.glob("*.svg"))
    if not files:
        raise SystemExit(f"没有找到图标源码：{SRC_DIR}")
    parts = [
        '<?xml version="1.0" encoding="UTF-8"?>',
        "<!-- 由 scripts/build_icon_sprite.py 生成，请勿手工编辑。",
        "     图标来源：Lucide (ISC)，原始文件在 assets/lucide/，许可见 assets/lucide/LICENSE。",
        "     用法：<svg class=\"icon\"><use href=\"icons.svg#icon-clock\"></use></svg> -->",
        '<svg xmlns="http://www.w3.org/2000/svg" style="display:none" aria-hidden="true">',
    ]
    for path in files:
        text = path.read_text(encoding="utf-8")
        attrs = _attrs(text)
        view_box = attrs.get("viewBox", "0 0 24 24")
        body = _inner(text)
        parts.append(
            f'  <symbol id="icon-{path.stem}" viewBox="{view_box}" fill="none" '
            f'stroke="currentColor" stroke-width="{attrs.get("stroke-width", "2")}" '
            f'stroke-linecap="{attrs.get("stroke-linecap", "round")}" '
            f'stroke-linejoin="{attrs.get("stroke-linejoin", "round")}">'
        )
        parts.append(f"    {body}")
        parts.append("  </symbol>")
    parts.append("</svg>")
    return "\n".join(parts) + "\n"


def main() -> int:
    ap = argparse.ArgumentParser(description="生成 Lucide 图标雪碧图")
    ap.add_argument("--check", action="store_true", help="只校验雪碧图与源码同步，不写文件")
    args = ap.parse_args()

    content = build()
    if args.check:
        if not OUT.exists():
            print("FAIL: 雪碧图不存在")
            return 1
        current = OUT.read_text(encoding="utf-8")
        if hashlib.sha256(current.encode()).hexdigest() != hashlib.sha256(content.encode()).hexdigest():
            print("FAIL: 雪碧图与 assets/lucide/ 不同步，请重新运行本脚本")
            return 1
        print(f"OK: 雪碧图与源码同步（{OUT.relative_to(ROOT)}）")
        return 0

    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(content, encoding="utf-8")
    n = content.count("<symbol ")
    print(f"已生成 {OUT.relative_to(ROOT)}：{n} 个图标")
    return 0


if __name__ == "__main__":
    sys.exit(main())
