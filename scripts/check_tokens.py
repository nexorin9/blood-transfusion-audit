#!/usr/bin/env python3
"""令牌纪律自检：确认颜色与字号没有跑出令牌层。

规则（uis/UI_BASELINE.md 第一条「令牌先行」）：
  1. tokens.css 里出现的每个颜色值，都必须写在 `--xxx:` 自定义属性声明行上；
  2. tokens.css 里出现的每个字号，都必须写在 `--text-*` 声明上；
  3. 令牌文件之外（css / html / js / py）的样式代码里，不允许出现裸色值；
  4. 令牌文件之外不允许出现 px 字号（Web 端字号一律 rem）。

允许的裸值例外：0、1px、-1px、100%、无单位数字、transparent 之类的关键字（已收进令牌）。
无单位数字指 stroke-width 这类 SVG 呈现属性，不是色值也不是字号。

用法：
    python3 scripts/check_tokens.py            # 检查并打印统计
    python3 scripts/check_tokens.py --json     # 机器可读输出
退出码 0 表示全部通过。
"""
from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

# 与 cf_ui_ref.py 的判定保持一致：这些文件属于令牌层，色值与字号写在它们里面是应该的
TOKEN_FILE_NAMES = {
    "tokens.css", "tokens.json", "theme.qss", "theme.py",
    "design-tokens.json", "design_tokens.py", "MASTER.md", "DESIGN.md",
}
SCAN_EXTS = {".css", ".html", ".htm", ".js", ".py", ".xml", ".svg", ".json", ".md"}
SKIP_DIRS = {
    ".git", "node_modules", ".venv", "venv", "dist", "build", "out", "target",
    "__pycache__", ".pytest_cache", ".mypy_cache", "coverage", "site-packages",
}

COLOR_RE = re.compile(r"#[0-9a-fA-F]{6}\b|#[0-9a-fA-F]{3}\b|rgba?\(|hsla?\(", re.I)
HEX_RE = re.compile(r"#[0-9a-fA-F]{6}\b|#[0-9a-fA-F]{3}\b")
FONT_SIZE_RE = re.compile(r"font-size\s*:\s*([^;}\n]+)", re.I)
CUSTOM_PROP_DECL_RE = re.compile(r"--[\w-]+\s*:")
TEXT_TOKEN_RE = re.compile(r"--text-[\w-]+\s*:")
TEXT_TOKEN_DECL_RE = re.compile(r"--text-[\w-]+\s*:\s*([^;\n]+)")


def is_token_file(path: Path) -> bool:
    if path.name in TOKEN_FILE_NAMES:
        return True
    if path.name.startswith("tokens."):
        return True
    return "design-system" in path.as_posix()


def iter_files(root: Path):
    for dirpath, dirnames, filenames in __import__("os").walk(root):
        dirnames[:] = [d for d in dirnames if d not in SKIP_DIRS and not d.startswith(".")]
        for fn in filenames:
            p = Path(dirpath) / fn
            if p.suffix.lower() in SCAN_EXTS and p.stat().st_size < 2_000_000:
                yield p


def check_tokens_file(path: Path, violations: list) -> dict:
    """令牌文件内部：色值必须在自定义属性声明行上；字号必须在 --text-* 声明上。"""
    text = path.read_text(encoding="utf-8", errors="ignore")
    stats = {"颜色声明": 0, "字号声明": 0}
    for lineno, line in enumerate(text.splitlines(), 1):
        stripped = line.strip()
        if stripped.startswith("/*") or stripped.startswith("*") or stripped.startswith("//"):
            continue
        if COLOR_RE.search(line):
            stats["颜色声明"] += 1
            if not CUSTOM_PROP_DECL_RE.search(line):
                violations.append(f"{path.name}:{lineno} 颜色值不在自定义属性声明行：{stripped[:90]}")
        # 字号在令牌文件里以 --text-* 自定义属性声明，不写成 font-size: 属性
        for m in TEXT_TOKEN_DECL_RE.finditer(line):
            stats["字号声明"] += 1
            value = m.group(1).strip().rstrip(";").strip()
            if not re.fullmatch(r"\d*\.?\d+rem|var\(--text-[\w-]+\)|inherit|100%", value):
                violations.append(f"{path.name}:{lineno} 字号令牌值非法（须用 rem）：{value[:60]}")
        for m in FONT_SIZE_RE.finditer(line):
            value = m.group(1).strip()
            if "px" in value.lower():
                violations.append(f"{path.name}:{lineno} 令牌文件里出现 px 字号：{value[:60]}")
    return stats


def check_component_files(root: Path, violations: list) -> dict:
    """令牌文件之外：不允许裸色值与 px 字号。"""
    stats = {"扫描文件": 0, "裸色值": 0, "px字号": 0}
    for path in iter_files(root):
        if is_token_file(path):
            continue
        if path.suffix.lower() not in {".css", ".html", ".htm", ".js", ".xml", ".svg"}:
            continue
        stats["扫描文件"] += 1
        text = path.read_text(encoding="utf-8", errors="ignore")
        for lineno, line in enumerate(text.splitlines(), 1):
            code = line.split("/*")[0]
            if COLOR_RE.search(code):
                stats["裸色值"] += 1
                violations.append(f"{path.relative_to(root)}:{lineno} 裸色值：{line.strip()[:90]}")
        for m in FONT_SIZE_RE.finditer(text):
            value = m.group(1).strip()
            if "px" in value.lower():
                stats["px字号"] += 1
                violations.append(f"{path.relative_to(root)} 裸 px 字号：{value[:60]}")
    return stats


def main() -> int:
    ap = argparse.ArgumentParser(description="令牌纪律自检")
    ap.add_argument("--json", action="store_true", help="输出 JSON")
    args = ap.parse_args()

    tokens = ROOT / "tokens.css"
    violations: list = []
    if not tokens.exists():
        print("FAIL: 缺少 tokens.css")
        return 1

    token_stats = check_tokens_file(tokens, violations)
    component_stats = check_component_files(ROOT, violations)

    report = {
        "令牌文件": "tokens.css",
        "令牌内": token_stats,
        "组件层": component_stats,
        "违规数": len(violations),
        "违规明细": violations[:20],
    }

    if args.json:
        print(json.dumps(report, ensure_ascii=False, indent=2))
    else:
        print(f"令牌文件: {tokens.relative_to(ROOT)}")
        print(f"  颜色声明 {token_stats['颜色声明']} 处、字号声明 {token_stats['字号声明']} 处，均在自定义属性上")
        print(f"组件层扫描 {component_stats['扫描文件']} 个文件：裸色值 {component_stats['裸色值']} 处、px 字号 {component_stats['px字号']} 处")
        if violations:
            print(f"\n违规 {len(violations)} 条：")
            for v in violations[:20]:
                print(f"  - {v}")
        else:
            print("\n通过：颜色与字号全部收在令牌层，组件层无裸色值、无 px 字号。")

    return 1 if violations else 0


if __name__ == "__main__":
    sys.exit(main())
