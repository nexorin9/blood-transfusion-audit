#!/usr/bin/env python3
"""端到端回归的**结论口**：跑完给出通过数、失败数与耗时。

为什么要单独一个脚本：端到端套件是收尾前的最后一道闸门——第 48 条采集实测
截图之前要确认全绿。人肉读 pytest 的输出容易看漏（最后一行是 ``1 failed``
还是 ``12 passed`` 一眨眼就过去了），所以把结论收敛成**一行**：

    端到端回归结论：通过 12 条 · 失败 0 条 · 错误 0 条 · 跳过 0 条 · 耗时 3.21 秒

三种用法：

* ``python3 scripts/e2e_report.py`` —— 自己跑一遍端到端套件并给结论；
* ``python3 scripts/e2e_report.py --junit <xml>`` —— 读现成的 JUnit 结果
  （CI 或别处跑完的 pytest 直接喂进来）；
* ``python3 scripts/e2e_report.py --junit <xml> --out <md>`` —— 顺便把结论
  落成一份 Markdown 报告。

**退出码**：0 = 全绿；1 = 有失败或错误。截图脚本可以直接拿退出码当闸门。
"""

from __future__ import annotations

import argparse
import os
import subprocess
import sys
import time
import xml.etree.ElementTree as ET
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]

#: 默认跑哪一套（端到端套件）。全量回归用 ``--target tests``。
DEFAULT_TARGET = "tests/test_e2e_chain.py"


def parse_junit(path: Path) -> dict[str, float]:
    """从 JUnit XML 里读出通过 / 失败 / 错误 / 跳过与耗时。

    兼容三种常见结构：``<testsuites>`` 下多个 ``<testsuite>``、单个
    ``<testsuite>``，以及 pytest 自己写的 ``<testcase classname=...>``。
    """
    root = ET.parse(path).getroot()

    suites = (
        list(root.iter("testsuite"))
        if root.tag != "testsuite"
        else [root]
    )
    totals = {"tests": 0.0, "failures": 0.0, "errors": 0.0, "skipped": 0.0, "time": 0.0}
    for suite in suites:
        for key in ("tests", "failures", "errors", "skipped", "time"):
            try:
                totals[key] += float(suite.get(key) or 0)
            except (TypeError, ValueError):
                pass
        # 有些工具不写汇总属性，只写 testcase —— 逐条兜底
        if not totals["tests"]:
            for case in suite.iter("testcase"):
                totals["tests"] += 1
                if case.find("failure") is not None:
                    totals["failures"] += 1
                elif case.find("error") is not None:
                    totals["errors"] += 1
                elif case.find("skipped") is not None:
                    totals["skipped"] += 1
    totals["passed"] = max(
        0.0, totals["tests"] - totals["failures"] - totals["errors"] - totals["skipped"]
    )
    return totals


def conclusion_line(totals: dict[str, float]) -> str:
    """一行结论。"""
    return (
        f"端到端回归结论：通过 {int(totals['passed'])} 条 · "
        f"失败 {int(totals['failures'])} 条 · "
        f"错误 {int(totals['errors'])} 条 · "
        f"跳过 {int(totals['skipped'])} 条 · "
        f"耗时 {totals['time']:.2f} 秒"
    )


def write_report(path: Path, totals: dict[str, float], *, command: str) -> None:
    """把结论落成 Markdown（留在仓库里，事后能翻）。"""
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        "\n".join(
            [
                "# 端到端回归结论",
                "",
                f"- 命令：`{command}`",
                f"- 通过：{int(totals['passed'])} 条",
                f"- 失败：{int(totals['failures'])} 条",
                f"- 错误：{int(totals['errors'])} 条",
                f"- 跳过：{int(totals['skipped'])} 条",
                f"- 用例总数：{int(totals['tests'])} 条",
                f"- 耗时：{totals['time']:.2f} 秒",
                "",
                "口径：结论数字只来自 pytest 的 JUnit 结果；金标准准确率"
                "（precision / recall / 拒判率）只来自 `tests/gold/` 人工标注集"
                "（见 `reports/gold-matrix.md`），**不从本文件取**。",
                "",
            ]
        ),
        encoding="utf-8",
    )


def run_pytest(target: str, junit_path: Path, log_path: Path) -> int:
    """跑一遍并把原始输出落盘（长输出不进对话）。"""
    junit_path.parent.mkdir(parents=True, exist_ok=True)
    log_path.parent.mkdir(parents=True, exist_ok=True)
    command = [
        sys.executable,
        "-m",
        "pytest",
        target,
        "-q",
        f"--junitxml={junit_path}",
    ]
    started = time.time()
    with log_path.open("w", encoding="utf-8") as handle:
        completed = subprocess.run(
            command, cwd=str(PROJECT_ROOT), stdout=handle, stderr=subprocess.STDOUT
        )
    elapsed = time.time() - started
    print(f"原始输出：{log_path}")
    print(f"耗时：{elapsed:.2f} 秒")
    return completed.returncode


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="端到端回归结论口")
    parser.add_argument(
        "--junit",
        default="",
        help="现成的 JUnit XML 结果路径；不给就自己跑一遍端到端套件",
    )
    parser.add_argument(
        "--target",
        default=DEFAULT_TARGET,
        help=f"自己跑时跑哪一套（默认 {DEFAULT_TARGET}；全量回归用 tests）",
    )
    parser.add_argument("--out", default="", help="把结论落成 Markdown 报告的路径")
    parser.add_argument(
        "--log-dir",
        default=os.environ.get("BLOOD_E2E_LOG_DIR", ""),
        help="原始输出与 JUnit 的落盘目录（默认 ../logs）",
    )
    args = parser.parse_args(argv)

    log_dir = Path(args.log_dir) if args.log_dir else PROJECT_ROOT.parent / "logs"
    junit_path = log_dir / "task45-e2e-junit.xml"
    log_path = log_dir / "task45-e2e.log"

    if args.junit:
        totals = parse_junit(Path(args.junit))
        command = f"pytest {args.junit}（读现成结果）"
    else:
        code = run_pytest(args.target, junit_path, log_path)
        if not junit_path.is_file():
            print("端到端回归结论：没拿到 JUnit 结果，判定为失败")
            return 1
        totals = parse_junit(junit_path)
        totals["time"] = totals["time"] or 0.0
        relative = os.path.relpath(junit_path, PROJECT_ROOT)
        command = f"python3 -m pytest {args.target} -q --junitxml={relative}"

    line = conclusion_line(totals)
    print(line)
    if args.out:
        write_report(Path(args.out), totals, command=command)
        print(f"结论报告：{args.out}")

    if totals["failures"] or totals["errors"]:
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
