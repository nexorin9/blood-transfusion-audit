#!/usr/bin/env python3
"""合成队列生成器的单一入口。

一条命令生成一批评测用的规模袋次，并把同一批数据写成**三种取数形态**的
同构文件：

.. code-block:: bash

    # 1000 条袋次（默认 seed 20260101），先探公开数据、探不到就降级到内置生成器
    python scripts/gen_synthetic_cohort.py --bags 1000 --seed 20260101

    # 断网演练：跳过公开数据探测，直接用内置生成器（不中断、不报错退出）
    python scripts/gen_synthetic_cohort.py --offline --bags 1000

**为什么要有这个脚本**：真实院内实物台账只有几十例（够金标准，不够压测），
而随手造几个 JSON 行既压不出真实形态的脏，也守不住「三种取数形态落下来是
同一件事」这条底线。生成器造的数据**永远不是金标准**——它按已知形态造题，
规则跑它等于自己给自己判卷。

参数：

``--seed``
    随机种子（默认 20260101）。同 seed 重跑产出**逐字节一致**。
``--bags``
    袋次条数（默认 1000）。
``--out``
    输出目录（默认 ``data/synthetic``）。
``--stress-dir``
    压力集子集的落盘目录（默认 ``tests/stress/synthetic``）；给空串则不落。
``--offline``
    跳过公开数据探测，强制走内置生成器。
``--timeout`` / ``--retries``
    公开数据探测的单次超时与重试次数。
``--no-verify``
    跳过「三形态同构」自检（默认要跑）。
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT / "src"))

from blood_audit.synth.cohort import (  # noqa: E402
    DEFAULT_BAGS,
    DEFAULT_SEED,
    run_cohort,
)


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="生成规模合成袋次队列（三种取数形态同构）",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("--seed", type=int, default=DEFAULT_SEED, help="随机种子（默认 20260101）")
    parser.add_argument("--bags", type=int, default=DEFAULT_BAGS, help="袋次条数（默认 1000）")
    parser.add_argument(
        "--out",
        default="data/synthetic",
        help="输出目录（默认 data/synthetic），相对路径按项目根解析",
    )
    parser.add_argument(
        "--stress-dir",
        default="tests/stress/synthetic",
        help="压力集子集落盘目录（默认 tests/stress/synthetic）；传空串则不落",
    )
    parser.add_argument(
        "--offline",
        action="store_true",
        help="跳过公开数据探测，强制走内置确定性生成器",
    )
    parser.add_argument("--timeout", type=float, default=10.0, help="单次下载超时秒数（默认 10）")
    parser.add_argument("--retries", type=int, default=2, help="每个来源的重试次数（默认 2）")
    parser.add_argument(
        "--no-verify",
        action="store_true",
        help="跳过三种形态同构自检（默认要跑）",
    )
    return parser.parse_args(argv)


def _resolve(path_text: str) -> Path:
    path = Path(path_text)
    return path if path.is_absolute() else PROJECT_ROOT / path


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    out_dir = _resolve(args.out)
    stress_dir = _resolve(args.stress_dir) if args.stress_dir.strip() else None

    result = run_cohort(
        seed=args.seed,
        count=args.bags,
        out_dir=out_dir,
        stress_dir=stress_dir,
        offline=args.offline,
        timeout=args.timeout,
        retries=args.retries,
        verify=not args.no_verify,
    )

    manifest = result.manifest
    print(f"合成队列已生成：{out_dir}")
    print(f"  袋次条数：{manifest['counts']['bags']}")
    print(f"  基准时刻：{manifest['reference_time']}")
    print(f"  数据来源：{manifest['source']}（降级：{manifest['degraded']}"
          + (f"，原因 {manifest['degraded_reason']}" if manifest["degraded_reason"] else "")
          + "）")
    for source in manifest["public_sources"]:
        print(
            f"  公开来源 {source['id']}：{source['status']}"
            + (f"（{source['reason_code']}）" if source["reason_code"] else "")
            + (f"，记录数 {source['records']}" if source["records"] else "")
        )
    print("  形态分布：" + "、".join(
        f"{name}×{count}" for name, count in sorted(manifest["counts"]["shapes"].items())
    ))
    verification = manifest["verification"]
    if verification.get("skipped"):
        print("  三形态同构自检：已跳过")
    else:
        status = "通过" if verification["isomorphic"] else "不通过"
        print(
            f"  三形态同构自检：{status}"
            f"（袋次 {verification['bags']}，FHIR {verification['fhir_chains']}，"
            f"视图 {verification['sql_chains']}，投递 {verification['delivery_chains']}）"
        )
        for problem in verification["problems"][:10]:
            print(f"    - {problem}")
    if result.stress_dir is not None:
        print(f"  压力集子集：{result.stress_dir}（{manifest['stress_subset']['bags']} 条）")
    print(f"  manifest：{out_dir / 'manifest.json'}")

    if not verification.get("skipped") and not verification.get("isomorphic"):
        print("三形态不是同一件事，生成不算成功。", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
