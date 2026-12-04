#!/usr/bin/env bash
# 端到端回归一条命令跑完，并给出**通过数 / 失败数 / 耗时**。
#
#   bash scripts/run_e2e.sh          # 跑端到端套件（tests/test_e2e_chain.py）
#   bash scripts/run_e2e.sh --all    # 跑全量回归（截图前确认全绿用这个）
#
# 退出码：0 = 全绿；1 = 有失败或错误。原始输出与 JUnit 结果落在 ../logs/。
set -uo pipefail

cd "$(dirname "$0")/.."

TARGET="tests/test_e2e_chain.py"
if [ "${1:-}" = "--all" ]; then
  TARGET="tests"
fi

python3 scripts/e2e_report.py --target "$TARGET" --out reports/e2e-run.md
exit $?
