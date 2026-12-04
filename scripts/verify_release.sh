#!/usr/bin/env bash
# 发布前可重复验收：装依赖 → 跑全量测试 → 起常驻受理台 → 验一条竖切命令 → 给出结论。
#
#   bash scripts/verify_release.sh                 # 完整验收（默认）
#   bash scripts/verify_release.sh --clean         # 先清运行期产物，再走验收五步
#   bash scripts/verify_release.sh --skip-install  # 跳过装依赖（离线复核）
#   bash scripts/verify_release.sh --skip-tests    # 跳过全量回归（只验服务与竖切）
#
# 退出码：0 = 全部通过；1 = 有步骤失败。
#
# 四条纪律：
#   · **不污染仓库**：运行期产物（库、投递目录、竖切输出）全落系统临时目录 $WORK；
#     跑测试产生的 .pytest_cache / __pycache__ / .benchmarks 跑完自动清掉，仓库树复原。
#   · **不碰院内凭据**：受理台以 degraded 姿态起（只用床旁文件投递这一条路），
#     不需要真实 FHIR / EMR / 院内消息账号。
#   · **不误伤**：--clean 只删运行期产物（data/ logs/ out/ 与各类缓存），
#     源码、tests/gold/、reports/、docs/、qrcode.jpg 一律不动。
#   · **不静默失败**：每步给「结论 + 依据」，失败时直接报出是哪一步、退出码是多少。
set -uo pipefail

cd "$(dirname "$0")/.."
ROOT="$(pwd)"

SKIP_INSTALL=0
SKIP_TESTS=0
DO_CLEAN=0
for arg in "$@"; do
  case "$arg" in
    --skip-install) SKIP_INSTALL=1 ;;
    --skip-tests) SKIP_TESTS=1 ;;
    --clean) DO_CLEAN=1 ;;
    -h|--help) sed -n '2,14p' "$0"; exit 0 ;;
    *) echo "未知参数：${arg}（可用：--clean / --skip-install / --skip-tests）"; exit 2 ;;
  esac
done

FAILED=0
STEP_NO=0
TOTAL_STEPS=5
WORK="$(mktemp -d "${TMPDIR:-/tmp}/blood-verify.XXXXXX")"
SERVER_PID=""

cleanup() {
  if [ -n "$SERVER_PID" ] && kill -0 "$SERVER_PID" 2>/dev/null; then
    kill "$SERVER_PID" 2>/dev/null
    wait "$SERVER_PID" 2>/dev/null
  fi
  rm -rf "$WORK"
}
trap cleanup EXIT

step() { STEP_NO=$((STEP_NO + 1)); printf '\n[%d/%d] %s\n' "$STEP_NO" "$TOTAL_STEPS" "$1"; }
ok()   { printf '  ✅ %s\n' "$1"; }
bad()  { printf '  ❌ %s\n' "$1"; FAILED=1; }

# 运行期残留清单：缓存目录 + 缓存文件 + 三个运行期产物目录（data/ logs/ out/ 都在 .gitignore 里）
runtime_leftovers() {
  {
    find . -type d \( -name '__pycache__' -o -name '.pytest_cache' -o -name '.benchmarks' \) \
      -o -type f \( -name '*.pyc' -o -name '*.pyo' -o -name '*.log' -o -name '*.tmp' \) 2>/dev/null
    for dir in data logs out; do
      if [ -e "$dir" ]; then echo "$dir"; fi
    done
  } | sort
}

# 扫缓存（只动缓存，不动数据目录）
sweep_caches() {
  find . -type d -name '__pycache__' -prune -exec rm -rf {} + 2>/dev/null
  find . -type d \( -name '.pytest_cache' -o -name '.benchmarks' \) -prune -exec rm -rf {} + 2>/dev/null
  find . -type f \( -name '*.pyc' -o -name '*.pyo' -o -name '*.log' -o -name '*.tmp' \) -delete 2>/dev/null
  return 0
}

# 扫运行期产物目录（data/ logs/ out/：都是 .gitignore 里的运行期目录，删了可重生成）
sweep_runtime_dirs() {
  for dir in data logs out; do
    if [ -e "$dir" ]; then rm -rf "$dir"; fi
  done
  return 0
}

export PYTHONPATH="$ROOT/src${PYTHONPATH:+:$PYTHONPATH}"
export PYTHONDONTWRITEBYTECODE=1

printf '临床用血审核闭环系统 · 发布前验收\n'
printf '项目根：%s\n' "$ROOT"
printf '临时工作目录：%s（跑完自动删除）\n' "$WORK"

# ---------------------------------------------------------------------------
step "装依赖（requirements.txt）"
# ---------------------------------------------------------------------------
if [ "$SKIP_INSTALL" = 1 ]; then
  ok "按参数要求跳过装依赖"
elif python3 - <<'PY' >/dev/null 2>&1
import importlib
for name in (
    "fastapi", "uvicorn", "sqlalchemy", "pydantic", "httpx",
    "prometheus_client", "openpyxl", "yaml", "dateutil", "pytest",
):
    importlib.import_module(name)
PY
then
  ok "依赖已齐（十个运行期包均可导入），无需重装"
else
  if python3 -m pip install -r requirements.txt >"$WORK/pip.log" 2>&1; then
    ok "依赖安装完成"
  elif python3 - <<'PY' >/dev/null 2>&1
import importlib
for name in ("fastapi", "uvicorn", "sqlalchemy", "pydantic", "httpx",
             "prometheus_client", "openpyxl", "yaml", "dateutil", "pytest"):
    importlib.import_module(name)
PY
  then
    ok "pip 安装失败但依赖其实已齐（离线环境常见），继续验收"
  else
    bad "依赖装不上（pip 日志末尾）"
    tail -15 "$WORK/pip.log"
  fi
fi

# ---------------------------------------------------------------------------
step "跑全量测试（pytest tests -q）"
# ---------------------------------------------------------------------------
if [ "$DO_CLEAN" = 1 ]; then
  sweep_runtime_dirs
  sweep_caches
  ok "--clean：已清运行期产物目录（data/ logs/ out/）与各类缓存"
else
  ok "未带 --clean：保留仓库现有内容，只清本次跑出来的缓存与运行期产物"
fi

PRE_LEFTOVERS="$(runtime_leftovers)"
if [ -n "$PRE_LEFTOVERS" ]; then
  bad "跑测试前仓库就有运行期残留（发布前应清掉）"
  printf '%s\n' "$PRE_LEFTOVERS" | head -10
else
  ok "跑测试前仓库树干净：无缓存目录、无 *.pyc / *.log、无 data/ logs/ out/"
fi

if [ "$SKIP_TESTS" = 1 ]; then
  ok "按参数要求跳过全量回归"
else
  # 不再叠加 -q：pyproject 的 addopts 已带 -q，再加一次会变成 -qq 并压掉「N passed」汇总行
  python3 -m pytest tests -p no:cacheprovider -p no:benchmark >"$WORK/pytest.log" 2>&1
  rc=$?
  grep -E 'passed|failed|error' "$WORK/pytest.log" | tail -3
  if [ "$rc" -eq 0 ]; then
    ok "全量回归通过（退出码 0）"
  else
    bad "全量回归失败（退出码 ${rc}），失败明细见下方"
    grep -n "FAILED\|ERROR" "$WORK/pytest.log" | head -20
  fi
fi
sweep_caches
sweep_runtime_dirs
ok "本次跑测试产生的缓存与运行期产物已清掉（.pytest_cache / __pycache__ / .benchmarks / data/ logs/ out/）"

# ---------------------------------------------------------------------------
step "起常驻受理台并验五个端点"
# ---------------------------------------------------------------------------
PORT="$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1]); s.close()')"
BASE="http://127.0.0.1:$PORT"
export BLOOD_START_MODE=degraded
export BLOOD_AUDIT_DB_URL="sqlite:///$WORK/audit.db"
export BLOOD_INBOX_DIR="$WORK/inbox"
export BLOOD_LOG_PATH="$WORK/blood-audit.jsonl"
export BLOOD_NOTIFY_LOG="$WORK/notify.log"
export BLOOD_CONSOLE_BASE_URL="$BASE/console/"
mkdir -p "$WORK/inbox"

python3 -m blood_audit.serve --host 127.0.0.1 --port "$PORT" >"$WORK/serve.log" 2>&1 &
SERVER_PID=$!

READY=0
for _ in $(seq 1 60); do
  code="$(curl -sS -o /dev/null -w '%{http_code}' "$BASE/healthz" 2>/dev/null || echo 000)"
  if [ "$code" = "200" ]; then READY=1; break; fi
  sleep 0.5
done

if [ "$READY" != "1" ]; then
  bad "受理台 30 秒内没起来（端口 ${PORT}）"
  tail -20 "$WORK/serve.log"
else
  ok "受理台已起（degraded 姿态，端口 ${PORT}，无院内凭据）"
  for probe in "/healthz:健康检查" "/console/:受理台主屏" "/tokens.css:设计令牌" "/api/chains:在途袋次" "/metrics:运行指标"; do
    path="${probe%%:*}"; label="${probe##*:}"
    code="$(curl -sS -o "$WORK/probe.out" -w '%{http_code}' "$BASE$path" 2>/dev/null || echo 000)"
    if [ "$code" = "200" ]; then
      ok "${label} ${path} → 200"
    else
      bad "${label} ${path} → ${code}（期望 200）"
    fi
  done
  if grep -q "blood_audit_" "$WORK/probe.out" 2>/dev/null; then
    ok "/metrics 暴露 blood_audit_* 指标"
  else
    bad "/metrics 里没找到 blood_audit_* 指标"
  fi
fi

# ---------------------------------------------------------------------------
step "验一条竖切命令（脏投递表 → 判定明细 + 袋链）"
# ---------------------------------------------------------------------------
python3 -m blood_audit.cli replay \
  --input tests/fixtures/bedside_delivery_dirty.csv \
  --out-dir "$WORK/out" >"$WORK/replay.log" 2>&1
rc=$?
if [ "$rc" -eq 0 ] && [ -s "$WORK/out/verdicts.csv" ] && [ -s "$WORK/out/chain.json" ]; then
  rows="$(($(wc -l < "$WORK/out/verdicts.csv") - 1))"
  bags="$(python3 -c 'import json,sys; d=json.load(open(sys.argv[1], encoding="utf-8")); print(len(d.get("chains", [])) if isinstance(d, dict) else len(d))' "$WORK/out/chain.json" 2>/dev/null || echo '?')"
  ok "竖切跑通：${bags} 条袋链 / ${rows} 条判定（产物在临时目录，仓库未被污染）"
else
  bad "竖切命令失败（退出码 ${rc}）"
  tail -15 "$WORK/replay.log"
fi

# 判得对的证据必须还在仓库里（金标准夹具、对拍报告、视觉目标、实测截图、二维码）
for keep in "tests/gold/cases.tsv:金标准人工标注夹具" \
            "reports/gold-matrix.md:判定内核对拍报告" \
            "reports/misjudged.csv:误判明细" \
            "docs/concepts/visual-target.md:视觉目标卡" \
            "qrcode.jpg:公众号二维码"; do
  path="${keep%%:*}"; label="${keep##*:}"
  if [ -s "$path" ]; then ok "${label} ${path} 在"; else bad "${label} ${path} 丢了"; fi
done
shots="$(ls docs/screenshots/*.png 2>/dev/null | wc -l | tr -d ' ')"
if [ "${shots:-0}" -ge 1 ]; then
  ok "实测截图 ${shots} 张在 docs/screenshots/"
else
  bad "docs/screenshots/ 里没有实测截图"
fi

# ---------------------------------------------------------------------------
step "结论"
# ---------------------------------------------------------------------------
AFTER_LEFTOVERS="$(runtime_leftovers)"
if [ -z "$AFTER_LEFTOVERS" ]; then
  ok "仓库树干净：跑前无残留，跑完仍无残留（缓存与运行期产物已随验收自动清除）"
else
  bad "仓库里有运行期残留（发布前须清掉）"
  printf '%s\n' "$AFTER_LEFTOVERS" | head -10
fi

if [ "$FAILED" -eq 0 ]; then
  printf '\n发布前验收通过：装依赖 → 全量回归 → 常驻受理台 → 竖切判定 → 残留自检，五步全绿。\n'
  exit 0
fi
printf '\n发布前验收未通过：请按上面标 ❌ 的步骤逐条修，修完重跑本脚本。\n'
exit 1
