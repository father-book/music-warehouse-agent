#!/usr/bin/env bash
# =============================================================================
# 一键回归门禁
#
#   bash eval/ci.sh            # 全量：环境 → 自测 → 护栏 → 语义层 → 评测 → 门禁
#   bash eval/ci.sh --quick    # 只跑零 LLM 用例（需 Doris + PG，提交前用）
#   bash eval/ci.sh --offline  # 零外部依赖：不需 Doris / PG / Redis / API key
#   bash eval/ci.sh --update   # 把本次评测结果定为新基线（只在确认变更是预期时用）
#
# 退出码：0 = 全部通过；1 = 有失败或门禁不通过；2 = 环境问题（连不上集群等）
#
# 关键离线自测集中在顶层 tests/（与 src/ 平级），覆盖混沌降级、ETL 全量审批、
# 网关、密钥、审计五条治理护城河；--offline 跑其中不需 PG 的三套。
# =============================================================================
set -u

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT" || exit 2
if [ -z "${PY:-}" ]; then
  if [ -x "code/agent/venv/Scripts/python.exe" ]; then
    PY="code/agent/venv/Scripts/python.exe"
  else
    PY="python"
  fi
fi
# 转成绝对路径：护栏用例会在 agent/guards 子目录里执行，相对路径会失效
if [ -f "$PY" ]; then
  PY="$(cd "$(dirname "$PY")" && pwd)/$(basename "$PY")"
fi

MODE="full"
UPDATE=""
for a in "$@"; do
  case "$a" in
    --quick)   MODE="quick" ;;
    --offline) MODE="offline" ;;
    --update)  UPDATE="--update-baseline" ;;
    *) echo "未知参数：$a"; exit 2 ;;
  esac
done

FAILED=0
step() { printf "\n\033[1m▶ %s\033[0m\n" "$1"; }
ok()   { printf "  \033[32m✓ %s\033[0m\n" "$1"; }
bad()  { printf "  \033[31m✗ %s\033[0m\n" "$1"; FAILED=1; }

# ---- 0. 环境 ----------------------------------------------------------------
if [ "$MODE" != "offline" ]; then
  step "环境自检"
  if "$PY" -c "
import sys; sys.path.insert(0,'code'); sys.path.insert(0,'code/agent/src')
from agent.runtime import db
r = db.run_sql('SELECT 1')
sys.exit(0 if not r.get('error') else 1)
" 2>/dev/null; then
    ok "Doris 可连接"
  else
    bad "Doris 不可连接（163:9030），后续步骤会大量失败——先起集群"
    exit 2
  fi

  if "$PY" -c "
import sys; sys.path.insert(0,'code'); sys.path.insert(0,'code/agent/src')
from agent.runtime import conf
from governance import store
store.connect(conf.load_config()).close()
" 2>/dev/null; then
    ok "治理库可连接"
  else
    bad "PostgreSQL 治理库不可连接（55432）"
    exit 2
  fi
else
  step "环境自检"
  ok "offline 模式：不检查 Doris / PG / Redis / API key"
fi

# ---- 1. 关键自测 -------------------------------------------------------------
step "关键离线自测（tests/）"
_SELFTESTS="selftest_chaos_model_down selftest_etl_approval selftest_vault"
if [ "$MODE" != "offline" ]; then
  _SELFTESTS="$_SELFTESTS selftest_gateway selftest_audit"
fi
for _t in $_SELFTESTS; do
  if "$PY" "tests/$_t.py" >"/tmp/ci_$_t.log" 2>&1; then
    ok "$_t：$(tail -1 "/tmp/ci_$_t.log" | tr -d '\r')"
  else
    bad "$_t 失败，详见 /tmp/ci_$_t.log"
    grep -E "✗|失败|FAIL|Traceback" "/tmp/ci_$_t.log" | head -6
  fi
done

# ---- 2. 护栏与语义层 ---------------------------------------------------------
step "护栏回归（agent/guards/test_cases.sh）"
if (cd agent/guards && PY="$PY" bash test_cases.sh >/tmp/ci_guard.log 2>&1); then
  ok "$(grep -E '全部 .* 条用例符合预期' /tmp/ci_guard.log | tail -1)"
else
  bad "护栏用例失败，详见 /tmp/ci_guard.log"
  grep -E "FAIL|ERR" /tmp/ci_guard.log | head -10
fi

step "语义层一致性"
if "$PY" agent/semantic/sem_check.py >/tmp/ci_sem.log 2>&1; then
  ok "$(tail -1 /tmp/ci_sem.log)"
else
  bad "sem_check 失败，详见 /tmp/ci_sem.log"
  tail -5 /tmp/ci_sem.log
fi

step "覆盖矩阵"
if "$PY" eval/matrix.py --strict --json eval/matrix.json >/tmp/ci_matrix.log 2>&1; then
  ok "$(grep -E '格达标' /tmp/ci_matrix.log | tail -1 | sed 's/^ *//')"
else
  bad "覆盖矩阵有缺口"
  sed -n '/缺口/,$p' /tmp/ci_matrix.log | head -12
fi

step "答案层判据"
if "$PY" eval/selftest_answer.py >/tmp/ci_ans.log 2>&1; then
  ok "$(tail -1 /tmp/ci_ans.log)"
else
  bad "selftest_answer 失败，详见 /tmp/ci_ans.log"
  grep -E "^  ✗" /tmp/ci_ans.log | head -6
fi

# ---- 3. 评测与门禁 -----------------------------------------------------------
if [ "$MODE" != "offline" ]; then
  step "评测（$MODE）"
  EVAL_ARGS=(--json eval/last.json)
  QUICK_ARGS=(--quick --json eval/last_quick.json --md eval/report_quick.md)
  if [ "$MODE" = "full" ]; then
    if "$PY" eval/run.py "${EVAL_ARGS[@]}" >/tmp/ci_eval.log 2>&1; then
      ok "$(grep -E '^[0-9]+/[0-9]+ 通过' /tmp/ci_eval.log | tail -1)"
    else
      bad "评测有失败用例，详见 /tmp/ci_eval.log"
      grep -E "^  - " /tmp/ci_eval.log | head -8
    fi
  else
    if "$PY" eval/run.py "${QUICK_ARGS[@]}" >/tmp/ci_eval.log 2>&1; then
      ok "$(grep -E '^[0-9]+/[0-9]+ 通过' /tmp/ci_eval.log | tail -1)"
    else
      bad "零 LLM 用例有失败，详见 /tmp/ci_eval.log"
    fi
  fi

  step "门禁比对"
  if [ "$MODE" = "full" ]; then
    if "$PY" eval/gate.py $UPDATE > /tmp/ci_gate.log 2>&1; then
      ok "$(tail -1 /tmp/ci_gate.log)"
      sed -n '/改善/,$p' /tmp/ci_gate.log | head -12
    else
      bad "门禁不通过"
      sed -n '/门禁/,$p' /tmp/ci_gate.log | head -25
    fi
  else
    echo "  跳过（quick 模式不做门禁，避免用不完整结果覆盖基线）"
  fi

  if "$PY" eval/history.py --html >/tmp/ci_hist.log 2>&1; then
    echo "$(tail -1 /tmp/ci_hist.log)"
  fi
else
  step "评测与门禁"
  echo "  跳过（offline 模式不连数仓、不调模型）"
fi

printf "\n"
if [ "$FAILED" -eq 0 ]; then
  printf "\033[32m全部通过\033[0m\n"
else
  printf "\033[31m有失败项，见 /tmp/ci_*.log\033[0m\n"
fi
exit "$FAILED"
