#!/usr/bin/env bash
# 摘机检查修复回归驱动（无 Docker 环境：用真实 etcd 二进制拉起与 Compose 同构拓扑）。
#
#   轮次 1：场景 E（revision 独立性）→ 场景 A（完整流程 + 检查窗口交错写入 + 探针不覆盖演示值）
#   轮次 2：场景 F（检查期间一台留下节点读失败 → 保留旧成员；恢复后重新核验三台）
#
# 依赖：python3 可导入 fastapi/uvicorn/httpx/jinja2/pydantic（见 app/requirements.txt），
#       可用 PYTHON=/path/to/python 指定解释器。
set -euo pipefail

ROOT="$(cd "$(dirname "$0")" && pwd)"
PROJ="$(cd "$ROOT/.." && pwd)"
PYTHON="${PYTHON:-python3}"
RUN="$ROOT/.localrun"
WEB_LOG="$RUN/logs/web.log"
WEB_PID=""

cleanup() {
  [ -n "$WEB_PID" ] && kill "$WEB_PID" 2>/dev/null || true
  [ -n "${RUNNER_PID:-}" ] && kill "$RUNNER_PID" 2>/dev/null || true
  [ -n "${RELAY_PID:-}" ] && kill "$RELAY_PID" 2>/dev/null || true
  for p in "$RUN"/etcd1 "$RUN"/etcd2 "$RUN"/etcd3 "$RUN"/standby; do
    pkill -f -- "--data-dir $p" 2>/dev/null || true
  done
}
trap cleanup EXIT

start_web() {
  mkdir -p "$RUN/logs"
  ( cd "$PROJ/app" && "$PYTHON" -m uvicorn main:app --host 127.0.0.1 --port 8080 ) >>"$WEB_LOG" 2>&1 &
  WEB_PID=$!
  for i in $(seq 1 60); do
    curl -sS --max-time 2 http://127.0.0.1:8080/healthz >/dev/null 2>&1 && return 0
    sleep 1
  done
  echo "web 未在 60s 内就绪，日志："; tail -20 "$WEB_LOG"; exit 1
}

stop_web() { [ -n "$WEB_PID" ] && kill "$WEB_PID" 2>/dev/null || true; WEB_PID=""; sleep 2; }

wait_preload() {
  echo "等待预加载完成..."
  for i in $(seq 1 90); do
    n=$(curl -sS -X POST http://127.0.0.1:23791/v3/kv/range -H 'Content-Type: application/json' \
        -d '{"key":"L3N3YXAvcHJlbG9hZC9kb25l"}' | python3 -c 'import json,sys; print(len(json.load(sys.stdin).get("kvs",[])))' 2>/dev/null || echo 0)
    [ "$n" = "1" ] && return 0
    sleep 2
  done
  echo "预加载超时"; exit 1
}

setup_round() {
  bash "$ROOT/local_cluster.sh"
  set -a; . "$RUN/env.sh"; set +a
  export PRELOAD_KEYS=300
  export STANDBY_ENDPOINT=127.0.0.1:23794
  export STANDBY_PEER_URL=http://127.0.0.1:23804
  export TARGET_ENDPOINT=127.0.0.1:23793
  export CATCHUP_MIN_SECONDS="${CATCHUP_MIN_SECONDS:-15}"
}

# 备用机待命循环（跨两轮常驻；每轮 local_cluster.sh 会重置数据与控制目录）
setup_round
bash "$ROOT/standby_runner.sh" >>"$RUN/logs/standby-runner.log" 2>&1 &
RUNNER_PID=$!

ONLY="${1:-all}"

if [ "$ONLY" = "all" ] || [ "$ONLY" = "A" ] || [ "$ONLY" = "E" ]; then
  echo "######## 轮次 1：场景 E + 场景 A ########"
  start_web
  wait_preload
  "$PYTHON" "$ROOT/selftest.py" E
  "$PYTHON" "$ROOT/selftest.py" A
  stop_web
fi

if [ "$ONLY" = "all" ] || [ "$ONLY" = "F" ]; then
  echo "######## 轮次 2：场景 F（读失败保留旧成员，恢复后重新核验） ########"
  setup_round
  # web 到 etcd2 的客户端地址改经可开关转发器（tests/relay.py）：
  # cut 文件存在即模拟 web 到该节点的读失败，节点 raft 成员身份不受影响
  RELAY_CUT="$RUN/relay-cut"
  rm -f "$RELAY_CUT"
  "$PYTHON" "$ROOT/relay.py" 23992 127.0.0.1 23792 "$RELAY_CUT" >>"$RUN/logs/relay.log" 2>&1 &
  RELAY_PID=$!
  export ETCD_ENDPOINTS="127.0.0.1:23791,127.0.0.1:23992,127.0.0.1:23793"
  export RELAY_CUT_FILE="$RELAY_CUT"
  start_web
  wait_preload
  "$PYTHON" "$ROOT/selftest.py" F
  stop_web
  kill "$RELAY_PID" 2>/dev/null || true
  RELAY_PID=""
fi

echo "######## 回归全部通过 ########"
