#!/usr/bin/env bash
# 本地实测：在没有 Docker 的环境用真实 etcd 二进制拉起与 docker-compose 同构的
# 四节点布局（etcd1/etcd2/etcd3 投票集群 + etcd-standby 待命）。
# 节点行为由 app/etcd-entrypoint/run.sh 的同样逻辑控制（start/stop 标志文件）。
set -euo pipefail

ROOT="$(cd "$(dirname "$0")" && pwd)"
RUN="$ROOT/.localrun"
# 依次查找：环境变量 > 项目旁的 ../../bin > 项目内 bin > PATH
if [ -z "${ETCD_BIN:-}" ]; then
  for cand in "$ROOT/../../bin/etcd-v3.5.15-linux-amd64/etcd" \
              "$ROOT/../bin/etcd-v3.5.15-linux-amd64/etcd" \
              "$(command -v etcd 2>/dev/null)"; do
    if [ -n "$cand" ] && [ -x "$cand" ]; then ETCD_BIN="$cand"; break; fi
  done
fi
[ -n "${ETCD_BIN:-}" ] && [ -x "$ETCD_BIN" ] || { echo "etcd binary not found, set ETCD_BIN"; exit 1; }
echo "using $ETCD_BIN"

mkdir -p "$RUN"

# 先清掉上次实测残留的 etcd 进程（--data-dir 即各节点目录），并等其真正退出：
# 优雅停机可能耗时数秒（要做快照），旧进程没死透就删目录/起新进程会导致
# 新节点报 "member has already been bootstrapped"。
for p in "$RUN"/etcd1 "$RUN"/etcd2 "$RUN"/etcd3 "$RUN"/standby; do
  pkill -f -- "--data-dir $p" 2>/dev/null || true
done
for i in $(seq 1 20); do
  pgrep -f -- "--data-dir $RUN/" >/dev/null 2>&1 || break
  sleep 1
done
pkill -9 -f -- "--data-dir $RUN/" 2>/dev/null || true

rm -rf "$RUN"/etcd1 "$RUN"/etcd2 "$RUN"/etcd3 "$RUN"/standby "$RUN"/data "$RUN"/control
for n in etcd1 etcd2 etcd3 standby; do mkdir -p "$RUN/$n" "$RUN/logs"; done
mkdir -p "$RUN/control"

start_initial() {
  local name=$1
  local port_c=$2
  local port_p=$3
  local data="$RUN/$name"
  "$ETCD_BIN" --name "$name" --data-dir "$data" \
    --listen-client-urls "http://127.0.0.1:$port_c" \
    --advertise-client-urls "http://127.0.0.1:$port_c" \
    --listen-peer-urls "http://127.0.0.1:$port_p" \
    --initial-advertise-peer-urls "http://127.0.0.1:$port_p" \
    --initial-cluster "etcd1=http://127.0.0.1:23801,etcd2=http://127.0.0.1:23802,etcd3=http://127.0.0.1:23803" \
    --initial-cluster-state new \
    > "$RUN/logs/$name.log" 2>&1 &
  echo $! > "$RUN/$name.pid"
}

start_initial etcd1 23791 23801
start_initial etcd2 23792 23802
start_initial etcd3 23793 23803

echo "waiting for cluster healthy..."
healthy=0
for i in $(seq 1 30); do
  if curl -sS http://127.0.0.1:23791/health 2>/dev/null | grep -q true; then healthy=1; break; fi
  sleep 1
done
[ "$healthy" = "1" ] || { echo "cluster failed to become healthy in 30s"; exit 1; }
curl -sS http://127.0.0.1:23791/health; echo

cat > "$RUN/env.sh" <<EOF
export ETCD_BIN="$ETCD_BIN"
export ETCD_ENDPOINTS="127.0.0.1:23791,127.0.0.1:23792,127.0.0.1:23793"
export STANDBY_NAME="etcd-standby"
export TARGET_NODE="etcd3"
export CATCHUP_MIN_SECONDS="${CATCHUP_MIN_SECONDS:-20}"
export STATE_FILE="$RUN/data/swap-state.json"
export CONTROL_DIR="$RUN/control"
export PRELOAD_KEYS="${PRELOAD_KEYS:-2000}"
export STANDBY_CLIENT="127.0.0.1:23794"
export STANDBY_PEER="127.0.0.1:23804"
export RUN_DIR="$RUN"
EOF
echo "env written to $RUN/env.sh"
