#!/usr/bin/env bash
# 重启初始三节点 etcd（保留数据目录，模拟故障节点进程被重新拉起）。
# etcd 数据目录已有元数据时，--initial-cluster-state new 会被忽略并沿用既有集群信息。
set -euo pipefail
ROOT="$(cd "$(dirname "$0")" && pwd)"
RUN="$ROOT/.localrun"
if [ -z "${ETCD_BIN:-}" ]; then
  for cand in "$ROOT/../../bin/etcd-v3.5.15-linux-amd64/etcd" \
              "$ROOT/../bin/etcd-v3.5.15-linux-amd64/etcd"; do
    [ -x "$cand" ] && ETCD_BIN="$cand" && break
  done
fi
[ -n "${ETCD_BIN:-}" ] || { echo "etcd binary not found"; exit 1; }

start_node() {
  local name=$1 port_c=$2 port_p=$3
  "$ETCD_BIN" --name "$name" --data-dir "$RUN/$name" \
    --listen-client-urls "http://127.0.0.1:$port_c" \
    --advertise-client-urls "http://127.0.0.1:$port_c" \
    --listen-peer-urls "http://127.0.0.1:$port_p" \
    --initial-advertise-peer-urls "http://127.0.0.1:$port_p" \
    --initial-cluster "etcd1=http://127.0.0.1:23801,etcd2=http://127.0.0.1:23802,etcd3=http://127.0.0.1:23803" \
    --initial-cluster-state new \
    > "$RUN/logs/$name.log" 2>&1 &
}
mkdir -p "$RUN/logs"
start_node etcd1 23791 23801
start_node etcd2 23792 23802
start_node etcd3 23793 23803
for i in $(seq 1 30); do
  curl -sS --max-time 2 http://127.0.0.1:23791/health 2>/dev/null | grep -q true && break
  sleep 1
done
curl -sS http://127.0.0.1:23791/health; echo
