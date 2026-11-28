#!/usr/bin/env bash
# 本地测试用：模拟 docker-compose 中 etcd-standby 容器的 entrypoint 行为。
# 轮询 control/start-etcd-standby 标志；出现后按标志旁的 .conf 以 existing 方式
# 加入集群（learner 身份由 member add --learner 决定，进程侧只负责引导）。
# 轮询到 stop 标志则终止 etcd 进程。
set -euo pipefail

ROOT="$(cd "$(dirname "$0")" && pwd)"
RUN="$ROOT/.localrun"
if [ -z "${ETCD_BIN:-}" ]; then
  for cand in "$ROOT/../../bin/etcd-v3.5.15-linux-amd64/etcd" \
              "$ROOT/../bin/etcd-v3.5.15-linux-amd64/etcd" \
              "$(command -v etcd 2>/dev/null)"; do
    if [ -n "$cand" ] && [ -x "$cand" ]; then ETCD_BIN="$cand"; break; fi
  done
fi
[ -n "${ETCD_BIN:-}" ] && [ -x "$ETCD_BIN" ] || { echo "etcd binary not found, set ETCD_BIN"; exit 1; }
CONTROL="$RUN/control"
START="$CONTROL/start-etcd-standby"
STOP="$CONTROL/stop-etcd-standby"
PIDFILE="$RUN/standby/etcd.pid"

stop_etcd() {
  [ -f "$PIDFILE" ] || return 0
  kill -TERM "$(cat "$PIDFILE")" 2>/dev/null || true
  rm -f "$PIDFILE"
}

while true; do
  if [ -f "$STOP" ]; then
    echo "[standby-runner] stop flag, exiting etcd"
    stop_etcd
    sleep 2
    continue
  fi

  if [ -f "$START" ] && [ ! -f "$PIDFILE" ]; then
    # shellcheck disable=SC1091
    . "$START.conf"
    echo "[standby-runner] joining cluster: $JOIN_CLUSTER"
    # 本地测试把 conf 里的 docker 主机名端口改写为 127.0.0.1 端口
    JOIN_CLUSTER_LOCAL="$(echo "$JOIN_CLUSTER" \
      | sed -e 's#etcd1:2380#127.0.0.1:23801#g' \
            -e 's#etcd2:2380#127.0.0.1:23802#g' \
            -e 's#etcd3:2380#127.0.0.1:23803#g' \
            -e 's#etcd-standby:2380#127.0.0.1:23804#g')"
    "$ETCD_BIN" --name etcd-standby --data-dir "$RUN/standby" \
      --listen-client-urls "http://127.0.0.1:23794" \
      --advertise-client-urls "http://127.0.0.1:23794" \
      --listen-peer-urls "http://127.0.0.1:23804" \
      --initial-advertise-peer-urls "http://127.0.0.1:23804" \
      --initial-cluster "$JOIN_CLUSTER_LOCAL" \
      --initial-cluster-state existing \
      > "$RUN/logs/standby.log" 2>&1 &
    echo $! > "$PIDFILE"
    echo "[standby-runner] etcd started pid=$(cat "$PIDFILE")"
  fi
  sleep 2
done
