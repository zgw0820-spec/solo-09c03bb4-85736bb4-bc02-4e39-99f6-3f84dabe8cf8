#!/bin/sh
# etcd 节点通用入口（容器内运行，镜像是 quay.io/coreos/etcd:v3.5.15，自带 etcd 二进制）
#
# 行为：
#   1. 初始三个投票节点（NODE_ID=1/2/3）：以 new 集群直接启动
#   2. 备用机（NODE_ID=4）：启动后空转，等待 /control/start-etcd-standby 标志才启动 etcd
#   3. 任何节点发现 /control/stop-<name> 标志：停止 etcd 进程（模拟旧机下线摘盘）
#
# 备用机以 learner 加入所需的 --initial-cluster 由 web 服务在生成
# start 标志时写入 /control/start-<name>.conf（KEY=VALUE 行，source 使用）。

set -u

NODE_NAME="${NODE_NAME:?NODE_NAME required}"
NODE_ID="${NODE_ID:?NODE_ID required}"
DATA_DIR="/etcd-data"
CONTROL="/control"
mkdir -p "$DATA_DIR" "$CONTROL"

START_FLAG="$CONTROL/start-$NODE_NAME"
STOP_FLAG="$CONTROL/stop-$NODE_NAME"
CONF_FILE="$CONTROL/start-$NODE_NAME.conf"

log() { echo "[entrypoint $NODE_NAME] $*"; }

# 初始集群（仅 etcd1/2/3 使用）
INITIAL_CLUSTER="etcd1=http://etcd1:2380,etcd2=http://etcd2:2380,etcd3=http://etcd3:2380"

ETCD_PID=""

start_etcd() {
  JOIN_CLUSTER=""
  LEARNER=0
  if [ -f "$CONF_FILE" ]; then
    log "loading join config $CONF_FILE"
    # shellcheck disable=SC1090
    . "$CONF_FILE"   # 提供 JOIN_CLUSTER / LEARNER 变量
  fi

  if [ "$JOIN_CLUSTER" != "" ]; then
    # member add 已在 web 侧完成，这里用 existing 引导（learner 身份在集群侧登记）
    EXTRA_ARGS="--initial-cluster $JOIN_CLUSTER --initial-cluster-state existing"
  else
    EXTRA_ARGS="--initial-cluster $INITIAL_CLUSTER --initial-cluster-state new"
  fi

  # 慢盘画像：调大 heartbeat/election，使慢盘节点在压力下更容易出现选举抖动，
  # 真实慢盘场景应配合磁盘 fsync 限速；这里保持可在任意环境启动。
  if [ "${SLOW_DISK:-0}" = "1" ]; then
    log "slow-disk profile enabled (raised heartbeat/election timings)"
    SLOW_ARGS="--heartbeat-interval=500 --election-timeout=5000"
  else
    SLOW_ARGS=""
  fi

  # shellcheck disable=SC2086
  etcd \
    --name "$NODE_NAME" \
    --data-dir "$DATA_DIR" \
    --advertise-client-urls "http://$NODE_NAME:2379" \
    --listen-client-urls "http://0.0.0.0:2379" \
    --initial-advertise-peer-urls "http://$NODE_NAME:2380" \
    --listen-peer-urls "http://0.0.0.0:2380" \
    $EXTRA_ARGS $SLOW_ARGS &
  ETCD_PID=$!
  log "etcd started pid=$ETCD_PID"
}

# 初始投票节点直接启动；备用机等 start 标志
if [ "$NODE_ID" != "4" ]; then
  start_etcd
fi

# 控制循环：处理 start/stop 标志
while true; do
  sleep 2

  if [ -f "$STOP_FLAG" ]; then
    if [ -n "$ETCD_PID" ] && kill -0 "$ETCD_PID" 2>/dev/null; then
      log "stop flag detected, stopping etcd (member removed / disk replaced)"
      kill -TERM "$ETCD_PID"
      wait "$ETCD_PID" 2>/dev/null
      log "etcd stopped"
    fi
    ETCD_PID=""
    # 停机后保持容器存活，避免 restart 策略反复拉起
    continue
  fi

  if [ -z "$ETCD_PID" ] || ! kill -0 "$ETCD_PID" 2>/dev/null; then
    ETCD_PID=""
    if [ "$NODE_ID" = "4" ] && [ ! -f "$START_FLAG" ]; then
      continue   # 备用机继续待命
    fi
    if [ -f "$START_FLAG" ] || [ "$NODE_ID" != "4" ]; then
      start_etcd
    fi
  fi
done
