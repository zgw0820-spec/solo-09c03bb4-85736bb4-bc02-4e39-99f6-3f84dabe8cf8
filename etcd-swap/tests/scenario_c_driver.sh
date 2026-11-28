#!/usr/bin/env bash
# 场景 C 驱动：备用机仍在追赶（WAIT_CATCHUP）时重启 web。
#   MODE=keep  保留回执文件重启（验证从落盘阶段续做，不重复 member add/promote）
#   MODE=lost  删掉回执文件重启（验证 _reconcile_idle 按实际成员状态重建到追赶阶段）
# 前置：tests/local_cluster.sh 的三节点 + tests/standby_runner.sh 已在运行，8080 空闲。
set -euo pipefail

ROOT="$(cd "$(dirname "$0")" && pwd)"
MODE="${1:-keep}"
STATE="$ROOT/.localrun/data/swap-state.json"
WEB_LOG="$ROOT/.localrun/logs/web-c.log"

cd "$ROOT/.."
set -a; . "$ROOT/.localrun/env.sh"; set +a
export PRELOAD_KEYS=300
export STANDBY_ENDPOINT=127.0.0.1:23794
export STANDBY_PEER_URL=http://127.0.0.1:23804
export TARGET_ENDPOINT=127.0.0.1:23793
export CATCHUP_MIN_SECONDS=20

start_web() {
  ( cd app && python3 -m uvicorn main:app --host 127.0.0.1 --port 8080 ) >"$WEB_LOG" 2>&1 &
  echo $! > "$ROOT/.localrun/web.pid"
  until curl -sS --max-time 2 http://127.0.0.1:8080/healthz >/dev/null 2>&1; do sleep 1; done
}
stop_web() { kill "$(cat "$ROOT/.localrun/web.pid")" 2>/dev/null || true; sleep 2; }

start_web
echo "[C-$MODE] web 已启动，等待预加载"
until [ "$(curl -sS -X POST http://127.0.0.1:23791/v3/kv/range -H 'Content-Type: application/json' -d '{"key":"L3N3YXAvcHJlbG9hZC9kb25l"}' | python3 -c 'import json,sys; print(len(json.load(sys.stdin).get("kvs",[])))')" = "1" ]; do sleep 2; done

curl -sS -X POST http://127.0.0.1:8080/api/start -H 'Content-Type: application/json' -d '{"confirm":true}' >/dev/null
echo "[C-$MODE] 已发起换机，等待进入 WAIT_CATCHUP"
for i in $(seq 1 30); do
  phase=$(curl -sS http://127.0.0.1:8080/api/state | python3 -c 'import json,sys; print(json.load(sys.stdin)["phase"])')
  [ "$phase" = "WAIT_CATCHUP" ] && break
  sleep 1
done
[ "$phase" = "WAIT_CATCHUP" ] || { echo "未进入 WAIT_CATCHUP（实际 $phase）"; exit 1; }

# 确认备用机当前确为 learner（仍在追赶）；成员名可能延迟上报，轮询等待
role=""
for i in $(seq 1 30); do
  role=$(curl -sS http://127.0.0.1:8080/api/state | python3 -c '
import json,sys
d=json.load(sys.stdin)
m=[x for x in d["members"] if x["name"]=="etcd-standby"]
print(m[0]["is_learner"] if m else "MISSING")')
  [ "$role" != "MISSING" ] && break
  sleep 1
done
echo "[C-$MODE] 追赶中备用机 is_learner=$role"
[ "$role" = "True" ] || { echo "备用机未处于 learner 状态（实际 $role），窗口错过"; exit 1; }

# 记录重启前的成员 ID 集合，重启后比对，确认没有重复 add
before=$(curl -sS -X POST http://127.0.0.1:23791/v3/cluster/member/list -H 'Content-Type: application/json' -d '{}' | python3 -c 'import json,sys; print(sorted(m["ID"] for m in json.load(sys.stdin)["members"]))')
echo "[C-$MODE] 重启前成员 ID: $before"

stop_web
if [ "$MODE" = "lost" ]; then
  rm -f "$STATE"
  echo "[C-lost] 回执文件已删除"
fi

start_web
echo "[C-$MODE] web 重启完成，观察续做"
sleep 6
state=$(curl -sS http://127.0.0.1:8080/api/state)
echo "$state" | python3 -c '
import json,sys
d=json.load(sys.stdin)
print("重启后 phase =", d["phase"])
for s in d["steps"]: print("  ", s["name"], s["status"], s["detail"][:80])
'
after=$(curl -sS -X POST http://127.0.0.1:23791/v3/cluster/member/list -H 'Content-Type: application/json' -d '{}' | python3 -c 'import json,sys; print(sorted(m["ID"] for m in json.load(sys.stdin)["members"]))')
echo "[C-$MODE] 重启后成员 ID: $after"
[ "$before" = "$after" ] || { echo "成员集合发生变化，疑似重复变更"; exit 1; }

# 等待走到 DONE，中途不应出现 PAUSED
for i in $(seq 1 90); do
  phase=$(curl -sS http://127.0.0.1:8080/api/state | python3 -c 'import json,sys; print(json.load(sys.stdin)["phase"])')
  echo "  tick $i phase=$phase"
  [ "$phase" = "PAUSED" ] && { echo "异常暂停"; exit 1; }
  [ "$phase" = "DONE" ] && break
  sleep 2
done
[ "$phase" = "DONE" ] || { echo "未在时限内完成: $phase"; exit 1; }

final=$(curl -sS -X POST http://127.0.0.1:23791/v3/cluster/member/list -H 'Content-Type: application/json' -d '{}' | python3 -c 'import json,sys; print(sorted(m["name"] for m in json.load(sys.stdin)["members"]))')
echo "[C-$MODE] 最终成员: $final"
[ "$final" = "['etcd-standby', 'etcd1', 'etcd2']" ] || { echo "最终成员不符合预期: $final"; exit 1; }
echo "[C-$MODE] 通过"
