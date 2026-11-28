# etcd 不停写换机面板（FastAPI + Docker Compose）

> 实现细节、真实 etcd 三节点实测数据与未完成项见 [TEST_REPORT.md](./TEST_REPORT.md)。

机房场景：三节点 etcd 集群中一台节点磁盘变慢，需要在**业务持续写入**的情况下，
用一台备用机替换该慢盘节点。本项目用 Docker Compose 拉起**真实的三节点 etcd v3.5.15
集群 + 一台备用机**，值班员通过网页发起/观察换机全程。

## 换机流程（状态机）

```
IDLE
 └─ 发起换机
    ├─ 1. ADD_LEARNER        member add --learner 备用机，并点亮备用机启动标志
    ├─ 2. WAIT_CATCHUP       备用机以 learner(非投票) 加入，观察 raft 索引追平 leader
    ├─ 3. PROMOTE            追平后 member promote 为投票成员
    ├─ 4. LINEARIZABLE_CHECK 在留下的三台节点分别做线性一致读（默认 Range，经 Raft 共识）
    ├─ 5. REMOVE_OLD         三台各自读回本轮探针值后，才摘除旧慢盘成员
    └─ DONE
```

关键安全性质：

- **learner 不参与投票**，追赶期间集群法定人数仍由原三台保证，业务可持续读写。
- **线性一致读不过不摘旧节点**：阶段 4 失败只会重试，流程不会进入摘除。
- **探针与演示键隔离**：检查探针写专用键 `/swap/lincheck/probe`（值带轮次唯一），
  不碰网页演示键 `/swap/demo/key`；判定只看每台留下节点是否线性一致读回本轮
  探针值，其他键写入引起的全库 revision 变化不影响判定。
- **断点续做**：每一步回执原子落盘（`/data/swap-state.json`，tmp+rename）。
  每轮先探测集群**实际成员状态**再决定动作：
  - 变更已生效（成员已存在 / 已是 voter / 旧成员已不在）→ 记为完成并跳过；
  - 变更确认未生效 → 重新发起（member add/promote/remove 均按幂等探测处理）；
  - 查不清（所有端点不可达、本地记录与集群状态矛盾、回执文件损坏）→
    阶段置 `PAUSED`，页面显示待确认原因，人工核对后点“确认恢复”重新对账。

## 目录结构

```
docker-compose.yml          四节点 etcd + web 编排
etcd-entrypoint/run.sh      etcd 容器入口：start/stop 标志文件控制进程启停
app/
  main.py                   FastAPI 路由 + 页面
  orchestrator.py           换机状态机、对账、断点续做、线性一致读校验
  etcd_client.py            etcd v3 gRPC-JSON 网关异步客户端（不依赖 etcdctl）
  templates/index.html      值班员面板（轮询 /api/state，2s）
tests/
  local_cluster.sh          无 Docker 时用真实 etcd 二进制拉起同构三节点
  standby_runner.sh         本地测试用的备用机启停循环（等价 Compose entrypoint）
  relay.py                  可开关 TCP 转发器（场景 F 模拟单节点读失败）
  run_regression.sh         一键回归：场景 E+A（轮次 1）、场景 F（轮次 2）
  selftest.py               端到端自测驱动
```

## 用 Docker Compose 运行

```bash
docker compose up -d --build
# 打开 http://localhost:8080
#   端口：etcd1=23791 etcd2=23792 etcd3=23793(预设慢盘节点) standby=23794 web=8080
```

页面操作：

1. 顶部确认“预设摘除节点：etcd3”；
2. 点**发起换机**，观察成员表中备用机先以 `learner` 出现、raft index 逐步追平；
3. 追赶期间随时点**写入演示键**，并任选节点“读回”（默认线性一致读）；
4. 备用机自动晋升为 `voter`，页面展示三台留下节点的线性一致读结果；
5. 全部通过后旧成员 etcd3 被摘除，其容器内 etcd 进程收到 stop 标志退出。

控制方式说明：web 容器不挂载 docker socket，而是通过共享卷 `etcd-control`
中的标志文件（`start-etcd-standby` / `stop-etcd3` 及配套 `.conf`）控制节点进程，
备用机/旧机容器内的 `run.sh` 每 2s 轮询标志。

## 本地无 Docker 实测（开发机）

```bash
bash tests/local_cluster.sh                 # 拉起 etcd1/2/3
bash tests/standby_runner.sh &              # 备用机待命
set -a; . tests/.localrun/env.sh; set +a
STANDBY_ENDPOINT=127.0.0.1:23794 \
STANDBY_PEER_URL=http://127.0.0.1:23804 \
TARGET_ENDPOINT=127.0.0.1:23793 \
  python3 -m uvicorn main:app --host 127.0.0.1 --port 8080   # 在 app/ 下
python3 tests/selftest.py A                 # 完整流程
```

也可以一条命令跑完整回归（两轮全新集群：场景 E+A、场景 F）：

```bash
bash tests/run_regression.sh        # 或单独跑某一轮：run_regression.sh A|F
```

## 环境变量（web 服务）

| 变量 | 默认值 | 说明 |
|---|---|---|
| `ETCD_ENDPOINTS` | etcd1:2379,etcd2:2379,etcd3:2379 | 初始投票节点 |
| `STANDBY_NAME` | etcd-standby | 备用机成员名 |
| `TARGET_NODE` | etcd3 | 预设要摘除的慢盘节点 |
| `CATCHUP_MIN_SECONDS` | 20 | 追赶观察最小窗口（实际仍以索引追平为准） |
| `STATE_FILE` | /data/swap-state.json | 回执状态文件 |
| `CONTROL_DIR` | /control | 节点启停标志目录 |
| `PRELOAD_KEYS` | 2000 | 预置演示键数量（让追赶差距可见） |
| `STANDBY_ENDPOINT` / `STANDBY_PEER_URL` / `TARGET_ENDPOINT` | 服务名推导 | 仅本地裸机测试覆盖用 |
