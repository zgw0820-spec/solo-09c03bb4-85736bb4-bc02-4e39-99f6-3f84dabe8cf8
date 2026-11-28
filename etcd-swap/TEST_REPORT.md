# 实现说明与实测报告

## 一、实现要点

### 1. 拓扑与进程控制
- `docker-compose.yml` 起 5 个容器：etcd1/etcd2/etcd3（真实 etcd v3.5.15 三节点投票集群，
  etcd3 带 `SLOW_DISK=1` 画像，预设摘除）+ etcd-standby（备用机，启动后空转待命）+ web。
- web 不挂载 docker socket，通过共享卷 `etcd-control` 的标志文件控制节点：
  - `start-etcd-standby[.conf]`：备用机 entrypoint 轮询到后以 `--initial-cluster-state existing` 引导启动；
  - `stop-etcd3`：旧节点 entrypoint 轮询到后给 etcd 发 SIGTERM，容器保持存活。
- 备用机加入方式：先 `member add --learner`（gRPC-JSON `cluster/member/add`，`isLearner=true`），
  再点亮启动标志。learner 不参与投票，追赶期间法定人数仍由原三台保证。

### 2. 状态机（app/orchestrator.py）
`IDLE → ADD_LEARNER → WAIT_CATCHUP → PROMOTE → LINEARIZABLE_CHECK → REMOVE_OLD → DONE`，
异常态 `PAUSED`。

- 追赶判定：对比 leader 与备用机 `maintenance/status` 的 `raftIndex`（按 member ID 精确定位
  leader，差距取绝对值，容忍 learner 自身 NoOp 索引略高），差距 ≤5 且观察窗口
  （`CATCHUP_MIN_SECONDS`）到期才晋升。
- 线性一致读：晋升后、摘除前，先写带毫秒时间戳的探针，再对**留下的三台**（etcd1/etcd2/备用机）
  分别发**不带 serializable 的默认 Range**（经 Raft 共识的线性一致读）。三台必须读到同一探针值、
  同一 revision 才进入摘除；任一失败只重试，绝不摘除旧成员。
- 回执：每步状态 tmp+rename 原子落盘到 `STATE_FILE`。

### 3. 断点续做与对账（核心需求）
- 每轮动作前先查集群**实际成员列表**再决策：
  - 备用机已在 → 跳过 member add；已是 voter → 跳过 promote；旧成员已不在 → 跳过 remove；
  - member add 后备用机尚未启动时列表里 name 为空：按已登记的成员 ID / peerURL 匹配，
    且连续 3 轮查不到才判定真消失，避免误暂停；
  - 记录与集群矛盾、所有端点不可达、回执 JSON 损坏 → `PAUSED`，页面显示待确认原因，
    人工核对后调 `/api/resume` 重新对账。
- 无回执（文件丢失或 `/api/reset`）时，`_reconcile_idle()` 仅凭集群实际成员状态重建进度：
  learner 在→追赶阶段；voter 在→线性一致读阶段；旧成员已不在且备用机在→DONE。

## 二、实测结果（真实 etcd v3.5.15 三节点 + 备用机，裸机等价拓扑）

本环境无 Docker 守护进程，无法执行 `docker compose up`；改用项目下载的官方 etcd v3.5.15
二进制，由 `tests/local_cluster.sh` + `tests/standby_runner.sh` 拉起与 Compose **同构**的
三节点 + 备用机（同样的 start/stop 标志控制、同样的 existing 引导），web 以 uvicorn 直跑。

### 场景 A：完整换机 + 追赶期间持续写（最终干净回归）
- 追赶窗口内演示键写入 **11 次**，对三个初始节点线性一致读回校验成功 **33 次**；
- 阶段记录：learner 加入 → 追平（leader/learner raftIndex 均 322，gap=0，窗口 16s/15s）
  → 晋升 → 线性一致读（首检遇瞬时抖动 failed，自动重试后通过）→ 摘除 → DONE；
- 线性一致读：etcd1/etcd2/备用机三节点同探针值、同 revision=316，全部 ok；
- 独立向三个存活节点查 member/list：成员均为 etcd1、etcd2、etcd-standby（全 voter），etcd3 已摘除；
- `stop-etcd3` 标志落盘，etcd3 进程退出，23793 端口不可达。

### 场景 B：变更已生效却丢了回执
- 流程 DONE 后删除 `swap-state.json` 并重启 web；
- 重启后 `_reconcile_idle()` 对账：旧成员不在、备用机为 voter → 直接重建为 **DONE**；
- 成员集合重启前后一致，未产生任何重复 add/promote/remove。

### 场景 C：备用机仍在追赶（WAIT_CATCHUP，is_learner=True）时重启 web
- **keep 模式**（保留回执）：重启后 phase 仍为 WAIT_CATCHUP，成员 ID 集合重启前后完全一致，
  无重复变更，继续推进到 DONE，全程未 PAUSED；
- **lost 模式**（连回执一起删）：重启后仅凭集群状态重建回 WAIT_CATCHUP（learner 已在→跳过
  重复添加），成员 ID 集合不变，继续推进到 DONE。

### 暂停（查不清）验证
- 回执文件写入损坏 JSON：web 启动即 **PAUSED**，页面提示“状态文件无法解析…”，
  此时发起换机被拒绝；`/api/resume` 后按集群实际状态对账续做；
- 进行中（手写 ADD_LEARNER 回执）停掉全部 etcd：web 三轮探测后 **PAUSED**，
  原因列明三个端点的连接失败，未做任何猜测性变更。

## 三、未完成项 / 局限

1. **未实际执行 `docker compose up`**：本环境无 Docker 守护进程。Compose/Dockerfile 仅做了
   YAML 与语法校验，镜像拉取构建未跑；核心流程已在同构的真实 etcd 二进制环境完整验证。
2. **慢盘为画像模拟**：etcd3 仅调大 heartbeat/election 参数，未做真实 fsync 限速
   （容器无额外权限、无 tc）；换机机制本身不依赖慢盘模拟方式。
3. **预加载耗时**：gRPC-JSON 无批量接口，2000 个预置键为逐条 Put，启动预加载约数十秒；
   实测时用 `PRELOAD_KEYS=300` 加速，生产可改 gRPC 批量 Txn。
4. **web 单点**：回执在 web 容器卷内，未做 web 自身高可用；但重启/丢回执后的对账续做已覆盖。
5. 未启用 etcd TLS/鉴权与页面登录，定位为机房内网演示/运维工具。
6. 旧节点摘除后容器保留（etcd 进程停止）以模拟下线换盘；重新纳管需人工清数据目录后再加入。
