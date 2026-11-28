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
- 线性一致读（摘机检查，已修复）：晋升后、摘除前，每轮向**专用探针键**
  `/swap/lincheck/probe` 写入带持久化轮次+毫秒时间戳的探针值（与网页演示键
  `/swap/demo/key` 隔离，探针绝不覆盖演示值），再对**留下的三台**（etcd1/etcd2/备用机）
  分别发**不带 serializable 的默认 Range**（经 Raft 共识的线性一致读）。
  判定只看每台是否读回**本轮探针值**——线性一致读保证读回本轮探针的节点其状态机
  已应用过该探针写入；**不要求三台响应头里的全库 revision 相同**，检查期间演示键等
  其他键的写入推进全库 revision 不影响判定。任一节点读失败或探针不符：保留旧成员，
  结果与步骤详情标明节点与原因，下一轮用新探针重新核验三台。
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
摘机检查修复的回归由 `tests/run_regression.sh` 一键驱动（两轮全新集群），实测输出如下。

### 场景 E：其他键引起的全库 revision 变化不影响探针判定（新增，确定性）
- 探针写专用键后，每两次节点读之间刻意写一个无关键推进全库 revision；
- 三台各自线性一致读回同一探针值，revision 分别为 **[305, 306, 307]（互不相同）**；
- 新判定（按本轮探针值）通过；旧判定（要求三台同 revision）在此场景必然卡死。

### 场景 A：完整换机 + 追赶/检查窗口持续交错写入（修复后回归）
- 追赶窗口内演示键写入 **17 次**，对三个初始节点线性一致读回校验成功 **51 次**；
- 晋升/检查/摘除窗口内以更密节奏（~0.15s/次）持续交错写入，检查一轮通过、未被卡住；
- 通过轮探针 `lincheck-r1-…` 写在专用键 `/swap/lincheck/probe`，三台读回值与本轮探针一致；
- 换机完成后直接向集群核对：演示键 `/swap/demo/key` 仍是最后一次演示写入的值
  （探针未覆盖），探针键值 == 状态里记录的本轮探针；
- 成员集合最终为 etcd1、etcd2、etcd-standby（全 voter），etcd3 已摘除，`stop-etcd3` 标志落盘。

### 场景 F：检查期间一台留下节点读失败 → 保留旧成员；恢复后重新核验（新增，确定性）
- web 到 etcd2 的客户端地址经 `tests/relay.py` 转发器；发起换机前落 cut 文件切断转发
  （etcd2 的 raft 成员身份与集群法定人数不受影响，仅 web 到它的客户端读失败）；
- 流程确定性地推进到 LINEARIZABLE_CHECK 后停下：9s 失败窗口内重试 **3 轮**
  （轮次 1/2/3，每轮新探针），期间演示键持续写入 **14 次**，阶段始终未推进；
- 失败期间断言：旧成员 etcd3 仍在成员列表、`stop-etcd3` 未落盘；
  `/api/state` 的 `linearizable_results` 标明 `127.0.0.1:23992` 读取失败及原因，
  步骤详情同样点名该节点；演示键值未被探针覆盖；
- 撤掉 cut 文件恢复连接后：第 4 轮用新探针重新核验三台全部通过，才摘除旧成员进 DONE；
- 完成后演示键值仍是失败窗口内最后一次写入的值。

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

### 附：修复前缺陷复现说明（本次修复的对象）
- 旧实现把检查探针直接写到演示键 `/swap/demo/key`：检查每轮（约 3s）都会覆盖网页刚写入的
  演示值；
- 旧实现要求三台读响应头的**全库 revision 完全相同**：检查期间任何其他键（如演示键）的
  写入都会推进全库 revision，三台读到的 revision 不同 → 检查永远失败 → 流程卡死在
  LINEARIZABLE_CHECK，旧成员一直无法摘除。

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
