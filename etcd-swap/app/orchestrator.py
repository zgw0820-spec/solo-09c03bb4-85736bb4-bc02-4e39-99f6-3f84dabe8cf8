"""换机编排器：状态机 + 断点续做 + 与 etcd 实际成员状态对账。

阶段（phase）流转：

  IDLE
   └─(值班员发起)→ ADD_LEARNER          member add --learner，并点亮备用机 start 标志
      └─> WAIT_CATCHUP                  观察 learner 的 raft 索引追平 leader
          └─> PROMOTE                   member promote（失败可重试，幂等探测）
              └─> LINEARIZABLE_CHECK    在留下的三台节点分别做线性一致读
                  └─> REMOVE_OLD        member remove 旧慢盘节点 + stop 标志
                      └─> DONE

每一步的“回执”落盘到 STATE_FILE。任何一步开始前先探测集群实际状态：
  - 变更已生效（成员已存在 / 已是投票成员 / 旧成员已不在）→ 直接记为已完成并续做
  - 变更确认未生效 → 重新发起
  - 查不清（集群整体不可达、状态自相矛盾）→ 暂停，phase=PAUSED，页面显示待确认
"""
from __future__ import annotations

import asyncio
import json
import os
import time
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

from etcd_client import EtcdClient, EtcdError, Member

# ---- 阶段常量 ----
IDLE = "IDLE"
ADD_LEARNER = "ADD_LEARNER"
WAIT_CATCHUP = "WAIT_CATCHUP"
PROMOTE = "PROMOTE"
LINEARIZABLE_CHECK = "LINEARIZABLE_CHECK"
REMOVE_OLD = "REMOVE_OLD"
DONE = "DONE"
PAUSED = "PAUSED"

PHASE_ORDER = [ADD_LEARNER, WAIT_CATCHUP, PROMOTE, LINEARIZABLE_CHECK, REMOVE_OLD, DONE]

PHASE_TITLES = {
    IDLE: "未开始",
    ADD_LEARNER: "备用机以 learner 加入",
    WAIT_CATCHUP: "等待 learner 追赶日志",
    PROMOTE: "晋升为投票成员",
    LINEARIZABLE_CHECK: "三节点线性一致读验证",
    REMOVE_OLD: "摘除旧慢盘成员",
    DONE: "换机完成",
    PAUSED: "已暂停，待人工确认",
}

DEMO_KEY = "/swap/demo/key"
# 摘机检查专用探针键：与演示键隔离，探针绝不覆盖网页写入的演示值
PROBE_KEY = "/swap/lincheck/probe"


@dataclass
class StepRecord:
    name: str
    status: str = "pending"           # pending / done / failed / skipped
    detail: str = ""
    updated_at: float = 0.0

    def mark(self, status: str, detail: str = "") -> None:
        self.status = status
        self.detail = detail
        self.updated_at = time.time()


@dataclass
class State:
    phase: str = IDLE
    paused_reason: str = ""
    target_node: str = ""
    standby_name: str = ""
    # 已发现的成员 ID（十六进制），用于对账
    standby_member_id: str = ""
    old_member_id: str = ""
    steps: dict[str, StepRecord] = field(default_factory=dict)
    # 追赶窗口起点
    catchup_since: float = 0.0
    # 线性一致读验证结果
    linearizable_results: list[dict[str, Any]] = field(default_factory=list)
    # 摘机检查轮次与本轮探针值（探针写专用键 PROBE_KEY，不碰演示键）
    lincheck_round: int = 0
    lincheck_probe: str = ""
    # 演示写入计数 / 最新值
    demo_writes: int = 0
    demo_last_value: str = ""
    started_at: float = 0.0
    updated_at: float = 0.0
    last_error: str = ""
    # 瞬时成员查找未命中计数（仅内存，不落盘）：member add 后备用机尚未启动时
    # 成员列表可能短暂查不到，连续多次未命中才判定为真消失
    standby_miss_count: int = 0


class Orchestrator:
    def __init__(
        self,
        endpoints: list[str],
        standby_name: str,
        target_node: str,
        state_file: str,
        control_dir: str,
        catchup_min_seconds: int,
        preload_keys: int,
        standby_endpoint: str | None = None,
        standby_peer_url: str | None = None,
    ):
        self.endpoints = endpoints
        self.standby_name = standby_name
        # 备用机 client/peer 地址：Compose 内是服务名，本地实测可由环境变量覆盖
        self.standby_endpoint = standby_endpoint or f"{standby_name}:2379"
        self.standby_peer_url = standby_peer_url or f"http://{standby_name}:2380"
        self.target_node = target_node
        # 目标节点的 client endpoint（用于线性一致读阶段排除旧节点）
        self.target_endpoint = os.environ.get("TARGET_ENDPOINT", f"{target_node}:2379")
        self.state_path = Path(state_file)
        self.control_dir = Path(control_dir)
        self.catchup_min_seconds = catchup_min_seconds
        self.preload_keys = preload_keys
        self.state = State(target_node=target_node, standby_name=standby_name)
        self._lock = asyncio.Lock()
        self._wake = asyncio.Event()
        self._load()
        # 启动即唤醒：加载到的落盘状态若非 IDLE/DONE，第一轮立刻对账续做
        if self.state.phase not in (IDLE, DONE, PAUSED):
            self._wake.set()

    # ================= 持久化 =================

    def _load(self) -> None:
        if not self.state_path.exists():
            return
        try:
            raw = json.loads(self.state_path.read_text(encoding="utf-8"))
        except (json.JSONDecodeError, OSError) as exc:
            # 状态文件损坏：不能猜测进度，暂停并保留现场
            self.state.phase = PAUSED
            self.state.paused_reason = f"状态文件无法解析: {exc}，需人工核对集群成员后处理"
            return
        st = State(target_node=self.target_node, standby_name=self.standby_name)
        st.phase = raw.get("phase", IDLE)
        st.paused_reason = raw.get("paused_reason", "")
        st.standby_member_id = raw.get("standby_member_id", "")
        st.old_member_id = raw.get("old_member_id", "")
        st.catchup_since = raw.get("catchup_since", 0.0)
        st.linearizable_results = raw.get("linearizable_results", [])
        st.lincheck_round = raw.get("lincheck_round", 0)
        st.lincheck_probe = raw.get("lincheck_probe", "")
        st.demo_writes = raw.get("demo_writes", 0)
        st.demo_last_value = raw.get("demo_last_value", "")
        st.started_at = raw.get("started_at", 0.0)
        st.updated_at = raw.get("updated_at", 0.0)
        st.last_error = raw.get("last_error", "")
        for name, d in (raw.get("steps") or {}).items():
            st.steps[name] = StepRecord(**d)
        self.state = st

    def _save(self) -> None:
        self.state.updated_at = time.time()
        self.state_path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.state_path.with_suffix(".json.tmp")
        data = asdict(self.state)
        tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
        os.replace(tmp, self.state_path)

    def _step(self, name: str) -> StepRecord:
        if name not in self.state.steps:
            self.state.steps[name] = StepRecord(name=name)
        return self.state.steps[name]

    # ================= etcd 访问 =================

    def _client(self, endpoint: str | None = None) -> EtcdClient:
        return EtcdClient(endpoint or self.endpoints[0])

    async def _any_member_list(self) -> list[Member]:
        """依次尝试各 endpoint 获取成员列表；全部失败则抛 EtcdError。"""
        errors: list[str] = []
        for ep in self.endpoints:
            try:
                return await EtcdClient(ep, timeout=6.0).member_list()
            except EtcdError as exc:
                errors.append(f"{ep}: {exc}")
            except Exception as exc:  # noqa: BLE001 - 网络层异常也要兜住
                errors.append(f"{ep}: {exc!r}")
        raise EtcdError("member/list", 0, "; ".join(errors))

    async def _reachable_endpoints(self) -> list[str]:
        ok: list[str] = []
        for ep in self.endpoints:
            try:
                await EtcdClient(ep, timeout=4.0).status()
                ok.append(ep)
            except Exception:  # noqa: BLE001
                pass
        return ok

    # ================= 控制标志（备用机/旧机启停） =================

    def _start_flag(self) -> Path:
        return self.control_dir / f"start-{self.standby_name}"

    def _start_conf(self) -> Path:
        return self.control_dir / f"start-{self.standby_name}.conf"

    def _stop_flag(self, name: str) -> Path:
        return self.control_dir / f"stop-{name}"

    def _write_start_conf(self, members: list[Member]) -> None:
        # existing 引导：initial-cluster 必须包含备用机自己（member add 已登记其 peerURL）
        parts = []
        seen = set()
        for m in members:
            label = m.name or self.standby_name
            url = m.peer_urls[0] if m.peer_urls else f"http://{label}:2380"
            if label in seen:
                continue
            seen.add(label)
            parts.append(f"{label}={url}")
        if self.standby_name not in seen:
            parts.append(f"{self.standby_name}={self.standby_peer_url}")
        cluster = ",".join(parts)
        self.control_dir.mkdir(parents=True, exist_ok=True)
        self._start_conf().write_text(
            f'JOIN_CLUSTER="{cluster}"\nLEARNER=1\n', encoding="utf-8"
        )

    # ================= 对外动作 =================

    async def start_swap(self) -> dict[str, Any]:
        async with self._lock:
            if self.state.phase == PAUSED:
                return {"ok": False, "error": "当前处于暂停状态，请先人工确认并恢复"}
            if self.state.phase != IDLE and self.state.phase != DONE:
                return {"ok": False, "error": f"换机已在进行中（{PHASE_TITLES.get(self.state.phase)}）"}
            # 重新开始（DONE 后再发起视为新一轮，先清状态）
            if self.state.phase == DONE:
                self.state = State(target_node=self.target_node, standby_name=self.standby_name)
            self.state.phase = ADD_LEARNER
            self.state.started_at = time.time()
            for p in PHASE_ORDER[:-1]:
                self.state.steps[p] = StepRecord(name=p)
            self._save()
        self._wake.set()
        return {"ok": True}

    async def resume(self) -> dict[str, Any]:
        """人工确认后从暂停恢复：重新对账，再继续推进。"""
        async with self._lock:
            if self.state.phase != PAUSED:
                return {"ok": False, "error": "当前不在暂停状态"}
            self.state.phase = self._resume_phase_guess()
            self.state.paused_reason = ""
            self._save()
        self._wake.set()
        return {"ok": True, "phase": self.state.phase}

    def _resume_phase_guess(self) -> str:
        """暂停恢复时从步骤记录推断应回到哪个阶段。"""
        for p in PHASE_ORDER[:-1]:
            s = self.state.steps.get(p)
            if s is None or s.status != "done":
                return p
        return DONE

    async def reset(self) -> dict[str, Any]:
        """运维兜底：清空本地状态（不动 etcd 集群成员），重启后重新对账。"""
        async with self._lock:
            self.state = State(target_node=self.target_node, standby_name=self.standby_name)
            self._save()
        return {"ok": True}

    # ================= 演示写入（追赶期间持续写） =================

    async def demo_put(self, value: str | None = None) -> dict[str, Any]:
        async with self._lock:
            self.state.demo_writes += 1
            if value is None:
                value = f"demo-{int(time.time())}-{self.state.demo_writes}"
            self.state.demo_last_value = value
            self._save()
        # 锁外执行网络 IO
        last_err = None
        for ep in self.endpoints:
            try:
                await EtcdClient(ep, timeout=6.0).put(DEMO_KEY, value)
                return {"ok": True, "key": DEMO_KEY, "value": value, "endpoint": ep}
            except Exception as exc:  # noqa: BLE001
                last_err = exc
        return {"ok": False, "error": f"所有端点写入失败: {last_err}"}

    async def demo_get(self, endpoint: str | None = None) -> dict[str, Any]:
        ep = endpoint or self.endpoints[0]
        try:
            rev, val = await EtcdClient(ep, timeout=6.0).get_one(DEMO_KEY)
            return {"ok": True, "endpoint": ep, "revision": rev, "value": val}
        except Exception as exc:  # noqa: BLE001
            return {"ok": False, "endpoint": ep, "error": str(exc)}

    # ================= 主循环 =================

    async def run_forever(self) -> None:
        # 启动即对账：网页服务重启后按实际成员状态续做
        while True:
            try:
                if self.state.phase == IDLE:
                    await self._reconcile_idle()
                elif self.state.phase not in (DONE, PAUSED):
                    await self._tick()
            except Exception as exc:  # noqa: BLE001 - 单轮异常不能杀死后台任务
                self.state.last_error = f"{type(exc).__name__}: {exc}"
                self._save()
            try:
                await asyncio.wait_for(self._wake.wait(), timeout=3.0)
            except asyncio.TimeoutError:
                pass  # 定时轮询唤醒
            self._wake.clear()

    async def _reconcile_idle(self) -> None:
        """无回执（或刚 reset）但集群里已有换机痕迹时，按实际成员状态重建进度。

        判定依据全部来自集群实际成员列表，不依赖任何本地记录：
          - 旧目标成员已不在 → 换机实际已完成 → DONE
          - 备用机已在且是投票成员 → 线性一致读阶段（晋升回执丢了）
          - 备用机已在且是 learner → 追赶阶段（member add 回执丢了）
          - 集群全新（两边都没有痕迹）→ 保持 IDLE
        集群整体不可达时不猜测，也不误暂停，等下轮再探。
        """
        try:
            members = await self._any_member_list()
        except EtcdError:
            return
        names = {m.name: m for m in members}
        if self.target_node not in names:
            # 只有当备用机确实在集群里时才认定为本轮换机的结果，避免误判全新环境
            if self._find_standby(members) is not None:
                self._bootstrap_steps_until(DONE)
                for p in PHASE_ORDER[:-2]:
                    self._step(p).mark("skipped", "无回执对账：集群实际状态显示该阶段已生效")
                self._step(REMOVE_OLD).mark(
                    "done", "对账：旧成员已不在集群、备用机已就位，重建为已完成"
                )
                self._advance(DONE)
            return
        standby = self._find_standby(members)
        if standby is None:
            return  # 全新集群，保持 IDLE
        if standby.is_learner:
            self._bootstrap_steps_until(WAIT_CATCHUP)
            self.state.standby_member_id = standby.id_hex
            if self.state.catchup_since == 0.0:
                self.state.catchup_since = time.time()
            self.state.phase = WAIT_CATCHUP
            self._step(ADD_LEARNER).mark(
                "done", f"对账：learner 已在集群中（{standby.id_hex}），跳过重复添加"
            )
            self._save()
        else:
            self._bootstrap_steps_until(LINEARIZABLE_CHECK)
            self.state.standby_member_id = standby.id_hex
            self.state.phase = LINEARIZABLE_CHECK
            self._step(ADD_LEARNER).mark("done", "对账：备用机成员已存在")
            self._step(WAIT_CATCHUP).mark("skipped", "对账：备用机已为投票成员")
            self._step(PROMOTE).mark("done", "对账：备用机已为投票成员")
            self._save()

    def _bootstrap_steps_until(self, phase: str) -> None:
        for p in PHASE_ORDER:
            if p not in self.state.steps:
                self.state.steps[p] = StepRecord(name=p)
            if p == phase:
                break

    async def _tick(self) -> None:
        phase = self.state.phase
        if phase == ADD_LEARNER:
            await self._tick_add_learner()
        elif phase == WAIT_CATCHUP:
            await self._tick_wait_catchup()
        elif phase == PROMOTE:
            await self._tick_promote()
        elif phase == LINEARIZABLE_CHECK:
            await self._tick_linearizable()
        elif phase == REMOVE_OLD:
            await self._tick_remove_old()

    def _pause(self, reason: str) -> None:
        self.state.paused_reason = reason
        self.state.phase = PAUSED
        self._save()

    # ---------- 阶段 1：learner 加入 ----------

    async def _tick_add_learner(self) -> None:
        step = self._step(ADD_LEARNER)
        try:
            members = await self._any_member_list()
        except EtcdError as exc:
            self._pause(f"无法获取集群成员列表，无法确认 learner 是否加入: {exc}")
            return

        standby = self._find_standby(members)
        peer_url = self.standby_peer_url

        if standby is not None:
            # 回执丢失但变更已生效：确认成员已在集群中，跳过 add
            self.state.standby_member_id = standby.id_hex
            step.mark("done", f"备用机成员已存在（{standby.id_hex}），跳过重复添加")
            if not self._start_flag().exists():
                self._write_start_conf(members)
                self._start_flag().touch()
            self._advance(WAIT_CATCHUP)
            return

        if step.status == "done":
            # 记录说做完了，实际集群里却没有：状态矛盾，暂停待确认
            self._pause("本地记录 learner 已加入，但集群成员列表中不存在该成员，需人工确认")
            return

        try:
            added = await self._client().member_add(peer_url, is_learner=True)
        except EtcdError as exc:
            # gRPC 网关对重复 add 通常返回 FailedPrecondition；再查一次实际状态
            if "member" in exc.body.lower() and "exist" in exc.body.lower():
                step.mark("done", "member add 返回已存在，按已生效处理")
            else:
                step.mark("failed", str(exc))
                self._save()
                return
        else:
            self.state.standby_member_id = added.id_hex
            step.mark("done", f"learner 已添加，成员 ID {added.id_hex}")

        # 点亮备用机：写 existing 引导配置 + start 标志
        members = await self._any_member_list()
        self._write_start_conf(members)
        self._start_flag().touch()
        self.state.catchup_since = time.time()
        self._advance(WAIT_CATCHUP)

    # ---------- 阶段 2：等待追赶 ----------

    async def _tick_wait_catchup(self) -> None:
        step = self._step(WAIT_CATCHUP)
        try:
            members = await self._any_member_list()
        except EtcdError as exc:
            step.mark("failed", f"成员列表获取失败: {exc}")
            self._save()
            return

        standby = self._find_standby(members)
        if standby is None:
            # 容忍瞬时未命中（成员刚加入还没上报名字/状态），连续 3 轮才暂停
            self.state.standby_miss_count += 1
            if self.state.standby_miss_count < 3:
                step.mark("failed", "成员列表暂未查到备用机（可能正在启动），继续等待")
                self._save()
                return
            self._pause("等待追赶期间备用机成员持续查询不到，需人工确认")
            return
        self.state.standby_miss_count = 0
        self.state.standby_member_id = standby.id_hex

        if not standby.is_learner:
            # 服务重启场景：实际上已经是投票成员了，追赶/晋升都视为已完成
            step.mark("skipped", "备用机已是投票成员，追赶阶段跳过")
            self._step(PROMOTE).mark("done", "对账确认备用机已为投票成员")
            self._advance(LINEARIZABLE_CHECK)
            return

        # 对比 leader 与 learner 的 raft 状态
        progress = await self._catchup_progress(members)
        if progress is None:
            step.mark("failed", "暂无法读取 raft 状态（备用机可能还在启动），下轮重试")
            self._save()
            return

        window_ok = (time.time() - self.state.catchup_since) >= self.catchup_min_seconds
        gap = progress["gap"]
        detail = (
            f"leader={progress['leader_name']} index={progress['leader_raft_index']} "
            f"learner index={progress['standby_raft_index']} gap={gap} "
            f"观察窗口={int(time.time() - self.state.catchup_since)}s/{self.catchup_min_seconds}s"
        )
        # 追赶中保持 pending（前端显示进行中），仅刷新细节
        step.status = "pending"
        step.detail = detail
        step.updated_at = time.time()
        self._save()

        if gap <= 5 and window_ok and progress["standby_healthy"]:
            step.mark("done", f"日志已追平（{detail}）")
            self._advance(PROMOTE)

    async def _catchup_progress(self, members: list[Member]) -> dict[str, Any] | None:
        """读取 leader 与备用机的 raft 状态，计算索引差距。"""
        standby_ep = self.standby_endpoint
        standby_status: dict[str, Any] | None = None

        # 1) 先找到 leader 的 member ID（任一可达端点的 status 都会带 leader）
        leader_id = 0
        endpoint_status: dict[str, dict[str, Any]] = {}
        for ep in self.endpoints:
            try:
                st = await EtcdClient(ep, timeout=5.0).status()
                endpoint_status[ep] = st
                leader_id = int(st.get("leader", 0))
                if leader_id:
                    break
            except Exception:  # noqa: BLE001
                continue

        # 2) 在各端点状态里找 leader 自己上报的 raftIndex
        leader_index = -1
        leader_name = "unknown"
        if leader_id:
            for ep, st in endpoint_status.items():
                if int(st.get("header", {}).get("member_id", 0)) == leader_id:
                    leader_index = int(st.get("raftIndex", 0))
                    leader_name = self._member_name(members, leader_id)
                    break
        if leader_index < 0:
            # 兜底：拿不到 leader 本机状态时用各投票节点最大索引
            leader_index = max(
                (int(st.get("raftIndex", 0)) for st in endpoint_status.values()),
                default=-1,
            )
            leader_name = "max-over-endpoints"

        # 3) 备用机自身状态
        try:
            standby_status = await EtcdClient(standby_ep, timeout=5.0).status()
        except Exception:  # noqa: BLE001
            return None

        standby_index = int(standby_status.get("raftIndex", 0))
        db_ok = int(standby_status.get("dbSize", 0)) > 0
        return {
            "leader_name": leader_name,
            "leader_raft_index": leader_index,
            "standby_raft_index": standby_index,
            # 追平判定用绝对值差：learner 索引可能因自身 NoOp 略高于 leader
            "gap": abs(leader_index - standby_index),
            "standby_healthy": db_ok,
        }

    @staticmethod
    def _member_name(members: list[Member], member_id: int) -> str:
        for m in members:
            if m.id == member_id:
                return m.name
        return f"id={member_id:x}"

    # ---------- 阶段 3：晋升 ----------

    async def _tick_promote(self) -> None:
        step = self._step(PROMOTE)
        try:
            members = await self._any_member_list()
        except EtcdError as exc:
            self._pause(f"晋升前无法获取成员列表: {exc}")
            return

        standby = self._find_standby(members)
        if standby is None:
            self._pause("晋升时找不到备用机成员，需人工确认")
            return

        if not standby.is_learner:
            # 回执丢失：promote 实际已生效
            step.mark("done", "备用机已是投票成员，晋升视为已完成（断点续做）")
            self._advance(LINEARIZABLE_CHECK)
            return

        try:
            await self._client().member_promote(standby.id)
        except EtcdError as exc:
            # 只有 learner 日志追平时才能晋升；FailedPrecondition 时下轮重试
            step.mark("failed", f"晋升被拒（可能尚未追平）: {exc.body[:160]}")
            self._save()
            return
        step.mark("done", f"成员 {standby.id_hex} 已晋升为投票成员")
        self._advance(LINEARIZABLE_CHECK)

    # ---------- 阶段 4：三节点线性一致读 ----------

    async def _tick_linearizable(self) -> None:
        step = self._step(LINEARIZABLE_CHECK)
        # 留下的三台 = 原 etcd1/etcd2 + 备用机；旧慢盘节点此时仍在但不纳入验证
        survivors = [ep for ep in self.endpoints if ep != self.target_endpoint]
        survivors.append(self.standby_endpoint)
        survivors = list(dict.fromkeys(survivors))

        # 每轮检查写一个新探针：
        #   - 探针写专用键 PROBE_KEY，与网页演示键 DEMO_KEY 隔离，
        #     检查期间网页照常写读演示键，探针不会覆盖演示值；
        #   - 探针值带持久化轮次 + 毫秒时间戳，全局唯一，读到上一轮的
        #     旧探针值不会误判通过。
        self.state.lincheck_round += 1
        round_no = self.state.lincheck_round
        probe_value = f"lincheck-r{round_no}-{int(time.time() * 1000)}"
        self.state.lincheck_probe = probe_value

        # 探针写入（put 本身经 Raft 共识）：任一可达端点成功即可
        write_err: Any = "无可用端点"
        wrote = False
        for ep in self.endpoints:
            try:
                await EtcdClient(ep, timeout=6.0).put(PROBE_KEY, probe_value)
                wrote = True
                break
            except Exception as exc:  # noqa: BLE001
                write_err = exc
        if not wrote:
            step.mark("failed", f"探针写入失败: {write_err}；保留旧成员，下轮重试")
            self._save()
            return

        # 对留下的三台分别做默认（线性一致）Range。判定只看每台是否读回
        # 本轮探针值：线性一致读经 Raft 共识，读回本轮探针即证明该节点状态机
        # 已应用过本轮探针写入。不要求三台响应头里的全库 revision 相同——
        # 检查期间其他键（如演示键）的写入会推进全库 revision，与探针键无关。
        results: list[dict[str, Any]] = []
        failures: list[str] = []
        for ep in survivors:
            item: dict[str, Any] = {"endpoint": ep}
            try:
                rev, val = await EtcdClient(ep, timeout=8.0).get_one(
                    PROBE_KEY, serializable=False
                )
                item.update(revision=rev, value=val, ok=(val == probe_value))
                if val != probe_value:
                    item["error"] = f"探针不符：读到 {val!r}，期望本轮探针 {probe_value!r}"
                    failures.append(f"{ep} 探针不符（读到 {val!r}）")
            except Exception as exc:  # noqa: BLE001
                item.update(ok=False, error=f"读取失败: {exc}")
                failures.append(f"{ep} 读取失败（{exc}）")
            results.append(item)

        self.state.linearizable_results = results
        if not failures:
            step.mark(
                "done",
                f"第 {round_no} 轮：三台节点各自线性一致读回本轮探针 {probe_value}",
            )
            self._advance(REMOVE_OLD)
        else:
            step.mark(
                "failed",
                f"第 {round_no} 轮未通过：" + "；".join(failures) + "；保留旧成员，下轮重新核验三台",
            )
            self._save()

    # ---------- 阶段 5：摘除旧成员 ----------

    async def _tick_remove_old(self) -> None:
        step = self._step(REMOVE_OLD)
        try:
            members = await self._any_member_list()
        except EtcdError as exc:
            self._pause(f"摘除前无法获取成员列表: {exc}")
            return

        old = self._find_target(members)
        if old is None:
            # 回执丢失：remove 已生效
            step.mark("done", "旧慢盘成员已不在集群中，摘除视为已完成（断点续做）")
            self._stop_flag(self.target_node).touch()
            self._advance(DONE)
            return

        self.state.old_member_id = old.id_hex
        try:
            await self._client().member_remove(old.id)
        except EtcdError as exc:
            if "not found" in exc.body.lower():
                step.mark("done", "remove 返回成员不存在，按已生效处理")
            else:
                step.mark("failed", str(exc))
                self._save()
                return
        else:
            step.mark("done", f"旧成员 {old.id_hex}（{self.target_node}）已摘除")

        # 通知旧节点容器停掉 etcd 进程（模拟下线换盘）
        self._stop_flag(self.target_node).touch()
        self._advance(DONE)

    # ================= 工具 =================

    @staticmethod
    def _find_member(members: list[Member], name: str) -> Member | None:
        for m in members:
            if m.name == name:
                return m
        return None

    def _find_standby(self, members: list[Member]) -> Member | None:
        """备用机查找：优先成员名；刚 member add 尚未启动时 name 为空，
        退回按已登记的成员 ID 或 peerURL 匹配。"""
        found = self._find_member(members, self.standby_name)
        if found is not None:
            return found
        if self.state.standby_member_id:
            want = int(self.state.standby_member_id, 16)
            for m in members:
                if m.id == want:
                    return m
        for m in members:
            if self.standby_peer_url in m.peer_urls:
                return m
        return None

    def _find_target(self, members: list[Member]) -> Member | None:
        return self._find_member(members, self.target_node)

    def _advance(self, next_phase: str) -> None:
        self.state.phase = next_phase
        if next_phase == DONE:
            self._step(DONE).mark("done", "换机流程全部完成")
        self._save()
        self._wake.set()

    # ================= 页面对象 =================

    async def view(self) -> dict[str, Any]:
        members_view: list[dict[str, Any]] = []
        member_error = ""
        try:
            members = await self._any_member_list()
            statuses: dict[str, dict[str, Any]] = {}
            for ep in self.endpoints + [self.standby_endpoint]:
                try:
                    statuses[ep] = await EtcdClient(ep, timeout=4.0).status()
                except Exception:  # noqa: BLE001
                    statuses[ep] = {}
            for m in members:
                # 成员名 → 实际查询地址映射（本地裸机测试时成员上报的 clientURL
                # 与 web 可达地址不同，Compose 内两者一致）
                if m.name == self.standby_name:
                    ep = self.standby_endpoint
                elif m.client_urls:
                    ep = m.client_urls[0].replace("http://", "")
                else:
                    ep = ""
                st = statuses.get(ep, {})
                members_view.append({
                    "id": m.id_hex,
                    "name": m.name or "(未命名/待启动)",
                    "peer_urls": m.peer_urls,
                    "client_urls": m.client_urls,
                    "is_learner": m.is_learner,
                    "raft_index": int(st.get("raftIndex", 0)) if st else None,
                    "db_size": int(st.get("dbSize", 0)) if st else None,
                    "version": st.get("version", "") if st else "",
                    "reachable": bool(st),
                })
        except EtcdError as exc:
            member_error = str(exc)

        return {
            "phase": self.state.phase,
            "phase_title": PHASE_TITLES.get(self.state.phase, self.state.phase),
            "paused_reason": self.state.paused_reason,
            "target_node": self.state.target_node,
            "standby_name": self.state.standby_name,
            "steps": [
                {
                    "name": p,
                    "title": PHASE_TITLES[p],
                    "status": (self.state.steps[p].status if p in self.state.steps else "pending"),
                    "detail": (self.state.steps[p].detail if p in self.state.steps else ""),
                }
                for p in PHASE_ORDER
            ],
            "members": members_view,
            "member_error": member_error,
            "demo_writes": self.state.demo_writes,
            "demo_last_value": self.state.demo_last_value,
            "linearizable_results": self.state.linearizable_results,
            "lincheck_round": self.state.lincheck_round,
            "lincheck_probe": self.state.lincheck_probe,
            "probe_key": PROBE_KEY,
            "demo_key": DEMO_KEY,
            "last_error": self.state.last_error,
            "endpoints": self.endpoints,
        }
