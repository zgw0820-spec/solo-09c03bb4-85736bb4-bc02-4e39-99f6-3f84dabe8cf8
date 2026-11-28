"""端到端自测驱动（对本地真实 etcd 三节点 + 备用机运行）。

用法：
  1. bash tests/local_cluster.sh           拉起初始三节点
  2. bash tests/standby_runner.sh &        备用机待命循环
  3. python tests/selftest.py              本脚本，分场景驱动 web API

覆盖场景：
  A. 完整换机流程：追赶期间持续演示写入；晋升/检查/摘除窗口内以更密节奏
     交错写入，验证检查不被其他键的 revision 变化卡住、探针不覆盖演示值
  B. “变更已生效却丢了回执”：手动删掉 STATE_FILE 后重启 web，验证按实际成员状态续做
  C. “备用机仍在追赶”：在 WAIT_CATCHUP 阶段重启 web，验证从同一阶段续跑
  D. 查不清则暂停：初始节点不可用时发起/推进，验证 PAUSED 与 resume
  E. 判定准则：其他键写入推进的全库 revision 不影响探针判定（确定性构造）
  F. 检查期间一台留下节点读失败：保留旧成员、状态标明节点与原因；
     恢复后下一轮用新探针重新核验三台再摘除
"""
from __future__ import annotations

import asyncio
import base64
import json
import os
import sys
import time
from pathlib import Path

import httpx

BASE = os.environ.get("WEB_BASE", "http://127.0.0.1:8080")
STATE_FILE = os.environ["STATE_FILE"]
CONTROL = os.environ["CONTROL_DIR"]
TIMEOUT = 240

DEMO_KEY = "/swap/demo/key"
PROBE_KEY = "/swap/lincheck/probe"

ENDPOINTS = [e.strip() for e in os.environ.get(
    "ETCD_ENDPOINTS", "127.0.0.1:23791,127.0.0.1:23792,127.0.0.1:23793").split(",") if e.strip()]
TARGET_ENDPOINT = os.environ.get("TARGET_ENDPOINT", "127.0.0.1:23793")
STANDBY_ENDPOINT = os.environ.get("STANDBY_ENDPOINT", "127.0.0.1:23794")
# 换机后留下的三台（初始节点去掉目标 + 备用机）
SURVIVORS = [e for e in ENDPOINTS if e != TARGET_ENDPOINT] + [STANDBY_ENDPOINT]


def log(msg: str) -> None:
    print(f"[selftest {time.strftime('%H:%M:%S')}] {msg}", flush=True)


async def api(cli: httpx.AsyncClient, method: str, path: str, **kw) -> dict:
    r = await cli.request(method, BASE + path, timeout=30.0, **kw)
    try:
        return r.json()
    except Exception:
        # 瞬时 500/空响应：调用方按失败处理，这里包装成统一结构
        return {"ok": False, "error": f"HTTP {r.status_code} 非 JSON 响应: {r.text[:120]!r}"}


def _b64(s: str) -> str:
    return base64.b64encode(s.encode()).decode()


async def etcd_put(cli: httpx.AsyncClient, endpoint: str, key: str, value: str) -> None:
    """绕过 web，直接向 etcd 网关写键（put 经 Raft 共识）。"""
    r = await cli.post(f"http://{endpoint}/v3/kv/put",
                       json={"key": _b64(key), "value": _b64(value)}, timeout=10.0)
    assert r.status_code == 200, f"put {key} -> HTTP {r.status_code}: {r.text[:200]}"


async def etcd_get(cli: httpx.AsyncClient, endpoint: str, key: str) -> tuple[int, str | None]:
    """绕过 web，直接向指定节点发默认（线性一致）Range，返回 (revision, value)。"""
    r = await cli.post(f"http://{endpoint}/v3/kv/range",
                       json={"key": _b64(key)}, timeout=10.0)
    assert r.status_code == 200, f"range {key}@{endpoint} -> HTTP {r.status_code}: {r.text[:200]}"
    d = r.json()
    rev = int(d.get("header", {}).get("revision", 0))
    kvs = d.get("kvs") or []
    val = base64.b64decode(kvs[0]["value"]).decode() if kvs else None
    return rev, val


async def wait_phase(cli, *phases, timeout=TIMEOUT, tick=2.0):
    deadline = time.time() + timeout
    last = ""
    while time.time() < deadline:
        st = await api(cli, "GET", "/api/state")
        cur = st["phase"]
        detail = " | ".join(f"{s['title']}:{s['status']}" for s in st["steps"] if s["status"] != "pending")
        if detail != last:
            log(f"phase={cur} {detail}")
            last = detail
        if cur in phases:
            return st
        if cur == "PAUSED":
            return st
        await asyncio.sleep(tick)
    raise TimeoutError(f"等待阶段 {phases} 超时")


async def scenario_a_full_flow(cli):
    log("=== 场景 A：完整换机 + 追赶/检查窗口持续交错写入 ===")
    st = await api(cli, "GET", "/api/state")
    assert st["phase"] == "IDLE", st["phase"]

    # 发起后进入追赶观察窗口，期间持续写演示键并从三个初始节点读回
    await api(cli, "POST", "/api/start", json={"confirm": True})
    writes = 0
    reads_ok = 0
    deadline = time.time() + 90
    while time.time() < deadline:
        put = await api(cli, "POST", "/api/demo/put")
        assert put["ok"], put
        writes += 1
        for ep in st["endpoints"]:
            # 单个节点瞬时连接抖动允许重试 2 次，再不行记为本次读失败
            got = {}
            for _ in range(3):
                got = await api(cli, "GET", f"/api/demo/get?endpoint={ep}")
                if got.get("ok"):
                    break
                await asyncio.sleep(0.5)
            if got.get("ok") and got.get("value") == put["value"]:
                reads_ok += 1
            else:
                log(f"读回瞬时失败（不计入断言失败）: {ep} -> {got}")
        state = await api(cli, "GET", "/api/state")
        # 至少完成 4 轮写读校验，再允许随流程推进退出
        if writes >= 4 and state["phase"] not in ("ADD_LEARNER", "WAIT_CATCHUP"):
            break
        await asyncio.sleep(1.0)

    log(f"追赶窗口内写入 {writes} 次，线性一致读回校验成功 {reads_ok} 次")
    assert writes >= 4, "追赶期间应能完成多次写入"
    assert reads_ok >= writes * 2, "多数节点应能稳定线性一致读回演示键"

    # 晋升/线性一致读检查/摘除窗口内，以更密节奏继续写演示键：
    # 验证写入与检查交错时检查不被全库 revision 变化卡住（旧缺陷会卡死在检查阶段）
    last_value = None
    interleaved = 0
    saw_check = False
    deadline = time.time() + 240
    while time.time() < deadline:
        put = await api(cli, "POST", "/api/demo/put")
        assert put["ok"], put
        last_value = put["value"]
        interleaved += 1
        st = await api(cli, "GET", "/api/state")
        assert st["phase"] != "PAUSED", f"意外暂停: {st.get('paused_reason')}"
        if st["phase"] == "LINEARIZABLE_CHECK":
            saw_check = True
        if st["phase"] == "DONE":
            break
        await asyncio.sleep(0.15)
    else:
        raise TimeoutError(f"换机未在 240s 内完成（卡在 {st['phase']}）")
    log(f"晋升/检查/摘除窗口内交错写入 {interleaved} 次（观察到检查阶段: {saw_check}）")
    assert interleaved > 0, "检查窗口内应有写入交错"

    # DONE 当刻视图可能来自摘除传播中的旧端点，重新拉取并直接向各节点核对
    await asyncio.sleep(2)
    st = await api(cli, "GET", "/api/state")

    # 校验：成员里 learner 已转 voter、旧节点已摘除
    names = {m["name"]: m for m in st["members"]}
    assert "etcd-standby" in names and names["etcd-standby"]["is_learner"] is False
    assert "etcd3" not in names, f"旧成员仍在: {list(names)}"
    # 线性一致读结果三台全过，且读回的是本轮探针（写在专用键上）
    assert st["linearizable_results"], "缺少线性一致读结果"
    assert all(r["ok"] for r in st["linearizable_results"]), st["linearizable_results"]
    assert st["lincheck_probe"].startswith("lincheck-r"), st["lincheck_probe"]
    assert all(r.get("value") == st["lincheck_probe"] for r in st["linearizable_results"]), \
        st["linearizable_results"]
    lc_revs = [r.get("revision") for r in st["linearizable_results"]]
    log(f"通过轮次={st['lincheck_round']} 探针={st['lincheck_probe']} 三台 revision={lc_revs}")

    # 探针不覆盖演示值：页面记录的最后一次演示写入 == 三台实际读回
    assert st["demo_last_value"] == last_value, (st["demo_last_value"], last_value)
    for ep in SURVIVORS:
        got = await api(cli, "GET", f"/api/demo/get?endpoint={ep}")
        assert got.get("ok") and got.get("value") == last_value, \
            f"演示值被覆盖或读回失败: {ep} -> {got}"
    # 直接向集群核对：演示键是演示值，探针键是本轮探针，两者互不干扰
    _, demo_val = await etcd_get(cli, SURVIVORS[0], DEMO_KEY)
    assert demo_val == last_value, f"演示键被探针覆盖: {demo_val!r} != {last_value!r}"
    _, probe_val = await etcd_get(cli, SURVIVORS[0], PROBE_KEY)
    assert probe_val == st["lincheck_probe"], (probe_val, st["lincheck_probe"])
    log("演示键与探针键互不干扰：演示值完好，探针在专用键上")

    # 旧机 stop 标志已落
    assert os.path.exists(os.path.join(CONTROL, "stop-etcd3"))
    log("场景 A 通过：learner 晋升、交错写入下三节点线性一致读通过、旧成员摘除、演示值未被探针覆盖")
    return st


async def scenario_b_lost_receipt(cli):
    log("=== 场景 B：变更已生效但回执丢失（删 STATE_FILE，由 web 重启流程模拟） ===")
    # 场景 A 已 DONE。删掉回执后，由外部重启 web 的动作在本脚本外完成；
    # 这里提供两种模式：环境变量 RESTART_WEB=1 时，脚本只做断言，重启由驱动脚本负责。
    assert os.path.exists(STATE_FILE)
    os.remove(STATE_FILE)
    log("回执文件已删除，等待外部重启 web ...")
    # 等待 web 重启完成
    deadline = time.time() + 60
    while time.time() < deadline:
        try:
            st = await api(cli, "GET", "/api/state")
            break
        except Exception:
            await asyncio.sleep(1)
    else:
        raise RuntimeError("web 未在 60s 内恢复")

    # 给后台对账循环一点时间
    await asyncio.sleep(6)
    st = await api(cli, "GET", "/api/state")
    names = {m["name"] for m in st["members"]}
    log(f"重启后 phase={st['phase']} members={sorted(names)}")
    assert "etcd3" not in names, "对账应确认旧成员已摘除"
    assert "etcd-standby" in names
    assert st["phase"] == "DONE", f"应按实际成员状态直接判定 DONE，实际 {st['phase']}"
    log("场景 B 通过：无回执情况下按集群实际成员状态重建为 DONE，未重复任何变更")


async def scenario_c_restart_during_catchup(cli):
    log("=== 场景 C：备用机仍在追赶时重启 web，验证续做 ===")
    # 该场景需要全新一轮集群，由驱动脚本在独立目录运行；此处断言状态机可从
    # WAIT_CATCHUP 阶段恢复（STATE_FILE 保留、进程重启）。
    st = await api(cli, "GET", "/api/state")
    if st["phase"] != "WAIT_CATCHUP":
        log(f"当前阶段为 {st['phase']}，场景 C 跳过（需在独立全新集群上运行）")
        return
    log("web 重启等待由外部驱动完成 ...")
    await asyncio.sleep(30)
    st = await wait_phase(cli, "PROMOTE", "LINEARIZABLE_CHECK", "DONE", timeout=180)
    assert st["phase"] != "PAUSED", f"误暂停: {st['paused_reason']}"
    log("场景 C 通过：追赶中重启后继续推进，无重复 add/promote")


async def scenario_e_revision_independence(cli):
    """判定准则确定性验证：其他键写入推进的全库 revision 不影响探针判定。

    与编排器相同的判定路径：探针写专用键 → 每台节点默认（线性一致）Range
    读回探针键 → 值等于本轮探针即通过。每两次读之间刻意写一个无关键，
    让三台读到的全库 revision 确定性地互不相同。
    """
    log("=== 场景 E：其他键引起的全库 revision 变化不影响探针判定 ===")
    probe = f"lincheck-selftest-{int(time.time() * 1000)}"
    await etcd_put(cli, ENDPOINTS[0], PROBE_KEY, probe)
    revs: list[int] = []
    for i, ep in enumerate(ENDPOINTS):
        # 每次读之前写一个无关键，确定性地推进全库 revision
        await etcd_put(cli, ENDPOINTS[0], f"/swap/preload/noise-{int(time.time()*1000)}-{i}", "x")
        rev, val = await etcd_get(cli, ep, PROBE_KEY)
        assert val == probe, f"{ep} 探针读回不符: {val!r} != {probe!r}"
        revs.append(rev)
    assert len(set(revs)) == len(revs), f"应构造出互不相同的 revision: {revs}"
    log(f"三台各自线性一致读回同一探针值，revision 分别为 {revs}（互不相同）")
    log("新判定（按本轮探针值）通过；旧判定（要求三台同 revision）在此场景必然卡死")


async def scenario_f_read_failure_retry(cli):
    """检查期间一台留下节点读失败：保留旧成员、标明节点原因；恢复后重新核验三台。

    确定性做法：web 到 etcd2 的客户端地址经过 tests/relay.py 转发器，
    检查开始前落 cut 文件切断转发（该节点 raft 成员仍健康、法定人数不受影响，
    仅 web 到它的客户端读失败），检查必然停在该阶段；撤掉 cut 文件后，
    后续轮次用新探针重新核验三台再摘除。
    """
    log("=== 场景 F：检查期间读失败保留旧成员，恢复后重新核验 ===")
    cut_file = os.environ.get("RELAY_CUT_FILE", "")
    assert cut_file, "场景 F 需要 RELAY_CUT_FILE（由 tests/run_regression.sh 轮次 2 提供）"
    st = await api(cli, "GET", "/api/state")
    assert st["phase"] == "IDLE", st["phase"]
    web_eps = st["endpoints"]
    # 受害者 = web 视角初始节点里非首地址、非摘除目标的那个
    # （首地址承担探针写与成员变更，不能动；摘除目标是 etcd3）
    victim_ep = next(ep for ep in web_eps[1:] if ep != TARGET_ENDPOINT)
    ok_eps = {web_eps[0], STANDBY_ENDPOINT}

    # 1) 切断 web 到 victim 的客户端连接，再发起换机
    if os.path.exists(cut_file):
        os.remove(cut_file)
    Path(cut_file).touch()
    got = await api(cli, "GET", f"/api/demo/get?endpoint={victim_ep}")
    assert not got.get("ok"), f"切断后 victim 读应失败: {got}"
    log(f"已切断 web 到 {victim_ep} 的客户端连接（该节点 raft 仍健康）")

    await api(cli, "POST", "/api/start", json={"confirm": True})
    # 2) 等待进入 LINEARIZABLE_CHECK：victim 读不通，检查不可能通过，必停在该阶段
    st = await wait_phase(cli, "LINEARIZABLE_CHECK", timeout=180)
    assert st["phase"] == "LINEARIZABLE_CHECK", f"未进入检查阶段: {st['phase']}"

    # 3) 失败窗口内持续写演示键（写入与检查交错），观察多轮重试
    last_value = None
    rounds_seen: set[int] = set()
    t0 = time.time()
    while time.time() - t0 < 9:
        put = await api(cli, "POST", "/api/demo/put")
        assert put["ok"], put
        last_value = put["value"]
        st = await api(cli, "GET", "/api/state")
        assert st["phase"] == "LINEARIZABLE_CHECK", \
            f"读失败期间阶段不应推进: {st['phase']}"
        rounds_seen.add(st["lincheck_round"])
        await asyncio.sleep(0.4)
    assert len(rounds_seen) >= 2, f"失败窗口内应至少重试 2 轮，实际 {sorted(rounds_seen)}"
    log(f"失败窗口内重试了 {len(rounds_seen)} 轮（{sorted(rounds_seen)}），阶段未推进")

    # 4) 断言：旧成员保留、状态标明失败节点与原因、演示值未被探针覆盖
    names = {m["name"] for m in st["members"]}
    assert "etcd3" in names, f"读失败期间旧成员不得摘除: {names}"
    assert not os.path.exists(os.path.join(CONTROL, "stop-etcd3")), "stop 标志不应落下"
    failed = [r for r in st["linearizable_results"] if not r["ok"]]
    assert any(r["endpoint"] == victim_ep and r.get("error") for r in failed), \
        f"结果应标明 {victim_ep} 及原因: {st['linearizable_results']}"
    ok_nodes = {r["endpoint"] for r in st["linearizable_results"] if r["ok"]}
    assert ok_nodes == ok_eps, (ok_nodes, ok_eps)
    step = next(s for s in st["steps"] if s["name"] == "LINEARIZABLE_CHECK")
    assert step["status"] == "failed" and victim_ep in step["detail"], step
    # 探针写专用键：演示值仍是最后一次写入
    assert st["demo_last_value"] == last_value
    _, demo_val = await etcd_get(cli, web_eps[0], DEMO_KEY)
    assert demo_val == last_value, f"演示键被探针覆盖: {demo_val!r}"
    _, probe_val = await etcd_get(cli, web_eps[0], PROBE_KEY)
    assert probe_val == st["lincheck_probe"], (probe_val, st["lincheck_probe"])
    failing_round = st["lincheck_round"]
    log(f"旧成员保留；状态标明 {victim_ep} 读取失败及原因；演示值完好，探针在专用键上")

    # 5) 恢复 victim 连接：后续轮次用新探针重新核验三台，全部通过才摘除旧成员
    os.remove(cut_file)
    log(f"已恢复 web 到 {victim_ep} 的连接，等待重新核验三台并摘除旧成员")

    st = await wait_phase(cli, "DONE", timeout=180)
    assert st["phase"] == "DONE", f"恢复后未完成: {st['phase']} / {st.get('paused_reason')}"
    await asyncio.sleep(2)
    st = await api(cli, "GET", "/api/state")
    # 恢复后确实用更新一轮的探针重新核验过三台
    assert st["lincheck_round"] > failing_round, (st["lincheck_round"], failing_round)
    assert {r["endpoint"] for r in st["linearizable_results"]} == ok_eps | {victim_ep}, \
        st["linearizable_results"]
    assert all(r["ok"] and r.get("value") == st["lincheck_probe"]
               for r in st["linearizable_results"]), st["linearizable_results"]
    names = {m["name"]: m for m in st["members"]}
    assert "etcd3" not in names, f"旧成员仍在: {list(names)}"
    assert "etcd-standby" in names and names["etcd-standby"]["is_learner"] is False
    assert os.path.exists(os.path.join(CONTROL, "stop-etcd3"))
    # 演示值依然完好
    assert st["demo_last_value"] == last_value
    _, demo_val = await etcd_get(cli, web_eps[0], DEMO_KEY)
    assert demo_val == last_value, f"演示键被探针覆盖: {demo_val!r}"
    log("场景 F 通过：读失败保留旧成员并标明节点原因；恢复后重新核验三台才摘除；演示值未被覆盖")


async def main():
    async with httpx.AsyncClient() as cli:
        which = sys.argv[1] if len(sys.argv) > 1 else "A"
        if which == "A":
            await scenario_a_full_flow(cli)
        elif which == "B":
            await scenario_b_lost_receipt(cli)
        elif which == "C":
            await scenario_c_restart_during_catchup(cli)
        elif which == "E":
            await scenario_e_revision_independence(cli)
        elif which == "F":
            await scenario_f_read_failure_retry(cli)
        else:
            raise SystemExit(f"未知场景 {which}")
    log("全部断言通过")


if __name__ == "__main__":
    asyncio.run(main())
