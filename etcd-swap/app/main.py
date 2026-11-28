"""FastAPI 换机页面入口。

页面：GET /                值班员操作面板
API ：POST /api/start      发起换机
      POST /api/resume     暂停后人工确认恢复
      POST /api/reset      清空本地回执（集群成员不动），重新对账
      GET  /api/state      全量状态（成员、阶段、步骤、线性一致读结果）
      POST /api/demo/put   演示写入（追赶期间可持续写）
      GET  /api/demo/get   从指定节点读回演示键（默认线性一致读）
      GET  /healthz
"""
from __future__ import annotations

import asyncio
import os
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.templating import Jinja2Templates
from fastapi import Request
from pydantic import BaseModel

from etcd_client import EtcdClient, EtcdError
from orchestrator import DEMO_KEY, Orchestrator


def _env(name: str, default: str) -> str:
    return os.environ.get(name, default)


ENDPOINTS = [e.strip() for e in _env("ETCD_ENDPOINTS", "etcd1:2379,etcd2:2379,etcd3:2379").split(",") if e.strip()]
STANDBY = _env("STANDBY_NAME", "etcd-standby")
TARGET = _env("TARGET_NODE", "etcd3")
STATE_FILE = _env("STATE_FILE", "/data/swap-state.json")
CONTROL_DIR = _env("CONTROL_DIR", "/control")
CATCHUP_MIN = int(_env("CATCHUP_MIN_SECONDS", "20"))
PRELOAD_KEYS = int(_env("PRELOAD_KEYS", "2000"))

orch = Orchestrator(
    endpoints=ENDPOINTS,
    standby_name=STANDBY,
    target_node=TARGET,
    state_file=STATE_FILE,
    control_dir=CONTROL_DIR,
    catchup_min_seconds=CATCHUP_MIN,
    preload_keys=PRELOAD_KEYS,
    standby_endpoint=os.environ.get("STANDBY_ENDPOINT"),
    standby_peer_url=os.environ.get("STANDBY_PEER_URL"),
)
templates = Jinja2Templates(directory=str(Path(__file__).parent / "templates"))

bg_task: asyncio.Task | None = None


async def _preload() -> None:
    """预置一批演示键，让 learner 追赶时 raft 索引有明显差距可观察。"""
    if PRELOAD_KEYS <= 0:
        return
    # web 可能早于 etcd 就绪（depends_on 只等容器启动），限时重试
    cli = EtcdClient(ENDPOINTS[0], timeout=10.0)
    deadline = asyncio.get_event_loop().time() + 90
    while asyncio.get_event_loop().time() < deadline:
        try:
            _, existing = await cli.get_one("/swap/preload/done")
            break
        except Exception:  # noqa: BLE001
            await asyncio.sleep(2)
    else:
        print("[preload] 集群 90s 内不可达，跳过预加载")
        return
    try:
        if existing is not None:
            return
        # gRPC-JSON 无批量接口，逐条 Put（2000 个小键约数十秒）
        for i in range(PRELOAD_KEYS):
            await cli.put(f"/swap/preload/k{i:05d}", f"v{i}")
        await cli.put("/swap/preload/done", "1")
        await cli.put(DEMO_KEY, "initial")
    except Exception as exc:  # noqa: BLE001
        # 预加载失败不阻断服务，页面仍可用
        print(f"[preload] skipped: {exc!r}")


@asynccontextmanager
async def lifespan(app: FastAPI):
    global bg_task
    await _preload()
    bg_task = asyncio.create_task(orch.run_forever())
    yield
    bg_task.cancel()


app = FastAPI(title="etcd 换机面板", lifespan=lifespan)


class StartBody(BaseModel):
    confirm: bool = False


@app.get("/", response_class=HTMLResponse)
async def index(request: Request):
    return templates.TemplateResponse("index.html", {"request": request})


@app.get("/api/state")
async def api_state():
    return await orch.view()


@app.post("/api/start")
async def api_start(body: StartBody):
    if not body.confirm:
        return JSONResponse({"ok": False, "error": "需要 confirm=true 二次确认"}, status_code=400)
    return await orch.start_swap()


@app.post("/api/resume")
async def api_resume():
    return await orch.resume()


@app.post("/api/reset")
async def api_reset():
    return await orch.reset()


@app.post("/api/demo/put")
async def api_demo_put():
    return await orch.demo_put()


@app.get("/api/demo/get")
async def api_demo_get(endpoint: str | None = None, serializable: bool = False):
    ep = endpoint or ENDPOINTS[0]
    try:
        rev, val = await EtcdClient(ep, timeout=6.0).get_one(
            DEMO_KEY, serializable=serializable
        )
        return {"ok": True, "endpoint": ep, "revision": rev, "value": val,
                "mode": "serializable" if serializable else "linearizable"}
    except EtcdError as exc:
        return JSONResponse({"ok": False, "endpoint": ep, "error": str(exc)}, status_code=502)
    except Exception as exc:  # noqa: BLE001 - 连接重置等瞬时故障也要返回 JSON
        return JSONResponse(
            {"ok": False, "endpoint": ep, "error": f"{type(exc).__name__}: {exc}"},
            status_code=502,
        )


@app.get("/healthz")
async def healthz():
    return {"ok": True}
