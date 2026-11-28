"""etcd v3 gRPC-JSON 网关的极简异步客户端。

只覆盖换机流程需要的接口：
  - KV Range / Put（含线性一致读参数）
  - Cluster MemberList / MemberAdd(learner) / MemberPromote / MemberRemove
  - Maintenance Status / Hash

gRPC-JSON 网关文档:
  https://etcd.io/docs/latest/dev-guide/api_grpc_gateway/
所有请求 POST 到 /v3/<service>/<method>，body 为 JSON，字段名用 lowerCamelCase。
"""
from __future__ import annotations

import base64
from dataclasses import dataclass
from typing import Any

import httpx


def b64(data: str | bytes) -> str:
    if isinstance(data, str):
        data = data.encode("utf-8")
    return base64.b64encode(data).decode("ascii")


def unb64(data: str | None) -> bytes:
    if not data:
        return b""
    return base64.b64decode(data)


def unb64_str(data: str | None) -> str:
    return unb64(data).decode("utf-8", "replace")


class EtcdError(RuntimeError):
    def __init__(self, method: str, status: int, body: str):
        super().__init__(f"etcd {method} failed: HTTP {status}: {body[:300]}")
        self.method = method
        self.status = status
        self.body = body


@dataclass
class Member:
    id: int
    name: str
    peer_urls: list[str]
    client_urls: list[str]
    is_learner: bool

    @property
    def id_hex(self) -> str:
        return f"{self.id:x}"

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> "Member":
        return cls(
            id=int(d.get("ID", 0)),
            name=d.get("name", ""),
            peer_urls=d.get("peerURLs", []) or [],
            client_urls=d.get("clientURLs", []) or [],
            is_learner=bool(d.get("isLearner", False)),
        )


class EtcdClient:
    """针对单个 endpoint 的客户端；换 endpoint 直接另建实例即可。"""

    def __init__(self, endpoint: str, timeout: float = 10.0):
        if not endpoint.startswith("http"):
            endpoint = f"http://{endpoint}"
        self.endpoint = endpoint.rstrip("/")
        self.timeout = timeout

    async def _call(self, path: str, body: dict[str, Any]) -> dict[str, Any]:
        url = f"{self.endpoint}/v3/{path}"
        async with httpx.AsyncClient(timeout=self.timeout) as cli:
            r = await cli.post(url, json=body)
        if r.status_code != 200:
            raise EtcdError(path, r.status_code, r.text)
        return r.json()

    # ---------------- KV ----------------

    async def put(self, key: str, value: str | bytes) -> dict[str, Any]:
        body = {"key": b64(key), "value": b64(value)}
        return await self._call("kv/put", body)

    async def range(
        self,
        key: str,
        *,
        serializable: bool = False,
        limit: int = 0,
        range_end: str | None = None,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {"key": b64(key)}
        if serializable:
            body["serializable"] = True
        if limit:
            body["limit"] = limit
        if range_end is not None:
            body["range_end"] = b64(range_end)
        return await self._call("kv/range", body)

    async def get_one(self, key: str, *, serializable: bool = False) -> tuple[int, str | None]:
        """返回 (revision, value)；key 不存在时 value=None。"""
        resp = await self.range(key, serializable=serializable, limit=1)
        header_rev = int(resp.get("header", {}).get("revision", 0))
        kvs = resp.get("kvs") or []
        if not kvs:
            return header_rev, None
        return header_rev, unb64_str(kvs[0].get("value"))

    # ---------------- Cluster ----------------

    async def member_list(self) -> list[Member]:
        resp = await self._call("cluster/member/list", {})
        return [Member.from_dict(m) for m in resp.get("members", [])]

    async def member_add(self, peer_url: str, *, is_learner: bool = True) -> Member:
        body: dict[str, Any] = {"peerURLs": [peer_url], "isLearner": is_learner}
        resp = await self._call("cluster/member/add", body)
        member = resp.get("member", {})
        # 新成员此时还没有 name（尚未启动），用 peerURL 兜底
        return Member.from_dict(member)

    async def member_promote(self, member_id: int) -> None:
        await self._call("cluster/member/promote", {"ID": str(member_id)})

    async def member_remove(self, member_id: int) -> None:
        await self._call("cluster/member/remove", {"ID": str(member_id)})

    # ---------------- Maintenance ----------------

    async def status(self) -> dict[str, Any]:
        return await self._call("maintenance/status", {})

    async def hash(self) -> dict[str, Any]:
        return await self._call("maintenance/hash", {})
