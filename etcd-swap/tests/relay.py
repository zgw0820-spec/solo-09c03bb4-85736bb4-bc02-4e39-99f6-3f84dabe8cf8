"""可开关的 TCP 转发器：模拟"web 到某台 etcd 节点的客户端连接失败/恢复"。

用法：
  python3 relay.py <listen_port> <target_host> <target_port> <cut_file>

- cut_file 不存在：正常双向转发（listen_port -> target）。
- cut_file 存在：新连接立即被关闭，对端表现为连接重置/读失败；
  已建立的连接不受影响（本项目的 web 每次请求都新建连接，故切断即刻生效）。

被转发节点本身的 raft/对等端口不经过这里，集群成员关系与法定人数不受影响，
因此可以确定性地让换机检查阶段的"某台留下节点线性一致读"失败。
"""
from __future__ import annotations

import asyncio
import os
import sys


async def pipe(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    try:
        while True:
            data = await reader.read(65536)
            if not data:
                break
            writer.write(data)
            await writer.drain()
    except Exception:  # noqa: BLE001 - 连接被任一侧重置都正常结束
        pass
    finally:
        try:
            writer.close()
        except Exception:  # noqa: BLE001
            pass


async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter,
                 target_host: str, target_port: int, cut_file: str) -> None:
    if os.path.exists(cut_file):
        writer.close()  # 切断状态：新连接直接拒绝
        return
    try:
        target_reader, target_writer = await asyncio.open_connection(target_host, target_port)
    except Exception:  # noqa: BLE001 - 目标不可达时断开客户端即可
        writer.close()
        return
    await asyncio.gather(
        pipe(reader, target_writer),
        pipe(target_reader, writer),
    )


async def main() -> None:
    listen_port = int(sys.argv[1])
    target_host, target_port = sys.argv[2], int(sys.argv[3])
    cut_file = sys.argv[4]
    server = await asyncio.start_server(
        lambda r, w: handle(r, w, target_host, target_port, cut_file),
        "127.0.0.1", listen_port,
    )
    print(f"[relay] 127.0.0.1:{listen_port} -> {target_host}:{target_port} "
          f"(cut when {cut_file} exists)", flush=True)
    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    asyncio.run(main())
