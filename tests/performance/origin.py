"""单独进程提供可控延迟的本机 HTTP/1.1 页面、直链和故障。"""

from __future__ import annotations

import asyncio
from contextlib import suppress
from functools import lru_cache


@lru_cache(maxsize=10)
def padding(size: int) -> bytes:
    """复用相同大小的响应体。"""
    return b"x" * size


def payload(path: str, failed: set[tuple[str, int]]) -> tuple[bytes, int, int, str]:
    """由测试路径确定性生成内容和状态码。"""
    kind, size, delay, index, error, token = path.strip("/").split("/")
    size, delay, index, error = map(int, (size, delay, index, error))
    if kind == "file":
        return padding(size), 200, delay, "application/octet-stream"
    if kind == "resolve":
        return (
            f"/file/{size}/{delay}/{index}/0/{token}".encode(),
            200,
            delay,
            "text/plain",
        )
    if index % 100 < error and (token, index) not in failed:
        failed.add((token, index))
        return b"retry", 503, delay, "text/plain"
    front = (
        f"<html><title>page-{index:09d}</title><a href='?page={index + 1}'>next</a>"
    ).encode()
    return front + padding(size - len(front) - 7) + b"</html>", 200, delay, "text/html"


async def handle(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    failed: set[tuple[str, int]],
) -> None:
    """按 HTTP 连接响应多个请求。"""
    try:
        while True:
            headers = await reader.readuntil(b"\r\n\r\n")
            path = headers.split(b" ", 2)[1].decode()
            content, code, delay, mime = payload(path, failed)
            if delay:
                await asyncio.sleep(delay / 1000)
            writer.write(
                (
                    f"HTTP/1.1 {code} Response\r\n"
                    f"Content-Type: {mime}; charset=utf-8\r\n"
                    f"Content-Length: {len(content)}\r\n\r\n"
                ).encode()
            )
            writer.write(content)
            await writer.drain()
    except (asyncio.IncompleteReadError, ConnectionError):
        # 关闭 Session 和中断下载测试都会主动断开。
        return
    finally:
        writer.close()
        with suppress(ConnectionError):
            await writer.wait_closed()


async def main() -> None:
    """将自动分配的服务端口交给主控进程。"""
    failed = set()
    server = await asyncio.start_server(
        lambda r, w: handle(r, w, failed), "127.0.0.1", 0, backlog=512
    )
    print(server.sockets[0].getsockname()[1], flush=True)
    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    asyncio.run(main())
