"""Carries TCP from the agents' networks to a few fixed ports on the host loopback.

Each agent sits alone on its own bridge network, and the host firewall drops bridge->host
traffic. Two halves meet on unix sockets in a directory both containers mount:
- `host` runs on the host network: <links>/<port>.sock -> 127.0.0.1:<port>;
- `bridge` runs on every agent's network: 0.0.0.0:<port> -> <links>/<port>.sock.

Usage: hostlink.py host|bridge <links dir> <port>...
"""

from __future__ import annotations

import asyncio
import sys
from collections.abc import Awaitable, Callable
from pathlib import Path

Connect = Callable[[], Awaitable[tuple[asyncio.StreamReader, asyncio.StreamWriter]]]


async def _pipe(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    try:
        while data := await reader.read(65536):
            writer.write(data)
            await writer.drain()
    finally:
        writer.close()


def _forward_to(connect: Connect):
    async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            upstream_reader, upstream_writer = await connect()
        except OSError:
            writer.close()
            return
        await asyncio.gather(_pipe(reader, upstream_writer), _pipe(upstream_reader, writer),
                             return_exceptions=True)

    return handle


async def serve_host_side(link: Path, port: int) -> asyncio.Server:
    link.unlink(missing_ok=True)
    return await asyncio.start_unix_server(
        _forward_to(lambda: asyncio.open_connection("127.0.0.1", port)), str(link))


async def serve_bridge_side(link: Path, port: int, bind: str = "0.0.0.0") -> asyncio.Server:
    return await asyncio.start_server(
        _forward_to(lambda: asyncio.open_unix_connection(str(link))), bind, port)


async def main(side: str, links: Path, ports: list[int]) -> None:
    serve = serve_host_side if side == "host" else serve_bridge_side
    servers = [await serve(links / f"{port}.sock", port) for port in ports]
    print(f"hostlink {side}: ports {ports}", flush=True)
    await asyncio.gather(*(server.serve_forever() for server in servers))


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1], Path(sys.argv[2]), [int(port) for port in sys.argv[3:]]))
