import asyncio
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
from hostlink import serve_bridge_side, serve_host_side


async def echo(reader, writer):
    while data := await reader.read(1024):
        writer.write(data)
        await writer.drain()
    writer.close()


def port_of(server) -> int:
    return server.sockets[0].getsockname()[1]


async def test_bytes_cross_both_halves_and_come_back(tmp_path):
    target = await asyncio.start_server(echo, "127.0.0.1", 0)
    link = tmp_path / "link.sock"
    host_side = await serve_host_side(link, port_of(target))
    bridge_side = await serve_bridge_side(link, port=0, bind="127.0.0.1")
    reader, writer = await asyncio.open_connection("127.0.0.1", port_of(bridge_side))
    writer.write(b"hello gateway")
    await writer.drain()
    assert await reader.readexactly(13) == b"hello gateway"
    writer.close()
    for server in (bridge_side, host_side, target):
        server.close()


async def test_a_connection_is_dropped_when_the_host_port_is_closed(tmp_path):
    unused = await asyncio.start_server(echo, "127.0.0.1", 0)
    closed_port = port_of(unused)
    unused.close()
    await unused.wait_closed()
    link = tmp_path / "link.sock"
    host_side = await serve_host_side(link, closed_port)
    bridge_side = await serve_bridge_side(link, port=0, bind="127.0.0.1")
    reader, writer = await asyncio.open_connection("127.0.0.1", port_of(bridge_side))
    assert await asyncio.wait_for(reader.read(), timeout=5) == b""
    writer.close()
    for server in (bridge_side, host_side):
        server.close()
