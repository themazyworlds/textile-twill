"""
Unit & integration tests for textile-twill.
"""

from __future__ import annotations

import asyncio
from pathlib import Path

import orjson
import pytest
from mcp import ClientSession, types

from twill import (
    CordSignal,
    TwillClient,
    open_mcp_uds_transport,
    serve_twill_uds,
)


@pytest.mark.asyncio
async def test_client_strands_and_subscribe(tmp_path: Path) -> None:
    sock_path = tmp_path / "textile.sock"

    async def _handle_conn(
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        try:
            line = await reader.readline()
            req = orjson.loads(line)
            action = req.get("action")
            if action == "ping":
                writer.write(
                    orjson.dumps({"id": req["id"], "success": True, "data": "pong"})
                    + b"\n"
                )
            elif action == "strands.list":
                data = [{"name": "hello_world", "description": "Greet"}]
                writer.write(
                    orjson.dumps({"id": req["id"], "success": True, "data": data})
                    + b"\n"
                )
            elif action == "strands.call":
                res = {"output": "hello shuttle", "confirmation_required": False}
                writer.write(
                    orjson.dumps({"id": req["id"], "success": True, "data": res})
                    + b"\n"
                )
            elif action == "stream.subscribe":
                writer.write(
                    orjson.dumps(
                        {"id": req["id"], "success": True, "streaming": True}
                    )
                    + b"\n"
                )
                frame = {
                    "data": {
                        "yarn": "sensors",
                        "cord": "battery",
                        "topic": "battery.low",
                        "level": "warn",
                        "message": "19%",
                    }
                }
                writer.write(orjson.dumps(frame) + b"\n")
            await writer.drain()
            await asyncio.sleep(0.05)
        finally:
            writer.close()

    server = await asyncio.start_unix_server(_handle_conn, path=str(sock_path))
    try:
        async with TwillClient(
            event_socket_path=sock_path, reconnect_delay=0.05
        ) as client:
            assert await client.ping() == "pong"
            strands = await client.list_strands()
            assert [s["name"] for s in strands] == ["hello_world"]
            res = await client.run_strand("hello_world")
            assert res["output"] == "hello shuttle"

            received: list[CordSignal] = []
            async for sig in client.subscribe(min_level="warn", reconnect=False):
                received.append(sig)
                break
            assert len(received) == 1
            assert received[0].topic == "battery.low"
    finally:
        server.close()
        await server.wait_closed()


@pytest.mark.asyncio
async def test_twill_uds_server_list_and_call_tools(tmp_path: Path) -> None:
    daemon_sock = tmp_path / "textile.sock"
    twill_sock = tmp_path / "twill.sock"

    async def _handle_daemon(
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        try:
            line = await reader.readline()
            req = orjson.loads(line)
            action = req.get("action")
            if action == "strands.list":
                data = [
                    {
                        "name": "hello_world",
                        "description": "Say hello",
                        "parameters": {"name": {"type": "string"}},
                        "required_parameters": [],
                    }
                ]
                writer.write(
                    orjson.dumps({"id": req["id"], "success": True, "data": data})
                    + b"\n"
                )
            elif action == "strands.call":
                name_arg = req.get("params", {}).get("args", {}).get("name", "world")
                res = {"output": f"hello {name_arg}", "confirmation_required": False}
                writer.write(
                    orjson.dumps({"id": req["id"], "success": True, "data": res})
                    + b"\n"
                )
            await writer.drain()
        finally:
            writer.close()

    daemon_srv = await asyncio.start_unix_server(_handle_daemon, path=str(daemon_sock))
    try:
        client = TwillClient(event_socket_path=daemon_sock)
        async with (
            serve_twill_uds(socket_path=twill_sock, client=client),
            open_mcp_uds_transport(twill_sock) as (read_stream, write_stream),
            ClientSession(read_stream, write_stream) as session,
        ):
            await session.initialize()
            tools_res = await session.list_tools()
            assert [t.name for t in tools_res.tools] == ["hello_world"]

            call_res = await session.call_tool(
                "hello_world", arguments={"name": "twill"}
            )
            assert not call_res.is_error
            first = call_res.content[0]
            assert isinstance(first, types.TextContent)
            assert first.text == "hello shuttle"
    finally:
        daemon_srv.close()
        await daemon_srv.wait_closed()
