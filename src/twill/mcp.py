"""
textile_twill.mcp - MCP Unix domain socket transport and LiveKit adapter.
"""

from __future__ import annotations

import asyncio
import contextlib
import importlib
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import anyio
from mcp.shared.message import SessionMessage
from mcp.types import jsonrpc_message_adapter

from twill.transport import (
    close_writer,
    get_default_mcp_socket_path,
    open_unix,
)


@contextlib.asynccontextmanager
async def mcp_uds_streams(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
) -> AsyncIterator[tuple[Any, Any]]:
    """Bridge an asyncio Unix socket pair into MCP memory object streams."""
    read_writer, read_stream = anyio.create_memory_object_stream[
        SessionMessage | Exception
    ](0)
    write_stream, write_reader = anyio.create_memory_object_stream[SessionMessage](0)

    async def _uds_reader() -> None:
        try:
            async with read_writer:
                while line := await reader.readline():
                    stripped = line.strip()
                    if not stripped:
                        continue
                    try:
                        msg = jsonrpc_message_adapter.validate_json(stripped)
                        await read_writer.send(SessionMessage(msg))
                    except (ValueError, TypeError) as err:
                        await read_writer.send(err)
        except (OSError, anyio.ClosedResourceError):
            pass

    async def _uds_writer() -> None:
        try:
            async with write_reader:
                async for session_msg in write_reader:
                    raw = session_msg.message.model_dump_json(
                        by_alias=True, exclude_unset=True
                    )
                    writer.write(raw.encode() + b"\n")
                    await writer.drain()
        except (OSError, anyio.ClosedResourceError):
            pass

    async with anyio.create_task_group() as tg:
        tg.start_soon(_uds_reader)
        tg.start_soon(_uds_writer)
        try:
            yield read_stream, write_stream
        finally:
            tg.cancel_scope.cancel()
            await close_writer(writer)


@contextlib.asynccontextmanager
async def open_mcp_uds_transport(
    socket_path: Path | None = None,
) -> AsyncIterator[tuple[Any, Any]]:
    """Open raw MCP (read_stream, write_stream) transport over Twill's Unix socket."""
    reader, writer = await open_unix(socket_path or get_default_mcp_socket_path())
    async with mcp_uds_streams(reader, writer) as streams:
        yield streams


def create_twill_mcp_server(
    socket_path: Path | None = None,
    *,
    client_session_timeout_seconds: float = 30.0,
) -> Any:
    """Create a LiveKit MCPServer connected to Twill's Unix domain socket."""
    mcp_mod = importlib.import_module("livekit.agents.llm.mcp")

    class TwillSocketServer(mcp_mod.MCPServer):
        def client_streams(self) -> Any:
            return open_mcp_uds_transport(socket_path)

    return TwillSocketServer(
        client_session_timeout_seconds=client_session_timeout_seconds
    )


__all__ = [
    "create_twill_mcp_server",
    "mcp_uds_streams",
    "open_mcp_uds_transport",
]
