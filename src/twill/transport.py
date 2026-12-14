"""
textile_twill.transport - Shared Unix domain socket helpers.
"""

from __future__ import annotations

import asyncio
import contextlib
import os
from pathlib import Path


def _default_socket(filename: str) -> Path:
    runtime_dir = os.environ.get("XDG_RUNTIME_DIR") or f"/run/user/{os.getuid()}"
    return Path(runtime_dir) / "textile" / filename


def get_default_socket_path() -> Path:
    """Resolve the default Textile daemon Unix domain socket path."""
    return _default_socket("textile.sock")


def get_default_mcp_socket_path() -> Path:
    """Resolve the default Twill MCP Unix domain socket path."""
    return _default_socket("twill.sock")


async def open_unix(
    target: Path,
    *,
    timeout: float | None = None,
) -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
    """Open an asyncio Unix domain socket connection with clear error reporting."""
    if not target.exists():
        raise RuntimeError(f"Unix socket not found at '{target}'.")
    try:
        coro = asyncio.open_unix_connection(str(target))
        return await (asyncio.wait_for(coro, timeout=timeout) if timeout else coro)
    except (ConnectionRefusedError, FileNotFoundError, OSError) as err:
        raise RuntimeError(f"Unable to connect to socket '{target}': {err}") from err


async def close_writer(writer: asyncio.StreamWriter) -> None:
    """Close an asyncio StreamWriter safely."""
    writer.close()
    with contextlib.suppress(OSError):
        await writer.wait_closed()
