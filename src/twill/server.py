"""
textile_twill.twill - Twill MCP server (UDS and stdio) backed by TextileClient.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import os
import signal
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

from mcp import types
from mcp.server.lowlevel import Server
from mcp.server.stdio import stdio_server

from twill.client import TwillClient
from twill.mcp import mcp_uds_streams
from twill.transport import get_default_mcp_socket_path


def _build_tool_schema(strand: dict[str, Any]) -> types.Tool:
    name = str(strand["name"])
    props = dict(strand.get("parameters") or {})
    raw_required = list(strand.get("required_parameters") or [])
    props["otp"] = {
        "type": "string",
        "description": (
            "Optional 6-digit confirmation code. If confirmation is required, "
            "call without this parameter first to trigger the notification, "
            "then ask the user and call again with otp='<code_from_user>'."
        ),
    }
    desc = str(strand.get("description") or "").strip()
    if strand.get("confirm"):
        desc = f"[CONFIRMATION REQUIRED] {desc}".strip()
    tier = str(strand.get("tier") or "").strip()
    if tier:
        desc = f"[{tier.upper()}] {desc}".strip()

    return types.Tool(
        name=name,
        description=desc,
        input_schema={
            "type": "object",
            "properties": props,
            "required": raw_required,
        },
    )


async def _handle_list_tools(
    client: TwillClient,
    _ctx: Any,
    _params: types.PaginatedRequestParams | None,
) -> types.ListToolsResult:
    strands = await client.list_strands()
    return types.ListToolsResult(tools=[_build_tool_schema(s) for s in strands])


async def _handle_call_tool(
    client: TwillClient,
    _ctx: Any,
    params: types.CallToolRequestParams,
) -> types.CallToolResult:
    clean_args = dict(params.arguments or {})
    otp_val = clean_args.pop("otp", None)
    otp = str(otp_val) if otp_val is not None else None
    caller = os.getenv("TEXTILE_CALLER", "twill_mcp")
    req_params: dict[str, Any] = {
        "strand": params.name,
        "args": clean_args,
        "caller": caller,
    }
    if otp is not None:
        req_params["otp"] = otp
    try:
        data = await client.request("strands.call", req_params)
        output = str((data or {}).get("output", ""))
        if (data or {}).get("confirmation_required"):
            return types.CallToolResult(
                content=[types.TextContent(type="text", text=output)],
                is_error=False,
            )
        if output.startswith("Error:"):
            return types.CallToolResult(
                content=[types.TextContent(type="text", text=output)],
                is_error=True,
            )
        return types.CallToolResult(
            content=[types.TextContent(type="text", text=output)],
            is_error=False,
        )
    except (OSError, RuntimeError, ValueError, TypeError, KeyError) as err:
        return types.CallToolResult(
            content=[types.TextContent(type="text", text=f"Error: {err}")],
            is_error=True,
        )


def create_twill_server(client: TwillClient | None = None) -> Server:
    """Create MCP Server bridging JSON-RPC to Textile's Unix domain socket."""
    active_client = client or TwillClient()
    return Server(
        "textile-twill",
        instructions="Textile Desktop capability fabric over Unix domain socket.",
        on_list_tools=lambda ctx, params: _handle_list_tools(
            active_client, ctx, params
        ),
        on_call_tool=lambda ctx, params: _handle_call_tool(active_client, ctx, params),
    )


async def run_twill_stdio(client: TwillClient | None = None) -> None:
    """Run MCP server over stdio."""
    app = create_twill_server(client)
    async with stdio_server() as (read_stream, write_stream):
        await app.run(read_stream, write_stream, app.create_initialization_options())


@contextlib.asynccontextmanager
async def serve_twill_uds(
    socket_path: Path | None = None,
    client: TwillClient | None = None,
) -> AsyncIterator[Path]:
    """Start a persistent Twill MCP server listening on a Unix domain socket."""
    target_path = socket_path or get_default_mcp_socket_path()
    target_path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    target_path.unlink(missing_ok=True)
    active_client = client or TwillClient()

    async def _handle_conn(
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        app = create_twill_server(active_client)
        async with mcp_uds_streams(reader, writer) as (read_stream, write_stream):
            await app.run(
                read_stream, write_stream, app.create_initialization_options()
            )

    server = await asyncio.start_unix_server(_handle_conn, path=str(target_path))
    with contextlib.suppress(OSError):
        target_path.chmod(0o600)
    try:
        yield target_path
    finally:
        server.close()
        await server.wait_closed()
        target_path.unlink(missing_ok=True)


async def run_twill_uds(
    socket_path: Path | None = None,
    client: TwillClient | None = None,
) -> None:
    """Run the Twill MCP Unix domain socket server until cancelled."""
    async with serve_twill_uds(socket_path=socket_path, client=client):
        await asyncio.Future()


def main() -> None:
    """CLI entrypoint for textile-twill MCP server (UDS by default, or --stdio)."""
    parser = argparse.ArgumentParser(
        prog="textile-twill",
        description="Textile Twill MCP server over Unix domain socket or stdio.",
    )
    parser.add_argument(
        "--stdio",
        action="store_true",
        help="Serve MCP over stdin/stdout instead of a Unix domain socket.",
    )
    parser.add_argument(
        "--socket",
        type=Path,
        default=None,
        help="Unix domain socket path (default: $XDG_RUNTIME_DIR/textile/twill.sock).",
    )
    args = parser.parse_args()

    def _stop(_signum: int, _frame: Any) -> None:
        raise KeyboardInterrupt

    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)
    with contextlib.suppress(KeyboardInterrupt):
        if args.stdio:
            asyncio.run(run_twill_stdio())
        else:
            asyncio.run(run_twill_uds(socket_path=args.socket))


if __name__ == "__main__":
    main()


__all__ = [
    "create_twill_server",
    "main",
    "run_twill_stdio",
    "run_twill_uds",
    "serve_twill_uds",
]
