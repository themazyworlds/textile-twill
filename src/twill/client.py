"""
textile_twill.client - Async Python client for Textile's strands and @cord events.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Self

import orjson

from twill.transport import (
    close_writer,
    get_default_socket_path,
    open_unix,
)


@dataclass(frozen=True, slots=True)
class CordSignal:
    """Typed @cord event received from Textile's Unix domain socket."""

    yarn: str
    cord: str
    topic: str
    message: str
    level: str = "info"
    data: Any = None
    event_id: str = ""
    timestamp: str = ""

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> Self:
        """Construct a CordSignal from a decoded NDJSON frame payload."""
        return cls(
            yarn=str(raw.get("yarn", "")),
            cord=str(raw.get("cord", "")),
            topic=str(raw.get("topic", "")),
            message=str(raw.get("message", "")),
            level=str(raw.get("level", "info")),
            data=raw.get("data"),
            event_id=str(raw.get("event_id", "")),
            timestamp=str(raw.get("timestamp", "")),
        )


class TwillClient:
    """Async Python client for Textile's strands, yarns, and @cord event stream."""

    def __init__(
        self,
        *,
        event_socket_path: Path | None = None,
        timeout: float = 30.0,
        reconnect_delay: float = 1.0,
    ) -> None:
        self.event_socket_path = event_socket_path or get_default_socket_path()
        self.timeout = timeout
        self.reconnect_delay = reconnect_delay
        self._req_id: int = 0

    def _next_id(self) -> int:
        self._req_id += 1
        return self._req_id

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *args: object) -> None:
        pass

    async def ping(self) -> Any:
        """Ping the Textile daemon."""
        return await self.request("ping")

    async def status(self) -> dict[str, Any]:
        """Return daemon runtime status and loaded capability metrics."""
        return dict(await self.request("daemon.status"))

    async def list_strands(self) -> list[dict[str, Any]]:
        """List all enabled @strand definitions on the daemon."""
        return list(await self.request("strands.list"))

    async def run_strand(
        self,
        name: str,
        args: dict[str, Any] | None = None,
        *,
        otp: str | None = None,
    ) -> dict[str, Any]:
        """Execute a @strand on the daemon and return its result payload."""
        params: dict[str, Any] = {"strand": name, "args": args or {}}
        if otp is not None:
            params["otp"] = otp
        return dict(await self.request("strands.call", params))

    async def list_cords(self) -> list[dict[str, Any]]:
        """List all registered @cord definitions on the daemon."""
        return list(await self.request("cords.list"))

    async def recent_cords(
        self,
        *,
        limit: int = 20,
        min_level: str | None = None,
    ) -> list[CordSignal]:
        """Return recent buffered @cord signals from the daemon."""
        raw = await self.request(
            "cords.recent",
            {"limit": limit, "min_level": min_level},
        )
        return [CordSignal.from_dict(item) for item in raw if isinstance(item, dict)]

    async def trigger_cord(self, name: str) -> list[CordSignal]:
        """Manually trigger a @cord by name and return emitted signals."""
        raw = await self.request("cords.trigger", {"name": name})
        return [CordSignal.from_dict(item) for item in raw if isinstance(item, dict)]

    async def _send_rpc(
        self,
        action: str,
        params: dict[str, Any] | None = None,
    ) -> tuple[asyncio.StreamReader, asyncio.StreamWriter, Any]:
        reader, writer = await open_unix(self.event_socket_path, timeout=self.timeout)
        payload = {"id": self._next_id(), "action": action, "params": params or {}}
        try:
            writer.write(orjson.dumps(payload) + b"\n")
            await writer.drain()
            line = await asyncio.wait_for(reader.readline(), timeout=self.timeout)
            if not line:
                raise RuntimeError("Textile daemon closed socket without responding.")
            res = orjson.loads(line)
            if not isinstance(res, dict) or not res.get("success"):
                err = res.get("error") if isinstance(res, dict) else "Invalid response"
                raise RuntimeError(str(err or "Unknown Textile daemon error"))
            return reader, writer, res.get("data")
        except BaseException:
            await close_writer(writer)
            raise

    async def request(
        self,
        action: str,
        params: dict[str, Any] | None = None,
    ) -> Any:
        """Send an NDJSON RPC request to Textile's Unix domain socket."""
        _, writer, data = await self._send_rpc(action, params)
        await close_writer(writer)
        return data

    async def _subscribe_once(
        self,
        *,
        topics: list[str] | None,
        yarns: list[str] | None,
        min_level: str | None,
        replay: int,
    ) -> AsyncIterator[CordSignal]:
        reader, writer, _ = await self._send_rpc(
            "stream.subscribe",
            {
                "topics": topics or [],
                "yarns": yarns or [],
                "min_level": min_level,
                "replay": replay,
            },
        )
        try:
            while line := await reader.readline():
                stripped = line.strip()
                if not stripped:
                    continue
                frame = orjson.loads(stripped)
                if isinstance(frame, dict) and isinstance(frame.get("data"), dict):
                    yield CordSignal.from_dict(frame["data"])
        finally:
            await close_writer(writer)

    async def subscribe(
        self,
        *,
        topics: list[str] | None = None,
        yarns: list[str] | None = None,
        min_level: str | None = None,
        replay: int = 0,
        reconnect: bool = True,
    ) -> AsyncIterator[CordSignal]:
        """Subscribe to live @cord signals over Textile's Unix domain socket."""
        while True:
            try:
                async for signal in self._subscribe_once(
                    topics=topics,
                    yarns=yarns,
                    min_level=min_level,
                    replay=replay,
                ):
                    yield signal
                if not reconnect:
                    return
            except asyncio.CancelledError:
                raise
            except (OSError, ValueError, RuntimeError):
                if not reconnect:
                    raise
            await asyncio.sleep(self.reconnect_delay)


__all__ = [
    "CordSignal",
    "TwillClient",
]
