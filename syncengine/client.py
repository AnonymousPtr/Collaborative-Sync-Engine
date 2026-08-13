"""Async WebSocket client: the transport shell around :class:`Peer`.

All the interesting behaviour is in :class:`syncengine.peer.Peer`. This class only
moves bytes and handles the reconnect handshake, so a dropped connection is an
ordinary event rather than an error path: edits continue against the local
replica, and the outbox drains whenever the socket comes back.
"""

from __future__ import annotations

import asyncio
import json
from typing import List, Optional

import websockets

from .ops import decode_op, encode_op
from .peer import Peer


class SyncClient:
    """A peer that syncs over a real WebSocket connection."""

    def __init__(
        self,
        site: str,
        doc_id: str = "default",
        host: str = "localhost",
        port: int = 8000,
    ) -> None:
        self.peer = Peer(site)
        self.doc_id = doc_id
        self._base = f"ws://{host}:{port}/ws/{doc_id}"
        self._socket: Optional[websockets.WebSocketClientProtocol] = None
        self._reader: Optional[asyncio.Task] = None

    # ------------------------------------------------------------------- reads

    @property
    def text(self) -> str:
        return self.peer.text

    @property
    def online(self) -> bool:
        return self.peer.online

    # -------------------------------------------------------------- connection

    async def connect(self) -> None:
        """Open the socket and take the catch-up, then flush anything queued."""
        url = f"{self._base}?since={self.peer.last_seq}&site={self.peer.site}"
        self._socket = await websockets.connect(url)
        self.peer.go_online()

        catchup = json.loads(await self._socket.recv())
        if catchup.get("type") == "catchup":
            self.peer.receive(
                [decode_op(raw) for raw in catchup["ops"]], up_to_seq=catchup["seq"]
            )

        self._reader = asyncio.create_task(self._read_loop())

        # Anything edited while offline goes out now.
        if self.peer.has_unsent:
            await self.push()

    async def disconnect(self) -> None:
        """Close the socket. Local edits keep working; they queue in the outbox."""
        self.peer.go_offline()
        if self._reader is not None:
            self._reader.cancel()
            self._reader = None
        if self._socket is not None:
            await self._socket.close()
            self._socket = None

    async def _read_loop(self) -> None:
        try:
            async for message in self._socket:
                frame = json.loads(message)
                kind = frame.get("type")
                if kind == "ops":
                    self.peer.receive(
                        [decode_op(raw) for raw in frame["ops"]],
                        up_to_seq=frame.get("seq"),
                    )
                elif kind == "ack":
                    self.peer.ack(up_to_seq=frame.get("seq"))
        except (asyncio.CancelledError, websockets.ConnectionClosed):
            self.peer.go_offline()

    # ------------------------------------------------------------------ edits

    async def insert(self, index: int, value: str) -> None:
        self.peer.insert(index, value)
        if self.peer.online:
            await self.push()

    async def delete(self, index: int, count: int = 1) -> None:
        self.peer.delete(index, count)
        if self.peer.online:
            await self.push()

    async def push(self) -> None:
        """Send the outbox. Silently no-ops while offline."""
        if not self.peer.online or self._socket is None:
            return
        pending: List = self.peer.flush()
        if not pending:
            return
        try:
            await self._socket.send(
                json.dumps({"type": "ops", "ops": [encode_op(op) for op in pending]})
            )
        except websockets.ConnectionClosed:
            # Outbox is intact because only an ack clears it; the ops go out on
            # the next successful connect.
            self.peer.go_offline()
