"""WebSocket fan-out server.

The server is intentionally dumb. It does not merge, transform, or resolve
anything: it assigns each incoming operation a sequence number, appends it to the
document's log, and fans it out. All convergence happens in the replicas. That is
the whole point of choosing a CRDT over operational transformation, and it is why
this process can be restarted, duplicated, or load-balanced without a coordinator.

Protocol, JSON over one socket per (document, site):

    server -> client   {"type": "catchup", "ops": [...], "seq": N}
    client -> server   {"type": "ops", "ops": [...]}
    server -> client   {"type": "ack", "seq": N}
    server -> client   {"type": "ops", "ops": [...], "seq": N}   (from other peers)

A client connects with ``?since=N`` to receive only what it missed, which is the
same path used for a first connection (``since=0``) and for a reconnect after an
offline stretch.
"""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Dict, List, Optional, Set

from fastapi import FastAPI, HTTPException, Query, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

from .oplog import OpLog
from .ops import decode_op, encode_op

DEMO_DIR = Path(__file__).resolve().parent.parent / "demo"


class DocRoom:
    """One document: its log, and everyone currently watching it."""

    def __init__(self, doc_id: str, path: Optional[str] = None) -> None:
        self.doc_id = doc_id
        self.oplog = OpLog(doc_id=doc_id, path=path)
        self.sockets: Set[WebSocket] = set()
        self._lock = asyncio.Lock()

    async def ingest(self, raw_ops: List[dict], sender: WebSocket) -> int:
        """Log new operations and fan them out. Returns the resulting head seq."""
        async with self._lock:
            accepted = []
            for raw in raw_ops:
                op = decode_op(raw)
                if self.oplog.append(op) is not None:
                    accepted.append(raw)
            head = self.oplog.head

        if accepted:
            await self._broadcast(
                {"type": "ops", "ops": accepted, "seq": head}, exclude=sender
            )
        return head

    async def _broadcast(self, message: dict, exclude: Optional[WebSocket] = None) -> None:
        dead = []
        for socket in list(self.sockets):
            if socket is exclude:
                continue
            try:
                await socket.send_json(message)
            except Exception:
                # A peer that vanished mid-broadcast loses nothing: it will ask
                # for everything after its cursor when it reconnects.
                dead.append(socket)
        for socket in dead:
            self.sockets.discard(socket)


def create_app(db_path: Optional[str] = None) -> FastAPI:
    app = FastAPI(
        title="Collaborative Sync Engine",
        description="Real-time collaborative editing over a hand-rolled RGA CRDT.",
    )
    rooms: Dict[str, DocRoom] = {}

    def room(doc_id: str) -> DocRoom:
        if doc_id not in rooms:
            rooms[doc_id] = DocRoom(doc_id, path=db_path)
        return rooms[doc_id]

    if DEMO_DIR.exists():
        app.mount("/assets", StaticFiles(directory=DEMO_DIR), name="assets")

    # ------------------------------------------------------------------ routes

    @app.get("/")
    async def index():
        page = DEMO_DIR / "index.html"
        if page.exists():
            return FileResponse(page)
        return JSONResponse({"service": "sync-engine", "demo": "not installed"})

    @app.get("/api/docs/{doc_id}/text")
    async def get_text(doc_id: str):
        log = room(doc_id).oplog
        return {"doc_id": doc_id, "version": log.head, "text": log.text_at()}

    @app.get("/api/docs/{doc_id}/at/{version}")
    async def get_version(doc_id: str, version: int):
        """Time travel: the document as it stood at any past version."""
        log = room(doc_id).oplog
        if version < 0 or version > log.head:
            raise HTTPException(
                status_code=404,
                detail=f"version {version} out of range (0..{log.head})",
            )
        return {"doc_id": doc_id, "version": version, "text": log.text_at(version)}

    @app.get("/api/docs/{doc_id}/history")
    async def get_history(doc_id: str):
        return {"doc_id": doc_id, "history": list(room(doc_id).oplog.history())}

    @app.websocket("/ws/{doc_id}")
    async def sync_socket(
        websocket: WebSocket,
        doc_id: str,
        since: int = Query(0, ge=0),
        site: str = Query("anon"),
    ):
        await websocket.accept()
        doc = room(doc_id)
        doc.sockets.add(websocket)

        try:
            # Catch-up: everything the client missed while it was away. On a first
            # connection since=0, so this replays the document from scratch.
            missed = doc.oplog.since(since)
            await websocket.send_json(
                {
                    "type": "catchup",
                    "ops": [encode_op(op) for _, op in missed],
                    "seq": doc.oplog.head,
                }
            )

            while True:
                message = await websocket.receive_json()
                if message.get("type") != "ops":
                    continue
                head = await doc.ingest(message.get("ops", []), sender=websocket)
                await websocket.send_json({"type": "ack", "seq": head})

        except WebSocketDisconnect:
            pass
        finally:
            doc.sockets.discard(websocket)

    return app


app = create_app()
