"""Client-side replica: a local RGA plus the bookkeeping offline editing needs.

Deliberately transport-free. Everything about surviving a disconnect lives here
rather than in the WebSocket layer, which means the offline and reconnect
behaviour can be tested by simulating a partition in-process, with no sockets and
no timing games. :mod:`syncengine.client` is the thin async shell that moves
bytes for it.

Two pieces of state carry a peer across a disconnect:

``outbox``
    Local operations the server has not acknowledged. Edits keep landing in the
    local replica while offline, so the UI never blocks on the network; the outbox
    is what gets flushed on reconnect. Only an explicit ack clears it, so an op
    that dies with a dropped connection is resent rather than lost.

``last_seq``
    Cursor into the server's log. On reconnect the peer asks for everything after
    it, which is how it picks up edits made by others while it was away.

Neither side of that exchange needs ordering guarantees, because ``RGA.apply`` is
idempotent and commutative. Resending an op the server already has is a no-op;
receiving one we already applied is a no-op.
"""

from __future__ import annotations

from typing import List, Optional

from .crdt import RGA
from .ops import Op


class Peer:
    """A local replica with an outbox for offline edits."""

    def __init__(self, site: str) -> None:
        self.rga = RGA(site)
        self.outbox: List[Op] = []
        self.last_seq = 0
        self.online = False

    # ------------------------------------------------------------------- reads

    @property
    def site(self) -> str:
        return self.rga.site

    @property
    def text(self) -> str:
        return self.rga.text

    def __len__(self) -> int:
        return len(self.rga)

    # ------------------------------------------------------------ local edits

    def insert(self, index: int, value: str) -> List[Op]:
        """Edit locally and queue for broadcast. Works online or off."""
        ops = self.rga.local_insert(index, value)
        self.outbox.extend(ops)
        return ops

    def delete(self, index: int, count: int = 1) -> List[Op]:
        ops = self.rga.local_delete(index, count)
        self.outbox.extend(ops)
        return ops

    # ---------------------------------------------------------------- syncing

    def receive(self, ops, up_to_seq: Optional[int] = None) -> int:
        """Apply operations from the server, advancing the log cursor."""
        landed = self.rga.apply_many(ops)
        if up_to_seq is not None:
            self.last_seq = max(self.last_seq, up_to_seq)
        return landed

    def flush(self) -> List[Op]:
        """The operations to send. Stays in the outbox until acked."""
        return list(self.outbox)

    def ack(self, up_to_seq: Optional[int] = None) -> None:
        """Server confirmed our flush; drop the outbox and advance the cursor."""
        self.outbox.clear()
        if up_to_seq is not None:
            self.last_seq = max(self.last_seq, up_to_seq)

    # ------------------------------------------------- connection transitions

    def go_offline(self) -> None:
        self.online = False

    def go_online(self) -> None:
        self.online = True

    @property
    def has_unsent(self) -> bool:
        return bool(self.outbox)
