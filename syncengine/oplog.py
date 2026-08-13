"""Append-only operation log, with time-travel by replay.

The log is the durable truth for a document; the RGA is just a materialized view
of it. Because operations are commutative and idempotent, rebuilding any past
version is a matter of replaying a prefix of the log into a fresh replica. No
snapshots, no undo stack, no inverse operations.

The server assigns each operation a monotonic ``seq`` on arrival. That sequence is
an arbitrary linearization, not causal truth (the CRDT does not need one), but it
gives two useful things: a stable cursor for "send me everything I missed since
seq N" on reconnect, and a version number for time-travel.
"""

from __future__ import annotations

import json
import sqlite3
from typing import Iterator, List, Optional, Tuple

from .crdt import RGA
from .ops import Op, OpId, decode_op, encode_op

_SCHEMA = """
CREATE TABLE IF NOT EXISTS ops (
    doc_id  TEXT    NOT NULL,
    seq     INTEGER NOT NULL,
    op_id   TEXT    NOT NULL,
    payload TEXT    NOT NULL,
    PRIMARY KEY (doc_id, seq)
);
CREATE UNIQUE INDEX IF NOT EXISTS ops_identity ON ops (doc_id, op_id);
"""


class OpLog:
    """Durable append-only log for one document.

    Pass ``path=None`` for an in-memory log (tests, ephemeral demos).
    """

    def __init__(self, doc_id: str = "default", path: Optional[str] = None) -> None:
        self.doc_id = doc_id
        self._conn = sqlite3.connect(path or ":memory:", check_same_thread=False)
        self._conn.executescript(_SCHEMA)
        self._conn.commit()
        self._seen = {
            OpId.parse(row[0])
            for row in self._conn.execute(
                "SELECT op_id FROM ops WHERE doc_id = ?", (self.doc_id,)
            )
        }
        self._head = self._conn.execute(
            "SELECT COALESCE(MAX(seq), 0) FROM ops WHERE doc_id = ?", (self.doc_id,)
        ).fetchone()[0]

    # ------------------------------------------------------------------ writes

    def append(self, op: Op) -> Optional[int]:
        """Append an operation. Returns its seq, or None if already logged.

        Deduping here is what makes a client's reconnect flush safe: it can
        resend its entire outbox without risk of the document seeing an edit
        twice.
        """
        if op.id in self._seen:
            return None
        self._head += 1
        self._conn.execute(
            "INSERT INTO ops (doc_id, seq, op_id, payload) VALUES (?, ?, ?, ?)",
            (self.doc_id, self._head, str(op.id), json.dumps(encode_op(op))),
        )
        self._conn.commit()
        self._seen.add(op.id)
        return self._head

    # ------------------------------------------------------------------- reads

    @property
    def head(self) -> int:
        """Seq of the most recent operation; 0 when empty."""
        return self._head

    def __len__(self) -> int:
        return self._head

    def since(self, seq: int) -> List[Tuple[int, Op]]:
        """Every (seq, op) with seq greater than the cursor, in order.

        This is the reconnect catch-up path.
        """
        return [
            (row[0], decode_op(json.loads(row[1])))
            for row in self._conn.execute(
                "SELECT seq, payload FROM ops WHERE doc_id = ? AND seq > ? ORDER BY seq",
                (self.doc_id, seq),
            )
        ]

    def all(self) -> List[Tuple[int, Op]]:
        return self.since(0)

    def replay_to(self, version: Optional[int] = None) -> RGA:
        """Rebuild the document as of ``version`` (default: latest).

        Returns a fresh replica, so the caller can inspect ``.text`` at any point
        in the document's history.
        """
        target = self._head if version is None else version
        replica = RGA(site="replay")
        for seq, op in self.all():
            if seq > target:
                break
            replica.apply(op)
        return replica

    def text_at(self, version: Optional[int] = None) -> str:
        """Convenience: the visible document as of ``version``."""
        return self.replay_to(version).text

    def history(self) -> Iterator[dict]:
        """Every version with the text it produced. Drives the demo's scrubber."""
        replica = RGA(site="replay")
        for seq, op in self.all():
            replica.apply(op)
            yield {"version": seq, "op": encode_op(op), "text": replica.text}

    def close(self) -> None:
        self._conn.close()
