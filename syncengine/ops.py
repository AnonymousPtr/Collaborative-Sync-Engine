"""Operation types and identity for the sync engine.

Every operation carries a globally unique ``OpId`` of (lamport, site). Two things
fall out of that pair:

* **Uniqueness** lets any replica dedupe an operation it has already applied, so
  redelivery on reconnect is harmless.
* **A total order** (lamport first, then site id as a tie-break) lets every
  replica independently agree on how to order concurrent insertions at the same
  anchor point. No coordination, no central authority.

The Lamport clock is advanced on every local edit and pulled forward on every
remote one, which guarantees the invariant the RGA integration algorithm relies
on: a node's lamport value is always greater than its origin's.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Optional, Union


@dataclass(frozen=True, order=True)
class OpId:
    """Globally unique, totally ordered operation identifier.

    ``order=True`` gives comparison on (lamport, site) in field order, which is
    exactly the precedence rule concurrent inserts are resolved with.
    """

    lamport: int
    site: str

    def __str__(self) -> str:
        return f"{self.lamport}@{self.site}"

    @classmethod
    def parse(cls, raw: str) -> "OpId":
        lamport, site = raw.split("@", 1)
        return cls(int(lamport), site)


@dataclass(frozen=True)
class Insert:
    """Insert ``value`` immediately after ``origin`` (``None`` = document start)."""

    id: OpId
    value: str
    origin: Optional[OpId]


@dataclass(frozen=True)
class Delete:
    """Tombstone the node identified by ``target``.

    Deletes never remove a node from the sequence. Concurrent inserts may still
    name it as their origin, so the node has to stay addressable forever.
    """

    id: OpId
    target: OpId


Op = Union[Insert, Delete]


def encode_op(op: Op) -> dict:
    """Serialize an operation to a JSON-safe dict for the wire or the op log."""
    if isinstance(op, Insert):
        return {
            "t": "i",
            "id": str(op.id),
            "v": op.value,
            "o": str(op.origin) if op.origin is not None else None,
        }
    if isinstance(op, Delete):
        return {"t": "d", "id": str(op.id), "tg": str(op.target)}
    raise TypeError(f"not an operation: {op!r}")


def decode_op(raw: dict) -> Op:
    """Inverse of :func:`encode_op`."""
    kind = raw["t"]
    if kind == "i":
        origin = raw["o"]
        return Insert(
            id=OpId.parse(raw["id"]),
            value=raw["v"],
            origin=OpId.parse(origin) if origin is not None else None,
        )
    if kind == "d":
        return Delete(id=OpId.parse(raw["id"]), target=OpId.parse(raw["tg"]))
    raise ValueError(f"unknown operation type: {kind!r}")
