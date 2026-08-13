"""A real-time collaborative sync engine built on a hand-rolled RGA CRDT.

Public surface:

    RGA      a single replica of a collaboratively edited string
    Peer     a replica plus the outbox that makes offline editing work
    OpLog    append-only durable log, and time travel by replaying a prefix
    Insert / Delete / OpId   the operation types
"""

from .crdt import RGA, Node
from .oplog import OpLog
from .ops import Delete, Insert, Op, OpId, decode_op, encode_op
from .peer import Peer

__all__ = [
    "RGA",
    "Node",
    "Peer",
    "OpLog",
    "Op",
    "OpId",
    "Insert",
    "Delete",
    "encode_op",
    "decode_op",
]

__version__ = "0.1.0"
