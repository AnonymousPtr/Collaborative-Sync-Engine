"""RGA (Replicated Growable Array): a sequence CRDT, implemented from scratch.

The document is a flat list of nodes. Each node is anchored to the node it was
inserted after (its *origin*), so the list is really a tree flattened into
sequence order, depth-first, with siblings in descending ``OpId`` order.

Integration rule for ``Insert(id, value, origin)``:

    start just after ``origin``, then walk right while the node under the cursor
    has a *higher* OpId than the one being inserted. Insert at the first node
    with a lower OpId.

That single rule is what makes the whole thing converge, and it works because of
one invariant: **a node's lamport value always exceeds its origin's**. A site can
only anchor to a node it has already applied, and applying a node pulls the local
clock to at least that node's lamport before the next edit increments it.

Two consequences follow, and together they are the correctness argument:

1. Every node in a subtree has a higher OpId than the subtree's root, so the walk
   skips whole subtrees atomically. It cannot stop partway inside one: to stop
   inside a subtree the new OpId would have to exceed a descendant's while being
   below the root's, and descendants are strictly above the root.
2. Siblings therefore land in descending OpId order at every replica, regardless
   of the order the operations arrived in.

Delivery order is free: operations arriving before their dependencies are parked
in a pending buffer and drained as soon as the gap fills. Combined with dedupe by
OpId, that makes ``apply`` idempotent and commutative, which is what lets a
client dump its whole offline backlog on reconnect without coordination.

Cost note: ``nodes`` is a Python list and locating an origin is a linear scan, so
integration is O(n) per operation. Fine for a document-sized sequence and it
keeps the algorithm legible; a production engine would index nodes into a
balanced tree or skip list to get O(log n).
"""

from __future__ import annotations

from typing import Dict, List, Optional

from .ops import Delete, Insert, Op, OpId


class Node:
    """One character in the sequence. Tombstoned, never removed."""

    __slots__ = ("id", "value", "origin", "deleted")

    def __init__(self, id: OpId, value: str, origin: Optional[OpId]) -> None:
        self.id = id
        self.value = value
        self.origin = origin
        self.deleted = False

    def __repr__(self) -> str:  # pragma: no cover - debugging aid
        mark = "-" if self.deleted else "+"
        return f"<Node {mark}{self.value!r} {self.id}>"


class RGA:
    """A single replica of a collaboratively edited string."""

    def __init__(self, site: str) -> None:
        if "@" in site:
            raise ValueError("site id must not contain '@'")
        self.site = site
        self.clock = 0
        self.nodes: List[Node] = []
        self._by_id: Dict[OpId, Node] = {}
        self._applied: set = set()
        self._pending: List[Op] = []

    # ------------------------------------------------------------------ reads

    @property
    def text(self) -> str:
        """The visible document, tombstones excluded."""
        return "".join(n.value for n in self.nodes if not n.deleted)

    @property
    def pending_count(self) -> int:
        """Operations parked waiting on a dependency that has not arrived."""
        return len(self._pending)

    def visible(self) -> List[Node]:
        return [n for n in self.nodes if not n.deleted]

    def __len__(self) -> int:
        return len(self.visible())

    # ------------------------------------------------------------ local edits

    def local_insert(self, index: int, value: str) -> List[Insert]:
        """Insert ``value`` at visible ``index``. Returns the ops to broadcast."""
        vis = self.visible()
        if not 0 <= index <= len(vis):
            raise IndexError(f"insert index {index} out of range for length {len(vis)}")

        ops: List[Insert] = []
        origin = vis[index - 1].id if index > 0 else None
        for offset, char in enumerate(value):
            self.clock += 1
            op = Insert(id=OpId(self.clock, self.site), value=char, origin=origin)
            self._integrate_insert(op)
            self._applied.add(op.id)
            ops.append(op)
            origin = op.id  # chain, so the string stays in order
        return ops

    def local_delete(self, index: int, count: int = 1) -> List[Delete]:
        """Tombstone ``count`` characters starting at visible ``index``."""
        vis = self.visible()
        if not 0 <= index < len(vis):
            raise IndexError(f"delete index {index} out of range for length {len(vis)}")
        if index + count > len(vis):
            raise IndexError(f"delete of {count} at {index} exceeds length {len(vis)}")

        ops: List[Delete] = []
        for node in vis[index : index + count]:
            self.clock += 1
            op = Delete(id=OpId(self.clock, self.site), target=node.id)
            self._integrate_delete(op)
            self._applied.add(op.id)
            ops.append(op)
        return ops

    # ----------------------------------------------------------- remote edits

    def apply(self, op: Op) -> bool:
        """Apply a (possibly remote, possibly duplicate, possibly early) op.

        Returns True if it landed, False if it was a duplicate or got parked
        waiting on a dependency. Safe to call with the same op any number of
        times and in any order.
        """
        if op.id in self._applied:
            return False
        if not self._deps_met(op):
            self._pending.append(op)
            return False

        self._integrate(op)
        self._applied.add(op.id)
        self.clock = max(self.clock, op.id.lamport)
        self._drain_pending()
        return True

    def apply_many(self, ops) -> int:
        """Apply a batch, returning how many landed."""
        return sum(1 for op in ops if self.apply(op))

    # -------------------------------------------------------------- internals

    def _deps_met(self, op: Op) -> bool:
        if isinstance(op, Insert):
            return op.origin is None or op.origin in self._by_id
        if isinstance(op, Delete):
            return op.target in self._by_id
        raise TypeError(f"not an operation: {op!r}")

    def _drain_pending(self) -> None:
        """Repeatedly retry parked ops until a full pass makes no progress."""
        progress = True
        while progress:
            progress = False
            for op in list(self._pending):
                if op.id in self._applied:
                    self._pending.remove(op)
                    continue
                if self._deps_met(op):
                    self._pending.remove(op)
                    self._integrate(op)
                    self._applied.add(op.id)
                    self.clock = max(self.clock, op.id.lamport)
                    progress = True

    def _integrate(self, op: Op) -> None:
        if isinstance(op, Insert):
            self._integrate_insert(op)
        elif isinstance(op, Delete):
            self._integrate_delete(op)
        else:
            raise TypeError(f"not an operation: {op!r}")

    def _index_of(self, op_id: OpId) -> int:
        for i, node in enumerate(self.nodes):
            if node.id == op_id:
                return i
        raise KeyError(f"no node with id {op_id}")

    def _integrate_insert(self, op: Insert) -> None:
        """Place a node using the RGA ordering rule described in the module docstring."""
        cursor = 0 if op.origin is None else self._index_of(op.origin) + 1

        # Skip any node that outranks us. Each such node is either a
        # higher-precedence sibling or a member of one's subtree; both must stay
        # to our left.
        while cursor < len(self.nodes) and self.nodes[cursor].id > op.id:
            cursor += 1

        node = Node(op.id, op.value, op.origin)
        self.nodes.insert(cursor, node)
        self._by_id[op.id] = node

    def _integrate_delete(self, op: Delete) -> None:
        # Idempotent by construction: setting an already-set flag is a no-op,
        # which is why redelivered deletes need no special handling.
        self._by_id[op.target].deleted = True
