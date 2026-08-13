"""Unit behaviour of the RGA: sequencing, tombstones, tie-breaks, idempotency."""

from syncengine import RGA
from syncengine.ops import Delete, Insert, OpId


def test_local_insert_builds_text_in_order():
    doc = RGA("a")
    doc.local_insert(0, "hello")
    assert doc.text == "hello"


def test_insert_in_middle_and_at_edges():
    doc = RGA("a")
    doc.local_insert(0, "ac")
    doc.local_insert(1, "b")
    assert doc.text == "abc"
    doc.local_insert(3, "d")
    assert doc.text == "abcd"
    doc.local_insert(0, "z")
    assert doc.text == "zabcd"


def test_delete_tombstones_rather_than_removing():
    doc = RGA("a")
    doc.local_insert(0, "abc")
    doc.local_delete(1)
    assert doc.text == "ac"
    # The node is still present in the sequence, just invisible. Concurrent
    # inserts may still reference it as an origin.
    assert len(doc.nodes) == 3
    assert sum(1 for n in doc.nodes if n.deleted) == 1


def test_delete_range():
    doc = RGA("a")
    doc.local_insert(0, "abcdef")
    doc.local_delete(1, 3)
    assert doc.text == "aef"


def test_insert_after_deleted_position_still_converges():
    """A deleted node stays addressable, so an insert anchored to it survives."""
    a, b = RGA("a"), RGA("b")
    ops = a.local_insert(0, "abc")
    b.apply_many(ops)

    del_ops = a.local_delete(1)  # a deletes 'b'
    ins_ops = b.local_insert(2, "X")  # b, unaware, inserts after 'b'

    a.apply_many(ins_ops)
    b.apply_many(del_ops)
    assert a.text == b.text


def test_concurrent_inserts_resolve_by_site_id_tiebreak():
    """Same lamport value at the same anchor: higher site id wins the left slot."""
    a, b = RGA("a"), RGA("b")
    op_a = a.local_insert(0, "A")
    op_b = b.local_insert(0, "B")

    a.apply_many(op_b)
    b.apply_many(op_a)

    # OpId(1, "b") outranks OpId(1, "a"), so B lands first on both replicas.
    assert a.text == "BA"
    assert b.text == "BA"


def test_apply_is_idempotent():
    a, b = RGA("a"), RGA("b")
    ops = a.local_insert(0, "hello")

    b.apply_many(ops)
    b.apply_many(ops)
    b.apply_many(ops)
    assert b.text == "hello"
    assert len(b.nodes) == 5


def test_operation_arriving_before_its_origin_is_buffered_then_drained():
    a, b = RGA("a"), RGA("b")
    ops = a.local_insert(0, "abc")

    # Deliver in reverse: every op except the first depends on one not yet seen.
    for op in reversed(ops):
        b.apply(op)

    assert b.pending_count == 0
    assert b.text == "abc"


def test_delete_arriving_before_its_target_is_buffered():
    a, b = RGA("a"), RGA("b")
    ins = a.local_insert(0, "abc")
    dele = a.local_delete(1)

    b.apply_many(dele)  # target does not exist yet
    assert b.pending_count == 1
    assert b.text == ""

    b.apply_many(ins)
    assert b.pending_count == 0
    assert b.text == "ac"


def test_lamport_clock_advances_past_remote_operations():
    a, b = RGA("a"), RGA("b")
    a.clock = 50
    ops = a.local_insert(0, "x")
    assert ops[0].id.lamport == 51

    b.apply_many(ops)
    assert b.clock == 51
    # b's next edit must outrank what it has seen, preserving the invariant that
    # a node's lamport exceeds its origin's.
    nxt = b.local_insert(1, "y")
    assert nxt[0].id.lamport == 52


def test_site_id_rejects_at_sign():
    """'@' is the OpId separator, so it cannot appear in a site id."""
    import pytest

    with pytest.raises(ValueError):
        RGA("bad@site")


def test_out_of_range_edits_raise():
    import pytest

    doc = RGA("a")
    doc.local_insert(0, "ab")
    with pytest.raises(IndexError):
        doc.local_insert(5, "x")
    with pytest.raises(IndexError):
        doc.local_delete(2)
    with pytest.raises(IndexError):
        doc.local_delete(0, 5)
