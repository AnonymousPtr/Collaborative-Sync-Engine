"""Op log durability, dedupe, catch-up cursors, and time travel."""

import random

from syncengine import OpLog, Peer, RGA


def test_append_assigns_monotonic_sequence():
    log = OpLog()
    doc = RGA("a")
    for i, op in enumerate(doc.local_insert(0, "abc"), start=1):
        assert log.append(op) == i
    assert log.head == 3


def test_append_dedupes_by_op_id():
    log = OpLog()
    doc = RGA("a")
    ops = doc.local_insert(0, "abc")

    for op in ops:
        log.append(op)
    for op in ops:
        assert log.append(op) is None, "the same op was logged twice"

    assert log.head == 3


def test_since_returns_only_what_the_cursor_missed():
    log = OpLog()
    doc = RGA("a")
    for op in doc.local_insert(0, "abcde"):
        log.append(op)

    assert len(log.since(0)) == 5
    assert len(log.since(3)) == 2
    assert log.since(5) == []


def test_replay_reconstructs_the_current_document():
    log = OpLog()
    doc = RGA("a")
    for op in doc.local_insert(0, "hello"):
        log.append(op)
    for op in doc.local_delete(0):
        log.append(op)

    assert doc.text == "ello"
    assert log.text_at() == "ello"


def test_time_travel_to_every_past_version():
    log = OpLog()
    doc = RGA("a")
    for op in doc.local_insert(0, "abc"):
        log.append(op)

    assert log.text_at(0) == ""
    assert log.text_at(1) == "a"
    assert log.text_at(2) == "ab"
    assert log.text_at(3) == "abc"


def test_time_travel_across_deletes():
    log = OpLog()
    doc = RGA("a")
    for op in doc.local_insert(0, "abcd"):
        log.append(op)
    for op in doc.local_delete(1, 2):
        log.append(op)

    assert log.text_at(4) == "abcd"  # before the deletes
    assert log.text_at(5) == "acd"  # 'b' tombstoned
    assert log.text_at(6) == "ad"  # 'c' tombstoned
    assert log.text_at() == "ad"


def test_history_yields_every_version_with_its_text():
    log = OpLog()
    doc = RGA("a")
    for op in doc.local_insert(0, "hi"):
        log.append(op)

    history = list(log.history())
    assert [h["version"] for h in history] == [1, 2]
    assert [h["text"] for h in history] == ["h", "hi"]


def test_replay_matches_incremental_state_under_concurrency():
    """Time travel has to agree with live editing, not just with itself."""
    log = OpLog()
    a, b = Peer("a"), Peer("b")

    a.insert(0, "one")
    b.receive(a.flush())
    for op in a.flush():
        log.append(op)
    a.ack()

    b.insert(3, "two")
    a.receive(b.flush())
    for op in b.flush():
        log.append(op)
    b.ack()

    assert a.text == b.text
    assert log.text_at() == a.text


def test_replay_is_order_independent_like_the_replicas():
    """The log's linearization is arbitrary, so replay must not depend on it."""
    rng = random.Random(7)
    doc_a, doc_b = RGA("a"), RGA("b")
    ops = doc_a.local_insert(0, "abc")
    doc_b.apply_many(ops)
    ops += doc_b.local_insert(0, "xyz")
    doc_a.apply_many(ops)

    reference = doc_a.text

    for _ in range(20):
        shuffled = ops[:]
        rng.shuffle(shuffled)
        log = OpLog()
        for op in shuffled:
            log.append(op)
        assert log.text_at() == reference


def test_persists_across_reopen(tmp_path):
    path = str(tmp_path / "doc.db")
    doc = RGA("a")
    ops = doc.local_insert(0, "durable")

    log = OpLog(doc_id="d1", path=path)
    for op in ops:
        log.append(op)
    log.close()

    reopened = OpLog(doc_id="d1", path=path)
    assert reopened.head == 7
    assert reopened.text_at() == "durable"
    # Dedupe survives the restart too, because it is keyed off what is on disk.
    assert reopened.append(ops[0]) is None
    reopened.close()


def test_documents_are_isolated(tmp_path):
    path = str(tmp_path / "multi.db")
    one, two = OpLog(doc_id="one", path=path), OpLog(doc_id="two", path=path)

    doc = RGA("a")
    for op in doc.local_insert(0, "first"):
        one.append(op)

    other = RGA("b")
    for op in other.local_insert(0, "second"):
        two.append(op)

    assert one.text_at() == "first"
    assert two.text_at() == "second"
    one.close()
    two.close()
