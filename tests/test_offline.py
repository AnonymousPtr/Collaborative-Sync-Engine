"""Offline editing, reconnect, and the no-loss / no-duplication guarantees.

The transport is simulated in-process by :class:`Hub`, which mirrors what
``syncengine.server`` does (log, assign seq, fan out to everyone else). That keeps
these tests about the sync semantics rather than about socket timing, so a
failure here means the protocol is wrong, not that a test was flaky.
"""

from syncengine import OpLog, Peer


class Hub:
    """In-process stand-in for the WebSocket server."""

    def __init__(self):
        self.log = OpLog()
        self.connected = []

    def connect(self, peer: Peer) -> None:
        """Catch the peer up on what it missed, then take whatever it queued."""
        missed = [op for _, op in self.log.since(peer.last_seq)]
        peer.receive(missed, up_to_seq=self.log.head)
        peer.go_online()
        self.connected.append(peer)
        self.push(peer)

    def disconnect(self, peer: Peer) -> None:
        peer.go_offline()
        if peer in self.connected:
            self.connected.remove(peer)

    def push(self, peer: Peer) -> int:
        """Peer sends its outbox; server logs new ops and fans them out."""
        if not peer.online:
            return 0
        outgoing = peer.flush()
        accepted = [op for op in outgoing if self.log.append(op) is not None]
        peer.ack(up_to_seq=self.log.head)
        for other in self.connected:
            if other is not peer:
                other.receive(accepted, up_to_seq=self.log.head)
        return len(accepted)


def test_offline_edits_merge_on_reconnect():
    hub = Hub()
    a, b = Peer("a"), Peer("b")
    hub.connect(a)
    hub.connect(b)

    a.insert(0, "shipsy")
    hub.push(a)
    assert b.text == "shipsy"

    # b drops off the network and keeps editing.
    hub.disconnect(b)
    b.insert(6, " logistics")
    assert b.has_unsent

    # a keeps working, oblivious.
    a.insert(0, "hello ")
    hub.push(a)

    # Neither side has the other's work yet.
    assert a.text == "hello shipsy"
    assert b.text == "shipsy logistics"

    hub.connect(b)  # reconnect: catch up, then flush
    hub.push(b)

    assert a.text == b.text
    assert a.text == "hello shipsy logistics"
    assert not b.has_unsent


def test_reflushing_the_outbox_does_not_duplicate():
    """Resending ops the server already has is absorbed by log dedupe."""
    hub = Hub()
    a = Peer("a")
    hub.connect(a)

    a.insert(0, "abc")
    hub.push(a)
    head_after_first = hub.log.head
    assert head_after_first == 3

    # Simulate a client that never saw the ack and resends everything.
    a.outbox.extend(op for _, op in hub.log.all())
    hub.push(a)

    assert hub.log.head == head_after_first, "duplicate ops reached the log"
    assert a.text == "abc"


def test_disconnect_mid_edit_loses_nothing():
    """An op that dies with the connection is resent, because only an ack clears it."""
    hub = Hub()
    a = Peer("a")
    hub.connect(a)

    a.insert(0, "hello")
    hub.disconnect(a)  # drops before the push lands

    assert a.has_unsent
    assert hub.log.head == 0  # server never saw it

    hub.connect(a)
    hub.push(a)

    assert hub.log.head == 5
    assert hub.log.text_at() == "hello"
    assert not a.has_unsent


def test_three_way_offline_divergence():
    """All three edit the same document while partitioned, then all reconnect."""
    hub = Hub()
    a, b, c = Peer("a"), Peer("b"), Peer("c")
    for peer in (a, b, c):
        hub.connect(peer)

    a.insert(0, "core")
    hub.push(a)
    assert b.text == c.text == "core"

    hub.disconnect(b)
    hub.disconnect(c)

    a.insert(4, "-a")
    hub.push(a)
    b.insert(0, "b-")
    c.insert(2, "-c-")

    for peer in (b, c):
        hub.connect(peer)
        hub.push(peer)

    # Everyone has to agree, and no character may be lost: 4 + 2 + 2 + 3 inserted,
    # nothing deleted.
    final = a.text
    assert b.text == final
    assert c.text == final
    assert len(final) == 11, f"characters lost or duplicated: {final!r}"
    assert sorted(final) == sorted("core" + "-a" + "b-" + "-c-")


def test_late_joiner_receives_the_whole_document():
    """A peer connecting at since=0 rebuilds the document from the log."""
    hub = Hub()
    a = Peer("a")
    hub.connect(a)
    a.insert(0, "already here")
    hub.push(a)

    late = Peer("late")
    hub.connect(late)

    assert late.text == "already here"
    assert late.last_seq == hub.log.head


def test_offline_peer_still_edits_locally():
    """The local replica never blocks on the network."""
    peer = Peer("solo")
    peer.insert(0, "typed while offline")
    assert peer.text == "typed while offline"
    assert peer.has_unsent
    assert not peer.online


def test_deletes_survive_a_partition():
    hub = Hub()
    a, b = Peer("a"), Peer("b")
    hub.connect(a)
    hub.connect(b)

    a.insert(0, "abcdef")
    hub.push(a)

    hub.disconnect(b)
    a.delete(1, 2)  # a removes 'bc'
    hub.push(a)
    b.insert(6, "XY")  # b appends, unaware

    hub.connect(b)
    hub.push(b)

    assert a.text == b.text
    assert a.text == "adefXY"
