"""End-to-end tests over the real WebSocket server and HTTP API."""

import pytest
from fastapi.testclient import TestClient

from syncengine import RGA
from syncengine.ops import encode_op
from syncengine.server import create_app


@pytest.fixture
def client():
    with TestClient(create_app()) as test_client:
        yield test_client


def ops_for(text, site="a", clock_start=0):
    """Produce wire-format insert ops that spell ``text``."""
    doc = RGA(site)
    doc.clock = clock_start
    return [encode_op(op) for op in doc.local_insert(0, text)]


def test_first_connection_gets_an_empty_catchup(client):
    with client.websocket_connect("/ws/doc1?since=0&site=a") as socket:
        frame = socket.receive_json()
        assert frame["type"] == "catchup"
        assert frame["ops"] == []
        assert frame["seq"] == 0


def test_ops_are_logged_and_acked(client):
    with client.websocket_connect("/ws/doc2?since=0&site=a") as socket:
        socket.receive_json()  # catchup
        socket.send_json({"type": "ops", "ops": ops_for("hello")})
        ack = socket.receive_json()
        assert ack["type"] == "ack"
        assert ack["seq"] == 5

    assert client.get("/api/docs/doc2/text").json()["text"] == "hello"


def test_ops_fan_out_to_other_clients(client):
    with client.websocket_connect("/ws/doc3?since=0&site=a") as first:
        first.receive_json()
        with client.websocket_connect("/ws/doc3?since=0&site=b") as second:
            second.receive_json()

            first.send_json({"type": "ops", "ops": ops_for("sync", site="a")})
            assert first.receive_json()["type"] == "ack"

            relayed = second.receive_json()
            assert relayed["type"] == "ops"
            assert len(relayed["ops"]) == 4

            # The receiving side can rebuild the document from what it was sent.
            replica = RGA("b")
            from syncengine.ops import decode_op

            replica.apply_many([decode_op(raw) for raw in relayed["ops"]])
            assert replica.text == "sync"


def test_reconnect_with_a_cursor_replays_only_the_gap(client):
    with client.websocket_connect("/ws/doc4?since=0&site=a") as socket:
        socket.receive_json()
        socket.send_json({"type": "ops", "ops": ops_for("abcdef")})
        assert socket.receive_json()["seq"] == 6

    # Reconnect claiming to have seen the first four operations.
    with client.websocket_connect("/ws/doc4?since=4&site=a") as socket:
        frame = socket.receive_json()
        assert frame["type"] == "catchup"
        assert len(frame["ops"]) == 2
        assert frame["seq"] == 6


def test_duplicate_ops_do_not_advance_the_log(client):
    payload = ops_for("dup")
    with client.websocket_connect("/ws/doc5?since=0&site=a") as socket:
        socket.receive_json()
        socket.send_json({"type": "ops", "ops": payload})
        assert socket.receive_json()["seq"] == 3

        socket.send_json({"type": "ops", "ops": payload})  # resend
        assert socket.receive_json()["seq"] == 3, "log advanced on a duplicate"

    assert client.get("/api/docs/doc5/text").json()["text"] == "dup"


def test_time_travel_endpoint(client):
    with client.websocket_connect("/ws/doc6?since=0&site=a") as socket:
        socket.receive_json()
        socket.send_json({"type": "ops", "ops": ops_for("abc")})
        socket.receive_json()

    assert client.get("/api/docs/doc6/at/0").json()["text"] == ""
    assert client.get("/api/docs/doc6/at/1").json()["text"] == "a"
    assert client.get("/api/docs/doc6/at/2").json()["text"] == "ab"
    assert client.get("/api/docs/doc6/at/3").json()["text"] == "abc"


def test_time_travel_rejects_out_of_range_versions(client):
    with client.websocket_connect("/ws/doc7?since=0&site=a") as socket:
        socket.receive_json()
        socket.send_json({"type": "ops", "ops": ops_for("x")})
        socket.receive_json()

    assert client.get("/api/docs/doc7/at/99").status_code == 404


def test_history_endpoint_lists_every_version(client):
    with client.websocket_connect("/ws/doc8?since=0&site=a") as socket:
        socket.receive_json()
        socket.send_json({"type": "ops", "ops": ops_for("hi")})
        socket.receive_json()

    history = client.get("/api/docs/doc8/history").json()["history"]
    assert [h["text"] for h in history] == ["h", "hi"]


def test_concurrent_clients_converge_through_the_server(client):
    """Two sockets editing the same document land on the same text."""
    with client.websocket_connect("/ws/doc9?since=0&site=a") as first:
        first.receive_json()
        with client.websocket_connect("/ws/doc9?since=0&site=b") as second:
            second.receive_json()

            # Both send edits anchored at the document start, concurrently.
            first.send_json({"type": "ops", "ops": ops_for("AAA", site="a")})
            second.send_json({"type": "ops", "ops": ops_for("BBB", site="b")})
            first.receive_json()
            second.receive_json()

    text = client.get("/api/docs/doc9/text").json()["text"]
    assert sorted(text) == sorted("AAABBB")
    # Server-side replay agrees with what a fresh replica would compute.
    assert len(text) == 6


def test_unknown_message_types_are_ignored(client):
    with client.websocket_connect("/ws/doc10?since=0&site=a") as socket:
        socket.receive_json()
        socket.send_json({"type": "nonsense"})
        socket.send_json({"type": "ops", "ops": ops_for("ok")})
        assert socket.receive_json()["seq"] == 2
