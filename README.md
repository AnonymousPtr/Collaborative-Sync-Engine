# Real-Time Collaborative Sync Engine

A from-scratch real-time collaborative editing engine inspired by Google Docs.

Multiple clients can edit the same document concurrently, work offline, reconnect, and converge
on an identical result. There is no `yjs`, `automerge`, Firebase, or other synchronization
library — the conflict resolution is implemented from first principles.

## Quick Start

### macOS / Linux

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
uvicorn syncengine.server:app --reload
```

### Windows PowerShell

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
pip install -r requirements.txt
uvicorn syncengine.server:app --reload
```

Open <http://localhost:8000> in two browser tabs.

Type in either tab and the changes will be synchronized between both replicas.

---

## Quick Demo

### Live collaboration

Open the application in two tabs and type in both.

Each keystroke becomes a CRDT operation. Operations are sent through the WebSocket server and
applied independently by each browser replica.

### Offline editing

Press **go offline** in both tabs and continue editing independently.

For example:

```text
Tab A:
Vinayak is in love with Bhavya

Tab B:
Bhavya is in love with Vinayak
```

Press **go online** again in both tabs.

Both sets of edits survive, and both replicas converge to the same final document.

### Inspect the CRDT

Press **inspect nodes** to view the underlying sequence of nodes, including tombstones created
by deletions.

### Time travel

Use the **history** slider to move through previous versions of the document.

Press **return to live** to return to the current version.

---

## Why a CRDT instead of Operational Transformation?

Operational Transformation (OT) resolves conflicts by transforming incoming operations against
operations that have already been applied.

A CRDT instead makes the data structure responsible for deterministic conflict resolution.

This project uses an operation-based RGA CRDT with Lamport-clock-based operation IDs.

The design provides:

- **Deterministic conflict resolution** — concurrent operations are ordered using `OpId`.
- **Offline editing** — local edits continue without a network connection.
- **Out-of-order delivery** — operations that arrive before their dependencies are buffered.
- **Duplicate suppression** — already-applied operations are ignored.
- **Server simplicity** — the server stores and broadcasts operations but does not resolve document
  conflicts.

---

## Architecture

```text
   ┌──────────────┐                                   ┌──────────────┐
   │   browser    │   ops ──►                ◄── ops  │   browser    │
   │  demo/rga.js │                                   │  demo/rga.js │
   │  ┌────────┐  │        ┌────────────────┐         │  ┌────────┐  │
   │  │  RGA   │  │◄──────►│    FastAPI     │◄───────►│  │  RGA   │  │
   │  │ replica│  │   ws   │  fan-out only  │    ws   │  │ replica│  │
   │  └────────┘  │        │  no merging     │         │  └────────┘  │
   │   outbox     │        └────────┬────────┘         │   outbox     │
   └──────────────┘                 │                  └──────────────┘
                                    ▼
                           ┌─────────────────┐
                           │  OpLog (SQLite) │
                           │   append-only   │
                           │     seq 1..N    │
                           └─────────────────┘
```

The server acts as the transport and persistence layer. Each browser maintains its own CRDT
replica and performs the actual conflict resolution.

| Module | Role |
| --- | --- |
| `syncengine/ops.py` | Operation types and `OpId(lamport, site)` |
| `syncengine/crdt.py` | RGA integration, tombstones, dependency buffering |
| `syncengine/peer.py` | Replica state, offline outbox, and server cursor |
| `syncengine/oplog.py` | Append-only durable operation log and historical replay |
| `syncengine/server.py` | WebSocket synchronization and HTTP API |
| `syncengine/client.py` | Async WebSocket client around `Peer` |
| `demo/rga.js` | Browser implementation of the RGA |

---

## How the Ordering Rule Works

The document is represented as a sequence of nodes.

Each inserted node is anchored to the node it was inserted after, called its **origin**. The
structure can be viewed as a tree flattened into a sequence, with concurrent siblings ordered
by descending `OpId`.

For:

```text
Insert(id, value, origin)
```

the replica:

1. starts immediately after `origin`;
2. walks right while the node under the cursor has a higher `OpId`;
3. inserts at the resulting position.

`OpId` is ordered by:

```text
(lamport, site)
```

where the site ID provides a deterministic tie-breaker when Lamport timestamps are equal.

This means that concurrent inserts made independently by different replicas are placed
deterministically, regardless of the order in which the operations arrive.

### Deletes

Deletes are represented as **tombstones** rather than physically removing nodes.

A deleted node remains addressable because a concurrent insertion may still reference it as an
origin.

---

## Convergence

The project includes a randomized convergence stress test:

```bash
python scripts/prove_convergence.py --sites 5 --rounds 25 --permutations 150
```

The script:

1. creates multiple independent replicas;
2. generates concurrent editing workloads;
3. collects the resulting operations;
4. replays the same operations in many randomized delivery orders;
5. verifies that every replay produces the same final document.

Example output:

```text
Convergence report
==========================================================
  seed                1
  concurrent sites    5
  editing rounds      25
  operations          500
  final length        230 chars visible
  tombstones          134

Replaying all 500 operations in 150 random orders
----------------------------------------------------------
    150 / 150 permutations   ok
----------------------------------------------------------
All 150 delivery orders produced identical output.
```

This is an empirical stress test of the implementation's convergence behavior.

The project also contains a JavaScript conformance test that runs the browser RGA under Node
and compares its behavior against workloads generated by the Python implementation.

---

## Tests

Run:

```bash
pytest -q
```

The test suite covers:

| File | Covers |
| --- | --- |
| `test_crdt.py` | Sequencing, tombstones, tie-breaks, idempotency, and dependency handling |
| `test_convergence.py` | Seeded workloads, randomized delivery orders, and divergence/merge cases |
| `test_offline.py` | Offline edits, reconnect, duplicate suppression, partitions, and late joiners |
| `test_oplog.py` | Sequencing, deduplication, catch-up cursors, time travel, and persistence |
| `test_server.py` | WebSocket sessions, catch-up, acknowledgements, fan-out, reconnect, and HTTP API |
| `test_js_conformance.py` | JavaScript RGA against the Python implementation |

---

## Offline and Reconnect

Two pieces of client state allow a replica to survive a disconnect:

- **`outbox`** — stores local operations that have not yet been acknowledged by the server.
  Edits continue to modify the local replica while offline.
- **`last_seq`** — tracks the client's position in the server's operation log. When reconnecting,
  the client requests operations after this position.

The basic flow is:

```text
             Local edit
                 │
                 ▼
             Local RGA
                 │
          ┌──────┴──────┐
          │             │
       online         offline
          │             │
          ▼             ▼
      WebSocket       outbox
          │             │
          └──────┬──────┘
                 │ reconnect
                 ▼
        send queued operations
                 +
        request missed operations
                 │
                 ▼
             converge
```

Operations are identified by `OpId`, allowing the server to deduplicate resends. CRDT application
is idempotent, so receiving an operation more than once is safe.

---

## Time Travel

The operation log is the durable source of truth, while the current document is a materialized
view of that log.

Earlier document versions can therefore be reconstructed by replaying the operation log up to a
specific sequence number.

The server exposes:

```text
GET /api/docs/{doc}/text
    Current document text and version

GET /api/docs/{doc}/at/{version}
    Document as of a specific version

GET /api/docs/{doc}/history
    Document history

WS /ws/{doc}?since=N&site=X
    WebSocket synchronization with catch-up from sequence N
```

---

## Limitations

This is a correctness-focused prototype rather than a production-scale collaborative editor.

- **O(n) integration.** The RGA uses a flat node list, so locating an origin and inserting can
  require a linear scan. A production implementation could use a more efficient indexed
  sequence structure.
- **Unbounded tombstones.** Deleted nodes are retained indefinitely because concurrent operations
  may still reference them.
- **Unbounded operation log.** The current implementation does not compact old operations.
- **No latency benchmark.** Performance has not been measured under realistic concurrent load.
- **Single-process rooms.** Active WebSocket connections live in process memory. Horizontal scaling
  would require a pub/sub or coordination layer between server instances.
- **No authentication or authorization.** Any client that can reach the server may open a document.
- **Plain text only.** Rich text, structured documents, presence indicators, and collaborative
  cursors are outside the current scope.

---

## Project Structure

```text
.
├── syncengine/
│   ├── ops.py
│   ├── crdt.py
│   ├── peer.py
│   ├── oplog.py
│   ├── server.py
│   └── client.py
│
├── demo/
│   ├── index.html
│   └── rga.js
│
├── scripts/
│   └── prove_convergence.py
│
├── tests/
│   ├── test_crdt.py
│   ├── test_convergence.py
│   ├── test_offline.py
│   ├── test_oplog.py
│   ├── test_server.py
│   └── test_js_conformance.py
│
├── requirements.txt
└── README.md
```

---

## Core Technologies

- **Python**
- **FastAPI**
- **WebSockets**
- **SQLite**
- **JavaScript**
- **Operation-based CRDT**
- **RGA**
- **Lamport logical clocks**