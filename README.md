# @livendb/liven-client (Python)

<p align="center">
  <a href="https://github.com/livendb/liven/actions/workflows/release.yml">
    <img src="https://img.shields.io/github/actions/workflow/status/livendb/liven/release.yml?label=Build&logo=github" alt="Release">
  </a>
  <a href="https://github.com/livendb/liven/pkgs/container/liven">
    <img src="https://img.shields.io/badge/ghcr.io-liven-blue?logo=docker" alt="GHCR">
  </a>
  <a href="https://crates.io/crates/liven">
    <img src="https://img.shields.io/crates/v/liven?logo=rust&label=crates.io" alt="crates.io">
  </a>
  <a href="https://www.npmjs.com/package/@livendb/liven-client">
    <img src="https://img.shields.io/npm/v/@livendb/liven-client?logo=npm" alt="npm">
  </a>
  <a href="https://pypi.org/project/liven-client">
    <img src="https://img.shields.io/pypi/v/liven-client?logo=pypi" alt="PyPi">
  </a>
  <a href="https://pkg.go.dev/github.com/livendb/liven-go">
    <img src="https://pkg.go.dev/badge/github.com/livendb/liven-go.svg" alt="Go">
  </a>
</p>

[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

Python client SDK for [LivenDB](https://livendb.com)

```python
from liven_py import LivenClient, Pipeline, Filter

client = LivenClient.connect("127.0.0.1:43121")
client.insert("users", "u1", {"name": "Alice", "role": "admin"})
user = client.get("users", "u1")
print(user[0].field("name"))
# → Alice

results = client.run(
    Pipeline.from_stream("users")
        .filter(Filter.field("role").eq("admin"))
        .limit(10)
)
client.close()
```

---

## Installation

```bash
pip install liven-client
```

Requires Python 3.9+.

Verified against **LivenDB 0.5.0**. Older server releases were not tested.

## Quick Start

### 1. Connect

```python
import os
from liven_py import LivenClient

with LivenClient.connect("127.0.0.1", auth_key=os.environ["LIVEN_AUTH_KEY"]) as client:
    print(client.streams())
```

The default port is `43121`. Omitting the key makes a plaintext, unauthenticated
connection; the legacy `?auth_key=` form remains supported. Pass credentials
separately and use plaintext only on trusted transports. For native ZTNA/mTLS:

```python
with LivenClient.connect_tls(
    "127.0.0.1:43121",
    cafile="ca.pem",
    certfile="client.pem",
    keyfile="client-key.pem",
    server_hostname="liven.example.internal",  # must match the certificate
) as client:
    print(client.status())
```

TLS checks server trust and identity, never falls back to plaintext and does
not send an auth-key frame. The server must authorize the client certificate
for ZTNA. The client is synchronous: one operation owns a connection at a time;
overlapping requests are rejected. `timeout` controls socket I/O (10 seconds by
default), not an end-to-end query deadline. `close()` interrupts pending I/O.
A transport failure, timeout or interruption closes the connection; a write can
already have committed even if its reply was lost. No operation is retried.
Valid server errors retain their message and `LivenServerError.code`, leaving a
synchronized connection reusable. Single and batch writes wait for server replies.

### 2. CRUD Operations

```python
# Insert
client.insert("events", "e1", {"type": "click", "value": 42})

# Upsert (insert or replace)
client.upsert("events", "e1", {"type": "click", "value": 99})

# Update (merge)
client.update("users", "u1", {"last_login": 1234567890})

# Get by key
record = client.get("users", "u1")

# Delete
client.delete("events", "e1")

# Clear all records from a stream
client.clear("sessions")

# Drop an entire stream
client.drop_stream("old_data")
```

### 3. Batch Operations

```python
client.insert_many("events", [
    ("e1", {"type": "click"}),
    ("e2", {"type": "view"}),
])
```

### 4. Pipeline Queries

```python
from liven_py import Pipeline, Filter

results = client.run(
    Pipeline.from_stream("orders")
        .filter(Filter.field("amount").gte(100))
        .filter(Filter.field("status").eq("completed"))
        .sort("amount", descending=True)
        .limit(10)
)
```

### 5. Shorthand Pipeline Methods

```python
client.filter("events", Filter.field("type").eq("click"))
client.limit("events", 50)
client.count("events")
client.sort("orders", "total", descending=True)
client.page("events", 1, 25)
client.page_cursor("feed", "cursor_abc", 25)
client.map("users", ["name", "email"])
client.window("pageviews", 60000, "count")
client.group("events", "type", ["count", "sum(value)"])
client.distinct("visitors", "ip_address")
client.vector_filter("documents", "embedding", [1, 0, -1], 0.75)
```

### 6. Joins

```python
client.enrich("orders", "users", "user_id")
client.correlate("events", "sessions", "session_id", 5000)
client.chain("reviews", "orders", "order_id")
client.sequence("events", [
    Filter.field("type").eq("login"),
    Filter.field("type").eq("purchase"),
], 300000)
```

### 7. Pipeline Mutations

```python
client.run_update(
    Pipeline.from_stream("events").filter(Filter.field("status").eq("pending")),
    {"status": "processed"}
)
client.run_delete(
    Pipeline.from_stream("events").filter(Filter.field("type").eq("temp"))
)
```

### 8. Agent Memory

Memory commands work on the default namespace; the stream is usually `memories`.
Pass embeddings from your own model as a list of floats.

```python
# Remember (id is optional) — returns an object record with {id}
remembered = client.remember("memories", {
    "id": "m1",
    "text": "prefers email",
    "embedding": [0.12, -0.4, 0.33],
    "metadata": {"user": "u_123"},
    "ttl": 86_400_000,  # optional, milliseconds
})
memory_id = remembered[0].field("id")

# Recall by meaning (best first). Each hit is an object record with the stored
# fields plus _score — use field() to read plain Python values.
hits = client.recall("memories", [0.12, -0.4, 0.33], 5)
text = hits[0].field("text")
score = hits[0].field("_score")
metadata = hits[0].field("metadata")  # {"user": "u_123"}

# Apply the predicate inside approximate top-k recall.
for_user = client.recall_filtered(
    "memories", [0.12, -0.4, 0.33], 5, Filter.field("metadata.user").eq("u_123")
)

# Versions of a memory, including the forget tombstone
versions = client.history("memories")

# Forget a memory — returns an object record with {id, forgotten}
forgotten = client.forget("memories", "m1")
was_forgotten = forgotten[0].field("forgotten")  # True
```

### 9. Vector Search

```python
# Keep records above a cosine threshold
client.vector_filter("documents", "embedding", [12, -5, 9], 0.8)

# Top-k most similar records, ordered best first with _score
client.vector_search("documents", "embedding", [12, -5, 9], 10)
```

Vector stages take int8 values (`-128..127`). For `f32` embeddings, use agent
memory `recall()` instead.

### 10. Live Subscriptions

```python
from contextlib import closing

pipeline = Pipeline.from_stream("alerts").filter(Filter.field("priority").eq("critical"))
with LivenClient.connect("127.0.0.1", auth_key=os.environ["LIVEN_AUTH_KEY"]) as subscriber:
    with closing(subscriber.subscribe(pipeline, after=last_processed_sequence)) as feed:
        for event in feed:
            handle(event)
            last_processed_sequence = event.sequence_id  # checkpoint after processing
```

- `listen(stream)` follows new events only. `subscribe(pipeline)` sends an
  initial matching-state scan then follows live; this scan is not atomic and
  its rows are not resume checkpoints. `listen_after(stream, cursor)` and
  `subscribe(pipeline, after=cursor)` replay retained events strictly above the
  cursor before following live. Only `from`, `filter`, `get`, and `map` are live stages.
- The generator sends on first iteration. There is no separate subscription
  acceptance or replay-complete frame. Once started, the subscription owns the
  connection; use a different client for queries or writes. Close the generator
  (e.g. with `closing`) on early exit, or close the client to interrupt a pending
  read. Subscriptions default to blocking indefinitely; set `timeout` to bound
  idle I/O. Terminal errors raise once and close the connection.
- Python integers retain full `u64` sequence precision. Checkpoint the last
  fully processed event for the same query and visibility. Filtered IDs need
  not be contiguous; the server lag cursor is not a client acknowledgement.
  A slow consumer can be disconnected with a lag error; missing retained
  history, a future cursor, or exceeding the replay output limit can reject
  replay. There is no automatic reconnection or exactly-once delivery.
- `run_listen` is a deprecated one-response helper and closes its connection.
  Use `subscribe` for continuous delivery.

### 11. Administration

```python
# Hot backup into the configured backup root (admin)
client.backup("nightly")

# Explain a query without running it
plan = client.explain('from("events") | limit(10)')

# Tenant key rotation and irreversible erasure (admin)
client.rotate_tenant_key("acme")
client.shred_tenant("acme")
```

### 12. Metadata

```python
streams = client.streams()
status = client.status()
```

### 13. Raw DSL

```python
results = client.query('from("users") | count()')
```

## Development

```bash
# Install dependencies
pip install -e ".[test]"

# Run the demo
python examples/demo.py
python examples/demo.py --key your-api-key

# Run tests
python -m pytest

# Run native and memory integration tests against an isolated 0.5.0 server
LIVEN_TEST_ADDR=127.0.0.1:43121 python -m pytest
```

Unit tests run without a server. Integration tests skip unless `LIVEN_TEST_ADDR`
points at a reachable LivenDB server.

For mTLS integration tests, set `LIVEN_TEST_TLS_ADDR`, `LIVEN_TEST_TLS_CA`,
`LIVEN_TEST_TLS_CERT` and `LIVEN_TEST_TLS_KEY` to an isolated ZTNA listener
and authorized PEM credentials.

## License

MIT
