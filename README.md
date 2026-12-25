# @livendb/liven-client (Python)

<p align="center">
  <a href="https://github.com/livendb/liven/actions/workflows/release.yml">
    <img src="https://img.shields.io/github/actions/workflow/status/livendb/liven/release.yml?branch=main&label=Build&logo=github" alt="Build">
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

Requires liven 0.3.0 or later for object memory results (older servers still work through the string fallback).

## Quick Start

### 1. Connect

```python
from liven_py import LivenClient

# Default port is 43121
client = LivenClient.connect("localhost")

# With authentication key
client = LivenClient.connect("localhost:43121?auth_key=your-api-key")
```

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

# Recall, then filter and limit with the Pipeline builder
for_user = client.run(
    Pipeline.from_stream("memories")
        .recall([0.12, -0.4, 0.33], 20)
        .filter(Filter.field("metadata.user").eq("u_123"))
        .limit(5)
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
client.run_listen(
    Pipeline.from_stream("alerts").filter(Filter.field("priority").eq("critical"))
)
```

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

# Run the memory integration test against a live server
LIVEN_TEST_ADDR=127.0.0.1:43121 python -m pytest
```

Unit tests run without a server. Integration tests skip unless `LIVEN_TEST_ADDR`
points at a reachable LivenDB server.

## License

MIT
