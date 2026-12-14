"""
LivenDB Python Client — Native Wire Protocol Client.

Connects to a Liven server over TCP and provides typed methods
for all query operations — mirrors the TS LivenClient API.
"""

from __future__ import annotations

import socket
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import urlparse

from . import query as Q
from .protocol import encode_frame, read_frame
from .query import Filter, Pipeline
from .types import LivenFrame, LivenRecord, MemoryInput


class LivenClient:
    """Native wire protocol client for LivenDB.

    Usage::

        client = LivenClient.connect("127.0.0.1:43121")
        client.insert("users", "u1", {"name": "Alice"})
        user = client.get("users", "u1")
        client.close()
    """

    def __init__(self, sock: socket.socket):
        self._sock = sock

    # ─── Connection ───────────────────────────────────────────────────

    @staticmethod
    def connect(addr: str) -> "LivenClient":
        """Connect to a Liven server over TCP.

        Supports optional auth_key via URL query: ``host:port?auth_key=xxx``
        """
        host = addr
        auth_key: Optional[str] = None

        if "?" in addr:
            host, qs = addr.split("?", 1)
            params = dict(p.split("=", 1) for p in qs.split("&") if "=" in p)
            auth_key = params.get("auth_key")

        hostname = "127.0.0.1"
        port = 43121
        if ":" in host:
            parts = host.split(":")
            hostname = parts[0]
            port = int(parts[1])

        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(10)
        sock.connect((hostname, port))
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)

        client = LivenClient(sock)

        if auth_key:
            # Send Connect frame
            client._sock.sendall(
                encode_frame(LivenFrame(type="Connect", client_id=auth_key))
            )
            response = read_frame(client._sock)
            if response.type == "Err":
                client._sock.close()
                raise RuntimeError(f"Authentication failed: {response.message}")
            if response.type != "Ok":
                client._sock.close()
                raise RuntimeError(f"Expected Ok during auth, got: {response.type}")

        return client

    def close(self) -> None:
        """Close the connection."""
        try:
            self._sock.close()
        except OSError:
            pass

    # ─── Raw query execution ──────────────────────────────────────────

    def query(self, dsl: str) -> List[LivenRecord]:
        """Send a raw LIVEN DSL string and return parsed records."""
        self._sock.sendall(encode_frame(LivenFrame(type="Query", query=dsl)))
        frame = read_frame(self._sock)
        if frame.type == "Err":
            raise RuntimeError(f"Query error: {frame.message}")
        if frame.type == "Ok":
            return []
        if frame.type == "Records":
            return frame.records or []
        raise RuntimeError(f"Unexpected response: {frame.type}")

    # ─── CRUD operations ──────────────────────────────────────────────

    def insert(self, stream: str, key: str, value: Any) -> List[LivenRecord]:
        return self.query(Q.insert(stream, key, value))

    def upsert(self, stream: str, key: str, value: Any) -> List[LivenRecord]:
        return self.query(Q.upsert(stream, key, value))

    def update(self, stream: str, key: str, value: Any) -> List[LivenRecord]:
        return self.query(Q.update(stream, key, value))

    def delete(self, stream: str, key: str) -> List[LivenRecord]:
        return self.query(Q.delete(stream, key))

    def get(self, stream: str, key: str) -> List[LivenRecord]:
        return self.query(Pipeline.from_stream(stream).get(key).build())

    def clear(self, stream: str) -> List[LivenRecord]:
        return self.query(Q.clear(stream))

    def drop_stream(self, stream: str) -> List[LivenRecord]:
        return self.query(Q.drop(stream))

    def insert_many(
        self, stream: str, batch: List[Tuple[str, Any]]
    ) -> List[LivenRecord]:
        return self.query(Q.insert_batch(stream, batch))

    def upsert_many(
        self, stream: str, batch: List[Tuple[str, Any]]
    ) -> List[LivenRecord]:
        return self.query(Q.upsert_batch(stream, batch))

    # ─── Agent memory ─────────────────────────────────────────────────

    def remember(self, stream: str, memory: MemoryInput) -> List[LivenRecord]:
        return self.query(Q.remember(stream, memory))

    def recall(
        self, stream: str, embedding: List[float], k: int
    ) -> List[LivenRecord]:
        return self.query(Q.recall(stream, embedding, k))

    def forget(self, stream: str, memory_id: str) -> List[LivenRecord]:
        return self.query(Q.forget(stream, memory_id))

    def history(self, stream: str) -> List[LivenRecord]:
        return self.query(Pipeline.from_stream(stream).history().build())

    # ─── Metadata ─────────────────────────────────────────────────────

    def streams(self) -> List[LivenRecord]:
        return self.query(Q.list_streams())

    def status(self) -> List[LivenRecord]:
        return self.query(Q.status())

    # ─── Pipeline operations (shorthand) ──────────────────────────────

    def filter(self, stream: str, filter: Filter) -> List[LivenRecord]:
        return self.query(Pipeline.from_stream(stream).filter(filter).build())

    def limit(self, stream: str, count: int) -> List[LivenRecord]:
        return self.query(Pipeline.from_stream(stream).limit(count).build())

    def count(self, stream: str) -> List[LivenRecord]:
        return self.query(Pipeline.from_stream(stream).count().build())

    def sort(
        self, stream: str, field: str, descending: bool = False
    ) -> List[LivenRecord]:
        return self.query(Pipeline.from_stream(stream).sort(field, descending).build())

    def page(self, stream: str, page_number: int, page_size: int) -> List[LivenRecord]:
        return self.query(
            Pipeline.from_stream(stream).page(page_number, page_size).build()
        )

    def page_cursor(
        self, stream: str, cursor: str, page_size: int
    ) -> List[LivenRecord]:
        return self.query(
            Pipeline.from_stream(stream).page_cursor(cursor, page_size).build()
        )

    def map(self, stream: str, fields: List[str]) -> List[LivenRecord]:
        return self.query(Pipeline.from_stream(stream).map(fields).build())

    def window(self, stream: str, duration_ms: int, strategy: str) -> List[LivenRecord]:
        return self.query(
            Pipeline.from_stream(stream).window(duration_ms, strategy).build()
        )

    def group(
        self, stream: str, field: str, aggregations: List[str]
    ) -> List[LivenRecord]:
        return self.query(
            Pipeline.from_stream(stream).group(field, aggregations).build()
        )

    def distinct(self, stream: str, field: str) -> List[LivenRecord]:
        return self.query(Pipeline.from_stream(stream).distinct(field).build())

    def vector_filter(
        self, stream: str, field: str, query_vector: List[int], threshold: float
    ) -> List[LivenRecord]:
        return self.query(
            Pipeline.from_stream(stream)
            .vector_filter(field, query_vector, threshold)
            .build()
        )

    def vector_search(
        self, stream: str, field: str, query_vector: List[int], top_k: int
    ) -> List[LivenRecord]:
        return self.query(
            Pipeline.from_stream(stream)
            .vector_search(field, query_vector, top_k)
            .build()
        )

    def enrich(
        self, stream: str, source_stream: str, join_key: str
    ) -> List[LivenRecord]:
        return self.query(
            Pipeline.from_stream(stream).enrich(source_stream, join_key).build()
        )

    def correlate(
        self, stream: str, source_stream: str, join_key: str, within_ms: int
    ) -> List[LivenRecord]:
        return self.query(
            Pipeline.from_stream(stream)
            .correlate(source_stream, join_key, within_ms)
            .build()
        )

    def chain(
        self, stream: str, target_stream: str, join_key: str
    ) -> List[LivenRecord]:
        return self.query(
            Pipeline.from_stream(stream).chain(target_stream, join_key).build()
        )

    def sequence(
        self, stream: str, steps: List[Filter], within_ms: int
    ) -> List[LivenRecord]:
        return self.query(
            Pipeline.from_stream(stream).sequence(steps, within_ms).build()
        )

    # ─── Administration ───────────────────────────────────────────────

    def explain(self, dsl: str) -> List[LivenRecord]:
        return self.query(Q.explain(dsl))

    def backup(self, name: str) -> List[LivenRecord]:
        return self.query(Q.backup(name))

    def shred_tenant(self, tenant: str) -> List[LivenRecord]:
        return self.query(Q.shred_tenant(tenant))

    def rotate_tenant_key(self, tenant: str) -> List[LivenRecord]:
        return self.query(Q.rotate_tenant_key(tenant))

    # ─── Pipeline execution ───────────────────────────────────────────

    def run(self, pipeline: Pipeline) -> List[LivenRecord]:
        return self.query(pipeline.build())

    def run_listen(self, pipeline: Pipeline) -> List[LivenRecord]:
        return self.query(pipeline.build_listen())

    def run_update(self, pipeline: Pipeline, update_value: Any) -> List[LivenRecord]:
        return self.query(pipeline.build_update(update_value))

    def run_delete(self, pipeline: Pipeline) -> List[LivenRecord]:
        return self.query(pipeline.build_delete())
