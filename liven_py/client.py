"""
LivenDB Python Client — Native Wire Protocol Client.

Connects to a Liven server over TCP and provides typed methods
for all query operations — mirrors the TS LivenClient API.
"""

from __future__ import annotations

import re
import socket
import ssl
import threading
from typing import Any, Generator, List, Optional, Tuple
from urllib.parse import parse_qs, urlsplit

from . import query as Q
from .protocol import FrameEOF, encode_frame, read_frame
from .query import Filter, Pipeline
from .types import LivenFrame, LivenRecord, MemoryInput


class LivenServerError(RuntimeError):
    """Server rejection with its original message and native error code."""

    def __init__(self, message: str):
        super().__init__(message)
        match = re.match(r"^([a-z_]+)(?: \([^)]*\))?:", message)
        self.code = match[1] if match else "server_error"


def _endpoint(addr: str) -> Tuple[str, int, Optional[str]]:
    parts = urlsplit(addr if addr.startswith("liven://") else f"liven://{addr}")
    if not parts.hostname or parts.username is not None or parts.path not in ("", "/") or parts.fragment:
        raise ValueError("Expected host[:port] with optional auth_key")
    port = parts.port if parts.port is not None else 43121
    if port == 0:
        raise ValueError("Invalid port")
    keys = parse_qs(parts.query, keep_blank_values=True).get("auth_key", [])
    return parts.hostname, port, keys[-1] if keys else None


def _streaming(dsl: str) -> bool:
    quoted = r"""(?:"(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*')"""
    text = re.sub(quoted, '""', dsl, flags=re.S)
    if re.match(r"^\s*tail\s*\(", text):
        return True
    depth = 0
    for i, char in enumerate(text):
        if char in "([{":
            depth += 1
        elif char in ")]}":
            depth -= 1
        elif char == "." and depth == 0 and re.match(r"\.listen\s*\(", text[i:]):
            return True
    return False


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
        self._busy = threading.Lock()
        self._closed = False

    @staticmethod
    def connect(
        addr: str, *, auth_key: Optional[str] = None, timeout: Optional[float] = 10
    ) -> "LivenClient":
        """Connect over plaintext TCP, optionally sending an auth key."""
        host, port, url_key = _endpoint(addr)
        key = auth_key if auth_key is not None else url_key
        if key is not None and not key.strip():
            raise ValueError("Empty auth key")
        sock = socket.create_connection((host, port), timeout)
        client = LivenClient(sock)
        try:
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            if key is not None:
                sock.sendall(encode_frame(LivenFrame(type="Connect", client_id=key)))
                frame = read_frame(sock)
                if frame.type == "Err":
                    raise LivenServerError(frame.message or "Authentication rejected")
                if frame.type != "Ok":
                    raise RuntimeError("Expected authentication acknowledgement")
            return client
        except BaseException:
            client.close()
            raise

    @staticmethod
    def connect_tls(
        addr: str,
        *,
        cafile: Optional[str] = None,
        certfile: Optional[str] = None,
        keyfile: Optional[str] = None,
        server_hostname: Optional[str] = None,
        timeout: Optional[float] = 10,
    ) -> "LivenClient":
        """Connect with verified TLS, optionally supplying a ZTNA identity."""
        host, port, auth_key = _endpoint(addr)
        if auth_key is not None or (keyfile is not None and certfile is None):
            raise ValueError("Use a client certificate and key for native mTLS")
        context = ssl.create_default_context(cafile=cafile)
        if certfile is not None:
            context.load_cert_chain(certfile, keyfile)
        sock = socket.create_connection((host, port), timeout)
        try:
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            return LivenClient(context.wrap_socket(sock, server_hostname=server_hostname or host))
        except BaseException:
            sock.close()
            raise

    def close(self) -> None:
        """Close the connection, interrupting pending I/O if necessary."""
        self._closed = True
        try:
            self._sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        self._sock.close()

    def __enter__(self) -> "LivenClient":
        return self

    def __exit__(self, exc_type, exc_value, traceback) -> None:
        self.close()

    def _begin(self) -> None:
        if not self._busy.acquire(blocking=False):
            raise RuntimeError("Another request or subscription owns the connection")
        if self._closed:
            self._busy.release()
            raise ConnectionError("Connection closed")

    @staticmethod
    def _records(frame: LivenFrame) -> List[LivenRecord]:
        if frame.type == "Err":
            raise LivenServerError(frame.message or "Server rejected the request")
        if frame.type != "Records":
            raise RuntimeError(f"Unexpected native response: {frame.type}")
        return frame.records or []

    def query(self, dsl: str) -> List[LivenRecord]:
        """Run one ordinary query. An interrupted exchange closes the socket."""
        if _streaming(dsl):
            raise ValueError("Use listen, listen_after, or subscribe for streaming queries")
        request = encode_frame(LivenFrame(type="Query", query=dsl))
        self._begin()
        try:
            self._sock.sendall(request)
            return self._records(read_frame(self._sock))
        except LivenServerError:
            raise  # One complete server reply; the connection stays synchronized.
        except BaseException:
            self.close()
            raise
        finally:
            self._busy.release()

    def listen(
        self, stream: str, *, timeout: Optional[float] = None
    ) -> Generator[LivenRecord, None, None]:
        """Follow new events only. The first iteration sends the request."""
        return self._subscribe(Q.tail(stream), timeout)

    def listen_after(
        self, stream: str, after: int, *, timeout: Optional[float] = None
    ) -> Generator[LivenRecord, None, None]:
        """Replay retained events strictly after the cursor, then follow live."""
        return self._subscribe(Q.tail(stream, after), timeout)

    def subscribe(
        self, pipeline: Pipeline, after: Optional[int] = None, *, timeout: Optional[float] = None
    ) -> Generator[LivenRecord, None, None]:
        """Scan matching current state or replay after a cursor, then follow live."""
        return self._subscribe(pipeline.build_listen(after), timeout)

    def _subscribe(self, dsl: str, timeout: Optional[float]) -> Generator[LivenRecord, None, None]:
        self._begin()
        try:
            self._sock.settimeout(timeout)
            self._sock.sendall(encode_frame(LivenFrame(type="Query", query=dsl)))
            while True:
                try:
                    frame = read_frame(self._sock)
                except FrameEOF:
                    return
                yield from self._records(frame)
        finally:
            self.close()
            self._busy.release()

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

    def recall_filtered(
        self, stream: str, embedding: List[float], k: int, filter: Filter
    ) -> List[LivenRecord]:
        """Apply the predicate inside approximate top-k memory recall."""
        return self.run(Pipeline.from_stream(stream).recall(embedding, k, filter))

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
        """Deprecated one-response compatibility helper; closes the connection."""
        self._begin()
        try:
            self._sock.sendall(encode_frame(LivenFrame(type="Query", query=pipeline.build_listen())))
            return self._records(read_frame(self._sock))
        finally:
            self.close()
            self._busy.release()

    def run_update(self, pipeline: Pipeline, update_value: Any) -> List[LivenRecord]:
        return self.query(pipeline.build_update(update_value))

    def run_delete(self, pipeline: Pipeline) -> List[LivenRecord]:
        return self.query(pipeline.build_delete())
