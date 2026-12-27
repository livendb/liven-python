"""Native framing/lifecycle regressions and optional LivenDB integration."""

import os
import socket
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager

import msgpack
import pytest

from liven_py import Filter, LivenClient, LivenFrame, LivenRecord, LivenServerError, Pipeline
from liven_py.protocol import MAX_FRAME_SIZE, encode_frame, read_frame


def test_fragmented_and_coalesced_frames_preserve_u64_and_signed_vectors():
    client, peer = socket.socketpair()
    with client, peer:
        client.settimeout(2)
        record = LivenRecord(sequence_id=2**64 - 1, value={"type": "Vector", "value": [-128, -1, 127]})
        first = encode_frame(LivenFrame(type="Records", records=[record]))
        second = encode_frame(LivenFrame(type="Vector", values=[-128, -1, 127]))
        legacy = msgpack.packb({"Connect": ["test", 1]})
        with threading_task(lambda: (peer.sendall(first[:2]), peer.sendall(first[2:] + second + len(legacy).to_bytes(4, "big") + legacy))):
            assert read_frame(client).records == [record]
            assert read_frame(client).values == [-128, -1, 127]
            assert read_frame(client).client_id == "test"


@contextmanager
def threading_task(task):
    with ThreadPoolExecutor(max_workers=1) as executor:
        future = executor.submit(task)
        yield
        future.result(timeout=3)


@pytest.mark.parametrize("header", [b"\x02", b"\x01\x00\x00\x00\x00", b"\x01" + (MAX_FRAME_SIZE + 1).to_bytes(4, "big")])
def test_rejects_invalid_headers_without_waiting_for_body(header):
    client, peer = socket.socketpair()
    with client, peer:
        client.settimeout(1)
        peer.sendall(header)
        with pytest.raises(ValueError):
            read_frame(client)


def test_timeout_closes_connection_and_prevents_reuse():
    client, peer = socket.socketpair()
    with LivenClient(client) as db, peer:
        client.settimeout(0.05)
        peer.settimeout(1)
        with pytest.raises(socket.timeout):
            db.query("status()")
        assert read_frame(peer).query == "status()"
        assert peer.recv(1) == b""
        with pytest.raises(ConnectionError):
            db.query("status()")


def test_concurrent_request_is_rejected_and_close_interrupts_pending_read():
    client, peer = socket.socketpair()
    with LivenClient(client) as db, peer, ThreadPoolExecutor(max_workers=1) as worker:
        client.settimeout(2)
        peer.settimeout(2)
        pending = worker.submit(db.query, "status()")
        assert read_frame(peer).query == "status()"
        with pytest.raises(RuntimeError, match="owns the connection"):
            db.query("streams()")
        db.close()
        with pytest.raises(OSError):
            pending.result(timeout=2)
        assert peer.recv(1) == b""


def test_resumable_tail_yields_full_width_id_then_terminal_error():
    client, peer = socket.socketpair()
    with LivenClient(client) as db, peer:
        peer.settimeout(2)
        cursor = 2**64 - 2
        def server():
            assert read_frame(peer).query == f'tail("events", after({cursor}))'
            record = LivenRecord(sequence_id=cursor + 1)
            peer.sendall(encode_frame(LivenFrame(type="Records", records=[record])))
            peer.sendall(encode_frame(LivenFrame(type="Err", message="subscription_error: subscriber lagged")))
            assert peer.recv(1) == b""
        with threading_task(server):
            feed = db.listen_after("events", cursor, timeout=2)
            assert next(feed).sequence_id == cursor + 1
            with pytest.raises(LivenServerError) as rejected:
                next(feed)
            assert rejected.value.code == "subscription_error"
            assert next(feed, None) is None


def test_builder_prioritizes_exact_cursors_and_quoted_fields():
    pipeline = Pipeline.from_stream("events").filter(Filter.field("kind").eq('a"\\\n')).map(["field name"])
    assert 'map("field name")' in pipeline.build()
    assert pipeline.build_listen(2**64 - 1).endswith(".listen(after(18446744073709551615))")
    for invalid in (-1, 2**64, True, 1.0):
        with pytest.raises(ValueError):
            pipeline.build_listen(invalid)


ADDR = os.environ.get("LIVEN_TEST_ADDR")
TLS_ADDR = os.environ.get("LIVEN_TEST_TLS_ADDR")


@pytest.mark.skipif(not ADDR, reason="requires an isolated LivenDB server")
def test_native_filtered_replay_live_acknowledgement_and_escaping():
    stream = f"events_{uuid.uuid4().hex}"
    text = 'quote " slash \\ \b\f\x01 😀'
    with LivenClient.connect(ADDR, timeout=3) as writer, LivenClient.connect(ADDR, timeout=3) as reader:
        try:
            [first] = writer.insert(stream, "checkpoint", {"kind": text})
            rows = writer.insert_many(stream, [("replay", {"kind": text, "field name": text}), ("skip", {"kind": "skip"})])
            assert len(rows) == 2
            with pytest.raises(LivenServerError):
                writer.insert_many(stream, [("not_written", {}), ("skip", {})])
            assert writer.get(stream, "not_written") == []
            pipeline = Pipeline.from_stream(stream).filter(Filter.field("kind").eq(text))
            assert any(row.field("field name") == text for row in writer.map(stream, ["field name"]))
            with pytest.raises(ValueError, match="streaming"):
                writer.query(pipeline.build_listen())
            feed = reader.subscribe(pipeline, first.sequence_id, timeout=3)
            assert next(feed).sequence_id == rows[0].sequence_id
            [live] = writer.insert(stream, "live", {"kind": text})
            assert next(feed).sequence_id == live.sequence_id
            feed.close()
            with pytest.raises(ConnectionError):
                reader.status()
            with LivenClient.connect(ADDR, timeout=3) as rejected:
                feed = rejected.listen_after(stream, 2**64 - 1, timeout=3)
                with pytest.raises(LivenServerError) as error:
                    next(feed)
                assert error.value.code == "subscription_error"
                assert next(feed, None) is None
        finally:
            writer.drop_stream(stream)


@pytest.mark.skipif(not ADDR, reason="requires an isolated LivenDB server")
def test_filtered_recall_widens_past_the_first_ineligible_neighbor():
    stream = f"memory_{uuid.uuid4().hex}"
    with LivenClient.connect(ADDR, timeout=3) as db:
        try:
            db.remember(stream, {"id": "near", "text": "not eligible", "embedding": [1, 0], "metadata": {"eligible": "no"}})
            db.remember(stream, {"id": "eligible", "text": "eligible", "embedding": [0.8, 0.2], "metadata": {"eligible": "yes"}})
            assert db.recall(stream, [1, 0], 1)[0].key == "near"
            assert db.recall_filtered(stream, [1, 0], 1, Filter.field("metadata.eligible").eq("yes"))[0].key == "eligible"
        finally:
            db.drop_stream(stream)


@pytest.mark.skipif(not ADDR, reason="requires a plaintext LivenDB server")
def test_tls_never_falls_back():
    with pytest.raises(OSError):
        LivenClient.connect_tls(ADDR.split("?")[0], timeout=3)


@pytest.mark.skipif(not TLS_ADDR, reason="requires an isolated ZTNA server")
def test_mtls_requires_trust_and_server_identity():
    import ssl
    identity = dict(certfile=os.environ["LIVEN_TEST_TLS_CERT"], keyfile=os.environ["LIVEN_TEST_TLS_KEY"], timeout=3)
    ca = os.environ["LIVEN_TEST_TLS_CA"]
    with pytest.raises(ssl.SSLCertVerificationError):
        LivenClient.connect_tls(TLS_ADDR, **identity)
    with pytest.raises(ssl.SSLCertVerificationError):
        LivenClient.connect_tls(TLS_ADDR, cafile=ca, server_hostname="wrong.invalid", **identity)
    with LivenClient.connect_tls(TLS_ADDR, cafile=ca, **identity) as db:
        assert db.status()
