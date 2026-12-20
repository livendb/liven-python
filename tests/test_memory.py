import os
import time

import pytest

from liven_py import LivenClient

ADDR = os.environ.get("LIVEN_TEST_ADDR")


@pytest.mark.skipif(
    not ADDR,
    reason="set LIVEN_TEST_ADDR=127.0.0.1:43121 to run against a live LivenDB server",
)
def test_memory_round_trip():
    client = LivenClient.connect(ADDR)
    stream = f"memories_py_test_{time.time_ns()}"
    try:
        embedding = [0.12, -0.4, 0.33, 1e-7]
        memory_id = f"m{time.time_ns()}"

        remembered = client.remember(
            stream,
            {
                "id": memory_id,
                "text": "prefers email",
                "embedding": embedding,
                "metadata": {"user": "u_123"},
                "ttl": 60_000,
            },
        )
        assert remembered[0].field("id") == memory_id

        hits = client.recall(stream, embedding, 5)
        assert len(hits) == 1
        assert hits[0].key == memory_id
        assert hits[0].field("text") == "prefers email"
        assert hits[0].field("metadata") == {"user": "u_123"}
        assert hits[0].field("_score") > 0.99

        forgotten = client.forget(stream, memory_id)
        assert forgotten[0].field("forgotten") is True

        assert client.recall(stream, embedding, 5) == []

        history = client.history(stream)
        assert len(history) == 2
    finally:
        try:
            client.drop_stream(stream)
        except Exception:
            pass
        client.close()
