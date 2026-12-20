import json

from liven_py.types import LivenRecord


def test_field_reads_object_data_value():
    record = LivenRecord.from_wire(
        [
            1,
            1000,
            0,
            0,
            "memories",
            "m1",
            {
                "Object": {
                    "text": {"String": "hello"},
                    "metadata": {"Object": {"user": {"String": "u_123"}}},
                    "_score": {"Float": 0.9},
                }
            },
        ]
    )
    assert record.value["type"] == "Object"
    assert record.field("text") == "hello"
    assert record.field("metadata") == {"user": "u_123"}
    assert record.field("_score") == 0.9


def test_field_keeps_string_fallback_for_older_servers():
    record = LivenRecord.from_wire(
        [
            1,
            1000,
            0,
            0,
            "memories",
            "m1",
            {"String": json.dumps({"id": "m1", "forgotten": True})},
        ]
    )
    assert record.value["type"] == "String"
    assert record.field("id") == "m1"
    assert record.field("forgotten") is True
