"""
LivenDB Python Client — Type definitions.

Mirrors the types in liven::types (Rust) and the TS client,
using plain Python dicts for the wire-format DataValue representation
and Python dataclasses for Record and Frame types.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple, Union

# ─── DataValue ─────────────────────────────────────────────────────────
# Rust serde externally tagged enum representation on the wire.
# We store it as a plain dict {"type": "...", "value": ...} internally.
# Conversion functions handle the wire ↔ internal mapping.

DataValue = Dict[str, Any]
"""
Internal DataValue format:
  {"type": "Null"}
  {"type": "Bool",   "value": bool}
  {"type": "Int",    "value": int}
  {"type": "UInt",   "value": int}
  {"type": "Float",  "value": float}
  {"type": "String", "value": str}
  {"type": "Binary", "value": [int, ...]}
  {"type": "Array",  "value": [DataValue, ...]}
  {"type": "Object", "value": {str: DataValue}}
  {"type": "Vector", "value": [int, ...]}
"""


def signed_byte(value: int) -> int:
    return ((value + 128) & 0xFF) - 128


def _sequence_id(value: Any) -> int:
    if type(value) is not int or not 0 <= value < 2**64:
        raise ValueError("Invalid native sequence ID")
    return value


def normalize_data_value(raw: Any) -> DataValue:
    """Convert a decoded msgpack value (rmp_serde externally tagged)
    to our internal {type, value} format."""
    if raw is None:
        return {"type": "Null"}
    if raw == "Null":
        return {"type": "Null"}
    if not isinstance(raw, dict):
        return {"type": "Null"}
    keys = list(raw.keys())
    if len(keys) != 1:
        # Check if already in internal format
        if "type" in raw and "value" in raw:
            return raw  # type: ignore
        return {"type": "String", "value": json.dumps(raw)}
    variant = keys[0]
    inner = raw[variant]
    if variant == "Null":
        return {"type": "Null"}
    elif variant == "Bool":
        return {"type": "Bool", "value": bool(inner)}
    elif variant == "Int":
        return {"type": "Int", "value": int(inner)}
    elif variant == "UInt":
        return {"type": "UInt", "value": int(inner)}
    elif variant == "Float":
        return {"type": "Float", "value": float(inner)}
    elif variant == "String":
        return {"type": "String", "value": str(inner)}
    elif variant == "Binary":
        return {"type": "Binary", "value": [b & 0xFF for b in inner]}
    elif variant == "Array":
        return {
            "type": "Array",
            "value": [normalize_data_value(item) for item in inner],
        }
    elif variant == "Object":
        if isinstance(inner, dict):
            return {
                "type": "Object",
                "value": {k: normalize_data_value(v) for k, v in inner.items()},
            }
        return {"type": "Null"}
    elif variant == "Vector":
        return {"type": "Vector", "value": [signed_byte(n) for n in inner]}
    else:
        return {"type": "String", "value": json.dumps(raw)}


def denormalize_data_value(dv: DataValue) -> Any:
    """Convert internal {type, value} back to rmp_serde externally tagged format."""
    t = dv.get("type")
    v = dv.get("value")
    if t == "Null":
        return "Null"
    elif t == "Bool":
        return {"Bool": bool(v)}
    elif t == "Int":
        return {"Int": int(v)}
    elif t == "UInt":
        return {"UInt": int(v)}
    elif t == "Float":
        return {"Float": float(v)}
    elif t == "String":
        return {"String": str(v)}
    elif t == "Binary":
        return {"Binary": [b & 0xFF for b in v]}
    elif t == "Array":
        return {"Array": [denormalize_data_value(item) for item in v]}
    elif t == "Object":
        return {"Object": {k: denormalize_data_value(v) for k, v in v.items()}}
    elif t == "Vector":
        return {"Vector": [signed_byte(n) for n in v]}
    else:
        return {"String": json.dumps(dv)}


# ─── Record ────────────────────────────────────────────────────────────


@dataclass
class LivenRecord:
    sequence_id: int = 0
    timestamp: int = 0
    type_tag: int = 0
    flags: int = 0
    stream_name: str = ""
    key: str = ""
    value: DataValue = field(default_factory=lambda: {"type": "Null"})

    @staticmethod
    def from_wire(raw: Any) -> "LivenRecord":
        """Parse a record from wire format (tuple or dict)."""
        if isinstance(raw, (list, tuple)) and len(raw) >= 7:
            return LivenRecord(
                sequence_id=_sequence_id(raw[0]),
                timestamp=int(raw[1]),
                type_tag=int(raw[2]),
                flags=int(raw[3]),
                stream_name=str(raw[4] or ""),
                key=str(raw[5] or ""),
                value=normalize_data_value(raw[6]),
            )
        if isinstance(raw, dict):
            return LivenRecord(
                sequence_id=_sequence_id(raw.get("sequence_id")),
                timestamp=int(raw.get("timestamp", 0)),
                type_tag=int(raw.get("type_tag", 0)),
                flags=int(raw.get("flags", 0)),
                stream_name=str(raw.get("stream_name", "")),
                key=str(raw.get("key", "")),
                value=normalize_data_value(raw.get("value")),
            )
        raise ValueError("Invalid native record")

    def field(self, name: str) -> Any:
        """Extract a field from the record's value.
        Handles both DataValue::Object and DataValue::String (JSON-encoded)."""
        dv = self.value
        if dv.get("type") == "Object":
            inner = dv.get("value", {})
            sub = inner.get(name)
            if sub is None:
                return None
            return _data_value_to_plain(sub)
        if dv.get("type") == "String":
            try:
                obj = json.loads(dv.get("value", "{}"))
            except (json.JSONDecodeError, TypeError):
                return dv.get("value")
            if isinstance(obj, dict):
                return obj.get(name)
            return None
        if dv.get("type") in ("Int", "UInt"):
            return dv.get("value")
        if dv.get("type") == "Float":
            return dv.get("value")
        if dv.get("type") == "Bool":
            return dv.get("value")
        return None


def _data_value_to_plain(dv: Any) -> Any:
    """Convert a DataValue dict to a plain Python value."""
    if not isinstance(dv, dict):
        return dv
    t = dv.get("type")
    v = dv.get("value")
    if t in ("String", "Int", "UInt", "Float", "Bool"):
        return v
    if t == "Null":
        return None
    if t == "Array":
        return [_data_value_to_plain(item) for item in (v or [])]
    if t == "Vector":
        return list(v or [])
    if t == "Binary":
        return v
    if t == "Object":
        if isinstance(v, dict):
            return {k: _data_value_to_plain(child) for k, child in v.items()}
        return v
    return v


# ─── Frame ─────────────────────────────────────────────────────────────


@dataclass
class LivenFrame:
    type: str  # "Query" | "Records" | "Connect" | "Ok" | "Err" | "Vector"
    query: Optional[str] = None
    records: Optional[List[LivenRecord]] = None
    client_id: Optional[str] = None
    protocol_version: Optional[int] = None
    message: Optional[str] = None
    values: Optional[List[int]] = None

    @staticmethod
    def from_wire(raw: Any) -> "LivenFrame":
        """Parse a decoded msgpack value into a LivenFrame.
        Handles serde externally tagged enum format."""
        if raw == "Ok":
            return LivenFrame(type="Ok")
        if not isinstance(raw, dict) or len(raw) != 1:
            raise ValueError("Unknown native frame")
        # Externally tagged: {"VariantName": value}
        if isinstance(raw.get("Query"), str):
            return LivenFrame(type="Query", query=str(raw["Query"]))
        if isinstance(raw.get("Records"), list):
            raw_records = raw["Records"]
            records = (
                [LivenRecord.from_wire(r) for r in raw_records] if raw_records else []
            )
            return LivenFrame(type="Records", records=records)
        if "Connect" in raw:
            c = raw["Connect"]
            if isinstance(c, (tuple, list)):
                c = dict(zip(("client_id", "protocol_version"), c))
            if not isinstance(c, dict) or not isinstance(c.get("client_id"), str):
                raise ValueError("Invalid Connect frame")
            return LivenFrame(
                type="Connect",
                client_id=str(c.get("client_id", "")),
                protocol_version=int(c["protocol_version"])
                if c.get("protocol_version")
                else None,
            )
        if isinstance(raw.get("Err"), str):
            return LivenFrame(type="Err", message=str(raw["Err"]))
        if "Vector" in raw:
            return LivenFrame(type="Vector", values=list(raw["Vector"]))
        raise ValueError("Unknown native frame")

    def to_wire(self) -> Any:
        """Convert to msgpack-serializable format (serde externally tagged)."""
        if self.type == "Query":
            return {"Query": self.query or ""}
        elif self.type == "Records":
            return {"Records": [self._record_to_wire(r) for r in (self.records or [])]}
        elif self.type == "Connect":
            return {
                "Connect": {
                    "client_id": self.client_id or "",
                    "protocol_version": self.protocol_version or 1,
                }
            }
        elif self.type == "Ok":
            return "Ok"
        elif self.type == "Err":
            return {"Err": self.message or ""}
        elif self.type == "Vector":
            return {"Vector": self.values or []}
        else:
            raise ValueError(f"Unknown frame type: {self.type}")

    @staticmethod
    def _record_to_wire(record: LivenRecord) -> Any:
        """Convert a LivenRecord back to wire format: [seq, ts, tag, flags, stream, key, value]."""
        return [
            record.sequence_id,
            record.timestamp,
            record.type_tag,
            record.flags,
            record.stream_name,
            record.key,
            denormalize_data_value(record.value),
        ]


# ─── Pipeline & Filter types ──────────────────────────────────────────

# Filter expression (for DSL serialization)
FilterExpr = Dict[str, Any]
"""
{"kind": "Simple", "field": str, "operator": str, "value": Any}
{"kind": "And", "left": FilterExpr, "right": FilterExpr}
{"kind": "Or", "left": FilterExpr, "right": FilterExpr}
{"kind": "Not", "expr": FilterExpr}
"""

# Pipeline stage
PipelineStage = Dict[str, Any]

# Memory record input for ``LivenClient.remember``.
# Fields: text (required), embedding (required, List[float]), id, metadata, ttl (ms).
MemoryInput = Dict[str, Any]

# Aggregate strategies
AggregateStrategy = str  # "count" | "sum" | "avg"
