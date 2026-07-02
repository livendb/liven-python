"""
LivenDB Python Client — Wire Protocol.

Handles framing (version + length + discriminator) and msgpack
serialization/deserialization compatible with the Rust rmp_serde codec.

Frame format:
  [version: u8][length: u32 BE][discriminator: u8][payload]
  version = 0x01
  discriminator: 0x02 = msgpack frame, 0x03 = vector frame
"""

from __future__ import annotations

import struct
from typing import Optional, Tuple

import msgpack

from .types import LivenFrame, LivenRecord

PROTOCOL_VERSION = 0x01
DISCRIMINATOR_MSGPACK = 0x02
DISCRIMINATOR_VECTOR = 0x03

# Header size: version(1) + length(4) = 5 bytes
HEADER_SIZE = 5


def encode_frame(frame: LivenFrame) -> bytes:
    """Encode a LivenFrame into a framed byte buffer ready to send over TCP."""
    if frame.type == "Vector":
        # Raw vector bytes, discriminator 0x03
        payload = bytes([DISCRIMINATOR_VECTOR]) + bytes(
            [v & 0xFF for v in (frame.values or [])]
        )
    else:
        # msgpack-encoded, discriminator 0x02
        wire_data = frame.to_wire()
        serialized = msgpack.packb(wire_data)
        payload = bytes([DISCRIMINATOR_MSGPACK]) + serialized

    header = struct.pack("!BI", PROTOCOL_VERSION, len(payload))
    return header + payload


def read_frame(sock) -> LivenFrame:
    """Read one complete frame from a socket.
    Blocks until a full frame is received."""
    # Read at least the 5-byte header
    header = _recv_exact(sock, HEADER_SIZE)
    version = header[0]
    (payload_len,) = struct.unpack("!I", header[1:5])

    payload = _recv_exact(sock, payload_len)

    if version != PROTOCOL_VERSION:
        # Legacy v0: 4-byte length prefix, no version/discriminator
        return _decode_v0(payload)

    return _decode_payload(payload)


def _recv_exact(sock, n: int) -> bytes:
    """Receive exactly n bytes from a socket."""
    buf = bytearray()
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise ConnectionError("Connection closed")
        buf.extend(chunk)
    return bytes(buf)


def _decode_payload(payload: bytes) -> LivenFrame:
    """Decode a v1 frame payload (after header)."""
    if not payload:
        raise ValueError("Empty frame payload")

    discriminator = payload[0]
    data = payload[1:]

    if discriminator == DISCRIMINATOR_VECTOR:
        return LivenFrame(type="Vector", values=list(data))

    if discriminator != DISCRIMINATOR_MSGPACK:
        # Try legacy v0 fallback
        try:
            decoded = msgpack.unpackb(payload)
            return LivenFrame.from_wire(decoded)
        except Exception:
            raise ValueError(f"Unknown discriminator: {discriminator}")

    decoded = msgpack.unpackb(data)
    return LivenFrame.from_wire(decoded)


def _decode_v0(payload: bytes) -> LivenFrame:
    """Decode a legacy v0 frame (payload = full msgpack data)."""
    decoded = msgpack.unpackb(payload)
    return LivenFrame.from_wire(decoded)
