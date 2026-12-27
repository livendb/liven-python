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

import msgpack

from .types import LivenFrame, signed_byte

PROTOCOL_VERSION = 0x01
DISCRIMINATOR_MSGPACK = 0x02
DISCRIMINATOR_VECTOR = 0x03

HEADER_SIZE = 5
MAX_FRAME_SIZE = 1024 ** 3  # Same receive cap as the Rust client.


class FrameEOF(ConnectionError):
    """Peer closed at a frame boundary."""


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
    """Read one complete frame without consuming the next one."""
    version = _recv_exact(sock, 1, boundary=True)[0]
    if version == PROTOCOL_VERSION:
        length = int.from_bytes(_recv_exact(sock, 4), "big")
    elif version == 0:
        # Legacy v0: high byte zero, length below 16 MiB.
        length = int.from_bytes(_recv_exact(sock, 3), "big")
    else:
        raise ValueError("Unknown native protocol version")
    if not 0 < length <= MAX_FRAME_SIZE:
        raise ValueError("Invalid native frame length")
    return _decode_payload(_recv_exact(sock, length), legacy=version == 0)


def _recv_exact(sock, size: int, *, boundary: bool = False) -> bytes:
    buf = bytearray()
    while len(buf) < size:
        chunk = sock.recv(min(size - len(buf), 65536))
        if not chunk:
            if boundary and not buf:
                raise FrameEOF("Connection closed")
            raise ConnectionError("Connection closed inside a frame")
        buf.extend(chunk)
    return bytes(buf)


def _decode_payload(payload: bytes, *, legacy: bool) -> LivenFrame:
    discriminator = payload[0]
    if discriminator == DISCRIMINATOR_VECTOR:
        return LivenFrame(type="Vector", values=[signed_byte(n) for n in payload[1:]])
    if discriminator == DISCRIMINATOR_MSGPACK:
        payload = payload[1:]
    elif not legacy:
        raise ValueError("Unknown native frame discriminator")
    return LivenFrame.from_wire(msgpack.unpackb(payload))
