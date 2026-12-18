"""Wire format shared by the load generator and the sink.

A sample is a fixed 20-byte header followed by an opaque payload::

    <seq:uint64><channel:uint32><t_produce:float64><payload:bytes>

``t_produce`` is written by the load generator on the probe host, so the sink can
compute an end-to-end age without trusting clocks of the system under test.
"""

from __future__ import annotations

import struct

HEADER = struct.Struct("<QId")
HEADER_SIZE = HEADER.size

#: Channel reserved for an adapter's warm-up frame.  The sink ignores it, so a
#: system that delivers the warm-up frame twice (an at-least-once sink, a retried
#: micro-batch) cannot be misread as duplicating a real sample.
WARMUP_CHANNEL = 0xFFFFFFFF


def warmup(ts: float, tag: bytes = b"svprobe-warmup") -> bytes:
    """The frame an adapter publishes to prove its path works."""
    return encode(0, WARMUP_CHANNEL, ts, tag)


def encode(seq: int, channel: int, t_produce: float, payload: bytes = b"") -> bytes:
    return HEADER.pack(seq, channel, t_produce) + payload


def decode(raw: bytes) -> tuple[int, int, float, bytes]:
    """Return ``(seq, channel, t_produce, payload)``.

    Raises ``ValueError`` on a short frame, which the sink counts as malformed.
    """
    if len(raw) < HEADER_SIZE:
        raise ValueError(f"short frame: {len(raw)} bytes")
    seq, channel, t_produce = HEADER.unpack_from(raw, 0)
    return seq, channel, t_produce, raw[HEADER_SIZE:]
