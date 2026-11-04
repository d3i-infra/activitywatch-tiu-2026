"""Apple Biome SEGB container and schema-less protobuf decoding.

Format-level helpers, platform-agnostic: read SEGB v1/v2 files (Biome stream
segments) into raw records and decode their protobuf payloads without a
schema. Ported from the standalone ``segb_infocus.py`` script; the
App.InFocus-specific field meaning lives in ``port.platforms.infocus``.

All inputs are ``bytes`` of a single (small) archive member, already read
through the archive reader's guarded per-member path (ADR-0026/0040).
"""
from __future__ import annotations

import datetime as dt
import struct
import zlib
from dataclasses import dataclass
from typing import Iterator

# SEGB format reference
# ---------------------
# v2 (iOS 17+/macOS 14+): "SEGB" at offset 0; 32-byte header
#   (magic, int32 entry_count, double created, 16 pad). Records start at 0x20,
#   each = uint32 crc32 + int32 unknown + payload, 4-byte aligned. Metadata is
#   a trailer of entry_count x 16 bytes at end of file:
#   int32 end_offset (relative to 0x20), int32 state, double timestamp.
# v1 (older): "SEGB" at offset 52; 56-byte header, uint32 end_of_data at 0.
#   Each record = 32-byte header (int32 length, int32 state, double ts1,
#   double ts2, uint32 crc32, int32 unknown) + payload, 8-byte aligned.
#   NOTE: the v1 reader is untested; the sample data is v2 only.
# Timestamps are Cocoa time: seconds since 2001-01-01 UTC.
#
# App.InFocus protobuf payload (reverse-engineered, no official schema):
#   1 string UI context | 2 varint ? | 3 varint open_close | 4 double time
#   6 string bundle id  | 9 string version | 10 string build | 11-13 varint ?
# Older layout (macOS 13): fields 2,3,4,5,6 only; field 4 can differ from the
# SEGB record time by seconds.

COCOA_EPOCH = dt.datetime(2001, 1, 1, tzinfo=dt.timezone.utc)
MAGIC = b"SEGB"
STATE_WRITTEN, STATE_DELETED, STATE_EMPTY = 1, 3, 4


@dataclass
class SegbRecord:
    """One SEGB record: its metadata and raw (still encoded) payload."""
    state: int        # 1 written, 3 deleted, 4 empty
    timestamp: float  # Cocoa seconds, from SEGB metadata
    crc_ok: bool      # stored crc32 matches the payload
    data: bytes



# --- SEGB container -------------------------------------------------------

def segb_version(buf: bytes) -> int | None:
    """Return 2 or 1 depending on where the SEGB magic sits, else None."""
    if buf[:4] == MAGIC:
        return 2
    if len(buf) >= 56 and buf[52:56] == MAGIC:
        return 1
    return None


def read_segb2(buf: bytes) -> Iterator[SegbRecord]:
    """Yield records from a SEGB v2 file, in on-disk order."""
    (count,) = struct.unpack_from("<i", buf, 4)
    if count < 0 or 32 + 16 * count > len(buf):
        raise ValueError(f"implausible entry count {count}")
    trailer = [struct.unpack_from("<iid", buf, len(buf) - 16 * (k + 1))
               for k in range(count)]
    trailer.sort(key=lambda t: t[0])  # by end offset = on-disk order
    pos = 32
    for end, state, ts in trailer:
        if state == STATE_EMPTY:
            continue
        stop = 32 + end
        if stop > len(buf) or stop < pos + 8:
            raise ValueError(f"record end {stop} out of range")
        (crc,) = struct.unpack_from("<I", buf, pos)
        data = buf[pos + 8:stop]
        yield SegbRecord(state, ts, crc == zlib.crc32(data), data)
        pos = stop + (-stop % 4)


def read_segb1(buf: bytes) -> Iterator[SegbRecord]:
    """Yield records from a SEGB v1 file (untested on real data)."""
    (end_of_data,) = struct.unpack_from("<I", buf, 0)
    pos = 56
    while pos + 32 <= min(end_of_data, len(buf)):
        length, state, ts1, _ts2, crc, _unk = struct.unpack_from("<iiddIi", buf, pos)
        pos += 32
        if length < 0 or pos + length > len(buf):
            raise ValueError(f"record length {length} out of range")
        data = buf[pos:pos + length]
        yield SegbRecord(state, ts1, crc == zlib.crc32(data), data)
        pos += length + (-(pos + length) % 8)


def read_segb(buf: bytes) -> Iterator[SegbRecord]:
    """Detect the SEGB version and yield its records."""
    v = segb_version(buf)
    if v == 2:
        return read_segb2(buf)
    if v == 1:
        return read_segb1(buf)
    raise ValueError("not a SEGB file")



# --- protobuf -------------------------------------------------------------

def _varint(b: bytes, i: int) -> tuple[int, int]:
    """Decode a base-128 varint at b[i]; return (value, next index)."""
    result = shift = 0
    while True:
        if i >= len(b):
            raise ValueError("truncated varint")
        x = b[i]
        i += 1
        result |= (x & 0x7F) << shift
        shift += 7
        if x < 0x80:
            return result, i


def decode_protobuf(b: bytes) -> dict[int, object]:
    """Schema-less protobuf decode to {field_number: value}.

    varint -> int, fixed64 -> float (double), fixed32 -> int,
    length-delimited -> bytes. Last value wins for repeated fields.
    Absent fields mean the protobuf default (0 / empty).
    """
    out: dict[int, object] = {}
    i = 0
    while i < len(b):
        tag, i = _varint(b, i)
        field, wire = tag >> 3, tag & 7
        if wire == 0:
            v, i = _varint(b, i)
        elif wire == 1:
            (v,) = struct.unpack_from("<d", b, i)
            i += 8
        elif wire == 5:
            (v,) = struct.unpack_from("<I", b, i)
            i += 4
        elif wire == 2:
            n, i = _varint(b, i)
            if i + n > len(b):
                raise ValueError("truncated length-delimited field")
            v = b[i:i + n]
            i += n
        else:
            raise ValueError(f"unsupported wire type {wire}")
        out[field] = v
    return out


def cocoa_to_iso(seconds: float) -> str:
    """Cocoa seconds -> 'YYYY-MM-DD HH:MM:SS.ffffff' (UTC)."""
    return (COCOA_EPOCH + dt.timedelta(seconds=seconds)).strftime("%Y-%m-%d %H:%M:%S.%f")

