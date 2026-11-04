"""Synthetic builders for InFocus tests. No real participant data (ADR-0014).

- protobuf: ``infocus_payload`` encodes an App.InFocus event the way Biome does
  (field numbers per segb_infocus.py's reverse-engineered layout).
- SEGB v2: ``build_segb2`` writes a container the reader in
  ``port.helpers.segb`` accepts.
- SQLite: ``build_sync_db`` serializes a ``DevicePeer`` table with the real
  sync.db schema, WAL-mode header by default (all real samples are WAL-mode).
- parts: ``part``/``zip_part`` give BytesIO objects with the ``name``/``size``
  attributes upload adapters carry.
"""
import io
import sqlite3
import struct
import zipfile
import zlib

DEVICE_PEER_SCHEMA = """CREATE TABLE DevicePeer (
 device_identifier STRING NOT NULL,
 me BOOLEAN,
 name STRING,
 model STRING,
 platform INTEGER,
 last_sync_date INTEGER,
 protocol_version INTEGER NOT NULL
, ids_device_identifier STRING)"""


def uvarint(n: int) -> bytes:
    out = bytearray()
    while True:
        b = n & 0x7F
        n >>= 7
        if n:
            out.append(b | 0x80)
        else:
            out.append(b)
            return bytes(out)


def pb_varint(field: int, value: int) -> bytes:
    return uvarint(field << 3 | 0) + uvarint(value)


def pb_double(field: int, value: float) -> bytes:
    return uvarint(field << 3 | 1) + struct.pack("<d", value)


def pb_bytes(field: int, value: bytes) -> bytes:
    return uvarint(field << 3 | 2) + uvarint(len(value)) + value


def infocus_payload(bundle: str, open_close: int, cocoa_ts: float,
                    version: str = "1.0", build: str = "100", ui_context: str = "") -> bytes:
    out = b""
    if ui_context:
        out += pb_bytes(1, ui_context.encode())
    out += pb_varint(3, open_close) + pb_double(4, cocoa_ts) + pb_bytes(6, bundle.encode())
    if version:
        out += pb_bytes(9, version.encode())
    if build:
        out += pb_bytes(10, build.encode())
    return out


def build_segb2(records: list[tuple[int, float, bytes]]) -> bytes:
    """records: (state, cocoa_timestamp, payload). state 1 written, 3 deleted, 4 empty."""
    body = bytearray()
    trailer = []
    for state, ts, payload in records:
        body += struct.pack("<Ii", zlib.crc32(payload), 0) + payload
        trailer.append((len(body), state, ts))  # end offset relative to 0x20
        body += b"\x00" * (-len(body) % 4)
    header = b"SEGB" + struct.pack("<i", len(records)) + struct.pack("<d", 0.0) + b"\x00" * 16
    tail = b"".join(struct.pack("<iid", *t) for t in reversed(trailer))
    return header + bytes(body) + tail


def build_sync_db(rows: list[dict], wal_header: bool = True) -> bytes:
    con = sqlite3.connect(":memory:")
    con.execute(DEVICE_PEER_SCHEMA)
    con.executemany(
        "INSERT INTO DevicePeer (device_identifier, me, model, platform, last_sync_date, protocol_version)"
        " VALUES (:device_identifier, :me, :model, :platform, :last_sync_date, 1)",
        rows,
    )
    con.commit()
    data = bytearray(con.serialize())
    con.close()
    if wal_header:
        data[18] = data[19] = 2
    return bytes(data)


def part(name: str, data: bytes) -> io.BytesIO:
    buf = io.BytesIO(data)
    buf.name = name
    buf.size = len(data)
    return buf


def zip_part(name: str, entries: list[tuple[str, bytes]]) -> io.BytesIO:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        for path, content in entries:
            zf.writestr(path, content)
    return part(name, buf.getvalue())
