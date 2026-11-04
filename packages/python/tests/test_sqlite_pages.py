"""sqlite_pages must agree with stdlib sqlite3 while only doing bounded reads."""
import io
import sqlite3

import pytest

from infocus_fixtures import build_sync_db
from port.helpers.sqlite_pages import SqliteFile, SqliteFormatError, table_columns


class BoundedReader(io.BytesIO):
    """Fails the test on any unbounded or larger-than-a-page read (ADR-0026)."""

    max_read = 65536

    def read(self, n=-1):
        assert n is not None and 0 <= n <= self.max_read, f"unbounded read({n})"
        return super().read(n)


def _db_bytes(ddl: str, rows: list[tuple], page_size: int = 1024, insert: str | None = None) -> bytes:
    con = sqlite3.connect(":memory:")
    con.execute(f"PRAGMA page_size={page_size}")
    con.execute("VACUUM")
    con.execute(ddl)
    name = ddl.split()[2]
    if rows:
        marks = ",".join("?" * len(rows[0]))
        con.executemany(insert or f"INSERT INTO {name} VALUES ({marks})", rows)
    con.commit()
    data = con.serialize()
    con.close()
    return data


def _expected(data: bytes, table: str) -> list[dict]:
    con = sqlite3.connect(":memory:")
    con.deserialize(data)
    cur = con.execute(f"SELECT * FROM {table} ORDER BY rowid")
    names = [d[0] for d in cur.description]
    rows = [dict(zip(names, r)) for r in cur.fetchall()]
    con.close()
    return rows


def test_small_table_matches_sqlite3():
    rows = [("a", 1, None, 2.5, b"\x00\x01"), ("b", -7, "x", 1e300, b""), ("ü", 2**40, "", 0.0, None)]
    data = _db_bytes("CREATE TABLE t (s TEXT, i INTEGER, n TEXT, f REAL, b BLOB)", rows)
    assert SqliteFile(BoundedReader(data)).read_table("t") == _expected(data, "t")


def test_multi_level_btree_matches_sqlite3():
    rows = [(f"device-{k:05d}", k, k * 0.5) for k in range(3000)]
    data = _db_bytes("CREATE TABLE big (name TEXT, k INTEGER, f REAL)", rows, page_size=512)
    got = SqliteFile(BoundedReader(data)).read_table("big")
    assert got == _expected(data, "big")
    assert len(got) == 3000


def test_overflow_payloads_match_sqlite3():
    rows = [("x" * 5000, 1), ("y" * 70000, 2), ("short", 3)]
    data = _db_bytes("CREATE TABLE o (txt TEXT, k INTEGER)", rows, page_size=1024)
    assert SqliteFile(BoundedReader(data)).read_table("o") == _expected(data, "o")


def test_integer_primary_key_is_rowid_alias():
    data = _db_bytes("CREATE TABLE p (id INTEGER PRIMARY KEY, v TEXT)", [(10, "a"), (42, "b")])
    assert SqliteFile(BoundedReader(data)).read_table("p") == [{"id": 10, "v": "a"}, {"id": 42, "v": "b"}]


def test_column_added_by_alter_table_reads_as_none():
    con = sqlite3.connect(":memory:")
    con.execute("CREATE TABLE a (x TEXT)")
    con.execute("INSERT INTO a VALUES ('old')")
    con.execute("ALTER TABLE a ADD COLUMN y TEXT")
    con.execute("INSERT INTO a VALUES ('new', 'yy')")
    con.commit()
    data = con.serialize()
    assert SqliteFile(BoundedReader(data)).read_table("a") == [{"x": "old", "y": None}, {"x": "new", "y": "yy"}]


def test_reads_wal_mode_header_and_device_peer_schema():
    data = build_sync_db([
        {"device_identifier": "AAA", "me": 1, "model": "25B78", "platform": 3, "last_sync_date": None},
        {"device_identifier": "BBB", "me": 0, "model": 1.9e242, "platform": 2, "last_sync_date": 1666390595.05},
    ])
    rows = SqliteFile(BoundedReader(data)).read_table("DevicePeer")
    assert [(r["device_identifier"], r["me"], r["model"], r["platform"], r["last_sync_date"]) for r in rows] == [
        ("AAA", 1, "25B78", 3, None),
        ("BBB", 0, 1.9e242, 2, 1666390595.05),
    ]
    assert rows[0]["ids_device_identifier"] is None


def test_table_lookup_is_case_insensitive_and_missing_raises_keyerror():
    data = _db_bytes("CREATE TABLE Thing (v TEXT)", [("a",)])
    f = SqliteFile(BoundedReader(data))
    assert f.read_table("thing") == [{"v": "a"}]
    with pytest.raises(KeyError):
        f.read_table("nope")


def test_not_sqlite_raises():
    with pytest.raises(SqliteFormatError):
        SqliteFile(BoundedReader(b"definitely not a database" * 10))


def test_truncated_file_raises():
    data = _db_bytes("CREATE TABLE t (v TEXT)", [("a",)])
    with pytest.raises(SqliteFormatError):
        SqliteFile(BoundedReader(data[:1500])).read_table("t")


def test_table_columns_parsing():
    assert table_columns('CREATE TABLE x ("a b" TEXT, [c] INT, `d`, e REAL DEFAULT (1,2), '
                         "CONSTRAINT pk PRIMARY KEY (e), UNIQUE (c))") == (["a b", "c", "d", "e"], None)
    assert table_columns("CREATE TABLE y (id INTEGER PRIMARY KEY DESC, v)") == (["id", "v"], None)
    assert table_columns("CREATE TABLE z (id integer primary key autoincrement, v)") == (["id", "v"], "id")


# --- malformed files: the only exceptions out of read_table are SqliteFormatError / KeyError ---

import signal  # noqa: E402
import struct  # noqa: E402
from contextlib import contextmanager  # noqa: E402


@contextmanager
def _deadline(seconds: float):
    """Turn a hang / runaway allocation into a test failure instead of an OOM."""
    def _boom(*_a):
        raise TimeoutError(f"took longer than {seconds}s")
    old = signal.signal(signal.SIGALRM, _boom)
    signal.setitimer(signal.ITIMER_REAL, seconds)
    try:
        yield
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, old)


def _enc_varint(v: int) -> bytes:
    out = [v & 0x7F]
    v >>= 7
    while v:
        out.append((v & 0x7F) | 0x80)
        v >>= 7
    return bytes(reversed(out))


def _page_bounds(data: bytes, pgno: int) -> tuple[int, int]:
    (ps,) = struct.unpack_from(">H", data, 16)
    return (pgno - 1) * ps, ps


def _first_cell(data: bytes, pgno: int) -> tuple[int, int, int]:
    """(page start, page size, offset of the first cell pointer) for a non-root-page leaf/interior."""
    start, ps = _page_bounds(data, pgno)
    return start, ps, start + (8 if data[start] == 0x0D else 12)


def test_overflow_self_loop_with_huge_declared_size_raises_quickly():
    data = bytearray(_db_bytes("CREATE TABLE o (b BLOB)", [(b"x" * 5000,)], page_size=1024))
    start, ps, ptr_at = _first_cell(data, 2)
    u = ps - data[20]
    size = 1 << 33  # 8 GiB declared payload
    max_local, min_local = u - 35, ((u - 12) * 32 // 255) - 23
    k = min_local + ((size - min_local) % (u - 4))
    local = k if k <= max_local else min_local
    cell = _enc_varint(size) + b"\x01" + b"a" * local + struct.pack(">I", 3)
    cp = ps - len(cell)
    data[start + cp:start + ps] = cell
    struct.pack_into(">H", data, ptr_at, cp)
    o_start, _ = _page_bounds(data, 3)
    struct.pack_into(">I", data, o_start, 3)  # overflow page 3 -> itself
    with _deadline(3), pytest.raises(SqliteFormatError):
        SqliteFile(BoundedReader(bytes(data))).read_table("o")


def test_overflow_cycle_within_declared_size_raises():
    """A two-page overflow cycle (3 -> 4 -> 3) is caught by the seen-set even when the size is plausible."""
    data = bytearray(_db_bytes("CREATE TABLE o (b BLOB)", [(b"x" * 5000,)], page_size=1024))
    o4, _ = _page_bounds(data, 4)
    struct.pack_into(">I", data, o4, 3)
    with pytest.raises(SqliteFormatError):
        SqliteFile(BoundedReader(bytes(data))).read_table("o")


def test_btree_interior_cycle_raises():
    rows = [(f"device-{k:05d}", k) for k in range(3000)]
    data = bytearray(_db_bytes("CREATE TABLE big (name TEXT, k INTEGER)", rows, page_size=512))
    start, _ = _page_bounds(data, 2)
    assert data[start] == 0x05  # table root is an interior page
    struct.pack_into(">I", data, start + 8, 2)  # right-most child -> itself
    with pytest.raises(SqliteFormatError):
        SqliteFile(BoundedReader(bytes(data))).read_table("big")


def test_cell_count_beyond_page_raises_format_error():
    data = bytearray(_db_bytes("CREATE TABLE t (v TEXT)", [("a",)]))
    start, _ = _page_bounds(data, 2)
    struct.pack_into(">H", data, start + 3, 0xFFFF)
    with pytest.raises(SqliteFormatError):
        SqliteFile(BoundedReader(bytes(data))).read_table("t")


def test_interior_cell_pointer_out_of_page_raises_format_error():
    rows = [(f"device-{k:05d}", k) for k in range(3000)]
    data = bytearray(_db_bytes("CREATE TABLE big (name TEXT, k INTEGER)", rows, page_size=512))
    start, ps, ptr_at = _first_cell(data, 2)
    struct.pack_into(">H", data, ptr_at, ps - 2)  # 4-byte child pointer would run off the page
    with pytest.raises(SqliteFormatError):
        SqliteFile(BoundedReader(bytes(data))).read_table("big")


def _patch_record(old: bytes, new: bytes) -> bytes:
    data = bytearray(_db_bytes("CREATE TABLE t (v TEXT)", [("abc",)]))
    start, ps = _page_bounds(data, 2)
    at = data.index(old, start, start + ps)
    data[at:at + len(old)] = new
    return bytes(data)


def test_truncated_record_value_raises():
    data = _patch_record(b"\x02\x13abc", b"\x02\x7fabc")  # TEXT serial type claims 57 bytes
    with pytest.raises(SqliteFormatError):
        SqliteFile(BoundedReader(data)).read_table("t")


def test_record_header_longer_than_payload_raises():
    data = _patch_record(b"\x02\x13abc", b"\x7f\x13abc")
    with pytest.raises(SqliteFormatError):
        SqliteFile(BoundedReader(data)).read_table("t")
