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
