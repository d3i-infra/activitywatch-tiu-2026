# InFocus Platform Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add an `infocus` data-donation platform that decodes Apple Biome `App.InFocus` SEGB streams (one or more `.zip` uploads) plus a `sync.db` (device info) into one donated table, porting `/home/turbo/d3i/projects/matti/mac/segb_infocus.py`.

**Architecture:** A new overridable `FlowBuilder.build_upload(parts)` hook lets a multi-file platform shape its upload (default: `ArchiveSet(parts)`, unchanged behaviour). Format code lives in two platform-agnostic helpers: `helpers/segb.py` (SEGB container + protobuf, ported verbatim from the script) and `helpers/sqlite_pages.py` (a bounded-read SQLite b-tree reader, needed because ADR-0026 forbids whole-file reads of uploads). `platforms/infocus.py` wires them into a standard FlowBuilder platform whose validation is "decoding produced ≥1 event".

**Tech Stack:** Python 3.11+ (Pyodide 0.24 in production), pandas, pytest via `pnpm test:py`, Pyright via `pnpm typecheck:py`, `adg` lean ADRs.

**Spec:** `docs/superpowers/specs/2026-11-04-infocus-platform-design.md`

**Ground rules for every task**
- Repo root: `/home/turbo/d3i/projects/matti/data-donation-task`. Branch: `feature/infocus-platform` (already checked out). Commit after each task.
- Run Python tests from the repo root: `pnpm test:py -- tests/<file>.py -q` (paths are relative to `packages/python`).
- ADRs to respect (read with `adg lean brief --model docs/decisions <paths>` before editing): 0007 layers (`helpers` must not import `platforms`), 0008 no cross-layer `_private` imports, 0012 FlowBuilder template, 0014 synthetic fixtures only, 0026 **never `read()`/`read(-1)` an upload reader** (bounded `read(n)` only), 0028 docstring table metadata, 0029 platform module interface, 0035 no heavyweight per-row objects.
- Never commit anything under `packages/python/tests/ddp/` (git-ignored real data).

---

## File structure

| File | Action | Responsibility |
|---|---|---|
| `packages/python/port/helpers/flow_builder.py` | Modify | Add `build_upload()` hook; call it in `start_flow()` |
| `packages/python/port/helpers/segb.py` | Create | SEGB v1/v2 reader, schema-less protobuf decode, Cocoa time |
| `packages/python/port/helpers/sqlite_pages.py` | Create | Read one rowid table from a SQLite file via bounded reads |
| `packages/python/port/platforms/infocus.py` | Create | InFocus platform: upload split, device load, decode, flow |
| `packages/python/port/configs/infocus_config.json` | Generate | Via `pnpm generate-config infocus` |
| `.gitignore` | Modify | Un-ignore `infocus_config.json` |
| `docs/decisions/00NN-*.md` | Create | Lean ADR for the `build_upload` hook |
| `packages/python/tests/infocus_fixtures.py` | Create | Synthetic SEGB/protobuf/sqlite builders |
| `packages/python/tests/test_flow_builder.py` | Modify | Hook tests |
| `packages/python/tests/test_segb.py` | Create | segb helper tests |
| `packages/python/tests/test_sqlite_pages.py` | Create | sqlite reader tests (parity with stdlib `sqlite3`) |
| `packages/python/tests/test_infocus_platform.py` | Create | Platform unit tests |
| `packages/python/tests/test_extractor_integration_infocus.py` | Create | Canary over git-ignored real fixture sets |

---

### Task 1: `FlowBuilder.build_upload()` hook

**Files:**
- Modify: `packages/python/port/helpers/flow_builder.py` (the `if is_multi:` block around line 182 that does `archive = ArchiveSet(parts)`; add the method next to `generate_file_prompt`, around line 311)
- Test: `packages/python/tests/test_flow_builder.py` (append after `class TestMultiFileFlow`)

- [ ] **Step 1: Write the failing tests** — append to `packages/python/tests/test_flow_builder.py`:

```python
class TestBuildUploadHook:
    """PayloadFiles flows build their upload object through an overridable
    hook; the default stays ArchiveSet(parts) (ADR-0040)."""

    def test_default_build_upload_returns_archive_set(self):
        flow = MultiStubFlow()
        upload = flow.build_upload(make_payload_files(n=2).value)
        assert isinstance(upload, ArchiveSet)
        assert upload.members == ["Takeout/f0.json", "Takeout/f1.json"]

    def test_override_result_reaches_validate_and_extract(self):
        sentinel = object()

        class HookFlow(MultiStubFlow):
            def build_upload(self, parts):
                return sentinel

        flow = HookFlow()
        seen = []
        original_validate = flow.validate_file
        original_extract = flow.extract_data

        def spy_validate(upload):
            seen.append(("validate", upload))
            return original_validate(upload)

        def spy_extract(upload, validation):
            seen.append(("extract", upload))
            return original_extract(upload, validation)

        flow.validate_file = spy_validate
        flow.extract_data = spy_extract

        gen = flow.start_flow()
        start_and_skip_logs(gen)
        cmd = advance_past_logs(gen, make_payload_files(n=1))
        assert isinstance(cmd, CommandUIRender)
        assert seen == [("validate", sentinel), ("extract", sentinel)]

    def test_bad_zip_from_override_routes_to_retry(self):
        class BadFlow(MultiStubFlow):
            def build_upload(self, parts):
                raise zipfile.BadZipFile("corrupt part")

        flow = BadFlow()
        gen = flow.start_flow()
        start_and_skip_logs(gen)
        cmd = advance_past_logs(gen, make_payload_files(n=1))
        assert isinstance(cmd, CommandUIRender)
        assert cmd.page.header.title.translations["en"] == "Try again"
```

- [ ] **Step 2: Run to verify failure**

Run: `pnpm test:py -- tests/test_flow_builder.py -q -k BuildUploadHook`
Expected: FAIL — `AttributeError: 'MultiStubFlow' object has no attribute 'build_upload'` and the override test sees `ArchiveSet` instead of the sentinel.

- [ ] **Step 3: Implement.** In `start_flow()`, replace the line `archive = ArchiveSet(parts)` with `archive = self.build_upload(parts)`, and update the comment above it to mention the hook. Add this method directly after `generate_file_prompt`:

```python
    def build_upload(self, parts: list):
        """Build the object a PayloadFiles flow hands to validate_file/extract_data.

        `parts` is the list of `AsyncFileAdapter`s, one per uploaded file.
        The default unions them into one `ArchiveSet` (ADR-0040). A platform
        whose upload set is not all-zip (e.g. zips plus a SQLite file)
        overrides this to return its own upload object. Overrides must keep
        each part as its own on-demand reader and never read a part whole
        (ADR-0026). A `zipfile.BadZipFile` raised here is routed to the
        retry prompt, exactly like a corrupt part in the default.
        """
        return ArchiveSet(parts)
```

- [ ] **Step 4: Run tests**

Run: `pnpm test:py -- tests/test_flow_builder.py -q`
Expected: all PASS (existing multi-file tests unchanged).

- [ ] **Step 5: Commit**

```bash
git add packages/python/port/helpers/flow_builder.py packages/python/tests/test_flow_builder.py
git commit -m "feat(flow_builder): add overridable build_upload hook for PayloadFiles flows"
```

---

### Task 2: Synthetic fixtures + `helpers/segb.py`

**Files:**
- Create: `packages/python/tests/infocus_fixtures.py`
- Create: `packages/python/port/helpers/segb.py`
- Test: `packages/python/tests/test_segb.py`

- [ ] **Step 1: Create the fixture builders** — `packages/python/tests/infocus_fixtures.py`:

```python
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
```

- [ ] **Step 2: Write the failing tests** — `packages/python/tests/test_segb.py`:

```python
"""Tests for the SEGB container / protobuf helpers (port of segb_infocus.py)."""
import pytest

from infocus_fixtures import build_segb2, infocus_payload
from port.helpers import segb


def test_segb_version_detection():
    assert segb.segb_version(build_segb2([])) == 2
    assert segb.segb_version(b"\x00" * 52 + b"SEGB" + b"\x00" * 4) == 1
    assert segb.segb_version(b"not segb at all") is None


def test_read_segb2_yields_records_in_order():
    p1 = infocus_payload("com.apple.Safari", 1, 100.0)
    p2 = infocus_payload("com.apple.Safari", 0, 200.0)
    buf = build_segb2([(segb.STATE_WRITTEN, 100.0, p1), (segb.STATE_DELETED, 150.0, b"\x00" * 8),
                       (segb.STATE_WRITTEN, 200.0, p2)])
    recs = list(segb.read_segb(buf))
    assert [r.state for r in recs] == [1, 3, 1]
    assert [r.timestamp for r in recs] == [100.0, 150.0, 200.0]
    assert recs[0].data == p1 and recs[2].data == p2
    assert all(r.crc_ok for r in recs)


def test_crc_mismatch_is_flagged():
    payload = infocus_payload("com.example.app", 1, 1.0)
    buf = bytearray(build_segb2([(segb.STATE_WRITTEN, 1.0, payload)]))
    buf[32 + 8] ^= 0xFF  # flip first payload byte
    (rec,) = list(segb.read_segb(bytes(buf)))
    assert rec.crc_ok is False


def test_read_segb_rejects_non_segb():
    with pytest.raises(ValueError):
        list(segb.read_segb(b"garbage"))


def test_implausible_entry_count_raises():
    buf = bytearray(build_segb2([]))
    buf[4:8] = (10_000).to_bytes(4, "little")
    with pytest.raises(ValueError):
        list(segb.read_segb(bytes(buf)))


def test_decode_protobuf_infocus_fields():
    p = segb.decode_protobuf(infocus_payload("com.apple.mail", 1, 12.5, "16.0", "3826", "ctx"))
    assert p[1] == b"ctx"
    assert p[3] == 1
    assert p[4] == 12.5
    assert p[6] == b"com.apple.mail"
    assert p[9] == b"16.0"
    assert p[10] == b"3826"


def test_decode_protobuf_truncated_raises():
    with pytest.raises(ValueError):
        segb.decode_protobuf(b"\x32\x10abc")  # field 6, length 16, only 3 bytes


def test_cocoa_to_iso():
    assert segb.cocoa_to_iso(0) == "2001-01-01 00:00:00.000000"
    assert segb.cocoa_to_iso(86400.5) == "2001-01-02 00:00:00.500000"
```

- [ ] **Step 3: Run to verify failure**

Run: `pnpm test:py -- tests/test_segb.py -q`
Expected: FAIL — `ImportError: cannot import name 'segb' from 'port.helpers'`.

- [ ] **Step 4: Implement** — create `packages/python/port/helpers/segb.py`. Port these pieces **verbatim** (logic unchanged) from `/home/turbo/d3i/projects/matti/mac/segb_infocus.py`: the "SEGB format reference" and "App.InFocus protobuf payload" comment block, `COCOA_EPOCH`, `MAGIC`, `STATE_WRITTEN, STATE_DELETED, STATE_EMPTY`, `@dataclass SegbRecord`, `segb_version`, `read_segb2`, `read_segb1`, `read_segb`, `_varint`, `decode_protobuf`, `cocoa_to_iso`. Do **not** port `FIELDS`, `_s`, the input/device/sync-db/extraction/CSV/CLI functions (those belong to the platform or are dropped). Module docstring:

```python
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
```

- [ ] **Step 5: Run tests**

Run: `pnpm test:py -- tests/test_segb.py -q`
Expected: 8 passed.

- [ ] **Step 6: Commit**

```bash
git add packages/python/port/helpers/segb.py packages/python/tests/test_segb.py packages/python/tests/infocus_fixtures.py
git commit -m "feat(helpers): add SEGB container and protobuf decoding helpers"
```

---

### Task 3: `helpers/sqlite_pages.py` — bounded-read SQLite table reader

Why this exists: a real `sync.db` is 20–97 MB, the platform needs only the tiny `DevicePeer` table, stdlib `sqlite3` can't open a file-like object, and ADR-0026 forbids reading an upload whole. So we walk the b-tree with `seek` + `read(page_size)`. Format reference: https://www.sqlite.org/fileformat2.html

**Files:**
- Create: `packages/python/port/helpers/sqlite_pages.py`
- Test: `packages/python/tests/test_sqlite_pages.py`

- [ ] **Step 1: Write the failing tests** — `packages/python/tests/test_sqlite_pages.py`:

```python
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
```

- [ ] **Step 2: Run to verify failure**

Run: `pnpm test:py -- tests/test_sqlite_pages.py -q`
Expected: FAIL — `ModuleNotFoundError: No module named 'port.helpers.sqlite_pages'`.

- [ ] **Step 3: Implement** — create `packages/python/port/helpers/sqlite_pages.py`:

```python
"""Read one table out of a SQLite database file without loading the file.

stdlib ``sqlite3`` can only open a path or a fully materialized ``bytes``
image, and ADR-0026 forbids reading an upload whole (a Biome ``sync.db`` can
be ~100 MB while the platform needs one tiny table). This module walks the
table b-tree directly with bounded ``seek`` + ``read(page_size)`` calls,
touching only the ``sqlite_schema`` pages and the requested table's pages.

Supported: rollback- or WAL-mode main database files, interior/leaf table
b-tree pages, overflow chains, UTF-8/UTF-16 text, ``INTEGER PRIMARY KEY``
rowid aliases, rows shorter than the schema (``ALTER TABLE ADD COLUMN``;
missing values read as ``None``, not the column default).
Not supported: ``WITHOUT ROWID`` tables, and pages still in a ``-wal`` file
(only the main file is read).

Format reference: https://www.sqlite.org/fileformat2.html
"""
from __future__ import annotations

import re
import struct
from typing import Iterator

from port.api.file_utils import SeekableBinaryReader

HEADER_MAGIC = b"SQLite format 3\x00"
_LEAF_TABLE, _INTERIOR_TABLE = 0x0D, 0x05
_ENCODINGS = {1: "utf-8", 2: "utf-16-le", 3: "utf-16-be"}
_CONSTRAINT_WORDS = {"constraint", "primary", "unique", "check", "foreign"}
_IDENT_RE = re.compile(r'"((?:[^"]|"")*)"|`((?:[^`]|``)*)`|\[([^\]]*)\]|([^\s(,]+)')


class SqliteFormatError(ValueError):
    """Not a readable SQLite database, or a feature this reader doesn't support."""


def _varint(buf: bytes, i: int) -> tuple[int, int]:
    """SQLite big-endian varint at buf[i] (1-9 bytes) -> (value, next index)."""
    v = 0
    for k in range(8):
        if i + k >= len(buf):
            raise SqliteFormatError("truncated varint")
        b = buf[i + k]
        v = (v << 7) | (b & 0x7F)
        if b < 0x80:
            return v, i + k + 1
    if i + 8 >= len(buf):
        raise SqliteFormatError("truncated varint")
    return (v << 8) | buf[i + 8], i + 9


def _split_top_level(body: str) -> list[str]:
    """Split a CREATE TABLE body on commas outside parentheses and quotes."""
    parts, cur, depth, quote = [], [], 0, None
    for ch in body:
        if quote:
            cur.append(ch)
            if ch == quote:
                quote = None
            continue
        if ch in "\"'`[":
            quote = "]" if ch == "[" else ch
        elif ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
        elif ch == "," and depth == 0:
            parts.append("".join(cur))
            cur = []
            continue
        cur.append(ch)
    parts.append("".join(cur))
    return parts


def table_columns(sql: str) -> tuple[list[str], str | None]:
    """Column names (declaration order) and the rowid-alias column, from CREATE TABLE sql.

    The alias is a column declared ``INTEGER PRIMARY KEY`` (not ``DESC``);
    its value lives in the cell's rowid and the record stores NULL.
    A table-level ``PRIMARY KEY(col)`` alias is not detected.
    """
    try:
        body = sql[sql.index("(") + 1:sql.rindex(")")]
    except ValueError:
        raise SqliteFormatError("unparseable CREATE TABLE statement") from None
    cols: list[str] = []
    rowid_col = None
    for raw in _split_top_level(body):
        definition = raw.strip()
        if not definition:
            continue
        m = _IDENT_RE.match(definition)
        if m is None:
            continue
        bare = m.group(4)
        if bare is not None and bare.lower() in _CONSTRAINT_WORDS:
            continue
        if m.group(1) is not None:
            name = m.group(1).replace('""', '"')
        elif m.group(2) is not None:
            name = m.group(2).replace("``", "`")
        elif m.group(3) is not None:
            name = m.group(3)
        else:
            name = bare
        rest = definition[m.end():]
        if (re.match(r"\s*INTEGER\b", rest, re.I) and re.search(r"\bPRIMARY\s+KEY\b", rest, re.I)
                and not re.search(r"\bDESC\b", rest, re.I)):
            rowid_col = name
        cols.append(name)
    return cols, rowid_col


class SqliteFile:
    """A SQLite main database file read page-by-page through a seekable reader."""

    def __init__(self, reader: SeekableBinaryReader):
        self._reader = reader
        header = self._read_at(0, 100)
        if len(header) < 100 or header[:16] != HEADER_MAGIC:
            raise SqliteFormatError("not a SQLite database")
        (raw_size,) = struct.unpack_from(">H", header, 16)
        self.page_size = 65536 if raw_size == 1 else raw_size
        if self.page_size < 512 or self.page_size & (self.page_size - 1):
            raise SqliteFormatError(f"invalid page size {self.page_size}")
        self.usable_size = self.page_size - header[20]
        (enc,) = struct.unpack_from(">I", header, 56)
        self.encoding = _ENCODINGS.get(enc or 1)
        if self.encoding is None:
            raise SqliteFormatError(f"unknown text encoding {enc}")

    def _read_at(self, offset: int, n: int) -> bytes:
        self._reader.seek(offset)
        return self._reader.read(n)

    def _page(self, pgno: int) -> bytes:
        if pgno < 1:
            raise SqliteFormatError(f"invalid page number {pgno}")
        data = self._read_at((pgno - 1) * self.page_size, self.page_size)
        if len(data) != self.page_size:
            raise SqliteFormatError(f"page {pgno} beyond end of file")
        return data

    def _cells(self, root: int) -> Iterator[tuple[int, bytes]]:
        """Yield (rowid, payload) for every row of the table b-tree at `root`, in rowid order."""
        stack, seen = [root], set()
        while stack:
            pgno = stack.pop()
            if pgno in seen:
                raise SqliteFormatError("b-tree page cycle")
            seen.add(pgno)
            page = self._page(pgno)
            off = 100 if pgno == 1 else 0
            kind = page[off]
            (ncells,) = struct.unpack_from(">H", page, off + 3)
            if kind == _LEAF_TABLE:
                ptr_base = off + 8
            elif kind == _INTERIOR_TABLE:
                ptr_base = off + 12
            else:
                raise SqliteFormatError(f"unsupported b-tree page type {kind:#x}")
            ptrs = [struct.unpack_from(">H", page, ptr_base + 2 * k)[0] for k in range(ncells)]
            if kind == _INTERIOR_TABLE:
                children = [struct.unpack_from(">I", page, p)[0] for p in ptrs]
                children.append(struct.unpack_from(">I", page, off + 8)[0])
                stack.extend(reversed(children))  # pop() visits left-most child first
            else:
                for p in ptrs:
                    yield self._leaf_cell(page, p)

    def _leaf_cell(self, page: bytes, p: int) -> tuple[int, bytes]:
        size, i = _varint(page, p)
        rowid, i = _varint(page, i)
        if rowid >= 1 << 63:
            rowid -= 1 << 64
        u = self.usable_size
        max_local = u - 35
        if size <= max_local:
            return rowid, page[i:i + size]
        min_local = ((u - 12) * 32 // 255) - 23
        k = min_local + ((size - min_local) % (u - 4))
        local = k if k <= max_local else min_local
        payload = bytearray(page[i:i + local])
        (next_page,) = struct.unpack_from(">I", page, i + local)
        hops = 0
        while len(payload) < size:
            hops += 1
            if next_page == 0 or hops > size // (u - 4) + 2:
                raise SqliteFormatError("broken overflow chain")
            overflow = self._page(next_page)
            (next_page,) = struct.unpack_from(">I", overflow, 0)
            payload += overflow[4:4 + min(u - 4, size - len(payload))]
        return rowid, bytes(payload)

    def _record(self, payload: bytes) -> list[object]:
        header_len, i = _varint(payload, 0)
        types = []
        while i < header_len:
            t, i = _varint(payload, i)
            types.append(t)
        pos, values = header_len, []
        for t in types:
            if t == 0:
                values.append(None)
            elif 1 <= t <= 6:
                n = (1, 2, 3, 4, 6, 8)[t - 1]
                values.append(int.from_bytes(payload[pos:pos + n], "big", signed=True))
                pos += n
            elif t == 7:
                values.append(struct.unpack_from(">d", payload, pos)[0])
                pos += 8
            elif t in (8, 9):
                values.append(t - 8)
            elif t >= 12:
                n = (t - 12) // 2
                raw = payload[pos:pos + n]
                pos += n
                values.append(raw.decode(self.encoding, "replace") if t % 2 else bytes(raw))
            else:
                raise SqliteFormatError(f"reserved serial type {t}")
        return values

    def read_table(self, name: str) -> list[dict[str, object]]:
        """All rows of table `name` (case-insensitive) as dicts, in rowid order.

        Raises KeyError if the table does not exist, SqliteFormatError on a
        malformed file or an unsupported table.
        """
        for _rowid, payload in self._cells(1):
            entry = (self._record(payload) + [None] * 5)[:5]
            kind, entry_name, _tbl, root, sql = entry
            if kind == "table" and isinstance(entry_name, str) and entry_name.lower() == name.lower():
                break
        else:
            raise KeyError(name)
        if not isinstance(root, int) or not isinstance(sql, str):
            raise SqliteFormatError(f"malformed schema entry for {name}")
        if re.search(r"\bWITHOUT\s+ROWID\b", sql, re.I):
            raise SqliteFormatError("WITHOUT ROWID tables are not supported")
        cols, rowid_col = table_columns(sql)
        rows = []
        for rowid, payload in self._cells(root):
            values = self._record(payload)
            values += [None] * (len(cols) - len(values))
            row = dict(zip(cols, values))
            if rowid_col is not None:
                row[rowid_col] = rowid
            rows.append(row)
        return rows
```

- [ ] **Step 4: Run tests**

Run: `pnpm test:py -- tests/test_sqlite_pages.py -q`
Expected: 10 passed. If a parity test fails, compare against the format spec — do not loosen the tests.

- [ ] **Step 5: Parity check against the real samples (local only, not committed)**

Run from repo root:
```bash
cd packages/python && poetry run python -I - <<'EOF'
import glob, sqlite3, sys
sys.path.insert(0, ".")
from port.helpers.sqlite_pages import SqliteFile
for path in sorted(glob.glob("/home/turbo/d3i/projects/matti/mac/6puxm-osfstorage-archive/sample Data/*/*_sync.db")):
    with open(path, "rb") as fh:
        got = SqliteFile(fh).read_table("DevicePeer")
    con = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
    cur = con.execute("SELECT * FROM DevicePeer ORDER BY rowid")
    names = [d[0] for d in cur.description]
    want = [dict(zip(names, r)) for r in cur.fetchall()]
    print(path.rsplit("/", 1)[-1], len(got), "OK" if got == want else "MISMATCH")
EOF
```
Expected: three lines, each `OK` (6, 4, 4 rows).

- [ ] **Step 6: Commit**

```bash
git add packages/python/port/helpers/sqlite_pages.py packages/python/tests/test_sqlite_pages.py
git commit -m "feat(helpers): add bounded-read SQLite table reader"
```

---

### Task 4: InFocus platform — upload split, device loading, event decoding

**Files:**
- Create: `packages/python/port/platforms/infocus.py` (first half; Task 5 adds the flow)
- Test: `packages/python/tests/test_infocus_platform.py`

- [ ] **Step 1: Write the failing tests** — `packages/python/tests/test_infocus_platform.py`:

```python
"""Unit tests for the InFocus platform (synthetic data only, ADR-0014)."""
from collections import Counter

import pandas as pd
import pytest

from infocus_fixtures import build_segb2, build_sync_db, infocus_payload, part, zip_part
from port.helpers.archive_set import ArchiveSet
from port.helpers.segb import STATE_DELETED, STATE_WRITTEN

LOCAL = "AAAA-LOCAL"
REMOTE = "BBBB-REMOTE"

DEVICE_ROWS = [
    {"device_identifier": LOCAL, "me": 1, "model": "25B78", "platform": 3, "last_sync_date": None},
    {"device_identifier": REMOTE, "me": 0, "model": "23B85", "platform": 2, "last_sync_date": 1764326628.071075},
]


def _segb(*events):
    return build_segb2([(STATE_WRITTEN, ts, infocus_payload(b, oc, ts)) for b, oc, ts in events])


def _infocus_zip(name="Example_App.InFocus.zip"):
    return zip_part(name, [
        ("App.InFocus/local/1", _segb(("com.apple.Safari", 1, 100.0), ("com.apple.Safari", 0, 160.0))),
        (f"App.InFocus/remote/{REMOTE}/7", _segb(("com.apple.mobilemail", 1, 50.0))),
        ("App.InFocus/local/tombstone/2", _segb(("com.skip.tombstone", 1, 1.0))),
        ("__MACOSX/App.InFocus/local/._1", b"junk"),
        ("App.InFocus/local/.DS_Store", b"junk"),
    ])


def _db(rows=DEVICE_ROWS, name="Example_sync.db"):
    return part(name, build_sync_db(rows))


def test_split_upload_separates_db_from_zips():
    from port.platforms.infocus import InFocusUpload, split_upload

    db, z = _db(), _infocus_zip()
    upload = split_upload([db, z])
    assert isinstance(upload, InFocusUpload)
    assert isinstance(upload.archive, ArchiveSet)
    assert upload.sync_dbs == [db]
    assert "App.InFocus/local/1" in upload.archive.members


def test_split_upload_db_extension_is_case_insensitive():
    from port.platforms.infocus import split_upload

    db = _db(name="SYNC.DB")
    upload = split_upload([db])
    assert upload.sync_dbs == [db]
    assert upload.archive.members == []


def test_load_devices_maps_local_and_remote():
    from port.platforms.infocus import load_devices

    devices = load_devices(_db())
    assert devices["local"] == {"device_identifier": LOCAL, "model": "25B78", "platform": "3", "last_sync_date": ""}
    assert devices[REMOTE]["last_sync_date"] == "1764326628.071075"
    assert devices[LOCAL] is devices["local"]


def test_load_devices_stringifies_like_the_csv_writer():
    from port.platforms.infocus import load_devices

    devices = load_devices(_db([{"device_identifier": "X", "me": 0, "model": 1.9000000000000008e+242,
                                 "platform": None, "last_sync_date": None}]))
    assert devices["X"]["model"] == "1.9000000000000008e+242"
    assert devices["X"]["platform"] == ""


def test_decode_events_columns_rows_and_order():
    from port.platforms.infocus import FIELDS, decode_events, load_devices

    archive = ArchiveSet([_infocus_zip()])
    errors: Counter = Counter()
    df = decode_events(archive, load_devices(_db()), errors)

    assert list(df.columns) == FIELDS
    assert len(df) == 3  # tombstone/__MACOSX/.DS_Store skipped
    # sorted by device string, then time: "BBBB-REMOTE" < "local" (same as the script)
    assert list(df["device"]) == [REMOTE, "local", "local"]
    assert list(df["timestamp"])[1:] == ["2001-01-01 00:01:40.000000", "2001-01-01 00:02:40.000000"]
    first = df.iloc[1]
    assert first["timestamp"] == "2001-01-01 00:01:40.000000"
    assert first["payload_time"] == "2001-01-01 00:01:40.000000"
    assert first["open_close"] == 1
    assert first["app_bundle"] == "com.apple.Safari"
    assert first["app_version"] == "1.0"
    assert first["build"] == "100"
    assert first["ui_context"] == ""
    assert first["device_identifier"] == LOCAL
    assert first["device_os_build"] == "25B78"
    assert first["device_platform"] == "3"
    assert first["last_sync_date"] == ""
    assert first["source_file"] == "App.InFocus/local/1"
    remote = df.iloc[0]
    assert remote["device_identifier"] == REMOTE
    assert remote["device_platform"] == "2"
    assert not errors


def test_decode_events_unknown_remote_device_falls_back_to_folder_uuid():
    from port.platforms.infocus import decode_events

    archive = ArchiveSet([_infocus_zip()])
    df = decode_events(archive, {}, Counter())
    remote = df[df["device"] == REMOTE].iloc[0]
    assert remote["device_identifier"] == REMOTE
    assert remote["device_os_build"] == ""
    assert df[df["device"] == "local"].iloc[0]["device_identifier"] == ""


def test_decode_events_skips_deleted_and_counts_crc_failures():
    from port.platforms.infocus import decode_events

    good = infocus_payload("com.ok", 1, 10.0)
    bad = bytearray(build_segb2([(STATE_WRITTEN, 20.0, infocus_payload("com.bad", 1, 20.0))]))
    bad[40] ^= 0xFF
    archive = ArchiveSet([zip_part("a.zip", [
        ("App.InFocus/local/1", build_segb2([(STATE_WRITTEN, 10.0, good), (STATE_DELETED, 15.0, b"\x00" * 8)])),
        ("App.InFocus/local/2", bytes(bad)),
        ("App.InFocus/local/3", b"not a segb file"),
    ])])
    errors: Counter = Counter()
    df = decode_events(archive, {}, errors)
    assert list(df["app_bundle"]) == ["com.ok"]
    assert errors == Counter({"SegbCrcMismatch": 1})


def test_decode_events_empty_archive_gives_empty_frame_with_columns():
    from port.platforms.infocus import FIELDS, decode_events

    df = decode_events(ArchiveSet([]), {}, Counter())
    assert df.empty
    assert list(df.columns) == FIELDS
```

- [ ] **Step 2: Run to verify failure**

Run: `pnpm test:py -- tests/test_infocus_platform.py -q`
Expected: FAIL — `ModuleNotFoundError: No module named 'port.platforms.infocus'`.

- [ ] **Step 3: Implement** — create `packages/python/port/platforms/infocus.py`. This task writes everything except the flow/extractor (Task 5 appends those). Unused imports here (`ph`, `FlowBuilder`, `load_port_config`, `run_extraction`, `StatusCode`, `ValidateInput`, `ExtractionResult`) are used by Task 5 — keep them.

```python
"""
InFocus (Apple Screen Time)
===========================

Data donation platform for Apple Biome ``App.InFocus`` streams: which app
gained or lost focus, when, and on which device (Mac, iPhone, iPad, ...).

Participants upload, on the multi-file screen:

* one or more ``.zip`` files of the ``App.InFocus`` Biome stream folder
  (``~/Library/Biome/streams/restricted/App.InFocus``), containing
  ``local/<n>`` (this device) and ``remote/<UUID>/<n>`` (synced devices)
  SEGB files; and
* exactly one ``sync.db`` (``~/Library/Biome/sync/sync.db``), whose
  ``DevicePeer`` table says which device each UUID is.

Validation is "there are results": the upload is valid only when the
``sync.db`` has device rows and decoding yields at least one event.

Ported from the standalone ``segb_infocus.py`` script; the donated table has
exactly that script's 13 CSV columns, with values formatted as its CSV
writer would. Rows are raw events (opens/closes are not paired into
sessions); deleted records are not output. ``sync.db-wal`` side files are
not read.

``sync.db`` is read with ``port.helpers.sqlite_pages`` (bounded page reads)
because ADR-0026 forbids reading an upload whole; the multi-file upload is
split into zips and the ``.db`` by the ``build_upload`` hook.

Platform info::

    {
        "name": "InFocus",
        "filetypes": ["zip", "db"],
        "languages": ["en", "nl"],
        "description": "Apple Biome App.InFocus streams (app focus events per device) from one or more zip files plus the Biome sync.db for device information.",
        "time_last_tested": "04-11-2026"
    }
"""
from __future__ import annotations

import logging
import struct
from collections import Counter
from dataclasses import dataclass, field
from typing import Callable

import pandas as pd

import port.helpers.port_helpers as ph
from port.api.d3i_props import ExtractionResult
from port.api.file_utils import SeekableBinaryReader
from port.helpers import segb
from port.helpers.archive_set import ArchiveSet
from port.helpers.flow_builder import FlowBuilder
from port.helpers.sqlite_pages import SqliteFile, SqliteFormatError
from port.helpers.table_extractor import load_port_config, run_extraction
from port.helpers.validate import StatusCode, ValidateInput

logger = logging.getLogger(__name__)

FIELDS = ["timestamp", "payload_time", "open_close", "app_bundle", "app_version",
          "build", "ui_context", "device", "device_identifier", "device_os_build",
          "device_platform", "last_sync_date", "source_file"]
SORT_KEYS = ["device", "timestamp", "open_close", "app_bundle"]


@dataclass
class InFocusUpload:
    """The participant's upload set: zips unioned into one ArchiveSet, plus raw .db readers."""

    archive: ArchiveSet
    sync_dbs: list[SeekableBinaryReader] = field(default_factory=list)


def split_upload(parts: list) -> InFocusUpload:
    """Keep ``*.db`` parts as raw readers; union every other part as a zip (may raise BadZipFile)."""
    dbs = [p for p in parts if str(getattr(p, "name", "")).lower().endswith(".db")]
    zips = [p for p in parts if not any(p is d for d in dbs)]
    return InFocusUpload(ArchiveSet(zips), dbs)


# --- devices (sync.db) -------------------------------------------------------

def _csv_str(value: object) -> str:
    """Format a value the way csv.writer wrote it in segb_infocus.py ('' for None/'')."""
    return "" if value is None or value == "" else str(value)


def load_devices(sync_db: SeekableBinaryReader) -> dict[str, dict[str, str]]:
    """Read DevicePeer into {uuid: info}; the ``me`` row is also stored under 'local'.

    Raises SqliteFormatError (not a readable db) or KeyError (no DevicePeer table).
    """
    devices: dict[str, dict[str, str]] = {}
    for row in SqliteFile(sync_db).read_table("DevicePeer"):
        ident = row.get("device_identifier")
        if not ident:
            continue
        info = {
            "device_identifier": str(ident),
            "model": _csv_str(row.get("model")),
            "platform": _csv_str(row.get("platform")),
            "last_sync_date": _csv_str(row.get("last_sync_date")),
        }
        devices[info["device_identifier"]] = info
        if row.get("me"):
            devices["local"] = info
    return devices


# --- events (SEGB files in the zips) ----------------------------------------

def is_segb_member(path: str) -> bool:
    """Candidate SEGB file: all-digit name, outside tombstone/ and __MACOSX/."""
    parts = path.replace("\\", "/").split("/")
    return "__MACOSX" not in parts and "tombstone" not in parts and parts[-1].isdigit()


def device_of(path: str) -> str:
    """'local', or the remote device UUID taken from the member path."""
    parts = path.replace("\\", "/").split("/")
    if "remote" in parts:
        idx = parts.index("remote")
        if idx + 1 < len(parts):
            return parts[idx + 1]
    return "local"


def _text(value: object) -> str:
    """protobuf bytes -> str (UTF-8); anything else -> ''."""
    return value.decode("utf-8", "replace") if isinstance(value, bytes) else ""


def decode_events(archive: ArchiveSet, devices: dict[str, dict[str, str]], errors: Counter) -> pd.DataFrame:
    """Decode every App.InFocus event in `archive` into a FIELDS-column DataFrame.

    Accumulates column lists, not per-row dicts (ADR-0035). Same record
    handling, columns and sort order as segb_infocus.py's ``extract``.
    Counts problems in `errors`: SegbCrcMismatch, SegbDecodeError, SegbBadFile.
    """
    cols: dict[str, list] = {f: [] for f in FIELDS}
    for member in archive.members:
        if not is_segb_member(member):
            continue
        buf = archive.read_member(member)
        if segb.segb_version(buf) is None:
            continue
        dev_key = device_of(member)
        dev = devices.get(dev_key, {})
        identifier = dev.get("device_identifier", "" if dev_key == "local" else dev_key)
        os_build, platform, last_sync = dev.get("model", ""), dev.get("platform", ""), dev.get("last_sync_date", "")
        try:
            for rec in segb.read_segb(buf):
                if rec.state != segb.STATE_WRITTEN:
                    continue  # deleted (payload zeroed on disk) or empty
                if not rec.crc_ok:
                    errors["SegbCrcMismatch"] += 1
                    continue
                try:
                    p = segb.decode_protobuf(rec.data)
                except (ValueError, struct.error):
                    errors["SegbDecodeError"] += 1
                    continue
                ts = p.get(4)
                cols["timestamp"].append(segb.cocoa_to_iso(rec.timestamp))
                cols["payload_time"].append(segb.cocoa_to_iso(ts) if isinstance(ts, float) else "")
                cols["open_close"].append(p.get(3, 0))
                cols["app_bundle"].append(_text(p.get(6)))
                cols["app_version"].append(_text(p.get(9)))
                cols["build"].append(_text(p.get(10)))
                cols["ui_context"].append(_text(p.get(1)))
                cols["device"].append(dev_key)
                cols["device_identifier"].append(identifier)
                cols["device_os_build"].append(os_build)
                cols["device_platform"].append(platform)
                cols["last_sync_date"].append(last_sync)
                cols["source_file"].append(member)
        except (ValueError, struct.error) as e:
            errors["SegbBadFile"] += 1
            logger.info("InFocus: unreadable SEGB member: %s", type(e).__name__)
    df = pd.DataFrame(cols, columns=FIELDS)
    if df.empty:
        return df
    return df.sort_values(SORT_KEYS, kind="stable").reset_index(drop=True)
```

Note on `logger.info`: log the exception *type* only — member paths can contain device UUIDs and must stay local anyway, but keep diagnostics minimal (ADR-0023).

- [ ] **Step 4: Run tests**

Run: `pnpm test:py -- tests/test_infocus_platform.py -q`
Expected: 8 passed.

- [ ] **Step 5: Commit**

```bash
git add packages/python/port/platforms/infocus.py packages/python/tests/test_infocus_platform.py
git commit -m "feat(infocus): decode App.InFocus SEGB events and DevicePeer devices"
```

---

### Task 5: InFocus flow, validation, extractor, config

**Files:**
- Modify: `packages/python/port/platforms/infocus.py` (append)
- Modify: `packages/python/tests/test_infocus_platform.py` (append)
- Generate: `packages/python/port/configs/infocus_config.json`
- Modify: `.gitignore`

- [ ] **Step 1: Write the failing tests** — append to `packages/python/tests/test_infocus_platform.py`:

```python
def test_standard_platform_interface():
    from port.platforms import infocus

    assert callable(infocus.extraction)
    assert callable(infocus.process)
    assert "infocus_events_to_df" in infocus.EXTRACTOR_REGISTRY


def test_flow_build_upload_uses_split_upload():
    from port.platforms.infocus import InFocusFlow, InFocusUpload

    upload = InFocusFlow("s").build_upload([_db(), _infocus_zip()])
    assert isinstance(upload, InFocusUpload) and len(upload.sync_dbs) == 1


def test_flow_declares_multi_file_and_accepts_zip_and_db():
    from port.platforms.infocus import InFocusFlow

    flow = InFocusFlow("session-1")
    assert flow.expected_file_payload == "PayloadFiles"
    assert flow.platform_name == "InFocus"  # donation key segment "infocus" (ADR-0020)
    prompt = flow.generate_file_prompt()
    assert ".zip" in prompt.extensions and ".db" in prompt.extensions


def _validate(parts):
    from port.platforms.infocus import InFocusFlow

    flow = InFocusFlow("s")
    upload = flow.build_upload(parts)
    return flow, upload, flow.validate_file(upload)


def test_valid_upload_is_status_zero_and_extracts_one_table():
    flow, upload, validation = _validate([_infocus_zip(), _db()])
    assert validation.get_status_code_id() == 0
    result = flow.extract_data(upload, validation)
    assert [t.id for t in result.tables] == ["infocus_events"]
    df = result.tables[0].data_frame
    assert len(df) == 3
    from port.platforms.infocus import FIELDS
    assert list(df.columns) == FIELDS


@pytest.mark.parametrize("make_parts", [
    lambda: [_infocus_zip()],                                   # no sync.db
    lambda: [_infocus_zip(), _db(), _db(name="other.db")],     # two sync.db
    lambda: [_infocus_zip(), part("sync.db", b"not sqlite" * 20)],  # unreadable db
    lambda: [_infocus_zip(), _db(rows=[])],                    # no DevicePeer rows
    lambda: [zip_part("empty.zip", [("readme.txt", b"hi")]), _db()],  # no events
], ids=["no-db", "two-dbs", "bad-db", "no-devices", "no-events"])
def test_invalid_uploads_are_status_one(make_parts):
    _flow, _upload, validation = _validate(make_parts())
    assert validation.get_status_code_id() == 1


def test_db_without_device_peer_table_is_invalid():
    import sqlite3
    con = sqlite3.connect(":memory:")
    con.execute("CREATE TABLE other (x)")
    con.commit()
    _flow, _upload, validation = _validate([_infocus_zip(), part("sync.db", con.serialize())])
    assert validation.get_status_code_id() == 1


def test_extract_reuses_validation_decode(monkeypatch):
    import port.platforms.infocus as infocus

    flow, upload, validation = _validate([_infocus_zip(), _db()])
    monkeypatch.setattr(infocus, "decode_events", lambda *a, **k: pytest.fail("decoded twice"))
    assert flow.extract_data(upload, validation).tables
```

- [ ] **Step 2: Run to verify failure**

Run: `pnpm test:py -- tests/test_infocus_platform.py -q`
Expected: new tests FAIL with `ImportError: cannot import name 'InFocusFlow'`.

- [ ] **Step 3: Implement** — append to `packages/python/port/platforms/infocus.py`:

```python
# --- extractor -----------------------------------------------------------------

def infocus_events_to_df(events: pd.DataFrame, errors: Counter) -> pd.DataFrame:
    """Return the decoded App.InFocus events (already built during validation).

    The ``reader`` slot of ``run_extraction`` carries the decoded DataFrame
    (as ActivityWatch passes its bucket list), so the upload is decoded once.

    Table documentation::

        {
          "summary": "Each row is one app focus event: an app gaining (1) or losing (0) focus on one of the participant's Apple devices.",
          "source_file": "App.InFocus SEGB files (local/<n>, remote/<UUID>/<n>) in the uploaded zips; device details from DevicePeer in sync.db",
          "columns": {
            "timestamp": "UTC event time from the SEGB record.",
            "payload_time": "UTC event time from the event payload (usually equal to timestamp).",
            "open_close": "1 = app gained focus, 0 = app lost focus.",
            "app_bundle": "App bundle identifier, e.g. com.apple.Safari.",
            "app_version": "App short version string (may be empty).",
            "build": "App build version string (may be empty).",
            "ui_context": "iOS scene/UI context, when present.",
            "device": "'local' for the device the data came from, otherwise the remote device UUID.",
            "device_identifier": "Device UUID from sync.db.",
            "device_os_build": "OS build of the device (DevicePeer.model), e.g. 25B78.",
            "device_platform": "Device platform code from sync.db (seen: 1 iPad, 2 iPhone, 3/4 Mac).",
            "last_sync_date": "Last sync time of the device, Unix seconds.",
            "source_file": "Path of the SEGB file inside the uploaded zip."
          }
        }

    Table config::

        {
          "id": "infocus_events",
          "title": {
            "en": "App focus events",
            "nl": "App-focusgebeurtenissen"
          },
          "description": {
            "en": "This table lists every moment an app came into or went out of focus on your Apple devices, with the device it happened on.",
            "nl": "Deze tabel toont elk moment waarop een app op de voorgrond kwam of naar de achtergrond ging op je Apple-apparaten, met het apparaat waarop dat gebeurde."
          },
          "headers": {
            "timestamp":         {"en": "Time",                "nl": "Tijdstip"},
            "payload_time":      {"en": "Event time",          "nl": "Gebeurtenistijd"},
            "open_close":        {"en": "Opened (1) / closed (0)", "nl": "Geopend (1) / gesloten (0)"},
            "app_bundle":        {"en": "App",                 "nl": "App"},
            "app_version":       {"en": "App version",         "nl": "Appversie"},
            "build":             {"en": "App build",           "nl": "App-build"},
            "ui_context":        {"en": "UI context",          "nl": "UI-context"},
            "device":            {"en": "Device",              "nl": "Apparaat"},
            "device_identifier": {"en": "Device ID",           "nl": "Apparaat-ID"},
            "device_os_build":   {"en": "OS build",            "nl": "OS-build"},
            "device_platform":   {"en": "Device type",         "nl": "Apparaattype"},
            "last_sync_date":    {"en": "Last sync",           "nl": "Laatste synchronisatie"},
            "source_file":       {"en": "Source file",         "nl": "Bronbestand"}
          },
          "visualizations": [
            {
              "title": {"en": "Apps used", "nl": "Gebruikte apps"},
              "type": "wordcloud",
              "textColumn": "app_bundle"
            }
          ]
        }
    """
    return events


EXTRACTOR_REGISTRY: dict[str, Callable[..., pd.DataFrame]] = {
    "infocus_events_to_df": infocus_events_to_df,
}

STATUS_CODES = [
    StatusCode(id=0, description="InFocus events decoded"),
    StatusCode(id=1, description="No InFocus events or device information"),
]


def decode_upload(upload: InFocusUpload, errors: Counter) -> tuple[pd.DataFrame, str | None]:
    """Decode the upload; returns (events, None) or (empty frame, PII-free reason)."""
    empty = pd.DataFrame(columns=FIELDS)
    if len(upload.sync_dbs) != 1:
        return empty, f"expected exactly one .db, got {len(upload.sync_dbs)}"
    try:
        devices = load_devices(upload.sync_dbs[0])
    except (SqliteFormatError, KeyError, struct.error) as e:
        return empty, f"sync.db unreadable ({type(e).__name__})"
    if not devices:
        return empty, "sync.db has no DevicePeer rows"
    events = decode_events(upload.archive, devices, errors)
    if events.empty:
        return events, "no App.InFocus events decoded"
    return events, None


def extraction(upload: InFocusUpload, validation: ValidateInput,
               events: pd.DataFrame | None = None) -> ExtractionResult:
    """Build the donation tables. `events` is the frame decoded during validation;
    when omitted (direct callers, tests) the upload is decoded here."""
    config = load_port_config(EXTRACTOR_REGISTRY, "infocus")
    errors: Counter = Counter()
    if events is None:
        events, _reason = decode_upload(upload, errors)
    return run_extraction(events, errors, config)


class InFocusFlow(FlowBuilder):
    """Multi-file flow: App.InFocus zips + one sync.db (see module docstring)."""

    expected_file_payload = "PayloadFiles"

    def __init__(self, session_id: str):
        super().__init__(session_id, "InFocus")
        self._events: pd.DataFrame | None = None

    def generate_file_prompt(self):
        return ph.generate_file_prompt(".zip,.db,application/zip", multiple=True)

    def build_upload(self, parts: list) -> InFocusUpload:
        return split_upload(parts)

    def validate_file(self, upload: InFocusUpload) -> ValidateInput:  # type: ignore[override]
        validation = ValidateInput(STATUS_CODES, [])
        events, reason = decode_upload(upload, Counter())
        if reason is None:
            self._events = events
            validation.set_current_status_code_by_id(0)
        else:
            self._events = None
            logger.info("InFocus upload invalid: %s", reason)
            validation.set_current_status_code_by_id(1)
        return validation

    def extract_data(self, upload: InFocusUpload, validation: ValidateInput) -> ExtractionResult:  # type: ignore[override]
        return extraction(upload, validation, self._events)


def process(session_id: str):
    flow = InFocusFlow(session_id)
    return flow.start_flow()
```

Notes for the implementer:
- Check how `e2etest_multifile.py` narrows `validate_file(self, archive_set: ArchiveSet)` — if Pyright accepts that without `# type: ignore[override]`, drop the ignores to match it. Run `pnpm typecheck:py` to decide.
- Confirm `ph.generate_file_prompt(..., multiple=True)` returns a prompt whose extensions attribute is named `extensions`; if it's named differently in `d3i_props.PropsUIPromptFileInputMultiple`, adjust the test's attribute name (not the behaviour).
- Errors counted during validation's decode (CRC mismatches) are not carried into `ExtractionResult.errors`, because a valid result has ≥1 table and errors only change FlowBuilder's behaviour when there are zero tables.

- [ ] **Step 4: Generate the config and un-ignore it**

```bash
pnpm generate-config infocus
```
Expected: `Generating configs/infocus_config.json` … `Done.` with no validation errors. Then in `.gitignore`, change the config block to:
```
# Config files (keep example, activitywatch and infocus configs)
*_config.json
!*example_config.json
!*activitywatch_config.json
!*infocus_config.json
```
Run `git status --short` and confirm `packages/python/port/configs/infocus_config.json` shows as untracked (not ignored).

- [ ] **Step 5: Run tests**

Run: `pnpm test:py -- tests/test_infocus_platform.py -q`
Expected: all pass.

- [ ] **Step 6: Commit**

```bash
git add .gitignore packages/python/port/platforms/infocus.py packages/python/port/configs/infocus_config.json packages/python/tests/test_infocus_platform.py
git commit -m "feat(infocus): add InFocus multi-file flow, validation and config"
```

---

### Task 6: Lean ADR for the `build_upload` hook

**Files:**
- Create: `docs/decisions/00NN-*.md` via `adg lean new`
- Regenerated: `docs/decisions/README.md`

- [ ] **Step 1: Author the ADR**

```bash
cd /home/turbo/d3i/projects/matti/data-donation-task
adg lean new --model docs/decisions --status accepted --category Extraction \
  --title "Let multi-file platforms shape their upload via build_upload" \
  --tag upload --tag flow-builder \
  --applies-to packages/python/port/helpers/flow_builder.py \
  --applies-to packages/python/port/platforms/infocus.py \
  --applies-to packages/python/port/helpers/sqlite_pages.py \
  --companions packages/python/tests/test_flow_builder.py \
  --companions packages/python/tests/test_sqlite_pages.py \
  --from-stdin <<'EOF'
## Decision

A `PayloadFiles` flow obtains its upload object from the overridable `FlowBuilder.build_upload(parts)`, whose default is `ArchiveSet(parts)` (ADR-0040). A platform whose upload set is not all-zip overrides it to return its own upload object; `start_flow()` passes that object to `validate_file`/`extract_data` and routes a `zipfile.BadZipFile` from it to the retry prompt.

## Guidance

- Keep the default `ArchiveSet(parts)` so every existing multi-file platform is unchanged; override only in the platform module, never by branching on platform inside `start_flow()`.
- An override keeps each part as its own on-demand reader: zip parts still go through `ArchiveSet`, non-zip parts are kept as their `AsyncFileAdapter` (ADR-0026 — never `read()`/`read(-1)` a part whole).
- A non-zip part is consumed with bounded reads only; for SQLite use `helpers/sqlite_pages.py`, which walks only the pages of the requested table, instead of stdlib `sqlite3` (which needs a path or the whole file).
- Partition parts by JS-reported metadata (`name`), not by reading bytes, before validation (ADR-0018).
- The safety check (`check_payload_size`) still runs before `build_upload`; do not duplicate it in an override.

## Why

The InFocus platform needs App.InFocus zips plus a Biome `sync.db` (SQLite, 20–97 MB) for device information. `ArchiveSet` treats every part as a zip, so the set could not be expressed; materializing the database for `sqlite3` would violate ADR-0026. A hook keeps the shared lifecycle in `FlowBuilder` (ADR-0012) while letting one platform shape its inputs.
EOF
```
Expected: prints the new ID on stdout, writes the record and regenerates `docs/decisions/README.md`. If `adg` rejects a flag (e.g. `--companions` name), run `adg lean new --help` and adjust the flag spelling only.

- [ ] **Step 2: Validate the model**

Run: `adg lean index --model docs/decisions --root . && adg lean check --model docs/decisions`
Expected: success (pre-existing title-length warnings for 0005/0009/0021/0023/0033 are fine).

- [ ] **Step 3: Commit**

```bash
git add docs/decisions
git commit -m "docs(adr): record build_upload hook for non-zip multi-file uploads"
```

---

### Task 7: Canary integration test against real sample sets (local fixtures)

**Files:**
- Create: `packages/python/tests/test_extractor_integration_infocus.py`
- Local only (git-ignored, never `git add`): `packages/python/tests/ddp/infocus_set_example{1,2,3}/`

- [ ] **Step 1: Write the test** — `packages/python/tests/test_extractor_integration_infocus.py`:

```python
"""Canary: InFocus decode on real local fixture sets (ADR-0027).

Drop a set per participant into the git-ignored ``tests/ddp/``::

    tests/ddp/infocus_set_<name>/<anything>.zip      # App.InFocus zip(s)
    tests/ddp/infocus_set_<name>/<anything>.db       # exactly one sync.db
    tests/ddp/infocus_set_<name>/expected.csv        # optional: segb_infocus.py output

When ``expected.csv`` is present (``segb_infocus.py ZIP -s DB -o expected.csv``),
the donated table must equal it exactly. Skips when no sets exist.
"""
from collections import Counter

import pandas as pd
import pytest

from extractor_integration_helpers import DiskPart, find_fixture_sets
from port.platforms.infocus import FIELDS, InFocusFlow, decode_upload

SETS = find_fixture_sets("infocus")


@pytest.mark.skipif(not SETS, reason="No infocus_set_*/ fixture directories in tests/ddp/")
@pytest.mark.parametrize("set_dir", SETS, ids=lambda p: p.name)
def test_infocus_set_decodes(set_dir):
    parts = [DiskPart(p) for p in sorted(set_dir.iterdir()) if p.suffix.lower() in (".zip", ".db")]
    flow = InFocusFlow("canary")
    upload = flow.build_upload(parts)
    assert flow.validate_file(upload).get_status_code_id() == 0

    events, reason = decode_upload(upload, Counter())
    assert reason is None and not events.empty

    expected_csv = set_dir / "expected.csv"
    if expected_csv.exists():
        expected = pd.read_csv(expected_csv, dtype=str, keep_default_na=False)
        got = events.astype(str)
        assert list(got.columns) == FIELDS == list(expected.columns)
        key = FIELDS
        pd.testing.assert_frame_equal(
            got.sort_values(key).reset_index(drop=True),
            expected.sort_values(key).reset_index(drop=True),
        )
```

- [ ] **Step 2: Build local fixture sets from the OSF samples (not committed)**

```bash
cd /home/turbo/d3i/projects/matti/data-donation-task/packages/python/tests/ddp
SRC="/home/turbo/d3i/projects/matti/mac/6puxm-osfstorage-archive/sample Data"
for n in 1 2 3; do
  d="infocus_set_example$n"; mkdir -p "$d"
  cp "$SRC/Example_$n/Example${n}_App.InFocus.zip" "$SRC/Example_$n/Example${n}_sync.db" "$d/"
  python3 -I /home/turbo/d3i/projects/matti/mac/segb_infocus.py "$d/Example${n}_App.InFocus.zip" \
     -s "$d/Example${n}_sync.db" -o "$d/expected.csv"
done
cd /home/turbo/d3i/projects/matti/data-donation-task && git status --short packages/python/tests/ddp
```
Expected: three summary lines on stderr from the script; `git status` shows nothing under `tests/ddp` (ignored).

- [ ] **Step 3: Run the canary**

Run: `pnpm test:py -- tests/test_extractor_integration_infocus.py -v`
Expected: 3 passed. A mismatch means the port diverged from the script — investigate with superpowers:systematic-debugging; never edit `expected.csv`.

- [ ] **Step 4: Commit (test file only)**

```bash
git add packages/python/tests/test_extractor_integration_infocus.py
git commit -m "test(infocus): add canary integration test over local fixture sets"
```

---

### Task 8: Full verification

- [ ] **Step 1:** `pnpm test:py` → all pass (report counts).
- [ ] **Step 2:** `pnpm typecheck:py` → 0 errors in new/changed files; fix any (narrowed override annotations, `pd` stubs).
- [ ] **Step 3:** `adg lean brief --model docs/decisions packages/python/port/platforms/infocus.py packages/python/port/helpers/sqlite_pages.py packages/python/port/helpers/segb.py packages/python/port/helpers/flow_builder.py` → re-read invariants; confirm no `read()`/`read(-1)` on upload readers (`grep -n "\.read()" packages/python/port/platforms/infocus.py packages/python/port/helpers/sqlite_pages.py` → no hits).
- [ ] **Step 4:** Release-build smoke: `VITE_PLATFORM=infocus pnpm build` → succeeds (wheel includes `infocus_config.json`).
- [ ] **Step 5:** Commit any fixes: `git commit -am "fix(infocus): address verification findings"` (only if there were changes).
