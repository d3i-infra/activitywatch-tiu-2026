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
Not supported: ``WITHOUT ROWID`` tables, pages still in a ``-wal`` file
(only the main file is read), SQL comments inside ``CREATE TABLE``, and a
table-level ``PRIMARY KEY(col)`` rowid alias (the column reads as the
stored NULL, not the rowid).

Error contract: ``read_table`` raises only ``SqliteFormatError`` (malformed
or unsupported file) or ``KeyError`` (no such table); low-level decode errors
from corrupt pages are translated into ``SqliteFormatError``.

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


def _serial_size(t: int) -> int:
    """Byte length of a record value with serial type `t` (reserved 10/11 -> 0)."""
    if t <= 6:
        return (0, 1, 2, 3, 4, 6, 8)[t]
    if t == 7:
        return 8
    if t >= 12:
        return (t - 12) // 2
    return 0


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
            name = bare or ""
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
        encoding = _ENCODINGS.get(enc or 1)
        if encoding is None:
            raise SqliteFormatError(f"unknown text encoding {enc}")
        self.encoding: str = encoding
        self._max_bytes = self._file_size_bound(reader, header)

    def _file_size_bound(self, reader: SeekableBinaryReader, header: bytes) -> int | None:
        """Upper bound on any payload: the file size, if known.

        Uses the reader's int ``.size``; else the header's in-header page
        count, which is only valid while bytes 92-95 equal the change counter
        (bytes 24-27); else None (overflow cycles are still caught).
        """
        size = getattr(reader, "size", None)
        if isinstance(size, int) and not isinstance(size, bool) and size > 0:
            return size
        (pages,) = struct.unpack_from(">I", header, 28)
        if pages and header[24:28] == header[92:96]:
            return pages * self.page_size
        return None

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
        if self._max_bytes is not None and size > self._max_bytes:
            raise SqliteFormatError("cell payload larger than the file")
        payload = bytearray(page[i:i + local])
        (next_page,) = struct.unpack_from(">I", page, i + local)
        seen: set[int] = set()
        while len(payload) < size:
            if next_page == 0 or next_page in seen:
                raise SqliteFormatError("broken overflow chain")
            seen.add(next_page)
            overflow = self._page(next_page)
            (next_page,) = struct.unpack_from(">I", overflow, 0)
            payload += overflow[4:4 + min(u - 4, size - len(payload))]
        return rowid, bytes(payload)

    def _record(self, payload: bytes) -> list[object]:
        header_len, i = _varint(payload, 0)
        if header_len > len(payload):
            raise SqliteFormatError("record header longer than payload")
        types = []
        while i < header_len:
            t, i = _varint(payload, i)
            types.append(t)
        pos, values = header_len, []
        for t in types:
            n = _serial_size(t)
            if pos + n > len(payload):
                raise SqliteFormatError("truncated record value")
            if t == 0:
                values.append(None)
            elif 1 <= t <= 6:
                values.append(int.from_bytes(payload[pos:pos + n], "big", signed=True))
                pos += n
            elif t == 7:
                values.append(struct.unpack_from(">d", payload, pos)[0])
                pos += 8
            elif t in (8, 9):
                values.append(t - 8)
            elif t >= 12:
                raw = payload[pos:pos + n]
                pos += n
                values.append(raw.decode(self.encoding, "replace") if t % 2 else bytes(raw))
            else:
                raise SqliteFormatError(f"reserved serial type {t}")
        return values

    def read_table(self, name: str) -> list[dict[str, object]]:
        """All rows of table `name` (case-insensitive) as dicts, in rowid order.

        Raises KeyError if the table does not exist, SqliteFormatError on a
        malformed file or an unsupported table — nothing else.
        """
        try:
            return self._read_table(name)
        except (struct.error, IndexError, UnicodeError, OverflowError) as e:
            raise SqliteFormatError(f"malformed page ({type(e).__name__})") from None

    def _read_table(self, name: str) -> list[dict[str, object]]:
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
