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
