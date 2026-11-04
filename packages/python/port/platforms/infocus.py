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
import zipfile
import zlib
from collections import Counter
from dataclasses import dataclass, field
from typing import Callable

import pandas as pd

import port.helpers.port_helpers as ph
from port.api.d3i_props import ExtractionResult
from port.api.file_utils import SeekableBinaryReader
from port.helpers import segb
from port.helpers.archive_set import ArchiveSet, MemberTooLargeError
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
    Rows whose ``device_identifier`` is not a non-empty string are skipped.
    """
    devices: dict[str, dict[str, str]] = {}
    for row in SqliteFile(sync_db).read_table("DevicePeer"):
        ident = row.get("device_identifier")
        if not isinstance(ident, str) or not ident:
            continue
        info = {
            "device_identifier": ident,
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


def _iso(seconds: float) -> str | None:
    """segb.cocoa_to_iso, or None for NaN/inf/out-of-datetime-range timestamps."""
    try:
        return segb.cocoa_to_iso(seconds)
    except (OverflowError, ValueError):
        return None


# A member that cannot be read out of its zip: bad CRC / corrupt deflate stream,
# over the per-member size guard, unsupported compression, encrypted, truncated.
_MEMBER_READ_ERRORS = (zipfile.BadZipFile, zlib.error, MemberTooLargeError,
                       NotImplementedError, RuntimeError, EOFError, OSError)


def decode_events(archive: ArchiveSet, devices: dict[str, dict[str, str]], errors: Counter) -> pd.DataFrame:
    """Decode every App.InFocus event in `archive` into a FIELDS-column DataFrame.

    Accumulates column lists, not per-row dicts (ADR-0035). Same record
    handling, columns and sort order as segb_infocus.py's ``extract``.
    Counts problems in `errors` and skips the affected record/file:
    SegbCrcMismatch, SegbDecodeError (bad protobuf or ``open_close`` not a
    varint), SegbBadTimestamp, SegbBadFile, ZipMemberUnreadable, plus the
    archive set's duplicate-member counts (as ZipArchiveReader merges them).
    Never raises on malformed member contents.
    """
    duplicates = getattr(archive, "duplicates", None)
    if duplicates is not None:
        errors.update(duplicates)
    cols: dict[str, list] = {f: [] for f in FIELDS}
    for member in archive.members:
        if not is_segb_member(member):
            continue
        try:
            buf = archive.read_member(member)
        except _MEMBER_READ_ERRORS as e:
            errors["ZipMemberUnreadable"] += 1
            logger.info("InFocus: unreadable zip member: %s", type(e).__name__)  # no path (ADR-0023)
            continue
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
                open_close = p.get(3, 0)
                if not isinstance(open_close, int):
                    errors["SegbDecodeError"] += 1  # field 3 with a non-varint wire type
                    continue
                timestamp = _iso(rec.timestamp)
                ts = p.get(4)
                payload_time = _iso(ts) if isinstance(ts, float) else ""
                if timestamp is None or payload_time is None:
                    errors["SegbBadTimestamp"] += 1
                    continue
                cols["timestamp"].append(timestamp)
                cols["payload_time"].append(payload_time)
                cols["open_close"].append(open_close)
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
    except (SqliteFormatError, KeyError) as e:
        return empty, f"sync.db unreadable ({type(e).__name__})"
    if not devices:
        return empty, "sync.db has no DevicePeer rows"
    events = decode_events(upload.archive, devices, errors)
    if events.empty:
        return events, "no App.InFocus events decoded"
    return events, None


def extraction(upload: InFocusUpload, validation: ValidateInput,
               events: pd.DataFrame | None = None, errors: Counter | None = None) -> ExtractionResult:
    """Build the donation tables. `events` is the frame decoded during validation
    and `errors` the counter that decode filled; when `events` is omitted (direct
    callers, tests) the upload is decoded here into `errors` (or a fresh Counter)."""
    config = load_port_config(EXTRACTOR_REGISTRY, "infocus")
    if errors is None:
        errors = Counter()
    if events is None:
        events, _reason = decode_upload(upload, errors)
    return run_extraction(events, errors, config)


class InFocusFlow(FlowBuilder):
    """Multi-file flow: App.InFocus zips + one sync.db (see module docstring)."""

    expected_file_payload = "PayloadFiles"

    def __init__(self, session_id: str):
        super().__init__(session_id, "InFocus")
        self._events: pd.DataFrame | None = None
        self._errors: Counter = Counter()

    def generate_file_prompt(self):
        return ph.generate_file_prompt(".zip,.db,application/zip", multiple=True)

    def build_upload(self, parts: list) -> InFocusUpload:
        return split_upload(parts)

    def validate_file(self, upload: InFocusUpload) -> ValidateInput:
        validation = ValidateInput(STATUS_CODES, [])
        self._errors = Counter()
        events, reason = decode_upload(upload, self._errors)
        if reason is None:
            self._events = events
            validation.set_current_status_code_by_id(0)
        else:
            self._events = None
            logger.info("InFocus upload invalid: %s", reason)
            validation.set_current_status_code_by_id(1)
        return validation

    def extract_data(self, upload: InFocusUpload, validation: ValidateInput) -> ExtractionResult:
        return extraction(upload, validation, self._events, errors=self._errors)


def process(session_id: str):
    flow = InFocusFlow(session_id)
    return flow.start_flow()
