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
``sync.db`` has device rows and decoding yields at least one event from an
iPhone or a Mac. An invalid upload gets a retry prompt that says what was
wrong (no ``sync.db``, no zip, unreadable file, only iPad/Watch data, ...)
and what to try instead (``RETRY_TEXT``).

Decoding is ported from the standalone ``segb_infocus.py`` script:
``decode_events`` yields exactly that script's 13 CSV columns, with values
formatted as its CSV writer would (the canary compares against its output).
The donation is two tables built from that frame, one for iPhones and one
for Macs, each keeping only event time, open/close, app, device type and
(iPhone only) UI context. The device type comes from ``DevicePeer.platform``
(``DEVICE_TYPES``); events from any other device (iPad, Apple Watch,
unknown) are dropped. Rows are raw events (opens/closes are not paired into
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

import port.api.props as props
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

#: ``DevicePeer.platform`` code -> device type kept in the donation. Codes seen
#: in real sync.db files: 1 iPad, 2 iPhone (iOS builds), 3 and 4 Mac (macOS
#: builds). Every other code (iPad, Apple Watch, unknown) is not donated.
DEVICE_TYPES = {"2": "iPhone", "3": "Mac", "4": "Mac"}

#: ``open_close`` value -> label donated in the device tables. Any other value
#: (not seen in real data) is kept as its number, as text.
OPEN_CLOSE_LABELS = {1: "Opened", 0: "Closed"}


@dataclass
class InFocusUpload:
    """The participant's upload set: zips unioned into one ArchiveSet, plus raw .db readers."""

    archive: ArchiveSet
    sync_dbs: list[SeekableBinaryReader] = field(default_factory=list)
    zip_count: int = 0


def split_upload(parts: list) -> InFocusUpload:
    """Keep ``*.db`` parts as raw readers; union every other part as a zip (may raise BadZipFile)."""
    dbs = [p for p in parts if str(getattr(p, "name", "")).lower().endswith(".db")]
    zips = [p for p in parts if not any(p is d for d in dbs)]
    return InFocusUpload(ArchiveSet(zips), dbs, len(zips))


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

def device_types(events: pd.DataFrame) -> pd.Series:
    """Per-event device type ('iPhone' / 'Mac'), or NaN for any other device."""
    return events["device_platform"].map(DEVICE_TYPES)


def _device_table(events: pd.DataFrame, kind: str, columns: list[str]) -> pd.DataFrame:
    """The events of one device type, reduced to `columns`, with ``device`` = `kind`."""
    if events.empty:
        return pd.DataFrame(columns=columns)
    rows = events[device_types(events) == kind]
    labels = [OPEN_CLOSE_LABELS.get(v, str(v)) for v in rows["open_close"].tolist()]
    return rows.assign(device=kind, open_close=labels)[columns].reset_index(drop=True)


def infocus_iphone_to_df(events: pd.DataFrame, errors: Counter) -> pd.DataFrame:
    """App focus events from the participant's iPhone(s).

    The ``reader`` slot of ``run_extraction`` carries the frame decoded during
    validation (as ActivityWatch passes its bucket list), so the upload is
    decoded once.

    Table documentation::

        {
          "summary": "Each row is one app focus event on the participant's iPhone: an app gaining focus (Opened) or losing it (Closed).",
          "source_file": "App.InFocus SEGB files (local/<n>, remote/<UUID>/<n>) in the uploaded zips; device type from DevicePeer.platform in sync.db (2 = iPhone)",
          "columns": {
            "timestamp": "UTC event time from the SEGB record.",
            "open_close": "'Opened' = app gained focus, 'Closed' = app lost focus.",
            "app_bundle": "App bundle identifier, e.g. com.apple.mobilesafari.",
            "ui_context": "iOS scene/UI context, when present.",
            "device": "Device type, always 'iPhone' in this table."
          }
        }

    Table config::

        {
          "id": "infocus_iphone",
          "title": {
            "en": "App use on your iPhone",
            "nl": "Appgebruik op uw iPhone"
          },
          "description": {
            "en": "This table lists every moment an app came into focus (opened) or went out of focus (closed) on your iPhone.",
            "nl": "Deze tabel toont elk moment waarop een app op uw iPhone op de voorgrond kwam (geopend) of naar de achtergrond ging (gesloten)."
          },
          "headers": {
            "timestamp":  {"en": "Event time",              "nl": "Tijdstip"},
            "open_close": {"en": "Opened / closed",         "nl": "Geopend / gesloten"},
            "app_bundle": {"en": "App",                     "nl": "App"},
            "ui_context": {"en": "UI context",              "nl": "UI-context"},
            "device":     {"en": "Device",                  "nl": "Apparaat"}
          },
          "visualizations": [
            {
              "title": {"en": "Apps used on your iPhone", "nl": "Gebruikte apps op uw iPhone"},
              "type": "wordcloud",
              "textColumn": "app_bundle"
            }
          ]
        }
    """
    return _device_table(events, "iPhone", IPHONE_COLUMNS)


def infocus_mac_to_df(events: pd.DataFrame, errors: Counter) -> pd.DataFrame:
    """App focus events from the participant's Mac(s).

    Table documentation::

        {
          "summary": "Each row is one app focus event on the participant's Mac: an app gaining focus (Opened) or losing it (Closed).",
          "source_file": "App.InFocus SEGB files (local/<n>, remote/<UUID>/<n>) in the uploaded zips; device type from DevicePeer.platform in sync.db (3 or 4 = Mac)",
          "columns": {
            "timestamp": "UTC event time from the SEGB record.",
            "open_close": "'Opened' = app gained focus, 'Closed' = app lost focus.",
            "app_bundle": "App bundle identifier, e.g. com.apple.Safari.",
            "device": "Device type, always 'Mac' in this table."
          }
        }

    Table config::

        {
          "id": "infocus_mac",
          "title": {
            "en": "App use on your Mac",
            "nl": "Appgebruik op uw Mac"
          },
          "description": {
            "en": "This table lists every moment an app came into focus (opened) or went out of focus (closed) on your Mac.",
            "nl": "Deze tabel toont elk moment waarop een app op uw Mac op de voorgrond kwam (geopend) of naar de achtergrond ging (gesloten)."
          },
          "headers": {
            "timestamp":  {"en": "Event time",              "nl": "Tijdstip"},
            "open_close": {"en": "Opened / closed",         "nl": "Geopend / gesloten"},
            "app_bundle": {"en": "App",                     "nl": "App"},
            "device":     {"en": "Device",                  "nl": "Apparaat"}
          },
          "visualizations": [
            {
              "title": {"en": "Apps used on your Mac", "nl": "Gebruikte apps op uw Mac"},
              "type": "wordcloud",
              "textColumn": "app_bundle"
            }
          ]
        }
    """
    return _device_table(events, "Mac", MAC_COLUMNS)


IPHONE_COLUMNS = ["timestamp", "open_close", "app_bundle", "ui_context", "device"]
MAC_COLUMNS = ["timestamp", "open_close", "app_bundle", "device"]

EXTRACTOR_REGISTRY: dict[str, Callable[..., pd.DataFrame]] = {
    "infocus_iphone_to_df": infocus_iphone_to_df,
    "infocus_mac_to_df": infocus_mac_to_df,
}

STATUS_CODES = [
    StatusCode(id=0, description="InFocus events decoded"),
    StatusCode(id=1, description="No InFocus events or device information"),
]

_TRY_AGAIN: props.Translations = {
    "en": ' Choose "Try again" to select the files again, or "Continue" to skip this step.',
    "nl": ' Kies "Probeer opnieuw" om de bestanden opnieuw te selecteren, of "Doorgaan" om deze stap over te slaan.',
}

#: Why an upload was rejected (the reason keys ``decode_upload`` returns, plus
#: ``bad_zip`` from ``build_upload``) -> what the participant is told: what
#: went wrong and what to try instead. The keys are also the PII-free log text.
RETRY_TEXT: dict[str, props.Translations] = {
    "no_db": {
        "en": 'We could not find the "sync.db" file in your selection. Please select both the "sync.db" file and the "App.InFocus.zip" zip file at the same time: hold Cmd (Mac) or Ctrl (Windows) while clicking to select more than one file.',
        "nl": 'We konden het bestand "sync.db" niet vinden in uw selectie. Selecteer zowel het bestand "sync.db" als het zipbestand "App.InFocus.zip" tegelijk: houd Cmd (Mac) of Ctrl (Windows) ingedrukt terwijl u klikt om meer dan één bestand te selecteren.',
    },
    "multiple_db": {
        "en": 'You selected more than one ".db" file. Please select only the file named "sync.db", together with the "App.InFocus.zip" zip file.',
        "nl": 'U heeft meer dan één ".db"-bestand geselecteerd. Selecteer alleen het bestand met de naam "sync.db", samen met het zipbestand "App.InFocus.zip".',
    },
    "no_zip": {
        "en": 'We could not find the "App.InFocus.zip" zip file in your selection. Please select both the "sync.db" file and the "App.InFocus.zip" zip file. If you do not have the zip file yet, first compress the "App.InFocus" folder as described in the instructions.',
        "nl": 'We konden het zipbestand "App.InFocus.zip" niet vinden in uw selectie. Selecteer zowel het bestand "sync.db" als het zipbestand "App.InFocus.zip". Heeft u het zipbestand nog niet? Comprimeer dan eerst de map "App.InFocus" zoals beschreven in de instructies.',
    },
    "bad_zip": {
        "en": 'One of the files you selected could not be opened as a zip file. Please select only "sync.db" and "App.InFocus.zip", and no other files (such as "sync.db-wal" or "sync.db-shm"). If that does not help, compress the "App.InFocus" folder again and select the new zip file.',
        "nl": 'Een van de geselecteerde bestanden kon niet als zipbestand worden geopend. Selecteer alleen "sync.db" en "App.InFocus.zip", en geen andere bestanden (zoals "sync.db-wal" of "sync.db-shm"). Helpt dat niet? Comprimeer dan de map "App.InFocus" opnieuw en selecteer het nieuwe zipbestand.',
    },
    "db_unreadable": {
        "en": 'The ".db" file you selected is not the "sync.db" file we need, or it is damaged. Please select the "sync.db" file from the Biome "sync" folder, as described in the instructions.',
        "nl": 'Het geselecteerde ".db"-bestand is niet het "sync.db"-bestand dat we nodig hebben, of het is beschadigd. Selecteer het bestand "sync.db" uit de Biome-map "sync", zoals beschreven in de instructies.',
    },
    "no_devices": {
        "en": 'The "sync.db" file you selected does not contain any device information. Please make sure you selected the "sync.db" file from the Biome "sync" folder on your Mac, as described in the instructions.',
        "nl": 'Het geselecteerde bestand "sync.db" bevat geen apparaatgegevens. Controleer of u het bestand "sync.db" uit de Biome-map "sync" op uw Mac heeft geselecteerd, zoals beschreven in de instructies.',
    },
    "no_events": {
        "en": 'We found no app usage data in the zip file you selected. Please make sure you compressed the whole "App.InFocus" folder (not a single file inside it, or a different folder) and select that zip file together with "sync.db".',
        "nl": 'We hebben geen gegevens over appgebruik gevonden in het geselecteerde zipbestand. Controleer of u de hele map "App.InFocus" heeft gecomprimeerd (niet één bestand daarin, of een andere map) en selecteer dat zipbestand samen met "sync.db".',
    },
    "no_iphone_or_mac": {
        "en": 'Your files only contain app usage from devices other than an iPhone or a Mac (for example an iPad or an Apple Watch). We can only use data from an iPhone or a Mac. Please make sure you copied both files from your Mac, as described in the instructions.',
        "nl": 'Uw bestanden bevatten alleen appgebruik van andere apparaten dan een iPhone of Mac (bijvoorbeeld een iPad of Apple Watch). We kunnen alleen gegevens van een iPhone of Mac gebruiken. Controleer of u beide bestanden van uw Mac heeft gekopieerd, zoals beschreven in de instructies.',
    },
}

FILE_PROMPT_TEXT: props.Translations = {
    "en": 'Please select both the "sync.db" file as well as the "App.InFocus.zip" zip file.',
    "nl": 'Selecteer zowel het bestand "sync.db" als het zipbestand "App.InFocus.zip".',
}
FILE_PROMPT_EXAMPLE: props.Translations = {
    "en": "Example: sync.db, App.InFocus.zip",
    "nl": "Voorbeeld: sync.db, App.InFocus.zip",
}


def retry_text(reason: str) -> props.Translatable:
    """The retry-prompt copy for a rejection `reason` (a ``RETRY_TEXT`` key)."""
    text = RETRY_TEXT[reason]
    return props.Translatable({
        "en": text["en"] + _TRY_AGAIN["en"],
        "nl": text["nl"] + _TRY_AGAIN["nl"],
    })


def decode_upload(upload: InFocusUpload, errors: Counter) -> tuple[pd.DataFrame, str | None]:
    """Decode the upload; returns (events, None) or (empty/unusable frame, a ``RETRY_TEXT`` key)."""
    empty = pd.DataFrame(columns=FIELDS)
    if not upload.sync_dbs:
        return empty, "no_db"
    if len(upload.sync_dbs) > 1:
        return empty, "multiple_db"
    if upload.zip_count == 0:
        return empty, "no_zip"
    try:
        devices = load_devices(upload.sync_dbs[0])
    except (SqliteFormatError, KeyError):
        return empty, "db_unreadable"
    if not devices:
        return empty, "no_devices"
    events = decode_events(upload.archive, devices, errors)
    if events.empty:
        return events, "no_events"
    if device_types(events).isna().all():
        return events, "no_iphone_or_mac"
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
        self._reason: str | None = None
        self.UI_TEXT["submit_file_header"] = props.Translatable({
            "en": "Select your InFocus files",
            "nl": "Selecteer uw InFocus-bestanden",
        })

    def generate_file_prompt(self):
        return ph.generate_file_prompt(
            ".zip,.db,application/zip",
            multiple=True,
            description=props.Translatable(FILE_PROMPT_TEXT),
            example=props.Translatable(FILE_PROMPT_EXAMPLE),
        )

    def generate_retry_prompt(self):
        if self._reason is None:
            return super().generate_retry_prompt()
        return ph.generate_retry_prompt(self.platform_name, multiple=True, text=retry_text(self._reason))

    def build_upload(self, parts: list) -> InFocusUpload:
        try:
            return split_upload(parts)
        except zipfile.BadZipFile:
            self._reason = "bad_zip"  # FlowBuilder turns this into the retry prompt
            raise

    def validate_file(self, upload: InFocusUpload) -> ValidateInput:
        validation = ValidateInput(STATUS_CODES, [])
        self._errors = Counter()
        events, reason = decode_upload(upload, self._errors)
        self._reason = reason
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
