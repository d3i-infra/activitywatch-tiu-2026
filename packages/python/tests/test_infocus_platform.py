"""Unit tests for the InFocus platform (synthetic data only, ADR-0014)."""
import io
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
    assert devices["X"]["model"] == str(1.9000000000000008e+242)  # same as Python str(), like csv.writer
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


def test_standard_platform_interface():
    from port.platforms import infocus

    assert callable(infocus.extraction)
    assert callable(infocus.process)
    assert set(infocus.EXTRACTOR_REGISTRY) == {"infocus_iphone_to_df", "infocus_mac_to_df"}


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


def test_valid_upload_is_status_zero_and_extracts_iphone_and_mac_tables():
    flow, upload, validation = _validate([_infocus_zip(), _db()])
    assert validation.get_status_code_id() == 0
    result = flow.extract_data(upload, validation)
    tables = {t.id: t.data_frame for t in result.tables}
    assert list(tables) == ["infocus_iphone", "infocus_mac"]

    iphone, mac = tables["infocus_iphone"], tables["infocus_mac"]
    assert list(iphone.columns) == ["timestamp", "open_close", "app_bundle", "ui_context", "device"]
    assert list(mac.columns) == ["timestamp", "open_close", "app_bundle", "device"]
    assert list(iphone["app_bundle"]) == ["com.apple.mobilemail"]  # remote device, platform 2
    assert list(mac["app_bundle"]) == ["com.apple.Safari", "com.apple.Safari"]  # local, platform 3
    assert list(mac["open_close"]) == ["Opened", "Closed"]
    assert list(iphone["open_close"]) == ["Opened"]
    assert set(iphone["device"]) == {"iPhone"} and set(mac["device"]) == {"Mac"}


def test_tables_have_their_own_wordcloud_on_app():
    flow, upload, validation = _validate([_infocus_zip(), _db()])
    for table in flow.extract_data(upload, validation).tables:
        assert [(v["type"], v["textColumn"]) for v in table.visualizations] == [("wordcloud", "app_bundle")]


IPAD = "CCCC-IPAD"
WATCH = "DDDD-WATCH"


def _mixed_zip():
    return zip_part("App.InFocus.zip", [
        ("App.InFocus/local/1", _segb(("com.apple.Safari", 1, 100.0))),
        (f"App.InFocus/remote/{REMOTE}/1", _segb(("com.apple.mobilemail", 1, 50.0))),
        (f"App.InFocus/remote/{IPAD}/1", _segb(("com.ipad.app", 1, 60.0))),
        (f"App.InFocus/remote/{WATCH}/1", _segb(("com.watch.app", 1, 70.0))),
        ("App.InFocus/remote/UNKNOWN-UUID/1", _segb(("com.unknown.app", 1, 80.0))),
    ])


MIXED_ROWS = DEVICE_ROWS + [
    {"device_identifier": IPAD, "me": 0, "model": "23B85", "platform": 1, "last_sync_date": None},
    {"device_identifier": WATCH, "me": 0, "model": "23R1", "platform": 6, "last_sync_date": None},
]


def test_other_devices_are_not_donated():
    flow, upload, validation = _validate([_mixed_zip(), _db(rows=MIXED_ROWS)])
    assert validation.get_status_code_id() == 0
    apps = {app for t in flow.extract_data(upload, validation).tables for app in t.data_frame["app_bundle"]}
    assert apps == {"com.apple.Safari", "com.apple.mobilemail"}


@pytest.mark.parametrize("code", [3, 4])
def test_both_mac_platform_codes_count_as_mac(code):
    rows = [{**DEVICE_ROWS[0], "platform": code}]
    zip_ = zip_part("App.InFocus.zip", [("App.InFocus/local/1", _segb(("com.apple.Safari", 1, 100.0)))])
    flow, upload, validation = _validate([zip_, _db(rows=rows)])
    assert [t.id for t in flow.extract_data(upload, validation).tables] == ["infocus_mac"]


def test_only_mac_data_gives_only_the_mac_table():
    zip_ = zip_part("App.InFocus.zip", [("App.InFocus/local/1", _segb(("com.apple.Safari", 1, 100.0)))])
    flow, upload, validation = _validate([zip_, _db()])
    assert [t.id for t in flow.extract_data(upload, validation).tables] == ["infocus_mac"]


def _ipad_only():
    rows = [{**DEVICE_ROWS[0], "platform": 1}]
    zip_ = zip_part("App.InFocus.zip", [("App.InFocus/local/1", _segb(("com.ipad.app", 1, 100.0)))])
    return [zip_, _db(rows=rows)]


@pytest.mark.parametrize("make_parts, reason", [
    (lambda: [_infocus_zip()], "no_db"),
    (lambda: [_infocus_zip(), _db(), _db(name="other.db")], "multiple_db"),
    (lambda: [_db()], "no_zip"),
    (lambda: [_infocus_zip(), part("sync.db", b"not sqlite" * 20)], "db_unreadable"),
    (lambda: [_infocus_zip(), _db(rows=[])], "no_devices"),
    (lambda: [zip_part("empty.zip", [("readme.txt", b"hi")]), _db()], "no_events"),
    (_ipad_only, "no_iphone_or_mac"),
], ids=["no-db", "two-dbs", "no-zip", "bad-db", "no-devices", "no-events", "ipad-only"])
def test_invalid_uploads_are_status_one_with_a_reason(make_parts, reason):
    flow, _upload, validation = _validate(make_parts())
    assert validation.get_status_code_id() == 1
    assert flow._reason == reason
    text = flow.generate_retry_prompt().text.translations
    from port.platforms.infocus import RETRY_TEXT
    assert set(text) == {"en", "nl"}
    for lang in ("en", "nl"):
        assert text[lang].startswith(RETRY_TEXT[reason][lang])


def test_every_retry_text_has_english_and_dutch():
    from port.platforms.infocus import RETRY_TEXT, retry_text

    for reason in RETRY_TEXT:
        text = retry_text(reason).translations
        assert set(text) == {"en", "nl"} and all(text.values())


def test_retry_prompt_without_a_reason_falls_back_to_generic_copy():
    from port.platforms.infocus import InFocusFlow

    text = InFocusFlow("s").generate_retry_prompt().text.translations["en"]
    assert text.startswith("Unfortunately, we cannot process your InFocus files")


def test_file_prompt_names_both_files():
    from port.platforms.infocus import InFocusFlow

    flow = InFocusFlow("s")
    d = flow.generate_file_prompt().toDict()
    assert d["description"]["translations"]["en"] == (
        'Please select both the "sync.db" file as well as the "App.InFocus.zip" zip file.'
    )
    assert d["example"]["translations"] == {
        "en": "Example: sync.db, App.InFocus.zip",
        "nl": "Voorbeeld: sync.db, App.InFocus.zip",
    }
    assert "Takeout" not in str(d)
    assert flow.UI_TEXT["submit_file_header"].translations["en"] == "Select your InFocus files"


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


# --- malformed participant input never raises out of validate_file / extract_data ---

import math  # noqa: E402
import struct  # noqa: E402
import zipfile  # noqa: E402
import zlib  # noqa: E402
from unittest.mock import MagicMock  # noqa: E402

from infocus_fixtures import pb_bytes, pb_double, pb_varint  # noqa: E402
from port.helpers.archive_set import MemberTooLargeError  # noqa: E402


def _decode_one_file(records):
    from port.platforms.infocus import decode_events

    errors: Counter = Counter()
    archive = ArchiveSet([zip_part("a.zip", [("App.InFocus/local/1", build_segb2(records))])])
    return decode_events(archive, {}, errors), errors


@pytest.mark.parametrize("bad_ts", [math.inf, -math.inf, 1e300, math.nan], ids=["inf", "-inf", "huge", "nan"])
def test_bad_record_timestamp_is_skipped_and_counted(bad_ts):
    df, errors = _decode_one_file([
        (STATE_WRITTEN, 10.0, infocus_payload("com.before", 1, 10.0)),
        (STATE_WRITTEN, bad_ts, infocus_payload("com.bad", 1, 20.0)),
        (STATE_WRITTEN, 30.0, infocus_payload("com.after", 1, 30.0)),
    ])
    assert list(df["app_bundle"]) == ["com.before", "com.after"]
    assert errors == Counter({"SegbBadTimestamp": 1})


@pytest.mark.parametrize("bad_ts", [math.inf, 1e300, math.nan], ids=["inf", "huge", "nan"])
def test_bad_payload_timestamp_is_skipped_and_counted(bad_ts):
    df, errors = _decode_one_file([
        (STATE_WRITTEN, 10.0, infocus_payload("com.ok", 1, 10.0)),
        (STATE_WRITTEN, 20.0, infocus_payload("com.bad", 1, bad_ts)),
    ])
    assert list(df["app_bundle"]) == ["com.ok"]
    assert errors == Counter({"SegbBadTimestamp": 1})


def test_open_close_with_wrong_wire_type_is_skipped_and_counted():
    weird = pb_bytes(3, b"A") + pb_double(4, 20.0) + pb_bytes(6, b"com.bad")
    df, errors = _decode_one_file([
        (STATE_WRITTEN, 10.0, infocus_payload("com.ok", 1, 10.0)),
        (STATE_WRITTEN, 20.0, weird),
        (STATE_WRITTEN, 30.0, pb_varint(3, 0) + pb_bytes(6, b"com.ok2")),
    ])
    assert list(df["app_bundle"]) == ["com.ok", "com.ok2"]
    assert errors == Counter({"SegbDecodeError": 1})


def test_corrupt_zip_member_is_counted_and_other_members_decoded():
    from port.platforms.infocus import decode_events

    good = build_segb2([(STATE_WRITTEN, 10.0, infocus_payload("com.ok", 1, 10.0))])
    victim = build_segb2([(STATE_WRITTEN, 20.0, infocus_payload("com.victim", 1, 20.0))])
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_STORED) as zf:
        zf.writestr("App.InFocus/local/1", good)
        zf.writestr("App.InFocus/local/2", victim)
    raw = bytearray(buf.getvalue())
    at = raw.index(b"com.victim")
    raw[at] ^= 0xFF  # member data no longer matches its zip CRC-32
    errors: Counter = Counter()
    df = decode_events(ArchiveSet([part("a.zip", bytes(raw))]), {}, errors)
    assert list(df["app_bundle"]) == ["com.ok"]
    assert errors == Counter({"ZipMemberUnreadable": 1})


@pytest.mark.parametrize("exc", [
    zipfile.BadZipFile("Bad CRC-32 for file 'App.InFocus/remote/UUID/1'"),
    zlib.error("Error -3 while decompressing"),
    MemberTooLargeError("too large"),
    NotImplementedError("That compression method is not supported"),
    RuntimeError("File 'x' is encrypted, password required"),
    EOFError(),
], ids=lambda e: type(e).__name__)
def test_unreadable_member_errors_are_counted(exc, monkeypatch, caplog):
    from port.platforms.infocus import decode_events

    archive = ArchiveSet([_infocus_zip()])
    real_read = archive.read_member

    def read_member(path):
        if path == "App.InFocus/local/1":
            raise exc
        return real_read(path)

    monkeypatch.setattr(archive, "read_member", read_member)
    errors: Counter = Counter()
    with caplog.at_level("DEBUG"):
        df = decode_events(archive, {}, errors)
    assert list(df["device"]) == [REMOTE]
    assert errors == Counter({"ZipMemberUnreadable": 1})
    assert "UUID" not in caplog.text and "App.InFocus" not in caplog.text  # ADR-0023


def test_duplicate_members_across_zips_are_counted():
    from port.platforms.infocus import decode_events

    errors: Counter = Counter()
    df = decode_events(ArchiveSet([_infocus_zip("a.zip"), _infocus_zip("b.zip")]), {}, errors)
    assert len(df) == 3
    assert errors["DuplicateMemberAcrossParts"] == 5  # every member of the second zip


def test_load_devices_skips_non_string_identifiers():
    from port.platforms.infocus import load_devices

    devices = load_devices(_db([
        {"device_identifier": 12345, "me": 1, "model": "m", "platform": 1, "last_sync_date": None},
        {"device_identifier": b"\x01\x02", "me": 0, "model": "m", "platform": 1, "last_sync_date": None},
        {"device_identifier": "OK", "me": 0, "model": "m", "platform": 1, "last_sync_date": None},
    ]))
    assert set(devices) == {"OK"}


def _garbage_after_header_db() -> bytes:
    header = bytearray(build_sync_db(DEVICE_ROWS)[:100])
    junk = bytearray(b"\x0d" + b"\xff" * 4095)  # "leaf page" with 0xFFFF cells
    return bytes(header + junk)


def test_garbage_after_header_db_is_status_one():
    _flow, _upload, validation = _validate([_infocus_zip(), part("sync.db", _garbage_after_header_db())])
    assert validation.get_status_code_id() == 1


def test_validation_error_counts_reach_extraction_result():
    bad = bytearray(build_segb2([(STATE_WRITTEN, 20.0, infocus_payload("com.bad", 1, 20.0))]))
    bad[40] ^= 0xFF
    z = zip_part("a.zip", [
        ("App.InFocus/local/1", _segb(("com.apple.Safari", 1, 100.0))),
        ("App.InFocus/local/2", bytes(bad)),
    ])
    flow, upload, validation = _validate([z, _db()])
    assert validation.get_status_code_id() == 0
    result = flow.extract_data(upload, validation)
    assert result.errors["SegbCrcMismatch"] == 1


def test_extraction_standalone_accepts_errors_counter():
    from port.platforms.infocus import decode_upload, extraction, split_upload

    upload = split_upload([_infocus_zip(), _db()])
    errors: Counter = Counter({"Earlier": 2})
    events, reason = decode_upload(upload, errors)
    assert reason is None
    result = extraction(upload, MagicMock(), events, errors=errors)
    assert result.errors["Earlier"] == 2


# --- end-to-end through FlowBuilder.start_flow() -------------------------------

def _payload(type_name, **attrs):
    p = MagicMock()
    p.__type__ = type_name
    for k, v in attrs.items():
        setattr(p, k, v)
    return p


def _next_ui(gen, response=None):
    """Send `response`, skip CommandSystemLog milestones, return the next other command."""
    from port.api.commands import CommandSystemLog

    cmd = next(gen) if response is None else gen.send(response)
    while isinstance(cmd, CommandSystemLog):
        cmd = gen.send(_payload("PayloadVoid"))
    return cmd


def test_start_flow_with_garbage_db_prompts_retry():
    from port.api.commands import CommandUIRender
    from port.platforms.infocus import InFocusFlow

    gen = InFocusFlow("s").start_flow()
    cmd = _next_ui(gen)
    assert isinstance(cmd, CommandUIRender)  # file prompt
    files = _payload("PayloadFiles", value=[_infocus_zip(), part("sync.db", _garbage_after_header_db())])
    cmd = _next_ui(gen, files)
    assert isinstance(cmd, CommandUIRender)
    assert cmd.page.header.title.translations["en"] == "Try again"
    assert "is not the \"sync.db\" file we need" in cmd.page.body.text.translations["en"]


def test_start_flow_with_non_zip_part_explains_the_bad_zip():
    from port.api.commands import CommandUIRender
    from port.platforms.infocus import InFocusFlow

    gen = InFocusFlow("s").start_flow()
    _next_ui(gen)
    files = _payload("PayloadFiles", value=[_db(), part("sync.db-wal", b"not a zip" * 20)])
    cmd = _next_ui(gen, files)
    assert isinstance(cmd, CommandUIRender)
    assert "could not be opened as a zip file" in cmd.page.body.text.translations["en"]


def test_unexpected_open_close_value_is_kept_as_text():
    from port.platforms.infocus import _device_table, FIELDS

    events = pd.DataFrame([dict.fromkeys(FIELDS, ""), dict.fromkeys(FIELDS, "")])
    events["device_platform"] = "3"
    events["open_close"] = [1, 7]
    assert list(_device_table(events, "Mac", ["open_close"])["open_close"]) == ["Opened", "7"]
