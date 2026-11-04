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
