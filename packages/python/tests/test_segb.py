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
