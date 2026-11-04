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
