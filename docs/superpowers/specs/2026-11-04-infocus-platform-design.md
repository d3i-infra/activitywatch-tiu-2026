# InFocus platform — design

Date: 2026-11-04 · Status: approved

## Goal

Add a data-donation platform `infocus` that turns Apple Biome `App.InFocus`
streams into a donated table, porting `mac/segb_infocus.py` (a standalone CLI)
into the port package.

## Upload

Multi-file upload screen (`expected_file_payload = "PayloadFiles"`). The
participant selects one or more `App.InFocus` `.zip` files **and exactly one
`sync.db`** (SQLite). `sync.db` is required: it supplies which device each event
came from (`DevicePeer` table).

## Components

1. **FlowBuilder hook** (`helpers/flow_builder.py`): new overridable
   `build_upload(self, parts)`; default `return ArchiveSet(parts)`.
   `start_flow()` calls it where it now calls `ArchiveSet(parts)`; a
   `zipfile.BadZipFile` from it still routes to the retry prompt. Behaviour of
   every existing platform is unchanged. Recorded in a new lean ADR that
   narrows ADR-0040.
2. **SEGB/protobuf helpers** (`helpers/segb.py`): format-level, platform-agnostic
   code ported from the script: SEGB v1/v2 container reader, schema-less
   protobuf decoder, Cocoa-time conversion. Public names only (ADR-0008).
3. **Platform** (`platforms/infocus.py`, ADR-0029 shape):
   - `generate_file_prompt()` accepts `.zip,.db`.
   - `build_upload()` override splits parts by name: `*.db` → kept as raw
     readers, everything else → `ArchiveSet`. Returns `InFocusUpload`.
   - `load_devices(reader)`: reads `DevicePeer` through
     `helpers/sqlite_pages.py`, a minimal pure-Python SQLite b-tree reader that
     uses only bounded `seek`/`read(n)` calls and touches only the
     `sqlite_schema` and `DevicePeer` pages. **Revised during planning:** the
     original `sqlite3.deserialize()` approach needed a whole-file read of a
     20–97 MB upload part, which ADR-0026 (invariant) forbids; it also needed
     a WAL-header patch and the Pyodide `sqlite3` package. The page reader
     needs neither. `-wal`/`-shm` side files are not read (documented
     limitation; sample WALs are empty).
   - `decode_events(archive_set, devices)`: same member filter, device
     resolution, record handling, columns and sort as the script. Columnar
     accumulation (ADR-0035).
   - Single extractor `infocus_events_to_df`, table id `infocus_events`, all 13
     script columns (`timestamp, payload_time, open_close, app_bundle,
     app_version, build, ui_context, device, device_identifier,
     device_os_build, device_platform, last_sync_date, source_file`), values
     stringified the way the script's CSV writer would. Docstring table
     metadata (ADR-0028), config generated with `pnpm generate-config infocus`.
4. **Validation = there are results.** `validate_file()` runs the full decode.
   Valid (status 0) iff exactly one `.db` part, it has ≥1 `DevicePeer` row, and
   decoding yields ≥1 event. Otherwise status 1 → retry prompt. Reason logged
   locally only. Decoded DataFrame is cached on the flow so `extract_data()`
   does not decode twice.
5. **Pyodide**: no change (no `sqlite3` package needed).
6. **`.gitignore`**: un-ignore `infocus_config.json`.

## Testing

Synthetic fixtures only (ADR-0014): a SEGB v2 writer, a protobuf payload
builder and a sqlite `DevicePeer` builder in `tests/infocus_fixtures.py`.
Unit tests for the hook, segb helpers, upload split, device loading (incl.
WAL header), decoding, validation and extraction. A canary integration test
(ADR-0027) over git-ignored `tests/ddp/infocus_set_*/` directories that also
checks equality with `segb_infocus.py` CSV output when available.

## Out of scope

WAL replay, multiple `sync.db` pairing, session merging, ID hashing (all raw
columns are kept by explicit decision).
