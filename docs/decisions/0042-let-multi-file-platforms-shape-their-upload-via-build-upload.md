---
status: accepted
date: "2026-11-04"
tags:
    - upload
    - flow-builder
category: Extraction
applies_to:
    - packages/python/port/helpers/flow_builder.py
    - packages/python/port/platforms/infocus.py
    - packages/python/port/helpers/sqlite_pages.py
companions:
    - packages/python/tests/test_flow_builder.py
    - packages/python/tests/test_sqlite_pages.py
---

# Let multi-file platforms shape their upload via build_upload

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
