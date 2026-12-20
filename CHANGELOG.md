# Changelog

## 2026-12-20 — Data refresh (DOJ archive dated November 1, 2026)

- Rebuilt from the EOIR FOIA case-data archive dated 2026-11-01 (ZIP
  Last-Modified 2026-11-02, retrieved 2026-12-20; the DOJ FOIA page listed
  this edition as "October 2026"). Total rows 174,560,256 → 175,777,707
  across 97 source tables (+3 views); `cases` 12,917,132, `proceedings`
  16,977,771, `charges` 19,360,286, `schedule` 48,896,352. Proceedings
  filed in 2026 to date: 537,203. No table lost rows.
- Table-count convention: the database stores the 97 substantive tables
  from the archive's `EOIR Case Data/` and `Lookup/` directories, which is
  what the standard `build_database.py` loads. The 2026-11-16 release
  additionally stored the publisher's 1,051-row
  `Schema_Related/EOIRDB_Schema.csv` reference sheet as a 98th table
  because its one-off release script iterated every CSV in the ZIP. That
  sheet remains available in the DOJ archive (its identity is recorded in
  `releases/2026-12-20/sources-2026-12-20.json`); the built-in `_metadata`
  and `_columns` tables and `DICTIONARY.md` document the stored schema.
- Independent streaming record audits reconcile the ZIP against the
  database: 96 of 97 tables match their nonempty raw record counts
  exactly; `cases` stores 12,917,132 of 12,917,289 raw records, the
  difference being exactly the 157 invalid-UTF-8 source records the
  established importer skips (159 in September). This is record-count
  reconciliation, not raw-cell equality. Builder sanity and audit
  regression checks: 0 failures; charge-lookup coverage 99.997%
  (builder floor 99.9%).
- Database: 5,095,567,360 bytes, SHA-256
  `db8a8812d439bbfbf4186c0f06fead87159f236454c7064c5c317300d9cf10b3`.
  Source ZIP: 4,640,147,601 bytes, SHA-256
  `e43dd93fe362bc60d0d357efdf533528a9594145e6a8012e7cce10e2bcb75ab3`
  (retained locally; the September archive remains published as
  `source-archive-2026-10-01.zip` on Hugging Face). Published with
  datapond-build 0.1.5: data, dictionary and release manifest in one
  verified HF commit, card pinned to that immutable revision.

## 2026-09-14 — Data refresh (DOJ August 2026 file)

- Rebuilt from the EOIR FOIA case-data file dated 2026-09-01 (the "August
  2026" release). Total rows 169,184,982 → 173,278,686 across 97 tables
  (+3 views); `cases` 12,821,375, `proceedings` 16,817,359, `charges`
  19,176,677, `schedule` 48,049,351. Proceedings filed in 2026 to date:
  426,758.
- Value normalization (trim, strip NUL bytes, blank → NULL) is applied at
  load, so charge-code and language lookups join at 100.00% without the
  July in-place repair. The builder now **fails** instead of silently
  loading a table untyped (`--allow-untyped-fallback` to override), always
  starts from an empty file, and exits non-zero if any audit check fails
  (lookup coverage, NUL bytes, padding, core tables non-empty).
- DuckDB memory capped at 6 GB with 4 threads for the 10 GB build VM
  (overridable via DATAPOND_MEMORY_LIMIT / DATAPOND_THREADS);
  `publish_to_hf.py --card-only`.
- Known caveats unchanged: a handful of upstream dates are in the future
  (one proceeding dated 2029); cap dates to 1950-2035 in analysis.

## 2026-07-06 — Full refresh + data-quality audit

Rebuilt from the latest DOJ EOIR FOIA release (proceedings through 2026) and
repaired after an independent SQL-verified audit.

**Data changes**
- 169,184,982 rows across 97 tables (data through 2026; 248k proceedings
  filed in 2026).
- All VARCHAR values normalized: trailing-space padding trimmed, literal NUL
  bytes stripped, blank strings converted to NULL (214 columns affected).

**Fixes**
- Charge-code lookup joins went from 76.97% to **100.00%** coverage — the
  gap was whitespace padding in the source export, not missing lookup codes
  as previously documented.
- Language lookups no longer silently drop 1.7M trailing-space `'SP '`
  (Spanish) rows.
- README quickstart query corrected (filing dates live on `proceedings`,
  not `cases`).

**Known caveats** (see README for the full list)
- `cases.C_BIRTHDATE` is 100% NULL (redacted at source) — no age analyses.
- ~45% of proceedings have no usable decision code once blanks are counted.
- Proceedings (16.5M) vs cases (12.7M): counting proceedings overcounts
  people ~1.3x. Cap dates to 1950-2035 before computing durations.
