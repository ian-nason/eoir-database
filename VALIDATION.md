# Data Validation Report

**Build date:** 2026-12-20
**EOIR data version:** November 2026 archive (2026-1101; DOJ file dated 2026-11-02, retrieved 2026-12-20)
**Total tables:** 97 (19 core + 78 lookup) + `_metadata`/`_columns`
**Total rows:** 175,777,707
**Database size:** 4.7 GB

## Row counts (core tables)

| Table | Rows |
|-------|------|
| `schedule` | 48,896,352 |
| `representatives` | 27,312,598 |
| `charges` | 19,360,286 |
| `proceedings` | 16,977,771 |
| `applications` | 16,550,333 |
| `cases` | 12,917,132 |
| `custody_history` | 10,338,874 |
| `motions` | 9,323,788 |
| `juvenile_history` | 3,189,164 |
| `case_identifiers` | 2,712,741 |
| `lead_rider` | 2,688,803 |
| `bonds` | 1,664,943 |
| `appeals` | 1,599,713 |
| `appeal2` | 1,294,454 |
| `attorneys` | 413,071 |
| `appeal_fed_courts` | 184,372 |
| `case_priority_history` | 151,293 |
| `three_mbr_referrals` | 85,206 |
| `pro_bono` | 68,736 |

Zero-row tables: none.

## Date parsing rates (proceedings)

| Column | Non-null | Null % |
|--------|----------|--------|
| `OSC_DATE` | 16,880,542 | 0.6% |
| `HEARING_DATE` | 16,420,325 | 3.3% |
| `COMP_DATE` | 13,997,802 | 17.6% |

## Referential integrity

| Check | Orphans | % of child |
|-------|---------|------------|
| proceedings -> cases | 249 | 0.001% |
| charges -> proceedings | 12,148 | 0.063% |
| representatives -> cases | 3,739 | 0.014% |
| applications -> cases | 337 | 0.002% |
| bonds -> cases | 96 | 0.006% |

## Lookup coverage

| Join | Matched | Total (non-null) | Coverage |
|------|---------|------------------|----------|
| proceedings.NAT -> lu_nationality | 16,921,466 | 16,921,742 | 100.0% |
| proceedings.BASE_CITY_CODE -> lu_base_city | 16,977,726 | 16,977,744 | 100.0% |
| proceedings.IJ_CODE -> lu_judge | 16,800,477 | 16,831,338 | 99.8% |
| charges.CHARGE -> lu_charges | 19,359,710 | 19,360,284 | 100.0% |
| cases.LANG -> lu_language | 12,767,216 | 12,767,812 | 100.0% |

## Views

| View | Rows | Reference | Status |
|------|------|-----------|--------|
| `v_proceedings_full` | 16,977,771 | proceedings 16,977,771 | OK (1:1) |
| `v_case_summary` | 12,917,132 | cases 12,917,132 | OK (1:1) |
| `v_first_hearing` | 12,600,048 | <= cases 12,917,132 | OK |

## Normalization checks (July 2026 audit guards)

- NUL bytes in `proceedings.DEC_CODE`: 0
- Padded values in `charges.CHARGE`: 0

## Known caveats

- A handful of upstream dates are in the future or implausibly old; cap dates to 1950-2035 in analysis.
- `cases.C_BIRTHDATE` is 100% NULL in the FOIA release (redacted).
- DuckDB's CSV reader runs with `ignore_errors`, so a very small number of malformed rows may be dropped.

## Source record reconciliation (December 20, 2026)

November 2026 source archive (DOJ file dated 2026-11-02, retrieved 2026-12-20): full ZIP SHA-256 and all 98 CSV member hashes recorded. All builder sanity/regression checks passed and no untyped fallback was used. Source record counts reconcile exactly for 96 of the 97 stored tables; the `cases` difference is exactly the 157 independently counted invalid UTF-8 source records skipped by the established importer (12,917,132 stored of 12,917,289 raw). This is record-count reconciliation, not raw-cell equality. See [the reconciliation](releases/2026-12-20/record-reconciliation.json) and [all source identities/counts](releases/2026-12-20/sources-2026-12-20.json).
