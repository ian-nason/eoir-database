---
license: other
license_name: public-domain
license_link: https://www.justice.gov/eoir/foia-library
task_categories:
  - tabular-classification
  - tabular-regression
tags:
  - immigration
  - eoir
  - immigration-court
  - foia
  - duckdb
  - legal
  - policy
  - government-data
pretty_name: EOIR Immigration Court Database
size_categories:
  - 100M<n<1B
---

# EOIR Immigration Court Database

Explore U.S. immigration court cases, proceedings, hearings, charges,
applications for relief, representation and appeals from the Executive
Office for Immigration Review (EOIR) public Freedom of Information Act
(FOIA) records. The hosted DuckDB database supports analysis of court
workloads, case timelines and recorded outcomes without first rebuilding
the source files.

This release is built from the DOJ EOIR case-data archive dated
November 1, 2026 (ZIP Last-Modified 2026-11-02, retrieved 2026-12-20).
Tables describe different units: a case can have several proceedings,
hearings and applications. Choose that unit before counting records. The
documented plausible proceeding filing-date range is 1990-2026, with
incomplete early coverage; it is not a claim of a complete historical
census.

For outcome analysis, distinguish completed from pending proceedings and
inspect missing decision codes. Birth dates are redacted at source
(`cases.C_BIRTHDATE` is 100% NULL), and some dates require validity
checks: cap dates to 1950-2035 before computing durations. About 44% of
proceedings have no usable decision code once blanks are counted. Use the
prepared `v_proceedings_full` view to avoid duplicate decision-lookup
keys.
**175,777,707 rows across 97 tables.**

| Table | Description | Row Count | Column Count |
|---|---|---|---|
| `schedule` | Hearing schedule entries with calendar type and adjournments | 48,896,352 | 30 |
| `representatives` | Attorney representation records | 27,312,598 | 11 |
| `charges` | Individual charges per proceeding | 19,360,286 | 5 |
| `proceedings` | Proceedings: hearings, decisions, judges, charges | 16,977,771 | 38 |
| `applications` | Applications for relief (asylum, cancellation, etc.) | 16,550,333 | 6 |
| `cases` | Case-level demographics, custody, dates, attorney info | 12,917,132 | 39 |
| `custody_history` | Custody status change records | 10,338,874 | 5 |
| `motions` | Motions filed in proceedings | 9,323,788 | 43 |
| `juvenile_history` | Juvenile designation records | 3,189,164 | 6 |
| `case_identifiers` | Case ID cross-references | 2,712,741 | 3 |
| `lead_rider` | Lead/rider case relationships | 2,688,803 | 11 |
| `bonds` | Bond hearing records and amounts | 1,664,943 | 31 |
| `appeals` | Appeals to Board of Immigration Appeals | 1,599,713 | 17 |
| `appeal2` | Loaded from tblAppeal2.csv | 1,294,454 | 3 |
| `attorneys` | Attorney registry | 413,071 | 7 |
| `appeal_fed_courts` | Loaded from tblAppealFedCourts.csv | 184,372 | 4 |
| `case_priority_history` | Priority code changes | 151,293 | 5 |
| `three_mbr_referrals` | Loaded from tblThreeMbrReferrals.csv | 85,206 | 4 |
| `pro_bono` | Pro bono screening records | 68,736 | 65 |
| `lu_judge_base_city` | Loaded from tblLookupJudgeBaseCity.csv | 13,027 | 27 |
| `lu_insta` | Loaded from tblLookupINSTA.csv | 9,744 | 5 |
| `lu_inmate` | Loaded from tblLookupInmate.csv | 4,851 | 12 |
| `lu_inmate_housing` | Loaded from tblInmateHousing.csv | 4,752 | 7 |
| `lu_responsible_party` | Loaded from tblResponsibleParty.csv | 3,381 | 6 |
| `lu_judge` | Immigration judge codes | 1,881 | 18 |
| `lu_insaddress` | Loaded from tblLookUpINSAddress.csv | 1,470 | 10 |
| `lu_hearing_location` | Hearing location codes | 1,387 | 28 |
| `lu_insloc` | Loaded from tblLookupINSLOC.csv | 1,020 | 7 |
| `lu_bia` | Loaded from tblLookupBIA.csv | 906 | 9 |
| `lu_language` | Language codes | 747 | 6 |
| `lu_holidays` | Loaded from tblLookupHolidays.csv | 613 | 7 |
| `lu_notice` | Loaded from tblLookupNOTICE.csv | 598 | 7 |
| `lu_district_location` | Loaded from tblLookupDistrictLocation.csv | 290 | 6 |
| `lu_office_location` | Loaded from tblLookupOfficeLocation.csv | 266 | 6 |
| `lu_alien_nat` | Loaded from tblLookupAlienNat.csv | 256 | 7 |
| `lu_country` | Loaded from tblLookupCountry.csv | 254 | 6 |
| `lu_charges` | Charge codes and descriptions | 252 | 12 |
| `lu_nationality` | Nationality/country codes | 251 | 8 |
| `lu_appeal_issues` | Loaded from tblLookupAppealIssues.csv | 248 | 6 |
| `lu_biacluster` | Loaded from tblLookup_BIACluster.csv | 244 | 8 |
| `lu_court_decision` | Court decision codes (by case type) | 217 | 9 |
| `lu_bar_code_type` | Loaded from tblBarCodeType.csv | 141 | 7 |
| `lu_adjournment` | Adjournment reason codes | 124 | 8 |
| `lu_case_identifier` | Loaded from tblLookUpCaseIdentifier.csv | 122 | 6 |
| `lu_base_city` | Immigration court locations | 97 | 98 |
| `lu_in_tr_pr` | Loaded from tblLookupInTrPr.csv | 94 | 8 |
| `lu_insoffice` | Loaded from tblINSoffice.csv | 75 | 6 |
| `lu_motion_type` | Motion type codes | 72 | 22 |
| `lu_state` | U.S. state codes | 59 | 6 |
| `lu_bia_decision` | BIA decision codes | 55 | 6 |
| `lu_special_issue` | Loaded from tblLookupSpecialIssue.csv | 43 | 6 |
| `lu_application` | Application type codes | 40 | 15 |
| `lu_teams` | Loaded from tblTeams.csv | 37 | 6 |
| `lu_hold_reason` | Loaded from tblLookupHoldReason.csv | 37 | 6 |
| `lu_schedule_type` | Schedule type codes | 36 | 8 |
| `lu_callup_reasons` | Loaded from tblLookupCallup_Reasons.csv | 30 | 7 |
| `lu_cal_type` | Calendar type codes | 29 | 6 |
| `lu_dddecision_types` | Loaded from tblLookUpDDDecisionTypes.csv | 23 | 8 |
| `lu_panels` | Loaded from tblPanels.csv | 20 | 6 |
| `lu_appeal_type` | Loaded from tbllookupAppealType.csv | 19 | 7 |
| `lu_board_motions` | Loaded from tblLookupBoardMotions.csv | 18 | 10 |
| `lu_priority` | Loaded from tblLookupPriority.csv | 16 | 7 |
| `lu_br_deduct_codes` | Loaded from tbl_br_DeductCodes.csv | 15 | 3 |
| `lu_app_decision` | Application decision codes | 14 | 7 |
| `lu_intr_pr_lang` | Loaded from tblLookupIntrPrLang.csv | 14 | 6 |
| `lu_transcribers` | Loaded from tblLookupTranscribers.csv | 14 | 11 |
| `lu_case_type` | Case type codes | 13 | 7 |
| `lu_dec_code` | Loaded from tblDecCode.csv | 12 | 6 |
| `lu_filing_method_party` | Loaded from tblLookupFiling_Method_Party.csv | 10 | 6 |
| `lu_filed_by` | Loaded from tblLookupFiledBy.csv | 9 | 6 |
| `lu_comment_type_board` | Loaded from tblLookupCommentTypeBoard.csv | 9 | 6 |
| `lu_contact_change` | Loaded from tblLookupContactChange.csv | 9 | 6 |
| `lu_torture_conv_id` | Loaded from tblTortureConvID.csv | 8 | 6 |
| `lu_ins_clock_entry_status` | Loaded from tblLookup_INS_Clock_Entry_Status.csv | 8 | 6 |
| `lu_3_mbr_referred_reason` | Loaded from tblLookup3MbrReferredReason.csv | 7 | 5 |
| `lu_category` | Loaded from tbllookup_Category.csv | 7 | 6 |
| `lu_vote` | Loaded from tblLookupVote.csv | 7 | 6 |
| `lu_juvenile` | Loaded from tblLookup_Juvenile.csv | 6 | 5 |
| `lu_service_method` | Loaded from tblLookupService_Method.csv | 6 | 6 |
| `lu_case_priority` | Loaded from tblLookup_CasePriority.csv | 6 | 8 |
| `lu_fee_status` | Loaded from tblLookupFeeStatus.csv | 5 | 6 |
| `lu_consulted_with` | Loaded from tblLookupConsultedWith.csv | 5 | 6 |
| `lu_biadecision_type` | Loaded from tblLookupBIADecisionType.csv | 5 | 6 |
| `lu_in_tr_pr_agenda` | Loaded from tblLookupInTrPrAgenda.csv | 5 | 13 |
| `lu_fed_court_decision` | Loaded from tblLookupFedCourtDecision.csv | 4 | 6 |
| `lu_oaresponse` | Loaded from tblLookupOAResponse.csv | 4 | 6 |
| `lu_components` | Loaded from tblLookupComponents.csv | 4 | 6 |
| `lu_filing_method` | Loaded from tblLookupFiling_Method.csv | 4 | 6 |
| `lu_final_disposition` | Loaded from tblLookupFinalDisposition.csv | 4 | 6 |
| `lu_claimed_issue` | Loaded from tblLookupClaimedIssue.csv | 4 | 6 |
| `lu_custody_status` | Custody status codes | 3 | 7 |
| `lu_fee_type` | Loaded from tblLookupFeeType.csv | 3 | 7 |
| `lu_allegation_stmt` | Loaded from tblLookUpAllegationStmt.csv | 3 | 6 |
| `lu_region` | Loaded from tblLookupRegion.csv | 2 | 6 |
| `lu_sex` | Loaded from tblLookupSex.csv | 2 | 6 |
| `lu_in_tr_pr_lang_group` | Loaded from tblLookupInTrPrLangGroup.csv | 2 | 7 |
| `lu_fed_court_remand_to` | Loaded from tblLookupFedCourtRemandTo.csv | 2 | 6 |

## Query it remotely

```sql
INSTALL httpfs; LOAD httpfs;
ATTACH 'https://huggingface.co/datasets/Nason/eoir-database/resolve/d1327db288e40ca11736f0900c708c4ccb66210f/eoir.duckdb' AS eoir (READ_ONLY);

-- Recorded removal proceedings by court (proceeding records, not people)
SELECT court_name, COUNT(*) AS proceeding_records
FROM eoir.v_proceedings_full
WHERE CASE_TYPE = 'RMV'
GROUP BY court_name
ORDER BY proceeding_records DESC
LIMIT 10;
```

Or with the datapond clients: Python `pip install datapond`, R `install.packages("datapond")`.

This card is pinned to release revision `d1327db288e40ca11736f0900c708c4ccb66210f`: [`eoir.duckdb`](https://huggingface.co/datasets/Nason/eoir-database/resolve/d1327db288e40ca11736f0900c708c4ccb66210f/eoir.duckdb), [`DICTIONARY.md`](https://huggingface.co/datasets/Nason/eoir-database/resolve/d1327db288e40ca11736f0900c708c4ccb66210f/DICTIONARY.md), [`release-manifest.json`](https://huggingface.co/datasets/Nason/eoir-database/resolve/d1327db288e40ca11736f0900c708c4ccb66210f/release-manifest.json).

## Keys and joins

- **`IDNCASE`** — primary case identifier; links `cases`, `proceedings`, `representatives`, `schedule`, `bonds`.
- **`IDNPROCEEDING`** — proceeding identifier within a case; links `proceedings` to `charges`, `applications`, `schedule`.
- **`BASE_CITY_CODE`** — immigration court code; join to `lu_base_city`.
- **`IJ_CODE`** / **`JUDGE_CODE`** — judge code; join to `lu_judge`.
- **`NAT`** / **`NAT_CODE`** — nationality code; join to `lu_nationality`.
- **`DEC_CODE`** x **`CASE_TYPE`** — decision code (compound key); join to `lu_court_decision` (has duplicate keys — prefer `v_proceedings_full`).
- **`CHARGE`** — charge code; join to `lu_charges` on `strCode`.
- **`LANG`** — language code; join to `lu_language` on `strCode`.

Prepared views: `v_proceedings_full` (proceedings with decoded court,
judge, nationality and decision), `v_first_hearing` (one row per case with
first hearing date and timeline metrics), `v_case_summary` (one row per
case with demographics, representation and outcome). The `_metadata` and
`_columns` tables document every table and column.

## Source and license

[EOIR FOIA Library](https://www.justice.gov/eoir/foia-library-0) — updated
monthly by the Executive Office for Immigration Review (U.S. Department of
Justice). Underlying data: public domain (U.S. government work). Build
code: MIT. Full source code, build instructions, release evidence and
example analyses: [github.com/ian-nason/eoir-database](https://github.com/ian-nason/eoir-database).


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
