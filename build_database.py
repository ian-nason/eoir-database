#!/usr/bin/env python3
"""
EOIR Database Builder

Downloads the EOIR (Executive Office for Immigration Review) FOIA data dump,
cleans and type-casts the raw tab-delimited CSVs, and produces a queryable
DuckDB database with lookup tables and pre-built views.

Usage:
    uv run python build_database.py
    uv run python build_database.py --zip /path/to/EOIR_Case_Data.zip
    uv run python build_database.py --data-dir /path/to/extracted/
    uv run python build_database.py --tables cases proceedings charges
    uv run python build_database.py --output my_eoir.duckdb
"""

import argparse
import hashlib
import os
import re
import subprocess
import sys
import time
import zipfile
from datetime import datetime
from pathlib import Path
from typing import Optional

import duckdb
import json
import shutil
import requests
from tqdm import tqdm


def tune_session(con, db_path, memory_limit: str = "6GB", threads: int = 4) -> None:
    """Bound DuckDB so a build cannot exhaust the (10 GB) WSL VM.

    Override with DATAPOND_MEMORY_LIMIT / DATAPOND_THREADS. Spills go to
    <db>.tmp next to the output file.
    """
    con.execute(f"SET memory_limit = '{os.environ.get('DATAPOND_MEMORY_LIMIT', memory_limit)}'")
    con.execute(f"SET threads = {int(os.environ.get('DATAPOND_THREADS', threads))}")
    con.execute(f"SET temp_directory = '{Path(db_path).resolve()}.tmp'")
    con.execute("SET preserve_insertion_order = false")


# Tables that had to be loaded without type casting (should be empty).
FALLBACK_TABLES: list[str] = []
ALLOW_UNTYPED_FALLBACK = False

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

EOIR_ZIP_URL = "https://fileshare.eoir.justice.gov/EOIR%20Case%20Data.zip"
DEFAULT_OUTPUT = "eoir.duckdb"
DEFAULT_RAW_DIR = Path("data/raw")
ZIP_FILENAME = "EOIR_Case_Data.zip"

# DuckDB read_csv options — the ONLY reliable way to ingest these files.
# They are tab-delimited despite .csv extension, contain null bytes,
# malformed rows, and inconsistent quoting.
READ_CSV_OPTS = {
    "delim": "'\\t'",
    "header": "true",
    "null_padding": "true",
    "ignore_errors": "true",
    "quote": "''",  # empty string disables quote parsing
    "all_varchar": "true",
    "strict_mode": "false",
}

# ---------------------------------------------------------------------------
# File → table name mappings
# ---------------------------------------------------------------------------

# Core tables (Data/ directory)
CORE_FILE_MAP: dict[str, dict] = {
    "A_TblCase.csv": {
        "table": "cases",
        "description": "Case-level demographics, custody, dates, attorney info",
    },
    "B_TblProceeding.csv": {
        "table": "proceedings",
        "description": "Proceedings: hearings, decisions, judges, charges",
    },
    "B_TblProceedCharges.csv": {
        "table": "charges",
        "description": "Individual charges per proceeding",
    },
    "tbl_schedule.csv": {
        "table": "schedule",
        "description": "Hearing schedule entries with calendar type and adjournments",
    },
    "tbl_Court_Appln.csv": {
        "table": "applications",
        "description": "Applications for relief (asylum, cancellation, etc.)",
    },
    "D_TblAssociatedBond.csv": {
        "table": "bonds",
        "description": "Bond hearing records and amounts",
    },
    "tbl_RepsAssigned.csv": {
        "table": "representatives",
        "description": "Attorney representation records",
    },
    "tbl_Court_Motions.csv": {
        "table": "motions",
        "description": "Motions filed in proceedings",
    },
    "tblAppeal.csv": {
        "table": "appeals",
        "description": "Appeals to Board of Immigration Appeals",
    },
    "tbl_CustodyHistory.csv": {
        "table": "custody_history",
        "description": "Custody status change records",
    },
    "A_TblCaseIdentifier.csv": {
        "table": "case_identifiers",
        "description": "Case ID cross-references",
    },
    "tbl_JuvenileHistory.csv": {
        "table": "juvenile_history",
        "description": "Juvenile designation records",
    },
    "tbl_Lead_Rider.csv": {
        "table": "lead_rider",
        "description": "Lead/rider case relationships",
    },
    "tbl_CasePriorityHistory.csv": {
        "table": "case_priority_history",
        "description": "Priority code changes",
    },
    "tbl_EOIR_Attorney.csv": {
        "table": "attorneys",
        "description": "Attorney registry",
    },
    "tblAction.csv": {
        "table": "actions",
        "description": "Docket actions/events",
    },
    "tblProBono.csv": {
        "table": "pro_bono",
        "description": "Pro bono screening records",
    },
}

# Lookup tables (Lookup/ directory) — explicit name overrides
LOOKUP_FILE_MAP: dict[str, dict] = {
    "tblLookupNationality.csv": {
        "table": "lu_nationality",
        "description": "Nationality/country codes",
    },
    "tblLanguage.csv": {
        "table": "lu_language",
        "description": "Language codes",
    },
    "tblLookupBaseCity.csv": {
        "table": "lu_base_city",
        "description": "Immigration court locations",
    },
    "tblLookupHloc.csv": {
        "table": "lu_hearing_location",
        "description": "Hearing location codes",
    },
    "tblLookupJudge.csv": {
        "table": "lu_judge",
        "description": "Immigration judge codes",
    },
    "tbllookupCharges.csv": {
        "table": "lu_charges",
        "description": "Charge codes and descriptions",
    },
    "tblLookupCourtDecision.csv": {
        "table": "lu_court_decision",
        "description": "Court decision codes (by case type)",
    },
    "tblLookupCourtAppDecisions.csv": {
        "table": "lu_app_decision",
        "description": "Application decision codes",
    },
    "tbllookupCal_Type.csv": {
        "table": "lu_cal_type",
        "description": "Calendar type codes",
    },
    "tblAdjournmentcodes.csv": {
        "table": "lu_adjournment",
        "description": "Adjournment reason codes",
    },
    "tblLookUp_Appln.csv": {
        "table": "lu_application",
        "description": "Application type codes",
    },
    "tblLookupCustodyStatus.csv": {
        "table": "lu_custody_status",
        "description": "Custody status codes",
    },
    "tblLookupCaseType.csv": {
        "table": "lu_case_type",
        "description": "Case type codes",
    },
    "tblLookupMotionType.csv": {
        "table": "lu_motion_type",
        "description": "Motion type codes",
    },
    "tblLookupBIADecision.csv": {
        "table": "lu_bia_decision",
        "description": "BIA decision codes",
    },
    "tbllookupSchedule_Type.csv": {
        "table": "lu_schedule_type",
        "description": "Schedule type codes",
    },
    "tblLookupState.csv": {
        "table": "lu_state",
        "description": "U.S. state codes",
    },
}

# Build order for core tables: smallest → largest
CORE_BUILD_ORDER = [
    "case_identifiers",
    "juvenile_history",
    "lead_rider",
    "case_priority_history",
    "attorneys",
    "custody_history",
    "appeals",
    "pro_bono",
    "actions",
    "cases",
    "applications",
    "bonds",
    "motions",
    "charges",
    "proceedings",
    "representatives",
    "schedule",
]


# ---------------------------------------------------------------------------
# Type casting helpers
# ---------------------------------------------------------------------------

# Patterns for date columns
DATE_PATTERNS = [
    re.compile(r"_DATE$", re.IGNORECASE),
    re.compile(r"^DAT[A-Z]", re.IGNORECASE),
    re.compile(r"^DATE_", re.IGNORECASE),
]
DATE_EXACT = {
    "OSC_DATE", "INPUT_DATE", "HEARING_DATE", "COMP_DATE", "TRANS_IN_DATE",
    "VENUE_CHG_GRANTED", "DATE_APPEAL_DUE_STATUS", "DATE_DETAINED",
    "DATE_RELEASED", "C_BIRTHDATE", "DATE_OF_ENTRY", "E_28_DATE",
    "LATEST_HEARING", "UP_BOND_DATE", "C_RELEASE_DATE", "ADDRESS_CHANGEDON",
    "DETENTION_DATE", "APPL_RECD_DATE", "ADJ_DATE", "BOND_HEAR_REQ_DATE",
    "MOTION_RECD_DATE",
}

# Patterns for integer ID columns
INT_PATTERNS = [
    re.compile(r"^IDN", re.IGNORECASE),
]

# Exact integer columns
INT_EXACT: set[str] = set()

# Numeric / money columns
NUMERIC_EXACT = {"INITIAL_BOND", "NEW_BOND"}

# Boolean columns (stored as '0'/'1' in source)
BOOL_PATTERNS = [
    re.compile(r"^bln", re.IGNORECASE),
]
BOOL_EXACT = {
    "LPR", "AGGRAVATE_FELON", "CRIMINAL_FLAG",
}


def is_date_col(col: str) -> bool:
    col_upper = col.upper()
    if col_upper in DATE_EXACT:
        return True
    return any(p.search(col) for p in DATE_PATTERNS)


def is_int_col(col: str) -> bool:
    col_upper = col.upper()
    if col_upper in INT_EXACT:
        return True
    return any(p.search(col) for p in INT_PATTERNS)


def is_numeric_col(col: str) -> bool:
    return col.upper() in NUMERIC_EXACT


def is_bool_col(col: str) -> bool:
    col_upper = col.upper()
    if col_upper in BOOL_EXACT:
        return True
    return any(p.search(col) for p in BOOL_PATTERNS)


def cast_expression(col: str) -> str:
    """Return a SQL expression that casts a VARCHAR column to its proper type."""
    quoted = f'"{col}"'
    if is_int_col(col):
        return f'TRY_CAST({quoted} AS INTEGER) AS {quoted}'
    if is_date_col(col):
        return f'TRY_CAST({quoted} AS DATE) AS {quoted}'
    if is_numeric_col(col):
        return f'TRY_CAST({quoted} AS DOUBLE) AS {quoted}'
    if is_bool_col(col):
        return (
            f'CASE WHEN {quoted} = \'1\' THEN TRUE '
            f'WHEN {quoted} = \'0\' THEN FALSE '
            f'ELSE NULL END AS {quoted}'
        )
    # VARCHAR: normalize FOIA-export artifacts. The raw CSVs pad codes with
    # trailing spaces ('SP ' vs 'SP', '241a02Bi     ') and store literal NUL
    # bytes as values; untreated, these become distinct categories and
    # silently break every lookup join (July 2026 audit).
    return (
        f"NULLIF(TRIM(REPLACE({quoted}, chr(0), '')), '') AS {quoted}"
    )


# ---------------------------------------------------------------------------
# CSV reading helper
# ---------------------------------------------------------------------------

def read_csv_sql(filepath: str | Path) -> str:
    """Build a DuckDB read_csv() expression with the standard options."""
    # Use forward slashes — DuckDB handles them on all platforms and it avoids
    # the Windows backslash being mis-parsed in the SQL string.
    filepath = str(filepath).replace("\\", "/").replace("'", "''")
    opts = ", ".join(f"{k}={v}" for k, v in READ_CSV_OPTS.items())
    return f"read_csv('{filepath}', {opts})"


def get_columns(con: duckdb.DuckDBPyConnection, filepath: str | Path) -> list[str]:
    """Get column names from a CSV file without loading all data."""
    sql = f"SELECT * FROM {read_csv_sql(filepath)} LIMIT 0"
    return [desc[0] for desc in con.execute(sql).description]


def build_typed_select(columns: list[str]) -> str:
    """Build a SELECT clause that applies type casts to all columns."""
    exprs = [cast_expression(col) for col in columns]
    return ", ".join(exprs)


# ---------------------------------------------------------------------------
# Download & extraction
# ---------------------------------------------------------------------------

def _remote_identity(url: str) -> dict:
    """ETag / Last-Modified / Content-Length of the remote file (HEAD); {} on failure."""
    try:
        r = requests.head(url, timeout=60, allow_redirects=True)
        r.raise_for_status()
    except requests.RequestException:
        return {}
    h = r.headers
    out = {}
    if h.get("etag"):
        out["etag"] = h["etag"].strip('"').replace("W/", "")
    if h.get("last-modified"):
        out["last_modified"] = h["last-modified"]
    if h.get("content-length"):
        out["size"] = int(h["content-length"])
    return out


def _zip_meta_path(dest: Path) -> Path:
    return dest.with_name(dest.name + ".meta.json")


def zip_is_current(dest: Path) -> bool:
    """True when the cached zip matches the remote file's identity recorded at download time.
    A cached zip with no record, or one the server now reports differently, is stale."""
    if not dest.exists():
        return False
    try:
        local = json.loads(_zip_meta_path(dest).read_text())
    except (OSError, ValueError):
        return False
    remote = _remote_identity(EOIR_ZIP_URL)
    for key in ("etag", "last_modified", "size"):
        if local.get(key) and remote.get(key):
            return local[key] == remote[key]
    return False


def download_zip(dest_dir: Path, extract_dir: Path | None = None) -> Path:
    """Download the EOIR zip unless the cached copy still matches the remote file.

    Refresh vs resume: the cached zip is reused only when its recorded ETag /
    Last-Modified / size equals what the server reports now (DATAPOND_REFRESH=skip
    forces reuse of whatever is on disk, e.g. offline). A fresh download replaces the
    zip atomically and removes the previously extracted Data/ and Lookup/ directories
    so the build cannot mix an old extraction with a new zip.
    """
    dest_dir.mkdir(parents=True, exist_ok=True)
    dest = dest_dir / ZIP_FILENAME
    size_gb = dest.stat().st_size / (1024**3) if dest.exists() else 0

    if dest.exists() and (os.environ.get("DATAPOND_REFRESH") == "skip" or zip_is_current(dest)):
        print(f"  Zip already exists and matches the source: {dest} ({size_gb:.1f} GB), skipping download")
        return dest
    if dest.exists():
        print(f"  Cached zip ({size_gb:.1f} GB) differs from the source or has no download record; re-downloading")

    print(f"  Downloading from {EOIR_ZIP_URL}")
    print("  (This is ~4 GB, may take a while)")

    part = dest.with_name(dest.name + ".part")
    with requests.get(EOIR_ZIP_URL, stream=True, timeout=60) as resp:
        resp.raise_for_status()
        total = int(resp.headers.get("content-length", 0))
        identity = {"url": EOIR_ZIP_URL}
        if resp.headers.get("etag"):
            identity["etag"] = resp.headers["etag"].strip('"').replace("W/", "")
        if resp.headers.get("last-modified"):
            identity["last_modified"] = resp.headers["last-modified"]
        received = 0
        with open(part, "wb") as f, tqdm(
            total=total, unit="B", unit_scale=True, desc="  Downloading"
        ) as pbar:
            for chunk in resp.iter_content(chunk_size=1024 * 1024):
                f.write(chunk)
                received += len(chunk)
                pbar.update(len(chunk))
    if total and received != total:
        part.unlink(missing_ok=True)
        raise IOError(f"truncated download: {received}/{total} bytes")
    identity["size"] = received
    os.replace(part, dest)
    _zip_meta_path(dest).write_text(json.dumps(identity, indent=1))

    # a new zip invalidates any earlier extraction next to it
    for sub in ("Data", "Lookup"):
        old = find_subdir(extract_dir or dest_dir, sub)
        if old:
            print(f"  Removing previously extracted {old}")
            shutil.rmtree(old, ignore_errors=True)

    size_gb = dest.stat().st_size / (1024**3)
    print(f"  Downloaded {size_gb:.1f} GB to {dest}")
    return dest


EXTRACTION_MANIFEST_NAME = ".extraction_manifest.json"


def _extraction_manifest_path(dest_dir: Path) -> Path:
    return dest_dir / EXTRACTION_MANIFEST_NAME


def zip_identity(zip_path: Path) -> dict:
    """Content identity of an archive: SHA-256 of its bytes plus its size."""
    h = hashlib.sha256()
    size = 0
    with open(zip_path, "rb") as f:
        while chunk := f.read(8 * 1024 * 1024):
            h.update(chunk)
            size += len(chunk)
    return {"sha256": h.hexdigest(), "size": size}


def validate_member_name(name: str) -> None:
    """Reject zip member names that could escape the extraction directory."""
    norm = name.replace("\\", "/")
    if norm.startswith("/") or re.match(r"^[A-Za-z]:", norm):
        raise ValueError(f"zip member has an absolute path: {name!r}")
    if ".." in norm.split("/"):
        raise ValueError(f"zip member has a path-traversal component: {name!r}")
    if "\x00" in norm:
        raise ValueError(f"zip member name contains a NUL byte: {name!r}")


def _zip_member_records(zip_path: Path) -> Optional[list[dict]]:
    """Member name/size/CRC records from the zip's central directory.

    Returns None when the central directory cannot be read (the EOIR zip
    sometimes trips Python's zipfile; the unzip fallback handles those).
    Raises ValueError on unsafe member names — that is never recoverable.
    """
    try:
        with zipfile.ZipFile(zip_path, "r") as zf:
            infos = zf.infolist()
    except Exception as e:
        print(f"  Could not read zip central directory via zipfile ({e})")
        return None
    for info in infos:
        validate_member_name(info.filename)
    return [
        {"name": i.filename, "size": i.file_size, "crc": i.CRC}
        for i in infos
    ]


def extraction_is_current(dest_dir: Path, identity: dict) -> bool:
    """True only when a complete extraction of exactly this archive exists.

    Requires the manifest written at the end of a successful extraction to
    match the archive's SHA-256 and size, and every recorded member to still
    exist on disk with its recorded size. A missing or unreadable manifest
    (e.g. an interrupted previous run) or any mismatch means no reuse.
    """
    try:
        manifest = json.loads(_extraction_manifest_path(dest_dir).read_text())
    except (OSError, ValueError):
        return False
    if manifest.get("zip_sha256") != identity["sha256"]:
        return False
    if manifest.get("zip_size") != identity["size"]:
        return False
    members = manifest.get("members")
    if members is None:
        # Extraction happened via the unzip fallback without a readable
        # central directory; require the expected tree to be present.
        return bool(find_subdir(dest_dir, "Data") and find_subdir(dest_dir, "Lookup"))
    for m in members:
        if m["name"].endswith("/"):
            continue
        p = dest_dir / m["name"]
        if not p.is_file() or p.stat().st_size != m["size"]:
            return False
    return True


def _clear_previous_extraction(dest_dir: Path) -> None:
    """Remove any earlier extraction so old and new editions cannot mix."""
    _extraction_manifest_path(dest_dir).unlink(missing_ok=True)
    for sub in ("Data", "Lookup"):
        old = find_subdir(dest_dir, sub)
        if old:
            print(f"  Removing stale extraction: {old}")
            shutil.rmtree(old, ignore_errors=True)


def extract_zip(zip_path: Path, dest_dir: Path) -> Path:
    """
    Extract the EOIR zip file, binding the extraction to the archive identity.

    An existing extraction is reused only when the manifest written by a
    previous successful run records exactly this archive's SHA-256/size and
    all recorded members are present (see extraction_is_current). Otherwise
    the old extraction is removed and the archive is extracted fresh; the
    manifest is written last, atomically, so an interrupted run never looks
    complete. A different zip therefore never silently reuses an older
    extraction (the December 2026 stale-input fix).

    The EOIR zip doesn't extract properly with some tools. Try Python's
    zipfile first, fall back to subprocess unzip.
    """
    dest_dir.mkdir(parents=True, exist_ok=True)

    identity = zip_identity(zip_path)
    if extraction_is_current(dest_dir, identity):
        print(
            f"  Already extracted in {dest_dir} "
            f"(manifest matches {zip_path.name}, sha256 {identity['sha256'][:12]}…)"
        )
        return dest_dir

    # Anything already there is from another archive or an incomplete run.
    _clear_previous_extraction(dest_dir)

    print(f"  Extracting {zip_path.name} to {dest_dir}")
    print("  (This may take several minutes for ~15-20 GB of data)")

    # Read + validate member names up front (raises on absolute/'..' paths).
    member_records = _zip_member_records(zip_path)

    extracted_via_zipfile = False
    if member_records is not None:
        try:
            with zipfile.ZipFile(zip_path, "r") as zf:
                members = zf.namelist()
                for member in tqdm(members, desc="  Extracting", unit="files"):
                    zf.extract(member, dest_dir)
            print(f"  Extracted {len(members)} files via zipfile")
            extracted_via_zipfile = True
        except Exception as e:
            print(f"  Python zipfile failed ({e}), falling back to unzip command")

    if not extracted_via_zipfile:
        result = subprocess.run(
            ["unzip", "-o", str(zip_path), "-d", str(dest_dir)],
            capture_output=True,
            text=True,
        )
        if result.returncode != 0:
            print(f"  unzip stderr: {result.stderr[:500]}")
            raise RuntimeError(f"Failed to extract zip: {result.stderr[:200]}")
        print("  Extracted via unzip command")

    # Completion marker, written last and atomically: temp file + os.replace.
    manifest = {
        "zip_name": zip_path.name,
        "zip_sha256": identity["sha256"],
        "zip_size": identity["size"],
        "members": member_records,
        "extracted_at": datetime.now().isoformat(),
    }
    manifest_path = _extraction_manifest_path(dest_dir)
    tmp = manifest_path.with_name(manifest_path.name + ".tmp")
    tmp.write_text(json.dumps(manifest, indent=1))
    os.replace(tmp, manifest_path)

    return dest_dir


def find_subdir(base: Path, name: str) -> Optional[Path]:
    """Find a subdirectory by name (case-insensitive), searching up to two levels deep.

    The EOIR zip sometimes nests files under "EOIR Case Data" instead of "Data",
    so we also accept directories whose name ends with the target (after splitting
    on spaces), e.g. "EOIR Case Data" matches a search for "Data".
    """
    name_lower = name.lower()

    def _matches(dirname: str) -> bool:
        dl = dirname.lower()
        if dl == name_lower:
            return True
        # Accept "EOIR Case Data" when searching for "Data"
        parts = dl.split()
        return len(parts) > 1 and parts[-1] == name_lower

    # Exact matches first, then suffix matches; prefer deeper nesting
    for exact in (True, False):
        for item in base.iterdir():
            if not item.is_dir():
                continue
            if exact and item.name.lower() == name_lower:
                return item
            # Search one level deeper
            for child in item.iterdir():
                if not child.is_dir():
                    continue
                if exact and child.name.lower() == name_lower:
                    return child
                if not exact and _matches(child.name):
                    return child
        # Check top-level suffix matches only after exhausting deeper exact+suffix
        if not exact:
            for item in base.iterdir():
                if item.is_dir() and _matches(item.name):
                    return item

    return None


# ---------------------------------------------------------------------------
# Table building
# ---------------------------------------------------------------------------

def discover_files(base_dir: Path) -> tuple[dict[str, Path], dict[str, Path]]:
    """
    Discover CSV files in Data/ and Lookup/ directories.

    Returns:
        (core_files, lookup_files) — dicts of table_name → file_path
    """
    data_dir = find_subdir(base_dir, "Data")
    lookup_dir = find_subdir(base_dir, "Lookup")

    if not data_dir:
        raise FileNotFoundError(
            f"Could not find 'Data' directory under {base_dir}. "
            "Check that the zip extracted correctly."
        )
    if not lookup_dir:
        raise FileNotFoundError(
            f"Could not find 'Lookup' directory under {base_dir}. "
            "Check that the zip extracted correctly."
        )

    # Build reverse map: lowercase filename → info
    core_by_filename = {k.lower(): v for k, v in CORE_FILE_MAP.items()}
    lookup_by_filename = {k.lower(): v for k, v in LOOKUP_FILE_MAP.items()}

    core_files: dict[str, Path] = {}
    for f in sorted(data_dir.iterdir()):
        if not f.is_file() or not f.name.lower().endswith(".csv"):
            continue
        info = core_by_filename.get(f.name.lower())
        if info:
            core_files[info["table"]] = f
        else:
            # Derive table name from filename
            table_name = derive_table_name(f.name)
            core_files[table_name] = f

    lookup_files: dict[str, Path] = {}
    for f in sorted(lookup_dir.iterdir()):
        if not f.is_file() or not f.name.lower().endswith(".csv"):
            continue
        info = lookup_by_filename.get(f.name.lower())
        if info:
            lookup_files[info["table"]] = f
        else:
            table_name = derive_table_name(f.name, prefix="lu_")
            lookup_files[table_name] = f

    return core_files, lookup_files


def derive_table_name(filename: str, prefix: str = "") -> str:
    """Derive a clean table name from a filename."""
    name = Path(filename).stem
    # Strip common prefixes
    for strip in ["tblLookup", "tblLookUp", "tbllookup", "tbl_", "tbl", "A_Tbl", "B_Tbl", "D_Tbl"]:
        if name.startswith(strip):
            name = name[len(strip):]
            break
    # Convert CamelCase to snake_case
    name = re.sub(r"(?<=[a-z0-9])(?=[A-Z])", "_", name)
    name = re.sub(r"[^a-zA-Z0-9]", "_", name)
    name = re.sub(r"_+", "_", name).strip("_").lower()
    if prefix and not name.startswith(prefix):
        name = prefix + name
    return name


def get_table_description(table_name: str, source_file: str) -> str:
    """Get a human description for a table."""
    # Check core map
    for info in CORE_FILE_MAP.values():
        if info["table"] == table_name:
            return info["description"]
    # Check lookup map
    for info in LOOKUP_FILE_MAP.values():
        if info["table"] == table_name:
            return info["description"]
    return f"Loaded from {source_file}"


def build_table(
    con: duckdb.DuckDBPyConnection,
    table_name: str,
    filepath: Path,
) -> int:
    """
    Load a CSV file into a DuckDB table with type casting.

    Returns the row count.
    """
    try:
        columns = get_columns(con, filepath)
    except Exception as e:
        print(f"    WARNING: Could not read columns from {filepath.name}: {e}")
        return 0

    typed_select = build_typed_select(columns)

    sql = (
        f"CREATE OR REPLACE TABLE {table_name} AS "
        f"SELECT {typed_select} FROM {read_csv_sql(filepath)}"
    )

    try:
        con.execute(sql)
        row_count = con.execute(f"SELECT COUNT(*) FROM {table_name}").fetchone()[0]
        return row_count
    except Exception as e:
        print(f"    WARNING: Failed to build table {table_name}: {e}")
        if not ALLOW_UNTYPED_FALLBACK:
            # An untyped load skips the VARCHAR normalization (trailing spaces,
            # NUL bytes) that the July 2026 audit found breaks lookup joins, so
            # it must never happen silently. Re-run with
            # --allow-untyped-fallback to accept it for a specific table.
            raise RuntimeError(
                f"typed load failed for {table_name}: {e} "
                f"(use --allow-untyped-fallback to load it untyped)"
            ) from e
        # Explicitly allowed: load untyped, but record it so sanity checks flag it.
        try:
            fallback_sql = (
                f"CREATE OR REPLACE TABLE {table_name} AS "
                f"SELECT * FROM {read_csv_sql(filepath)}"
            )
            con.execute(fallback_sql)
            row_count = con.execute(f"SELECT COUNT(*) FROM {table_name}").fetchone()[0]
            FALLBACK_TABLES.append(table_name)
            print(f"    Loaded {table_name} WITHOUT type casting (fallback) -- values are not normalized")
            return row_count
        except Exception as e2:
            print(f"    ERROR: Could not load {table_name} at all: {e2}")
            return 0


# ---------------------------------------------------------------------------
# Views
# ---------------------------------------------------------------------------

VIEWS = {
    "v_proceedings_full": """
        CREATE OR REPLACE VIEW v_proceedings_full AS
        SELECT
            p.*,
            bc.BASE_CITY_NAME AS court_name,
            j.JUDGE_NAME AS judge_name,
            n.NAT_NAME AS nationality_name,
            n.NAT_COUNTRY_NAME AS country_name,
            d.strDecDescription AS decision_description
        FROM proceedings p
        LEFT JOIN lu_base_city bc ON p.BASE_CITY_CODE = bc.BASE_CITY_CODE
        LEFT JOIN lu_judge j ON p.IJ_CODE = j.JUDGE_CODE
        LEFT JOIN lu_nationality n ON p.NAT = n.NAT_CODE
        LEFT JOIN (
            SELECT DISTINCT ON (strDecCode, strCaseType)
                strDecCode, strCaseType, strDecDescription
            FROM lu_court_decision
            ORDER BY strDecCode, strCaseType, blnActive DESC NULLS LAST
        ) d ON p.DEC_CODE = d.strDecCode AND p.CASE_TYPE = d.strCaseType
    """,
    "v_first_hearing": """
        CREATE OR REPLACE VIEW v_first_hearing AS
        WITH ranked AS (
            SELECT
                IDNCASE, IDNPROCEEDING, BASE_CITY_CODE, CUSTODY, CASE_TYPE,
                OSC_DATE, HEARING_DATE, DATE_DETAINED,
                ROW_NUMBER() OVER (
                    PARTITION BY IDNCASE ORDER BY HEARING_DATE
                ) AS rn
            FROM proceedings
            WHERE HEARING_DATE IS NOT NULL
              AND OSC_DATE IS NOT NULL
              AND HEARING_DATE >= OSC_DATE
        )
        SELECT
            IDNCASE, IDNPROCEEDING, BASE_CITY_CODE, CUSTODY, CASE_TYPE,
            OSC_DATE, HEARING_DATE AS first_hearing_date, DATE_DETAINED,
            DATEDIFF('day', OSC_DATE, HEARING_DATE) AS days_osc_to_hearing,
            DATEDIFF('day', DATE_DETAINED, HEARING_DATE)
                AS days_detained_to_hearing,
            DATEDIFF('day', DATE_DETAINED, OSC_DATE) AS days_detained_to_osc
        FROM ranked
        WHERE rn = 1
    """,
    "v_case_summary": """
        CREATE OR REPLACE VIEW v_case_summary AS
        SELECT
            c.IDNCASE,
            c.NAT,
            n.NAT_COUNTRY_NAME AS country,
            c.LANG,
            c.SEX,
            c.CUSTODY,
            c.CASE_TYPE,
            c.LPR,
            c.DATE_OF_ENTRY,
            c.C_BIRTHDATE,
            c.DATE_DETAINED,
            c.DATE_RELEASED,
            c.DETENTION_FACILITY_TYPE,
            fh.first_hearing_date,
            fh.OSC_DATE,
            fh.days_osc_to_hearing,
            fh.days_detained_to_hearing,
            fh.BASE_CITY_CODE
        FROM cases c
        LEFT JOIN lu_nationality n ON c.NAT = n.NAT_CODE
        LEFT JOIN v_first_hearing fh ON c.IDNCASE = fh.IDNCASE
    """,
}

# Which tables each view depends on
VIEW_DEPS = {
    "v_proceedings_full": {"proceedings", "lu_base_city", "lu_judge", "lu_nationality", "lu_court_decision"},
    "v_first_hearing": {"proceedings"},
    "v_case_summary": {"cases", "lu_nationality", "v_first_hearing"},
}


def create_views(con: duckdb.DuckDBPyConnection, built_tables: set[str]) -> list[str]:
    """Create views, skipping any whose dependencies are missing."""
    created = []
    # v_first_hearing must be created before v_case_summary
    view_order = ["v_proceedings_full", "v_first_hearing", "v_case_summary"]

    for view_name in view_order:
        deps = VIEW_DEPS[view_name]
        # Views can depend on other views we just created
        available = built_tables | set(created)
        missing = deps - available
        if missing:
            print(f"  Skipping {view_name} — missing tables: {missing}")
            continue

        try:
            con.execute(VIEWS[view_name])
            created.append(view_name)
            print(f"  Created view: {view_name}")
        except Exception as e:
            print(f"  WARNING: Could not create {view_name}: {e}")

    return created


# ---------------------------------------------------------------------------
# Metadata
# ---------------------------------------------------------------------------

def build_metadata(
    con: duckdb.DuckDBPyConnection,
    table_sources: dict[str, str],
    lookup_tables: set[str],
):
    """Create and populate the _metadata table."""
    con.execute("""
        CREATE OR REPLACE TABLE _metadata (
            table_name VARCHAR,
            source_file VARCHAR,
            description VARCHAR,
            row_count BIGINT,
            column_count INTEGER,
            is_lookup BOOLEAN,
            built_at TIMESTAMP
        )
    """)

    now = datetime.now().isoformat()

    for table_name, source_file in sorted(table_sources.items()):
        try:
            row_count = con.execute(
                f"SELECT COUNT(*) FROM {table_name}"
            ).fetchone()[0]
            col_count = len(con.execute(
                f"SELECT * FROM {table_name} LIMIT 0"
            ).description)
        except Exception:
            continue

        desc = get_table_description(table_name, source_file)
        is_lookup = table_name in lookup_tables

        con.execute(
            "INSERT INTO _metadata VALUES (?, ?, ?, ?, ?, ?, ?)",
            [table_name, source_file, desc, row_count, col_count, is_lookup, now],
        )


# ---------------------------------------------------------------------------
# Sanity checks
# ---------------------------------------------------------------------------

def run_sanity_checks(con: duckdb.DuckDBPyConnection, db_path: Path):
    """Run and print sanity checks after building."""
    print("\n" + "=" * 60)
    print("SANITY CHECKS")
    print("=" * 60)

    # Total tables
    tables = con.execute(
        "SELECT table_name FROM information_schema.tables "
        "WHERE table_schema = 'main' AND table_type = 'BASE TABLE'"
    ).fetchall()
    print(f"\n  Tables created: {len(tables)}")

    # Total views
    views = con.execute(
        "SELECT table_name FROM information_schema.tables "
        "WHERE table_schema = 'main' AND table_type = 'VIEW'"
    ).fetchall()
    print(f"  Views created:  {len(views)}")

    # Total rows from metadata
    try:
        total_rows = con.execute(
            "SELECT SUM(row_count) FROM _metadata"
        ).fetchone()[0]
        print(f"  Total rows:     {total_rows:,}")
    except Exception:
        pass

    # Proceedings by year (last 5 years)
    try:
        print("\n  Proceedings by year (last 5):")
        rows = con.execute("""
            SELECT EXTRACT(YEAR FROM OSC_DATE) AS year, COUNT(*) AS cnt
            FROM proceedings
            WHERE OSC_DATE IS NOT NULL
              AND EXTRACT(YEAR FROM OSC_DATE) >= EXTRACT(YEAR FROM CURRENT_DATE) - 5
            GROUP BY 1
            ORDER BY 1 DESC
            LIMIT 5
        """).fetchall()
        for year, cnt in rows:
            print(f"    {int(year)}: {cnt:>10,}")
    except Exception as e:
        print(f"    (skipped — {e})")

    # Top 5 courts
    try:
        print("\n  Top 5 courts by case volume:")
        rows = con.execute("""
            SELECT
                p.BASE_CITY_CODE,
                COALESCE(bc.BASE_CITY_NAME, p.BASE_CITY_CODE) AS court,
                COUNT(*) AS cnt
            FROM proceedings p
            LEFT JOIN lu_base_city bc ON p.BASE_CITY_CODE = bc.BASE_CITY_CODE
            GROUP BY 1, 2
            ORDER BY 3 DESC
            LIMIT 5
        """).fetchall()
        for _, court, cnt in rows:
            print(f"    {court:<30s} {cnt:>10,}")
    except Exception as e:
        print(f"    (skipped — {e})")

    # Database file size
    size_mb = db_path.stat().st_size / (1024**2)
    print(f"\n  Database size:  {size_mb:,.0f} MB ({size_mb / 1024:.1f} GB)")

    # ---- Regression guards from the July 2026 audit (audit/2026-07) ----
    # These must hold on every rebuild; they return a failure count so main()
    # can exit non-zero instead of publishing a broken file.
    print("\n  Audit regression checks:")
    failures = 0

    def check(name, ok, detail=""):
        nonlocal failures
        print(f"    [{'PASS' if ok else 'FAIL'}] {name}" + (f"  ({detail})" if detail else ""))
        if not ok:
            failures += 1

    try:
        cov = con.execute("""
            SELECT COUNT(*) FILTER (WHERE l.strCode IS NOT NULL) * 100.0 / COUNT(*)
            FROM charges c LEFT JOIN lu_charges l ON c.CHARGE = l.strCode
            WHERE c.CHARGE IS NOT NULL
        """).fetchone()[0]
        check("charge lookup coverage >= 99.9%", cov is not None and cov >= 99.9, f"{cov:.2f}%")
    except Exception as e:
        check("charge lookup coverage >= 99.9%", False, str(e)[:80])
    try:
        cov = con.execute("""
            SELECT COUNT(*) FILTER (WHERE l.strCode IS NOT NULL) * 100.0 / COUNT(*)
            FROM cases c LEFT JOIN lu_language l ON c.LANG = l.strCode
            WHERE c.LANG IS NOT NULL
        """).fetchone()[0]
        check("cases.LANG lookup coverage >= 99%", cov is not None and cov >= 99.0, f"{cov:.2f}%")
    except Exception as e:
        check("cases.LANG lookup coverage >= 99%", False, str(e)[:80])
    try:
        n = con.execute(
            "SELECT COUNT(*) FROM proceedings WHERE strpos(DEC_CODE, chr(0)) > 0"
        ).fetchone()[0]
        check("no NUL bytes in proceedings.DEC_CODE", n == 0, f"{n} rows")
    except Exception as e:
        check("no NUL bytes in proceedings.DEC_CODE", False, str(e)[:80])
    try:
        n = con.execute(
            "SELECT COUNT(*) FROM charges WHERE CHARGE <> TRIM(CHARGE)"
        ).fetchone()[0]
        check("no padded values in charges.CHARGE", n == 0, f"{n} rows")
    except Exception as e:
        check("no padded values in charges.CHARGE", False, str(e)[:80])
    check("no tables loaded without type casting", not FALLBACK_TABLES, ", ".join(FALLBACK_TABLES))
    for tbl in ("cases", "proceedings", "charges", "schedule"):
        try:
            n = con.execute(f"SELECT COUNT(*) FROM {tbl}").fetchone()[0]
            check(f"{tbl} is non-empty", n > 0, f"{n:,} rows")
        except Exception as e:
            check(f"{tbl} is non-empty", False, str(e)[:80])

    print(f"\n  Audit checks: {failures} failure(s)")
    return failures


# ---------------------------------------------------------------------------
# Data dictionary
# ---------------------------------------------------------------------------

def build_columns_table(con):
    """Build the _columns data dictionary table."""
    con.execute("DROP TABLE IF EXISTS _columns")

    # Base columns from information_schema
    con.execute("""
        CREATE TABLE _columns AS
        SELECT
            c.table_name,
            c.column_name,
            c.data_type,
            m.source_file
        FROM information_schema.columns c
        LEFT JOIN _metadata m ON m.table_name = c.table_name
        WHERE c.table_schema = 'main'
          AND c.table_name NOT IN ('_metadata', '_columns')
    """)

    # Add enrichment columns
    con.execute("ALTER TABLE _columns ADD COLUMN example_value VARCHAR")
    con.execute("ALTER TABLE _columns ADD COLUMN join_hint VARCHAR")
    con.execute("ALTER TABLE _columns ADD COLUMN null_pct DOUBLE")

    # Known join hints for EOIR
    join_hints = {
        "IDNCASE": "Primary case ID, joins across all core tables",
        "IDNPROCEEDING": "Proceeding ID, joins proceedings to charges, schedule, motions",
        "NAT": "Joins to lu_nationality.NAT_CODE",
        "LANG": "Joins to lu_language.LANG_CODE",
        "BASE_CITY_CODE": "Joins to lu_base_city.BASE_CITY_CODE",
        "IJ_CODE": "Joins to lu_judge.JUDGE_CODE",
        "HEARING_LOC_CODE": "Joins to lu_hearing_location.LOC_CODE",
        "ADJ_RSN": "Joins to lu_adjournment.ADJ_RSN_CODE",
        "CHARGE_CODE": "Joins to lu_charges.CHARGE_CODE",
        "DEC_CODE": "Joins to lu_court_decision.COURT_DEC_CODE",
        "APPL_CODE": "Joins to lu_application.APPL_CODE",
        "APPL_DEC_CODE": "Joins to lu_app_decision.APP_DEC_CODE",
        "CUSTODY": "Joins to lu_custody_status.CUSTODY_CODE",
        "CASE_TYPE": "Joins to lu_case_type.CASE_TYPE_CODE",
        "CAL_TYPE": "Joins to lu_cal_type.CAL_TYPE_CODE",
        "MOTION_TYPE": "Joins to lu_motion_type.MOTION_TYPE_CODE",
        "BIA_DEC_CODE": "Joins to lu_bia_decision.BIA_DEC_CODE",
        "SCHED_TYPE": "Joins to lu_schedule_type.SCHED_TYPE_CODE",
    }

    for col, hint in join_hints.items():
        con.execute(
            "UPDATE _columns SET join_hint = ? WHERE column_name = ?",
            [hint, col],
        )

    # Populate example_value and null_pct for each column
    rows = con.execute(
        "SELECT table_name, column_name FROM _columns"
    ).fetchall()

    for table_name, column_name in rows:
        # Example value
        try:
            result = con.execute(
                f'SELECT CAST("{column_name}" AS VARCHAR) '
                f'FROM "{table_name}" '
                f'WHERE "{column_name}" IS NOT NULL LIMIT 1'
            ).fetchone()
            if result:
                val = result[0]
                if len(val) > 80:
                    val = val[:77] + "..."
                con.execute(
                    "UPDATE _columns SET example_value = ? "
                    "WHERE table_name = ? AND column_name = ?",
                    [val, table_name, column_name],
                )
        except Exception:
            pass

        # Null percentage
        try:
            result = con.execute(
                f'SELECT ROUND(100.0 * COUNT(*) FILTER (WHERE "{column_name}" IS NULL) '
                f'/ COUNT(*), 1) FROM "{table_name}"'
            ).fetchone()
            if result and result[0] is not None:
                con.execute(
                    "UPDATE _columns SET null_pct = ? "
                    "WHERE table_name = ? AND column_name = ?",
                    [result[0], table_name, column_name],
                )
        except Exception:
            pass


def export_dictionary(con, output_path):
    """Export _columns and _metadata as a readable DICTIONARY.md file."""
    lines = []
    lines.append("# Data Dictionary")
    lines.append("")
    lines.append("Source: [EOIR FOIA Library](https://www.justice.gov/eoir/foia-library-0)")
    lines.append("")

    tables = con.execute(
        "SELECT DISTINCT table_name FROM _columns ORDER BY table_name"
    ).fetchall()

    for (table_name,) in tables:
        # Get row count and source file from _metadata
        meta = con.execute(
            "SELECT row_count, source_file, description FROM _metadata WHERE table_name = ?",
            [table_name],
        ).fetchone()

        lines.append(f"## {table_name}")
        lines.append("")
        if meta:
            row_count, source_file, description = meta
            if description:
                lines.append(f"{description}")
                lines.append("")
            if source_file:
                lines.append(f"Source file: `{source_file}`")
            if row_count:
                lines.append(f"Rows: {row_count:,}")
            lines.append("")

        lines.append("| Column | Type | Nulls | Example | Join |")
        lines.append("|--------|------|-------|---------|------|")

        cols = con.execute(
            "SELECT column_name, data_type, null_pct, example_value, join_hint "
            "FROM _columns WHERE table_name = ? ORDER BY rowid",
            [table_name],
        ).fetchall()

        for col_name, dtype, null_pct, example, join_hint in cols:
            null_str = f"{null_pct:.1f}%" if null_pct is not None else ""
            example_str = example if example else ""
            # Escape pipe characters in examples
            example_str = example_str.replace("|", "\\|")
            join_str = join_hint if join_hint else ""
            lines.append(f"| {col_name} | {dtype} | {null_str} | {example_str} | {join_str} |")

        lines.append("")

    with open(output_path, "w") as f:
        f.write("\n".join(lines))
    print(f"  Exported to {output_path}")


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser(
        description="Build a DuckDB database from the EOIR FOIA data dump."
    )
    parser.add_argument(
        "--zip",
        type=Path,
        help="Path to an already-downloaded EOIR zip file",
    )
    parser.add_argument(
        "--data-dir",
        type=Path,
        help="Path to already-extracted EOIR data directory",
    )
    parser.add_argument(
        "--tables",
        nargs="+",
        help="Build only specific tables (by table name)",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=Path(DEFAULT_OUTPUT),
        help=f"Output database path (default: {DEFAULT_OUTPUT})",
    )
    parser.add_argument(
        "--allow-untyped-fallback",
        action="store_true",
        help="If a typed load fails, load the table untyped instead of aborting "
             "(values will not be normalized; sanity checks will flag it)",
    )
    args = parser.parse_args()
    global ALLOW_UNTYPED_FALLBACK
    ALLOW_UNTYPED_FALLBACK = args.allow_untyped_fallback

    t_start = time.time()

    print("=" * 60)
    print("EOIR Database Builder")
    print("=" * 60)

    # -----------------------------------------------------------------------
    # Step 1: Resolve data directory
    # -----------------------------------------------------------------------
    if args.data_dir:
        base_dir = args.data_dir
        print(f"\n[1/8] Using existing data directory: {base_dir}")
    else:
        raw_dir = DEFAULT_RAW_DIR
        print(f"\n[1/8] Download & extract")

        if args.zip:
            zip_path = args.zip
            print(f"  Using local zip: {zip_path}")
        else:
            zip_path = download_zip(raw_dir, extract_dir=raw_dir)

        base_dir = raw_dir
        extract_zip(zip_path, base_dir)

    # -----------------------------------------------------------------------
    # Step 2: Discover files
    # -----------------------------------------------------------------------
    print(f"\n[2/8] Discovering files")
    core_files, lookup_files = discover_files(base_dir)
    print(f"  Found {len(core_files)} core tables, {len(lookup_files)} lookup tables")

    # Filter to requested tables if --tables specified
    if args.tables:
        requested = set(args.tables)
        core_files = {k: v for k, v in core_files.items() if k in requested}
        lookup_files = {k: v for k, v in lookup_files.items() if k in requested}
        print(f"  Filtered to {len(core_files)} core + {len(lookup_files)} lookup")

    # -----------------------------------------------------------------------
    # Step 3: Open database and load lookup tables
    # -----------------------------------------------------------------------
    print(f"\n[3/8] Loading lookup tables")
    db_path = args.output
    # Always start from an empty file: CREATE OR REPLACE into an existing
    # database would keep tables that no longer exist in the new dump.
    db_path.unlink(missing_ok=True)
    con = duckdb.connect(str(db_path))
    tune_session(con, db_path, memory_limit="6GB")

    built_tables: set[str] = set()
    table_sources: dict[str, str] = {}

    for table_name, filepath in sorted(lookup_files.items()):
        t0 = time.time()
        row_count = build_table(con, table_name, filepath)
        elapsed = time.time() - t0

        if row_count > 0:
            built_tables.add(table_name)
            table_sources[table_name] = filepath.name
            print(f"  {table_name:<30s} {row_count:>10,} rows  ({elapsed:.1f}s)")
        else:
            print(f"  {table_name:<30s} SKIPPED")

    # -----------------------------------------------------------------------
    # Step 4: Load core tables (in build order)
    # -----------------------------------------------------------------------
    print(f"\n[4/8] Loading core tables")

    # Build ordered list: known order first, then any discovered extras
    ordered_core: list[tuple[str, Path]] = []
    remaining = dict(core_files)

    for table_name in CORE_BUILD_ORDER:
        if table_name in remaining:
            ordered_core.append((table_name, remaining.pop(table_name)))

    # Append any files not in the explicit build order
    for table_name, filepath in sorted(remaining.items()):
        ordered_core.append((table_name, filepath))

    for table_name, filepath in ordered_core:
        t0 = time.time()
        print(f"  Building {table_name} from {filepath.name} ...", end=" ", flush=True)
        row_count = build_table(con, table_name, filepath)
        elapsed = time.time() - t0

        if row_count > 0:
            built_tables.add(table_name)
            table_sources[table_name] = filepath.name
            print(f"{row_count:>12,} rows  ({elapsed:.1f}s)")
        else:
            print("SKIPPED")

    # -----------------------------------------------------------------------
    # Step 5: Create views
    # -----------------------------------------------------------------------
    print(f"\n[5/8] Creating views")
    created_views = create_views(con, built_tables)

    # -----------------------------------------------------------------------
    # Step 6: Metadata
    # -----------------------------------------------------------------------
    print(f"\n[6/8] Building metadata")
    build_metadata(con, table_sources, set(lookup_files.keys()))
    meta_count = con.execute("SELECT COUNT(*) FROM _metadata").fetchone()[0]
    print(f"  {meta_count} tables cataloged in _metadata")

    # -----------------------------------------------------------------------
    # Step 7: Build _columns data dictionary
    # -----------------------------------------------------------------------
    print(f"\n[7/8] Building _columns data dictionary")
    build_columns_table(con)
    col_count = con.execute("SELECT COUNT(*) FROM _columns").fetchone()[0]
    print(f"  {col_count} columns cataloged in _columns")

    # -----------------------------------------------------------------------
    # Step 8: Export DICTIONARY.md
    # -----------------------------------------------------------------------
    print(f"\n[8/8] Exporting DICTIONARY.md")
    export_dictionary(con, db_path.parent / "DICTIONARY.md")

    # -----------------------------------------------------------------------
    # Done — sanity checks
    # -----------------------------------------------------------------------
    failures = run_sanity_checks(con, db_path)

    con.close()

    elapsed_total = time.time() - t_start
    minutes = int(elapsed_total // 60)
    seconds = int(elapsed_total % 60)
    print(f"\nDone in {minutes}m {seconds}s")
    print(f"Database: {db_path.resolve()}")
    if failures:
        print(f"\nBUILD FAILED: {failures} audit check(s) failed -- do not publish this file")
        sys.exit(1)


if __name__ == "__main__":
    main()
