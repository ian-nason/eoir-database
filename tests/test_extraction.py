"""Tests for identity-bound zip extraction in build_database.py.

These use tiny synthetic zips in tmp_path — no network, no real EOIR data.
"""

import json
import shutil
import zipfile
from pathlib import Path

import pytest

import build_database as bd


def make_zip(path: Path, files: dict[str, str]) -> Path:
    """Create a small zip at `path` with {member_name: text_content}."""
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as zf:
        for name, content in files.items():
            zf.writestr(name, content)
    return path


ZIP_A_FILES = {
    "Data/A_TblCase.csv": "IDNCASE\tNAT\n1\tMX\n",
    "Data/B_TblProceeding.csv": "IDNCASE\tIDNPROCEEDING\n1\t10\n",
    "Lookup/tblLookupNationality.csv": "NAT_CODE\tNAT_NAME\nMX\tMEXICO\n",
}

ZIP_B_FILES = {
    "Data/A_TblCase.csv": "IDNCASE\tNAT\n1\tMX\n2\tGT\n3\tHN\n",
    "Data/B_TblProceeding.csv": "IDNCASE\tIDNPROCEEDING\n1\t10\n2\t20\n",
    "Lookup/tblLookupNationality.csv": "NAT_CODE\tNAT_NAME\nMX\tMEXICO\nGT\tGUATEMALA\n",
}


def manifest(dest: Path) -> dict:
    return json.loads((dest / bd.EXTRACTION_MANIFEST_NAME).read_text())


def test_different_zip_is_not_reused(tmp_path):
    """(a) A second, different zip must never reuse the first extraction."""
    zip_a = make_zip(tmp_path / "a.zip", ZIP_A_FILES)
    zip_b = make_zip(tmp_path / "b.zip", ZIP_B_FILES)
    dest = tmp_path / "raw"

    bd.extract_zip(zip_a, dest)
    assert (dest / "Data/A_TblCase.csv").read_text() == ZIP_A_FILES["Data/A_TblCase.csv"]

    bd.extract_zip(zip_b, dest)
    assert (dest / "Data/A_TblCase.csv").read_text() == ZIP_B_FILES["Data/A_TblCase.csv"]
    assert manifest(dest)["zip_sha256"] == bd.zip_identity(zip_b)["sha256"]


def test_changed_lookup_content_invalidates_reuse(tmp_path):
    """(b) Identical core data but changed lookup bytes must re-extract."""
    files_v2 = dict(ZIP_A_FILES)
    files_v2["Lookup/tblLookupNationality.csv"] = (
        "NAT_CODE\tNAT_NAME\nMX\tMEXICO (UNITED MEXICAN STATES)\n"
    )
    zip_v1 = make_zip(tmp_path / "v1.zip", ZIP_A_FILES)
    zip_v2 = make_zip(tmp_path / "v2.zip", files_v2)
    dest = tmp_path / "raw"

    bd.extract_zip(zip_v1, dest)
    bd.extract_zip(zip_v2, dest)
    assert (dest / "Lookup/tblLookupNationality.csv").read_text() == files_v2[
        "Lookup/tblLookupNationality.csv"
    ]


def test_missing_manifest_triggers_reextraction(tmp_path):
    """(c) An interrupted run (no completion manifest) is repaired cleanly."""
    zip_a = make_zip(tmp_path / "a.zip", ZIP_A_FILES)
    dest = tmp_path / "raw"
    bd.extract_zip(zip_a, dest)

    # Simulate an interrupted previous run: tree present, no manifest,
    # and one file truncated.
    (dest / bd.EXTRACTION_MANIFEST_NAME).unlink()
    (dest / "Data/A_TblCase.csv").write_text("IDNCASE")

    bd.extract_zip(zip_a, dest)
    assert (dest / "Data/A_TblCase.csv").read_text() == ZIP_A_FILES["Data/A_TblCase.csv"]
    assert (dest / bd.EXTRACTION_MANIFEST_NAME).exists()


def test_missing_member_triggers_reextraction(tmp_path):
    """(c) A manifest whose recorded member is gone from disk is not reused."""
    zip_a = make_zip(tmp_path / "a.zip", ZIP_A_FILES)
    dest = tmp_path / "raw"
    bd.extract_zip(zip_a, dest)

    (dest / "Lookup/tblLookupNationality.csv").unlink()
    assert not bd.extraction_is_current(dest, bd.zip_identity(zip_a))

    bd.extract_zip(zip_a, dest)
    assert (dest / "Lookup/tblLookupNationality.csv").exists()


def test_same_archive_is_reused(tmp_path):
    """(d) The same archive extracted again is reused without re-extracting."""
    zip_a = make_zip(tmp_path / "a.zip", ZIP_A_FILES)
    dest = tmp_path / "raw"
    bd.extract_zip(zip_a, dest)

    # A sentinel inside Data/ survives only if the tree is NOT re-extracted
    # (re-extraction removes Data/ and Lookup/ first).
    sentinel = dest / "Data" / ".sentinel"
    sentinel.write_text("still here")

    assert bd.extraction_is_current(dest, bd.zip_identity(zip_a))
    bd.extract_zip(zip_a, dest)
    assert sentinel.exists()


def test_identity_deterministic_for_identical_bytes(tmp_path):
    """(e) Byte-identical archives produce the same identity."""
    zip_a = make_zip(tmp_path / "a.zip", ZIP_A_FILES)
    zip_copy = tmp_path / "copy.zip"
    shutil.copyfile(zip_a, zip_copy)

    id_a = bd.zip_identity(zip_a)
    id_copy = bd.zip_identity(zip_copy)
    assert id_a == id_copy
    assert id_a["size"] == zip_a.stat().st_size
    assert len(id_a["sha256"]) == 64

    # A copy of the same archive is accepted by an existing extraction.
    dest = tmp_path / "raw"
    bd.extract_zip(zip_a, dest)
    assert bd.extraction_is_current(dest, id_copy)


def test_identity_differs_for_different_bytes(tmp_path):
    """(e) Different archive bytes produce different identities."""
    zip_a = make_zip(tmp_path / "a.zip", ZIP_A_FILES)
    zip_b = make_zip(tmp_path / "b.zip", ZIP_B_FILES)
    assert bd.zip_identity(zip_a)["sha256"] != bd.zip_identity(zip_b)["sha256"]


@pytest.mark.parametrize(
    "bad_name",
    ["../evil.csv", "Data/../../evil.csv", "/etc/passwd", "C:\\evil.csv"],
)
def test_unsafe_member_names_are_rejected(tmp_path, bad_name):
    """Zip members with absolute or traversal paths abort the extraction."""
    bad_zip = tmp_path / "bad.zip"
    with zipfile.ZipFile(bad_zip, "w") as zf:
        zf.writestr("Data/A_TblCase.csv", "IDNCASE\n1\n")
        zf.writestr(bad_name, "malicious")

    dest = tmp_path / "raw"
    with pytest.raises(ValueError):
        bd.extract_zip(bad_zip, dest)
    # No completion manifest after a failed extraction.
    assert not (dest / bd.EXTRACTION_MANIFEST_NAME).exists()
    assert not (tmp_path / "evil.csv").exists()
    assert not Path("/etc/evil.csv").exists()


def test_manifest_records_members_and_identity(tmp_path):
    """The manifest binds zip identity to the consumed member inventory."""
    zip_a = make_zip(tmp_path / "a.zip", ZIP_A_FILES)
    dest = tmp_path / "raw"
    bd.extract_zip(zip_a, dest)

    m = manifest(dest)
    ident = bd.zip_identity(zip_a)
    assert m["zip_sha256"] == ident["sha256"]
    assert m["zip_size"] == ident["size"]
    assert m["zip_name"] == "a.zip"
    member_names = {rec["name"] for rec in m["members"]}
    assert member_names == set(ZIP_A_FILES)
    for rec in m["members"]:
        assert rec["size"] == len(ZIP_A_FILES[rec["name"]].encode())
        assert isinstance(rec["crc"], int)
