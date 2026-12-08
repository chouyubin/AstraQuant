from __future__ import annotations

import base64
from datetime import datetime, time
from hashlib import sha256
from io import BytesIO
import json
from zipfile import ZIP_DEFLATED, ZipFile

from openpyxl import Workbook
import pytest

from aq_next.data.configured_minute_replay import ConfiguredMinuteReplayDataset
from aq_next.data.minute_replay_imports import (
    MinuteReplayImportError,
    MinuteReplayImportStore,
)
from aq_next.data.minute_replay_spreadsheet import MAX_XLSX_BYTES


_FIELDS = {
    "timestamp": "time",
    "open": "open",
    "high": "high",
    "low": "low",
    "close": "close",
    "volume": "volume",
}


def _xlsx_bytes(
    *, close="10.1", formula=False, other_formula=False, sheet_name="Minute",
):
    workbook = Workbook()
    worksheet = workbook.active
    worksheet.title = sheet_name
    worksheet.append(["time", "local clock", "open", "high", "low", "close", "volume"])
    worksheet.append([
        datetime(2026, 10, 19, 9, 30),
        time(9, 30),
        10,
        10.2,
        9.9,
        "=10+0.1" if formula else close,
        100,
    ])
    worksheet.append([
        time(9, 31),
        time(9, 31),
        10.1,
        10.3,
        10,
        10.2,
        101,
    ])
    other = workbook.create_sheet("Other")
    other.append(["time", "local clock", "open", "high", "low", "close", "volume"])
    other.append([datetime(2026, 10, 19, 9, 30), time(9, 30), 20, 20.2, 19.9, 20.1, 200])
    if other_formula:
        other["F2"] = "=20+0.1"
    output = BytesIO()
    workbook.save(output)
    return output.getvalue()


def _entry(raw, *, sheet_name="Minute", fields=None):
    return {
        "xlsx_base64": base64.b64encode(raw).decode("ascii"),
        "sheet_name": sheet_name,
        "source_id": "USER_XLSX_IMPORT_TEST",
        "symbol": "600519",
        "exchange": "SSE",
        "trade_date": "2026-10-19",
        "timezone_name": "Asia/Shanghai",
        "timestamp_basis": "START",
        "volume_unit": "SHARE",
        "fields": dict(_FIELDS if fields is None else fields),
    }


def _payload(entry):
    return {"label": "local xlsx minute sample", "entries": [entry]}


def _add_zip_member(raw, name, content):
    source = BytesIO(raw)
    output = BytesIO()
    with ZipFile(source, "r") as original, ZipFile(
        output, "w", compression=ZIP_DEFLATED,
    ) as updated:
        for info in original.infolist():
            if not info.is_dir():
                updated.writestr(info.filename, original.read(info.filename))
        updated.writestr(name, content)
    return output.getvalue()


def test_xlsx_import_is_idempotent_and_cold_read_keeps_both_source_hashes(
    tmp_path, isolated_profile_lease_factory,
):
    profile = tmp_path / "xlsx-account"
    lease = isolated_profile_lease_factory(profile)
    raw = _xlsx_bytes()
    store = MinuteReplayImportStore(profile, profile_lease=lease)

    imported = store.import_dataset(_payload(_entry(raw)))
    repeated = store.import_dataset(_payload(_entry(raw)))
    cold_store = MinuteReplayImportStore(profile, profile_lease=lease)
    resolved = cold_store.resolve(imported["dataset_id"])

    assert repeated == imported
    assert type(resolved.dataset) is ConfiguredMinuteReplayDataset
    assert imported["dataset_id"] == "mrd_" + resolved.content_digest[:32]
    manifest_path = store.root / imported["dataset_id"] / "dataset.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    entry = manifest["entries"][0]
    provenance = entry["xlsx_provenance"]
    workbook_path = store.root / imported["dataset_id"] / provenance["workbook_file"]
    normalized_csv_path = store.root / imported["dataset_id"] / entry["file"]
    normalized_csv_hash = sha256(normalized_csv_path.read_bytes()).hexdigest()

    assert workbook_path.read_bytes() == raw
    assert provenance["workbook_sha256"] == sha256(raw).hexdigest()
    assert provenance["normalized_csv_sha256"] == normalized_csv_hash
    assert provenance["normalized_csv_sha256"] == entry["source_file_sha256"]
    assert provenance["workbook_sha256"] != provenance["normalized_csv_sha256"]
    source_receipt = resolved.dataset.receipt()["inputs"][0]
    assert source_receipt["source_file_sha256"] == normalized_csv_hash
    assert source_receipt["xlsx_provenance"] == {
        "source_format": "XLSX",
        "sheet_name": "Minute",
        "workbook_sha256": sha256(raw).hexdigest(),
        "normalized_csv_sha256": normalized_csv_hash,
    }
    assert [bar.bar_start.isoformat() for bar in resolved.dataset.inputs[0].bars] == [
        "2026-10-19T09:30:00+08:00",
        "2026-10-19T09:31:00+08:00",
    ]


def test_cold_read_rejects_changed_workbook_or_normalized_csv(
    tmp_path, isolated_profile_lease_factory,
):
    profile = tmp_path / "xlsx-integrity-account"
    lease = isolated_profile_lease_factory(profile)
    store = MinuteReplayImportStore(profile, profile_lease=lease)
    raw = _xlsx_bytes()
    imported = store.import_dataset(_payload(_entry(raw)))
    manifest = json.loads(
        (store.root / imported["dataset_id"] / "dataset.json").read_text(encoding="utf-8")
    )
    entry = manifest["entries"][0]
    dataset_directory = store.root / imported["dataset_id"]
    workbook_path = dataset_directory / entry["xlsx_provenance"]["workbook_file"]
    csv_path = dataset_directory / entry["file"]
    original_csv = csv_path.read_bytes()
    cold_store = MinuteReplayImportStore(profile, profile_lease=lease)

    workbook_path.write_bytes(raw + b"tampered")
    with pytest.raises(MinuteReplayImportError) as changed_workbook:
        cold_store.resolve(imported["dataset_id"])
    assert changed_workbook.value.code == "MINUTE_REPLAY_DATASET_INTEGRITY_INVALID"

    workbook_path.write_bytes(raw)
    csv_path.write_bytes(original_csv.replace(b"10.1", b"10.15", 1))
    with pytest.raises(MinuteReplayImportError) as changed_csv:
        cold_store.resolve(imported["dataset_id"])
    assert changed_csv.value.code == "MINUTE_REPLAY_DATASET_INTEGRITY_INVALID"


def test_workbook_content_sheet_and_mapping_changes_change_dataset_binding(
    tmp_path, isolated_profile_lease_factory,
):
    profile = tmp_path / "xlsx-binding-account"
    lease = isolated_profile_lease_factory(profile)
    store = MinuteReplayImportStore(profile, profile_lease=lease)
    raw = _xlsx_bytes()

    baseline = store.import_dataset(_payload(_entry(raw)))
    changed_content = store.import_dataset(_payload(_entry(_xlsx_bytes(close="10.2"))))
    changed_sheet = store.import_dataset(_payload(_entry(raw, sheet_name="Other")))
    changed_mapping = store.import_dataset(_payload(_entry(
        raw,
        fields={**_FIELDS, "timestamp": "local clock"},
    )))

    ids = {
        baseline["dataset_id"],
        changed_content["dataset_id"],
        changed_sheet["dataset_id"],
        changed_mapping["dataset_id"],
    }
    assert len(ids) == 4


def test_unselected_sheet_cells_are_not_interpreted(tmp_path, isolated_profile_lease_factory):
    profile = tmp_path / "selected-sheet-account"
    lease = isolated_profile_lease_factory(profile)
    store = MinuteReplayImportStore(profile, profile_lease=lease)

    imported = store.import_dataset(
        _payload(_entry(_xlsx_bytes(other_formula=True), sheet_name="Minute"))
    )

    assert imported["symbols"] == ["600519.SH"]


@pytest.mark.parametrize(
    ("raw", "sheet_name", "expected_code"),
    (
        pytest.param(
            _xlsx_bytes(formula=True),
            "Minute",
            "MINUTE_REPLAY_XLSX_FORMULA_UNSUPPORTED",
            id="formula",
        ),
        pytest.param(
            _xlsx_bytes(),
            "Minute ",
            "MINUTE_REPLAY_XLSX_SHEET_NOT_FOUND",
            id="nonexact-sheet-name",
        ),
    ),
)
def test_xlsx_formula_and_nonexact_sheet_name_are_refused(
    tmp_path, isolated_profile_lease_factory, raw, sheet_name, expected_code,
):
    profile = tmp_path / f"refused-{expected_code.lower()}"
    lease = isolated_profile_lease_factory(profile)
    store = MinuteReplayImportStore(profile, profile_lease=lease)

    with pytest.raises(MinuteReplayImportError) as caught:
        store.import_dataset(_payload(_entry(raw, sheet_name=sheet_name)))

    assert caught.value.code == expected_code


def test_xlsx_raw_size_limit_is_enforced_before_workbook_parse(
    tmp_path, isolated_profile_lease_factory,
):
    profile = tmp_path / "oversize-xlsx-account"
    lease = isolated_profile_lease_factory(profile)
    store = MinuteReplayImportStore(profile, profile_lease=lease)
    raw = b"x" * (MAX_XLSX_BYTES + 1)

    with pytest.raises(MinuteReplayImportError) as caught:
        store.import_dataset(_payload(_entry(raw)))

    assert caught.value.code == "MINUTE_REPLAY_IMPORT_SIZE_INVALID"


def test_xlsx_zip_expansion_and_worksheet_dimensions_are_bounded(
    tmp_path, isolated_profile_lease_factory,
):
    profile = tmp_path / "bounded-xlsx-account"
    lease = isolated_profile_lease_factory(profile)
    store = MinuteReplayImportStore(profile, profile_lease=lease)
    bomb = BytesIO()
    with ZipFile(bomb, "w", compression=ZIP_DEFLATED, compresslevel=9) as archive:
        archive.writestr("xl/sharedStrings.xml", b"A" * 8_000_001)
    assert len(bomb.getvalue()) < MAX_XLSX_BYTES

    with pytest.raises(MinuteReplayImportError) as expansion:
        store.import_dataset(_payload(_entry(bomb.getvalue())))
    assert expansion.value.code == "MINUTE_REPLAY_XLSX_UNCOMPRESSED_LIMIT_EXCEEDED"

    many_parts = BytesIO()
    with ZipFile(many_parts, "w", compression=ZIP_DEFLATED) as archive:
        for index in range(257):
            archive.writestr(f"part-{index}.xml", b"<x/>")
    with pytest.raises(MinuteReplayImportError) as too_many_parts:
        store.import_dataset(_payload(_entry(many_parts.getvalue())))
    assert too_many_parts.value.code == "MINUTE_REPLAY_XLSX_ZIP_ENTRY_LIMIT_EXCEEDED"

    wide = Workbook()
    wide.active.title = "Minute"
    wide.active["XFD1048576"] = "outside bounded worksheet"
    wide_bytes = BytesIO()
    wide.save(wide_bytes)
    with pytest.raises(MinuteReplayImportError) as dimensions:
        store.import_dataset(_payload(_entry(wide_bytes.getvalue())))
    assert dimensions.value.code == "MINUTE_REPLAY_XLSX_WORKSHEET_LIMIT_EXCEEDED"


@pytest.mark.parametrize(
    ("member_name", "member_bytes"),
    (
        (
            "xl/worksheets/_rels/sheet1.xml.rels",
            b'<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
            b'<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/hyperlink" '
            b'Target="https://example.invalid" TargetMode="External"/></Relationships>',
        ),
        ("xl/vbaProject.bin", b"macro data"),
    ),
)
def test_xlsx_external_relationships_and_macro_parts_are_rejected(
    tmp_path, isolated_profile_lease_factory, member_name, member_bytes,
):
    profile = tmp_path / "unsupported-xlsx-account"
    lease = isolated_profile_lease_factory(profile)
    store = MinuteReplayImportStore(profile, profile_lease=lease)
    raw = _add_zip_member(_xlsx_bytes(), member_name, member_bytes)

    with pytest.raises(MinuteReplayImportError) as caught:
        store.import_dataset(_payload(_entry(raw)))

    assert caught.value.code == "MINUTE_REPLAY_XLSX_UNSUPPORTED_STRUCTURE"


def test_csv_and_xlsx_fields_are_mutually_exclusive(tmp_path, isolated_profile_lease_factory):
    profile = tmp_path / "mixed-entry-account"
    lease = isolated_profile_lease_factory(profile)
    store = MinuteReplayImportStore(profile, profile_lease=lease)
    entry = _entry(_xlsx_bytes())
    entry["csv_text"] = "time,open,high,low,close,volume\n"

    with pytest.raises(MinuteReplayImportError) as caught:
        store.import_dataset(_payload(entry))

    assert caught.value.code == "MINUTE_REPLAY_IMPORT_ENTRY_INVALID"
