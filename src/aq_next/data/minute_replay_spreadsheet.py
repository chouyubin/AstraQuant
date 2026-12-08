"""Bounded, read-only XLSX normalization for configured minute replay.

Only the explicitly selected worksheet and explicitly mapped fields are read.
This module does not evaluate formulas, contact external resources, or write
user workbook bytes to a filesystem path.
"""

from __future__ import annotations

import csv
from datetime import date, datetime, time
from io import BytesIO, StringIO
import posixpath
import re
from typing import Mapping
from xml.etree import ElementTree
from zipfile import ZIP_DEFLATED, ZIP_STORED, BadZipFile, ZipFile

from openpyxl import load_workbook


MAX_XLSX_BYTES = 512_000
_MAX_ZIP_ENTRIES = 256
_MAX_ZIP_MEMBER_BYTES = 8_000_000
_MAX_ZIP_TOTAL_BYTES = 16_000_000
_MAX_WORKSHEET_ROWS = 100_001
_MAX_WORKSHEET_COLUMNS = 256
_MAX_WORKSHEET_CELLS = 1_000_000
_MAX_NORMALIZED_CSV_BYTES = 32_000_000
_REQUIRED_FIELDS = frozenset({"timestamp", "open", "high", "low", "close", "volume"})
_ALLOWED_FIELDS = _REQUIRED_FIELDS | {"amount"}
_COORDINATE = re.compile(r"([A-Z]{1,3})([1-9][0-9]*)\Z")
_DIMENSION = re.compile(r"[A-Z]{1,3}[1-9][0-9]*(?::[A-Z]{1,3}[1-9][0-9]*)?\Z")
_WORKBOOK_CONTENT_TYPE = (
    "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"
)
_BANNED_PART_PREFIXES = (
    "xl/activex/",
    "xl/dialogsheets/",
    "xl/embeddings/",
    "xl/externalLinks/",
    "xl/macrosheets/",
    "xl/pivotCache/",
    "xl/pivotTables/",
    "xl/queryTables/",
    "xl/slicerCaches/",
    "xl/slicers/",
    "xl/threadedComments/",
    "xl/webExtensions/",
    "xl/persons/",
    "xl/ctrlProps/",
    "customUI/",
)
_BANNED_PART_NAMES = {
    "xl/vbaproject.bin",
    "xl/connections.xml",
}


class MinuteReplaySpreadsheetError(ValueError):
    """Stable XLSX refusal without exposing workbook contents or paths."""

    def __init__(self, code: str) -> None:
        self.code = code
        super().__init__(code)


def decode_xlsx_base64(value: object) -> bytes:
    """Decode one canonical base64 XLSX within the existing service limit."""
    import base64
    import binascii

    if type(value) is not str or not value:
        raise MinuteReplaySpreadsheetError("MINUTE_REPLAY_XLSX_BASE64_INVALID")
    max_encoded_length = ((MAX_XLSX_BYTES + 2) // 3) * 4
    if len(value) > max_encoded_length:
        raise MinuteReplaySpreadsheetError("MINUTE_REPLAY_IMPORT_SIZE_INVALID")
    try:
        raw = base64.b64decode(value, validate=True)
    except (binascii.Error, ValueError, TypeError):
        raise MinuteReplaySpreadsheetError("MINUTE_REPLAY_XLSX_BASE64_INVALID") from None
    if not raw or len(raw) > MAX_XLSX_BYTES:
        raise MinuteReplaySpreadsheetError("MINUTE_REPLAY_IMPORT_SIZE_INVALID")
    if base64.b64encode(raw).decode("ascii") != value:
        raise MinuteReplaySpreadsheetError("MINUTE_REPLAY_XLSX_BASE64_INVALID")
    return raw


def convert_xlsx_to_csv(
    raw_workbook: bytes,
    *,
    sheet_name: str,
    fields: Mapping[str, str],
) -> bytes:
    """Normalize one exact worksheet to deterministic UTF-8 CSV bytes.

    ``fields`` uses the configured minute CSV parser's normalized-key to exact
    header-name mapping. Excel date/time values are serialized as local naive
    ISO values; the caller still supplies the explicit market timezone and
    timestamp basis to the existing parser.
    """
    if type(raw_workbook) is not bytes or not raw_workbook:
        raise MinuteReplaySpreadsheetError("MINUTE_REPLAY_XLSX_INPUT_INVALID")
    if len(raw_workbook) > MAX_XLSX_BYTES:
        raise MinuteReplaySpreadsheetError("MINUTE_REPLAY_IMPORT_SIZE_INVALID")
    if type(sheet_name) is not str or not sheet_name.strip():
        raise MinuteReplaySpreadsheetError("MINUTE_REPLAY_XLSX_SHEET_NAME_REQUIRED")
    normalized_fields = _validate_fields(fields)

    try:
        sheet_path, max_row, max_column = _preflight_package(raw_workbook, sheet_name)
        workbook = load_workbook(
            BytesIO(raw_workbook),
            read_only=True,
            data_only=False,
            keep_links=False,
        )
    except MinuteReplaySpreadsheetError:
        raise
    except Exception:
        raise MinuteReplaySpreadsheetError("MINUTE_REPLAY_XLSX_FORMAT_INVALID") from None

    try:
        if sheet_name not in workbook.sheetnames:
            raise MinuteReplaySpreadsheetError("MINUTE_REPLAY_XLSX_SHEET_NOT_FOUND")
        worksheet = workbook[sheet_name]
        output = StringIO(newline="")
        writer = csv.writer(output, lineterminator="\n")
        output_bytes = 0
        selected_columns: list[int] | None = None
        ordered_fields = tuple(
            name for name in ("timestamp", "open", "high", "low", "close", "volume", "amount")
            if name in normalized_fields
        )

        for row_number, row in enumerate(
            worksheet.iter_rows(
                min_row=1,
                max_row=max_row,
                min_col=1,
                max_col=max_column,
            ),
            start=1,
        ):
            if row_number > _MAX_WORKSHEET_ROWS:
                raise MinuteReplaySpreadsheetError(
                    "MINUTE_REPLAY_XLSX_WORKSHEET_LIMIT_EXCEEDED"
                )
            if selected_columns is None:
                header_indexes: dict[str, list[int]] = {}
                for column_number, cell in enumerate(row, start=1):
                    if cell.value is not None:
                        if cell.data_type == "f":
                            raise MinuteReplaySpreadsheetError(
                                "MINUTE_REPLAY_XLSX_HEADER_INVALID"
                            )
                        if type(cell.value) is str:
                            header_indexes.setdefault(cell.value, []).append(column_number)
                selected_columns = []
                for field_name in ordered_fields:
                    matches = header_indexes.get(normalized_fields[field_name], [])
                    if len(matches) != 1:
                        raise MinuteReplaySpreadsheetError(
                            "MINUTE_REPLAY_XLSX_HEADER_INVALID"
                        )
                    selected_columns.append(matches[0])
                header_values = [normalized_fields[name] for name in ordered_fields]
                output_bytes += _csv_row_size(header_values)
                if output_bytes > _MAX_NORMALIZED_CSV_BYTES:
                    raise MinuteReplaySpreadsheetError(
                        "MINUTE_REPLAY_XLSX_NORMALIZED_SIZE_INVALID"
                    )
                writer.writerow(header_values)
                continue

            cells = [row[column - 1] for column in selected_columns]
            if any(cell.data_type == "f" for cell in cells):
                raise MinuteReplaySpreadsheetError(
                    "MINUTE_REPLAY_XLSX_FORMULA_UNSUPPORTED"
                )
            values = [
                _cell_text(cell.value, field_name=name)
                for name, cell in zip(ordered_fields, cells)
            ]
            if not any(value for value in values):
                continue
            output_bytes += _csv_row_size(values)
            if output_bytes > _MAX_NORMALIZED_CSV_BYTES:
                raise MinuteReplaySpreadsheetError(
                    "MINUTE_REPLAY_XLSX_NORMALIZED_SIZE_INVALID"
                )
            writer.writerow(values)

        if selected_columns is None:
            raise MinuteReplaySpreadsheetError("MINUTE_REPLAY_XLSX_HEADER_INVALID")
        return output.getvalue().encode("utf-8", errors="strict")
    except MinuteReplaySpreadsheetError:
        raise
    except Exception:
        raise MinuteReplaySpreadsheetError("MINUTE_REPLAY_XLSX_FORMAT_INVALID") from None
    finally:
        workbook.close()


def _validate_fields(fields: Mapping[str, str]) -> dict[str, str]:
    if (
        not isinstance(fields, Mapping)
        or not _REQUIRED_FIELDS.issubset(fields)
        or set(fields) - _ALLOWED_FIELDS
        or any(
            type(key) is not str or type(value) is not str or not value.strip()
            for key, value in fields.items()
        )
        or len(set(fields.values())) != len(fields)
    ):
        raise MinuteReplaySpreadsheetError("MINUTE_REPLAY_XLSX_FIELD_MAPPING_INVALID")
    return dict(fields)


def _preflight_package(raw_workbook: bytes, sheet_name: str) -> tuple[str, int, int]:
    try:
        archive = ZipFile(BytesIO(raw_workbook), mode="r")
    except (BadZipFile, OSError, ValueError):
        raise MinuteReplaySpreadsheetError("MINUTE_REPLAY_XLSX_FORMAT_INVALID") from None

    with archive:
        infos = archive.infolist()
        if not 1 <= len(infos) <= _MAX_ZIP_ENTRIES:
            raise MinuteReplaySpreadsheetError("MINUTE_REPLAY_XLSX_ZIP_ENTRY_LIMIT_EXCEEDED")
        names: set[str] = set()
        folded_names: set[str] = set()
        total_uncompressed = 0
        for info in infos:
            name = info.filename
            if (
                type(name) is not str
                or not name
                or "\\" in name
                or name.startswith("/")
                or "\x00" in name
                or any(part in {"", ".", ".."} for part in name.rstrip("/").split("/"))
                or name in names
                or name.casefold() in folded_names
                or info.flag_bits & 0x1
                or info.compress_type not in {ZIP_STORED, ZIP_DEFLATED}
                or info.file_size < 0
                or (info.is_dir() and info.file_size != 0)
            ):
                raise MinuteReplaySpreadsheetError("MINUTE_REPLAY_XLSX_UNSUPPORTED_STRUCTURE")
            lowered = name.lower()
            if (
                lowered in _BANNED_PART_NAMES
                or any(lowered.startswith(prefix.lower()) for prefix in _BANNED_PART_PREFIXES)
                or "vbaproject" in lowered
            ):
                raise MinuteReplaySpreadsheetError("MINUTE_REPLAY_XLSX_UNSUPPORTED_STRUCTURE")
            names.add(name)
            folded_names.add(name.casefold())
            if info.file_size > _MAX_ZIP_MEMBER_BYTES:
                raise MinuteReplaySpreadsheetError(
                    "MINUTE_REPLAY_XLSX_UNCOMPRESSED_LIMIT_EXCEEDED"
                )
            total_uncompressed += info.file_size
            if total_uncompressed > _MAX_ZIP_TOTAL_BYTES:
                raise MinuteReplaySpreadsheetError(
                    "MINUTE_REPLAY_XLSX_UNCOMPRESSED_LIMIT_EXCEEDED"
                )

        _verify_actual_uncompressed_sizes(archive, infos)

        for xml_name in sorted(
            name for name in names if name.lower().endswith((".xml", ".rels"))
        ):
            _read_safe_xml_part(
                archive, xml_name, max_bytes=_MAX_ZIP_MEMBER_BYTES,
            )

        required_parts = {
            "[Content_Types].xml",
            "xl/workbook.xml",
            "xl/_rels/workbook.xml.rels",
        }
        if not required_parts.issubset(names):
            raise MinuteReplaySpreadsheetError("MINUTE_REPLAY_XLSX_FORMAT_INVALID")

        for relationship_name in sorted(name for name in names if name.lower().endswith(".rels")):
            relationship_root = _parse_xml(
                _read_safe_xml_part(archive, relationship_name, max_bytes=1_000_000)
            )
            if any(
                _local_name(item.tag) == "Relationship"
                and item.attrib.get("TargetMode", "").lower() == "external"
                for item in relationship_root
            ):
                raise MinuteReplaySpreadsheetError(
                    "MINUTE_REPLAY_XLSX_UNSUPPORTED_STRUCTURE"
                )

        content_types = _read_safe_xml_part(archive, "[Content_Types].xml", max_bytes=1_000_000)
        content_root = _parse_xml(content_types)
        workbook_content_types = [
            item.attrib.get("ContentType", "")
            for item in content_root
            if _local_name(item.tag) == "Override"
            and item.attrib.get("PartName") == "/xl/workbook.xml"
        ]
        all_content_types = " ".join(
            item.attrib.get("ContentType", "") for item in content_root
        ).lower()
        if (
            workbook_content_types != [_WORKBOOK_CONTENT_TYPE]
            or "macroenabled" in all_content_types
            or "vbaproject" in all_content_types
            or "externallink" in all_content_types
        ):
            raise MinuteReplaySpreadsheetError("MINUTE_REPLAY_XLSX_UNSUPPORTED_STRUCTURE")

        workbook_root = _parse_xml(
            _read_safe_xml_part(archive, "xl/workbook.xml", max_bytes=1_000_000)
        )
        relationships_root = _parse_xml(
            _read_safe_xml_part(
                archive, "xl/_rels/workbook.xml.rels", max_bytes=1_000_000,
            )
        )
        relationships: dict[str, ElementTree.Element] = {}
        for relationship in relationships_root:
            if _local_name(relationship.tag) != "Relationship":
                continue
            if relationship.attrib.get("TargetMode", "").lower() == "external":
                raise MinuteReplaySpreadsheetError(
                    "MINUTE_REPLAY_XLSX_UNSUPPORTED_STRUCTURE"
                )
            relationship_id = relationship.attrib.get("Id")
            if relationship_id:
                if relationship_id in relationships:
                    raise MinuteReplaySpreadsheetError(
                        "MINUTE_REPLAY_XLSX_UNSUPPORTED_STRUCTURE"
                    )
                relationships[relationship_id] = relationship

        selected_sheet = None
        for item in workbook_root.iter():
            if _local_name(item.tag) == "sheet" and item.attrib.get("name") == sheet_name:
                if selected_sheet is not None:
                    raise MinuteReplaySpreadsheetError(
                        "MINUTE_REPLAY_XLSX_UNSUPPORTED_STRUCTURE"
                    )
                selected_sheet = item
        if selected_sheet is None:
            raise MinuteReplaySpreadsheetError("MINUTE_REPLAY_XLSX_SHEET_NOT_FOUND")
        relationship_id = next(
            (value for key, value in selected_sheet.attrib.items() if key.endswith("}id")),
            None,
        )
        relationship = relationships.get(relationship_id or "")
        if (
            relationship is None
            or not relationship.attrib.get("Type", "").endswith("/worksheet")
            or relationship.attrib.get("TargetMode", "").lower() == "external"
        ):
            raise MinuteReplaySpreadsheetError("MINUTE_REPLAY_XLSX_UNSUPPORTED_STRUCTURE")
        target = relationship.attrib.get("Target", "")
        if (
            not target
            or "\\" in target
            or ":" in target
            or any(part == ".." for part in target.split("/"))
        ):
            raise MinuteReplaySpreadsheetError("MINUTE_REPLAY_XLSX_UNSUPPORTED_STRUCTURE")
        if target.startswith("/"):
            if not target.startswith("/xl/"):
                raise MinuteReplaySpreadsheetError(
                    "MINUTE_REPLAY_XLSX_UNSUPPORTED_STRUCTURE"
                )
            worksheet_path = posixpath.normpath(target.lstrip("/"))
        else:
            worksheet_path = posixpath.normpath(posixpath.join("xl", target))
        if (
            not worksheet_path.startswith("xl/worksheets/")
            or worksheet_path not in names
        ):
            raise MinuteReplaySpreadsheetError("MINUTE_REPLAY_XLSX_UNSUPPORTED_STRUCTURE")

        worksheet_xml = _read_safe_xml_part(
            archive, worksheet_path, max_bytes=_MAX_ZIP_MEMBER_BYTES,
        )
        max_row, max_column = _inspect_worksheet_xml(worksheet_xml)
        return worksheet_path, max_row, max_column


def _read_safe_xml_part(archive: ZipFile, name: str, *, max_bytes: int) -> bytes:
    info = archive.getinfo(name)
    if info.file_size > max_bytes:
        raise MinuteReplaySpreadsheetError(
            "MINUTE_REPLAY_XLSX_UNCOMPRESSED_LIMIT_EXCEEDED"
        )
    raw = archive.read(name)
    upper = raw.upper()
    if b"<!DOCTYPE" in upper or b"<!ENTITY" in upper:
        raise MinuteReplaySpreadsheetError("MINUTE_REPLAY_XLSX_UNSUPPORTED_STRUCTURE")
    return raw


def _verify_actual_uncompressed_sizes(archive: ZipFile, infos) -> None:
    total = 0
    try:
        for info in infos:
            actual = 0
            if not info.is_dir():
                with archive.open(info, mode="r") as member:
                    while True:
                        chunk = member.read(64_000)
                        if not chunk:
                            break
                        actual += len(chunk)
                        total += len(chunk)
                        if (
                            actual > _MAX_ZIP_MEMBER_BYTES
                            or total > _MAX_ZIP_TOTAL_BYTES
                            or actual > info.file_size
                        ):
                            raise MinuteReplaySpreadsheetError(
                                "MINUTE_REPLAY_XLSX_UNCOMPRESSED_LIMIT_EXCEEDED"
                            )
            if actual != info.file_size:
                raise MinuteReplaySpreadsheetError("MINUTE_REPLAY_XLSX_FORMAT_INVALID")
    except MinuteReplaySpreadsheetError:
        raise
    except Exception:
        raise MinuteReplaySpreadsheetError("MINUTE_REPLAY_XLSX_FORMAT_INVALID") from None


def _parse_xml(raw: bytes) -> ElementTree.Element:
    try:
        return ElementTree.fromstring(raw)
    except ElementTree.ParseError:
        raise MinuteReplaySpreadsheetError("MINUTE_REPLAY_XLSX_FORMAT_INVALID") from None


def _inspect_worksheet_xml(raw: bytes) -> tuple[int, int]:
    max_row = 0
    max_column = 0
    row_count = 0
    cell_count = 0
    current_row = 0
    previous_row = 0
    seen_columns: set[int] = set()
    try:
        for event, element in ElementTree.iterparse(BytesIO(raw), events=("start", "end")):
            tag = _local_name(element.tag)
            if event == "start" and tag == "dimension":
                reference = element.attrib.get("ref", "")
                if not _DIMENSION.fullmatch(reference):
                    raise MinuteReplaySpreadsheetError(
                        "MINUTE_REPLAY_XLSX_FORMAT_INVALID"
                    )
                endpoints = reference.split(":")
                for endpoint in endpoints:
                    column, row = _coordinate(endpoint)
                    if row > _MAX_WORKSHEET_ROWS or column > _MAX_WORKSHEET_COLUMNS:
                        raise MinuteReplaySpreadsheetError(
                            "MINUTE_REPLAY_XLSX_WORKSHEET_LIMIT_EXCEEDED"
                        )
            elif event == "start" and tag == "row":
                row_value = element.attrib.get("r")
                current_row = int(row_value) if row_value is not None else previous_row + 1
                if current_row <= previous_row or current_row > _MAX_WORKSHEET_ROWS:
                    raise MinuteReplaySpreadsheetError(
                        "MINUTE_REPLAY_XLSX_WORKSHEET_LIMIT_EXCEEDED"
                    )
                previous_row = current_row
                row_count += 1
                seen_columns = set()
                max_row = max(max_row, current_row)
                if row_count > _MAX_WORKSHEET_ROWS:
                    raise MinuteReplaySpreadsheetError(
                        "MINUTE_REPLAY_XLSX_WORKSHEET_LIMIT_EXCEEDED"
                    )
            elif event == "start" and tag == "c":
                reference = element.attrib.get("r", "")
                column, row = _coordinate(reference)
                if (
                    current_row == 0
                    or row != current_row
                    or column > _MAX_WORKSHEET_COLUMNS
                    or column in seen_columns
                ):
                    raise MinuteReplaySpreadsheetError(
                        "MINUTE_REPLAY_XLSX_WORKSHEET_LIMIT_EXCEEDED"
                    )
                seen_columns.add(column)
                cell_count += 1
                if cell_count > _MAX_WORKSHEET_CELLS:
                    raise MinuteReplaySpreadsheetError(
                        "MINUTE_REPLAY_XLSX_WORKSHEET_LIMIT_EXCEEDED"
                    )
                max_row = max(max_row, row)
                max_column = max(max_column, column)
            elif event == "end" and tag == "row":
                element.clear()
        if max_row == 0 or max_column == 0:
            raise MinuteReplaySpreadsheetError("MINUTE_REPLAY_XLSX_HEADER_INVALID")
        return max_row, max_column
    except MinuteReplaySpreadsheetError:
        raise
    except (ElementTree.ParseError, ValueError, TypeError, OverflowError):
        raise MinuteReplaySpreadsheetError("MINUTE_REPLAY_XLSX_FORMAT_INVALID") from None


def _coordinate(reference: str) -> tuple[int, int]:
    match = _COORDINATE.fullmatch(reference)
    if match is None:
        raise MinuteReplaySpreadsheetError("MINUTE_REPLAY_XLSX_FORMAT_INVALID")
    column = 0
    for character in match.group(1):
        column = column * 26 + (ord(character) - ord("A") + 1)
    return column, int(match.group(2))


def _cell_text(value: object, *, field_name: str) -> str:
    if value is None:
        return ""
    if field_name == "timestamp":
        if isinstance(value, datetime):
            if value.tzinfo is not None and value.utcoffset() is not None:
                raise MinuteReplaySpreadsheetError(
                    "MINUTE_REPLAY_XLSX_TIMESTAMP_INVALID"
                )
            return value.isoformat(sep=" ")
        if isinstance(value, time):
            if value.tzinfo is not None and value.utcoffset() is not None:
                raise MinuteReplaySpreadsheetError(
                    "MINUTE_REPLAY_XLSX_TIMESTAMP_INVALID"
                )
            return value.isoformat()
        if isinstance(value, date):
            raise MinuteReplaySpreadsheetError("MINUTE_REPLAY_XLSX_TIMESTAMP_INVALID")
        if type(value) is str:
            return value
        raise MinuteReplaySpreadsheetError("MINUTE_REPLAY_XLSX_TIMESTAMP_INVALID")
    if isinstance(value, (datetime, date, time)):
        return value.isoformat()
    if type(value) in (str, int, float):
        return str(value)
    raise MinuteReplaySpreadsheetError("MINUTE_REPLAY_XLSX_CELL_INVALID")


def _csv_row_size(values: list[str]) -> int:
    size = 1  # final newline
    for index, value in enumerate(values):
        encoded = value.encode("utf-8", errors="strict")
        size += len(encoded)
        if any(character in value for character in (",", '"', "\r", "\n")):
            size += 2 + value.count('"')
        if index:
            size += 1
    return size


def _local_name(tag: object) -> str:
    if type(tag) is not str:
        return ""
    return tag.rsplit("}", 1)[-1]


__all__ = [
    "MAX_XLSX_BYTES",
    "MinuteReplaySpreadsheetError",
    "convert_xlsx_to_csv",
    "decode_xlsx_base64",
]
