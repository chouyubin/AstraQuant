"""Short-lived, profile-bound import of an exact CustomHTTP preview."""

from __future__ import annotations

import base64
import csv
from collections import OrderedDict
from copy import deepcopy
from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import io
import json
import math
from pathlib import Path
import re
import secrets
import threading
from time import monotonic
from typing import Any, Callable, Mapping
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo

from aq_next.data.configured_minute_replay import _symbol_exchange_for_code
from aq_next.data.minute_replay_imports import (
    MinuteReplayImportError,
    MinuteReplayImportStore,
)
from aq_next.persistence.profile_lease import ProfileLease


_TOKEN_PATTERN = re.compile(r"^[A-Za-z0-9_-]{43}$")
_SHA256_PATTERN = re.compile(r"^[0-9a-f]{64}$")
_MAX_PREVIEWS = 8
_PREVIEW_TTL_SECONDS = 600.0
_MAX_PREVIEW_BYTES = 2 * 1024 * 1024
_REQUIRED_FIELDS = ("symbol", "timestamp", "open", "high", "low", "close", "volume")
_CSV_FIELDS = ("timestamp", "open", "high", "low", "close", "volume")
_VOLUME_UNITS = {"SHARES": "SHARE", "LOTS": "LOT_100"}
_EXCHANGE_SUFFIX = {"SH": "SSE", "SZ": "SZSE", "BJ": "BSE"}
_RESPONSE_EVIDENCE_SCHEMA = "AQN-CUSTOM-HTTP-RESPONSE-EVIDENCE/1"
_MAPPING_CONTRACT = "AQN-CUSTOM-HTTP-MAPPING/1"
_MAX_ARCHIVED_RESPONSE_BYTES = 262_144
_MAX_RESPONSE_EVIDENCE_BYTES = 700_000


class CustomHttpReplayError(ValueError):
    def __init__(self, code: str, *, http_status: int | None = None):
        self.code = code
        self.http_status = http_status
        super().__init__(code)


@dataclass
class _Preview:
    root: Path
    lease: ProfileLease
    expires_at: float
    payload: dict[str, Any]
    importing: bool = False
    active_request_digest: str | None = None
    completed_request_digest: str | None = None
    result: dict[str, Any] | None = None


class CustomHttpReplayPreviewStore:
    """Hold a bounded set of read results for explicit, idempotent import."""

    def __init__(
        self,
        root: str | Path,
        profile_lease: ProfileLease,
        *,
        clock: Callable[[], float] | None = None,
        token_factory: Callable[[], str] | None = None,
    ) -> None:
        if type(profile_lease) is not ProfileLease:
            raise CustomHttpReplayError("CUSTOM_HTTP_PROFILE_LEASE_INVALID", http_status=503)
        self.root = Path(root).expanduser().absolute().resolve(strict=False)
        self.profile_lease = profile_lease
        self._clock = clock or monotonic
        self._token_factory = token_factory or (lambda: secrets.token_urlsafe(32))
        self._lock = threading.RLock()
        self._previews: OrderedDict[str, _Preview] = OrderedDict()
        self._assert_profile_binding()

    def _assert_profile_binding(self) -> None:
        try:
            self.profile_lease.assert_owner()
            leased_root = Path(self.profile_lease.profile_root).expanduser().absolute().resolve(strict=False)
        except Exception as exc:
            raise CustomHttpReplayError("CUSTOM_HTTP_PROFILE_LEASE_INVALID", http_status=503) from exc
        if leased_root != self.root:
            raise CustomHttpReplayError("CUSTOM_HTTP_PROFILE_LEASE_MISMATCH", http_status=503)

    @staticmethod
    def _json_copy(value: object) -> tuple[dict[str, Any], int]:
        try:
            raw = json.dumps(
                value, ensure_ascii=False, sort_keys=True,
                separators=(",", ":"), allow_nan=False,
            ).encode("utf-8", errors="strict")
            copied = json.loads(raw.decode("utf-8", errors="strict"))
        except (TypeError, ValueError, UnicodeError):
            raise CustomHttpReplayError("CUSTOM_HTTP_REPLAY_PREVIEW_INVALID", http_status=422) from None
        if type(copied) is not dict:
            raise CustomHttpReplayError("CUSTOM_HTTP_REPLAY_PREVIEW_INVALID", http_status=422)
        if len(raw) > _MAX_PREVIEW_BYTES:
            raise CustomHttpReplayError("CUSTOM_HTTP_REPLAY_PREVIEW_TOO_LARGE", http_status=413)
        return copied, len(raw)

    @staticmethod
    def _source_provenance(source: object, configuration: object) -> dict[str, Any]:
        if type(source) is not dict or type(configuration) is not dict:
            raise CustomHttpReplayError("CUSTOM_HTTP_REPLAY_SOURCE_INVALID", http_status=422)
        origin = source.get("origin")
        source_url = source.get("url_without_secrets")
        retrieved_at = source.get("retrieved_at")
        response_hash = source.get("response_sha256")
        http_status = source.get("http_status")
        method = source.get("method")
        mapping = configuration.get("field_mapping")
        if (
            type(origin) is not str or type(source_url) is not str
            or type(retrieved_at) is not str
            or type(response_hash) is not str or _SHA256_PATTERN.fullmatch(response_hash) is None
            or type(http_status) is not int or not 200 <= http_status < 300
            or type(method) is not str or method not in {"GET", "POST"}
            or type(mapping) is not dict
            or any(type(key) is not str or type(value) is not str for key, value in mapping.items())
        ):
            raise CustomHttpReplayError("CUSTOM_HTTP_REPLAY_SOURCE_INVALID", http_status=422)
        try:
            parsed_time = datetime.fromisoformat(
                retrieved_at[:-1] + "+00:00" if retrieved_at.endswith("Z") else retrieved_at
            )
            parsed_origin = urlsplit(origin)
            parsed_origin.port
        except (ValueError, TypeError):
            raise CustomHttpReplayError("CUSTOM_HTTP_REPLAY_SOURCE_INVALID", http_status=422) from None
        if (
            parsed_time.tzinfo is None or parsed_time.utcoffset() != timezone.utc.utcoffset(parsed_time)
            or parsed_origin.scheme not in {"https", "http"}
            or not parsed_origin.hostname
            or parsed_origin.username is not None or parsed_origin.password is not None
            or parsed_origin.path or parsed_origin.query or parsed_origin.fragment
            or origin != f"{parsed_origin.scheme}://{parsed_origin.netloc}"
        ):
            raise CustomHttpReplayError("CUSTOM_HTTP_REPLAY_SOURCE_INVALID", http_status=422)
        mapping_copy = dict(mapping)
        identity = json.dumps(
            {
                "url_without_secrets": source_url,
                "method": method,
                "field_mapping": mapping_copy,
            },
            ensure_ascii=True, sort_keys=True, separators=(",", ":"), allow_nan=False,
        ).encode("utf-8")
        source_id = "USER_CUSTOM_HTTP_" + hashlib.sha256(identity).hexdigest()[:32].upper()
        return {
            "source_kind": "CUSTOM_HTTP",
            "source_id": source_id,
            "origin": origin,
            "retrieved_at": retrieved_at,
            "http_status": http_status,
            "response_sha256": response_hash,
            "normalized_mapping": mapping_copy,
            "timestamp_unit": configuration.get("timestamp_unit"),
            "timezone_name": configuration.get("timezone"),
            "price_unit": configuration.get("price_unit"),
            "source_volume_unit": configuration.get("volume_unit"),
            "method": method,
        }

    def issue(
        self,
        records: object,
        source: object,
        configuration: object,
        *,
        raw_response: bytes | None = None,
    ) -> str:
        self._assert_profile_binding()
        if type(records) is not list:
            raise CustomHttpReplayError("CUSTOM_HTTP_REPLAY_PREVIEW_INVALID", http_status=422)
        provenance = self._source_provenance(source, configuration)
        if raw_response is not None:
            provenance["response_evidence"] = self._capture_response(
                raw_response, provenance, configuration.get("records_path"), records,
            )
        payload, _size = self._json_copy({
            "records": records,
            "source_provenance": provenance,
        })
        now = self._clock()
        with self._lock:
            self._prune_locked(now)
            for _attempt in range(3):
                token = self._token_factory()
                if type(token) is str and _TOKEN_PATTERN.fullmatch(token) and token not in self._previews:
                    break
            else:
                raise CustomHttpReplayError("CUSTOM_HTTP_REPLAY_TOKEN_UNAVAILABLE", http_status=503)
            while len(self._previews) >= _MAX_PREVIEWS:
                evict = next(
                    (key for key, item in self._previews.items() if not item.importing),
                    None,
                )
                if evict is None:
                    raise CustomHttpReplayError("CUSTOM_HTTP_REPLAY_TOKEN_CAPACITY", http_status=503)
                self._previews.pop(evict, None)
            self._previews[token] = _Preview(
                root=self.root,
                lease=self.profile_lease,
                expires_at=now + _PREVIEW_TTL_SECONDS,
                payload=payload,
            )
            return token

    def import_preview(self, payload: object, import_store: MinuteReplayImportStore) -> dict[str, Any]:
        if (
            type(payload) is not dict
            or set(payload) != {"replay_save_token", "label", "timestamp_basis"}
        ):
            raise CustomHttpReplayError("CUSTOM_HTTP_REPLAY_REQUEST_INVALID", http_status=400)
        token = payload.get("replay_save_token")
        label = payload.get("label")
        basis = payload.get("timestamp_basis")
        if (
            type(token) is not str or _TOKEN_PATTERN.fullmatch(token) is None
            or type(label) is not str or not label.strip() or len(label.strip()) > 80
            or type(basis) is not str or basis not in {"START", "END"}
        ):
            raise CustomHttpReplayError("CUSTOM_HTTP_REPLAY_REQUEST_INVALID", http_status=400)
        self._assert_profile_binding()
        if (
            type(import_store) is not MinuteReplayImportStore
            or import_store.profile_lease is not self.profile_lease
            or Path(import_store.account_root).expanduser().absolute().resolve(strict=False) != self.root
        ):
            raise CustomHttpReplayError("CUSTOM_HTTP_REPLAY_STORE_BINDING_INVALID", http_status=409)
        normalized_label = label.strip()
        request_digest = hashlib.sha256(json.dumps(
            {"label": normalized_label, "timestamp_basis": basis},
            ensure_ascii=True, sort_keys=True, separators=(",", ":"),
        ).encode("utf-8")).hexdigest()
        now = self._clock()
        with self._lock:
            self._prune_locked(now)
            preview = self._previews.get(token)
            if preview is None or preview.expires_at <= now:
                raise CustomHttpReplayError("CUSTOM_HTTP_REPLAY_TOKEN_EXPIRED", http_status=410)
            if preview.root != self.root or preview.lease is not self.profile_lease:
                raise CustomHttpReplayError("CUSTOM_HTTP_REPLAY_TOKEN_BINDING_INVALID", http_status=409)
            self._previews.move_to_end(token)
            if preview.result is not None:
                if preview.completed_request_digest != request_digest:
                    raise CustomHttpReplayError("CUSTOM_HTTP_REPLAY_TOKEN_CONFLICT", http_status=409)
                return deepcopy(preview.result)
            if preview.importing:
                code = (
                    "CUSTOM_HTTP_REPLAY_IMPORT_IN_PROGRESS"
                    if preview.active_request_digest == request_digest
                    else "CUSTOM_HTTP_REPLAY_TOKEN_CONFLICT"
                )
                raise CustomHttpReplayError(code, http_status=409)
            preview.importing = True
            preview.active_request_digest = request_digest

        try:
            import_payload, source_provenance = self._build_import(preview.payload, normalized_label, basis)
            summary = import_store.import_dataset(
                import_payload,
                source_provenance=source_provenance,
            )
            if type(summary) is not dict:
                raise CustomHttpReplayError("CUSTOM_HTTP_REPLAY_IMPORT_RESULT_INVALID", http_status=503)
            result = {
                "dataset": summary,
                "paper_data_eligible": False,
                "execution_authority": False,
            }
        except Exception:
            with self._lock:
                current = self._previews.get(token)
                if current is preview:
                    preview.importing = False
                    preview.active_request_digest = None
            raise

        with self._lock:
            current = self._previews.get(token)
            if current is preview:
                preview.importing = False
                preview.active_request_digest = None
                preview.completed_request_digest = request_digest
                preview.result = deepcopy(result)
        return result

    def _prune_locked(self, now: float) -> None:
        for token, preview in tuple(self._previews.items()):
            if preview.expires_at <= now and not preview.importing:
                self._previews.pop(token, None)

    @staticmethod
    def _symbol_exchange(value: object) -> tuple[str, str]:
        if type(value) is not str:
            raise CustomHttpReplayError("CUSTOM_HTTP_REPLAY_SYMBOL_INVALID", http_status=422)
        parts = value.split(".")
        if len(parts) == 1:
            code = value
            exchange = _symbol_exchange_for_code(code)
        elif len(parts) == 2 and parts[1] in _EXCHANGE_SUFFIX:
            code = parts[0]
            exchange = _EXCHANGE_SUFFIX[parts[1]]
        else:
            raise CustomHttpReplayError("CUSTOM_HTTP_REPLAY_SYMBOL_INVALID", http_status=422)
        if (
            re.fullmatch(r"[0-9]{6}", code) is None
            or exchange is None
            or _symbol_exchange_for_code(code) != exchange
        ):
            raise CustomHttpReplayError("CUSTOM_HTTP_REPLAY_SYMBOL_INVALID", http_status=422)
        return code, exchange

    @staticmethod
    def _timestamp(value: object) -> tuple[str, str]:
        if type(value) is not str or not value or len(value) > 128:
            raise CustomHttpReplayError("CUSTOM_HTTP_REPLAY_TIMESTAMP_INVALID", http_status=422)
        normalized = value[:-1] + "+00:00" if value.endswith("Z") else value
        try:
            parsed = datetime.fromisoformat(normalized)
            if parsed.tzinfo is None or parsed.utcoffset() is None:
                raise ValueError("timezone required")
            local = parsed.astimezone(ZoneInfo("Asia/Shanghai"))
        except (ValueError, OverflowError, OSError):
            raise CustomHttpReplayError("CUSTOM_HTTP_REPLAY_TIMESTAMP_INVALID", http_status=422) from None
        return value, local.date().isoformat()

    @classmethod
    def _build_import(
        cls,
        preview: Mapping[str, Any],
        label: str,
        timestamp_basis: str,
    ) -> tuple[dict[str, Any], dict[str, Any]]:
        records = preview.get("records")
        source = preview.get("source_provenance")
        if type(records) is not list or not records:
            raise CustomHttpReplayError("CUSTOM_HTTP_REPLAY_RECORDS_EMPTY", http_status=422)
        if type(source) is not dict:
            raise CustomHttpReplayError("CUSTOM_HTTP_REPLAY_SOURCE_INVALID", http_status=422)
        if source.get("timezone_name") != "Asia/Shanghai":
            raise CustomHttpReplayError("CUSTOM_HTTP_REPLAY_TIMEZONE_UNSUPPORTED", http_status=422)
        if source.get("price_unit") != "CNY_PER_SHARE":
            raise CustomHttpReplayError("CUSTOM_HTTP_REPLAY_PRICE_UNIT_UNSUPPORTED", http_status=422)
        source_volume_unit = source.get("source_volume_unit")
        replay_volume_unit = _VOLUME_UNITS.get(source_volume_unit)
        if replay_volume_unit is None:
            raise CustomHttpReplayError("CUSTOM_HTTP_REPLAY_VOLUME_UNIT_UNSUPPORTED", http_status=422)

        grouped: dict[tuple[str, str, str], list[tuple[str, ...]]] = {}
        for record in records:
            if type(record) is not dict:
                raise CustomHttpReplayError("CUSTOM_HTTP_REPLAY_RECORD_INVALID", http_status=422)
            missing = record.get("missing_fields", [])
            if type(missing) is not list or any(type(field) is not str for field in missing):
                raise CustomHttpReplayError("CUSTOM_HTTP_REPLAY_RECORD_INVALID", http_status=422)
            if any(field in missing for field in _REQUIRED_FIELDS) or any(
                field not in record for field in _REQUIRED_FIELDS
            ):
                raise CustomHttpReplayError("CUSTOM_HTTP_REPLAY_RECORD_FIELDS_MISSING", http_status=422)
            symbol_code, exchange = cls._symbol_exchange(record["symbol"])
            timestamp, trade_date = cls._timestamp(record["timestamp"])
            numbers: list[str] = []
            for field in ("open", "high", "low", "close", "volume"):
                value = record[field]
                if type(value) not in {str, int, float}:
                    raise CustomHttpReplayError("CUSTOM_HTTP_REPLAY_RECORD_INVALID", http_status=422)
                try:
                    finite = math.isfinite(float(value))
                except (OverflowError, ValueError):
                    finite = False
                if not finite:
                    raise CustomHttpReplayError("CUSTOM_HTTP_REPLAY_RECORD_INVALID", http_status=422)
                numbers.append(str(value))
            grouped.setdefault((symbol_code, exchange, trade_date), []).append(
                (timestamp, *numbers)
            )

        if len(grouped) > 64:
            raise CustomHttpReplayError("CUSTOM_HTTP_REPLAY_GROUP_LIMIT_EXCEEDED", http_status=422)
        entries = []
        fields = {name: name for name in _CSV_FIELDS}
        for (symbol, exchange, trade_date), rows in sorted(grouped.items()):
            output = io.StringIO(newline="")
            writer = csv.writer(output, lineterminator="\n")
            writer.writerow(_CSV_FIELDS)
            writer.writerows(rows)
            entries.append({
                "source_id": source["source_id"],
                "symbol": symbol,
                "exchange": exchange,
                "trade_date": trade_date,
                "timezone_name": "Asia/Shanghai",
                "timestamp_basis": timestamp_basis,
                "volume_unit": replay_volume_unit,
                "fields": fields,
                "csv_text": output.getvalue(),
            })

        source_provenance = {
            **source,
            "timestamp_basis": timestamp_basis,
            "replay_volume_unit": replay_volume_unit,
        }
        return {"label": label, "entries": entries}, source_provenance

    @staticmethod
    def _canonical(value: object) -> bytes:
        return json.dumps(value, ensure_ascii=True, sort_keys=True,
                          separators=(",", ":"), allow_nan=False).encode("utf-8")

    @classmethod
    def _response_records(cls, raw: bytes, source: Mapping[str, Any], records_path: object):
        # Reuse the exact original parser and mapper. No request, configuration
        # store, credentials or network is consulted during cold verification.
        from aq_next.data.custom_http import CustomHttpDataService, _SENSITIVE_KEY

        mapping = source.get("normalized_mapping")
        paths = [records_path, *(mapping.values() if type(mapping) is dict else ())]
        if (type(raw) is not bytes or not raw or len(raw) > 2_097_152
                or type(mapping) is not dict or len(mapping) > 32
                or any(type(path) is not str or not path or len(path) > 512
                       or any(not part or _SENSITIVE_KEY.search(part) for part in path.split("."))
                       or any(ord(char) < 0x20 for char in path) for path in paths)
                or any(type(key) is not str or len(key) > 64
                       or _SENSITIVE_KEY.search(key)
                       or (key not in _REQUIRED_FIELDS and re.fullmatch(r"research_[A-Za-z0-9_]+", key) is None)
                       for key in mapping)):
            raise CustomHttpReplayError("MINUTE_REPLAY_SOURCE_EVIDENCE_INVALID")
        config = {
            "field_mapping": mapping, "timestamp_unit": source["timestamp_unit"],
            "timezone": source["timezone_name"],
        }
        document = CustomHttpDataService._decode_response(raw)
        rows = CustomHttpDataService._records_at(document, records_path)
        if type(rows) is not list or len(rows) > 5000:
            raise CustomHttpReplayError("MINUTE_REPLAY_SOURCE_EVIDENCE_INVALID")
        records, _missing = CustomHttpDataService._map_rows(rows, config)
        return rows, records

    @classmethod
    def _row_bindings(cls, rows, records):
        return [{
            "response_row_index": index,
            "source_row_sha256": hashlib.sha256(cls._canonical(row)).hexdigest(),
            "record_sha256": hashlib.sha256(cls._canonical(record)).hexdigest(),
            "symbol": record.get("symbol"), "timestamp": record.get("timestamp"),
        } for index, (row, record) in enumerate(zip(rows, records))]

    @classmethod
    def _capture_response(cls, raw, source, records_path, records):
        rows, rebuilt = cls._response_records(raw, source, records_path)
        if (hashlib.sha256(raw).hexdigest() != source["response_sha256"]
                or cls._canonical(rebuilt) != cls._canonical(records)):
            raise CustomHttpReplayError("MINUTE_REPLAY_SOURCE_EVIDENCE_INVALID")
        gap = {"schema_id": _RESPONSE_EVIDENCE_SCHEMA, "status": "UNAVAILABLE",
               "reason_code": "RESPONSE_ARCHIVE_SIZE_LIMIT"}
        if len(raw) > _MAX_ARCHIVED_RESPONSE_BYTES:
            return gap
        evidence = {
            "schema_id": _RESPONSE_EVIDENCE_SCHEMA, "status": "ARCHIVED",
            "mapping_contract": _MAPPING_CONTRACT, "records_path": records_path,
            "body_base64": base64.b64encode(raw).decode("ascii"),
            "records_sha256": hashlib.sha256(cls._canonical(records)).hexdigest(),
            "row_bindings": cls._row_bindings(rows, records),
        }
        return evidence if len(cls._canonical(evidence)) <= _MAX_RESPONSE_EVIDENCE_BYTES else gap

    @classmethod
    def validate_response_evidence(cls, source: Mapping[str, Any]):
        """Return remapped original rows, or None for honest legacy/size gaps.

        Byte/row consistency is not publisher authenticity or a use grant.
        This validator is shared by original import, list and cold resolve.
        """
        evidence = source.get("response_evidence")
        if "response_evidence" not in source:
            return None
        try:
            if type(evidence) is not dict or evidence.get("schema_id") != _RESPONSE_EVIDENCE_SCHEMA:
                raise ValueError("schema")
            if evidence.get("status") == "UNAVAILABLE":
                if (set(evidence) != {"schema_id", "status", "reason_code"}
                        or evidence["reason_code"] != "RESPONSE_ARCHIVE_SIZE_LIMIT"):
                    raise ValueError("gap")
                return None
            if (set(evidence) != {"schema_id", "status", "mapping_contract", "records_path",
                                 "body_base64", "records_sha256", "row_bindings"}
                    or evidence["status"] != "ARCHIVED"
                    or evidence["mapping_contract"] != _MAPPING_CONTRACT
                    or type(evidence["body_base64"]) is not str
                    or len(evidence["body_base64"]) > 4 * ((_MAX_ARCHIVED_RESPONSE_BYTES + 2) // 3)
                    or len(cls._canonical(evidence)) > _MAX_RESPONSE_EVIDENCE_BYTES):
                raise ValueError("shape")
            raw = base64.b64decode(evidence["body_base64"], validate=True)
            if (not raw or len(raw) > _MAX_ARCHIVED_RESPONSE_BYTES
                    or base64.b64encode(raw).decode("ascii") != evidence["body_base64"]
                    or hashlib.sha256(raw).hexdigest() != source["response_sha256"]):
                raise ValueError("body")
            rows, records = cls._response_records(raw, source, evidence["records_path"])
            if (hashlib.sha256(cls._canonical(records)).hexdigest() != evidence["records_sha256"]
                    or cls._canonical(cls._row_bindings(rows, records)) != cls._canonical(evidence["row_bindings"])):
                raise ValueError("mapping")
            return records
        except Exception:
            raise CustomHttpReplayError("MINUTE_REPLAY_SOURCE_EVIDENCE_INVALID") from None

    @classmethod
    def validate_response_entries(cls, source: Mapping[str, Any] | None, entries):
        """Bind the original response mapping to the original stored CSVs."""
        if source is None:
            return
        records = cls.validate_response_evidence(source)
        if records is None:
            return
        try:
            payload, _ = cls._build_import(
                {"records": records, "source_provenance": source}, "verify", source["timestamp_basis"],
            )
            expected = {}
            for item in payload["entries"]:
                key = (item["symbol"], item["exchange"], item["trade_date"])
                expected[key] = {
                    "source_id": item["source_id"], "timezone_name": item["timezone_name"],
                    "timestamp_basis": item["timestamp_basis"], "volume_unit": item["volume_unit"],
                    "fields": item["fields"],
                    "source_file_sha256": hashlib.sha256(item["csv_text"].encode("utf-8")).hexdigest(),
                    "bar_count": len(list(csv.reader(io.StringIO(item["csv_text"])))) - 1,
                }
            actual = {}
            for entry in entries:
                key = (entry["symbol_code"], entry["exchange"], entry["trade_date"])
                if key in actual or "xlsx_provenance" in entry:
                    raise ValueError("entry")
                actual[key] = {field: entry[field] for field in (
                    "source_id", "timezone_name", "timestamp_basis", "volume_unit",
                    "fields", "source_file_sha256", "bar_count",
                )}
            if cls._canonical(sorted(expected.items())) != cls._canonical(sorted(actual.items())):
                raise ValueError("entry binding")
        except Exception:
            raise CustomHttpReplayError("MINUTE_REPLAY_DATASET_INTEGRITY_INVALID") from None

    @staticmethod
    def public_source_provenance(source: Mapping[str, Any]) -> dict[str, Any]:
        """Expose the checked result and row bindings, never response bytes."""
        result = deepcopy(dict(source))
        evidence = result.get("response_evidence")
        if evidence is None:
            evidence = {"status": "UNAVAILABLE", "reason_code": "LEGACY_RESPONSE_BODY_UNAVAILABLE"}
        else:
            evidence.pop("body_base64", None)
            if evidence.get("status") == "ARCHIVED":
                evidence["status"] = "RESPONSE_RENORMALIZED"
        evidence.update(rights_status="UNKNOWN", source_authenticity="UNVERIFIED")
        result["response_evidence"] = evidence
        return result


__all__ = ["CustomHttpReplayError", "CustomHttpReplayPreviewStore"]
