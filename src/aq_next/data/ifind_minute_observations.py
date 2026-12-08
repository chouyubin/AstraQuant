"""Pure manifest/response codec for price-only observations in the original minute store."""
from __future__ import annotations

import hashlib
import json
import math
import re
from typing import Any, Mapping

from .ifind_history import MAX_RESPONSE_BYTES, parse_ifind_minute_response, inspect_ifind_minute_response, _minute_time

SCHEMA = "AQN-IFIND-MINUTE-PRICE-OBSERVATION/1"
RESPONSE_FILE = "source-response.json"
EVIDENCE_CLASS = "IFIND_MINUTE_PRICE_ONLY"
CONTRACT = {
    "provider_id": "IFIND", "provider_contract_id": "ifind_minute_ohlc",
    "adapter_version": "AQN-IFIND-MINUTE-OHLC/1", "upstream": "THS_QUANTAPI_HIGH_FREQUENCY",
    "endpoint": "/high_frequency", "interval": "1m", "adjust": "raw",
    "adjust_parameter": {"CPS": "no"}, "timezone": "Asia/Shanghai",
}
BOUNDARY = {
    "evidence_class": EVIDENCE_CLASS, "volume_unit": "UNVERIFIED", "amount_unit": "UNVERIFIED",
    "rights_status": "UNKNOWN", "source_authenticity": "UNVERIFIED",
    "model_input_authorized": False, "paper_data_eligible": False, "execution_authority": False,
}


def _json(value) -> bytes:
    return json.dumps(value, sort_keys=True, ensure_ascii=True,
                      allow_nan=False, separators=(",", ":")).encode("utf-8")


def _digest(manifest) -> str:
    return hashlib.sha256(_json({k: v for k, v in manifest.items()
                                if k not in {"content_digest", "dataset_id"}})).hexdigest()


def build_manifest(source: Mapping[str, Any], raw: bytes, expected_rows: list, *, security_raw=None) -> dict[str, Any]:
    if isinstance(source, Mapping) and source.get("provider_contract_id") == "ifind_minute_observation":
        return build_combined_manifest(source, raw, expected_rows, security_raw=security_raw)
    if security_raw is not None:
        raise ValueError("unexpected security bytes")
    if (not isinstance(source, Mapping) or any(source.get(k) != v for k, v in CONTRACT.items())
            or source.get("status") != "AVAILABLE"
            or source.get("paper_data_eligible") is not False
            or source.get("execution_authority") is not False
            or source.get("volume_unit") != "UNVERIFIED" or source.get("amount_unit") != "UNVERIFIED"):
        raise ValueError("source identity")
    evidence = source.get("response_evidence")
    if (type(raw) is not bytes or not 0 < len(raw) <= MAX_RESPONSE_BYTES
            or not isinstance(evidence, Mapping) or evidence.get("kind") != "HTTP_RESPONSE_BYTES"
            or evidence.get("sha256") != hashlib.sha256(raw).hexdigest()):
        raise ValueError("source bytes")
    rows = parse_ifind_minute_response(raw, symbol=source["symbol"], start=source["requested_start"],
        end=source["requested_end"], retrieved_at=source["fetched_at"])
    if not rows or _public_rows(rows) != expected_rows:
        raise ValueError("price rows changed")
    manifest = {
        "schema_id": SCHEMA, "label": "iFinD " + source["symbol"] + " " + source["requested_start"][:10],
        "created_at": source["fetched_at"], "symbol": source["symbol"],
        "start": source["requested_start"], "end": source["requested_end"],
        "response_file": RESPONSE_FILE, "response_sha256": evidence["sha256"],
        "bar_count": len(rows), "contract": CONTRACT, "request_timeformat": "", **BOUNDARY,
    }
    digest = _digest(manifest)
    manifest.update(content_digest=digest, dataset_id="mrd_" + digest[:32])
    return validate_manifest(manifest, manifest["dataset_id"])


def validate_manifest(manifest, dataset_id):
    if type(manifest) is dict and manifest.get("schema_id") in COMBINED_SCHEMAS:
        return validate_combined_manifest(manifest, dataset_id)
    keys = {"schema_id", "label", "created_at", "symbol", "start", "end", "response_file",
            "response_sha256", "bar_count", "contract", "content_digest", "dataset_id", *BOUNDARY}
    if type(manifest) is dict and "request_timeformat" in manifest:
        keys.add("request_timeformat")
        if type(manifest["request_timeformat"]) is not str or manifest["request_timeformat"] != "":
            raise ValueError("price request contract")
    if (type(manifest) is not dict or set(manifest) != keys or manifest.get("schema_id") != SCHEMA
            or manifest.get("dataset_id") != dataset_id or manifest.get("contract") != CONTRACT
            or any(type(manifest.get(k)) is not type(v) or manifest.get(k) != v for k, v in BOUNDARY.items())
            or type(manifest.get("symbol")) is not str
            or re.fullmatch(r"[0-9]{6}\.(?:SH|SZ)", manifest["symbol"]) is None
            or type(manifest.get("response_sha256")) is not str
            or re.fullmatch(r"[a-f0-9]{64}", manifest["response_sha256"]) is None
            or manifest.get("response_file") != RESPONSE_FILE
            or type(manifest.get("bar_count")) is not int or not 1 <= manifest["bar_count"] <= 1440
            or type(manifest.get("created_at")) is not str):
        raise ValueError("price manifest")
    begin, end = _minute_time(manifest["start"]), _minute_time(manifest["end"])
    if (manifest["start"] != begin.isoformat() or manifest["end"] != end.isoformat()
            or begin.date() != end.date() or begin > end
            or manifest["label"] != "iFinD " + manifest["symbol"] + " " + manifest["start"][:10]):
        raise ValueError("price scope")
    digest = _digest(manifest)
    if digest != manifest["content_digest"] or dataset_id != "mrd_" + digest[:32]:
        raise ValueError("price digest")
    return manifest


def summary(manifest):
    if manifest.get("schema_id") in COMBINED_SCHEMAS:
        return combined_summary(manifest)
    return {
        "dataset_id": manifest["dataset_id"], "observation_id": manifest["dataset_id"],
        "content_digest": manifest["content_digest"], "label": manifest["label"],
        "provider_id": "IFIND", "symbol": manifest["symbol"], "interval": "1m", "adjust": "raw",
        "requested_start": manifest["start"], "requested_end": manifest["end"],
        "symbols": [manifest["symbol"]], "start_date": manifest["start"][:10],
        "end_date": manifest["end"][:10], "bar_count": manifest["bar_count"],
        "retrieved_at": manifest["created_at"], "response_sha256": manifest["response_sha256"],
        **BOUNDARY,
    }


def read_observation(manifest, raw, *, security_raw=None):
    if manifest.get("schema_id") in COMBINED_SCHEMAS:
        return read_combined_observation(manifest, raw, security_raw=security_raw)
    validate_manifest(manifest, manifest["dataset_id"])
    if (type(raw) is not bytes or not 0 < len(raw) <= MAX_RESPONSE_BYTES
            or hashlib.sha256(raw).hexdigest() != manifest["response_sha256"]):
        raise ValueError("response digest")
    from .ifind_history import inspect_stored_ifind_minute_response
    inspection = inspect_stored_ifind_minute_response(raw, symbol=manifest["symbol"], start=manifest["start"],
        end=manifest["end"], retrieved_at=manifest["created_at"],
        request_timeformat=manifest.get("request_timeformat", "BeiJingTime"))
    rows = inspection["rows"]
    price_gaps = {item["timestamp"] for item in inspection["missing"]}
    if len(rows) != manifest["bar_count"]:
        raise ValueError("response count")
    rows = _public_rows(rows)
    return {
        "provider_id": "IFIND", "symbol": manifest["symbol"], "adjust": "raw", "interval": "1m",
        "rows": rows, "source": {**CONTRACT, "symbol": manifest["symbol"],
            "requested_start": manifest["start"], "requested_end": manifest["end"],
            "retrieved_at": manifest["created_at"], "status": "AVAILABLE",
            "price_gap_count": len(price_gaps), "price_completeness": "PARTIAL" if price_gaps else "UNATTESTED",
            "volume_unit": "UNVERIFIED", "amount_unit": "UNVERIFIED",
            "response_evidence": {"kind": "HTTP_RESPONSE_BYTES", "sha256": manifest["response_sha256"]}},
        "missing": [{"provider_id": "IFIND", "field": field,
                     "code": "IFIND_MINUTE_" + field.upper() + "_UNIT_UNDOCUMENTED"}
                    for field in ("volume", "amount")] + inspection["missing"],
        "cache": {"written": 0, "duplicates": 0}, "cache_status": "STORED_PRICE_ONLY",
        "cache_reason_code": "IFIND_MINUTE_VOLUME_AMOUNT_UNVERIFIED", "source_receipts": [],
        "price_observation": summary(manifest), **BOUNDARY,
    }


def _public_rows(rows):
    result = []
    for row in rows:
        prices = {field: float(row[field]) for field in ("open", "high", "low", "close")}
        if not all(math.isfinite(value) and value > 0 for value in prices.values()):
            raise ValueError("invalid price")
        result.append({**row, **prices})
    return result


COMBINED_SCHEMA = "AQN-IFIND-MINUTE-OBSERVATION/2"
COMBINED_SECURITY_SCHEMA = "AQN-IFIND-MINUTE-OBSERVATION/3"
SECURITY_RESPONSE_FILE = "security-response.json"
COMBINED_SCHEMAS = (COMBINED_SCHEMA, COMBINED_SECURITY_SCHEMA)
OBSERVATION_SCHEMAS = (SCHEMA, *COMBINED_SCHEMAS)
COMBINED_CONTRACT = {"provider_id": "IFIND", "provider_contract_id": "ifind_minute_observation",
    "adapter_version": "AQN-IFIND-MINUTE-OBSERVATION/2", "upstream": "THS_QUANTAPI_HIGH_FREQUENCY",
    "endpoint": "/high_frequency", "interval": "1m", "adjust": "raw", "timezone": "Asia/Shanghai"}
COMBINED_BOUNDARY = {**BOUNDARY, "evidence_class": "IFIND_MINUTE_RAW_OBSERVATION", "timestamp_basis": "UNVERIFIED"}
COMBINED_FIELDS = ("open", "high", "low", "close", "volume_raw", "amount_raw")


def build_combined_manifest(source, raw, expected_rows, *, security_raw=None):
    from .ifind_history import parse_ifind_minute_observation_response, parse_ifind_security_response
    if (any(source.get(k) != v for k, v in COMBINED_CONTRACT.items()) or source.get("status") != "AVAILABLE"
            or any(type(source.get(k)) is not type(v) or source.get(k) != v for k, v in COMBINED_BOUNDARY.items() if k != "evidence_class")):
        raise ValueError("combined source")
    evidence = source.get("response_evidence")
    if (type(raw) is not bytes or not 0 < len(raw) <= MAX_RESPONSE_BYTES or type(evidence) is not dict
            or evidence.get("kind") != "HTTP_RESPONSE_BYTES" or evidence.get("sha256") != hashlib.sha256(raw).hexdigest()):
        raise ValueError("combined bytes")
    security = source.get("security")
    if security is not None:
        if type(security) is not dict or type(security_raw) is not bytes or not 0 < len(security_raw) <= MAX_RESPONSE_BYTES:
            raise ValueError("security bytes required")
        verified = parse_ifind_security_response(security_raw, query=security["query"], symbol=source["symbol"])
        if any(security.get(k) != v for k,v in verified.items()) or security.get("response_sha256") != hashlib.sha256(security_raw).hexdigest():
            raise ValueError("security identity")
    elif security_raw is not None:
        raise ValueError("unexpected security bytes")
    rows, _ = parse_ifind_minute_observation_response(raw, symbol=source["symbol"], start=source["requested_start"], end=source["requested_end"],
        security_response=security_raw, security_query=security["query"] if security else None)
    if not rows or rows != expected_rows:
        raise ValueError("combined rows changed")
    manifest = {"schema_id": COMBINED_SCHEMA, "symbol": source["symbol"],
        "start": source["requested_start"], "end": source["requested_end"],
        "created_at": source["acquired_at_end"], "acquired_at_start": source["acquired_at_start"],
        "label": "iFinD " + source["symbol"] + " " + source["requested_start"][:10],
        "response_file": RESPONSE_FILE, "response_sha256": evidence["sha256"], "bar_count": len(rows),
        "contract": COMBINED_CONTRACT, "source_revision": source["source_revision"],
        "source_revision_status": source["source_revision_status"], "request_timeformat": "", **COMBINED_BOUNDARY}
    if security is not None:
        manifest.update(schema_id=COMBINED_SECURITY_SCHEMA, security=dict(security), security_response_file=SECURITY_RESPONSE_FILE)
    value = _digest(manifest)
    manifest.update(content_digest=value, dataset_id="mrd_" + value[:32])
    return validate_combined_manifest(manifest, manifest["dataset_id"])


def validate_combined_manifest(manifest, dataset_id):
    from datetime import datetime
    from .ifind_history import _minute_session_time
    keys = {"schema_id", "symbol", "start", "end", "created_at", "acquired_at_start", "label", "response_file",
            "response_sha256", "bar_count", "contract", "source_revision", "source_revision_status",
            "content_digest", "dataset_id", *COMBINED_BOUNDARY}
    if type(manifest) is dict and "request_timeformat" in manifest:
        keys.add("request_timeformat")
        if type(manifest["request_timeformat"]) is not str or manifest["request_timeformat"] != "":
            raise ValueError("combined request contract")
    selected = type(manifest) is dict and manifest.get("schema_id") == COMBINED_SECURITY_SCHEMA
    if selected:
        keys |= {"security", "security_response_file"}
    if (type(manifest) is not dict or set(manifest) != keys or manifest.get("schema_id") not in COMBINED_SCHEMAS
            or manifest.get("dataset_id") != dataset_id or manifest.get("contract") != COMBINED_CONTRACT
            or any(type(manifest.get(k)) is not type(v) or manifest.get(k) != v for k,v in COMBINED_BOUNDARY.items())
            or type(manifest.get("symbol")) is not str or re.fullmatch(r"[0-9]{6}\.(SH|SZ|BJ)" if selected else r"[0-9]{6}\.(SH|SZ)",manifest["symbol"]) is None
            or manifest.get("response_file") != RESPONSE_FILE or type(manifest.get("response_sha256")) is not str
            or re.fullmatch(r"[a-f0-9]{64}", manifest["response_sha256"]) is None
            or type(manifest.get("bar_count")) is not int or not 1 <= manifest["bar_count"] <= 1440):
        raise ValueError("combined manifest")
    status, revision = manifest["source_revision_status"], manifest["source_revision"]
    if (status == "TRACKED" and (type(revision) is not str or re.fullmatch(r"dsr_[a-f0-9]{32}", revision) is None)
            or status not in {"TRACKED", "LEGACY_UNTRACKED", "EXTERNAL_ENV_UNTRACKED", "UNSAVED"}
            or (status != "TRACKED" and revision is not None)):
        raise ValueError("combined revision")
    begin, end = _minute_time(manifest["start"]), _minute_time(manifest["end"])
    if (manifest["start"] != begin.isoformat() or manifest["end"] != end.isoformat() or begin.date() != end.date()
            or begin > end or not _minute_session_time(begin) or not _minute_session_time(end)
            or manifest["label"] != "iFinD " + manifest["symbol"] + " " + manifest["start"][:10]):
        raise ValueError("combined range")
    first, last = (datetime.fromisoformat(manifest[k].replace("Z", "+00:00")) for k in ("acquired_at_start", "created_at"))
    if first.tzinfo is None or last.tzinfo is None or first > last:
        raise ValueError("combined acquisition time")
    if selected:
        from .ifind_history import validate_security_query
        sec = manifest["security"]
        if (type(sec) is not dict or set(sec) != {"query", "name", "symbol", "verification", "response_sha256", "acquired_at_start", "retrieved_at"}
                or manifest["security_response_file"] != SECURITY_RESPONSE_FILE or sec["symbol"] != manifest["symbol"]
                or sec["verification"] != "IFIND_GET_ENTITIES_RECHECKED"
                or type(sec["name"]) is not str or not 1 <= len(sec["name"]) <= 128 or sec["name"] != sec["name"].strip()
                or any(ord(c) < 32 or ord(c) == 127 for c in sec["name"])
                or type(sec["response_sha256"]) is not str or re.fullmatch(r"[a-f0-9]{64}",sec["response_sha256"]) is None):
            raise ValueError("security manifest")
        validate_security_query(sec["query"])
        search_first, search_last = (datetime.fromisoformat(sec[k].replace("Z", "+00:00")) for k in ("acquired_at_start", "retrieved_at"))
        if search_first.tzinfo is None or search_last.tzinfo is None or not search_first <= search_last <= first:
            raise ValueError("security acquisition time")
    value = _digest(manifest)
    if manifest["content_digest"] != value or dataset_id != "mrd_" + value[:32]:
        raise ValueError("combined digest")
    return manifest


def combined_summary(manifest):
    return {**({"security": dict(manifest["security"])} if manifest["schema_id"] == COMBINED_SECURITY_SCHEMA else {}),
        "observation_id": manifest["dataset_id"], "dataset_id": manifest["dataset_id"],
        "content_digest": manifest["content_digest"], "provider_id": "IFIND", "symbol": manifest["symbol"],
        "interval": "1m", "requested_start": manifest["start"], "requested_end": manifest["end"],
        "retrieved_at": manifest["created_at"], "acquired_at_start": manifest["acquired_at_start"],
        "bar_count": manifest["bar_count"], "response_sha256": manifest["response_sha256"],
        "source_revision": manifest["source_revision"], "source_revision_status": manifest["source_revision_status"],
        **COMBINED_BOUNDARY}


def read_combined_observation(manifest, raw, *, security_raw=None):
    from .ifind_history import parse_stored_ifind_minute_observation_response, parse_ifind_security_response
    validate_combined_manifest(manifest, manifest["dataset_id"])
    if type(raw) is not bytes or not 0 < len(raw) <= MAX_RESPONSE_BYTES or hashlib.sha256(raw).hexdigest() != manifest["response_sha256"]:
        raise ValueError("combined bytes changed")
    security = manifest.get("security")
    if security is not None:
        if (type(security_raw) is not bytes or not 0 < len(security_raw) <= MAX_RESPONSE_BYTES
                or hashlib.sha256(security_raw).hexdigest() != security["response_sha256"]):
            raise ValueError("security bytes changed")
        verified = parse_ifind_security_response(security_raw, query=security["query"], symbol=manifest["symbol"])
        if any(security[k] != v for k,v in verified.items()):
            raise ValueError("security identity changed")
    elif security_raw is not None:
        raise ValueError("unexpected security bytes")
    rows, missing = parse_stored_ifind_minute_observation_response(raw, symbol=manifest["symbol"], start=manifest["start"], end=manifest["end"],
        security_response=security_raw, security_query=security["query"] if security else None,
        request_timeformat=manifest.get("request_timeformat", "BeiJingTime"))
    if len(rows) != manifest["bar_count"]:
        raise ValueError("combined count")
    return {"provider_id": "IFIND", "symbol": manifest["symbol"], "interval": "1m", "rows": rows,
        "missing": missing, "observation": combined_summary(manifest),
        "source": {**COMBINED_CONTRACT, **combined_summary(manifest), "status": "AVAILABLE"},
        "cache_status": "STORED_RAW_OBSERVATION", **COMBINED_BOUNDARY}
