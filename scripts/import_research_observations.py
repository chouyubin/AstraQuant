"""Import the fixed C72 research observation into the original history cache.

This is an offline importer for one already-saved HITHINK response. It never
constructs a provider, reads profile settings, or performs source I/O.
"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any, Mapping

from aq_next.data.backtest_history_cache import BacktestHistoryCache
from aq_next.data.backtest_history_providers import BacktestHistoryProvider
from aq_next.persistence.profile_lease import ProfileLease


REPO_ROOT = Path(__file__).resolve().parents[1]
DATA_ROOT = REPO_ROOT / "work" / "d6-real-history-paper-c71" / "data"
INPUT_ROOT = DATA_ROOT / "research-input"
MANIFEST_NAME = "manifest.success-20261016T053233Z.json"
RAW_NAME = "provider-response.success-20261016T053233Z.bin"
BARS_NAME = "research-bars.canonical.success-20261016T053233Z.json"
PAYLOAD_NAME = "research-payload.success-20261016T053233Z.json"
OBSERVATION_PROVIDER_ID = "HITHINK_FINANCE_API"
EXPECTED_PROVIDER_RESPONSE_SHA256 = "902e8cd12fcd2ccdedc12dab46a3425dc01eee10c3a770b346941338bedc7a5e"
EXPECTED_CANONICAL_BARS_SHA256 = "5ca8d0afb6764e5fa65bf3e663108a60f264c972c7938c500a8747b00fa5a20d"
EXPECTED_RESEARCH_PAYLOAD_SHA256 = "7259a048ac025c0dbfa89921cf25d1a598033668a6bbf864850bae946eeee070"


class ResearchObservationImportError(RuntimeError):
    """Stable offline import failure without echoing source or profile content."""


def _fail(code: str) -> None:
    raise ResearchObservationImportError(code)


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _read_json(path: Path) -> tuple[bytes, Any]:
    try:
        raw = path.read_bytes()
        return raw, json.loads(raw)
    except (OSError, ValueError, UnicodeError) as exc:
        raise ResearchObservationImportError("RESEARCH_INPUT_UNREADABLE") from exc


def _verify_fixed_artifacts() -> tuple[dict[str, Any], list[dict[str, Any]], bytes]:
    manifest_bytes, manifest_value = _read_json(INPUT_ROOT / MANIFEST_NAME)
    del manifest_bytes
    if not isinstance(manifest_value, Mapping):
        _fail("RESEARCH_MANIFEST_INVALID")
    manifest = dict(manifest_value)
    scope = manifest.get("requested_scope")
    dispatch = manifest.get("effective_upstream_request")
    if not isinstance(scope, Mapping) or not isinstance(dispatch, Mapping):
        _fail("RESEARCH_MANIFEST_INVALID")
    dispatch_evidence = dispatch.get("dispatch_evidence")
    if not isinstance(dispatch_evidence, Mapping):
        _fail("RESEARCH_DISPATCH_EVIDENCE_INVALID")
    expected_scope = {
        "symbol": "600000.SH",
        "interval": "1d",
        "adjustment": "none",
        "effective_begin": "2026-07-28",
        "effective_end": "2026-10-16",
        "requested_limit": 20,
    }
    if (
        manifest.get("acquisition_status") != "SUCCESS"
        or manifest.get("connection_use") != "RESEARCH_INPUT_ONLY"
        or manifest.get("row_count") != 20
        or manifest.get("first_failure") is not None
        or scope != expected_scope
        or dispatch.get("attempts_started") != 1
        or dispatch_evidence.get("provider_id") != OBSERVATION_PROVIDER_ID
        or dispatch_evidence.get("status") != 200
        or dispatch_evidence.get("method") != "GET"
        or dispatch_evidence.get("path") != "/api/a-share/prices/historical"
        or manifest.get("rights_status") != "UNKNOWN"
        or manifest.get("publisher_available_at_status") != "UNKNOWN"
        or manifest.get("source_revision_status") != "UNKNOWN"
        or manifest.get("data_quality", {}).get("daily_bar_finality_status") != "UNKNOWN"
        or manifest.get("local_retrieval_times_are_publisher_available_at") is not False
        or manifest.get("paper_data_eligible") is not False
        or manifest.get("display_only") is not True
        or manifest.get("execution_evidence") is not False
    ):
        _fail("RESEARCH_MANIFEST_SCOPE_OR_STATUS_INVALID")

    files = manifest.get("files")
    expected_files = {
        "provider_response": RAW_NAME,
        "canonical_bars": BARS_NAME,
        "research_payload": PAYLOAD_NAME,
    }
    if not isinstance(files, Mapping):
        _fail("RESEARCH_ARTIFACT_INDEX_INVALID")
    artifacts: dict[str, bytes] = {}
    for key, expected_name in expected_files.items():
        descriptor = files.get(key)
        if not isinstance(descriptor, Mapping) or descriptor.get("file") != expected_name:
            _fail("RESEARCH_ARTIFACT_INDEX_INVALID")
        try:
            artifact_bytes = (INPUT_ROOT / expected_name).read_bytes()
        except OSError as exc:
            raise ResearchObservationImportError("RESEARCH_INPUT_UNREADABLE") from exc
        if (
            descriptor.get("bytes") != len(artifact_bytes)
            or descriptor.get("sha256") != _sha256(artifact_bytes)
        ):
            _fail("RESEARCH_ARTIFACT_HASH_INVALID")
        artifacts[key] = artifact_bytes
    if (
        files["provider_response"].get("sha256") != EXPECTED_PROVIDER_RESPONSE_SHA256
        or files["canonical_bars"].get("sha256") != EXPECTED_CANONICAL_BARS_SHA256
        or files["research_payload"].get("sha256") != EXPECTED_RESEARCH_PAYLOAD_SHA256
    ):
        _fail("RESEARCH_ARTIFACT_IDENTITY_INVALID")

    try:
        bars = json.loads(artifacts["canonical_bars"])
        payload = json.loads(artifacts["research_payload"])
    except (ValueError, UnicodeError) as exc:
        raise ResearchObservationImportError("RESEARCH_ARTIFACT_JSON_INVALID") from exc
    if (
        not isinstance(bars, list)
        or not all(isinstance(row, Mapping) for row in bars)
        or not isinstance(payload, Mapping)
        or payload.get("symbol") != "600000.SH"
        or payload.get("instrument_id") != "CN.SH.600000"
        or payload.get("interval") != "1d"
        or payload.get("bars") != bars
        or not isinstance(payload.get("data"), Mapping)
    ):
        _fail("RESEARCH_PAYLOAD_SCOPE_INVALID")
    payload_data = payload["data"]
    if (
        payload_data.get("provider_id") != OBSERVATION_PROVIDER_ID
        or payload_data.get("provider_contract_id") != dispatch_evidence.get("contract_id")
        or payload_data.get("source_available_at") is not None
        or payload_data.get("source_revision_status") != "UNKNOWN"
        or payload_data.get("paper_data_eligible") is not False
        or payload_data.get("execution_evidence") is not False
        or payload_data.get("display_only") is not True
        or payload_data.get("fresh_at_is_publisher_availability") is not False
    ):
        _fail("RESEARCH_PAYLOAD_STATUS_INVALID")

    dates = [row.get("time") for row in bars]
    per_row_hashes = manifest.get("per_row_hashes")
    if (
        len(bars) != 20
        or dates != manifest.get("actual_row_dates")
        or len(set(dates)) != len(dates)
        or not isinstance(per_row_hashes, list)
        or len(per_row_hashes) != len(bars)
    ):
        _fail("RESEARCH_ROW_SET_INVALID")
    for index, row in enumerate(bars):
        digest = _sha256(json.dumps(
            dict(row), sort_keys=True, separators=(",", ":"),
            ensure_ascii=False, allow_nan=False,
        ).encode("utf-8"))
        hash_entry = per_row_hashes[index]
        if (
            not isinstance(hash_entry, Mapping)
            or hash_entry.get("row_date") != dates[index]
            or hash_entry.get("canonical_sha256") != digest
            or row.get("provider_id") != OBSERVATION_PROVIDER_ID
            or row.get("provider_contract_id") != dispatch_evidence.get("contract_id")
            or row.get("source") != "HITHINK_FUYAO"
            or row.get("upstream") != "HITHINK_FUYAO"
            or row.get("source_available_at") is not None
            or row.get("raw_row_sha256") is not None
            or "amount" in row
        ):
            _fail("RESEARCH_ROW_HASH_OR_SOURCE_INVALID")
    canonical_hash = _sha256(artifacts["canonical_bars"])
    if (
        canonical_hash != manifest.get("canonical_bars_sha256")
        or _sha256(artifacts["provider_response"]) != manifest.get("provider_response_sha256")
        or _sha256(artifacts["provider_response"]) != dispatch_evidence.get("payload_hash")
    ):
        _fail("RESEARCH_MANIFEST_HASH_INVALID")
    return manifest, [dict(row) for row in bars], artifacts["provider_response"]


def _observation_record(manifest: Mapping[str, Any]) -> dict[str, Any]:
    scope = manifest["requested_scope"]
    dispatch = manifest["effective_upstream_request"]["dispatch_evidence"]
    received = manifest["response_received_at_local"]
    files = manifest["files"]
    return {
        "replay_identity": "OBSERVATION/REPLAY",
        "evidence_class": "SOURCE_RESEARCH_INPUT_ONLY",
        "acquisition_status": "SUCCESS",
        "provider_id": OBSERVATION_PROVIDER_ID,
        "provider_contract_id": dispatch["contract_id"],
        "upstream": "HITHINK_FUYAO",
        "symbol": scope["symbol"],
        "instrument_id": "CN.SH.600000",
        "interval": scope["interval"],
        "requested_scope": dict(scope),
        "source_adjustment": scope["adjustment"],
        "adjustment": "raw",
        "adjustment_mapping": "none->raw",
        "begin_date": scope["effective_begin"],
        "end_date": scope["effective_end"],
        "actual_row_dates": list(manifest["actual_row_dates"]),
        "manifest_per_row_hashes": [dict(item) for item in manifest["per_row_hashes"]],
        "attempts_started": manifest["effective_upstream_request"]["attempts_started"],
        "dispatch_method": dispatch["method"],
        "dispatch_host": dispatch["host"],
        "dispatch_path": dispatch["path"],
        "acquisition_started_at_local": dict(manifest["acquisition_started_at_local"]),
        "dispatched_at": dispatch["dispatched_at"],
        "response_received_at_local": dict(received),
        "retrieved_at": received["shanghai"],
        "local_retrieval_times_are_publisher_available_at": False,
        "publisher_available_at_status": "UNKNOWN",
        "source_available_at": None,
        "source_available_at_status": "UNKNOWN",
        "source_revision_id": None,
        "source_revision_status": "UNKNOWN",
        "daily_bar_finality_status": "UNKNOWN",
        "rights_status": "UNKNOWN",
        "amount_status": "NOT_PROVIDED",
        "raw_row_sha256_status": "NOT_PROVIDED",
        "http_status": dispatch["status"],
        "request_digest": dispatch["request_digest"],
        "provider_response_sha256": files["provider_response"]["sha256"],
        "canonical_bars_sha256": files["canonical_bars"]["sha256"],
        "research_payload_sha256": files["research_payload"]["sha256"],
        "source_artifact_files": {
            key: dict(value) for key, value in files.items()
        },
        "paper_data_eligible": False,
        "display_only": True,
        "execution_evidence": False,
    }


def _require_data_child(path: Path) -> Path:
    root = DATA_ROOT.resolve()
    candidate = path.resolve()
    try:
        candidate.relative_to(root)
    except ValueError as exc:
        raise ResearchObservationImportError("OUTPUT_PATH_OUTSIDE_C72_DATA") from exc
    return candidate


def _replay_view(
    *, cache_path: Path, profile_root: Path, symbol: str,
    begin_date: str, end_date: str,
) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any]]:
    lease = ProfileLease.acquire(profile_root)
    try:
        cache = BacktestHistoryCache(
            cache_path, profile_lease=lease, read_only=True,
        )
        # replay_view is a pure cache read; this binding is not used to fetch.
        provider = BacktestHistoryProvider(cache, source="EFINANCE")
        view = provider.observation_replay_view(
            symbol, end_date, (begin_date, end_date), adjust="raw",
        )
        ordinary_view = provider.replay_view(
            symbol, end_date, (begin_date, end_date), adjust="raw",
        )
        chain = cache.verify_historical_source_receipts()
        return view, chain, ordinary_view
    finally:
        lease.close()


def import_fixed_observation(output_root: Path = DATA_ROOT / "observation-replay") -> dict[str, Any]:
    """Validate, import, and cold-reopen the fixed saved 20-row artifact."""
    output_root = _require_data_child(Path(output_root))
    profile_root = output_root / "profile"
    cache_path = profile_root / "data" / "backtest" / "history-cache.sqlite3"
    manifest, source_rows, raw_response = _verify_fixed_artifacts()
    record = _observation_record(manifest)

    profile_root.mkdir(parents=True, exist_ok=True)
    lease = ProfileLease.acquire(profile_root)
    try:
        cache = BacktestHistoryCache(cache_path, profile_lease=lease)
        cache.initialize_storage()
        write = cache.write_observation_replay(record, source_rows, raw_response)
        provider = BacktestHistoryProvider(cache, source="EFINANCE")
        first_view = provider.observation_replay_view(
            record["symbol"], record["end_date"],
            (record["begin_date"], record["end_date"]), adjust="raw",
        )
        first_ordinary_view = provider.replay_view(
            record["symbol"], record["end_date"],
            (record["begin_date"], record["end_date"]), adjust="raw",
        )
    finally:
        lease.close()

    reopened_view, chain, ordinary_view = _replay_view(
        cache_path=cache_path,
        profile_root=profile_root,
        symbol=record["symbol"],
        begin_date=record["begin_date"],
        end_date=record["end_date"],
    )
    expected_dates = list(manifest["actual_row_dates"])
    actual_dates = [row.get("date") for row in reopened_view.get("rows", ())]
    lineage = reopened_view.get("source_lineage", {})
    if (
        actual_dates != expected_dates
        or len(set(actual_dates)) != 20
        or len(reopened_view.get("rows", ())) != 20
        or first_view != reopened_view
        or first_ordinary_view != ordinary_view
        or ordinary_view.get("rows")
        or ordinary_view.get("source_lineage", {}).get("rows")
        or ordinary_view.get("source_lineage", {}).get("replay_identity") is not None
        or chain.get("status") != "VERIFIED"
        or chain.get("count") != 1
        or lineage.get("replay_identity") != "OBSERVATION/REPLAY"
        or lineage.get("evidence_class") != "SOURCE_RESEARCH_INPUT_ONLY"
        or lineage.get("paper_data_eligible") is not False
        or len(lineage.get("rows", ())) != 20
        or reopened_view.get("paper_data_eligible") is not False
    ):
        _fail("OBSERVATION_REPLAY_COLD_REOPEN_INVALID")
    return {
        "cache_path": str(cache_path),
        "write": write,
        "receipt_chain": chain,
        "row_count": len(actual_dates),
        "row_dates": actual_dates,
        "replay_identity": lineage["replay_identity"],
        "evidence_class": lineage["evidence_class"],
        "paper_data_eligible": False,
        "cold_reopen_consistent": True,
        "ordinary_rows_excluded": True,
        "replay_view": reopened_view,
    }


def main() -> int:
    try:
        result = import_fixed_observation()
    except ResearchObservationImportError as exc:
        print(json.dumps({"status": "FAILED", "error_code": str(exc)}, sort_keys=True))
        return 2
    print(json.dumps({
        "status": "SUCCESS",
        "cache_path": result["cache_path"],
        "row_count": result["row_count"],
        "write": result["write"]["write"],
        "receipt_chain": result["receipt_chain"],
        "replay_identity": result["replay_identity"],
        "paper_data_eligible": False,
        "cold_reopen_consistent": result["cold_reopen_consistent"],
        "ordinary_rows_excluded": result["ordinary_rows_excluded"],
    }, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
