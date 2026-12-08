"""Validate the coordinator-released D6 observation input or run its five roles.

The default command performs offline validation against the read-only,
observation-qualified history cache. ``--execute-model`` is the sole path that
opens the exact configured CONFIG/6 account and invokes the existing
observation operation. Neither path fetches data, copies provider credentials,
enables the scheduler, or reports Paper/Broker/Live readiness.
"""

from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
import hashlib
import importlib.util
import json
from pathlib import Path
import re
import uuid
from typing import Any, Mapping


_ROOT = Path(__file__).resolve().parents[1]
_DEFAULT_INPUT_ROOT = (
    _ROOT / "work" / "d6-real-history-paper-c71" / "data" / "research-input"
)
_DEFAULT_MANIFEST = "manifest.success-20261016T053233Z.json"
_DEFAULT_OUTPUT_ROOT = (
    _ROOT / "work" / "d6-real-history-paper-c71" / "model" / "observation-results"
)
_DEFAULT_ACCOUNT_PROFILE = (
    _ROOT / "work" / "d6-real-history-paper-c71" / "model" / "observation-account"
)
_DEFAULT_MODEL_SOURCE_PROFILE = Path(
    r"C:\Users\Ran-Dell\AppData\Local\AstraQuant-Next\profile"
)
_DEFAULT_OBSERVATION_CACHE_PROFILE = (
    _ROOT / "work" / "d6-real-history-paper-c71" / "data" / "observation-replay" / "profile"
)
_SAFE_CODE = re.compile(r"^[A-Z][A-Z0-9_]{0,95}$")
_SAFE_STAGE = re.compile(r"^[A-Z][A-Z0-9_]{0,63}$")
_SAFE_ERROR_TYPE = re.compile(r"^[A-Za-z][A-Za-z0-9_]{0,95}$")


class ObservationDriverError(RuntimeError):
    """A safe driver failure with a stable public code."""

    def __init__(
        self, code: str, *, stage: str | None = None, error_type: str | None = None,
    ) -> None:
        if type(code) is not str or _SAFE_CODE.fullmatch(code) is None:
            code = "D6_RESEARCH_OBSERVATION_FAILED"
        super().__init__(code)
        self.code = code
        self.stage = stage if type(stage) is str and _SAFE_STAGE.fullmatch(stage) else None
        self.error_type = (
            error_type
            if type(error_type) is str and _SAFE_ERROR_TYPE.fullmatch(error_type)
            else None
        )


def _public_error(exc: BaseException) -> dict[str, str]:
    code = getattr(exc, "code", None)
    stage = getattr(exc, "stage", None)
    error_type = getattr(exc, "error_type", None)
    return {
        "stage": stage if type(stage) is str and _SAFE_STAGE.fullmatch(stage) else "DRIVER",
        "type": (
            error_type
            if type(error_type) is str and _SAFE_ERROR_TYPE.fullmatch(error_type)
            else type(exc).__name__[:96]
        ),
        "code": code if type(code) is str and _SAFE_CODE.fullmatch(code) else "D6_RESEARCH_OBSERVATION_FAILED",
    }


def _load_loader_module():
    loader_path = _DEFAULT_INPUT_ROOT / "load_research_input.py"
    spec = importlib.util.spec_from_file_location("aqn_d6_research_input_loader", loader_path)
    if spec is None or spec.loader is None:
        raise ObservationDriverError("D6_RESEARCH_INPUT_LOADER_UNAVAILABLE")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    if not callable(getattr(module, "load_research_input", None)):
        raise ObservationDriverError("D6_RESEARCH_INPUT_LOADER_UNAVAILABLE")
    return module


def load_released_input(
    input_root: str | Path = _DEFAULT_INPUT_ROOT,
    manifest_file: str = _DEFAULT_MANIFEST,
) -> tuple[dict[str, Any], str]:
    """Verify the released local files and hashes without using file bars as input."""
    root = Path(input_root).expanduser().resolve(strict=True)
    if type(manifest_file) is not str or Path(manifest_file).name != manifest_file:
        raise ObservationDriverError("D6_RESEARCH_INPUT_MANIFEST_NAME_INVALID")
    manifest_path = root / manifest_file
    try:
        manifest_bytes = manifest_path.read_bytes()
    except OSError:
        raise ObservationDriverError("D6_RESEARCH_INPUT_MANIFEST_UNAVAILABLE") from None
    manifest_sha256 = hashlib.sha256(manifest_bytes).hexdigest()
    try:
        loader = _load_loader_module()
        loaded = loader.load_research_input(root, manifest_file=manifest_file)
    except Exception as exc:
        code = getattr(exc, "code", None)
        if type(code) is str and _SAFE_CODE.fullmatch(code):
            raise ObservationDriverError(code) from None
        message = str(exc)
        match = re.match(r"^([A-Z][A-Z0-9_]{0,95})(?::|$)", message)
        if match:
            raise ObservationDriverError(match.group(1)) from None
        raise ObservationDriverError("D6_RESEARCH_INPUT_INVALID") from None
    return loaded, manifest_sha256


def _cache_observation_view(manifest: Mapping[str, Any]) -> dict[str, Any]:
    """Read the fixed D6 observation cache through its explicit replay API.

    This path holds the cache profile Lease and opens SQLite read-only.  The
    provider's source binding is constructor-only; this method never calls a
    provider fetch method, and the returned source identity comes from the
    verified observation receipt chain.
    """
    from aq_next.data.backtest_history_cache import BacktestHistoryCache, PROVIDER_IDS
    from aq_next.data.backtest_history_providers import BacktestHistoryProvider
    from aq_next.persistence.profile_lease import ProfileLease

    profile = _DEFAULT_OBSERVATION_CACHE_PROFILE
    if profile.is_symlink():
        raise ObservationDriverError("D6_OBSERVATION_CACHE_PROFILE_PATH_UNTRUSTED")
    try:
        profile = profile.resolve(strict=True)
    except OSError:
        raise ObservationDriverError("D6_OBSERVATION_CACHE_PROFILE_NOT_READY") from None
    if _ROOT not in profile.parents:
        raise ObservationDriverError("D6_OBSERVATION_CACHE_PROFILE_PATH_UNTRUSTED")
    scope = manifest.get("requested_scope")
    dates = manifest.get("actual_row_dates")
    if (
        type(scope) is not dict
        or type(dates) is not list
        or not dates
        or any(type(day) is not str for day in dates)
    ):
        raise ObservationDriverError("D6_OBSERVATION_CACHE_RELEASE_SCOPE_INVALID")

    lease = None
    try:
        lease = ProfileLease.acquire(profile)
        cache = BacktestHistoryCache(
            profile / "data" / "backtest" / "history-cache.sqlite3",
            profile_lease=lease,
            read_only=True,
        )
        # The source field is not consulted by observation_replay_view.  The
        # receipt is the authority for the actual HITHINK source identity.
        provider = BacktestHistoryProvider(cache, source=PROVIDER_IDS[0])
        view = provider.observation_replay_view(
            scope["symbol"],
            scope["effective_end"],
            (scope["effective_begin"], scope["effective_end"]),
            adjust="raw",
            expected_dates=dates,
        )
        if type(view) is not dict:
            raise ObservationDriverError("D6_OBSERVATION_CACHE_VIEW_INVALID")
        return view
    except ObservationDriverError:
        raise
    except Exception as exc:
        code = getattr(exc, "code", None)
        if type(code) is str and _SAFE_CODE.fullmatch(code):
            raise ObservationDriverError(code) from None
        raise ObservationDriverError("D6_OBSERVATION_CACHE_READ_FAILED") from None
    finally:
        if lease is not None:
            try:
                lease.close()
            except Exception:
                raise ObservationDriverError(
                    "D6_OBSERVATION_CACHE_LEASE_CLOSE_FAILED"
                ) from None


def _canonical_cache_decimal(value: Any) -> str:
    if isinstance(value, bool) or not isinstance(value, (int, float, str, Decimal)):
        raise ObservationDriverError("D6_OBSERVATION_CACHE_ROW_INVALID")
    try:
        parsed = Decimal(str(value))
    except (InvalidOperation, ValueError):
        raise ObservationDriverError("D6_OBSERVATION_CACHE_ROW_INVALID") from None
    if not parsed.is_finite() or parsed <= 0:
        raise ObservationDriverError("D6_OBSERVATION_CACHE_ROW_INVALID")
    return format(parsed, "f")


def _cache_input_from_view(
    view: Mapping[str, Any], *, manifest: Mapping[str, Any],
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Validate observation-only lineage and project cache rows to the release DTO."""
    from aq_next.data.backtest_history_providers import is_future_leak

    scope = manifest.get("requested_scope")
    dates = manifest.get("actual_row_dates")
    row_hashes = manifest.get("per_row_hashes")
    files = manifest.get("files")
    if (
        type(scope) is not dict
        or type(dates) is not list
        or type(row_hashes) is not list
        or len(dates) != len(row_hashes)
        or type(files) is not dict
    ):
        raise ObservationDriverError("D6_OBSERVATION_CACHE_RELEASE_SCOPE_INVALID")
    begin = scope.get("effective_begin")
    end = scope.get("effective_end")
    symbol = scope.get("symbol")
    if (
        symbol != "600000.SH"
        or scope.get("interval") != "1d"
        or scope.get("adjustment") != "none"
        or type(begin) is not str
        or type(end) is not str
        or dates != sorted(set(dates))
        or len(dates) != 20
        or dates[-1] != end
    ):
        raise ObservationDriverError("D6_OBSERVATION_CACHE_RELEASE_SCOPE_INVALID")

    if (
        view.get("symbol") != symbol
        or view.get("adjust") != "raw"
        or view.get("as_of_date") != end
        or view.get("window") != {"begin_date": begin, "end_date": end}
        or view.get("from_cache") is not True
        or view.get("gap") is not False
        or view.get("gaps") != []
        or view.get("future_leak") is not None
        or view.get("replay_identity") != "OBSERVATION/REPLAY"
        or view.get("paper_data_eligible") is not False
    ):
        raise ObservationDriverError("D6_OBSERVATION_CACHE_NOT_QUALIFIED")
    try:
        if is_future_leak(view):
            raise ObservationDriverError("D6_OBSERVATION_CACHE_FUTURE_LEAK")
    except ObservationDriverError:
        raise
    except Exception:
        raise ObservationDriverError("D6_OBSERVATION_CACHE_VIEW_INVALID") from None

    rows = view.get("rows")
    lineage = view.get("source_lineage")
    if (
        type(rows) is not list
        or type(lineage) is not dict
        or len(rows) != len(dates)
        or lineage.get("schema_id") != "AQN-HISTORICAL-REPLAY-LINEAGE/1"
        or lineage.get("replay_identity") != "OBSERVATION/REPLAY"
        or lineage.get("paper_data_eligible") is not False
        or lineage.get("evidence_class") != "SOURCE_RESEARCH_INPUT_ONLY"
        or lineage.get("qualification_status") != "NOT_ESTABLISHED"
        or lineage.get("scope") != {
            "symbol": symbol,
            "adjustment": "raw",
            "begin_date": begin,
            "end_date": end,
        }
    ):
        raise ObservationDriverError("D6_OBSERVATION_CACHE_NOT_QUALIFIED")

    receipt_chain = lineage.get("receipt_chain")
    if (
        type(receipt_chain) is not dict
        or receipt_chain.get("status") != "VERIFIED"
        or receipt_chain.get("count") != 1
        or type(receipt_chain.get("head_digest")) is not str
        or re.fullmatch(r"[0-9a-f]{64}", receipt_chain["head_digest"]) is None
        or view.get("source_receipts") != receipt_chain
    ):
        raise ObservationDriverError("D6_OBSERVATION_CACHE_RECEIPT_CHAIN_INVALID")

    expected_by_date: dict[str, str] = {}
    for index, item in enumerate(row_hashes):
        if (
            type(item) is not dict
            or item.get("row_date") != dates[index]
            or type(item.get("canonical_sha256")) is not str
        ):
            raise ObservationDriverError("D6_OBSERVATION_CACHE_RELEASE_ROWS_INVALID")
        expected_by_date[item["row_date"]] = item["canonical_sha256"]

    lineage_rows = lineage.get("rows")
    if type(lineage_rows) is not list or len(lineage_rows) != len(dates):
        raise ObservationDriverError("D6_OBSERVATION_CACHE_ROW_LINK_INVALID")
    lineage_by_date: dict[str, dict[str, Any]] = {}
    for item in lineage_rows:
        if type(item) is not dict or type(item.get("date")) is not str:
            raise ObservationDriverError("D6_OBSERVATION_CACHE_ROW_LINK_INVALID")
        if item["date"] in lineage_by_date:
            raise ObservationDriverError("D6_OBSERVATION_CACHE_ROW_LINK_INVALID")
        lineage_by_date[item["date"]] = item
    if set(lineage_by_date) != set(dates):
        raise ObservationDriverError("D6_OBSERVATION_CACHE_ROW_LINK_INVALID")

    canonical_file = files.get("canonical_bars")
    response_file = files.get("provider_response")
    payload_file = files.get("research_payload")
    route = manifest.get("route_identity")
    if (
        any(type(item) is not dict for item in (canonical_file, response_file, payload_file))
        or type(route) is not dict
    ):
        raise ObservationDriverError("D6_OBSERVATION_CACHE_RELEASE_HASHES_INVALID")
    expected_canonical_sha = canonical_file.get("sha256")
    expected_response_sha = response_file.get("sha256")
    expected_payload_sha = payload_file.get("sha256")

    projected: list[dict[str, Any]] = []
    row_link_bindings: list[dict[str, Any]] = []
    receipt_identity: tuple[int, str, str] | None = None
    receipt_metadata: dict[str, Any] | None = None
    for index, (row, day) in enumerate(zip(rows, dates, strict=True)):
        if (
            type(row) is not dict
            or row.get("symbol") != symbol
            or row.get("date") != day
            or row.get("adjust") != "raw"
            or row.get("amount") is not None
        ):
            raise ObservationDriverError("D6_OBSERVATION_CACHE_ROW_INVALID")
        lineage_row = lineage_by_date[day]
        receipts = lineage_row.get("receipts")
        link = receipts[0].get("row_link") if type(receipts) is list and len(receipts) == 1 and type(receipts[0]) is dict else None
        receipt = receipts[0].get("receipt") if type(receipts) is list and len(receipts) == 1 and type(receipts[0]) is dict else None
        locator = receipts[0].get("evidence_locator") if type(receipts) is list and len(receipts) == 1 and type(receipts[0]) is dict else None
        identity = (
            receipts[0].get("receipt_sequence"),
            receipts[0].get("receipt_digest"),
            receipts[0].get("chain_digest"),
        ) if type(receipts) is list and len(receipts) == 1 and type(receipts[0]) is dict else None
        if (
            lineage_row.get("status") != "LINKED"
            or lineage_row.get("conflicting_receipts") != []
            or type(link) is not dict
            or type(receipt) is not dict
            or identity is None
            or type(identity[0]) is not int
            or identity[0] != 1
            or type(identity[1]) is not str
            or type(identity[2]) is not str
            or re.fullmatch(r"[0-9a-f]{64}", identity[1]) is None
            or re.fullmatch(r"[0-9a-f]{64}", identity[2]) is None
            or identity[2] != receipt_chain.get("head_digest")
            or type(locator) is not dict
            or locator.get("receipt_sequence") != identity[0]
            or locator.get("receipt_digest") != identity[1]
            or locator.get("evidence_sha256") != receipt.get("evidence_sha256")
        ):
            raise ObservationDriverError("D6_OBSERVATION_CACHE_ROW_LINK_INVALID")
        if receipt_identity is None:
            receipt_identity = identity
            receipt_metadata = receipt
        elif identity != receipt_identity or receipt != receipt_metadata:
            raise ObservationDriverError("D6_OBSERVATION_CACHE_ROW_LINK_INVALID")

        expected_row_sha = expected_by_date[day]
        stored_sha = lineage_row.get("cached_row_sha256")
        if (
            lineage_row.get("replay_identity") != "OBSERVATION/REPLAY"
            or lineage_row.get("evidence_class") != "SOURCE_RESEARCH_INPUT_ONLY"
            or lineage_row.get("paper_data_eligible") is not False
            or link.get("index") != index
            or link.get("source_row_sha256") != expected_row_sha
            or link.get("incoming_row_sha256") != stored_sha
            or link.get("stored_row_sha256") != stored_sha
            or link.get("cache_disposition") not in {"INSERTED", "IDENTICAL_EXISTING"}
        ):
            raise ObservationDriverError("D6_OBSERVATION_CACHE_ROW_LINK_INVALID")
        original_hashes = receipts[0].get("original_hashes")
        if (
            type(original_hashes) is not dict
            or original_hashes.get("source_row_sha256") != expected_row_sha
            or original_hashes.get("canonical_bars_sha256") != expected_canonical_sha
            or original_hashes.get("provider_response_sha256") != expected_response_sha
            or original_hashes.get("research_payload_sha256") != expected_payload_sha
        ):
            raise ObservationDriverError("D6_OBSERVATION_CACHE_ROW_LINK_INVALID")
        receipt_fields = (
            receipt.get("schema_id") == "AQN-HISTORICAL-OBSERVATION-REPLAY/1"
            and receipt.get("replay_identity") == "OBSERVATION/REPLAY"
            and receipt.get("evidence_class") == "SOURCE_RESEARCH_INPUT_ONLY"
            and receipt.get("symbol") == symbol
            and receipt.get("provider_id") == route.get("provider_id")
            and receipt.get("provider_contract_id") == route.get("provider_contract_id")
            and receipt.get("adjustment") == "raw"
            and receipt.get("begin_date") == begin
            and receipt.get("end_date") == end
            and receipt.get("outcome") == "SUCCESS"
            and receipt.get("acquisition_status") == "SUCCESS"
            and receipt.get("canonical_bars_sha256") == expected_canonical_sha
            and receipt.get("provider_response_sha256") == expected_response_sha
            and receipt.get("research_payload_sha256") == expected_payload_sha
            and receipt.get("rights_status") == "UNKNOWN"
            and receipt.get("source_available_at_status") == "UNKNOWN"
            and receipt.get("publisher_available_at_status") == "UNKNOWN"
            and receipt.get("source_revision_status") == "UNKNOWN"
            and receipt.get("daily_bar_finality_status") == "UNKNOWN"
            and receipt.get("amount_status") == "NOT_PROVIDED"
            and receipt.get("raw_row_sha256_status") == "NOT_PROVIDED"
            and receipt.get("source_available_at") is None
            and receipt.get("local_retrieval_times_are_publisher_available_at") is False
            and receipt.get("evidence_sha256") == expected_response_sha
            and receipt.get("paper_data_eligible") is False
            and receipt.get("display_only") is True
            and receipt.get("execution_evidence") is False
        )
        if not receipt_fields:
            raise ObservationDriverError("D6_OBSERVATION_CACHE_RECEIPT_INVALID")

        volume_value = row.get("volume")
        if isinstance(volume_value, bool) or not isinstance(volume_value, (int, float, str, Decimal)):
            raise ObservationDriverError("D6_OBSERVATION_CACHE_ROW_INVALID")
        try:
            volume_decimal = Decimal(str(volume_value))
        except (InvalidOperation, ValueError):
            raise ObservationDriverError("D6_OBSERVATION_CACHE_ROW_INVALID") from None
        if not volume_decimal.is_finite() or volume_decimal < 0 or volume_decimal != volume_decimal.to_integral_value():
            raise ObservationDriverError("D6_OBSERVATION_CACHE_ROW_INVALID")
        projected_row = {
            "close": _canonical_cache_decimal(row.get("close")),
            "high": _canonical_cache_decimal(row.get("high")),
            "low": _canonical_cache_decimal(row.get("low")),
            "open": _canonical_cache_decimal(row.get("open")),
            "provider_contract_id": receipt.get("provider_contract_id"),
            "provider_id": receipt.get("provider_id"),
            "raw_row_sha256": None,
            "source": receipt.get("upstream"),
            "source_available_at": None,
            "time": day,
            "upstream": receipt.get("upstream"),
            "volume": int(volume_decimal),
        }
        row_encoded = json.dumps(
            projected_row, ensure_ascii=False, sort_keys=True,
            separators=(",", ":"), allow_nan=False,
        ).encode("utf-8")
        row_sha = hashlib.sha256(row_encoded).hexdigest()
        if row_sha != expected_row_sha:
            raise ObservationDriverError("D6_OBSERVATION_CACHE_RELEASE_ROW_MISMATCH")
        projected.append(projected_row)
        row_link_bindings.append({
            "date": day,
            "source_row_sha256": link["source_row_sha256"],
            "incoming_row_sha256": link["incoming_row_sha256"],
            "stored_row_sha256": link["stored_row_sha256"],
            "cache_disposition": link["cache_disposition"],
        })

    if receipt_identity is None or receipt_metadata is None:
        raise ObservationDriverError("D6_OBSERVATION_CACHE_RECEIPT_INVALID")
    canonical_bytes = json.dumps(
        projected, ensure_ascii=False, sort_keys=True,
        separators=(",", ":"), allow_nan=False,
    ).encode("utf-8")
    canonical_sha = hashlib.sha256(canonical_bytes).hexdigest()
    if canonical_sha != expected_canonical_sha:
        raise ObservationDriverError("D6_OBSERVATION_CACHE_RELEASE_HASH_MISMATCH")
    consumption = {
        "source": "BACKTEST_HISTORY_OBSERVATION_REPLAY_CACHE",
        "cache_profile": "work/d6-real-history-paper-c71/data/observation-replay/profile",
        "read_only": True,
        "replay_identity": "OBSERVATION/REPLAY",
        "paper_data_eligible": False,
        "symbol": symbol,
        "adjust": "raw",
        "as_of_date": end,
        "window": {"begin_date": begin, "end_date": end},
        "row_count": len(projected),
        "canonical_bars_sha256": canonical_sha,
        "receipt_sequence": receipt_identity[0],
        "receipt_digest": receipt_identity[1],
        "chain_digest": receipt_identity[2],
        "receipt_chain_status": receipt_chain["status"],
        "row_link_bindings": row_link_bindings,
        "model_run_provenance": "CACHE_CONSUMPTION_THIS_DRIVER_INVOCATION_ONLY",
    }
    return projected, consumption


def load_cache_backed_input(
    input_root: str | Path = _DEFAULT_INPUT_ROOT,
    manifest_file: str = _DEFAULT_MANIFEST,
) -> tuple[dict[str, Any], str, dict[str, Any]]:
    """Validate the frozen release, then build the Model DTO from cache rows."""
    released, manifest_sha256 = load_released_input(input_root, manifest_file)
    view = _cache_observation_view(released["manifest"])
    bars, consumption = _cache_input_from_view(view, manifest=released["manifest"])
    cache_loaded = {"manifest": released["manifest"], "bars": bars}
    consumption["manifest_sha256"] = manifest_sha256
    try:
        from aq_next.paper_runtime_resources import issue_paper_research_observation_input

        issue_paper_research_observation_input(cache_loaded, manifest_sha256=manifest_sha256)
    except Exception as exc:
        code = getattr(exc, "code", None)
        if type(code) is str and _SAFE_CODE.fullmatch(code):
            raise ObservationDriverError(code) from None
        raise ObservationDriverError("D6_OBSERVATION_CACHE_RELEASE_BINDING_INVALID") from None
    return cache_loaded, manifest_sha256, consumption


def _input_summary(loaded: Mapping[str, Any], manifest_sha256: str) -> dict[str, Any]:
    manifest = loaded.get("manifest")
    bars = loaded.get("bars")
    if type(manifest) is not dict or type(bars) is not list or not bars:
        raise ObservationDriverError("D6_RESEARCH_INPUT_INVALID")
    dates = [row.get("time", "") for row in bars if type(row) is dict]
    return {
        "manifest_sha256": manifest_sha256,
        "schema": manifest.get("schema"),
        "acquisition_status": manifest.get("acquisition_status"),
        "connection_use": manifest.get("connection_use"),
        "symbol": (manifest.get("requested_scope") or {}).get("symbol"),
        "row_count": len(bars),
        "first_date": dates[0] if dates else None,
        "last_date": dates[-1] if dates else None,
        "rights_status": manifest.get("rights_status"),
        "publisher_available_at_status": manifest.get("publisher_available_at_status"),
        "source_revision_status": manifest.get("source_revision_status"),
        "daily_bar_finality_status": (manifest.get("data_quality") or {}).get(
            "daily_bar_finality_status"
        ),
        "paper_data_eligible": False,
    }


def validate_local_input(
    input_root: str | Path = _DEFAULT_INPUT_ROOT,
    manifest_file: str = _DEFAULT_MANIFEST,
) -> dict[str, Any]:
    loaded, digest, consumption = load_cache_backed_input(input_root, manifest_file)
    return {
        "schema": "AQN-D6-RESEARCH-OBSERVATION-DRIVER/1",
        "mode": "DRY_RUN",
        "state": "INPUT_VALIDATED",
        "input": _input_summary(loaded, digest),
        "input_consumption": consumption,
        "model_calls": False,
        "data_requests": False,
        "cache_reads": True,
        "execution_evidence": False,
        "broker_capability": False,
        "live_capability": False,
    }


def _public_model_settings_payload(source_profile: Path, source_lease) -> tuple[dict[str, Any], dict[str, Any]]:
    """Copy only whitelisted public connection fields; never transfer a key."""
    from aq_next.providers.settings import LLMSettingsStore

    source = LLMSettingsStore(source_profile, profile_lease=source_lease)
    public = source._legacy_config()
    team_config, team_saved = source.team_model_settings()
    if (
        type(public) is not dict
        or public.get("provider_type") != "openai-compatible"
        or public.get("enabled") is not True
        or type(public.get("quick_model")) is not str
        or not public["quick_model"].strip()
    ):
        raise ObservationDriverError("D6_MODEL_SOURCE_PUBLIC_SETTINGS_NOT_READY")
    fields = (
        "provider_type", "base_url", "quick_model", "deep_model", "timeout",
        "max_retries", "protocol", "deployment", "api_key_ref", "reasoning_effort",
        "max_output_tokens", "max_input_bytes", "display_name",
        "compatibility_profile", "enabled",
    )
    payload = {name: public[name] for name in fields if name in public}
    if "api_key" in payload:
        raise ObservationDriverError("D6_MODEL_SOURCE_PUBLIC_SETTINGS_INVALID")
    if team_saved:
        payload["team_model_config"] = team_config
    return payload, public


def _observation_account_minimal(
    *, public_model_settings: Mapping[str, Any],
) -> dict[str, Any]:
    return {
        "symbols": ["600000.SH"],
        "strategy_version": "paper-default@1",
        "model_name": public_model_settings["quick_model"],
        "model_provider_id": "USER_CONFIGURED_OPENAI_COMPATIBLE",
        "trading_days": [
            (datetime.now(timezone.utc).date() + timedelta(days=30)).isoformat(),
            (datetime.now(timezone.utc).date() + timedelta(days=31)).isoformat(),
        ],
        "data_binding_id": "PAPER-DEFAULT-DATA",
        "clock_binding_id": "PAPER-DEFAULT-CLOCK",
    }


def prepare_observation_account(
    *,
    account_profile: str | Path = _DEFAULT_ACCOUNT_PROFILE,
    model_source_profile: str | Path = _DEFAULT_MODEL_SOURCE_PROFILE,
    expected_account_id: str | None = None,
) -> dict[str, Any]:
    """Create or reuse a CONFIG/3 Bootstrap account for MODEL observation only."""
    from aq_next.paper_account_config import FILE_NAME as ACCOUNT_CONFIG_FILE
    from aq_next.paper_bootstrap import (
        _build_current_config4_team_role_routes,
        bootstrap_workbench_for,
        create_bootstrap_application,
    )
    from aq_next.paper_scheduler import PaperScheduler
    from aq_next.persistence.profile_lease import ProfileLease
    from aq_next.providers.budgeted import BudgetStore
    from aq_next.providers.settings import LLMSettingsStore

    account_root = Path(account_profile).expanduser().absolute().resolve(strict=False)
    if account_root == _ROOT or _ROOT not in account_root.parents:
        raise ObservationDriverError("D6_ACCOUNT_PROFILE_MUST_BE_ISOLATED_IN_PROJECT")
    if account_root.is_symlink():
        raise ObservationDriverError("D6_ACCOUNT_PROFILE_PATH_UNTRUSTED")
    model_root = Path(model_source_profile).expanduser().resolve(strict=True)
    if account_root == model_root:
        raise ObservationDriverError("D6_ACCOUNT_MODEL_PROFILE_MUST_BE_DISTINCT")
    existing_nonempty = account_root.exists() and any(account_root.iterdir())
    account_root.mkdir(parents=True, exist_ok=True)
    account_lease = source_lease = bootstrap = None
    try:
        account_lease = ProfileLease.acquire(account_root)
        source_lease = ProfileLease.acquire(model_root)
        if account_lease is source_lease:
            raise ObservationDriverError("D6_ACCOUNT_MODEL_LEASE_MUST_BE_DISTINCT")
        bootstrap = create_bootstrap_application(account_root, account_lease)

        setup = bootstrap.account_setup()
        config_state = bootstrap.account_configuration()
        assembly_state = bootstrap.account_assembly()
        payload, public_settings = _public_model_settings_payload(model_root, source_lease)
        if (
            setup.get("status") == "INITIALIZED"
            and config_state.get("status") == "UNCONFIGURED"
            and assembly_state.get("status") == "NOT_ASSEMBLED"
        ):
            account_public = LLMSettingsStore(
                account_root, profile_lease=account_lease,
            )._legacy_config()
            source_settings = LLMSettingsStore(
                model_root, profile_lease=source_lease,
            )
            source_team, source_team_saved = source_settings.team_model_settings()
            account_settings = LLMSettingsStore(
                account_root, profile_lease=account_lease,
            )
            account_team, account_team_saved = account_settings.team_model_settings()
            public_fields = (
                "provider_type", "base_url", "quick_model", "deep_model", "timeout",
                "max_retries", "protocol", "deployment", "api_key_ref", "reasoning_effort",
                "max_output_tokens", "max_input_bytes", "display_name",
                "compatibility_profile", "enabled",
            )
            if (
                any(account_public.get(key) != public_settings.get(key) for key in public_fields)
                or account_team_saved != source_team_saved
                or account_team != source_team
            ):
                raise ObservationDriverError("D6_PARTIAL_ACCOUNT_MODEL_SETTINGS_MISMATCH")
            account = setup.get("account")
            if type(account) is not dict or account.get("initial_cash") != "100000.00":
                raise ObservationDriverError("D6_PARTIAL_ACCOUNT_IDENTITY_INVALID")
            if expected_account_id is not None and account.get("account_id") != expected_account_id:
                raise ObservationDriverError("D6_ACCOUNT_ID_MISMATCH")
            account_id = account["account_id"]
            state = "ACCOUNT_PREPARED"
        elif (
            setup.get("status") == "NOT_INITIALIZED"
            and config_state.get("status") == "UNCONFIGURED"
            and assembly_state.get("status") == "NOT_ASSEMBLED"
            and not existing_nonempty
        ):
            # This writes a separate account-owned settings envelope with an
            # empty credential value. The protected source artifact is never
            # copied into the account profile.
            LLMSettingsStore(account_root, profile_lease=account_lease).save(payload)
            namespace = hashlib.sha256(str(account_root).casefold().encode("utf-8")).hexdigest()[:12]
            bootstrap.initialize_account(
                command_key=f"D6OBSINIT{namespace}",
                initial_cash="100000.00",
            )
            setup = bootstrap.account_setup()
            account = setup.get("account") if type(setup) is dict else None
            if setup.get("status") != "INITIALIZED" or type(account) is not dict:
                raise ObservationDriverError("D6_ACCOUNT_INITIALIZATION_NOT_CONFIRMED")
            if expected_account_id is not None and account.get("account_id") != expected_account_id:
                raise ObservationDriverError("D6_ACCOUNT_ID_MISMATCH")
            account_id = account["account_id"]
            state = "ACCOUNT_PREPARED"
        elif existing_nonempty:
            configuration = _verify_existing_profile(
                bootstrap, expected_account_id=expected_account_id,
            )
            account_public = LLMSettingsStore(
                account_root, profile_lease=account_lease,
            )._legacy_config()
            if any(
                account_public.get(key) != public_settings.get(key)
                for key in (
                    "provider_type", "base_url", "quick_model", "deep_model", "protocol",
                    "deployment", "api_key_ref", "max_output_tokens", "max_input_bytes",
                )
            ):
                raise ObservationDriverError("D6_EXISTING_ACCOUNT_MODEL_SETTINGS_MISMATCH")
            if (
                configuration.get("model_name") != public_settings.get("quick_model")
                or configuration.get("model_provider_id") != "USER_CONFIGURED_OPENAI_COMPATIBLE"
            ):
                raise ObservationDriverError("D6_EXISTING_ACCOUNT_MODEL_BINDING_MISMATCH")
            account_id = setup["account"]["account_id"]
            state = "ACCOUNT_REUSED"
        else:
            raise ObservationDriverError("D6_EXISTING_ACCOUNT_PROFILE_STATE_INVALID")

        if state == "ACCOUNT_PREPARED":
            namespace = hashlib.sha256(str(account_root).casefold().encode("utf-8")).hexdigest()[:12]
            minimal = _observation_account_minimal(public_model_settings=public_settings)
            workbench = bootstrap_workbench_for(bootstrap)
            derived = workbench.execute(
                "derive_account_configuration", {"minimal": minimal},
            )["configuration"]
            workbench.execute("configure_account", {
                "command_key": f"D6OBSCFG{namespace}",
                "configuration": derived,
            })
            workbench.execute("assemble_account", {
                "command_key": f"D6OBSASM{namespace}",
            })
            configuration = _verify_existing_profile(
                bootstrap, expected_account_id=account_id,
            )
            config_mtime = datetime.fromtimestamp(
                (account_root / ACCOUNT_CONFIG_FILE).stat().st_mtime,
                tz=timezone.utc,
            ).isoformat(timespec="seconds")
            route_rows = _build_current_config4_team_role_routes(
                model_root, source_lease, observed_at=config_mtime,
            )
            budget_store = BudgetStore(
                account_root / "model-budget.sqlite3", profile_lease=account_lease,
            )
            budget_store.ensure_model_usage_grant(
                str(configuration["model_grant_id"]),
                int(configuration["model_grant_version"]),
                str(configuration["model_account_id"]),
                source_config={"team_role_routes": route_rows},
                max_output_tokens=max(
                    route["capacity"]["output_tokens"]
                    for role in route_rows
                    for route in (role["primary"], *role["fallbacks"])
                ),
                max_input_bytes=max(
                    route["capacity"]["max_input_bytes"]
                    for role in route_rows
                    for route in (role["primary"], *role["fallbacks"])
                ),
            )
        else:
            configuration = _verify_existing_profile(
                bootstrap, expected_account_id=account_id,
            )
            budget_store = BudgetStore(
                account_root / "model-budget.sqlite3", profile_lease=account_lease,
            )
            try:
                budget_store.assert_active(str(configuration["model_grant_id"]))
            except Exception:
                raise ObservationDriverError("D6_OBSERVATION_MODEL_GRANT_NOT_ACTIVE") from None

        _preflight_quiescent_profile(profile=account_root, profile_lease=account_lease)
        scheduler = PaperScheduler(
            account_root, profile_lease=account_lease, runner=lambda _task: {},
        )
        scheduler_state = scheduler._read_verified()["state"]["plan_state"]
        if scheduler_state != "STOPPED":
            raise ObservationDriverError("D6_SCHEDULER_NOT_STOPPED")
        command = (
            f"& '{_ROOT / '.venv' / 'Scripts' / 'python.exe'}' "
            f"'{_ROOT / 'scripts' / 'run_research_observation.py'}' "
            f"--execute-model --input-dir '{_DEFAULT_INPUT_ROOT}' "
            f"--manifest '{_DEFAULT_MANIFEST}' "
            f"--account-profile '{account_root}' "
            f"--model-source-profile '{model_root}' "
            f"--expected-account-id '{account_id}' "
            f"--command-key 'D6-RESEARCH-OBSERVATION-{account_id}'"
        )
        return {
            "schema": "AQN-D6-OBSERVATION-ACCOUNT/1",
            "state": state,
            "account_id": account_id,
            "account_profile": str(account_root),
            "model_source_profile": str(model_root),
            "scheduler_state": scheduler_state,
            "model_calls": False,
            "data_requests": False,
            "capacity_preflight": "BYTE_BOUNDED_TOKEN_ESTIMATE_UNQUALIFIED",
            "root_execution_command": command,
            "broker_capability": False,
            "live_capability": False,
        }
    except ObservationDriverError:
        raise
    except Exception as exc:
        code = getattr(exc, "code", None)
        raise ObservationDriverError(
            code if type(code) is str and _SAFE_CODE.fullmatch(code)
            else "D6_OBSERVATION_ACCOUNT_PREPARATION_FAILED"
        ) from None
    finally:
        if bootstrap is not None:
            try:
                bootstrap.close()
            except Exception:
                raise ObservationDriverError("D6_BOOTSTRAP_CLOSE_FAILED") from None
        for lease in (source_lease, account_lease):
            if lease is not None:
                try:
                    lease.close()
                except Exception:
                    raise ObservationDriverError("D6_PROFILE_LEASE_CLOSE_FAILED") from None


def _verify_existing_profile(bootstrap, *, expected_account_id: str | None) -> dict[str, Any]:
    """Accept only an assembled CONFIG/3 account used by observation mode."""
    try:
        config_state = bootstrap.account_configuration()
        assembly_state = bootstrap.account_assembly()
        setup = bootstrap.account_setup()
    except Exception as exc:
        raise ObservationDriverError(getattr(exc, "code", "D6_ACCOUNT_PROFILE_NOT_READY")) from None
    configuration = config_state.get("configuration") if type(config_state) is dict else None
    account = setup.get("account") if type(setup) is dict else None
    assembly = assembly_state.get("assembly") if type(assembly_state) is dict else None
    if (
        config_state.get("status") != "CONFIGURED"
        or type(configuration) is not dict
        or configuration.get("schema") != "AQN-PAPER-ACCOUNT-CONFIG/3"
        or type(account) is not dict
        or setup.get("status") != "INITIALIZED"
        or assembly_state.get("status") != "ASSEMBLED"
        or type(assembly) is not dict
    ):
        raise ObservationDriverError("D6_ASSEMBLED_CONFIG3_OBSERVATION_ACCOUNT_REQUIRED")
    if expected_account_id is not None and account.get("account_id") != expected_account_id:
        raise ObservationDriverError("D6_ACCOUNT_ID_MISMATCH")
    if (
        configuration.get("account_id") != account.get("account_id")
        or configuration.get("initial_cash") != account.get("initial_cash")
        or assembly.get("account_id") != account.get("account_id")
        or assembly.get("configuration_digest")
        != configuration.get("digest")
    ):
        raise ObservationDriverError("D6_ACCOUNT_BINDING_MISMATCH")
    return configuration


def _preflight_quiescent_profile(*, profile: Path, profile_lease) -> None:
    """Require a durable STOPPED scheduler and no pending order/task work."""
    from aq_next.paper_account import inspect_account_identity
    from aq_next.paper_application import _PENDING_FILL_STATES
    from aq_next.paper_scheduler import PaperScheduler

    try:
        identity = inspect_account_identity(profile)
        account = identity.get("account") if type(identity) is dict else None
        orders = account.get("orders") if type(account) is dict else None
        if type(orders) is not dict or any(
            type(order) is not dict or order.get("state") in _PENDING_FILL_STATES
            for order in orders.values()
        ):
            raise ObservationDriverError("D6_ACCOUNT_ACTIVE_ORDERS_PRESENT")

        probe = PaperScheduler(
            profile,
            profile_lease=profile_lease,
            runner=lambda _task: {},
        )
        verified = probe._read_verified()
        state = verified.get("state") if type(verified) is dict else None
        tasks = verified.get("tasks") if type(verified) is dict else None
        if type(state) is not dict or type(tasks) is not dict:
            raise ObservationDriverError("D6_SCHEDULER_STATE_NOT_READY")
        if (
            state.get("plan_state") != "STOPPED"
            or any(
                type(task) is not dict or task.get("status") == "RUNNING"
                for task in tasks.values()
            )
            or (
                type(state.get("last_outcome")) is dict
                and state["last_outcome"].get("status") == "RUNNING"
            )
        ):
            raise ObservationDriverError("D6_SCHEDULER_NOT_QUIESCENT")
    except ObservationDriverError:
        raise
    except Exception as exc:
        code = getattr(exc, "code", None)
        raise ObservationDriverError(
            code if type(code) is str and _SAFE_CODE.fullmatch(code)
            else "D6_PROFILE_QUIESCENCE_PREFLIGHT_FAILED"
        ) from None


def _prepare_observation_dispatcher(
    *,
    account_profile: Path,
    model_source_profile: Path,
    expected_account_id: str | None,
):
    """Bind a dispatcher to an existing, quiescent CONFIG/4 account.

    No PaperApplication is opened: CONFIG/4 recovery, full status projection,
    auto-tick, startup risk work, and Resume are outside this observation path.
    """
    from aq_next.paper_bootstrap import create_bootstrap_application
    from aq_next.paper_runtime_resources import build_observation_only_model_dispatcher
    from aq_next.persistence.profile_lease import ProfileLease

    account_root = account_profile.expanduser().resolve(strict=True)
    model_root = model_source_profile.expanduser().resolve(strict=True)
    if account_root == model_root:
        raise ObservationDriverError("D6_ACCOUNT_MODEL_PROFILE_MUST_BE_DISTINCT")
    if _ROOT not in account_root.parents:
        raise ObservationDriverError("D6_ACCOUNT_PROFILE_MUST_BE_ISOLATED_IN_PROJECT")

    if type(expected_account_id) is not str or not expected_account_id:
        raise ObservationDriverError("D6_EXPECTED_ACCOUNT_ID_REQUIRED")
    account_lease = source_lease = bootstrap = dispatcher = None
    stage = "PROFILE_LEASE_ACQUISITION"
    try:
        account_lease = ProfileLease.acquire(account_root)
        source_lease = ProfileLease.acquire(model_root)
        if account_lease is source_lease:
            raise ObservationDriverError("D6_ACCOUNT_MODEL_LEASE_MUST_BE_DISTINCT")
        stage = "BOOTSTRAP_PROFILE_INSPECTION"
        bootstrap = create_bootstrap_application(account_root, account_lease)
        configuration = _verify_existing_profile(
            bootstrap, expected_account_id=expected_account_id,
        )
        stage = "ACCOUNT_QUIESCENCE_PREFLIGHT"
        _preflight_quiescent_profile(
            profile=account_root,
            profile_lease=account_lease,
        )
        stage = "MODEL_DISPATCHER_CONSTRUCTION"
        dispatcher = build_observation_only_model_dispatcher(
            account_root,
            configuration,
            profile_lease=account_lease,
            model_source_profile=model_root,
            model_source_lease=source_lease,
        )
        return bootstrap, dispatcher, account_lease, source_lease
    except Exception as exc:
        if bootstrap is not None:
            try:
                bootstrap.close()
            except Exception:
                raise ObservationDriverError(
                    "D6_BOOTSTRAP_CLOSE_FAILED",
                    stage="BOOTSTRAP_CLOSE",
                ) from None
        for lease in (source_lease, account_lease):
            if lease is not None:
                try:
                    lease.close()
                except Exception:
                    raise ObservationDriverError(
                        "D6_PROFILE_LEASE_CLOSE_FAILED",
                        stage="PROFILE_LEASE_CLOSE",
                    ) from None
        if isinstance(exc, ObservationDriverError):
            if exc.stage is None:
                exc.stage = stage
            raise
        code = getattr(exc, "code", None)
        if type(code) is not str or _SAFE_CODE.fullmatch(code) is None:
            code = (
                "D6_OBSERVATION_DISPATCHER_CONSTRUCTION_FAILED"
                if stage == "MODEL_DISPATCHER_CONSTRUCTION"
                else "D6_OBSERVATION_HOST_PREPARATION_FAILED"
            )
        raise ObservationDriverError(
            code,
            stage=stage,
            error_type=type(exc).__name__,
        ) from None


def execute_observation(
    *,
    input_root: str | Path,
    manifest_file: str,
    account_profile: str | Path,
    model_source_profile: str | Path,
    command_key: str,
    expected_account_id: str | None = None,
) -> dict[str, Any]:
    bootstrap = dispatcher = account_lease = source_lease = None
    stage = "OBSERVATION_CACHE_INPUT_LOAD"
    try:
        loaded, manifest_sha256, consumption = load_cache_backed_input(
            input_root, manifest_file,
        )
        stage = "MODEL_DISPATCHER_CONSTRUCTION"
        bootstrap, dispatcher, account_lease, source_lease = _prepare_observation_dispatcher(
            account_profile=Path(account_profile),
            model_source_profile=Path(model_source_profile),
            expected_account_id=expected_account_id,
        )
        from aq_next.paper_runtime_resources import issue_paper_research_observation_input
        from aq_next.research.observation import run_paper_research_observation

        stage = "OBSERVATION_INPUT_BINDING"
        observation_input = issue_paper_research_observation_input(
            loaded, manifest_sha256=manifest_sha256,
        )
        stage = "FIVE_ROLE_MODEL_OBSERVATION"
        model_report = run_paper_research_observation(
            context=dispatcher,
            task_command_key=command_key,
            input_facts=observation_input.facts(),
            bars=observation_input.bars(),
        )
        if type(model_report) is not dict:
            raise ObservationDriverError("D6_RESEARCH_OBSERVATION_REPORT_INVALID")
        return {
            "state": model_report.get("state", "COMPLETED"),
            "model_report": model_report,
            "input_consumption": consumption,
            "input_consumption_scope": "THIS_DRIVER_INVOCATION_ONLY",
            "historical_model_run_attribution": "NOT_CLAIMED",
        }
    except Exception as exc:
        if isinstance(exc, ObservationDriverError):
            if exc.stage is None:
                exc.stage = stage
            raise
        code = getattr(exc, "code", None)
        raise ObservationDriverError(
            code if type(code) is str and _SAFE_CODE.fullmatch(code) else "D6_RESEARCH_OBSERVATION_FAILED",
            stage=stage,
            error_type=type(exc).__name__,
        ) from None
    finally:
        # Both original Leases remain held through the budgeted MODEL calls.
        host_closed = True
        if bootstrap is not None:
            try:
                bootstrap.close()
            except Exception:
                host_closed = False
        if not host_closed:
            raise ObservationDriverError("D6_BOOTSTRAP_CLOSE_FAILED") from None
        for lease in (source_lease, account_lease):
            if lease is not None:
                try:
                    lease.close()
                except Exception:
                    raise ObservationDriverError("D6_PROFILE_LEASE_CLOSE_FAILED") from None


def _write_json_exclusive(path: Path, payload: Mapping[str, Any]) -> None:
    resolved = path.expanduser().resolve(strict=False)
    if _ROOT not in resolved.parents:
        raise ObservationDriverError("D6_OBSERVATION_REPORT_MUST_STAY_IN_PROJECT")
    resolved.parent.mkdir(parents=True, exist_ok=True)
    encoded = json.dumps(payload, ensure_ascii=False, sort_keys=True, indent=2, allow_nan=False) + "\n"
    try:
        with resolved.open("x", encoding="utf-8", newline="\n") as stream:
            stream.write(encoded)
    except FileExistsError:
        raise ObservationDriverError("D6_OBSERVATION_REPORT_ALREADY_EXISTS") from None


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input-dir", type=Path, default=_DEFAULT_INPUT_ROOT)
    parser.add_argument("--manifest", default=_DEFAULT_MANIFEST)
    parser.add_argument("--account-profile", type=Path)
    parser.add_argument("--model-source-profile", type=Path)
    parser.add_argument("--expected-account-id")
    parser.add_argument("--command-key")
    parser.add_argument("--output", type=Path)
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument(
        "--prepare-account",
        action="store_true",
        help="initialize/configure/assemble the isolated observation-only CONFIG/4 account",
    )
    modes.add_argument(
        "--execute-model",
        action="store_true",
        help="explicitly run the five-role MODEL observation; otherwise local validation only",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    command_key = args.command_key or f"D6-RESEARCH-OBSERVATION-{uuid.uuid4()}"
    output = args.output
    if output is None:
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        output = _DEFAULT_OUTPUT_ROOT / f"observation-{stamp}-{uuid.uuid4().hex[:8]}.json"
    try:
        if args.prepare_account:
            result = prepare_observation_account(
                account_profile=args.account_profile or _DEFAULT_ACCOUNT_PROFILE,
                model_source_profile=args.model_source_profile or _DEFAULT_MODEL_SOURCE_PROFILE,
                expected_account_id=args.expected_account_id,
            )
            result["mode"] = "PREPARE_ACCOUNT"
        elif args.execute_model:
            if (
                args.account_profile is None
                or args.model_source_profile is None
                or args.expected_account_id is None
            ):
                raise ObservationDriverError("D6_EXECUTION_PROFILES_REQUIRED")
            report = execute_observation(
                input_root=args.input_dir,
                manifest_file=args.manifest,
                account_profile=args.account_profile,
                model_source_profile=args.model_source_profile,
                command_key=command_key,
                expected_account_id=args.expected_account_id,
            )
            result = {
                "schema": "AQN-D6-RESEARCH-OBSERVATION-DRIVER/1",
                "mode": "EXECUTE_MODEL",
                "state": report.get("state", "COMPLETED"),
                "command_key": command_key,
                "report": report,
                "broker_capability": False,
                "live_capability": False,
            }
        else:
            result = validate_local_input(args.input_dir, args.manifest)
        _write_json_exclusive(output, result)
        print(json.dumps({
            "state": result.get("state"),
            "account_id": result.get("account_id"),
            "account_profile": result.get("account_profile"),
            "model_source_profile": result.get("model_source_profile"),
            "root_execution_command": result.get("root_execution_command"),
            "report": str(output),
        }, ensure_ascii=False))
        return 0
    except Exception as exc:
        failure = {
            "schema": "AQN-D6-RESEARCH-OBSERVATION-DRIVER/1",
            "mode": "PREPARE_ACCOUNT" if args.prepare_account else "EXECUTE_MODEL" if args.execute_model else "DRY_RUN",
            "state": "NOT_READY",
            "error": _public_error(exc),
            "broker_capability": False,
            "live_capability": False,
        }
        try:
            _write_json_exclusive(output, failure)
        except Exception:
            pass
        print(json.dumps({"state": "NOT_READY", "error": failure["error"], "report": str(output)}, ensure_ascii=False))
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
