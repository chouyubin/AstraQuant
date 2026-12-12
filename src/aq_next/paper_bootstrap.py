"""Default desktop state and its sole one-time Paper account mutation."""

from __future__ import annotations

from contextlib import ExitStack, nullcontext
from datetime import date, datetime, timezone
from collections import OrderedDict
from decimal import Decimal, InvalidOperation
import hashlib
import inspect
import json
import logging
import math
from functools import wraps
from pathlib import Path
import os
import re
import secrets
import sys
import stat
from threading import Condition, Lock, RLock, Thread, current_thread
from time import monotonic
from typing import Any, Mapping
import weakref
import uuid

from aq_next.data.trading_calendar import SHANGHAI
from aq_next.paper_account import (
    PaperAccountError,
    initialize_account,
    inspect_account_identity,
    inspect_account_setup,
    profile_initialization_lock,
    validate_command_key,
)
from aq_next.paper_account_assembly import (
    PaperAccountAssemblyError,
    RECEIPT_NAME as _ACCOUNT_ASSEMBLY_RECEIPT_NAME,
    assemble_account_siblings,
    inspect_account_assembly,
    inspect_assembled_runtime_gaps,
    reassemble_account_siblings,
)
from aq_next.paper_account_config import (
    _DERIVATION_OPTIONAL,
    _DERIVATION_REQUIRED,
    CONFIG6_CONFIGURE_REQUEST_SCHEMA,
    CONFIG6_CONFIGURE_RESULT_SCHEMA,
    CONFIG6_DERIVATION_REQUEST_SCHEMA,
    CONFIG6_DERIVATION_RESULT_SCHEMA,
    FILE_NAME as _ACCOUNT_CONFIG_FILE_NAME,
    PaperAccountConfigError,
    config6_blockers_in_contract_order,
    _symbols_digest,
    diagnose_account_configuration,
    derive_account_request,
    inspect_account_configuration,
    repair_configuration_from_ledger,
    save_account_configuration,
    validate_config6_configure_request,
    validate_config6_derivation_request,
)
from aq_next.paper_scheduler import PaperScheduler, PaperSchedulerError
from aq_next.persistence.ledger import (
    INTRADAY_MARKET_EVENT_TIMING,
    LedgerError,
    PaperLedgerStore,
    execution_timing_capability,
)
from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError
from aq_next.persistence.path_guard import (
    PathGuardError, assert_owned_directory, assert_regular_owned_file,
)


_TECHNICAL_REVIEW_REPORT_LIMIT = 1024 * 1024
_TECHNICAL_REVIEW_EVIDENCE_FILE_LIMIT = 8 * 1024 * 1024
_TECHNICAL_REVIEW_EVIDENCE_TOTAL_LIMIT = 64 * 1024 * 1024
_TECHNICAL_REVIEW_EVIDENCE_COUNT_LIMIT = 64
_START_IDENTITY_SCHEMA = "AQN-PAPER-CURRENT-PROFILE-IDENTITY/1"
_START_IDENTITY_DIGESTS = ("profile_binding_sha256", "configuration_digest", "assembly_digest")
_START_IDENTITY_FIELDS = frozenset({"schema", "account_id", *_START_IDENTITY_DIGESTS})
_REVIEWED_START_PREFIX = "terminal:start:reviewed:"
_REVIEWED_START_KEY = re.compile(r"terminal:start:reviewed:([0-9a-f]{64}):[0-9a-f]{32}")
_UNREVIEWED_START = object()


def _valid_start_identity(value: object) -> bool:
    return (
        type(value) is dict and set(value) == _START_IDENTITY_FIELDS
        and type(value["schema"]) is str and value["schema"] == _START_IDENTITY_SCHEMA
        and type(value["account_id"]) is str
        and re.fullmatch(r"paper-account-[0-9a-f]{32}", value["account_id"]) is not None
        and all(type(value[field]) is str and re.fullmatch(r"[0-9a-f]{64}", value[field]) is not None
                for field in _START_IDENTITY_DIGESTS)
    )


def _reviewed_start_identity(command_key: str, value: object) -> dict[str, object]:
    if not _valid_start_identity(value):
        raise BootstrapApplicationError("PAPER_START_REVIEW_REQUEST_INVALID")
    identity = dict(value)
    match = _REVIEWED_START_KEY.fullmatch(command_key)
    canonical_identity = json.dumps(identity, sort_keys=True, separators=(",", ":")).encode("ascii")
    if match is None or match[1] != hashlib.sha256(canonical_identity).hexdigest():
        raise BootstrapApplicationError("PAPER_START_REVIEW_KEY_MISMATCH")
    return identity


def _technical_review_json_pairs(pairs):
    value = {}
    for key, item in pairs:
        if key in value:
            raise ValueError("duplicate object key")
        value[key] = item
    return value


def _technical_review_json_digest(value: Mapping[str, Any]) -> str:
    payload = json.dumps(
        value, ensure_ascii=True, sort_keys=True, separators=(",", ":"),
        allow_nan=False,
    ).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def _read_technical_review_file(root: Path, relative_path: str, *, limit: int) -> bytes:
    if (type(relative_path) is not str or not 1 <= len(relative_path) <= 240
            or "\\" in relative_path or ":" in relative_path
            or relative_path.startswith("/")
            or any(part in {"", ".", ".."} for part in relative_path.split("/"))):
        raise BootstrapApplicationError("PAPER_TECHNICAL_REVIEW_EVIDENCE_PATH_INVALID")
    try:
        assert_owned_directory(root)
        candidate = root.joinpath(*relative_path.split("/"))
        assert_owned_directory(candidate.parent)
        before = assert_regular_owned_file(candidate)
        if before is None or before.st_size < 0 or before.st_size > limit:
            raise BootstrapApplicationError("PAPER_TECHNICAL_REVIEW_EVIDENCE_SIZE_INVALID")
        flags = os.O_RDONLY | getattr(os, "O_BINARY", 0) | getattr(os, "O_NOFOLLOW", 0)
        descriptor = os.open(candidate, flags)
        try:
            opened = os.fstat(descriptor)
            if (not stat.S_ISREG(opened.st_mode) or opened.st_nlink != 1
                    or (opened.st_dev, opened.st_ino) != (before.st_dev, before.st_ino)
                    or opened.st_size != before.st_size):
                raise BootstrapApplicationError("PAPER_TECHNICAL_REVIEW_EVIDENCE_CHANGED")
            chunks = []
            total = 0
            while True:
                chunk = os.read(descriptor, min(1024 * 1024, limit + 1 - total))
                if not chunk:
                    break
                chunks.append(chunk)
                total += len(chunk)
                if total > limit:
                    raise BootstrapApplicationError("PAPER_TECHNICAL_REVIEW_EVIDENCE_SIZE_INVALID")
            after = os.fstat(descriptor)
        finally:
            os.close(descriptor)
        final_path = assert_regular_owned_file(candidate)
        assert_owned_directory(candidate.parent)
        if (final_path is None
                or (after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns)
                    != (before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns)
                or (final_path.st_dev, final_path.st_ino, final_path.st_size, final_path.st_mtime_ns)
                    != (before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns)):
            raise BootstrapApplicationError("PAPER_TECHNICAL_REVIEW_EVIDENCE_CHANGED")
        return b"".join(chunks)
    except BootstrapApplicationError:
        raise
    except (OSError, PathGuardError, ValueError) as exc:
        raise BootstrapApplicationError("PAPER_TECHNICAL_REVIEW_EVIDENCE_UNAVAILABLE") from exc


def _load_technical_review_package(report_path: Path, evidence_root: Path) -> dict[str, Any]:
    """Read a bounded review JSON and hash-check every relative evidence file."""
    try:
        root = Path(evidence_root).expanduser().absolute()
        assert_owned_directory(root)
        root = root.resolve(strict=True)
        source = Path(report_path).expanduser().absolute()
        relative = source.relative_to(root).as_posix()
        raw = _read_technical_review_file(
            root, relative, limit=_TECHNICAL_REVIEW_REPORT_LIMIT,
        )
        decoded = raw.decode("utf-8", errors="strict")
        value = json.loads(
            decoded, object_pairs_hook=_technical_review_json_pairs,
            parse_constant=lambda _value: (_ for _ in ()).throw(ValueError("invalid JSON constant")),
        )
        from aq_next.paper_session import PaperSessionError, PaperSessionStore

        try:
            report = PaperSessionStore.validate_technical_review_report(value)
        except PaperSessionError as exc:
            raise BootstrapApplicationError(
                "PAPER_TECHNICAL_REVIEW_REPORT_INVALID",
            ) from exc
        evidence_refs = [
            ref for item in report["items"] for ref in item["evidence"]
        ]
        evidence_refs.extend(report["independent_review"]["evidence"])
        evidence_refs.extend(
            ref for finding in report["independent_review"]["findings"]
            for ref in finding["evidence"]
        )
        if not 1 <= len(evidence_refs) <= _TECHNICAL_REVIEW_EVIDENCE_COUNT_LIMIT:
            raise BootstrapApplicationError("PAPER_TECHNICAL_REVIEW_EVIDENCE_COUNT_INVALID")
        total = 0
        for ref in evidence_refs:
            content = _read_technical_review_file(
                root, ref["path"], limit=_TECHNICAL_REVIEW_EVIDENCE_FILE_LIMIT,
            )
            total += len(content)
            if (total > _TECHNICAL_REVIEW_EVIDENCE_TOTAL_LIMIT
                    or hashlib.sha256(content).hexdigest() != ref["sha256"]):
                raise BootstrapApplicationError("PAPER_TECHNICAL_REVIEW_EVIDENCE_DIGEST_MISMATCH")
        return {
            "report": report,
            "report_sha256": _technical_review_json_digest(report),
            "report_file_sha256": hashlib.sha256(raw).hexdigest(),
            "report_relative_path": relative,
            "evidence_count": len(evidence_refs),
            "evidence_bytes": total,
        }
    except BootstrapApplicationError:
        raise
    except (OSError, UnicodeError, ValueError, TypeError) as exc:
        raise BootstrapApplicationError("PAPER_TECHNICAL_REVIEW_REPORT_INVALID") from exc


def _catalog_binding_from_directory(directory, symbols: list[str]) -> dict[str, Any]:
    """Preserve a validated directory owner's identity in the account binding."""
    from aq_next.data.eastmoney_catalog import AshareDirectory
    from aq_next.paper_profile import catalog_binding_from_configuration

    if type(directory) is not AshareDirectory:
        raise BootstrapApplicationError("ALL_MARKET_DIRECTORY_INVALID")
    record = directory.record()
    binding = {
        "schema": directory.schema,
        "provider_id": directory.provider_id,
        "market": directory.market,
        "observed_at": directory.observed_at,
        "catalog_digest": directory.digest,
        "symbols_digest": _symbols_digest(symbols),
        "reported_total": directory.reported_total,
        "retrieved_count": directory.retrieved_count,
        "eligible_count": directory.eligible_count,
    }
    if directory.partitions is not None:
        binding.update({
            "source_identity": directory.source_identity,
            "partitions": record.get("partitions"),
            "listing_effective_at": directory.listing_effective_at,
            "cross_source_reconciliation": directory.cross_source_reconciliation,
            "coverage_note": directory.coverage_note,
        })
    try:
        return catalog_binding_from_configuration(
            "ALL_MARKET", "LAYERED", binding, symbols,
        ).body()
    except Exception as exc:
        code = getattr(exc, "code", None)
        if type(code) is str and code.startswith("ACCOUNT_CONFIG_"):
            raise BootstrapApplicationError(code) from None
        raise BootstrapApplicationError(
            "ALL_MARKET_DIRECTORY_PROVENANCE_INVALID",
        ) from None
from aq_next.paper_resource_close import (
    BootstrapCloseAttempt,
    BootstrapCloseGeneration,
    CloseDeadline,
    PaperCloseAdmission,
    PaperCloseError,
    ResourceCloseCursor,
)

_LOG = logging.getLogger(__name__)
_C16_PUBLISHABLE_CONFIG_SCHEMAS = frozenset(
    f"AQN-PAPER-ACCOUNT-CONFIG/{version}" for version in range(3, 7)
)


class BootstrapApplicationError(RuntimeError):
    def __init__(self, code: str, message: str = "") -> None:
        super().__init__(f"{code}: {message}" if message else code)
        self.code = code


def _emit_bootstrap_failure_diagnostic(exc: BaseException, *, code: object) -> None:
    """Write bounded exception metadata without exception or request contents."""
    try:
        safe_code = (
            code if type(code) is str and re.fullmatch(r"[A-Z0-9_]{1,96}", code)
            else "PAPER_APPLICATION_OPEN_FAILED"
        )
        chain = []
        current = exc
        seen = set()
        while current is not None and len(chain) < 6 and id(current) not in seen:
            seen.add(id(current))
            exception_name = type(current).__name__
            if (type(exception_name) is not str
                    or re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{0,63}", exception_name) is None):
                exception_name = "UnknownException"
            try:
                candidate_code = getattr(current, "code", None)
            except BaseException:
                candidate_code = None
            layer_code = (
                candidate_code
                if type(candidate_code) is str
                and re.fullmatch(r"[A-Z0-9_]{1,96}", candidate_code)
                else None
            )
            frames = []
            traceback = current.__traceback__
            while traceback is not None:
                frame = traceback.tb_frame
                filename = frame.f_code.co_filename.replace("\\", "/").rsplit("/", 1)[-1]
                if re.fullmatch(r"[A-Za-z0-9_.-]{1,128}", filename) is None:
                    filename = "unknown"
                function = frame.f_code.co_name
                if re.fullmatch(r"[A-Za-z0-9_.$<>-]{1,96}", function) is None:
                    function = "unknown"
                frames.append({
                    "filename": filename,
                    "func": function,
                    "line": traceback.tb_lineno,
                })
                if len(frames) > 5:
                    del frames[0]
                traceback = traceback.tb_next
            chain.append({"type": exception_name, "code": layer_code, "frames": frames})
            next_exception = current.__cause__
            if next_exception is None and not current.__suppress_context__:
                next_exception = current.__context__
            current = next_exception
        payload = json.dumps(
            {"code": safe_code, "chain": chain},
            ensure_ascii=True, separators=(",", ":"),
        )
        sys.stderr.write(f"AQ_NEXT_BOOTSTRAP_FAILURE {payload}\n")
        sys.stderr.flush()
    except BaseException:
        # Diagnostics must never replace the application error being reported.
        pass


_RESTORE_MARKER_STATES = frozenset({"ABSENT", "PENDING", "COMPLETED", "INVALID"})
_RESTORE_PENDING_V3_SCHEMA = "AQN-PROFILE-RESTORE-PENDING/3"
_RESTORE_PENDING_V3_FIELDS = frozenset(
    {
        "schema_id", "state", "runtime_state", "activation_authorized",
        "restore_grant_id", "source_manifest_sha256",
        "source_profile_manifest_sha256", "restored_profile_manifest_sha256",
        "source_profile_binding", "target_profile_binding", "profile_id", "account_id",
    }
)
_RESTORE_GRANT_ID = re.compile(
    r"[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}\Z"
)


def _unique_restore_marker_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate restore marker key")
        result[key] = value
    return result


def _restore_pending_v3_for_lookup(profile_dir: Path) -> dict[str, object]:
    """Read only the exact V3 marker fields needed for authenticated grant lookup."""
    try:
        from aq_next.persistence.path_guard import assert_regular_owned_file

        marker_path = Path(profile_dir).resolve(strict=True) / "restore_pending.json"
        before = assert_regular_owned_file(marker_path)
        if before is None or before.st_size > 16_384:
            raise ValueError("restore marker is missing or too large")
        with marker_path.open("rb") as stream:
            opened = os.fstat(stream.fileno())
            if (before.st_dev, before.st_ino, before.st_size, before.st_nlink) != (
                opened.st_dev, opened.st_ino, opened.st_size, opened.st_nlink,
            ):
                raise ValueError("restore marker changed during lookup")
            raw = stream.read(16_385)
        after = assert_regular_owned_file(marker_path)
        if (
            len(raw) > 16_384
            or after is None
            or (before.st_dev, before.st_ino, before.st_size, before.st_nlink)
            != (after.st_dev, after.st_ino, after.st_size, after.st_nlink)
        ):
            raise ValueError("restore marker changed during lookup")
        body = json.loads(
            raw.decode("utf-8"), object_pairs_hook=_unique_restore_marker_object,
        )
        if (
            type(body) is not dict
            or set(body) != _RESTORE_PENDING_V3_FIELDS
            or body.get("schema_id") != _RESTORE_PENDING_V3_SCHEMA
            or body.get("state") != "RESTORE_PENDING"
            or body.get("runtime_state") != "STOPPED"
            or body.get("activation_authorized") is not False
            or type(body.get("restore_grant_id")) is not str
            or _RESTORE_GRANT_ID.fullmatch(body["restore_grant_id"]) is None
            or any(
                type(body.get(name)) is not str
                or re.fullmatch(r"[0-9a-f]{64}", body[name]) is None
                for name in (
                    "source_manifest_sha256", "source_profile_manifest_sha256",
                    "restored_profile_manifest_sha256", "source_profile_binding",
                    "target_profile_binding",
                )
            )
            or any(
                type(body.get(name)) is not str
                or not body[name]
                or body[name].strip() != body[name]
                for name in ("profile_id", "account_id")
            )
        ):
            raise ValueError("restore marker fields are invalid")
        canonical = (
            json.dumps(
                body, sort_keys=True, ensure_ascii=False,
                separators=(",", ":"), allow_nan=False,
            ) + "\n"
        ).encode("utf-8")
        if raw not in {canonical, canonical[:-1]}:
            raise ValueError("restore marker is not canonical")
        return body
    except BootstrapApplicationError:
        raise
    except Exception as exc:
        raise BootstrapApplicationError("PROFILE_RESTORE_MARKER_INVALID") from exc


def _profile_restore_marker_status(profile_dir):
    try:
        from aq_next.persistence.profile_restore_stage import verify_restore_pending_marker

        status = verify_restore_pending_marker(profile_dir)
    except Exception:
        return "INVALID"
    return status if status in _RESTORE_MARKER_STATES else "INVALID"


def _profile_restore_projection(marker_status: str) -> dict[str, object]:
    return {
        "marker_status": marker_status,
        "execution_blocked": marker_status != "ABSENT",
        "activation_authorized": False,
    }


_RESEARCH_TEAM_NOT_CHECKED: dict[str, object] = {"status": "NOT_CHECKED"}
_RESEARCH_MODEL_FALLBACK_UNAVAILABLE: dict[str, object] = {
    "schema": "AQN-PAPER-MODEL-FALLBACK-STATUS/1",
    "status": "UNAVAILABLE",
    "reason_code": "MODEL_FALLBACK_STATUS_UNAVAILABLE",
}


def _research_read_only_runner(*_args, **_kwargs):
    """Runner of a Scheduler that exists only to read checkpoints. Never dispatch."""
    raise RuntimeError("RESEARCH_READ_ONLY_SCHEDULER_MUST_NOT_DISPATCH")


def _restored_followup_status(checkpoint: object) -> dict[str, object] | None:
    """Apply PaperApplication's restore rules to one read-only checkpoint."""
    if type(checkpoint) is not dict:
        return None
    report = checkpoint.get("report")
    if type(report) is not dict:
        return None
    restored = dict(report)
    restored["next_run_at"] = checkpoint.get("next_run_at")
    restored["restored_from_checkpoint"] = True
    if restored.get("status") == "RUNNING":
        restored["status"] = "INTERRUPTED"
        restored["reason_code"] = "FOLLOWUP_INTERRUPTED_BEFORE_CHECKPOINT"
    return restored


def _not_checked_research_team() -> dict[str, object]:
    return {
        "enabled": False,
        "role_spec_version": None,
        "readiness": None,
        "model_fallback": dict(_RESEARCH_MODEL_FALLBACK_UNAVAILABLE),
        "news_followup": dict(_RESEARCH_TEAM_NOT_CHECKED),
        "limited_analysis": dict(_RESEARCH_TEAM_NOT_CHECKED),
        "source_refresh": dict(_RESEARCH_TEAM_NOT_CHECKED),
    }


def _persisted_research_team_projection(
    profile_dir: Path, profile_lease: ProfileLease,
) -> dict[str, object]:
    """Project the last persisted research decision without opening the runtime.

    /api/workbench is answered before a PaperApplication exists, so without this
    projection the home page loses the conclusion the previous run checkpointed.
    The read cold-verifies the Scheduler journal and reuses the restore rules of
    PaperApplication; it never constructs an application, starts a Scheduler,
    writes the store or grants trading authority.
    """
    research_team = _not_checked_research_team()
    try:
        configuration_state = inspect_account_configuration(profile_dir)
        configuration = configuration_state.get("configuration")
        if configuration_state.get("status") != "CONFIGURED" or type(configuration) is not dict:
            return research_team
        account_id = configuration.get("account_id")
        digest = configuration.get("digest")
        if (
            type(account_id) is not str
            or not account_id
            or type(digest) is not str
            or re.fullmatch(r"[0-9a-f]{64}", digest) is None
        ):
            return research_team
        role_spec_version = configuration.get("research_team_role_spec_version")
        scheduler = PaperScheduler(
            profile_dir,
            profile_lease=profile_lease,
            runner=_research_read_only_runner,
        )
        checkpoints = scheduler.read_research_followup_checkpoints(account_id, digest)
        limited_analysis = _restored_followup_status(checkpoints.get("ANALYSIS_ONLY"))
        if limited_analysis is not None:
            # A limited analysis can never place an order. Publish the read-only
            # truth even if a damaged checkpoint claimed otherwise.
            limited_analysis["trade_eligible"] = False
            limited_analysis["orders_created"] = 0
            research_team["limited_analysis"] = limited_analysis
        source_refresh = _restored_followup_status(checkpoints.get("SOURCE_REFRESH"))
        if source_refresh is not None:
            research_team["source_refresh"] = source_refresh
        if type(role_spec_version) is str and role_spec_version:
            research_team["role_spec_version"] = role_spec_version
    except (
        PaperSchedulerError,
        PaperAccountConfigError,
        ProfileLeaseError,
        PathGuardError,
        OSError,
        ValueError,
        TypeError,
        KeyError,
    ) as exc:
        # An unreadable or absent journal is "not checked", never a failed GET.
        _LOG.warning("persisted research team projection unavailable: %s", exc)
        return _not_checked_research_team()
    return research_team


def _restore_completion_projection(result: object) -> dict[str, object] | None:
    try:
        from aq_next.persistence.profile_restore_stage import ProfileRestoreCompletionResult
    except Exception:
        return None
    if (
        type(result) is not ProfileRestoreCompletionResult
        or result.schema_id != "AQN-PROFILE-RESTORE-COMPLETION-RESULT/1"
        or result.status != "COMPLETED_STOPPED"
        or result.marker_status != "COMPLETED"
        or result.runtime_state != "STOPPED"
        or result.activation_authorized is not False
        or any(
            type(getattr(result, name, None)) is not str or not getattr(result, name)
            for name in ("completion_id", "migration_id", "profile_id", "account_id")
        )
        or any(
            type(getattr(result, name, None)) is not str
            or re.fullmatch(r"[0-9a-f]{64}", getattr(result, name)) is None
            for name in (
                "target_profile_binding", "source_manifest_sha256",
                "owner_successor_sha256", "completion_sha256",
            )
        )
    ):
        return None
    return {
        "marker_status": "COMPLETED",
        "execution_blocked": True,
        "activation_authorized": False,
        "runtime_state": "STOPPED",
        "completion_id": result.completion_id,
        "migration_id": result.migration_id,
        "profile_id": result.profile_id,
        "account_id": result.account_id,
    }


def _restore_completed_status(result: object) -> dict[str, object]:
    projection = _restore_completion_projection(result)
    if projection is None:
        return _restore_blocked_status("INVALID")
    return {
        "status": "NOT_READY",
        "stage": "PROFILE_RESTORE_COMPLETED_STOPPED",
        "user_paper_uat": "NOT_READY",
        "reasons": ["PROFILE_RESTORE_COMPLETED_READ_ONLY"],
        "runtime": None,
        "application": None,
        "scheduler": None,
        "readiness": None,
        "resource_gaps": ["PROFILE_RESTORE_COMPLETED_READ_ONLY"],
        "broker_enabled": False,
        "live_enabled": False,
        "runtime_state": "STOPPED",
        "profile_restore": projection,
    }


def _restore_blocked_status(marker_status: str) -> dict[str, object]:
    reason = "PROFILE_RESTORE_PENDING" if marker_status == "PENDING" else "PROFILE_RESTORE_MARKER_INVALID"
    return {
        "status": "NOT_READY",
        "stage": reason,
        "user_paper_uat": "NOT_READY",
        "runtime": None,
        "application": None,
        "scheduler": None,
        "readiness": None,
        "resource_gaps": [reason],
        "broker_enabled": False,
        "live_enabled": False,
        "profile_restore": _profile_restore_projection(marker_status),
    }


def _transfer_blocked_status(reason: str) -> dict[str, object]:
    """Public state only; this projection cannot import or release a transfer."""
    return {
        "status": "NOT_READY", "stage": reason, "reasons": [reason],
        "mode": "PAPER", "user_paper_uat": "NOT_READY",
        "runtime": None, "application": None, "scheduler": None,
        "readiness": None, "resource_gaps": [reason],
        "broker_capability": False, "live_capability": False,
        "broker_enabled": False, "live_enabled": False,
        "profile_transfer": {"execution_allowed": False, "reason": reason},
    }


def _configuration_fingerprint(configuration: Mapping[str, Any]) -> str:
    def json_transport_value(value: Any) -> Any:
        # A browser JSON.parse/stringify round trip turns integral floats into
        # integers and negative zero into zero. Treat those spellings as the
        # same JSON number, while leaving unsafe integers distinct so a lossy
        # JavaScript Number conversion still fails closed.
        if type(value) is float:
            if value == 0.0:
                return 0
            if (
                math.isfinite(value)
                and value.is_integer()
                and abs(value) <= 9_007_199_254_740_991
            ):
                return int(value)
            return value
        if type(value) is dict:
            return {key: json_transport_value(item) for key, item in value.items()}
        if type(value) in (list, tuple):
            return [json_transport_value(item) for item in value]
        return value

    try:
        payload = json.dumps(
            json_transport_value(dict(configuration)), ensure_ascii=True, sort_keys=True,
            separators=(",", ":"), allow_nan=False,
        ).encode("utf-8")
    except (TypeError, ValueError) as exc:
        raise BootstrapApplicationError("ACCOUNT_CONFIGURATION_NOT_ISSUED") from exc
    return hashlib.sha256(payload).hexdigest()


def _config6_safe_command_key(value: object) -> str | None:
    try:
        return validate_command_key(value)
    except PaperAccountError:
        return None


def _config6_derivation_rejected(command_key: str | None, code: str) -> dict[str, object]:
    return {
        "schema": CONFIG6_DERIVATION_RESULT_SCHEMA,
        "status": "REJECTED",
        "command_key": command_key,
        "code": code,
    }


def _config6_derivation_not_ready(
    command_key: str, blockers: object,
) -> dict[str, object]:
    normalized = config6_blockers_in_contract_order(blockers)
    if not normalized:
        raise BootstrapApplicationError("ACCOUNT_CONFIG_CANDIDATE_ADMISSION_INVALID")
    return {
        "schema": CONFIG6_DERIVATION_RESULT_SCHEMA,
        "status": "NOT_READY",
        "command_key": command_key,
        "blockers": normalized,
    }


def _config6_configure_rejected(command_key: str | None, code: str) -> dict[str, object]:
    return {
        "schema": CONFIG6_CONFIGURE_RESULT_SCHEMA,
        "status": "REJECTED",
        "command_key": command_key,
        "code": code,
    }


def _config6_configure_not_ready(
    command_key: str, blockers: object,
) -> dict[str, object]:
    normalized = config6_blockers_in_contract_order(blockers)
    if not normalized:
        raise BootstrapApplicationError("ACCOUNT_CONFIG_CANDIDATE_ADMISSION_INVALID")
    return {
        "schema": CONFIG6_CONFIGURE_RESULT_SCHEMA,
        "status": "NOT_READY",
        "command_key": command_key,
        "blockers": normalized,
    }


_BOOTSTRAP_TOKEN = object()
_WORKBENCH_TOKEN = object()
_REGISTRY_LOCK = RLock()
_ISSUED_APPLICATIONS: dict[int, weakref.ReferenceType["BootstrapApplication"]] = {}

_CORE_STATE_PATHS = (
    "paper.sqlite3",
    "jobs.sqlite3",
    "paper-session.sqlite3",
    PaperScheduler.FILE_NAME,
    PaperScheduler.ANCHOR_FILE_NAME,
)
_DATABASE_PATHS = frozenset(path for path in _CORE_STATE_PATHS if path.endswith(".sqlite3"))
_UNOPENED_RUNTIME_PENDING_ORDER_STATES = frozenset({
    "ACCEPTED", "AWAITING_EVIDENCE", "UNRESOLVED", "PARTIALLY_FILLED",
})
_CREDIT_HOST_STATE_PATHS = (
    *_CORE_STATE_PATHS[1:],
    _ACCOUNT_CONFIG_FILE_NAME,
    _ACCOUNT_ASSEMBLY_RECEIPT_NAME,
)
_NOT_READY_REASONS = (
    "MODEL_CAPABILITY_NOT_READY",
    "REAL_DATA_NOT_READY",
    "TRUSTED_CLOCK_NOT_READY",
    "PAPER_POLICY_NOT_READY",
)
# The one Paper policy this product ships, and an arbitrary valid ``known_at``
# for rebuilding it during setup.  ``known_at`` only feeds fee-profile
# provenance and never the session list, so it does not need to match the
# account's own trading day to answer "which window does this account trade
# in".  Both constants exist so the two facts are named rather than inlined.
_PAPER_DEFAULT_POLICY_ID = "PAPER_DEFAULT_POLICY"
_PAPER_DEFAULT_POLICY_KNOWN_AT = "2026-01-01T00:00:00+08:00"


def _configured_policy(account_configuration: object):
    """Return the policy named by a stored account configuration, if any.

    Before the host is open there is no bound ``spec.policy`` object to read,
    but the account already records which policy it was configured against
    (``policy_id``).  The default Paper policy is the only implementation this
    product ships, and its id is stable, so that is enough to answer "which
    window will this account trade in" during setup.

    Only the policy id and the typed listing-age threshold are read from the
    stored configuration -- never its instruments or other risk terms. The
    policy below is an ephemeral timing projection; it is not written back to
    the account configuration. A legacy omission uses the documented effective
    value of 12 months without changing the saved body or digest.

    Returning ``None`` for anything unrecognised keeps the caller's contract:
    an unknown policy yields "timing unknown", never an invented session.
    """
    if not isinstance(account_configuration, dict):
        return None
    stored = account_configuration.get("configuration")
    if not isinstance(stored, dict):
        return None
    if stored.get("schema") == "AQN-PAPER-ACCOUNT-CONFIG/7":
        try:
            from aq_next.paper_account_config import _canonical, _parse_body
            from aq_next.execution.paper_default_policy import paper_default_policy_from_manifest
            if _parse_body(_canonical(stored).encode("utf-8")) != stored:
                return None
            return paper_default_policy_from_manifest(stored["daily_execution_bundle"]["policy_manifest"])
        except Exception:
            return None
    if stored.get("schema") == "AQN-PAPER-ACCOUNT-CONFIG/6":
        try:
            from aq_next.paper_account_config import (
                _RISK_FIELDS,
                _canonical,
                _parse_body,
                validate_execution_bundle_v2,
                validate_phase_execution_binding,
            )
            from aq_next.execution.paper_default_policy import paper_default_policy_from_manifest

            canonical = _canonical(stored)
            if _parse_body(canonical.encode("utf-8")) != stored:
                return None
            risk = {field: stored[field] for field in _RISK_FIELDS if field in stored}
            bundle = validate_execution_bundle_v2(
                stored.get("execution_bundle"),
                policy_id=str(stored["policy_id"]),
                policy_digest=str(stored["policy_digest"]),
                symbols=stored["symbols"],
                schedule=stored["schedule"],
                selected_source_ids=stored["minute_bar_source_provider_contract_ids"],
                risk=risk,
                simulation_closeout_policy_id=stored.get("simulation_closeout_policy_id"),
            )
            validate_phase_execution_binding(
                stored.get("phase_execution_binding"),
                policy_manifest=bundle["policy_manifest"],
                policy_digest=str(stored["policy_digest"]),
                selected_source_ids=stored["minute_bar_source_provider_contract_ids"],
            )
            return paper_default_policy_from_manifest(bundle["policy_manifest"])
        except Exception:
            return None
    if stored.get("policy_id") != _PAPER_DEFAULT_POLICY_ID:
        return None
    try:
        from aq_next.execution.paper_default_policy import paper_default_policy_from_config

        return paper_default_policy_from_config(
            policy_id=_PAPER_DEFAULT_POLICY_ID,
            known_at=_PAPER_DEFAULT_POLICY_KNOWN_AT,
            instruments=("000000.SZ",),
            simulation_closeout_policy_id=stored.get("simulation_closeout_policy_id"),
            minimum_listing_calendar_months=stored.get(
                "minimum_listing_calendar_months", 12,
            ),
        )
    except Exception:
        return None


def execution_timing_envelope(policy) -> dict[str, object] | None:
    """Describe when a manual Paper order would be accepted, without guessing.

    ``PaperCoordinator._manual_plan`` refuses a user order with
    ``INTRADAY_SESSION_CLOSED`` unless the trusted clock reading sits inside
    exactly one of the policy's declared sessions, and every session bound to
    the current trading day (``paper_default_policy``).  The UI cannot
    reproduce that rule: it would have to duplicate the policy's session list,
    the calendar, and the "one session must contain the whole reading"
    invariant, and any drift between the two copies would show the operator a
    window the ledger does not honour.

    So the *policy* is the source here, not a constant.  The envelope is
    published so the ticket can say "orders are accepted between X and Y"
    before the operator submits, instead of relaying the refusal code after.

    Returns ``None`` when there is no bound policy at all: absence is rendered
    as unknown, never as "open" or "closed".

    The returned mapping deliberately contains **no clock reading**.  Session
    times are policy facts and cannot go stale; "is it open right now" depends
    on the trusted clock, which lives with the ledger and would be a lie if
    this endpoint cached it.  The caller compares the times against the
    browser's clock and says so.
    """
    if policy is None:
        return None
    policy_id = getattr(policy, "policy_id", None)
    if not isinstance(policy_id, str) or not policy_id:
        return None
    manifest = getattr(policy, "manifest", None)
    if not callable(manifest):
        return None
    try:
        bound_manifest = manifest()
        capability = execution_timing_capability(bound_manifest)
    except Exception:
        # A policy whose manifest does not validate is not a reason to fail the
        # whole status read: the envelope is decoration over a working order
        # path, and reporting "unknown timing" is honest where an exception
        # would blank the page.
        return None
    from aq_next.persistence.ledger import DAILY_NEXT_OPEN_TIMING, daily_open_capability
    if capability.get("policy_id") == DAILY_NEXT_OPEN_TIMING:
        daily = daily_open_capability(bound_manifest)
        return {
            **capability,
            "bar_interval": daily["bar_interval"],
            "price_rule": daily["price_rule"],
            "missing_bar_behavior": daily["missing_bar_behavior"],
            "remaining_behavior": daily["remaining_behavior"],
            "cancellation_rule": daily["cancellation_rule"],
            "exchange_queue_priority_claim": "NONE",
            "last_acceptable_instant": "TARGET_TRADING_DAY_OPEN_EXCLUSIVE",
            "source": "BOUND_POLICY_MANIFEST",
        }
    if capability.get("policy_id") != INTRADAY_MARKET_EVENT_TIMING:
        return None
    sessions = capability.get("sessions")
    if not isinstance(sessions, list) or not sessions:
        return None
    return {
        "policy_id": capability["policy_id"],
        "timezone": capability.get("timezone"),
        "sessions": [{"start": item["start"], "end": item["end"]} for item in sessions],
        # The ledger compares the *whole* trusted reading against a session, so
        # the last instant inside a session is the end minus the reading's
        # width.  Publishing the raw end would overstate the window by that
        # width, which is why the boundary is named rather than implied.
        "last_acceptable_instant": "exclusive_session_end",
        "source": "BOUND_POLICY_MANIFEST",
    }


def _assert_bindable_paper_model(
    profile: Path,
    model_name: object,
    *,
    profile_lease: ProfileLease,
) -> None:
    """Refuse a Paper ``model_name`` the execution runtime could never bind.

    The Paper host builds its model client from ``quick_model`` only
    (``providers/budgeted.py``), and ``_validate_budget_binding`` then compares
    that client's fixed model against the account's ``model_name``.  A
    configuration naming ``deep_model`` therefore passes every field check and
    still dies later at host open with
    ``PAPER_APPLICATION_MODEL_BINDING_MISMATCH`` -- an error that names neither
    the offending model nor the reason, leaving the operator to guess.

    The deep model is not unusable: the research graph reaches it through
    ``ConfiguredModelCapability.graph_connection()``.  It is specifically the
    *paper execution* client that is quick-only, so the account's ``model_name``
    must name the quick model.  Rejecting it here, while the user is still
    looking at the configuration form, turns a late opaque failure into an
    immediate, explained one.

    Fails open when the profile has no *real* provider configured.  An
    unconfigured profile reports an ``offline-demo`` placeholder with invented
    default model names, and derivation must still work there; the offline
    provider is refused at the correct later gate instead.
    """
    if type(model_name) is not str or not model_name:
        return
    from aq_next.providers.settings import LLMSettingsStore

    try:
        config, _ = LLMSettingsStore(
            profile, profile_lease=profile_lease,
        ).connection_settings()
    except ProfileLeaseError as exc:
        raise BootstrapApplicationError(exc.code) from exc
    except Exception:
        return
    # Only a user-configured provider has meaningful quick/deep names.  The
    # placeholder defaults are not a real model directory, so validating
    # against them would refuse a perfectly legitimate derivation.
    from aq_next.providers.configured_model import configured_provider_id

    if configured_provider_id(
        getattr(config, "provider_type", None), getattr(config, "protocol", None),
    ) is None:
        return
    quick = str(getattr(config, "quick_model", "") or "").strip()
    deep = str(getattr(config, "deep_model", "") or "").strip()
    if not quick or model_name == quick:
        return
    if model_name == deep:
        raise BootstrapApplicationError(
            "ACCOUNT_CONFIG_MODEL_NOT_EXECUTABLE",
            f"the paper execution client always runs {quick!r}; "
            f"{deep!r} is the research-graph model and cannot be bound as the "
            f"account model. Use {quick!r} here.",
        )
    raise BootstrapApplicationError(
        "ACCOUNT_CONFIG_MODEL_NOT_CONFIGURED",
        f"{model_name!r} is neither the configured quick model {quick!r} "
        f"nor the deep model {deep!r}.",
    )


def _build_current_config4_team_role_routes(
    profile: Path,
    profile_lease: ProfileLease,
    *,
    observed_at: str,
) -> list[dict[str, Any]]:
    """Build CONFIG/4 routes from the saved public model configuration.

    This reads only the non-secret public settings document and the saved
    secret-free role config. Credential material remains in the protected
    connection store and is checked only by the existing current-binding gate.
    """
    from aq_next.providers.settings import LLMSettingsStore, SecretStorageError
    from aq_next.research.team_capacity import (
        TeamCapacityError,
        build_config4_team_role_routes,
    )

    try:
        store = LLMSettingsStore(profile, profile_lease=profile_lease)
        global_config = store._legacy_config()
        team_config, _saved = store.team_model_settings()
        route_defaults = {
            "provider_type": global_config.get("provider_type"),
            "base_url": global_config.get("base_url"),
            "protocol": global_config.get("protocol"),
            "deployment": global_config.get("deployment"),
            "api_key_ref": global_config.get("api_key_ref"),
            "quick_model": global_config.get("quick_model"),
            "capacity_context_tokens": global_config.get("capacity_context_tokens"),
            "capacity_context_source": global_config.get("capacity_context_source", "UNKNOWN"),
            "capacity_context_source_ref": global_config.get("capacity_context_source_ref"),
            "capacity_context_observed_at": global_config.get("capacity_context_observed_at"),
            "capacity_context_model_id": global_config.get("capacity_context_model_id"),
        }
        return build_config4_team_role_routes(
            route_defaults,
            team_config,
            max_input_bytes=global_config.get("max_input_bytes"),
            max_output_tokens=global_config.get("max_output_tokens"),
            timeout_seconds=global_config.get("timeout"),
            unknown_observed_at=observed_at,
        )
    except SecretStorageError as exc:
        raise BootstrapApplicationError("MODEL_SETTINGS_UNAVAILABLE") from exc
    except TeamCapacityError as exc:
        raise BootstrapApplicationError(exc.code) from exc


def _state_members(profile: Path, relative: str) -> tuple[Path, ...]:
    path = profile / relative
    if relative in _DATABASE_PATHS:
        return path, Path(f"{path}-journal"), Path(f"{path}-wal"), Path(f"{path}-shm")
    return (path,)


def _exists(path: Path) -> bool:
    return os.path.lexists(path)


def _credit_host_state_present(profile: Path) -> bool:
    """Return true if session/runtime/config assembly can bind this ledger."""
    return any(
        _exists(member)
        for relative in _CREDIT_HOST_STATE_PATHS
        for member in _state_members(profile, relative)
    )


def _credit_controls_projection(
    account: Mapping[str, Any], *, host_open: bool, host_state_present: bool
) -> dict[str, object]:
    nested = account.get("credit_short_state")
    nested = nested if type(nested) is dict else None
    enabled = bool(nested and nested.get("new_risk_enabled") is True)
    paused = bool(nested and nested.get("paused") is True)
    recovery = bool(
        account.get("hard_lock") is True
        or account.get("read_enabled") is not True
        or account.get("timing_pending")
    )
    if nested is None:
        status, reason = "NOT_INITIALIZED", "CREDIT_REDUCER_STATE_NOT_INITIALIZED"
    elif recovery:
        status, reason = "RECOVERY_REQUIRED", "CREDIT_ACCOUNT_RECOVERY_REQUIRED"
    elif host_open or host_state_present:
        status, reason = "HOST_PRESENT", "CREDIT_CONTROL_HOST_OR_SESSION_PRESENT"
    elif enabled and not paused:
        status, reason = "ACTIVE", "NONE"
    elif paused:
        status, reason = "PAUSED", "CREDIT_RISK_ALREADY_DISABLED"
    else:
        status, reason = "DISABLED", "CREDIT_RISK_ALREADY_DISABLED"
    available = status == "ACTIVE"
    return {
        "schema": "AQN-CREDIT-RISK-CONTROLS/1",
        "account_id": account.get("account_id"),
        "ledger_version": account.get("version"),
        "status": status,
        "new_risk_enabled": enabled,
        "paused": paused,
        "can_pause": available,
        "can_stop": available,
        "resume_available": False,
        "trading_connected": False,
        "execution_authority": False,
        "reason": reason,
    }


def _validate_account_core(profile: Path) -> dict[str, object] | None:
    primary = tuple(profile / relative for relative in _CORE_STATE_PATHS)
    present = tuple(_exists(path) for path in primary)
    sidecar_present = any(
        _exists(member)
        for relative in _DATABASE_PATHS
        for member in _state_members(profile, relative)[1:]
    )
    if all(present):
        # Full sibling set may be a verified same-account assembly (including
        # scheduler) rather than a configured SYNTHETIC factory profile.
        # A legacy configuration, a receipt left over from a previous
        # configuration, and a binding superseded by a policy-identity change
        # are all recoverable states, not damage: the account stays readable so
        # the operator can reach the upgrade or the re-assembly.
        recoverable = False
        try:
            assembly = inspect_account_assembly(profile)
        except PaperAccountAssemblyError as exc:
            assembly = None
            recoverable = exc.code in {
                "ACCOUNT_ASSEMBLY_CONFIG_LEGACY",
                "ACCOUNT_ASSEMBLY_RECEIPT_STALE",
                "ACCOUNT_ASSEMBLY_CONFIG_SUPERSEDED",
            }
        if assembly is not None and assembly.get("status") == "ASSEMBLED":
            try:
                account = inspect_account_setup(profile)
            except PaperAccountError as exc:
                # C15's exact initializer history is intentionally immutable,
                # but an opened Paper host appends verified bind/control/order
                # audit records to the same ledger. Once that evolution is
                # present, inspect the stable identity rather than treating
                # valid post-initialization history as partial setup.
                if exc.code != "PAPER_ACCOUNT_HISTORY_INVALID":
                    raise BootstrapApplicationError("PAPER_BOOTSTRAP_PARTIAL_CORE_STATE") from exc
                try:
                    account = inspect_account_identity(profile)
                except PaperAccountError as identity_error:
                    raise BootstrapApplicationError("PAPER_BOOTSTRAP_PARTIAL_CORE_STATE") from identity_error
            if account["status"] == "COMPLETE":
                return account
        if recoverable:
            # The account is intact; only its configuration file or the receipt
            # beside it predates the current state.  Opening read-only here is
            # what makes the upgrade and the re-assembly reachable at all:
            # refusing would leave a healthy account with no path forward
            # except deleting it, which is exactly what the schema change must
            # not require.
            try:
                account = inspect_account_identity(profile)
            except PaperAccountError as exc:
                raise BootstrapApplicationError("PAPER_BOOTSTRAP_PARTIAL_CORE_STATE") from exc
            if account["status"] == "COMPLETE":
                return account
        raise BootstrapApplicationError(
            "PAPER_BOOTSTRAP_CORE_STATE_REQUIRES_CONFIGURED_FACTORY"
        )
    # Same-account assembly creates jobs+session beside the C15 ledger without
    # a full configured factory. Allow bootstrap status on that verified path.
    assembled_siblings = (
        present[0]
        and present[1]
        and present[2]
        and not present[3]
        and not present[4]
        and not sidecar_present
    )
    if assembled_siblings:
        try:
            assembly = inspect_account_assembly(profile)
        except PaperAccountAssemblyError as exc:
            raise BootstrapApplicationError("PAPER_BOOTSTRAP_PARTIAL_CORE_STATE") from exc
        if assembly["status"] != "ASSEMBLED":
            raise BootstrapApplicationError("PAPER_BOOTSTRAP_PARTIAL_CORE_STATE")
        try:
            account = inspect_account_setup(profile)
        except PaperAccountError as exc:
            raise BootstrapApplicationError("PAPER_BOOTSTRAP_PARTIAL_CORE_STATE") from exc
        if account["status"] != "COMPLETE":
            raise BootstrapApplicationError("PAPER_BOOTSTRAP_PARTIAL_CORE_STATE")
        return account
    if any(present[1:]) or sidecar_present:
        raise BootstrapApplicationError("PAPER_BOOTSTRAP_PARTIAL_CORE_STATE")
    if not present[0]:
        return None
    try:
        account = inspect_account_setup(profile)
    except PaperAccountError as exc:
        if exc.code != "PAPER_ACCOUNT_HISTORY_INVALID":
            raise BootstrapApplicationError("PAPER_BOOTSTRAP_PARTIAL_CORE_STATE") from exc
        # The isolated credit short ledger can evolve before product
        # configuration/assembly exists. Permit its strict identity reader for
        # display and recovery only; spot ledgers still require the configured
        # path above and retain the old partial-state rejection.
        try:
            account = inspect_account_identity(profile)
        except PaperAccountError as identity_error:
            raise BootstrapApplicationError("PAPER_BOOTSTRAP_PARTIAL_CORE_STATE") from identity_error
        if (account is None
                or account.get("account", {}).get("account_type") != "PAPER_CREDIT"):
            raise BootstrapApplicationError("PAPER_BOOTSTRAP_PARTIAL_CORE_STATE") from exc
    if account["status"] == "EMPTY":
        return None
    if account["status"] != "COMPLETE":
        raise BootstrapApplicationError("PAPER_BOOTSTRAP_PARTIAL_CORE_STATE")
    return account


class BootstrapApplication:
    """Factory-issued, lease-bound status object with no financial capability."""

    def __init__(
        self,
        profile_dir: Path,
        reasons: tuple[str, ...],
        *,
        profile_lease: ProfileLease | None = None,
        resource_factory=None,
        catalog_provider_factory=None,
        calendar_producer_factory=None,
        _token: object,
    ) -> None:
        if _token is not _BOOTSTRAP_TOKEN:
            raise BootstrapApplicationError("PAPER_BOOTSTRAP_FACTORY_REQUIRED")
        if type(profile_lease) is not ProfileLease:
            raise BootstrapApplicationError("PAPER_BOOTSTRAP_LEASE_REQUIRED")
        self._profile_dir = profile_dir
        self._profile_lease = profile_lease
        self._reasons = reasons
        self._closed = False
        self._lock = RLock()
        self._start_lock = Lock()
        self._profile_cut_authority_lock = Lock()
        self._close_admission = PaperCloseAdmission()
        self._close_guard = Lock()
        self._close_status_guard = Lock()
        self._close_attempt: BootstrapCloseAttempt | None = None
        self._close_generation: BootstrapCloseGeneration | None = None
        self._close_deadline: CloseDeadline | None = None
        self._close_driver: Thread | None = None
        # The driver can finish all owned work, but it cannot prove its own
        # thread has exited.  Only an external observer may turn this
        # checkpoint into READY_FOR_LEASE_RELEASE after observing is_alive()
        # become false.
        self._close_ready_candidate = False
        self._close_phase = "PRECONDITION"
        self._close_reason: str | None = None
        self._close_pending: int | None = None
        self._close_application_state = "UNKNOWN"
        self._close_resources_state = "UNKNOWN"
        self._close_unopened_runtime_candidate = False
        self._close_workbench = None
        self._partial_resource_close_cursor: ResourceCloseCursor | None = None
        self._legacy_close_in_progress = False
        self._account_fault = None
        self._paper_application = None
        self._paper_resources = None
        self._paper_runtime_open_state = "NOT_OPENED"
        self._resource_factory = resource_factory
        self._catalog_provider_factory = catalog_provider_factory
        self._calendar_producer_factory = calendar_producer_factory
        self._issued_configurations: dict[str, tuple[str, str, str]] = {}
        # CONFIG/6 references and same-operation replay records are deliberately
        # process-local. A NOT_READY record contains only the public response;
        # full owner snapshots and account configuration never enter this map.
        self._config6_operations: OrderedDict[str, dict[str, object]] = OrderedDict()
        self._config6_expired_command_keys: OrderedDict[str, float] = OrderedDict()
        self._stock_pool_preview: dict[str, object] | None = None
        self._config6_references: OrderedDict[str, dict[str, object]] = OrderedDict()
        self._config6_configure_replays: OrderedDict[str, tuple[str, dict[str, object]]] = OrderedDict()
        self._config6_model_route_store = None
        self._config6_calendar_producer = None
        self._config6_calendar_listing_months: int | None = None
        self._config6_data_source_settings = None
        self._config6_budget_store = None
        self._restore_completion_result = None

    @property
    def profile_dir(self) -> Path:
        return self._profile_dir

    def restore_marker_status(self) -> str:
        return _profile_restore_marker_status(self._profile_dir)

    def _load_restore_target_grant_from_pending(
        self, profile_cut_authority, *, bundle_dir: str | Path,
    ):
        marker_status = self.restore_marker_status()
        if marker_status != "PENDING":
            code = (
                "PROFILE_RESTORE_MARKER_INVALID"
                if marker_status == "INVALID"
                else "PROFILE_RESTORE_NOT_PENDING"
            )
            raise BootstrapApplicationError(code)
        marker = _restore_pending_v3_for_lookup(self._profile_dir)
        try:
            from aq_next.persistence.profile_cut_authority import (
                ProfileCutAuthority,
                ProfileCutAuthorityError,
                ProfileRestoreTargetGrant,
            )
        except Exception as exc:
            raise BootstrapApplicationError("PROFILE_CUT_AUTHORITY_UNAVAILABLE") from exc
        if type(profile_cut_authority) is not ProfileCutAuthority:
            raise BootstrapApplicationError("PROFILE_CUT_AUTHORITY_REQUIRED")
        loader = getattr(profile_cut_authority, "load_restore_target_grant", None)
        if not callable(loader):
            raise BootstrapApplicationError("PROFILE_CUT_AUTHORITY_API_UNAVAILABLE")
        try:
            grant = loader(
                marker["restore_grant_id"],
                bundle_dir=bundle_dir,
                target_profile_lease=self._profile_lease,
            )
        except ProfileCutAuthorityError as exc:
            raise BootstrapApplicationError(exc.code) from exc
        except Exception as exc:
            raise BootstrapApplicationError("PROFILE_CUT_AUTHORITY_UNAVAILABLE") from exc
        if (
            type(grant) is not ProfileRestoreTargetGrant
            or grant.grant_id != marker["restore_grant_id"]
            or grant.source_manifest_sha256 != marker["source_manifest_sha256"]
            or grant.target_profile_binding != marker["target_profile_binding"]
            or grant.profile_id != marker["profile_id"]
            or grant.account_id != marker["account_id"]
        ):
            raise BootstrapApplicationError("PROFILE_CUT_RESTORE_GRANT_INVALID")
        return grant

    def load_restore_target_grant(
        self, *, profile_cut_authority, bundle_dir: str | Path,
    ):
        """Return the real journal grant bound to this exact pending V3 target.

        The V3 marker contributes only the lookup ID. This read-only method
        cannot create a grant, remove the marker, or activate the profile.
        """
        with self._profile_cut_authority_lock:
            with self._lock:
                self._require_open()
                self._assert_profile()
            # Authority opens its own target snapshot barrier. Keep this call
            # on the original owner thread, outside Lease.operation and the
            # Bootstrap state lock so the cut can drain concurrent readers.
            grant = self._load_restore_target_grant_from_pending(
                profile_cut_authority, bundle_dir=bundle_dir,
            )
            with self._lock:
                self._require_open()
                self._assert_profile()
            return grant

    def revalidate_profile_restore_target(
        self, *, profile_cut_authority, bundle_dir: str | Path,
    ):
        """Revalidate source-cut and target evidence without authorizing resume."""
        with self._profile_cut_authority_lock:
            with self._lock:
                self._require_open()
                self._assert_profile()
            grant = self._load_restore_target_grant_from_pending(
                profile_cut_authority, bundle_dir=bundle_dir,
            )
            try:
                from aq_next.persistence.profile_cut_authority import (
                    ProfileCutAuthorityError,
                    ProfileCutRevalidation,
                )
            except Exception as exc:
                raise BootstrapApplicationError("PROFILE_CUT_AUTHORITY_UNAVAILABLE") from exc
            try:
                receipt = profile_cut_authority.load_profile_cut(grant.cut_id)
                result = profile_cut_authority.revalidate_restore_target(
                    grant,
                    receipt,
                    bundle_dir=bundle_dir,
                    target_profile_lease=self._profile_lease,
                )
            except ProfileCutAuthorityError as exc:
                raise BootstrapApplicationError(exc.code) from exc
            except Exception as exc:
                raise BootstrapApplicationError("PROFILE_CUT_AUTHORITY_UNAVAILABLE") from exc
            if type(result) is not ProfileCutRevalidation:
                raise BootstrapApplicationError("PROFILE_CUT_REVALIDATION_UNVERIFIED")
            with self._lock:
                self._require_open()
                self._assert_profile()
            return result

    def record_profile_restore_adoption(
        self, *, profile_cut_authority, bundle_dir: str | Path,
    ):
        """Record only an authority-issued same-account adoption result.

        The restore marker remains pending and the returned migration record
        does not authorize Model capacity, NEWS, RESUME, or orders.
        """
        with self._profile_cut_authority_lock:
            with self._lock:
                self._require_open()
                self._assert_profile()
            grant = self._load_restore_target_grant_from_pending(
                profile_cut_authority, bundle_dir=bundle_dir,
            )
            try:
                from aq_next.persistence.profile_cut_authority import (
                    ProfileCutAuthorityError,
                    ProfileCutRevalidation,
                    ProfileMigrationRecord,
                )
            except Exception as exc:
                raise BootstrapApplicationError("PROFILE_CUT_AUTHORITY_UNAVAILABLE") from exc
            try:
                receipt = profile_cut_authority.load_profile_cut(grant.cut_id)
                checked = profile_cut_authority.revalidate_restore_target(
                    grant,
                    receipt,
                    bundle_dir=bundle_dir,
                    target_profile_lease=self._profile_lease,
                )
                if type(checked) is not ProfileCutRevalidation:
                    raise BootstrapApplicationError(
                        "PROFILE_CUT_REVALIDATION_UNVERIFIED"
                    )
                migration = profile_cut_authority.record_restore_adoption(
                    grant,
                    receipt,
                    bundle_dir=bundle_dir,
                    target_profile_lease=self._profile_lease,
                )
            except ProfileCutAuthorityError as exc:
                raise BootstrapApplicationError(exc.code) from exc
            except BootstrapApplicationError:
                raise
            except Exception as exc:
                raise BootstrapApplicationError("PROFILE_CUT_AUTHORITY_UNAVAILABLE") from exc
            if type(migration) is not ProfileMigrationRecord:
                raise BootstrapApplicationError("PROFILE_CUT_MIGRATION_UNVERIFIED")
            with self._lock:
                self._require_open()
                self._assert_profile()
            return migration

    def _require_transfer_execution(self) -> None:
        """Consult the original authority without granting transfer authority here."""
        try:
            from aq_next.persistence.profile_cut_authority import (
                assert_profile_transfer_execution_allowed,
            )
            assert_profile_transfer_execution_allowed(profile_lease=self._profile_lease)
        except Exception as exc:
            code = getattr(exc, "code", None)
            if type(code) is not str or code not in {
                "PROFILE_TRANSFER_PENDING", "PROFILE_TRANSFER_SOURCE_RETIRED",
                "PROFILE_TRANSFER_TARGET_PENDING", "PROFILE_TRANSFER_STATE_INVALID",
            }:
                code = "PROFILE_TRANSFER_STATE_INVALID"
            _emit_bootstrap_failure_diagnostic(exc, code=code)
            raise BootstrapApplicationError(code) from exc

    def _require_restore_clear(self, *, allow_transfer_remediation: bool = False) -> None:
        marker_status = self.restore_marker_status()
        if marker_status != "ABSENT":
            code = {
                "PENDING": "PROFILE_RESTORE_PENDING",
                "COMPLETED": "PROFILE_RESTORE_COMPLETED_READ_ONLY",
            }.get(marker_status, "PROFILE_RESTORE_MARKER_INVALID")
            raise BootstrapApplicationError(code)

        # A transfer blocks new execution, but must never block the controls
        # needed to drain/stop the original host. Restore-marker rules above
        # remain unchanged even for those restricted controls.
        if not allow_transfer_remediation:
            self._require_transfer_execution()

    def _assert_profile(self) -> None:
        self._close_admission.recheck_current_scope()
        self._profile_lease.assert_owner()
        if self._profile_lease.profile_root.resolve() != self._profile_dir:
            raise BootstrapApplicationError("PAPER_BOOTSTRAP_LEASE_PROFILE_MISMATCH")

    def _require_open(self) -> None:
        self._close_admission.recheck_current_scope()
        if self._closed:
            raise BootstrapApplicationError("PAPER_BOOTSTRAP_CLOSED")

    def _close_control_hint(self):
        app = self._paper_application
        hint = getattr(app, "_close_user_control_hint", None) if app is not None else None
        if (not isinstance(hint, dict)
                or hint.get("application_identity") != id(app)
                or hint.get("action") not in {"PAUSE", "STOP"}
                or hint.get("profile_dir") != str(self._profile_dir.resolve())):
            return None
        return app, hint

    def _unopened_runtime_is_exactly_absent(self) -> bool:
        return (
            self._paper_runtime_open_state == "NOT_OPENED"
            and self._paper_application is None
            and self._paper_resources is None
            and self._partial_resource_close_cursor is None
        )

    def _unopened_runtime_close_precondition(self) -> tuple[bool, str | None, int | None]:
        """Prove that an unopened host has no durable Paper work to drain.

        This is deliberately read-only. It does not create a ledger, assemble
        resources, or turn an absent runtime into a PAUSE/STOP control event.
        """
        if not self._unopened_runtime_is_exactly_absent():
            return False, "PAPER_USER_INTENT_UNKNOWN", None

        ledger_path = self._profile_dir / _CORE_STATE_PATHS[0]
        if not _exists(ledger_path):
            if any(
                _exists(Path(f"{ledger_path}{suffix}"))
                for suffix in ("-journal", "-wal", "-shm")
            ):
                return False, "PAPER_PENDING_STATE_UNKNOWN", None
            return True, None, 0

        try:
            ledger = PaperLedgerStore(
                ledger_path, policies={}, calendars={}, profile_lease=self._profile_lease,
            ).snapshot()
        except Exception:
            return False, "PAPER_PENDING_STATE_UNKNOWN", None
        if (
            type(ledger) is not dict
            or ledger.get("read_enabled") is not True
            or ledger.get("hard_lock") is not False
            or ledger.get("timing_pending") != []
            or "pending_changes" in ledger
            or type(ledger.get("orders")) is not dict
        ):
            return False, "PAPER_PENDING_STATE_UNKNOWN", None

        pending = 0
        for order in ledger["orders"].values():
            if type(order) is not dict or type(order.get("state")) is not str:
                return False, "PAPER_PENDING_STATE_UNKNOWN", None
            if order["state"] in _UNOPENED_RUNTIME_PENDING_ORDER_STATES:
                pending += 1
        if pending:
            return False, "PAPER_ORDERS_PENDING", pending
        return True, None, 0

    def _resource_close_snapshot(self):
        cursor = None
        owner = "NONE"
        if self._paper_resources is not None:
            cursor = getattr(self._paper_resources, "close_cursor", None)
            owner = "PAPER_RUNTIME_RESOURCES"
        elif self._partial_resource_close_cursor is not None:
            cursor = self._partial_resource_close_cursor
            owner = "PARTIAL_RESOURCE_BUILD"
        if type(cursor) is not ResourceCloseCursor:
            return owner, None
        try:
            status = cursor.status(
                close_generation=self._close_generation if self._close_generation is not None else None
            )
            return owner, status
        except Exception:
            return owner, None

    def _make_close_attempt(self, *, state: str, phase: str, reason: str | None,
                            pending: int | None = None, remaining: float = 0.0,
                            generation: BootstrapCloseGeneration | None = None,
                            worker_alive: bool | None = None) -> BootstrapCloseAttempt:
        close_id = self._close_generation.close_id if self._close_generation is not None else getattr(self, "_pending_close_id", "00000000-0000-0000-0000-000000000000")
        generation_number = generation.generation if generation is not None else (
            self._close_generation.generation if self._close_generation is not None else None
        )
        gate = self._close_admission.snapshot(generation if generation is not None else None)
        owner, cursor = self._resource_close_snapshot()
        if self._paper_application is None and self._close_application_state == "UNKNOWN":
            app_state = "ABSENT"
        else:
            app_state = "OPEN" if self._paper_application is not None else self._close_application_state
        if self._paper_resources is None and self._partial_resource_close_cursor is None:
            resource_state = "ABSENT" if self._close_resources_state == "UNKNOWN" else self._close_resources_state
        else:
            resource_state = "OPEN" if self._paper_resources is not None else "PARTIAL"
        return BootstrapCloseAttempt(
            schema="AQN-PAPER-BOOTSTRAP-CLOSE/1",
            close_id=close_id,
            generation=generation_number,
            state=state,
            phase=phase,
            application_state=app_state,
            resources_state=resource_state,
            active_bootstrap_calls=int(gate.get("active_bootstrap_calls", 0)),
            active_application_write_scopes=int(gate.get("active_application_write_scopes", 0)),
            pending_paper_orders=pending,
            close_worker_alive=(self._close_driver.is_alive() if self._close_driver is not None else bool(worker_alive)),
            resource_action_index=(cursor.next_action_index if cursor is not None else None),
            resource_action_count=(cursor.action_count if cursor is not None else None),
            remaining_seconds=max(0.0, float(remaining)),
            reason_code=reason,
        )

    def _publish_close(self, *, state=None, phase=None, reason=None, pending=None,
                       deadline=None, generation=None, worker_alive=None) -> BootstrapCloseAttempt:
        if state == "READY_FOR_LEASE_RELEASE":
            # The driver is still executing this publication and therefore
            # cannot truthfully certify that all workers have ended.  Keep
            # the final checkpoint queryable as BUSY; an external status or
            # joined caller promotes it after observing the real Thread exit.
            if self._close_driver is current_thread():
                self._close_ready_candidate = True
            state = "BUSY"
            phase = "READY_FOR_LEASE_RELEASE"
            reason = None
            worker_alive = True
        if state is not None:
            self._close_state = state
        if phase is not None:
            self._close_phase = phase
        if reason is not None or phase is not None:
            self._close_reason = reason
        if pending is not None or reason in {"PAPER_PENDING_STATE_UNKNOWN", "PAPER_ORDERS_PENDING", "PAPER_ORDERS_PENDING_AFTER_PUMP_STOP"}:
            self._close_pending = pending
        remaining = deadline.remaining_seconds() if type(deadline) is CloseDeadline else 0.0
        attempt = self._make_close_attempt(
            state=state or getattr(self, "_close_state", "BUSY"),
            phase=phase or self._close_phase,
            reason=reason if phase is not None or reason is not None else self._close_reason,
            pending=self._close_pending,
            remaining=remaining,
            generation=generation or self._close_generation,
            worker_alive=worker_alive,
        )
        with self._close_status_guard:
            self._close_attempt = attempt
        return attempt

    def close_attempt_status(self, *, close_id: str) -> BootstrapCloseAttempt:
        if type(close_id) is not str:
            raise BootstrapApplicationError("PAPER_BOOTSTRAP_CLOSE_ID_INVALID")
        try:
            if str(uuid.UUID(close_id)) != close_id or close_id.lower() != close_id:
                raise ValueError
        except (ValueError, AttributeError):
            raise BootstrapApplicationError("PAPER_BOOTSTRAP_CLOSE_ID_INVALID") from None
        with self._close_status_guard:
            attempt = self._close_attempt
        if attempt is None or attempt.close_id != close_id:
            raise BootstrapApplicationError("PAPER_BOOTSTRAP_CLOSE_NOT_FOUND")
        return self._observe_close_driver_exit(attempt)

    def _observe_close_driver_exit(self, prior: BootstrapCloseAttempt) -> BootstrapCloseAttempt:
        """Publish readiness only after an external observer sees the driver exit.

        This is an in-memory status refresh only: it does not touch the Ledger,
        Session, Lease, Scheduler, or any resource callback.  The worker's
        final checkpoint is deliberately BUSY until its Thread has actually
        returned.
        """
        driver = self._close_driver
        if prior.close_id != getattr(self._close_generation, "close_id", None):
            return prior
        driver_alive = driver.is_alive() if driver is not None else False
        with self._close_status_guard:
            current = self._close_attempt
            if (current is None or current.close_id != prior.close_id
                    or current.state == "CLOSED"):
                return current if current is not None else prior
            # Recheck after taking the publication lock.  The worker field is
            # always based on the real Thread, even for an earlier BUSY
            # checkpoint whose worker has since returned.
            if self._close_driver is not driver:
                driver = self._close_driver
                driver_alive = driver.is_alive() if driver is not None else False
            generation = self._close_generation
            if generation is None:
                return current

            state = current.state
            phase = current.phase
            reason = current.reason_code
            pending = current.pending_paper_orders
            ready_checkpoint = (
                self._close_ready_candidate
                and driver is not None
                and not driver_alive
                and phase == "READY_FOR_LEASE_RELEASE"
            )
            if ready_checkpoint:
                gate = self._close_admission.snapshot(generation)
                _owner, cursor = self._resource_close_snapshot()
                cursor_complete = cursor is None or cursor.state == "COMPLETE"
                unopened_absent = (
                    self._close_unopened_runtime_candidate
                    and self._unopened_runtime_is_exactly_absent()
                    and self._close_application_state == "ABSENT"
                    and self._close_resources_state == "ABSENT"
                )
                ready = (
                    (
                        unopened_absent
                        or (
                            self._close_application_state == "CLOSED"
                            and self._close_resources_state == "CLOSED"
                        )
                    )
                    and pending == 0
                    and gate.get("active_bootstrap_calls") == 0
                    and gate.get("active_application_write_scopes") == 0
                    and cursor_complete
                )
                if ready:
                    state = "READY_FOR_LEASE_RELEASE"
                    phase = "READY_FOR_LEASE_RELEASE"
                    reason = None
            elif state == "READY_FOR_LEASE_RELEASE" and driver_alive:
                # Defensive repair of any stale/forged cache: a live close
                # driver can never be represented as READY.
                state = "BUSY"
                phase = "READY_FOR_LEASE_RELEASE"
                reason = None

            if state == "READY_FOR_LEASE_RELEASE" and driver_alive:
                state = "BUSY"
                phase = "READY_FOR_LEASE_RELEASE"
                reason = None
            refreshed = self._make_close_attempt(
                state=state,
                phase=phase,
                reason=reason,
                pending=pending,
                remaining=(self._close_deadline.remaining_seconds()
                           if type(self._close_deadline) is CloseDeadline else 0.0),
                generation=generation,
                worker_alive=driver_alive,
            )
            self._close_attempt = refreshed
            return refreshed

    def begin_close_bounded(self, *, close_id: str, timeout_seconds: int | float) -> BootstrapCloseAttempt:
        if type(close_id) is not str:
            raise BootstrapApplicationError("PAPER_BOOTSTRAP_CLOSE_ID_INVALID")
        try:
            if str(uuid.UUID(close_id)) != close_id or close_id.lower() != close_id:
                raise ValueError
        except (ValueError, AttributeError):
            raise BootstrapApplicationError("PAPER_BOOTSTRAP_CLOSE_ID_INVALID") from None
        try:
            # Validate duration before touching the cached precondition.
            PaperCloseAdmission._validate_timeout(timeout_seconds)
        except PaperCloseError as exc:
            raise BootstrapApplicationError("PAPER_BOOTSTRAP_CLOSE_TIMEOUT_INVALID") from exc

        with self._close_guard:
            if getattr(self, "_close_closed_result", None) is not None:
                if self._close_closed_result.close_id != close_id:
                    raise BootstrapApplicationError("PAPER_BOOTSTRAP_CLOSE_IN_PROGRESS")
                return self._close_closed_result
            active_generation, active_deadline = self._close_admission.current_capabilities()
            if active_generation is None:
                hint = self._close_control_hint()
                unopened_runtime_candidate = False
                unopened_proof = None
                if hint is None and self._unopened_runtime_is_exactly_absent():
                    unopened_proof = self._unopened_runtime_close_precondition()
                    unopened_runtime_candidate = unopened_proof[0]
                if hint is None and not unopened_runtime_candidate:
                    self._pending_close_id = close_id
                    self._close_state = "BLOCKED_PRECONDITION"
                    self._close_reason = (
                        unopened_proof[1]
                        if unopened_proof is not None and unopened_proof[1] is not None
                        else "PAPER_CONTROL_REQUIRED"
                        if self._paper_application is not None
                        else "PAPER_USER_INTENT_UNKNOWN"
                    )
                    pending = unopened_proof[2] if unopened_proof is not None else None
                    attempt = self._make_close_attempt(
                        state="BLOCKED_PRECONDITION", phase="PRECONDITION", reason=self._close_reason,
                        pending=pending, remaining=0.0, generation=None, worker_alive=False,
                    )
                    with self._close_status_guard:
                        self._close_attempt = attempt
                    return attempt
                app = hint[0] if hint is not None else None
                try:
                    generation, deadline = self._close_admission.begin_generation(close_id, timeout_seconds)
                except PaperCloseError as exc:
                    raise BootstrapApplicationError(exc.code) from exc
                self._close_generation = generation
                self._close_deadline = deadline
                self._close_unopened_runtime_candidate = unopened_runtime_candidate
                self._pending_close_id = close_id
                self._close_state = "BUSY"
                self._close_phase = "ADMISSION_FENCED"
                self._close_reason = None
                self._close_pending = None
                self._close_application_state = "ABSENT" if unopened_runtime_candidate else "OPEN"
                self._close_resources_state = "OPEN" if self._paper_resources is not None else (
                    "PARTIAL" if self._partial_resource_close_cursor is not None else "ABSENT"
                )
                self._close_driver = None
            elif active_generation.close_id != close_id:
                raise BootstrapApplicationError("PAPER_BOOTSTRAP_CLOSE_IN_PROGRESS")
            else:
                generation = active_generation
                driver = self._close_driver
                if (self._close_ready_candidate and driver is not None
                        and not driver.is_alive()):
                    # A completed driver checkpoint is observed, not replayed.
                    return self.close_attempt_status(close_id=close_id)
                if driver is not None and driver.is_alive():
                    deadline = active_deadline
                else:
                    deadline = self._close_admission.issue_retry_deadline(generation, timeout_seconds)
                    self._close_deadline = deadline

            driver = self._close_driver
            if driver is None or not driver.is_alive():
                worker = Thread(
                    target=self._run_close_driver,
                    args=(generation, deadline),
                    name=f"paper-bootstrap-close-{generation.close_id[:8]}",
                    daemon=True,
                )
                self._close_driver = worker
                worker.start()
            else:
                worker = driver

        remaining = deadline.remaining_seconds()
        if remaining > 0 and worker is not current_thread():
            worker.join(timeout=remaining)
        with self._close_status_guard:
            attempt = self._close_attempt
        if attempt is None:
            return self._publish_close(
                state="BUSY", phase="ADMISSION_FENCED", reason="BOOTSTRAP_CALLS_ACTIVE",
                deadline=deadline, generation=generation, worker_alive=worker.is_alive(),
            )
        return self.close_attempt_status(close_id=close_id)

    def _drain_profile_dispatch(self, timeout: float) -> bool:
        from aq_next.agent_task_dispatch import drain_owned_dispatch_center
        from aq_next.sandbox_scheduled_tasks import cancel_all_delivery_fallbacks

        deadline = monotonic() + timeout
        dispatch_drained = drain_owned_dispatch_center(
            self._profile_dir, timeout=timeout, profile_lease=self._profile_lease,
        )
        fallbacks_drained = cancel_all_delivery_fallbacks(
            profile_root=self._profile_dir, timeout=max(0.0, deadline - monotonic()),
        )
        return dispatch_drained and fallbacks_drained

    def _run_close_driver(self, generation: BootstrapCloseGeneration, deadline: CloseDeadline) -> None:
        def busy(reason, phase, pending=None):
            self._publish_close(
                state="BUSY", phase=phase, reason=reason, pending=pending,
                deadline=deadline, generation=generation, worker_alive=True,
            )

        def drain_workbench():
            service = self._close_workbench
            workbench = getattr(service, "_delegated_workbench", None) if service is not None else None
            if workbench is None:
                if not self._drain_profile_dispatch(min(15.0, deadline.remaining_seconds())):
                    return "PAPER_CLOSE_DEADLINE"
                from aq_next.sandbox_analytics import close_profile_risk_scans

                if not close_profile_risk_scans(self._profile_dir, deadline.remaining_seconds()):
                    return "PAPER_CLOSE_DEADLINE"
                return None
            drained = workbench.drain_workers_bounded(close_generation=generation, deadline=deadline)
            if drained.state != "DRAINED":
                return drained.reason_code or "BACKTEST_WORKERS_ACTIVE"
            return None

        try:
            self._publish_close(
                state="BUSY", phase="DRAINING_CALLS", reason=None,
                deadline=deadline, generation=generation, worker_alive=True,
            )
            # Cancel dispatch before waiting for its admitted Workbench calls to exit.
            self._drain_profile_dispatch(0.0)
            if not self._close_admission.wait_for_external_quiescence(deadline, generation):
                busy("BOOTSTRAP_CALLS_ACTIVE", "DRAINING_CALLS")
                return
            app = self._paper_application
            if app is None and self._close_unopened_runtime_candidate:
                safe, reason, pending = self._unopened_runtime_close_precondition()
                if not safe:
                    busy(reason or "PAPER_PENDING_STATE_UNKNOWN", "PRECONDITION", pending)
                    return

                drain_reason = drain_workbench()
                if drain_reason:
                    busy(drain_reason, "DRAINING_WORKBENCH")
                    return

                safe, reason, pending = self._unopened_runtime_close_precondition()
                if not safe:
                    busy(reason or "PAPER_PENDING_STATE_UNKNOWN", "PRECONDITION", pending)
                    return
                self._close_application_state = "ABSENT"
                self._close_resources_state = "ABSENT"
                self._close_pending = 0
                self._publish_close(
                    state="READY_FOR_LEASE_RELEASE", phase="READY_FOR_LEASE_RELEASE",
                    reason=None, pending=0, deadline=deadline, generation=generation,
                    worker_alive=True,
                )
                return
            if app is None:
                cursor = self._partial_resource_close_cursor
                if cursor is None and self._paper_resources is not None:
                    cursor = getattr(self._paper_resources, "close_cursor", None)
                if type(cursor) is ResourceCloseCursor:
                    self._close_resources_state = "PARTIAL"
                    try:
                        result = cursor.close_all_bounded(
                            close_generation=generation, deadline=deadline
                        )
                        if result.state != "COMPLETE":
                            busy({"RUNNING": "RESOURCE_CLOSE_RUNNING", "RETRYABLE": "RESOURCE_CLOSE_RETRYABLE", "OUTCOME_UNKNOWN": "RESOURCE_CLOSE_OUTCOME_UNKNOWN"}.get(result.state, "RESOURCE_CLOSE_RUNNING"), "CLOSING_RESOURCES")
                            return
                    except Exception:
                        busy("PAPER_PENDING_STATE_UNKNOWN", "CLOSING_RESOURCES")
                        return
                busy("PAPER_PENDING_STATE_UNKNOWN", "PRECONDITION", pending=None)
                return

            try:
                ledger_state = app._runtime.read_ledger()
                scheduler_state = app._scheduler.status()
            except Exception:
                busy("PAPER_USER_INTENT_UNKNOWN", "RECHECKING_USER_INTENT")
                return
            if not app._close_hint_matches(ledger_state, scheduler_state):
                busy("PAPER_USER_INTENT_CHANGED", "RECHECKING_USER_INTENT")
                return

            progress = app.quiesce_research_bounded(
                close_generation=generation, deadline=deadline
            )
            if progress.state != "QUIESCED":
                busy(progress.reason_code or "RESEARCH_DISPATCH_ACTIVE", "QUIESCING_RESEARCH")
                return
            progress = app.drain_paper_bounded(close_generation=generation, deadline=deadline)
            if progress.state != "DRAINED":
                busy(progress.reason_code or "PAPER_ORDERS_PENDING", "DRAINING_PAPER", progress.pending_paper_orders)
                return

            drain_reason = drain_workbench()
            if drain_reason:
                busy(drain_reason, "DRAINING_WORKBENCH")
                return
            progress = app.close_bounded(close_generation=generation, deadline=deadline)
            if progress.state != "CLOSED":
                busy(progress.reason_code or "PAPER_CLOSE_DEADLINE", progress.phase, progress.pending_paper_orders)
                return
            cursor_status = app._resource_close_cursor.status(close_generation=generation)
            if cursor_status.state != "COMPLETE":
                busy("RESOURCE_CLOSE_OUTCOME_UNKNOWN", "CLOSING_RESOURCES", 0)
                return
            self._close_application_state = "CLOSED"
            self._close_resources_state = "CLOSED"
            self._close_pending = 0
            self._publish_close(
                state="READY_FOR_LEASE_RELEASE", phase="READY_FOR_LEASE_RELEASE",
                reason=None, pending=0, deadline=deadline, generation=generation,
                worker_alive=True,
            )
        except PaperCloseError as exc:
            busy(exc.code, "DRAINING_CALLS")
        except Exception as exc:
            code = getattr(exc, "code", None)
            allowed = {
                "PAPER_CONTROL_REQUIRED", "PAPER_USER_INTENT_UNKNOWN", "PAPER_USER_INTENT_CHANGED",
                "BOOTSTRAP_CALLS_ACTIVE", "APP_WRITE_SCOPES_ACTIVE", "RESEARCH_DISPATCH_ACTIVE",
                "PAPER_ORDERS_PENDING", "PAPER_ORDERS_PENDING_AFTER_PUMP_STOP", "PAPER_PENDING_STATE_UNKNOWN",
                "BACKTEST_WORKERS_ACTIVE", "BACKTEST_SCOPE_UNVERIFIED", "SCHEDULER_BUSY",
                "PAPER_CLOSE_DEADLINE", "PAPER_CLOSE_ADMISSION_LATCHED", "PAPER_CLOSE_WORKER_ADMISSION_REVOKED",
                "PAPER_CLOSE_CAPABILITY_INVALID", "RESOURCE_CLOSE_RUNNING", "RESOURCE_CLOSE_RETRYABLE",
                "RESOURCE_CLOSE_OUTCOME_UNKNOWN", "PAPER_CLOSE_RESOURCE_OWNER_MISSING",
                "PROFILE_SNAPSHOT_BUSY", "PROFILE_LEASE_CLOSE_BUSY", "LEASE_RELEASE_UNCERTAIN",
            }
            busy(code if code in allowed else "PAPER_PENDING_STATE_UNKNOWN", self._close_phase)

    def finish_close_bounded(self, *, close_id: str, lease_ticket: object) -> BootstrapCloseAttempt:
        attempt = self.close_attempt_status(close_id=close_id)
        if attempt.state != "READY_FOR_LEASE_RELEASE":
            raise BootstrapApplicationError("PAPER_BOOTSTRAP_CLOSE_NOT_READY")
        try:
            lease_state = self._profile_lease.close_attempt_status(lease_ticket)
        except Exception as exc:
            raise BootstrapApplicationError("PAPER_BOOTSTRAP_CLOSE_LEASE_TICKET_INVALID") from exc
        if (getattr(lease_state, "state", None) != "RELEASED"
                or getattr(lease_state, "close_id", None) != close_id):
            self._publish_close(
                state="BUSY", phase="READY_FOR_LEASE_RELEASE", reason="LEASE_RELEASE_UNCERTAIN",
                pending=0, deadline=self._close_deadline, generation=self._close_generation,
                worker_alive=False,
            )
            return self._close_attempt
        self._close_admission.mark_finished(self._close_generation)
        with self._lock:
            self._paper_application = None
            self._paper_resources = None
            self._partial_resource_close_cursor = None
            self._paper_runtime_open_state = "CLOSED"
            self._close_workbench = None
            self._closed = True
            with _REGISTRY_LOCK:
                reference = _ISSUED_APPLICATIONS.get(id(self))
                if reference is not None and reference() is self:
                    _ISSUED_APPLICATIONS.pop(id(self), None)
        closed = self._publish_close(
            state="CLOSED", phase="CLOSED", reason=None, pending=0,
            deadline=self._close_deadline, generation=self._close_generation,
            worker_alive=False,
        )
        self._close_closed_result = closed
        return closed

    def _precommit_guard(self) -> None:
        self._require_open()
        self._assert_profile()
        self._require_restore_clear()
        # paper.sqlite3-journal belongs to the in-flight rollback transaction.
        # Every other core file and sidecar must still be absent immediately
        # before that transaction may commit.
        for relative in _CORE_STATE_PATHS[1:]:
            if any(_exists(member) for member in _state_members(self._profile_dir, relative)):
                raise BootstrapApplicationError("PAPER_BOOTSTRAP_PARTIAL_CORE_STATE")
        paper = self._profile_dir / _CORE_STATE_PATHS[0]
        if _exists(Path(f"{paper}-wal")) or _exists(Path(f"{paper}-shm")):
            raise BootstrapApplicationError("PAPER_BOOTSTRAP_PARTIAL_CORE_STATE")

    def account_setup(self) -> dict[str, object]:
        with self._lock, self._profile_lease.operation(), profile_initialization_lock(
            self._profile_dir
        ):
            self._require_open()
            self._assert_profile()
            account = _validate_account_core(self._profile_dir)
            if account is None:
                return {"status": "NOT_INITIALIZED", "can_initialize": True, "account": None}
            return {
                "status": "INITIALIZED",
                "can_initialize": False,
                "account": account["account"],
            }

    def read_current_account_identity(self) -> dict[str, object]:
        """Verify the current original profile identity without opening Paper."""
        with self._lock, self._profile_lease.operation(), profile_initialization_lock(
            self._profile_dir
        ):
            self._require_open()
            self._assert_profile()
            self._require_restore_clear()

            identity = self._identity_from_account_chain(
                self.account_setup(), self.account_configuration(), self.account_assembly(),
            )
            self._assert_profile()
            if self.restore_marker_status() != "ABSENT":
                raise BootstrapApplicationError("PAPER_PROFILE_IDENTITY_NOT_VERIFIED")
            return identity

    def _identity_from_account_chain(self, setup, configuration, assembly) -> dict[str, object]:
        """Project the existing same-account parser results, never re-read a different DTO."""
        from aq_next.paper_profile import profile_binding

        account = setup.get("account") if type(setup) is dict else None
        body = configuration.get("configuration") if type(configuration) is dict else None
        receipt = assembly.get("assembly") if type(assembly) is dict else None
        if (type(account) is not dict or setup.get("status") != "INITIALIZED"
                or type(body) is not dict or configuration.get("status") != "CONFIGURED"
                or type(receipt) is not dict or assembly.get("status") != "ASSEMBLED"):
            raise BootstrapApplicationError("PAPER_PROFILE_IDENTITY_NOT_VERIFIED")
        account_id = account.get("account_id")
        initial_cash = account.get("initial_cash")
        configuration_digest = body.get("digest")
        identity = {
            "schema": _START_IDENTITY_SCHEMA,
            "account_id": account_id,
            "profile_binding_sha256": profile_binding(self._profile_dir),
            "configuration_digest": configuration_digest,
            "assembly_digest": receipt.get("digest"),
        }
        if (not _valid_start_identity(identity) or type(initial_cash) is not str
                or body.get("account_id") != account_id or body.get("initial_cash") != initial_cash
                or receipt.get("account_id") != account_id or receipt.get("initial_cash") != initial_cash
                or receipt.get("configuration_digest") != configuration_digest):
            raise BootstrapApplicationError("PAPER_PROFILE_IDENTITY_NOT_VERIFIED")
        return identity

    def _start_review_file_generation(self):
        """Constant-size witnesses for the files already checked by original parsers."""
        stamps = []
        try:
            for name in (_ACCOUNT_CONFIG_FILE_NAME, _ACCOUNT_ASSEMBLY_RECEIPT_NAME):
                leaf = assert_regular_owned_file(self._profile_dir / name)
                stamps.append((leaf.st_dev, leaf.st_ino, leaf.st_size, leaf.st_mtime_ns, leaf.st_ctime_ns))
        except (OSError, PathGuardError):
            return None
        return tuple(stamps)

    def _start_review_projection(self, generation, owner, setup, configuration, assembly):
        if generation is None or self._paper_application is not owner:
            return {}
        try:
            identity = self._identity_from_account_chain(setup, configuration, assembly)
            self._assert_profile()
            if (self.restore_marker_status() != "ABSENT"
                    or generation != self._start_review_file_generation()
                    or self._paper_application is not owner
                    or owner is not None and (
                        owner._profile_lease is not self._profile_lease
                        or owner._account_configuration_digest != identity["configuration_digest"]
                        or owner._spec.account_id != identity["account_id"]
                    )):
                return {}
            return {"paper_start_review": identity}
        except (BootstrapApplicationError, ProfileLeaseError, OSError, ValueError):
            return {}

    def _assert_start_review_current(self, identity, generation, lease_view):
        """Full original-owner check at outer phases, never at a commit callback."""
        try:
            self._profile_lease.revalidate_lifecycle(lease_view)
            if (generation is None or generation != self._start_review_file_generation()
                    or self.read_current_account_identity() != identity
                    or generation != self._start_review_file_generation()):
                raise BootstrapApplicationError("PAPER_START_REVIEW_STALE")
        except Exception as exc:
            raise BootstrapApplicationError("PAPER_START_REVIEW_STALE") from exc

    @staticmethod
    def _reviewed_start_control_supported() -> bool:
        from aq_next.paper_application import PaperApplication

        try:
            return "_reviewed_start_guard" in inspect.signature(PaperApplication.control).parameters
        except (TypeError, ValueError):
            return False

    def _make_reviewed_start_guard(self, identity, generation, lease_view):
        from aq_next.paper_application import require_issued_paper_application

        try:
            owner = require_issued_paper_application(self._paper_application)
            lease = self._profile_lease
            runtime, scheduler, resources = owner._runtime, owner._scheduler, self._paper_resources
            ledger, session = runtime._ledger, runtime._session_store
            qualification_resources = owner._runtime_qualification_resources
        except Exception as exc:
            raise BootstrapApplicationError("PAPER_START_REVIEW_OWNER_CHANGED") from exc

        def guard():
            # Both original commit owners call this. No bootstrap or store
            # lock, provider access, status/replay read, or new write here.
            try:
                lease.revalidate_lifecycle(lease_view)
                if (self._profile_lease is not lease or self._closed
                        or self._paper_application is not owner or owner._closed or owner._closing
                        or owner._profile_lease is not lease or owner._profile_dir != self._profile_dir
                        or owner._spec.account_id != identity["account_id"]
                        or owner._account_configuration_digest != identity["configuration_digest"]
                        or owner._runtime is not runtime or owner._scheduler is not scheduler
                        or runtime.profile_lease is not lease or scheduler._profile_lease is not lease
                        or runtime._ledger is not ledger or runtime._session_store is not session
                        or session._profile_lease is not lease or resources is None
                        or self._paper_resources is not resources
                        or owner._runtime_qualification_resources is not qualification_resources):
                    raise BootstrapApplicationError("PAPER_START_REVIEW_OWNER_CHANGED")
                if generation is None or generation != self._start_review_file_generation():
                    raise BootstrapApplicationError("PAPER_START_REVIEW_STALE")
            except BootstrapApplicationError:
                raise
            except Exception as exc:
                raise BootstrapApplicationError("PAPER_START_REVIEW_OWNER_CHANGED") from exc

        guard()
        return guard

    def _config6_prune_operation_state(self, now: float) -> None:
        for command_key, operation in tuple(self._config6_operations.items()):
            expires_at = operation.get("expires_at")
            if type(expires_at) is not float or expires_at > now:
                continue
            reference = operation.get("reference")
            if type(reference) is str:
                self._config6_references[reference] = {
                    "state": "EXPIRED", "expires_at": expires_at,
                }
            self._config6_expired_command_keys[command_key] = expires_at
            self._config6_operations.pop(command_key, None)
        while len(self._config6_expired_command_keys) > 256:
            self._config6_expired_command_keys.popitem(last=False)
        while len(self._config6_references) > 256:
            self._config6_references.popitem(last=False)
        while len(self._config6_configure_replays) > 64:
            self._config6_configure_replays.popitem(last=False)

    def _config6_settings_store(self):
        """Return this Application's retained original MODEL_ROUTE owner."""
        with self._lock:
            if self._config6_model_route_store is None:
                from aq_next.providers.settings import LLMSettingsStore

                self._config6_model_route_store = LLMSettingsStore(
                    self._profile_dir, profile_lease=self._profile_lease,
                )
            return self._config6_model_route_store

    @staticmethod
    def _config6_factory_accepts_listing_months(factory: object) -> bool:
        try:
            parameters = inspect.signature(factory).parameters
        except (TypeError, ValueError):
            return False
        return (
            "minimum_listing_calendar_months" in parameters
            or any(
                item.kind is inspect.Parameter.VAR_KEYWORD
                for item in parameters.values()
            )
        )

    @staticmethod
    def _config6_factory_accepts_age_reference(factory: object) -> bool:
        try:
            parameters = inspect.signature(factory).parameters
        except (TypeError, ValueError):
            return False
        parameter = parameters.get("listing_age_reference_day")
        return (
            parameter is not None and parameter.kind is not inspect.Parameter.POSITIONAL_ONLY
            or any(item.kind is inspect.Parameter.VAR_KEYWORD for item in parameters.values())
        )

    def _config6_calendar_owner_instance(
        self, *, minimum_listing_calendar_months: int | None = None,
        listing_age_reference_day: date | None = None,
    ):
        """Return the owner pair bound to this preview's listing-age choice.

        A changed choice gets a new producer/provider pair. Existing issued
        CONFIG/6 references retain their original owner objects and snapshots;
        no owner-private state or prior public summary is edited in place.
        A future age reference always gets an independent pair and never
        replaces the current preview owner; construction performs no fetch.
        """
        if listing_age_reference_day is not None and (
            type(listing_age_reference_day) is not date
            or minimum_listing_calendar_months is None
        ):
            raise BootstrapApplicationError("CALENDAR_FUTURE_LISTING_REFERENCE_INVALID")
        with self._lock:
            current = self._config6_calendar_producer
            if listing_age_reference_day is None and current is not None and (
                minimum_listing_calendar_months is None
                or self._config6_calendar_listing_months
                == minimum_listing_calendar_months
            ):
                return current

            factory = self._calendar_producer_factory
            if factory is not None:
                if (listing_age_reference_day is not None
                        and not self._config6_factory_accepts_age_reference(factory)):
                    raise BootstrapApplicationError("CALENDAR_FUTURE_OWNER_FACTORY_UNSUPPORTED")
                if (
                    minimum_listing_calendar_months is not None
                    and not self._config6_factory_accepts_listing_months(factory)
                ):
                    raise BootstrapApplicationError(
                        "CALENDAR_LISTING_AGE_OWNER_FACTORY_UNSUPPORTED",
                    )
                producer = factory(
                    self._profile_dir,
                    profile_lease=self._profile_lease,
                    **({
                        "minimum_listing_calendar_months":
                            minimum_listing_calendar_months,
                    } if minimum_listing_calendar_months is not None else {}),
                    **({"listing_age_reference_day": listing_age_reference_day}
                       if listing_age_reference_day is not None else {}),
                )
                if current is not None and producer is current:
                    raise BootstrapApplicationError(
                        "CALENDAR_LISTING_AGE_OWNER_FACTORY_REUSED",
                    )
            else:
                from aq_next.data.official_ashare_directory import (
                    OfficialAshareDirectoryProvider,
                )
                from aq_next.data.trading_calendar import TradingCalendarProducer

                directory_factory = self._catalog_provider_factory
                if directory_factory is not None:
                    if (listing_age_reference_day is not None
                            and not self._config6_factory_accepts_age_reference(directory_factory)):
                        raise BootstrapApplicationError("CALENDAR_FUTURE_DIRECTORY_FACTORY_UNSUPPORTED")
                    if (
                        minimum_listing_calendar_months is not None
                        and not self._config6_factory_accepts_listing_months(
                            directory_factory,
                        )
                    ):
                        raise BootstrapApplicationError(
                            "CALENDAR_LISTING_AGE_DIRECTORY_FACTORY_UNSUPPORTED",
                        )
                    directory_provider = directory_factory(
                        **({
                            "minimum_listing_calendar_months":
                                minimum_listing_calendar_months,
                        } if minimum_listing_calendar_months is not None else {}),
                        **({"listing_age_reference_day": listing_age_reference_day}
                           if listing_age_reference_day is not None else {}),
                    )
                else:
                    official_provider = OfficialAshareDirectoryProvider()
                    settings = self._config6_data_source_settings_instance()
                    if self._config6_tushare_authorization_configured(settings):
                        from aq_next.data.four_board_directory import (
                            FourBoardDirectoryProvider,
                        )

                        directory_provider = FourBoardDirectoryProvider(
                            settings=settings,
                            official_provider=official_provider,
                            minimum_listing_calendar_months=(
                                minimum_listing_calendar_months
                            ),
                            **({"listing_age_reference_day": listing_age_reference_day}
                               if listing_age_reference_day is not None else {}),
                        )
                    else:
                        from aq_next.data.official_bse_directory import (
                            OfficialBseDirectoryProvider,
                        )
                        from aq_next.data.four_board_directory import (
                            FourBoardDirectoryProvider,
                        )

                        directory_provider = FourBoardDirectoryProvider(
                            settings=settings,
                            official_provider=official_provider,
                            bse_provider=OfficialBseDirectoryProvider(),
                            minimum_listing_calendar_months=(
                                minimum_listing_calendar_months
                            ),
                            **({"listing_age_reference_day": listing_age_reference_day}
                               if listing_age_reference_day is not None else {}),
                        )
                if current is not None and directory_provider is getattr(
                    current, "_config6_directory_provider", None,
                ):
                    raise BootstrapApplicationError(
                        "CALENDAR_LISTING_AGE_DIRECTORY_FACTORY_REUSED",
                    )
                producer = TradingCalendarProducer(
                    self._profile_dir,
                    profile_lease=self._profile_lease,
                    directory_provider=directory_provider,
                )

            if current is not None and producer is current:
                raise BootstrapApplicationError(
                    "CALENDAR_LISTING_AGE_OWNER_FACTORY_REUSED",
                )
            if (current is not None
                    and getattr(producer, "_config6_directory_provider", None)
                    is getattr(current, "_config6_directory_provider", object())):
                raise BootstrapApplicationError(
                    "CALENDAR_LISTING_AGE_DIRECTORY_FACTORY_REUSED",
                )

            if listing_age_reference_day is not None:
                from aq_next.data.four_board_directory import FourBoardDirectoryProvider
                from aq_next.data.trading_calendar import TradingCalendarProducer

                future_directory = getattr(producer, "_config6_directory_provider", None)
                if (type(producer) is not TradingCalendarProducer
                        or type(future_directory) is not FourBoardDirectoryProvider
                        or future_directory._listing_age_reference_day != listing_age_reference_day
                        or future_directory._minimum_listing_calendar_months != minimum_listing_calendar_months):
                    raise BootstrapApplicationError("CALENDAR_FUTURE_OWNER_BINDING_INVALID")
                return producer

            self._config6_calendar_producer = producer
            self._config6_calendar_listing_months = (
                minimum_listing_calendar_months
            )
            return producer

    def _config6_data_source_settings_instance(self):
        """Retain the redacted DataSourceSettings owner for this profile lease."""
        with self._lock:
            if self._config6_data_source_settings is None:
                from aq_next.data.source_settings import DataSourceSettings

                self._config6_data_source_settings = DataSourceSettings(
                    self._profile_dir,
                    profile_lease=self._profile_lease,
                )
            return self._config6_data_source_settings

    @staticmethod
    def _config6_tushare_authorization_configured(settings) -> bool:
        """Use only DataSourceSettings' redacted configured-state projection."""
        try:
            entries = settings.list()
        except Exception:
            return False
        if type(entries) is not list:
            return False
        entry = next(
            (item for item in entries
             if type(item) is dict and item.get("provider_id") == "TUSHARE"),
            None,
        )
        configured = entry.get("credential_configured") if type(entry) is dict else None
        return (
            type(entry) is dict
            and entry.get("configuration_error") is None
            and type(configured) is dict
            and any(value is True for value in configured.values())
        )

    def _config6_budget_owner_instance(self):
        """Return this Application's exact original target BudgetStore owner."""
        with self._lock:
            if self._config6_budget_store is None:
                from aq_next.providers.budgeted import BudgetStore

                self._config6_budget_store = BudgetStore.acquire_config6_owner(
                    self._profile_dir / "model-budget.sqlite3",
                    profile_lease=self._profile_lease,
                )
            return self._config6_budget_store

    def _config6_read_calendar_directory(
        self, *, minimum_listing_calendar_months: int | None = None,
    ):
        """Read the cached calendar and bind a directory snapshot to this choice."""
        from aq_next.data.eastmoney_catalog import AshareDirectory
        from aq_next.data.official_ashare_directory import (
            OfficialAshareDirectoryProvider,
        )
        from aq_next.data.four_board_directory import FourBoardDirectoryProvider
        from aq_next.data.trading_calendar import TradingCalendar

        owner = self._config6_calendar_owner_instance(
            minimum_listing_calendar_months=minimum_listing_calendar_months,
        )
        lease = self._profile_lease

        def read_current():
            try:
                with lease.operation():
                    with lease.store_path_scope(owner.cache_path):
                        lease.assert_owner()
                        with owner._config6_lock:
                            calendar, cache_digest, cache_error = (
                                owner._config6_read_cache_locked()
                            )
                            provider = owner._config6_directory_provider
                            directory = None
                            directory_blocker = "DIRECTORY_SOURCE_UNAVAILABLE"
                            if (
                                provider is owner._config6_directory_provider_issued
                                and type(provider) in {
                                    OfficialAshareDirectoryProvider,
                                    FourBoardDirectoryProvider,
                                }
                            ):
                                with provider._config6_read_scope() as directory_snapshot:
                                    directory_blocker = directory_snapshot[4]
                                    if directory_snapshot[3] is True and directory_blocker is None:
                                        directory = object.__getattribute__(
                                            provider, "_config6_directory",
                                        )
                            if cache_error is not None:
                                return owner, calendar, cache_digest, directory, cache_error
                            if type(calendar) is not TradingCalendar or type(cache_digest) is not str:
                                return owner, calendar, cache_digest, directory, "NO_CALENDAR"
                            if len(calendar.days) < 1:
                                return owner, calendar, cache_digest, directory, "CALENDAR_EMPTY"
                            if type(directory) is not AshareDirectory:
                                return (
                                    owner, calendar, cache_digest, directory,
                                    directory_blocker or "DIRECTORY_SOURCE_UNAVAILABLE",
                                )
                            return owner, calendar, cache_digest, directory, None
            except Exception as exc:
                code = getattr(exc, "code", None)
                if type(code) is not str or re.fullmatch(r"[A-Z][A-Z0-9_]{0,127}", code) is None:
                    code = "CALENDAR_OWNER_STATE_UNAVAILABLE"
                return owner, None, None, None, code

        snapshot = read_current()
        _snapshot_owner, calendar, cache_digest, directory, source_error = snapshot
        if (
            source_error is None
            and type(calendar) is TradingCalendar
            and type(cache_digest) is str
            and type(directory) is not AshareDirectory
        ):
            provider = owner._config6_directory_provider
            if (
                provider is owner._config6_directory_provider_issued
                and type(provider) in {
                    OfficialAshareDirectoryProvider,
                    FourBoardDirectoryProvider,
                }
            ):
                try:
                    with lease.operation():
                        lease.assert_owner()
                        provider.fetch_directory()
                except Exception as exc:
                    code = getattr(exc, "code", None)
                    if type(code) is not str or re.fullmatch(
                        r"[A-Z][A-Z0-9_]{0,127}", code,
                    ) is None:
                        code = "DIRECTORY_SOURCE_UNAVAILABLE"
                    return owner, calendar, cache_digest, None, code
                snapshot = read_current()
        return snapshot

    @staticmethod
    def _config6_enter_owner_pins(
        stack: ExitStack,
        owner_bindings: Mapping[str, Mapping[str, object]],
        *,
        own_commit_continuation: object | None = None,
    ) -> None:
        """Pin exact original owners in the documented ASCII owner order."""
        for owner_id in sorted(owner_bindings):
            binding = owner_bindings[owner_id]
            pin = binding["pin"]
            observation = binding["observation"]
            continuation = (
                own_commit_continuation if owner_id == "MODEL_GRANT" else None
            )
            stack.enter_context(pin(
                observation,
                own_commit_continuation=continuation,
            ))

    def _config6_prepare_candidate(
        self, *, command_key: str, choices: Mapping[str, object], now: float,
    ) -> tuple[list[dict[str, str]], dict[str, object] | None]:
        """Build one candidate from the exact read-only owner projections."""
        from aq_next.paper_account_config import (
            CONFIG6_CANDIDATE_ADMISSION_SCHEMA,
            CONFIG6_PROSPECTIVE_CANDIDATE_SCHEMA_V2,
            EXECUTION_BUNDLE_SCHEMA_V2,
            PHASE_CONSUMER_BINDING_SCHEMA,
            PaperAccountConfigError,
            _symbols_digest,
            build_config6_prospective_candidate_v2,
            build_config6_prospective_subject,
            derive_account_request,
            validate_config6_candidate_admission,
        )
        from aq_next.paper_profile import profile_binding, policy_binding_digest

        blockers: list[dict[str, str]] = []
        settings_store = self._config6_settings_store()
        try:
            route_projection = settings_store.public_model_route_projection()
        except Exception as exc:
            code = getattr(exc, "code", None)
            if type(code) is not str or re.fullmatch(r"[A-Z][A-Z0-9_]{0,127}", code) is None:
                code = "ACCOUNT_CONFIG_MODEL_ROUTE_NOT_READY"
            return [{"owner": "MODEL_ROUTE", "code": code}], None
        if (
            type(route_projection) is not dict
            or route_projection.get("state") != "READY"
            or type(route_projection.get("projection_digest")) is not str
            or type(route_projection.get("generation")) is not int
            or type(route_projection.get("projection")) is not dict
        ):
            raw = route_projection.get("blockers") if type(route_projection) is dict else None
            route_codes = [
                item["code"] for item in raw or ()
                if type(item) is dict and item.get("owner") == "MODEL_ROUTE"
                and type(item.get("code")) is str
            ] if type(raw) in (list, tuple) else []
            return [{
                "owner": "MODEL_ROUTE",
                "code": route_codes[0] if route_codes else "ACCOUNT_CONFIG_MODEL_ROUTE_NOT_READY",
            }], None

        public_route = route_projection["projection"]
        connection = public_route.get("connection")
        from aq_next.providers.configured_model import configured_provider_id

        model_provider_id = (
            configured_provider_id(
                connection.get("provider_type"), connection.get("protocol"),
            ) if type(connection) is dict else None
        )
        if (
            type(connection) is not dict
            or model_provider_id is None
            or connection.get("enabled") is not True
            or connection.get("quick_model") != choices.get("model_name")
            or type(connection.get("base_url")) is not str
            or type(connection.get("max_input_bytes")) is not int
            or connection["max_input_bytes"] < 1
            or type(connection.get("max_output_tokens")) is not int
            or connection["max_output_tokens"] < 1
        ):
            return [{
                "owner": "MODEL_ROUTE",
                "code": "ACCOUNT_CONFIG_MODEL_PROVIDER_NOT_EXECUTABLE",
            }], None

        setup = _validate_account_core(self._profile_dir)
        account = setup.get("account") if type(setup) is dict else None
        if setup is None or type(account) is not dict:
            raise BootstrapApplicationError("ACCOUNT_NOT_INITIALIZED")
        account_id = account.get("account_id")
        initial_cash = account.get("initial_cash")
        try:
            cash_minor_decimal = Decimal(str(initial_cash)) * Decimal(100)
            cash_minor = int(cash_minor_decimal)
            if cash_minor_decimal != Decimal(cash_minor):
                raise InvalidOperation
        except (InvalidOperation, ValueError, TypeError, OverflowError) as exc:
            raise BootstrapApplicationError("ACCOUNT_CONFIG_ACCOUNT_INVALID") from exc

        calendar_owner, calendar, cache_digest, directory, source_error = (
            self._config6_read_calendar_directory(
                minimum_listing_calendar_months=choices.get(
                    "minimum_listing_calendar_months",
                ),
            )
        )
        from aq_next.data.trading_calendar import (
            GRADE_SOURCE_VERIFIED,
            SOURCE_AKSHARE_SINA,
            TradingCalendar,
        )

        if (
            type(calendar) is not TradingCalendar
            or type(cache_digest) is not str
            or not calendar.days
        ):
            return [{
                "owner": "CALENDAR",
                "code": source_error or "NO_CALENDAR",
            }], None

        # The seed is a prospective identity only. It uses cached source bytes
        # and their first bounded horizon; no date or clock is sampled here.
        trading_days = list(calendar.days[:20])
        if not trading_days:
            return [{"owner": "CALENDAR", "code": "CALENDAR_EMPTY"}], None
        try:
            # The prospective subject is also the BudgetStore owner's subject.
            # Bind it to that owner's exact Lease-custodied store target, rather
            # than the profile directory identity used by client issue tracking.
            budget_owner = self._config6_budget_owner_instance()
            budget_binding = budget_owner._profile_binding_hash()
            profile_root_binding = profile_binding(self._profile_dir)
        except Exception as exc:
            code = getattr(exc, "code", None)
            if type(code) is not str or re.fullmatch(r"[A-Z][A-Z0-9_]{0,127}", code) is None:
                code = "PAPER_MODEL_GRANT_NOT_READY"
            return [{"owner": "MODEL_GRANT", "code": code}], None
        lifecycle = self._profile_lease.observe_lifecycle()
        selected_route = {
            "provider_id": model_provider_id,
            "requested_model_id": connection["quick_model"],
            "route_scope": {"endpoint_identity": connection["base_url"].rstrip("/")},
        }
        stable_grant_id = "paper-model-grant-" + hashlib.sha256(
            str(account_id).encode("utf-8")
        ).hexdigest()[:24]
        seed = {
            "schema": CONFIG6_PROSPECTIVE_CANDIDATE_SCHEMA_V2,
            "account_id": account_id,
            "initial_cash_minor": cash_minor,
            "profile_binding_hash": budget_binding,
            "profile_lease_instance_nonce": lifecycle.lease_instance_nonce,
            "profile_lease_lifecycle_generation": lifecycle.lifecycle_generation,
            "canonical_choices": dict(choices),
            "public_model_route_projection_digest": route_projection["projection_digest"],
            "public_model_route_generation": route_projection["generation"],
            "server_defaults": {
                "universe_mode": "ALL_MARKET",
                "research_mode": "LAYERED",
                "strategy_version": "paper-default@1",
                "schedule_id": "PAPER-DEFAULT-SCHEDULE",
                "schedule_version": 1,
                "calendar_id": calendar.calendar_id,
                "calendar_digest": cache_digest,
                "trading_days": trading_days,
                "trusted_clock_display_name": "Microsoft（默认）",
            },
            "planned_grant_identity": {
                "account_id": account_id,
                "model_grant_id": stable_grant_id,
                "model_grant_version": 1,
                "model_account_id": account_id,
            },
            "selected_source_route_scope_projection": selected_route,
        }
        try:
            candidate = build_config6_prospective_candidate_v2(seed_payload=seed)
            subject = build_config6_prospective_subject(candidate)
        except PaperAccountConfigError as exc:
            raise BootstrapApplicationError(exc.code) from exc

        from aq_next.data import equity_disclosures, paper_market_data, paper_phase_evidence
        from aq_next.data.equity_disclosures import EquityDisclosureProviderRegistry
        from aq_next.data.paper_market_data import ObservedPaperMarketData
        from aq_next.execution import paper_default_policy
        from aq_next.providers import budgeted
        from aq_next.research import team_capacity

        symbols: tuple[str, ...] = ()
        from aq_next.data.eastmoney_catalog import AshareDirectory
        if type(directory) is AshareDirectory:
            symbols = tuple(row.symbol for row in directory.rows)

        def no_clock():
            raise RuntimeError("CONFIG6_PROSPECTIVE_ADMISSION_MUST_NOT_SAMPLE_CLOCK")

        try:
            pit_owner = ObservedPaperMarketData(
                symbols, no_clock, provider_factories=(),
            )
        except Exception as exc:
            code = getattr(exc, "code", None)
            if type(code) is not str or re.fullmatch(r"[A-Z][A-Z0-9_]{0,127}", code) is None:
                code = "PAPER_CONFIG6_PIT_SOURCE_RIGHTS_NOT_READY"
            return [{"owner": "PIT_RIGHTS", "code": code}], None
        news_owner = EquityDisclosureProviderRegistry(())
        try:
            budget_namespace = budget_owner.inspect_config6_candidate_namespace(
                account_id=account_id,
            )
            budget_observation = budget_owner.observe_config6_generation(
                subject=subject,
            )
        except Exception as exc:
            code = getattr(exc, "code", None)
            if type(code) is not str or re.fullmatch(r"[A-Z][A-Z0-9_]{0,127}", code) is None:
                code = "PAPER_MODEL_GRANT_NOT_READY"
            blockers.append({"owner": "MODEL_GRANT", "code": code})
            budget_namespace = None
            budget_observation = None

        admissions: dict[str, dict[str, object]] = {}

        def add_admission(owner_id: str, call, fallback: str) -> dict[str, object] | None:
            try:
                value = call()
                verified = validate_config6_candidate_admission(
                    value,
                    expected_candidate_digest=candidate.prospective_candidate_digest,
                    expected_owner=owner_id,
                )
            except Exception as exc:
                code = getattr(exc, "code", None)
                if type(code) is not str or re.fullmatch(r"[A-Z][A-Z0-9_]{0,127}", code) is None:
                    code = fallback
                blockers.append({"owner": owner_id, "code": code})
                return None
            admissions[owner_id] = verified
            if verified["state"] != "ADMISSIBLE":
                blockers.append({"owner": owner_id, "code": verified["code"]})
            return verified

        policy_admission = add_admission(
            "POLICY_SOURCE",
            lambda: paper_default_policy.admit_candidate(candidate, subject=subject),
            "PAPER_DEFAULT_POLICY_SOURCE_STATE_UNAVAILABLE",
        )
        phase_admission = add_admission(
            "PHASE_SOURCE",
            lambda: paper_phase_evidence.admit_candidate(candidate, subject=subject),
            "PHASE_PROVIDER_NOT_READY",
        )
        minute_admission = add_admission(
            "MINUTE_SOURCE",
            lambda: paper_market_data.admit_candidate(candidate, subject=subject),
            "ACCOUNT_CONFIG_MINUTE_SOURCE_NOT_READY",
        )
        calendar_admission = add_admission(
            "CALENDAR",
            lambda: calendar_owner.admit_candidate(candidate, subject=subject),
            source_error or "CALENDAR_SOURCE_UNAVAILABLE",
        )
        capacity_admission = add_admission(
            "TEAM_CAPACITY",
            lambda: team_capacity.admit_candidate(
                candidate,
                subject=subject,
                model_route_projection=route_projection,
            ),
            "PAPER_TEAM_CAPACITY_AUTHORITY_NOT_QUALIFIED",
        )
        pit_admission = add_admission(
            "PIT_RIGHTS",
            lambda: pit_owner.admit_candidate(candidate, subject=subject),
            "PAPER_CONFIG6_PIT_SOURCE_RIGHTS_NOT_READY",
        )
        news_admission = add_admission(
            "NEWS_RIGHTS",
            lambda: news_owner.admit_candidate(candidate, subject=subject),
            "PAPER_CONFIG6_NEWS_SOURCE_RIGHTS_NOT_READY",
        )

        try:
            route_observation = settings_store.observe_config6_generation(
                subject=subject,
            )
            route_ready = (
                route_observation.state == "READY"
                and not route_observation.blockers
            )
            route_admission = {
                "schema": CONFIG6_CANDIDATE_ADMISSION_SCHEMA,
                "owner": "MODEL_ROUTE",
                "state": "ADMISSIBLE" if route_ready else "NOT_READY",
                "prospective_candidate_digest": candidate.prospective_candidate_digest,
                "owner_generation": route_observation.observation_generation,
                "revocation_generation": 0,
                "code": None if route_ready else (
                    route_observation.blockers[0].code
                    if route_observation.blockers else "ACCOUNT_CONFIG_MODEL_ROUTE_NOT_READY"
                ),
                "source_projection": None,
            }
            route_admission = validate_config6_candidate_admission(
                route_admission,
                expected_candidate_digest=candidate.prospective_candidate_digest,
                expected_owner="MODEL_ROUTE",
            )
            admissions["MODEL_ROUTE"] = route_admission
            if not route_ready:
                blockers.append({"owner": "MODEL_ROUTE", "code": route_admission["code"]})
        except Exception as exc:
            code = getattr(exc, "code", None)
            if type(code) is not str or re.fullmatch(r"[A-Z][A-Z0-9_]{0,127}", code) is None:
                code = "ACCOUNT_CONFIG_MODEL_ROUTE_NOT_READY"
            blockers.append({"owner": "MODEL_ROUTE", "code": code})
            route_observation = None
            route_admission = None

        source_config = None
        if (
            capacity_admission is not None
            and capacity_admission["state"] == "ADMISSIBLE"
        ):
            capacity_projection = capacity_admission["source_projection"]
            source_config = (
                capacity_projection.get("source_config")
                if type(capacity_projection) is dict else None
            )
        if budget_namespace is None or budget_observation is None:
            if not any(item["owner"] == "MODEL_GRANT" for item in blockers):
                blockers.append({"owner": "MODEL_GRANT", "code": "PAPER_MODEL_GRANT_NOT_READY"})
            grant_admission = None
        elif type(source_config) is dict and capacity_admission is not None:
            grant_admission = add_admission(
                "MODEL_GRANT",
                lambda: budget_owner.can_issue_for_candidate(
                    candidate,
                    subject=subject,
                    source_config=source_config,
                    capacity_admission=capacity_admission,
                ),
                "PAPER_MODEL_GRANT_NOT_READY",
            )
        else:
            grant_admission = None
            blockers.append({"owner": "MODEL_GRANT", "code": "PAPER_MODEL_GRANT_NOT_READY"})

        if blockers:
            return config6_blockers_in_contract_order(blockers), None

        try:
            policy_observation = paper_default_policy.observe_config6_generation(
                subject=subject,
            )
            phase_observation = paper_phase_evidence.observe_config6_generation(
                subject=subject,
            )
            minute_observation = paper_market_data.observe_config6_generation(
                subject=subject,
            )
            calendar_observation = calendar_owner.observe_config6_generation(
                subject=subject,
            )
            capacity_observation = team_capacity.observe_config6_generation(
                subject=subject,
                candidate=candidate,
                model_route_projection=route_projection,
            )
            pit_observation = pit_owner.observe_config6_generation(subject=subject)
            news_observation = news_owner.observe_config6_generation(subject=subject)
            # The original settings observation used to form MODEL_ROUTE admission
            # is retained; a second object would not be the exact issued snapshot.
            observations = {
                "POLICY_SOURCE": policy_observation,
                "PHASE_SOURCE": phase_observation,
                "MINUTE_SOURCE": minute_observation,
                "CALENDAR": calendar_observation,
                "TEAM_CAPACITY": capacity_observation,
                "PIT_RIGHTS": pit_observation,
                "NEWS_RIGHTS": news_observation,
                "MODEL_ROUTE": route_observation,
                "MODEL_GRANT": budget_observation,
            }
        except Exception as exc:
            code = getattr(exc, "code", None)
            owner_id = getattr(exc, "owner_id", None)
            if owner_id not in {
                "POLICY_SOURCE", "PHASE_SOURCE", "MINUTE_SOURCE", "CALENDAR",
                "TEAM_CAPACITY", "PIT_RIGHTS", "NEWS_RIGHTS", "MODEL_ROUTE", "MODEL_GRANT",
            }:
                owner_id = "MODEL_GRANT"
            if type(code) is not str or re.fullmatch(r"[A-Z][A-Z0-9_]{0,127}", code) is None:
                code = "PAPER_MODEL_GRANT_NOT_READY" if owner_id == "MODEL_GRANT" else "ACCOUNT_CONFIG_OWNER_GENERATION_STALE"
            return [{"owner": owner_id, "code": code}], None

        for owner_id, observation in observations.items():
            admission = admissions.get(owner_id)
            if (
                admission is None
                or observation is None
                or observation.owner_id != owner_id
                or observation.state != "READY"
                or observation.blockers
                or admission.get("state") != "ADMISSIBLE"
                or admission.get("owner_generation") != observation.observation_generation
            ):
                code = (
                    observation.blockers[0].code
                    if observation is not None and observation.blockers
                    else "ACCOUNT_CONFIG_OWNER_GENERATION_STALE"
                )
                blockers.append({"owner": owner_id, "code": code})
        if blockers:
            return config6_blockers_in_contract_order(blockers), None

        owner_bindings: dict[str, dict[str, object]] = {
            "POLICY_SOURCE": {"pin": paper_default_policy.pin_config6_generation, "observation": policy_observation},
            "PHASE_SOURCE": {"pin": paper_phase_evidence.pin_config6_generation, "observation": phase_observation},
            "MINUTE_SOURCE": {"pin": paper_market_data.pin_config6_generation, "observation": minute_observation},
            "CALENDAR": {"pin": calendar_owner.pin_config6_generation, "observation": calendar_observation},
            "TEAM_CAPACITY": {"pin": team_capacity.pin_config6_generation, "observation": capacity_observation},
            "PIT_RIGHTS": {"pin": pit_owner.pin_config6_generation, "observation": pit_observation},
            "NEWS_RIGHTS": {"pin": news_owner.pin_config6_generation, "observation": news_observation},
            "MODEL_ROUTE": {"pin": settings_store.pin_config6_generation, "observation": route_observation},
            "MODEL_GRANT": {"pin": budget_owner.pin_config6_generation, "observation": budget_observation},
        }

        try:
            with ExitStack() as stack:
                for owner_id in sorted(owner_bindings):
                    try:
                        self._config6_enter_owner_pins(
                            stack, {owner_id: owner_bindings[owner_id]},
                        )
                    except Exception as exc:
                        code = getattr(exc, "code", None)
                        if type(code) is not str or re.fullmatch(r"[A-Z][A-Z0-9_]{0,127}", code) is None:
                            code = "ACCOUNT_CONFIG_OWNER_GENERATION_STALE"
                        blockers.append({"owner": owner_id, "code": code})
                        return config6_blockers_in_contract_order(blockers), None

                from aq_next.data.paper_phase_evidence import (
                    EXCHANGE_RULE_VERSION,
                    PHASE_MANIFEST_SCHEMA,
                    _PHASE_ORDER,
                    _PHASE_SPEC,
                    validate_phase_manifest_block,
                )
                from aq_next.execution.paper_default_policy import (
                    paper_default_policy_from_config,
                    paper_default_policy_with_phase_execution,
                )
                from aq_next.persistence.ledger import (
                    PAPER_SIMULATED_COMMIT_DEADLINE,
                )
                from aq_next.research.team_binding import ROLE_SPEC_VERSION
                policy_projection = policy_admission.get("source_projection")
                phase_projection = phase_admission.get("source_projection")
                minute_projection = minute_admission.get("source_projection")
                calendar_projection = calendar_admission.get("source_projection")
                if any(type(item) is not dict for item in (
                    policy_projection, phase_projection, minute_projection, calendar_projection,
                )):
                    return [{"owner": "POLICY_SOURCE", "code": "PAPER_DEFAULT_POLICY_SOURCE_STATE_UNAVAILABLE"}], None
                builder_inputs = policy_projection.get("builder_inputs")
                phase_provider_ids = phase_projection.get("phase_source_provider_contract_ids")
                minute_ids = minute_projection.get("minute_bar_source_provider_contract_ids")
                if (
                    type(builder_inputs) is not dict
                    or type(phase_provider_ids) is not list or not phase_provider_ids
                    or type(minute_ids) is not list or not minute_ids
                    or type(directory) is not AshareDirectory
                    or not symbols
                ):
                    return [{"owner": "PHASE_SOURCE", "code": "PHASE_PROVIDER_NOT_READY"}], None
                expected_closeout_policy_id = (
                    PAPER_SIMULATED_COMMIT_DEADLINE
                    if choices.get("closeout_choice") == "AFTER_WINDOW_PLUS_2_MINUTES"
                    else None
                )
                if (
                    builder_inputs.get("simulation_closeout_policy_id")
                    != expected_closeout_policy_id
                ):
                    return [{
                        "owner": "POLICY_SOURCE",
                        "code": "PAPER_DEFAULT_POLICY_SOURCE_STATE_UNAVAILABLE",
                    }], None
                listing_months = builder_inputs.get(
                    "minimum_listing_calendar_months",
                )
                if (
                    isinstance(listing_months, bool)
                    or type(listing_months) is not int
                    or not 1 <= listing_months <= 120
                    or listing_months != choices["minimum_listing_calendar_months"]
                ):
                    return [{
                        "owner": "POLICY_SOURCE",
                        "code": "PAPER_DEFAULT_POLICY_SOURCE_STATE_UNAVAILABLE",
                    }], None
                # CONFIG/6 needs the original policy owner's complete partial
                # execution projection before it can produce a /8 manifest.
                # Never fill missing terms from Model-side constants.
                required_policy_inputs = (
                    "quantity_contract_id", "max_order_quantity",
                    "partial_fill_policy_id", "capacity_policy_id",
                    "participation_rate", "fee_policy_id",
                    "minimum_listing_calendar_months",
                )
                if any(
                    builder_inputs.get(name) is None
                    for name in required_policy_inputs
                ):
                    return [{
                        "owner": "POLICY_SOURCE",
                        "code": "PAPER_DEFAULT_POLICY_SOURCE_STATE_UNAVAILABLE",
                    }], None
                closeout_policy_id = builder_inputs["simulation_closeout_policy_id"]
                participation_rate = builder_inputs["participation_rate"]

                phase_rows = []
                for phase_id in _PHASE_ORDER:
                    spec = _PHASE_SPEC[phase_id]
                    providers = (
                        [] if phase_id == "FIXED_PRICE_ACCEPTANCE"
                        else list(minute_ids) if phase_id == "CONTINUOUS"
                        else list(phase_provider_ids)
                    )
                    volume_scope = spec["volume_scope"]
                    if phase_id == "FIXED_PRICE_MATCH":
                        volume_scope = "FIXED_NONOVERLAP_INCREMENT_SHARE"
                    phase_rows.append({
                        "phase_id": phase_id,
                        "order_kind": spec["order_kind"],
                        "event_model": spec["event_model"],
                        "evidence_schema_id": spec["evidence_schema_id"],
                        "source_provider_contract_ids": providers,
                        "source_evidence_contract_id": spec["source_evidence_contract_id"],
                        "price_kind": spec["price_kind"],
                        "volume_scope": volume_scope,
                        "capacity_policy_id": spec["capacity_policy_id"],
                    })
                raw_phase_manifest = {
                    "schema_id": PHASE_MANIFEST_SCHEMA,
                    "exchange_rule_version": EXCHANGE_RULE_VERSION,
                    "market_context_source_provider_contract_ids": list(phase_provider_ids),
                    "phases": phase_rows,
                    "capacity": {
                        "policy_id": "PAPER_PHASE_POOL@1",
                        "participation_rate": participation_rate,
                        "rounding": "FLOOR",
                        "allocation_order_id": "SAME_LEDGER_ACCEPT_SEQUENCE_THEN_LIMIT_CROSSING",
                        "physical_identity_policy_id": "PAPER-PHYSICAL-PHASE-INTERVAL@1",
                        "exchange_queue_priority_claim": "NONE",
                    },
                    "commit_leeway_seconds": 120,
                }
                phase_block = validate_phase_manifest_block(
                    raw_phase_manifest,
                    expected_minute_source_ids=tuple(minute_ids),
                    expected_minute_participation_rate=participation_rate,
                )
                policy = paper_default_policy_from_config(
                    policy_id="PAPER_DEFAULT_POLICY",
                    known_at=builder_inputs["known_at"],
                    instruments=symbols,
                    lower=builder_inputs["lower"],
                    upper=builder_inputs["upper"],
                    max_position_lots=builder_inputs["max_position_lots"],
                    max_cash_fraction=builder_inputs["max_cash_fraction"],
                    minimum_listing_calendar_months=listing_months,
                    simulation_closeout_policy_id=closeout_policy_id,
                    quantity_contract_id=builder_inputs["quantity_contract_id"],
                    max_order_quantity=builder_inputs["max_order_quantity"],
                    partial_fill_policy_id=builder_inputs["partial_fill_policy_id"],
                    capacity_policy_id=builder_inputs["capacity_policy_id"],
                    participation_rate=participation_rate,
                    fee_policy_id=builder_inputs["fee_policy_id"],
                    minute_bar_source_provider_contract_ids=tuple(minute_ids),
                )
                policy = paper_default_policy_with_phase_execution(policy, phase_block)
                manifest = policy.manifest()
                policy_digest = policy_binding_digest(manifest)
                phase_binding = {
                    "schema": PHASE_CONSUMER_BINDING_SCHEMA,
                    "consumer_contract_id": "AQN-PAPER-PHASE-CONTINUOUS-CONSUMER/1",
                    "phase_evidence_contract_id": "AQN-PAPER-PHASE-EVIDENCE/1",
                    "phase_id": "CONTINUOUS",
                    "execution_policy_digest": policy_digest,
                    "phase_manifest_digest": phase_block.manifest_digest,
                }
                catalog_binding = _catalog_binding_from_directory(
                    directory, list(symbols),
                )
                capacity_projection = capacity_admission["source_projection"]
                source_config = capacity_projection["source_config"]
                configuration = derive_account_request(
                    {
                        "symbols": list(symbols),
                        "universe_mode": "ALL_MARKET",
                        "research_mode": "LAYERED",
                        "catalog_binding": catalog_binding,
                        "strategy_version": "paper-default@1",
                        "model_name": choices["model_name"],
                        "model_provider_id": selected_route["provider_id"],
                        "trading_days": trading_days,
                        "schedule": {
                            "schedule_id": "PAPER-DEFAULT-SCHEDULE",
                            "version": 1,
                            "calendar_id": calendar.calendar_id,
                        },
                        "data_binding_id": "PAPER-DEFAULT-DATA",
                        "clock_binding_id": "PAPER-DEFAULT-CLOCK",
                        "research_interval_minutes": choices["research_interval_minutes"],
                        "market_observation_interval_seconds": choices[
                            "market_observation_interval_seconds"
                        ],
                        "research_team_role_spec_version": ROLE_SPEC_VERSION,
                        "minute_bar_source_provider_contract_ids": list(minute_ids),
                        "team_role_routes": source_config["team_role_routes"],
                        "max_position_lots": builder_inputs["max_position_lots"],
                        "max_cash_fraction": builder_inputs["max_cash_fraction"],
                        "minimum_listing_calendar_months": listing_months,
                        "simulation_closeout_policy_id": closeout_policy_id,
                        "execution_bundle": {
                            "schema": EXECUTION_BUNDLE_SCHEMA_V2,
                            "policy_manifest": manifest,
                        },
                        "phase_execution_binding": phase_binding,
                    },
                    account_id=account_id,
                    initial_cash=str(initial_cash),
                )
                # The existing CONFIG/6 normalizer is the final pure source
                # check. It validates the complete body without saving it.
                from aq_next.paper_account_config import _normalize_request

                _normalize_request(
                    configuration,
                    account_id=str(account_id),
                    initial_cash=str(initial_cash),
                )
                market_universe = calendar_projection["market_universe"]
                summary = {
                    "universe_label": "沪深 A 股 · 分层研究",
                    "strategy_label": "服务器选择的默认策略",
                    "model_name": choices["model_name"],
                    "max_cash_fraction": choices["max_cash_fraction"],
                    "max_position_lots": choices["max_position_lots"],
                    "minimum_listing_calendar_months": listing_months,
                    "research_interval_minutes": choices["research_interval_minutes"],
                    "market_observation_interval_seconds": choices[
                        "market_observation_interval_seconds"
                    ],
                    "closeout_choice": choices["closeout_choice"],
                    "trusted_clock_display_name": "Microsoft（默认）",
                    "calendar": {
                        "source_grade": calendar.source_grade,
                        "coverage_start": calendar.coverage_start,
                        "coverage_end": calendar.coverage_end,
                    },
                    "market_universe": {
                        "display_label": market_universe["display_label"],
                        "eligible_symbol_count": market_universe["eligible_symbol_count"],
                    },
                }
                source_config_hash = budgeted._source_config_hash(source_config)
                policy_hash = policy_projection.get("policy_source_digest")
                if (
                    type(source_config_hash) is not str
                    or re.fullmatch(r"[0-9a-f]{64}", source_config_hash) is None
                    or type(policy_hash) is not str
                    or re.fullmatch(r"[0-9a-f]{64}", policy_hash) is None
                ):
                    return [{
                        "owner": "POLICY_SOURCE",
                        "code": "PAPER_DEFAULT_POLICY_SOURCE_STATE_UNAVAILABLE",
                    }], None
                grant_candidate_id = secrets.token_hex(16)
                grant_operation_id = secrets.token_hex(16)
                grant_candidate_nonce = secrets.token_hex(32)
                ordered_observations = tuple(
                    observations[owner_id] for owner_id in sorted(observations)
                )
                grant_payload = {
                    "schema": budgeted._CONFIG6_CANDIDATE_SCHEMA,
                    "candidate_id": grant_candidate_id,
                    "operation_id": grant_operation_id,
                    "candidate_nonce": grant_candidate_nonce,
                    "prospective_candidate_digest": candidate.prospective_candidate_digest,
                    "account_id": account_id,
                    "profile_binding_hash": budget_binding,
                    "lease_instance_nonce": lifecycle.lease_instance_nonce,
                    "lifecycle_generation": lifecycle.lifecycle_generation,
                    "owner_generations": [
                        budgeted._config6_owner_observation_payload(item)
                        for item in ordered_observations
                    ],
                    "budget_namespace": budgeted._config6_namespace_payload(budget_namespace),
                    "model_grant_id": stable_grant_id,
                    "model_grant_version": 1,
                    "model_account_id": account_id,
                    "source_config_hash": source_config_hash,
                    "policy_hash": policy_hash,
                    "planned_max_input_bytes": connection["max_input_bytes"],
                    "planned_max_output_tokens": connection["max_output_tokens"],
                }
                grant_candidate = budgeted.Config6GrantCandidate(
                    schema=budgeted._CONFIG6_CANDIDATE_SCHEMA,
                    candidate_id=grant_candidate_id,
                    operation_id=grant_operation_id,
                    candidate_nonce=grant_candidate_nonce,
                    prospective_candidate_digest=candidate.prospective_candidate_digest,
                    candidate_digest=budgeted._config6_domain_hash(
                        "AQN-PAPER-CONFIG6-CANDIDATE/2", grant_payload,
                    ),
                    account_id=account_id,
                    profile_binding_hash=budget_binding,
                    profile_lease=lifecycle,
                    owner_generations=ordered_observations,
                    budget_namespace=budget_namespace,
                    model_grant_id=stable_grant_id,
                    model_grant_version=1,
                    model_account_id=account_id,
                    source_config_hash=source_config_hash,
                    policy_hash=policy_hash,
                    planned_max_input_bytes=connection["max_input_bytes"],
                    planned_max_output_tokens=connection["max_output_tokens"],
                )
        except Exception as exc:
            code = getattr(exc, "code", None)
            if type(code) is not str or re.fullmatch(r"[A-Z][A-Z0-9_]{0,127}", code) is None:
                code = "ACCOUNT_CONFIG_EXECUTION_BUNDLE_INVALID"
            owner_id = "POLICY_SOURCE"
            if "PHASE" in code:
                owner_id = "PHASE_SOURCE"
            elif "MINUTE" in code:
                owner_id = "MINUTE_SOURCE"
            elif "CALENDAR" in code:
                owner_id = "CALENDAR"
            elif "UNIVERSE" in code or "DIRECTORY" in code:
                owner_id = "CALENDAR"
            return [{"owner": owner_id, "code": code}], None

        prepared = {
            "candidate": candidate,
            "grant_candidate": grant_candidate,
            "owner_generations": ordered_observations,
            "subject": subject,
            "owner_bindings": owner_bindings,
            "admissions": admissions,
            "budget_owner": budget_owner,
            "budget_namespace": budget_namespace,
            "source_config": source_config,
            "configuration": configuration,
            "summary": summary,
            "account_id": account_id,
            "initial_cash": str(initial_cash),
            "profile_binding_hash": profile_root_binding,
            "profile_lease_observation": lifecycle,
            "route_store": settings_store,
            "calendar_owner": calendar_owner,
            "pit_owner": pit_owner,
            "news_owner": news_owner,
        }
        return [], prepared

    def _config6_remember_derive_result(
        self, command_key: str, choices_json: str,
        result: dict[str, object], now: float,
    ) -> dict[str, object]:
        if len(self._config6_operations) >= 64:
            self._config6_prune_operation_state(now)
        if len(self._config6_operations) >= 64:
            return _config6_derivation_rejected(
                command_key, "ACCOUNT_CONFIG_DERIVATION_CAPACITY",
            )
        stored_result = json.loads(json.dumps(result, ensure_ascii=True))
        self._config6_operations[command_key] = {
            "choices_json": choices_json,
            "expires_at": now + 300.0,
            "result": stored_result,
            "reference": None,
            "state": "NOT_READY",
        }
        return json.loads(json.dumps(stored_result, ensure_ascii=True))

    def _config6_remember_preview(
        self, *, command_key: str, choices_json: str,
        prepared: dict[str, object], now: float,
    ) -> dict[str, object]:
        if len(self._config6_operations) >= 64:
            self._config6_prune_operation_state(now)
        if len(self._config6_operations) >= 64:
            return _config6_derivation_rejected(
                command_key, "ACCOUNT_CONFIG_DERIVATION_CAPACITY",
            )
        active_refs = sum(
            1 for entry in self._config6_references.values()
            if type(entry) is dict and entry.get("state") == "ISSUED"
            and type(entry.get("expires_at")) is float
            and entry["expires_at"] > now
        )
        if active_refs >= 4:
            return _config6_derivation_rejected(
                command_key, "ACCOUNT_CONFIG_DERIVATION_CAPACITY",
            )
        reference = secrets.token_urlsafe(32)
        expires_at = now + 300.0
        summary = json.loads(json.dumps(
            prepared["summary"], ensure_ascii=True,
            sort_keys=True, separators=(",", ":"), allow_nan=False,
        ))
        result = {
            "schema": CONFIG6_DERIVATION_RESULT_SCHEMA,
            "status": "PREVIEW_AVAILABLE",
            "command_key": command_key,
            "derivation_ref": reference,
            "expires_in_seconds": 300,
            "summary": summary,
        }
        issued = dict(prepared)
        issued.update({
            "reference": reference,
            "expires_at": expires_at,
            "state": "ISSUED",
            "own_commit_continuation": None,
            "last_save_outcome": None,
        })
        self._config6_references[reference] = issued
        self._config6_operations[command_key] = {
            "choices_json": choices_json,
            "expires_at": expires_at,
            "result": result,
            "reference": reference,
            "state": "PREVIEW",
        }
        return json.loads(json.dumps(result, ensure_ascii=True))

    def derive_config6_account_configuration(
        self, *, request: object,
    ) -> dict[str, object]:
        """Issue one process-local preview from the exact CONFIG/6 source owners."""
        fallback_key = _config6_safe_command_key(
            request.get("command_key") if type(request) is dict else None
        )
        try:
            parsed = validate_config6_derivation_request(request)
        except PaperAccountConfigError:
            return _config6_derivation_rejected(
                fallback_key, "ACCOUNT_CONFIG_DERIVATION_REQUEST_INVALID",
            )
        command_key = parsed["command_key"]
        choices_json = json.dumps(
            parsed["choices"], ensure_ascii=True, sort_keys=True,
            separators=(",", ":"), allow_nan=False,
        )
        with self._lock, self._profile_lease.operation(), profile_initialization_lock(
            self._profile_dir
        ):
            self._require_open()
            self._assert_profile()
            self._require_restore_clear()
            now = monotonic()
            self._config6_prune_operation_state(now)
            existing = self._config6_operations.get(command_key)
            if existing is not None:
                if existing.get("choices_json") != choices_json:
                    return _config6_derivation_rejected(
                        command_key,
                        "ACCOUNT_CONFIG_DERIVATION_COMMAND_KEY_CONFLICT",
                    )
                result = existing.get("result")
                if type(result) is dict:
                    replay = json.loads(json.dumps(result, ensure_ascii=True))
                    if existing.get("state") == "PREVIEW":
                        expires_at = existing.get("expires_at")
                        if type(expires_at) is float:
                            replay["expires_in_seconds"] = max(
                                1, min(300, math.ceil(expires_at - now)),
                            )
                    return replay
            if command_key in self._config6_expired_command_keys:
                return _config6_derivation_rejected(
                    command_key,
                    "ACCOUNT_CONFIG_DERIVATION_COMMAND_KEY_CONFLICT",
                )

            setup = _validate_account_core(self._profile_dir)
            if setup is None:
                raise BootstrapApplicationError("ACCOUNT_NOT_INITIALIZED")
            try:
                saved = inspect_account_configuration(self._profile_dir)
            except PaperAccountConfigError as exc:
                # Corrupt or unreadable prior state is never a first-setup
                # candidate and must not be overwritten by this variant.
                if exc.code in {"ACCOUNT_CONFIG_FILE_MISSING", "ACCOUNT_CONFIG_UNCONFIGURED"}:
                    saved = {"status": "UNCONFIGURED", "configuration": None}
                else:
                    return _config6_derivation_rejected(
                        command_key, "ACCOUNT_CONFIG_ALREADY_BOUND",
                    )
            if saved.get("status") != "UNCONFIGURED":
                return _config6_derivation_rejected(
                    command_key, "ACCOUNT_CONFIG_ALREADY_BOUND",
                )

            blockers, prepared = self._config6_prepare_candidate(
                command_key=command_key,
                choices=parsed["choices"],
                now=now,
            )
            if blockers:
                result = _config6_derivation_not_ready(command_key, blockers)
                return self._config6_remember_derive_result(
                    command_key, choices_json, result, now,
                )
            if type(prepared) is not dict:
                raise BootstrapApplicationError("ACCOUNT_CONFIG_CANDIDATE_ADMISSION_INVALID")
            return self._config6_remember_preview(
                command_key=command_key,
                choices_json=choices_json,
                prepared=prepared,
                now=now,
            )

    def configure_config6_account(
        self, *, request: object,
    ) -> dict[str, object]:
        """Commit one exact CONFIG/6 preview through the original owners."""
        fallback_key = _config6_safe_command_key(
            request.get("command_key") if type(request) is dict else None
        )
        try:
            parsed = validate_config6_configure_request(request)
        except PaperAccountConfigError:
            return _config6_configure_rejected(
                fallback_key, "ACCOUNT_CONFIG_CONFIGURE_REQUEST_INVALID",
            )
        command_key = parsed["command_key"]
        reference = parsed["derivation_ref"]
        with self._lock, self._profile_lease.operation(), profile_initialization_lock(
            self._profile_dir
        ):
            self._require_open()
            self._assert_profile()
            self._require_restore_clear()
            self._config6_prune_operation_state(monotonic())
            prior = self._config6_configure_replays.get(command_key)
            if prior is not None:
                if prior[0] != reference:
                    return _config6_configure_rejected(
                        command_key,
                        "ACCOUNT_CONFIG_CONFIGURE_COMMAND_KEY_CONFLICT",
                    )
                return json.loads(json.dumps(prior[1], ensure_ascii=True))
            issued = self._config6_references.get(reference)
            if issued is None:
                return _config6_configure_rejected(
                    command_key, "ACCOUNT_CONFIG_DERIVATION_REF_INVALID",
                )
            if issued.get("state") == "EXPIRED":
                return _config6_configure_rejected(
                    command_key, "ACCOUNT_CONFIG_DERIVATION_REF_EXPIRED",
                )
            if issued.get("state") == "USED":
                return _config6_configure_rejected(
                    command_key, "ACCOUNT_CONFIG_DERIVATION_REF_USED",
                )
            if issued.get("state") == "STALE":
                return _config6_configure_rejected(
                    command_key,
                    "ACCOUNT_CONFIG_DERIVATION_REF_STALE_GENERATION",
                )
            expires_at = issued.get("expires_at")
            now = monotonic()
            if type(expires_at) is not float or expires_at <= now:
                self._config6_references[reference] = {
                    "state": "EXPIRED", "expires_at": expires_at,
                }
                return _config6_configure_rejected(
                    command_key, "ACCOUNT_CONFIG_DERIVATION_REF_EXPIRED",
                )
            candidate = issued.get("grant_candidate")
            lease_observation = issued.get("profile_lease_observation")
            if candidate is None or lease_observation is None:
                issued["state"] = "STALE"
                issued["own_commit_continuation"] = None
                return _config6_configure_rejected(
                    command_key,
                    "ACCOUNT_CONFIG_DERIVATION_REF_STALE_GENERATION",
                )

            try:
                self._profile_lease.revalidate_lifecycle(lease_observation)
                from aq_next.paper_profile import profile_binding

                if profile_binding(self._profile_dir) != issued.get("profile_binding_hash"):
                    raise BootstrapApplicationError(
                        "ACCOUNT_CONFIG_DERIVATION_REF_STALE_GENERATION",
                    )
                setup = _validate_account_core(self._profile_dir)
                account = setup.get("account") if type(setup) is dict else None
                if (
                    setup is None
                    or type(account) is not dict
                    or account.get("account_id") != issued.get("account_id")
                    or account.get("initial_cash") != issued.get("initial_cash")
                ):
                    raise BootstrapApplicationError(
                        "ACCOUNT_CONFIG_DERIVATION_REF_STALE_GENERATION",
                    )
                try:
                    saved = inspect_account_configuration(self._profile_dir)
                except PaperAccountConfigError as exc:
                    if exc.code in {
                        "ACCOUNT_CONFIG_FILE_MISSING", "ACCOUNT_CONFIG_UNCONFIGURED",
                    }:
                        saved = {"status": "UNCONFIGURED", "configuration": None}
                    else:
                        raise
                if saved.get("status") != "UNCONFIGURED":
                    issued["state"] = "USED"
                    issued["own_commit_continuation"] = None
                    result = _config6_configure_rejected(
                        command_key, "ACCOUNT_CONFIG_ALREADY_BOUND",
                    )
                    self._config6_configure_replays[command_key] = (reference, result)
                    return result
            except Exception as exc:
                code = getattr(exc, "code", None)
                if code in {
                    "ACCOUNT_CONFIG_ALREADY_BOUND", "ACCOUNT_CONFIG_FILE_INVALID",
                    "ACCOUNT_CONFIG_SCHEMA_UNSUPPORTED",
                }:
                    code = "ACCOUNT_CONFIG_ALREADY_BOUND"
                else:
                    code = "ACCOUNT_CONFIG_DERIVATION_REF_STALE_GENERATION"
                issued["state"] = "STALE"
                issued["own_commit_continuation"] = None
                result = _config6_configure_rejected(command_key, code)
                self._config6_configure_replays[command_key] = (reference, result)
                return result

            try:
                from aq_next.paper_account_config import (
                    SCHEMA_V6,
                    _build_body,
                    _normalize_request,
                    save_account_configuration,
                )
                from aq_next.persistence.path_guard import (
                    assert_regular_owned_file,
                )
                from aq_next.providers.budgeted import BudgetedProviderError
                from aq_next.persistence.profile_lease import ProfileLeaseError
            except Exception:
                issued["state"] = "STALE"
                result = _config6_configure_rejected(
                    command_key, "ACCOUNT_CONFIG_STORAGE_UNAVAILABLE",
                )
                self._config6_configure_replays[command_key] = (reference, result)
                return result

            config_request = issued.get("configuration")
            if type(config_request) is not dict:
                issued["state"] = "STALE"
                result = _config6_configure_rejected(
                    command_key,
                    "ACCOUNT_CONFIG_DERIVATION_REF_STALE_GENERATION",
                )
                self._config6_configure_replays[command_key] = (reference, result)
                return result
            try:
                normalized = _normalize_request(
                    config_request,
                    account_id=issued["account_id"],
                    initial_cash=issued["initial_cash"],
                )
                expected_body = _build_body(
                    command_key=command_key,
                    request=normalized,
                )
            except PaperAccountConfigError as exc:
                issued["state"] = "STALE"
                issued["own_commit_continuation"] = None
                result = _config6_configure_rejected(command_key, exc.code)
                self._config6_configure_replays[command_key] = (reference, result)
                return result

            continuation = issued.get("own_commit_continuation")
            budget_owner = issued.get("budget_owner")
            namespace = issued.get("budget_namespace")
            owner_bindings = issued.get("owner_bindings")
            if (
                budget_owner is None
                or namespace is None
                or type(owner_bindings) is not dict
                or owner_bindings.get("MODEL_GRANT", {}).get("observation") is None
            ):
                issued["state"] = "STALE"
                issued["own_commit_continuation"] = None
                result = _config6_configure_rejected(
                    command_key,
                    "ACCOUNT_CONFIG_DERIVATION_REF_STALE_GENERATION",
                )
                self._config6_configure_replays[command_key] = (reference, result)
                return result

            save_exception: Exception | None = None
            try:
                with self._profile_lease.commit_operation():
                    with ExitStack() as stack:
                        self._config6_enter_owner_pins(
                            stack,
                            owner_bindings,
                            own_commit_continuation=continuation,
                        )
                        if (
                            type(issued.get("owner_generations")) is not tuple
                            or issued.get("owner_generations") != candidate.owner_generations
                            or len(candidate.owner_generations) != 9
                            or any(
                                item.state != "READY" or item.blockers
                                for item in candidate.owner_generations
                            )
                        ):
                            raise BootstrapApplicationError(
                                "ACCOUNT_CONFIG_DERIVATION_REF_STALE_GENERATION",
                            )
                        ensure_result = budget_owner.ensure_config6_model_usage_grant(
                            candidate=candidate,
                            expected_namespace=namespace,
                            own_commit_continuation=continuation,
                        )
                        if (
                            getattr(ensure_result, "status", None) == "CREATED"
                            and getattr(ensure_result, "own_commit_continuation", None) is not None
                        ):
                            issued["own_commit_continuation"] = (
                                ensure_result.own_commit_continuation
                            )
                        elif getattr(ensure_result, "status", None) not in {
                            "CREATED", "EXACT_REPLAY",
                        }:
                            raise BudgetedProviderError(
                                "PAPER_MODEL_GRANT_NOT_READY",
                            )

                        try:
                            saved_body = save_account_configuration(
                                self._profile_dir,
                                profile_lease=self._profile_lease,
                                command_key=command_key,
                                configuration=config_request,
                            )
                        except Exception as exc:
                            save_exception = exc
                            saved_body = None

                        # Re-read through the original configuration owner while
                        # every owner pin still protects the ticket snapshot.
                        inspect_error = None
                        try:
                            verified_state = inspect_account_configuration(self._profile_dir)
                        except Exception as exc:
                            if getattr(exc, "code", None) in {
                                "ACCOUNT_CONFIG_FILE_MISSING",
                                "ACCOUNT_CONFIG_UNCONFIGURED",
                            }:
                                verified_state = {"status": "UNCONFIGURED"}
                            else:
                                inspect_error = exc
                                verified_state = None
                        if (
                            type(verified_state) is dict
                            and verified_state.get("status") == "CONFIGURED"
                            and verified_state.get("configuration") == expected_body
                            and (saved_body is None or saved_body == expected_body)
                        ):
                            success = {
                                "schema": CONFIG6_CONFIGURE_RESULT_SCHEMA,
                                "status": "CONFIGURED",
                                "command_key": command_key,
                                "account_configuration_status": "CONFIGURED",
                                "account_configuration_schema": SCHEMA_V6,
                            }
                            calendar_owner = issued.get("calendar_owner")
                            configuration = issued.get("configuration")
                            if calendar_owner is not None and type(configuration) is dict:
                                self._config6_calendar_producer = calendar_owner
                                self._config6_calendar_listing_months = configuration.get(
                                    "minimum_listing_calendar_months", 12,
                                )
                            issued["state"] = "USED"
                            issued["own_commit_continuation"] = None
                            issued["last_save_outcome"] = "SAVED_VERIFIED"
                            self._config6_configure_replays[command_key] = (reference, success)
                            return success

                        config_path = self._profile_dir / _ACCOUNT_CONFIG_FILE_NAME
                        absent = False
                        try:
                            path_identity = assert_regular_owned_file(
                                config_path, allow_missing=True,
                            )
                            absent = path_identity is None
                        except Exception:
                            absent = False
                        unconfigured = (
                            type(verified_state) is dict
                            and verified_state.get("status") == "UNCONFIGURED"
                            and absent
                            and inspect_error is None
                        )
                        if unconfigured:
                            save_code = getattr(save_exception, "code", None)
                            if type(save_code) is not str or re.fullmatch(
                                r"[A-Z][A-Z0-9_]{0,127}", save_code,
                            ) is None:
                                save_code = "ACCOUNT_CONFIG_VERIFY_FAILED"
                            issued["state"] = "ISSUED"
                            issued["last_save_outcome"] = "UNCOMMITTED_ABSENT"
                            retry = _config6_configure_rejected(command_key, save_code)
                            self._config6_configure_replays[command_key] = (reference, retry)
                            return retry

                        failure_code = getattr(save_exception, "code", None)
                        if type(failure_code) is not str or re.fullmatch(
                            r"[A-Z][A-Z0-9_]{0,127}", failure_code,
                        ) is None:
                            failure_code = getattr(inspect_error, "code", None)
                        if type(failure_code) is not str or re.fullmatch(
                            r"[A-Z][A-Z0-9_]{0,127}", failure_code,
                        ) is None:
                            failure_code = "ACCOUNT_CONFIG_VERIFY_FAILED"
                        issued["state"] = "STALE"
                        issued["own_commit_continuation"] = None
                        issued["last_save_outcome"] = "UNCERTAIN_OR_PARTIAL"
                        rejected = _config6_configure_rejected(command_key, failure_code)
                        self._config6_configure_replays[command_key] = (reference, rejected)
                        return rejected
            except (BudgetedProviderError, ProfileLeaseError, BootstrapApplicationError) as exc:
                code = getattr(exc, "code", None)
                if code in {
                    "PAPER_MODEL_GRANT_CANDIDATE_CONFLICT",
                    "PAPER_MODEL_GRANT_NOT_READY",
                    "PAPER_CONFIG6_BUDGET_CANDIDATE_CONFLICT",
                }:
                    issued["state"] = "STALE"
                    issued["own_commit_continuation"] = None
                    result = _config6_configure_not_ready(command_key, [{
                        "owner": "MODEL_GRANT",
                        "code": code,
                    }])
                else:
                    issued["state"] = "STALE"
                    issued["own_commit_continuation"] = None
                    result = _config6_configure_rejected(
                        command_key,
                        "ACCOUNT_CONFIG_DERIVATION_REF_STALE_GENERATION",
                    )
                self._config6_configure_replays[command_key] = (reference, result)
                return result
            except Exception:
                issued["state"] = "STALE"
                issued["own_commit_continuation"] = None
                result = _config6_configure_rejected(
                    command_key,
                    "ACCOUNT_CONFIG_DERIVATION_REF_STALE_GENERATION",
                )
                self._config6_configure_replays[command_key] = (reference, result)
                return result

    def fetch_all_market_directory(
        self, *, minimum_listing_calendar_months: int | None = None,
    ):
        """Fetch a complete server-selected directory for one new setup only."""
        before = self.account_setup()
        self._close_admission.recheck_current_scope()
        if before.get("status") != "INITIALIZED" or type(before.get("account")) is not dict:
            raise BootstrapApplicationError("ACCOUNT_NOT_INITIALIZED")
        identity = before["account"]
        try:
            from aq_next.data.eastmoney_catalog import (
                MAX_SYMBOLS,
                AshareDirectory,
            )
            calendar_owner = self._config6_calendar_owner_instance(
                minimum_listing_calendar_months=minimum_listing_calendar_months,
            )
            provider = getattr(calendar_owner, "_config6_directory_provider", None)
            issued_provider = getattr(
                calendar_owner, "_config6_directory_provider_issued", None,
            )
            if provider is None or provider is not issued_provider:
                raise BootstrapApplicationError("DIRECTORY_SOURCE_UNAVAILABLE")
            directory = provider.fetch_directory()
        except BootstrapApplicationError:
            raise
        except Exception as exc:
            code = getattr(exc, "code", None)
            if isinstance(code, str) and code.startswith("DIRECTORY_"):
                raise BootstrapApplicationError(code) from exc
            raise BootstrapApplicationError("ALL_MARKET_DIRECTORY_UNAVAILABLE") from exc
        if type(directory) is not AshareDirectory:
            raise BootstrapApplicationError("ALL_MARKET_DIRECTORY_INVALID")
        symbols = tuple(row.symbol for row in directory.rows)
        if (
            directory.complete is not True
            or not symbols
            or len(symbols) > MAX_SYMBOLS
            or len(set(symbols)) != len(symbols)
            or symbols != tuple(sorted(symbols))
            or directory.reported_total != directory.retrieved_count
            or directory.eligible_count != len(symbols)
        ):
            raise BootstrapApplicationError("ALL_MARKET_DIRECTORY_INCOMPLETE")
        # Validate the exact source identity and partition set before this
        # directory can become an account-level ALL_MARKET binding.  The
        # returned binding retains the provider's own schema and provenance.
        _catalog_binding_from_directory(directory, list(symbols))
        after = self.account_setup()
        if (
            after.get("status") != "INITIALIZED"
            or type(after.get("account")) is not dict
            or after["account"].get("account_id") != identity.get("account_id")
            or after["account"].get("initial_cash") != identity.get("initial_cash")
        ):
            raise BootstrapApplicationError("ACCOUNT_CONFIG_ACCOUNT_CHANGED")
        return directory

    def issue_derived_configuration(self, configuration: Mapping[str, Any]) -> None:
        """Remember an exact server-derived config until it is saved or evicted."""
        if type(configuration) is not dict or not (
            configuration.get("universe_mode") == "ALL_MARKET"
            or configuration.get("research_team_role_spec_version") == "research-team-roles@2"
        ):
            raise BootstrapApplicationError("ACCOUNT_CONFIGURATION_NOT_ISSUED")
        with self._lock, self._profile_lease.operation(), profile_initialization_lock(
            self._profile_dir
        ):
            self._require_open()
            self._assert_profile()
            setup = self.account_setup()
            account = setup.get("account")
            if setup.get("status") != "INITIALIZED" or type(account) is not dict:
                raise BootstrapApplicationError("ACCOUNT_NOT_INITIALIZED")
            from aq_next.paper_profile import profile_binding

            identity = (
                str(account["account_id"]), str(account["initial_cash"]),
                profile_binding(self._profile_dir),
            )
            fingerprint = _configuration_fingerprint(configuration)
            self._issued_configurations[fingerprint] = identity
            while len(self._issued_configurations) > 4:
                self._issued_configurations.pop(next(iter(self._issued_configurations)))

    def account_configuration(self) -> dict[str, object]:
        with self._lock, self._profile_lease.operation(), profile_initialization_lock(
            self._profile_dir
        ):
            self._require_open()
            self._assert_profile()
            try:
                return inspect_account_configuration(self._profile_dir)
            except PaperAccountConfigError as exc:
                raise BootstrapApplicationError(exc.code) from exc

    def _minute_setup_capability(self, *, account_id: str) -> dict[str, object] | None:
        from aq_next.data import paper_market_data, paper_phase_evidence

        with self._lock, self._profile_lease.operation(), profile_initialization_lock(
            self._profile_dir
        ):
            self._require_open()
            self._assert_profile()
            setup = _validate_account_core(self._profile_dir)
            account = setup.get("account") if setup else None
            if (type(account) is not dict or account.get("account_id") != account_id
                    or account.get("account_type") == "PAPER_CREDIT"
                    or self.restore_marker_status() != "ABSENT"):
                return None
            if inspect_account_configuration(self._profile_dir).get("status") != "UNCONFIGURED":
                return None

            reason = None
            scope = None
            try:
                minute_ids = paper_market_data.inspect_config6_minute_source_contract_ids()
            except paper_market_data.PaperMarketDataError:
                minute_ids = ()
            if not minute_ids:
                reason = "ACCOUNT_CONFIG_MINUTE_SOURCE_NOT_READY"
            else:
                try:
                    exchanges = paper_phase_evidence.inspect_config6_setup_source(
                        profile_lease=self._profile_lease,
                        account_id=account_id,
                        minute_contract_ids=minute_ids,
                    )
                except paper_phase_evidence.PhaseEvidenceError as exc:
                    reason = exc.code
                else:
                    scope = {
                        "universe_mode": "ALL_MARKET",
                        "exchanges": list(exchanges),
                        "symbol_selection": "SERVER_DERIVED",
                    }
            return {
                "account_id": account_id, "selectable": scope is not None,
                "runtime_admitted": False, "reason_code": reason, "scope": scope,
            }

    def repair_account_configuration(self, *, command_key: object) -> dict[str, object]:
        """Rebuild this account's configuration from the ledger's own binding."""
        with self._lock, self._profile_lease.operation(), profile_initialization_lock(
            self._profile_dir
        ):
            self._require_open()
            self._assert_profile()
            self._require_restore_clear()
            try:
                return repair_configuration_from_ledger(
                    self._profile_dir,
                    profile_lease=self._profile_lease,
                    command_key=command_key,
                )
            except PaperAccountConfigError as exc:
                raise BootstrapApplicationError(exc.code) from exc

    def _require_current_daily_source_transition(self):
        from aq_next.paper_daily_source_transition import (
            DailySourceTransitionError, assert_daily_source_transition_complete,
        )

        try:
            assert_daily_source_transition_complete(
                self._profile_dir, settings=self._config6_data_source_settings_instance,
            )
        except DailySourceTransitionError as exc:
            raise BootstrapApplicationError(exc.code) from exc

    def switch_daily_source_to_personal(self, *, request: object) -> dict[str, object]:
        from aq_next.paper_daily_source_transition import switch_daily_source

        with self._lock, self._profile_lease.commit_operation(), profile_initialization_lock(
            self._profile_dir
        ):
            self._require_open()
            self._assert_profile()
            self._require_restore_clear()
            self._require_transfer_execution()
            try:
                return switch_daily_source(self, request)
            except Exception as exc:
                raise BootstrapApplicationError(
                    getattr(exc, "code", "DAILY_SOURCE_TRANSITION_FAILED")
                ) from exc

    def stock_pool_addition(self, action: str, *, request: object) -> dict[str, object]:
        from aq_next.paper_daily_source_transition import (
            confirm_stock_pool_addition, preview_stock_pool_addition,
        )

        operation = {
            "preview_stock_pool_addition": preview_stock_pool_addition,
            "confirm_stock_pool_addition": confirm_stock_pool_addition,
        }[action]
        with self._lock, self._profile_lease.commit_operation(), profile_initialization_lock(
            self._profile_dir
        ):
            self._require_open()
            self._assert_profile()
            self._require_restore_clear()
            self._require_transfer_execution()
            try:
                return operation(self, request)
            except (ValueError, OSError) as exc:
                raise BootstrapApplicationError(
                    getattr(exc, "code", "PAPER_STOCK_POOL_OPERATION_FAILED")
                ) from exc

    def reassemble_account(self, *, command_key: object) -> dict[str, object]:
        """Rebuild session and scheduler after the configuration changed."""
        with self._lock, self._profile_lease.operation(), profile_initialization_lock(
            self._profile_dir
        ):
            self._require_open()
            self._assert_profile()
            self._require_restore_clear()
            from aq_next.paper_daily_source_transition import assert_daily_source_transition_complete
            from aq_next.paper_daily_source_transition import DailySourceTransitionError

            try:
                assert_daily_source_transition_complete(self._profile_dir)
                result = reassemble_account_siblings(
                    self._profile_dir,
                    self._profile_lease,
                    command_key=command_key,
                )
            except (PaperAccountAssemblyError, DailySourceTransitionError) as exc:
                raise BootstrapApplicationError(exc.code) from exc
        self._publish_c16_profile_after_assembly(result)
        return result

    def account_assembly(self) -> dict[str, object]:
        with self._lock, self._profile_lease.operation(), profile_initialization_lock(
            self._profile_dir
        ):
            self._require_open()
            self._assert_profile()
            try:
                return inspect_account_assembly(self._profile_dir)
            except PaperAccountAssemblyError as exc:
                raise BootstrapApplicationError(exc.code) from exc

    def assemble_account(self, *, command_key: object) -> dict[str, object]:
        with self._lock, self._profile_lease.operation(), profile_initialization_lock(
            self._profile_dir
        ):
            self._require_open()
            self._assert_profile()
            self._require_restore_clear()
            try:
                result = assemble_account_siblings(
                    self._profile_dir,
                    self._profile_lease,
                    command_key=command_key,
                )
            except PaperAccountAssemblyError as exc:
                raise BootstrapApplicationError(exc.code) from exc
        self._publish_c16_profile_after_assembly(result)
        return result

    def _publish_c16_profile_after_assembly(
        self, assembly_result: Mapping[str, object],
    ) -> None:
        """Publish the optional C16 projection after verified normal assembly.

        Publication is a separate, fail-soft operation: it never changes the
        assembly result DTO or turns a successful assembly into a failure.
        The publisher revalidates its original-owner facts under the live
        ProfileLease and leaves an existing manifest byte-for-byte unchanged.
        """
        if (
            not isinstance(assembly_result, Mapping)
            or assembly_result.get("status") != "ASSEMBLED"
        ):
            return
        try:
            configuration_state = inspect_account_configuration(self._profile_dir)
        except PaperAccountConfigError:
            return
        configuration = configuration_state.get("configuration")
        if (
            configuration_state.get("status") != "CONFIGURED"
            or type(configuration) is not dict
            or configuration.get("status") != "CONFIGURED"
            or configuration.get("schema") not in _C16_PUBLISHABLE_CONFIG_SCHEMAS
        ):
            return
        try:
            from aq_next.paper_profile import (
                FILE_NAME as _C16_PROFILE_FILE_NAME,
                publish_c16_paper_profile_manifest,
            )

            manifest_path = self._profile_dir / _C16_PROFILE_FILE_NAME
            if manifest_path.exists() or manifest_path.is_symlink():
                return

            publication = publish_c16_paper_profile_manifest(self._profile_lease)
        except Exception as exc:
            _LOG.warning(
                "C16 profile manifest publication failed after successful assembly: %s",
                getattr(exc, "code", type(exc).__name__),
            )
            return
        _LOG.info(
            "C16 profile manifest publication outcome after successful assembly: %s",
            getattr(publication, "outcome", "UNKNOWN"),
        )

    def configure_account(self, *, command_key: object, configuration: object) -> dict[str, object]:
        with self._lock, self._profile_lease.operation(), profile_initialization_lock(
            self._profile_dir
        ):
            self._require_open()
            self._assert_profile()
            self._require_restore_clear()
            _validate_account_core(self._profile_dir)
            fingerprint = None
            config4 = (
                type(configuration) is dict
                and configuration.get("research_team_role_spec_version") == "research-team-roles@2"
            )
            if type(configuration) is dict and (
                configuration.get("universe_mode") == "ALL_MARKET" or config4
            ):
                setup = self.account_setup()
                account = setup.get("account")
                if setup.get("status") != "INITIALIZED" or type(account) is not dict:
                    raise BootstrapApplicationError("ACCOUNT_NOT_INITIALIZED")
                from aq_next.paper_profile import profile_binding

                identity = (
                    str(account["account_id"]), str(account["initial_cash"]),
                    profile_binding(self._profile_dir),
                )
                fingerprint = _configuration_fingerprint(configuration)
                issued_identity = self._issued_configurations.get(fingerprint)
                authorized = issued_identity == identity
                if not authorized:
                    # A saved config may be replayed after application restart,
                    # but only byte-for-byte with its original command key.
                    try:
                        saved = inspect_account_configuration(self._profile_dir)
                    except PaperAccountConfigError:
                        saved = {"status": "UNCONFIGURED", "configuration": None}
                    body = saved.get("configuration")
                    if saved.get("status") == "CONFIGURED" and type(body) is dict:
                        stored_request = {
                            key: value for key, value in body.items()
                            if key not in {"schema", "status", "command_key", "digest"}
                        }
                        try:
                            replay_key = validate_command_key(command_key)
                            from aq_next.paper_account_config import _normalize_request

                            normalized_request = _normalize_request(
                                configuration,
                                account_id=identity[0],
                                initial_cash=identity[1],
                            )
                        except PaperAccountError as exc:
                            raise BootstrapApplicationError("ACCOUNT_CONFIG_REQUEST_INVALID") from exc
                        except PaperAccountConfigError as exc:
                            raise BootstrapApplicationError(exc.code) from exc
                        authorized = (
                            body.get("command_key") == replay_key
                            and stored_request == normalized_request
                            and body.get("account_id") == identity[0]
                            and body.get("initial_cash") == identity[1]
                        )
                if not authorized:
                    raise BootstrapApplicationError("ACCOUNT_CONFIGURATION_NOT_ISSUED")
            try:
                result = save_account_configuration(
                    self._profile_dir,
                    profile_lease=self._profile_lease,
                    command_key=command_key,
                    configuration=configuration,
                )
            except PaperAccountConfigError as exc:
                raise BootstrapApplicationError(exc.code) from exc
            if fingerprint is not None:
                self._issued_configurations.pop(fingerprint, None)
            if config4:
                try:
                    from aq_next.providers.budgeted import BudgetStore

                    routes = configuration["team_role_routes"]
                    max_output_tokens = max(
                        route["capacity"]["output_tokens"]
                        for role in routes
                        for route in (role["primary"], *role["fallbacks"])
                    )
                    max_input_bytes = max(
                        route["capacity"]["max_input_bytes"]
                        for role in routes
                        for route in (role["primary"], *role["fallbacks"])
                    )
                    BudgetStore(
                        self._profile_dir / "model-budget.sqlite3",
                        profile_lease=self._profile_lease,
                    ).ensure_model_usage_grant(
                        str(result["model_grant_id"]),
                        int(result["model_grant_version"]),
                        str(result["account_id"]),
                        source_config={"team_role_routes": routes},
                        max_output_tokens=max_output_tokens,
                        max_input_bytes=max_input_bytes,
                    )
                except Exception as exc:
                    raise BootstrapApplicationError("PAPER_MODEL_GRANT_NOT_READY") from exc
            return result

    def initialize_account(self, *, command_key: object, initial_cash: object) -> dict[str, object]:
        with self._lock, self._profile_lease.operation(), profile_initialization_lock(
            self._profile_dir
        ):
            self._require_open()
            self._assert_profile()
            self._require_restore_clear()
            _validate_account_core(self._profile_dir)
            # The commit fence rejects re-entrant lease release.  The ledger
            # guard repeats both application and lease checks immediately
            # before SQLite commits state, audit, and command receipt.
            with self._profile_lease.commit_operation():
                try:
                    return initialize_account(
                        self._profile_dir,
                        self._profile_lease,
                        command_key=command_key,
                        initial_cash=initial_cash,
                        precommit_guard=self._precommit_guard,
                        fault=self._account_fault,
                    )
                except PaperAccountError as exc:
                    raise BootstrapApplicationError(exc.code) from exc

    def status(self) -> dict[str, object]:
        require_issued_bootstrap_application(self)
        generation, _deadline = self._close_admission.current_capabilities()
        if generation is not None:
            return self.close_attempt_status(close_id=generation.close_id).as_dict()
        with self._profile_lease.operation():
            self._require_open()
            self._assert_profile()
            marker_status = self.restore_marker_status()
            if marker_status == "COMPLETED":
                return _restore_completed_status(self._restore_completion_result)
            if marker_status != "ABSENT":
                return _restore_blocked_status(marker_status)
            try:
                self._require_transfer_execution()
            except BootstrapApplicationError as exc:
                return _transfer_blocked_status(exc.code)
            if self._paper_application is not None:
                return self._paper_application.status()
            return {
                "status": "NOT_READY",
                "reasons": list(self._reasons),
                "mode": "PAPER",
                "broker_capability": False,
                "live_capability": False,
                "profile_restore": _profile_restore_projection(marker_status),
                "research_team": _persisted_research_team_projection(
                    self._profile_dir, self._profile_lease,
                ),
            }

    def trading_calendar_status(self) -> dict[str, object]:
        """Read only the calendar cache; a Workbench GET never refreshes it."""
        try:
            with self._lock:
                producer = self._config6_calendar_producer
            if producer is None:
                configuration_state = inspect_account_configuration(
                    self._profile_dir,
                )
                if configuration_state.get("status") != "CONFIGURED":
                    return {
                        "status": "UNAVAILABLE",
                        "reason": "CALENDAR_STATUS_UNAVAILABLE",
                    }
                configuration = configuration_state.get("configuration")
                if type(configuration) is not dict:
                    return {
                        "status": "UNAVAILABLE",
                        "reason": "CALENDAR_STATUS_UNAVAILABLE",
                    }
                listing_months = configuration.get(
                    "minimum_listing_calendar_months", 12,
                )
                producer = self._config6_calendar_owner_instance(
                    minimum_listing_calendar_months=listing_months,
                )
            status = producer.status()
            if type(status) is dict:
                return status
        except Exception:
            pass
        return {"status": "UNAVAILABLE", "reason": "CALENDAR_STATUS_UNAVAILABLE"}

    @property
    def paper_application(self):
        require_issued_bootstrap_application(self)
        return self._paper_application

    def inspect_historical_replay_qualification(self) -> dict[str, object]:
        """Delegate a diagnostic read to this Bootstrap's already-open Paper owner."""
        application = require_issued_bootstrap_application(self)
        with application._profile_lease.operation():
            application._require_open()
            application._assert_profile()
            application._require_restore_clear()
            paper_application = application.paper_application
            if paper_application is None:
                from aq_next.paper_application import (
                    _historical_replay_inspection_not_ready,
                )

                return _historical_replay_inspection_not_ready(
                    "PAPER_REPLAY_RUNTIME_NOT_OPEN",
                )
            from aq_next.paper_application import (
                PaperApplicationError,
                _historical_replay_inspection_not_ready,
                require_issued_paper_application,
            )

            try:
                paper_application = require_issued_paper_application(paper_application)
            except PaperApplicationError as exc:
                raise BootstrapApplicationError(exc.code) from None
            try:
                profile_matches = (
                    paper_application._profile_lease is application._profile_lease
                    and Path(paper_application.profile_dir).resolve(strict=True)
                    == application.profile_dir.resolve(strict=True)
                )
            except Exception:
                profile_matches = False
            if not profile_matches:
                raise BootstrapApplicationError("PAPER_REPLAY_APPLICATION_BINDING_INVALID")
            resources = application._paper_resources
            bound_resources = getattr(
                paper_application, "_runtime_qualification_resources", None,
            )
            if resources is None and bound_resources is None:
                return _historical_replay_inspection_not_ready(
                    "PAPER_REPLAY_RUNTIME_RESOURCES_UNAVAILABLE",
                )
            if resources is None or bound_resources is None or resources is not bound_resources:
                raise BootstrapApplicationError("PAPER_REPLAY_OWNER_BINDING_INVALID")
            try:
                return paper_application.inspect_historical_replay_qualification()
            except PaperApplicationError as exc:
                raise BootstrapApplicationError(exc.code) from None

    @property
    def risk_hub(self):
        """BUG-08 修复（用户授权修复轮，2026-09-30）：暴露已打开 Paper 应用的风控组件。

        web.py 风控路由 _risk_hub 在 self.workbench.application（本对象）上按
        risk_hub / _risk_components 查找；已打开的 PaperApplication 在打开时
        _ensure_risk_hub() 装配 _risk_components（fail-open，可能为 None）。
        未打开时返回 None，web 层维持 ACCOUNT_NOT_READY，不伪造就绪。
        """
        paper_application = self._paper_application
        if paper_application is None:
            return None
        return getattr(paper_application, "_risk_components", None)

    @property
    def spec(self):
        """BUG-08 修复配套：web 风控路由 _risk_account_id 读 application.spec.account_id。

        委托给已打开 PaperApplication 的 spec（打开后必然存在）；未打开返回
        None（web 层维持 ACCOUNT_NOT_READY）。
        """
        paper_application = self._paper_application
        if paper_application is None:
            return None
        return getattr(paper_application, "spec", None)

    def qualify_model_inference(self, *, command_key: object) -> dict[str, object]:
        """Forward one qualification-only request to the already-open owner.

        This route deliberately does not open, start, inspect, or publish a
        Paper runtime.  The Integration-owned PaperApplication method owns
        resource identity, quiescence, and the existing inference lifecycle.
        """
        with self._profile_lease.operation():
            with self._lock:
                self._require_open()
                self._assert_profile()
                self._require_restore_clear()
                if type(command_key) is not str or not command_key:
                    raise BootstrapApplicationError(
                        "PAPER_INFERENCE_QUALIFICATION_COMMAND_KEY_INVALID"
                    )
                paper_application = self._paper_application
                if paper_application is None:
                    raise BootstrapApplicationError("PAPER_APPLICATION_REQUIRED")
                if self._paper_resources is None:
                    raise BootstrapApplicationError("PAPER_RUNTIME_RESOURCES_REQUIRED")
                resources = self._paper_resources

            from aq_next.paper_application import (
                PaperApplicationError,
                require_issued_paper_application,
            )

            try:
                issued = require_issued_paper_application(paper_application)
            except PaperApplicationError as exc:
                raise BootstrapApplicationError(exc.code) from exc
            if (
                getattr(issued, "_profile_lease", None) is not self._profile_lease
                or getattr(issued, "_profile_dir", None) != self._profile_dir
            ):
                raise BootstrapApplicationError("PAPER_APPLICATION_PROFILE_BINDING_MISMATCH")
            qualifier = getattr(issued, "qualify_model_inference", None)
            if not callable(qualifier):
                raise BootstrapApplicationError(
                    "PAPER_INFERENCE_QUALIFICATION_NOT_IMPLEMENTED"
                )
            try:
                report = qualifier(command_key=command_key)
            except PaperApplicationError as exc:
                raise BootstrapApplicationError(exc.code) from exc
            except PaperCloseError as exc:
                raise BootstrapApplicationError(exc.code) from exc
            except BootstrapApplicationError:
                raise
            except Exception as exc:
                raise BootstrapApplicationError(
                    "PAPER_INFERENCE_QUALIFICATION_FAILED"
                ) from exc

            with self._lock:
                self._require_open()
                self._assert_profile()
                if (
                    self._paper_application is not issued
                    or self._paper_resources is not resources
                ):
                    raise BootstrapApplicationError(
                        "PAPER_APPLICATION_BINDING_CHANGED"
                    )

        expected_keys = {
            "schema", "state", "task_id", "run_id", "reason_codes",
            "attempted_role_ids", "broker_capability", "live_capability",
        }
        if (
            type(report) is not dict
            or set(report) != expected_keys
            or report.get("schema") != "AQN-PAPER-INFERENCE-QUALIFICATION-PROBE/1"
            or type(report.get("state")) is not str
            or type(report.get("task_id")) is not str
            or type(report.get("run_id")) not in {str, type(None)}
            or type(report.get("reason_codes")) is not list
            or any(type(code) is not str for code in report["reason_codes"])
            or type(report.get("attempted_role_ids")) is not list
            or any(type(role_id) is not str for role_id in report["attempted_role_ids"])
            or report.get("broker_capability") is not False
            or report.get("live_capability") is not False
        ):
            raise BootstrapApplicationError(
                "PAPER_INFERENCE_QUALIFICATION_REPORT_INVALID"
            )
        return report

    def qualify_daily_scope_model_inference(
        self, *, command_key: object, task_key: object,
    ) -> dict[str, object]:
        """Qualify inference for one exact, durable daily-scope task."""
        with self._profile_lease.operation():
            with self._lock:
                self._require_open()
                self._assert_profile()
                self._require_restore_clear()
                if type(command_key) is not str or not command_key:
                    raise BootstrapApplicationError(
                        "PAPER_INFERENCE_QUALIFICATION_COMMAND_KEY_INVALID",
                    )
                if type(task_key) is not str or not task_key:
                    raise BootstrapApplicationError("PAPER_DAILY_SCOPE_TASK_KEY_INVALID")
                issued_candidate = self._paper_application
                if issued_candidate is None:
                    raise BootstrapApplicationError("PAPER_APPLICATION_REQUIRED")
                resources = self._paper_resources
                if resources is None:
                    raise BootstrapApplicationError("PAPER_RUNTIME_RESOURCES_REQUIRED")

            from aq_next.paper_application import (
                PaperApplicationError,
                require_issued_paper_application,
            )

            try:
                issued = require_issued_paper_application(issued_candidate)
            except PaperApplicationError as exc:
                raise BootstrapApplicationError(exc.code) from exc
            if (
                getattr(issued, "_profile_lease", None) is not self._profile_lease
                or getattr(issued, "_profile_dir", None) != self._profile_dir
            ):
                raise BootstrapApplicationError(
                    "PAPER_APPLICATION_PROFILE_BINDING_MISMATCH",
                )
            if getattr(issued, "_runtime_qualification_resources", None) is not resources:
                raise BootstrapApplicationError(
                    "PAPER_RUNTIME_RESOURCES_BINDING_MISMATCH",
                )

            scheduler = getattr(issued, "_scheduler", None)
            if (
                type(scheduler) is not PaperScheduler
                or getattr(scheduler, "_profile_lease", None) is not self._profile_lease
                or getattr(scheduler, "profile_dir", None) != self._profile_dir
            ):
                raise BootstrapApplicationError(
                    "PAPER_DAILY_SCOPE_SCHEDULER_PROFILE_BINDING_MISMATCH",
                )

            try:
                verified = scheduler._read_verified()
            except Exception as exc:
                code = getattr(exc, "code", None)
                if type(code) is not str or not re.fullmatch(
                    r"[A-Z][A-Z0-9_]{0,95}", code,
                ):
                    code = "PAPER_DAILY_SCOPE_TASK_UNAVAILABLE"
                raise BootstrapApplicationError(code) from exc
            tasks = verified.get("tasks") if type(verified) is dict else None
            task_record = tasks.get(task_key) if type(tasks) is dict else None
            if (
                type(task_record) is not dict
                or task_record.get("task_key") != task_key
            ):
                raise BootstrapApplicationError("PAPER_DAILY_SCOPE_TASK_NOT_FOUND")
            binding_json = task_record.get("daily_scope_binding_json")
            if type(binding_json) is not str or not binding_json:
                raise BootstrapApplicationError("PAPER_DAILY_SCOPE_TASK_NOT_DAILY")

            from aq_next.paper_scheduler import ScheduledPaperResearch

            preset_binding = task_record.get("preset_activation_binding")
            try:
                task = ScheduledPaperResearch(
                    task_key=task_record["task_key"],
                    schedule_id=task_record["schedule_id"],
                    manifest_version=task_record["manifest_version"],
                    manifest_digest=task_record["manifest_digest"],
                    calendar_id=task_record["calendar_id"],
                    scheduled_for=task_record["scheduled_for"],
                    clock_lower=task_record["clock_lower"],
                    clock_upper=task_record["clock_upper"],
                    clock_origin=task_record["clock_origin"],
                    mode="PAPER_RESEARCH",
                    preset_activation_binding=(
                        dict(preset_binding) if preset_binding is not None else None
                    ),
                    daily_scope_binding_json=binding_json,
                )
            except (KeyError, TypeError, ValueError) as exc:
                raise BootstrapApplicationError(
                    "PAPER_DAILY_SCOPE_TASK_UNAVAILABLE",
                ) from exc

            qualifier = getattr(issued, "qualify_daily_scope_model_inference", None)
            if not callable(qualifier):
                raise BootstrapApplicationError(
                    "PAPER_DAILY_SCOPE_INFERENCE_QUALIFICATION_NOT_IMPLEMENTED",
                )
            try:
                report = qualifier(task=task, command_key=command_key)
            except PaperApplicationError as exc:
                raise BootstrapApplicationError(exc.code) from exc
            except PaperCloseError as exc:
                raise BootstrapApplicationError(exc.code) from exc
            except BootstrapApplicationError:
                raise
            except Exception as exc:
                raise BootstrapApplicationError(
                    "PAPER_DAILY_SCOPE_INFERENCE_QUALIFICATION_FAILED",
                ) from exc

            with self._lock:
                self._require_open()
                self._assert_profile()
                if (
                    self._paper_application is not issued
                    or self._paper_resources is not resources
                    or getattr(issued, "_profile_lease", None) is not self._profile_lease
                    or getattr(issued, "_profile_dir", None) != self._profile_dir
                    or getattr(issued, "_runtime_qualification_resources", None)
                    is not resources
                    or getattr(issued, "_scheduler", None) is not scheduler
                ):
                    raise BootstrapApplicationError(
                        "PAPER_APPLICATION_BINDING_CHANGED",
                    )

        expected_keys = {
            "schema", "state", "task_id", "run_id", "reason_codes",
            "attempted_role_ids", "broker_capability", "live_capability",
        }
        if (
            type(report) is not dict
            or set(report) != expected_keys
            or report.get("schema") != "AQN-PAPER-INFERENCE-QUALIFICATION-PROBE/1"
            or type(report.get("state")) is not str
            or type(report.get("task_id")) is not str
            or type(report.get("run_id")) not in {str, type(None)}
            or type(report.get("reason_codes")) is not list
            or any(type(code) is not str for code in report["reason_codes"])
            or type(report.get("attempted_role_ids")) is not list
            or any(type(role_id) is not str for role_id in report["attempted_role_ids"])
            or report.get("broker_capability") is not False
            or report.get("live_capability") is not False
        ):
            raise BootstrapApplicationError(
                "PAPER_INFERENCE_QUALIFICATION_REPORT_INVALID",
            )
        return report

    def current_vintage_research(self, request: object) -> dict[str, object]:
        """Submit an advisory job to the already-open CONFIG/7 owner."""
        from aq_next.runtime import ApplicationRuntimeError

        required = {"command_key", "account_id", "configuration_digest", "instrument_id",
                    "market_day", "snapshot_hash", "knowledge_cutoff"}
        if (type(request) is not dict or set(request) != required
                or any(type(item) is not str or not item or len(item) > 256 for item in request.values())):
            raise BootstrapApplicationError("CURRENT_VINTAGE_REQUEST_INVALID")
        with self._profile_lease.operation():
            self._require_open()
            self._assert_profile()
            self._require_restore_clear()
            app = self._paper_application
            if app is None:
                raise BootstrapApplicationError("PAPER_APPLICATION_REQUIRED")
            try:
                return app._runtime.current_vintage_research(app, **request)
            except ApplicationRuntimeError as exc:
                raise BootstrapApplicationError(exc.code) from exc

    def research_observation_only(
        self, *, command_key: object, instrument_id=None, expected_scope=None,
        refresh_only=False, collect_only=False, market_only=False,
    ) -> dict[str, object]:
        """Forward one no-order research request to the already-open App owner.

        A data-only refresh also binds the current account and configuration.  The App owns resolution
        of the Data-owned research-input artifact and the existing Team runner;
        this Bootstrap seam never opens, starts, inspects, or publishes a
        Paper runtime.
        """
        with self._profile_lease.operation():
            with self._lock:
                self._require_open()
                self._assert_profile()
                self._require_restore_clear()
                if type(command_key) is not str or not command_key:
                    raise BootstrapApplicationError(
                        "PAPER_RESEARCH_OBSERVATION_COMMAND_KEY_INVALID"
                    )
                paper_application = self._paper_application
                if paper_application is None:
                    raise BootstrapApplicationError("PAPER_APPLICATION_REQUIRED")
                modes = (refresh_only, collect_only, market_only)
                if (any(type(mode) is not bool for mode in modes) or sum(modes) > 1
                        or any(modes) and expected_scope is None
                        or (collect_only or market_only) and instrument_id is None):
                    raise BootstrapApplicationError("PAPER_RESEARCH_OBSERVATION_REQUEST_INVALID")
                if expected_scope is not None and expected_scope != (
                    paper_application._spec.account_id, paper_application._spec.account_configuration_digest,
                ):
                    raise BootstrapApplicationError("DAILY_OBSERVATION_ACCOUNT_MISMATCH")
                resources = self._paper_resources
                if resources is None:
                    raise BootstrapApplicationError("PAPER_RUNTIME_RESOURCES_REQUIRED")

            from aq_next.paper_application import (
                PaperApplicationError,
                require_issued_paper_application,
            )

            try:
                issued = require_issued_paper_application(paper_application)
            except PaperApplicationError as exc:
                raise BootstrapApplicationError(exc.code) from exc
            if (
                getattr(issued, "_profile_lease", None) is not self._profile_lease
                or getattr(issued, "_profile_dir", None) != self._profile_dir
            ):
                raise BootstrapApplicationError("PAPER_APPLICATION_PROFILE_BINDING_MISMATCH")
            research = getattr(issued, "research_observation_only", None)
            if not callable(research):
                raise BootstrapApplicationError(
                    "PAPER_RESEARCH_OBSERVATION_NOT_IMPLEMENTED"
                )
            try:
                report = research(
                    command_key=command_key,
                    **({"instrument_id": instrument_id} if instrument_id is not None else {}),
                    **({"refresh_only": True} if refresh_only else {}),
                    **({"collect_only": True} if collect_only else {}),
                    **({"market_only": True} if market_only else {}),
                )
            except PaperApplicationError as exc:
                raise BootstrapApplicationError(exc.code) from exc
            except PaperCloseError as exc:
                raise BootstrapApplicationError(exc.code) from exc
            except BootstrapApplicationError:
                raise
            except Exception as exc:
                raise BootstrapApplicationError(
                    "PAPER_RESEARCH_OBSERVATION_FAILED"
                ) from exc

            with self._lock:
                self._require_open()
                self._assert_profile()
                if self._paper_application is not issued or self._paper_resources is not resources:
                    raise BootstrapApplicationError("PAPER_APPLICATION_BINDING_CHANGED")

        from aq_next.research.team_binding import MODEL_ROLE_IDS

        if issued._spec.account_configuration_schema == "AQN-PAPER-ACCOUNT-CONFIG/7":
            if (type(report) is not dict or report.get("schema") != "AQN-DAILY-RESEARCH-OBSERVATION/1"
                    or report.get("account_id") != issued._spec.account_id
                    or report.get("configuration_digest") != issued._spec.account_configuration_digest
                    or report.get("state") not in (
                        {"NOT_READY", "DATA_REFRESHED"} if refresh_only or collect_only
                        else {"NOT_READY", "PARTIAL", "COMPLETED"}
                    )
                    or report.get("trade_eligible") is not False or type(report.get("orders_created")) is not int
                    or report["orders_created"] != 0 or report.get("intents", []) != []):
                raise BootstrapApplicationError("PAPER_RESEARCH_OBSERVATION_REPORT_INVALID")
            if report["state"] == "DATA_REFRESHED" and (
                report.get("model_input_authorized") is not False or report.get("role_views") != []
                or any(type(report.get(key)) is not str or not report[key]
                       for key in ("snapshot_id", "snapshot_content_hash", "knowledge_cutoff", "market_input_day"))
            ):
                raise BootstrapApplicationError("PAPER_RESEARCH_OBSERVATION_REPORT_INVALID")
            expected_roles = MODEL_ROLE_IDS
            if market_only:
                from aq_next.research.limited_analysis import MARKET_ONLY_ROLES, MARKET_ONLY_STRATEGY

                if (report.get("strategy_version") != MARKET_ONLY_STRATEGY
                        or report.get("announcement_policy") != "NOT_CONSUMED"
                        or report.get("announcement_influence") is not False):
                    raise BootstrapApplicationError("PAPER_RESEARCH_OBSERVATION_REPORT_INVALID")
                expected_roles = MARKET_ONLY_ROLES
            if report["state"] == "COMPLETED":
                views = report.get("role_views")
                if (type(views) is not list or len(views) != len(expected_roles)
                        or not all(type(row) is dict and row.get("status") == "LIMITED_ANALYSIS"
                                   and type(row.get("analysis")) is dict and row["analysis"].get("summary")
                                   and row.get("record_id") for row in views)
                        or [row.get("role_id") for row in views] != list(expected_roles)):
                    raise BootstrapApplicationError("PAPER_RESEARCH_OBSERVATION_REPORT_INVALID")
            return report

        expected_keys = {
            "schema", "state", "command_key", "task_id", "run_id", "input",
            "role_views", "paper_data_eligible", "broker_capability",
            "live_capability", "execution_evidence", "orders_created",
            "readiness_promoted",
        }
        input_facts = report.get("input") if type(report) is dict else None
        role_views = report.get("role_views") if type(report) is dict else None
        row_hashes = (
            input_facts.get("per_row_hashes") if type(input_facts) is dict else None
        )
        acquisition = (
            input_facts.get("acquisition_started_at_local")
            if type(input_facts) is dict else None
        )
        received = (
            input_facts.get("response_received_at_local")
            if type(input_facts) is dict else None
        )
        view_ids = (
            [view.get("role_id") for view in role_views]
            if type(role_views) is list and all(type(view) is dict for view in role_views)
            else []
        )
        def valid_time_pair(value: object) -> bool:
            if (
                type(value) is not dict
                or type(value.get("shanghai")) is not str
                or type(value.get("utc")) is not str
            ):
                return False
            try:
                shanghai = datetime.fromisoformat(value["shanghai"])
                utc = datetime.fromisoformat(value["utc"])
            except ValueError:
                return False
            return (
                shanghai.tzinfo is not None
                and shanghai.utcoffset() is not None
                and shanghai.utcoffset().total_seconds() == 8 * 60 * 60
                and utc.tzinfo is not None
                and utc.utcoffset() is not None
                and utc.utcoffset().total_seconds() == 0
                and shanghai.astimezone(timezone.utc) == utc.astimezone(timezone.utc)
            )

        if (
            type(report) is not dict
            or set(report) != expected_keys
            or report.get("schema") != "AQN-PAPER-RESEARCH-OBSERVATION/1"
            or report.get("state") != "COMPLETED"
            or report.get("command_key") != command_key
            or type(report.get("task_id")) is not str
            or not report["task_id"]
            or type(report.get("run_id")) is not str
            or not report["run_id"]
            or type(input_facts) is not dict
            or input_facts.get("schema") != "D6-HITHINK-RESEARCH-SUCCESS/1"
            or input_facts.get("connection_use") != "RESEARCH_INPUT_ONLY"
            or input_facts.get("provider_id") != "HITHINK_FINANCE_API"
            or input_facts.get("symbol") != "600000.SH"
            or input_facts.get("interval") != "1d"
            or type(input_facts.get("row_count")) is not int
            or input_facts.get("row_count") != 20
            or input_facts.get("manifest_sha256")
            != "64800f5ebf47fc28687028b42a648d0b43818c1195d681d48b4117ac317abfa2"
            or type(row_hashes) is not list
            or input_facts["row_count"] != len(row_hashes)
            or not row_hashes
            or any(
                type(value) is not dict
                or set(value) != {"row_date", "canonical_sha256"}
                or type(value.get("row_date")) is not str
                or re.fullmatch(r"\d{4}-\d{2}-\d{2}", value["row_date"]) is None
                or type(value.get("canonical_sha256")) is not str
                or re.fullmatch(r"[0-9a-f]{64}", value["canonical_sha256"]) is None
                for value in row_hashes
            )
            or [value["row_date"] for value in row_hashes]
            != sorted({value["row_date"] for value in row_hashes})
            or row_hashes[0].get("row_date") != "2026-09-11"
            or row_hashes[-1].get("row_date") != "2026-10-16"
            or input_facts.get("canonical_bars_sha256")
            != "5ca8d0afb6764e5fa65bf3e663108a60f264c972c7938c500a8747b00fa5a20d"
            or input_facts.get("provider_response_sha256")
            != "902e8cd12fcd2ccdedc12dab46a3425dc01eee10c3a770b346941338bedc7a5e"
            or not valid_time_pair(acquisition)
            or not valid_time_pair(received)
            or datetime.fromisoformat(received["shanghai"])
            <= datetime.fromisoformat(acquisition["shanghai"])
            or input_facts.get("display_only") is not True
            or input_facts.get("rights_status") != "UNKNOWN"
            or input_facts.get("publisher_available_at_status") != "UNKNOWN"
            or input_facts.get("source_revision_status") != "UNKNOWN"
            or input_facts.get("daily_bar_finality_status") != "UNKNOWN"
            or input_facts.get("paper_data_eligible") is not False
            or type(role_views) is not list
            or len(role_views) != len(MODEL_ROLE_IDS)
            or any(type(role_id) is not str for role_id in view_ids)
            or set(view_ids) != set(MODEL_ROLE_IDS)
            or any(
                view.get("status") != "COMPLETED"
                or type(view.get("conclusion")) is not str
                or not view["conclusion"]
                or type(view.get("evidence_refs")) is not list
                or type(view.get("limitations")) is not list
                or set(view) - {
                    "role_id", "role_kind", "status", "conclusion",
                    "evidence_refs", "counter_evidence",
                    "invalidation_conditions", "limitations", "model_version",
                    "provider_id", "usage", "error", "depends_on",
                    "upstream_refs",
                }
                for view in role_views
            )
            or report.get("paper_data_eligible") is not False
            or report.get("broker_capability") is not False
            or report.get("live_capability") is not False
            or report.get("execution_evidence") is not False
            or report.get("orders_created") is not False
            or report.get("readiness_promoted") is not False
        ):
            raise BootstrapApplicationError("PAPER_RESEARCH_OBSERVATION_REPORT_INVALID")
        return report

    def open_paper_application(
        self, *, command_key: object, _maintenance_review: bool = False,
    ) -> dict[str, object]:
        """Open the assembled Paper host on this same account and lease.

        The returned mapping is the host's own ``status()``, which callers rely
        on, so it is unchanged.  What is *added* is ``host_origin``: whether
        this call created the host or found one already open.  Without it a
        caller cannot tell the two apart, and the one-click start below needs
        exactly that distinction to report which host it is now accounting
        for.
        """
        self._require_restore_clear()
        from aq_next.paper_application import (
            PaperApplicationError,
            open_assembled_paper_application,
            spec_from_account_configuration,
        )
        from aq_next.paper_runtime_resources import build_product_runtime_resources

        with self._lock, self._profile_lease.operation():
            self._require_open()
            self._assert_profile()
            if (type(command_key) is not str or not command_key
                    or type(_maintenance_review) is not bool):
                raise BootstrapApplicationError("PAPER_APPLICATION_COMMAND_KEY_INVALID")
            self._require_transfer_execution()
            self._require_current_daily_source_transition()
            if self._paper_application is not None:
                if _maintenance_review:
                    raise BootstrapApplicationError("PAPER_TECHNICAL_REVIEW_HOST_ALREADY_OPEN")
                # Reuse, not creation.  Reported so a caller that did not open
                # this host does not mistake it for its own work.
                return {
                    **self._paper_application.status(),
                    "host_origin": "REUSED_EXISTING",
                }
            configuration_state = self.account_configuration()
            assembly_state = self.account_assembly()
            if configuration_state.get("status") != "CONFIGURED":
                raise BootstrapApplicationError("PAPER_APPLICATION_CONFIG_REQUIRED")
            if assembly_state.get("status") != "ASSEMBLED":
                raise BootstrapApplicationError("PAPER_APPLICATION_ASSEMBLY_REQUIRED")
            configuration = configuration_state["configuration"]
            if configuration.get("schema") == "AQN-PAPER-ACCOUNT-CONFIG/7":
                from aq_next.daily_scope_session import _recover_daily_scope_session_before_open

                _recover_daily_scope_session_before_open(self, configuration)
            factory = self._resource_factory or build_product_runtime_resources
            resources = None
            self._paper_runtime_open_state = "OPENING"
            try:
                resource_options = {}
                calendar_source_owner = None
                if configuration.get("schema") in {
                    "AQN-PAPER-ACCOUNT-CONFIG/6", "AQN-PAPER-ACCOUNT-CONFIG/7",
                }:
                    calendar_source_owner = self._config6_calendar_producer
                    if calendar_source_owner is None:
                        calendar_source_owner = self._config6_calendar_owner_instance(
                            minimum_listing_calendar_months=configuration.get(
                                "minimum_listing_calendar_months",
                            ),
                        )
                if (self._resource_factory is None
                        and configuration.get("schema") == "AQN-PAPER-ACCOUNT-CONFIG/7"
                        and configuration.get("data_binding_id") == "AKSHARE"):
                    from aq_next.data.personal_research_policy import PERSONAL_LOCAL_RESEARCH

                    source_settings = self._config6_data_source_settings_instance()
                    policy = source_settings.research_policy_binding("AKSHARE")
                    if policy["research_policy_mode"] == PERSONAL_LOCAL_RESEARCH:
                        from aq_next.data.four_board_directory import FourBoardDirectoryProvider
                        from aq_next.data.trading_calendar import TradingCalendarProducer

                        # Reuse the original lazy owner. A later product directory
                        # observation fills this same cache; opening never fetches
                        # or reconstructs listing evidence from saved symbols.
                        months = configuration["minimum_listing_calendar_months"]
                        calendar_owner = calendar_source_owner
                        directory = getattr(calendar_owner, "_config6_directory_provider", None)
                        if (type(calendar_owner) is not TradingCalendarProducer
                                or calendar_owner._profile_lease is not self._profile_lease
                                or type(directory) is not FourBoardDirectoryProvider
                                or directory is not calendar_owner._config6_directory_provider_issued
                                or directory._settings._profile_lease is not self._profile_lease
                                or directory._minimum_listing_calendar_months != months):
                            raise BootstrapApplicationError("PAPER_DAILY_LISTING_OWNER_INVALID")
                        resource_options["official_listing_directory_provider"] = directory
                resources = factory(
                    self._profile_dir,
                    configuration,
                    profile_lease=self._profile_lease,
                    **resource_options,
                )
                self._paper_resources = resources
                cursor = getattr(resources, "close_cursor", None)
                if type(cursor) is not ResourceCloseCursor:
                    raise BootstrapApplicationError("PAPER_RESOURCE_CLOSE_CURSOR_INVALID")
                cursor.bind_profile_lease(self._profile_lease)
                cursor.bind_admission(self._close_admission)
                if (configuration.get("schema") != "AQN-PAPER-ACCOUNT-CONFIG/6"
                        and configuration.get("universe_mode") == "ALL_MARKET"
                        and not callable(getattr(resources, "research_scope_resolver", None))):
                    raise BootstrapApplicationError("ALL_MARKET_RUNTIME_NOT_CONNECTED")
                spec = spec_from_account_configuration(
                    configuration,
                    model_grant_id=configuration["model_grant_id"],
                    model_grant_version=configuration["model_grant_version"],
                    model_account_id=configuration["model_account_id"],
                    model_name=configuration["model_name"],
                    model_provider_id=configuration["model_provider_id"],
                    real_data_ready=getattr(resources, "data_ready", False),
                    model_ready=resources.model_ready,
                    trusted_clock_ready=resources.trusted_clock_ready,
                    paper_fill_ready=getattr(resources, "paper_fill_ready", False),
                )
                # Resource construction may wait on external dependencies.
                # Recheck retirement and source revision before issuing a runnable application.
                self._require_transfer_execution()
                self._require_current_daily_source_transition()
                application_owner_options = {}
                try:
                    if "calendar_source_owner" in inspect.signature(
                        open_assembled_paper_application,
                    ).parameters:
                        application_owner_options["calendar_source_owner"] = calendar_source_owner
                except (TypeError, ValueError):
                    pass
                self._paper_application = open_assembled_paper_application(
                    profile_dir=self._profile_dir,
                    profile_lease=self._profile_lease,
                    spec=spec,
                    snapshot_store=resources.snapshot_store,
                    budget_client=resources.budget_client,
                    ledger_clock=resources.ledger_clock,
                    research_clock=resources.research_clock,
                    snapshot_resolver=resources.snapshot_resolver,
                    price_resolver=getattr(resources, "price_resolver", None),
                    valuation_resolver=getattr(resources, "valuation_resolver", None),
                    daily_listing_resolver=getattr(resources, "daily_listing_resolver", None),
                    event_resolver=getattr(resources, "event_resolver", None),
                    resource_closers=resources.closers,
                    resource_close_cursor=cursor,
                    _close_admission=self._close_admission,
                    graph_runner=resources.graph_runner,
                    readiness_capability=resources.readiness_capability,
                    team_runner=getattr(resources, "research_team_runner", None),
                    team_runner_factory=getattr(
                        resources, "research_team_runner_factory", None
                    ),
                    team_record_store=getattr(
                        resources, "research_team_record_store", None
                    ),
                    research_team_readiness=getattr(
                        resources, "research_team_readiness", "NOT_CONFIGURED"
                    ),
                    research_scope_resolver=getattr(resources, "research_scope_resolver", None),
                    auto_tick=False,
                    require_explicit_start=True,
                    **application_owner_options,
                )
                if configuration.get("schema") in {"AQN-PAPER-ACCOUNT-CONFIG/6", "AQN-PAPER-ACCOUNT-CONFIG/7"}:
                    self._paper_application._bind_runtime_qualification_owner(resources)
                self._paper_resources = resources
                self._paper_runtime_open_state = "OPEN"
                self._close_application_state = "OPEN"
                self._close_resources_state = "OPEN"
                return {
                    **self._paper_application.status(),
                    "host_origin": "OPENED_NOW",
                }
            except PaperApplicationError as exc:
                self._paper_runtime_open_state = (
                    "OPEN" if self._paper_application is not None
                    else "PARTIAL" if resources is not None or self._partial_resource_close_cursor is not None
                    else "UNKNOWN"
                )
                if resources is not None:
                    self._close_application_state = "PARTIAL"
                    self._close_resources_state = "PARTIAL"
                raise BootstrapApplicationError(exc.code) from exc
            except Exception as exc:
                self._paper_runtime_open_state = (
                    "OPEN" if self._paper_application is not None
                    else "PARTIAL" if resources is not None or self._partial_resource_close_cursor is not None
                    else "UNKNOWN"
                )
                if resources is not None:
                    self._close_application_state = "PARTIAL"
                    self._close_resources_state = "PARTIAL"
                from aq_next.paper_runtime_resources import PaperRuntimeResourceBuildError
                if type(exc) is PaperRuntimeResourceBuildError and exc.close_cursor is not None:
                    exc.close_cursor.bind_profile_lease(self._profile_lease)
                    exc.close_cursor.bind_admission(self._close_admission)
                    self._partial_resource_close_cursor = exc.close_cursor
                    self._close_resources_state = "PARTIAL"
                # Preserve a resource capability code (for example
                # PAPER_MODEL_INFERENCE_NOT_READY) so the caller can explain
                # why opening failed.  Do not expose exception text, which may
                # contain provider response details or other sensitive data.
                code = getattr(exc, "code", None)
                _emit_bootstrap_failure_diagnostic(exc, code=code)
                raise BootstrapApplicationError(
                    str(code) if code else "PAPER_APPLICATION_OPEN_FAILED",
                    type(exc).__name__,
                ) from exc

    def prepare_saved_local_research(self) -> str:
        """Mount the saved loopback research owner with Paper workers disabled."""
        from ipaddress import ip_address
        from urllib.parse import urlsplit

        from aq_next.paper_scheduler import PaperScheduler
        from aq_next.providers.budgeted import ModelLocation

        with (self._close_admission.enter("BOOTSTRAP", "PREPARE_SAVED_LOCAL_RESEARCH"),
              self._start_lock, self._profile_lease.operation(), self._lock):
            self._require_open()
            self._assert_profile()
            self._require_restore_clear()
            if self._paper_application is not None:
                return "LOCAL_RESEARCH_HOST_ALREADY_OPEN"
            saved = self.account_configuration()
            configuration = saved.get("configuration")
            if (saved.get("status") != "CONFIGURED" or type(configuration) is not dict
                    or configuration.get("schema") != "AQN-PAPER-ACCOUNT-CONFIG/7"):
                return "LOCAL_RESEARCH_CONFIGURATION_REQUIRED"
            if self.account_assembly().get("status") != "ASSEMBLED":
                return "LOCAL_RESEARCH_ASSEMBLY_REQUIRED"

            routes = [route for role in configuration["team_role_routes"]
                      for route in (role["primary"], *role["fallbacks"])]
            if not routes or any(route["deployment"] != "USER_CONFIGURED_LOCAL" for route in routes):
                return "LOCAL_RESEARCH_SAVED_LOOPBACK_REQUIRED"
            try:
                for route in routes:
                    host = urlsplit(route["endpoint_identity"]).hostname
                    if host != "localhost" and not ip_address(host or "").is_loopback:
                        return "LOCAL_RESEARCH_SAVED_LOOPBACK_REQUIRED"
            except ValueError:
                return "LOCAL_RESEARCH_SAVED_LOOPBACK_REQUIRED"

            ledger = PaperLedgerStore(
                self._profile_dir / _CORE_STATE_PATHS[0], policies={}, calendars={},
                profile_lease=self._profile_lease,
            ).snapshot()
            scheduler = PaperScheduler(
                self._profile_dir, profile_lease=self._profile_lease, runner=_research_read_only_runner,
            ).status()
            if (ledger.get("account_id") != configuration["account_id"]
                    or ledger.get("new_enabled") is not False or ledger.get("hard_lock") is not False
                    or (scheduler.get("plan_state") not in {"PAUSED", "STOPPED"}
                        and not (scheduler.get("plan_state") == "ACTIVE"
                                 and scheduler.get("activation_recorded") is False))
                    or scheduler.get("emergency_stop") is not None):
                return "LOCAL_RESEARCH_PAUSED_ACCOUNT_REQUIRED"

            # CONFIG/7 resource construction binds saved clients and grants
            # without probing inference. This call opens with auto_tick=False
            # and require_explicit_start=True.
            self.open_paper_application(command_key="desktop-saved-local-research-" + configuration["digest"])
            client = self._paper_application._config7_advisory_model_client(allow_qualified=True)
            return ("LOCAL_RESEARCH_PREPARED"
                    if getattr(client, "model_location", None) is ModelLocation.LOCAL
                    else "LOCAL_RESEARCH_MODEL_CAPABILITY_NOT_READY")

    def prepare_paper_application(self, *, command_key: object) -> dict[str, object]:
        """Open and bind the configured Paper host without starting its workers.

        Preparation uses the same assembled account, resource owner, Lease,
        policy binder, and readiness projection as Start. It never resumes the
        Ledger or activates the Scheduler. Missing grants, calendar evidence,
        trusted-clock evidence, or other runtime qualification remain visible
        in the returned status and continue to block Start.
        """
        self._require_restore_clear()
        if type(command_key) is not str or not command_key:
            raise BootstrapApplicationError("PAPER_APPLICATION_COMMAND_KEY_INVALID")
        with self._start_lock, self._profile_lease.operation():
            with self._lock:
                self._require_open()
                self._assert_profile()
            try:
                opened = self.open_paper_application(
                    command_key=f"{command_key}:open",
                )
            except BootstrapApplicationError as exc:
                return self._not_ready_result(
                    {"open": {"status": "FAILED", "error": exc.code}}, [exc.code],
                )

            application = self._paper_application
            if application is None:
                return self._not_ready_result(
                    {"open": {"status": "FAILED", "error": "PAPER_APPLICATION_REQUIRED"}},
                    ["PAPER_APPLICATION_REQUIRED"],
                )
            state = application.status()
            ledger = state.get("runtime", {}).get("ledger", {})
            scheduler = state.get("scheduler", {})
            worker = state.get("scheduler_worker", {})
            if (ledger.get("new_enabled") is not False
                    or worker.get("enabled") is not False
                    or worker.get("running") is not False):
                return self._not_ready_naming_host(
                    opened.get("host_origin") == "OPENED_NOW",
                    {"open": {"status": self._step_status(opened)},
                     "scheduler": {"status": scheduler.get("plan_state", "UNKNOWN")}},
                    ["PAPER_PREPARATION_REQUIRES_PAUSED_HOST"],
                )

            pause_step = {"status": "ALREADY_PAUSED"}
            if scheduler.get("plan_state") != "PAUSED":
                # A newly bootstrapped, never-activated PAPER_DEFAULT account
                # can have an ACTIVE scheduler journal before any workers are
                # created. Normalize only that exact inactive state through
                # the ordinary PAUSE control. Never pause a reused/activated
                # account as a side effect of preparation.
                if (scheduler.get("plan_state") != "ACTIVE"
                        or scheduler.get("activation_recorded") is not False
                        or ledger.get("origin") != "PAPER_DEFAULT"):
                    return self._not_ready_naming_host(
                        opened.get("host_origin") == "OPENED_NOW",
                        {"open": {"status": self._step_status(opened)},
                         "scheduler": {"status": scheduler.get("plan_state", "UNKNOWN")}},
                        ["PAPER_PREPARATION_REQUIRES_PAUSED_HOST"],
                    )
                try:
                    self.control_paper_application(
                        command_key=f"{command_key}:initial-pause",
                        action="PAUSE",
                    )
                    pause_step = {"status": "PAUSED"}
                except BootstrapApplicationError as exc:
                    return self._not_ready_naming_host(
                        opened.get("host_origin") == "OPENED_NOW",
                        {"open": {"status": self._step_status(opened)},
                         "pause": {"status": "FAILED", "error": exc.code}},
                        [exc.code],
                    )

            if self._policy_binding_present():
                binding = {"status": "BOUND"}
            else:
                try:
                    binding = self.bind_execution_policy(
                        command_key=f"{command_key}:bind",
                    )
                except BootstrapApplicationError as exc:
                    return self._not_ready_naming_host(
                        opened.get("host_origin") == "OPENED_NOW",
                        {
                            "open": {"status": self._step_status(opened)},
                            "bind": {"status": "FAILED", "error": exc.code},
                        },
                        [exc.code],
                    )

            state = application.status()
            ledger_after = state.get("runtime", {}).get("ledger", {})
            scheduler_after = state.get("scheduler", {})
            worker_after = state.get("scheduler_worker", {})
            if (ledger_after.get("new_enabled") is not False
                    or scheduler_after.get("plan_state") != "PAUSED"
                    or worker_after.get("enabled") is not False
                    or worker_after.get("running") is not False):
                return self._not_ready_naming_host(
                    opened.get("host_origin") == "OPENED_NOW",
                    {
                        "open": {"status": self._step_status(opened)},
                        "pause": pause_step,
                        "bind": {"status": self._step_status(binding)},
                        "scheduler": {"status": scheduler_after.get("plan_state", "UNKNOWN"),
                                      "workers_started": False},
                    },
                    ["PAPER_PREPARATION_REQUIRES_PAUSED_HOST"],
                )
            reasons = self._readiness_reasons(state)
            return {
                "status": "PREPARED" if not reasons else "PREPARED_NOT_READY",
                "reasons": reasons,
                "steps": {
                    "open": {"status": self._step_status(opened),
                             "host_origin": opened.get("host_origin")},
                    "pause": pause_step,
                    "bind": {"status": self._step_status(binding)},
                    "scheduler": {"status": scheduler_after.get("plan_state"),
                                  "workers_started": False},
                },
                "readiness": state.get("status"),
                "clock": state.get("clock"),
                "clock_observation": self._paper_clock_observation(application),
                "host_recovery": state.get("host_recovery"),
                "scheduler_worker": worker_after,
                "broker_capability": False,
                "live_capability": False,
            }

    @staticmethod
    def _paper_clock_observation(application: object) -> dict[str, object]:
        """Expose the account-bound NTP sample separately from qualification.

        This is diagnostic evidence only.  It never changes the account's
        readiness gate or lets a clock sample replace source/model grants.
        """
        from aq_next.paper_runtime_resources import (
            PaperRuntimeResources, WindowsNtpClock,
        )
        from aq_next.persistence.ledger import ClockReading

        resources = getattr(application, "_runtime_qualification_resources", None)
        if type(resources) is not PaperRuntimeResources:
            return {"status": "UNAVAILABLE", "reason_code": "ACCOUNT_CLOCK_OWNER_UNAVAILABLE"}
        try:
            PaperRuntimeResources._issued_runtime_qualification_owner(resources)
            clock = resources.ledger_clock
            ledger = getattr(getattr(application, "_runtime", None), "_ledger", None)
            if (type(clock) is not WindowsNtpClock
                    or getattr(ledger, "clock", None) is not clock):
                return {"status": "UNAVAILABLE", "reason_code": "ACCOUNT_CLOCK_OWNER_UNAVAILABLE"}
            status = clock.status()
            reading = clock()
            generation = status.get("calibration_generation")
            valid = (
                type(status) is dict
                and status.get("trusted") is True
                and status.get("code") is None
                and status.get("provider") == clock.provider_id
                and type(generation) is int and generation > 0
                and clock.calibration_generation == generation
                and type(reading) is ClockReading
                and reading.origin == clock.provider_id
            )
            return {
                "status": "OBSERVED" if valid else "NOT_TRUSTED",
                "provider": clock.provider_id if valid else None,
                "sample_age_seconds": status.get("sample_age_seconds"),
                "calibration_generation": generation,
                "sample_lower": reading.lower.isoformat(timespec="seconds")
                    if type(reading) is ClockReading else None,
                "sample_upper": reading.upper.isoformat(timespec="seconds")
                    if type(reading) is ClockReading else None,
                "runtime_readiness_unchanged": True,
            }
        except Exception as exc:
            code = getattr(exc, "code", None)
            if type(code) is not str or re.fullmatch(r"[A-Z][A-Z0-9_]{0,95}", code) is None:
                code = "ACCOUNT_CLOCK_OBSERVATION_FAILED"
            return {"status": "UNAVAILABLE", "reason_code": code,
                    "runtime_readiness_unchanged": True}

    def bind_execution_policy(self, *, command_key: object, _reviewed_start_guard=None) -> dict[str, object]:
        self._require_restore_clear()
        with self._lock:
            self._require_open()
            if self._paper_application is None:
                raise BootstrapApplicationError("PAPER_APPLICATION_REQUIRED")
            if _reviewed_start_guard is not None:
                _reviewed_start_guard()
            try:
                return dict(self._paper_application.bind_execution_policy(command_key=command_key))
            except Exception as exc:
                raise BootstrapApplicationError(getattr(exc, "code", "PAPER_APPLICATION_BIND_FAILED")) from exc

    def control_paper_application(
        self, *, command_key: object, action: str,
        _close_generation: BootstrapCloseGeneration | None = None,
        _expected_intervention_epoch: int | None = None,
        _reviewed_start_guard=None,
        _explicit_start: bool = False,
    ) -> dict[str, object]:
        self._require_restore_clear(
            allow_transfer_remediation=isinstance(action, str)
            and action.upper() in {"PAUSE", "STOP"},
        )
        if self._paper_application is None:
            raise BootstrapApplicationError("PAPER_APPLICATION_REQUIRED")
        from aq_next.paper_application import PaperApplicationError, require_issued_paper_application
        try:
            paper_application = require_issued_paper_application(self._paper_application)
            scope = paper_application.intervention_scope(
                action, {"command_key": command_key},
                _close_generation=_close_generation,
            )
            with scope:
                with self._lock:
                    self._require_open()
                    if action.upper() == "RESUME":
                        self._require_current_daily_source_transition()
                    try:
                        reviewed_options = {}
                        if type(_explicit_start) is not bool or (
                            _explicit_start and action.upper() != "RESUME"
                        ):
                            raise BootstrapApplicationError(
                                "PAPER_APPLICATION_CONTROL_INVALID"
                            )
                        if _reviewed_start_guard is not None:
                            if action.upper() != "RESUME" or self._paper_application is not paper_application:
                                raise BootstrapApplicationError("PAPER_START_REVIEW_OWNER_CHANGED")
                            _reviewed_start_guard()
                            reviewed_options["_reviewed_start_guard"] = _reviewed_start_guard
                        if _explicit_start:
                            reviewed_options["_explicit_start"] = True
                        return dict(paper_application.control(
                            command_key, action.upper(),
                            **({"_expected_intervention_epoch": _expected_intervention_epoch}
                               if _expected_intervention_epoch is not None else {}),
                            **reviewed_options,
                        ))
                    except Exception as exc:
                        raise BootstrapApplicationError(
                            getattr(exc, "code", "PAPER_APPLICATION_CONTROL_FAILED")
                        ) from exc
        except PaperApplicationError as exc:
            raise BootstrapApplicationError(exc.code) from exc

    def emergency_stop_paper_application(
        self, *, command_key: object, reason: object,
        _close_generation: BootstrapCloseGeneration | None = None,
    ) -> dict[str, object]:
        """Latch the independent emergency stop before the normal STOP path."""
        self._require_restore_clear(allow_transfer_remediation=True)
        if type(command_key) is not str or not 1 <= len(command_key) <= 256:
            raise BootstrapApplicationError("PAPER_APPLICATION_COMMAND_KEY_INVALID")
        if (type(reason) is not str or not reason.strip() or len(reason) > 1024
                or any(ord(char) < 0x20 for char in reason)):
            raise BootstrapApplicationError("PAPER_EMERGENCY_STOP_REASON_INVALID")
        try:
            issued = require_issued_bootstrap_application(self)
            from aq_next.paper_application import require_issued_paper_application

            paper_application = require_issued_paper_application(issued.paper_application)
            scheduler = paper_application._scheduler
            emergency_key = "emergency-latch-" + hashlib.sha256(
                command_key.encode("utf-8")
            ).hexdigest()
            stop_key = "emergency-stop-control-" + hashlib.sha256(
                command_key.encode("utf-8")
            ).hexdigest()
            with paper_application.intervention_scope(
                "STOP", {"command_key": stop_key},
                _close_generation=_close_generation,
            ):
                scheduler.assert_emergency_stop(emergency_key, reason.strip())
                return self.control_paper_application(
                    command_key=stop_key,
                    action="STOP",
                    _close_generation=_close_generation,
                )
        except BootstrapApplicationError:
            raise
        except Exception as exc:
            code = getattr(exc, "code", None)
            raise BootstrapApplicationError(
                code if type(code) is str else "PAPER_EMERGENCY_STOP_FAILED"
            ) from exc

    def release_emergency_stop_paper_application(
        self, *, command_key: object,
    ) -> dict[str, object]:
        """Clear only the emergency latch through this issued Bootstrap control."""
        self._require_restore_clear()
        if type(command_key) is not str or not 1 <= len(command_key) <= 256:
            raise BootstrapApplicationError("PAPER_APPLICATION_COMMAND_KEY_INVALID")
        try:
            issued = require_issued_bootstrap_application(self)
            from aq_next.paper_application import require_issued_paper_application

            paper_application = require_issued_paper_application(issued.paper_application)
            ledger = paper_application._runtime.read_ledger()
            scheduler = paper_application._scheduler.status()
            if (type(ledger) is not dict or ledger.get("new_enabled") is not False
                    or type(scheduler) is not dict or scheduler.get("plan_state") != "STOPPED"):
                raise BootstrapApplicationError("PAPER_EMERGENCY_STOP_NOT_FULLY_APPLIED")
            result = paper_application._scheduler._release_emergency_stop_from_bootstrap(
                issued, command_key,
            )
            return dict(result)
        except BootstrapApplicationError:
            raise
        except Exception as exc:
            code = getattr(exc, "code", None)
            raise BootstrapApplicationError(
                code if type(code) is str else "PAPER_EMERGENCY_STOP_RELEASE_FAILED"
            ) from exc

    def recover_pending_durability_paper_application(
        self, *, command_key: object,
    ) -> dict[str, object]:
        """Finish a durability observation a crashed writer never completed.

        A writer commits the command first and observes its clock bound in a
        second transaction.  A process that died in between leaves the ledger
        with a persisted pending commit, a receipt still marked
        PENDING_DURABILITY_CHECK, and no observation row -- exactly the state
        neither recovery entry covered before: the ledger's own
        ``recover_pending_durability`` had no production caller, and
        ``abandon_pending_durability`` refuses a receipt that was never
        observed because it has no durable upper bound to record.

        This only performs the missing observation with the trusted clock.  It
        releases nothing on its own: an observation inside the deadline clears
        the pending commit, and one past the deadline records TIMING_UNCERTAIN
        and leaves the hard lock for the operator's explicit abandon decision.
        """
        self._require_restore_clear()
        if type(command_key) is not str or not 1 <= len(command_key) <= 256:
            raise BootstrapApplicationError("PAPER_APPLICATION_COMMAND_KEY_INVALID")
        try:
            issued = require_issued_bootstrap_application(self)
            from aq_next.paper_application import require_issued_paper_application

            paper_application = require_issued_paper_application(issued.paper_application)
            result = paper_application._runtime._ledger.recover_pending_durability()
            return {} if result is None else dict(result)
        except BootstrapApplicationError:
            raise
        except Exception as exc:
            code = getattr(exc, "code", None)
            raise BootstrapApplicationError(
                code if type(code) is str else "PAPER_PENDING_DURABILITY_RECOVERY_FAILED"
            ) from exc

    def abandon_pending_durability_paper_application(
        self, *, command_key: object, reason: object,
    ) -> dict[str, object]:
        """Give up one unverified pending commit and release the hard lock.

        Recovery alone never takes this decision: an unverified commit may or
        may not have survived, so an operator has to abandon it explicitly.
        This only rolls the economics back and clears the lock; the abandoned
        receipt stays in the audit history as a terminal record.
        """
        self._require_restore_clear()
        if type(command_key) is not str or not 1 <= len(command_key) <= 256:
            raise BootstrapApplicationError("PAPER_APPLICATION_COMMAND_KEY_INVALID")
        if type(reason) is not str or not 1 <= len(reason) <= 256:
            raise BootstrapApplicationError("PAPER_APPLICATION_REASON_INVALID")
        try:
            issued = require_issued_bootstrap_application(self)
            from aq_next.paper_application import require_issued_paper_application

            paper_application = require_issued_paper_application(issued.paper_application)
            result = paper_application._runtime._ledger.abandon_pending_durability(
                command_key, reason,
            )
            return dict(result)
        except BootstrapApplicationError:
            raise
        except Exception as exc:
            code = getattr(exc, "code", None)
            raise BootstrapApplicationError(
                code if type(code) is str else "PAPER_PENDING_DURABILITY_ABANDON_FAILED"
            ) from exc

    def credit_risk_controls(self, account: Mapping[str, Any]) -> dict[str, object]:
        """Project only monotonic credit risk controls for an isolated bootstrap ledger."""
        with self._lock, self._profile_lease.operation(), profile_initialization_lock(
            self._profile_dir
        ):
            self._require_open()
            self._assert_profile()
            verified = _validate_account_core(self._profile_dir)
            if (verified is None or verified.get("account", {}).get("account_type") != "PAPER_CREDIT"
                    or verified.get("account", {}).get("account_id") != account.get("account_id")
                    or verified.get("account", {}).get("version") != account.get("version")):
                raise BootstrapApplicationError("CREDIT_ACCOUNT_IDENTITY_CHANGED")
            return _credit_controls_projection(
                account,
                host_open=self._paper_application is not None,
                host_state_present=_credit_host_state_present(self._profile_dir),
            )

    def control_credit_risk(
        self,
        *,
        command_key: object,
        account_id: object,
        expected_version: object,
        action: str,
    ) -> dict[str, object]:
        """Persist a credit pause/stop only while the account is isolated from Paper runtime."""
        if action not in {"pause", "stop"}:
            raise BootstrapApplicationError("CREDIT_TRADING_NOT_CONNECTED")
        if type(command_key) is not str or not 1 <= len(command_key) <= 256:
            raise BootstrapApplicationError("IDEMPOTENCY_KEY_REQUIRED")
        if type(account_id) is not str or not account_id.strip() or len(account_id) > 256:
            raise BootstrapApplicationError("CREDIT_ACCOUNT_ID_INVALID")
        if type(expected_version) is not int or expected_version < 0:
            raise BootstrapApplicationError("CREDIT_LEDGER_VERSION_INVALID")

        with self._lock, self._profile_lease.operation(), profile_initialization_lock(
            self._profile_dir
        ):
            self._require_open()
            self._assert_profile()
            if self._paper_application is not None or _credit_host_state_present(self._profile_dir):
                raise BootstrapApplicationError("CREDIT_CONTROL_HOST_OR_SESSION_PRESENT")
            identity = _validate_account_core(self._profile_dir)
            if (identity is None or identity.get("account", {}).get("account_type") != "PAPER_CREDIT"
                    or identity.get("account", {}).get("account_id") != account_id):
                raise BootstrapApplicationError("CREDIT_ACCOUNT_IDENTITY_CHANGED")

            # _validate_account_core has already proven an existing ledger and
            # replayed its complete history. Constructing the store is safe only
            # after that proof; no provider, market or execution resource is built.
            # Ledger invokes this instance-exclusive callback immediately before
            # committing. It repeats the ownership and isolation fence while its
            # SQLite transaction still has the write lock.
            def before_commit(stage: str) -> None:
                if stage != "before_commit":
                    return
                self._require_open()
                self._assert_profile()
                if self._paper_application is not None or _credit_host_state_present(self._profile_dir):
                    raise BootstrapApplicationError("CREDIT_CONTROL_HOST_OR_SESSION_PRESENT")

            store = PaperLedgerStore(
                self._profile_dir / _CORE_STATE_PATHS[0],
                policies={}, calendars={}, fault=before_commit,
                profile_lease=self._profile_lease,
            )
            try:
                snapshot = store.snapshot()
                if (snapshot.get("account_type") != "PAPER_CREDIT"
                        or snapshot.get("account_id") != account_id):
                    raise BootstrapApplicationError("CREDIT_ACCOUNT_IDENTITY_CHANGED")
                # An old version is still sent to Ledger so an exact retry with
                # the same idempotency key can recover its original receipt.
                # New commands at stale versions fail in the Ledger transaction.
                if snapshot.get("version") == expected_version:
                    nested = snapshot.get("credit_short_state")
                    if (type(nested) is not dict
                            or nested.get("new_risk_enabled") is not True
                            or nested.get("paused") is not False):
                        raise BootstrapApplicationError("CREDIT_RISK_ALREADY_DISABLED")
                    if (snapshot.get("hard_lock") is True or snapshot.get("read_enabled") is not True
                            or snapshot.get("timing_pending")):
                        raise BootstrapApplicationError("CREDIT_ACCOUNT_RECOVERY_REQUIRED")

                with self._profile_lease.commit_operation():
                    self._require_open()
                    self._assert_profile()
                    if self._paper_application is not None or _credit_host_state_present(self._profile_dir):
                        raise BootstrapApplicationError("CREDIT_CONTROL_HOST_OR_SESSION_PRESENT")
                    try:
                        receipt = store.control(command_key, expected_version, action)
                    except LedgerError as exc:
                        raise BootstrapApplicationError(exc.code) from exc
                return {
                    "status": "APPLIED",
                    "action": "PAUSE_NEW_RISK" if action == "pause" else "STOP_NEW_RISK",
                    "account_id": account_id,
                    "ledger_version": receipt["version"],
                    "new_risk_enabled": False,
                    "paused": True,
                    "trading_connected": False,
                    "execution_authority": False,
                }
            except LedgerError as exc:
                raise BootstrapApplicationError(exc.code) from exc

    @staticmethod
    def _not_ready_result(
        steps: dict[str, object], reasons: list[str]
    ) -> dict[str, object]:
        """Build the fail-closed result shared by every early exit."""
        return {
            "status": "NOT_READY",
            "reasons": reasons,
            "steps": steps,
            "broker_capability": False,
            "live_capability": False,
        }

    @staticmethod
    def _step_status(result: object) -> str:
        """Return the stable ``status`` field of a step result as a plain str."""
        if isinstance(result, Mapping):
            status = result.get("status")
            if isinstance(status, str) and status:
                return status
        return "UNKNOWN"

    @staticmethod
    def _readiness_reasons(state: object) -> list[str]:
        if isinstance(state, Mapping):
            reasons = state.get("reasons")
            if isinstance(reasons, (list, tuple)):
                return [str(reason) for reason in reasons]
        return []

    @staticmethod
    def _is_safely_active(state: object) -> bool:
        """Recognise a fully active host without granting any new authority.

        This predicate is deliberately exact.  A missing or newly shaped
        field falls back to the ordinary guarded RESUME path, which remains
        the authority for PAUSED, STOPPED, recovery, and partially active
        states.
        """
        if not isinstance(state, Mapping):
            return False
        runtime = state.get("runtime")
        scheduler = state.get("scheduler")
        worker = state.get("scheduler_worker")
        personal = state.get("personal_research_admission")
        ledger = runtime.get("ledger") if isinstance(runtime, Mapping) else None
        personal_active = (
            isinstance(personal, Mapping) and isinstance(ledger, Mapping)
            and state.get("status") in {"READY", "NOT_READY"}
            and personal.get("schema") == "AQN-PERSONAL-RESEARCH-CONTROL/1"
            and personal.get("status") == "ADMISSIBLE" and personal.get("reason_codes") == []
            and personal.get("resume_candidate") is True and personal.get("requires_recheck") is True
            and personal.get("execution_authority") is False
            and personal.get("execution_mode") == "PER_TASK_VALIDATION"
            and type(personal.get("account_id")) is str and bool(personal["account_id"])
            and personal.get("account_id") == ledger.get("account_id")
            and type(personal.get("intervention_epoch")) is int
            and type(personal.get("ledger_version")) is int
            and personal.get("ledger_version") == ledger.get("version")
            and type(personal.get("configuration_digest")) is str
            and re.fullmatch(r"[0-9a-f]{64}", personal["configuration_digest"]) is not None
        )
        if (
            not (state.get("status") == "READY" and state.get("reasons") == [] or personal_active)
            or state.get("broker_capability") is not False
            or state.get("live_capability") is not False
            or not isinstance(runtime, Mapping)
            or not isinstance(scheduler, Mapping)
            or not isinstance(worker, Mapping)
        ):
            return False
        ledger = runtime.get("ledger")
        if (
            runtime.get("mode") != "PAPER"
            or runtime.get("ledger_capability") is not True
            or runtime.get("broker_capability") is not False
            or runtime.get("live_capability") is not False
            or not isinstance(ledger, Mapping)
        ):
            return False
        return (
            ledger.get("origin") == "PAPER_DEFAULT"
            and ledger.get("read_enabled") is True
            and ledger.get("new_enabled") is True
            and ledger.get("tail_enabled") is True
            and ledger.get("hard_lock") is False
            and ledger.get("timing_pending") == []
            and "pending_commit" not in ledger
            and "pending_changes" not in ledger
            and "execution_status" not in ledger
            and scheduler.get("plan_state") == "ACTIVE"
            and scheduler.get("process_state") == "RUNNING"
            and worker.get("enabled") is True
            and worker.get("running") is True
            and worker.get("last_error") is None
        )

    def _policy_binding_present(self) -> bool:
        """Return True only when the configured policy *and* calendar are bound.

        Used only to recognise an idempotent replay: a second bind after a
        later control advanced the ledger version re-records a receipt whose
        version differs, which the session store reports as a handle conflict.

        The predicate mirrors ``PaperApplication.bind_execution_policy``'s inner
        idempotency guard exactly: the policy manifest must equal the canonical
        manifest *and* the calendar must equal the configured days.  A merely
        present policy key with a non-canonical manifest or a missing calendar
        is not a completed binding, so it must never be reported as BOUND.
        """
        from aq_next.persistence.ledger import canonical

        application = self._paper_application
        spec = getattr(application, "spec", None)
        policy = getattr(spec, "policy", None)
        policy_id = getattr(policy, "policy_id", None)
        calendar_id = getattr(spec, "calendar_id", None)
        calendar_days = getattr(spec, "calendar_days", None)
        if not isinstance(policy_id, str) or not policy_id:
            return False
        if not isinstance(calendar_id, str) or not calendar_id:
            return False
        if calendar_days is None:
            return False
        try:
            expected_policy = canonical(policy.manifest())
        except Exception:
            return False
        expected_days = list(calendar_days)
        try:
            state = application.status()
        except Exception:
            return False
        runtime = state.get("runtime") if isinstance(state, Mapping) else None
        ledger = runtime.get("ledger") if isinstance(runtime, Mapping) else None
        if not isinstance(ledger, Mapping):
            return False
        policy_bindings = ledger.get("policy_bindings")
        calendar_bindings = ledger.get("calendar_bindings")
        if not isinstance(policy_bindings, Mapping) or not isinstance(calendar_bindings, Mapping):
            return False
        return (
            policy_bindings.get(policy_id) == expected_policy
            and calendar_bindings.get(calendar_id) == expected_days
        )

    def start_paper_application(
        self, *, command_key: object, active_only: bool = False,
        reviewed_identity: object = _UNREVIEWED_START,
    ) -> dict[str, object]:
        """One-click start of the automatic Paper host on this same account.

        Collapses the manual ``open -> bind -> resume`` chain into a single
        lease-bound call.  Each step reuses the existing guarded method, so
        every one of their preconditions and idempotency guarantees still
        apply; this method only sequences them and never touches the ledger or
        scheduler directly.  It is fail-closed: the host is only RESUMEd when
        it reports READY or its original personal owner admits research.
        Personal task execution still requires its own proof at submission;
        broker/live capability stay permanently False.

        A host that is opened but not READY is **retained**, and the result
        says so explicitly through ``open_host``.  Retention is the caller's
        contract, not an oversight: the front end's next step after
        ``NOT_READY`` is to refresh the workbench, and only a live host makes
        that refresh serve the real ``runtime`` block -- which is how the
        operator confirms ``new_enabled`` never flipped to True.  What is
        reported here is the *origin* of the retained host (``OPENED_NOW`` when
        this call created it, ``REUSED_EXISTING`` when it was already open), so
        a caller can always tell what it is now holding and why.
        """
        self._require_restore_clear()
        # Serialize composite Starts without holding the Bootstrap state lock
        # across a potentially long owner-authorized inference probe.  PAUSE
        # and STOP controls must still reach the bound PaperApplication.
        with self._start_lock, self._profile_lease.operation():
            with self._lock:
                self._require_open()
                self._assert_profile()
                self._require_current_daily_source_transition()
            if type(command_key) is not str or not command_key:
                raise BootstrapApplicationError("PAPER_APPLICATION_COMMAND_KEY_INVALID")
            if type(active_only) is not bool:
                raise BootstrapApplicationError("PAPER_APPLICATION_ACTIVE_ONLY_INVALID")
            review = None
            if reviewed_identity is not _UNREVIEWED_START:
                if active_only:
                    raise BootstrapApplicationError("PAPER_APPLICATION_REQUEST_INVALID")
                review = _reviewed_start_identity(command_key, reviewed_identity)
            elif command_key.startswith(_REVIEWED_START_PREFIX):
                raise BootstrapApplicationError("PAPER_START_REVIEW_REQUEST_INVALID")
            if active_only:
                return self._start_active_paper_application(command_key)

            # A reviewed Start request is a short-lived operator approval. If
            # this exact command already committed RESUME and the same live
            # host is now durably paused, do not reopen/reconcile it before
            # rejecting the cached request: those preparation checks may
            # record recovery observations even though no new activation is
            # allowed. A new click carries a new reviewed command key.
            if review is not None and self._paper_application is not None:
                application = self._paper_application
                try:
                    prior_resume = application._runtime._ledger.command_receipt(
                        f"{command_key}:resume",
                    )
                    if (prior_resume.get("status") == "COMMITTED"
                            and prior_resume.get("request", {}).get("payload") == {"action": "resume"}):
                        ledger = application._runtime.read_ledger()
                        if ledger.get("new_enabled") is False:
                            code = "PAPER_OPERATOR_INTERVENTION_PENDING"
                            steps = {
                                "open": {"status": "REUSED_EXISTING", "host_origin": "REUSED_EXISTING"},
                                "review": {"status": "FAILED", "error": code},
                                "resume": {"status": "FAILED", "error": code},
                            }
                            return self._not_ready_naming_host(False, steps, [code])
                except Exception as exc:
                    # A reviewed Start must not reconcile a host when the
                    # narrow replay fence cannot establish its durable state.
                    code = getattr(exc, "code", "PAPER_START_REPLAY_STATE_UNAVAILABLE")
                    if type(code) is not str or not re.fullmatch(r"[A-Z][A-Z0-9_]{0,95}", code):
                        code = "PAPER_START_REPLAY_STATE_UNAVAILABLE"
                    steps = {
                        "open": {"status": "REUSED_EXISTING", "host_origin": "REUSED_EXISTING"},
                        "resume": {"status": "FAILED", "error": code},
                    }
                    return self._not_ready_naming_host(False, steps, [code])

            steps: dict[str, object] = {}
            opened_now = False
            review_guard = None
            review_intervention_epoch = None
            review_intervention_gate = None

            def review_failed(exc):
                steps["review"] = {"status": "FAILED", "error": exc.code}
                if "open" in steps:
                    return self._not_ready_naming_host(opened_now, steps, [exc.code])
                return self._not_ready_result(steps, [exc.code])

            def review_checkpoint(*, verify_files=False, after_resume=False):
                if review_guard is not None:
                    try:
                        if verify_files:
                            self._assert_start_review_current(review, generation, lease_view)
                        review_guard()
                        if (not after_resume and not review_intervention_gate.observation_is_current(
                            review_intervention_epoch
                        )):
                            raise BootstrapApplicationError("PAPER_OPERATOR_INTERVENTION_PENDING")
                    except BootstrapApplicationError as exc:
                        return review_failed(exc)
                return None

            # Step 1: open the assembled host.  A fresh open never binds the
            # policy, so readiness is only meaningful after the bind step.
            # Original cooperative account writers share Bootstrap's lock.
            # Never retain it across a later readiness/model probe.
            with self._lock if review is not None else nullcontext():
                if review is not None:
                    generation = self._start_review_file_generation()
                    lease_view = self._profile_lease.observe_lifecycle()
                    try:
                        self._assert_start_review_current(review, generation, lease_view)
                        # A valid review is not a substitute for the actual
                        # App-owned Ledger and Scheduler commit checks.
                        if not self._reviewed_start_control_supported():
                            raise BootstrapApplicationError("PAPER_START_REVIEW_CONTROL_UNAVAILABLE")
                    except BootstrapApplicationError as exc:
                        return review_failed(exc)
                try:
                    opened = self.open_paper_application(
                        command_key=f"{command_key}:open",
                    )
                except BootstrapApplicationError as exc:
                    steps["open"] = {"status": "FAILED", "error": exc.code}
                    return self._not_ready_result(steps, [exc.code])
                opened_now = getattr(opened, "get", lambda *_: None)("host_origin") == "OPENED_NOW"
                steps["open"] = {
                    "status": self._step_status(opened),
                    "host_origin": "OPENED_NOW" if opened_now else "REUSED_EXISTING",
                }
                if review is not None:
                    try:
                        review_guard = self._make_reviewed_start_guard(review, generation, lease_view)
                    except BootstrapApplicationError as exc:
                        return review_failed(exc)
                    review_intervention_gate = self._paper_application._intervention_gate
                    review_intervention_epoch = review_intervention_gate.observation_epoch()
                    if type(review_intervention_epoch) is not int:
                        return review_failed(BootstrapApplicationError("PAPER_OPERATOR_INTERVENTION_PENDING"))
                    steps["review"] = {"status": "VERIFIED"}
                application = self._paper_application

            # Step 2: bind the configured PAPER_DEFAULT policy/calendar.  This
            # is what clears PAPER_POLICY_NOT_READY; a distinct derived key
            # keeps the bind idempotent per composite command.
            # A fresh browser key must not append another session CONTROL when
            # the canonical policy manifest and exact calendar days are
            # already bound.  _policy_binding_present first reads application
            # status, so session/ledger divergence still fails closed and is
            # sent through the original bind/recovery path below.
            if blocked := review_checkpoint():
                return blocked
            if self._policy_binding_present():
                steps["bind"] = {"status": "BOUND"}
            else:
                try:
                    bound = self.bind_execution_policy(
                        command_key=f"{command_key}:bind",
                        **({"_reviewed_start_guard": review_guard} if review_guard is not None else {}),
                    )
                    steps["bind"] = {"status": self._step_status(bound)}
                except BootstrapApplicationError as exc:
                    if blocked := review_checkpoint():
                        return blocked
                    # A replayed command can raise because an intervening
                    # control advanced the ledger version; an already-correct
                    # binding is a successful no-op, not a conflict.
                    if self._policy_binding_present():
                        steps["bind"] = {"status": "BOUND"}
                    else:
                        steps["bind"] = {"status": "FAILED", "error": exc.code}
                        return self._not_ready_naming_host(
                            opened_now, steps, [exc.code]
                        )

            # Repeated Start on a safely active host is read-only and does not
            # spend another model call.  This check precedes the explicit
            # readiness probe below.
            state = application.status()
            if blocked := review_checkpoint():
                return blocked
            scheduler = state.get("scheduler")
            if (isinstance(scheduler, Mapping)
                    and isinstance(scheduler.get("emergency_stop"), Mapping)):
                return self._not_ready_naming_host(
                    opened_now, steps, ["PAPER_EMERGENCY_STOP_ACTIVE"],
                )
            if self._is_safely_active(state):
                steps["resume"] = {"status": "ALREADY_ACTIVE"}
                return {
                    "status": "STARTED",
                    "reasons": [],
                    "steps": steps,
                    "broker_capability": False,
                    "live_capability": False,
                }

            # Opening the host and refreshing status bind resources without a
            # model request.  Only an explicit Start may use the existing
            # bounded, budgeted inference probe, and only when model readiness
            # is the sole remaining blocker.  Data/clock/policy failures do
            # not spend the user's model-call allowance.
            reasons = self._readiness_reasons(state)
            resume_intervention_epoch = None
            personal_admission = None
            if (getattr(getattr(application, "_spec", None), "account_configuration_schema", None)
                    == "AQN-PAPER-ACCOUNT-CONFIG/7" and application._uses_personal_research_tasks()):
                from aq_next.paper_application import PaperApplication, require_issued_paper_application

                issued = require_issued_paper_application(application)
                personal_admission = PaperApplication.personal_research_admission(issued)
                if blocked := review_checkpoint():
                    return blocked
                steps["personal_research_admission"] = personal_admission
                ledger = state.get("runtime", {}).get("ledger", {})
                if (personal_admission.get("status") != "ADMISSIBLE"
                        or personal_admission.get("resume_candidate") is not True
                        or personal_admission.get("account_id") != issued._spec.account_id
                        or personal_admission.get("configuration_digest") != issued._spec.account_configuration_digest
                        or personal_admission.get("ledger_version") != ledger.get("version")
                        or type(personal_admission.get("intervention_epoch")) is not int):
                    return self._not_ready_naming_host(opened_now, steps,
                        personal_admission.get("reason_codes") or ["PERSONAL_RESEARCH_NOT_ADMISSIBLE"])
                resume_intervention_epoch = personal_admission["intervention_epoch"]
            if getattr(getattr(application, "_spec", None), "account_configuration_schema", None) == "AQN-PAPER-ACCOUNT-CONFIG/6":
                if blocked := review_checkpoint():
                    return blocked
                intervention_gate = getattr(application, "_intervention_gate", None)
                observation_epoch = getattr(intervention_gate, "observation_epoch", None)
                before_epoch = observation_epoch() if callable(observation_epoch) else None
                resume_intervention_epoch = before_epoch
                try:
                    qualification = application.qualify_runtime(start_key=command_key)
                    if blocked := review_checkpoint(verify_files=True):
                        return blocked
                    steps["runtime_qualification"] = qualification
                    state = application.status()
                    reasons = self._readiness_reasons(state)
                except Exception as exc:
                    if blocked := review_checkpoint(verify_files=True):
                        return blocked
                    from aq_next.paper_runtime_qualification import PaperRuntimeQualificationReport

                    report = getattr(exc, "report", None)
                    detail = (report.as_dict() if type(report) is PaperRuntimeQualificationReport
                        else application._runtime_qualification_status())
                    steps["runtime_qualification"] = detail
                    codes = detail.get("reason_codes") if type(detail) is dict else None
                    return self._not_ready_naming_host(opened_now, steps,
                        list(codes) if type(codes) is list and codes else ["PAPER_RUNTIME_QUALIFICATION_REQUIRED"])
                after_epoch = observation_epoch() if callable(observation_epoch) else None
                if before_epoch is not None and after_epoch != before_epoch:
                    steps["runtime_qualification"] = {
                        **(steps.get("runtime_qualification", {})
                           if type(steps.get("runtime_qualification")) is dict else {}),
                        "operator_intervention": "PENDING",
                    }
                    return self._not_ready_naming_host(
                        opened_now, steps, ["PAPER_OPERATOR_INTERVENTION_PENDING"],
                    )
            # Config/6 readiness is owned by the five-role qualification
            # lifecycle above.  The older single-client readiness probe is
            # retained only for legacy Paper configurations and may never
            # substitute for a Config/6 TeamStore receipt.
            config6 = (
                getattr(getattr(application, "_spec", None),
                        "account_configuration_schema", None)
                == "AQN-PAPER-ACCOUNT-CONFIG/6"
            )
            if not config6 and personal_admission is None and state.get("status") != "READY" and reasons == ["MODEL_CAPABILITY_NOT_READY"]:
                if blocked := review_checkpoint():
                    return blocked
                try:
                    resources = self._paper_resources
                    if resources is None:
                        raise BootstrapApplicationError("PAPER_MODEL_READINESS_PROBE_UNAVAILABLE")
                    capability = resources.ensure_model_ready()
                    if blocked := review_checkpoint(verify_files=True):
                        return blocked
                    if review_guard is None:
                        application._publish_model_readiness(capability)
                    else:
                        with self._lock:
                            review_guard()
                            application._publish_model_readiness(capability)
                    steps["model_readiness"] = {"status": "READY"}
                    state = application.status()
                except Exception as exc:
                    if blocked := review_checkpoint(verify_files=True):
                        return blocked
                    code = getattr(exc, "code", None)
                    if type(code) is not str or not re.fullmatch(r"[A-Z][A-Z0-9_]{0,95}", code):
                        code = "PAPER_MODEL_INFERENCE_NOT_READY"
                    steps["model_readiness"] = {"status": "FAILED", "error": code}
                    return self._not_ready_naming_host(opened_now, steps, [code])

            # Binding and a research candidate grant no execution readiness.
            # The original public control repeats its relevant owner checks;
            # personal orders still require a separate exact task proof.
            if blocked := review_checkpoint():
                return blocked
            if state.get("status") != "READY" and personal_admission is None:
                reasons = self._readiness_reasons(state)
                # A CONFIG/7 account that is only missing research inputs may
                # still run the advisory five-role lane.  That lane admits no
                # trade task, creates no order and reads no execution
                # readiness, so it is safe to start it before the account is
                # qualified -- and starting it is what makes qualification
                # possible at all: the pump is the only thing that refreshes
                # the trusted clock, so waiting for READY here waits for work
                # this very line forbids and the account ages into
                # PAPER_TRUSTED_CLOCK_STALE forever.
                #
                # The admission stays a deny-list, not an allow-list: emergency
                # stop, a foreign profile lease, ledger or account-identity
                # damage and any code that is not shaped like a missing input
                # keep the original refusal one line below.  CONFIG/6 keeps
                # its qualification lifecycle above unchanged.
                advisory_reason_allowed = getattr(
                    application, "_advisory_reason_allowed", None)
                advisory_reasons = (
                    reasons
                    if (reasons and callable(advisory_reason_allowed)
                        and getattr(getattr(application, "_spec", None),
                                    "account_configuration_schema", None)
                        == "AQN-PAPER-ACCOUNT-CONFIG/7"
                        and all(advisory_reason_allowed(code) is True
                                for code in reasons))
                    else None
                )
                if advisory_reasons is None:
                    return self._not_ready_naming_host(opened_now, steps, reasons)
                steps["advisory_lane"] = {
                    "status": "ADMITTED", "reasons": advisory_reasons,
                }

            # The host may have become active while its capability was being
            # published. Preserve idempotency before appending another RESUME.
            if self._is_safely_active(state):
                steps["resume"] = {"status": "ALREADY_ACTIVE"}
                return {
                    "status": "STARTED",
                    "reasons": [],
                    "steps": steps,
                    "broker_capability": False,
                    "live_capability": False,
                }

            # Step 3: resume new commitments only after the gate passes.
            try:
                if resume_intervention_epoch is None:
                    gate = getattr(application, "_intervention_gate", None)
                    observe_epoch = getattr(gate, "observation_epoch", None)
                    resume_intervention_epoch = (
                        observe_epoch() if callable(observe_epoch) else None
                    )
                    if type(resume_intervention_epoch) is not int:
                        return self._not_ready_naming_host(
                            opened_now, steps, ["PAPER_OPERATOR_INTERVENTION_PENDING"],
                        )
                resume_options = (
                    {"_expected_intervention_epoch": resume_intervention_epoch}
                    if resume_intervention_epoch is not None else {}
                )
                if review_guard is not None:
                    resume_options["_reviewed_start_guard"] = review_guard
                    resume_options["_expected_intervention_epoch"] = review_intervention_epoch
                resumed = self.control_paper_application(
                    command_key=f"{command_key}:resume", action="RESUME",
                    _explicit_start=True,
                    **resume_options,
                )
            except BootstrapApplicationError as exc:
                steps["resume"] = {"status": "FAILED", "error": exc.code}
                return self._not_ready_naming_host(opened_now, steps, [exc.code])
            steps["resume"] = {
                "status": "ALREADY_ACTIVE"
                if resumed.get("workers_started") is True else "ACTIVE",
            }
            if blocked := review_checkpoint(after_resume=True):
                return blocked

            return {
                "status": "STARTED",
                "reasons": [],
                "steps": steps,
                **({"execution_mode": "PER_TASK_VALIDATION", "runtime_readiness": state.get("status")}
                   if personal_admission is not None else {}),
                "broker_capability": False,
                "live_capability": False,
            }

    @staticmethod
    def _is_active_for_readiness_probe(state: object) -> bool:
        """Require an already-active, safe Paper plan before a deferred probe."""
        if not isinstance(state, Mapping):
            return False
        status = state.get("status")
        reasons = state.get("reasons")
        if not (
            (status == "READY" and reasons == [])
            or (status == "NOT_READY" and reasons == ["MODEL_CAPABILITY_NOT_READY"])
        ):
            return False
        runtime = state.get("runtime")
        scheduler = state.get("scheduler")
        worker = state.get("scheduler_worker")
        ledger = runtime.get("ledger") if isinstance(runtime, Mapping) else None
        return bool(
            isinstance(runtime, Mapping)
            and isinstance(scheduler, Mapping)
            and isinstance(worker, Mapping)
            and isinstance(ledger, Mapping)
            and state.get("broker_capability") is False
            and state.get("live_capability") is False
            and runtime.get("mode") == "PAPER"
            and runtime.get("ledger_capability") is True
            and runtime.get("broker_capability") is False
            and runtime.get("live_capability") is False
            and scheduler.get("plan_state") == "ACTIVE"
            and scheduler.get("process_state") == "RUNNING"
            and worker.get("enabled") is True
            and worker.get("running") is True
            and worker.get("last_error") is None
            and ledger.get("origin") == "PAPER_DEFAULT"
            and ledger.get("read_enabled") is True
            and ledger.get("new_enabled") is True
            and ledger.get("tail_enabled") is True
            and ledger.get("hard_lock") is False
            and ledger.get("timing_pending") == []
            and "pending_commit" not in ledger
            and "pending_changes" not in ledger
            and "execution_status" not in ledger
        )

    def _start_active_paper_application(self, command_key: str) -> dict[str, object]:
        """Probe readiness for an already-active account without binding or resuming it."""
        steps: dict[str, object] = {}
        application = self._paper_application

        def failed(code: str) -> dict[str, object]:
            steps["model_readiness"] = {"status": "FAILED", "error": code}
            result = self._not_ready_result(steps, [code])
            result["active_only"] = True
            return result

        if application is None:
            return failed("PAPER_APPLICATION_REQUIRED")
        gate = getattr(application, "_intervention_gate", None)
        observation_epoch = getattr(gate, "observation_epoch", None)
        observation_is_current = getattr(gate, "observation_is_current", None)
        if not callable(observation_epoch) or not callable(observation_is_current):
            return failed("PAPER_INTERVENTION_GATE_UNAVAILABLE")
        epoch = observation_epoch()
        if type(epoch) is not int:
            return failed("PAPER_OPERATOR_INTERVENTION_PENDING")

        state = application.status()
        scheduler = state.get("scheduler")
        if (isinstance(scheduler, Mapping)
                and isinstance(scheduler.get("emergency_stop"), Mapping)):
            return failed("PAPER_EMERGENCY_STOP_ACTIVE")
        if not (self._is_active_for_readiness_probe(state) or self._is_safely_active(state)):
            return failed("PAPER_APPLICATION_NOT_SAFELY_ACTIVE")
        ledger = state["runtime"]["ledger"]
        setup = self.account_setup()
        account = setup.get("account") if isinstance(setup, Mapping) else None
        if (
            not isinstance(setup, Mapping)
            or
            setup.get("status") != "INITIALIZED"
            or not isinstance(account, Mapping)
            or account.get("account_id") != ledger.get("account_id")
            or account.get("initial_cash") != ledger.get("initial_cash")
        ):
            return failed("PAPER_ACCOUNT_IDENTITY_CHANGED")
        if not self._policy_binding_present():
            return failed("PAPER_POLICY_CALENDAR_BINDING_NOT_VERIFIED")
        if not observation_is_current(epoch):
            return failed("PAPER_START_SUPERSEDED_BY_OPERATOR")

        personal = state.get("personal_research_admission")
        if state.get("status") == "READY" or self._is_safely_active(state):
            if isinstance(personal, Mapping) and personal.get("status") == "ADMISSIBLE":
                steps["personal_research_admission"] = dict(personal)
            else:
                steps["model_readiness"] = {"status": "ALREADY_READY"}
            if not observation_is_current(epoch):
                return failed("PAPER_START_SUPERSEDED_BY_OPERATOR")
            return {
                "status": "STARTED",
                "reasons": [],
                "steps": steps,
                "active_only": True,
                "broker_capability": False,
                "live_capability": False,
            }

        resources = self._paper_resources
        if resources is None:
            return failed("PAPER_MODEL_READINESS_PROBE_UNAVAILABLE")
        try:
            capability = resources.ensure_model_ready()
        except Exception as exc:
            code = getattr(exc, "code", None)
            if type(code) is not str or not re.fullmatch(r"[A-Z][A-Z0-9_]{0,95}", code):
                code = "PAPER_MODEL_INFERENCE_NOT_READY"
            return failed(code)

        # Operator routes announce their intervention before waiting for this
        # bootstrap lock. A queued PAUSE/STOP therefore invalidates this
        # observation even though its durable control has not run yet.
        state = application.status()
        ledger = (
            state.get("runtime", {}).get("ledger")
            if isinstance(state, Mapping)
            and isinstance(state.get("runtime"), Mapping)
            else None
        )
        setup = self.account_setup()
        account = setup.get("account") if isinstance(setup, Mapping) else None
        if (
            not observation_is_current(epoch)
            or not self._is_active_for_readiness_probe(state)
            or not isinstance(setup, Mapping)
            or setup.get("status") != "INITIALIZED"
            or not isinstance(account, Mapping)
            or not isinstance(ledger, Mapping)
            or account.get("account_id") != ledger.get("account_id")
            or account.get("initial_cash") != ledger.get("initial_cash")
            or not self._policy_binding_present()
        ):
            return failed("PAPER_START_SUPERSEDED_BY_OPERATOR")
        try:
            application._publish_model_readiness(capability)
        except Exception as exc:
            code = getattr(exc, "code", None)
            if type(code) is not str or not re.fullmatch(r"[A-Z][A-Z0-9_]{0,95}", code):
                code = "PAPER_MODEL_READINESS_PUBLISH_FAILED"
            return failed(code)

        steps["model_readiness"] = {"status": "READY"}
        state = application.status()
        if not observation_is_current(epoch):
            return failed("PAPER_START_SUPERSEDED_BY_OPERATOR")
        if not self._is_safely_active(state):
            return failed("PAPER_APPLICATION_READINESS_CHANGED")
        return {
            "status": "STARTED",
            "reasons": [],
            "steps": steps,
            "active_only": True,
            "broker_capability": False,
            "live_capability": False,
        }

    def _not_ready_naming_host(
        self, opened_now: bool, steps: dict[str, object], reasons: list[str]
    ) -> dict[str, object]:
        """Return the not-ready result, *naming* the host this call left open.

        A host with insufficient runtime readiness is deliberately **retained**,
        not torn down.  That is the existing product contract, and it is load
        bearing: the caller's next action after ``NOT_READY`` is to refresh the
        workbench, and ``BootstrapWorkbench.status`` serves the host-backed view
        (with the real ``runtime`` block the operator inspects to see that
        ``new_enabled`` stayed False) only while ``paper_application`` is set.
        Closing it here would silently downgrade that refresh to the
        setup-stage view and hide the ledger the caller is checking.

        What the earlier code got wrong was not retention but *silence*: the
        result reported ``NOT_READY`` with no indication that a live host was
        now held.  This method fixes exactly that -- the result states whether
        the host was created by this call (``OPENED_NOW``) and therefore is
        this call's to account for, or was already open beforehand
        (``REUSED_EXISTING``) and belongs to the caller.  Retention stays
        explicit and diagnosable instead of implicit.
        """
        result = self._not_ready_result(steps, reasons)
        result["open_host"] = {
            "origin": "OPENED_NOW" if opened_now else "REUSED_EXISTING",
            "retained": True,
            "reason": "HOST_RETAINED_FOR_STATUS_INSPECTION",
        }
        return result

    def close(self) -> None:
        from aq_next.sandbox_analytics import close_profile_risk_scans

        try:
            with self._close_admission.legacy_close(), self._profile_cut_authority_lock:
                with self._lock:
                    if self._closed:
                        return
                    app = self._paper_application
                    resources = self._paper_resources
                if not self._drain_profile_dispatch(15.0):
                    raise RuntimeError("AGENT_TASK_DISPATCH_SHUTDOWN_BUSY")
                if not close_profile_risk_scans(self._profile_dir, 15.0):
                    raise RuntimeError("RISK_SCAN_SHUTDOWN_BUSY")
                if app is not None:
                    app.close()
                elif resources is not None:
                    resources.close()
                elif self._partial_resource_close_cursor is not None:
                    self._partial_resource_close_cursor.close_all_compat()
                with self._lock:
                    self._paper_application = None
                    self._paper_resources = None
                    self._partial_resource_close_cursor = None
                    self._close_workbench = None
                    self._config6_operations.clear()
                    self._config6_expired_command_keys.clear()
                    self._config6_references.clear()
                    self._config6_configure_replays.clear()
                    self._config6_model_route_store = None
                    self._config6_calendar_producer = None
                    self._config6_budget_store = None
                    self._closed = True
                    with _REGISTRY_LOCK:
                        reference = _ISSUED_APPLICATIONS.get(id(self))
                        if reference is not None and reference() is self:
                            _ISSUED_APPLICATIONS.pop(id(self), None)
        except PaperCloseError as exc:
            raise BootstrapApplicationError(exc.code) from exc


def _saved_role_blocker(routes, role_id, model_name):
    """Reject a missing or mismatched role binding before opening stored credentials.

    The destination may be a local runtime or a vendor cloud API: both are
    user-configured, and the route digests below still bind the exact one.
    """
    if type(routes) is not list:
        return "ROLE_ROUTE_BINDING_MISMATCH"
    primary = next((row.get("primary") for row in routes
                    if isinstance(row, Mapping) and row.get("role_id") == role_id), None)
    if not isinstance(primary, Mapping) or primary.get("requested_model_id") != model_name:
        return "ROLE_ROUTE_BINDING_MISMATCH"
    if primary.get("deployment") not in {"USER_CONFIGURED_LOCAL", "USER_CONFIGURED_REMOTE"}:
        return "ROLE_ROUTE_BINDING_MISMATCH"
    return None


def _paused_chat_guard(application, host, configuration_digest):
    from aq_next.strategy_workspace import StrategyWorkspaceError
    epoch = host._intervention_gate.observation_epoch() if host is not None else None

    def check_paused_host():
        if application.paper_application is not host:
            raise StrategyWorkspaceError("PAPER_TEAM_NOTE_SCOPE_CHANGED")
        if host is not None and (
            type(epoch) is not int or not host._intervention_gate.observation_is_current(epoch)
            or host._spec.account_configuration_digest != configuration_digest
            or host._scheduler.status().get("plan_state") not in {"PAUSED", "STOPPED"}
            or host._auto_tick or host._closing or host._closed
        ):
            raise StrategyWorkspaceError("PAPER_TEAM_NOTE_PAUSED_HOST_REQUIRED")

    return check_paused_host


def _team_note_question(spec, material, dependencies):
    prior = "\n".join(f'{row["role"]}: {row["answer"][:320]}' for row in dependencies)
    return (
        f"{spec.label}：{spec.responsibility}。范围：{', '.join(spec.evidence_kinds)}。"
        "用两句短话交接：结论及资料编号；反证或缺失。总共不超过80个汉字。"
        "不重复题目、不推断缺失事实、不产生交易意图。上游意见不是独立来源。"
        f"\n用户资料：{material}\n上游意见：{prior or '无'}"
    )


class BootstrapWorkbench:
    def runtime_activity(self):
        application = self.application.paper_application
        if application is None:
            return {"schema": "AQN-RUNTIME-ACTIVITY/1", "application_open": False, "worker_running": False, "execution_authority": False}
        return {**application.activity_status(), "application_open": True}

    """Lease-bound Bootstrap routes for status, account review, and admitted commands."""

    def __init__(self, application: BootstrapApplication, *, _token: object) -> None:
        if _token is not _WORKBENCH_TOKEN:
            raise BootstrapApplicationError("PAPER_BOOTSTRAP_WORKBENCH_FACTORY_REQUIRED")
        self.application = require_issued_bootstrap_application(application)
        self.root = application.profile_dir
        self._delegated_workbench = None
        self._preset_workbench = None
        self._workbench_lock = RLock()
        self._first_model_setup_lock = Lock()
        self._close_admission = application._close_admission
        self._user_uat_lock = RLock()
        self._user_uat_candidate_context: dict[str, Any] | None = None
        self._user_uat_tokens: OrderedDict[str, dict[str, Any]] = OrderedDict()
        self._user_uat_final_tokens: OrderedDict[str, dict[str, Any]] = OrderedDict()
        self._user_uat_review_snapshots: OrderedDict[str, dict[str, Any]] = OrderedDict()

    def _workbench_for_current_state(self):
        """Reuse one Workbench for the current lease-bound Paper state."""
        from aq_next.workbench import Workbench

        application = require_issued_bootstrap_application(self.application)
        with self._workbench_lock:
            if application.paper_application is not None:
                if (self._delegated_workbench is None
                        or self._delegated_workbench.application is not application.paper_application):
                    self._delegated_workbench = Workbench(
                        application.profile_dir,
                        application=application.paper_application,
                        profile_lease=application._profile_lease,
                        model_settings_store=application._config6_settings_store(),
                        _close_admission=self._close_admission,
                    )
                    if self._preset_workbench is not None:
                        # A CustomHTTP preview token is process-local and
                        # ProfileLease-bound. Keep its issuing service when
                        # the bootstrap switches to its Paper Workbench.
                        self._delegated_workbench._custom_http_service = (
                            self._preset_workbench._custom_http_service
                        )
                return self._delegated_workbench
            if self._preset_workbench is None:
                self._preset_workbench = Workbench(
                    application.profile_dir,
                    profile_lease=application._profile_lease,
                    model_settings_store=application._config6_settings_store(),
                    _close_admission=self._close_admission,
                )
            return self._preset_workbench

    def status(self) -> dict[str, object]:
        generation, _deadline = self._close_admission.current_capabilities()
        if generation is not None:
            return self.application.close_attempt_status(close_id=generation.close_id).as_dict()
        application = require_issued_bootstrap_application(self.application)
        with application._profile_lease.operation():
            application._require_open()
            application._assert_profile()
            return self._status_admitted()

    def _first_model_setup_status(self, *, marker_status, configuration, assembly):
        status = "NOT_REQUIRED"
        if marker_status == "ABSENT":
            try:
                status = self.application._config6_settings_store().first_model_setup_status()
                if status == "NOT_REQUIRED" and getattr(self.application, "_first_model_setup_unverified", False):
                    status = "UNVERIFIED"
            except (OSError, ValueError, ProfileLeaseError):
                status = "UNVERIFIED"
            if status == "REQUIRED":
                if configuration.get("status") != "UNCONFIGURED" or assembly.get("status") != "NOT_ASSEMBLED":
                    status = "NOT_REQUIRED"
                elif self._first_model_setup_lock.locked():
                    status = "IN_PROGRESS"
        return {"status": status, "required": status == "REQUIRED"}

    def _local_sandbox_status(self, account_setup):
        from aq_next.local_sandbox_paper import LocalSandboxError, LocalSandboxStore
        from aq_next.sandbox_multi_agent import SandboxMultiAgentStore, is_autopilot_worker_running

        account = account_setup.get("account") if isinstance(account_setup, Mapping) else None
        account_id = account.get("account_id") if isinstance(account, Mapping) else None
        initial_cash = account.get("initial_cash") if isinstance(account, Mapping) else None
        try:
            store = LocalSandboxStore(
                self.application.profile_dir, account_id, default_initial_cash=initial_cash,
            )
            store.auto_roll_day()
            snap = store.status()
            team_store = SandboxMultiAgentStore(self.application.profile_dir, store.account_id)
            worker_running = is_autopilot_worker_running(self.application.profile_dir, store.account_id)
            if snap.get("enabled") and snap.get("active") and not worker_running:
                ts = team_store.status(worker_running=False)
                if (snap["pending_order_count"] or ts["autopilot"]["enabled"]
                        or any(task["status"] == "ACTIVE" for task in ts["scheduled_tasks"])):
                    worker_running = self._workbench_for_current_state()._sync_local_sandbox_autopilot(store, team_store)
            snap["multi_agent"] = team_store.status(worker_running=worker_running)
            if snap["enabled"]:
                from aq_next.persistence.display_preferences import DisplayPreferences

                snap["chart_watchlist_names"] = team_store.chart_watchlist_names(
                    DisplayPreferences(self.application._profile_lease), snap["multi_agent"]["watchlist_items"],
                )
            return snap
        except LocalSandboxError as exc:
            if exc.code == "SANDBOX_LEDGER_RECOVERY_REQUIRED":
                return {"status": "RECOVERY_REQUIRED", "enabled": False, "active": False,
                        "error": exc.code, "message": str(exc), "broker_enabled": False, "live_enabled": False}
            raise
        except Exception:
            return None

    def _test_and_save_first_model_setup(self, payload):
        from dataclasses import replace
        from urllib.parse import urlsplit
        from urllib.request import ProxyHandler, build_opener

        from aq_next.persistence.path_guard import PathGuardError
        from aq_next.providers.chat_connection_snapshot import check_key, record_check
        from aq_next.providers.configured_model import ConfiguredModelError, validate_user_endpoint
        from aq_next.providers.openai_compatible import (
            ConnectionStatus, LLMProviderConfig, OpenAICompatibleProvider,
            _RejectRedirects, provider_type_for_protocol,
        )
        from aq_next.providers.personal_home_chat import saved_chat_configuration_blocker
        from aq_next.providers.secret_store import SecretStorageError

        invalid = "FIRST_MODEL_SETUP_REQUEST_INVALID"
        if (type(payload) is not dict or set(payload) not in (
                {"command_key", "config"}, {"command_key", "config", "allow_sandbox_context"})
                or type(payload.get("allow_sandbox_context", False)) is not bool):
            raise ValueError(invalid)
        command_key, raw = payload["command_key"], payload["config"]
        required = {"deployment", "protocol", "base_url", "model"}
        optional = {"api_key", "display_name"}
        if (type(command_key) is not str or not command_key.strip()
                or len(command_key) > 128 or type(raw) is not dict
                or not required <= set(raw) <= required | optional
                or any(type(value) is not str or len(value) > 4096 for value in raw.values())):
            raise ValueError(invalid)
        model, api_key = raw["model"], raw.get("api_key", "")
        if (not model or len(model) > 512 or model.strip() != model
                or len(raw["base_url"]) > 512 or len(api_key) > 1024
                or (api_key and not api_key.strip())
                or len(raw.get("display_name", "")) > 128
                or any(ord(char) < 32 or ord(char) == 127 for value in raw.values() for char in value)):
            raise ValueError(invalid)
        try:
            config = LLMProviderConfig(
                provider_type=provider_type_for_protocol(raw["protocol"]) or "openai-compatible",
                protocol=raw["protocol"], base_url=raw["base_url"], deployment=raw["deployment"],
                quick_model=model, deep_model=model, display_name=raw.get("display_name", ""),
                enabled=True,
            )
            validate_user_endpoint(config)
            parsed = urlsplit(config.base_url)
            if config.base_url.strip() != config.base_url or parsed.port == 0:
                raise ValueError(invalid)
        except ConfiguredModelError as exc:
            raise ValueError("FIRST_MODEL_SETUP_" + exc.code) from exc
        except (ValueError, TypeError, KeyError) as exc:
            raise ValueError(invalid) from exc
        remote = config.deployment == "USER_CONFIGURED_REMOTE"
        if payload.get("allow_sandbox_context") and not remote:
            raise ValueError(invalid)
        if remote and not api_key.strip():
            raise ValueError("FIRST_MODEL_SETUP_KEY_REQUIRED")
        blocker = saved_chat_configuration_blocker(config, allow_remote=remote)
        if blocker is not None:
            raise ValueError("FIRST_MODEL_SETUP_" + blocker)

        app = self.application
        lease = app._profile_lease
        grant_notice = None
        if not self._first_model_setup_lock.acquire(blocking=False):
            raise ValueError("FIRST_MODEL_SETUP_IN_PROGRESS")
        try:
            with app._lock, lease.operation():
                app._require_open()
                app._assert_profile()
                app._require_restore_clear()
                lifecycle = lease.observe_lifecycle()
                store = app._config6_settings_store()
                config = store.merged_config({
                    "provider_type": config.provider_type, "protocol": config.protocol,
                    "base_url": config.base_url, "deployment": config.deployment,
                    "quick_model": model, "deep_model": model, "display_name": config.display_name,
                    "enabled": True,
                })
                saved = store.replay_first_model_setup(command_key, config, api_key)
                if not saved:
                    self._require_first_model_setup_account()

            if not saved:
                opener = None if remote else build_opener(ProxyHandler({}), _RejectRedirects()).open
                started_at = datetime.now(timezone.utc).isoformat()
                observed_detail = {}
                try:
                    connection = OpenAICompatibleProvider(
                        replace(config, timeout=5.0, max_retries=0), api_key, opener=opener,
                    ).test_connection(model=model, observe_model=observed_detail.update)
                except (OSError, ValueError, RuntimeError) as exc:
                    raise ValueError("FIRST_MODEL_SETUP_CONNECTION_UNAVAILABLE") from exc
                if connection.status != ConnectionStatus.CONNECTED:
                    raise ValueError("FIRST_MODEL_SETUP_CONNECTION_" + connection.status.value)
                if connection.model != model:
                    raise ValueError("FIRST_MODEL_SETUP_CONNECTION_MODEL_NOT_FOUND")
                with app._lock, lease.commit_operation():
                    app._require_open()
                    app._assert_profile()
                    app._require_restore_clear()
                    lease.revalidate_lifecycle(lifecycle)
                    self._require_first_model_setup_account()
                    store.save_first_model_setup(command_key, config, api_key)
                    if payload.get("allow_sandbox_context"):
                        from aq_next.local_sandbox_paper import LocalSandboxError
                        from aq_next.providers.personal_home_chat import _config_connection_id
                        from aq_next.sandbox_multi_agent import SandboxMultiAgentStore

                        account = self._workbench_for_current_state()._local_sandbox_store().account_id
                        team = SandboxMultiAgentStore(app.profile_dir, account)
                        try:
                            team.sandbox_cloud_permissions(store, {
                                "enabled": True, "service_id": "default", "model": model,
                                "connection_id": _config_connection_id(config),
                            })
                        except (LocalSandboxError, OSError, SecretStorageError) as exc:
                            code = exc.code if isinstance(exc, LocalSandboxError) else "SANDBOX_GRANT_STORAGE_UNAVAILABLE"
                            grant_notice = f"模型连接已保存，沙盒授权未完成（{code}）。请到「设置 → 模型与连接」重新保存授权。"
                # Bind this directory observation to the saved settings. The
                # cache writer is best-effort and does not authorize inference.
                record_check(store, check_key("default", config, api_key, model),
                             connection.status, observed_detail, started_at)
        except (OSError, PathGuardError, ProfileLeaseError, SecretStorageError) as exc:
            raise ValueError("FIRST_MODEL_SETUP_STORAGE_UNAVAILABLE") from exc
        finally:
            self._first_model_setup_lock.release()
        default = {"service_id": "default", "model": model}
        return {
            "status": "SAVED",
            "first_model_setup": {"status": "CONFIGURED", "required": False},
            "connection_test": {"status": "CONNECTED", "model": model},
            **({"sandbox_authorization_notice": grant_notice} if grant_notice else {}),
            "defaults": {"personal_chat": default, "read_only_research": default.copy()},
        }

    def _require_first_model_setup_account(self):
        app = self.application
        if (app.paper_application is not None
                or app.account_configuration().get("status") != "UNCONFIGURED"
                or app.account_assembly().get("status") != "NOT_ASSEMBLED"):
            raise ValueError("FIRST_MODEL_SETUP_NOT_REQUIRED")

    def _status_admitted(self) -> dict[str, object]:
        marker_status = self.application.restore_marker_status()
        if marker_status == "COMPLETED":
            if _restore_completion_projection(
                self.application._restore_completion_result,
            ) is None:
                return _restore_blocked_status("INVALID")
        elif marker_status != "ABSENT":
            return _restore_blocked_status(marker_status)
        try:
            self.application._require_transfer_execution()
        except BootstrapApplicationError as exc:
            return _transfer_blocked_status(exc.code)
        review_generation = self.application._start_review_file_generation() if marker_status == "ABSENT" else None
        paper_owner = self.application.paper_application
        if paper_owner is not None:
            state = self._workbench_for_current_state().status()
            account_setup = self.application.account_setup()
            try:
                account_configuration = self.application.account_configuration()
            except BootstrapApplicationError as exc:
                if exc.code != "ACCOUNT_CONFIG_DIGEST_MISMATCH":
                    raise
                # The active Paper host keeps the runtime's captured policy
                # and risk fences. Only this UI projection uses a fresh
                # read-only diagnosis; it never repairs or reassembles the
                # opened account.
                account_configuration = diagnose_account_configuration(
                    self.application.profile_dir
                )
                if (
                    account_configuration.get("status") == "REJECTED"
                    and account_configuration.get("reason") == exc.code
                ):
                    account_configuration = {
                        **account_configuration,
                        "status": "STALE_DIGEST_REQUIRES_RECONFIGURE",
                        "configuration": None,
                    }
            try:
                account_assembly = self.application.account_assembly()
            except BootstrapApplicationError as exc:
                if exc.code == "ACCOUNT_ASSEMBLY_CONFIG_LEGACY":
                    account_assembly = {
                        "status": "BLOCKED_BY_LEGACY_CONFIG",
                        "reason": exc.code,
                    }
                elif exc.code in {
                    "ACCOUNT_ASSEMBLY_CONFIG_SUPERSEDED",
                    "ACCOUNT_ASSEMBLY_RECEIPT_STALE",
                }:
                    account_assembly = {
                        "status": "NEEDS_REASSEMBLY",
                        "reason": exc.code,
                    }
                else:
                    raise
            state.update(
                {
                    "account_setup": account_setup,
                    "account_configuration": account_configuration,
                    "account_assembly": account_assembly,
                    "trading_calendar": self.application.trading_calendar_status(),
                    **self.application._start_review_projection(
                        review_generation, paper_owner, account_setup, account_configuration, account_assembly,
                    ),
                }
            )
            ledger_state = state.get("runtime", {}).get("ledger", {})
            scheduler_state = state.get("scheduler", {})
            worker_state = state.get("scheduler_worker", {})
            policy_calendar_bound = self.application._policy_binding_present()
            host_prepared = (
                ledger_state.get("new_enabled") is False
                and scheduler_state.get("plan_state") == "PAUSED"
                and policy_calendar_bound
            )
            state["paper_preparation"] = {
                "status": (
                    "PREPARED" if state.get("application", {}).get("status") == "READY"
                    else "PREPARED_NOT_READY" if host_prepared else "NOT_PREPARED"
                ),
                "policy_calendar_bound": policy_calendar_bound,
                "workers_started": bool(
                    worker_state.get("enabled") or worker_state.get("running")
                ),
                "new_orders_enabled": ledger_state.get("new_enabled") is True,
            }
            # The order ticket must state its own trading window before the
            # operator submits.  Read it from the bound policy, which is the
            # same object the coordinator refuses against.
            state["execution_timing"] = execution_timing_envelope(
                self.application.paper_application.spec.policy
            )
            state["first_model_setup"] = self._first_model_setup_status(
                marker_status=marker_status, configuration=account_configuration, assembly=account_assembly,
            )
            state["local_sandbox"] = self._local_sandbox_status(account_setup)
            try:
                state["assembled_runtime"] = inspect_assembled_runtime_gaps(self.application.profile_dir)
            except Exception:
                state["assembled_runtime"] = None
            return state
        application = require_issued_bootstrap_application(self.application).status()
        account_setup = self.application.account_setup()
        credit_account = (
            type(account_setup.get("account")) is dict
            and account_setup["account"].get("account_type") == "PAPER_CREDIT"
        )
        # A configuration or assembly that predates the current schema must be
        # *reported*, not thrown.  This endpoint is how an operator sees that an
        # upgrade is needed and how the upgrade is reached; failing here would
        # hide the account behind an error the UI cannot act on.
        try:
            account_configuration = self.application.account_configuration()
        except BootstrapApplicationError as exc:
            if credit_account and exc.code == "CREDIT_CONFIGURATION_NOT_CONNECTED":
                account_configuration = {
                    "status": "NOT_CONNECTED",
                    "reason": exc.code,
                    "configuration": None,
                }
            elif exc.code == "ACCOUNT_CONFIG_SCHEMA_UNSUPPORTED":
                account_configuration = {
                    "status": "LEGACY_SCHEMA_REQUIRES_UPGRADE",
                    "reason": exc.code,
                    "configuration": None,
                }
            elif exc.code == "ACCOUNT_CONFIG_POLICY_SUPERSEDED":
                # The fee-schedule correction moved the policy identity, so a
                # configuration written before it no longer matches the digest
                # this code produces.  Reported, not thrown: the account is
                # intact and re-assembly is the next step.
                account_configuration = {
                    "status": "POLICY_BINDING_SUPERSEDED",
                    "reason": exc.code,
                    "configuration": None,
                }
            elif exc.code == "ACCOUNT_CONFIG_DIGEST_MISMATCH":
                # UAT-P2: a digest the current code can no longer reproduce
                # (most often a calendar horizon that rolled over since the
                # configuration was saved) is staleness, not damage.  The
                # account identity is already verified; report the state so
                # the operator reaches re-configuration instead of the whole
                # status endpoint failing (the UI then never loads).
                account_configuration = {
                    "status": "STALE_DIGEST_REQUIRES_RECONFIGURE",
                    "reason": exc.code,
                    "configuration": None,
                }
                diagnostic = diagnose_account_configuration(
                    self.application.profile_dir
                )
                if (
                    diagnostic.get("status") == "REJECTED"
                    and diagnostic.get("body_digest") == "VALID"
                    and diagnostic.get("account_identity") == "VERIFIED"
                    and diagnostic.get("policy_binding") == "UNREPRODUCED"
                    and diagnostic.get("calendar_binding") == "MATCH"
                ):
                    # Keep the legacy policy hash untouched and make its
                    # missing historical lineage visible to normal Bootstrap
                    # callers. The parser still rejects it; no reassembly or
                    # policy migration is inferred from this diagnostic.
                    account_configuration.update(
                        {
                            "policy_binding": "UNREPRODUCED",
                            "calendar_binding": "MATCH",
                            "body_digest": "VALID",
                            "profile_mutation": "NONE",
                        }
                    )
                    legacy_fingerprint = diagnostic.get("legacy_policy_fingerprint")
                    if type(legacy_fingerprint) is dict:
                        account_configuration["legacy_policy_fingerprint"] = dict(
                            legacy_fingerprint
                        )
            else:
                raise
        if credit_account and account_configuration.get("status") == "UNCONFIGURED":
            account_configuration = {
                "status": "NOT_CONNECTED",
                "reason": "CREDIT_CONFIGURATION_NOT_CONNECTED",
                "configuration": None,
            }
        elif (marker_status == "ABSENT" and account_setup["status"] == "INITIALIZED"
              and account_configuration.get("status") == "UNCONFIGURED"):
            minute_setup = self.application._minute_setup_capability(
                account_id=account_setup["account"]["account_id"],
            )
            if minute_setup is not None:
                account_configuration = {**account_configuration, "minute_setup": minute_setup}
        try:
            account_assembly = self.application.account_assembly()
        except BootstrapApplicationError as exc:
            if credit_account and exc.code == "CREDIT_ASSEMBLY_NOT_CONNECTED":
                account_assembly = {"status": "NOT_CONNECTED", "reason": exc.code}
            elif exc.code == "ACCOUNT_ASSEMBLY_CONFIG_LEGACY":
                account_assembly = {
                    "status": "BLOCKED_BY_LEGACY_CONFIG", "reason": exc.code
                }
            elif exc.code == "ACCOUNT_ASSEMBLY_CONFIG_SUPERSEDED":
                account_assembly = {
                    "status": "NEEDS_REASSEMBLY", "reason": exc.code
                }
            elif exc.code == "ACCOUNT_ASSEMBLY_RECEIPT_STALE":
                # The configuration changed after this account was assembled, so
                # the session and scheduler were built for a different one.
                # Reported rather than raised: re-assembly is the next step and
                # the operator has to be able to see that from the status.
                account_assembly = {
                    "status": "NEEDS_REASSEMBLY", "reason": exc.code
                }
            else:
                raise
        if credit_account and account_assembly.get("status") == "NOT_ASSEMBLED":
            account_assembly = {
                "status": "NOT_CONNECTED",
                "reason": "CREDIT_ASSEMBLY_NOT_CONNECTED",
            }
        assembled_runtime = None
        try:
            assembled_runtime = inspect_assembled_runtime_gaps(self.application.profile_dir)
        except (PaperAccountAssemblyError, PaperAccountConfigError, OSError):
            assembled_runtime = None
        gaps = list(application["reasons"])
        if assembled_runtime and assembled_runtime.get("assembled"):
            for gap in assembled_runtime.get("gaps", ()):
                if gap not in gaps:
                    gaps.append(gap)
        from aq_next.workbench import Workbench

        # Keep the setup projection and preset commands on one Workbench so
        # they share the same lease-bound StrategyWorkspaceStore and service.
        ui_workbench = self._workbench_for_current_state()
        workspace = ui_workbench.strategy_workspace()
        return {
            "status": application.get("status", "NOT_READY"),
            "stage": (
                "PROFILE_RESTORE_COMPLETED_STOPPED"
                if marker_status == "COMPLETED"
                else "ACCOUNT_SETUP_NOT_READY"
            ),
            "user_paper_uat": "NOT_READY",
            "runtime": None,
            "application": application,
            "scheduler": None,
            "readiness": {
                "model": False,
                "data": False,
                "clock": False,
                "fill": False,
                "policy": False,
            },
            "resource_gaps": gaps,
            "broker_enabled": False,
            "live_enabled": False,
            "snapshots": [],
            "results": [],
            "validation": None,
            "recovery_errors": [],
            "account_setup": account_setup,
            "account_configuration": account_configuration,
            "account_assembly": account_assembly,
            **self.application._start_review_projection(
                review_generation, paper_owner, account_setup, account_configuration, account_assembly,
            ),
            **({
                "runtime_state": "STOPPED",
                "profile_restore": application["profile_restore"],
            } if marker_status == "COMPLETED" else {}),
            "trading_calendar": self.application.trading_calendar_status(),
            **({
                "credit_controls": self.application.credit_risk_controls(account_setup["account"])
            } if credit_account else {}),
            "assembled_runtime": assembled_runtime,
            "execution_timing": execution_timing_envelope(_configured_policy(account_configuration)),
            "first_model_setup": self._first_model_setup_status(
                marker_status=marker_status, configuration=account_configuration, assembly=account_assembly,
            ),
            "local_sandbox": self._local_sandbox_status(account_setup),
            "model_settings": ui_workbench.model_settings(),
            "data_sources": ui_workbench.data_sources(),
            "strategy_workspace": workspace,
        }

    def execute(self, action: str, payload: Mapping[str, Any]) -> Mapping[str, Any]:
        app = require_issued_bootstrap_application(self.application)
        if action == "test_and_save_first_model_setup":
            return self._test_and_save_first_model_setup(payload)
        if action == "inspect_historical_replay_qualification" and (
            type(payload) is not dict or payload
        ):
            raise BootstrapApplicationError("PAPER_REPLAY_INSPECTION_REQUEST_INVALID")

        def execute_admitted():
            with app._profile_lease.operation():
                app._require_open()
                app._assert_profile()
                # Delegate routes must not bypass the Bootstrap activation
                # fence. Only explicit read/stop operations remain admitted.
                if action not in {
                    "pause", "stop", "emergency_stop", "credit_pause", "credit_stop",
                    "backtest_stop",
                    "account_review_get", "account_review_list",
                    "backtest_archived_list", "backtest_archived_report",
                    "backtest_report", "backtest_status", "backtest_submission_status",
                    "custom_http_status", "data_sources", "finance_archive_page",
                    "manual_order_confirmation_read",
                    "manual_order_confirmation_list",
                    "home_chat_result_read", "home_thread_list", "home_thread_open",
                    "minute_replay_list", "minute_observation_discovery_page", "minute_observation_discovery_close",
                    "minute_observation_read_only",
                    "model_settings", "restore_attempt_history_page",
                    "strategy_messages_page", "account_comparison_chat_history", "strategy_optimization_batches_page",
                    "strategy_optimization_status", "strategy_summary_get",
                    "inspect_historical_replay_qualification",
                    "user_uat_candidate_inspect", "user_uat_evidence_options",
                    "user_uat_confirm_task", "user_uat_read_records",
                    "user_uat_final_acceptance",
                    "strategy_summary_list", "strategy_workspace",
                    "research_archives", "load_research_archive", "research_archive_write_read",
                    "research_archive_write_list",
                    "close_available_result", "close_available_results_page",
                    "close_available_archives_page", "archived_close_available_results_page",
                }:
                    app._require_transfer_execution()
                return self._execute_admitted(action, payload)

        if action == "team_recovery_resume" and (
            type(payload) is not dict
            or set(payload) != {"command_key", "team_run_id", "reason"}
        ):
            raise BootstrapApplicationError("TEAM_RECOVERY_REQUEST_INVALID")
        intervention_actions = {
            "pause", "stop", "resume", "manual_order", "close_available",
            "manual_order_preview", "manual_order_preview_confirm",
            "cancel_order", "replace_order", "team_recovery_resume",
        }
        if app.paper_application is not None and action in intervention_actions:
            from aq_next.paper_application import PaperApplicationError, require_issued_paper_application
            try:
                paper_application = require_issued_paper_application(app.paper_application)
                generation, _deadline = app._close_admission.current_capabilities()
                remediation_generation = (
                    generation if generation is not None and action in {"pause", "stop"} else None
                )
                scope = (
                    paper_application.intervention_scope(
                        action, payload, _close_generation=remediation_generation
                    )
                    if remediation_generation is not None
                    else paper_application.intervention_scope(action, payload)
                )
                with scope:
                    return execute_admitted()
            except PaperApplicationError as exc:
                raise BootstrapApplicationError(exc.code) from exc
        if action in {
            "configured_history_fetch", "cninfo_public_query", "cninfo_public_read", "public_stock_news",
            "tickflow_free_daily_quotes", "open_tickflow_registration",
        }:
            # Explicit data queries use the original profile-bound Workbench
            # before or after Paper opens. Cold public-receipt reads do not
            # execute a provider or mutate the saved source selection. Do not
            # retain a profile operation across provider I/O: the Workbench and
            # data owners perform short revalidated reads/commits themselves.
            # TickFlow home quotes are a public display read, and registration
            # is opened only by its explicit action. Both still pass transfer
            # admission before the Workbench call.
            with app._profile_lease.operation():
                app._require_open()
                app._assert_profile()
                if action != "cninfo_public_read":
                    app._require_transfer_execution()
                workbench = self._workbench_for_current_state()
            return workbench.execute(action, payload)
        if action == "backtest_run" and app.paper_application is not None:
            # The delegated Workbench performs a short admitted prepare and
            # then waits for a separate worker admission.  Do not keep this
            # bootstrap request's operation open across that handshake, or a
            # snapshot drain could block the worker while waiting for us.
            with app._profile_lease.operation():
                app._require_open()
                app._assert_profile()
            return self._execute_admitted(action, payload)
        return execute_admitted()

    def account_comparison_chat(self, payload, *, comparison_loader,
                                selection_binding_digest, comparison_guard):
        """Route read-only comparison through the bound Workbench.

        A host/model wait must not retain close admission or profile operation.
        Each guard reacquires both briefly and rejects a changed host identity.
        """
        application = require_issued_bootstrap_application(self.application)
        lease = application._profile_lease
        try:
            with self._close_admission.enter("WORKBENCH", "ACCOUNT_COMPARISON_CHAT") as scope:
                scope.recheck()
                with lease.operation():
                    application._require_open()
                    application._assert_profile()
                    application._require_restore_clear()
                    lifecycle = lease.observe_lifecycle()
                    paper = application.paper_application
                    workbench = self._workbench_for_current_state()
        except PaperCloseError as exc:
            raise BootstrapApplicationError(exc.code) from exc

        def current():
            try:
                with self._close_admission.enter("WORKBENCH", "ACCOUNT_COMPARISON_CHAT") as scope:
                    scope.recheck()
                    with lease.operation():
                        lease.revalidate_lifecycle(lifecycle)
                        application._require_open()
                        application._assert_profile()
                        application._require_restore_clear()
                        if (application.paper_application is not paper
                                or self._workbench_for_current_state() is not workbench):
                            raise BootstrapApplicationError("ACCOUNT_COMPARISON_OWNER_CHANGED")
            except PaperCloseError as exc:
                raise BootstrapApplicationError(exc.code) from exc

        return workbench.account_comparison_chat(
            payload, comparison_loader=comparison_loader,
            selection_binding_digest=selection_binding_digest,
            comparison_guard=comparison_guard, context_guard=current,
        )

    def _restore_attempt_history_page(self, payload: Mapping[str, Any]) -> Mapping[str, Any]:
        if type(payload) is not dict or not set(payload).issubset({"cursor", "limit"}):
            raise BootstrapApplicationError("PROFILE_RESTORE_ATTEMPT_REQUEST_INVALID")
        application = require_issued_bootstrap_application(self.application)
        try:
            paper_application = application.paper_application
            if paper_application is not None:
                from aq_next.paper_application import require_issued_paper_application
                issued = require_issued_paper_application(paper_application)
                identity = issued._safe15_identity()
                if type(identity) is not dict or type(identity.get("profile_id")) is not str:
                    raise BootstrapApplicationError("PROFILE_RESTORE_ATTEMPT_IDENTITY_UNAVAILABLE")
                profile_id = identity["profile_id"]
                # SAFE15 is authoritative for an already-issued runtime.
                # Older assembled C16 profiles need not have a manifest; its
                # identity is already tied to verified assembly/session data.
            else:
                from aq_next.paper_profile import PaperProfileError, load_paper_profile
                try:
                    manifest = load_paper_profile(application._profile_lease)
                except PaperProfileError as exc:
                    raise BootstrapApplicationError(exc.code) from None
                profile_id = manifest.profile_id
        except BootstrapApplicationError:
            raise
        except Exception:
            raise BootstrapApplicationError("PROFILE_RESTORE_ATTEMPT_IDENTITY_UNAVAILABLE") from None
        from aq_next.persistence.profile_restore_attempt_history import (
            ProfileRestoreAttemptHistoryError,
            query_attempts,
        )
        try:
            page = query_attempts(
                target_profile_id=profile_id,
                cursor=payload.get("cursor"),
                limit=payload.get("limit", 100),
            )
        except ProfileRestoreAttemptHistoryError as exc:
            raise BootstrapApplicationError(exc.code) from None
        expected = {
            "schema_id", "profile_id", "through_seq", "through_digest", "events", "next_cursor",
        }
        if (
            type(page) is not dict or set(page) != expected
            or page.get("schema_id") != "AQN-PROFILE-RESTORE-ATTEMPT-PAGE/1"
            or page.get("profile_id") != profile_id
            or type(page.get("through_seq")) is not int or page["through_seq"] < 0
            or (page.get("through_digest") is not None and type(page.get("through_digest")) is not str)
            or type(page.get("events")) is not list
            or type(page.get("next_cursor")) not in {str, type(None)}
        ):
            raise BootstrapApplicationError("PROFILE_RESTORE_ATTEMPT_PAGE_INVALID")
        return {**page, "execution_authority": False}

    def _account_review_action(self, action: str, payload: Mapping[str, Any]) -> Mapping[str, Any]:
        """Use the Bootstrap-bound account identity and existing read owners."""
        action_map = {
            "account_review_generate": "generate",
            "account_review_list": "list",
            "account_review_get": "get",
            "account_research_status": "research_status",
            "account_research_start": "research_start",
        }
        internal_action = action_map.get(action)
        if internal_action is None:
            raise BootstrapApplicationError("ACCOUNT_REVIEW_ACTION_INVALID")
        application = require_issued_bootstrap_application(self.application)
        from aq_next.research.account_review import (
            AccountReviewError,
            observe_bound_research_status,
            read_saved_research_default,
            service_for_bound_host,
            start_bound_research,
        )

        def research_not_ready(reason):
            return {
                "schema": "AQN-ACCOUNT-RESEARCH-RESULT/1", "state": "NOT_READY",
                "reason_code": reason, "report": None, "research_only": True, "execution_authority": False,
            }

        setup = application.account_setup()
        account = setup.get("account") if isinstance(setup, Mapping) else None
        if (
            not isinstance(setup, Mapping)
            or setup.get("status") != "INITIALIZED"
            or type(account) is not dict
        ):
            if internal_action in {"research_status", "research_start"}:
                try:
                    if internal_action == "research_start":
                        if set(payload) != {"date"}:
                            raise AccountReviewError("REQUEST_FIELDS_INVALID")
                        _default, blocker = read_saved_research_default(application._config6_settings_store())
                        return research_not_ready(blocker or "ACCOUNT_RESEARCH_DATA_OWNER_REQUIRED")
                    return observe_bound_research_status(
                        None, None, None, payload, settings_store=application._config6_settings_store(),
                    )
                except AccountReviewError as exc:
                    raise BootstrapApplicationError(exc.code) from None
            raise BootstrapApplicationError("ACCOUNT_NOT_INITIALIZED")
        account_id = account.get("account_id")
        if type(account_id) is not str or not account_id:
            raise BootstrapApplicationError("ACCOUNT_IDENTITY_UNAVAILABLE")

        def read_control_profile(requested_account_id: str) -> Mapping[str, Any]:
            if requested_account_id != account_id:
                raise BootstrapApplicationError("ACCOUNT_REVIEW_ACCOUNT_MISMATCH")
            configuration = application.account_configuration()
            if not isinstance(configuration, Mapping):
                raise BootstrapApplicationError("ACCOUNT_CONTROL_PROFILE_UNAVAILABLE")
            return {
                "account_id": account_id,
                "record_id": "ACCOUNT_CONFIGURATION",
                "version": configuration.get("schema"),
                "configuration_digest": configuration.get("digest"),
                "updated_at": configuration.get("updated_at"),
                "profile": configuration.get("configuration"),
            }

        try:
            if internal_action == "research_status":
                return observe_bound_research_status(
                    account_id, application.account_configuration().get("configuration"),
                    application.paper_application, payload, settings_store=application._config6_settings_store(),
                )
            retained = internal_action == "research_start"
            if retained:
                if set(payload) != {"date"}:
                    raise AccountReviewError("REQUEST_FIELDS_INVALID")
                if application.paper_application is None:
                    preparation = application.prepare_saved_local_research()
                    if application.paper_application is None:
                        if preparation == "LOCAL_RESEARCH_CONFIGURATION_REQUIRED":
                            _default, blocker = read_saved_research_default(application._config6_settings_store())
                            preparation = blocker or "ACCOUNT_RESEARCH_DATA_OWNER_REQUIRED"
                        return research_not_ready(preparation)
            service = service_for_bound_host(
                application.profile_dir,
                application._profile_lease,
                account_id,
                paper_application=application.paper_application,
                control_profile_reader=read_control_profile,
                for_generation=retained or internal_action == "generate",
                retained_only=retained,
            )
            result = start_bound_research(service, payload) if retained else service.execute(internal_action, payload)
            if internal_action in {"get", "generate", "research_start"}:
                self._remember_user_uat_review(result)
            return result
        except AccountReviewError as exc:
            raise BootstrapApplicationError(exc.code) from None

    @staticmethod
    def _user_uat_digest(value: object) -> str:
        encoded = json.dumps(
            value, ensure_ascii=True, sort_keys=True, separators=(",", ":"),
            allow_nan=False,
        ).encode("utf-8")
        return hashlib.sha256(encoded).hexdigest()

    @staticmethod
    def _user_uat_safe_code(exc: BaseException, fallback: str) -> str:
        code = getattr(exc, "code", None)
        if type(code) is str and re.fullmatch(r"[A-Z][A-Z0-9_]{0,95}", code):
            return code
        return fallback

    def _user_uat_owner_snapshot(self) -> dict[str, Any]:
        """Read one live Paper identity from the existing Application/Session owners."""
        application = require_issued_bootstrap_application(self.application)
        paper = application.paper_application
        if paper is None:
            raise BootstrapApplicationError("PAPER_USER_UAT_PAPER_SESSION_NOT_OPEN")
        from aq_next.paper_application import (
            paper_user_uat_identity_context,
            require_issued_paper_application,
        )
        from aq_next.paper_runtime_resources import (
            PaperRuntimeResources, WindowsNtpClock, _resolve_clock_source,
        )
        from aq_next.paper_session import PaperSessionStore
        from aq_next.persistence.ledger import ClockReading

        try:
            paper = require_issued_paper_application(paper)
            runtime = getattr(paper, "_runtime", None)
            store = getattr(runtime, "_session_store", None)
            ledger = getattr(runtime, "_ledger", None)
            spec = getattr(paper, "_spec", None)
            jobs_path = getattr(store, "_jobs_path", None)
            strategy_version = getattr(runtime, "_strategy_version", None)
            if (type(store) is not PaperSessionStore
                    or store._profile_lease is not application._profile_lease
                    or ledger is None or spec is None
                    or not isinstance(jobs_path, Path)
                    or not jobs_path.is_absolute()
                    or type(strategy_version) is not str):
                raise BootstrapApplicationError("PAPER_USER_UAT_ORIGINAL_OWNER_UNAVAILABLE")
            application._require_restore_clear()
            application._assert_profile()
            ledger_state = ledger.snapshot()
            store.verify_context(
                ledger_state=ledger_state,
                strategy_version=strategy_version,
                jobs_path=jobs_path,
            )
            meta, rows, head, _previous_head = store._read_verified()
            records = store.read_user_uat_records()
            technical_reviews = store.read_technical_review_records()
            identity = paper_user_uat_identity_context(paper)
            expected_identity_fields = {
                "schema", "account_id", "session_id", "profile_binding",
                "configuration_digest", "assembly_digest", "strategy_digest",
                "risk_digest", "calendar_digest", "model_digest",
            }
            if (type(identity) is not dict
                    or set(identity) != expected_identity_fields
                    or identity.get("schema") != "AQN-PAPER-USER-UAT-IDENTITY/1"
                    or identity.get("account_id") != ledger_state.get("account_id")
                    or identity.get("account_id") != meta.get("account_id")
                    or identity.get("session_id") != meta.get("session_id")
                    or identity.get("profile_binding") != meta.get("profile_binding")
                    or identity.get("configuration_digest") != meta.get("configuration_digest")
                    or any(type(identity.get(name)) is not str
                           or re.fullmatch(r"[0-9a-f]{64}", identity[name]) is None
                           for name in expected_identity_fields - {
                               "schema", "account_id", "session_id",
                           })):
                raise BootstrapApplicationError("PAPER_USER_UAT_IDENTITY_CONTEXT_INVALID")
            setup = application.account_setup()
            account = setup.get("account") if isinstance(setup, Mapping) else None
            configuration = application.account_configuration()
            configuration_body = (
                configuration.get("configuration")
                if isinstance(configuration, Mapping) else None
            )
            assembly = application.account_assembly()
            assembly_receipt = assembly.get("assembly") if isinstance(assembly, Mapping) else None
            if (not isinstance(setup, Mapping)
                    or setup.get("status") != "INITIALIZED"
                    or type(account) is not dict
                    or account.get("account_id") != identity["account_id"]
                    or not isinstance(configuration, Mapping)
                    or configuration.get("status") != "CONFIGURED"
                    or type(configuration_body) is not dict
                    or configuration_body.get("digest") != identity["configuration_digest"]
                    or not isinstance(assembly, Mapping)
                    or assembly.get("status") != "ASSEMBLED"):
                raise BootstrapApplicationError("PAPER_USER_UAT_CURRENT_ACCOUNT_BINDING_INVALID")
            if (type(assembly_receipt) is not dict
                    or assembly_receipt.get("account_id") != identity["account_id"]
                    or assembly_receipt.get("configuration_digest") != identity["configuration_digest"]
                    or assembly_receipt.get("digest") != identity["assembly_digest"]):
                raise BootstrapApplicationError("PAPER_USER_UAT_ASSEMBLY_IDENTITY_MISMATCH")
            clock_owner = getattr(ledger, "clock", None)
            resources = application._paper_resources
            if (type(clock_owner) is not WindowsNtpClock
                    or type(resources) is not PaperRuntimeResources
                    or resources.ledger_clock is not clock_owner
                    or getattr(paper, "_runtime_qualification_resources", None) is not resources
                    or _resolve_clock_source(spec.clock_binding_id).provider_id
                        != clock_owner.provider_id):
                raise BootstrapApplicationError("PAPER_USER_UAT_TRUSTED_CLOCK_NOT_READY")
            reading = clock_owner()
            clock_status = clock_owner.status()
            if (type(reading) is not ClockReading
                    or reading.lower > reading.upper
                    or type(getattr(reading, "origin", None)) is not str
                    or not reading.origin.strip()
                    or type(clock_status) is not dict
                    or clock_status.get("trusted") is not True
                    or clock_status.get("provider") != clock_owner.provider_id
                    or reading.origin != clock_status.get("provider")):
                raise BootstrapApplicationError("PAPER_USER_UAT_TRUSTED_CLOCK_NOT_READY")
            time_evidence = {
                "schema": "AQN-PAPER-USER-UAT-TIME/1",
                "clock_origin": reading.origin,
                "lower": reading.lower.isoformat(),
                "upper": reading.upper.isoformat(),
            }
            return {
                "application": application,
                "paper_application": paper,
                "runtime": runtime,
                "store": store,
                "ledger": ledger,
                "spec": spec,
                "identity": identity,
                "identity_digests": {
                    name: identity[name] for name in (
                        "configuration_digest", "assembly_digest", "strategy_digest",
                        "risk_digest", "calendar_digest", "model_digest",
                    )
                },
                "session_sequence": head[0],
                "session_digest": head[1],
                "rows": rows,
                "records": records,
                "technical_reviews": technical_reviews,
                "ledger_state": ledger_state,
                "time_evidence": time_evidence,
            }
        except BootstrapApplicationError:
            raise
        except Exception as exc:
            raise BootstrapApplicationError(
                self._user_uat_safe_code(exc, "PAPER_USER_UAT_ORIGINAL_OWNER_UNAVAILABLE")
            ) from None

    def _record_technical_review_for_maintenance(
        self, *, review_package: Mapping[str, Any], open_status: Mapping[str, Any],
    ) -> dict[str, Any]:
        """Record a bounded human review only against the recovered live owner."""
        application = require_issued_bootstrap_application(self.application)
        with self._user_uat_lock, application._profile_lease.operation():
            application._require_open()
            application._assert_profile()
            application._require_restore_clear()
            paper = application.paper_application
            if paper is None:
                raise BootstrapApplicationError("PAPER_USER_UAT_PAPER_SESSION_NOT_OPEN")
            from aq_next.paper_application import require_issued_paper_application
            from aq_next.paper_session import PaperSessionStore

            paper = require_issued_paper_application(paper)
            host_recovery = open_status.get("host_recovery") if isinstance(open_status, Mapping) else None
            risk_recovery = open_status.get("risk_recovery") if isinstance(open_status, Mapping) else None
            worker = open_status.get("scheduler_worker") if isinstance(open_status, Mapping) else None
            activity = paper.activity_status()
            workers = (
                getattr(paper, "_scheduler_thread", None),
                getattr(paper, "_research_thread", None),
                getattr(paper, "_source_thread", None),
            )
            if (type(open_status) is not dict
                    or open_status.get("host_origin") != "OPENED_NOW"
                    or not isinstance(host_recovery, Mapping)
                    or host_recovery.get("validated") is not True
                    or not isinstance(risk_recovery, Mapping)
                    or risk_recovery.get("code") is not None
                    or not isinstance(worker, Mapping)
                    or worker.get("enabled") is not False
                    or worker.get("running") is not False
                    or getattr(paper, "_auto_tick", None) is not False
                    or activity.get("worker_enabled") is not False
                    or activity.get("worker_running") is not False
                    or any(thread is not None and thread.is_alive() for thread in workers)):
                raise BootstrapApplicationError("PAPER_TECHNICAL_REVIEW_RECOVERY_NOT_READY")

            report = review_package.get("report") if isinstance(review_package, Mapping) else None
            report_sha256 = review_package.get("report_sha256") if isinstance(review_package, Mapping) else None
            report_file_sha256 = review_package.get("report_file_sha256") if isinstance(review_package, Mapping) else None
            report_relative_path = review_package.get("report_relative_path") if isinstance(review_package, Mapping) else None
            evidence_count = review_package.get("evidence_count") if isinstance(review_package, Mapping) else None
            evidence_bytes = review_package.get("evidence_bytes") if isinstance(review_package, Mapping) else None
            from aq_next.paper_session import PaperSessionStore as _PaperSessionStore

            try:
                normalized = _PaperSessionStore.validate_technical_review_report(report)
            except Exception as exc:
                raise BootstrapApplicationError("PAPER_TECHNICAL_REVIEW_REPORT_INVALID") from exc
            if (type(report_sha256) is not str
                    or re.fullmatch(r"[0-9a-f]{64}", report_sha256) is None
                    or type(report_file_sha256) is not str
                    or re.fullmatch(r"[0-9a-f]{64}", report_file_sha256) is None
                    or type(report_relative_path) is not str
                    or type(evidence_count) is not int or not 1 <= evidence_count <= _TECHNICAL_REVIEW_EVIDENCE_COUNT_LIMIT
                    or type(evidence_bytes) is not int or not 0 <= evidence_bytes <= _TECHNICAL_REVIEW_EVIDENCE_TOTAL_LIMIT
                    or _technical_review_json_digest(normalized) != report_sha256):
                raise BootstrapApplicationError("PAPER_TECHNICAL_REVIEW_PACKAGE_INVALID")

            candidate = self._user_uat_inspect_installed_candidate()
            if candidate.get("status") != "IDENTITY_VERIFIED_ONLY":
                raise BootstrapApplicationError("INSTALL_IDENTITY_NOT_ESTABLISHED")
            owner = self._user_uat_owner_snapshot()
            expected_candidate = {
                "candidate_fingerprint_sha256": candidate["candidate_fingerprint_sha256"],
                "installation_instance_fingerprint_sha256": candidate[
                    "installation_instance_fingerprint_sha256"
                ],
            }
            if (normalized["candidate"] != expected_candidate
                    or normalized["identity_context"] != owner["identity"]):
                raise BootstrapApplicationError("PAPER_TECHNICAL_REVIEW_CURRENT_BINDING_MISMATCH")
            if type(owner.get("store")) is not PaperSessionStore:
                raise BootstrapApplicationError("PAPER_USER_UAT_SESSION_OWNER_UNAVAILABLE")

            # Re-read the installed candidate at the Session write boundary.
            # The report's digest alone is never accepted as candidate authority.
            fresh_candidate = self._user_uat_inspect_installed_candidate()
            if (fresh_candidate.get("status") != "IDENTITY_VERIFIED_ONLY"
                    or fresh_candidate.get("candidate_fingerprint_sha256")
                        != candidate["candidate_fingerprint_sha256"]
                    or fresh_candidate.get("installation_instance_fingerprint_sha256")
                        != candidate["installation_instance_fingerprint_sha256"]):
                raise BootstrapApplicationError("CURRENT_CANDIDATE_CHANGED_OR_NOT_ESTABLISHED")
            try:
                recorded = owner["store"].record_user_uat_technical_review(
                    review_report=normalized,
                    review_sha256=report_sha256,
                    report_file_sha256=report_file_sha256,
                    report_relative_path=report_relative_path,
                    candidate_fingerprint=candidate["candidate_fingerprint_sha256"],
                    installation_instance_fingerprint=candidate[
                        "installation_instance_fingerprint_sha256"
                    ],
                    identity_context=owner["identity"],
                    time_evidence=owner["time_evidence"],
                )
                verified = owner["store"].read_technical_review_records()
            except Exception as exc:
                raise BootstrapApplicationError(
                    self._user_uat_safe_code(exc, "PAPER_TECHNICAL_REVIEW_RECORD_FAILED")
                ) from None
            matches = [
                item for item in verified.get("records", ())
                if item.get("record_key") == recorded.get("record_key")
                and item.get("record_sha256") == recorded.get("technical_acceptance_sha256")
                and item.get("candidate_fingerprint") == candidate["candidate_fingerprint_sha256"]
                and item.get("installation_instance_fingerprint")
                    == candidate["installation_instance_fingerprint_sha256"]
                and item.get("profile_binding_status") == "CURRENT"
                and item.get("report", {}).get("review", {}).get("identity_context")
                    == owner["identity"]
            ]
            if len(matches) != 1:
                raise BootstrapApplicationError("PAPER_TECHNICAL_REVIEW_RECORD_READBACK_FAILED")
            return {
                "schema": "AQN-PAPER-ENGINEERING-REVIEW-MAINTENANCE-RECEIPT/1",
                "status": "RECORDED",
                "source": "REVIEWER_ATTESTED",
                "reviewer_independence": "DECLARED_NOT_VERIFIED",
                "candidate_fingerprint_sha256": candidate["candidate_fingerprint_sha256"],
                "installation_instance_fingerprint_sha256": candidate[
                    "installation_instance_fingerprint_sha256"
                ],
                "review_sha256": report_sha256,
                "report_file_sha256": report_file_sha256,
                "report_relative_path": report_relative_path,
                "technical_acceptance_sha256": recorded["technical_acceptance_sha256"],
                "record_key": recorded["record_key"],
                "evidence_count": evidence_count,
                "evidence_bytes": evidence_bytes,
                "session_chain": verified.get("integrity", {}).get("session_chain"),
                "scheduler_started": False,
                "execution_authority": False,
            }

    def _remember_user_uat_review(self, result: Mapping[str, Any]) -> None:
        report = result.get("report") if isinstance(result, Mapping) else None
        if type(report) is not dict or type(report.get("review_id")) is not str:
            return
        with self._user_uat_lock:
            context = self._user_uat_candidate_context
            if type(context) is not dict:
                return
            try:
                owner = self._user_uat_owner_snapshot()
            except BootstrapApplicationError:
                return
            if (id(owner["runtime"]) != context.get("runtime_identity")
                    or owner["identity"] != context.get("identity")
                    or report.get("account_id") != owner["identity"].get("account_id")):
                return
            digest = self._user_uat_digest(report)
            snapshot_key = context["context_id"] + ":" + report["review_id"]
            self._user_uat_review_snapshots[snapshot_key] = {
                "context_id": context["context_id"],
                "review_id": report["review_id"],
                "report_sha256": digest,
                "observed_sequence": owner["session_sequence"],
                "report": report,
            }
            self._user_uat_review_snapshots.move_to_end(snapshot_key)
            while len(self._user_uat_review_snapshots) > 32:
                self._user_uat_review_snapshots.popitem(last=False)

    def _user_uat_clear_ephemeral(self) -> None:
        self._user_uat_candidate_context = None
        self._user_uat_tokens.clear()
        self._user_uat_final_tokens.clear()
        self._user_uat_review_snapshots.clear()

    def _user_uat_inspect_installed_candidate(self) -> dict[str, Any]:
        from aq_next.native_installer import inspect_installed_candidate_identity

        try:
            executable = Path(sys.executable).resolve(strict=True)
            result = inspect_installed_candidate_identity(executable.parent)
        except Exception as exc:
            return {
                "schema": "AQN-PAPER-USER-UAT-CANDIDATE-INSPECTION/1",
                "status": "NOT_ESTABLISHED",
                "error_code": self._user_uat_safe_code(
                    exc, "INSTALL_IDENTITY_NOT_AVAILABLE",
                ),
                "candidate_fingerprint_sha256": None,
                "installation_instance_fingerprint_sha256": None,
                "technical_acceptance": "NOT_ESTABLISHED",
                "user_acceptance": "NOT_ESTABLISHED",
                "current_context": "NOT_ESTABLISHED",
                "blockers": ["INSTALL_IDENTITY_NOT_AVAILABLE"],
            }
        candidate = result.get("candidate_fingerprint_sha256") if isinstance(result, Mapping) else None
        instance = result.get("installation_instance_fingerprint_sha256") if isinstance(result, Mapping) else None
        verified = (
            type(result) is dict
            and result.get("schema") == "AQN-INSTALLED-CANDIDATE-IDENTITY/1"
            and result.get("status") == "IDENTITY_VERIFIED_ONLY"
            and type(candidate) is str and re.fullmatch(r"[0-9a-f]{64}", candidate) is not None
            and type(instance) is str and re.fullmatch(r"[0-9a-f]{64}", instance) is not None
        )
        if not verified:
            code = (result.get("error_code") if isinstance(result, Mapping) else None)
            if type(code) is not str or re.fullmatch(r"[A-Z][A-Z0-9_]{0,95}", code) is None:
                code = "INSTALL_IDENTITY_NOT_ESTABLISHED"
            return {
                "schema": "AQN-PAPER-USER-UAT-CANDIDATE-INSPECTION/1",
                "status": "NOT_ESTABLISHED",
                "error_code": code,
                "candidate_fingerprint_sha256": None,
                "installation_instance_fingerprint_sha256": None,
                "technical_acceptance": "NOT_ESTABLISHED",
                "user_acceptance": "NOT_ESTABLISHED",
                "current_context": "NOT_ESTABLISHED",
                "blockers": [code],
            }
        return {
            "schema": "AQN-PAPER-USER-UAT-CANDIDATE-INSPECTION/1",
            "status": "IDENTITY_VERIFIED_ONLY",
            "error_code": "NONE",
            "candidate_fingerprint_sha256": candidate,
            "installation_instance_fingerprint_sha256": instance,
            "technical_acceptance": result.get("technical_acceptance", "NOT_ESTABLISHED"),
            "user_acceptance": result.get("user_acceptance", "NOT_ESTABLISHED"),
            "current_context": "NOT_ESTABLISHED",
            "blockers": [],
        }

    def _user_uat_candidate_inspect(self, payload: object) -> dict[str, Any]:
        expected = {
            "schema": "AQN-PAPER-USER-UAT-CANDIDATE-INSPECT-REQUEST/1",
        }
        if type(payload) is not dict or payload != expected:
            raise BootstrapApplicationError("PAPER_USER_UAT_CANDIDATE_REQUEST_INVALID")
        with self._user_uat_lock:
            self._user_uat_clear_ephemeral()
            inspected = self._user_uat_inspect_installed_candidate()
            response = dict(inspected)
            if inspected["status"] != "IDENTITY_VERIFIED_ONLY":
                return response
            try:
                owner = self._user_uat_owner_snapshot()
            except BootstrapApplicationError as exc:
                if exc.code != "PAPER_USER_UAT_PAPER_SESSION_NOT_OPEN":
                    response["blockers"] = [exc.code]
                    return response
                try:
                    pending = self._user_uat_pre_session_scope()
                except BootstrapApplicationError as pending_exc:
                    response["blockers"] = [pending_exc.code]
                    return response
                context = {
                    "context_id": uuid.uuid4().hex,
                    "binding_state": "SESSION_PENDING",
                    "candidate_fingerprint": inspected["candidate_fingerprint_sha256"],
                    "installation_instance_fingerprint": inspected["installation_instance_fingerprint_sha256"],
                    "identity": None,
                    "identity_digests": None,
                    "session_sequence": 0,
                    "session_digest": "GENESIS",
                    "start_control_key": None,
                    **pending,
                }
                self._user_uat_candidate_context = context
                response["current_context"] = "CANDIDATE_BOUND_SESSION_PENDING"
                response["blockers"] = ["PAPER_USER_UAT_SESSION_PENDING_FIRST_START"]
                return response
            context = {
                "context_id": uuid.uuid4().hex,
                "binding_state": "CURRENT",
                "candidate_fingerprint": inspected["candidate_fingerprint_sha256"],
                "installation_instance_fingerprint": inspected["installation_instance_fingerprint_sha256"],
                "identity": dict(owner["identity"]),
                "identity_digests": dict(owner["identity_digests"]),
                "session_sequence": owner["session_sequence"],
                "session_digest": owner["session_digest"],
                "runtime_identity": id(owner["runtime"]),
                "store_identity": id(owner["store"]),
                "profile_root": str(owner["application"].profile_dir.resolve()),
                "executable": str(Path(sys.executable).resolve(strict=True)),
                "inspection_time_evidence": dict(owner["time_evidence"]),
            }
            self._user_uat_candidate_context = context
            response["current_context"] = "BOUND"
            return response

    def _user_uat_pre_session_scope(self) -> dict[str, Any]:
        """Bind the verified candidate before the first Paper Session exists."""
        application = require_issued_bootstrap_application(self.application)
        if application.paper_application is not None:
            raise BootstrapApplicationError("PAPER_USER_UAT_EXISTING_HOST_MUST_BE_OPENED")
        application._require_restore_clear()
        application._assert_profile()
        setup = application.account_setup()
        account = setup.get("account") if isinstance(setup, Mapping) else None
        configuration = application.account_configuration()
        configuration_body = (
            configuration.get("configuration")
            if isinstance(configuration, Mapping) else None
        )
        assembly = application.account_assembly()
        receipt = assembly.get("assembly") if isinstance(assembly, Mapping) else None
        account_id = account.get("account_id") if type(account) is dict else None
        digest = configuration_body.get("digest") if type(configuration_body) is dict else None
        assembly_digest = receipt.get("digest") if type(receipt) is dict else None
        if (not isinstance(setup, Mapping) or setup.get("status") != "INITIALIZED"
                or type(account_id) is not str or not account_id
                or not isinstance(configuration, Mapping)
                or configuration.get("status") != "CONFIGURED"
                or type(digest) is not str or re.fullmatch(r"[0-9a-f]{64}", digest) is None
                or configuration_body.get("account_id") != account_id
                or not isinstance(assembly, Mapping) or assembly.get("status") != "ASSEMBLED"
                or type(receipt) is not dict or receipt.get("account_id") != account_id
                or receipt.get("configuration_digest") != digest
                or type(assembly_digest) is not str
                or re.fullmatch(r"[0-9a-f]{64}", assembly_digest) is None):
            raise BootstrapApplicationError("PAPER_USER_UAT_PRE_SESSION_ACCOUNT_NOT_READY")
        from aq_next.paper_session import PaperSessionStore

        try:
            session_path = application._profile_lease.assert_store_path(
                application.profile_dir / PaperSessionStore.FILE_NAME,
            )
        except Exception:
            raise BootstrapApplicationError("PAPER_USER_UAT_SESSION_PATH_NOT_VERIFIED") from None
        if session_path.exists():
            try:
                store = PaperSessionStore(
                    application.profile_dir,
                    profile_lease=application._profile_lease,
                    configuration_digest=digest,
                )
                meta, rows, head = store._user_uat_verified_snapshot()
            except Exception as exc:
                raise BootstrapApplicationError(self._user_uat_safe_code(
                    exc, "PAPER_USER_UAT_PRE_SESSION_STORE_UNVERIFIED",
                )) from None
            if (meta.get("account_id") != account_id
                    or meta.get("configuration_digest") != digest
                    or rows or head != (0, "GENESIS")):
                raise BootstrapApplicationError("PAPER_USER_UAT_EXISTING_SESSION_MUST_BE_OPENED")
        return {
            "application_identity": id(application),
            "profile_lease_identity": id(application._profile_lease),
            "profile_root": str(application.profile_dir.resolve()),
            "pre_session_account_id": account_id,
            "pre_session_configuration_digest": digest,
            "pre_session_assembly_digest": assembly_digest,
        }

    def _user_uat_current_owner(self) -> tuple[dict[str, Any], dict[str, Any]]:
        context = self._user_uat_candidate_context
        if type(context) is not dict:
            raise BootstrapApplicationError("PAPER_USER_UAT_CANDIDATE_CONTEXT_REQUIRED")
        try:
            owner = self._user_uat_owner_snapshot()
        except BootstrapApplicationError:
            self._user_uat_clear_ephemeral()
            raise
        if context.get("binding_state") == "SESSION_PENDING":
            application = owner["application"]
            identity = owner["identity"]
            if (id(application) != context.get("application_identity")
                    or id(application._profile_lease) != context.get("profile_lease_identity")
                    or str(application.profile_dir.resolve()) != context.get("profile_root")
                    or identity.get("account_id") != context.get("pre_session_account_id")
                    or identity.get("configuration_digest")
                        != context.get("pre_session_configuration_digest")
                    or identity.get("assembly_digest")
                        != context.get("pre_session_assembly_digest")):
                self._user_uat_clear_ephemeral()
                raise BootstrapApplicationError("PAPER_USER_UAT_CONTEXT_CHANGED")
            context.update({
                "binding_state": "CURRENT",
                "identity": dict(identity),
                "identity_digests": dict(owner["identity_digests"]),
                "runtime_identity": id(owner["runtime"]),
                "store_identity": id(owner["store"]),
                "session_sequence": 0,
                "session_digest": "GENESIS",
                "executable": str(Path(sys.executable).resolve(strict=True)),
                "inspection_time_evidence": dict(owner["time_evidence"]),
            })
            return context, owner
        if (id(owner["runtime"]) != context.get("runtime_identity")
                or id(owner["store"]) != context.get("store_identity")
                or owner["identity"] != context.get("identity")
                or str(owner["application"].profile_dir.resolve()) != context.get("profile_root")
                or str(Path(sys.executable).resolve(strict=True)) != context.get("executable")):
            self._user_uat_clear_ephemeral()
            raise BootstrapApplicationError("PAPER_USER_UAT_CONTEXT_CHANGED")
        return context, owner

    @staticmethod
    def _user_uat_task_id(value: object) -> str:
        if type(value) is not str or value not in {
            "START", "EXPLAIN_ROUND", "VIEW_ORDERS",
            "PAUSE_OR_EMERGENCY", "RESUME", "REVIEW",
        }:
            raise BootstrapApplicationError("PAPER_USER_UAT_TASK_INVALID")
        return value

    def _user_uat_note_start_result(self, command_key: object, result: object) -> None:
        """Associate the original Start command only with its verified RESUME receipt."""
        if (type(command_key) is not str or not command_key.startswith("terminal:start:")
                or type(result) is not dict or result.get("status") != "STARTED"):
            return
        steps = result.get("steps")
        resume = steps.get("resume") if type(steps) is dict else None
        if type(resume) is not dict or resume.get("status") not in {"ACTIVE", "ALREADY_ACTIVE"}:
            return
        control_key = command_key + ":resume"
        with self._user_uat_lock:
            context = self._user_uat_candidate_context
            if type(context) is not dict:
                return
            try:
                context, owner = self._user_uat_current_owner()
            except BootstrapApplicationError:
                return
            if resume.get("status") == "ALREADY_ACTIVE":
                try:
                    state = owner["paper_application"].status()
                    if not owner["application"]._is_safely_active(state):
                        return
                except Exception:
                    return
                context["start_response_receipt"] = {
                    "command_key": command_key,
                    "response_sha256": self._user_uat_digest(result),
                    "response_status": "ALREADY_ACTIVE",
                }
                return
            row_key = "control:resume:" + control_key
            row = next((item for item in owner["rows"]
                        if item[0] == row_key and item[1] == "CONTROL"), None)
            if row is None:
                return
            _key, _kind, body, binding_hash, _sequence = row
            binding = body.get("binding") if type(body) is dict else None
            receipt = body.get("receipt") if type(body) is dict else None
            if (type(binding) is not dict or type(receipt) is not dict
                    or binding.get("control_key") != control_key
                    or binding.get("action") != "resume"
                    or binding.get("session_id") != context["identity"]["session_id"]
                    or binding.get("profile_binding") != context["identity"]["profile_binding"]
                    or binding.get("account_id") != context["identity"]["account_id"]
                    or binding.get("receipt_hash") != self._user_uat_digest(receipt)
                    or binding_hash != self._user_uat_digest(binding)):
                return
            try:
                stored = owner["store"].load_control_receipt(
                    action="resume", control_key=control_key,
                )
                ledger_receipt = owner["ledger"].command_receipt(control_key)
                scheduler_receipt = owner["paper_application"]._scheduler.control_receipt(
                    control_key, "ACTIVATE",
                )
            except Exception:
                return
            if (stored != receipt or ledger_receipt.get("status") != "COMMITTED"
                    or ledger_receipt.get("request", {}).get("payload") != {"action": "resume"}
                    or scheduler_receipt is None):
                return
            context["start_control_key"] = control_key

    def _user_uat_start_response_options(
        self, *, context: dict[str, Any], owner: dict[str, Any], task_id: str,
    ) -> list[dict[str, Any]]:
        receipt = context.get("start_response_receipt")
        if (type(receipt) is not dict
                or type(receipt.get("command_key")) is not str
                or receipt.get("response_status") != "ALREADY_ACTIVE"
                or type(receipt.get("response_sha256")) is not str
                or re.fullmatch(r"[0-9a-f]{64}", receipt["response_sha256"]) is None):
            return []
        try:
            state = owner["paper_application"].status()
            if not owner["application"]._is_safely_active(state):
                return []
        except Exception:
            return []
        ref = "workbench-start-response:" + receipt["command_key"]
        return [self._user_uat_issue_option(
            context=context, owner=owner, task_id=task_id,
            source_ref=ref,
            label="启动请求确认模拟盘已在运行",
            operation_receipt_sha256=receipt["response_sha256"],
            proof={"kind": "START_RESPONSE",
                   "command_key": receipt["command_key"],
                   "response_sha256": receipt["response_sha256"]},
        )]

    def _user_uat_issue_option(
        self, *, context: dict[str, Any], owner: dict[str, Any], task_id: str,
        source_ref: str, label: str, operation_receipt_sha256: str,
        content_receipt_ref: str | None = None,
        content_receipt_sha256: str | None = None,
        proof: dict[str, Any],
        allowed_outcomes: tuple[str, ...] = ("COMPLETED", "BLOCKED", "NEEDS_GUIDANCE"),
    ) -> dict[str, Any]:
        token = secrets.token_urlsafe(32)
        entry = {
            "context_id": context["context_id"],
            "task_id": task_id,
            "attempt_id": str(uuid.uuid4()),
            "candidate_fingerprint": context["candidate_fingerprint"],
            "installation_instance_fingerprint": context["installation_instance_fingerprint"],
            "identity": dict(context["identity"]),
            "identity_digests": dict(context["identity_digests"]),
            "source_ref": source_ref,
            "label": label[:180],
            "operation_receipt_ref": source_ref,
            "operation_receipt_sha256": operation_receipt_sha256,
            "content_receipt_ref": content_receipt_ref,
            "content_receipt_sha256": content_receipt_sha256,
            "proof": proof,
            "allowed_outcomes": list(allowed_outcomes),
            "issued_time_evidence": dict(owner["time_evidence"]),
            "confirmed_payload_sha256": None,
            "confirmation_response": None,
        }
        self._user_uat_tokens[token] = entry
        self._user_uat_tokens.move_to_end(token)
        while len(self._user_uat_tokens) > 64:
            self._user_uat_tokens.popitem(last=False)
        return {
            "selection_token": token,
            "source_ref": source_ref,
            "label": entry["label"],
            "allowed_outcomes": list(allowed_outcomes),
        }

    @staticmethod
    def _user_uat_blocker_projection(state: object) -> dict[str, Any] | None:
        if type(state) is not dict:
            return None
        status = state.get("status")
        reasons = state.get("reasons")
        reason_codes = []
        if type(reasons) is list:
            reason_codes = [
                value for value in reasons
                if type(value) is str and re.fullmatch(r"[A-Z][A-Z0-9_]{0,95}", value)
            ][:32]
        if (status == "READY" and not reason_codes
                or status not in {"NOT_READY", "BLOCKED", "FAILED"} and not reason_codes):
            return None
        if type(status) is not str or re.fullmatch(r"[A-Z][A-Z0-9_]{0,63}", status) is None:
            return None
        return {
            "schema": "AQN-PAPER-USER-UAT-BLOCKED-STATE/1",
            "status": status,
            "reason_codes": reason_codes,
        }

    def _user_uat_blocker_options(
        self, *, context: dict[str, Any], owner: dict[str, Any], task_id: str,
    ) -> list[dict[str, Any]]:
        try:
            state = owner["paper_application"].status()
        except Exception:
            return []
        projection = self._user_uat_blocker_projection(state)
        if projection is None:
            return []
        digest = self._user_uat_digest(projection)
        source_ref = f"paper-status-blocker:{owner['session_sequence']}:{digest[:16]}"
        return [self._user_uat_issue_option(
            context=context, owner=owner, task_id=task_id,
            source_ref=source_ref,
            label="模拟盘当前未就绪状态",
            operation_receipt_sha256=digest,
            proof={"kind": "BLOCKER_STATE", "status_sha256": digest},
            allowed_outcomes=("BLOCKED", "NEEDS_GUIDANCE"),
        )]

    def _user_uat_control_options(
        self, *, context: dict[str, Any], owner: dict[str, Any], task_id: str,
    ) -> list[dict[str, str]]:
        expected_action = {
            "START": "resume", "RESUME": "resume",
            "PAUSE_OR_EMERGENCY": "pause",
        }[task_id]
        result = []
        for key, kind, body, binding_hash, sequence in owner["rows"]:
            binding = body.get("binding") if type(body) is dict else None
            receipt = body.get("receipt") if type(body) is dict else None
            control_key = binding.get("control_key") if type(binding) is dict else None
            if (kind != "CONTROL" or type(sequence) is not int
                    or sequence <= context["session_sequence"]
                    or type(binding) is not dict or type(receipt) is not dict
                    or binding.get("action") != expected_action
                    or binding.get("session_id") != context["identity"]["session_id"]
                    or binding.get("profile_binding") != context["identity"]["profile_binding"]
                    or binding.get("account_id") != context["identity"]["account_id"]
                    or binding.get("mode") != "PAPER"
                    or self._user_uat_digest(binding) != binding_hash
                    or binding.get("receipt_hash") != self._user_uat_digest(receipt)
                    or type(control_key) is not str):
                continue
            if task_id == "START":
                if control_key != context.get("start_control_key"):
                    continue
                matches = control_key.startswith("terminal:start:") and control_key.endswith(":resume")
            elif task_id == "RESUME":
                matches = control_key.startswith("terminal:resume:")
            else:
                matches = control_key.startswith("terminal:pause:")
            if not matches or key != "control:" + expected_action + ":" + control_key:
                continue
            try:
                stored_receipt = owner["store"].load_control_receipt(
                    action=expected_action, control_key=control_key,
                )
                ledger_receipt = owner["ledger"].command_receipt(control_key)
                scheduler_action = "ACTIVATE" if expected_action == "resume" else "PAUSE"
                scheduler_receipt = owner["paper_application"]._scheduler.control_receipt(
                    control_key, scheduler_action,
                )
            except Exception:
                continue
            if (stored_receipt != receipt
                    or ledger_receipt.get("status") != "COMMITTED"
                    or ledger_receipt.get("request", {}).get("payload") != {"action": expected_action}
                    or scheduler_receipt is None):
                continue
            row_ref = f"session-control:{sequence}"
            result.append(self._user_uat_issue_option(
                context=context, owner=owner, task_id=task_id,
                source_ref=row_ref,
                label={
                    "START": "本次启动回执",
                    "RESUME": "本次恢复回执",
                    "PAUSE_OR_EMERGENCY": "本次暂停回执",
                }[task_id],
                operation_receipt_sha256=binding_hash,
                proof={"kind": "CONTROL", "sequence": sequence,
                       "key": key, "binding_sha256": binding_hash,
                       "control_key": control_key, "action": expected_action},
            ))
        return result[:16]

    def _user_uat_research_options(
        self, *, context: dict[str, Any], owner: dict[str, Any], task_id: str,
    ) -> list[dict[str, str]]:
        result = []
        for key, kind, body, binding_hash, sequence in owner["rows"]:
            binding = body.get("binding") if type(body) is dict else None
            persisted = body.get("result") if type(body) is dict else None
            if (kind != "RESEARCH" or type(sequence) is not int
                    or sequence <= context["session_sequence"]
                    or type(binding) is not dict or type(persisted) is not dict
                    or self._user_uat_digest(binding) != binding_hash
                    or binding.get("session_id") != context["identity"]["session_id"]
                    or binding.get("profile_binding") != context["identity"]["profile_binding"]
                    or binding.get("account_id") != context["identity"]["account_id"]
                    or binding.get("mode") != "PAPER"
                    or binding.get("result_id") != persisted.get("result_id")
                    or binding.get("result_fingerprint") != body.get("result_fingerprint")
                    or key != "research:" + str(binding.get("result_id"))):
                continue
            content_digest = self._user_uat_digest(persisted)
            result_id = str(binding["result_id"])
            row_ref = f"session-research:{sequence}"
            result.append(self._user_uat_issue_option(
                context=context, owner=owner, task_id=task_id,
                source_ref=row_ref,
                label="本次已保存的研究结果",
                operation_receipt_sha256=binding_hash,
                content_receipt_ref=f"research-result:{result_id}",
                content_receipt_sha256=content_digest,
                proof={"kind": "RESEARCH", "sequence": sequence,
                       "key": key, "binding_sha256": binding_hash,
                       "result_id": result_id, "content_sha256": content_digest},
            ))
        return result[-16:]

    def _user_uat_review_options(
        self, *, context: dict[str, Any], owner: dict[str, Any], task_id: str,
    ) -> list[dict[str, str]]:
        result = []
        prefix = context["context_id"] + ":"
        for snapshot_key, snapshot in tuple(self._user_uat_review_snapshots.items()):
            if (not snapshot_key.startswith(prefix)
                    or type(snapshot) is not dict
                    or snapshot.get("context_id") != context["context_id"]
                    or type(snapshot.get("review_id")) is not str):
                continue
            report = snapshot.get("report")
            if (type(report) is not dict
                    or report.get("account_id") != context["identity"]["account_id"]
                    or snapshot.get("report_sha256") != self._user_uat_digest(report)):
                continue
            ref = f"account-review:{snapshot['review_id']}"
            result.append(self._user_uat_issue_option(
                context=context, owner=owner, task_id=task_id,
                source_ref=ref,
                label=f"已打开的复盘报告 · {report.get('date') or '本次报告'}",
                operation_receipt_sha256=snapshot["report_sha256"],
                content_receipt_ref=ref,
                content_receipt_sha256=snapshot["report_sha256"],
                proof={"kind": "REVIEW", "review_id": snapshot["review_id"],
                       "report_sha256": snapshot["report_sha256"],
                       "observed_sequence": snapshot["observed_sequence"]},
            ))
        return result[-16:]

    def _user_uat_evidence_options(self, payload: object) -> dict[str, Any]:
        if (type(payload) is not dict
                or set(payload) != {"schema", "task_id"}
                or payload.get("schema") != "AQN-PAPER-USER-UAT-EVIDENCE-OPTIONS-REQUEST/1"):
            raise BootstrapApplicationError("PAPER_USER_UAT_EVIDENCE_OPTIONS_REQUEST_INVALID")
        task_id = self._user_uat_task_id(payload.get("task_id"))
        with self._user_uat_lock:
            context, owner = self._user_uat_current_owner()
            if task_id in {"START", "PAUSE_OR_EMERGENCY", "RESUME"}:
                options = self._user_uat_control_options(
                    context=context, owner=owner, task_id=task_id,
                )
                if task_id == "START":
                    options.extend(self._user_uat_start_response_options(
                        context=context, owner=owner, task_id=task_id,
                    ))
            elif task_id == "EXPLAIN_ROUND":
                options = self._user_uat_research_options(
                    context=context, owner=owner, task_id=task_id,
                )
            elif task_id == "VIEW_ORDERS":
                state = owner["ledger"].snapshot()
                if state.get("account_id") != context["identity"]["account_id"]:
                    raise BootstrapApplicationError("PAPER_USER_UAT_LEDGER_ACCOUNT_MISMATCH")
                version = state.get("version")
                if type(version) is not int or version < 0:
                    raise BootstrapApplicationError("PAPER_USER_UAT_LEDGER_VERSION_INVALID")
                digest = self._user_uat_digest(state)
                options = [self._user_uat_issue_option(
                    context=context, owner=owner, task_id=task_id,
                    source_ref=f"ledger-snapshot:{version}",
                    label=f"当前订单与账本 · 版本 {version} · {len(state.get('orders', {}))} 笔订单",
                    operation_receipt_sha256=digest,
                    content_receipt_ref=f"ledger-content:{version}",
                    content_receipt_sha256=digest,
                    proof={"kind": "LEDGER", "version": version,
                           "content_sha256": digest},
                )]
            else:
                options = self._user_uat_review_options(
                    context=context, owner=owner, task_id=task_id,
                )
            options.extend(self._user_uat_blocker_options(
                context=context, owner=owner, task_id=task_id,
            ))
            return {
                "schema": "AQN-PAPER-USER-UAT-EVIDENCE-OPTIONS/1",
                "task_id": task_id,
                "status": "READY" if options else "NO_CURRENT_EVIDENCE",
                "options": options,
                "blockers": [] if options else ["CURRENT_OWNER_EVIDENCE_NOT_FOUND"],
                "assessment": "OWNER_VERIFIED_SELECTION_ONLY",
            }

    def _user_uat_revalidate_source(
        self, *, context: dict[str, Any], owner: dict[str, Any], entry: dict[str, Any],
    ) -> None:
        proof = entry.get("proof")
        if type(proof) is not dict:
            raise BootstrapApplicationError("PAPER_USER_UAT_EVIDENCE_INVALID")
        kind = proof.get("kind")
        if kind == "START_RESPONSE":
            receipt = context.get("start_response_receipt")
            if (type(receipt) is not dict
                    or receipt.get("command_key") != proof.get("command_key")
                    or receipt.get("response_status") != "ALREADY_ACTIVE"
                    or receipt.get("response_sha256") != proof.get("response_sha256")):
                raise BootstrapApplicationError("PAPER_USER_UAT_EVIDENCE_STALE")
            try:
                state = owner["paper_application"].status()
                if not owner["application"]._is_safely_active(state):
                    raise BootstrapApplicationError("PAPER_USER_UAT_EVIDENCE_STALE")
            except BootstrapApplicationError:
                raise
            except Exception:
                raise BootstrapApplicationError("PAPER_USER_UAT_EVIDENCE_STALE") from None
            return
        if kind in {"CONTROL", "RESEARCH"}:
            row = next((item for item in owner["rows"]
                        if item[0] == proof.get("key")
                        and item[4] == proof.get("sequence")), None)
            if row is None:
                raise BootstrapApplicationError("PAPER_USER_UAT_EVIDENCE_STALE")
            key, row_kind, body, binding_hash, sequence = row
            binding = body.get("binding") if type(body) is dict else None
            if (row_kind != kind or type(binding) is not dict
                    or binding_hash != proof.get("binding_sha256")
                    or self._user_uat_digest(binding) != binding_hash
                    or sequence <= context["session_sequence"]
                    or binding.get("session_id") != context["identity"]["session_id"]
                    or binding.get("profile_binding") != context["identity"]["profile_binding"]
                    or binding.get("account_id") != context["identity"]["account_id"]):
                raise BootstrapApplicationError("PAPER_USER_UAT_EVIDENCE_STALE")
            if kind == "CONTROL":
                receipt = body.get("receipt")
                if (type(receipt) is not dict
                        or binding.get("action") != proof.get("action")
                        or binding.get("control_key") != proof.get("control_key")
                        or binding.get("receipt_hash") != self._user_uat_digest(receipt)
                        or owner["store"].load_control_receipt(
                            action=proof["action"], control_key=proof["control_key"],
                        ) != receipt):
                    raise BootstrapApplicationError("PAPER_USER_UAT_EVIDENCE_STALE")
                ledger_receipt = owner["ledger"].command_receipt(proof["control_key"])
                scheduler_action = "ACTIVATE" if proof["action"] == "resume" else "PAUSE"
                scheduler_receipt = owner["paper_application"]._scheduler.control_receipt(
                    proof["control_key"], scheduler_action,
                )
                if (ledger_receipt.get("status") != "COMMITTED"
                        or ledger_receipt.get("request", {}).get("payload")
                            != {"action": proof["action"]}
                        or scheduler_receipt is None):
                    raise BootstrapApplicationError("PAPER_USER_UAT_EVIDENCE_STALE")
            else:
                persisted = body.get("result")
                if (type(persisted) is not dict
                        or binding.get("result_id") != proof.get("result_id")
                        or key != "research:" + str(proof.get("result_id"))
                        or self._user_uat_digest(persisted) != proof.get("content_sha256")
                        or binding.get("result_fingerprint") != body.get("result_fingerprint")):
                    raise BootstrapApplicationError("PAPER_USER_UAT_EVIDENCE_STALE")
            return
        if kind == "LEDGER":
            state = owner["ledger"].snapshot()
            if (state.get("account_id") != context["identity"]["account_id"]
                    or state.get("version") != proof.get("version")
                    or self._user_uat_digest(state) != proof.get("content_sha256")):
                raise BootstrapApplicationError("PAPER_USER_UAT_EVIDENCE_STALE")
            return
        if kind == "REVIEW":
            report_id = proof.get("review_id")
            if type(report_id) is not str:
                raise BootstrapApplicationError("PAPER_USER_UAT_EVIDENCE_INVALID")
            report_result = self._account_review_action(
                "account_review_get", {"review_id": report_id},
            )
            report = report_result.get("report") if isinstance(report_result, Mapping) else None
            if (type(report) is not dict
                    or report.get("account_id") != context["identity"]["account_id"]
                    or self._user_uat_digest(report) != proof.get("report_sha256")):
                raise BootstrapApplicationError("PAPER_USER_UAT_EVIDENCE_STALE")
            return
        if kind == "BLOCKER_STATE":
            try:
                current = owner["paper_application"].status()
            except Exception:
                raise BootstrapApplicationError("PAPER_USER_UAT_EVIDENCE_STALE") from None
            projection = self._user_uat_blocker_projection(current)
            if (projection is None
                    or self._user_uat_digest(projection) != proof.get("status_sha256")):
                raise BootstrapApplicationError("PAPER_USER_UAT_EVIDENCE_STALE")
            return
        raise BootstrapApplicationError("PAPER_USER_UAT_EVIDENCE_INVALID")

    def _user_uat_confirm_task(self, payload: object) -> dict[str, Any]:
        expected = {
            "schema", "task_id", "outcome", "user_note", "evidence_token",
        }
        if (type(payload) is not dict or set(payload) != expected
                or payload.get("schema") != "AQN-PAPER-USER-UAT-TASK-CONFIRM-REQUEST/1"):
            raise BootstrapApplicationError("PAPER_USER_UAT_TASK_CONFIRM_REQUEST_INVALID")
        task_id = self._user_uat_task_id(payload.get("task_id"))
        outcome = payload.get("outcome")
        note = payload.get("user_note")
        token = payload.get("evidence_token")
        if type(outcome) is not str or outcome not in {
            "COMPLETED", "BLOCKED", "NEEDS_GUIDANCE",
        }:
            raise BootstrapApplicationError("PAPER_USER_UAT_OUTCOME_INVALID")
        if (type(note) is not str or len(note) > 500
                or (note and not note.isprintable())
                or (outcome != "COMPLETED" and not note.strip())):
            raise BootstrapApplicationError("PAPER_USER_UAT_NOTE_INVALID")
        if (type(token) is not str or not 16 <= len(token) <= 128
                or re.fullmatch(r"[A-Za-z0-9_-]+", token) is None):
            raise BootstrapApplicationError("PAPER_USER_UAT_EVIDENCE_TOKEN_INVALID")
        request_digest = self._user_uat_digest({
            "task_id": task_id, "outcome": outcome, "user_note": note,
        })
        with self._user_uat_lock:
            entry = self._user_uat_tokens.get(token)
            if type(entry) is not dict:
                raise BootstrapApplicationError("PAPER_USER_UAT_EVIDENCE_TOKEN_UNKNOWN_OR_EVICTED")
            if entry.get("task_id") != task_id:
                raise BootstrapApplicationError("PAPER_USER_UAT_EVIDENCE_TOKEN_TASK_MISMATCH")
            allowed_outcomes = entry.get("allowed_outcomes")
            if (type(allowed_outcomes) is not list or outcome not in allowed_outcomes
                    or (type(entry.get("proof")) is dict
                        and entry["proof"].get("kind") == "BLOCKER_STATE"
                        and outcome == "COMPLETED")):
                raise BootstrapApplicationError("PAPER_USER_UAT_BLOCKER_COMPLETION_FORBIDDEN")
            context, owner = self._user_uat_current_owner()
            if (entry.get("context_id") != context.get("context_id")
                    or entry.get("candidate_fingerprint") != context.get("candidate_fingerprint")
                    or entry.get("installation_instance_fingerprint")
                        != context.get("installation_instance_fingerprint")
                    or entry.get("identity") != context.get("identity")):
                raise BootstrapApplicationError("PAPER_USER_UAT_EVIDENCE_TOKEN_CONTEXT_MISMATCH")
            installed = self._user_uat_inspect_installed_candidate()
            if (installed.get("status") != "IDENTITY_VERIFIED_ONLY"
                    or installed.get("candidate_fingerprint_sha256")
                        != context["candidate_fingerprint"]
                    or installed.get("installation_instance_fingerprint_sha256")
                        != context["installation_instance_fingerprint"]):
                self._user_uat_clear_ephemeral()
                raise BootstrapApplicationError("PAPER_USER_UAT_CANDIDATE_CHANGED")
            if entry.get("confirmed_payload_sha256") is not None:
                if entry["confirmed_payload_sha256"] != request_digest:
                    raise BootstrapApplicationError("PAPER_USER_UAT_EVIDENCE_TOKEN_REPLAY_CONFLICT")
                return dict(entry["confirmation_response"])
            current_time = owner["time_evidence"]
            issued_time = entry.get("issued_time_evidence")
            try:
                issued_lower = datetime.fromisoformat(issued_time["lower"])
                current_lower = datetime.fromisoformat(current_time["lower"])
            except (TypeError, KeyError, ValueError):
                raise BootstrapApplicationError("PAPER_USER_UAT_TIME_EVIDENCE_INVALID") from None
            if (type(issued_time) is not dict
                    or issued_time.get("clock_origin") != current_time.get("clock_origin")
                    or current_lower < issued_lower):
                self._user_uat_clear_ephemeral()
                raise BootstrapApplicationError("PAPER_USER_UAT_TRUSTED_CLOCK_CHANGED")
            self._user_uat_revalidate_source(
                context=context, owner=owner, entry=entry,
            )
            try:
                written = owner["store"].record_user_uat_task_confirmation(
                    task_id=task_id,
                    attempt_id=entry["attempt_id"],
                    candidate_fingerprint=context["candidate_fingerprint"],
                    identity_context=context["identity"],
                    outcome=outcome,
                    operation_receipt_ref=entry["operation_receipt_ref"],
                    operation_receipt_sha256=entry["operation_receipt_sha256"],
                    content_receipt_ref=entry["content_receipt_ref"],
                    content_receipt_sha256=entry["content_receipt_sha256"],
                    user_note=note,
                    time_evidence=current_time,
                )
                records = owner["store"].read_user_uat_records()
            except Exception as exc:
                raise BootstrapApplicationError(
                    self._user_uat_safe_code(exc, "PAPER_USER_UAT_RECORD_WRITE_FAILED")
                ) from None
            observed = next((item for item in records["task_confirmations"]
                             if item.get("task_id") == task_id
                             and item.get("attempt_id") == entry["attempt_id"]), None)
            if (type(written) is not dict or written.get("status") != "USER_REPORTED"
                    or type(observed) is not dict
                    or observed.get("profile_binding_status") != "CURRENT"
                    or observed.get("candidate_fingerprint") != context["candidate_fingerprint"]
                    or observed.get("identity_digests") != context["identity_digests"]):
                raise BootstrapApplicationError("PAPER_USER_UAT_RECORD_VERIFY_FAILED")
            response = {
                "schema": "AQN-PAPER-USER-UAT-TASK-CONFIRMATION/1",
                "status": "USER_REPORTED",
                "task_id": task_id,
                "attempt_id": entry["attempt_id"],
                "record_key": written.get("record_key"),
                "record_sha256": observed.get("record_sha256"),
                "assessment": "USER_REPORTED_ONLY",
                "execution_authority": False,
            }
            entry["confirmed_payload_sha256"] = request_digest
            entry["confirmation_response"] = response
            self._user_uat_tokens.move_to_end(token)
            return dict(response)

    def _user_uat_observation_not_ready(self, reason: str) -> dict[str, Any]:
        from aq_next.paper_natural_observation import (
            REPORT_SCHEMA, REQUIRED_NATURAL_TRADING_DAYS,
        )

        return {
            "schema": REPORT_SCHEMA,
            "status": "NOT_READY",
            "observation_days": [],
            "complete_natural_trading_days": None,
            "required_natural_trading_days": REQUIRED_NATURAL_TRADING_DAYS,
            "technical_acceptance": "NOT_ESTABLISHED",
            "user_acceptance": "NOT_ESTABLISHED",
            "reasons": [reason],
        }

    def _user_uat_read_natural_observation(
        self, context: Mapping[str, Any], owner: Mapping[str, Any],
    ) -> dict[str, Any]:
        from aq_next.paper_natural_observation import REPORT_SCHEMA

        paper = owner.get("paper_application")
        reader = getattr(paper, "inspect_natural_day_observation", None)
        if not callable(reader):
            raise BootstrapApplicationError("PAPER_USER_UAT_NATURAL_OBSERVATION_OWNER_UNAVAILABLE")
        try:
            report = reader()
        except Exception as exc:
            raise BootstrapApplicationError(
                self._user_uat_safe_code(exc, "PAPER_USER_UAT_NATURAL_OBSERVATION_READ_FAILED")
            ) from None
        if (type(report) is not dict or report.get("schema") != REPORT_SCHEMA
                or report.get("status") not in {"NOT_READY", "INCOMPLETE", "COVERAGE_ESTABLISHED"}
                or report.get("technical_acceptance") != "NOT_ESTABLISHED"
                or report.get("user_acceptance") != "NOT_ESTABLISHED"):
            raise BootstrapApplicationError("PAPER_USER_UAT_NATURAL_OBSERVATION_INVALID")

        candidate = report.get("candidate")
        if (not isinstance(candidate, Mapping)
                or candidate.get("status") != "IDENTITY_VERIFIED_ONLY"
                or candidate.get("candidate_fingerprint_sha256")
                    != context.get("candidate_fingerprint")
                or candidate.get("installation_instance_fingerprint_sha256")
                    != context.get("installation_instance_fingerprint")):
            raise BootstrapApplicationError("CURRENT_CANDIDATE_CHANGED_OR_NOT_ESTABLISHED")
        identity = context.get("identity")
        if (type(identity) is not dict
                or report.get("identity_context_sha256") != self._user_uat_digest(identity)):
            raise BootstrapApplicationError("PAPER_USER_UAT_CONTEXT_CHANGED")
        return report

    @staticmethod
    def _user_uat_current_technical_review(
        context: Mapping[str, Any], owner: Mapping[str, Any],
    ) -> Mapping[str, Any] | None:
        candidate = context.get("candidate_fingerprint")
        instance = context.get("installation_instance_fingerprint")
        identity = context.get("identity")
        digests = context.get("identity_digests")
        technical = owner.get("technical_reviews")
        rows = technical.get("records") if isinstance(technical, Mapping) else None
        if (type(candidate) is not str or type(instance) is not str
                or type(identity) is not dict or type(digests) is not dict
                or type(rows) is not list):
            return None
        matches = []
        for item in rows:
            if not isinstance(item, Mapping):
                continue
            report_record = item.get("report")
            review = report_record.get("review") if isinstance(report_record, Mapping) else None
            if (
                item.get("profile_binding_status") == "CURRENT"
                and item.get("source") == "REVIEWER_ATTESTED"
                and item.get("conclusion") == "POSITIVE_REVIEWER_ATTESTED"
                and item.get("candidate_fingerprint") == candidate
                and item.get("installation_instance_fingerprint") == instance
                and item.get("identity_digests") == digests
                and isinstance(review, Mapping)
                and review.get("identity_context") == identity
                and review.get("candidate") == {
                    "candidate_fingerprint_sha256": candidate,
                    "installation_instance_fingerprint_sha256": instance,
                }
                and type(item.get("record_sha256")) is str
                and re.fullmatch(r"[0-9a-f]{64}", item["record_sha256"]) is not None
            ):
                matches.append(item)
        return max(matches, key=lambda item: item.get("sequence", 0)) if matches else None

    @staticmethod
    def _user_uat_final_task_refs(task_confirmations: list[Mapping[str, Any]]) -> list[dict[str, str]]:
        task_ids = (
            "START", "EXPLAIN_ROUND", "VIEW_ORDERS",
            "PAUSE_OR_EMERGENCY", "RESUME", "REVIEW",
        )
        selected = {}
        for item in task_confirmations:
            task_id = item.get("task_id")
            if item.get("outcome") != "COMPLETED" or task_id not in task_ids:
                continue
            if (type(item.get("attempt_id")) is not str
                    or type(item.get("report_sha256")) is not str
                    or re.fullmatch(r"[0-9a-f]{64}", item["report_sha256"]) is None):
                continue
            previous = selected.get(task_id)
            if previous is None or item.get("sequence", 0) > previous.get("sequence", 0):
                selected[task_id] = item
        if set(selected) != set(task_ids):
            return []
        return [{
            "task_id": task_id,
            "attempt_id": selected[task_id]["attempt_id"],
            "report_sha256": selected[task_id]["report_sha256"],
        } for task_id in task_ids]

    def _user_uat_readiness_projection(
        self,
        task_confirmations: list[Mapping[str, Any]],
        natural_observation: Mapping[str, Any],
        technical_review: Mapping[str, Any] | None,
    ) -> dict[str, Any]:
        from aq_next.paper_natural_observation import REQUIRED_NATURAL_TRADING_DAYS

        task_refs = self._user_uat_final_task_refs(task_confirmations)
        blockers = []
        if not task_refs:
            blockers.append("USER_TASK_CONFIRMATION_REFERENCES_INVALID")
            completed = {
                item.get("task_id") for item in task_confirmations
                if item.get("outcome") == "COMPLETED"
            }
            blockers.extend(
                "USER_TASK_" + task_id + "_NOT_COMPLETED"
                for task_id in (
                    "START", "EXPLAIN_ROUND", "VIEW_ORDERS",
                    "PAUSE_OR_EMERGENCY", "RESUME", "REVIEW",
                ) if task_id not in completed
            )
        review_ready = (
            isinstance(technical_review, Mapping)
            and technical_review.get("source") == "REVIEWER_ATTESTED"
            and technical_review.get("conclusion") == "POSITIVE_REVIEWER_ATTESTED"
            and type(technical_review.get("record_sha256")) is str
            and re.fullmatch(r"[0-9a-f]{64}", technical_review["record_sha256"]) is not None
        )
        if not review_ready:
            blockers.append("SAME_CANDIDATE_TECHNICAL_ACCEPTANCE_NOT_ESTABLISHED")

        formal = natural_observation.get("formal_acceptance_window")
        formal = formal if isinstance(formal, Mapping) else {}
        formal_status = formal.get("status")
        if not review_ready or formal_status != "COVERAGE_ESTABLISHED":
            blockers.append("FORMAL_FIVE_DAY_ACCEPTANCE_WINDOW_NOT_ESTABLISHED")
            days = formal.get("days")
            if isinstance(days, list):
                for day in days:
                    if not isinstance(day, Mapping) or day.get("status") == "COMPLETE":
                        continue
                    day_reasons = day.get("reasons")
                    if isinstance(day_reasons, list):
                        blockers.extend(
                            reason for reason in day_reasons
                            if type(reason) is str
                            and re.fullmatch(r"[A-Z][A-Z0-9_]{0,95}", reason)
                        )
        if natural_observation.get("status") == "NOT_READY":
            blockers.append("NATURAL_DAY_OBSERVATION_NOT_ESTABLISHED")
            reasons = natural_observation.get("reasons")
            if isinstance(reasons, list):
                blockers.extend(
                    reason for reason in reasons
                    if type(reason) is str and re.fullmatch(r"[A-Z][A-Z0-9_]{0,95}", reason)
                )
        eligible_days = formal.get("eligible_days") if review_ready else "NOT_ESTABLISHED"
        if type(eligible_days) is not int or eligible_days < 0:
            eligible_days = "NOT_ESTABLISHED"
        if (review_ready and formal_status == "COVERAGE_ESTABLISHED"
                and eligible_days < REQUIRED_NATURAL_TRADING_DAYS):
            blockers.append("FIVE_COMPLETE_NATURAL_TRADING_DAYS_NOT_ESTABLISHED")
        return {
            "schema": "AQN-PAPER-USER-UAT-READINESS/1",
            "status": "READY" if not blockers else "BLOCKED",
            "technical_acceptance": "REVIEWER_ATTESTED" if review_ready else "NOT_ESTABLISHED",
            "recorded_observation_status": natural_observation.get("status", "NOT_READY"),
            "recorded_complete_natural_trading_days": (
                natural_observation.get("complete_natural_trading_days")
                if type(natural_observation.get("complete_natural_trading_days")) is int
                and natural_observation.get("complete_natural_trading_days") >= 0 else None
            ),
            "required_recorded_natural_trading_days": REQUIRED_NATURAL_TRADING_DAYS,
            "eligible_days": eligible_days,
            "required_eligible_days": REQUIRED_NATURAL_TRADING_DAYS,
            "formal_acceptance_status": formal_status or "NOT_ESTABLISHED",
            "technical_review_record_sha256": (
                technical_review.get("record_sha256") if review_ready else None
            ),
            "natural_observation_sha256": (
                self._user_uat_digest(natural_observation) if review_ready else None
            ),
            "task_attempt_refs": task_refs,
            "blockers": list(dict.fromkeys(blockers)),
        }

    def _user_uat_read_records(self, payload: object) -> dict[str, Any]:
        if (type(payload) is not dict or set(payload) != {"schema"}
                or payload.get("schema") != "AQN-PAPER-USER-UAT-READ-REQUEST/1"):
            raise BootstrapApplicationError("PAPER_USER_UAT_READ_REQUEST_INVALID")
        application = require_issued_bootstrap_application(self.application)
        from aq_next.paper_session import PaperSessionStore
        try:
            paper = application.paper_application
            if paper is not None:
                from aq_next.paper_application import require_issued_paper_application
                paper = require_issued_paper_application(paper)
                store = getattr(getattr(paper, "_runtime", None), "_session_store", None)
                if type(store) is not PaperSessionStore:
                    raise BootstrapApplicationError("PAPER_USER_UAT_SESSION_OWNER_UNAVAILABLE")
            else:
                configuration = application.account_configuration()
                digest = configuration.get("digest") if isinstance(configuration, Mapping) else None
                if type(digest) is not str or re.fullmatch(r"[0-9a-f]{64}", digest) is None:
                    raise BootstrapApplicationError("PAPER_USER_UAT_SESSION_OWNER_UNAVAILABLE")
                store = PaperSessionStore(
                    application.profile_dir,
                    profile_lease=application._profile_lease,
                    configuration_digest=digest,
                )
            records = store.read_user_uat_records()
        except BootstrapApplicationError:
            raise
        except Exception as exc:
            raise BootstrapApplicationError(
                self._user_uat_safe_code(exc, "PAPER_USER_UAT_RECORD_READ_FAILED")
            ) from None

        context = None
        owner = None
        observation_error = "PAPER_USER_UAT_CANDIDATE_CONTEXT_REQUIRED"
        try:
            with self._user_uat_lock:
                context, owner = self._user_uat_current_owner()
                observation_error = "PAPER_USER_UAT_NATURAL_OBSERVATION_OWNER_UNAVAILABLE"
                try:
                    natural_observation = self._user_uat_read_natural_observation(context, owner)
                except BootstrapApplicationError as exc:
                    observation_error = exc.code
                    if exc.code in {
                        "CURRENT_CANDIDATE_CHANGED_OR_NOT_ESTABLISHED",
                        "PAPER_USER_UAT_CONTEXT_CHANGED",
                    }:
                        self._user_uat_clear_ephemeral()
                        context = None
                        owner = None
                    natural_observation = None
        except BootstrapApplicationError as exc:
            context = None
            owner = None
            observation_error = exc.code
            natural_observation = None

        if natural_observation is None:
            natural_observation = self._user_uat_observation_not_ready(observation_error)

        def matches_current(record: Mapping[str, Any]) -> bool:
            return bool(
                context is not None
                and record.get("profile_binding_status") == "CURRENT"
                and record.get("candidate_fingerprint") == context["candidate_fingerprint"]
                and record.get("identity_digests") == context["identity_digests"]
                and record.get("origin_profile_binding") == context["identity"]["profile_binding"]
            )

        current_tasks = [item for item in records["task_confirmations"] if matches_current(item)]
        history_tasks = [item for item in records["task_confirmations"] if not matches_current(item)]
        current_finals = [
            item for item in records["final_acceptances"]
            if matches_current(item)
            and item.get("installation_instance_fingerprint")
                == (context.get("installation_instance_fingerprint") if context else None)
        ]
        history_finals = [item for item in records["final_acceptances"] if item not in current_finals]
        technical_review = (
            self._user_uat_current_technical_review(context, owner)
            if context is not None and owner is not None else None
        )
        readiness = self._user_uat_readiness_projection(
            current_tasks, natural_observation, technical_review,
        )
        accepted = next((item for item in reversed(current_finals) if item.get("decision") == "ACCEPT"), None)
        final_token = None
        if readiness["status"] == "READY" and accepted is None and context is not None and owner is not None:
            formal = natural_observation.get("formal_acceptance_window", {})
            binding = {
                "candidate_fingerprint": context["candidate_fingerprint"],
                "installation_instance_fingerprint": context["installation_instance_fingerprint"],
                "identity": dict(context["identity"]),
                "technical_acceptance_sha256": technical_review["record_sha256"],
                "natural_observation_sha256": self._user_uat_digest(natural_observation),
                "formal_days": [
                    {"trading_day": row["trading_day"], "day_sha256": row["day_sha256"]}
                    for row in formal.get("days", ())
                ],
                "task_attempt_refs": readiness["task_attempt_refs"],
            }
            final_token = secrets.token_urlsafe(32)
            self._user_uat_final_tokens[final_token] = {
                "context_id": context["context_id"],
                "attempt_id": str(uuid.uuid4()),
                "binding": binding,
                "confirmed_payload_sha256": None,
                "confirmation_response": None,
            }
            self._user_uat_final_tokens.move_to_end(final_token)
            while len(self._user_uat_final_tokens) > 16:
                self._user_uat_final_tokens.popitem(last=False)
        return {
            "schema": "AQN-PAPER-USER-UAT-READ-RESPONSE/1",
            "status": "READ_ONLY",
            "scope": records["scope"],
            "integrity": records["integrity"],
            "assessment": "USER_REPORTED_ONLY",
            "current": {
                "task_confirmations": current_tasks,
                "final_acceptances": current_finals,
            },
            "history": {
                "task_confirmations": history_tasks,
                "final_acceptances": history_finals,
            },
            "technical_acceptance": readiness["technical_acceptance"],
            "natural_day_observation": natural_observation,
            "readiness": readiness,
            "final_acceptance": {
                "status": "ACCEPTED" if accepted is not None else readiness["status"],
                "acceptance_token": final_token,
                "record_key": accepted.get("record_key") if accepted is not None else None,
            },
        }

    def _user_uat_final_acceptance(self, payload: object) -> dict[str, Any]:
        if (type(payload) is not dict or set(payload) != {"schema", "decision", "acceptance_token"}
                or payload.get("schema") != "AQN-PAPER-USER-UAT-FINAL-REQUEST/1"
                or payload.get("decision") != "ACCEPT"
                or type(payload.get("acceptance_token")) is not str
                or not 16 <= len(payload["acceptance_token"]) <= 2048
                or re.fullmatch(r"[A-Za-z0-9_-]+", payload["acceptance_token"]) is None):
            raise BootstrapApplicationError("PAPER_USER_UAT_FINAL_REQUEST_INVALID")
        with self._user_uat_lock:
            token = payload["acceptance_token"]
            entry = self._user_uat_final_tokens.get(token)
            if not isinstance(entry, dict):
                raise BootstrapApplicationError("PAPER_USER_UAT_FINAL_TOKEN_UNKNOWN_OR_EVICTED")
            context, owner = self._user_uat_current_owner()
            natural_observation = self._user_uat_read_natural_observation(context, owner)
            technical_review = self._user_uat_current_technical_review(context, owner)
            current_tasks = [
                item for item in owner["records"]["task_confirmations"]
                if item.get("profile_binding_status") == "CURRENT"
                and item.get("candidate_fingerprint") == context["candidate_fingerprint"]
                and item.get("identity_digests") == context["identity_digests"]
                and item.get("origin_profile_binding") == context["identity"]["profile_binding"]
            ]
            readiness = self._user_uat_readiness_projection(
                current_tasks, natural_observation, technical_review,
            )
            candidate = self._user_uat_inspect_installed_candidate()
            if (candidate.get("status") != "IDENTITY_VERIFIED_ONLY"
                    or candidate.get("candidate_fingerprint_sha256") != context["candidate_fingerprint"]
                    or candidate.get("installation_instance_fingerprint_sha256")
                        != context["installation_instance_fingerprint"]
                    or readiness.get("status") != "READY"
                    or technical_review is None):
                raise BootstrapApplicationError("PAPER_USER_UAT_FINAL_TOKEN_STALE")
            formal = natural_observation.get("formal_acceptance_window")
            current_binding = {
                "candidate_fingerprint": context["candidate_fingerprint"],
                "installation_instance_fingerprint": context["installation_instance_fingerprint"],
                "identity": dict(context["identity"]),
                "technical_acceptance_sha256": technical_review["record_sha256"],
                "natural_observation_sha256": self._user_uat_digest(natural_observation),
                "formal_days": [
                    {"trading_day": row["trading_day"], "day_sha256": row["day_sha256"]}
                    for row in formal.get("days", ())
                ] if isinstance(formal, Mapping) else [],
                "task_attempt_refs": readiness["task_attempt_refs"],
            }
            if entry.get("context_id") != context.get("context_id") or entry.get("binding") != current_binding:
                self._user_uat_final_tokens.pop(token, None)
                raise BootstrapApplicationError("PAPER_USER_UAT_FINAL_TOKEN_STALE")

            request_digest = self._user_uat_digest({"decision": "ACCEPT"})
            if entry.get("confirmed_payload_sha256") is not None:
                if entry["confirmed_payload_sha256"] != request_digest:
                    raise BootstrapApplicationError("PAPER_USER_UAT_FINAL_TOKEN_REPLAY_CONFLICT")
                prior = entry.get("confirmation_response")
                if type(prior) is dict:
                    return dict(prior)

            from datetime import datetime

            def instant(value):
                return datetime.fromisoformat(value.replace("Z", "+00:00"))

            review_time = technical_review.get("time_evidence")
            try:
                if (instant(owner["time_evidence"]["lower"])
                        < instant(review_time["upper"])):
                    raise ValueError
                required_formal_days = formal.get("days") if isinstance(formal, Mapping) else None
                if (type(required_formal_days) is not list or len(required_formal_days) != 5
                        or any(row.get("status") != "COMPLETE" for row in required_formal_days)
                        or any(instant(owner["time_evidence"]["lower"])
                               < instant(row["window_end"]) for row in required_formal_days)):
                    raise ValueError
            except (KeyError, TypeError, ValueError):
                raise BootstrapApplicationError("PAPER_USER_UAT_FINAL_TIME_NOT_AFTER_EVIDENCE") from None

            existing = next((
                item for item in owner["records"]["final_acceptances"]
                if item.get("decision") == "ACCEPT"
                and item.get("profile_binding_status") == "CURRENT"
                and item.get("candidate_fingerprint") == context["candidate_fingerprint"]
                and item.get("installation_instance_fingerprint")
                    == context["installation_instance_fingerprint"]
                and item.get("identity_digests") == context["identity_digests"]
                and item.get("task_attempt_refs") == readiness["task_attempt_refs"]
                and item.get("technical_acceptance_sha256") == technical_review["record_sha256"]
                and item.get("natural_observation_sha256") == current_binding["natural_observation_sha256"]
            ), None)
            if existing is not None:
                response = {
                    "schema": "AQN-PAPER-USER-UAT-FINAL-RESPONSE/1",
                    "status": "ACCEPTED", "decision": "ACCEPT",
                    "records_written": False, "assessment": "USER_ACCEPTED",
                    "record_key": existing.get("record_key"),
                    "record_sha256": existing.get("record_sha256"),
                    "technical_acceptance": "REVIEWER_ATTESTED",
                    "eligible_days": formal.get("eligible_days"),
                    "user_acceptance": "ACCEPTED", "execution_authority": False,
                }
                entry["confirmed_payload_sha256"] = request_digest
                entry["confirmation_response"] = response
                return dict(response)

            try:
                written = owner["store"].record_user_uat_final_acceptance(
                    attempt_id=entry["attempt_id"],
                    candidate_fingerprint=context["candidate_fingerprint"],
                    identity_context=context["identity"],
                    installation_instance_fingerprint=context[
                        "installation_instance_fingerprint"
                    ],
                    task_attempt_refs=readiness["task_attempt_refs"],
                    technical_acceptance_sha256=technical_review["record_sha256"],
                    natural_observation_sha256=current_binding["natural_observation_sha256"],
                    residuals=[], decision="ACCEPT",
                    time_evidence=owner["time_evidence"],
                )
                readback = owner["store"].read_user_uat_records()
            except Exception as exc:
                raise BootstrapApplicationError(
                    self._user_uat_safe_code(exc, "PAPER_USER_UAT_FINAL_RECORD_FAILED")
                ) from None
            matches = [
                item for item in readback.get("final_acceptances", ())
                if item.get("record_key") == written.get("record_key")
                and item.get("decision") == "ACCEPT"
                and item.get("candidate_fingerprint") == context["candidate_fingerprint"]
                and item.get("installation_instance_fingerprint")
                    == context["installation_instance_fingerprint"]
                and item.get("identity_digests") == context["identity_digests"]
                and item.get("task_attempt_refs") == readiness["task_attempt_refs"]
                and item.get("technical_acceptance_sha256") == technical_review["record_sha256"]
                and item.get("natural_observation_sha256") == current_binding["natural_observation_sha256"]
            ]
            if len(matches) != 1:
                raise BootstrapApplicationError("PAPER_USER_UAT_FINAL_RECORD_READBACK_FAILED")
            response = {
                "schema": "AQN-PAPER-USER-UAT-FINAL-RESPONSE/1",
                "status": "ACCEPTED", "decision": "ACCEPT",
                "records_written": True, "assessment": "USER_ACCEPTED",
                "record_key": written["record_key"],
                "record_sha256": matches[0]["record_sha256"],
                "technical_acceptance": "REVIEWER_ATTESTED",
                "eligible_days": formal["eligible_days"],
                "user_acceptance": "ACCEPTED", "execution_authority": False,
            }
            entry["confirmed_payload_sha256"] = request_digest
            entry["confirmation_response"] = response
            self._user_uat_final_tokens.move_to_end(token)
            return dict(response)

    def _cold_close_available_archives(self, action: str, payload: Mapping[str, Any]) -> Mapping[str, Any]:
        from aq_next.workbench import _close_available_archive_request
        from aq_next.execution.close_available_archives import (
            CloseAvailableArchiveError, list_close_available_archives,
            list_archived_close_available_results,
        )
        from aq_next.paper_session import PaperSessionError

        try:
            arguments = _close_available_archive_request(action, payload)
        except ValueError as exc:
            raise BootstrapApplicationError(str(exc)) from None
        app = require_issued_bootstrap_application(self.application)
        with app._lock, app._profile_lease.operation(), profile_initialization_lock(app._profile_dir):
            app._require_open()
            app._assert_profile()
            try:
                # Archived configurations may differ from the current one.
                # Use the original same-account identity owner, not an archive
                # filename or a caller-supplied account/path as authority.
                identity = inspect_account_identity(app._profile_dir)
                account = identity.get("account") if isinstance(identity, Mapping) else None
                account_id = account.get("account_id") if isinstance(account, Mapping) else None
                if (not isinstance(identity, Mapping) or identity.get("status") != "COMPLETE"
                        or type(account_id) is not str or not account_id):
                    raise BootstrapApplicationError("CLOSE_AVAILABLE_ARCHIVE_ACCOUNT_UNAVAILABLE")
                reader = (list_close_available_archives if action == "close_available_archives_page"
                          else list_archived_close_available_results)
                page = reader(app._profile_dir, profile_lease=app._profile_lease,
                              account_id=account_id, **arguments)
                if page.get("account_id") != account_id or page.get("read_only") is not True:
                    raise BootstrapApplicationError("CLOSE_AVAILABLE_ARCHIVE_RESULT_BINDING_INVALID")
                return page
            except (PaperAccountError, PaperSessionError, CloseAvailableArchiveError) as exc:
                raise BootstrapApplicationError(exc.code) from None

    def _cold_close_available_results_page(self, payload: Mapping[str, Any]) -> Mapping[str, Any]:
        if type(payload) is not dict or set(payload) - {"cursor", "limit"}:
            raise BootstrapApplicationError("CLOSE_AVAILABLE_RESULTS_REQUEST_INVALID")
        cursor, limit = payload.get("cursor"), payload.get("limit", 20)
        if ((cursor is not None and (type(cursor) is not str or not cursor
                                    or len(cursor) > 4096))
                or type(limit) is not int or not 1 <= limit <= 50):
            raise BootstrapApplicationError("CLOSE_AVAILABLE_RESULTS_REQUEST_INVALID")
        from aq_next.paper_session import PaperSessionError, PaperSessionStore
        from aq_next.execution.close_available_directory import list_close_available_results_from_session

        app = require_issued_bootstrap_application(self.application)
        with app._lock, app._profile_lease.operation(), profile_initialization_lock(app._profile_dir):
            app._require_open()
            app._assert_profile()
            try:
                configuration = inspect_account_configuration(app._profile_dir)
                if configuration.get("status") != "CONFIGURED":
                    raise BootstrapApplicationError("ACCOUNT_CONFIG_REQUIRED")
                body = configuration["configuration"]
                # Constructor only binds the original owner. open() would verify
                # the entire event history; the bounded page checks its own
                # metadata, profile/config binding, event cut and cursor.
                session = PaperSessionStore(
                    app._profile_dir, profile_lease=app._profile_lease,
                    configuration_digest=body["digest"],
                )
                page = list_close_available_results_from_session(
                    session, cursor=cursor, limit=limit,
                )
                if page.get("account_id") != body["account_id"]:
                    raise BootstrapApplicationError("CLOSE_AVAILABLE_RESULTS_ACCOUNT_MISMATCH")
                # No result_reader: saved plans remain discoverable, but all
                # current financial progress stays explicitly unavailable.
                return page
            except (PaperAccountConfigError, PaperSessionError) as exc:
                raise BootstrapApplicationError(exc.code) from None

    def _paper_team_ask(self, payload):
        """Handle a Paper draft or discuss a note locally without executing an order."""
        from aq_next.home_conversation import parse_home_chat_action
        from aq_next.research.team import V2_ROLE_SPECS
        from aq_next.strategy_workspace import StrategyWorkspaceError

        if type(payload) is not dict or set(payload) != {
            "command_key", "material", "account_id", "configuration_digest",
        }:
            raise BootstrapApplicationError("PAPER_TEAM_NOTE_INVALID")
        material = payload["material"]
        if type(material) is not str or not 1 <= len(material.strip()) <= 1000:
            raise BootstrapApplicationError("PAPER_TEAM_NOTE_REQUIRED")
        validate_command_key(payload["command_key"])
        scope = (payload["account_id"], payload["configuration_digest"])
        if not all(isinstance(v, str) and v for v in scope):
            raise BootstrapApplicationError("PAPER_TEAM_NOTE_SCOPE_INVALID")
        parsed = parse_home_chat_action(material)
        if parsed.action_intent:
            return self._workbench_for_current_state().home_paper_action(
                parsed=parsed, message=material, command_key=payload["command_key"],
                account_id=scope[0], configuration_digest=scope[1],
            )
        deadline = monotonic() + 300
        note_hash = hashlib.sha256(material.encode("utf-8")).hexdigest()
        stages = []
        application = require_issued_bootstrap_application(self.application)
        host = application.paper_application
        check_paused_host = _paused_chat_guard(application, host, scope[1])

        for spec in V2_ROLE_SPECS:
            if not spec.required_for_synthesis:
                continue
            role = spec.role_id
            dependencies = [row for row in stages if row["role"] in spec.depends_on]
            question = _team_note_question(spec, material, dependencies)
            key = hashlib.sha256(json.dumps(["team-note/3", payload["command_key"], scope, note_hash, role],
                                           ensure_ascii=False).encode()).hexdigest()
            try:
                check_paused_host()
                result = self._paper_role_ask_before_paper(
                    {"command_key": key, "role_id": role, "message": question},
                    team_scope=scope, deadline=deadline, check_paused_host=check_paused_host,
                )
                check_paused_host()
            except StrategyWorkspaceError as exc:
                return {"status": "INCOMPLETE", "reason": exc.code, "failed_role": role,
                        "stages": stages, "input_digest": note_hash}
            answer = (result.get("assistant_message") or {}).get("content")
            if result.get("status") != "COMPLETED" or not isinstance(answer, str) or not answer.strip():
                return {"status": "INCOMPLETE", "reason": result.get("reason") or "EMPTY_ROLE_RESPONSE",
                        "failed_role": role, "stages": stages, "input_digest": note_hash}
            stages.append({"role": role, "answer": answer, "receipt_key": key,
                           "responsibility": spec.responsibility, "evidence_kinds": list(spec.evidence_kinds),
                           "depends_on": [row["role"] for row in dependencies]})
        return {"status": "COMPLETED", "stages": stages, "input_digest": note_hash}

    def _paper_role_ask_before_paper(self, payload: Mapping[str, Any], *, team_scope=None, deadline=None, check_paused_host=None) -> Mapping[str, Any]:
        from aq_next.paper_account_config import inspect_account_configuration
        from aq_next.paper_runtime_resources import (
            PaperRuntimeResourceError,
            _local_model_asset_directory,
            _read_only_config4_model_grant,
        )
        from aq_next.providers.budgeted import (
            BudgetKind,
            BudgetedProviderError,
            ConsumptionPolicy,
            _MODEL_USAGE_POLICY_OWNER_ID,
        )
        from aq_next.providers.local_llama import (
            LocalLlamaError,
            LocalLlamaLaunchConfig,
            LocalLlamaLauncher,
        )
        from aq_next.strategy_workspace import (
            PAPER_ROLE_CHAT_ROLES,
            StrategyWorkspaceError,
            validate_paper_role_chat_request,
        )
        from aq_next.paper_account import inspect_account_identity, inspect_account_setup

        request = validate_paper_role_chat_request(payload)
        application = require_issued_bootstrap_application(self.application)
        host = application.paper_application
        if host is not None and check_paused_host is None:
            if host._scheduler.status().get("plan_state") not in {"PAUSED", "STOPPED"}:
                return self._workbench_for_current_state().execute("paper_role_ask", request)
            check_paused_host = _paused_chat_guard(application, host, host._spec.account_configuration_digest)
        workbench = self._workbench_for_current_state()

        def unavailable(reason: str, *, model_name=None):
            return {
                "status": "NOT_READY",
                "user_message": None,
                "assistant_message": None,
                "reason": reason,
                "model_name": model_name,
            }

        lease = application._profile_lease

        def verify_saved_account_ledger_binding(bound_configuration):
            host = application.paper_application
            if host is None:
                setup = inspect_account_setup(application.profile_dir)
            else:
                if check_paused_host is None:
                    raise StrategyWorkspaceError("PAPER_ROLE_CHAT_BINDING_CHANGED")
                check_paused_host()
                setup = inspect_account_identity(application.profile_dir)
            account = setup.get("account") if type(setup) is dict else None
            if (type(setup) is not dict or setup.get("status") != "COMPLETE"
                    or type(account) is not dict
                    or account.get("account_id") != bound_configuration.get("account_id")
                    or account.get("initial_cash") != bound_configuration.get("initial_cash")):
                raise StrategyWorkspaceError("PAPER_ROLE_CHAT_ACCOUNT_BINDING_INVALID")
            ledger_path = application.profile_dir / _CORE_STATE_PATHS[0]
            if host is None:
                store = PaperLedgerStore(ledger_path, policies={}, calendars={}, profile_lease=lease)
            else:
                store = host._runtime._ledger
                if store.profile_lease is not lease or store.path != ledger_path:
                    raise StrategyWorkspaceError("PAPER_ROLE_CHAT_ACCOUNT_BINDING_INVALID")
            ledger = store.snapshot()
            if (type(ledger) is not dict
                    or ledger.get("account_id") != account.get("account_id")
                    or ledger.get("initial_cash") != account.get("initial_cash")):
                raise StrategyWorkspaceError("PAPER_ROLE_CHAT_ACCOUNT_BINDING_INVALID")

        try:
            lease.assert_owner()
            application._require_open()
            application._assert_profile()
            application._require_restore_clear()
            saved = inspect_account_configuration(application.profile_dir)
        except Exception as exc:
            code = getattr(exc, "code", None)
            return unavailable(code if type(code) is str else "ACCOUNT_CONFIGURATION_NOT_READY")
        configuration = saved.get("configuration") if type(saved) is dict else None
        if (type(saved) is not dict or saved.get("status") != "CONFIGURED"
                or type(configuration) is not dict
                or configuration.get("schema") != "AQN-PAPER-ACCOUNT-CONFIG/7"):
            return unavailable("PAPER_ROLE_CHAT_CONFIG7_REQUIRED")
        def verify_team_scope(config):
            if team_scope is None:
                return
            check_paused_host()
            if (monotonic() >= deadline
                    or (config.get("account_id"), config.get("digest")) != team_scope):
                raise StrategyWorkspaceError("PAPER_TEAM_NOTE_SCOPE_CHANGED")

        try:
            verify_team_scope(configuration)
            verify_saved_account_ledger_binding(configuration)
        except Exception as exc:
            code = getattr(exc, "code", None)
            return unavailable(
                code if type(code) is str else "PAPER_ROLE_CHAT_ACCOUNT_BINDING_INVALID",
                model_name=configuration.get("model_name"),
            )
        model_name = configuration.get("model_name")
        from aq_next.providers.configured_model import (
            ConfiguredModelError, load_configured_model, _role_client_credential_dispatch_fence,
        )
        from aq_next.providers.personal_home_chat import saved_chat_configuration_blocker

        routes = configuration.get("team_role_routes")
        configured = None
        try:
            if configuration.get("model_provider_id") == "llama-cpp":
                from aq_next.paper_daily_configuration import local_daily_model_team_role_routes
                observed_at = routes[0]["primary"]["capacity"]["capacity_basis"]["observed_at"]
                if (model_name != "aqn-qwen3-4b-pinned-candidate"
                        or routes != local_daily_model_team_role_routes(observed_at=observed_at)):
                    return unavailable("PAPER_ROLE_CHAT_ROUTE_NOT_PINNED_LOCAL_QWEN", model_name=model_name)
            else:
                blocker = _saved_role_blocker(routes, request["role_id"], model_name)
                if blocker:
                    return unavailable(blocker, model_name=model_name)
                configured = load_configured_model(application.profile_dir, expected_model=model_name, profile_lease=lease)
                blocker = saved_chat_configuration_blocker(configured.config)
                if blocker or configured.provider_id != configuration.get("model_provider_id"):
                    return unavailable(blocker or "ROLE_ROUTE_BINDING_MISMATCH", model_name=model_name)
        except ConfiguredModelError as exc:
            return unavailable(exc.code, model_name=model_name)
        except (IndexError, KeyError, TypeError, ValueError):
            return unavailable("ROLE_ROUTE_BINDING_MISMATCH", model_name=model_name)
        if type(routes) is not list or request["role_id"] not in PAPER_ROLE_CHAT_ROLES:
            return unavailable("ROLE_ROUTE_BINDING_MISMATCH", model_name=model_name)
        try:
            verify_saved_account_ledger_binding(configuration)
        except (PaperRuntimeResourceError, OSError, ValueError) as exc:
            code = getattr(exc, "code", None)
            return unavailable(code if type(code) is str else "PAPER_ROLE_CHAT_ACCOUNT_BINDING_INVALID", model_name=model_name)

        try:
            grant_state = _read_only_config4_model_grant(
                application.profile_dir, configuration,
                profile_lease=lease, config6_static=True, interactive_role_ask=True,
            )
        except (PaperRuntimeResourceError, OSError, ValueError) as exc:
            code = getattr(exc, "code", None)
            return unavailable(code if type(code) is str else "PAPER_MODEL_GRANT_STATE_UNKNOWN", model_name=model_name)
        if grant_state != "ACTIVE":
            return unavailable(grant_state, model_name=model_name)

        try:
            budget_owner = application._config6_budget_owner_instance()
            grant_id = str(configuration["model_grant_id"])
            grant = budget_owner.grant(grant_id)
            policy = budget_owner.effective_policy(grant_id)
            expected_source_hash = budget_owner.source_config_hash({"team_role_routes": routes})
            budget_owner.assert_active(grant_id)
            role_route = next(row for row in routes if row.get("role_id") == request["role_id"])["primary"]
            if (grant.kind is not BudgetKind.MODEL
                    or grant.grant_version != configuration.get("model_grant_version")
                    or grant.account_id != configuration.get("model_account_id")
                    or grant.currency != "USER_MODEL_CALL_UNITS"
                    or policy.owner_id != _MODEL_USAGE_POLICY_OWNER_ID
                    or policy.consumption_policy is not ConsumptionPolicy.UNLIMITED
                    or policy.source_config_hash != expected_source_hash
                    or policy.profile_binding_hash != budget_owner._profile_binding_hash()
                    or policy.max_output_tokens < role_route["capacity"]["output_tokens"]
                    or policy.max_input_bytes < role_route["capacity"]["max_input_bytes"]):
                return unavailable("PAPER_MODEL_GRANT_BINDING_MISMATCH", model_name=model_name)
        except (BudgetedProviderError, KeyError, StopIteration, TypeError, ValueError) as exc:
            code = getattr(exc, "code", None)
            return unavailable(code if type(code) is str else "PAPER_MODEL_GRANT_NOT_READY", model_name=model_name)

        capability = None
        try:
            output_limit = role_route["capacity"]["output_tokens"]
            if team_scope is not None:
                output_limit = min(output_limit, 144)
            if configured is not None:
                client = configured.create_role_usage_client(
                    role_route, store=budget_owner, grant_id=grant_id, grant_version=grant.grant_version,
                    account_id=grant.account_id, usage_profile_lease=lease, enforce_budget=True,
                    output_cap=output_limit, usage_policy_source_config={"team_role_routes": routes},
                )
                capability = _role_client_credential_dispatch_fence(client, deadline_monotonic=deadline)
            else:
                asset_dir = _local_model_asset_directory(configuration)
                capability = LocalLlamaLauncher().launch(
                    LocalLlamaLaunchConfig.pinned_candidate(asset_dir)
                )
                client = capability.create_budgeted_client(
                    store=budget_owner,
                    grant_id=grant_id,
                    max_output_tokens=output_limit,
                    timeout_seconds=role_route["timeout_seconds"],
                    max_response_bytes=role_route["capacity"]["max_response_bytes"],
                    enforce_budget=True,
                    usage_policy_source_config={"team_role_routes": routes},
                )
        except (LocalLlamaError, ConfiguredModelError, BudgetedProviderError, PaperRuntimeResourceError, OSError, ValueError) as exc:
            if capability is not None:
                capability.close()
            code = getattr(exc, "code", None)
            return unavailable(code if type(code) is str else "PAPER_LOCAL_MODEL_NOT_READY", model_name=model_name)

        configuration_digest = configuration.get("digest")
        selected_route = role_route

        def guard():
            try:
                lease.assert_owner()
                application._require_open()
                application._assert_profile()
                current = inspect_account_configuration(application.profile_dir)
                current_configuration = (
                    current.get("configuration")
                    if type(current) is dict and current.get("status") == "CONFIGURED" else None
                )
                if (type(current_configuration) is not dict
                        or current_configuration.get("schema") != "AQN-PAPER-ACCOUNT-CONFIG/7"
                        or current_configuration.get("account_id") != configuration.get("account_id")
                        or current_configuration.get("digest") != configuration_digest
                        or current_configuration.get("team_role_routes") != routes):
                    raise StrategyWorkspaceError("PAPER_ROLE_CHAT_BINDING_CHANGED")
                verify_team_scope(current_configuration)
                verify_saved_account_ledger_binding(current_configuration)
                current_owner = application._config6_budget_owner_instance()
                current_owner.assert_active(grant_id)
                current_grant = current_owner.grant(grant_id)
                current_policy = current_owner.effective_policy(grant_id)
                if (current_grant.kind is not BudgetKind.MODEL
                        or current_grant.grant_version != configuration.get("model_grant_version")
                        or current_grant.account_id != configuration.get("model_account_id")
                        or current_grant.currency != "USER_MODEL_CALL_UNITS"
                        or current_policy.owner_id != _MODEL_USAGE_POLICY_OWNER_ID
                        or current_policy.consumption_policy is not ConsumptionPolicy.UNLIMITED
                        or current_policy.source_config_hash != expected_source_hash
                        or current_policy.profile_binding_hash != current_owner._profile_binding_hash()
                        or current_policy.max_output_tokens < selected_route["capacity"]["output_tokens"]
                        or current_policy.max_input_bytes < selected_route["capacity"]["max_input_bytes"]):
                    raise StrategyWorkspaceError("PAPER_ROLE_CHAT_BINDING_CHANGED")
                client.assert_usage_grant_active()
            except StrategyWorkspaceError:
                raise
            except Exception:
                raise StrategyWorkspaceError("PAPER_ROLE_CHAT_BINDING_CHANGED") from None

        try:
            with capability:
                return workbench._paper_role_ask_with_client(
                    request,
                    client=client,
                    ready=True,
                    model_name=model_name,
                    reason=None,
                    guard=guard,
                    request_scope={
                        "account_id": configuration["account_id"],
                        "configuration_digest": configuration_digest,
                    },
                )
        except (LocalLlamaError, ConfiguredModelError, BudgetedProviderError) as exc:
            return unavailable(exc.code, model_name=model_name)

    def _execute_admitted(self, action: str, payload: Mapping[str, Any]) -> Mapping[str, Any]:
        application = require_issued_bootstrap_application(self.application)
        if action == "paper_team_ask":
            return self._paper_team_ask(payload)
        if action == "paper_role_ask":
            return self._paper_role_ask_before_paper(payload)
        if action == "user_uat_candidate_inspect":
            return self._user_uat_candidate_inspect(payload)
        if action == "user_uat_evidence_options":
            return self._user_uat_evidence_options(payload)
        if action == "user_uat_confirm_task":
            return self._user_uat_confirm_task(payload)
        if action == "user_uat_read_records":
            return self._user_uat_read_records(payload)
        if action == "user_uat_final_acceptance":
            return self._user_uat_final_acceptance(payload)
        if action == "inspect_historical_replay_qualification":
            if type(payload) is not dict or payload:
                raise BootstrapApplicationError("PAPER_REPLAY_INSPECTION_REQUEST_INVALID")
            return application.inspect_historical_replay_qualification()
        if action == "account_comparison_chat_history":
            # A history lookup must not construct a Workbench, which can load
            # recovered runtime views; bind the original account store directly.
            from aq_next.workbench import _account_comparison_history_for_profile
            return _account_comparison_history_for_profile(
                root=application.profile_dir, profile_lease=application._profile_lease,
                payload=payload, paper_application=application.paper_application,
            )
        if action in {"minute_observation_discovery_page", "minute_observation_discovery_close",
                      "minute_observation_read_only"}:
            from aq_next.workbench import _minute_observation_read_for_profile
            return _minute_observation_read_for_profile(
                root=application.profile_dir, profile_lease=application._profile_lease,
                action=action, payload=payload,
            )
        if action in {"close_available_archives_page", "archived_close_available_results_page"}:
            if application.paper_application is not None:
                return self._workbench_for_current_state().execute(action, payload)
            return self._cold_close_available_archives(action, payload)
        if action in {"close_available_result", "close_available_results_page"}:
            # An old pending command may be inspected without initiating or
            # resuming execution. Do not auto-open Paper for this lookup.
            if application.paper_application is None:
                if action == "close_available_results_page":
                    return self._cold_close_available_results_page(payload)
                raise BootstrapApplicationError("PAPER_APPLICATION_REQUIRED")
            return self._workbench_for_current_state().execute(action, payload)
        if action in {"manual_order_confirmation_read", "manual_order_confirmation_list"}:
            # Avoid constructing a Workbench: construction reads App status and
            # can perform recovery/settlement. A receipt lookup must remain read-only.
            if application.paper_application is None:
                raise BootstrapApplicationError("PAPER_APPLICATION_REQUIRED")
            from aq_next.paper_application import require_issued_paper_application
            owner = require_issued_paper_application(application.paper_application)
            return (owner.read_manual_order_confirmation(request=payload)
                    if action == "manual_order_confirmation_read"
                    else owner.list_manual_order_confirmations(request=payload))
        if action in {"home_personal_chat_options", "home_personal_chat", "named_model_services", "save_named_model_service"}:
            # Named model settings and text chat use the existing profile lease.
            # This path does not assemble or open a Paper application.
            return self._workbench_for_current_state().execute(action, payload)
        from aq_next.local_sandbox_paper import SANDBOX_ACTIONS
        if action in SANDBOX_ACTIONS:
            # Opt-in local sandbox simulation stays strictly isolated from the
            # verified Paper ledger and never requires external entitlements or NTP.
            return self._workbench_for_current_state().execute(action, payload)
        if action in {
            "home_thread_create", "home_thread_list", "home_thread_open", "home_research_chat",
            "home_thread_memory_read", "home_thread_summary_save", "home_thread_summary_delete",
            "home_account_preferences_read", "home_account_preference_save", "home_account_preference_delete",
        }:
            return self._workbench_for_current_state().execute(action, payload)
        if action == "research_documents_search":
            marker_status = application.restore_marker_status()
            if marker_status == "COMPLETED":
                from aq_next.persistence.document_library import DocumentLibraryError
                from aq_next.workbench import _search_research_documents

                completion = _restore_completion_projection(application._restore_completion_result)
                if completion is None:
                    raise DocumentLibraryError("DOCUMENT_LIBRARY_OWNER_UNAVAILABLE")
                try:
                    identity = inspect_account_identity(application.profile_dir)
                except PaperAccountError as exc:
                    raise DocumentLibraryError("DOCUMENT_LIBRARY_OWNER_UNAVAILABLE") from exc
                account = identity.get("account") if identity and identity.get("status") == "COMPLETE" else None
                if not account or account.get("account_id") != completion["account_id"]:
                    raise DocumentLibraryError("DOCUMENT_LIBRARY_OWNER_UNAVAILABLE")
                return _search_research_documents(
                    application.profile_dir, completion["account_id"], payload, read_only=True,
                )
            if marker_status != "ABSENT":
                application._require_restore_clear()
            return self._workbench_for_current_state().execute(action, payload)
        if action in {"research_documents_import", "research_documents_delete"}:
            # Handler has validated the upload; the Workbench owns the bound-account check.
            return self._workbench_for_current_state().execute(action, payload)
        if action == "home_chat_result_read":
            if application.paper_application is None and "thread_id" not in payload:
                raise BootstrapApplicationError("PAPER_BOOTSTRAP_NOT_READY", action)
            return self._workbench_for_current_state().execute(action, payload)
        if action == "home_chat":
            if application.paper_application is None:
                from aq_next.home_conversation import validate_home_chat_request

                request = validate_home_chat_request(payload)
                if request.thread_id is not None:
                    workbench = self._workbench_for_current_state()
                    workbench.strategy_store.require_home_thread(
                        account_id=workbench._home_thread_account(), thread_id=request.thread_id,
                    )
                    if request.parsed.action_intent:
                        return workbench.execute(action, payload)
                setup = application.account_setup()
                configured = False
                assembled = False
                if setup.get("status") == "INITIALIZED":
                    configuration = application.account_configuration()
                    configured = configuration.get("status") == "CONFIGURED"
                    if configured:
                        assembly = application.account_assembly()
                        assembled = assembly.get("status") == "ASSEMBLED"
                if configured and assembled:
                    home_sources = None
                    plugin_sources = None
                    if request.has_mcp_source_ids:
                        from aq_next.research.home_sources import load_home_mcp_sources

                        home_sources = load_home_mcp_sources(
                            application.profile_dir,
                            application._profile_lease,
                            request.source_ids,
                        )
                        if home_sources is None:
                            raise ValueError("HOME_CHAT_MCP_SOURCES_INVALID")
                    if request.has_plugin_source_ids:
                        from aq_next.research.home_sources import load_home_plugin_sources

                        plugin_sources = load_home_plugin_sources(
                            application.profile_dir,
                            application._profile_lease,
                            request.plugin_source_ids,
                        )
                        if plugin_sources is None:
                            raise ValueError("HOME_CHAT_PLUGIN_SOURCES_INVALID")
                    if home_sources is not None and plugin_sources is not None:
                        from aq_next.research.home_sources import fit_home_source_context_budget

                        fit_home_source_context_budget(home_sources, plugin_sources)
                    application.open_paper_application(
                        command_key=f"home-chat-open:{request.command}",
                    )
                    if application.paper_application is None:
                        raise BootstrapApplicationError("PAPER_APPLICATION_REQUIRED")
                    return self._workbench_for_current_state().execute(action, payload)
        from aq_next.paper_scheduled_limit_buy import ACTIONS as scheduled_limit_buy_actions

        if action in scheduled_limit_buy_actions:
            if application.paper_application is None:
                raise BootstrapApplicationError("PAPER_APPLICATION_REQUIRED")
            from aq_next.paper_application import require_issued_paper_application

            owner = require_issued_paper_application(application.paper_application)
            return owner.scheduled_limit_buy_request(action, payload)
        if action in {"manual_order_preview", "manual_order_preview_confirm"}:
            # Desktop requests must reach the same account-bound preview owner
            # as direct Workbench requests. Never open a financial runtime just
            # to preview an order, or fall through to an unrelated setup action.
            if application.paper_application is None:
                raise BootstrapApplicationError("PAPER_APPLICATION_REQUIRED")
            return self._workbench_for_current_state().execute(action, payload)
        if action in {
            "custom_http_status", "custom_http_save", "custom_http_read",
            "custom_http_import_replay",
        }:
            # CustomHTTP is profile-bound configuration and explicitly requested
            # research input; it remains available before Paper starts.
            return self._workbench_for_current_state().execute(action, payload)
        if action in {
            "strategy_summary_generate", "strategy_summary_list", "strategy_summary_get",
        }:
            setup = application.account_setup()
            account = setup.get("account") if isinstance(setup, Mapping) else None
            account_id = account.get("account_id") if isinstance(account, Mapping) else None
            if setup.get("status") != "INITIALIZED" or type(account_id) is not str or not account_id:
                raise BootstrapApplicationError("STRATEGY_SUMMARY_ACCOUNT_UNAVAILABLE")
            from aq_next.workbench import _execute_strategy_summary_for_host

            try:
                return _execute_strategy_summary_for_host(
                    root=application.profile_dir,
                    profile_lease=application._profile_lease,
                    account_id=account_id,
                    paper_application=application.paper_application,
                    action=action,
                    payload=payload,
                )
            except ValueError as exc:
                raise BootstrapApplicationError(str(exc)) from None
        if isinstance(action, str) and action.startswith("mcp_"):
            from aq_next.providers.mcp_workbench import MCP_ACTIONS

            if action not in MCP_ACTIONS:
                raise BootstrapApplicationError("MCP_ACTION_INVALID")
            return self._workbench_for_current_state().execute(action, payload)
        if isinstance(action, str) and action.startswith("data_plugin_"):
            from aq_next.data.plugin_workbench import PLUGIN_ACTIONS

            if action not in PLUGIN_ACTIONS:
                raise BootstrapApplicationError("DATA_PLUGIN_ACTION_INVALID")
            return self._workbench_for_current_state().execute(action, payload)
        if action in {
            "account_review_generate", "account_review_list", "account_review_get",
            "account_research_status", "account_research_start",
        }:
            return self._account_review_action(action, payload)
        if action == "restore_attempt_history_page":
            return self._restore_attempt_history_page(payload)
        if action == "finance_archive_page" and application.restore_marker_status() == "COMPLETED":
            completion = _restore_completion_projection(
                application._restore_completion_result,
            )
            if completion is None:
                raise BootstrapApplicationError("PROFILE_RESTORE_COMPLETION_UNVERIFIED")
            from aq_next.persistence.finance_archive_refs import (
                FinanceArchiveReferenceError,
                finance_archive_page,
            )
            from aq_next.persistence.ledger import PaperLedgerStore

            application._require_open()
            application._assert_profile()
            ledger = PaperLedgerStore(
                application.profile_dir / _CORE_STATE_PATHS[0],
                policies={},
                calendars={},
                profile_lease=application._profile_lease,
            )
            try:
                page = finance_archive_page(ledger, **dict(payload))
            except FinanceArchiveReferenceError as exc:
                raise BootstrapApplicationError(exc.code) from exc
            if page.get("account_id") != completion["account_id"]:
                raise BootstrapApplicationError("FINANCE_ARCHIVE_ACCOUNT_MISMATCH")
            return page
        if action == "backtest_submission_status":
            if type(payload) is not dict or set(payload) != {"submission_id"}:
                raise BootstrapApplicationError(
                    "BACKTEST_SUBMISSION_STATUS_REQUEST_INVALID"
                )
            if self._delegated_workbench is not None:
                # The existing Workbench owns the exact process-local ticket.
                # Calling its read-only lookup under this admitted request
                # preserves that reference without constructing a new store.
                return self._delegated_workbench._backtest_submission_status(payload)
            from aq_next.workbench import Workbench

            # After process restart there is no exact ticket reference. Report
            # UNKNOWN without opening a Workbench or initializing profile DBs.
            return Workbench._unknown_backtest_submission_status(
                payload["submission_id"]
            )
        if action in {
            "create_paper_preset",
            "preview_paper_preset_activation",
            "activate_paper_preset",
        }:
            return self._workbench_for_current_state().execute(action, payload)
        from aq_next.research.archives import ACTIONS as archive_actions, dispatch as archive_dispatch
        if action in archive_actions:
            return archive_dispatch(action, payload, profile=application.profile_dir, lease=application._profile_lease)
        if action == "validate_credit_policy":
            if type(payload) is not dict or set(payload) != {"configuration"}:
                raise BootstrapApplicationError("CREDIT_POLICY_PREVIEW_REQUEST_INVALID")
            configuration = payload["configuration"]
            if type(configuration) is not dict:
                raise BootstrapApplicationError("CREDIT_POLICY_PREVIEW_REQUEST_INVALID")
            from aq_next.execution.credit_contract import (
                CreditContractError,
                credit_policy_from_config,
            )

            try:
                policy = credit_policy_from_config(configuration)
            except CreditContractError as exc:
                raise BootstrapApplicationError(exc.code) from exc
            return {
                "status": "VALIDATED_ONLY",
                "account_type": "PAPER_CREDIT",
                "policy_id": policy.policy_id,
                "policy_version": policy.policy_version,
                "policy_digest": policy.digest,
                "investor_category": policy.investor_category,
                "financing_limit": policy.financing_limit,
                "per_instrument_limit": policy.per_instrument_limit,
                "inventory_symbols": [
                    item.instrument_id for item in policy.stock_loan_inventory.items
                ],
                "eligibility_revision": policy.eligibility.evidence.revision,
                "market_rules_revision": policy.market_rules.revision,
                "equity_coverage_status": policy.equity_coverage.status,
                "credit_capability_status": "CONTRACT_ONLY_NOT_CONNECTED",
                "execution_authority": False,
            }
        if action in {"finance_archive_page", "backtest_archived_list", "backtest_archived_report", "backtest_report"}:
            # Archive reads are explicitly read-only and remain available
            # while Paper is unstarted. Keep them on the existing
            # profile lease and the same Workbench validation path; do not
            # open Paper, initialize a runtime, recover runs, or apply retention.
            return self._workbench_for_current_state().execute(action, payload)
        if action in {
            "strategy_optimization_batches_page",
            "strategy_optimization_status",
        } and application.paper_application is None:
            # Optimization history is persisted in the account strategy
            # workspace. Its read-only directory and batch projection remain
            # available after the Paper host closes without rebuilding the
            # optimizer or reopening the financial runtime.
            return self._workbench_for_current_state().execute(action, payload)
        if action in {"minute_replay_import", "minute_replay_list"}:
            # Local replay inputs are account artifacts, available before model
            # or Paper setup. Reuse the lease-bound store without opening a
            # financial runtime or granting execution/data qualification.
            return self._workbench_for_current_state().execute(action, payload)
        if action == "research_now":
            from aq_next.workbench import Workbench
            if application.paper_application is None:
                raise BootstrapApplicationError("RESEARCH_NOW_NOT_RUNNING")
            return Workbench._request_scheduled_research(application.paper_application, payload)
        if action in {"model_account_binding", "model_role_diagnostics"}:
            return self._workbench_for_current_state().execute(action, payload)
        if action == "backtest_run" and application.paper_application is None:
            raise BootstrapApplicationError("BACKTEST_PAPER_PREPARATION_REQUIRED")
        if action in {"manual_order", "close_available", "cancel_order", "replace_order", "research", "strategy_chat", "home_chat", "save_strategy", "strategy_workspace", "strategy_messages_page", "model_settings", "data_sources", "save_model_settings", "test_data_source", "test_model_settings", "inference_test_model", "backtest_run", "backtest_status", "backtest_report", "backtest_stop", "create_strategy_optimization_batch", "strategy_optimization_status", "strategy_optimization_batches_page", "resume_strategy_optimization_batch", "approve_strategy_optimization_candidate"} and application.paper_application is not None:
            return self._workbench_for_current_state().execute(action, payload)
        if action in {"strategy_chat", "home_chat", "save_strategy", "strategy_workspace", "strategy_messages_page", "model_settings", "data_sources", "save_model_settings", "save_data_source", "test_data_source", "test_model_settings", "inference_test_model"}:
            from aq_next.workbench import Workbench

            # Strategy discussion and draft versioning are safe profile artifacts
            # and remain available before the Paper host opens.  Chat itself
            # returns MODEL_CAPABILITY_NOT_READY until a trusted model is bound.
            return Workbench(
                application.profile_dir,
                profile_lease=application._profile_lease,
                model_settings_store=application._config6_settings_store(),
            ).execute(action, payload)
        if action in {"capture_free_snapshot", "import"}:
            if application.paper_application is not None:
                return self._workbench_for_current_state().execute(action, payload)
            from aq_next.workbench import Workbench

            # Before the Paper host opens, the same profile-bound Workbench may
            # capture or hand-import a research/display snapshot, but it cannot
            # research or accept intents without an opened runtime.  A hand
            # import lands as IMPORTED_UNVERIFIED, so it can never stand in for
            # observed data and never touches the ledger.
            return Workbench(
                application.profile_dir,
                profile_lease=application._profile_lease,
            ).execute(action, payload)
        if action == "initialize_account":
            if type(payload) is not dict or set(payload) != {"command_key", "initial_cash"}:
                raise BootstrapApplicationError("ACCOUNT_INITIALIZATION_REQUEST_INVALID")
            return application.initialize_account(
                command_key=payload["command_key"], initial_cash=payload["initial_cash"]
            )
        if action in {"credit_pause", "credit_stop"}:
            if type(payload) is not dict or set(payload) != {
                "command_key", "account_id", "expected_version"
            }:
                raise BootstrapApplicationError("CREDIT_CONTROL_REQUEST_INVALID")
            return application.control_credit_risk(
                command_key=payload["command_key"],
                account_id=payload["account_id"],
                expected_version=payload["expected_version"],
                action="pause" if action == "credit_pause" else "stop",
            )
        if action == "configure_account":
            config6_schema = payload.get("schema") if type(payload) is dict else None
            if (
                type(payload) is dict
                and (
                    "derivation_ref" in payload
                    or type(config6_schema) is str
                    and config6_schema.startswith("AQN-PAPER-CONFIG6-CONFIGURE-")
                )
            ):
                return application.configure_config6_account(request=payload)
            if type(payload) is not dict or set(payload) != {"command_key", "configuration"}:
                raise BootstrapApplicationError("ACCOUNT_CONFIGURATION_REQUEST_INVALID")
            return application.configure_account(
                command_key=payload["command_key"],
                configuration=payload["configuration"],
            )
        if action == "derive_config6_account_configuration":
            return application.derive_config6_account_configuration(request=payload)
        if action == "derive_account_configuration":
            # Derivation is additive and non-mutating.  It computes the same
            # 16-field request the legacy form submits, but from real
            # policy/calendar objects instead of browser-supplied placeholder
            # digests.  Nothing is saved here: the caller reviews the result
            # and still confirms through ``configure_account``.
            if type(payload) is not dict or set(payload) != {"minimal"}:
                raise BootstrapApplicationError("ACCOUNT_CONFIGURATION_REQUEST_INVALID")
            setup = application.account_setup()
            if setup["status"] != "INITIALIZED":
                raise BootstrapApplicationError("ACCOUNT_NOT_INITIALIZED")
            account = setup["account"]
            minimal = payload["minimal"]
            if type(minimal) is not dict:
                raise BootstrapApplicationError("ACCOUNT_CONFIG_DERIVATION_REQUEST_INVALID")
            is_config4 = (
                minimal.get("research_team_role_spec_version") == "research-team-roles@2"
            )
            is_all_market = minimal.get("universe_mode") == "ALL_MARKET"
            if is_all_market:
                client_allowed = (
                    (_DERIVATION_REQUIRED - {"symbols", "strategy_version", "model_provider_id"})
                    | (_DERIVATION_OPTIONAL - {"catalog_binding"})
                )
                if (set(minimal) - client_allowed
                        or minimal.get("research_mode") != "LAYERED"):
                    raise BootstrapApplicationError("ACCOUNT_CONFIG_DERIVATION_REQUEST_INVALID")
                directory = self.application.fetch_all_market_directory(
                    minimum_listing_calendar_months=minimal.get(
                        "minimum_listing_calendar_months", 12,
                    ),
                )
                # Strategy identity and executable provider binding are fixed
                # server-side for the Stage 1 default. The browser selects a
                # saved model name but cannot submit engineering identities.
                from aq_next.providers.settings import LLMSettingsStore

                provider_config = LLMSettingsStore(
                    self.application.profile_dir,
                    profile_lease=self.application._profile_lease,
                ).public_config()
                provider_type = provider_config.get("provider_type")
                from aq_next.providers.configured_model import configured_provider_id

                model_provider_id = configured_provider_id(
                    provider_type, provider_config.get("protocol"),
                )
                if model_provider_id is None:
                    raise BootstrapApplicationError(
                        "ACCOUNT_CONFIG_MODEL_PROVIDER_NOT_EXECUTABLE"
                    )
                symbols = [row.symbol for row in directory.rows]
                binding = _catalog_binding_from_directory(directory, symbols)
                minimal = {
                    **minimal,
                    "strategy_version": "paper-default@1",
                    "model_provider_id": model_provider_id,
                    "symbols": symbols,
                    "catalog_binding": binding,
                }
            elif {"universe_mode", "research_mode", "catalog_binding"} & set(minimal):
                raise BootstrapApplicationError("ACCOUNT_CONFIG_DERIVATION_REQUEST_INVALID")
            if is_config4:
                # CONFIG/4 route identities and capacity metadata are derived
                # from the current saved settings. A browser-provided route
                # payload is never treated as model or counter authority.
                route_observed_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
                minimal = {
                    **minimal,
                    "team_role_routes": _build_current_config4_team_role_routes(
                        self.application.profile_dir,
                        self.application._profile_lease,
                        observed_at=route_observed_at,
                    ),
                }
            # Reject a model the Paper execution runtime cannot bind while the
            # user is still on the configuration form.  Without this the
            # mismatch only surfaces much later, at host open, as
            # PAPER_APPLICATION_MODEL_BINDING_MISMATCH.
            if isinstance(minimal, dict) and not is_config4:
                _assert_bindable_paper_model(
                    self.application.profile_dir,
                    minimal.get("model_name"),
                    profile_lease=self.application._profile_lease,
                )
            # When the caller does not declare trading days, read them from the
            # sourced calendar instead of making the user responsible for the
            # exchange schedule.  Declaring them is still allowed and is
            # reported as USER_DECLARED, never as verified.
            calendar_as_of = datetime.now(timezone.utc).astimezone(SHANGHAI)
            calendar = None
            provenance: dict | None = None
            if isinstance(minimal, dict) and minimal.get("trading_days") is None:
                from aq_next.data.trading_calendar import (
                    TradingCalendarError,
                    TradingCalendarProducer,
                )

                from aq_next.paper_account_config import _DERIVATION_HORIZON_DAYS

                producer_factory = (
                    self.application._calendar_producer_factory
                    or TradingCalendarProducer
                )
                producer = producer_factory(
                    self.application.profile_dir,
                    profile_lease=self.application._profile_lease,
                )
                try:
                    calendar, days = producer.upcoming(
                        as_of=calendar_as_of,
                        horizon=_DERIVATION_HORIZON_DAYS,
                    )
                except TradingCalendarError as exc:
                    raise BootstrapApplicationError(exc.code) from exc
                provenance = {
                    "trading_days": calendar.source_grade,
                    "source": calendar.source,
                    "source_grade": calendar.source_grade,
                    "coverage_start": calendar.coverage_start,
                    "coverage_end": calendar.coverage_end,
                    "content_version": calendar.content_version,
                    "first_day": days[0],
                    "day_count": len(days),
                }
            else:
                provenance = {"trading_days": "USER_DECLARED"}
            try:
                derived = derive_account_request(
                    minimal,
                    account_id=str(account["account_id"]),
                    initial_cash=str(account["initial_cash"]),
                    calendar=calendar,
                    as_of=calendar_as_of,
                )
            except PaperAccountConfigError as exc:
                raise BootstrapApplicationError(exc.code) from exc
            if is_config4:
                try:
                    from aq_next.paper_account_config import validate_config4_current_bindings

                    validate_config4_current_bindings(
                        self.application.profile_dir,
                        derived,
                        profile_lease=self.application._profile_lease,
                    )
                except PaperAccountConfigError as exc:
                    raise BootstrapApplicationError(exc.code) from exc
            if is_all_market or is_config4:
                self.application.issue_derived_configuration(derived)
            return {
                "status": "DERIVED",
                "configuration": derived,
                "calendar_provenance": provenance,
            }
        if action == "derive_daily_account_configuration":
            # Additive CONFIG/7 derivation from human choices only. Every
            # executable identity below is read from the original protected
            # owners; the browser supplies no route, policy, bundle, catalog,
            # grant, or rights identity.
            if type(payload) is not dict or set(payload) != {"minimal"}:
                raise BootstrapApplicationError("ACCOUNT_CONFIGURATION_REQUEST_INVALID")
            setup = application.account_setup()
            if setup["status"] != "INITIALIZED":
                raise BootstrapApplicationError("ACCOUNT_NOT_INITIALIZED")
            account = setup["account"]
            minimal = payload["minimal"]
            if type(minimal) is not dict:
                raise BootstrapApplicationError(
                    "ACCOUNT_CONFIG_DAILY_DERIVATION_INVALID",
                )
            model_source = minimal.get("model_source")
            if model_source is not None and (
                type(model_source) is not str
                or model_source not in {"SAVED_QUICK", "PINNED_LOCAL_QWEN"}
            ):
                raise BootstrapApplicationError(
                    "ACCOUNT_CONFIG_DAILY_DERIVATION_INVALID",
                )
            from aq_next.research.team_binding import MARKET_PAPER_STRATEGY

            # Only registered execution strategies may become the account root.
            # Saving still requires this exact owner-issued configuration.
            strategy_version = minimal.get("strategy_version", "paper-default@1")
            if strategy_version not in ("paper-default@1", MARKET_PAPER_STRATEGY):
                raise BootstrapApplicationError(
                    "ACCOUNT_CONFIG_DAILY_DERIVATION_INVALID",
                )
            human_choices = {
                "data_binding_id", "model_name", "symbols", "strategy_version",
                "universe_mode", "research_mode", "max_position_lots",
                "max_cash_fraction", "minimum_listing_calendar_months",
                "trading_days", "schedule", "local_model_resource_dir",
                "model_source",
                # The trusted-time source is a human choice, not a server
                # identity: it names a pre-registered NTP binding
                # (paper_account_config._CLOCK_BINDING_IDS) and the account
                # configuration freezes it.  Without this key the browser's
                # own signal is rejected here even though every downstream
                # owner already accepts it.
                "clock_binding_id",
            }
            if set(minimal) - human_choices:
                raise BootstrapApplicationError(
                    "ACCOUNT_CONFIG_DAILY_DERIVATION_INVALID",
                )
            # A trusted-time choice must still be one of the registered NTP
            # bindings.  An unregistered id is a browser-invented engineering
            # identity, not a human choice, and is refused by name here rather
            # than surfacing later as a generic field error.
            if "clock_binding_id" in minimal:
                from aq_next.paper_account_config import _CLOCK_BINDING_IDS

                if minimal["clock_binding_id"] not in _CLOCK_BINDING_IDS:
                    raise BootstrapApplicationError(
                        "ACCOUNT_CONFIG_DAILY_DERIVATION_INVALID",
                    )
            universe_choices = {"universe_mode", "research_mode"} & set(minimal)
            if universe_choices:
                if (
                    universe_choices != {"universe_mode", "research_mode"}
                    or minimal.get("universe_mode") != "ALL_MARKET"
                    or minimal.get("research_mode") != "LAYERED"
                    or "symbols" in minimal
                ):
                    raise BootstrapApplicationError(
                        "ACCOUNT_CONFIG_DAILY_DERIVATION_INVALID",
                    )
            elif "symbols" not in minimal:
                raise BootstrapApplicationError(
                    "ACCOUNT_CONFIG_DAILY_DERIVATION_INVALID",
                )
            # A daily source is an explicit human choice. Build only the
            # original lazy factory: this validates the exact saved,
            # credential-free EF/AK binding and never constructs an adapter,
            # SDK, socket, or source request.
            from aq_next.data.configured_daily_paper import (
                ConfiguredDailyPaperError,
                ConfiguredDailyPaperFactory,
                build_configured_daily_paper_factories,
            )
            data_binding_id = minimal.get("data_binding_id")
            if type(data_binding_id) is not str or data_binding_id not in {
                "EFINANCE", "AKSHARE",
            }:
                raise BootstrapApplicationError(
                    "ACCOUNT_CONFIG_DAILY_SOURCE_INVALID",
                )
            try:
                settings = application._config6_data_source_settings_instance()
                revision = settings.revision(data_binding_id)
                factories = build_configured_daily_paper_factories(
                    application.profile_dir,
                    data_binding_id,
                    profile_lease=application._profile_lease,
                )
                if (
                    len(factories) != 1
                    or type(factories[0]) is not ConfiguredDailyPaperFactory
                    or factories[0].provider_id != data_binding_id
                    or revision.get("source_revision_status") != "TRACKED"
                    or factories[0].source_revision
                    != revision.get("source_revision")
                ):
                    raise ConfiguredDailyPaperError(
                        "CONFIGURED_DAILY_PAPER_SOURCE_REVISION_CHANGED",
                    )
            except ConfiguredDailyPaperError as exc:
                raise BootstrapApplicationError(exc.code) from exc
            except Exception as exc:
                raise BootstrapApplicationError(
                    "CONFIGURED_DAILY_PAPER_SOURCE_UNAVAILABLE",
                ) from exc
            from aq_next.paper_account_config import (
                _local_model_resource_directory,
            )
            from aq_next.paper_daily_configuration import (
                _DAILY_MODEL_SOURCE_PINNED_LOCAL_QWEN,
                _PINNED_LOCAL_MODEL_NAME,
                _PINNED_LOCAL_MODEL_PROVIDER_ID,
                local_daily_model_team_role_routes,
            )

            local_model_name = _PINNED_LOCAL_MODEL_NAME
            local_model_selected = (
                model_source == _DAILY_MODEL_SOURCE_PINNED_LOCAL_QWEN
                if model_source is not None
                else minimal.get("model_name") == local_model_name
            )
            if local_model_selected and minimal.get("model_name") != local_model_name:
                raise BootstrapApplicationError(
                    "ACCOUNT_CONFIG_DAILY_DERIVATION_INVALID",
                )
            if "local_model_resource_dir" in minimal and not local_model_selected:
                raise BootstrapApplicationError(
                    "ACCOUNT_CONFIG_DAILY_DERIVATION_INVALID",
                )
            # This selector is an input hint only. The stored configuration
            # carries the server-resolved model identity, never the UI enum.
            minimal = {
                key: value for key, value in minimal.items()
                if key != "model_source"
            }
            if local_model_selected:
                if "local_model_resource_dir" in minimal:
                    try:
                        minimal = {
                            **minimal,
                            "local_model_resource_dir": _local_model_resource_directory(
                                minimal["local_model_resource_dir"],
                                model_name=local_model_name,
                                provider_id=_PINNED_LOCAL_MODEL_PROVIDER_ID,
                            ),
                        }
                    except PaperAccountConfigError as exc:
                        raise BootstrapApplicationError(exc.code) from exc
                minimal = {
                    **minimal,
                    "model_name": local_model_name,
                    "model_provider_id": _PINNED_LOCAL_MODEL_PROVIDER_ID,
                    "strategy_version": strategy_version,
                }
                team_role_routes = local_daily_model_team_role_routes(
                    observed_at=datetime.now(timezone.utc).isoformat(timespec="seconds"),
                )
            else:
                # Remote provider and role identities remain derived from the
                # current protected settings owner.
                from aq_next.providers.configured_model import configured_provider_id
                from aq_next.providers.settings import LLMSettingsStore
                try:
                    provider_config = LLMSettingsStore(
                        application.profile_dir,
                        profile_lease=application._profile_lease,
                    ).public_config()
                except Exception as exc:
                    raise BootstrapApplicationError(
                        "ACCOUNT_CONFIG_MODEL_ROUTE_NOT_READY",
                    ) from exc
                model_provider_id = configured_provider_id(
                    provider_config.get("provider_type"),
                    provider_config.get("protocol"),
                )
                quick_model = provider_config.get("quick_model")
                if (
                    provider_config.get("enabled") is not True
                    or model_provider_id is None
                    or type(quick_model) is not str
                    or not quick_model.strip()
                ):
                    raise BootstrapApplicationError(
                        "ACCOUNT_CONFIG_MODEL_ROUTE_NOT_READY",
                    )
                if "model_name" in minimal:
                    if type(minimal["model_name"]) is not str:
                        raise BootstrapApplicationError(
                            "ACCOUNT_CONFIG_DERIVATION_REQUEST_INVALID",
                        )
                    _assert_bindable_paper_model(
                        application.profile_dir,
                        minimal["model_name"],
                        profile_lease=application._profile_lease,
                    )
                minimal = {
                    **minimal,
                    "model_name": quick_model,
                    "model_provider_id": model_provider_id,
                    "strategy_version": strategy_version,
                }
            # ALL_MARKET/LAYERED is resolved once by the original server-owned
            # directory owner. Explicit symbols remain the original supported
            # selected scope and never receive a browser catalog binding.
            if universe_choices:
                directory = application.fetch_all_market_directory(
                    minimum_listing_calendar_months=minimal.get(
                        "minimum_listing_calendar_months", 12,
                    ),
                )
                symbols = [row.symbol for row in directory.rows]
                minimal = {
                    **minimal,
                    "symbols": symbols,
                    "catalog_binding": _catalog_binding_from_directory(
                        directory, symbols,
                    ),
                }
            if not local_model_selected:
                team_role_routes = _build_current_config4_team_role_routes(
                    application.profile_dir,
                    application._profile_lease,
                    observed_at=datetime.now(timezone.utc).isoformat(
                        timespec="seconds",
                    ),
                )
            if type(team_role_routes) is not list or len(team_role_routes) != 5:
                raise BootstrapApplicationError(
                    "ACCOUNT_CONFIG_MODEL_ROUTE_NOT_READY",
                )
            # Read the sourced horizon, then add its actual latest complete
            # reference day. Explicit days stay USER_DECLARED and are never
            # promoted to sourced verification.
            from aq_next.data.trading_calendar import (
                TradingCalendarError,
                TradingCalendarProducer,
            )
            from aq_next.paper_account_config import (
                _DERIVATION_HORIZON_DAYS,
                _DERIVED_CALENDAR_ID,
            )
            from aq_next.paper_daily_configuration import (
                calendar_days_with_daily_reference,
                prepare_daily_derivation_selection,
            )
            calendar_as_of = datetime.now(timezone.utc).astimezone(SHANGHAI)
            calendar = None
            declared_days = minimal.get("trading_days")
            if declared_days is None:
                producer_factory = (
                    application._calendar_producer_factory
                    or TradingCalendarProducer
                )
                producer = producer_factory(
                    application.profile_dir,
                    profile_lease=application._profile_lease,
                )
                try:
                    calendar, upcoming = producer.upcoming(
                        as_of=calendar_as_of,
                        horizon=_DERIVATION_HORIZON_DAYS,
                    )
                    trading_days = calendar_days_with_daily_reference(
                        calendar, upcoming, as_of=calendar_as_of,
                    )
                except TradingCalendarError as exc:
                    raise BootstrapApplicationError(exc.code) from exc
                except PaperAccountConfigError as exc:
                    raise BootstrapApplicationError(exc.code) from exc
                provenance = {
                    "trading_days": calendar.source_grade,
                    "source": calendar.source,
                    "source_grade": calendar.source_grade,
                    "coverage_start": calendar.coverage_start,
                    "coverage_end": calendar.coverage_end,
                    "content_version": calendar.content_version,
                    "first_day": trading_days[0],
                    "day_count": len(trading_days),
                }
                calendar_id = calendar.calendar_id
            else:
                if (
                    type(declared_days) not in (list, tuple)
                    or any(type(day) is not str for day in declared_days)
                ):
                    raise BootstrapApplicationError(
                        "ACCOUNT_CONFIG_DAILY_DERIVATION_INVALID",
                    )
                trading_days = tuple(declared_days)
                provenance = {"trading_days": "USER_DECLARED"}
                calendar_id = _DERIVED_CALENDAR_ID
            try:
                selection = prepare_daily_derivation_selection(
                    minimal,
                    trading_days=trading_days,
                    calendar_id=calendar_id,
                    team_role_routes=team_role_routes,
                )
                derived = derive_account_request(
                    selection,
                    account_id=str(account["account_id"]),
                    initial_cash=str(account["initial_cash"]),
                    calendar=calendar,
                    as_of=calendar_as_of,
                )
                from aq_next.paper_account_config import (
                    validate_config4_current_bindings,
                )
                validate_config4_current_bindings(
                    application.profile_dir,
                    derived,
                    profile_lease=application._profile_lease,
                )
            except PaperAccountConfigError as exc:
                raise BootstrapApplicationError(exc.code) from exc
            application.issue_derived_configuration(derived)
            return {
                "status": "DERIVED",
                "configuration": derived,
                "calendar_provenance": provenance,
            }
        if action == "assemble_account":
            if type(payload) is not dict or set(payload) != {"command_key"}:
                raise BootstrapApplicationError("ACCOUNT_ASSEMBLY_REQUEST_INVALID")
            return application.assemble_account(command_key=payload["command_key"])
        if action == "repair_account_configuration":
            # Rebuild the configuration from the ledger's own binding. Needed
            # when a configuration names a policy the ledger was never bound to
            # -- a legacy placeholder did exactly that, and the ledger's binding
            # is the only verifiable source for what it should say instead.
            if type(payload) is not dict or set(payload) != {"command_key"}:
                raise BootstrapApplicationError("ACCOUNT_CONFIGURATION_REQUEST_INVALID")
            return application.repair_account_configuration(command_key=payload["command_key"])
        if action in {"preview_stock_pool_addition", "confirm_stock_pool_addition"}:
            return application.stock_pool_addition(action, request=payload)
        if action == "switch_daily_source_to_personal":
            return application.switch_daily_source_to_personal(request=payload)
        if action == "reassemble_account":
            # Re-assembly is only meaningful after the configuration changed;
            # it rebuilds the session and scheduler that were bound to the old
            # one, keeping jobs.sqlite3 and archiving the superseded files.
            if type(payload) is not dict or set(payload) != {"command_key"}:
                raise BootstrapApplicationError("ACCOUNT_ASSEMBLY_REQUEST_INVALID")
            return application.reassemble_account(command_key=payload["command_key"])
        if action == "open_paper_application":
            if type(payload) is not dict or set(payload) != {"command_key"}:
                raise BootstrapApplicationError("PAPER_APPLICATION_REQUEST_INVALID")
            return application.open_paper_application(command_key=payload["command_key"])
        if action == "prepare_paper_application":
            if type(payload) is not dict or set(payload) != {"command_key"}:
                raise BootstrapApplicationError("PAPER_APPLICATION_PREPARE_REQUEST_INVALID")
            return application.prepare_paper_application(command_key=payload["command_key"])
        if action == "qualify_model_inference":
            if type(payload) is not dict or set(payload) != {"command_key"}:
                raise BootstrapApplicationError(
                    "PAPER_INFERENCE_QUALIFICATION_REQUEST_INVALID"
                )
            return application.qualify_model_inference(
                command_key=payload["command_key"]
            )
        if action == "qualify_daily_scope_model_inference":
            if (
                type(payload) is not dict
                or set(payload) != {"command_key", "task_key"}
            ):
                raise BootstrapApplicationError(
                    "PAPER_DAILY_SCOPE_INFERENCE_QUALIFICATION_REQUEST_INVALID",
                )
            return application.qualify_daily_scope_model_inference(
                command_key=payload["command_key"],
                task_key=payload["task_key"],
            )
        if action == "current_vintage_research":
            return application.current_vintage_research(payload)
        if action == "research_observation_only":
            if type(payload) is not dict:
                raise BootstrapApplicationError("PAPER_RESEARCH_OBSERVATION_REQUEST_INVALID")
            scope_keys = {"account_id", "configuration_digest"}
            keys = set(payload)
            expected_scope = None
            if scope_keys <= keys:
                expected_scope = (payload["account_id"], payload["configuration_digest"])
                keys -= scope_keys
            modes = keys & {"refresh_only", "collect_only", "market_only"}
            if (len(modes) > 1 or any(payload[mode] is not True for mode in modes)
                    or modes and expected_scope is None
                    or modes & {"collect_only", "market_only"} and "instrument_id" not in keys):
                raise BootstrapApplicationError("PAPER_RESEARCH_OBSERVATION_REQUEST_INVALID")
            if keys - modes not in ({"command_key"}, {"command_key", "instrument_id"}):
                raise BootstrapApplicationError("PAPER_RESEARCH_OBSERVATION_REQUEST_INVALID")
            return application.research_observation_only(
                command_key=payload["command_key"], instrument_id=payload.get("instrument_id"),
                expected_scope=expected_scope, **{mode: True for mode in modes},
            )
        if action == "start_paper_application":
            if (
                type(payload) is not dict
                or not {"command_key"} <= set(payload)
                or set(payload) - {"command_key", "active_only", "reviewed_identity"}
                or ("active_only" in payload and type(payload["active_only"]) is not bool)
                or {"active_only", "reviewed_identity"} <= set(payload)
            ):
                raise BootstrapApplicationError("PAPER_APPLICATION_REQUEST_INVALID")
            result = application.start_paper_application(
                command_key=payload["command_key"],
                active_only=payload.get("active_only", False),
                **({"reviewed_identity": payload["reviewed_identity"]} if "reviewed_identity" in payload else {}),
            )
            self._user_uat_note_start_result(payload["command_key"], result)
            return result
        if action == "bind_execution_policy":
            if type(payload) is not dict or set(payload) != {"command_key"}:
                raise BootstrapApplicationError("BIND_EXECUTION_POLICY_REQUEST_INVALID")
            return application.bind_execution_policy(command_key=payload["command_key"])
        if action == "list_model_directory":
            # Discovery, not configuration.  The settings form's Base URL, API
            # Key and interface type are used *before* they are saved, because
            # that is when a user needs to find out which model ids the endpoint
            # actually serves -- otherwise they must guess an id, save it, and
            # only then be told it is wrong.  Nothing is persisted here and the
            # key is never returned.  Reachable before the Paper host opens: it
            # touches only the model settings store, not the account or ledger.
            if type(payload) is not dict:
                raise BootstrapApplicationError("MODEL_DIRECTORY_REQUEST_INVALID")
            from aq_next.providers.configured_model import ConfiguredModelError
            from aq_next.providers.model_directory import list_model_directory
            from aq_next.providers.settings import LLMSettingsStore

            try:
                return list_model_directory(
                    LLMSettingsStore(
                        application.profile_dir,
                        profile_lease=application._profile_lease,
                    ),
                    payload,
                    remember_saved_models=True,
                )
            except ConfiguredModelError as exc:
                raise BootstrapApplicationError(exc.code) from exc
        if action in {"pause", "stop", "resume"}:
            # Preserve the bootstrap contract until the product host has
            # actually been opened.  These commands are application controls,
            # not a way to probe or mutate an unopened bootstrap object.
            if application.paper_application is None:
                raise BootstrapApplicationError("PAPER_BOOTSTRAP_NOT_READY", action)
            if type(payload) is not dict or set(payload) != {"command_key"}:
                raise BootstrapApplicationError("PAPER_APPLICATION_CONTROL_REQUEST_INVALID")
            generation, _deadline = application._close_admission.current_capabilities()
            remediation_generation = (
                generation if generation is not None and action in {"pause", "stop"} else None
            )
            return application.control_paper_application(
                command_key=payload["command_key"], action=action,
                _close_generation=remediation_generation,
            )
        if action == "team_recovery_resume":
            if application.paper_application is None:
                raise BootstrapApplicationError("PAPER_BOOTSTRAP_NOT_READY", action)
            if type(payload) is not dict or set(payload) != {
                "command_key", "team_run_id", "reason",
            }:
                raise BootstrapApplicationError("TEAM_RECOVERY_REQUEST_INVALID")
            from aq_next.paper_application import (
                PaperApplicationError,
                require_issued_paper_application,
            )
            try:
                issued = require_issued_paper_application(application.paper_application)
                return dict(issued.resume_after_team_decision(
                    payload["command_key"],
                    team_run_id=payload["team_run_id"],
                    reason=payload["reason"],
                ))
            except PaperApplicationError as exc:
                raise BootstrapApplicationError(exc.code) from exc
            except Exception as exc:
                code = getattr(exc, "code", None)
                raise BootstrapApplicationError(
                    code if type(code) is str else "TEAM_RECOVERY_RESUME_FAILED"
                ) from exc
        if action == "emergency_stop":
            if application.paper_application is None:
                raise BootstrapApplicationError("PAPER_BOOTSTRAP_NOT_READY", action)
            if type(payload) is not dict or set(payload) != {"command_key", "reason"}:
                raise BootstrapApplicationError("PAPER_EMERGENCY_STOP_REQUEST_INVALID")
            generation, _deadline = application._close_admission.current_capabilities()
            return application.emergency_stop_paper_application(
                command_key=payload["command_key"],
                reason=payload["reason"],
                _close_generation=generation,
            )
        if action == "release_emergency_stop":
            if application.paper_application is None:
                raise BootstrapApplicationError("PAPER_BOOTSTRAP_NOT_READY", action)
            if type(payload) is not dict or set(payload) != {"command_key"}:
                raise BootstrapApplicationError("PAPER_EMERGENCY_STOP_RELEASE_REQUEST_INVALID")
            return application.release_emergency_stop_paper_application(
                command_key=payload["command_key"],
            )
        if action == "recover_pending_durability":
            if application.paper_application is None:
                raise BootstrapApplicationError("PAPER_BOOTSTRAP_NOT_READY", action)
            if type(payload) is not dict or set(payload) != {"command_key"}:
                raise BootstrapApplicationError("PAPER_PENDING_DURABILITY_RECOVERY_REQUEST_INVALID")
            return application.recover_pending_durability_paper_application(
                command_key=payload["command_key"],
            )
        if action == "abandon_pending_durability":
            if application.paper_application is None:
                raise BootstrapApplicationError("PAPER_BOOTSTRAP_NOT_READY", action)
            if type(payload) is not dict or set(payload) != {"command_key", "reason"}:
                raise BootstrapApplicationError("PAPER_PENDING_DURABILITY_ABANDON_REQUEST_INVALID")
            return application.abandon_pending_durability_paper_application(
                command_key=payload["command_key"],
                reason=payload["reason"],
            )
        raise BootstrapApplicationError("PAPER_BOOTSTRAP_NOT_READY", str(action))


def _register(application: BootstrapApplication) -> None:
    identity = id(application)

    def discard(reference: weakref.ReferenceType[BootstrapApplication]) -> None:
        with _REGISTRY_LOCK:
            if _ISSUED_APPLICATIONS.get(identity) is reference:
                _ISSUED_APPLICATIONS.pop(identity, None)

    with _REGISTRY_LOCK:
        _ISSUED_APPLICATIONS[identity] = weakref.ref(application, discard)


def require_issued_bootstrap_application(application: object) -> BootstrapApplication:
    if type(application) is not BootstrapApplication:
        raise BootstrapApplicationError("PAPER_BOOTSTRAP_NOT_FACTORY_ISSUED")
    with _REGISTRY_LOCK:
        reference = _ISSUED_APPLICATIONS.get(id(application))
        if reference is None or reference() is not application or application._closed:
            raise BootstrapApplicationError("PAPER_BOOTSTRAP_NOT_FACTORY_ISSUED")
    return application


def bootstrap_workbench_for(application: object) -> BootstrapWorkbench:
    issued = require_issued_bootstrap_application(application)
    if issued._close_workbench is None:
        generation, _deadline = issued._close_admission.current_capabilities()
        if generation is not None:
            raise BootstrapApplicationError("PAPER_CLOSE_ADMISSION_LATCHED")
        issued._close_workbench = BootstrapWorkbench(issued, _token=_WORKBENCH_TOKEN)
    return issued._close_workbench


def _bootstrap_admission_entry(method):
    @wraps(method)
    def admitted(self, *args, **kwargs):
        admission = getattr(self, "_close_admission", None)
        if type(admission) is not PaperCloseAdmission:
            return method(self, *args, **kwargs)
        generation = kwargs.get("_close_generation")
        operation = "BOOTSTRAP_" + method.__name__.upper()
        if method.__name__ == "control_paper_application" and generation is not None:
            action = kwargs.get("action")
            if isinstance(action, str) and action.upper() in {"PAUSE", "STOP"}:
                operation = action.upper() + "_REMEDIATION"
            else:
                operation = "BOOTSTRAP_CONTROL_PAPER_APPLICATION"
        elif method.__name__ == "emergency_stop_paper_application" and generation is not None:
            operation = "STOP_REMEDIATION"
        try:
            with admission.enter("BOOTSTRAP", operation, close_generation=generation) as scope:
                scope.validate_entry()
                return method(self, *args, **kwargs)
        except PaperCloseError as exc:
            raise BootstrapApplicationError(exc.code) from exc
    return admitted


for _bootstrap_method_name in (
    "account_setup", "fetch_all_market_directory", "issue_derived_configuration",
    "derive_config6_account_configuration", "configure_config6_account",
    "repair_account_configuration", "reassemble_account", "assemble_account",
    "switch_daily_source_to_personal", "stock_pool_addition",
    "configure_account", "initialize_account", "open_paper_application",
    "prepare_paper_application",
    "qualify_model_inference", "qualify_daily_scope_model_inference",
    "current_vintage_research", "research_observation_only", "bind_execution_policy",
    "control_paper_application", "emergency_stop_paper_application",
    "release_emergency_stop_paper_application", "control_credit_risk",
    "recover_pending_durability_paper_application",
    "abandon_pending_durability_paper_application",
    "start_paper_application", "load_restore_target_grant",
    "revalidate_profile_restore_target", "record_profile_restore_adoption",
    "inspect_historical_replay_qualification",
):
    setattr(
        BootstrapApplication,
        _bootstrap_method_name,
        _bootstrap_admission_entry(getattr(BootstrapApplication, _bootstrap_method_name)),
    )


def _bootstrap_workbench_execute_entry(method):
    @wraps(method)
    def admitted(self, *args, **kwargs):
        generation, _deadline = self._close_admission.current_capabilities()
        action = args[0] if args else kwargs.get("action")
        normalized_action = action.upper() if isinstance(action, str) else None
        remediation = generation is not None and normalized_action in {
            "PAUSE", "STOP", "EMERGENCY_STOP",
        }
        operation = (normalized_action + "_REMEDIATION") if remediation else "WORKBENCH_BOOTSTRAP_EXECUTE"
        try:
            with self._close_admission.enter(
                "WORKBENCH", operation,
                close_generation=generation if remediation else None,
            ) as scope:
                scope.recheck()
                return method(self, *args, **kwargs)
        except PaperCloseError as exc:
            raise BootstrapApplicationError(exc.code) from exc
    return admitted


BootstrapWorkbench.execute = _bootstrap_workbench_execute_entry(BootstrapWorkbench.execute)


def create_bootstrap_application(
    profile_dir: str | Path, profile_lease: ProfileLease, *, resource_factory=None,
    catalog_provider_factory=None, calendar_producer_factory=None,
) -> BootstrapApplication:
    """Issue status-only state after a host has acquired the exact profile lease."""
    if type(profile_lease) is not ProfileLease:
        raise BootstrapApplicationError("PAPER_BOOTSTRAP_LEASE_REQUIRED")
    profile_lease.assert_owner()
    profile = Path(profile_dir).expanduser().absolute().resolve(strict=True)
    if profile_lease.profile_root.resolve() != profile:
        raise BootstrapApplicationError("PAPER_BOOTSTRAP_LEASE_PROFILE_MISMATCH")
    marker_status = _profile_restore_marker_status(profile)
    reasons = _NOT_READY_REASONS
    restore_completion = None
    account = None
    if marker_status == "ABSENT":
        with profile_initialization_lock(profile):
            account = _validate_account_core(profile)
    elif marker_status == "COMPLETED":
        try:
            from aq_next.persistence.profile_cut_authority import ProfileCutAuthority
            from aq_next.persistence.profile_restore_stage import verify_profile_restore_completion

            restore_completion = verify_profile_restore_completion(
                profile_cut_authority=ProfileCutAuthority.open(),
                target_profile_lease=profile_lease,
            )
            if _restore_completion_projection(restore_completion) is None:
                raise BootstrapApplicationError("PROFILE_RESTORE_COMPLETION_UNVERIFIED")
        except BootstrapApplicationError:
            raise
        except Exception as exc:
            code = getattr(exc, "code", "PROFILE_RESTORE_COMPLETION_UNAVAILABLE")
            if type(code) is not str or re.fullmatch(r"[A-Z0-9_]{1,96}", code) is None:
                code = "PROFILE_RESTORE_COMPLETION_UNAVAILABLE"
            raise BootstrapApplicationError(code) from exc
    else:
        reason = "PROFILE_RESTORE_PENDING" if marker_status == "PENDING" else "PROFILE_RESTORE_MARKER_INVALID"
        reasons = (*_NOT_READY_REASONS, reason)
    application = BootstrapApplication(
        profile,
        reasons,
        profile_lease=profile_lease,
        resource_factory=resource_factory,
        catalog_provider_factory=catalog_provider_factory,
        calendar_producer_factory=calendar_producer_factory,
        _token=_BOOTSTRAP_TOKEN,
    )
    application._restore_completion_result = restore_completion
    _register(application)
    if marker_status == "ABSENT" and account is None and profile_lease.created_profile_root and os.name == "nt":
        from aq_next.persistence.path_guard import PathGuardError
        from aq_next.providers.secret_store import SecretStorageError

        try:
            application._config6_settings_store().mark_new_profile_for_model_setup()
        except (OSError, PathGuardError, ProfileLeaseError, SecretStorageError):
            # Optional onboarding must leave the normal settings path available
            # when protected storage cannot record a fresh profile.
            application._first_model_setup_unverified = True
    return application


__all__ = [
    "BootstrapApplication",
    "BootstrapApplicationError",
    "BootstrapWorkbench",
    "bootstrap_workbench_for",
    "create_bootstrap_application",
    "require_issued_bootstrap_application",
]
