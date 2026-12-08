"""Strict, non-secret configuration manifest for a Paper application.

The manifest selects already verified resources.  It never carries readiness
booleans, credentials, provider responses, or authority to create a runtime.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, field, replace
from decimal import Decimal, InvalidOperation
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import tempfile
from typing import Any, Literal

from aq_next.paper_scheduler import PaperSchedulerError, ScheduleManifest
from aq_next.persistence.path_guard import (
    PathGuardError,
    assert_regular_owned_file,
    assert_sqlite_owned_paths,
)
from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError


SCHEMA = "AQN-PAPER-PROFILE/1"
FILE_NAME = "paper-profile.json"
MAX_BYTES = 256 * 1024
_IDENTIFIER = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:@+-]{0,127}$")
_SYMBOL = re.compile(r"^[0-9]{6}\.(?:SH|SZ|BJ)$")
_DIGEST = re.compile(r"^[0-9a-f]{64}$")


class PaperProfileError(RuntimeError):
    def __init__(self, code: str, message: str = "") -> None:
        super().__init__(f"{code}: {message}" if message else code)
        self.code = code


class PaperProfileManifestMissing(PaperProfileError):
    """An absent manifest retains the existing public path rejection code."""


@dataclass(frozen=True)
class PaperCatalogPartition:
    partition_id: str
    provider_id: str
    domain: str
    query_identity: str
    observed_at: str
    reported_total: int | None
    retrieved_count: int
    eligible_count: int
    excluded_count: int
    exclusion_reasons: tuple[tuple[str, int], ...]
    coverage_basis: str

    def body(self) -> dict[str, Any]:
        return {
            "partition_id": self.partition_id,
            "provider_id": self.provider_id,
            "domain": self.domain,
            "query_identity": self.query_identity,
            "observed_at": self.observed_at,
            "reported_total": self.reported_total,
            "retrieved_count": self.retrieved_count,
            "eligible_count": self.eligible_count,
            "excluded_count": self.excluded_count,
            "exclusion_reasons": [
                {"reason": reason, "count": count}
                for reason, count in self.exclusion_reasons
            ],
            "coverage_basis": self.coverage_basis,
        }


@dataclass(frozen=True)
class PaperCatalogBinding:
    schema: str
    provider_id: str
    market: str
    observed_at: str
    catalog_digest: str
    symbols_digest: str
    reported_total: int
    retrieved_count: int
    eligible_count: int
    source_identity: str | None = None
    partitions: tuple[PaperCatalogPartition, ...] | None = None
    listing_effective_at: str | None = None
    cross_source_reconciliation: str | None = None
    coverage_note: str | None = None

    def body(self) -> dict[str, Any]:
        value = {
            "schema": self.schema,
            "provider_id": self.provider_id,
            "market": self.market,
            "observed_at": self.observed_at,
            "catalog_digest": self.catalog_digest,
            "symbols_digest": self.symbols_digest,
            "reported_total": self.reported_total,
            "retrieved_count": self.retrieved_count,
            "eligible_count": self.eligible_count,
        }
        if self.source_identity is not None:
            value.update({
                "source_identity": self.source_identity,
                "partitions": [part.body() for part in self.partitions or ()],
                "listing_effective_at": self.listing_effective_at,
                "cross_source_reconciliation": self.cross_source_reconciliation,
                "coverage_note": self.coverage_note,
            })
        return value


def catalog_binding_from_configuration(
    universe_mode: str, research_mode: str, binding: Any, symbols: tuple[str, ...] | list[str]
) -> PaperCatalogBinding:
    """Validate and freeze the compact server-issued directory binding."""
    from aq_next.paper_account_config import _universe_fields

    try:
        normalized_binding = _universe_fields({
            "universe_mode": universe_mode,
            "research_mode": research_mode,
            "catalog_binding": binding,
        }, symbols)["catalog_binding"]
    except Exception as exc:
        raise PaperProfileError("PAPER_PROFILE_UNIVERSE_BINDING_INVALID") from exc
    values = {
        key: normalized_binding[key]
        for key in (
            "schema", "provider_id", "market", "observed_at", "catalog_digest",
            "symbols_digest", "reported_total", "retrieved_count", "eligible_count",
        )
    }
    parts = normalized_binding.get("partitions")
    if parts is not None:
        values.update({
            "source_identity": normalized_binding["source_identity"],
            "partitions": tuple(PaperCatalogPartition(
                **{
                    **{key: part[key] for key in (
                        "partition_id", "provider_id", "domain", "query_identity",
                        "observed_at", "reported_total", "retrieved_count", "eligible_count",
                        "excluded_count", "coverage_basis",
                    )},
                    "exclusion_reasons": tuple(
                        (item["reason"], item["count"])
                        for item in part["exclusion_reasons"]
                    ),
                }
            ) for part in parts),
            "listing_effective_at": normalized_binding["listing_effective_at"],
            "cross_source_reconciliation": normalized_binding["cross_source_reconciliation"],
            "coverage_note": normalized_binding["coverage_note"],
        })
    return PaperCatalogBinding(**values)


@dataclass(frozen=True)
class PaperProfileManifest:
    profile_id: str
    profile_binding: str
    account_id: str
    initial_cash: str
    strategy_version: str
    policy_id: str
    policy_digest: str
    calendar_digest: str
    schedule: ScheduleManifest
    symbols: tuple[str, ...]
    model_grant_id: str
    model_grant_version: int
    model_account_id: str
    model_name: str
    model_provider_id: str
    data_binding_id: str
    clock_binding_id: str
    universe_mode: str | None
    research_mode: str | None
    catalog_binding: PaperCatalogBinding | None
    research_interval_minutes: int | None
    market_observation_interval_seconds: int | None
    digest: str
    _source_identity: tuple[int, int, int, int] | None = field(
        default=None, repr=False, compare=False
    )

    def body(self) -> dict[str, Any]:
        value = asdict(self)
        value.pop("digest")
        value.pop("_source_identity")
        value["schema"] = SCHEMA
        value["symbols"] = list(self.symbols)
        if self.research_interval_minutes is None:
            value.pop("research_interval_minutes")
        if self.market_observation_interval_seconds is None:
            value.pop("market_observation_interval_seconds")
        if self.universe_mode is None:
            value.pop("universe_mode")
            value.pop("research_mode")
            value.pop("catalog_binding")
        elif self.catalog_binding is not None:
            value["catalog_binding"] = self.catalog_binding.body()
        # Project the schedule through its own canonical body. `asdict()` walks
        # nested dataclasses and would leak task-scoped fields that the profile
        # manifest schema does not admit (e.g. daily_scope_binding_json), which
        # makes the published manifest unparseable and breaks the C16 round-trip
        # equality check in publish_paper_profile.
        value["schedule"] = self.schedule.body()
        return value


@dataclass(frozen=True)
class PaperProfilePublication:
    """Exact result of one original-owner C16 profile publication."""

    manifest: PaperProfileManifest
    artifact_sha256: str
    outcome: Literal["PUBLISHED", "EXISTING"]


@dataclass(frozen=True)
class _OwnedFileSnapshot:
    identity: tuple[int, int, int, int]
    raw: bytes


@dataclass(frozen=True)
class _C16SourceFacts:
    account_identity: tuple[str, str, str, str]
    configuration: dict[str, Any]
    assembly: dict[str, Any]
    configuration_file: _OwnedFileSnapshot
    assembly_file: _OwnedFileSnapshot


def _owned_file_snapshot(
    path: Path, *, max_bytes: int, allow_missing: bool = False
) -> _OwnedFileSnapshot | None:
    """Read one owned regular file through a stable, no-follow handle."""
    try:
        before = assert_regular_owned_file(path, allow_missing=allow_missing)
        if before is None:
            return None
        flags = os.O_RDONLY | getattr(os, "O_BINARY", 0) | getattr(os, "O_CLOEXEC", 0)
        flags |= getattr(os, "O_NOFOLLOW", 0)
        descriptor = os.open(path, flags)
        try:
            opened = os.fstat(descriptor)
            if (
                not stat.S_ISREG(opened.st_mode)
                or opened.st_nlink != 1
                or (opened.st_dev, opened.st_ino) != (before.st_dev, before.st_ino)
            ):
                raise PathGuardError("opened owner file is not the same owned regular file")
            if opened.st_size > max_bytes:
                raise PaperProfileError("PAPER_PROFILE_OWNER_FILE_TOO_LARGE", path.name)
            chunks: list[bytes] = []
            total = 0
            while True:
                block = os.read(descriptor, min(64 * 1024, max_bytes + 1 - total))
                if not block:
                    break
                chunks.append(block)
                total += len(block)
                if total > max_bytes:
                    raise PaperProfileError("PAPER_PROFILE_OWNER_FILE_TOO_LARGE", path.name)
            raw = b"".join(chunks)
            after = assert_regular_owned_file(path)
            identity = (opened.st_dev, opened.st_ino, opened.st_size, opened.st_mtime_ns)
            if after is None or identity != (
                after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns
            ) or len(raw) != opened.st_size:
                raise PathGuardError("owner file changed while reading")
            return _OwnedFileSnapshot(identity, raw)
        finally:
            os.close(descriptor)
    except PaperProfileError:
        raise
    except (OSError, PathGuardError) as exc:
        raise PaperProfileError("PAPER_PROFILE_OWNER_FILE_UNTRUSTED", path.name) from exc


def _rename_profile_file_without_replace(source: Path, destination: Path) -> None:
    """Atomically install one profile file while refusing an existing target."""
    if os.name == "nt":
        os.rename(source, destination)
        return
    os.link(source, destination, follow_symlinks=False)
    try:
        os.unlink(source)
    except OSError:
        try:
            os.unlink(destination)
        except OSError:
            pass
        raise


def _unlink_profile_file_if_owned(path: Path, identity: tuple[int, int]) -> None:
    """Remove only the exact regular file installed by this call."""
    try:
        current = path.lstat()
        if (
            not stat.S_ISREG(current.st_mode)
            or current.st_nlink != 1
            or (current.st_dev, current.st_ino) != identity
        ):
            raise PaperProfileError("PAPER_PROFILE_PUBLICATION_ROLLBACK_OWNERSHIP_LOST")
        path.unlink()
        if os.path.lexists(path):
            raise PaperProfileError("PAPER_PROFILE_PUBLICATION_ROLLBACK_FAILED")
    except PaperProfileError:
        raise
    except FileNotFoundError:
        return
    except OSError as exc:
        raise PaperProfileError("PAPER_PROFILE_PUBLICATION_ROLLBACK_FAILED") from exc


def _write_profile_manifest_without_replace(
    profile: Path, payload: bytes
) -> tuple[tuple[int, int], _OwnedFileSnapshot]:
    path = profile / FILE_NAME
    descriptor = -1
    temporary: Path | None = None
    temporary_identity: tuple[int, int] | None = None
    published_identity: tuple[int, int] | None = None
    try:
        descriptor, temporary_name = tempfile.mkstemp(
            prefix=f".{FILE_NAME}.", suffix=".tmp", dir=profile
        )
        temporary = Path(temporary_name)
        opened = os.fstat(descriptor)
        if not stat.S_ISREG(opened.st_mode) or opened.st_nlink != 1:
            raise OSError("temporary profile manifest is not an owned regular file")
        temporary_identity = (opened.st_dev, opened.st_ino)
        remaining = memoryview(payload)
        while remaining:
            written = os.write(descriptor, remaining)
            if written <= 0:
                raise OSError("profile manifest write made no progress")
            remaining = remaining[written:]
        os.fsync(descriptor)
        closing_descriptor = descriptor
        descriptor = -1
        os.close(closing_descriptor)
        _rename_profile_file_without_replace(temporary, path)
        current = path.lstat()
        if (
            not stat.S_ISREG(current.st_mode)
            or current.st_nlink != 1
            or (current.st_dev, current.st_ino) != temporary_identity
        ):
            raise OSError("published profile manifest changed during commit")
        published_identity = (current.st_dev, current.st_ino)
        committed = _owned_file_snapshot(path, max_bytes=MAX_BYTES)
        if committed is None or committed.raw != payload:
            raise OSError("published profile manifest bytes do not match the candidate")
        return published_identity, committed
    except FileExistsError as exc:
        raise PaperProfileError("PAPER_PROFILE_ALREADY_EXISTS") from exc
    except PaperProfileError:
        if published_identity is None and temporary_identity is not None:
            try:
                current = path.lstat()
                if (current.st_dev, current.st_ino) == temporary_identity:
                    published_identity = (current.st_dev, current.st_ino)
            except FileNotFoundError:
                pass
        if published_identity is not None:
            _unlink_profile_file_if_owned(path, published_identity)
        raise
    except OSError as exc:
        if published_identity is None and temporary_identity is not None:
            try:
                current = path.lstat()
                if (current.st_dev, current.st_ino) == temporary_identity:
                    published_identity = (current.st_dev, current.st_ino)
            except FileNotFoundError:
                pass
        if published_identity is not None:
            _unlink_profile_file_if_owned(path, published_identity)
        raise PaperProfileError("PAPER_PROFILE_PUBLICATION_FAILED") from exc
    finally:
        if descriptor >= 0:
            os.close(descriptor)
        if temporary is not None and temporary_identity is not None:
            cleanup_error = False
            try:
                current = temporary.lstat()
                if (current.st_dev, current.st_ino) == temporary_identity:
                    temporary.unlink()
                else:
                    cleanup_error = True
            except FileNotFoundError:
                pass
            except OSError:
                cleanup_error = True
            if cleanup_error:
                raise PaperProfileError("PAPER_PROFILE_TEMPORARY_CLEANUP_FAILED")


def _c16_source_facts(profile: Path, profile_lease: ProfileLease) -> _C16SourceFacts:
    """Read the C16 projection only through its current original owners."""
    from aq_next.paper_account import (
        PaperAccountError,
        inspect_account_identity,
        inspect_initialized_account,
        profile_initialization_lock,
    )
    from aq_next.paper_account_assembly import (
        JOBS_NAME,
        RECEIPT_NAME,
        SCHEDULER_ANCHOR_NAME,
        SCHEDULER_NAME,
        SESSION_NAME,
        PaperAccountAssemblyError,
        inspect_account_assembly,
        profile_assembly_lock,
    )
    from aq_next.paper_account_config import (
        FILE_NAME as CONFIG_FILE_NAME,
        SCHEMA as CONFIG_SCHEMA,
        SCHEMA_V4 as CONFIG_SCHEMA_V4,
        SCHEMA_V5 as CONFIG_SCHEMA_V5,
        SCHEMA_V6 as CONFIG_SCHEMA_V6,
        PaperAccountConfigError,
        inspect_account_configuration,
        profile_configuration_lock,
    )
    from aq_next.persistence.ledger import LedgerError, PaperLedgerStore
    from aq_next.paper_scheduler import PaperScheduler, PaperSchedulerError
    from aq_next.paper_session import PaperSessionError, PaperSessionStore

    try:
        account = None
        try:
            account = inspect_initialized_account(profile)
        except PaperAccountError:
            # Evolved accounts retain the same original setup identity and are
            # verified by the account owner's read-only identity inspection.
            account = None
        if account is None:
            account = inspect_account_identity(profile)
    except PaperAccountError as exc:
        raise PaperProfileError("PAPER_PROFILE_ACCOUNT_PROOF_INVALID", exc.code) from exc
    if type(account) is not dict or account.get("status") != "COMPLETE":
        raise PaperProfileError("PAPER_PROFILE_ACCOUNT_NOT_INITIALIZED")
    summary = account.get("account")
    if type(summary) is not dict or any(
        type(summary.get(field)) is not str
        for field in ("account_id", "initial_cash", "origin")
    ):
        raise PaperProfileError("PAPER_PROFILE_ACCOUNT_IDENTITY_INVALID")
    if (
        summary.get("account_type") not in {None, "PAPER_CASH"}
        or summary["origin"] != "PAPER_DEFAULT"
    ):
        raise PaperProfileError("PAPER_PROFILE_C16_CASH_ACCOUNT_REQUIRED")

    configuration_path = profile / CONFIG_FILE_NAME
    configuration_before = _owned_file_snapshot(
        configuration_path, max_bytes=2 * 1024 * 1024, allow_missing=True
    )
    if configuration_before is None:
        raise PaperProfileError("PAPER_PROFILE_CONFIGURATION_MISSING")
    try:
        config_inspection = inspect_account_configuration(profile)
    except PaperAccountConfigError as exc:
        raise PaperProfileError("PAPER_PROFILE_CONFIGURATION_INVALID", exc.code) from exc
    configuration_after = _owned_file_snapshot(
        configuration_path, max_bytes=2 * 1024 * 1024
    )
    if configuration_after != configuration_before:
        raise PaperProfileError("PAPER_PROFILE_CONFIGURATION_CHANGED_DURING_READ")
    configuration = config_inspection.get("configuration")
    if (
        config_inspection.get("status") != "CONFIGURED"
        or type(configuration) is not dict
        or configuration.get("schema") not in {
            CONFIG_SCHEMA, CONFIG_SCHEMA_V4, CONFIG_SCHEMA_V5, CONFIG_SCHEMA_V6,
        }
        or configuration.get("status") != "CONFIGURED"
    ):
        raise PaperProfileError("PAPER_PROFILE_CONFIGURATION_NOT_C16_CONFIG3")
    if (
        configuration.get("account_id") != summary["account_id"]
        or configuration.get("initial_cash") != summary["initial_cash"]
    ):
        raise PaperProfileError("PAPER_PROFILE_CONFIGURATION_ACCOUNT_MISMATCH")

    assembly_path = profile / RECEIPT_NAME
    assembly_before = _owned_file_snapshot(
        assembly_path, max_bytes=MAX_BYTES, allow_missing=True
    )
    if assembly_before is None:
        raise PaperProfileError("PAPER_PROFILE_ASSEMBLY_MISSING")
    try:
        assembly_inspection = inspect_account_assembly(profile)
    except PaperAccountAssemblyError as exc:
        raise PaperProfileError("PAPER_PROFILE_ASSEMBLY_INVALID", exc.code) from exc
    assembly_after = _owned_file_snapshot(assembly_path, max_bytes=MAX_BYTES)
    if assembly_after != assembly_before:
        raise PaperProfileError("PAPER_PROFILE_ASSEMBLY_CHANGED_DURING_READ")
    assembly = assembly_inspection.get("assembly")
    if assembly_inspection.get("status") != "ASSEMBLED" or type(assembly) is not dict:
        raise PaperProfileError("PAPER_PROFILE_ASSEMBLY_NOT_COMPLETE")
    expected_siblings = {
        "jobs_file": JOBS_NAME,
        "session_file": SESSION_NAME,
        "scheduler_file": SCHEDULER_NAME,
        "scheduler_anchor_file": SCHEDULER_ANCHOR_NAME,
    }
    if any(assembly.get(field) != name for field, name in expected_siblings.items()):
        raise PaperProfileError("PAPER_PROFILE_ASSEMBLY_SIBLING_REFERENCE_MISMATCH")
    if (
        assembly.get("account_id") != summary["account_id"]
        or assembly.get("initial_cash") != summary["initial_cash"]
        or assembly.get("configuration_digest") != configuration.get("digest")
        or assembly.get("schedule_id") != configuration.get("schedule_id")
        or assembly.get("schedule_version") != configuration.get("schedule_version")
    ):
        raise PaperProfileError("PAPER_PROFILE_ASSEMBLY_CONFIGURATION_MISMATCH")

    try:
        for name in expected_siblings.values():
            sibling_path = profile / name
            if name in {JOBS_NAME, SESSION_NAME, SCHEDULER_NAME}:
                assert_sqlite_owned_paths(sibling_path, allow_missing=False)
            else:
                if _owned_file_snapshot(sibling_path, max_bytes=MAX_BYTES) is None:
                    raise PaperProfileError("PAPER_PROFILE_ASSEMBLY_SIBLING_MISSING", name)
    except PaperProfileError:
        raise
    except (OSError, PathGuardError) as exc:
        raise PaperProfileError("PAPER_PROFILE_ASSEMBLY_SIBLING_UNTRUSTED") from exc

    # The following owners share the existing per-profile SQLite admission
    # lock. Keep it while comparing live ledger identity, the session binding,
    # and the scheduler's persisted manifest to the verified C16 facts.
    try:
        scheduler = PaperScheduler(
            profile, profile_lease=profile_lease, runner=lambda _task: None
        )
        with scheduler._profile_lock, profile_lease.sqlite_connection_scope():
            ledger_state = PaperLedgerStore(
                profile / "paper.sqlite3", policies={}, calendars={},
                profile_lease=profile_lease,
            ).snapshot()
            ledger_account_type = ledger_state.get("account_type")
            if ledger_account_type is None:
                # The original cash ledger schema has no account_type field;
                # its absence, validated with PAPER_DEFAULT origin, is the
                # owner's persisted cash-account representation.
                ledger_account_type = "PAPER_CASH"
            identity = tuple(
                (summary["account_id"], summary["initial_cash"], "PAPER_CASH", summary["origin"])
            )
            if ledger_account_type != "PAPER_CASH":
                raise PaperProfileError("PAPER_PROFILE_C16_CASH_ACCOUNT_REQUIRED")
            if any(ledger_state.get(field) != value for field, value in zip(
                ("account_id", "initial_cash", "origin"),
                (identity[0], identity[1], identity[3]),
            )):
                raise PaperProfileError("PAPER_PROFILE_LEDGER_ACCOUNT_MISMATCH")
            session = PaperSessionStore(
                profile, profile_lease=profile_lease,
                configuration_digest=configuration["digest"],
            )
            session.verify_context(
                ledger_state=ledger_state,
                strategy_version=configuration["strategy_version"],
                jobs_path=profile / JOBS_NAME,
            )
            scheduler_verified = scheduler._read_verified()
            scheduler_state = scheduler_verified.get("state")
            schedule_key = (
                configuration["schedule_id"], configuration["schedule_version"]
            )
            schedule_binding = scheduler_verified.get("manifests", {}).get(schedule_key)
            schedule = schedule_binding[0] if type(schedule_binding) is tuple and schedule_binding else None
            if (
                type(scheduler_state) is not dict
                or scheduler_state.get("schedule_id") != schedule_key[0]
                or scheduler_state.get("manifest_version") != schedule_key[1]
                or schedule is None
                or schedule.body() != configuration.get("schedule")
            ):
                raise PaperProfileError("PAPER_PROFILE_SCHEDULER_CONFIGURATION_MISMATCH")
    except PaperProfileError:
        raise
    except LedgerError as exc:
        raise PaperProfileError("PAPER_PROFILE_LEDGER_PROOF_INVALID", exc.code) from exc
    except PaperSessionError as exc:
        raise PaperProfileError("PAPER_PROFILE_SESSION_BINDING_INVALID", exc.code) from exc
    except PaperSchedulerError as exc:
        raise PaperProfileError("PAPER_PROFILE_SCHEDULER_PROOF_INVALID", exc.code) from exc
    except (ProfileLeaseError, OSError, PathGuardError) as exc:
        raise PaperProfileError("PAPER_PROFILE_OWNER_STORE_UNTRUSTED") from exc

    return _C16SourceFacts(
        account_identity=identity,
        configuration=configuration,
        assembly=assembly,
        configuration_file=configuration_before,
        assembly_file=assembly_before,
    )


def _c16_manifest_body(
    facts: _C16SourceFacts, *, profile_id: str, profile_root: Path
) -> dict[str, Any]:
    configuration = facts.configuration
    body: dict[str, Any] = {
        "schema": SCHEMA,
        "profile_id": profile_id,
        "profile_binding": profile_binding(profile_root),
        "account_id": configuration["account_id"],
        "initial_cash": configuration["initial_cash"],
        "strategy_version": configuration["strategy_version"],
        "policy_id": configuration["policy_id"],
        "policy_digest": configuration["policy_digest"],
        "calendar_digest": configuration["calendar_digest"],
        "schedule": configuration["schedule"],
        "symbols": configuration["symbols"],
        "model_grant_id": configuration["model_grant_id"],
        "model_grant_version": configuration["model_grant_version"],
        "model_account_id": configuration["model_account_id"],
        "model_name": configuration["model_name"],
        "model_provider_id": configuration["model_provider_id"],
        "data_binding_id": configuration["data_binding_id"],
        "clock_binding_id": configuration["clock_binding_id"],
    }
    # Optional universe/cadence values are projected only when the original
    # CONFIG/3 owner actually persisted them. No defaults or readiness are
    # synthesized by publication.
    for field in (
        "universe_mode", "research_mode", "catalog_binding",
        "research_interval_minutes", "market_observation_interval_seconds",
    ):
        if field in configuration:
            body[field] = configuration[field]
    return body


_TOP_FIELDS = {
    "schema", "profile_id", "profile_binding", "account_id", "initial_cash", "strategy_version",
    "policy_id", "policy_digest", "calendar_digest", "schedule", "symbols",
    "model_grant_id", "model_grant_version", "model_account_id", "model_name",
    "model_provider_id", "data_binding_id", "clock_binding_id",
}
_UNIVERSE_TOP_FIELDS = {"universe_mode", "research_mode", "catalog_binding"}
_CADENCE_TOP_FIELDS = {"research_interval_minutes", "market_observation_interval_seconds"}
_SCHEDULE_FIELDS = {
    "schema", "schedule_id", "version", "calendar_id", "trading_days", "run_times",
    "window_start", "window_end", "freeze_time", "max_lateness_seconds",
    "max_clock_uncertainty_seconds", "timezone",
}


def _object_pairs(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise PaperProfileError("PAPER_PROFILE_DUPLICATE_KEY", key)
        result[key] = value
    return result


def _identifier(value: Any, field: str) -> str:
    if type(value) is not str or _IDENTIFIER.fullmatch(value) is None:
        raise PaperProfileError("PAPER_PROFILE_FIELD_INVALID", field)
    return value


def _digest(value: Any, field: str) -> str:
    if type(value) is not str or _DIGEST.fullmatch(value) is None:
        raise PaperProfileError("PAPER_PROFILE_FIELD_INVALID", field)
    return value


def _money(value: Any) -> str:
    if type(value) is not str or re.fullmatch(r"(?:0|[1-9][0-9]{0,17})\.[0-9]{2}", value) is None:
        raise PaperProfileError("PAPER_PROFILE_FIELD_INVALID", "initial_cash")
    try:
        if Decimal(value) <= 0:
            raise ValueError
    except (InvalidOperation, ValueError) as exc:
        raise PaperProfileError("PAPER_PROFILE_FIELD_INVALID", "initial_cash") from exc
    return value


def _exact_fields(value: Any, expected: set[str], field: str) -> dict[str, Any]:
    if type(value) is not dict or set(value) != expected:
        raise PaperProfileError("PAPER_PROFILE_STRUCTURE_INVALID", field)
    return value


def _canonical(value: Any) -> bytes:
    try:
        return json.dumps(
            value, ensure_ascii=True, sort_keys=True, separators=(",", ":"), allow_nan=False
        ).encode("utf-8")
    except (TypeError, ValueError) as exc:
        raise PaperProfileError("PAPER_PROFILE_STRUCTURE_INVALID", "canonical JSON") from exc


def policy_binding_digest(manifest: Any) -> str:
    """Digest the exact policy manifest that the ledger will persist."""
    return hashlib.sha256(_canonical(manifest)).hexdigest()


def calendar_binding_digest(calendar_id: str, trading_days: tuple[str, ...]) -> str:
    """Digest one named calendar rather than accepting a self-reported ID."""
    return hashlib.sha256(
        _canonical({"calendar_id": calendar_id, "trading_days": list(trading_days)})
    ).hexdigest()


def profile_binding(profile_root: str | Path) -> str:
    root = os.path.normcase(str(Path(profile_root).expanduser().absolute().resolve(strict=True)))
    return hashlib.sha256(root.encode("utf-8")).hexdigest()


def rebind_paper_profile_bytes_for_restore(
    raw: bytes, *, target_profile_binding: str
) -> bytes:
    """Return the same profile manifest bound to a verified restore target.

    This pure transform changes only ``profile_binding``. It does not write a
    profile, authorize activation, or change any account/configuration fields.
    The restore-stage owner calls it while building an unpublished STOPPED
    profile and records both byte digests in the pending marker.
    """
    if type(target_profile_binding) is not str or _DIGEST.fullmatch(
        target_profile_binding
    ) is None:
        raise PaperProfileError("PAPER_PROFILE_BINDING_INVALID")
    source = parse_paper_profile(raw)
    if source.profile_binding == target_profile_binding:
        return raw
    body = source.body()
    body["profile_binding"] = target_profile_binding
    rebound = _canonical(body)
    parsed = parse_paper_profile(rebound)
    if (
        parsed.profile_id != source.profile_id
        or parsed.account_id != source.account_id
        or parsed.profile_binding != target_profile_binding
    ):
        raise PaperProfileError("PAPER_PROFILE_REBIND_INVALID")
    return rebound


def parse_paper_profile(raw: bytes) -> PaperProfileManifest:
    if type(raw) is not bytes or not raw or len(raw) > MAX_BYTES:
        raise PaperProfileError("PAPER_PROFILE_SIZE_INVALID")
    try:
        body = json.loads(raw.decode("utf-8"), object_pairs_hook=_object_pairs)
    except PaperProfileError:
        raise
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise PaperProfileError("PAPER_PROFILE_JSON_INVALID") from exc
    expected_fields = _TOP_FIELDS
    if type(body) is dict and _UNIVERSE_TOP_FIELDS <= set(body):
        expected_fields = _TOP_FIELDS | _UNIVERSE_TOP_FIELDS
    if type(body) is dict:
        expected_fields = expected_fields | (set(body) & _CADENCE_TOP_FIELDS)
    body = _exact_fields(body, expected_fields, "root")
    if body["schema"] != SCHEMA:
        raise PaperProfileError("PAPER_PROFILE_SCHEMA_INVALID")

    schedule_body = _exact_fields(body["schedule"], _SCHEDULE_FIELDS, "schedule")
    if type(schedule_body["trading_days"]) is not list or type(schedule_body["run_times"]) is not list:
        raise PaperProfileError("PAPER_PROFILE_SCHEDULE_INVALID")
    try:
        schedule = ScheduleManifest(
            schedule_id=schedule_body["schedule_id"],
            version=schedule_body["version"],
            calendar_id=schedule_body["calendar_id"],
            trading_days=tuple(schedule_body["trading_days"]),
            run_times=tuple(schedule_body["run_times"]),
            window_start=schedule_body["window_start"],
            window_end=schedule_body["window_end"],
            freeze_time=schedule_body["freeze_time"],
            max_lateness_seconds=schedule_body["max_lateness_seconds"],
            max_clock_uncertainty_seconds=schedule_body["max_clock_uncertainty_seconds"],
            timezone=schedule_body["timezone"],
            schema=schedule_body["schema"],
        ).validated()
    except (KeyError, TypeError, PaperSchedulerError) as exc:
        raise PaperProfileError("PAPER_PROFILE_SCHEDULE_INVALID") from exc

    symbols = body["symbols"]
    symbol_limit = 10_000 if body.get("universe_mode") == "ALL_MARKET" else 128
    if (
        type(symbols) is not list or not symbols or len(symbols) > symbol_limit
        or any(type(item) is not str or _SYMBOL.fullmatch(item) is None for item in symbols)
        or len(symbols) != len(set(symbols))
    ):
        raise PaperProfileError("PAPER_PROFILE_SYMBOLS_INVALID")
    catalog_binding = None
    universe_mode = research_mode = None
    if _UNIVERSE_TOP_FIELDS <= set(body):
        universe_mode = body["universe_mode"]
        research_mode = body["research_mode"]
        catalog_binding = catalog_binding_from_configuration(
            universe_mode, research_mode, body["catalog_binding"], symbols
        )
    try:
        from aq_next.paper_account_config import _cadence_fields

        cadence = _cadence_fields(body)
    except Exception as exc:
        raise PaperProfileError("PAPER_PROFILE_CADENCE_INVALID") from exc
    if (
        schedule.schedule_id != _identifier(schedule_body["schedule_id"], "schedule_id")
        or schedule.calendar_id != _identifier(schedule_body["calendar_id"], "calendar_id")
    ):
        raise PaperProfileError("PAPER_PROFILE_SCHEDULE_INVALID")
    grant_version = body["model_grant_version"]
    if type(grant_version) is not int or not 1 <= grant_version <= 2_147_483_647:
        raise PaperProfileError("PAPER_PROFILE_FIELD_INVALID", "model_grant_version")

    canonical = _canonical(body)
    return PaperProfileManifest(
        profile_id=_identifier(body["profile_id"], "profile_id"),
        profile_binding=_digest(body["profile_binding"], "profile_binding"),
        account_id=_identifier(body["account_id"], "account_id"),
        initial_cash=_money(body["initial_cash"]),
        strategy_version=_identifier(body["strategy_version"], "strategy_version"),
        policy_id=_identifier(body["policy_id"], "policy_id"),
        policy_digest=_digest(body["policy_digest"], "policy_digest"),
        calendar_digest=_digest(body["calendar_digest"], "calendar_digest"),
        schedule=schedule,
        symbols=tuple(symbols),
        model_grant_id=_identifier(body["model_grant_id"], "model_grant_id"),
        model_grant_version=grant_version,
        model_account_id=_identifier(body["model_account_id"], "model_account_id"),
        model_name=_identifier(body["model_name"], "model_name"),
        model_provider_id=_identifier(body["model_provider_id"], "model_provider_id"),
        data_binding_id=_identifier(body["data_binding_id"], "data_binding_id"),
        clock_binding_id=_identifier(body["clock_binding_id"], "clock_binding_id"),
        universe_mode=universe_mode,
        research_mode=research_mode,
        catalog_binding=catalog_binding,
        research_interval_minutes=cadence.get("research_interval_minutes"),
        market_observation_interval_seconds=cadence.get(
            "market_observation_interval_seconds"
        ),
        digest=hashlib.sha256(canonical).hexdigest(),
    )


def load_paper_profile(profile_lease: ProfileLease) -> PaperProfileManifest:
    if type(profile_lease) is not ProfileLease:
        raise PaperProfileError("PAPER_PROFILE_LEASE_REQUIRED")
    path = profile_lease.profile_root / FILE_NAME
    try:
        with profile_lease.operation(), profile_lease.commit_operation():
            before = assert_regular_owned_file(path, allow_missing=True)
            if before is None:
                raise PaperProfileManifestMissing("PAPER_PROFILE_PATH_UNTRUSTED")
            flags = os.O_RDONLY | getattr(os, "O_BINARY", 0) | getattr(os, "O_CLOEXEC", 0)
            flags |= getattr(os, "O_NOFOLLOW", 0)
            fd = os.open(path, flags)
            try:
                opened = os.fstat(fd)
                if not stat.S_ISREG(opened.st_mode) or opened.st_nlink != 1:
                    raise PathGuardError("opened manifest is not an owned regular file")
                if (opened.st_dev, opened.st_ino) != (before.st_dev, before.st_ino):
                    raise PathGuardError("manifest changed while opening")
                if opened.st_size > MAX_BYTES:
                    raise PaperProfileError("PAPER_PROFILE_SIZE_INVALID")
                chunks: list[bytes] = []
                total = 0
                while True:
                    block = os.read(fd, min(64 * 1024, MAX_BYTES + 1 - total))
                    if not block:
                        break
                    chunks.append(block)
                    total += len(block)
                    if total > MAX_BYTES:
                        raise PaperProfileError("PAPER_PROFILE_SIZE_INVALID")
                manifest = parse_paper_profile(b"".join(chunks))
                source_identity = (
                    opened.st_dev, opened.st_ino, opened.st_size, opened.st_mtime_ns
                )
            finally:
                os.close(fd)
            after = assert_regular_owned_file(path)
            assert after is not None
            if (after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns) != (
                before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns
            ):
                raise PathGuardError("manifest changed while reading")
            profile_lease.assert_owner()
            if manifest.profile_binding != profile_binding(profile_lease.profile_root):
                raise PaperProfileError("PAPER_PROFILE_BINDING_MISMATCH")
            return replace(manifest, _source_identity=source_identity)
    except PaperProfileError:
        raise
    except (OSError, PathGuardError) as exc:
        raise PaperProfileError("PAPER_PROFILE_PATH_UNTRUSTED") from exc


def verify_loaded_paper_profile(
    profile_lease: ProfileLease, manifest: PaperProfileManifest
) -> None:
    """Recheck the exact leased file before an application is registered."""
    if type(manifest) is not PaperProfileManifest or manifest._source_identity is None:
        raise PaperProfileError("PAPER_PROFILE_SNAPSHOT_REQUIRED")
    current = load_paper_profile(profile_lease)
    if (
        current._source_identity != manifest._source_identity
        or current.digest != manifest.digest
        or current.body() != manifest.body()
    ):
        raise PaperProfileError("PAPER_PROFILE_CHANGED_DURING_ASSEMBLY")


def publish_c16_paper_profile_manifest(
    profile_lease: ProfileLease,
) -> PaperProfilePublication:
    """Publish or reuse the CONFIG/3–6 C16 profile manifest under its live lease.

    This writes only ``paper-profile.json``. The verified profile facts come
    from the original account, configuration, assembly, ledger, session, and
    scheduler owners; callers cannot supply substitutes.
    """
    if type(profile_lease) is not ProfileLease:
        raise PaperProfileError("PAPER_PROFILE_LEASE_REQUIRED")
    try:
        profile_lease.assert_owner()
        profile = Path(profile_lease.profile_root).expanduser().absolute().resolve(strict=True)
        leased_root = Path(profile_lease.profile_root).resolve(strict=True)
        if profile != leased_root:
            raise PaperProfileError("PAPER_PROFILE_LEASE_MISMATCH")
    except PaperProfileError:
        raise
    except (OSError, RuntimeError, ValueError, ProfileLeaseError) as exc:
        raise PaperProfileError("PAPER_PROFILE_LEASE_INVALID") from exc

    from aq_next.paper_account import profile_initialization_lock
    from aq_next.paper_account_assembly import profile_assembly_lock
    from aq_next.paper_account_config import profile_configuration_lock
    from aq_next.persistence.profile_restore_stage import verify_restore_pending_marker

    def require_restore_marker_absent() -> None:
        try:
            marker_status = verify_restore_pending_marker(profile)
        except Exception as exc:
            raise PaperProfileError("PAPER_PROFILE_RESTORE_MARKER_INVALID") from exc
        if marker_status != "ABSENT":
            raise PaperProfileError("PAPER_PROFILE_RESTORE_MARKER_BLOCKED", marker_status)

    manifest_path = profile / FILE_NAME
    try:
        with (
            profile_lease.operation(),
            profile_lease.commit_operation(),
            profile_initialization_lock(profile),
            profile_configuration_lock(profile),
            profile_assembly_lock(profile),
        ):
            profile_lease.assert_owner()
            require_restore_marker_absent()
            facts = _c16_source_facts(profile, profile_lease)
            existing_file = _owned_file_snapshot(
                manifest_path, max_bytes=MAX_BYTES, allow_missing=True
            )
            if existing_file is not None:
                existing = parse_paper_profile(existing_file.raw)
                if existing.profile_binding != profile_binding(profile):
                    raise PaperProfileError("PAPER_PROFILE_BINDING_MISMATCH")
                expected_body = _c16_manifest_body(
                    facts, profile_id=existing.profile_id, profile_root=profile
                )
                expected = parse_paper_profile(_canonical(expected_body))
                if existing.body() != expected.body():
                    raise PaperProfileError("PAPER_PROFILE_EXISTING_FACTS_CONFLICT")
                require_restore_marker_absent()
                if _c16_source_facts(profile, profile_lease) != facts:
                    raise PaperProfileError("PAPER_PROFILE_OWNER_FACTS_CHANGED")
                if _owned_file_snapshot(
                    manifest_path, max_bytes=MAX_BYTES
                ) != existing_file:
                    raise PaperProfileError("PAPER_PROFILE_CHANGED_DURING_ASSEMBLY")
                return PaperProfilePublication(
                    manifest=replace(existing, _source_identity=existing_file.identity),
                    artifact_sha256=hashlib.sha256(existing_file.raw).hexdigest(),
                    outcome="EXISTING",
                )

            candidate_body = _c16_manifest_body(
                facts,
                profile_id=facts.account_identity[0],
                profile_root=profile,
            )
            candidate = parse_paper_profile(_canonical(candidate_body))
            if candidate.body() != candidate_body:
                raise PaperProfileError("PAPER_PROFILE_C16_PROJECTION_INVALID")
            payload = _canonical(candidate.body()) + b"\n"

            # Re-read the original owner facts immediately before publication.
            # This catches replacement or in-place mutation of config/assembly
            # after their first validation; the atomic create below handles a
            # manifest that appears concurrently without replacing it.
            require_restore_marker_absent()
            if _c16_source_facts(profile, profile_lease) != facts:
                raise PaperProfileError("PAPER_PROFILE_OWNER_FACTS_CHANGED")
            if _owned_file_snapshot(
                manifest_path, max_bytes=MAX_BYTES, allow_missing=True
            ) is not None:
                raise PaperProfileError("PAPER_PROFILE_ALREADY_EXISTS")

            published_identity, committed = _write_profile_manifest_without_replace(
                profile, payload
            )
            try:
                require_restore_marker_absent()
                if _c16_source_facts(profile, profile_lease) != facts:
                    raise PaperProfileError("PAPER_PROFILE_OWNER_FACTS_CHANGED")
                if _owned_file_snapshot(manifest_path, max_bytes=MAX_BYTES) != committed:
                    raise PaperProfileError("PAPER_PROFILE_CHANGED_DURING_ASSEMBLY")
            except BaseException:
                _unlink_profile_file_if_owned(manifest_path, published_identity)
                raise
            return PaperProfilePublication(
                manifest=replace(candidate, _source_identity=committed.identity),
                artifact_sha256=hashlib.sha256(committed.raw).hexdigest(),
                outcome="PUBLISHED",
            )
    except PaperProfileError:
        raise
    except ProfileLeaseError as exc:
        raise PaperProfileError("PAPER_PROFILE_LEASE_INVALID", exc.code) from exc
    except (OSError, PathGuardError) as exc:
        raise PaperProfileError("PAPER_PROFILE_PATH_UNTRUSTED") from exc


__all__ = [
    "FILE_NAME", "MAX_BYTES", "PaperCatalogBinding", "PaperCatalogPartition",
    "PaperProfileError", "PaperProfileManifest", "PaperProfilePublication",
    "calendar_binding_digest", "load_paper_profile", "parse_paper_profile",
    "policy_binding_digest", "profile_binding", "publish_c16_paper_profile_manifest",
    "rebind_paper_profile_bytes_for_restore", "verify_loaded_paper_profile",
]
