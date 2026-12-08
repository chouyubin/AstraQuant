"""Assemble sibling runtime files for a C15-initialized, C16-configured account.

This never re-initializes the ledger, copies balances, or rewrites origin.
It only creates missing jobs/session files bound to the verified account
identity and configuration digest. Research readiness stays closed.
"""

from __future__ import annotations

from contextlib import closing, contextmanager
from functools import wraps
import hashlib
import json
import os
import re
from pathlib import Path
import sqlite3
import tempfile
from threading import RLock

from aq_next.execution.coordinator import PaperCoordinator
from aq_next.execution.paper_default_policy import (
    paper_default_policy_from_config,
    paper_default_policy_from_manifest,
)
from aq_next.paper_account import (
    PaperAccountError,
    inspect_initialized_account,
    profile_initialization_lock,
    validate_command_key,
)
from aq_next.paper_account_config import (
    _RISK_FIELDS as _CONFIG_RISK_FIELDS,
    PaperAccountConfigError,
    _validate_config6_ledger_binding,
    diagnose_account_configuration,
    inspect_account_configuration,
)
from aq_next.paper_scheduler import PaperScheduler, PaperSchedulerError, ScheduleManifest
from aq_next.paper_session import PaperSessionError, PaperSessionStore
from aq_next.persistence.ledger import LedgerError, PaperLedgerStore, canonical
from aq_next.paper_profile import policy_binding_digest
from aq_next.persistence.path_guard import (
    PathGuardError,
    assert_owned_directory,
    assert_regular_owned_file,
    assert_sqlite_owned_paths,
)
from aq_next.persistence.profile_lease import ProfileLease


class PaperAccountAssemblyError(RuntimeError):
    def __init__(self, code: str, message: str = "") -> None:
        super().__init__(f"{code}: {message}" if message else code)
        self.code = code


def _profile_lease_commit(method):
    """Fence assembly, archival, compensation, and publication as one commit."""

    @wraps(method)
    def guarded(profile: Path, profile_lease: ProfileLease | None = None, *args, **kwargs):
        if type(profile_lease) is not ProfileLease:
            raise PaperAccountAssemblyError("ACCOUNT_ASSEMBLY_LEASE_REQUIRED")
        try:
            resolved_profile = Path(profile).expanduser().absolute().resolve(strict=True)
            leased_profile = Path(profile_lease.profile_root).resolve(strict=True)
        except (OSError, RuntimeError, ValueError) as exc:
            raise PaperAccountAssemblyError("ACCOUNT_ASSEMBLY_LEASE_MISMATCH") from exc
        if resolved_profile != leased_profile:
            raise PaperAccountAssemblyError("ACCOUNT_ASSEMBLY_LEASE_MISMATCH")
        with profile_lease.commit_operation():
            return method(resolved_profile, profile_lease, *args, **kwargs)

    return guarded


RECEIPT_NAME = "paper-account-assembly.json"
RECEIPT_SCHEMA = "AQN-PAPER-ACCOUNT-ASSEMBLY/2"
JOBS_NAME = "jobs.sqlite3"
SESSION_NAME = PaperSessionStore.FILE_NAME
SCHEDULER_NAME = PaperScheduler.FILE_NAME
SCHEDULER_ANCHOR_NAME = PaperScheduler.ANCHOR_FILE_NAME
_SQLITE_BASES = (JOBS_NAME, SESSION_NAME, SCHEDULER_NAME)
_ASSEMBLY_LOCKS_GUARD = RLock()
_ASSEMBLY_LOCKS: dict[str, RLock] = {}


def _sqlite_members(base: Path) -> tuple[Path, ...]:
    return (
        base,
        Path(f"{base}-journal"),
        Path(f"{base}-wal"),
        Path(f"{base}-shm"),
    )


def _any_sibling_or_sidecar(profile: Path) -> bool:
    for name in _SQLITE_BASES:
        if any(os.path.lexists(member) for member in _sqlite_members(profile / name)):
            return True
    return os.path.lexists(profile / SCHEDULER_ANCHOR_NAME)


def _rollback_attempt_siblings(profile: Path, created_bases: list[Path]) -> None:
    """Remove only sibling files created by this failed attempt.

    Unknown or pre-existing files stay untouched; partial leftovers that this
    attempt cannot prove ownership of remain fail-closed for the next inspect.
    """
    failures: list[str] = []
    for base in reversed(created_bases):
        members = _sqlite_members(base) if base.name != SCHEDULER_ANCHOR_NAME else (base,)
        for member in reversed(members):
            if not os.path.lexists(member):
                continue
            try:
                state = assert_regular_owned_file(member, allow_missing=True)
                if state is None:
                    continue
                member.unlink()
                if os.path.lexists(member):
                    raise OSError("path remained after unlink")
            except Exception as exc:
                failures.append(f"{member.name}: {type(exc).__name__}: {exc}")
    if failures:
        raise PaperAccountAssemblyError(
            "ACCOUNT_ASSEMBLY_ROLLBACK_INCOMPLETE", "; ".join(failures)
        )


def _canonical(value: object) -> str:
    return json.dumps(
        value, ensure_ascii=True, sort_keys=True, separators=(",", ":"), allow_nan=False
    )


@contextmanager
def profile_assembly_lock(profile: Path):
    key = os.path.normcase(str(Path(profile).resolve(strict=True)))
    with _ASSEMBLY_LOCKS_GUARD:
        lock = _ASSEMBLY_LOCKS.setdefault(key, RLock())
    with lock:
        yield


def _command_key(value: object) -> str:
    try:
        return validate_command_key(value)
    except PaperAccountError as exc:
        raise PaperAccountAssemblyError(
            "ACCOUNT_ASSEMBLY_FIELD_INVALID", "command_key"
        ) from exc


def _receipt_digest(body: dict) -> str:
    unsigned = {k: v for k, v in body.items() if k != "digest"}
    return hashlib.sha256(_canonical(unsigned).encode("utf-8")).hexdigest()


def _build_receipt(
    *,
    command_key: str,
    account_id: str,
    initial_cash: str,
    configuration_digest: str,
    jobs_file: str,
    session_file: str,
    scheduler_file: str,
    scheduler_anchor_file: str,
    schedule_id: str,
    schedule_version: int,
    jobs_created: bool,
    session_created: bool,
    scheduler_created: bool,
) -> dict:
    body = {
        "schema": RECEIPT_SCHEMA,
        "status": "ASSEMBLED",
        "command_key": command_key,
        "account_id": account_id,
        "initial_cash": initial_cash,
        "configuration_digest": configuration_digest,
        "jobs_file": jobs_file,
        "session_file": session_file,
        "scheduler_file": scheduler_file,
        "scheduler_anchor_file": scheduler_anchor_file,
        "schedule_id": schedule_id,
        "schedule_version": schedule_version,
        "jobs_created": jobs_created,
        "session_created": session_created,
        "scheduler_created": scheduler_created,
    }
    body["digest"] = _receipt_digest(body)
    return body


def _parse_receipt(raw: bytes) -> dict:
    try:
        body = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise PaperAccountAssemblyError("ACCOUNT_ASSEMBLY_RECEIPT_INVALID") from exc
    if type(body) is not dict:
        raise PaperAccountAssemblyError("ACCOUNT_ASSEMBLY_RECEIPT_INVALID")
    required = {
        "schema",
        "status",
        "command_key",
        "account_id",
        "initial_cash",
        "configuration_digest",
        "jobs_file",
        "session_file",
        "scheduler_file",
        "scheduler_anchor_file",
        "schedule_id",
        "schedule_version",
        "jobs_created",
        "session_created",
        "scheduler_created",
        "digest",
    }
    if set(body) != required or body["schema"] != RECEIPT_SCHEMA:
        raise PaperAccountAssemblyError("ACCOUNT_ASSEMBLY_RECEIPT_INVALID")
    if body["status"] != "ASSEMBLED":
        raise PaperAccountAssemblyError("ACCOUNT_ASSEMBLY_RECEIPT_INVALID")
    if body["digest"] != _receipt_digest(body):
        raise PaperAccountAssemblyError("ACCOUNT_ASSEMBLY_RECEIPT_DIGEST_INVALID")
    return body


def _read_receipt(profile: Path) -> dict | None:
    path = profile / RECEIPT_NAME
    try:
        state = assert_regular_owned_file(path, allow_missing=True)
    except (OSError, PathGuardError) as exc:
        raise PaperAccountAssemblyError("ACCOUNT_ASSEMBLY_PATH_UNTRUSTED") from exc
    if state is None:
        return None
    try:
        return _parse_receipt(path.read_bytes())
    except OSError as exc:
        raise PaperAccountAssemblyError("ACCOUNT_ASSEMBLY_PATH_UNTRUSTED") from exc


def _write_receipt(profile: Path, receipt: dict) -> None:
    path = profile / RECEIPT_NAME
    payload = (_canonical(receipt) + "\n").encode("utf-8")
    descriptor = -1
    temporary: Path | None = None
    temporary_identity: tuple[int, int] | None = None
    try:
        descriptor, temporary_name = tempfile.mkstemp(
            prefix=f".{RECEIPT_NAME}.", suffix=".tmp", dir=profile
        )
        temporary = Path(temporary_name)
        opened = os.fstat(descriptor)
        temporary_identity = (opened.st_dev, opened.st_ino)
        remaining = memoryview(payload)
        while remaining:
            written = os.write(descriptor, remaining)
            if written <= 0:
                raise OSError("assembly receipt write made no progress")
            remaining = remaining[written:]
        os.fsync(descriptor)
        closing_descriptor = descriptor
        descriptor = -1
        os.close(closing_descriptor)
        _rename_without_replace(temporary, path)
    except FileExistsError as exc:
        cleanup_error = None
        if descriptor >= 0:
            closing_descriptor = descriptor
            descriptor = -1
            try:
                os.close(closing_descriptor)
            except OSError:
                pass
        if temporary is not None and temporary_identity is not None:
            try:
                current = temporary.lstat()
                if (current.st_dev, current.st_ino) == temporary_identity:
                    temporary.unlink()
                else:
                    cleanup_error = "temporary receipt path changed during failed write"
            except FileNotFoundError:
                pass
            except OSError as cleanup_exc:
                cleanup_error = type(cleanup_exc).__name__
        if cleanup_error:
            raise PaperAccountAssemblyError(
                "ACCOUNT_ASSEMBLY_STORAGE_ROLLBACK_FAILED", cleanup_error
            ) from exc
        raise PaperAccountAssemblyError("ACCOUNT_ASSEMBLY_ALREADY_EXISTS") from exc
    except OSError as exc:
        cleanup_error = None
        if descriptor >= 0:
            closing_descriptor = descriptor
            descriptor = -1
            try:
                os.close(closing_descriptor)
            except OSError:
                pass
        if temporary is not None and temporary_identity is not None:
            try:
                current = temporary.lstat()
                if (current.st_dev, current.st_ino) == temporary_identity:
                    temporary.unlink()
                else:
                    cleanup_error = "temporary receipt path changed during failed write"
            except FileNotFoundError:
                pass
            except OSError as cleanup_exc:
                cleanup_error = type(cleanup_exc).__name__
        if cleanup_error:
            raise PaperAccountAssemblyError(
                "ACCOUNT_ASSEMBLY_STORAGE_ROLLBACK_FAILED", cleanup_error
            ) from exc
        raise PaperAccountAssemblyError("ACCOUNT_ASSEMBLY_STORAGE_UNAVAILABLE") from exc
    finally:
        if descriptor >= 0:
            os.close(descriptor)


def _verified_account(profile: Path) -> dict:
    from aq_next.paper_account import inspect_account_identity, inspect_initialized_account

    try:
        account = inspect_initialized_account(profile)
    except PaperAccountError:
        account = None
    if account is None:
        try:
            account = inspect_account_identity(profile)
        except PaperAccountError as exc:
            raise PaperAccountAssemblyError("ACCOUNT_ASSEMBLY_ACCOUNT_INVALID") from exc
    if account is None:
        raise PaperAccountAssemblyError("ACCOUNT_NOT_INITIALIZED")
    if account["account"].get("account_type") == "PAPER_CREDIT":
        raise PaperAccountAssemblyError("CREDIT_ASSEMBLY_NOT_CONNECTED")
    try:
        config = inspect_account_configuration(profile)
    except PaperAccountConfigError as exc:
        if exc.code == "ACCOUNT_CONFIG_SCHEMA_UNSUPPORTED":
            # A legacy-schema configuration is not damage.  The ledger is
            # intact and the file merely predates the current contract, so it
            # gets its own code: callers can then offer the controlled upgrade
            # rather than treating a healthy account as unusable.
            raise PaperAccountAssemblyError("ACCOUNT_ASSEMBLY_CONFIG_LEGACY") from exc
        if exc.code == "ACCOUNT_CONFIG_POLICY_SUPERSEDED":
            # Same reasoning, one axis over: the file is internally consistent
            # but was written under a policy identity the code no longer
            # produces, so it needs re-assembling rather than repair.
            raise PaperAccountAssemblyError("ACCOUNT_ASSEMBLY_CONFIG_SUPERSEDED") from exc
        if exc.code == "ACCOUNT_CONFIG_DIGEST_MISMATCH":
            # STALE-DIGEST: the stored digests no longer match the file's own
            # declared fields -- a derivation written by an earlier product
            # build, not damage.  The authoritative ledger stays the only
            # verification authority: classify the file as stale so the
            # recoverable (re-assembly/repair) path stays reachable, and let
            # _validate_account_core verify the account identity independently.
            raise PaperAccountAssemblyError("ACCOUNT_ASSEMBLY_RECEIPT_STALE") from exc
        raise PaperAccountAssemblyError("ACCOUNT_ASSEMBLY_CONFIG_INVALID") from exc
    if config["status"] != "CONFIGURED":
        raise PaperAccountAssemblyError("ACCOUNT_NOT_CONFIGURED")
    body = config["configuration"]
    summary = account["account"]
    if body["account_id"] != summary["account_id"] or body["initial_cash"] != summary["initial_cash"]:
        raise PaperAccountAssemblyError("ACCOUNT_ASSEMBLY_ACCOUNT_MISMATCH")
    return {
        "account": account,
        "summary": summary,
        "configuration": body,
        "configuration_digest": body["digest"],
    }


def _require_sibling_files(profile: Path) -> None:
    missing = [
        name
        for name in (JOBS_NAME, SESSION_NAME, SCHEDULER_NAME, SCHEDULER_ANCHOR_NAME)
        if not (profile / name).exists()
    ]
    if missing:
        raise PaperAccountAssemblyError("ACCOUNT_ASSEMBLY_SIBLING_MISSING", missing[0])


def inspect_account_assembly(profile: Path) -> dict:
    """Return NOT_ASSEMBLED or a verified assembly receipt."""
    profile = Path(profile).resolve(strict=True)
    try:
        assert_owned_directory(profile)
    except (OSError, PathGuardError) as exc:
        raise PaperAccountAssemblyError("ACCOUNT_ASSEMBLY_PATH_UNTRUSTED") from exc
    receipt = _read_receipt(profile)
    if receipt is None:
        if _any_sibling_or_sidecar(profile):
            raise PaperAccountAssemblyError("ACCOUNT_ASSEMBLY_PARTIAL_STATE")
        return {"status": "NOT_ASSEMBLED", "assembly": None}
    verified = _verified_account(profile)
    if (
        receipt["account_id"] != verified["summary"]["account_id"]
        or receipt["initial_cash"] != verified["summary"]["initial_cash"]
    ):
        raise PaperAccountAssemblyError("ACCOUNT_ASSEMBLY_ACCOUNT_MISMATCH")
    if receipt["configuration_digest"] != verified["configuration_digest"]:
        # Same account, different configuration: the receipt is stale, not
        # foreign.  It gets its own code so callers can offer re-assembly
        # instead of reporting a mismatch the operator cannot act on.
        raise PaperAccountAssemblyError("ACCOUNT_ASSEMBLY_RECEIPT_STALE")
    _require_sibling_files(profile)
    return {"status": "ASSEMBLED", "assembly": receipt}


def inspect_account_reassembly_candidate(profile: Path) -> dict:
    """Return a read-only recovery decision without constructing or saving a candidate.

    A configuration whose policy history or ledger binding cannot be proved
    must remain rejected. This endpoint makes that boundary visible while
    leaving all account, ledger, grant, and credential stores untouched.
    """
    profile = Path(profile).resolve(strict=True)
    configuration = diagnose_account_configuration(profile)
    try:
        assembly = inspect_account_assembly(profile)
        assembly_state = {
            "status": assembly["status"],
            "reason": None,
        }
    except PaperAccountAssemblyError as exc:
        assembly_state = {
            "status": "REJECTED",
            "reason": exc.code,
        }

    if configuration.get("status") == "CONFIGURED":
        candidate_status = "NOT_NEEDED"
        blockers: list[str] = []
    else:
        candidate_status = "BLOCKED"
        blockers = ["CONFIGURATION_NOT_ACCEPTED_BY_ORIGINAL_OWNER"]
        if configuration.get("account_identity") != "VERIFIED":
            blockers.append("ACCOUNT_IDENTITY_NOT_VERIFIED")
        if configuration.get("policy_binding") != "CURRENT_MATCH":
            blockers.append("POLICY_BINDING_NOT_REPRODUCED")
        if configuration.get("calendar_binding") != "MATCH":
            blockers.append("CALENDAR_BINDING_NOT_REPRODUCED")
        blockers.append("LEDGER_BINDING_OWNER_SNAPSHOT_NOT_ACQUIRED")

    return {
        "status": candidate_status,
        "candidate": None,
        "blockers": blockers,
        "configuration": configuration,
        "assembly": assembly_state,
        "ledger_binding": "NOT_QUERIED",
        "model_grant": "NOT_QUERIED",
        "credential_binding": "NOT_READ",
        "source_qualification": "NOT_QUERIED",
        "profile_mutation": "NONE",
    }


@_profile_lease_commit
def assemble_account_siblings(
    profile: Path,
    profile_lease: ProfileLease,
    *,
    command_key: object,
) -> dict:
    """Create missing jobs/session/scheduler files for an initialized+configured account."""
    if type(profile_lease) is not ProfileLease:
        raise PaperAccountAssemblyError("ACCOUNT_ASSEMBLY_LEASE_REQUIRED")
    profile_lease.assert_owner()
    profile = Path(profile).resolve(strict=True)
    if profile_lease.profile_root.resolve() != profile:
        raise PaperAccountAssemblyError("ACCOUNT_ASSEMBLY_LEASE_MISMATCH")
    key = _command_key(command_key)
    jobs_path = profile / JOBS_NAME
    session_path = profile / SESSION_NAME
    scheduler_path = profile / SCHEDULER_NAME
    scheduler_anchor_path = profile / SCHEDULER_ANCHOR_NAME
    with profile_initialization_lock(profile), profile_assembly_lock(profile):
        verified = _verified_account(profile)
        if verified["configuration"].get("schema") in {"AQN-PAPER-ACCOUNT-CONFIG/6", "AQN-PAPER-ACCOUNT-CONFIG/7"}:
            try:
                _validate_config6_ledger_binding(
                    profile, verified["configuration"], profile_lease=profile_lease
                )
            except PaperAccountConfigError as exc:
                raise PaperAccountAssemblyError(
                    "ACCOUNT_ASSEMBLY_LEDGER_BINDING_IMMUTABLE"
                ) from exc
        existing = _read_receipt(profile)
        if existing is not None:
            if existing["command_key"] != key:
                raise PaperAccountAssemblyError("ACCOUNT_ALREADY_ASSEMBLED")
            if (
                existing["account_id"] != verified["summary"]["account_id"]
                or existing["initial_cash"] != verified["summary"]["initial_cash"]
                or existing["configuration_digest"] != verified["configuration_digest"]
            ):
                raise PaperAccountAssemblyError("ACCOUNT_ASSEMBLY_ACCOUNT_MISMATCH")
            # Idempotent replay still requires the committed siblings to exist.
            _require_sibling_files(profile)
            return existing

        jobs_existed = jobs_path.exists()
        session_existed = session_path.exists()
        scheduler_existed = scheduler_path.exists() or scheduler_anchor_path.exists()
        if jobs_existed or session_existed or scheduler_existed or _any_sibling_or_sidecar(profile):
            # Partial sibling state without a receipt is fail-closed, including
            # orphan SQLite sidecars that would otherwise hide integrity loss.
            raise PaperAccountAssemblyError(
                "ACCOUNT_ASSEMBLY_PARTIAL_STATE",
                JOBS_NAME if jobs_existed else SESSION_NAME if session_existed else SCHEDULER_NAME,
            )

        ledger_path = profile / "paper.sqlite3"
        try:
            assert_owned_directory(profile)
            assert_sqlite_owned_paths(ledger_path)
        except (OSError, PathGuardError) as exc:
            raise PaperAccountAssemblyError("ACCOUNT_ASSEMBLY_PATH_UNTRUSTED") from exc

        schedule_body = verified["configuration"]["schedule"]
        try:
            manifest = ScheduleManifest(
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
            raise PaperAccountAssemblyError("ACCOUNT_ASSEMBLY_SCHEDULE_INVALID") from exc

        ledger_before = ledger_path.read_bytes()
        scheduler = None
        created_bases: list[Path] = []
        try:
            store = PaperLedgerStore(
                ledger_path, policies={}, calendars={}, profile_lease=profile_lease
            )
            coordinator = PaperCoordinator(
                store, jobs_path, profile_lease=profile_lease
            )
            coordinator.initialize_storage()
            if not jobs_path.exists():
                raise PaperAccountAssemblyError("ACCOUNT_ASSEMBLY_JOBS_CREATE_FAILED")
            created_bases.append(jobs_path)
            state = store.snapshot()
            PaperSessionStore.create(
                profile,
                profile_lease=profile_lease,
                ledger_state=state,
                strategy_version=str(verified["configuration"]["strategy_version"]),
                configuration_digest=verified["configuration_digest"],
                jobs_path=jobs_path,
            )
            created_bases.append(session_path)
            # Same command_key as the assembly receipt. Do not append a suffix:
            # account keys allow 256 chars and scheduler rejects >256.
            scheduler = PaperScheduler.create(
                profile,
                profile_lease=profile_lease,
                manifest=manifest,
                command_key=key,
                runner=lambda _task: (_ for _ in ()).throw(
                    PaperAccountAssemblyError("ACCOUNT_ASSEMBLY_RUNTIME_NOT_READY")
                ),
            )
            created_bases.append(scheduler_path)
            if scheduler_anchor_path.exists():
                created_bases.append(scheduler_anchor_path)
        except PaperAccountAssemblyError:
            if not scheduler_existed and (
                scheduler_path.exists() or scheduler_anchor_path.exists()
            ):
                created_bases.extend([scheduler_path, scheduler_anchor_path])
            _rollback_attempt_siblings(profile, created_bases)
            raise
        except (PaperSessionError, PaperSchedulerError, OSError, PathGuardError, sqlite3.Error) as exc:
            if not scheduler_existed and (
                scheduler_path.exists() or scheduler_anchor_path.exists()
            ):
                created_bases.extend([scheduler_path, scheduler_anchor_path])
            _rollback_attempt_siblings(profile, created_bases)
            raise PaperAccountAssemblyError(
                "ACCOUNT_ASSEMBLY_SIBLING_CREATE_FAILED", type(exc).__name__
            ) from exc
        finally:
            if scheduler is not None:
                try:
                    scheduler.close()
                except Exception:
                    pass

        if ledger_path.read_bytes() != ledger_before:
            raise PaperAccountAssemblyError("ACCOUNT_ASSEMBLY_LEDGER_MUTATED")

        receipt = _build_receipt(
            command_key=key,
            account_id=str(verified["summary"]["account_id"]),
            initial_cash=str(verified["summary"]["initial_cash"]),
            configuration_digest=verified["configuration_digest"],
            jobs_file=JOBS_NAME,
            session_file=SESSION_NAME,
            scheduler_file=SCHEDULER_NAME,
            scheduler_anchor_file=SCHEDULER_ANCHOR_NAME,
            schedule_id=manifest.schedule_id,
            schedule_version=manifest.version,
            jobs_created=not jobs_existed,
            session_created=not session_existed,
            scheduler_created=not scheduler_existed,
        )
        try:
            _write_receipt(profile, receipt)
        except PaperAccountAssemblyError:
            # Siblings exist without receipt — next attempt fails closed.
            raise
        return receipt


REASSEMBLY_ARCHIVE_SUFFIX = "pre-reassembly"


def reassembly_session_archive_kind(name: object) -> str | None:
    """Recognize only filenames produced by the original Session archival.

    Sidecars choose their own collision suffix, so a matching suffix is not
    evidence that a sidecar belongs to one particular archived database.
    """
    if type(name) is not str:
        return None
    suffix = r"\.pre-reassembly(?:-[0-9a-f]{64}(?:-([1-9][0-9]{0,4}))?)?"
    for kind, prefix, tail in (
        ("SESSION", re.escape(SESSION_NAME), ""),
        ("SESSION_SIDECAR", re.escape(SESSION_NAME) + r"-(?:wal|shm|journal)", ""),
        ("SESSION_SIDECAR", re.escape(SESSION_NAME), r"-(?:wal|shm|journal)"),
    ):
        match = re.fullmatch(prefix + suffix + tail, name)
        if match is not None and (match.group(1) is None or int(match.group(1)) <= 10000):
            return kind
    return None


def _reassembly_archive_path(original: Path, command_key: str) -> Path:
    key_digest = hashlib.sha256(command_key.encode("utf-8")).hexdigest()
    return original.with_name(
        f"{original.name}.{REASSEMBLY_ARCHIVE_SUFFIX}-{key_digest}"
    )


def _next_reassembly_archive_path(original: Path, command_key: str) -> Path:
    legacy = original.with_name(f"{original.name}.{REASSEMBLY_ARCHIVE_SUFFIX}")
    if not os.path.lexists(legacy):
        return legacy
    base = _reassembly_archive_path(original, command_key)
    candidate = base
    sequence = 1
    while os.path.lexists(candidate) and sequence <= 10000:
        candidate = base.with_name(f"{base.name}-{sequence}")
        sequence += 1
    return candidate


def _rename_without_replace(source: Path, destination: Path) -> None:
    """Move one file without ever replacing an existing destination."""
    if os.name == "nt":
        # Windows os.rename fails when the destination exists; os.replace does not.
        os.rename(source, destination)
        return

    # POSIX rename replaces regular-file destinations. A same-directory hard
    # link is an atomic exclusive create; unlinking the old name completes the
    # move without clobbering an earlier archive.
    os.link(source, destination, follow_symlinks=False)
    try:
        os.unlink(source)
    except OSError:
        try:
            os.unlink(destination)
        except OSError:
            pass
        raise


@_profile_lease_commit
def reassemble_account_siblings(
    profile: Path,
    profile_lease: ProfileLease,
    *,
    command_key: object,
) -> dict:
    """Rebuild the session and scheduler after the configuration changed.

    The receipt, the session and the scheduler are all bound to the
    configuration digest of the file they were created for, so changing that
    file invalidates all three.  There is no in-place update: the session and
    scheduler are hash-chained state machines whose chains are anchored to the
    old digest, and editing those chains is how integrity guarantees get lost.

    Instead the superseded session, scheduler, scheduler anchor and receipt
    are retained beside fresh, correctly bound replacements. On Windows the
    already-bound owner files are replaced through ProfileLease's pinned leaf
    operation; other archived siblings use exclusive same-directory renames.
    Nothing is deleted -- the old material stays on disk for audit.
    ``jobs.sqlite3`` keeps its append-only command chain and records the
    hand-over with a sentinel.

    Gated on the account being quiescent: no orders and no lots.  A schedule
    change while work is in flight could strand it, so that case is refused
    rather than guessed at.
    """
    if type(profile_lease) is not ProfileLease:
        raise PaperAccountAssemblyError("ACCOUNT_ASSEMBLY_LEASE_REQUIRED")
    profile_lease.assert_owner()
    profile = Path(profile).resolve(strict=True)
    if profile_lease.profile_root.resolve() != profile:
        raise PaperAccountAssemblyError("ACCOUNT_ASSEMBLY_LEASE_MISMATCH")
    key = _command_key(command_key)
    jobs_path = profile / JOBS_NAME
    session_path = profile / SESSION_NAME
    scheduler_path = profile / SCHEDULER_NAME
    scheduler_anchor_path = profile / SCHEDULER_ANCHOR_NAME
    ledger_path = profile / "paper.sqlite3"

    with profile_initialization_lock(profile), profile_assembly_lock(profile):
        verified = _verified_account(profile)
        existing = _read_receipt(profile)
        if existing is None:
            raise PaperAccountAssemblyError("ACCOUNT_ASSEMBLY_RECEIPT_MISSING")
        if (
            existing["account_id"] != verified["summary"]["account_id"]
            or existing["initial_cash"] != verified["summary"]["initial_cash"]
        ):
            raise PaperAccountAssemblyError("ACCOUNT_ASSEMBLY_ACCOUNT_MISMATCH")
        if existing["configuration_digest"] == verified["configuration_digest"]:
            if existing["command_key"] != key:
                raise PaperAccountAssemblyError("ACCOUNT_ALREADY_ASSEMBLED")
            _require_sibling_files(profile)
            return existing
        if existing["command_key"] == key:
            raise PaperAccountAssemblyError("ACCOUNT_ASSEMBLY_COMMAND_KEY_REUSED")

        # Quiescence. The ledger is authoritative for what is in flight.
        try:
            state = PaperLedgerStore(
                ledger_path, policies={}, calendars={}, profile_lease=profile_lease
            ).snapshot()
        except Exception as exc:  # noqa: BLE001 - surfaced as a stable code
            raise PaperAccountAssemblyError("ACCOUNT_ASSEMBLY_LEDGER_UNREADABLE") from exc
        if state.get("orders") or state.get("lots"):
            raise PaperAccountAssemblyError("ACCOUNT_ASSEMBLY_NOT_QUIESCENT")
        if verified["configuration"].get("schema") in {"AQN-PAPER-ACCOUNT-CONFIG/6", "AQN-PAPER-ACCOUNT-CONFIG/7"}:
            try:
                _validate_config6_ledger_binding(
                    profile, verified["configuration"], profile_lease=profile_lease
                )
            except PaperAccountConfigError as exc:
                raise PaperAccountAssemblyError("ACCOUNT_ASSEMBLY_LEDGER_BINDING_IMMUTABLE") from exc
            if not state.get("policy_bindings") or not state.get("calendar_bindings"):
                raise PaperAccountAssemblyError("ACCOUNT_ASSEMBLY_LEDGER_BINDING_IMMUTABLE")

        schedule_body = verified["configuration"]["schedule"]
        try:
            manifest = ScheduleManifest(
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
            raise PaperAccountAssemblyError("ACCOUNT_ASSEMBLY_SCHEDULE_INVALID") from exc

        archive_sources = _sqlite_members(session_path) + _sqlite_members(scheduler_path) + (
            scheduler_anchor_path,
            # The receipt is replaced, not appended; retain it as an audit record.
            profile / RECEIPT_NAME,
        )
        archive_pairs: list[tuple[Path, Path]] = []
        store_archive_paths: dict[Path, Path] = {}
        for original in archive_sources:
            try:
                source_state = assert_regular_owned_file(original, allow_missing=True)
            except (OSError, PathGuardError) as exc:
                raise PaperAccountAssemblyError("ACCOUNT_ASSEMBLY_PATH_UNTRUSTED") from exc
            if source_state is None:
                continue
            moved = _next_reassembly_archive_path(original, key)
            if os.path.lexists(moved):
                raise PaperAccountAssemblyError(
                    "ACCOUNT_ASSEMBLY_ARCHIVE_CONFLICT", moved.name
                )
            if os.name == "nt" and original in {
                session_path, scheduler_path, scheduler_anchor_path
            }:
                # These owner files are already bound by the live
                # ProfileLease. Their original owners replace them through
                # the Lease's pinned handle path and retain each displaced
                # file at this exact archive destination.
                store_archive_paths[original] = moved
            else:
                archive_pairs.append((original, moved))

        receipt_path = profile / RECEIPT_NAME
        receipt_archive = next(
            (moved for original, moved in archive_pairs if original == receipt_path),
            None,
        )
        if receipt_archive is None:
            raise PaperAccountAssemblyError("ACCOUNT_ASSEMBLY_RECEIPT_MISSING")

        # The ledger carries its own policy and calendar bindings, written for
        # the previous configuration.  Opening the Paper host compares those
        # against the policy the current configuration names and refuses on a
        # mismatch, so they have to come forward too -- this is the same
        # operation ``bind_execution_policy`` performs, recorded on the
        # ledger's own command chain.  It is done before the siblings are
        # rebuilt so a later failure leaves the ledger already consistent with
        # the new configuration and the account recoverable by a retry.
        try:
            if verified["configuration"].get("schema") in {"AQN-PAPER-ACCOUNT-CONFIG/6", "AQN-PAPER-ACCOUNT-CONFIG/7"}:
                daily = verified["configuration"]["schema"] == "AQN-PAPER-ACCOUNT-CONFIG/7"
                bundle_name = "daily_execution_bundle" if daily else "execution_bundle"
                implementation = "paper-default-policy/10" if daily else "paper-default-policy/8"
                binding_policy = paper_default_policy_from_manifest(
                    verified["configuration"][bundle_name]["policy_manifest"]
                )
                if (
                    canonical(binding_policy.manifest())
                    != canonical(verified["configuration"][bundle_name]["policy_manifest"])
                    or binding_policy.manifest().get("implementation") != implementation
                    or policy_binding_digest(binding_policy.manifest())
                    != verified["configuration"]["policy_digest"]
                ):
                    raise PaperAccountAssemblyError("ACCOUNT_ASSEMBLY_LEDGER_BINDING_IMMUTABLE")
            else:
                binding_policy = paper_default_policy_from_config(
                    policy_id=str(verified["configuration"]["policy_id"]),
                    known_at=f"{schedule_body['trading_days'][0]}T00:00:00+08:00",
                    instruments=tuple(verified["configuration"]["symbols"]),
                    simulation_closeout_policy_id=verified["configuration"].get(
                        "simulation_closeout_policy_id"
                    ),
                    **{
                        field: verified["configuration"][field]
                        for field in _CONFIG_RISK_FIELDS
                        if field in verified["configuration"]
                    },
                )
            # The policy and calendar have to be registered on the store for it
            # to accept the binding at all; an empty registry is refused as
            # POLICY_NOT_REGISTERED before any comparison happens.
            binding_store = PaperLedgerStore(
                ledger_path,
                policies={binding_policy.policy_id: binding_policy},
                calendars={
                    schedule_body["calendar_id"]: tuple(schedule_body["trading_days"])
                },
                profile_lease=profile_lease,
            )
            binding_store.bind_execution_policy(
                key + ":bind",
                binding_store.snapshot()["version"],
                policy=binding_policy,
                calendar_id=schedule_body["calendar_id"],
                calendar_days=tuple(schedule_body["trading_days"]),
            )
        except LedgerError as exc:
            # A policy or calendar id can only ever be bound once.  If the new
            # configuration names a different manifest under the same id, the
            # ledger will not accept it -- and it must not, because silently
            # replacing an account's execution policy is exactly what that rule
            # prevents.  Reported by name so the operator knows the account's
            # binding is fixed and the configuration has to match it.
            if getattr(exc, "code", "") in {
                "POLICY_ALREADY_BOUND_DIFFERENT",
                "CALENDAR_ALREADY_BOUND_DIFFERENT",
            }:
                raise PaperAccountAssemblyError(
                    "ACCOUNT_ASSEMBLY_LEDGER_BINDING_IMMUTABLE", str(exc)
                ) from exc
            raise PaperAccountAssemblyError(
                "ACCOUNT_ASSEMBLY_LEDGER_BINDING_FAILED", str(exc)
            ) from exc
        except Exception as exc:  # noqa: BLE001 - surfaced as a stable code
            raise PaperAccountAssemblyError(
                "ACCOUNT_ASSEMBLY_LEDGER_BINDING_FAILED", type(exc).__name__
            ) from exc

        # Move the superseded state aside. A failure here aborts before any new
        # file is created, so the profile is never left half-rebuilt.
        archived: list[tuple[Path, Path]] = []
        try:
            for original, moved in archive_pairs:
                _rename_without_replace(original, moved)
                archived.append((moved, original))
        except OSError as exc:
            rollback_failures: list[str] = []
            for moved, original in reversed(archived):
                try:
                    _rename_without_replace(moved, original)
                except OSError as rollback_exc:
                    rollback_failures.append(
                        f"{original.name}: {type(rollback_exc).__name__}"
                    )
            if rollback_failures:
                raise PaperAccountAssemblyError(
                    "ACCOUNT_ASSEMBLY_ARCHIVE_ROLLBACK_FAILED",
                    "; ".join(rollback_failures),
                ) from exc
            raise PaperAccountAssemblyError("ACCOUNT_ASSEMBLY_ARCHIVE_FAILED") from exc

        # Do not delete canonical sibling paths after a failed create: the
        # creator may have left a partial file, or another owner may have
        # placed an unknown file there. Keep every such file and archive it on
        # the next reassembly attempt after validating its path shape.
        scheduler = None
        try:
            store = PaperLedgerStore(
                ledger_path, policies={}, calendars={}, profile_lease=profile_lease
            )
            coordinator = PaperCoordinator(
                store, jobs_path, profile_lease=profile_lease
            )
            coordinator.initialize_storage()
            PaperSessionStore.create(
                profile,
                profile_lease=profile_lease,
                ledger_state=store.snapshot(),
                strategy_version=str(verified["configuration"]["strategy_version"]),
                configuration_digest=verified["configuration_digest"],
                jobs_path=jobs_path,
                # The superseded session is archived beside this one and this
                # session takes over the same jobs chain; the appended sentinel
                # job records the hand-over in the chain itself.
                rebind=True,
                archive_path=store_archive_paths.get(session_path),
            )
            scheduler = PaperScheduler.create(
                profile,
                profile_lease=profile_lease,
                manifest=manifest,
                command_key=key,
                runner=lambda _task: (_ for _ in ()).throw(
                    PaperAccountAssemblyError("ACCOUNT_ASSEMBLY_RUNTIME_NOT_READY")
                ),
                archive_path=store_archive_paths.get(scheduler_path),
                anchor_archive_path=store_archive_paths.get(scheduler_anchor_path),
            )
            scheduler.close()
            scheduler = None

            # The binding above advances the ledger on purpose, so byte-identity
            # is not the invariant. Account identity, cash, positions and orders
            # must remain unchanged. A failure below uses the same retryable
            # recovery path as a sibling-creation failure.
            after = PaperLedgerStore(
                ledger_path, policies={}, calendars={}, profile_lease=profile_lease
            ).snapshot()
            if (
                after["account_id"] != state["account_id"]
                or after["initial_cash"] != state["initial_cash"]
                or after["cash"] != state["cash"]
                or after["lots"] != state["lots"]
                or after["orders"] != state["orders"]
            ):
                raise PaperAccountAssemblyError("ACCOUNT_ASSEMBLY_LEDGER_MUTATED")

            receipt = _build_receipt(
                command_key=key,
                account_id=str(verified["summary"]["account_id"]),
                initial_cash=str(verified["summary"]["initial_cash"]),
                configuration_digest=verified["configuration_digest"],
                jobs_file=JOBS_NAME,
                session_file=SESSION_NAME,
                scheduler_file=SCHEDULER_NAME,
                scheduler_anchor_file=SCHEDULER_ANCHOR_NAME,
                schedule_id=manifest.schedule_id,
                schedule_version=manifest.version,
                jobs_created=False,
                session_created=True,
                scheduler_created=True,
            )
            _write_receipt(profile, receipt)
            return receipt
        except Exception as exc:  # noqa: BLE001 - compensation leaves recovery retryable
            if scheduler is not None:
                try:
                    scheduler.close()
                except Exception:
                    pass

            rollback_failures: list[str] = []

            # A failed rebind has already advanced jobs.sqlite's append-only
            # sentinel chain. Do not restore the old session/scheduler pointers:
            # their session token may no longer match jobs.sqlite. Keep all old
            # siblings archived, preserve any new or unknown canonical files,
            # restore only the old receipt, and let NEEDS_REASSEMBLY archive
            # those files on the next retry from the newer jobs head.
            try:
                _rename_without_replace(receipt_archive, receipt_path)
            except (OSError, PathGuardError) as restore_exc:
                rollback_failures.append(
                    f"{receipt_path.name}: {type(restore_exc).__name__}"
                )
            if rollback_failures:
                raise PaperAccountAssemblyError(
                    "ACCOUNT_ASSEMBLY_ROLLBACK_INCOMPLETE",
                    "; ".join(rollback_failures),
                ) from exc
            if isinstance(exc, PaperAccountAssemblyError):
                raise
            raise PaperAccountAssemblyError(
                "ACCOUNT_ASSEMBLY_SIBLING_CREATE_FAILED", type(exc).__name__
            ) from exc
        finally:
            if scheduler is not None:
                try:
                    scheduler.close()
                except Exception:
                    pass


def inspect_assembled_runtime_gaps(profile: Path) -> dict:
    """Report which same-account assembly pieces exist and what remains closed."""
    profile = Path(profile).resolve(strict=True)
    assembly = inspect_account_assembly(profile)
    if assembly["status"] != "ASSEMBLED":
        return {
            "assembled": False,
            "gaps": ["ACCOUNT_NOT_ASSEMBLED"],
            "broker_enabled": False,
            "live_enabled": False,
        }
    config = inspect_account_configuration(profile)
    if config["status"] != "CONFIGURED":
        raise PaperAccountAssemblyError("ACCOUNT_ASSEMBLY_CONFIG_INVALID")
    body = config["configuration"]
    gaps = [
        "MODEL_CAPABILITY_NOT_READY",
        "REAL_DATA_NOT_READY",
        "TRUSTED_CLOCK_NOT_READY",
        "PAPER_APPLICATION_RUNTIME_NOT_ASSEMBLED",
    ]
    # PAPER_DEFAULT policy object can be constructed from config, but binding
    # into the ledger and accepting orders still require real capabilities.
    policy_valid = True
    try:
        schedule = body["schedule"]
        known_at = f"{schedule['trading_days'][0]}T{schedule['freeze_time']}+08:00"
        if body.get("schema") in {"AQN-PAPER-ACCOUNT-CONFIG/6", "AQN-PAPER-ACCOUNT-CONFIG/7"}:
            daily = body["schema"] == "AQN-PAPER-ACCOUNT-CONFIG/7"
            manifest = body["daily_execution_bundle" if daily else "execution_bundle"]["policy_manifest"]
            policy = paper_default_policy_from_manifest(manifest)
            if (
                canonical(policy.manifest()) != canonical(manifest)
                or policy.manifest().get("implementation") != ("paper-default-policy/10" if daily else "paper-default-policy/8")
                or policy_binding_digest(policy.manifest()) != body["policy_digest"]
            ):
                raise ValueError("CONFIG/6 policy manifest mismatch")
        else:
            paper_default_policy_from_config(
                policy_id=str(body["policy_id"]),
                known_at=known_at,
                instruments=tuple(body["symbols"]),
                simulation_closeout_policy_id=body.get("simulation_closeout_policy_id"),
                **{
                    field: body[field]
                    for field in _CONFIG_RISK_FIELDS
                    if field in body
                },
            )
    except Exception:
        policy_valid = False
        gaps.append("PAPER_DEFAULT_POLICY_INVALID")
    policy_bound = False
    if policy_valid:
        try:
            import json
            import sqlite3
            from contextlib import closing

            ledger_path = profile / "paper.sqlite3"
            uri = "file:" + ledger_path.resolve().as_posix() + "?mode=ro"
            with closing(sqlite3.connect(uri, uri=True, timeout=2)) as db:
                row = db.execute("SELECT body FROM state WHERE id=1").fetchone()
            state = json.loads(row[0]) if row else {}
            policy_bound = body["policy_id"] in (state.get("policy_bindings") or {})
        except Exception:
            policy_bound = False
        if not policy_bound:
            gaps.append("PAPER_DEFAULT_POLICY_NOT_BOUND")
    return {
        "assembled": True,
        "account_id": assembly["assembly"]["account_id"],
        "configuration_digest": body["digest"],
        "schedule_id": body["schedule_id"],
        "schedule_version": body["schedule_version"],
        "symbols": list(body["symbols"]),
        "policy_id": body["policy_id"],
        "policy_bound": policy_bound,
        "gaps": gaps,
        "broker_enabled": False,
        "live_enabled": False,
        "user_paper_uat": "NOT_READY",
    }


__all__ = [
    "PaperAccountAssemblyError",
    "assemble_account_siblings",
    "inspect_account_assembly",
    "inspect_account_reassembly_candidate",
    "inspect_assembled_runtime_gaps",
    "reassemble_account_siblings",
]
