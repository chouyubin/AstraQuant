"""Profile-bound resources used when the normal product opens PaperApplication.

The normal HTTP host must be able to open an already assembled account without
inventing readiness.  This module supplies concrete, bounded dependencies for
the application object while keeping data, clock and local-model readiness as
separate evidence checks.  The pinned local model is only marked ready after
both its process health endpoint and one budgeted inference probe succeed.
"""

from __future__ import annotations

from contextvars import ContextVar
from contextlib import contextmanager
from dataclasses import InitVar, dataclass, field, replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from functools import wraps
from pathlib import Path
import hashlib
import json
import math
import os
import re
import sqlite3
import subprocess
import time
import weakref
from threading import Lock, RLock
from types import MappingProxyType
from typing import Any, Callable, Mapping
from uuid import uuid4

from aq_next.data.paper_market_data import ObservedPaperMarketData
from aq_next.data.akshare_free_market_data import AkshareAshareProvider
from aq_next.data.equity_disclosures import EquityDisclosureProviderRegistry
# NOTE (B4, PLAN C3): backtest_replay is imported lazily inside the
# build_product_runtime_resources override guard below.  A module-level
# import would close an import cycle (backtest_replay -> paper_scheduler ->
# persistence/... and paper_application -> paper_runtime_resources), and the
# default product path must not load backtest machinery at all.
from aq_next.data.eastmoney_catalog import (
    EastmoneyAshareDirectoryProvider,
    EastmoneyCatalogError,
    PROVIDER_ID as EASTMONEY_DIRECTORY_PROVIDER_ID,
    screen_authorized_quotes,
)
from aq_next.data.four_board_directory import (
    FREE_BSE_PROVIDER_ID as FOUR_BOARD_FREE_BSE_DIRECTORY_PROVIDER_ID,
    FREE_BSE_SOURCE_IDENTITY as FOUR_BOARD_FREE_BSE_DIRECTORY_SOURCE_IDENTITY,
    OFFICIAL_BSE_PROVIDER_ID as FOUR_BOARD_OFFICIAL_BSE_DIRECTORY_PROVIDER_ID,
    OFFICIAL_BSE_SOURCE_IDENTITY as FOUR_BOARD_OFFICIAL_BSE_DIRECTORY_SOURCE_IDENTITY,
    MARKET as FOUR_BOARD_DIRECTORY_MARKET,
    PROVIDER_ID as FOUR_BOARD_DIRECTORY_PROVIDER_ID,
    SCHEMA as FOUR_BOARD_DIRECTORY_SCHEMA,
    SOURCE_IDENTITY as FOUR_BOARD_DIRECTORY_SOURCE_IDENTITY,
    TUSHARE_PROVIDER_ID as FOUR_BOARD_TUSHARE_DIRECTORY_PROVIDER_ID,
    TUSHARE_SOURCE_IDENTITY as FOUR_BOARD_TUSHARE_DIRECTORY_SOURCE_IDENTITY,
)
from aq_next.data.four_board_spot_quotes import (
    FOUR_BOARD_SPOT_MARKET,
    FOUR_BOARD_SPOT_PROVIDER_ID,
    FOUR_BOARD_SPOT_SCHEMA,
    FourBoardSpotQuoteProvider,
    screen_four_board_authorized_quotes,
)
from aq_next.data.free_market_data import EfinanceAshareProvider
from aq_next.data.snapshots import Snapshot, SnapshotStore
from aq_next.persistence.ledger import ClockReading
from aq_next.persistence.ledger import WINDOWS_NTP_TIME_ALIYUN_COM
from aq_next.persistence.ledger import WINDOWS_NTP_TIME_CLOUDFLARE_COM
from aq_next.persistence.ledger import WINDOWS_NTP_TIME_WINDOWS_COM
from aq_next.persistence.profile_lease import (
    ProfileLease,
    ProfileLeaseError,
    bind_profile_store_target,
)
from aq_next.providers.budgeted import (
    BudgetGrant,
    BudgetKind,
    BudgetStore,
    BudgetedModelClient,
    BudgetedProviderError,
    EvidenceOrigin,
    ModelLocation,
    ModelServiceEvidence,
    verify_usage_policy_cold_connection,
)
from aq_next.providers.openai_compatible import LLMProviderConfig
from aq_next.research.team import ResearchTeamRunner
from aq_next.research.team_records import TeamRecordStore
from aq_next.runtime_paths import resource_root
from aq_next.contracts import digest
from aq_next.persistence.path_guard import (
    PathGuardError,
    assert_owned_directory,
    assert_regular_owned_file,
    assert_sqlite_owned_paths,
)
from aq_next.paper_resource_close import PaperCloseError, ResourceCloseCursor


LOCAL_CONTEXT_TOKEN_CAPACITY = "LOCAL_CONTEXT_TOKEN_CAPACITY"
_CONFIG6_STATIC_OPEN_TOKEN = object()
_CONFIG7_STATIC_OPEN_TOKEN = object()
_SHANGHAI = timezone(timedelta(hours=8), "Asia/Shanghai")
# One CONFIG/7 refresh prepares every original source use before the model may
# read anything: the four-board listing fetch, then rights issuance, then the
# NEWS observation.  The listing fetch runs on the official directory budget
# (official_ashare_directory.FETCH_DEADLINE_SECONDS = 150.0, i.e. ~3 s of Shanghai
# pages plus two ~55 s SZSE attempts: 3 + 2 * 55 = 113 s with ~37 s margin), and
# the NEWS preparation keeps its own inner 60 s cap below.  The previous outer
# 60 s therefore expired before the listing observation could be recorded at
# all, which is the CONFIG/7 preparation failure.  150.0 + 60.0 = 210 s, plus
# 30 s for rights issuance and the local worker round trip, gives 240 s.  The
# NEWS preparation and per-document caps stay deliberately tighter than this;
# this value bounds only the whole-refresh chain, never one network operation.
_PERSONAL_SOURCE_PREPARATION_SECONDS = 420.0


class PaperRuntimeResourceError(RuntimeError):
    """A closed resource-capability failure with an optional safe label.

    ``clock_initialization_failure`` is keyword-only, defaults to ``None``
    and is validated against the closed clock initialization set below.
    Existing positional construction stays valid.  The label is
    explanatory metadata only; it never carries raw process output,
    exception text or paths.
    """

    def __init__(
        self,
        code: str,
        message: str = "",
        *,
        clock_initialization_failure: str | None = None,
    ) -> None:
        super().__init__(f"{code}: {message}" if message else code)
        self.code = code
        self.clock_initialization_failure = validate_clock_initialization_failure(
            clock_initialization_failure
        )


class PaperRuntimeResourceBuildError(PaperRuntimeResourceError):
    """Build failure which retains an acquired local cleanup capability."""

    def __init__(self, code: str, message: str = "", *, close_cursor: ResourceCloseCursor | None = None) -> None:
        super().__init__(code, message)
        self.close_cursor = close_cursor


_BUILD_RESOURCE_CLOSE_CURSOR: ContextVar[ResourceCloseCursor | None] = ContextVar(
    "aq_next_paper_runtime_build_close_cursor", default=None
)


def _retain_acquired_resource_cursor(builder):
    """Keep a launched local capability reachable if later assembly fails."""
    @wraps(builder)
    def wrapped(*args, **kwargs):
        token = _BUILD_RESOURCE_CLOSE_CURSOR.set(None)
        try:
            return builder(*args, **kwargs)
        except PaperRuntimeResourceBuildError:
            raise
        except Exception as exc:
            cursor = _BUILD_RESOURCE_CLOSE_CURSOR.get()
            if type(cursor) is not ResourceCloseCursor:
                raise
            raise PaperRuntimeResourceBuildError(
                "PAPER_LOCAL_MODEL_NOT_READY",
                type(exc).__name__,
                close_cursor=cursor,
            ) from exc
        finally:
            _BUILD_RESOURCE_CLOSE_CURSOR.reset(token)
    return wrapped


_UNAVAILABLE_CLIENT_TOKEN = object()
_UNAVAILABLE_REASONS = frozenset({
    "PAPER_MODEL_GRANT_MISSING",
    "PAPER_MODEL_GRANT_REVOKED",
    "PAPER_MODEL_GRANT_STATE_UNKNOWN",
    "PAPER_MODEL_CONNECTION_NOT_READY",
    "PAPER_MODEL_CREDENTIAL_NOT_READY",
})


@dataclass(frozen=True, init=False)
class UnavailableModelClient:
    """Resource-issued CONFIG/4 identity with no model or budget capability."""

    model_name: str
    provider_id: str
    grant_id: str
    grant_version: int
    account_id: str
    configuration_digest: str
    profile_path: Path = field(repr=False)
    budget_path: Path = field(repr=False)
    reason: str
    _issuer: object = field(repr=False, compare=False)

    def __init__(
        self, *, model_name: str, provider_id: str, grant_id: str,
        grant_version: int, account_id: str, configuration_digest: str,
        profile_path: Path, budget_path: Path, reason: str, _token: object,
    ) -> None:
        if _token is not _UNAVAILABLE_CLIENT_TOKEN or reason not in _UNAVAILABLE_REASONS:
            raise TypeError("resource-issued unavailable client required")
        values = (model_name, provider_id, grant_id, account_id, configuration_digest)
        if any(type(value) is not str or not value for value in values):
            raise TypeError("unavailable model identity is invalid")
        if type(grant_version) is not int or grant_version < 1:
            raise TypeError("unavailable model grant version is invalid")
        for name, value in (
            ("model_name", model_name), ("provider_id", provider_id),
            ("grant_id", grant_id), ("grant_version", grant_version),
            ("account_id", account_id), ("configuration_digest", configuration_digest),
            ("profile_path", Path(profile_path).resolve()),
            ("budget_path", Path(budget_path).resolve()), ("reason", reason),
            ("_issuer", _UNAVAILABLE_CLIENT_TOKEN),
        ):
            object.__setattr__(self, name, value)

    @staticmethod
    def _reject() -> None:
        raise BudgetedProviderError(
            "PAPER_MODEL_GRANT_NOT_READY", "CONFIG/4 model capability is unavailable"
        )

    @property
    def usage_grant_identity(self):
        self._reject()

    @property
    def model_ready(self) -> bool:
        return False

    @property
    def _model(self):
        return self.model_name

    @property
    def _grant_id(self):
        return self.grant_id

    @property
    def _grant_version(self):
        return self.grant_version

    @property
    def _grant_account_id(self):
        return self.account_id

    def assert_usage_grant_active(self) -> None:
        self._reject()

    def prepare_request(self, *args, **kwargs):
        del args, kwargs
        self._reject()

    def complete(self, *args, **kwargs):
        del args, kwargs
        self._reject()

    def complete_with_metadata(self, *args, **kwargs):
        del args, kwargs
        self._reject()


def _is_resource_issued_unavailable_client(value: object) -> bool:
    return (
        type(value) is UnavailableModelClient
        and value._issuer is _UNAVAILABLE_CLIENT_TOKEN
        and value.reason in _UNAVAILABLE_REASONS
    )


def unavailable_client_path_for_profile(value: object, profile: Path) -> Path | None:
    """Return the expected budget path only for an exact issued capability."""
    if not _is_resource_issued_unavailable_client(value):
        return None
    resolved = Path(profile).resolve(strict=True)
    if value.profile_path != resolved or value.budget_path != resolved / "model-budget.sqlite3":
        return None
    return value.budget_path


def _config6_budget_main_fingerprint(path: Path, expected_stat: os.stat_result | None = None):
    """Return exact main-file identity and bytes, or None if it moved while read."""
    def identity(value):
        if value is None:
            return None
        return (
            value.st_dev, value.st_ino, value.st_mode, value.st_nlink, value.st_size,
            value.st_mtime_ns,
        )

    try:
        before = assert_regular_owned_file(path)
        if before is None or (expected_stat is not None and identity(before) != identity(expected_stat)):
            return None
        content = hashlib.sha256()
        with path.open("rb") as stream:
            for block in iter(lambda: stream.read(1024 * 1024), b""):
                content.update(block)
        after = assert_regular_owned_file(path)
        resolved = str(path.resolve(strict=True))
    except (OSError, PathGuardError):
        return None
    if identity(before) != identity(after):
        return None
    return (resolved, identity(after), content.hexdigest())


def _read_only_config4_model_grant(
    profile: Path, configuration: Mapping[str, Any], *,
    profile_lease: ProfileLease, config6_static: bool = False,
    interactive_role_ask: bool = False,
) -> str:
    """Read a saved grant. Static readiness requires a sealed, sidecar-free store.

    An interactive role request may attach to an existing empty WAL/SHM pair
    under SQLite reader locks without changing the grant or its policy.
    """
    if type(profile_lease) is not ProfileLease or type(config6_static) is not bool:
        raise PaperRuntimeResourceError("PAPER_MODEL_BUDGET_STATE_UNKNOWN")
    path = profile / "model-budget.sqlite3"
    try:
        profile_lease.assert_store_path(path)
    except ProfileLeaseError as exc:
        raise PaperRuntimeResourceError("PAPER_MODEL_BUDGET_PATH_INVALID") from exc
    sidecars = tuple(Path(str(path) + suffix) for suffix in ("-journal", "-wal", "-shm"))

    def fingerprint(value):
        return _config6_budget_main_fingerprint(path, value)

    try:
        assert_owned_directory(profile)
        state = assert_sqlite_owned_paths(path, allow_missing=True)
    except (OSError, PathGuardError) as exc:
        raise PaperRuntimeResourceError("PAPER_MODEL_BUDGET_PATH_INVALID") from exc
    if state is None:
        return "PAPER_MODEL_GRANT_MISSING"
    # A read-only SQLite connection to a WAL database can still create
    # sidecars in a writable profile. For CONFIG/6, unresolved journal files
    # make grant state unknown; retain read/cancel/expiry but do not promote a
    # stale main database value to an available model capability.
    live_snapshot = None
    if config6_static and any(sidecar.exists() for sidecar in sidecars):
        if not interactive_role_ask:
            return "PAPER_MODEL_GRANT_STATE_UNKNOWN"
        # Only attach to an existing reader pair. Never create a missing SHM
        # or treat pending WAL frames as a checkpointed authorization.
        try:
            live_snapshot = BudgetStore._profile_backup_v8_store_path_state(path, cold=False)
        except BudgetedProviderError:
            return "PAPER_MODEL_GRANT_STATE_UNKNOWN"
        except (OSError, PathGuardError) as exc:
            raise PaperRuntimeResourceError("PAPER_MODEL_BUDGET_PATH_INVALID") from exc
        if set(live_snapshot[1]) != {"-wal", "-shm"}:
            return "PAPER_MODEL_GRANT_STATE_UNKNOWN"
    before_fingerprint = fingerprint(state) if config6_static else None
    if config6_static and before_fingerprint is None:
        return "PAPER_MODEL_GRANT_STATE_UNKNOWN"

    try:
        uri = path.resolve(strict=True).as_uri() + (
            "?mode=ro&immutable=1" if config6_static and live_snapshot is None else "?mode=ro"
        )
        with profile_lease.operation():
            with profile_lease.sqlite_connection_scope():
                connection = sqlite3.connect(uri, uri=True, timeout=5, isolation_level=None)
                try:
                    connection.row_factory = sqlite3.Row
                    connection.execute("PRAGMA query_only=ON")
                    if live_snapshot is not None:
                        connection.execute("BEGIN")
                    if connection.execute("PRAGMA quick_check").fetchone()[0] != "ok":
                        raise PaperRuntimeResourceError("PAPER_MODEL_BUDGET_CORRUPT")
                    if live_snapshot is not None:
                        # SQLite updates SHM's reader marks on first access. Pin its
                        # post-open timestamps only after checking it is the same
                        # owned file of the same length. Main and WAL stay pinned.
                        shm = assert_regular_owned_file(sidecars[2])
                        initial_shm = live_snapshot[1]["-shm"]
                        if (
                            shm is None or not os.path.samestat(initial_shm, shm)
                            or initial_shm.st_size != shm.st_size
                        ):
                            return "PAPER_MODEL_GRANT_STATE_UNKNOWN"
                        live_snapshot[1]["-shm"] = shm
                    tables = {
                        row[0] for row in connection.execute(
                            "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
                        )
                    }
                    base_tables = {"budget_grants", "budget_reservations"}
                    policy_tables = base_tables | {"budget_policy_events"}
                    if tables not in (base_tables, policy_tables):
                        raise PaperRuntimeResourceError("PAPER_MODEL_BUDGET_CORRUPT")
                    # CONFIG/6 readiness requires the owner-issued v3 policy
                    # chain. A recognized legacy schema is not corrupt, but
                    # it cannot establish current product authorization.
                    if tables == base_tables:
                        result = "PAPER_MODEL_GRANT_STATE_UNKNOWN"
                    else:
                        cold = verify_usage_policy_cold_connection(
                            connection,
                            expected_profile_binding_hash=(
                                BudgetStore.profile_binding_hash_for_path(path)
                            ),
                        )
                        cold_facts = cold.get("facts", {})
                        if (
                            cold_facts.get("schema_result") != "PASS"
                            or cold_facts.get("profile_binding_result") != "PASS"
                        ):
                            raise PaperRuntimeResourceError("PAPER_MODEL_BUDGET_CORRUPT")
                    # `_verify_integrity` checks policy-chain binding through
                    # `_connection_target_snapshot`, so it must run on the
                    # Lease-custodied original owner. Keep the SQLite handle
                    # above read-only; owner acquisition is memory-only and
                    # does not initialize or mutate the grant database.
                    verifier = BudgetStore.acquire_config6_owner(
                        path, profile_lease=profile_lease,
                    )
                    if tables == base_tables:
                        result = "PAPER_MODEL_GRANT_STATE_UNKNOWN"
                    else:
                        try:
                            grant, active, _rows = verifier._verify_integrity(
                                connection, str(configuration["model_grant_id"])
                            )
                        except BudgetedProviderError as exc:
                            if exc.code == "GRANT_NOT_FOUND":
                                result = "PAPER_MODEL_GRANT_MISSING"
                            else:
                                raise PaperRuntimeResourceError("PAPER_MODEL_BUDGET_CORRUPT") from exc
                        else:
                            if (
                                grant.grant_id != configuration["model_grant_id"]
                                or grant.grant_version != configuration["model_grant_version"]
                                or grant.account_id != configuration["model_account_id"]
                                or grant.kind is not BudgetKind.MODEL
                            ):
                                raise PaperRuntimeResourceError("PAPER_MODEL_BUDGET_BINDING_MISMATCH")
                            if not active:
                                result = "PAPER_MODEL_GRANT_REVOKED"
                            else:
                                grant_row = connection.execute(
                                    "SELECT * FROM budget_grants WHERE grant_id=?",
                                    (grant.grant_id,),
                                ).fetchone()
                                event = BudgetStore._policy_chain(
                                    connection, grant, grant_row,
                                )[-1]
                                routes = configuration.get("team_role_routes")
                                if type(routes) is not list or not routes:
                                    result = "PAPER_MODEL_GRANT_STATE_UNKNOWN"
                                else:
                                    source_hash = BudgetStore.source_config_hash(
                                        {"team_role_routes": routes}
                                    )
                                    max_input_bytes = max(
                                        route["capacity"]["max_input_bytes"]
                                        for role in routes
                                        for route in (role["primary"], *role["fallbacks"])
                                    )
                                    max_output_tokens = max(
                                        route["capacity"]["output_tokens"]
                                        for role in routes
                                        for route in (role["primary"], *role["fallbacks"])
                                    )
                                    result = (
                                        "ACTIVE"
                                        if (
                                            grant.currency == "USER_MODEL_CALL_UNITS"
                                            and event["owner_id"] == "aq_next.providers.configured_model.ConfiguredModelCapability"
                                            and event["owner_version"] == 1
                                            and event["effective_policy"] == "UNLIMITED"
                                            and event["profile_binding_hash"]
                                            == BudgetStore.profile_binding_hash_for_path(path)
                                            and event["source_config_hash"] == source_hash
                                            and event["max_input_bytes"] == max_input_bytes
                                            and event["max_output_tokens"] == max_output_tokens
                                        )
                                        else "PAPER_MODEL_GRANT_STATE_UNKNOWN"
                                    )
                finally:
                    connection.close()

        if config6_static:
            try:
                after_state = assert_sqlite_owned_paths(path, allow_missing=True)
            except (OSError, PathGuardError) as exc:
                raise PaperRuntimeResourceError("PAPER_MODEL_BUDGET_PATH_INVALID") from exc
            if (
                after_state is None
                or fingerprint(after_state) != before_fingerprint
                or (live_snapshot is None and any(sidecar.exists() for sidecar in sidecars))
            ):
                return "PAPER_MODEL_GRANT_STATE_UNKNOWN"
            if live_snapshot is not None:
                try:
                    BudgetStore._profile_backup_v8_recheck_store_path(path, live_snapshot, cold=False)
                except BudgetedProviderError:
                    return "PAPER_MODEL_GRANT_STATE_UNKNOWN"
                except (OSError, PathGuardError) as exc:
                    raise PaperRuntimeResourceError("PAPER_MODEL_BUDGET_PATH_INVALID") from exc
        return result
    except PaperRuntimeResourceError:
        raise
    except ProfileLeaseError as exc:
        raise PaperRuntimeResourceError("PAPER_MODEL_BUDGET_STATE_UNKNOWN") from exc
    except sqlite3.OperationalError as exc:
        code = getattr(exc, "sqlite_errorcode", 0) & 255
        if live_snapshot is not None and code in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
            return "PAPER_MODEL_BUDGET_BUSY"
        raise PaperRuntimeResourceError("PAPER_MODEL_BUDGET_CORRUPT") from exc
    except (OSError, sqlite3.Error, KeyError, TypeError, ValueError) as exc:
        raise PaperRuntimeResourceError("PAPER_MODEL_BUDGET_CORRUPT") from exc


def _read_config6_data_usage_status(
    profile: Path, *, profile_lease: ProfileLease,
    grant_id: str, grant_version: int, account_id: str,
) -> Mapping[str, Any]:
    """Read CONFIG6/7 DATA status from one verified, sidecar-free snapshot."""
    from aq_next.providers.budgeted import BudgetStore, BudgetedProviderError
    from aq_next.providers.data import DataUsageCapability

    path = profile / "model-budget.sqlite3"
    sidecars = tuple(Path(str(path) + suffix) for suffix in ("-journal", "-wal", "-shm"))
    try:
        profile_lease.assert_store_path(path)
        assert_owned_directory(profile)
        before_stat = assert_sqlite_owned_paths(path, allow_missing=True)
    except (OSError, PathGuardError, ProfileLeaseError) as exc:
        raise PaperRuntimeResourceError(
            "PAPER_DATA_USAGE_STATUS_UNAVAILABLE", "PAPER_MODEL_BUDGET_PATH_INVALID",
        ) from exc
    if before_stat is None:
        raise PaperRuntimeResourceError(
            "PAPER_DATA_USAGE_STATUS_UNAVAILABLE", "BUDGET_STORE_NOT_FOUND",
        )
    if any(sidecar.exists() for sidecar in sidecars):
        raise PaperRuntimeResourceError(
            "PAPER_DATA_USAGE_STATUS_UNAVAILABLE", "PAPER_MODEL_BUDGET_STATE_UNKNOWN",
        )
    before_fingerprint = _config6_budget_main_fingerprint(path, before_stat)
    if before_fingerprint is None:
        raise PaperRuntimeResourceError(
            "PAPER_DATA_USAGE_STATUS_UNAVAILABLE", "PAPER_MODEL_BUDGET_STATE_UNKNOWN",
        )

    try:
        store = BudgetStore.open_existing_read_only(
            path, profile_lease=profile_lease, immutable=True,
        )
        status = DataUsageCapability.read_persisted_usage_status(
            store=store,
            grant_id=grant_id,
            grant_version=grant_version,
            account_id=account_id,
        )
    except BudgetedProviderError as exc:
        raise PaperRuntimeResourceError("PAPER_DATA_USAGE_STATUS_UNAVAILABLE", exc.code) from exc

    try:
        after_stat = assert_sqlite_owned_paths(path, allow_missing=True)
    except (OSError, PathGuardError) as exc:
        raise PaperRuntimeResourceError(
            "PAPER_DATA_USAGE_STATUS_UNAVAILABLE", "PAPER_MODEL_BUDGET_PATH_INVALID",
        ) from exc
    after_fingerprint = _config6_budget_main_fingerprint(path, before_stat)
    if (
        after_stat is None
        or after_fingerprint != before_fingerprint
        or any(sidecar.exists() for sidecar in sidecars)
    ):
        raise PaperRuntimeResourceError(
            "PAPER_DATA_USAGE_STATUS_UNAVAILABLE", "PAPER_MODEL_BUDGET_STATE_UNKNOWN",
        )
    return status.as_public_dict()


def validate_config4_unavailable_client(
    value: object, *, profile: Path, configuration: Mapping[str, Any],
    profile_lease: ProfileLease,
) -> bool:
    """Check resource issuance, saved CONFIG/4 identity and current grant facts."""
    budget_path = unavailable_client_path_for_profile(value, profile)
    if budget_path is None or not isinstance(configuration, Mapping):
        return False
    expected = (
        configuration.get("model_name"), configuration.get("model_provider_id"),
        configuration.get("model_grant_id"), configuration.get("model_grant_version"),
        configuration.get("model_account_id"), configuration.get("digest"),
    )
    actual = (
        value.model_name, value.provider_id, value.grant_id, value.grant_version,
        value.account_id, value.configuration_digest,
    )
    if actual != expected or configuration.get("schema") != "AQN-PAPER-ACCOUNT-CONFIG/4":
        return False
    state = _read_only_config4_model_grant(
        Path(profile).resolve(strict=True), configuration, profile_lease=profile_lease,
    )
    if value.reason in {"PAPER_MODEL_GRANT_MISSING", "PAPER_MODEL_GRANT_REVOKED"} and state != value.reason:
        raise PaperRuntimeResourceError("PAPER_MODEL_BUDGET_STATE_CHANGED")
    return True


def validate_config6_unavailable_client(
    value: object, *, profile: Path, configuration: Mapping[str, Any],
    profile_lease: ProfileLease,
) -> bool:
    """Validate the resources-issued NOT_READY client for an assembled /6."""
    return _validate_static_unavailable_client(
        value, profile=profile, configuration=configuration, profile_lease=profile_lease,
        expected_schema="AQN-PAPER-ACCOUNT-CONFIG/6",
    )


def validate_config7_unavailable_client(
    value: object, *, profile: Path, configuration: Mapping[str, Any], profile_lease: ProfileLease,
) -> bool:
    """Keep /7 configuration identity separate while all model calls are denied."""
    return _validate_static_unavailable_client(
        value, profile=profile, configuration=configuration, profile_lease=profile_lease,
        expected_schema="AQN-PAPER-ACCOUNT-CONFIG/7",
    )


def _validate_static_unavailable_client(
    value, *, profile, configuration, profile_lease, expected_schema,
):
    budget_path = unavailable_client_path_for_profile(value, profile)
    if budget_path is None or not isinstance(configuration, Mapping):
        return False
    expected = (
        configuration.get("model_name"), configuration.get("model_provider_id"),
        configuration.get("model_grant_id"), configuration.get("model_grant_version"),
        configuration.get("model_account_id"), configuration.get("digest"),
    )
    actual = (
        value.model_name, value.provider_id, value.grant_id, value.grant_version,
        value.account_id, value.configuration_digest,
    )
    if actual != expected or configuration.get("schema") != expected_schema:
        return False
    verifier = _verify_assembled_config7 if expected_schema == "AQN-PAPER-ACCOUNT-CONFIG/7" else _verify_assembled_config6
    verifier(
        Path(profile).resolve(strict=True), configuration,
        profile_lease=profile_lease,
    )
    state = _read_only_config4_model_grant(
        Path(profile).resolve(strict=True), configuration,
        profile_lease=profile_lease, config6_static=True,
    )
    if value.reason in {"PAPER_MODEL_GRANT_MISSING", "PAPER_MODEL_GRANT_REVOKED"} and state != value.reason:
        raise PaperRuntimeResourceError("PAPER_MODEL_BUDGET_STATE_CHANGED")
    if state == "PAPER_MODEL_BUDGET_CORRUPT":
        raise PaperRuntimeResourceError("PAPER_MODEL_BUDGET_CORRUPT")
    return True


# Closed, allowlisted initialization-failure classifications.  Each value
# states only one observable control-flow branch of the trusted-clock probe;
# nothing here is a network, cause or provider-availability diagnosis.  Keep
# this set closed: PaperApplication.status publishes it verbatim.
CLOCK_INITIALIZATION_UNKNOWN = "UNKNOWN"
CLOCK_INITIALIZATION_PLATFORM_UNSUPPORTED = "PLATFORM_UNSUPPORTED"
CLOCK_INITIALIZATION_PROBE_EXECUTABLE_NOT_FOUND = "PROBE_EXECUTABLE_NOT_FOUND"
CLOCK_INITIALIZATION_PROBE_TIMEOUT = "PROBE_TIMEOUT"
CLOCK_INITIALIZATION_PROBE_OS_ERROR = "PROBE_OS_ERROR"
CLOCK_INITIALIZATION_PROBE_NONZERO_EXIT = "PROBE_NONZERO_EXIT"
CLOCK_INITIALIZATION_OFFSET_MISSING = "OFFSET_MISSING"
CLOCK_INITIALIZATION_OFFSET_OUT_OF_BOUNDS = "OFFSET_OUT_OF_BOUNDS"
CLOCK_INITIALIZATION_SAMPLE_WINDOW_TOO_WIDE = "SAMPLE_WINDOW_TOO_WIDE"
_CLOCK_INITIALIZATION_FAILURES = frozenset({
    CLOCK_INITIALIZATION_PLATFORM_UNSUPPORTED,
    CLOCK_INITIALIZATION_PROBE_EXECUTABLE_NOT_FOUND,
    CLOCK_INITIALIZATION_PROBE_TIMEOUT,
    CLOCK_INITIALIZATION_PROBE_OS_ERROR,
    CLOCK_INITIALIZATION_PROBE_NONZERO_EXIT,
    CLOCK_INITIALIZATION_OFFSET_MISSING,
    CLOCK_INITIALIZATION_OFFSET_OUT_OF_BOUNDS,
    CLOCK_INITIALIZATION_SAMPLE_WINDOW_TOO_WIDE,
})


def validate_clock_initialization_failure(value: object) -> str | None:
    """Map any candidate onto the closed classification set or UNKNOWN.

    Only an exact ``str`` member of the closed set passes through.  Any
    other object, alias or invalid label becomes ``UNKNOWN``.  This
    deliberately never calls str() or repr() on the input so a diagnostic
    object cannot smuggle command output or exception text into a public
    payload.
    """
    if value is None:
        return None
    if type(value) is str and value in _CLOCK_INITIALIZATION_FAILURES:
        return value
    return CLOCK_INITIALIZATION_UNKNOWN


@dataclass(frozen=True)
class _ClockSource:
    binding_id: str
    server: str
    provider_id: str


PAPER_DEFAULT_CLOCK_BINDING_ID = "PAPER-DEFAULT-CLOCK"
PAPER_CLOUDFLARE_CLOCK_BINDING_ID = "PAPER-CLOCK-WINDOWS-NTP-CLOUDFLARE-V1"
PAPER_ALIYUN_CLOCK_BINDING_ID = "PAPER-CLOCK-WINDOWS-NTP-ALIYUN-V1"
_CLOCK_SOURCES = MappingProxyType({
    # The platform default must be a source that actually answers from where
    # this product ships.  Measured 2026-12-01 from a mainland-China host with
    # eight consecutive w32tm samples per host: time.windows.com 3/8,
    # time.cloudflare.com 5/8, cn.pool.ntp.org 6/8, ntp.aliyun.com 8/8.  The
    # default used to be time.windows.com, so three out of four research
    # rounds discovered an untrusted clock and refused to run.
    PAPER_DEFAULT_CLOCK_BINDING_ID: _ClockSource(
        PAPER_DEFAULT_CLOCK_BINDING_ID,
        "ntp.aliyun.com",
        WINDOWS_NTP_TIME_ALIYUN_COM,
    ),
    "system-clock": _ClockSource(
        "system-clock",
        "time.windows.com",
        WINDOWS_NTP_TIME_WINDOWS_COM,
    ),
    PAPER_CLOUDFLARE_CLOCK_BINDING_ID: _ClockSource(
        PAPER_CLOUDFLARE_CLOCK_BINDING_ID,
        "time.cloudflare.com",
        WINDOWS_NTP_TIME_CLOUDFLARE_COM,
    ),
    # CN-1: mainland-reachable NTP source (same leased w32tm sample shape;
    # see paper_account_config._CLOCK_BINDING_IDS for the registration note).
    PAPER_ALIYUN_CLOCK_BINDING_ID: _ClockSource(
        PAPER_ALIYUN_CLOCK_BINDING_ID,
        "ntp.aliyun.com",
        WINDOWS_NTP_TIME_ALIYUN_COM,
    ),
})


def _resolve_clock_source(binding_id: Any) -> _ClockSource:
    if type(binding_id) is not str:
        raise PaperRuntimeResourceError(
            "PAPER_CLOCK_BINDING_UNSUPPORTED", "clock binding is not registered"
        )
    source = _CLOCK_SOURCES.get(binding_id)
    if source is None:
        raise PaperRuntimeResourceError(
            "PAPER_CLOCK_BINDING_UNSUPPORTED", "clock binding is not registered"
        )
    return source


class LocalBoundedClock:
    """A monotonic-envelope clock for lifecycle bookkeeping only.

    This clock is intentionally not a trusted market-time provider.  Its
    readings let pause/stop and recovery remain durable, while the application
    readiness flag stays false until a separate trusted-time adapter exists.
    """

    def __init__(self) -> None:
        import time

        self._monotonic = time.monotonic
        self._started = self._monotonic()
        self._wall = datetime.now(_SHANGHAI)
        self._clock_initialization_failure: str | None = None

    def __call__(self) -> ClockReading:
        elapsed = self._monotonic() - self._started
        lower = self._wall + timedelta(seconds=max(0.0, elapsed))
        return ClockReading(lower, lower + timedelta(seconds=1), "LOCAL_MONOTONIC_ENVELOPE")

    def research(self) -> datetime:
        return self().lower

    @property
    def clock_initialization_failure(self) -> str | None:
        """Read-only initialization-failure label recorded at construction.

        This is explanatory metadata retained from the rejected trusted-clock
        construction; it never changes the local anchor, readings or timing
        math, and there is no public setter.
        """
        return self._clock_initialization_failure


_RETAINED_RESEARCH_CLOCK = ContextVar("retained_research_clock", default=None)


@contextmanager
def retained_research_clock_reading(owner):
    """Keep a retained-evidence request on the existing local clock sample."""
    token = _RETAINED_RESEARCH_CLOCK.set(owner)
    try:
        yield
    finally:
        _RETAINED_RESEARCH_CLOCK.reset(token)


class WindowsNtpClock:
    """A leased Windows Time Service sample with a monotonic envelope.

    A successful startup probe is not trusted forever. Once the bounded sample
    lease expires, callers must obtain a new sample before this clock can be
    used for research or Paper operations.
    """

    # Positional construction inherits the platform default, so this must track
    # the registry entry rather than repeat one host's identity.
    PROVIDER_ID = _CLOCK_SOURCES[PAPER_DEFAULT_CLOCK_BINDING_ID].provider_id
    _OFFSET = re.compile(r"([+-])([0-9]+(?:\.[0-9]+)?)s\s*$", re.MULTILINE)
    # ``w32tm`` reports a sample it could not take as exit code 0 plus an
    # explicit Windows error code instead of an offset line (observed on this
    # host: ``00:19:30, <localized error>: 0x800705B4``, i.e. ERROR_TIMEOUT).
    # That shape means the sample never completed, so it is a probe failure and
    # belongs to the retry loop -- not to the terminal parser branch.
    _WINDOWS_ERROR = re.compile(r"0x([0-9A-Fa-f]{8})")
    _SOURCE_TIMEOUT_CODES = frozenset({"800705B4"})
    _MAX_PROBE_ATTEMPTS = 3
    _RETRY_DELAY_SECONDS = 0.5
    _MAX_SAMPLE_AGE_SECONDS = 60.0
    # The observed scheduler interval is at most 6.172s of work plus its 1s
    # wait; 15s also leaves room for one bounded 5s refresh probe. This only
    # moves the refresh trigger: the trusted sample still expires at 60s.
    _REFRESH_EARLY_SECONDS = 15.0
    _REFRESH_RETRY_SECONDS = 5.0
    _MAX_SAMPLE_WINDOW_SECONDS = 1.0
    _LAST_REFRESH_FAILURE_CLASSIFICATIONS = frozenset({
        "PAPER_TRUSTED_CLOCK_REFRESH_FAILED",
        "PAPER_TRUSTED_CLOCK_SAMPLE_WINDOW_TOO_WIDE",
        "PAPER_TRUSTED_CLOCK_ROLLBACK",
    })
    _LAST_REFRESH_CAUSE_CODES = frozenset({
        "PAPER_TRUSTED_CLOCK_NOT_READY",
    })

    def __init__(
        self, *, clock_binding_id: str = PAPER_DEFAULT_CLOCK_BINDING_ID
    ) -> None:
        source = _resolve_clock_source(clock_binding_id)
        if os.name != "nt":
            raise PaperRuntimeResourceError(
                "PAPER_TRUSTED_CLOCK_NOT_READY",
                "fixed Windows NTP source unavailable",
                clock_initialization_failure=CLOCK_INITIALIZATION_PLATFORM_UNSUPPORTED,
            )
        self._source = source
        self._lock = RLock()
        self._monotonic = time.monotonic
        self._utcnow = lambda: datetime.now(timezone.utc)
        self._last_error: str | None = None
        self._retry_after = 0.0
        self._last_refresh_diagnostic = (None, None, None, None)
        self._alignment_floor: datetime | None = None
        try:
            offset = self._probe_offset(attempts=self._MAX_PROBE_ATTEMPTS)
        except PaperRuntimeResourceError as exc:
            # Startup classification only.  The lease refresh below
            # (``_refresh``) intentionally re-raises without a label: a
            # mid-lease refresh failure is a different observable branch
            # and not an initialization outcome.
            raise PaperRuntimeResourceError(
                exc.code, exc.args[0] if exc.args else "",
                clock_initialization_failure=validate_clock_initialization_failure(
                    getattr(exc, "clock_initialization_failure", None)
                ),
            ) from exc.__cause__
        try:
            self._sampled_at_monotonic, self._sampled_at_utc = self._sample_anchor(offset)
        except PaperRuntimeResourceError as exc:
            raise PaperRuntimeResourceError(
                exc.code, exc.args[0] if exc.args else "",
                clock_initialization_failure=CLOCK_INITIALIZATION_SAMPLE_WINDOW_TOO_WIDE,
            ) from exc.__cause__
        # A stable source may issue multiple moving bounded readings under one
        # calibration.  Qualification binds this owner generation, not an
        # individual lower/upper timestamp pair.  A successful NTP refresh
        # advances the generation and forces any in-flight probe to revalidate.
        self._calibration_generation = 1

    @property
    def calibration_generation(self) -> int:
        """Generation of the current trusted NTP calibration sample."""
        # A refresh holds this lock while it performs the bounded NTP probe.
        # Generation is an immutable int reference between refresh commits;
        # a lock-free read avoids making commit/status guards wait behind that
        # probe. Callers bracket the nonblocking reading with two generation
        # reads and reject if a refresh committed between them.
        return self._calibration_generation

    def _probe_offset(self, *, attempts: int) -> float:
        # ``failure`` names only the observable branch of the final attempt
        # under the existing retry loop.  It is not a causal diagnosis of
        # every attempt and never interprets return codes, output or
        # network conditions.
        failure: str | None = None
        last_error: BaseException | None = None
        rejected = False
        result = None
        for attempt in range(attempts):
            try:
                no_window = (
                    {"creationflags": subprocess.CREATE_NO_WINDOW}
                    if os.name == "nt" and hasattr(subprocess, "CREATE_NO_WINDOW")
                    else {}
                )
                candidate = subprocess.run(
                    ["w32tm", "/stripchart", f"/computer:{self._source.server}", "/dataonly", "/samples:1"],
                    stdin=subprocess.DEVNULL,
                    capture_output=True,
                    text=False,
                    timeout=5,
                    check=False,
                    shell=False,
                    **no_window,
                )
            except (OSError, subprocess.TimeoutExpired) as exc:
                last_error = exc
                rejected = False
                failure = (
                    CLOCK_INITIALIZATION_PROBE_EXECUTABLE_NOT_FOUND
                    if isinstance(exc, FileNotFoundError)
                    else CLOCK_INITIALIZATION_PROBE_TIMEOUT
                    if isinstance(exc, subprocess.TimeoutExpired)
                    else CLOCK_INITIALIZATION_PROBE_OS_ERROR
                )
                if attempt + 1 < attempts:
                    time.sleep(self._RETRY_DELAY_SECONDS * (attempt + 1))
                continue
            if candidate.returncode != 0:
                last_error = None
                rejected = True
                failure = CLOCK_INITIALIZATION_PROBE_NONZERO_EXIT
                if attempt + 1 < attempts:
                    time.sleep(self._RETRY_DELAY_SECONDS * (attempt + 1))
                continue
            candidate_text = (candidate.stdout or b"").decode("ascii", errors="ignore")
            candidate_text += "\n" + (candidate.stderr or b"").decode("ascii", errors="ignore")
            if not tuple(self._OFFSET.finditer(candidate_text)) and self._is_incomplete_sample(
                candidate_text
            ):
                # The service answered, but only to report that it could not
                # take the sample.  No offset exists to parse, so this is the
                # same observable branch as a timed-out probe and retries the
                # same way; treating it as a terminal parse failure would make
                # trusted-clock qualification fail nondeterministically.
                last_error = None
                rejected = True
                failure = CLOCK_INITIALIZATION_PROBE_TIMEOUT
                if attempt + 1 < attempts:
                    time.sleep(self._RETRY_DELAY_SECONDS * (attempt + 1))
                continue
            result = candidate
            failure = None
            break
        if result is None:
            message = "Windows NTP probe was rejected" if rejected else "Windows NTP probe failed"
            raise PaperRuntimeResourceError(
                "PAPER_TRUSTED_CLOCK_NOT_READY", message,
                clock_initialization_failure=failure,
            ) from last_error
        stdout = (result.stdout or b"").decode("ascii", errors="ignore")
        stderr = (result.stderr or b"").decode("ascii", errors="ignore")
        matches = tuple(self._OFFSET.finditer(stdout + "\n" + stderr))
        if not matches:
            # Parsing a completed sample is not a probe failure and gains no
            # retry; the label keeps the same observable-branch meaning.
            raise PaperRuntimeResourceError(
                "PAPER_TRUSTED_CLOCK_NOT_READY",
                "Windows NTP offset was not present",
                clock_initialization_failure=CLOCK_INITIALIZATION_OFFSET_MISSING,
            )
        match = matches[-1]
        offset = float(match.group(2)) * (-1 if match.group(1) == "-" else 1)
        if not -300.0 <= offset <= 300.0:
            raise PaperRuntimeResourceError(
                "PAPER_TRUSTED_CLOCK_NOT_READY",
                "Windows NTP offset exceeded the bound",
                clock_initialization_failure=CLOCK_INITIALIZATION_OFFSET_OUT_OF_BOUNDS,
            )
        return offset

    def _is_incomplete_sample(self, text: str) -> bool:
        """Whether the service reported that it could not take the sample.

        ``w32tm`` answers an unanswerable sample with exit code 0 and an error
        code in place of the offset line (``ERROR_TIMEOUT`` 0x800705B4 on this
        host).  Only a bare error code with no offset anywhere in the output is
        read as "no sample"; anything else stays in the terminal parser branch,
        so the meaning of ``OFFSET_MISSING`` is unchanged for real garbage.
        """
        codes = {match.group(1).upper() for match in self._WINDOWS_ERROR.finditer(text)}
        return bool(codes) and codes <= self._SOURCE_TIMEOUT_CODES

    def _reading_at(self, monotonic_now: float) -> ClockReading:
        elapsed = max(0.0, monotonic_now - self._sampled_at_monotonic)
        lower = self._sampled_at_utc + timedelta(seconds=elapsed)
        return ClockReading(lower, lower + timedelta(seconds=1), self.provider_id)

    @property
    def provider_id(self) -> str:
        """The fixed provider identity selected from the closed source registry."""
        return self._source.provider_id

    def _sample_anchor(self, offset: float) -> tuple[float, datetime]:
        """Bracket corrected UTC with monotonic reads to bound sampling delay."""
        before = self._monotonic()
        corrected = self._utcnow() + timedelta(seconds=offset)
        after = self._monotonic()
        span = after - before
        if span < 0 or span > self._MAX_SAMPLE_WINDOW_SECONDS:
            raise PaperRuntimeResourceError(
                "PAPER_TRUSTED_CLOCK_SAMPLE_WINDOW_TOO_WIDE",
                "UTC sample could not be paired inside the one-second envelope",
            )
        # corrected is sampled between before/after; using after as the anchor
        # makes the lower bound conservative by at most the measured span.
        return after, corrected

    def _refresh(self, monotonic_now: float) -> float:
        try:
            offset = self._probe_offset(attempts=1)
        except PaperRuntimeResourceError as exc:
            self._last_error = "PAPER_TRUSTED_CLOCK_REFRESH_FAILED"
            self._retry_after = self._monotonic() + self._REFRESH_RETRY_SECONDS
            self._record_refresh_diagnostic(
                self._last_error,
                cause_code=exc.code,
                probe_failure=exc.clock_initialization_failure,
            )
            raise PaperRuntimeResourceError(
                "PAPER_TRUSTED_CLOCK_STALE", "fresh Windows NTP sample unavailable"
            ) from exc

        try:
            sampled_at_monotonic, corrected = self._sample_anchor(offset)
        except PaperRuntimeResourceError as exc:
            self._last_error = exc.code
            self._retry_after = self._monotonic() + self._REFRESH_RETRY_SECONDS
            self._record_refresh_diagnostic(self._last_error)
            raise PaperRuntimeResourceError(
                "PAPER_TRUSTED_CLOCK_STALE", "fresh UTC and monotonic readings could not be paired"
            ) from exc
        previous = self._reading_at(sampled_at_monotonic).lower
        # Ordinary sampling jitter can put the fresh lower bound slightly
        # behind the extrapolated point from the old sample. Treat it as a
        # rollback only when the entire fresh one-second interval ends before
        # that point. Ledger clock monotonicity remains the final write gate
        # while overlapping intervals realign.
        if corrected + timedelta(seconds=1) < previous:
            self._last_error = "PAPER_TRUSTED_CLOCK_ROLLBACK"
            self._retry_after = sampled_at_monotonic + self._REFRESH_RETRY_SECONDS
            self._record_refresh_diagnostic(self._last_error)
            raise PaperRuntimeResourceError(
                "PAPER_TRUSTED_CLOCK_ROLLBACK", "fresh sample would move Paper time backwards"
            )
        self._alignment_floor = previous if corrected < previous else None
        self._sampled_at_monotonic = sampled_at_monotonic
        self._sampled_at_utc = corrected
        self._calibration_generation += 1
        self._last_error = None
        self._retry_after = 0.0
        self._last_refresh_diagnostic = (None, None, None, None)
        return sampled_at_monotonic

    def _record_refresh_diagnostic(
        self, classification: str, *, cause_code: str | None = None,
        probe_failure: str | None = None,
    ) -> None:
        if classification not in self._LAST_REFRESH_FAILURE_CLASSIFICATIONS:
            classification = "PAPER_TRUSTED_CLOCK_REFRESH_FAILED"
        if cause_code not in self._LAST_REFRESH_CAUSE_CODES:
            cause_code = None
        self._last_refresh_diagnostic = (
            classification,
            cause_code,
            validate_clock_initialization_failure(probe_failure),
            self._monotonic(),
        )

    def _last_refresh_status_fields(self, monotonic_now: float) -> dict[str, object]:
        classification, cause_code, probe_failure, failed_at = self._last_refresh_diagnostic
        return {
            "calibration_generation": self.calibration_generation,
            "last_refresh_failure_classification": classification,
            "last_refresh_failure_age_seconds": (
                round(max(0.0, monotonic_now - failed_at), 3)
                if type(failed_at) in {int, float} and math.isfinite(failed_at)
                else None
            ),
            "last_refresh_cause_code": cause_code,
            "last_refresh_probe_failure": probe_failure,
        }

    def __call__(self) -> ClockReading:
        if _RETAINED_RESEARCH_CLOCK.get() is self:
            return self.commit_reading()
        with self._lock:
            monotonic_now = self._monotonic()
            age = max(0.0, monotonic_now - self._sampled_at_monotonic)
            refresh_at_age = self._MAX_SAMPLE_AGE_SECONDS - self._REFRESH_EARLY_SECONDS
            if age >= refresh_at_age or self._last_error is not None:
                if monotonic_now < self._retry_after:
                    raise PaperRuntimeResourceError(
                        "PAPER_TRUSTED_CLOCK_STALE", self._last_error or "sample lease expired"
                    )
                monotonic_now = self._refresh(monotonic_now)
            reading = self._reading_at(monotonic_now)
            if self._alignment_floor is not None:
                if reading.lower < self._alignment_floor:
                    raise PaperRuntimeResourceError(
                        "PAPER_TRUSTED_CLOCK_REALIGNING",
                        "fresh clock interval has not caught up to the prior reading",
                    )
                self._alignment_floor = None
            # Keep the product's one-second clock envelope, but only while the
            # source sample remains inside its explicit freshness lease.
            return reading

    def commit_reading(self) -> ClockReading:
        """Read the existing sample without refreshing or waiting on NTP.

        This is for a short final local commit guard.  It never performs a
        network probe, sleeps, changes alignment state, or waits behind a
        concurrent refresh.
        """
        if not self._lock.acquire(blocking=False):
            raise PaperRuntimeResourceError(
                "PAPER_TRUSTED_CLOCK_REFRESHING", "trusted clock refresh is in progress"
            )
        try:
            monotonic_now = self._monotonic()
            if isinstance(monotonic_now, bool) or not isinstance(monotonic_now, (int, float)):
                raise PaperRuntimeResourceError(
                    "PAPER_TRUSTED_CLOCK_SAMPLE_INVALID", "monotonic sample is invalid"
                )
            if not math.isfinite(monotonic_now):
                raise PaperRuntimeResourceError(
                    "PAPER_TRUSTED_CLOCK_SAMPLE_INVALID", "monotonic sample is invalid"
                )
            anchor = self._sampled_at_monotonic
            if monotonic_now < anchor:
                raise PaperRuntimeResourceError(
                    "PAPER_TRUSTED_CLOCK_ROLLBACK", "monotonic clock moved behind its sample anchor"
                )
            age = monotonic_now - anchor
            if age >= self._MAX_SAMPLE_AGE_SECONDS:
                raise PaperRuntimeResourceError(
                    "PAPER_TRUSTED_CLOCK_STALE", "trusted clock sample lease expired"
                )
            if self._last_error is not None:
                code = self._last_error if self._last_error in {
                    "PAPER_TRUSTED_CLOCK_ROLLBACK", "PAPER_TRUSTED_CLOCK_REALIGNING",
                } else "PAPER_TRUSTED_CLOCK_STALE"
                raise PaperRuntimeResourceError(code, "trusted clock requires a refresh")
            lower = self._sampled_at_utc + timedelta(seconds=age)
            if self._alignment_floor is not None and lower < self._alignment_floor:
                raise PaperRuntimeResourceError(
                    "PAPER_TRUSTED_CLOCK_REALIGNING", "trusted clock interval has not realigned"
                )
            return ClockReading(lower, lower + timedelta(seconds=1), self.provider_id)
        finally:
            self._lock.release()

    def record_model_response_reading(self, deadline_monotonic: float) -> ClockReading:
        """Read a committed NTP sample within the already paid request's deadline."""
        remaining = deadline_monotonic - time.monotonic()
        if remaining <= 0:
            raise PaperRuntimeResourceError("REQUEST_TIMEOUT_BUDGET_EXHAUSTED")
        # The clock owns this lock for the entire existing refresh. Joining
        # it consumes the published sample without starting another probe.
        if not self._lock.acquire(timeout=remaining):
            raise PaperRuntimeResourceError("REQUEST_TIMEOUT_BUDGET_EXHAUSTED")
        try:
            reading = self.commit_reading()
            if time.monotonic() >= deadline_monotonic:
                raise PaperRuntimeResourceError("REQUEST_TIMEOUT_BUDGET_EXHAUSTED")
            return reading
        finally:
            self._lock.release()

    def status(self) -> dict[str, object]:
        """Report clock freshness without probing or waiting on the network."""
        if not self._lock.acquire(blocking=False):
            monotonic_now = self._monotonic()
            return {
                "trusted": False,
                "provider": self.provider_id,
                "max_sample_age_seconds": self._MAX_SAMPLE_AGE_SECONDS,
                "code": "PAPER_TRUSTED_CLOCK_REFRESHING",
                **self._last_refresh_status_fields(monotonic_now),
            }
        try:
            monotonic_now = self._monotonic()
            age = max(0.0, monotonic_now - self._sampled_at_monotonic)
            realigning = (
                self._alignment_floor is not None
                and self._reading_at(monotonic_now).lower < self._alignment_floor
            )
            trusted = (
                age < self._MAX_SAMPLE_AGE_SECONDS
                and self._last_error is None
                and not realigning
            )
            code = self._last_error or (
                "PAPER_TRUSTED_CLOCK_STALE"
                if age >= self._MAX_SAMPLE_AGE_SECONDS
                else "PAPER_TRUSTED_CLOCK_REALIGNING" if realigning else None
            )
            return {
                "trusted": trusted,
                "provider": self.provider_id,
                "sample_age_seconds": round(age, 3),
                "max_sample_age_seconds": self._MAX_SAMPLE_AGE_SECONDS,
                "code": code,
                **self._last_refresh_status_fields(monotonic_now),
            }
        finally:
            self._lock.release()

    def research(self) -> datetime:
        # Research may only consume evidence available by the completed time
        # interval. ObservedPaperMarketData stamps a response at ``upper``;
        # using ``lower`` here can make that just-fetched snapshot appear to
        # come from the future and fail every fast provider response.
        return self().upper


@dataclass
class PaperRuntimeReadinessCapability:
    """Evidence object issued only by the product resource assembler."""

    model_ready: bool
    data_ready: bool
    trusted_clock_ready: bool
    model_evidence: str
    data_evidence: str
    clock_evidence: str
    paper_fill_ready: bool = False
    fill_evidence: str = ""


@dataclass
class PaperRuntimeResources:
    snapshot_store: SnapshotStore
    budget_client: Any
    ledger_clock: Callable[[], ClockReading]
    research_clock: Callable[[], datetime]
    snapshot_resolver: Callable[[Any], Snapshot]
    closers: tuple[Callable[[], None], ...] = ()
    model_ready: bool = False
    data_ready: bool = False
    paper_fill_ready: bool = False
    trusted_clock_ready: bool = False
    readiness_capability: PaperRuntimeReadinessCapability | None = None
    graph_runner: Any | None = None
    price_resolver: Callable[[str, str, str], str] | None = None
    event_resolver: Any | None = None
    research_team_runner: Any | None = None
    research_team_runner_factory: Any | None = None
    research_team_record_store: TeamRecordStore | None = None
    research_team_readiness: str = "NOT_CONFIGURED"
    research_scope_resolver: Callable[[Any, Mapping[str, Any]], tuple[tuple[str, ...], Mapping[str, Any]]] | None = None
    valuation_resolver: Callable[[tuple[str, ...], str], Mapping[str, Any]] | None = None
    daily_listing_resolver: Callable[..., Mapping[str, Any]] | None = None
    model_readiness_probe: Callable[[], str | None] | None = None
    equity_disclosure_registry: EquityDisclosureProviderRegistry | None = None
    equity_disclosure_readiness: Mapping[str, Any] | None = None
    cninfo_public_notices: Any | None = None
    personal_research_policy_assert_current: Callable[[], Mapping[str, Any]] | None = None
    personal_research_dispatch_guard: Callable[[Mapping[str, Any]], str | None] | None = None
    snapshot_model_input_registry: Any | None = None
    analysis_provider_factories: tuple[Callable[[], Any], ...] = ()
    analysis_source_preflight: Callable[[Mapping[str, Any]], Mapping[str, Any]] | None = None
    data_usage_capability_factory: Callable[..., Any] | None = None
    data_usage_status_reader: Callable[[], Mapping[str, Any]] | None = None
    research_observation_input: PaperResearchObservationInput | None = None
    close_cursor_input: InitVar[ResourceCloseCursor | None] = None
    _config6_readiness_token: InitVar[object | None] = None
    _config7_readiness_token: InitVar[object | None] = None
    _close_cursor: ResourceCloseCursor = field(init=False, repr=False, compare=False)
    _static_config6_open: bool = field(init=False, repr=False, compare=False, default=False)
    _static_config7_open: bool = field(init=False, repr=False, compare=False, default=False)
    _runtime_qualification_owner: Any = field(init=False, repr=False, compare=False, default=None)
    _research_observation_lock: RLock = field(init=False, repr=False, compare=False)
    _ifind_discovery_lock: RLock = field(init=False, repr=False, compare=False)
    _ifind_discoveries: dict = field(init=False, repr=False, compare=False)
    _ifind_discovery_generation: int = field(init=False, repr=False, compare=False, default=0)

    def __post_init__(
        self,
        close_cursor_input: ResourceCloseCursor | None,
        _config6_readiness_token: object | None,
        _config7_readiness_token: object | None = None,
    ) -> None:
        if close_cursor_input is not None:
            if type(close_cursor_input) is not ResourceCloseCursor or self.closers is not close_cursor_input.compatibility_closers:
                raise PaperRuntimeResourceError("PAPER_RESOURCE_CLOSE_CURSOR_INVALID")
            cursor = close_cursor_input
        else:
            cursor = ResourceCloseCursor(self.closers)
        self._close_cursor = cursor
        self.closers = cursor.compatibility_closers
        self._static_config6_open = _config6_readiness_token is _CONFIG6_STATIC_OPEN_TOKEN
        self._static_config7_open = _config7_readiness_token is _CONFIG7_STATIC_OPEN_TOKEN
        self._research_observation_lock = RLock()
        self._ifind_discovery_lock = RLock()
        self._ifind_discoveries = {}
        self._ifind_discovery_generation = 0
        if type(self.research_scope_resolver) is _AllMarketResearchScopeResolver:
            self.research_scope_resolver._bind_resources(self)

    @property
    def close_cursor(self) -> ResourceCloseCursor:
        return self._close_cursor

    def ensure_model_ready(self) -> PaperRuntimeReadinessCapability:
        """Run the bounded, budgeted model probe only on an explicit Start.

        Resource construction and status reads bind the provider and its budget
        but do not spend a model call.  A successful probe upgrades this
        in-memory capability; the caller must publish it to the already-open
        PaperApplication before RESUME.
        """
        if self._static_config6_open or self._static_config7_open:
            raise PaperRuntimeResourceError(
                "PAPER_APPLICATION_CONFIG7_CAPABILITY_NOT_READY" if self._static_config7_open
                else "PAPER_APPLICATION_CONFIG6_CAPABILITY_NOT_READY"
            )
        if type(self.budget_client) is UnavailableModelClient:
            raise PaperRuntimeResourceError("PAPER_MODEL_GRANT_NOT_READY")
        if self.model_ready and type(self.readiness_capability) is PaperRuntimeReadinessCapability:
            return self.readiness_capability
        probe = self.model_readiness_probe
        if not callable(probe):
            raise PaperRuntimeResourceError("PAPER_MODEL_READINESS_PROBE_UNAVAILABLE")
        capability = self.readiness_capability
        if type(capability) is not PaperRuntimeReadinessCapability or capability.model_ready is not False:
            raise PaperRuntimeResourceError("PAPER_MODEL_READINESS_CAPABILITY_INVALID")
        evidence = probe()
        if evidence is not None and (type(evidence) is not str or not evidence):
            raise PaperRuntimeResourceError("PAPER_MODEL_READINESS_EVIDENCE_INVALID")
        updated = replace(
            capability,
            model_ready=True,
            model_evidence=evidence or "VERIFIED_BUDGETED_INFERENCE",
        )
        self.readiness_capability = updated
        self.model_ready = True
        return updated

    def _issued_runtime_qualification_owner(self):
        from aq_next.paper_runtime_qualification import _RuntimeQualificationOwner

        owner = self._runtime_qualification_owner
        if type(owner) is not _RuntimeQualificationOwner:
            raise PaperRuntimeResourceError("PAPER_RUNTIME_QUALIFICATION_OWNER_NOT_ISSUED")
        try:
            owner.assert_resources(self)
        except Exception:
            raise PaperRuntimeResourceError("PAPER_RUNTIME_QUALIFICATION_OWNER_MISMATCH") from None
        return owner

    def runtime_qualification_binding(self) -> dict[str, Any]:
        """Detached, non-secret identity for exact App/Resources binding.

        This is descriptive only. Canonical configuration contains credential
        references, never credential values; callers should not display it.
        """
        owner = PaperRuntimeResources._issued_runtime_qualification_owner(self)
        return type(owner).binding(owner, self)

    def phase_selection_resources_scope_digest(
        self, *, application, profile_lease, execution_policy,
    ) -> str:
        """Return a descriptive digest for the exact current App/Lease/Policy.

        This is a local owner binding for the phase-selection prepare/CAS
        seam. It is not phase-source rights, event evidence, or readiness.
        """
        owner = PaperRuntimeResources._issued_runtime_qualification_owner(self)
        try:
            return type(owner).phase_selection_resources_scope_digest(
                owner,
                resources=self, application=application, profile_lease=profile_lease,
                execution_policy=execution_policy,
            )
        except Exception as exc:
            code = getattr(exc, "code", None)
            raise PaperRuntimeResourceError(
                code if type(code) is str else "PAPER_PHASE_SELECTION_RESOURCES_SCOPE_INVALID",
            ) from None

    def historical_replay_resources_scope_digest(
        self, *, application, profile_lease, execution_policy,
    ) -> str:
        """Return the exact original CONFIG/6 or CONFIG/7 replay root scope."""
        owner = PaperRuntimeResources._issued_runtime_qualification_owner(self)
        try:
            return type(owner).historical_replay_resources_scope_digest(
                owner, resources=self, application=application,
                profile_lease=profile_lease, execution_policy=execution_policy,
            )
        except Exception as exc:
            code = getattr(exc, "code", None)
            raise PaperRuntimeResourceError(
                code if type(code) is str else "PAPER_REPLAY_OWNER_BINDING_INVALID",
            ) from None

    def daily_read_resources_scope_digest(
        self, *, application, profile_lease, execution_policy,
        _validated_daily_read_view=None,
    ) -> str:
        """Return the separate current DATA-view binding; this grants no rights."""
        owner = PaperRuntimeResources._issued_runtime_qualification_owner(self)
        try:
            return type(owner).daily_read_resources_scope_digest(
                owner,
                resources=self, application=application,
                profile_lease=profile_lease, execution_policy=execution_policy,
                _validated_daily_read_view=_validated_daily_read_view,
            )
        except Exception as exc:
            code = getattr(exc, "code", None)
            raise PaperRuntimeResourceError(
                code if type(code) is str
                else "PAPER_DAILY_READ_RESOURCES_SCOPE_INVALID",
            ) from None

    def daily_manual_resources_scope_digest(
        self, *, application, profile_lease, execution_policy,
    ) -> str:
        """Bind a manual new-order preview to the still-qualified Root owner."""
        owner = PaperRuntimeResources._issued_runtime_qualification_owner(self)
        try:
            return type(owner).daily_manual_resources_scope_digest(
                owner, resources=self, application=application,
                profile_lease=profile_lease, execution_policy=execution_policy,
            )
        except Exception as exc:
            code = getattr(exc, "code", None)
            raise PaperRuntimeResourceError(
                code if type(code) is str
                else "PAPER_DAILY_MANUAL_RESOURCES_SCOPE_INVALID",
            ) from None

    def daily_scope_execution_dependencies(
        self, *, application, profile_lease, execution_policy, daily_scope_task,
    ):
        """Recheck the original model and source owners for one selected task.

        This is a strict admission read. It does not use the separate
        account/order ``daily_read_resources_scope_digest`` path and cannot
        issue readiness or execution authority.
        """
        owner = PaperRuntimeResources._issued_runtime_qualification_owner(self)
        try:
            return type(owner).daily_scope_execution_dependencies(
                owner, resources=self, application=application,
                profile_lease=profile_lease, execution_policy=execution_policy,
                daily_scope_task=daily_scope_task,
            )
        except Exception as exc:
            code = getattr(exc, "code", None)
            raise PaperRuntimeResourceError(
                code if type(code) is str
                else "PAPER_DAILY_SCOPE_EXECUTION_QUALIFICATION_INVALID",
            ) from None

    def model_qualification_probe_scope(
        self, *, application, profile_lease, execution_policy,
        daily_scope_task=None,
    ) -> ModelQualificationProbeScope:
        """Export the exact root or current task-selected universe without source I/O.

        This value is a local binding, not a data-use right, source-readiness
        claim, model permission or execution authority. Dynamic ALL_MARKET
        screening remains checked separately by its owner. ``daily_scope_task``
        selects only an already-current original thread-local Source data view;
        omitting it keeps the original saved-root branch.
        """
        from aq_next.daily_scope_source import current_daily_scope_source_view
        from aq_next.paper_profile import catalog_binding_from_configuration

        selected_view = None
        try:
            owner = PaperRuntimeResources._issued_runtime_qualification_owner(self)
            if daily_scope_task is not None:
                from aq_next.paper_scheduler import ScheduledPaperResearch

                resolver = self.snapshot_resolver
                selected_market_owner = getattr(resolver, "__self__", None)
                if (
                    type(daily_scope_task) is not ScheduledPaperResearch
                    or getattr(resolver, "__self__", None) is not selected_market_owner
                    or getattr(resolver, "__func__", None) is not ObservedPaperMarketData.snapshot
                    or type(selected_market_owner) is not ObservedPaperMarketData
                    or ObservedPaperMarketData.is_bound_to_runtime(
                        selected_market_owner, getattr(application, "_runtime", None),
                    ) is not True
                ):
                    raise ValueError("original daily scope view owner")
                selected_view = current_daily_scope_source_view(selected_market_owner)
                if (
                    selected_view is None
                    or selected_view.purpose != "RESEARCH_TASK"
                    or selected_view.owner is not selected_market_owner
                    or selected_view.resources is not self
                    or selected_view.application is not application
                    or selected_view.task is not daily_scope_task
                    or selected_view.spec.policy is not execution_policy
                    or selected_view.spec.schedule.daily_scope_binding_json
                    != daily_scope_task.daily_scope_binding_json
                ):
                    raise ValueError("current original daily scope view")
            resource_digest = PaperRuntimeResources.phase_selection_resources_scope_digest(
                self,
                application=application, profile_lease=profile_lease,
                execution_policy=(
                    application._spec.policy
                    if selected_view is not None else execution_policy
                ),
            )
            binding = type(owner).binding(owner, self)
            configuration = json.loads(binding["configuration_canonical_json"])
            if configuration.get("schema") not in {"AQN-PAPER-ACCOUNT-CONFIG/6", "AQN-PAPER-ACCOUNT-CONFIG/7"}:
                raise ValueError("configuration schema")
            resolver = self.snapshot_resolver
            market_owner = getattr(resolver, "__self__", None)
            if (
                type(market_owner) is not ObservedPaperMarketData
                or getattr(resolver, "__func__", None) is not ObservedPaperMarketData.snapshot
                or ObservedPaperMarketData.is_bound_to_runtime(
                    market_owner, getattr(application, "_runtime", None),
                ) is not True
            ):
                raise ValueError("original market data owner")
            raw_symbols = getattr(market_owner, "symbols", None)
            if type(raw_symbols) is not tuple:
                raise ValueError("exact original universe")
            symbols = raw_symbols
            configured_symbols = tuple(configuration.get("symbols", ()))
            if (
                not symbols or len(symbols) > 10_000
                or len(set(symbols)) != len(symbols)
                or any(
                    type(symbol) is not str
                    or _ALL_MARKET_SYMBOL.fullmatch(symbol) is None
                    for symbol in symbols
                )
                or (configured_symbols and configured_symbols != symbols)
            ):
                raise ValueError("complete configured universe")
            mode = configuration.get("universe_mode")
            if mode is None and not any(
                field in configuration
                for field in ("universe_mode", "research_mode", "catalog_binding")
            ):
                # Legacy Config/6 persisted an explicit symbol list without
                # the later ALL_MARKET catalog fields. Keep that exact list
                # owner-bound as SELF_SELECTED; never infer a wider universe.
                mode = "SELF_SELECTED"
            catalog_digest = None
            normalized = None
            if mode == "ALL_MARKET":
                scope_owner = self.research_scope_resolver
                if (
                    type(scope_owner) is not _AllMarketResearchScopeResolver
                    or tuple(scope_owner._symbols) != symbols
                ):
                    raise ValueError("ALL_MARKET scope owner")
                normalized = catalog_binding_from_configuration(
                    mode, configuration.get("research_mode"),
                    configuration.get("catalog_binding"), symbols,
                ).body()
                if digest(normalized) != digest(dict(scope_owner._catalog_binding)):
                    raise ValueError("ALL_MARKET catalog binding")
                catalog_digest = normalized.get("catalog_digest")
            elif mode != "SELF_SELECTED":
                raise ValueError("universe mode")
            research_read_binding = None
            if selected_view is not None:
                read_context = selected_view.research_read_context
                selected_symbols = selected_view.read_symbols
                if (
                    type(selected_symbols) is not tuple
                    or not selected_symbols
                    or len(selected_symbols) > 100_000
                    or len(set(selected_symbols)) != len(selected_symbols)
                    or any(
                        type(symbol) is not str
                        or _ALL_MARKET_SYMBOL.fullmatch(symbol) is None
                        for symbol in selected_symbols
                    )
                ):
                    raise ValueError("complete selected DATA read set")
                if (read_context is None
                        or read_context.task_key != daily_scope_task.task_key
                        or read_context.read_symbols != tuple(sorted(selected_symbols))
                        or read_context.business_symbols != selected_view.spec.symbols):
                    raise ValueError("daily research read context")
                # The business BUY universe remains on spec.symbols. Only the
                # task-local acquisition/model DATA read set includes held and
                # live-order identities, pinned to the original book and head.
                symbols = tuple(sorted(selected_symbols))
                ObservedPaperMarketData._qualification_scope_symbols(
                    market_owner, symbols,
                )
                research_read_binding = read_context.binding()
                # The task view has no verified future ALL_MARKET catalog
                # evidence. Preserve root identity in the root fields above
                # and never turn its initial catalog hash into source proof.
                # Keep the mode normalized from the original configuration,
                # including legacy None -> SELF_SELECTED; membership data
                # cannot change the configured business mode.
                catalog_digest = None
                normalized = None
            if selected_view is None:
                scope_digest = digest({
                    "schema": "AQN-PAPER-MODEL-QUALIFICATION-SCOPE/1",
                    "configuration_digest": configuration["digest"],
                    "resource_binding_digest": resource_digest,
                    "universe_mode": mode,
                    "research_mode": configuration.get("research_mode"),
                    "catalog_binding": normalized,
                    "symbols": list(symbols),
                })
            else:
                scope_digest = digest({
                    "schema": "AQN-PAPER-MODEL-QUALIFICATION-DAILY-SCOPE/1",
                    "configuration_digest": configuration["digest"],
                    "resource_binding_digest": resource_digest,
                    "task_key": daily_scope_task.task_key,
                    "policy": selected_view.spec.policy.manifest(),
                    "calendar_id": selected_view.spec.calendar_id,
                    "calendar_days": list(selected_view.spec.calendar_days),
                    "daily_scope_binding_json": daily_scope_task.daily_scope_binding_json,
                    "research_read_context": research_read_binding,
                    "symbols": list(symbols),
                })
            selector = hashlib.sha256(
                (configuration["digest"] + scope_digest).encode("ascii")
            ).digest()
            probe_symbol = symbols[int.from_bytes(selector[:8], "big") % len(symbols)]
            # The source request is intentionally one bounded member even
            # when the owner-bound catalog contains up to 10,000.
            # Reuse the original per-request validator at the actual request
            # boundary rather than applying its <=8 dispatch limit to the
            # static full-universe binding above.
            if selected_view is None:
                active_view = current_daily_scope_source_view(market_owner)
                if active_view is None:
                    validated_probe = ObservedPaperMarketData._validate_scoped_symbols(
                        market_owner, (probe_symbol,),
                    )
                else:
                    # An explicit root branch inside a selected view must not
                    # inherit the future-only membership filter. Root membership
                    # was already checked against the exact saved universe; use
                    # the original complete-universe validator for this one item.
                    validated_probe = market_owner._qualification_scope_symbols(
                        (probe_symbol,),
                    )
            else:
                validated_probe = ObservedPaperMarketData._validate_scoped_symbols(
                    market_owner, (probe_symbol,),
                )
            if tuple(validated_probe) != (probe_symbol,):
                raise ValueError("probe symbol authorization")
            return ModelQualificationProbeScope(
                configuration_digest=configuration["digest"],
                resource_binding_digest=resource_digest,
                qualified_scope_digest=scope_digest,
                universe_mode=mode, symbols=symbols,
                probe_symbol=probe_symbol, catalog_digest=catalog_digest,
                _token=_MODEL_QUALIFICATION_SCOPE_TOKEN,
            )
        except PaperRuntimeResourceError:
            raise
        except Exception as exc:
            code = getattr(exc, "code", None)
            raise PaperRuntimeResourceError(
                code if code in {
                    "PAPER_PHASE_SELECTION_RESOURCES_SCOPE_INVALID",
                    "PAPER_RUNTIME_QUALIFICATION_OWNER_MISMATCH",
                } else "PAPER_CONFIG6_PIT_SOURCE_SCOPE_NOT_QUALIFIED",
            ) from None
    def inspect_all_market_source_rights(
        self, *, application, profile_lease, execution_policy,
        issue_rights: bool = False,
    ) -> AllMarketRuntimeScopeStatus:
        """Revalidate the existing ALL_MARKET source-use owner without transport."""
        scope_owner = self.research_scope_resolver
        if type(scope_owner) is not _AllMarketResearchScopeResolver:
            return AllMarketRuntimeScopeStatus(
                "NOT_APPLICABLE", "PAPER_CONFIG6_ALL_MARKET_SCOPE_NOT_APPLICABLE",
                "", "", "", "NOT_QUALIFIED",
            )
        try:
            binding = PaperRuntimeResources.runtime_qualification_binding(self)
            configuration = json.loads(binding["configuration_canonical_json"])
            if configuration.get("universe_mode") != "ALL_MARKET":
                raise ValueError("scope mode mismatch")
            resources_scope_digest = PaperRuntimeResources.phase_selection_resources_scope_digest(
                self,
                application=application, profile_lease=profile_lease,
                execution_policy=execution_policy,
            )
            return _AllMarketResearchScopeResolver.inspect_runtime_scope(
                scope_owner,
                catalog_binding=configuration["catalog_binding"],
                configuration_digest=configuration["digest"],
                resources_scope_digest=resources_scope_digest,
                resources=self, application=application,
                profile_lease=profile_lease, execution_policy=execution_policy,
                issue_rights=issue_rights,
            )
        except Exception:
            return AllMarketRuntimeScopeStatus(
                "NOT_READY", "PAPER_CONFIG6_ALL_MARKET_SOURCE_RIGHTS_NOT_READY",
                "", "", "", "NOT_QUALIFIED",
            )
    def inspect_runtime_qualification(self, *, profile_lease, execution_policy):
        """Read original local owners; never probe, publish or infer readiness."""
        return self._issued_runtime_qualification_owner().inspect(
            resources=self, profile_lease=profile_lease, execution_policy=execution_policy,
        )

    def inspect_historical_replay_qualification(
        self, *, application, profile_lease, execution_policy,
    ):
        """Inspect the original replay lifecycle without source/model/snapshot I/O."""
        from aq_next.paper_replay_qualification import ReplayQualificationReport

        try:
            report = self._issued_runtime_qualification_owner().inspect_historical_replay_qualification(
                resources=self, application=application,
                profile_lease=profile_lease, execution_policy=execution_policy,
            )
            if type(report) is not ReplayQualificationReport:
                raise PaperRuntimeResourceError("PAPER_REPLAY_QUALIFICATION_REPORT_INVALID")
            return report
        except PaperRuntimeResourceError as exc:
            return ReplayQualificationReport("NOT_READY", (exc.code,))
        except Exception:
            return ReplayQualificationReport(
                "NOT_READY", ("PAPER_REPLAY_OWNER_BINDING_INVALID",),
            )

    def inspect_preset_qualification(
        self, *, application, profile_lease, execution_policy, preset_record,
    ):
        """Reinspect an executable preset through this exact original owner."""
        from aq_next.paper_runtime_qualification import (
            PaperPresetQualificationReport,
            PaperRuntimeQualificationError,
        )

        try:
            report = self._issued_runtime_qualification_owner().inspect_preset(
                resources=self, application=application, profile_lease=profile_lease,
                execution_policy=execution_policy, preset_record=preset_record,
            )
            if type(report) is not PaperPresetQualificationReport:
                raise PaperRuntimeQualificationError("PAPER_PRESET_QUALIFICATION_REPORT_INVALID")
            return report
        except PaperRuntimeQualificationError as exc:
            failure = PaperRuntimeResourceError(exc.code)
            failure.report = exc.report
            raise failure from None

    def qualify_runtime(self, *, profile_lease, execution_policy):
        """Explicit qualification publication; every owner proof is mandatory."""
        from aq_next.paper_runtime_qualification import PaperRuntimeQualificationError

        try:
            return self._issued_runtime_qualification_owner().publish(
                resources=self, profile_lease=profile_lease, execution_policy=execution_policy,
            )
        except PaperRuntimeQualificationError as exc:
            failure = PaperRuntimeResourceError(exc.code)
            failure.report = exc.report
            raise failure from None

    def revalidate_runtime_qualification(self, capability, *, profile_lease, execution_policy):
        """Local bounded revalidation for RESUME/new-order final admission."""
        from aq_next.paper_runtime_qualification import PaperRuntimeQualificationError

        try:
            return self._issued_runtime_qualification_owner().revalidate(
                capability, resources=self, profile_lease=profile_lease,
                execution_policy=execution_policy,
            )
        except PaperRuntimeQualificationError as exc:
            failure = PaperRuntimeResourceError(exc.code)
            failure.report = exc.report
            raise failure from None

    def execution_consumers_binding(self, *, application, profile_lease, execution_policy):
        """Read the original local consumer identities; this grants no readiness."""
        from aq_next.paper_runtime_qualification import PaperRuntimeQualificationError

        owner = PaperRuntimeResources._issued_runtime_qualification_owner(self)
        try:
            return type(owner).execution_consumers_binding(
                owner, resources=self, application=application,
                profile_lease=profile_lease, execution_policy=execution_policy,
            )
        except PaperRuntimeQualificationError as exc:
            raise PaperRuntimeResourceError(exc.code) from None

    def qualified_execution_consumers(
        self, capability, *, application, profile_lease, execution_policy,
    ):
        """Resolve execution wiring from the same currently qualified owner."""
        from aq_next.paper_runtime_qualification import PaperRuntimeQualificationError

        owner = PaperRuntimeResources._issued_runtime_qualification_owner(self)
        try:
            return type(owner).qualified_execution_consumers(
                owner, capability, resources=self, application=application,
                profile_lease=profile_lease, execution_policy=execution_policy,
            )
        except PaperRuntimeQualificationError as exc:
            raise PaperRuntimeResourceError(exc.code) from None

    def bind_qualification_application(self, application) -> None:
        """Bind the private probe owner to this exact opened Paper host."""
        from aq_next.paper_runtime_qualification import PaperRuntimeQualificationError

        try:
            self._issued_runtime_qualification_owner().bind_qualification_application(application)
        except PaperRuntimeQualificationError as exc:
            raise PaperRuntimeResourceError(exc.code) from None

    def inspect_personal_research_admission(
        self, *, application, profile_lease, execution_policy,
    ):
        """Read task-purpose prerequisites without issuing source/execution use."""
        return self._issued_runtime_qualification_owner().inspect_personal_research_admission(
            resources=self, application=application, profile_lease=profile_lease,
            execution_policy=execution_policy,
        )

    def prepare_paused_market_only_sources(self, *, application, profile_lease, assert_current):
        owner = self._issued_runtime_qualification_owner()
        owner.assert_resources(self)
        return owner._inference_qualification.prepare_paused_market_only_sources(
            resources=self, application=application, profile_lease=profile_lease, assert_current=assert_current,
        )

    def prepare_personal_research_sources(
        self, *, application, profile_lease, execution_policy, assert_current, assert_wait_current,
        instrument_ids, request_id, clock, news_preparation=None,
    ):
        return self._issued_runtime_qualification_owner().prepare_personal_research_sources(
            resources=self, application=application, profile_lease=profile_lease,
            execution_policy=execution_policy, assert_current=assert_current,
            assert_wait_current=assert_wait_current, instrument_ids=instrument_ids,
            request_id=request_id, clock=clock,
            deadline_monotonic=time.monotonic() + _PERSONAL_SOURCE_PREPARATION_SECONDS,
            news_preparation=news_preparation,
        )

    def _personal_news_preparation_context(
        self, *, application, profile_lease, instrument_ids, request_id, clock,
        assert_current, assert_wait_current,
    ):
        """Short original-owner checks; no acquisition or long-held Lease."""
        from aq_next.data.cninfo_disclosure_adapter import CNInfoPublicNoticeService
        from aq_next.persistence.profile_cut_authority import assert_profile_transfer_execution_allowed

        if (type(request_id) is not str or re.fullmatch(r"[A-Za-z0-9_-]{1,160}", request_id) is None
                or type(clock) is not ClockReading or not callable(assert_current)
                or not callable(assert_wait_current)):
            raise PaperRuntimeResourceError("PERSONAL_NEWS_PREPARATION_INVALID")
        original = None

        def current():
            nonlocal original
            assert_current()
            # A fresh NTP sample can sit a fraction of a second behind the
            # prior reading. Qualification already treats that as transient.
            # Aborting the in-flight page read (daily93) discarded a closed
            # pagination. Retry only this code, twice, under one second.
            for _attempt in range(3):
                try:
                    return _current_once()
                except PaperRuntimeResourceError as exc:
                    if exc.code != "PAPER_TRUSTED_CLOCK_REALIGNING" or _attempt == 2:
                        raise
                    time.sleep(0.3)

        def _current_once():
            nonlocal original
            with profile_lease.operation():
                assert_profile_transfer_execution_allowed(profile_lease=profile_lease)
                with application._lock:
                    runtime, market = self._assert_analysis_snapshot_host(
                        application=application, profile_lease=profile_lease, instrument_ids=instrument_ids,
                    )
                    registry, service = self.equity_disclosure_registry, self.cninfo_public_notices
                    if (type(registry) is not EquityDisclosureProviderRegistry
                            or type(service) is not CNInfoPublicNoticeService
                            or service._profile_lease is not profile_lease
                            or service._archive._snapshot_store is not self.snapshot_store
                            or self.trusted_clock_ready is not True):
                        raise PaperRuntimeResourceError("PERSONAL_NEWS_PREPARATION_CONTEXT_CHANGED")
                    owner = registry._current_personal_observation_owner()
                    if owner._resources is not self or owner._service is not service:
                        raise PaperRuntimeResourceError("PERSONAL_NEWS_PREPARATION_CONTEXT_CHANGED")
                    now = self.ledger_clock()
                    if (type(now) is not ClockReading or clock.origin != now.origin
                            or clock.lower > now.lower or clock.upper > now.upper
                            or (now.upper - clock.lower).total_seconds() > 86400):
                        raise PaperRuntimeResourceError("PERSONAL_NEWS_CLOCK_INVALID")
                    binding = (runtime, market, registry, service, owner, self.ledger_clock)
                    if original is not None and any(a is not b for a, b in zip(binding, original)):
                        raise PaperRuntimeResourceError("PERSONAL_NEWS_PREPARATION_CONTEXT_CHANGED")
                    original = binding
            assert_current()

        current()

        def wait_current():
            assert_wait_current()
            current()

        return original[4], original[3], current, wait_current

    def _prepare_personal_news_observation(
        self, *, application, profile_lease, instrument_ids, request_id, clock,
        assert_current, assert_wait_current, deadline_monotonic,
    ):
        """One selected security and one document batch within this refresh."""
        from aq_next.data.analysis_snapshot_acquisition import public_error_code
        from aq_next.data.cninfo_public_documents import select_notice_rows
        from aq_next.data.equity_disclosures import DisclosureCoverageError

        owner, service, current, wait_current = self._personal_news_preparation_context(
            application=application, profile_lease=profile_lease, instrument_ids=instrument_ids,
            request_id=request_id, clock=clock, assert_current=assert_current,
            assert_wait_current=assert_wait_current,
        )
        if type(deadline_monotonic) not in (int, float) or not math.isfinite(deadline_monotonic):
            raise PaperRuntimeResourceError("PERSONAL_NEWS_PREPARATION_INVALID")
        deadline = min(deadline_monotonic, time.monotonic() + 300.0)
        report = {
            "request_id": request_id, "requested_instrument_ids": list(instrument_ids),
            "prepared": [], "unprepared_instrument_ids": list(instrument_ids), "reason_code": None,
        }
        instrument = instrument_ids[0]
        if not instrument.startswith(("CN.SH.", "CN.SZ.")):
            report["reason_code"] = "CNINFO_SCOPE_UNSUPPORTED"
            return report
        if time.monotonic() >= deadline:
            report["reason_code"] = "PERSONAL_NEWS_PREPARATION_DEADLINE_EXCEEDED"
            return report
        end = clock.lower
        # The public CNINFO observation is stamped with the unverified local
        # system clock (clock_basis=LOCAL_SYSTEM_CLOCK_UNVERIFIED) and the
        # source refuses a window that ends after its own now. A trusted clock
        # reading can lead the local clock by a fraction of a second, so bound
        # the query by the same clock the observation is stamped with; the
        # ledger keeps the trusted reading for every execution decision.
        now = datetime.now(timezone.utc)
        if now < end:
            end = now
        window = ((end - timedelta(days=30)).isoformat(), end.isoformat())
        try:
            wait_current()
            notice = service.query_notices(
                {"instrument_id": instrument, "start_at": window[0], "end_at": window[1]},
                assert_current=current, assert_wait_current=wait_current, deadline_monotonic=deadline,
            )
            # Bind returned original metadata immediately, so a subsequent
            # document limit/failure can still preserve its exact checkpoint.
            prepared = owner.bind_prepared_observation(
                instrument_id=instrument, notice_receipt_ref=notice["receipt_ref"], requested_window=window,
            )
            report["prepared"] = [prepared]
            report["unprepared_instrument_ids"] = list(instrument_ids[1:])
            current()
            document_ids = []
            for row in notice["records"]:
                try:
                    select_notice_rows(notice, [row["document_id"]])
                except DisclosureCoverageError:
                    continue
                document_ids.append(row["document_id"])
                if len(document_ids) == 4:
                    break
            if time.monotonic() >= deadline:
                report["reason_code"] = "PERSONAL_NEWS_PREPARATION_DEADLINE_EXCEEDED"
                return report
            if document_ids:
                try:
                    wait_current()
                    documents = service.query_documents(
                        {"notice_receipt_ref": notice["receipt_ref"], "document_ids": document_ids},
                        assert_current=current, assert_wait_current=wait_current,
                        deadline_monotonic=min(deadline, time.monotonic() + 180.0),
                    )
                    prepared = owner.bind_prepared_observation(
                        instrument_id=instrument, notice_receipt_ref=notice["receipt_ref"],
                        document_receipt_refs=(documents["document_receipt_ref"],), requested_window=window,
                    )
                    report["prepared"] = [prepared]
                except DisclosureCoverageError as exc:
                    current()  # A changed control/policy is never supplier insufficiency.
                    report["reason_code"] = public_error_code(exc, "PERSONAL_NEWS_DOCUMENT_UNAVAILABLE")
            current()
            if time.monotonic() >= deadline:
                report["reason_code"] = "PERSONAL_NEWS_PREPARATION_DEADLINE_EXCEEDED"
            elif report["reason_code"] is None:
                value = owner._current_observation(instrument, self.ledger_clock().lower.isoformat())
                report["reason_code"] = owner.resolution_error_code(value)
            current()
            return report
        except Exception as exc:
            # Preserve already returned/bound original refs on the existing
            # source-refresh error report; this is not an execution capability.
            if report["prepared"]:
                exc.report = {"news_preparation": report}
            raise

    def restore_personal_news_preparation(
        self, *, application, profile_lease, instrument_ids, request_id, clock,
        news_preparation, assert_current, assert_wait_current,
    ):
        """Reopen only the original checkpoint's bounded refs in this profile."""
        owner, service, current, _wait_current = self._personal_news_preparation_context(
            application=application, profile_lease=profile_lease, instrument_ids=instrument_ids,
            request_id=request_id, clock=clock, assert_current=assert_current,
            assert_wait_current=assert_wait_current,
        )
        outer_keys = {"request_id", "requested_instrument_ids", "prepared", "unprepared_instrument_ids", "reason_code"}
        if (type(news_preparation) is not dict or set(news_preparation) != outer_keys
                or news_preparation["request_id"] != request_id
                or news_preparation["requested_instrument_ids"] != list(instrument_ids)
                or type(news_preparation["prepared"]) is not list or len(news_preparation["prepared"]) > 1
                or news_preparation["reason_code"] is not None and (
                    type(news_preparation["reason_code"]) is not str
                    or re.fullmatch(r"[A-Z][A-Z0-9_]{0,127}", news_preparation["reason_code"]) is None)):
            raise PaperRuntimeResourceError("PERSONAL_NEWS_PREPARATION_INVALID")
        entries = news_preparation["prepared"]
        if news_preparation["unprepared_instrument_ids"] != list(instrument_ids[1:] if entries else instrument_ids):
            raise PaperRuntimeResourceError("PERSONAL_NEWS_PREPARATION_INVALID")
        if not entries:
            current()
            return {"request_id": request_id, "requested_instrument_ids": list(instrument_ids),
                    "prepared": [], "unprepared_instrument_ids": list(instrument_ids),
                    "reason_code": "PERSONAL_NEWS_OBSERVATION_MISSING"}
        prior = entries[0]
        keys = {"schema_id", "instrument_id", "notice_receipt_ref", "document_receipt_refs", "requested_window",
                "account_id", "configuration_digest", "source_generation", "source_revision"}
        if (type(prior) is not dict or set(prior) != keys
                or prior["schema_id"] != "AQN-CNINFO-PERSONAL-PREPARATION/1"
                or prior["instrument_id"] != instrument_ids[0]
                or prior["account_id"] != owner.account_id or prior["configuration_digest"] != owner.configuration_digest
                or prior["source_revision"] != owner.source_revision
                or type(prior["source_generation"]) is not int or not 1 <= prior["source_generation"] <= 2**63 - 1
                or type(prior["document_receipt_refs"]) is not list or len(prior["document_receipt_refs"]) > 1
                or type(prior["requested_window"]) is not list or len(prior["requested_window"]) != 2
                or any(type(value) is not str or len(value) > 128 for value in prior["requested_window"])
                or any(type(ref) is not str or re.fullmatch(r"disclosure-evidence:sha256:[0-9a-f]{64}", ref) is None
                       for ref in [prior["notice_receipt_ref"], *prior["document_receipt_refs"]])):
            raise PaperRuntimeResourceError("PERSONAL_NEWS_PREPARATION_INVALID")
        # This automatic path had one <=4-document batch. Do not let a cold
        # checkpoint silently aggregate separately acquired batches or budgets.
        for reference in prior["document_receipt_refs"]:
            body = service.read_documents({"document_receipt_ref": reference})
            if body["notice_receipt_ref"] != prior["notice_receipt_ref"] or body["requested_document_count"] > 4:
                raise PaperRuntimeResourceError("PERSONAL_NEWS_PREPARATION_INVALID")
        current()
        prepared = owner.bind_prepared_observation(
            instrument_id=prior["instrument_id"], notice_receipt_ref=prior["notice_receipt_ref"],
            document_receipt_refs=tuple(prior["document_receipt_refs"]),
            requested_window=tuple(prior["requested_window"]),
        )
        value = owner._current_observation(instrument_ids[0], self.ledger_clock().lower.isoformat())
        current()
        return {"request_id": request_id, "requested_instrument_ids": list(instrument_ids),
                "prepared": [prepared], "unprepared_instrument_ids": list(instrument_ids[1:]),
                "reason_code": owner.resolution_error_code(value)}

    def _personal_news_snapshot_cutoff(self, *, application, profile_lease, instrument_ids):
        """Read actual observation completion times, never retime a snapshot."""
        policy = self.personal_research_policy_assert_current
        if policy is None or policy() is None:
            return None, None
        registry = self.equity_disclosure_registry
        owner = registry._current_personal_observation_owner()
        prepared = owner._prepared_observation
        if prepared is None or prepared[0] not in instrument_ids:
            return None, None
        with profile_lease.operation():
            with application._lock:
                self._assert_analysis_snapshot_host(
                    application=application, profile_lease=profile_lease, instrument_ids=instrument_ids,
                )
            owner.assert_current()
            notice = self.cninfo_public_notices.read_notices({"receipt_ref": prepared[1]})
            instants = [datetime.fromisoformat(notice["observed_at"])]
            for reference in prepared[2]:
                body = self.cninfo_public_notices.read_documents({"document_receipt_ref": reference})
                if body["notice_receipt_ref"] != prepared[1]:
                    raise PaperRuntimeResourceError("PERSONAL_NEWS_PREPARATION_CONTEXT_CHANGED")
                instants.append(datetime.fromisoformat(body["completed_at"]))
            owner.assert_current()
            if owner._prepared_observation is not prepared:
                raise PaperRuntimeResourceError("PERSONAL_NEWS_PREPARATION_CONTEXT_CHANGED")
        return max(instants), (owner, prepared)

    def _prepare_personal_listing_observation(
        self, *, application, profile_lease, assert_current, assert_wait_current,
    ):
        """Warm the exact Bootstrap-issued official directory, once while cold."""
        from aq_next.data.eastmoney_listing_dates import ListingDateError
        from aq_next.data.four_board_directory import FourBoardDirectoryProvider
        from aq_next.data.official_bse_directory import OfficialBseDirectoryProvider
        from aq_next.data.official_listing_dates import OfficialListingDateProvider
        from aq_next.data.paper_market_data import ObservedPaperMarketData

        assert_current()
        market = getattr(self.snapshot_resolver, "__self__", None)
        listing = getattr(market, "_daily_listing_provider", None)
        if type(market) is not ObservedPaperMarketData or type(listing) is not OfficialListingDateProvider:
            return {"status": "WAITING", "reason_code": "PAPER_DAILY_LISTING_WAITING_OBSERVATION"}
        issued = market._daily_listing_provider_issued
        binding = listing.binding_snapshot()
        if (type(issued) is not tuple or issued != (listing, binding)
                or listing._lease is not profile_lease):
            raise PaperRuntimeResourceError("PAPER_DAILY_LISTING_OWNER_INVALID")
        directory = listing._directory_provider
        configuration = json.loads(self._issued_runtime_qualification_owner()._configuration_json)
        if (type(directory) is not FourBoardDirectoryProvider
                or type(directory._bse_provider) is not OfficialBseDirectoryProvider
                or directory._settings._profile_lease is not profile_lease
                or directory._minimum_listing_calendar_months != configuration["minimum_listing_calendar_months"]):
            raise PaperRuntimeResourceError("PAPER_DAILY_LISTING_OWNER_INVALID")
        try:
            observation = listing.evidence_binding()
            fetched = False
        except ListingDateError as exc:
            if exc.code != "PAPER_DAILY_LISTING_WAITING_OBSERVATION":
                raise
            # The original providers own their request deadlines and pagination.
            # No fallback source, synthetic listing date or configuration row is
            # introduced. The App's existing refresh checkpoint owns retries.
            assert_wait_current()
            assert_current()
            FourBoardDirectoryProvider.fetch_directory(directory)
            assert_wait_current()
            assert_current()
            if listing.binding_snapshot() != binding:
                raise PaperRuntimeResourceError("PAPER_DAILY_LISTING_BINDING_CHANGED")
            observation = listing.evidence_binding()
            fetched = True
        return {"status": "OBSERVED", "fetched": fetched, **observation}

    def personal_research_task_context(
        self, *, application, profile_lease, execution_policy, task, snapshot,
        evidence, evidence_refs, requested_instrument_ids, model_input_selections,
    ):
        """Issue one task's local input permit without granting Paper execution."""
        return self._issued_runtime_qualification_owner().personal_research_task_context(
            resources=self, application=application, profile_lease=profile_lease,
            execution_policy=execution_policy, task=task, snapshot=snapshot,
            evidence=evidence, evidence_refs=evidence_refs,
            requested_instrument_ids=requested_instrument_ids, model_input_selections=model_input_selections,
        )

    def personal_completed_task_execution_context(
        self, *, application, profile_lease, execution_policy, scheduled_task, result, snapshot,
    ):
        return self._issued_runtime_qualification_owner().personal_completed_task_execution_context(
            resources=self, application=application, profile_lease=profile_lease,
            execution_policy=execution_policy, scheduled_task=scheduled_task, result=result, snapshot=snapshot,
        )

    def current_personal_task_execution_capability(self, *, application):
        return self._issued_runtime_qualification_owner().current_personal_task_execution_capability(
            resources=self, application=application,
        )

    def revalidate_personal_task_execution(
        self, capability, *, application, profile_lease, execution_policy, task_id=None, intent=None,
    ):
        return self._issued_runtime_qualification_owner().revalidate_personal_task_execution(
            capability, resources=self, application=application, profile_lease=profile_lease,
            execution_policy=execution_policy, task_id=task_id, intent=intent,
        )

    def qualify_model_inference(
        self, *, application, profile_lease, execution_policy, command_key: str,
    ):
        """Run only the owner-issued Config/6 five-role qualification seam."""
        from aq_next.paper_runtime_qualification import PaperRuntimeQualificationError

        try:
            return self._issued_runtime_qualification_owner().qualify_model_inference(
                resources=self, application=application, profile_lease=profile_lease,
                execution_policy=execution_policy, command_key=command_key,
            )
        except PaperRuntimeQualificationError as exc:
            failure = PaperRuntimeResourceError(exc.code)
            failure.report = exc.report
            raise failure from None

    def _assert_research_observation_host(
        self, *, application, profile_lease, require_quiescent: bool = True,
    ):
        from aq_next.paper_application import ApplicationRuntime, PaperApplication
        from aq_next.persistence.ledger import canonical
        from aq_next.persistence.profile_lease import ProfileLease
        from aq_next.research.team_binding import MODEL_ROLE_IDS
        from aq_next.research.team_factory import PaperTeamRunnerFactory
        from aq_next.research.team_records import TeamRecordStore

        if (
            type(application) is not PaperApplication
            or type(profile_lease) is not ProfileLease
        ):
            raise PaperRuntimeResourceError("PAPER_RESEARCH_OBSERVATION_BINDING_INVALID")
        if (
            getattr(application, "_closed", True)
            or getattr(application, "_closing", True)
            or getattr(application, "_spec", None) is None
            or application._spec.account_configuration_schema != "AQN-PAPER-ACCOUNT-CONFIG/6"
            or getattr(application, "_profile_lease", None) is not profile_lease
            or getattr(application, "_runtime_qualification_resources", None) is not self
            or type(getattr(application, "_runtime", None)) is not ApplicationRuntime
            or self._static_config6_open is not True
        ):
            raise PaperRuntimeResourceError("PAPER_RESEARCH_OBSERVATION_BINDING_INVALID")
        runtime = application._runtime
        owner = self._issued_runtime_qualification_owner()
        try:
            binding = owner.binding(self)
            policy_digest = hashlib.sha256(
                canonical(application._spec.policy.manifest()).encode("utf-8")
            ).hexdigest()
            profile_lease.assert_owner()
            if (
                profile_lease.profile_root.resolve(strict=True) != owner._profile
                or owner._resources_ref() is not self
                or binding.get("schema") != "AQN-PAPER-ACCOUNT-CONFIG/6"
                or binding.get("account_id") != application._spec.account_id
                or binding.get("configuration_digest") != application._spec.account_configuration_digest
                or binding.get("configuration_digest") != application._account_configuration_digest
                or binding.get("execution_bundle_canonical_json") != application._spec.execution_bundle_json
                or binding.get("phase_execution_binding_canonical_json") != application._spec.phase_execution_binding_json
                or binding.get("policy_digest") != policy_digest
                or runtime._profile_dir.resolve(strict=True) != owner._profile
                or runtime._team_runner_factory is not self.research_team_runner_factory
                or runtime._team_record_store is not self.research_team_record_store
                or type(self.research_team_runner_factory) is not PaperTeamRunnerFactory
                or type(self.research_team_record_store) is not TeamRecordStore
                or type(MODEL_ROLE_IDS) is not tuple
                or len(MODEL_ROLE_IDS) != 5
                or not callable(getattr(
                    self.research_team_runner_factory, "prepare_observation_only", None,
                ))
            ):
                raise ValueError("owner binding mismatch")
        except Exception:
            raise PaperRuntimeResourceError(
                "PAPER_RESEARCH_OBSERVATION_BINDING_INVALID"
            ) from None

        active_dispatches = getattr(application, "_active_research_dispatches", None)
        pump_active = getattr(application, "_scheduler_iteration_active", None)
        if require_quiescent and (
            type(active_dispatches) is not int or active_dispatches != 0
            or getattr(application, "_research_dispatch_claimed", None) is not False
            or type(pump_active) is not int or pump_active != 0
        ):
            raise PaperRuntimeResourceError("PAPER_RESEARCH_OBSERVATION_NOT_QUIESCENT")
        return runtime

    def _assert_analysis_snapshot_host(self, *, application, profile_lease, instrument_ids):
        """Check the existing data owner under the caller's short App lock.

        This identity check grants neither acquisition entitlement nor model
        input use. The source owner must separately admit every actual request.
        """
        from aq_next.data.paper_market_data import canonical_instrument_identity
        from aq_next.paper_application import ApplicationRuntime, PaperApplication
        from aq_next.persistence.ledger import canonical

        # Acquisition can precede MODEL configuration. Keep the original
        # account/resource binding without borrowing the model dispatcher gate.
        if (
            type(application) is not PaperApplication
            or type(profile_lease) is not ProfileLease
            or getattr(application, "_closed", True)
            or getattr(application, "_closing", True)
            or getattr(application, "_spec", None) is None
            or application._spec.account_configuration_schema not in {"AQN-PAPER-ACCOUNT-CONFIG/6", "AQN-PAPER-ACCOUNT-CONFIG/7"}
            or getattr(application, "_profile_lease", None) is not profile_lease
            or getattr(application, "_runtime_qualification_resources", None) is not self
            or type(getattr(application, "_runtime", None)) is not ApplicationRuntime
            or (application._spec.account_configuration_schema == "AQN-PAPER-ACCOUNT-CONFIG/6"
                and self._static_config6_open is not True)
            or (application._spec.account_configuration_schema == "AQN-PAPER-ACCOUNT-CONFIG/7"
                and self._static_config7_open is not True)
        ):
            raise PaperRuntimeResourceError("PAPER_ANALYSIS_SNAPSHOT_BINDING_INVALID")
        runtime = application._runtime
        owner = self._issued_runtime_qualification_owner()
        try:
            binding = owner.binding(self)
            if application._spec.account_configuration_schema == "AQN-PAPER-ACCOUNT-CONFIG/7":
                from aq_next.paper_daily_execution_bundle import build_daily_execution_bundle

                expected_bundle = canonical(build_daily_execution_bundle(application._spec.policy))
            else:
                expected_bundle = application._spec.execution_bundle_json
            policy_digest = hashlib.sha256(
                canonical(application._spec.policy.manifest()).encode("utf-8")
            ).hexdigest()
            profile_lease.assert_owner()
            if (
                profile_lease.profile_root.resolve(strict=True) != owner._profile
                or owner._resources_ref() is not self
                or binding.get("schema") != application._spec.account_configuration_schema
                or binding.get("account_id") != application._spec.account_id
                or binding.get("configuration_digest") != application._spec.account_configuration_digest
                or binding.get("configuration_digest") != application._account_configuration_digest
                or binding.get("execution_bundle_canonical_json") != expected_bundle
                or binding.get("phase_execution_binding_canonical_json") != application._spec.phase_execution_binding_json
                or binding.get("policy_digest") != policy_digest
                or runtime._profile_dir.resolve(strict=True) != owner._profile
            ):
                raise ValueError("source host binding mismatch")
        except Exception:
            raise PaperRuntimeResourceError("PAPER_ANALYSIS_SNAPSHOT_BINDING_INVALID") from None
        resolver = self.snapshot_resolver
        market_owner = getattr(resolver, "__self__", None)
        if (
            type(market_owner) is not ObservedPaperMarketData
            or getattr(resolver, "__func__", None) is not ObservedPaperMarketData.snapshot
            or not ObservedPaperMarketData.is_bound_to_runtime(market_owner, runtime)
            or type(self.snapshot_store) is not SnapshotStore
            or self.snapshot_store._profile_lease is not profile_lease
        ):
            raise PaperRuntimeResourceError("PAPER_ANALYSIS_SNAPSHOT_OWNER_INVALID")
        if (
            type(instrument_ids) is not tuple or not 1 <= len(instrument_ids) <= 8
            or any(type(item) is not str or re.fullmatch(r"CN\.(SH|SZ|BJ)\.[0-9]{6}", item) is None
                   for item in instrument_ids)
            or len(set(instrument_ids)) != len(instrument_ids)
        ):
            raise PaperRuntimeResourceError("PAPER_ANALYSIS_SNAPSHOT_SCOPE_INVALID")
        try:
            scope = {canonical_instrument_identity(symbol) for symbol in market_owner.symbols}
            if not set(instrument_ids).issubset(scope):
                raise ValueError("outside original owner scope")
        except Exception:
            raise PaperRuntimeResourceError("PAPER_ANALYSIS_SNAPSHOT_SCOPE_INVALID") from None
        return runtime, market_owner

    def pending_ifind_discovery_instruments(self, *, profile_lease, account_id,
                                            configuration_digest):
        """Return same-owner in-memory continuation hints without disk or I/O."""
        if (type(profile_lease) is not ProfileLease or type(account_id) is not str
                or not account_id or type(configuration_digest) is not str
                or re.fullmatch(r"[0-9a-f]{64}", configuration_digest) is None):
            return ()
        try:
            lifecycle = profile_lease.observe_lifecycle()
            if lifecycle.state != "ACTIVE" or not self._ifind_discovery_lock.acquire(blocking=False):
                return ()
            try:
                now = time.monotonic()
                result = []
                for (scope, symbol), item in self._ifind_discoveries.items():
                    if (scope != (account_id, configuration_digest)
                            or item.get("lease") is not profile_lease
                            or item.get("lifecycle") is not lifecycle
                            or type(item.get("expires")) not in (int, float)
                            or item["expires"] <= now or type(symbol) is not str
                            or re.fullmatch(r"[0-9]{6}\.BJ", symbol) is None):
                        continue
                    result.append("CN.BJ." + symbol[:6])
                return tuple(result[:8])
            finally:
                self._ifind_discovery_lock.release()
        except (AttributeError, TypeError, ValueError, ProfileLeaseError):
            return ()

    def _cancel_saved_ifind_discoveries(self):
        """Release this resource owner's unfinished local directory scans."""
        from aq_next.data.configured_history import close_saved_ifind_security_discovery

        with self._ifind_discovery_lock:
            self._ifind_discovery_generation += 1
            pending = tuple(self._ifind_discoveries.items())
            self._ifind_discoveries.clear()
        failed = []
        for key, item in pending:
            try:
                outcome = close_saved_ifind_security_discovery(
                    profile_lease=item["lease"], cursor=item["cursor"],
                )
                if type(outcome) is not dict or outcome.get("pending") != 0:
                    failed.append((key, item))
            except Exception:
                failed.append((key, item))
        if failed:
            with self._ifind_discovery_lock:
                for key, item in failed:
                    self._ifind_discoveries.setdefault(key, item)
            raise PaperRuntimeResourceError("IFIND_SAVED_SECURITY_DISCOVERY_CLOSE_FAILED")

    def _next_saved_ifind_query(self, *, symbol, profile_lease, lifecycle, scope,
                                source_revision, cutoff, assert_current):
        """Advance one bounded local page; retain only opaque cursors in memory."""
        from aq_next.data.configured_history import (
            close_saved_ifind_security_discovery, read_saved_ifind_security_query,
        )

        key = (scope, symbol)
        stale = []
        with self._ifind_discovery_lock:
            generation = self._ifind_discovery_generation
            now = time.monotonic()
            for old_key, item in tuple(self._ifind_discoveries.items()):
                if (item["lease"] is not profile_lease or item["lifecycle"] is not lifecycle
                        or old_key[0] != scope or item["expires"] <= now
                        or (old_key == key and item["revision"] != source_revision)):
                    stale.append(self._ifind_discoveries.pop(old_key))
            previous = self._ifind_discoveries.get(key)
            if previous is None and len(self._ifind_discoveries) >= 8:
                at_capacity = True
            else:
                at_capacity = False
        for item in stale:
            close_saved_ifind_security_discovery(profile_lease=item["lease"], cursor=item["cursor"])
        if at_capacity:
            raise PaperRuntimeResourceError("IFIND_SAVED_SECURITY_DISCOVERY_LIMIT")

        original_cutoff = previous["cutoff"] if previous is not None else cutoff
        cursor = previous["cursor"] if previous is not None else None
        try:
            result = read_saved_ifind_security_query(
                symbol, profile_root=profile_lease.profile_root, profile_lease=profile_lease,
                source_revision=source_revision, knowledge_cutoff=original_cutoff,
                not_before=original_cutoff - timedelta(days=90), cursor=cursor,
            )
            assert_current()
        except BaseException:
            with self._ifind_discovery_lock:
                if self._ifind_discoveries.get(key) is previous:
                    self._ifind_discoveries.pop(key, None)
            if cursor is not None:
                close_saved_ifind_security_discovery(profile_lease=profile_lease, cursor=cursor)
            if isinstance(locals().get("result"), dict) and type(result.get("next_cursor")) is str:
                close_saved_ifind_security_discovery(profile_lease=profile_lease, cursor=result["next_cursor"])
            raise

        next_cursor = result.get("next_cursor") if type(result) is dict else None
        in_progress = type(result) is dict and result.get("discovery_state") == "IN_PROGRESS"
        state = result.get("discovery_state") if type(result) is dict else None
        if (state not in {"IN_PROGRESS", "FOUND", "EXHAUSTED"}
                or (in_progress and (result.get("status") != "NOT_READY" or type(next_cursor) is not str
                    or re.fullmatch(r"isq_[0-9a-f]{32}_[0-9a-f]{32}", next_cursor) is None))
                or (state == "FOUND" and (result.get("status") != "FOUND" or next_cursor is not None))
                or (state == "EXHAUSTED" and (result.get("status") != "NOT_READY" or next_cursor is not None))):
            # An invalid owner response cannot safely continue an unknown
            # handle. Cancel this Lease's discovery sessions and fail closed.
            with self._ifind_discovery_lock:
                self._ifind_discoveries.clear()
                self._ifind_discovery_generation += 1
            close_saved_ifind_security_discovery(profile_lease=profile_lease)
            raise PaperRuntimeResourceError("IFIND_SAVED_SECURITY_QUERY_INVALID")
        with self._ifind_discovery_lock:
            cancelled = generation != self._ifind_discovery_generation
            if self._ifind_discoveries.get(key) is previous:
                self._ifind_discoveries.pop(key, None)
            if in_progress and not cancelled:
                idle = result.get("cursor_idle_timeout_seconds")
                if type(idle) is not int or not 1 <= idle <= 86400:
                    cancelled = True
                else:
                    self._ifind_discoveries[key] = {
                        "lease": profile_lease, "lifecycle": lifecycle, "revision": source_revision,
                        "cutoff": original_cutoff, "cursor": next_cursor,
                        "expires": time.monotonic() + idle,
                    }
        if cancelled:
            if type(next_cursor) is str:
                close_saved_ifind_security_discovery(profile_lease=profile_lease, cursor=next_cursor)
            raise PaperRuntimeResourceError("IFIND_SAVED_SECURITY_DISCOVERY_CANCELLED")
        return result

    def _refresh_ifind_minute_observations(
        self, *, application, profile_lease, instrument_ids, request_id,
        assert_current, assert_wait_current,
    ):
        """Collect selected minute observations through original DATA admission.

        This path is deliberately separate from daily snapshots and Paper fills.
        No entitlement reader means no provider request. No application lock or
        broad profile operation is held while a source request is in flight.
        """
        from aq_next.data.analysis_snapshot_acquisition import (
            AnalysisSnapshotAttemptGuard, AnalysisSnapshotAcquisitionError,
            build_ifind_analysis_source_preflight, public_error_code,
        )
        from aq_next.data.configured_history import (
            collect_ifind_analysis_minute_observation,
        )
        from aq_next.data.source_settings import DataSourceSettings
        from aq_next.persistence.profile_cut_authority import assert_profile_transfer_execution_allowed

        boundary = {"model_input_authorized": False, "trade_eligible": False,
                    "hold_eligible": False, "orders_created": 0}

        def unavailable(code, *, status="NOT_READY", missing=(), limitations=()):
            return {"status": status, "reason_code": code, "source_kind": "IFIND_MINUTE_OBSERVATION",
                    "limitations": list(dict.fromkeys((code, *limitations))), "missing": list(missing), **boundary}

        with profile_lease.operation():
            assert_profile_transfer_execution_allowed(profile_lease=profile_lease)
            assert_current()
            with application._lock:
                runtime, market = self._assert_analysis_snapshot_host(
                    application=application, profile_lease=profile_lease, instrument_ids=instrument_ids,
                )
                if application._spec.data_binding_id != "IFIND":
                    raise PaperRuntimeResourceError("IFIND_ANALYSIS_BINDING_CHANGED")
                preflight = self.analysis_source_preflight
                usage_factory = self.data_usage_capability_factory
                clock = self.ledger_clock
                store = self.snapshot_store
                scope = (application._spec.account_id, application._spec.account_configuration_digest)
                if (runtime._snapshot_store is not store or market._clock is not clock):
                    raise PaperRuntimeResourceError("ANALYSIS_SNAPSHOT_CONTEXT_CHANGED")
                lifecycle = profile_lease.observe_lifecycle()
            if preflight is None:
                return unavailable("IFIND_ANALYSIS_ACQUISITION_ENTITLEMENT_REQUIRED")
            if not callable(preflight) or not callable(usage_factory):
                return unavailable("ANALYSIS_SOURCE_DATA_USAGE_OWNER_REQUIRED")
            if type(clock) is not WindowsNtpClock or self.trusted_clock_ready is not True:
                return unavailable("ANALYSIS_SOURCE_TRUSTED_CLOCK_REQUIRED")

        def current():
            with profile_lease.operation():
                profile_lease.revalidate_lifecycle(lifecycle)
                assert_profile_transfer_execution_allowed(profile_lease=profile_lease)
                assert_current()
                with application._lock:
                    now_runtime, now_market = self._assert_analysis_snapshot_host(
                        application=application, profile_lease=profile_lease, instrument_ids=instrument_ids,
                    )
                    if (now_runtime is not runtime or now_market is not market
                            or application._spec.data_binding_id != "IFIND"
                            or (application._spec.account_id, application._spec.account_configuration_digest) != scope
                            or self.snapshot_store is not store or runtime._snapshot_store is not store
                            or self.ledger_clock is not clock or market._clock is not clock
                            or self.analysis_source_preflight is not preflight
                            or self.data_usage_capability_factory is not usage_factory
                            or self.trusted_clock_ready is not True):
                        raise PaperRuntimeResourceError("ANALYSIS_SNAPSHOT_CONTEXT_CHANGED")

        def wait_current():
            if assert_wait_current is None:
                current()
                return
            assert_wait_current()
            with application._lock:
                if (application._runtime is not runtime or application._profile_lease is not profile_lease
                        or application._runtime_qualification_resources is not self
                        or application._closed or application._closing
                        or (application._spec.account_id, application._spec.account_configuration_digest) != scope
                        or application._spec.data_binding_id != "IFIND"
                        or self.snapshot_store is not store or runtime._snapshot_store is not store
                        or self.ledger_clock is not clock or market._clock is not clock
                        or self.analysis_source_preflight is not preflight
                        or self.data_usage_capability_factory is not usage_factory
                        or self.trusted_clock_ready is not True
                        or profile_lease.observe_lifecycle() is not lifecycle
                        or lifecycle.state != "ACTIVE"):
                    raise PaperRuntimeResourceError("ANALYSIS_SNAPSHOT_CONTEXT_CHANGED")
            check_clock(clock.commit_reading())

        lock = getattr(market, "_analysis_snapshot_lock", None)
        if lock is None or not lock.acquire(blocking=False):
            return unavailable("ANALYSIS_SOURCE_REFRESH_BUSY")
        guard = None
        try:
            current()
            first = clock()
            generation = clock.calibration_generation

            def check_clock(reading):
                status, committed = clock.status(), clock.commit_reading()
                if (type(reading) is not ClockReading or reading.origin != clock.provider_id
                        or status.get("trusted") is not True or status.get("provider") != clock.provider_id
                        or clock.calibration_generation != generation
                        or not timedelta(0) <= reading.upper - reading.lower <= timedelta(seconds=1)
                        or reading.lower < first.lower or reading.lower > committed.upper
                        or reading.upper > committed.upper):
                    raise PaperRuntimeResourceError("ANALYSIS_SOURCE_CLOCK_INVALID")

            def verify_clock(reading):
                current()
                check_clock(reading)

            verify_clock(first)
            local = first.lower.astimezone(_SHANGHAI).replace(second=0, microsecond=0)
            minute = local.hour * 60 + local.minute
            if minute < 570:
                return unavailable("IFIND_ANALYSIS_SESSION_NOT_STARTED")
            last = min(minute, 900)
            if 690 < last < 780:
                last = 690
            start = local.replace(hour=9, minute=30)
            end = local.replace(hour=last // 60, minute=last % 60)
            source_preflight = build_ifind_analysis_source_preflight(acquisition_preflight=preflight)

            def guarded_preflight(request):
                current()
                result = source_preflight(request)
                current()
                return result

            guard = AnalysisSnapshotAttemptGuard(
                owner=market, instrument_ids=instrument_ids, request_id=request_id,
                assert_current=current, preflight_data_usage=guarded_preflight,
                data_usage_capability_factory=usage_factory, verify_source_clock=verify_clock,
                assert_wait_current=wait_current,
            )
            guard.current()
            observations, missing, discovery_limitations = [], [], []
            for instrument_id in instrument_ids:
                exchange, code = instrument_id.split(".")[1:]
                checkpoint = len(guard.pending)
                try:
                    selection_kwargs = {}
                    if exchange == "BJ":
                        # Only reuse an explicitly selected, cold-verified query
                        # as a search hint. The collector performs a new entity
                        # lookup and binds it to this same source revision.
                        revision = DataSourceSettings(
                            profile_lease.profile_root, profile_lease=profile_lease,
                        ).revision("IFIND")
                        if (type(revision) is not dict
                                or revision.get("source_revision_status") != "TRACKED"
                                or type(revision.get("source_revision")) is not str):
                            raise PaperRuntimeResourceError("IFIND_ANALYSIS_TRACKED_SOURCE_REQUIRED")
                        cutoff = guard.reading().lower
                        saved = self._next_saved_ifind_query(
                            symbol=f"{code}.{exchange}", profile_lease=profile_lease,
                            lifecycle=lifecycle, scope=scope, source_revision=revision["source_revision"],
                            cutoff=cutoff, assert_current=current,
                        )
                        if type(saved) is dict and type(saved.get("limitations")) is list:
                            for detail in saved["limitations"]:
                                if (saved.get("discovery_state") == "IN_PROGRESS"
                                        and detail == "IFIND_SAVED_SECURITY_QUERY_NOT_FOUND"):
                                    continue
                                if (type(detail) is str and re.fullmatch(r"IFIND_SAVED_SECURITY_[A-Z0-9_]{1,80}", detail)
                                        and detail not in discovery_limitations):
                                    discovery_limitations.append(detail)
                        if type(saved) is dict and saved.get("discovery_state") == "IN_PROGRESS":
                            raise PaperRuntimeResourceError("IFIND_SAVED_SECURITY_DISCOVERY_IN_PROGRESS")
                        if (type(saved) is not dict or saved.get("status") != "FOUND"
                                or saved.get("requires_entity_recheck") is not True
                                or type(saved.get("selection")) is not dict):
                            reason = saved.get("reason_code") if type(saved) is dict else None
                            if type(reason) is not str or re.fullmatch(r"[A-Z][A-Z0-9_]{0,95}", reason) is None:
                                reason = "IFIND_SAVED_SECURITY_QUERY_NOT_FOUND"
                            raise PaperRuntimeResourceError(reason)
                        selection = saved["selection"]
                        if (selection.get("symbol") != f"{code}.{exchange}"
                                or selection.get("source_revision") != revision["source_revision"]
                                or type(selection.get("query")) is not str):
                            raise PaperRuntimeResourceError("IFIND_SAVED_SECURITY_QUERY_INVALID")
                        selection_kwargs = {"security_query": selection["query"],
                                            "expected_source_revision": revision["source_revision"]}
                        if "IFIND_BJ_SELECTION_DISCOVERY_BOUNDED" not in discovery_limitations:
                            discovery_limitations.append("IFIND_BJ_SELECTION_DISCOVERY_BOUNDED")
                        if saved.get("truncated") is True and "IFIND_BJ_SELECTION_DISCOVERY_TRUNCATED" not in discovery_limitations:
                            discovery_limitations.append("IFIND_BJ_SELECTION_DISCOVERY_TRUNCATED")
                    result = collect_ifind_analysis_minute_observation(
                        f"{code}.{exchange}", start=start.isoformat(), end=end.isoformat(),
                        profile_root=profile_lease.profile_root, profile_lease=profile_lease,
                        attempt_guard=guard, **selection_kwargs,
                    )
                    observation = result.get("observation") if isinstance(result, Mapping) else None
                    if (type(observation) is not dict or observation.get("symbol") != f"{code}.{exchange}"
                            or type(observation.get("observation_id")) is not str
                            or re.fullmatch(r"mrd_[0-9a-f]{32}", observation["observation_id"]) is None
                            or type(observation.get("content_digest")) is not str
                            or re.fullmatch(r"[0-9a-f]{64}", observation["content_digest"]) is None):
                        raise PaperRuntimeResourceError("IFIND_ANALYSIS_OBSERVATION_INVALID")
                    observations.append({"observation_id": observation["observation_id"],
                                         "content_digest": observation["content_digest"],
                                         "instrument_id": instrument_id})
                except Exception as exc:
                    code_value = public_error_code(exc, "IFIND_ANALYSIS_OBSERVATION_FAILED")
                    guard.fail_pending(checkpoint, code_value)
                    missing.append({"instrument_id": instrument_id, "code": code_value})
                    if guard.cancelled_code is not None or guard.blockers:
                        break
            if not observations:
                guard.finish(success=False)
                return unavailable(missing[0]["code"] if missing else "IFIND_ANALYSIS_NO_OBSERVATION",
                                   missing=missing, limitations=discovery_limitations)
            # This is the conservative completion bound for the source
            # receipt, not authorization for a model to consume it. The later
            # research round obtains its own independent knowledge cutoff.
            completed_cutoff = guard.reading().upper.isoformat()
            guard.finish(success=True)
            current()
            limitations = ["IFIND_MINUTE_SOURCE_AUTHENTICITY_UNVERIFIED", "IFIND_MINUTE_MODEL_RIGHTS_UNVERIFIED",
                           *discovery_limitations]
            if missing:
                limitations.append("IFIND_MINUTE_PARTIAL_SECURITY_SCOPE")
            return {"status": "SAVED", "source_kind": "IFIND_MINUTE_OBSERVATION",
                    "observations": observations, "knowledge_cutoff": completed_cutoff,
                    "limitations": limitations, "missing": missing, **boundary}
        except Exception as exc:
            if guard is not None and not guard.closed:
                try:
                    guard.finish(success=False)
                except Exception:
                    return unavailable("ANALYSIS_SOURCE_SETTLEMENT_FAILED", status="FAILED")
            code_value = public_error_code(exc, "IFIND_ANALYSIS_OBSERVATION_FAILED")
            return unavailable(code_value, status="NOT_READY" if isinstance(exc, AnalysisSnapshotAcquisitionError) else "FAILED")
        except BaseException:
            if guard is not None and not guard.closed:
                try:
                    guard.finish(success=False)
                except Exception:
                    pass
            raise
        finally:
            lock.release()

    def refresh_daily_snapshot(
        self, *, application, profile_lease, instrument_ids, request_id,
        assert_current, assert_wait_current=None, include_listing_facts=False, include_financials=False,
        research_only=False, research_rights=None, publication_context=None, align_personal_news=True,
    ):
        """Collect or reuse daily facts through the original bound source host."""
        from datetime import date as daily_date
        from types import SimpleNamespace
        from aq_next.data.analysis_snapshot_acquisition import public_error_code
        from aq_next.data.paper_daily_acquisition import acquire_daily_snapshot_from_runtime
        from aq_next.data.paper_daily_acquisition_receipt import validate_daily_snapshot_acquisition
        from aq_next.data.paper_daily_market_data import PaperDailyMarketDataError, build_daily_open_bar
        from aq_next.data.paper_daily_source_consumer import (
            _cold_snapshot, _context, daily_source_reference_day,
        )

        boundary = {"model_input_authorized": False, "trade_eligible": False,
                    "hold_eligible": False, "orders_created": 0}
        if (type(research_only) is not bool or type(include_listing_facts) is not bool or type(include_financials) is not bool
                or type(request_id) is not str or re.fullmatch(r"[A-Za-z0-9_-]{1,160}", request_id) is None
                or not callable(assert_current)
                or (assert_wait_current is not None and not callable(assert_wait_current))):
            raise PaperRuntimeResourceError("PAPER_DAILY_ACQUISITION_HOST_INVALID")
        try:
            with application._lock:
                runtime, market = self._assert_analysis_snapshot_host(
                    application=application, profile_lease=profile_lease, instrument_ids=instrument_ids,
                )
                if application._spec.account_configuration_schema != "AQN-PAPER-ACCOUNT-CONFIG/7":
                    raise PaperRuntimeResourceError("PAPER_DAILY_ACQUISITION_HOST_INVALID")
                spec = application._spec
            selected = tuple(sorted(instrument_ids))
            assert_current()
            def personal_news_context():
                if not align_personal_news:
                    return None, None
                return self._personal_news_snapshot_cutoff(
                    application=application, profile_lease=profile_lease, instrument_ids=selected,
                )

            news_cutoff, news_binding = personal_news_context()
            _runtime, _spec, _state, _days, reading = _context(market)
            spec = _spec
            reference_day = daily_source_reference_day(market, reading=reading)

            def raw_bar_refusal(candidate, observed_at):
                for instrument_id in selected:
                    try:
                        build_daily_open_bar(
                            candidate, instrument_id=instrument_id, trading_day=reference_day,
                            observed_at=observed_at,
                        )
                    except PaperDailyMarketDataError as exc:
                        return instrument_id, exc.code
                return None

            snapshot = None if research_only else _cold_snapshot(
                market, spec, selected, reading.lower, required_trading_day=reference_day,
                require_listing=include_listing_facts,
                require_financial=include_financials,
            )
            if snapshot is not None and (
                (news_cutoff is not None and snapshot.knowledge_cutoff < news_cutoff)
                or raw_bar_refusal(snapshot, reading) is not None
            ):
                snapshot = None
            acquired = snapshot is None
            if acquired:
                first = daily_date.fromisoformat(reference_day) - timedelta(days=180)
                symbols = tuple(symbol.split(".")[2] + "." + symbol.split(".")[1] for symbol in selected)
                snapshot = acquire_daily_snapshot_from_runtime(
                    market, SimpleNamespace(task_key=request_id), symbols=symbols,
                    daily_range=(first.isoformat(), reference_day),
                    assert_current=assert_current, assert_wait_current=assert_wait_current,
                    include_listing_facts=include_listing_facts,
                    include_financials=include_financials,
                    **({"research_only": True, "research_rights": research_rights} if research_only else {}),
                    **({"publication_context": publication_context} if publication_context is not None else {}),
                )
            assert_current()
            if research_only:
                snapshot = self.snapshot_store.load_imported_snapshot(
                    snapshot.content_hash, knowledge_cutoff=snapshot.knowledge_cutoff,
                )
                validate_daily_snapshot_acquisition(
                    market, snapshot, instrument_ids=selected, research_only=True, research_rights=research_rights,
                )
                assert_current()
            else:
                validate_daily_snapshot_acquisition(market, snapshot, instrument_ids=selected)
            current_cutoff, current_binding = personal_news_context()
            if current_binding != news_binding or current_cutoff != news_cutoff:
                raise PaperRuntimeResourceError("PERSONAL_NEWS_PREPARATION_CONTEXT_CHANGED")
            if news_cutoff is not None and snapshot.knowledge_cutoff < news_cutoff:
                raise PaperRuntimeResourceError("PERSONAL_NEWS_SNAPSHOT_CUTOFF_INSUFFICIENT")
            refusal = None
            if acquired:
                # The acquisition already waited for its frozen cutoff. An
                # actual post-acquisition reading can see the new capture;
                # the pre-request reading used for cache discovery cannot.
                refusal = raw_bar_refusal(snapshot, market._reading())
                assert_current()
            if runtime is not application._runtime or self.snapshot_store is not runtime._snapshot_store:
                raise PaperRuntimeResourceError("PAPER_DAILY_ACQUISITION_CONTEXT_CHANGED")
            limitations = sorted({issue.code for issue in snapshot.issues})
            if refusal is not None:
                instrument_id, reason = refusal
                raw_day_unavailable = reason == "DAILY_OPEN_RAW_BAR_UNAVAILABLE"
                if raw_day_unavailable and not align_personal_news:
                    from aq_next.data.snapshot_source_evidence import tencent_daily_adjusted_day_missing

                    if tencent_daily_adjusted_day_missing(
                        snapshot, instrument_id=instrument_id, trade_day=reference_day,
                    ):
                        reason = "DAILY_OBSERVATION_QFQ_DAY_NOT_READY"
                return {
                    "status": "NOT_READY" if raw_day_unavailable else "FAILED",
                    "source_kind": "DAILY_MARKET_SNAPSHOT", "reason_code": reason,
                    # Preserve the gap through the existing follow-up DTO,
                    # without presenting the requested day as usable input.
                    "limitations": [
                        f"DAILY_SNAPSHOT_ARCHIVED_NOT_USABLE:{instrument_id}:{reference_day}",
                        *limitations,
                    ],
                    **({"archived_market_snapshot": {
                        "snapshot_id": snapshot.snapshot_id, "snapshot_content_hash": snapshot.content_hash,
                        "knowledge_cutoff": snapshot.knowledge_cutoff.isoformat(),
                        "required_market_input_day": reference_day,
                    }} if not align_personal_news else {}),
                    **boundary,
                }
            return {
                "status": "SAVED", "source_kind": "DAILY_MARKET_SNAPSHOT",
                "snapshot_id": snapshot.snapshot_id, "snapshot_content_hash": snapshot.content_hash,
                "knowledge_cutoff": snapshot.knowledge_cutoff.isoformat(),
                "market_input_day": reference_day, "acquired": acquired,
                "limitations": limitations, **boundary,
            }
        except Exception as exc:
            return {"status": "FAILED", "source_kind": "DAILY_MARKET_SNAPSHOT",
                    "reason_code": public_error_code(exc, "PAPER_DAILY_ACQUISITION_FAILED"), **boundary}

    def refresh_analysis_snapshot(
        self, *, application, profile_lease, instrument_ids: tuple[str, ...],
        request_id: str, assert_current: Callable[[], None],
        assert_wait_current: Callable[[], None] | None = None, research_only: bool = False,
        publication_context=None,
    ) -> Mapping[str, Any]:
        """Acquire analysis inputs through the original data owner, without trading.

        The App supplies its current intervention/plan guard. Each source send
        also needs the host's acquisition entitlement and the original DATA
        accounting capability. Model-input permission remains separate.
        """
        if getattr(getattr(application, "_spec", None), "account_configuration_schema", None) == "AQN-PAPER-ACCOUNT-CONFIG/7":
            if research_only:
                from aq_next.daily_scope_source import paused_daily_research_source_rights

                with application._lock:
                    _, market = self._assert_analysis_snapshot_host(
                        application=application, profile_lease=profile_lease, instrument_ids=instrument_ids,
                    )
                with paused_daily_research_source_rights(
                    owner=market, resources=self, application=application,
                    instrument_ids=tuple(sorted(instrument_ids)), request_id=request_id, assert_current=assert_current,
                ) as rights:
                    return self.refresh_daily_snapshot(
                        application=application, profile_lease=profile_lease, instrument_ids=instrument_ids,
                        request_id=request_id, assert_current=assert_current, assert_wait_current=assert_wait_current,
                        research_only=True, research_rights=rights,
                    )
            return self.refresh_daily_snapshot(
                application=application, profile_lease=profile_lease, instrument_ids=instrument_ids,
                request_id=request_id, assert_current=assert_current, assert_wait_current=assert_wait_current,
                include_listing_facts=True, include_financials=True,
                **({"publication_context": publication_context} if publication_context is not None else {}),
            )
        if research_only or publication_context is not None:
            raise PaperRuntimeResourceError("ANALYSIS_SNAPSHOT_REQUEST_INVALID")
        from aq_next.persistence.profile_cut_authority import (
            assert_profile_transfer_execution_allowed,
        )

        if (type(request_id) is not str
                or re.fullmatch(r"[A-Za-z0-9_-]{1,160}", request_id) is None
                or not callable(assert_current)
                or (assert_wait_current is not None and not callable(assert_wait_current))):
            raise PaperRuntimeResourceError("ANALYSIS_SNAPSHOT_REQUEST_INVALID")
        boundary = {"model_input_authorized": False, "trade_eligible": False,
                    "hold_eligible": False, "orders_created": 0}
        if getattr(getattr(application, "_spec", None), "data_binding_id", None) == "IFIND":
            return self._refresh_ifind_minute_observations(
                application=application, profile_lease=profile_lease, instrument_ids=instrument_ids,
                request_id=request_id, assert_current=assert_current, assert_wait_current=assert_wait_current,
            )
        with profile_lease.operation():
            assert_profile_transfer_execution_allowed(profile_lease=profile_lease)
            assert_current()
            with application._lock:
                runtime, market = self._assert_analysis_snapshot_host(
                    application=application, profile_lease=profile_lease,
                    instrument_ids=instrument_ids,
                )
                store, clock = self.snapshot_store, self.ledger_clock
                factories = self.analysis_provider_factories
                preflight = self.analysis_source_preflight
                usage_factory = self.data_usage_capability_factory
                scope = (application._spec.account_id, application._spec.account_configuration_digest)
                if (getattr(runtime, "_snapshot_store", None) is not store
                        or getattr(market, "_clock", None) is not clock):
                    raise PaperRuntimeResourceError("ANALYSIS_SNAPSHOT_CONTEXT_CHANGED")
            if preflight is None:
                return {"status": "NOT_READY", **boundary,
                        "reason_code": "ANALYSIS_SOURCE_ENTITLEMENT_PREFLIGHT_REQUIRED"}
            if not callable(preflight) or not callable(usage_factory):
                raise PaperRuntimeResourceError("ANALYSIS_SOURCE_ADMISSION_INVALID")
            if type(factories) is not tuple or not all(callable(item) for item in factories):
                raise PaperRuntimeResourceError("ANALYSIS_SOURCE_FACTORIES_INVALID")
            if not factories:
                return {"status": "NOT_READY", **boundary,
                        "reason_code": "ANALYSIS_SOURCE_PROVIDER_UNAVAILABLE"}
            if type(clock) is not WindowsNtpClock or self.trusted_clock_ready is not True:
                return {"status": "NOT_READY", **boundary,
                        "reason_code": "ANALYSIS_SOURCE_TRUSTED_CLOCK_REQUIRED"}

            def current():
                assert_profile_transfer_execution_allowed(profile_lease=profile_lease)
                assert_current()
                with application._lock:
                    now_runtime, now_market = self._assert_analysis_snapshot_host(
                        application=application, profile_lease=profile_lease,
                        instrument_ids=instrument_ids,
                    )
                    if (now_runtime is not runtime or now_market is not market
                            or self.snapshot_store is not store
                            or runtime._snapshot_store is not store
                            or self.ledger_clock is not clock or market._clock is not clock
                            or self.analysis_provider_factories is not factories
                            or self.analysis_source_preflight is not preflight
                            or self.data_usage_capability_factory is not usage_factory
                            or self.trusted_clock_ready is not True):
                        raise PaperRuntimeResourceError("ANALYSIS_SNAPSHOT_CONTEXT_CHANGED")

            # Refresh, if needed, outside the App lock. Final source-clock
            # checks below only inspect the existing bounded sample.
            current()
            first_reading = clock()
            generation = clock.calibration_generation
            lifecycle = profile_lease.observe_lifecycle()

            def check_clock(reading):
                status = clock.status()
                committed = clock.commit_reading()
                if (type(reading) is not ClockReading
                        or reading.origin != clock.provider_id
                        or status.get("trusted") is not True
                        or status.get("provider") != clock.provider_id
                        or clock.calibration_generation != generation
                        or not timedelta(0) <= reading.upper - reading.lower <= timedelta(seconds=1)
                        or reading.lower < first_reading.lower
                        or reading.lower > committed.upper
                        or reading.upper > committed.upper):
                    raise PaperRuntimeResourceError("ANALYSIS_SOURCE_CLOCK_INVALID")

            def verify_clock(reading):
                current()
                check_clock(reading)

            def wait_current():
                # Cancellation observation only, never admission for another
                # send or publication. No database/path/entitlement scans in
                # the worker's short wait loop; the full guard remains at
                # every wire and result boundary.
                if assert_wait_current is None:
                    current()
                else:
                    assert_wait_current()
                with application._lock:
                    if (application._runtime is not runtime
                            or application._runtime_qualification_resources is not self
                            or application._profile_lease is not profile_lease
                            or application._closed or application._closing
                            or (application._spec.account_id,
                                application._spec.account_configuration_digest) != scope
                            or self.snapshot_store is not store
                            or runtime._snapshot_store is not store
                            or market._runtime is not runtime
                            or self.ledger_clock is not clock or market._clock is not clock
                            or self.analysis_provider_factories is not factories
                            or self.analysis_source_preflight is not preflight
                            or self.data_usage_capability_factory is not usage_factory
                            or self.trusted_clock_ready is not True
                            or profile_lease.observe_lifecycle() is not lifecycle
                            or lifecycle.state != "ACTIVE"):
                        raise PaperRuntimeResourceError("ANALYSIS_SNAPSHOT_CONTEXT_CHANGED")
                check_clock(clock.commit_reading())

            def source_preflight(request):
                current()
                result = preflight(request)
                current()
                return result

            verify_clock(first_reading)
            refresh = getattr(market, "refresh_analysis_snapshot", None)
            if not callable(refresh):
                return {"status": "NOT_READY", **boundary,
                        "reason_code": "ANALYSIS_SOURCE_REFRESH_UNAVAILABLE"}
            result = refresh(
                instrument_ids=instrument_ids, request_id=request_id,
                assert_current=current, provider_factories=factories,
                preflight_data_usage=source_preflight,
                data_usage_capability_factory=usage_factory,
                verify_source_clock=verify_clock,
                **({"assert_wait_current": wait_current} if assert_wait_current is not None else {}),
            )
            current()
            if (not isinstance(result, Mapping)
                    or result.get("status") not in {"SAVED", "NOT_READY", "FAILED"}
                    or any(result.get(key, value) != value for key, value in boundary.items())):
                raise PaperRuntimeResourceError("ANALYSIS_SNAPSHOT_RESULT_INVALID")
            return {**result, **boundary}

    @contextmanager
    def analysis_only_dispatcher(self, *, application, profile_lease, daily_instruments=None):
        """Borrow the original five MODEL routes, never execution qualification.

        The caller supplies authorized analysis inputs and persists limited
        findings, not intents. No frozen D6 input or market-data completeness
        claim is implied. Only the short identity read holds the App lock;
        model waits cannot hold up its order pump. The Lease operation keeps
        the original resources alive until the caller returns the dispatcher.
        """
        from aq_next.research.team_runtime import trusted_runtime_identity
        from aq_next.persistence.profile_cut_authority import (
            assert_profile_transfer_execution_allowed,
        )

        def bound_runtime():
            if daily_instruments is None:
                return self._assert_research_observation_host(
                    application=application, profile_lease=profile_lease, require_quiescent=False,
                )
            if application._spec.account_configuration_schema != "AQN-PAPER-ACCOUNT-CONFIG/7":
                raise PaperRuntimeResourceError("PAPER_ANALYSIS_ONLY_CONTEXT_NOT_READY")
            runtime, _ = self._assert_analysis_snapshot_host(
                application=application, profile_lease=profile_lease, instrument_ids=daily_instruments,
            )
            if (runtime._team_runner_factory is not self.research_team_runner_factory
                    or runtime._team_record_store is not self.research_team_record_store):
                raise PaperRuntimeResourceError("PAPER_ANALYSIS_ONLY_CONTEXT_CHANGED")
            return runtime

        fallback_owner = None
        with profile_lease.operation():
            assert_profile_transfer_execution_allowed(profile_lease=profile_lease)
            with application._lock:
                runtime = bound_runtime()
                try:
                    meta = runtime._session_store.verify_context(
                        ledger_state=runtime._ledger.snapshot(),
                        strategy_version=runtime._strategy_version,
                        jobs_path=runtime._coordinator.jobs_path,
                    )
                    if meta != runtime._session_metadata:
                        raise ValueError("session changed")
                    identity = trusted_runtime_identity(meta)
                    client = runtime._budget_client
                    grant_identity = client.usage_grant_identity
                    if (
                        type(grant_identity) is not tuple or len(grant_identity) != 4
                        or grant_identity[2] != meta["account_id"]
                        or grant_identity[3] is not BudgetKind.MODEL
                    ):
                        raise ValueError("MODEL grant binding invalid")
                    client.assert_usage_grant_active()
                    budget_store = client.budget_store
                except Exception:
                    raise PaperRuntimeResourceError(
                        "PAPER_ANALYSIS_ONLY_CONTEXT_NOT_READY",
                    ) from None
                team_factory = self.research_team_runner_factory

            # Discovery/preparation and model requests must be outside the
            # application lock. Existing route clients recheck grant/Lease
            # at their send boundary; no model/data secret is returned here.
            try:
                fallback_builder = getattr(team_factory, "_model_fallback_factory_builder", None)
                if daily_instruments is None and callable(fallback_builder):
                    team_factory, fallback_owner = fallback_builder(
                        profile_lease=profile_lease,
                        trusted_runtime_identity=identity,
                        model_grant_identity=grant_identity,
                        model_budget_store=budget_store,
                    )
                dispatcher = team_factory.prepare_observation_only(
                    profile_lease=profile_lease,
                    trusted_runtime_identity=identity,
                    model_grant_identity=grant_identity,
                    model_budget_store=budget_store,
                    analysis_only=True,
                )
                # Close/configuration may have changed while preparing routes.
                with application._lock:
                    current = bound_runtime()
                    if current is not runtime or runtime._session_metadata != meta:
                        raise PaperRuntimeResourceError("PAPER_ANALYSIS_ONLY_CONTEXT_CHANGED")
                assert_profile_transfer_execution_allowed(profile_lease=profile_lease)
                yield dispatcher
            finally:
                if fallback_owner is not None:
                    fallback_owner.revoke_all()

    def bind_research_observation_input(
        self, *, application, profile_lease, loader_result: Mapping[str, Any],
        manifest_sha256: str,
    ) -> dict[str, Any]:
        """Bind the released loader output to an already-open, paused CONFIG6 host.

        This internal assembly seam takes decoded Data-loader output and a
        manifest hash only. It does not accept a path, call a provider, or open
        or resume the Paper host. Rebinding different input is rejected.
        """
        with profile_lease.operation():
            with application._lock:
                self._assert_research_observation_host(
                    application=application, profile_lease=profile_lease,
                )
                value = issue_paper_research_observation_input(
                    loader_result, manifest_sha256=manifest_sha256,
                )
                with self._research_observation_lock:
                    current = self.research_observation_input
                    if current is not None:
                        if (
                            type(current) is PaperResearchObservationInput
                            and current.manifest_sha256 == value.manifest_sha256
                            and current.facts_json == value.facts_json
                            and current.bars_json == value.bars_json
                        ):
                            return current.facts()
                        raise PaperRuntimeResourceError(
                            "PAPER_RESEARCH_OBSERVATION_INPUT_ALREADY_BOUND"
                        )
                    self.research_observation_input = value
                    return value.facts()

    def research_observation_only(
        self, *, application, profile_lease, command_key: str,
    ) -> dict[str, Any]:
        """Run the purpose-specific five-role observation on an open CONFIG6 App.

        It reuses the original five role routes and their MODEL usage owners,
        but creates no qualified Team binding, Paper Snapshot, ResearchIntent,
        qualification capability, or execution side effect.
        """
        if type(command_key) is not str or not command_key:
            raise PaperRuntimeResourceError("PAPER_RESEARCH_OBSERVATION_COMMAND_KEY_INVALID")
        with profile_lease.operation():
            with application._lock:
                self._assert_research_observation_host(
                    application=application, profile_lease=profile_lease,
                )
                with self._research_observation_lock:
                    observation_input = self.research_observation_input
                    if type(observation_input) is not PaperResearchObservationInput:
                        raise PaperRuntimeResourceError(
                            "PAPER_RESEARCH_OBSERVATION_INPUT_REQUIRED"
                        )
                    facts = observation_input.facts()
                    bars = observation_input.bars()
                    if (
                        facts.get("manifest_sha256") != observation_input.manifest_sha256
                        or facts.get("schema") != "D6-HITHINK-RESEARCH-SUCCESS/1"
                        or facts.get("paper_data_eligible") is not False
                        or facts.get("rights_status") != "UNKNOWN"
                        or facts.get("publisher_available_at_status") != "UNKNOWN"
                        or facts.get("source_revision_status") != "UNKNOWN"
                        or facts.get("daily_bar_finality_status") != "UNKNOWN"
                        or len(bars) != facts.get("row_count")
                    ):
                        raise PaperRuntimeResourceError(
                            "PAPER_RESEARCH_OBSERVATION_INPUT_INVALID"
                        )

                    runtime = self._assert_research_observation_host(
                        application=application, profile_lease=profile_lease,
                    )
                    try:
                        meta = runtime._session_store.verify_context(
                            ledger_state=runtime._ledger.snapshot(),
                            strategy_version=runtime._strategy_version,
                            jobs_path=runtime._coordinator.jobs_path,
                        )
                    except Exception:
                        raise PaperRuntimeResourceError(
                            "PAPER_RESEARCH_OBSERVATION_SESSION_NOT_READY"
                        ) from None
                    if meta != runtime._session_metadata:
                        raise PaperRuntimeResourceError(
                            "PAPER_RESEARCH_OBSERVATION_SESSION_CHANGED"
                        )
                    from aq_next.providers.budgeted import BudgetKind
                    from aq_next.research.team_runtime import trusted_runtime_identity

                    try:
                        identity = trusted_runtime_identity(meta)
                        grant_identity = runtime._budget_client.usage_grant_identity
                        grant_check = runtime._budget_client.assert_usage_grant_active
                        if (
                            not isinstance(grant_identity, tuple)
                            or len(grant_identity) != 4
                            or grant_identity[2] != meta["account_id"]
                            or grant_identity[3] is not BudgetKind.MODEL
                            or not callable(grant_check)
                        ):
                            raise ValueError("MODEL grant binding invalid")
                        grant_check()
                    except Exception:
                        raise PaperRuntimeResourceError(
                            "PAPER_RESEARCH_OBSERVATION_MODEL_GRANT_NOT_READY"
                        ) from None
                    try:
                        team_factory = self.research_team_runner_factory
                        fallback_owner = None
                        fallback_builder = getattr(
                            team_factory, "_model_fallback_factory_builder", None,
                        )
                        if callable(fallback_builder):
                            team_factory, fallback_owner = fallback_builder(
                                profile_lease=profile_lease,
                                trusted_runtime_identity=identity,
                                model_grant_identity=grant_identity,
                                model_budget_store=runtime._budget_client.budget_store,
                            )
                        try:
                            context = team_factory.prepare_observation_only(
                                profile_lease=profile_lease,
                                trusted_runtime_identity=identity,
                                model_grant_identity=grant_identity,
                                model_budget_store=runtime._budget_client.budget_store,
                            )
                            from aq_next.research.observation import run_paper_research_observation

                            return run_paper_research_observation(
                                context=context,
                                task_command_key=command_key,
                                input_facts=facts,
                                bars=bars,
                            )
                        finally:
                            if fallback_owner is not None:
                                fallback_owner.revoke_all()
                    except PaperRuntimeResourceError:
                        raise
                    except Exception as exc:
                        code = getattr(exc, "code", None)
                        if type(code) is str and re.fullmatch(r"[A-Z][A-Z0-9_]{0,95}", code):
                            raise PaperRuntimeResourceError(code) from None
                        raise PaperRuntimeResourceError(
                            "PAPER_RESEARCH_OBSERVATION_FAILED"
                        ) from None

    def invalidate_model_inference_probe(self) -> None:
        self._issued_runtime_qualification_owner().invalidate_model_inference_probe()

    def revoke_runtime_qualification(self) -> None:
        self._issued_runtime_qualification_owner().revoke()

    def close(self) -> None:
        # A resource close attempt invalidates newly admitted research/trading
        # immediately, even when a closer remains BUSY or uncertain.
        qualification_owner = self._runtime_qualification_owner
        self._cancel_saved_ifind_discoveries()
        inference_owner = getattr(qualification_owner, "_inference_qualification", None)
        had_pit_rights = bool(getattr(inference_owner, "_source_rights", {}).get("pit"))
        if qualification_owner is not None:
            self._issued_runtime_qualification_owner().retire()
        from aq_next.data.paper_market_data import ObservedPaperMarketData

        market_owner = getattr(self.snapshot_resolver, "__self__", None)
        if (
            type(market_owner) is ObservedPaperMarketData
            and getattr(self.snapshot_resolver, "__func__", None) is ObservedPaperMarketData.snapshot
        ):
            revoke_market_rights = getattr(
                ObservedPaperMarketData,
                "revoke_all_qualification_source_rights", None,
            )
            if callable(revoke_market_rights):
                revoke_market_rights(market_owner)
            elif had_pit_rights:
                raise PaperRuntimeResourceError(
                    "PAPER_CONFIG6_PIT_SOURCE_RIGHTS_REVOKE_NOT_IMPLEMENTED",
                )
        factory = self.research_team_runner_factory
        fallback_revoke_error = None
        take_pending_fallback = getattr(factory, "_take_pending_model_fallback", None)
        if callable(take_pending_fallback):
            try:
                pending_fallback = take_pending_fallback()
                if pending_fallback is not None:
                    pending_fallback[1].revoke_all()
            except Exception as exc:
                fallback_revoke_error = exc
        discovery = getattr(factory, "_model_fallback_discovery", None)
        if callable(getattr(discovery, "clear", None)):
            discovery.clear()
        registry = getattr(factory, "_capacity_registry", None)
        capacity_owner = getattr(registry, "capacity_owner", None)
        if callable(getattr(capacity_owner, "revoke_all", None)):
            capacity_owner.revoke_all()
        scope_owner = self.research_scope_resolver
        if type(scope_owner) is _AllMarketResearchScopeResolver:
            _AllMarketResearchScopeResolver.revoke_all_runtime_scope_rights(scope_owner)
        disclosure_owner = self.equity_disclosure_registry
        if type(disclosure_owner) is EquityDisclosureProviderRegistry:
            EquityDisclosureProviderRegistry.revoke_all_static_model_qualification_rights(
                disclosure_owner,
            )
        try:
            status = self._close_cursor.close_all_compat()
        except PaperCloseError as exc:
            raise PaperRuntimeResourceError(exc.code) from exc
        if status.state != "COMPLETE":
            raise PaperRuntimeResourceError("PAPER_RESOURCE_CLOSE_BUSY")
        if fallback_revoke_error is not None:
            raise PaperRuntimeResourceError(
                "PAPER_MODEL_FALLBACK_CAPACITY_REVOKE_FAILED",
            ) from fallback_revoke_error


_ALL_MARKET_SYMBOL = re.compile(r"^(?P<code>[0-9]{6})\.(?P<exchange>SH|SZ|BJ)$")
_ALL_MARKET_INSTRUMENT = re.compile(r"^CN\.(?P<exchange>SH|SZ|BJ)\.(?P<code>[0-9]{6})$")
_ACTIVE_RISK_ORDER_STATES = frozenset({"ACCEPTED", "AWAITING_EVIDENCE", "UNRESOLVED"})


_D6_RESEARCH_MANIFEST_SHA256 = "64800f5ebf47fc28687028b42a648d0b43818c1195d681d48b4117ac317abfa2"
_D6_RESEARCH_CANONICAL_BARS_SHA256 = "5ca8d0afb6764e5fa65bf3e663108a60f264c972c7938c500a8747b00fa5a20d"
_D6_RESEARCH_PROVIDER_RESPONSE_SHA256 = "902e8cd12fcd2ccdedc12dab46a3425dc01eee10c3a770b346941338bedc7a5e"
_D6_RESEARCH_PROVIDER_CONTRACT_ID = (
    "HITHINK-FINANCE-REST/4144c664/endpoints-prices@sha256:"
    "ba5d28a3078c63c7bbc46e8c96e84befbb9be720c1d0673aa5dfefc1ed6eaff9"
)


@dataclass(frozen=True, init=False)
class PaperResearchObservationInput:
    """Immutable, hash-pinned loader result for one display-only D6 input.

    The object stores canonical JSON rather than caller-owned mappings so a
    caller cannot change rows or provenance after resource assembly.  It is
    deliberately not a Snapshot and carries no Paper data eligibility.
    """

    manifest_sha256: str
    facts_json: str
    bars_json: str

    def __init__(self, *, manifest_sha256: str, facts_json: str, bars_json: str,
                 _token: object) -> None:
        if _token is not _PAPER_RESEARCH_OBSERVATION_INPUT_TOKEN:
            raise TypeError("PAPER_RESEARCH_OBSERVATION_INPUT_PRIVATE")
        object.__setattr__(self, "manifest_sha256", manifest_sha256)
        object.__setattr__(self, "facts_json", facts_json)
        object.__setattr__(self, "bars_json", bars_json)

    def facts(self) -> dict[str, Any]:
        value = json.loads(self.facts_json)
        if type(value) is not dict:
            raise PaperRuntimeResourceError("PAPER_RESEARCH_OBSERVATION_INPUT_INVALID")
        return value

    def bars(self) -> list[dict[str, Any]]:
        value = json.loads(self.bars_json)
        if type(value) is not list or any(type(row) is not dict for row in value):
            raise PaperRuntimeResourceError("PAPER_RESEARCH_OBSERVATION_INPUT_INVALID")
        return value


_PAPER_RESEARCH_OBSERVATION_INPUT_TOKEN = object()


def issue_paper_research_observation_input(
    loader_result: Mapping[str, Any], *, manifest_sha256: str,
) -> PaperResearchObservationInput:
    """Bind a Data loader result to the one coordinator-released D6 artifact.

    This accepts decoded output from ``load_research_input`` only.  It does
    not read files, accept a path, or widen source rights.  The exact manifest
    digest and every canonical row digest must match the released artifact.
    """
    if (
        type(loader_result) is not dict
        or type(manifest_sha256) is not str
        or manifest_sha256 != _D6_RESEARCH_MANIFEST_SHA256
    ):
        raise PaperRuntimeResourceError("PAPER_RESEARCH_OBSERVATION_INPUT_INVALID")
    manifest = loader_result.get("manifest")
    bars = loader_result.get("bars")
    if type(manifest) is not dict or type(bars) is not list or len(bars) != 20:
        raise PaperRuntimeResourceError("PAPER_RESEARCH_OBSERVATION_INPUT_INVALID")
    requested = manifest.get("requested_scope")
    route = manifest.get("route_identity")
    files = manifest.get("files")
    dispatch = (manifest.get("effective_upstream_request") or {}).get("dispatch_evidence")
    row_hashes = manifest.get("per_row_hashes")
    if (
        manifest.get("schema") != "D6-HITHINK-RESEARCH-SUCCESS/1"
        or manifest.get("acquisition_status") != "SUCCESS"
        or manifest.get("connection_use") != "RESEARCH_INPUT_ONLY"
        or manifest.get("display_only") is not True
        or manifest.get("paper_data_eligible") is not False
        or manifest.get("execution_evidence") is not False
        or manifest.get("rights_status") != "UNKNOWN"
        or manifest.get("publisher_available_at_status") != "UNKNOWN"
        or manifest.get("source_revision_status") != "UNKNOWN"
        or (manifest.get("data_quality") or {}).get("daily_bar_finality_status") != "UNKNOWN"
        or type(requested) is not dict
        or requested.get("symbol") != "600000.SH"
        or requested.get("interval") != "1d"
        or type(route) is not dict
        or route.get("provider_id") != "HITHINK_FINANCE_API"
        or route.get("provider_contract_id") != _D6_RESEARCH_PROVIDER_CONTRACT_ID
        or type(files) is not dict
        or type(files.get("canonical_bars")) is not dict
        or files["canonical_bars"].get("sha256") != _D6_RESEARCH_CANONICAL_BARS_SHA256
        or type(files.get("provider_response")) is not dict
        or files["provider_response"].get("sha256") != _D6_RESEARCH_PROVIDER_RESPONSE_SHA256
        or manifest.get("canonical_bars_sha256") != _D6_RESEARCH_CANONICAL_BARS_SHA256
        or manifest.get("provider_response_sha256") != _D6_RESEARCH_PROVIDER_RESPONSE_SHA256
        or type(dispatch) is not dict
        or dispatch.get("provider_id") != "HITHINK_FINANCE_API"
        or dispatch.get("contract_id") != _D6_RESEARCH_PROVIDER_CONTRACT_ID
        or dispatch.get("payload_hash") != _D6_RESEARCH_PROVIDER_RESPONSE_SHA256
        or dispatch.get("status") != 200
        or type(row_hashes) is not list
        or len(row_hashes) != len(bars)
    ):
        raise PaperRuntimeResourceError("PAPER_RESEARCH_OBSERVATION_INPUT_INVALID")

    normalized_hashes: list[dict[str, str]] = []
    normalized_bars: list[dict[str, Any]] = []
    last_date = ""
    for index, (row, expected) in enumerate(zip(bars, row_hashes, strict=True)):
        if type(row) is not dict or type(expected) is not dict:
            raise PaperRuntimeResourceError("PAPER_RESEARCH_OBSERVATION_INPUT_INVALID")
        try:
            encoded = json.dumps(
                row, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False,
            ).encode("utf-8")
        except (TypeError, ValueError):
            raise PaperRuntimeResourceError("PAPER_RESEARCH_OBSERVATION_INPUT_INVALID") from None
        row_sha = hashlib.sha256(encoded).hexdigest()
        timestamp = row.get("time")
        row_date = timestamp.split("T", 1)[0] if type(timestamp) is str else ""
        if (
            set(row) != {
                "close", "high", "low", "open", "provider_contract_id", "provider_id",
                "raw_row_sha256", "source", "source_available_at", "time", "upstream", "volume",
            }
            or row.get("provider_id") != "HITHINK_FINANCE_API"
            or row.get("provider_contract_id") != _D6_RESEARCH_PROVIDER_CONTRACT_ID
            or type(row.get("source")) is not str
            or type(row.get("open")) is not str
            or type(row.get("high")) is not str
            or type(row.get("low")) is not str
            or type(row.get("close")) is not str
            or type(row.get("volume")) is not int
            or row.get("raw_row_sha256") is not None
            or row.get("source_available_at") is not None
            or type(expected.get("row_date")) is not str
            or type(expected.get("canonical_sha256")) is not str
            or expected.get("canonical_sha256") != row_sha
            or expected.get("row_date") != row_date
            or row_date <= last_date
        ):
            raise PaperRuntimeResourceError("PAPER_RESEARCH_OBSERVATION_INPUT_INVALID")
        normalized_hashes.append({"row_date": row_date, "canonical_sha256": row_sha})
        normalized_bars.append(dict(row))
        last_date = row_date
    if normalized_hashes[0]["row_date"] != "2026-09-11" or normalized_hashes[-1]["row_date"] != "2026-10-16":
        raise PaperRuntimeResourceError("PAPER_RESEARCH_OBSERVATION_INPUT_INVALID")

    def timestamp_pair(raw: Any) -> dict[str, str]:
        if type(raw) is not dict or type(raw.get("shanghai")) is not str:
            raise PaperRuntimeResourceError("PAPER_RESEARCH_OBSERVATION_INPUT_INVALID")
        try:
            local = datetime.fromisoformat(raw["shanghai"])
        except ValueError:
            raise PaperRuntimeResourceError("PAPER_RESEARCH_OBSERVATION_INPUT_INVALID") from None
        if local.tzinfo is None or local.utcoffset() != timedelta(hours=8):
            raise PaperRuntimeResourceError("PAPER_RESEARCH_OBSERVATION_INPUT_INVALID")
        return {
            "shanghai": local.isoformat(),
            "utc": local.astimezone(timezone.utc).isoformat(),
        }

    acquisition = timestamp_pair(manifest.get("acquisition_started_at_local"))
    received = timestamp_pair(manifest.get("response_received_at_local"))
    try:
        if datetime.fromisoformat(acquisition["shanghai"]) >= datetime.fromisoformat(received["shanghai"]):
            raise ValueError
    except ValueError:
        raise PaperRuntimeResourceError("PAPER_RESEARCH_OBSERVATION_INPUT_INVALID") from None
    facts = {
        "schema": "D6-HITHINK-RESEARCH-SUCCESS/1",
        "connection_use": "RESEARCH_INPUT_ONLY",
        "provider_id": "HITHINK_FINANCE_API",
        "symbol": "600000.SH",
        "interval": "1d",
        "manifest_sha256": manifest_sha256,
        "row_count": len(normalized_hashes),
        "canonical_bars_sha256": _D6_RESEARCH_CANONICAL_BARS_SHA256,
        "provider_response_sha256": _D6_RESEARCH_PROVIDER_RESPONSE_SHA256,
        "per_row_hashes": normalized_hashes,
        "acquisition_started_at_local": acquisition,
        "response_received_at_local": received,
        "display_only": True,
        "rights_status": "UNKNOWN",
        "publisher_available_at_status": "UNKNOWN",
        "source_revision_status": "UNKNOWN",
        "daily_bar_finality_status": "UNKNOWN",
        "paper_data_eligible": False,
    }
    return PaperResearchObservationInput(
        manifest_sha256=manifest_sha256,
        facts_json=json.dumps(facts, ensure_ascii=True, sort_keys=True, separators=(",", ":")),
        bars_json=json.dumps(normalized_bars, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False),
        _token=_PAPER_RESEARCH_OBSERVATION_INPUT_TOKEN,
    )


_MODEL_QUALIFICATION_SCOPE_TOKEN = object()


@dataclass(frozen=True, init=False)
class ModelQualificationProbeScope:
    """Exact full-universe binding used to select a single non-trading probe member."""

    configuration_digest: str
    resource_binding_digest: str
    qualified_scope_digest: str
    universe_mode: str
    symbols: tuple[str, ...]
    probe_symbol: str
    catalog_digest: str | None
    _token: object = field(repr=False, compare=False)

    def __init__(
        self, *, configuration_digest: str, resource_binding_digest: str,
        qualified_scope_digest: str, universe_mode: str, symbols: tuple[str, ...],
        probe_symbol: str, catalog_digest: str | None, _token: object,
    ) -> None:
        if _token is not _MODEL_QUALIFICATION_SCOPE_TOKEN:
            raise TypeError("PAPER_MODEL_QUALIFICATION_SCOPE_PRIVATE")
        if (
            type(configuration_digest) is not str or re.fullmatch(r"[0-9a-f]{64}", configuration_digest) is None
            or type(resource_binding_digest) is not str or re.fullmatch(r"[0-9a-f]{64}", resource_binding_digest) is None
            or type(qualified_scope_digest) is not str or re.fullmatch(r"[0-9a-f]{64}", qualified_scope_digest) is None
            or type(universe_mode) is not str or universe_mode not in {"ALL_MARKET", "SELF_SELECTED"}
            or type(symbols) is not tuple or not symbols
            or any(type(symbol) is not str or not symbol for symbol in symbols)
            or len(set(symbols)) != len(symbols)
            or type(probe_symbol) is not str or probe_symbol not in symbols
            or (catalog_digest is not None and (
                type(catalog_digest) is not str or len(catalog_digest) != 64
            ))
        ):
            raise ValueError("PAPER_CONFIG6_PIT_SOURCE_SCOPE_NOT_QUALIFIED")
        for name, value in (
            ("configuration_digest", configuration_digest),
            ("resource_binding_digest", resource_binding_digest),
            ("qualified_scope_digest", qualified_scope_digest),
            ("universe_mode", universe_mode),
            ("symbols", tuple(symbols)),
            ("probe_symbol", probe_symbol),
            ("catalog_digest", catalog_digest),
            ("_token", _token),
        ):
            object.__setattr__(self, name, value)

_ALL_MARKET_SCOPE_RIGHTS_TOKEN = object()
_ALL_MARKET_SCOPE_SOURCE_TOKEN = object()


def _is_four_board_catalog_binding(value: Mapping[str, Any]) -> bool:
    """Recognize only account-validated, explicitly identified directory owners."""
    provider_id = value.get("provider_id")
    expected_identity = (
        FOUR_BOARD_DIRECTORY_SOURCE_IDENTITY
        if provider_id == FOUR_BOARD_DIRECTORY_PROVIDER_ID
        else FOUR_BOARD_TUSHARE_DIRECTORY_SOURCE_IDENTITY
        if provider_id == FOUR_BOARD_TUSHARE_DIRECTORY_PROVIDER_ID
        else FOUR_BOARD_FREE_BSE_DIRECTORY_SOURCE_IDENTITY
        if provider_id == FOUR_BOARD_FREE_BSE_DIRECTORY_PROVIDER_ID
        else FOUR_BOARD_OFFICIAL_BSE_DIRECTORY_SOURCE_IDENTITY
        if provider_id == FOUR_BOARD_OFFICIAL_BSE_DIRECTORY_PROVIDER_ID
        else None
    )
    return bool(
        value.get("schema") == FOUR_BOARD_DIRECTORY_SCHEMA
        and value.get("market") == FOUR_BOARD_DIRECTORY_MARKET
        and expected_identity is not None
        and value.get("source_identity") == expected_identity
    )


@dataclass(frozen=True, init=False)
class _AllMarketScopeSource:
    catalog_digest: str
    source_generation: int
    rights_generation: int
    evidence_digest: str
    qualification: str

    def __init__(
        self, *, catalog_digest: str, source_generation: int,
        rights_generation: int, evidence_digest: str,
        qualification: str, _token: object,
    ) -> None:
        if _token is not _ALL_MARKET_SCOPE_SOURCE_TOKEN:
            raise TypeError("PAPER_CONFIG6_ALL_MARKET_SCOPE_SOURCE_PRIVATE")
        if (
            type(catalog_digest) is not str or len(catalog_digest) != 64
            or type(source_generation) is not int or source_generation < 1
            or type(rights_generation) is not int or rights_generation < 1
            or type(evidence_digest) is not str or len(evidence_digest) != 64
            or re.fullmatch(r"[0-9a-f]{64}", evidence_digest) is None
            or type(qualification) is not str or qualification not in {"SOURCE", "CONTROLLED", "PERSONAL_RESEARCH"}
        ):
            raise ValueError("PAPER_CONFIG6_ALL_MARKET_SCOPE_SOURCE_INVALID")
        for name, value in (
            ("catalog_digest", catalog_digest), ("source_generation", source_generation),
            ("rights_generation", rights_generation), ("evidence_digest", evidence_digest),
            ("qualification", qualification),
        ):
            object.__setattr__(self, name, value)


_AUDITED_ALL_MARKET_SCOPE_SOURCES: Mapping[str, _AllMarketScopeSource] = MappingProxyType({})


@dataclass(frozen=True, init=False)
class _AllMarketScopeRightsCapability:
    _owner_ref: Callable[[], Any]
    _resources_ref: Callable[[], Any]
    _application_ref: Callable[[], Any]
    _runtime_ref: Callable[[], Any]
    _lease_ref: Callable[[], Any]
    _lease_nonce: object
    _policy_ref: Callable[[], Any]
    _token: object
    _capability_id: int
    catalog_digest: str
    source_generation: int
    rights_generation: int
    revocation_generation: int
    owner_generation: int
    configuration_digest: str
    resource_binding_digest: str
    qualified_scope_digest: str
    symbols: tuple[str, ...]
    evidence_digest: str
    qualification: str

    def __init__(
        self, *, owner, resources, application, profile_lease, execution_policy,
        source, owner_generation: int, revocation_generation: int,
        configuration_digest: str, resource_binding_digest: str,
        qualified_scope_digest: str, symbols: tuple[str, ...], _token: object,
    ) -> None:
        if _token is not _ALL_MARKET_SCOPE_RIGHTS_TOKEN:
            raise TypeError("PAPER_CONFIG6_ALL_MARKET_SCOPE_RIGHTS_PRIVATE")
        for name, value in (
            ("_owner_ref", weakref.ref(owner)), ("_resources_ref", weakref.ref(resources)),
            ("_application_ref", weakref.ref(application)),
            ("_runtime_ref", weakref.ref(application._runtime)),
            ("_lease_ref", weakref.ref(profile_lease)),
            ("_lease_nonce", profile_lease._close_lease_nonce),
            ("_policy_ref", weakref.ref(execution_policy)), ("_token", _token),
            ("_capability_id", id(self)),
            ("catalog_digest", source.catalog_digest),
            ("source_generation", source.source_generation),
            ("rights_generation", source.rights_generation),
            ("revocation_generation", revocation_generation),
            ("owner_generation", owner_generation),
            ("configuration_digest", configuration_digest),
            ("resource_binding_digest", resource_binding_digest),
            ("qualified_scope_digest", qualified_scope_digest),
            ("symbols", tuple(symbols)), ("evidence_digest", source.evidence_digest),
            ("qualification", source.qualification),
        ):
            object.__setattr__(self, name, value)

@dataclass(frozen=True)
class AllMarketRuntimeScopeStatus:
    state: str
    code: str
    configuration_digest: str
    resources_scope_digest: str
    qualified_scope_digest: str = ""
    qualification: str = "NOT_QUALIFIED"


def _all_market_scope_use_allowed(status) -> bool:
    return type(status) is AllMarketRuntimeScopeStatus and (
        (status.state == "READY" and status.qualification == "SOURCE")
        or (status.state == "PERSONAL_RESEARCH" and status.qualification == "PERSONAL_RESEARCH")
    )


class _AllMarketResearchScopeResolver:
    """Select a bounded, ledger-aware deep-research scope for ALL_MARKET."""

    def __init__(
        self,
        *,
        symbols: tuple[str, ...],
        catalog_binding: Mapping[str, Any],
        quote_provider_factory: Callable[[], Any],
        clock: Callable[[], ClockReading],
        model_client: BudgetedModelClient,
        research_universe_max: int,
        snapshot_ready: bool,
        observation_interval_seconds: int = 60,
        exclude_symbols: tuple[str, ...] = (),
        daily_close_screening: bool = False,
        personal_policy_assert_current: Callable[[], Mapping[str, Any]] | None = None,
    ) -> None:
        if type(daily_close_screening) is not bool:
            raise ValueError("daily close screening mode must be boolean")
        self._daily_close_screening = daily_close_screening
        if personal_policy_assert_current is not None and (not daily_close_screening or not callable(personal_policy_assert_current)):
            raise ValueError("personal scope requires the original daily policy")
        self._personal_policy_assert_current = personal_policy_assert_current
        self._personal_scope_source = None
        self._symbols = symbols
        self._four_board_authorization = _is_four_board_catalog_binding(catalog_binding)
        self._expected_quote_provider_id = (
            FOUR_BOARD_SPOT_PROVIDER_ID
            if self._four_board_authorization else EASTMONEY_DIRECTORY_PROVIDER_ID
        )
        if personal_policy_assert_current is not None:
            from aq_next.data.tencent_spot_quotes import PROVIDER_ID

            self._expected_quote_provider_id = PROVIDER_ID
        self._quote_unsupported_symbols = tuple(
            symbol for symbol in symbols
            if (match := _ALL_MARKET_SYMBOL.fullmatch(symbol)) is not None
            and match.group("exchange") not in (
                {"SH", "SZ", "BJ"} if self._four_board_authorization or personal_policy_assert_current is not None else {"SH", "SZ"}
            )
        )
        # Keep an immutable canonical copy so later scope metadata and model
        # qualification consume the same full source identity and partitions.
        self._catalog_binding_json = json.dumps(
            dict(catalog_binding), ensure_ascii=True, sort_keys=True,
            separators=(",", ":"), allow_nan=False,
        )
        self._catalog_binding = MappingProxyType(
            json.loads(self._catalog_binding_json),
        )
        self._quote_provider_factory = quote_provider_factory
        self._clock = clock
        self._client = model_client
        self._research_universe_max = research_universe_max
        self._snapshot_ready = snapshot_ready
        if type(observation_interval_seconds) is not int or not 30 <= observation_interval_seconds <= 300:
            raise ValueError("observation interval is outside the configured bounds")
        self._observation_interval_seconds = observation_interval_seconds
        self._exclude_symbols = frozenset(exclude_symbols)
        self._schedule: Any | None = None
        self._last_scope_metadata: Mapping[str, Any] | None = None
        self._state_lock = RLock()
        self._observation_lock = Lock()
        self._next_observation_monotonic = 0.0
        self._directory: Any | None = None
        self._observation_ok = False
        self._observation_error: str | None = None
        self._observation_metadata: dict[str, Any] = {}
        self._observation_session_identity: tuple[str, str] | None = None
        self._observation_clock_readings: tuple[ClockReading, ClockReading] | None = None
        self._last_clock_reading: ClockReading | None = None
        self._resources_ref: Callable[[], Any] | None = None
        self._scope_rights_lock = RLock()
        self._scope_rights_generation = 1
        self._scope_rights_revocation_generation = 0
        self._scope_rights_issued: dict[int, _AllMarketScopeRightsCapability] = {}
        self._scope_rights_revoked: set[int] = set()
        self._scope_rights_capability: _AllMarketScopeRightsCapability | None = None
        self._scope_rights_context: dict[str, Any] | None = None

    def _authorization_catalog_metadata(self) -> dict[str, Any]:
        value = {
            "authorization_catalog_digest": self._catalog_binding.get("catalog_digest"),
            "authorization_symbols_digest": self._catalog_binding.get("symbols_digest"),
            "authorization_catalog_binding": json.loads(self._catalog_binding_json),
        }
        if self._personal_policy_assert_current is not None:
            value.update(
                qualification="PERSONAL_RESEARCH", third_party_rights="UNKNOWN", source_authorization=False,
                quote_coverage_scope="EXPLICIT_REQUESTED_SYMBOLS_ONLY", quote_requested_count=len(self._symbols),
                quote_reported_total=None,
            )
        return value

    def bind_schedule(self, schedule: Any) -> None:
        self._schedule = schedule

    def _bind_resources(self, resources) -> None:
        current = self._resources_ref() if self._resources_ref is not None else None
        if current is not None and current is not resources:
            raise PaperRuntimeResourceError("PAPER_CONFIG6_ALL_MARKET_SCOPE_OWNER_REBOUND")
        self._resources_ref = weakref.ref(resources)

    def _current_scope_source(self, catalog_digest):
        """Use the original scope table; personal policy is never a SOURCE entry."""
        check = self._personal_policy_assert_current
        if check is None:
            return _AUDITED_ALL_MARKET_SCOPE_SOURCES.get(catalog_digest)
        resources = self._resources_ref() if self._resources_ref is not None else None
        if (resources is None or resources.research_scope_resolver is not self
                or resources.personal_research_policy_assert_current is not check
                or not self._daily_close_screening or catalog_digest != self._catalog_binding.get("catalog_digest")):
            raise PaperRuntimeResourceError("PERSONAL_RESEARCH_POLICY_REVOKED")
        from aq_next.data.personal_research_policy import PERSONAL_LOCAL_RESEARCH, research_policy_metadata
        from aq_next.data.paper_market_data import ObservedPaperMarketData

        policy = check()
        market = getattr(resources.snapshot_resolver, "__self__", None)
        if (type(market) is not ObservedPaperMarketData or tuple(market.symbols) != self._symbols
                or policy != research_policy_metadata(PERSONAL_LOCAL_RESEARCH)):
            raise PaperRuntimeResourceError("PERSONAL_RESEARCH_POLICY_UNAVAILABLE")
        evidence = hashlib.sha256(json.dumps({
            "schema": "AQN-PERSONAL-EXPLICIT-SPOT-SCOPE/1", "catalog_binding": dict(self._catalog_binding),
            "symbols": self._symbols, "policy": policy, "source_revision": market._provider_factories[0].source_revision,
            "purpose": "SPOT_LAYERED_SCREENING_ONLY", "quote_provider_id": self._expected_quote_provider_id,
            "third_party_rights": "UNKNOWN", "execution_authority": False,
        }, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        with self._scope_rights_lock:
            if self._personal_scope_source is None:
                self._personal_scope_source = _AllMarketScopeSource(
                    catalog_digest=catalog_digest, source_generation=market._qualification_source_rights_generation + 1,
                    rights_generation=1, evidence_digest=evidence, qualification="PERSONAL_RESEARCH",
                    _token=_ALL_MARKET_SCOPE_SOURCE_TOKEN,
                )
            if self._personal_scope_source.evidence_digest != evidence:
                raise PaperRuntimeResourceError("PERSONAL_RESEARCH_POLICY_REVOKED")
            return self._personal_scope_source

    def _validated_scope_inputs(
        self, *, resources, application, profile_lease, execution_policy,
        configuration_digest: str, resources_scope_digest: str,
    ) -> ModelQualificationProbeScope:
        if (
            self._resources_ref is None or self._resources_ref() is not resources
            or getattr(resources, "research_scope_resolver", None) is not self
            or type(configuration_digest) is not str or len(configuration_digest) != 64
            or type(resources_scope_digest) is not str or len(resources_scope_digest) != 64
        ):
            raise PaperRuntimeResourceError("PAPER_CONFIG6_ALL_MARKET_SCOPE_BINDING_MISMATCH")
        scope = PaperRuntimeResources.model_qualification_probe_scope(
            resources,
            application=application, profile_lease=profile_lease,
            execution_policy=execution_policy,
        )
        if (
            type(scope) is not ModelQualificationProbeScope
            or scope.configuration_digest != configuration_digest
            or scope.resource_binding_digest != resources_scope_digest
            or scope.universe_mode != "ALL_MARKET"
            or scope.symbols != self._symbols
            or scope.catalog_digest != self._catalog_binding.get("catalog_digest")
            or self._daily_close_screening != (
                getattr(getattr(application, "_spec", None), "account_configuration_schema", None)
                == "AQN-PAPER-ACCOUNT-CONFIG/7"
            )
        ):
            raise PaperRuntimeResourceError("PAPER_CONFIG6_ALL_MARKET_SCOPE_BINDING_MISMATCH")
        return scope

    def issue_runtime_scope_rights(
        self, *, resources, application, profile_lease, execution_policy,
        configuration_digest: str, resources_scope_digest: str,
    ) -> _AllMarketScopeRightsCapability | None:
        """Issue a local-only scope-use capability from the audited module catalog."""
        scope = _AllMarketResearchScopeResolver._validated_scope_inputs(
            self,
            resources=resources, application=application, profile_lease=profile_lease,
            execution_policy=execution_policy, configuration_digest=configuration_digest,
            resources_scope_digest=resources_scope_digest,
        )
        source = self._current_scope_source(str(scope.catalog_digest))
        if type(source) is not _AllMarketScopeSource or source.catalog_digest != scope.catalog_digest:
            return None
        with self._scope_rights_lock:
            capability = _AllMarketScopeRightsCapability(
                owner=self, resources=resources, application=application,
                profile_lease=profile_lease, execution_policy=execution_policy,
                source=source, owner_generation=self._scope_rights_generation,
                revocation_generation=self._scope_rights_revocation_generation,
                configuration_digest=configuration_digest,
                resource_binding_digest=resources_scope_digest,
                qualified_scope_digest=scope.qualified_scope_digest,
                symbols=scope.symbols, _token=_ALL_MARKET_SCOPE_RIGHTS_TOKEN,
            )
            self._scope_rights_issued[capability._capability_id] = capability
            self._scope_rights_capability = capability
            self._scope_rights_context = {
                "resources": resources, "application": application,
                "profile_lease": profile_lease, "execution_policy": execution_policy,
                "configuration_digest": configuration_digest,
                "resources_scope_digest": resources_scope_digest,
            }
            return capability

    def revalidate_runtime_scope_rights(
        self, capability, *, resources, application, profile_lease, execution_policy,
        configuration_digest: str, resources_scope_digest: str,
    ) -> _AllMarketScopeRightsCapability:
        scope = _AllMarketResearchScopeResolver._validated_scope_inputs(
            self,
            resources=resources, application=application, profile_lease=profile_lease,
            execution_policy=execution_policy, configuration_digest=configuration_digest,
            resources_scope_digest=resources_scope_digest,
        )
        if (
            type(capability) is not _AllMarketScopeRightsCapability
            or capability._token is not _ALL_MARKET_SCOPE_RIGHTS_TOKEN
            or capability._owner_ref() is not self
            or capability._resources_ref() is not resources
            or capability._application_ref() is not application
            or capability._runtime_ref() is not getattr(application, "_runtime", None)
            or capability._lease_ref() is not profile_lease
            or capability._lease_nonce is not getattr(profile_lease, "_close_lease_nonce", None)
            or capability._policy_ref() is not execution_policy
            or capability.configuration_digest != configuration_digest
            or capability.resource_binding_digest != resources_scope_digest
            or capability.qualified_scope_digest != scope.qualified_scope_digest
            or capability.symbols != scope.symbols
            or capability.catalog_digest != scope.catalog_digest
        ):
            raise PaperRuntimeResourceError("PAPER_CONFIG6_ALL_MARKET_SOURCE_RIGHTS_REVOKED")
        source = self._current_scope_source(capability.catalog_digest)
        with self._scope_rights_lock:
            if (
                self._scope_rights_issued.get(capability._capability_id) is not capability
                or capability._capability_id in self._scope_rights_revoked
                or capability.owner_generation != self._scope_rights_generation
                or capability.revocation_generation != self._scope_rights_revocation_generation
                or type(source) is not _AllMarketScopeSource
                or source.source_generation != capability.source_generation
                or source.rights_generation != capability.rights_generation
                or source.evidence_digest != capability.evidence_digest
                or source.qualification != capability.qualification
            ):
                raise PaperRuntimeResourceError("PAPER_CONFIG6_ALL_MARKET_SOURCE_RIGHTS_REVOKED")
        return capability

    def revoke_runtime_scope_rights(self, capability) -> None:
        if (
            type(capability) is not _AllMarketScopeRightsCapability
            or capability._token is not _ALL_MARKET_SCOPE_RIGHTS_TOKEN
            or capability._owner_ref() is not self
        ):
            raise PaperRuntimeResourceError("PAPER_CONFIG6_ALL_MARKET_SCOPE_RIGHTS_INVALID")
        with self._scope_rights_lock:
            if self._scope_rights_issued.get(capability._capability_id) is not capability:
                raise PaperRuntimeResourceError("PAPER_CONFIG6_ALL_MARKET_SCOPE_RIGHTS_INVALID")
            self._scope_rights_revoked.add(capability._capability_id)
            self._scope_rights_revocation_generation += 1
            if self._scope_rights_capability is capability:
                self._scope_rights_capability = None
                self._scope_rights_context = None

    def revoke_all_runtime_scope_rights(self) -> None:
        with self._scope_rights_lock:
            self._scope_rights_generation += 1
            self._scope_rights_revocation_generation += 1
            self._scope_rights_revoked.update(self._scope_rights_issued)
            self._scope_rights_capability = None
            self._scope_rights_context = None

    def _cached_source_rights_status(self) -> AllMarketRuntimeScopeStatus:
        with self._scope_rights_lock:
            capability = self._scope_rights_capability
            context = dict(self._scope_rights_context) if self._scope_rights_context else None
        if capability is None or context is None:
            return AllMarketRuntimeScopeStatus(
                "NOT_READY", "PAPER_CONFIG6_ALL_MARKET_SOURCE_RIGHTS_NOT_READY",
                "", "", "", "NOT_QUALIFIED",
            )
        try:
            current = _AllMarketResearchScopeResolver.revalidate_runtime_scope_rights(
                self, capability, **context,
            )
            if current.qualification not in {"SOURCE", "PERSONAL_RESEARCH"}:
                raise PaperRuntimeResourceError("PAPER_CONFIG6_ALL_MARKET_SOURCE_RIGHTS_NOT_READY")
            return AllMarketRuntimeScopeStatus(
                "PERSONAL_RESEARCH" if current.qualification == "PERSONAL_RESEARCH" else "READY",
                "PERSONAL_RESEARCH_SCOPE_USE_ALLOWED" if current.qualification == "PERSONAL_RESEARCH" else "PAPER_CONFIG6_ALL_MARKET_SOURCE_RIGHTS_VERIFIED",
                current.configuration_digest, current.resource_binding_digest,
                current.qualified_scope_digest, current.qualification,
            )
        except Exception:
            return AllMarketRuntimeScopeStatus(
                "NOT_READY", "PAPER_CONFIG6_ALL_MARKET_SOURCE_RIGHTS_NOT_READY",
                capability.configuration_digest, capability.resource_binding_digest,
                capability.qualified_scope_digest, capability.qualification,
            )

    def inspect_runtime_scope(
        self, *, catalog_binding: Mapping[str, Any], configuration_digest: str,
        resources_scope_digest: str, resources, application, profile_lease,
        execution_policy, issue_rights: bool = False,
    ) -> AllMarketRuntimeScopeStatus:
        """Read or explicitly issue this same scope owner's static use right.

        Neither path opens the directory reader or refreshes the clock. Dynamic
        quote screening remains a later, separately bounded consumer operation.
        """
        if (
            not isinstance(catalog_binding, Mapping)
            or dict(catalog_binding) != self._catalog_binding
        ):
            return AllMarketRuntimeScopeStatus(
                "NOT_READY", "PAPER_CONFIG6_ALL_MARKET_SCOPE_BINDING_MISMATCH",
                str(configuration_digest), str(resources_scope_digest), "", "NOT_QUALIFIED",
            )
        try:
            scope = _AllMarketResearchScopeResolver._validated_scope_inputs(
                self,
                resources=resources, application=application,
                profile_lease=profile_lease, execution_policy=execution_policy,
                configuration_digest=configuration_digest,
                resources_scope_digest=resources_scope_digest,
            )
            if issue_rights:
                capability = _AllMarketResearchScopeResolver.issue_runtime_scope_rights(
                    self,
                    resources=resources, application=application,
                    profile_lease=profile_lease, execution_policy=execution_policy,
                    configuration_digest=configuration_digest,
                    resources_scope_digest=resources_scope_digest,
                )
                if capability is None:
                    raise PaperRuntimeResourceError("PAPER_CONFIG6_ALL_MARKET_SOURCE_RIGHTS_NOT_READY")
            else:
                with self._scope_rights_lock:
                    capability = self._scope_rights_capability
                if capability is None:
                    raise PaperRuntimeResourceError("PAPER_CONFIG6_ALL_MARKET_SOURCE_RIGHTS_NOT_READY")
            current = _AllMarketResearchScopeResolver.revalidate_runtime_scope_rights(
                self,
                capability, resources=resources, application=application,
                profile_lease=profile_lease, execution_policy=execution_policy,
                configuration_digest=configuration_digest,
                resources_scope_digest=resources_scope_digest,
            )
            state = ("PERSONAL_RESEARCH" if current.qualification == "PERSONAL_RESEARCH"
                     else "READY" if current.qualification == "SOURCE" else "NOT_READY")
            code = (
                "PERSONAL_RESEARCH_SCOPE_USE_ALLOWED" if state == "PERSONAL_RESEARCH"
                else "PAPER_CONFIG6_ALL_MARKET_SOURCE_RIGHTS_VERIFIED"
                if state == "READY"
                else "PAPER_CONFIG6_ALL_MARKET_SOURCE_RIGHTS_NOT_READY"
            )
            return AllMarketRuntimeScopeStatus(
                state, code, configuration_digest, resources_scope_digest,
                scope.qualified_scope_digest, current.qualification,
            )
        except Exception as exc:
            code = getattr(exc, "code", None)
            if code not in {
                "PAPER_CONFIG6_ALL_MARKET_SCOPE_BINDING_MISMATCH",
                "PAPER_CONFIG6_ALL_MARKET_SOURCE_RIGHTS_REVOKED",
                "PAPER_CONFIG6_ALL_MARKET_SOURCE_RIGHTS_NOT_READY",
                "PAPER_CONFIG6_PIT_SOURCE_SCOPE_NOT_QUALIFIED",
                "PAPER_PHASE_SELECTION_RESOURCES_SCOPE_INVALID",
            }:
                code = "PAPER_CONFIG6_ALL_MARKET_SOURCE_RIGHTS_NOT_READY"
            return AllMarketRuntimeScopeStatus(
                "NOT_READY", code, configuration_digest, resources_scope_digest,
                "", "NOT_QUALIFIED",
            )
    @property
    def last_scope_metadata(self) -> Mapping[str, Any] | None:
        with self._state_lock:
            value = self._last_scope_metadata or self._observation_metadata
            return dict(value) if value else None

    def _clock_session(
        self, reading: Any, *, schedule: Any | None = None,
    ) -> tuple[str | None, str | None]:
        if (not isinstance(reading, ClockReading)
                or not isinstance(reading.lower, datetime)
                or not isinstance(reading.upper, datetime)
                or reading.lower.tzinfo is None or reading.upper.tzinfo is None
                or reading.upper < reading.lower):
            return None, "WAITING_CLOCK"
        lower = reading.lower.astimezone(_SHANGHAI)
        upper = reading.upper.astimezone(_SHANGHAI)
        if lower.date() != upper.date():
            return None, "WAITING_CLOCK"
        selected_schedule = self._schedule if schedule is None else schedule
        if (selected_schedule is None
                or lower.date().isoformat() not in selected_schedule.trading_days):
            return None, "OUTSIDE_SESSION"
        day = lower.date()
        if self._daily_close_screening:
            from aq_next.execution.daily_data_time import daily_completion_datetime

            # D020 uses an actual postclose SPOT directory for turnover only.
            # The original trading calendar still selects the market day;
            # complete daily bars and their rights remain a later prerequisite.
            if lower >= daily_completion_datetime(day, _SHANGHAI):
                return "DAILY_CLOSE", None
            return None, "OUTSIDE_SESSION"
        sessions = (
            ("AM", datetime.combine(day, datetime.strptime("09:30", "%H:%M").time(), _SHANGHAI),
             datetime.combine(day, datetime.strptime("11:30", "%H:%M").time(), _SHANGHAI)),
            ("PM", datetime.combine(day, datetime.strptime("13:00", "%H:%M").time(), _SHANGHAI),
             datetime.combine(day, datetime.strptime("15:00", "%H:%M").time(), _SHANGHAI)),
        )
        for name, start, end in sessions:
            if lower >= start and upper < end:
                return name, None
        return None, "OUTSIDE_SESSION"

    @staticmethod
    def _clock_regressed(reading: ClockReading, floor: ClockReading | None) -> bool:
        return bool(floor is not None and (
            reading.lower < floor.lower or reading.upper < floor.upper
        ))

    def _set_observation_error(self, code: str, *, fetch_started_at=None, fetch_completed_at=None) -> None:
        with self._state_lock:
            self._observation_ok = False
            self._observation_error = code
            self._observation_session_identity = None
            self._observation_clock_readings = None
            self._observation_metadata = {
                **self._observation_metadata,
                "schema": "AQN-ALL-MARKET-RESEARCH-SCOPE/1",
                **self._authorization_catalog_metadata(),
                "status": code if code in {"WAITING_CLOCK", "OUTSIDE_SESSION"} else "WAITING_MARKET_DATA",
                "reason_code": code,
                "quote_coverage": "INCOMPLETE",
                "quote_error_code": code,
                "quote_provider_id": self._expected_quote_provider_id,
                "unsupported_exchange_symbol_count": len(self._quote_unsupported_symbols),
                "unsupported_exchange_samples": list(self._quote_unsupported_symbols[:32]),
                "quote_snapshot_digest": None,
                "quote_screen_schema": None,
                "quote_observed_at": None,
                "quote_raw_count": 0,
                "matched_count": 0,
                "fresh_count": 0,
                "missing_count": len(self._symbols),
                "stale_count": 0,
                "invalid_count": 0,
                "unauthorized_count": 0,
                "missing_symbol_samples": list(self._symbols[:32]),
                "reason_counts": [],
                "source_time_min": None,
                "source_time_max": None,
                "source_coverage": [],
                "source_gaps": [],
                "paper_data_eligible": False,
                "execution_authority": False,
                "fetch_started_at": fetch_started_at,
                "fetch_completed_at": fetch_completed_at,
                "screened_at": None,
                "cache_hit": False,
            }

    def observe_due(
        self,
        ledger_snapshot: Mapping[str, Any],
        *,
        reading: ClockReading,
        observation_epoch: int | None = None,
        epoch_is_current: Callable[[int], bool] | None = None,
    ) -> Mapping[str, Any]:
        """Refresh the bounded spot directory once when the cheap timer is due."""
        rights_status = self._cached_source_rights_status()
        if not _all_market_scope_use_allowed(rights_status):
            self._set_observation_error(rights_status.code)
            return {"status": rights_status.code, "reason_code": rights_status.code}
        if not isinstance(ledger_snapshot, Mapping):
            raise PaperRuntimeResourceError("PAPER_LEDGER_RISK_SCOPE_INVALID")
        if not self._observation_lock.acquire(blocking=False):
            return {"status": "OBSERVATION_IN_PROGRESS"}
        try:
            now = time.monotonic()
            if now < self._next_observation_monotonic:
                return {"status": "NOT_DUE"}
            self._next_observation_monotonic = now + self._observation_interval_seconds
            with self._state_lock:
                floor = self._last_clock_reading
            session, code = self._clock_session(reading)
            if code is None and self._clock_regressed(reading, floor):
                code = "WAITING_CLOCK"
            if code is not None:
                if code in {"WAITING_CLOCK", "OUTSIDE_SESSION"}:
                    self._set_observation_error(code)
                return {"status": code, "reason_code": code}
            pre_local = reading.lower.astimezone(_SHANGHAI)
            observation_identity = (pre_local.date().isoformat(), session)
            started_at = reading.upper.astimezone(_SHANGHAI).isoformat()
            try:
                directory = self._quote_provider_factory().fetch_directory()
                from aq_next.data.tencent_spot_quotes import TencentQuoteSnapshot

                is_four_board_snapshot = (
                    getattr(directory, "schema", None) == FOUR_BOARD_SPOT_SCHEMA
                    or type(directory) is TencentQuoteSnapshot and self._personal_policy_assert_current is not None
                )
                if ((getattr(directory, "complete", None) is not True
                     and not is_four_board_snapshot)
                        or type(getattr(directory, "rows", None)) is not tuple):
                    raise PaperRuntimeResourceError("DIRECTORY_INCOMPLETE")
            except Exception as exc:
                fetch_error = getattr(exc, "code", None)
                if type(fetch_error) is not str or not fetch_error:
                    fetch_error = type(exc).__name__
                directory = None
            else:
                fetch_error = None
            try:
                completed_reading = self._clock()
            except Exception:
                completed_reading = None
            completed_at = (
                completed_reading.upper.astimezone(_SHANGHAI).isoformat()
                if isinstance(completed_reading, ClockReading) else None
            )
            completed_session, completed_code = self._clock_session(completed_reading)
            completed_identity = None
            if isinstance(completed_reading, ClockReading) and completed_session is not None:
                completed_identity = (
                    completed_reading.lower.astimezone(_SHANGHAI).date().isoformat(),
                    completed_session,
                )
            if (completed_code is None and (
                    self._clock_regressed(completed_reading, reading)
                    or self._clock_regressed(completed_reading, floor)
                    or completed_identity != observation_identity)):
                completed_code = "WAITING_CLOCK"
            if completed_code is not None:
                self._set_observation_error(
                    completed_code, fetch_started_at=started_at, fetch_completed_at=completed_at
                )
                return {"status": completed_code, "reason_code": completed_code}
            if epoch_is_current is not None and (
                observation_epoch is None or not epoch_is_current(observation_epoch)
            ):
                self._set_observation_error(
                    "AUTO_RESEARCH_SUPERSEDED", fetch_started_at=started_at,
                    fetch_completed_at=completed_at,
                )
                return {"status": "AUTO_RESEARCH_SUPERSEDED"}
            if fetch_error is not None or directory is None:
                code = fetch_error or "QUOTE_SOURCE_UNAVAILABLE"
                self._set_observation_error(
                    code, fetch_started_at=started_at, fetch_completed_at=completed_at
                )
                with self._state_lock:
                    self._last_clock_reading = completed_reading
                return {"status": "WAITING_MARKET_DATA", "reason_code": code}
            try:
                screen = self._screen_authorized_directory(
                    directory,
                    as_of=completed_reading.upper.astimezone(_SHANGHAI),
                )
            except Exception as exc:
                code = getattr(exc, "code", None)
                if type(code) is not str or not code:
                    code = type(exc).__name__
                self._set_observation_error(
                    code, fetch_started_at=started_at, fetch_completed_at=completed_at,
                )
                with self._state_lock:
                    self._last_clock_reading = completed_reading
                return {"status": "WAITING_MARKET_DATA", "reason_code": code}
            projection = {
                "schema": "AQN-ALL-MARKET-RESEARCH-SCOPE/1",
                **{name: screen[name] for name in (
                    "market_input_day", "knowledge_cutoff", "complete_daily_bar", "quote_input_kind",
                ) if name in screen},
                **self._authorization_catalog_metadata(),
                "status": screen["status"],
                "reason_code": screen["reason_code"],
                "quote_coverage": screen["coverage"],
                "quote_snapshot_digest": screen["quote_snapshot_digest"],
                "quote_screen_schema": screen["schema"],
                "quote_provider_id": screen["quote_provider_id"],
                "quote_observed_at": screen["quote_observed_at"],
                "source_coverage": screen.get("source_coverage", []),
                "source_gaps": screen.get("source_gaps", []),
                "paper_data_eligible": screen.get("paper_data_eligible", False),
                "execution_authority": screen.get("execution_authority", False),
                "quote_raw_count": screen["quote_raw_count"],
                "matched_count": screen["matched_count"],
                "fresh_count": screen["fresh_count"],
                "missing_count": screen["missing_count"],
                "stale_count": screen["stale_count"],
                "invalid_count": screen["invalid_count"],
                "unauthorized_count": screen["unauthorized_count"],
                "missing_symbol_samples": screen["missing_symbol_samples"],
                "reason_counts": screen["reason_counts"],
                "unsupported_exchange_symbol_count": screen[
                    "unsupported_exchange_symbol_count"
                ],
                "unsupported_exchange_samples": screen["unsupported_exchange_samples"],
                "source_time_min": screen["source_time_min"],
                "source_time_max": screen["source_time_max"],
                "fetch_started_at": started_at,
                "fetch_completed_at": completed_at,
                "screened_at": completed_at,
                "cache_hit": False,
            }
            with self._state_lock:
                self._directory = directory
                self._observation_ok = True
                self._observation_error = None
                self._observation_session_identity = completed_identity
                self._observation_clock_readings = (reading, completed_reading)
                self._observation_metadata = projection
                self._last_clock_reading = completed_reading
            return {"status": "OBSERVED", "quote_coverage": projection["quote_coverage"]}
        finally:
            self._observation_lock.release()

    @staticmethod
    def _symbol_from_instrument(value: Any) -> str | None:
        if type(value) is not str:
            return None
        match = _ALL_MARKET_INSTRUMENT.fullmatch(value)
        return f"{match.group('code')}.{match.group('exchange')}" if match else None

    def _screen_authorized_directory(
        self, directory: Any, *, as_of: datetime,
    ) -> dict[str, Any]:
        """Screen exact four-board spot snapshots or retain the legacy SH/SZ contract."""
        catalog_digest = str(self._catalog_binding.get("catalog_digest", ""))
        from aq_next.data.tencent_spot_quotes import TencentQuoteSnapshot, validate_tencent_quote_snapshot

        personal = self._personal_policy_assert_current is not None
        if personal:
            self._current_scope_source(catalog_digest)
            resources = self._resources_ref()
            if (type(directory) is not TencentQuoteSnapshot or directory.requested_symbols != self._symbols
                    or directory.source_revision != resources.snapshot_resolver.__self__._provider_factories[0].source_revision):
                raise PaperRuntimeResourceError("PERSONAL_RESEARCH_QUOTE_SOURCE_MISMATCH")
            validate_tencent_quote_snapshot(directory)
        elif type(directory) is TencentQuoteSnapshot:
            raise PaperRuntimeResourceError("PERSONAL_RESEARCH_POLICY_UNAVAILABLE")
        four_board_markers = (
            getattr(directory, "schema", None) == FOUR_BOARD_SPOT_SCHEMA,
            getattr(directory, "provider_id", None) == FOUR_BOARD_SPOT_PROVIDER_ID,
            getattr(directory, "market", None) == FOUR_BOARD_SPOT_MARKET,
        )
        if personal or any(four_board_markers):
            if self._daily_close_screening:
                from aq_next.data.four_board_spot_quotes import screen_four_board_authorized_daily_close_quotes

                closed = screen_four_board_authorized_daily_close_quotes(
                    directory, self._symbols, catalog_digest,
                    market_input_day=as_of.astimezone(_SHANGHAI).date().isoformat(),
                    as_of=as_of, max_candidates=128,
                ).record()
                record = {**closed["screen"], **{
                    name: closed[name] for name in (
                        "schema", "market_input_day", "knowledge_cutoff", "complete_daily_bar",
                        "paper_data_eligible", "execution_authority",
                    )
                }, "quote_input_kind": "POST_CLOSE_SPOT_SNAPSHOT"}
            else:
                record = screen_four_board_authorized_quotes(
                    directory,
                    self._symbols,
                    catalog_digest,
                    as_of=as_of,
                    max_candidates=128,
                ).record()
            record["unsupported_exchange_symbol_count"] = 0
            record["unsupported_exchange_samples"] = []
            if personal:
                self._current_scope_source(catalog_digest)
            return record

        if self._daily_close_screening:
            raise PaperRuntimeResourceError("PAPER_DAILY_CLOSE_QUOTE_SOURCE_UNSUPPORTED")

        supported_symbols = tuple(
            symbol for symbol in self._symbols
            if (match := _ALL_MARKET_SYMBOL.fullmatch(symbol)) is not None
            and match.group("exchange") in {"SH", "SZ"}
        )
        unsupported = tuple(
            symbol for symbol in self._symbols
            if (match := _ALL_MARKET_SYMBOL.fullmatch(symbol)) is not None
            and match.group("exchange") not in {"SH", "SZ"}
        )
        if not supported_symbols:
            return {
                "schema": "AQN-AUTHORIZED-QUOTE-SCREEN/1",
                "authorization_catalog_digest": catalog_digest,
                "quote_snapshot_digest": None,
                "quote_provider_id": getattr(
                    directory, "provider_id", EASTMONEY_DIRECTORY_PROVIDER_ID,
                ),
                "quote_observed_at": getattr(directory, "observed_at", None),
                "source_time_min": None,
                "source_time_max": None,
                "status": "WAITING_MARKET_DATA",
                "reason_code": "NO_SUPPORTED_AUTHORIZED_QUOTES",
                "coverage": "UNAVAILABLE",
                "authorized_count": len(self._symbols),
                "quote_raw_count": getattr(directory, "retrieved_count", 0),
                "matched_count": 0,
                "fresh_count": 0,
                "missing_count": len(self._symbols),
                "stale_count": 0,
                "invalid_count": 0,
                "unauthorized_count": 0,
                "candidate_symbols": [],
                "candidate_count": 0,
                "missing_symbol_samples": list(self._symbols[:32]),
                "reason_counts": [{
                    "reason": "QUOTE_EXCHANGE_UNSUPPORTED",
                    "count": len(unsupported),
                }],
                "unsupported_exchange_symbol_count": len(unsupported),
                "unsupported_exchange_samples": list(unsupported[:32]),
                "source_coverage": [],
                "source_gaps": [],
                "paper_data_eligible": False,
                "execution_authority": False,
            }
        record = screen_authorized_quotes(
            directory,
            supported_symbols,
            catalog_digest,
            as_of=as_of,
            max_candidates=128,
        ).record()
        record["authorized_count"] = len(self._symbols)
        record["unsupported_exchange_symbol_count"] = len(unsupported)
        record["unsupported_exchange_samples"] = list(unsupported[:32])
        if unsupported:
            record["missing_count"] += len(unsupported)
            record["missing_symbol_samples"] = sorted(
                set(record["missing_symbol_samples"]) | set(unsupported),
            )[:32]
            reasons = {
                item["reason"]: item["count"]
                for item in record["reason_counts"]
            }
            reasons["QUOTE_EXCHANGE_UNSUPPORTED"] = len(unsupported)
            record["reason_counts"] = [
                {"reason": reason, "count": count}
                for reason, count in sorted(reasons.items())
            ]
            if record["coverage"] in {"COMPLETE", "PARTIAL"}:
                record["coverage"] = "PARTIAL"
            if record["status"] in {"COMPLETE", "PARTIAL"}:
                record["status"] = "PARTIAL"
                record["reason_code"] = "AUTHORIZED_QUOTE_COVERAGE_PARTIAL"
        return record

    def _risk_queue(
        self, ledger: Mapping[str, Any], *, authorized_symbols: tuple[str, ...] | None = None,
    ):
        held_ids: set[str] = set()
        pending_ids: set[str] = set()
        pending_order_count = 0
        invalid: list[str] = []
        lots = ledger.get("lots", ())
        if type(lots) not in {list, tuple}:
            raise PaperRuntimeResourceError("PAPER_LEDGER_RISK_SCOPE_INVALID")
        for lot in lots:
            if not isinstance(lot, Mapping):
                raise PaperRuntimeResourceError("PAPER_LEDGER_RISK_SCOPE_INVALID")
            quantity = lot.get("quantity")
            if type(quantity) is not int or quantity < 0:
                raise PaperRuntimeResourceError("PAPER_LEDGER_RISK_SCOPE_INVALID")
            if quantity == 0:
                continue
            instrument_id = lot.get("instrument_id")
            symbol = self._symbol_from_instrument(instrument_id)
            if symbol is None:
                invalid.append(str(instrument_id)[:80])
            else:
                held_ids.add(instrument_id)
        orders = ledger.get("orders", {})
        if not isinstance(orders, Mapping):
            raise PaperRuntimeResourceError("PAPER_LEDGER_RISK_SCOPE_INVALID")
        for order in orders.values():
            if not isinstance(order, Mapping) or order.get("state") not in _ACTIVE_RISK_ORDER_STATES:
                continue
            pending_order_count += 1
            terms = order.get("terms")
            if not isinstance(terms, Mapping):
                invalid.append("ACTIVE_ORDER_WITHOUT_TERMS")
                continue
            instrument_id = terms.get("instrument_id")
            symbol = self._symbol_from_instrument(instrument_id)
            if symbol is None:
                invalid.append(str(instrument_id)[:80])
            else:
                pending_ids.add(instrument_id)
        scope_symbols = self._symbols if authorized_symbols is None else authorized_symbols
        authorized_ids = {
            f"CN.{match.group('exchange')}.{match.group('code')}"
            for symbol in scope_symbols
            if (match := _ALL_MARKET_SYMBOL.fullmatch(symbol)) is not None
        }
        outside = sorted((held_ids | pending_ids) - authorized_ids)
        pending_symbols = sorted({
            self._symbol_from_instrument(item)
            for item in pending_ids
            if self._symbol_from_instrument(item) is not None
        })
        holding_symbols = sorted({
            self._symbol_from_instrument(item)
            for item in (held_ids - pending_ids)
            if self._symbol_from_instrument(item) is not None
        })
        return pending_symbols, holding_symbols, sorted(held_ids), pending_order_count, (outside + invalid)

    def _probe_detail_daily_coverage(
        self, symbols: tuple[str, ...],
    ) -> tuple[set[str], set[str], str | None, int, str | None]:
        """Check selected BJ names through the bound daily snapshot owner.

        This is a research-scope check only. It requires the same full-account
        CONFIG/6 scope right and original runtime owner as the later snapshot;
        it does not establish minute, valuation, Paper-fill, or execution rights.
        """
        requested = tuple(sorted(set(symbols)))
        if not requested:
            return set(), set(), None, 0, None
        with self._scope_rights_lock:
            context = dict(self._scope_rights_context) if self._scope_rights_context else None
        resources = self._resources_ref() if self._resources_ref is not None else None
        if context is None or resources is None or context.get("resources") is not resources:
            return set(), set(requested), "PAPER_CONFIG6_ALL_MARKET_SCOPE_BINDING_MISMATCH", 0, None
        from aq_next.data.paper_market_data import ObservedPaperMarketData, PaperMarketDataError

        snapshot_resolver = getattr(resources, "snapshot_resolver", None)
        owner = getattr(snapshot_resolver, "__self__", None)
        application = context.get("application")
        profile_lease = context.get("profile_lease")
        if (
            type(owner) is not ObservedPaperMarketData
            or getattr(snapshot_resolver, "__func__", None) is not ObservedPaperMarketData.snapshot
            or tuple(getattr(owner, "symbols", ())) != self._symbols
            or getattr(application, "_runtime", None) is not getattr(owner, "_runtime", None)
            or getattr(application, "_closed", True)
            or getattr(application, "_closing", True)
            or ObservedPaperMarketData.is_bound_to_runtime(
                owner, getattr(application, "_runtime", None),
            ) is not True
            or getattr(application, "_profile_lease", None) is not profile_lease
            or not callable(getattr(profile_lease, "operation", None))
        ):
            return set(), set(requested), "PAPER_CONFIG6_ALL_MARKET_DETAIL_SOURCE_OWNER_INVALID", 0, None
        if any(
            (match := _ALL_MARKET_SYMBOL.fullmatch(symbol)) is None
            or match.group("exchange") != "BJ"
            or symbol not in self._symbols
            for symbol in requested
        ):
            return set(), set(requested), "PAPER_DATA_SYMBOL_SCOPE_UNAUTHORIZED", 0, None
        rights = self._cached_source_rights_status()
        if not _all_market_scope_use_allowed(rights):
            return set(), set(requested), rights.code, 0, getattr(owner, "provider_id", None)
        try:
            with profile_lease.operation():
                profile_lease.assert_owner()
                owner._daily(owner._now(), symbols=requested)
                profile_lease.assert_owner()
                if getattr(application, "_closed", True) or getattr(application, "_closing", True):
                    return (
                        set(), set(requested),
                        "PAPER_CONFIG6_ALL_MARKET_SCOPE_OWNER_CLOSED", 1, owner.provider_id,
                    )
        except PaperMarketDataError as exc:
            code = getattr(exc, "code", "PAPER_MARKET_DATA_UNAVAILABLE")
            if code in {
                "PAPER_MARKET_DATA_BSE_COVERAGE_MISSING",
                "FREE_DATA_BSE_HISTORY_MISSING",
            }:
                missing = {
                    symbol
                    for instrument in getattr(owner, "last_market_data_missing_instruments", ())
                    if (symbol := self._symbol_from_instrument(instrument)) is not None
                }
                if not missing or not missing.issubset(requested):
                    missing = set(requested)
                return set(requested) - missing, missing, None, 1, owner.provider_id
            return set(), set(), code, 1, owner.provider_id
        except Exception as exc:
            code = getattr(exc, "code", None)
            if type(code) is not str or not re.fullmatch(r"[A-Z0-9_]+", code):
                code = "PAPER_MARKET_DATA_UNAVAILABLE"
            return set(), set(), code, 1, getattr(owner, "provider_id", None)
        rights = self._cached_source_rights_status()
        if not _all_market_scope_use_allowed(rights):
            return set(), set(), rights.code, 1, owner.provider_id
        return set(requested), set(), None, 1, owner.provider_id

    def _token_cap(
        self, *, research_universe_max: int | None = None,
    ) -> tuple[int, int, int, int]:
        sent = getattr(self._client, "_max_output_tokens", 0)
        try:
            grant = self._client._store.grant(self._client._grant_id)
            grant_cap = grant.max_output_tokens
        except Exception:
            grant_cap = 0
        if type(sent) is not int or type(grant_cap) is not int:
            return 0, 0, 0, 0
        effective = min(sent, grant_cap)
        universe_max = (
            self._research_universe_max
            if research_universe_max is None else research_universe_max
        )
        cap = min(8, universe_max, effective // 512)
        return sent, grant_cap, effective, cap

    def _task_scope_override(
        self, task: Any, *, preset_activation: Mapping[str, Any] | None,
    ) -> tuple[int, frozenset[str], dict[str, Any] | None]:
        """Validate and project one Scheduler-bound preset onto this call only."""
        binding = getattr(task, "preset_activation_binding", None)
        if binding is None:
            if preset_activation is not None:
                raise PaperRuntimeResourceError(
                    "PAPER_PRESET_SCOPE_OVERRIDE_WITHOUT_ACTIVATION",
                )
            return self._research_universe_max, self._exclude_symbols, None
        if preset_activation is None:
            raise PaperRuntimeResourceError("PAPER_PRESET_SCOPE_OVERRIDE_REQUIRED")
        try:
            from aq_next.runtime import _validate_preset_activation_binding
            checked_binding = _validate_preset_activation_binding(
                binding, task_key=getattr(task, "task_key", None),
            )
        except Exception as exc:
            raise PaperRuntimeResourceError(
                "PAPER_PRESET_SCOPE_OVERRIDE_BINDING_INVALID",
            ) from exc
        if (
            not isinstance(preset_activation, Mapping)
            or set(preset_activation) != {
                "preset_digest", "configuration_digest", "configuration",
            }
            or preset_activation.get("preset_digest") != checked_binding["preset_digest"]
            or preset_activation.get("configuration_digest")
            != checked_binding["configuration_digest"]
            or not isinstance(preset_activation.get("configuration"), Mapping)
        ):
            raise PaperRuntimeResourceError(
                "PAPER_PRESET_SCOPE_OVERRIDE_BINDING_INVALID",
            )
        configuration = dict(preset_activation["configuration"])
        try:
            from aq_next.paper_account_config import SCHEMA_V6, _parse_body

            encoded = json.dumps(
                configuration, ensure_ascii=True, sort_keys=True,
                separators=(",", ":"), allow_nan=False,
            ).encode("utf-8") + b"\n"
            configuration = _parse_body(encoded)
            supplied_digest = configuration.get("digest")
        except Exception as exc:
            raise PaperRuntimeResourceError(
                "PAPER_PRESET_SCOPE_OVERRIDE_CONFIGURATION_INVALID",
            ) from exc
        if (
            type(supplied_digest) is not str
            or not re.fullmatch(r"[0-9a-f]{64}", supplied_digest)
            or supplied_digest != checked_binding["configuration_digest"]
            or configuration.get("schema") != SCHEMA_V6
            or configuration.get("status") != "CONFIGURED"
            or configuration.get("universe_mode") != "ALL_MARKET"
            or configuration.get("research_mode") != "LAYERED"
            or configuration.get("symbols") != list(self._symbols)
        ):
            raise PaperRuntimeResourceError(
                "PAPER_PRESET_SCOPE_OVERRIDE_CONFIGURATION_INVALID",
            )
        schedule = configuration.get("schedule")
        if (
            not isinstance(schedule, Mapping)
            or self._schedule is None
            or schedule.get("schedule_id") != self._schedule.schedule_id
            or schedule.get("version") != self._schedule.version
            or tuple(schedule.get("run_times", ())) != self._schedule.run_times
        ):
            raise PaperRuntimeResourceError(
                "PAPER_PRESET_SCOPE_OVERRIDE_CONFIGURATION_INVALID",
            )
        universe_max = configuration.get(
            "research_universe_max", self._research_universe_max,
        )
        excluded = configuration.get("exclude_symbols", [])
        if (
            type(universe_max) is not int or not 1 <= universe_max <= 16
            or type(excluded) is not list or len(excluded) > 128
            or any(
                type(symbol) is not str
                or _ALL_MARKET_SYMBOL.fullmatch(symbol) is None
                or symbol not in self._symbols
                for symbol in excluded
            )
            or len(excluded) != len(set(excluded))
        ):
            raise PaperRuntimeResourceError(
                "PAPER_PRESET_SCOPE_OVERRIDE_CONFIGURATION_INVALID",
            )
        projection = {
            "preset_digest": checked_binding["preset_digest"],
            "configuration_digest": checked_binding["configuration_digest"],
            "activation_generation": checked_binding["activation_generation"],
            "research_universe_max": universe_max,
            "exclude_symbols": list(excluded),
        }
        return universe_max, frozenset(excluded), projection

    def _current_daily_scope_selection(self, task: Any, daily_scope_task: Any):
        """Read one current Scheduler task's original, data-only daily scope."""
        from aq_next.daily_scope_source import (
            _DailyScopeSourceView, current_daily_scope_source_view,
        )
        from aq_next.data.paper_market_data import ObservedPaperMarketData
        from aq_next.paper_application import ApplicationRuntime, PaperApplication
        from aq_next.paper_scheduler import PaperScheduler, ScheduledPaperResearch
        from aq_next.persistence.profile_lease import ProfileLease

        if (type(daily_scope_task) is not ScheduledPaperResearch
                or task is not daily_scope_task):
            raise PaperRuntimeResourceError(
                "PAPER_DAILY_SCOPE_SOURCE_VIEW_NOT_CURRENT",
            )
        resources = self._resources_ref() if self._resources_ref is not None else None
        snapshot_resolver = getattr(resources, "snapshot_resolver", None)
        owner = getattr(snapshot_resolver, "__self__", None)
        view = current_daily_scope_source_view(owner)
        application = getattr(view, "application", None)
        runtime = getattr(application, "_runtime", None)
        scheduler = getattr(application, "_scheduler", None)
        profile_lease = getattr(application, "_profile_lease", None)
        if (
            self._daily_close_screening is not True
            or type(resources) is not PaperRuntimeResources
            or self._resources_ref is None or self._resources_ref() is not resources
            or resources.research_scope_resolver is not self
            or type(owner) is not ObservedPaperMarketData
            or getattr(snapshot_resolver, "__func__", None)
                is not ObservedPaperMarketData.snapshot
            or type(application) is not PaperApplication
            or type(runtime) is not ApplicationRuntime
            or type(scheduler) is not PaperScheduler
            or type(profile_lease) is not ProfileLease
            or view is None or type(view) is not _DailyScopeSourceView
            or view.owner is not owner or view.resources is not resources
            or view.application is not application or view.task is not daily_scope_task
            or view.purpose != "RESEARCH_TASK"
            or application._runtime_qualification_resources is not resources
            or application._profile_lease is not profile_lease
            or runtime.profile_lease is not profile_lease
            or runtime._emergency_control_owner is not scheduler
            or runtime._daily_research_spec is not application._spec
            or scheduler._profile_lease is not profile_lease
            or owner._runtime is not runtime
            or ObservedPaperMarketData.is_bound_to_runtime(owner, runtime) is not True
            or application._closed or application._closing
        ):
            raise PaperRuntimeResourceError(
                "PAPER_DAILY_SCOPE_SOURCE_VIEW_NOT_CURRENT",
            )
        try:
            view.assert_current()
            profile_lease.assert_owner()
        except Exception as exc:
            code = getattr(exc, "code", None)
            if type(code) is not str or re.fullmatch(r"[A-Z0-9_]+", code) is None:
                code = "PAPER_DAILY_SCOPE_SOURCE_VIEW_NOT_CURRENT"
            raise PaperRuntimeResourceError(code) from None

        spec = view.spec
        symbols = getattr(spec, "symbols", None)
        schedule = getattr(spec, "schedule", None)
        if (
            type(spec) is not type(application._spec)
            or spec.account_configuration_schema != "AQN-PAPER-ACCOUNT-CONFIG/7"
            or spec.account_id != application._spec.account_id
            or spec.account_configuration_digest
                != application._spec.account_configuration_digest
            or type(symbols) is not tuple or not symbols or len(symbols) > 10_000
            or len(set(symbols)) != len(symbols)
            or any(
                type(symbol) is not str or _ALL_MARKET_SYMBOL.fullmatch(symbol) is None
                for symbol in symbols
            )
            or type(spec.policy) is not type(application._spec.policy)
            or not callable(getattr(spec.policy, "manifest", None))
            or getattr(schedule, "daily_scope_binding_json", None)
                != daily_scope_task.daily_scope_binding_json
            or not daily_scope_task.daily_scope_binding_json
            or getattr(spec, "calendar_id", None) != schedule.calendar_id
            or tuple(getattr(spec, "calendar_days", ())) != tuple(schedule.trading_days)
        ):
            raise PaperRuntimeResourceError(
                "PAPER_DAILY_SCOPE_SOURCE_VIEW_NOT_CURRENT",
            )
        return view

    def _daily_scope_blocked(
        self, code: str, *, view: Any | None = None,
        source_rights_state: str = "UNKNOWN",
    ) -> tuple[tuple[str, ...], dict[str, Any]]:
        if type(code) is not str or re.fullmatch(r"[A-Z0-9_]+", code) is None:
            code = "PAPER_DAILY_SCOPE_SOURCE_VIEW_NOT_CURRENT"
        metadata: dict[str, Any] = {
            "schema": "AQN-ALL-MARKET-RESEARCH-SCOPE/1",
            **self._authorization_catalog_metadata(),
            "status": "WAITING_MARKET_DATA",
            "reason_code": code,
            "scope_status": "WAITING",
            "scope_reason": code,
            "selected_symbols": [], "candidate_symbols": [],
            "selected_count": 0, "candidate_count": 0,
            "spot_directory_request_count": 0,
            "detail_snapshot_provider_request_count": 0,
            "quote_snapshot_digest": None,
            "quote_coverage": "UNAVAILABLE",
            "quote_screen_schema": None,
            "quote_provider_id": self._expected_quote_provider_id,
            "unsupported_exchange_symbol_count": len(self._quote_unsupported_symbols),
            "unsupported_exchange_samples": list(self._quote_unsupported_symbols[:32]),
            "source_coverage": [], "source_gaps": [],
            "paper_data_eligible": False, "execution_authority": False,
            "detail_snapshot_unsupported_count": 0,
            "detail_snapshot_unsupported_samples": [],
            "daily_scope_source_view": "NOT_CURRENT",
            "daily_scope_source_rights_state": source_rights_state,
            "daily_scope_source_authority": False,
        }
        if view is not None:
            spec = view.spec
            metadata.update({
                "daily_scope_source_view": "CURRENT_DATA_ONLY",
                "daily_scope_task_key": view.task.task_key,
                "daily_scope_calendar_id": spec.calendar_id,
                "daily_scope_policy_id": spec.policy.policy_id,
                "daily_scope_business_symbol_count": len(spec.symbols),
                "daily_scope_business_symbol_samples": list(spec.symbols[:32]),
                "daily_scope_membership_matches_root": tuple(spec.symbols) == self._symbols,
            })
        self._last_scope_metadata = metadata
        return (), metadata

    def _daily_scope_has_exact_spot_rights(self, view: Any) -> bool:
        """Require the original audited SPOT right to cover the whole task set."""
        with self._scope_rights_lock:
            capability = self._scope_rights_capability
            context = dict(self._scope_rights_context) if self._scope_rights_context else None
        application = view.application
        resources = view.resources
        profile_lease = application._profile_lease
        return bool(
            type(capability) is _AllMarketScopeRightsCapability
            and _all_market_scope_use_allowed(self._cached_source_rights_status())
            and capability.symbols == tuple(view.spec.symbols)
            and capability.symbols == self._symbols
            and capability.catalog_digest == self._catalog_binding.get("catalog_digest")
            and capability._owner_ref() is self
            and capability._resources_ref() is resources
            and capability._application_ref() is application
            and capability._runtime_ref() is application._runtime
            and capability._lease_ref() is profile_lease
            and capability._policy_ref() is view.root_spec.policy
            and context is not None
            and context.get("resources") is resources
            and context.get("application") is application
            and context.get("profile_lease") is profile_lease
            and context.get("execution_policy") is view.root_spec.policy
        )

    def __call__(
        self, task: Any, ledger_snapshot: Mapping[str, Any], *,
        preset_activation: Mapping[str, Any] | None = None,
        daily_scope_task: Any | None = None,
        preferred_instrument_ids: tuple[str, ...] = (),
    ):
        if (type(preferred_instrument_ids) is not tuple or len(preferred_instrument_ids) > 1
                or any(self._symbol_from_instrument(item) is None for item in preferred_instrument_ids)):
            raise PaperRuntimeResourceError("PAPER_RESEARCH_PREFERRED_SCOPE_INVALID")
        preferred = tuple(self._symbol_from_instrument(item) for item in preferred_instrument_ids)
        daily_scope_view = None
        if daily_scope_task is not None:
            try:
                daily_scope_view = self._current_daily_scope_selection(
                    task, daily_scope_task,
                )
            except PaperRuntimeResourceError as exc:
                return self._daily_scope_blocked(exc.code)
            except Exception as exc:
                code = getattr(exc, "code", None)
                if type(code) is not str or re.fullmatch(r"[A-Z0-9_]+", code) is None:
                    code = "PAPER_DAILY_SCOPE_SOURCE_VIEW_NOT_CURRENT"
                return self._daily_scope_blocked(code)
        research_universe_max, exclude_symbols, preset_scope_override = (
            self._task_scope_override(task, preset_activation=preset_activation)
        )
        rights_status = self._cached_source_rights_status()
        if not _all_market_scope_use_allowed(rights_status):
            if daily_scope_view is not None:
                return self._daily_scope_blocked(
                    rights_status.code, view=daily_scope_view,
                    source_rights_state="NOT_READY",
                )
            blocked = {
                "schema": "AQN-ALL-MARKET-RESEARCH-SCOPE/1",
                **self._authorization_catalog_metadata(),
                "status": "WAITING_MARKET_DATA",
                "reason_code": rights_status.code,
                "scope_status": "WAITING",
                "scope_reason": rights_status.code,
                "selected_symbols": [], "candidate_symbols": [],
                "selected_count": 0, "candidate_count": 0,
                "spot_directory_request_count": 0,
                "detail_snapshot_provider_request_count": 0,
                "quote_snapshot_digest": None,
                "quote_coverage": "UNAVAILABLE",
                "quote_screen_schema": None,
                "quote_provider_id": self._expected_quote_provider_id,
                "unsupported_exchange_symbol_count": len(self._quote_unsupported_symbols),
                "unsupported_exchange_samples": list(self._quote_unsupported_symbols[:32]),
                "source_coverage": [], "source_gaps": [],
                "paper_data_eligible": False, "execution_authority": False,
                "detail_snapshot_unsupported_count": 0,
                "detail_snapshot_unsupported_samples": [],
                "preset_scope_override": preset_scope_override,
            }
            self._last_scope_metadata = blocked
            return (), blocked
        if (daily_scope_view is not None
                and not self._daily_scope_has_exact_spot_rights(daily_scope_view)):
            return self._daily_scope_blocked(
                "PAPER_CONFIG6_ALL_MARKET_SOURCE_RIGHTS_NOT_READY",
                view=daily_scope_view, source_rights_state="NOT_READY",
            )
        if not isinstance(ledger_snapshot, Mapping):
            raise PaperRuntimeResourceError("PAPER_LEDGER_RISK_SCOPE_INVALID")
        cycle_index = 0
        scope_schedule = (
            daily_scope_view.spec.schedule
            if daily_scope_view is not None else self._schedule
        )
        if scope_schedule is not None:
            try:
                from aq_next.paper_application import _cycle_index
                cycle_index = _cycle_index(scope_schedule, str(task.scheduled_for))
            except Exception:
                cycle_index = 0
        sent_cap, grant_cap, effective_cap, deep_cap = self._token_cap(
            research_universe_max=research_universe_max,
        )
        pending_symbols, holding_symbols, held_ids, pending_order_count, invalid_risk = self._risk_queue(ledger_snapshot)
        base: dict[str, Any] = {
            "schema": "AQN-ALL-MARKET-RESEARCH-SCOPE/1",
            **self._authorization_catalog_metadata(),
            "authorized_count": len(self._symbols),
            "research_universe_max": research_universe_max,
            "preset_scope_override": preset_scope_override,
            "effective_max_output_tokens": effective_cap,
            "sent_max_output_tokens": sent_cap,
            "grant_max_output_tokens": grant_cap,
            "deep_research_cap": deep_cap,
            "cycle_index": cycle_index,
            "holding_risk_count": len(held_ids),
            "pending_order_count": pending_order_count,
            "pending_security_count": len(pending_symbols),
            "holding_only_security_count": len(holding_symbols),
            "pending_review_queue_count": len(pending_symbols),
            "holding_review_queue_count": len(holding_symbols),
            "valuation_mark_symbol_count": len({
                self._symbol_from_instrument(item) for item in held_ids
            }),
            "pending_order_observation_count": pending_order_count,
            "deep_research_symbol_count": 0,
            "selected_symbols": [],
            "deferred_count": 0,
            "deferred_samples": [],
            "candidate_symbols": [],
            "candidate_count": 0,
            "spot_directory_request_count": 0,
            "detail_snapshot_provider_request_count": 0,
            "quote_coverage": "UNAVAILABLE",
            "quote_snapshot_digest": None,
            "quote_screen_schema": None,
            "quote_provider_id": self._expected_quote_provider_id,
            "unsupported_exchange_symbol_count": len(self._quote_unsupported_symbols),
            "unsupported_exchange_samples": list(self._quote_unsupported_symbols[:32]),
            "source_coverage": [],
            "source_gaps": [],
            "paper_data_eligible": False,
            "execution_authority": False,
            "quote_observed_at": None,
            "source_time_min": None,
            "source_time_max": None,
            "quote_raw_count": 0,
            "matched_count": 0,
            "fresh_count": 0,
            "missing_count": len(self._symbols),
            "stale_count": 0,
            "invalid_count": 0,
            "unauthorized_count": 0,
        }
        if invalid_risk:
            base.update(status="WAITING", reason_code="ACCOUNT_SCOPE_MISMATCH",
                        account_scope_mismatch_count=len(invalid_risk),
                        account_scope_mismatch_samples=invalid_risk[:32])
            self._last_scope_metadata = base
            return (), base
        if deep_cap < 1:
            base.update(status="WAITING", reason_code="OUTPUT_BUDGET_TOO_SMALL")
            self._last_scope_metadata = base
            return (), base
        screen_record: Mapping[str, Any] | None = None
        screen_error: str | None = None
        try:
            reading = self._clock()
        except Exception:
            # Clock-read failures invalidate both screening and risk review for
            # this task; they are not ordinary quote-source outages.
            reading = None
        session, clock_error = self._clock_session(
            reading,
            schedule=(scope_schedule if daily_scope_view is not None else None),
        )
        with self._state_lock:
            floor = self._last_clock_reading
            quote_directory = self._directory
            observation_ok = self._observation_ok
            observation_error = self._observation_error
            observation_identity = self._observation_session_identity
            observation_clock_readings = self._observation_clock_readings
            observation_metadata = dict(self._observation_metadata)
        if clock_error is None and self._clock_regressed(reading, floor):
            clock_error = "WAITING_CLOCK"
        if clock_error is not None:
            base.update(
                status=clock_error, reason_code=clock_error,
                scope_status="WAITING", scope_reason=clock_error,
                candidate_symbols=[], candidate_count=0,
                selected_symbols=[], deep_research_symbol_count=0,
                cache_hit=False,
            )
            self._last_scope_metadata = base
            return (), base
        with self._state_lock:
            self._last_clock_reading = reading
        if session is None:
            base.update(
                status="OUTSIDE_SESSION", reason_code="OUTSIDE_SESSION",
                scope_status="WAITING", scope_reason="OUTSIDE_SESSION",
                candidate_symbols=[], candidate_count=0,
                selected_symbols=[], deep_research_symbol_count=0,
                cache_hit=False,
            )
            self._last_scope_metadata = base
            return (), base
        consumption_local = reading.lower.astimezone(_SHANGHAI)
        consumption_identity = (consumption_local.date().isoformat(), session)
        if (observation_ok and quote_directory is not None
                and (observation_identity != consumption_identity
                     or observation_clock_readings is None)):
            base.update(
                status="WAITING_CLOCK", reason_code="WAITING_CLOCK",
                scope_status="WAITING", scope_reason="WAITING_CLOCK",
                candidate_symbols=[], candidate_count=0,
                selected_symbols=[], deep_research_symbol_count=0,
                cache_hit=False,
            )
            self._last_scope_metadata = base
            return (), base
        base.update({
            key: observation_metadata[key]
            for key in (
                "fetch_started_at", "fetch_completed_at", "screened_at",
                "quote_observed_at", "quote_raw_count", "matched_count",
                "fresh_count", "missing_count", "stale_count", "invalid_count",
                "unauthorized_count", "quote_snapshot_digest", "quote_screen_schema",
                "quote_provider_id",
                "quote_coverage", "source_time_min", "source_time_max",
                "reason_counts", "unsupported_exchange_symbol_count",
                "unsupported_exchange_samples", "source_coverage", "source_gaps",
                "paper_data_eligible", "execution_authority",
                "market_input_day", "knowledge_cutoff", "complete_daily_bar", "quote_input_kind",
            )
            if key in observation_metadata
        })
        if not observation_ok and observation_error in {"WAITING_CLOCK", "OUTSIDE_SESSION"}:
            # A post-fetch clock fault invalidates that observation. A later
            # healthy consumption clock cannot revive its stale cache or turn
            # the fault into an ordinary source failure that reviews risk.
            invalid_clock_reason = observation_error
            base.update(
                status=invalid_clock_reason, reason_code=invalid_clock_reason,
                scope_status="WAITING", scope_reason=invalid_clock_reason,
                candidate_symbols=[], candidate_count=0,
                selected_symbols=[], deep_research_symbol_count=0,
                cache_hit=False,
            )
            self._last_scope_metadata = base
            return (), base
        if observation_ok and quote_directory is not None:
            try:
                screen_record = self._screen_authorized_directory(
                    quote_directory,
                    as_of=reading.upper.astimezone(_SHANGHAI),
                )
                base["spot_directory_request_count"] = 0
                base["cache_hit"] = True
                base["screened_at"] = reading.upper.astimezone(_SHANGHAI).isoformat()
            except Exception as exc:
                screen_error = getattr(exc, "code", None) or type(exc).__name__
        else:
            screen_error = observation_error or "QUOTE_SOURCE_NOT_OBSERVED"

        if screen_record is None:
            base.update(
                status="WAITING_MARKET_DATA", reason_code="WAITING_MARKET_DATA",
                quote_error_code=screen_error or "QUOTE_SOURCE_UNAVAILABLE",
                quote_coverage=base.get("quote_coverage", "INCOMPLETE"),
                quote_snapshot_digest=base.get("quote_snapshot_digest"),
                quote_provider_id=base.get("quote_provider_id", self._expected_quote_provider_id),
                quote_observed_at=base.get("quote_observed_at"),
                quote_raw_count=base.get("quote_raw_count", 0),
                matched_count=base.get("matched_count", 0),
                fresh_count=base.get("fresh_count", 0),
                missing_count=base.get("missing_count", len(self._symbols)),
                stale_count=base.get("stale_count", 0),
                invalid_count=base.get("invalid_count", 0),
                unauthorized_count=base.get("unauthorized_count", 0),
                candidate_symbols=[], candidate_count=0, cache_hit=False,
            )
            candidates: list[str] = []
        else:
            base.update(
                status=screen_record["status"],
                reason_code=screen_record["reason_code"],
                quote_coverage=screen_record["coverage"],
                quote_snapshot_digest=screen_record["quote_snapshot_digest"],
                quote_screen_schema=screen_record["schema"],
                quote_provider_id=screen_record["quote_provider_id"],
                quote_observed_at=screen_record["quote_observed_at"],
                quote_raw_count=screen_record["quote_raw_count"],
                matched_count=screen_record["matched_count"],
                fresh_count=screen_record["fresh_count"],
                missing_count=screen_record["missing_count"],
                stale_count=screen_record["stale_count"],
                invalid_count=screen_record["invalid_count"],
                unauthorized_count=screen_record["unauthorized_count"],
                missing_symbol_samples=screen_record["missing_symbol_samples"],
                source_time_min=screen_record["source_time_min"],
                source_time_max=screen_record["source_time_max"],
                source_coverage=screen_record.get("source_coverage", []),
                source_gaps=screen_record.get("source_gaps", []),
                paper_data_eligible=screen_record.get("paper_data_eligible", False),
                execution_authority=screen_record.get("execution_authority", False),
                screened_at=reading.upper.astimezone(_SHANGHAI).isoformat(),
                cache_hit=True,
            )
            candidates = list(screen_record["candidate_symbols"])
            base.update({name: screen_record[name] for name in (
                "market_input_day", "knowledge_cutoff", "complete_daily_bar", "quote_input_kind",
            ) if name in screen_record})

        # Held and pending risk is always reviewed before newly screened names.
        # It remains eligible for detail history when today's spot batch fails.
        risk_keys = set(pending_symbols) | set(holding_symbols)
        spot_candidate_queue = [
            symbol for symbol in candidates
            if symbol not in risk_keys and symbol not in exclude_symbols
        ]
        base.update(
            detail_snapshot_coverage_status="NOT_CHECKED",
            detail_snapshot_checked_count=0,
            detail_snapshot_missing_count=0,
            detail_snapshot_missing_samples=[],
            detail_snapshot_unverified_count=0,
            detail_snapshot_unverified_samples=[],
            detail_snapshot_unverified_reason_codes=[],
            detail_snapshot_unchecked_candidate_count=0,
            detail_snapshot_unchecked_candidate_samples=[],
            detail_snapshot_unsupported_count=0,
            detail_snapshot_unsupported_samples=[],
            detail_snapshot_unsupported_risk_count=0,
            detail_snapshot_unsupported_risk_samples=[],
            detail_snapshot_unverified_risk_count=0,
            detail_snapshot_unverified_risk_samples=[],
            detail_snapshot_unchecked_risk_count=0,
            detail_snapshot_unchecked_risk_samples=[],
            detail_snapshot_unavailable_risk_count=0,
            detail_snapshot_unavailable_risk_samples=[],
            detail_snapshot_provider_request_count=0,
            detail_snapshot_provider_id=None,
            detail_snapshot_probe_error_code=None,
        )
        if not self._snapshot_ready:
            bse_symbols = {
                symbol for symbol in pending_symbols + holding_symbols + spot_candidate_queue
                if (match := _ALL_MARKET_SYMBOL.fullmatch(symbol)) is not None
                and match.group("exchange") == "BJ"
            }
            risk_bse_symbols = set(pending_symbols + holding_symbols) & bse_symbols
            data_owner = None
            if self._resources_ref is not None:
                resources = self._resources_ref()
                data_owner = getattr(
                    getattr(resources, "snapshot_resolver", None), "__self__", None,
                ) if resources is not None else None
            unavailable_code = (
                getattr(data_owner, "last_error", None)
                if type(getattr(data_owner, "last_error", None)) is str
                else None
            ) or "PAPER_DATA_NOT_READY"
            if not re.fullmatch(r"[A-Z0-9_]+", unavailable_code):
                unavailable_code = "PAPER_DATA_NOT_READY"
            base.update(status="WAITING_MARKET_DATA", reason_code="WAITING_MARKET_DATA",
                        scope_status="WAITING", candidate_symbols=candidates[:128],
                        candidate_count=len(candidates),
                        detail_snapshot_coverage_status="UNAVAILABLE",
                        detail_snapshot_unverified_count=len(bse_symbols),
                        detail_snapshot_unverified_samples=sorted(bse_symbols)[:32],
                        detail_snapshot_unverified_risk_count=len(risk_bse_symbols),
                        detail_snapshot_unverified_risk_samples=sorted(risk_bse_symbols)[:32],
                        detail_snapshot_unavailable_risk_count=len(risk_bse_symbols),
                        detail_snapshot_unavailable_risk_samples=sorted(risk_bse_symbols)[:32],
                        detail_snapshot_unverified_reason_codes=[unavailable_code],
                        detail_snapshot_probe_error_code=unavailable_code)
            self._last_scope_metadata = base
            return (), base

        candidate_queue = list(spot_candidate_queue)
        research_pending_symbols = list(pending_symbols)
        research_holding_symbols = list(holding_symbols)
        pending_count = len(research_pending_symbols)
        holding_count = len(research_holding_symbols)

        def select_scope(current_candidates):
            def candidate_start(rotation):
                # A preparation hint cannot enter the screened candidate queue
                # or take a pending/holding slot. It only selects its start.
                return next((current_candidates.index(symbol) for symbol in preferred
                             if symbol in current_candidates), rotation)

            selected: list[str] = []
            candidate_offset = 0
            holding_offset = 0
            pending_offset = 0
            selection_reason = "NO_RISK_OR_CANDIDATE"
            if pending_count >= deep_cap:
                pending_offset = (cycle_index * deep_cap) % pending_count
                selected = [research_pending_symbols[(pending_offset + index) % pending_count]
                            for index in range(deep_cap)]
                selection_reason = "PENDING_REVIEW_PRIORITY"
            else:
                selected.extend(research_pending_symbols)
                room = deep_cap - pending_count
                if holding_count and current_candidates and room == 1:
                    # With one slot shared by existing positions and new ideas,
                    # allocate two turns to the risk queue for every one candidate
                    # turn.  The cursor comes from the durable schedule ordinal,
                    # so the sequence survives a process restart unchanged.
                    group, phase = divmod(cycle_index, 3)
                    if phase < 2:
                        holding_offset = (2 * group + phase) % holding_count
                        selected.append(research_holding_symbols[holding_offset])
                    else:
                        candidate_offset = candidate_start(group % len(current_candidates))
                        selected.append(current_candidates[candidate_offset])
                    selection_reason = "PENDING_THEN_HOLDINGS_AND_CANDIDATE_ROTATION"
                elif holding_count and current_candidates and room >= 2:
                    holding_take = min(holding_count, room - 1)
                    candidate_take = min(len(current_candidates), room - holding_take)
                    holding_take = min(holding_count, room - candidate_take)
                    holding_offset = (cycle_index * holding_take) % holding_count
                    candidate_offset = candidate_start((cycle_index * candidate_take) % len(current_candidates))
                    selected.extend(research_holding_symbols[(holding_offset + index) % holding_count]
                                    for index in range(holding_take))
                    selected.extend(current_candidates[(candidate_offset + index) % len(current_candidates)]
                                    for index in range(candidate_take))
                    selection_reason = "PENDING_THEN_HOLDINGS_AND_CANDIDATE_ROTATION"
                elif holding_count and room:
                    holding_offset = (cycle_index * room) % holding_count
                    selected.extend(research_holding_symbols[(holding_offset + index) % holding_count]
                                    for index in range(min(room, holding_count)))
                    selection_reason = "PENDING_THEN_HOLDING_REVIEW"
                elif current_candidates and room:
                    candidate_offset = candidate_start((cycle_index * room) % len(current_candidates))
                    selected.extend(current_candidates[(candidate_offset + index) % len(current_candidates)]
                                    for index in range(min(room, len(current_candidates)))
                    )
                    selection_reason = "PENDING_THEN_CANDIDATE_ROTATION"
                elif research_pending_symbols:
                    selection_reason = "PENDING_REVIEW_PRIORITY"
            return selected, candidate_offset, holding_offset, pending_offset, selection_reason

        missing_detail: set[str] = set()
        unverified_detail: set[str] = set()
        checked_detail: set[str] = set()
        missing_detail_risk: set[str] = set()
        unverified_detail_risk: set[str] = set()
        unchecked_candidate_detail: set[str] = set()
        detail_probe_errors: set[str] = set()
        detail_provider_ids: set[str] = set()
        detail_probe_requests = 0
        detail_candidate_probe_count = 0
        detail_candidate_probe_budget = max(deep_cap, min(16, deep_cap * 2))
        while True:
            unchecked_candidates: set[str] = set()
            candidate_queue_changed = False
            selected, candidate_offset, holding_offset, pending_offset, selection_reason = select_scope(
                candidate_queue,
            )
            selected_bj = {
                symbol for symbol in selected
                if (match := _ALL_MARKET_SYMBOL.fullmatch(symbol)) is not None
                and match.group("exchange") == "BJ"
            }
            risk_bj = selected_bj & risk_keys
            candidate_bj = selected_bj - risk_keys
            risk_to_check = risk_bj - checked_detail - missing_detail - unverified_detail
            candidate_to_check = candidate_bj - checked_detail - missing_detail - unverified_detail
            remaining_candidate_budget = max(
                0, detail_candidate_probe_budget - detail_candidate_probe_count,
            )
            candidates_to_probe = tuple(sorted(candidate_to_check))[:remaining_candidate_budget]
            if len(candidates_to_probe) < len(candidate_to_check):
                # Keep a provider outage bounded. Unchecked BSE spot candidates
                # stay visible in the quote queue, but are not sent to research.
                unchecked_candidates = {
                    symbol for symbol in candidate_queue
                    if symbol.endswith(".BJ")
                    and symbol not in checked_detail
                    and symbol not in missing_detail
                    and symbol not in unverified_detail
                    and symbol not in candidates_to_probe
                }
                unchecked_candidate_detail.update(unchecked_candidates)
                candidate_queue = [
                    symbol for symbol in candidate_queue
                    if symbol not in unchecked_candidates
                ]
                candidate_queue_changed = bool(unchecked_candidates)
            probe_symbols = tuple(sorted(risk_to_check)) + candidates_to_probe
            if not probe_symbols:
                if candidate_queue_changed:
                    continue
                break
            if candidates_to_probe:
                detail_candidate_probe_count += len(candidates_to_probe)
            available, missing, probe_error, probe_requests, detail_provider_id = (
                self._probe_detail_daily_coverage(probe_symbols)
            )
            detail_probe_requests += probe_requests
            checked_detail.update(available)
            missing_detail.update(missing)
            unverified = set(probe_symbols) - available - missing
            if unverified and probe_error is None:
                probe_error = "PAPER_MARKET_DATA_COVERAGE_RESULT_INVALID"
            if probe_error is not None:
                detail_probe_errors.add(probe_error)
                unverified_detail.update(unverified)
            if detail_provider_id:
                detail_provider_ids.add(detail_provider_id)
            missing_detail_risk.update(missing & risk_keys)
            unverified_detail_risk.update(unverified & risk_keys)
            rejected_candidates = (missing | unverified) - risk_keys
            if rejected_candidates:
                candidate_queue = [
                    symbol for symbol in candidate_queue
                    if symbol not in rejected_candidates
                ]
                candidate_queue_changed = True
            if probe_error is not None and any(symbol in risk_keys for symbol in probe_symbols):
                break
            if candidate_queue_changed:
                continue
            if not (selected_bj - checked_detail - missing_detail - unverified_detail):
                break

        detail_unavailable_risk = missing_detail_risk | unverified_detail_risk
        detail_known_symbols = checked_detail | missing_detail | unverified_detail
        bse_candidate_symbols = {
            symbol for symbol in spot_candidate_queue if symbol.endswith(".BJ")
        }
        bse_risk_symbols = {
            symbol for symbol in pending_symbols + holding_symbols
            if symbol.endswith(".BJ")
        }
        unchecked_detail_candidates = (
            bse_candidate_symbols - detail_known_symbols
        ) | unchecked_candidate_detail
        unchecked_detail_risk = bse_risk_symbols - detail_known_symbols
        detail_status = (
            "UNAVAILABLE" if unverified_detail and not (checked_detail or missing_detail)
            else "PARTIAL" if (
                missing_detail or unverified_detail
                or ((checked_detail or missing_detail) and (unchecked_detail_candidates or unchecked_detail_risk))
            )
            else "NOT_CHECKED" if unchecked_detail_candidates or unchecked_detail_risk
            else "NOT_CHECKED" if not detail_known_symbols
            else "AVAILABLE"
        )
        unsupported_detail_risk = sorted(missing_detail_risk)
        detail_probe_error_code = sorted(detail_probe_errors)[0] if detail_probe_errors else None
        base.update(
            detail_snapshot_coverage_status=detail_status,
            detail_snapshot_checked_count=len(checked_detail | missing_detail),
            detail_snapshot_missing_count=len(missing_detail),
            detail_snapshot_missing_samples=sorted(missing_detail)[:32],
            detail_snapshot_unverified_count=len(unverified_detail),
            detail_snapshot_unverified_samples=sorted(unverified_detail)[:32],
            detail_snapshot_unverified_reason_codes=sorted(detail_probe_errors),
            detail_snapshot_unchecked_candidate_count=len(unchecked_detail_candidates),
            detail_snapshot_unchecked_candidate_samples=sorted(unchecked_detail_candidates)[:32],
            detail_snapshot_unsupported_count=len(missing_detail),
            detail_snapshot_unsupported_samples=sorted(missing_detail)[:32],
            detail_snapshot_unsupported_risk_count=len(unsupported_detail_risk),
            detail_snapshot_unsupported_risk_samples=unsupported_detail_risk[:32],
            detail_snapshot_unverified_risk_count=len(unverified_detail_risk),
            detail_snapshot_unverified_risk_samples=sorted(unverified_detail_risk)[:32],
            detail_snapshot_unchecked_risk_count=len(unchecked_detail_risk),
            detail_snapshot_unchecked_risk_samples=sorted(unchecked_detail_risk)[:32],
            detail_snapshot_unavailable_risk_count=len(detail_unavailable_risk),
            detail_snapshot_unavailable_risk_samples=sorted(detail_unavailable_risk)[:32],
            detail_snapshot_provider_request_count=detail_probe_requests,
            detail_snapshot_provider_id=(
                sorted(detail_provider_ids)[0] if len(detail_provider_ids) == 1 else None
            ),
            detail_snapshot_probe_error_code=detail_probe_error_code,
        )
        if detail_unavailable_risk:
            base.update(
                status="WAITING_MARKET_DATA",
                reason_code="WAITING_MARKET_DATA",
                scope_status="WAITING",
                scope_reason="WAITING_MARKET_DATA",
                candidate_symbols=candidates[:128],
                candidate_count=len(candidates),
                selected_symbols=[],
                deep_research_symbol_count=0,
                cache_hit=True,
            )
            self._last_scope_metadata = base
            return (), base

        selected_set = set(selected)
        deferred = [item for item in pending_symbols + holding_symbols + spot_candidate_queue
                    if item not in selected_set]
        holding_selected = sum(item in selected_set for item in research_holding_symbols)
        pending_selected = sum(item in selected_set for item in research_pending_symbols)
        candidate_selected = sum(item in selected_set for item in candidate_queue)
        base.update(
            candidate_symbols=candidates[:128], candidate_count=len(candidates),
            fresh_candidate_queue_count=len(spot_candidate_queue),
            deep_research_candidate_queue_count=len(candidate_queue),
            pending_review_queue_count=len(pending_symbols),
            holding_review_queue_count=len(holding_symbols),
            candidate_offset=candidate_offset,
            holding_rotation_offset=holding_offset,
            pending_rotation_offset=pending_offset,
            selected_symbols=selected,
            deep_research_symbol_count=len(selected),
            pending_review_selected_count=pending_selected,
            holding_review_selected_count=holding_selected,
            candidate_selected_count=candidate_selected,
            scope_selection_reason=selection_reason,
            deferred_count=len(deferred), deferred_samples=deferred[:32],
            scope_status=("READY" if selected else "WAITING"),
            scope_reason=(
                None if selected
                else "WAITING_MARKET_DATA" if (
                    missing_detail or unverified_detail or unchecked_detail_candidates
                )
                else base.get("reason_code") or "NO_RISK_OR_CANDIDATE"
            ),
        )
        if not selected and (
            missing_detail or unverified_detail or unchecked_detail_candidates
        ):
            base["reason_code"] = "WAITING_MARKET_DATA"
        self._last_scope_metadata = base
        return tuple(selected), base


def _ensure_deferred_grant(
    profile: Path,
    configuration: Mapping[str, Any],
    *,
    profile_lease: ProfileLease,
) -> BudgetStore:
    store = BudgetStore(profile / "model-budget.sqlite3", profile_lease=profile_lease)
    grant_id = str(configuration["model_grant_id"])
    account_id = str(configuration["model_account_id"])
    grant = BudgetGrant(
        grant_id,
        int(configuration["model_grant_version"]),
        account_id,
        BudgetKind.MODEL,
        LOCAL_CONTEXT_TOKEN_CAPACITY,
        Decimal("262144"),
        Decimal("4096"),
        64,
        512,
        64_000,
    )
    try:
        store.register_grant(grant)
    except Exception as exc:
        # Existing grants are immutable.  Reuse only the exact configured grant;
        # the client constructor will reject a wrong unit or inactive grant.
        try:
            existing = store.grant(grant_id)
        except Exception as lookup_error:
            raise PaperRuntimeResourceError("PAPER_MODEL_BUDGET_UNAVAILABLE") from lookup_error
        fields = ("grant_id", "grant_version", "account_id", "kind", "currency",
                  "max_output_tokens", "max_input_bytes")
        if any(getattr(existing, name) != getattr(grant, name) for name in fields):
            raise PaperRuntimeResourceError("PAPER_MODEL_BUDGET_BINDING_MISMATCH") from exc
    return store


def _deferred_model_client(
    profile: Path,
    configuration: Mapping[str, Any],
    *,
    profile_lease: ProfileLease,
) -> BudgetedModelClient:
    store = _ensure_deferred_grant(profile, configuration, profile_lease=profile_lease)
    provider_id = str(configuration["model_provider_id"])
    model_name = str(configuration["model_name"])
    return BudgetedModelClient(
        store=store,
        grant_id=str(configuration["model_grant_id"]),
        provider_config=LLMProviderConfig(
            "openai-compatible", "http://127.0.0.1:1/v1", model_name, model_name, 30, 0
        ),
        api_key=None,
        evidence=ModelServiceEvidence(
            EvidenceOrigin.DEFERRED_LOCAL_PROCESS, ModelLocation.LOCAL, provider_id
        ),
        request_worst_cost=4096,
        max_output_tokens=512,
        timeout_seconds=30,
        enforce_budget=False,
    )


def _configured_model_client(
    profile: Path,
    configuration: Mapping[str, Any],
    *,
    profile_lease: ProfileLease,
):
    from aq_next.providers.configured_model import load_configured_model

    capability = load_configured_model(
        profile,
        expected_model=str(configuration["model_name"]),
        profile_lease=profile_lease,
    )
    capability = replace(capability, provider_id=str(configuration["model_provider_id"]))
    if not capability.config.enabled:
        raise PaperRuntimeResourceError("PAPER_MODEL_NOT_ENABLED", "enable the selected model in Settings first")
    store = BudgetStore(profile / "model-budget.sqlite3", profile_lease=profile_lease)
    try:
        client = capability.create_usage_client(
            store=store, grant_id=str(configuration["model_grant_id"]),
            grant_version=int(configuration["model_grant_version"]),
            account_id=str(configuration["model_account_id"]),
        )
    except BudgetedProviderError as exc:
        if exc.code == "GRANT_REVOKED":
            raise
        raise PaperRuntimeResourceError("PAPER_MODEL_BUDGET_BINDING_MISMATCH") from exc
    grant = store.grant(str(configuration["model_grant_id"]))
    from aq_next.research.controlled_graph import ControlledTradingAgentsGraphRunner

    runner = ControlledTradingAgentsGraphRunner(
        resource_root() / "vendor", capability=capability, profile=profile,
        profile_lease=profile_lease,
        budget_store=store, budget_grant_id=grant.grant_id,
        budget_request_cost=grant.max_request_cost, enforce_budget=False,
        budget_output_tokens=capability.config.max_output_tokens,
    )
    return client, runner


def _verify_assembled_config4(profile: Path, configuration: Mapping[str, Any]) -> None:
    """Require the saved CONFIG/4 or CONFIG/5 body and its assembly receipt."""
    try:
        from aq_next.paper_account_config import inspect_account_configuration
        from aq_next.paper_account_assembly import inspect_account_assembly

        saved = inspect_account_configuration(profile)
        assembly = inspect_account_assembly(profile)
    except Exception as exc:
        raise PaperRuntimeResourceError("PAPER_CONFIG4_RECOVERY_BINDING_INVALID") from exc
    if (
        saved.get("status") != "CONFIGURED"
        or saved.get("configuration") != dict(configuration)
        or configuration.get("schema") not in {
            "AQN-PAPER-ACCOUNT-CONFIG/4", "AQN-PAPER-ACCOUNT-CONFIG/5",
        }
        or assembly.get("status") != "ASSEMBLED"
        or assembly.get("assembly", {}).get("configuration_digest") != configuration.get("digest")
        or assembly.get("assembly", {}).get("account_id") != configuration.get("account_id")
        or assembly.get("assembly", {}).get("initial_cash") != configuration.get("initial_cash")
    ):
        raise PaperRuntimeResourceError("PAPER_CONFIG4_RECOVERY_BINDING_INVALID")


def _verify_assembled_config6(
    profile: Path,
    configuration: Mapping[str, Any],
    *,
    profile_lease: ProfileLease,
) -> None:
    """Verify the exact saved CONFIG/6 body, assembly and original Ledger binding."""
    return _verify_assembled_static_config(
        profile, configuration, profile_lease=profile_lease,
        expected_schema="AQN-PAPER-ACCOUNT-CONFIG/6", error_code="PAPER_CONFIG6_RECOVERY_BINDING_INVALID",
    )


def _verify_assembled_config7(profile, configuration, *, profile_lease):
    return _verify_assembled_static_config(
        profile, configuration, profile_lease=profile_lease,
        expected_schema="AQN-PAPER-ACCOUNT-CONFIG/7", error_code="PAPER_CONFIG7_RECOVERY_BINDING_INVALID",
    )


def _verify_assembled_static_config(profile, configuration, *, profile_lease, expected_schema, error_code):
    try:
        from aq_next.paper_account_config import (
            _validate_config6_ledger_binding,
            inspect_account_configuration,
        )
        from aq_next.paper_account_assembly import inspect_account_assembly

        saved = inspect_account_configuration(profile)
        assembly = inspect_account_assembly(profile)
        _validate_config6_ledger_binding(
            profile, configuration, profile_lease=profile_lease,
        )
    except Exception as exc:
        raise PaperRuntimeResourceError(error_code) from exc
    receipt = assembly.get("assembly") if isinstance(assembly, Mapping) else None
    if (
        saved.get("status") != "CONFIGURED"
        or saved.get("configuration") != dict(configuration)
        or configuration.get("schema") != expected_schema
        or not isinstance(receipt, Mapping)
        or assembly.get("status") != "ASSEMBLED"
        or receipt.get("configuration_digest") != configuration.get("digest")
        or receipt.get("account_id") != configuration.get("account_id")
        or receipt.get("initial_cash") != configuration.get("initial_cash")
    ):
        raise PaperRuntimeResourceError(error_code)


def _verified_config6_preset_policy_additions(
    profile: Path,
    configuration: Mapping[str, Any],
    *,
    profile_lease: ProfileLease,
) -> dict[str, str]:
    """Return policy manifests proven by consumed Scheduler preset generations.

    This is a recovery-only read path. It opens the existing Workspace and
    Scheduler owners read-only, replays each consumed preset from the exact
    saved CONFIG/6 or /7 body, and returns only the resulting immutable policy
    manifests. It never repairs either journal or changes the Ledger.
    """
    from aq_next.paper_account_config import (
        SCHEMA_V6, SCHEMA_V7,
        _canonical as _config_canonical,
        _parse_body as _parse_config_body,
        inspect_account_configuration,
        policy_binding_digest,
        validate_executable_preset_policy_binding,
    )
    from aq_next.execution.paper_default_policy import paper_default_policy_from_manifest
    from aq_next.paper_presets import (
        PaperPresetError,
        _build_preset_derivation_context,
        _validated_record,
    )
    from aq_next.paper_scheduler import PaperScheduler, PaperSchedulerError
    from aq_next.strategy_workspace import StrategyWorkspaceStore

    profile = Path(profile).resolve(strict=True)
    if (
        type(profile_lease) is not ProfileLease
        or profile_lease.profile_root.resolve(strict=True) != profile
        or not isinstance(configuration, Mapping)
        or configuration.get("schema") not in {SCHEMA_V6, SCHEMA_V7}
    ):
        raise PaperRuntimeResourceError("PAPER_CONFIG6_RECOVERY_BINDING_INVALID")
    try:
        saved = inspect_account_configuration(profile)
        base = saved.get("configuration") if isinstance(saved, Mapping) else None
        if (
            saved.get("status") != "CONFIGURED"
            or type(base) is not dict
            or base != dict(configuration)
            or _parse_config_body((_config_canonical(base) + "\n").encode("utf-8")) != base
        ):
            raise ValueError("saved CONFIG/6 changed")

        workspace = StrategyWorkspaceStore(profile, profile_lease=profile_lease)
        scheduler = PaperScheduler(
            profile,
            profile_lease=profile_lease,
            runner=lambda _task: None,
        )
        verified = scheduler._read_verified()
        reservations = verified.get("preset_activations")
        tasks = verified.get("tasks")
        if type(reservations) is not list or type(tasks) is not dict:
            raise ValueError("Scheduler activation history unavailable")
        reservation_by_generation: dict[int, tuple[str, dict[str, Any], dict[str, Any]]] = {}
        for value in reservations:
            if type(value) is not tuple or len(value) != 3:
                raise ValueError("Scheduler activation receipt malformed")
            command_key, request, receipt = value
            generation = receipt.get("activation_generation") if type(receipt) is dict else None
            if (
                type(command_key) is not str
                or type(request) is not dict
                or type(receipt) is not dict
                or type(generation) is not int
                or generation < 1
                or generation in reservation_by_generation
            ):
                raise ValueError("Scheduler activation receipt malformed")
            reservation_by_generation[generation] = (command_key, request, receipt)

        consumed_by_generation: dict[int, dict[str, Any]] = {}
        stable_binding_fields = (
            "activation_command_key", "activation_task_key", "preset_ref",
            "preset_digest", "configuration_digest",
            "qualification_report_digest", "request_digest",
            "activation_generation",
        )
        for task in tasks.values():
            if type(task) is not dict:
                raise ValueError("Scheduler task malformed")
            binding = task.get("preset_activation_binding")
            if binding is None:
                continue
            if not PaperScheduler._preset_task_binding_valid(binding, task):
                raise PaperSchedulerError("SCHEDULER_PRESET_ACTIVATION_INTEGRITY_FAILURE")
            generation = binding["activation_generation"]
            reserved = reservation_by_generation.get(generation)
            if reserved is None:
                raise PaperSchedulerError("SCHEDULER_PRESET_ACTIVATION_INTEGRITY_FAILURE")
            command_key, _request, receipt = reserved
            if (
                binding["activation_command_key"] != command_key
                or binding["activation_task_key"] != receipt.get("task_key")
                or binding["preset_ref"] != receipt.get("preset_ref")
                or any(binding.get(field) != receipt.get(field) for field in (
                    "preset_digest", "configuration_digest",
                    "qualification_report_digest", "request_digest",
                ))
            ):
                raise PaperSchedulerError("SCHEDULER_PRESET_ACTIVATION_INTEGRITY_FAILURE")
            stable_binding = {field: binding[field] for field in stable_binding_fields}
            prior = consumed_by_generation.get(generation)
            if prior is not None and prior != stable_binding:
                raise PaperSchedulerError("SCHEDULER_PRESET_ACTIVATION_INTEGRITY_FAILURE")
            consumed_by_generation[generation] = stable_binding

        additions: dict[str, str] = {}
        base_policy_id = base.get("policy_id")
        base_account_id = base.get("account_id")
        for generation in sorted(consumed_by_generation):
            binding = consumed_by_generation[generation]
            preset_ref = binding["preset_ref"]
            preset_digest = binding["preset_digest"]
            if (
                type(preset_ref) is not dict
                or set(preset_ref) != {"preset_id", "version"}
                or type(preset_ref.get("preset_id")) is not str
                or type(preset_ref.get("version")) is not int
            ):
                raise PaperRuntimeResourceError("PAPER_CONFIG6_RECOVERY_BINDING_INVALID")
            stored = workspace.get_executable_preset(
                expected_account_id=base_account_id,
                preset_id=preset_ref["preset_id"],
                preset_version=preset_ref["version"],
                preset_digest="sha256:" + preset_digest,
            )
            record = _validated_record(stored, account_id=base_account_id)
            body_wrapper = record.get("account_configuration")
            target_body = body_wrapper.get("body") if type(body_wrapper) is dict else None
            if (
                record.get("preset_id") != preset_ref["preset_id"]
                or record.get("preset_version") != preset_ref["version"]
                or record.get("preset_digest", "").removeprefix("sha256:") != preset_digest
                or type(target_body) is not dict
                or target_body.get("digest") != binding.get("configuration_digest")
            ):
                raise PaperRuntimeResourceError("PAPER_CONFIG6_RECOVERY_BINDING_INVALID")

            context = _build_preset_derivation_context(
                workspace=workspace,
                account_id=base_account_id,
                current_configuration=base,
                target=record,
            )
            prior_body: Mapping[str, Any] = base
            for entry in context["lineage"]:
                versioned = entry["preset"]
                versioned_body = versioned["account_configuration"]["body"]
                validate_executable_preset_policy_binding(prior_body, versioned_body)
                prior_body = versioned_body
            if type(prior_body) is not dict or prior_body != target_body:
                raise PaperRuntimeResourceError("PAPER_CONFIG6_RECOVERY_BINDING_INVALID")

            bundle_key = "daily_execution_bundle" if base["schema"] == SCHEMA_V7 else "execution_bundle"
            manifest = target_body[bundle_key]["policy_manifest"]
            target_policy = paper_default_policy_from_manifest(manifest)
            rebuilt_manifest = json.loads(_config_canonical(target_policy.manifest()))
            if (
                rebuilt_manifest != manifest
                or target_policy.policy_id != target_body.get("policy_id")
                or target_body.get("policy_digest") != policy_binding_digest(rebuilt_manifest)
            ):
                raise PaperRuntimeResourceError("PAPER_CONFIG6_RECOVERY_BINDING_INVALID")
            target_policy_id = target_policy.policy_id
            if target_policy_id == base_policy_id:
                continue
            canonical_manifest = _config_canonical(rebuilt_manifest)
            prior_manifest = additions.get(target_policy_id)
            if prior_manifest is not None and prior_manifest != canonical_manifest:
                raise PaperRuntimeResourceError("PAPER_CONFIG6_RECOVERY_BINDING_INVALID")
            additions[target_policy_id] = canonical_manifest
        return additions
    except PaperRuntimeResourceError:
        raise
    except Exception as exc:
        code = getattr(exc, "code", None)
        raise PaperRuntimeResourceError(
            "PAPER_CONFIG6_RECOVERY_BINDING_INVALID",
            code if type(code) is str else type(exc).__name__,
        ) from None


def _config5_fill_contract_matches(
    configuration: Mapping[str, Any], market_data: Any,
) -> bool:
    """Check the active partial resolver against the saved /7 manifest."""
    if (
        not isinstance(configuration, Mapping)
        or configuration.get("schema") != "AQN-PAPER-ACCOUNT-CONFIG/5"
        or market_data is None
    ):
        return False
    try:
        from aq_next.paper_account_config import validate_execution_bundle
        from aq_next.data.paper_market_data import PARTIAL_BAR_SOURCE_EVIDENCE_CONTRACT_ID
        from aq_next.persistence.ledger import PAPER_SIMULATION_SETTLE_SECONDS

        risk = {
            key: configuration[key]
            for key in ("max_position_lots", "max_cash_fraction")
            if key in configuration
        }
        validated = validate_execution_bundle(
            configuration["execution_bundle"],
            policy_id=str(configuration["policy_id"]),
            policy_digest=str(configuration["policy_digest"]),
            symbols=configuration["symbols"],
            schedule=configuration["schedule"],
            selected_source_ids=configuration["minute_bar_source_provider_contract_ids"],
            risk=risk,
            simulation_closeout_policy_id=configuration.get(
                "simulation_closeout_policy_id"
            ),
        )
        manifest = validated["policy_manifest"]
        source_manifest = manifest["minute_bar_source"]
        partial_manifest = manifest["partial_fill"]
        closeout_manifest = manifest["simulation_closeout"]
        source_contract = market_data.minute_bar_source_contract()
        closeout_contract = market_data.partial_simulation_closeout_contract()
        if not isinstance(source_contract, Mapping) or not isinstance(closeout_contract, Mapping):
            return False
        source_provider_id = source_contract.get("provider_contract_id")
        expected_source_contract = {
            "contract_id": source_manifest["contract_id"],
            "provider_contract_id": source_provider_id,
            "phase_contract_id": source_manifest["phase_contract_id"],
            "volume_unit": source_manifest["volume_unit"],
            "price_basis": source_manifest["price_basis"],
            "timestamp_basis": source_manifest["timestamp_basis"],
            "interval_seconds": source_manifest["interval_seconds"],
            "rule_version": source_manifest["rule_version"],
        }
        expected_closeout_contract = {
            "policy_id": closeout_manifest["policy_id"],
            "execution_mode": closeout_manifest["execution_mode"],
            "reference_interval_seconds": closeout_manifest["reference_interval_seconds"],
            "timestamp_alignment": closeout_manifest["timestamp_alignment"],
            "capacity_policy_id": partial_manifest["capacity_policy_id"],
            "source_evidence_contract_id": PARTIAL_BAR_SOURCE_EVIDENCE_CONTRACT_ID,
            "source_provider_contract_id": source_provider_id,
        }
        return (
            type(source_provider_id) is str
            and source_provider_id in source_manifest["provider_contract_ids"]
            and type(closeout_manifest.get("settle_after_seconds")) is int
            and closeout_manifest["settle_after_seconds"] == PAPER_SIMULATION_SETTLE_SECONDS
            and partial_manifest["policy_id"] == "PAPER_PARTIAL_FILL@1"
            and closeout_manifest["policy_id"] == "PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE@1"
            and source_contract == expected_source_contract
            and closeout_contract == expected_closeout_contract
            and callable(getattr(market_data, "resolve_partial_order", None))
        )
    except Exception:  # noqa: BLE001 - missing or changed capability stays NOT_READY
        return False


def _unavailable_config4_client(
    profile: Path, configuration: Mapping[str, Any], reason: str,
) -> UnavailableModelClient:
    return UnavailableModelClient(
        model_name=str(configuration["model_name"]),
        provider_id=str(configuration["model_provider_id"]),
        grant_id=str(configuration["model_grant_id"]),
        grant_version=configuration["model_grant_version"],
        account_id=str(configuration["model_account_id"]),
        configuration_digest=str(configuration["digest"]),
        profile_path=profile,
        budget_path=profile / "model-budget.sqlite3",
        reason=reason,
        _token=_UNAVAILABLE_CLIENT_TOKEN,
    )


def _config4_routes_match_current_connection(
    capability: Any,
    configuration: Mapping[str, Any],
    *,
    team_model_config: object | None = None,
    team_model_config_saved: bool = False,
) -> bool:
    from aq_next.providers.configured_model import endpoint_identity, public_connection_digest

    endpoint = endpoint_identity(capability.config)
    if capability.provider_id != configuration["model_provider_id"]:
        return False
    if team_model_config_saved is True:
        from aq_next.providers.team_model_config import (
            TeamModelConfigError,
            resolve_team_model_routes,
            route_binding_identity,
        )

        global_config = {
            "provider_type": capability.config.provider_type,
            "base_url": capability.config.base_url,
            "protocol": capability.config.protocol,
            "deployment": capability.config.deployment,
            "api_key_ref": capability.config.api_key_ref,
            "quick_model": capability.config.quick_model,
        }
        try:
            expected_roles = resolve_team_model_routes(global_config, team_model_config)
            actual_roles = configuration["team_role_routes"]
            if len(actual_roles) != len(expected_roles):
                return False
            matching_model = False
            for actual, expected in zip(actual_roles, expected_roles, strict=True):
                if actual["role_id"] != expected["role_id"]:
                    return False
                actual_routes = [actual["primary"], *actual["fallbacks"]]
                expected_routes = [expected["primary"], *expected["fallbacks"]]
                if len(actual_routes) != len(expected_routes):
                    return False
                for actual_route, expected_route in zip(actual_routes, expected_routes, strict=True):
                    identity = route_binding_identity(expected_route)
                    if any(actual_route.get(field) != value for field, value in identity.items()):
                        return False
                    # This owner currently holds one protected connection.
                    # A different reference remains explicitly NOT_READY.
                    if expected_route["credential_ref"] != capability.config.api_key_ref:
                        return False
                    if (
                        expected_route["deployment"] == "USER_CONFIGURED_REMOTE"
                        and not capability.api_key
                    ):
                        return False
                    matching_model |= (
                        actual_route["requested_model_id"] == configuration["model_name"]
                        and actual_route["provider_id"] == configuration["model_provider_id"]
                    )
            return matching_model
        except (TeamModelConfigError, KeyError, TypeError, ValueError):
            return False

    connection = public_connection_digest(
        provider_id=capability.provider_id,
        endpoint=endpoint,
        protocol=capability.config.protocol,
        deployment=capability.config.deployment,
        credential_ref=capability.config.api_key_ref,
    )
    matching_model = False
    for role in configuration["team_role_routes"]:
        for route in (role["primary"], *role["fallbacks"]):
            if (
                route["provider_id"] != capability.provider_id
                or route["public_connection_digest"] != connection
                or route["endpoint_identity"] != endpoint
                or route["protocol"] != capability.config.protocol
                or route["deployment"] != capability.config.deployment
                or route["credential_ref"] != capability.config.api_key_ref
                or route["requested_model_id"] not in {
                    capability.config.quick_model, capability.config.deep_model,
                }
            ):
                return False
            matching_model |= route["requested_model_id"] == configuration["model_name"]
    return matching_model


def _resolve_model_settings_owner(
    profile: Path,
    profile_lease: ProfileLease,
    *,
    model_source_profile: Path | None,
    model_source_lease: ProfileLease | None,
    allow_config6: bool,
    replay_clock: Any | None = None,
) -> tuple[Path, ProfileLease]:
    """Select the original protected connection owner without copying secrets.

    The optional source owner is an input to CONFIG/6 or an explicitly bound
    CONFIG/4 historical replay. Account state, usage grants and Team records
    remain bound to ``profile`` and ``profile_lease``. The returned owner is
    consumed only by ``load_configured_model`` and ``LLMSettingsStore``; no
    credential value crosses this resource boundary.
    """
    if model_source_profile is None and model_source_lease is None:
        return profile, profile_lease
    replay_source = False
    if replay_clock is not None:
        from aq_next.backtest_replay import ReplayBacktestClock
        replay_source = type(replay_clock) is ReplayBacktestClock
    if (
        (allow_config6 is not True and not replay_source)
        or model_source_profile is None
        or type(model_source_lease) is not ProfileLease
    ):
        raise PaperRuntimeResourceError(
            "PAPER_MODEL_CONFIGURATION_SOURCE_BINDING_INVALID"
        )
    try:
        source_profile = Path(model_source_profile).expanduser().absolute().resolve(strict=True)
        target_profile = Path(profile).resolve(strict=True)
        lease_profile = Path(model_source_lease.profile_root).resolve(strict=True)
        if source_profile != lease_profile:
            raise ValueError("model source lease belongs to another profile")
        model_source_lease.assert_store_path(source_profile / "settings.json")
        if source_profile == target_profile and model_source_lease is not profile_lease:
            raise ValueError("same-profile model owner must reuse the account lease")
        if source_profile != target_profile and model_source_lease is profile_lease:
            raise ValueError("separate model source requires its exact source lease")
    except (OSError, RuntimeError, TypeError, ValueError, ProfileLeaseError) as exc:
        raise PaperRuntimeResourceError(
            "PAPER_MODEL_CONFIGURATION_SOURCE_BINDING_INVALID"
        ) from exc
    return source_profile, model_source_lease


def _configured_route_provider_type(route: Mapping[str, Any]) -> str:
    """Resolve only a canonical provider/protocol pair from a frozen route."""
    from aq_next.providers.configured_model import ConfiguredModelError, configured_provider_id

    if not isinstance(route, Mapping):
        raise ConfiguredModelError("ROLE_ROUTE_BINDING_MISMATCH")
    protocol = route.get("protocol")
    provider_type = {
        "openai-chat-completions": "openai-compatible",
        "openai-responses": "openai-compatible",
        "anthropic-messages": "anthropic",
        "google-gemini-generate-content": "google-gemini",
    }.get(protocol)
    if provider_type is None or configured_provider_id(
        provider_type, protocol,
    ) != route.get("provider_id"):
        raise ConfiguredModelError("ROLE_ROUTE_BINDING_MISMATCH")
    return provider_type


def _personal_research_dispatch_guard(configuration, policy_assert_current):
    """Bind D041 restrictions to the original Paper account/configuration.

    The router supplies actual client identity and rechecks it at every send.
    This closure neither qualifies a source nor grants MODEL/DATA usage.
    """
    if policy_assert_current is None:
        return None
    account_id = configuration["account_id"]
    configuration_digest = configuration["digest"]
    paper_mode = configuration.get("schema") == "AQN-PAPER-ACCOUNT-CONFIG/7"

    def guard(context):
        from aq_next.data.personal_research_policy import (
            PERSONAL_LOCAL_RESEARCH, PersonalResearchPolicyError,
            validate_personal_research_model_route,
        )

        try:
            policy = policy_assert_current()
        except Exception:
            return "PERSONAL_RESEARCH_POLICY_REVOKED"
        if (not isinstance(context, Mapping)
                or context.get("account_id") != account_id
                or context.get("configuration_digest") != configuration_digest
                or context.get("phase") not in {"PREFLIGHT", "TOKEN_COUNT", "MODEL_DISPATCH"}
                or policy.get("mode") != PERSONAL_LOCAL_RESEARCH):
            return "PERSONAL_RESEARCH_POLICY_UNAVAILABLE"
        try:
            validate_personal_research_model_route(
                context, execution_mode="PAPER" if paper_mode else "UNSUPPORTED",
            )
        except PersonalResearchPolicyError as exc:
            return exc.code if exc.code in {
                "PERSONAL_RESEARCH_MODEL_ROUTE_UNSUPPORTED", "PERSONAL_RESEARCH_PAPER_ONLY",
            } else "PERSONAL_RESEARCH_POLICY_UNAVAILABLE"
        except Exception:
            return "PERSONAL_RESEARCH_POLICY_UNAVAILABLE"
        return None

    return guard


_TRANSIENT_TRUSTED_CLOCK_CODES = frozenset({
    "PAPER_TRUSTED_CLOCK_REFRESHING",
    "PAPER_TRUSTED_CLOCK_REALIGNING",
})
# A refresh holds the clock lock for one w32tm probe; measured 0.067-0.081 s on
# the delivery host. Six reads 50 ms apart therefore cover roughly three probes,
# cost at most 250 ms out of the caller request timeout, and stay well below the
# clock own 5 s probe timeout and 0.5 s retry backoff -- those must not be waited
# out because this guard runs while the role router holds its request-scoped
# RLock.
_TRUSTED_CLOCK_READY_ATTEMPTS = 6
_TRUSTED_CLOCK_READY_DELAY_SECONDS = 0.05


def _trusted_clock_ready_reader(
    clock: Callable[[], ClockReading], *, trusted_clock_ready: bool,
) -> Callable[[], bool]:
    """Return the readiness guard that tolerates a bounded refresh window.

    A status() read answers trusted=False with a transient code while the
    sample is being replaced (PAPER_TRUSTED_CLOCK_REFRESHING) or while a
    realignment is still catching up (PAPER_TRUSTED_CLOCK_REALIGNING). Neither
    window is evidence that the clock is untrusted, so the read is repeated a
    bounded number of times instead of failing the caller whole request. An
    untrusted sample carrying any other code, a status probe that raises, a
    payload that is not a dict, and a disabled trusted clock all still fail
    closed on the first read. The wait holds no clock lock: status() takes that
    lock through a single non-blocking acquire.
    """

    def clock_ready() -> bool:
        if trusted_clock_ready is not True:
            return False
        status = getattr(clock, "status", None)
        if not callable(status):
            return True
        for attempt in range(1, _TRUSTED_CLOCK_READY_ATTEMPTS + 1):
            try:
                value = status()
            except Exception:
                return False
            if type(value) is not dict:
                return False
            if value.get("trusted") is True:
                return True
            if (
                attempt >= _TRUSTED_CLOCK_READY_ATTEMPTS
                or value.get("code") not in _TRANSIENT_TRUSTED_CLOCK_CODES
            ):
                return False
            time.sleep(_TRUSTED_CLOCK_READY_DELAY_SECONDS)
        return False

    return clock_ready


def _trusted_model_response_clock(clock, *, trusted_clock_ready: bool):
    if trusted_clock_ready is True and type(clock) is WindowsNtpClock:
        return clock.record_model_response_reading
    return None


def _config4_model_resources(
    profile: Path,
    configuration: Mapping[str, Any],
    *,
    clock: Callable[[], ClockReading],
    trusted_clock_ready: bool,
    disclosure_registry: EquityDisclosureProviderRegistry,
    profile_lease: ProfileLease,
    allow_config6: bool = False,
    allow_config7: bool = False,
    model_source_profile: Path | None = None,
    model_source_lease: ProfileLease | None = None,
    replay_clock: Any | None = None,
    personal_research_dispatch_guard: Callable[[Mapping[str, Any]], str | None] | None = None,
) -> tuple[Any, Any | None, Callable[[], str | None] | None, Any | None,
           TeamRecordStore, str]:
    """Bind clients without creating budget state or issuing model calls."""
    if allow_config6 and allow_config7:
        raise PaperRuntimeResourceError("PAPER_MODEL_CONFIGURATION_SOURCE_BINDING_INVALID")
    static_open = allow_config6 or allow_config7
    model_settings_profile, model_settings_lease = _resolve_model_settings_owner(
        profile,
        profile_lease,
        model_source_profile=model_source_profile,
        model_source_lease=model_source_lease,
        allow_config6=allow_config6,
        replay_clock=replay_clock,
    )
    if replay_clock is not None:
        from aq_next.backtest_replay import ReplayBacktestClock

        if (
            type(replay_clock) is not ReplayBacktestClock
            or clock is not replay_clock
            or configuration.get("schema") != "AQN-PAPER-ACCOUNT-CONFIG/4"
        ):
            raise PaperRuntimeResourceError("PAPER_REPLAY_TEAM_BINDING_INVALID")
    if allow_config7:
        _verify_assembled_config7(
            profile, configuration, profile_lease=profile_lease,
        )
    elif allow_config6:
        _verify_assembled_config6(
            profile, configuration, profile_lease=profile_lease,
        )
    else:
        _verify_assembled_config4(profile, configuration)
    store_state = _read_only_config4_model_grant(
        profile, configuration, profile_lease=profile_lease,
        config6_static=static_open,
    )
    if store_state == "PAPER_MODEL_GRANT_MISSING":
        return (
            _unavailable_config4_client(profile, configuration, store_state),
            None, None, None, TeamRecordStore(profile, profile_lease=profile_lease), store_state,
        )
    if store_state == "PAPER_MODEL_GRANT_REVOKED" or (
        static_open and store_state == "PAPER_MODEL_GRANT_STATE_UNKNOWN"
    ):
        return (
            _unavailable_config4_client(profile, configuration, store_state),
            None, None, None, TeamRecordStore(profile, profile_lease=profile_lease), store_state,
        )

    from aq_next.providers.configured_model import (
        ConfiguredModelError,
        configured_provider_id,
        load_configured_model,
    )

    try:
        capability = load_configured_model(
            model_settings_profile,
            expected_model=str(configuration["model_name"]),
            profile_lease=model_settings_lease,
        )
    except ConfiguredModelError as exc:
        reason = (
            "PAPER_MODEL_CREDENTIAL_NOT_READY"
            if exc.code == "MODEL_CREDENTIAL_MISSING"
            else "PAPER_MODEL_CONNECTION_NOT_READY"
        )
        return (
            _unavailable_config4_client(profile, configuration, reason),
            None, None, None, TeamRecordStore(profile, profile_lease=profile_lease), reason,
        )
    try:
        from aq_next.providers.settings import LLMSettingsStore

        team_model_config, team_model_config_saved = LLMSettingsStore(
            model_settings_profile,
            profile_lease=model_settings_lease,
        ).team_model_settings()
    except Exception:
        reason = "PAPER_MODEL_SETTINGS_NOT_READY"
        return (
            _unavailable_config4_client(profile, configuration, reason),
            None, None, None, TeamRecordStore(profile, profile_lease=profile_lease), reason,
        )
    if not capability.config.enabled or not _config4_routes_match_current_connection(
        capability,
        configuration,
        team_model_config=team_model_config,
        team_model_config_saved=team_model_config_saved,
    ):
        reason = "PAPER_MODEL_CONNECTION_NOT_READY"
        return (
            _unavailable_config4_client(profile, configuration, reason),
            None, None, None, TeamRecordStore(profile, profile_lease=profile_lease), reason,
        )

    # The schema and chain were verified through a read-only SQLite handle
    # above. Reuse the Lease-custodied original owner rather than constructing
    # a path-only BudgetStore view; this owner acquisition is memory-only and
    # does not initialize, migrate, or issue a grant in SQLite.
    store = BudgetStore.acquire_config6_owner(
        bind_profile_store_target(
            profile_lease,
            profile / "model-budget.sqlite3",
            profile_root=profile,
        ),
        profile_lease=profile_lease,
    )
    capability = replace(capability, provider_id=str(configuration["model_provider_id"]))
    route_clients: dict[str, BudgetedModelClient] = {}
    route_capabilities: dict[str, Any] = {}
    config6_initial_fingerprint = None
    config6_sidecars = tuple(
        Path(str(store.path) + suffix) for suffix in ("-journal", "-wal", "-shm")
    )
    if static_open:
        try:
            assert_owned_directory(profile)
            initial_stat = assert_sqlite_owned_paths(store.path, allow_missing=False)
        except (OSError, PathGuardError) as exc:
            raise PaperRuntimeResourceError("PAPER_MODEL_BUDGET_PATH_INVALID") from exc
        if initial_stat is None or any(path.exists() for path in config6_sidecars):
            reason = "PAPER_MODEL_GRANT_STATE_UNKNOWN"
            return (
                _unavailable_config4_client(profile, configuration, reason),
                None, None, None, TeamRecordStore(profile, profile_lease=profile_lease), reason,
            )
        config6_initial_fingerprint = _config6_budget_main_fingerprint(store.path, initial_stat)
        if config6_initial_fingerprint is None:
            reason = "PAPER_MODEL_GRANT_STATE_UNKNOWN"
            return (
                _unavailable_config4_client(profile, configuration, reason),
                None, None, None, TeamRecordStore(profile, profile_lease=profile_lease), reason,
            )

        def config6_read_only_connect():
            def assert_same_snapshot() -> None:
                try:
                    current_stat = assert_sqlite_owned_paths(store.path, allow_missing=False)
                except (OSError, PathGuardError) as exc:
                    raise BudgetedProviderError(
                        "GRANT_STATE_UNKNOWN", "CONFIG/6 grant state changed during read"
                    ) from exc
                if (
                    current_stat is None
                    or any(path.exists() for path in config6_sidecars)
                    or _config6_budget_main_fingerprint(store.path, current_stat)
                    != config6_initial_fingerprint
                ):
                    raise BudgetedProviderError(
                        "GRANT_STATE_UNKNOWN", "CONFIG/6 grant state changed during read"
                    )

            class Config6ReadOnlyConnection(sqlite3.Connection):
                def close(self):
                    validator = getattr(self, "_aqn_config6_snapshot_validator", None)
                    sqlite_scope = getattr(self, "_aqn_profile_sqlite_scope", None)
                    operation_scope = getattr(self, "_aqn_profile_operation_scope", None)
                    self._aqn_profile_sqlite_scope = None
                    self._aqn_profile_operation_scope = None
                    failure = None
                    if validator is not None:
                        try:
                            validator()
                        except BaseException as exc:
                            failure = exc
                    try:
                        super().close()
                    except BaseException as exc:
                        if failure is None:
                            failure = exc
                    if validator is not None:
                        try:
                            validator()
                        except BaseException as exc:
                            if failure is None:
                                failure = exc
                    for scope in (sqlite_scope, operation_scope):
                        if scope is None:
                            continue
                        try:
                            scope.__exit__(None, None, None)
                        except BaseException as exc:
                            if failure is None:
                                failure = exc
                    if failure is not None:
                        raise failure

            try:
                assert_owned_directory(profile)
                current_stat = assert_sqlite_owned_paths(store.path, allow_missing=False)
            except (OSError, PathGuardError) as exc:
                raise BudgetedProviderError(
                    "GRANT_STATE_UNKNOWN", "CONFIG/6 grant state changed during read"
                ) from exc
            if (
                current_stat is None
                or any(path.exists() for path in config6_sidecars)
                or _config6_budget_main_fingerprint(store.path, current_stat)
                != config6_initial_fingerprint
            ):
                raise BudgetedProviderError(
                    "GRANT_STATE_UNKNOWN", "CONFIG/6 grant state changed during read"
                )
            uri = store.path.resolve(strict=True).as_uri() + "?mode=ro&immutable=1"
            operation_scope = profile_lease.operation()
            operation_scope.__enter__()
            sqlite_scope = profile_lease.sqlite_connection_scope()
            connection = None
            sqlite_scope_entered = False
            scopes_attached = False
            try:
                sqlite_scope.__enter__()
                sqlite_scope_entered = True
                connection = sqlite3.connect(
                    uri,
                    uri=True,
                    timeout=10,
                    isolation_level=None,
                    factory=Config6ReadOnlyConnection,
                )
                connection._aqn_profile_operation_scope = operation_scope
                connection._aqn_profile_sqlite_scope = sqlite_scope
                scopes_attached = True
                connection._aqn_config6_snapshot_validator = assert_same_snapshot
                connection.row_factory = sqlite3.Row
                connection.execute("PRAGMA query_only=ON")
                connection.execute("PRAGMA busy_timeout = 10000")
                assert_same_snapshot()
                return connection
            except BaseException:
                if connection is not None:
                    connection.close()
                else:
                    try:
                        if sqlite_scope_entered:
                            sqlite_scope.__exit__(None, None, None)
                    finally:
                        operation_scope.__exit__(None, None, None)
                if connection is not None and not scopes_attached:
                    try:
                        if sqlite_scope_entered:
                            sqlite_scope.__exit__(None, None, None)
                    finally:
                        operation_scope.__exit__(None, None, None)
                raise

        # ConfiguredModelCapability and BudgetedModelClient both re-read the
        # original grant while they bind each route. Keep those exact reads on
        # this one original store, but make construction strictly readonly;
        # dispatch later uses the original BudgetStore connection method.
        store._connect = config6_read_only_connect
    try:
        try:
            for role in configuration["team_role_routes"]:
                for route in (role["primary"], *role["fallbacks"]):
                    route_digest = digest(route)
                    if route_digest in route_clients:
                        continue
                    route_capability = capability
                    if team_model_config_saved:
                        route_provider_type = _configured_route_provider_type(route)
                        route_config = replace(
                            capability.config,
                            provider_type=route_provider_type,
                            base_url=route["endpoint_identity"],
                            protocol=route["protocol"],
                            deployment=route["deployment"],
                            api_key_ref=route["credential_ref"],
                            quick_model=route["requested_model_id"],
                            deep_model=route["requested_model_id"],
                        )
                        route_capability = replace(
                            capability,
                            config=route_config,
                            provider_id=str(route["provider_id"]),
                        )
                    route_capabilities[route_digest] = route_capability
                    route_clients[route_digest] = route_capability.create_role_usage_client(
                        route,
                        store=store,
                        grant_id=str(configuration["model_grant_id"]),
                        grant_version=int(configuration["model_grant_version"]),
                        account_id=str(configuration["model_account_id"]),
                        usage_profile_lease=profile_lease,
                            usage_policy_source_config={
                                "team_role_routes": configuration["team_role_routes"],
                            },
                    )
        finally:
            if static_open:
                # Restore normal dispatch behavior by removing the temporary
                # instance override. The legacy CONFIG/4 and /5 path never
                # shadows BudgetStore._connect on the original object.
                del store._connect
    except ConfiguredModelError:
        reason = "PAPER_MODEL_ROUTE_NOT_READY"
        return (
            _unavailable_config4_client(profile, configuration, reason),
            None, None, None, TeamRecordStore(profile, profile_lease=profile_lease), reason,
        )
    except BudgetedProviderError as exc:
        state_now = _read_only_config4_model_grant(
            profile, configuration, profile_lease=profile_lease,
            config6_static=static_open,
        )
        if state_now == "PAPER_MODEL_GRANT_REVOKED":
            reason = state_now
        elif state_now == "PAPER_MODEL_GRANT_MISSING":
            reason = state_now
        elif static_open and state_now == "PAPER_MODEL_GRANT_STATE_UNKNOWN":
            reason = state_now
        elif static_open and exc.code == "GRANT_STATE_UNKNOWN":
            reason = "PAPER_MODEL_GRANT_STATE_UNKNOWN"
        elif exc.code in {"GRANT_REVOKED", "GRANT_NOT_FOUND"}:
            raise PaperRuntimeResourceError("PAPER_MODEL_BUDGET_STATE_CHANGED") from exc
        else:
            raise PaperRuntimeResourceError("PAPER_MODEL_ROUTE_NOT_READY") from exc
        return (
            _unavailable_config4_client(profile, configuration, reason),
            None, None, None, TeamRecordStore(profile, profile_lease=profile_lease), reason,
        )

    if static_open:
        final_state = _read_only_config4_model_grant(
            profile, configuration, profile_lease=profile_lease,
            config6_static=True,
        )
        try:
            final_stat = assert_sqlite_owned_paths(store.path, allow_missing=True)
        except (OSError, PathGuardError) as exc:
            raise PaperRuntimeResourceError("PAPER_MODEL_BUDGET_PATH_INVALID") from exc
        if final_state in {
            "PAPER_MODEL_GRANT_MISSING", "PAPER_MODEL_GRANT_REVOKED",
            "PAPER_MODEL_GRANT_STATE_UNKNOWN",
        }:
            return (
                _unavailable_config4_client(profile, configuration, final_state),
                None, None, None, TeamRecordStore(profile, profile_lease=profile_lease), final_state,
            )
        if (
            final_state != "ACTIVE" or final_stat is None
            or any(path.exists() for path in config6_sidecars)
            or _config6_budget_main_fingerprint(store.path, final_stat)
            != config6_initial_fingerprint
        ):
            reason = "PAPER_MODEL_GRANT_STATE_UNKNOWN"
            return (
                _unavailable_config4_client(profile, configuration, reason),
                None, None, None, TeamRecordStore(profile, profile_lease=profile_lease), reason,
            )

    client = next((
        item for item in route_clients.values()
        if item.model_id == configuration["model_name"]
        and item.provider_id == configuration["model_provider_id"]
    ), None)
    if client is None:
        raise PaperRuntimeResourceError("PAPER_MODEL_ROUTE_NOT_READY")
    from aq_next.research.team_router import TrustedCapacityRegistry
    from aq_next.research.team_factory import PaperTeamRunnerFactory
    from aq_next.research.team_capacity import _OWNER_TOKEN, _create_team_capacity_owner

    record_store = TeamRecordStore(profile, profile_lease=profile_lease)
    # Build the complete original role/client/grant/usage graph before
    # reporting minute-source gaps. The empty audited capacity catalog keeps
    # inference blocked until an original counter owner is available.
    capacity_owner = _create_team_capacity_owner(
        configuration, route_clients, _token=_OWNER_TOKEN,
    )
    capacity_registry = TrustedCapacityRegistry(_owner=capacity_owner)

    clock_ready = _trusted_clock_ready_reader(
        clock, trusted_clock_ready=trusted_clock_ready,
    )

    record_model_response_clock = _trusted_model_response_clock(
        clock, trusted_clock_ready=trusted_clock_ready,
    )
    team_factory = PaperTeamRunnerFactory(
        profile_dir=profile,
        configuration=configuration,
        record_store=record_store,
        route_clients=route_clients,
        capacity_registry=capacity_registry,
        clock=clock,
        clock_ready=clock_ready,
        disclosure_registry=disclosure_registry,
        personal_research_dispatch_guard=personal_research_dispatch_guard,
        record_model_response_clock=record_model_response_clock,
    )
    if allow_config6:
        from aq_next.providers.model_directory import list_configured_route_model_directory
        from aq_next.providers.model_fallback_discovery import (
            ModelFallbackDiscovery,
            create_discovered_role_usage_client,
            route_service_digest,
        )
        from aq_next.providers.team_model_config import (
            resolve_team_model_routes,
            route_binding_identity,
        )
        from aq_next.research.team_capacity import _OWNER_TOKEN, _create_team_capacity_owner
        from aq_next.research.team_router import TrustedCapacityRegistry
        from aq_next.providers.configured_model import (
            _role_client_credential_binding_code,
            _role_client_credential_dispatch_fence,
        )

        def load_route_directory(route_capability, *, timeout_seconds):
            bound_client = next((
                route_clients[route_digest]
                for route_digest, candidate_capability in route_capabilities.items()
                if candidate_capability is route_capability and route_digest in route_clients
            ), None)
            if bound_client is None:
                raise PaperRuntimeResourceError("PAPER_MODEL_FALLBACK_OWNER_NOT_READY")
            deadline = time.monotonic() + float(timeout_seconds)
            with _role_client_credential_dispatch_fence(
                bound_client, deadline_monotonic=deadline,
            ):
                code = _role_client_credential_binding_code(
                    bound_client, profile_lease=profile_lease,
                )
                if code is not None:
                    raise PaperRuntimeResourceError(code)
                return list_configured_route_model_directory(
                    route_capability, timeout_seconds=timeout_seconds,
                )

        discovery = ModelFallbackDiscovery(load_route_directory)
        global_model_config = {
            "provider_type": capability.config.provider_type,
            "base_url": capability.config.base_url,
            "protocol": capability.config.protocol,
            "deployment": capability.config.deployment,
            "api_key_ref": capability.config.api_key_ref,
            "quick_model": capability.config.quick_model,
        }
        try:
            normalized_team_config = team_model_config
            if not isinstance(normalized_team_config, Mapping):
                raise ValueError("team model settings are not a mapping")
            resolved_settings_routes = resolve_team_model_routes(
                global_model_config, normalized_team_config,
            )
            raw_roles = normalized_team_config.get("roles", ())
            manual_prices: dict[tuple[str, str], float] = {}
            for raw_role, resolved_role in zip(raw_roles, resolved_settings_routes, strict=True):
                raw_by_model = []
                raw_override = raw_role.get("override")
                if isinstance(raw_override, Mapping):
                    raw_by_model.append((raw_override, resolved_role["primary"]))
                raw_by_model.extend(
                    (raw_route, resolved_route)
                    for raw_route, resolved_route in zip(
                        raw_role.get("fallbacks", ()), resolved_role["fallbacks"], strict=True,
                    )
                )
                for raw_route, resolved_route in raw_by_model:
                    price = raw_route.get("manual_price_per_million_usd")
                    if price is None:
                        continue
                    public_route = route_binding_identity(resolved_route)
                    manual_prices[(
                        route_service_digest(public_route), resolved_route["model_id"],
                    )] = float(price)
            fallback_policy = normalized_team_config.get("fallback_policy")
        except Exception:
            # Invalid saved policy or pricing must not change the existing
            # configured-route behavior. Team settings were already validated
            # above, so this is a fail-closed AUTO policy with no manual prices.
            from aq_next.providers.team_model_config import default_model_fallback_policy

            manual_prices = {}
            fallback_policy = default_model_fallback_policy()

        def fallback_service_is_current(service_hash, template) -> bool:
            matching_routes = [
                route
                for role in configuration["team_role_routes"]
                for route in (role["primary"], *role["fallbacks"])
                if route_service_digest(route) == service_hash
            ]
            if not matching_routes:
                return False
            for route in matching_routes:
                client_for_route = route_clients.get(digest(route))
                route_capability = route_capabilities.get(digest(route))
                if (
                    client_for_route is None
                    or route_capability is None
                    or _role_client_credential_binding_code(
                        client_for_route, profile_lease=profile_lease,
                    ) is not None
                ):
                    return False
                try:
                    client_for_route.assert_usage_grant_active()
                    route_capability._credential_binding._lease_ref().assert_owner()
                except Exception:
                    return False
            return True

        def build_fallback_factory(
            *, profile_lease, trusted_runtime_identity, model_grant_identity,
            model_budget_store,
        ):
            if (
                profile_lease is not team_factory._record_store._profile_lease
                or model_budget_store is not store
                or model_grant_identity != (
                    configuration["model_grant_id"],
                    configuration["model_grant_version"],
                    configuration["model_account_id"], BudgetKind.MODEL,
                )
            ):
                raise PaperRuntimeResourceError("PAPER_MODEL_FALLBACK_OWNER_NOT_READY")
            result = discovery.discover(
                account_id=str(configuration["model_account_id"]),
                configuration_digest=str(configuration["digest"]),
                role_routes=configuration["team_role_routes"],
                route_capabilities=route_capabilities,
                policy=fallback_policy,
                manual_prices=manual_prices,
                service_is_current=fallback_service_is_current,
            )
            team_factory._model_fallback_last_result = result
            if not result.candidate_count:
                return team_factory, None
            dynamic_owner = None
            try:
                expanded_configuration = json.loads(json.dumps(configuration))
                expanded_clients = dict(route_clients)
                current_services: dict[str, bool] = {}
                capabilities_by_service = {
                    route_service_digest(route): route_capabilities[digest(route)]
                    for role in configuration["team_role_routes"]
                    for route in (role["primary"], *role["fallbacks"])
                    if digest(route) in route_capabilities
                }
                for role in expanded_configuration["team_role_routes"]:
                    candidates = result.routes_by_role.get(role["role_id"], ())
                    for candidate in candidates:
                        route_digest = digest(candidate)
                        if route_digest in expanded_clients:
                            continue
                        service_hash = candidate["selection_evidence"]["service_digest"]
                        if service_hash not in current_services:
                            current_services[service_hash] = fallback_service_is_current(
                                service_hash, candidate,
                            )
                        if not current_services[service_hash]:
                            continue
                        candidate_capability = capabilities_by_service.get(service_hash)
                        if candidate_capability is None:
                            continue
                        client = create_discovered_role_usage_client(
                            candidate_capability,
                            candidate,
                            store=store,
                            grant_id=str(configuration["model_grant_id"]),
                            grant_version=int(configuration["model_grant_version"]),
                            account_id=str(configuration["model_account_id"]),
                            usage_profile_lease=profile_lease,
                            usage_policy_source_config={
                                "team_role_routes": configuration["team_role_routes"],
                            },
                        )
                        expanded_clients[route_digest] = client
                        role["fallbacks"].append(candidate)
                if expanded_clients.keys() == route_clients.keys():
                    return team_factory, None
                dynamic_owner = _create_team_capacity_owner(
                    expanded_configuration, expanded_clients, _token=_OWNER_TOKEN,
                )
                dynamic_registry = TrustedCapacityRegistry(_owner=dynamic_owner)
                dynamic_factory = PaperTeamRunnerFactory(
                    profile_dir=profile,
                    configuration=expanded_configuration,
                    record_store=record_store,
                    route_clients=expanded_clients,
                    capacity_registry=dynamic_registry,
                    clock=clock,
                    clock_ready=clock_ready,
                    disclosure_registry=disclosure_registry,
                    personal_research_dispatch_guard=personal_research_dispatch_guard,
                    record_model_response_clock=record_model_response_clock,
                )
                dynamic_factory._model_fallback_factory_builder = build_fallback_factory
                dynamic_factory._model_fallback_queue_target = team_factory
                return dynamic_factory, dynamic_owner
            except Exception:
                # Discovery is an optional fallback layer. A malformed or
                # stale discovered route must leave the configured static
                # route chain available to the existing router.
                if dynamic_owner is not None:
                    dynamic_owner.revoke_all()
                return team_factory, None

        team_factory._model_fallback_discovery = discovery
        team_factory._model_fallback_factory_builder = build_fallback_factory
    if allow_config7:
        # A selected RAW daily adapter is only a fact parser. It does not
        # establish current model-input rights or execution qualification.
        return (
            client, None, None, team_factory, record_store,
            "PAPER_TEAM_DAILY_SOURCE_NOT_QUALIFIED",
        )
    try:
        registered_sources = set(
            __import__("aq_next.data.paper_market_data", fromlist=[
                "registered_minute_bar_source_provider_contract_ids"
            ]).registered_minute_bar_source_provider_contract_ids()
        )
    except Exception:
        registered_sources = set()
    expected_sources = set(configuration["minute_bar_source_provider_contract_ids"])
    readiness = (
        "PAPER_TEAM_MINUTE_SOURCE_NOT_READY"
        if not expected_sources or not expected_sources.issubset(registered_sources)
        else "PAPER_TEAM_CAPACITY_NOT_QUALIFIED"
    )
    return (
        client,
        None,
        lambda: (_verify_model_inference(client, str(configuration["model_provider_id"]))
                 or "USER_CONFIGURED_MODEL"),
        team_factory,
        record_store,
        readiness,
    )


def build_replay_team_model_resources(
    profile: Path,
    configuration: Mapping[str, Any],
    *,
    profile_lease: ProfileLease,
    model_source_profile: Path,
    model_source_lease: ProfileLease,
    replay_clock: Any,
    backtest_id: str,
):
    """Bind the original team to a replay child without opening live DATA.

    Configuration and assembly must already exist in the child. Credentials
    stay with the source owner; grants, records and every usage client stay
    with the child. Historical disclosure rights are deliberately absent.
    """
    from aq_next.research.replay_team import bind_replay_team_resources
    from aq_next.backtest_replay import ReplayBacktestClock
    from aq_next.backtest_runner import BACKTEST_ID_PATTERN
    from aq_next.providers.configured_model import load_configured_model
    from aq_next.providers.settings import LLMSettingsStore

    # Unlike the interactive Bootstrap configuration command, the original
    # replay assembler saves CONFIG/4 directly. Issue its missing child usage
    # grant here, once, before entering the read-only product resource builder.
    # Never repair/rebind an existing grant or borrow the parent's usage state.
    if (
        type(profile_lease) is not ProfileLease
        or type(model_source_lease) is not ProfileLease
        or type(replay_clock) is not ReplayBacktestClock
        or type(backtest_id) is not str
        or BACKTEST_ID_PATTERN.fullmatch(backtest_id) is None
        or configuration.get("schema") != "AQN-PAPER-ACCOUNT-CONFIG/4"
    ):
        raise PaperRuntimeResourceError("PAPER_REPLAY_TEAM_BINDING_INVALID")
    profile = Path(profile).resolve(strict=True)
    source, source_lease = _resolve_model_settings_owner(
        profile, profile_lease, model_source_profile=model_source_profile,
        model_source_lease=model_source_lease, allow_config6=False,
        replay_clock=replay_clock,
    )
    account_id = configuration.get("account_id")
    if (
        profile != profile_lease.profile_root.resolve(strict=True)
        or profile != (source / "backtest" / backtest_id).resolve(strict=True)
        or type(account_id) is not str or not account_id
        or configuration.get("model_account_id") != account_id
        or configuration.get("model_grant_id") != (
            "paper-model-grant-" + hashlib.sha256(account_id.encode("utf-8")).hexdigest()[:24]
        )
        or type(configuration.get("model_grant_version")) is not int
        or configuration["model_grant_version"] != 1
    ):
        raise PaperRuntimeResourceError("PAPER_REPLAY_TEAM_BINDING_INVALID")
    with source_lease.operation(), profile_lease.operation():
        reading = replay_clock()
        if type(reading) is not ClockReading or reading.origin != "REPLAY_BACKTEST_CLOCK":
            raise PaperRuntimeResourceError("PAPER_REPLAY_TEAM_BINDING_INVALID")
        _verify_assembled_config4(profile, configuration)
        state = _read_only_config4_model_grant(
            profile, configuration, profile_lease=profile_lease,
        )
        if state == "PAPER_MODEL_GRANT_MISSING":
            capability = load_configured_model(
                source, expected_model=str(configuration["model_name"]),
                profile_lease=source_lease,
            )
            team, saved = LLMSettingsStore(source, profile_lease=source_lease).team_model_settings()
            if not capability.config.enabled or not _config4_routes_match_current_connection(
                capability, configuration, team_model_config=team,
                team_model_config_saved=saved,
            ):
                raise PaperRuntimeResourceError("PAPER_MODEL_CONNECTION_NOT_READY")
            routes = configuration["team_role_routes"]
            capacities = [
                route["capacity"] for role in routes
                for route in (role["primary"], *role["fallbacks"])
            ]
            BudgetStore(
                profile / "model-budget.sqlite3", profile_lease=profile_lease,
            ).ensure_model_usage_grant(
                configuration["model_grant_id"], configuration["model_grant_version"], account_id,
                source_config={"team_role_routes": routes},
                max_output_tokens=max(item["output_tokens"] for item in capacities),
                max_input_bytes=max(item["max_input_bytes"] for item in capacities),
            )

    values = _config4_model_resources(
        Path(profile), configuration, profile_lease=profile_lease,
        clock=replay_clock, trusted_clock_ready=True,
        disclosure_registry=None,
        model_source_profile=model_source_profile,
        model_source_lease=model_source_lease,
        replay_clock=replay_clock,
    )
    client, _provider, _verify_inference, factory, records, readiness = values
    # Constructing resources is not an inference probe. Never invoke the
    # original verification callback here or borrow a current DATA registry.
    if factory is None or client is None:
        raise PaperRuntimeResourceError(readiness)
    owner = None
    if factory is not None:
        registry = getattr(factory, "_capacity_registry", None)
        owner = getattr(registry, "capacity_owner", None)
    closers = (owner.revoke_all,) if owner is not None else ()
    try:
        return bind_replay_team_resources(
            profile_dir=Path(profile), profile_lease=profile_lease,
            backtest_id=backtest_id, configuration=configuration,
            replay_clock=replay_clock, budget_client=client,
            team_runner_factory=factory, team_record_store=records,
            research_team_readiness=readiness, resource_closers=closers,
        )
    except BaseException:
        for close in closers:
            close()
        raise


def build_observation_only_model_dispatcher(
    profile: Path,
    configuration: Mapping[str, Any],
    *,
    profile_lease: ProfileLease,
    model_source_profile: Path,
    model_source_lease: ProfileLease,
):
    """Build a bounded observation dispatcher over a CONFIG/3 Bootstrap account.

    The dedicated account owns MODEL usage and Team records. The protected
    source profile supplies the configured connection and credential through
    its existing owner; the account stores only public connection settings.
    This path does not build Paper runtime resources, qualify DATA or capacity,
    open an App, or expose execution authority.
    """
    from aq_next.paper_account_assembly import inspect_account_assembly
    from aq_next.paper_account_config import inspect_account_configuration
    from aq_next.providers.configured_model import (
        ConfiguredModelError,
        load_configured_model,
    )
    from aq_next.providers.settings import LLMSettingsStore
    from aq_next.research.observation import ObservationModelDispatcher
    from aq_next.research.team import MODEL_ROLE_IDS
    from aq_next.paper_bootstrap import _build_current_config4_team_role_routes
    if (
        not isinstance(configuration, Mapping)
        or configuration.get("schema") != "AQN-PAPER-ACCOUNT-CONFIG/3"
        or type(profile_lease) is not ProfileLease
        or type(model_source_lease) is not ProfileLease
    ):
        raise PaperRuntimeResourceError("PAPER_RESEARCH_OBSERVATION_BINDING_INVALID")
    try:
        account_root = Path(profile).resolve(strict=True)
        source_root = Path(model_source_profile).resolve(strict=True)
        if (
            Path(profile_lease.profile_root).resolve(strict=True) != account_root
            or Path(model_source_lease.profile_root).resolve(strict=True) != source_root
            or account_root == source_root
        ):
            raise ValueError("profile pair")
        profile_lease.assert_owner()
        model_source_lease.assert_owner()
        stored = inspect_account_configuration(account_root)
        assembly = inspect_account_assembly(account_root)
        if (
            stored.get("status") != "CONFIGURED"
            or stored.get("configuration") != dict(configuration)
            or assembly.get("status") != "ASSEMBLED"
            or assembly.get("assembly", {}).get("account_id") != configuration.get("account_id")
            or assembly.get("assembly", {}).get("configuration_digest") != configuration.get("digest")
        ):
            raise ValueError("configuration assembly")
    except Exception as exc:
        code = getattr(exc, "code", None)
        raise PaperRuntimeResourceError(
            code if type(code) is str else "PAPER_RESEARCH_OBSERVATION_BINDING_INVALID"
        ) from None

    try:
        source_store = LLMSettingsStore(source_root, profile_lease=model_source_lease)
        account_store = LLMSettingsStore(account_root, profile_lease=profile_lease)
        source_public = source_store._legacy_config()
        account_public = account_store._legacy_config()
        source_team, source_team_saved = source_store.team_model_settings()
        account_team, account_team_saved = account_store.team_model_settings()
        public_fields = (
            "provider_type", "base_url", "quick_model", "deep_model", "timeout",
            "max_retries", "protocol", "deployment", "api_key_ref", "reasoning_effort",
            "max_output_tokens", "max_input_bytes", "display_name",
            "capacity_context_tokens", "capacity_context_source",
            "capacity_context_source_ref", "capacity_context_observed_at",
            "capacity_context_model_id",
            "compatibility_profile", "enabled",
        )
        from aq_next.providers.configured_model import configured_provider_id

        if (
            any(account_public.get(key) != source_public.get(key) for key in public_fields)
            or account_team_saved != source_team_saved
            or account_team != source_team
            or configured_provider_id(
                source_public.get("provider_type"), source_public.get("protocol"),
            ) != configuration.get("model_provider_id")
            or source_public.get("enabled") is not True
        ):
            raise ValueError("public model settings diverged")
        capability = load_configured_model(
            source_root,
            expected_model=str(configuration["model_name"]),
            profile_lease=model_source_lease,
        )
    except ConfiguredModelError as exc:
        raise PaperRuntimeResourceError("PAPER_RESEARCH_OBSERVATION_MODEL_NOT_READY", exc.code) from None
    except Exception as exc:
        code = getattr(exc, "code", None)
        raise PaperRuntimeResourceError(
            code if type(code) is str else "PAPER_RESEARCH_OBSERVATION_MODEL_NOT_READY"
        ) from None
    if (
        capability.provider_id != configuration.get("model_provider_id")
        or capability.config.enabled is not True
    ):
        raise PaperRuntimeResourceError("PAPER_MODEL_CONNECTION_NOT_READY")
    try:
        from aq_next.paper_account_config import FILE_NAME as ACCOUNT_CONFIG_FILE

        metadata_time = datetime.fromtimestamp(
            (account_root / ACCOUNT_CONFIG_FILE).stat().st_mtime,
            tz=timezone.utc,
        ).isoformat(timespec="seconds")
        route_rows = _build_current_config4_team_role_routes(
            source_root,
            model_source_lease,
            observed_at=metadata_time,
        )
    except Exception as exc:
        code = getattr(exc, "code", None)
        raise PaperRuntimeResourceError(
            code if type(code) is str else "PAPER_RESEARCH_OBSERVATION_ROUTE_NOT_READY"
        ) from None
    if not _config4_routes_match_current_connection(
        capability,
        {
            "model_name": configuration["model_name"],
            "model_provider_id": configuration["model_provider_id"],
            "team_role_routes": route_rows,
        },
        team_model_config=source_team,
        team_model_config_saved=source_team_saved,
    ):
        raise PaperRuntimeResourceError("PAPER_MODEL_CONNECTION_NOT_READY")
    role_routes = {
        row["role_id"]: (row["primary"], *row["fallbacks"])
        for row in route_rows
    }
    if set(role_routes) != set(MODEL_ROLE_IDS):
        raise PaperRuntimeResourceError("TEAM_FACTORY_ROUTE_CAPABILITY_INVALID")
    route_digests = {
        digest(route): route
        for routes in role_routes.values()
        for route in routes
    }
    model_route_present = any(
        route.get("requested_model_id") == configuration.get("model_name")
        and route.get("provider_id") == configuration.get("model_provider_id")
        for route in route_digests.values()
    )
    if not model_route_present:
        raise PaperRuntimeResourceError("PAPER_MODEL_ROUTE_NOT_READY")

    store = BudgetStore(account_root / "model-budget.sqlite3", profile_lease=profile_lease)
    grant_id = str(configuration["model_grant_id"])
    grant_version = int(configuration["model_grant_version"])
    model_account_id = str(configuration["model_account_id"])
    max_output_tokens = max(route["capacity"]["output_tokens"] for route in route_digests.values())
    max_input_bytes = max(route["capacity"]["max_input_bytes"] for route in route_digests.values())
    try:
        store.assert_active(grant_id)
        grant = store.grant(grant_id)
        if (
            grant.grant_version != grant_version
            or grant.account_id != model_account_id
            or grant.kind is not BudgetKind.MODEL
        ):
            raise ValueError("observation grant identity")
    except Exception as exc:
        code = getattr(exc, "code", None)
        raise PaperRuntimeResourceError(
            code if type(code) is str else "PAPER_MODEL_GRANT_NOT_READY"
        ) from None
    usage_policy_source_config = {"team_role_routes": route_rows}
    try:
        route_clients = {
            route_hash: capability.create_role_usage_client(
                route,
                store=store,
                grant_id=grant_id,
                grant_version=grant_version,
                account_id=model_account_id,
                usage_profile_lease=profile_lease,
                usage_policy_source_config=usage_policy_source_config,
            )
            for route_hash, route in route_digests.items()
        }
    except ConfiguredModelError as exc:
        raise PaperRuntimeResourceError("PAPER_RESEARCH_OBSERVATION_MODEL_NOT_READY", exc.code) from None
    record_store = TeamRecordStore(account_root, profile_lease=profile_lease)
    local_clock = LocalBoundedClock()
    grant_identity = (
        grant_id,
        grant_version,
        model_account_id,
        BudgetKind.MODEL,
    )
    return ObservationModelDispatcher(
        role_routes=role_routes,
        route_clients=route_clients,
        capacity_registry=None,
        record_store=record_store,
        profile_lease=profile_lease,
        credential_profile_lease=model_source_lease,
        observation_only=True,
        model_grant_identity=grant_identity,
        model_budget_store=store,
        configuration_digest=str(configuration.get("digest", "")),
        clock=local_clock,
        # Local monotonic time is used only for observation record timestamps,
        # not as a trusted market clock or a Paper capability.
        clock_ready=lambda: True,
    )


def _verify_model_inference(client: BudgetedModelClient, provider_id: str) -> None:
    """Prove that the bound model can complete one real request.

    This is intentionally a normal budgeted request, not a socket-only health
    check.  The request id is scoped to the launcher-issued provider binding so
    a restarted local process cannot replay a response from a different model
    process.  The probe consumes the configured model budget like any other
    call and is retained in the immutable budget ledger.
    """
    try:
        completion = client.complete(
            "model-readiness-probe:" + provider_id + ":" + uuid4().hex,
            [{
                "role": "user",
                "content": "Return exactly the single word READY. Do not add any other text.",
            }],
        )
    except Exception as exc:
        # Preserve the provider's stable reason code (for example AUTH_FAILED
        # or REMOTE_RATE_LIMITED) without exposing credentials or response
        # bodies.  The resource assembler remains fail-closed: a probe error
        # is never converted into model_ready=True.
        reason = getattr(exc, "code", None) or type(exc).__name__
        raise PaperRuntimeResourceError(
            "PAPER_MODEL_INFERENCE_NOT_READY", str(reason)
        ) from exc
    if not isinstance(completion.content, str) or not completion.content.strip():
        raise PaperRuntimeResourceError("PAPER_MODEL_INFERENCE_NOT_READY", "empty model response")


def _paper_provider_factories(
    profile: Path,
    binding_id: str,
    *,
    profile_lease: ProfileLease,
) -> tuple[Callable[[], Any], ...] | None:
    """Resolve explicit Paper adapters without changing legacy bindings.

    ``None`` selects the established automatic fallback. An empty tuple marks
    a non-legacy binding with no compatible Paper adapter and therefore must
    fail closed. Explicit supported bindings pin exactly one vendor and only
    accept that adapter's bundled connection profile.
    """
    selected = {
        "EFINANCE": (EfinanceAshareProvider, {
            "base_url": "https://push2his.eastmoney.com",
            "connection_mode": "http",
            "auth_mode": "none",
            "auth_env": "",
            "auth_header": "X-API-Key",
            "timeout": 20,
        }),
        "AKSHARE": (AkshareAshareProvider, {
            "base_url": "local://akshare",
            "connection_mode": "sdk",
            "auth_mode": "none",
            "auth_env": "",
            "auth_header": "X-API-Key",
            "timeout": 20,
        }),
    }
    if binding_id in selected:
        factory, expected = selected[binding_id]
        try:
            from aq_next.data.source_settings import DataSourceSettings

            configured = next(
                item for item in DataSourceSettings(
                    profile, profile_lease=profile_lease,
                ).list()
                if item["provider_id"] == binding_id
            )
        except Exception:
            return ()
        if configured.get("configuration_error") or any(
            configured.get(field) != value for field, value in expected.items()
        ):
            raise PaperRuntimeResourceError("PAPER_DATA_SOURCE_SETTINGS_MISMATCH")
        if binding_id == "AKSHARE":
            from aq_next.data.personal_research_policy import PERSONAL_LOCAL_RESEARCH

            # The intraday adapter uses Sina. The personal Tencent selection
            # is daily-only and cannot be opened with compatibility upstreams.
            if configured.get("research_policy_mode") == PERSONAL_LOCAL_RESEARCH:
                raise PaperRuntimeResourceError("PERSONAL_RESEARCH_UPSTREAM_EXCLUDED")
        return (factory,)

    # Older profiles used opaque data-binding ids before the UI exposed source
    # selection. Preserve that contract instead of treating such ids as vendors.
    automatic = {
        "", "PAPER-DEFAULT-DATA", "pending-real-data", "pending-real-data@1",
        "market-data-binding@1", "hithink-contract", "controlled-data@1",
        "app-data@1", "app-data@2",
    }
    if binding_id in automatic:
        return None

    # An unrecognised id is not evidence for the legacy auto source. It could
    # be a misspelled or newer configured vendor, so guessing would execute the
    # wrong data binding under a valid account digest.
    return ()


def _local_model_asset_directory(configuration: Mapping[str, Any]) -> Path:
    selected = configuration.get("local_model_resource_dir")
    if selected is None:
        return resource_root() / "build" / "local-model-candidate-20260915-qwen3-4b"
    if type(selected) is not str or not selected.strip():
        raise PaperRuntimeResourceError("PAPER_LOCAL_MODEL_RESOURCE_DIR_INVALID")
    directory = Path(selected)
    if not directory.is_absolute():
        raise PaperRuntimeResourceError("PAPER_LOCAL_MODEL_RESOURCE_DIR_INVALID")
    # Artifact tree ownership, source revision, runtime manifest and pinned
    # hashes remain checked by LocalLlamaLauncher before it starts a process.
    return directory


@_retain_acquired_resource_cursor
def build_product_runtime_resources(
    profile: Path,
    configuration: Mapping[str, Any],
    *,
    profile_lease: ProfileLease,
    model_source_profile: Path | None = None,
    model_source_lease: ProfileLease | None = None,
    paper_provider_factories: tuple[Callable[[], Any], ...] | None = None,
    spot_directory_provider_factory: Callable[[], Any] | None = None,
    official_listing_directory_provider: Any | None = None,
    clock_override: Callable[[], ClockReading] | None = None,
    trusted_clock_ready_override: bool | None = None,
    provider_factories_override: tuple[Callable[[], Any], ...] | None = None,
    research_observation_input: PaperResearchObservationInput | None = None,
    cninfo_registrations: Mapping[str, Any] | None = None,
    snapshot_model_input_registrations: tuple = (),
    analysis_source_preflight: Callable[[Mapping[str, Any]], Mapping[str, Any]] | None = None,
) -> PaperRuntimeResources:
    """Build normal-product dependencies and prove each capability separately.

    Backtest assembly seams (PLAN contract C3/C4, task B4): when
    ``clock_override`` and ``trusted_clock_ready_override`` are supplied
    together the clock construction below is replaced verbatim by the given
    callable and flag (origin stays whatever the callable emits — the replay
    clock emits ``REPLAY_BACKTEST_CLOCK``).  ``provider_factories_override``
    replaces the data provider factory binding the same way.  With every
    override left at ``None`` this function follows the exact pre-B4 code
    path byte for byte.
    """
    if (clock_override is None) != (trusted_clock_ready_override is None):
        # Fail closed (R-3): replacing the clock without its trusted flag (or
        # vice versa) would desynchronize the tick trusted assertion.  This
        # is an assembly-time rejection before any resource is built.
        raise ValueError("REPLAY_CLOCK_PAIR_REQUIRED")
    if research_observation_input is not None and type(research_observation_input) is not PaperResearchObservationInput:
        raise PaperRuntimeResourceError("PAPER_RESEARCH_OBSERVATION_INPUT_INVALID")
    # Host dependencies only: a saved provider choice or UI payload cannot
    # manufacture permission to transmit snapshot fields to a model.
    if type(snapshot_model_input_registrations) is not tuple:
        raise PaperRuntimeResourceError("SNAPSHOT_MODEL_INPUT_REGISTRATIONS_INVALID")
    if analysis_source_preflight is not None and not callable(analysis_source_preflight):
        raise PaperRuntimeResourceError("ANALYSIS_SOURCE_PREFLIGHT_INVALID")
    profile = Path(profile).resolve(strict=True)
    if (
        (model_source_profile is not None or model_source_lease is not None)
        and configuration.get("schema") != "AQN-PAPER-ACCOUNT-CONFIG/6"
    ):
        raise PaperRuntimeResourceError(
            "PAPER_MODEL_CONFIGURATION_SOURCE_BINDING_INVALID"
        )
    try:
        if type(profile_lease) is not ProfileLease:
            raise ProfileLeaseError("PROFILE_LEASE_REQUIRED", "exact profile lease required")
        bind_profile_store_target(
            profile_lease,
            profile / "imports" / ".snapshot-store.sqlite3",
            profile_root=profile,
        )
        bind_profile_store_target(
            profile_lease, profile / "model-budget.sqlite3", profile_root=profile,
        )
        bind_profile_store_target(
            profile_lease, profile / "research-team-records.sqlite3", profile_root=profile,
        )
    except (ProfileLeaseError, OSError, RuntimeError, ValueError) as exc:
        raise PaperRuntimeResourceError("PAPER_PROFILE_LEASE_INVALID") from exc

    # Direct resource builders (including replay consumers) must honor the
    # same durable transfer fence as Bootstrap, before acquiring providers.
    try:
        from aq_next.persistence.profile_cut_authority import (
            assert_profile_transfer_execution_allowed,
        )
        assert_profile_transfer_execution_allowed(profile_lease=profile_lease)
    except Exception as exc:
        code = getattr(exc, "code", None)
        if type(code) is not str or code not in {
            "PROFILE_TRANSFER_PENDING", "PROFILE_TRANSFER_SOURCE_RETIRED",
            "PROFILE_TRANSFER_TARGET_PENDING", "PROFILE_TRANSFER_STATE_INVALID",
        }:
            code = "PROFILE_TRANSFER_STATE_INVALID"
        raise PaperRuntimeResourceError(code) from exc

    def data_usage_grant_identity() -> tuple[str, int, str]:
        account_id = configuration.get("model_account_id")
        grant_version = configuration.get("data_grant_version", 1)
        if type(account_id) is not str or not account_id or type(grant_version) is not int or grant_version < 1:
            raise PaperRuntimeResourceError("PAPER_DATA_USAGE_IDENTITY_INVALID")
        grant_id = configuration.get("data_grant_id")
        if grant_id is None:
            grant_id = f"{account_id}:data-source-usage"
        if type(grant_id) is not str or not grant_id:
            raise PaperRuntimeResourceError("PAPER_DATA_USAGE_IDENTITY_INVALID")
        return grant_id, grant_version, account_id

    def data_usage_capability_factory(
        *, source_config: Mapping[str, Any], max_input_bytes: int,
    ):
        """Lazily bind the DATA usage owner after source-owner preflight.

        The source registry calls this only after the provider/rights/supplier
        limits are admitted. Construction of PaperRuntimeResources itself does
        not open the budget store, migrate it, or create a grant.
        """
        if not (config6 or config7):
            raise PaperRuntimeResourceError("PAPER_DATA_USAGE_CONFIG6_REQUIRED")
        grant_id, grant_version, account_id = data_usage_grant_identity()
        from aq_next.providers.data import DataUsageCapability

        store = BudgetStore(profile / "model-budget.sqlite3", profile_lease=profile_lease)
        try:
            return DataUsageCapability.after_entitlement_preflight(
                store=store,
                grant_id=grant_id,
                grant_version=grant_version,
                account_id=account_id,
                source_config=source_config,
                max_input_bytes=max_input_bytes,
            )
        except BudgetedProviderError as exc:
            raise PaperRuntimeResourceError("PAPER_DATA_USAGE_POLICY_NOT_READY", exc.code) from exc

    def data_usage_status_reader() -> Mapping[str, Any]:
        """Read DATA counters from the existing profile ledger without issuance."""
        if not (config6 or config7):
            raise PaperRuntimeResourceError("PAPER_DATA_USAGE_CONFIG6_REQUIRED")
        grant_id, grant_version, account_id = data_usage_grant_identity()
        return _read_config6_data_usage_status(
            profile,
            profile_lease=profile_lease,
            grant_id=grant_id,
            grant_version=grant_version,
            account_id=account_id,
        )
    # Legacy configurations retain an empty registry. CONFIG6 below selects
    # only host-issued registrations through its original profile settings.
    disclosure_registry = EquityDisclosureProviderRegistry(())
    disclosure_readiness = None
    cninfo_public_notices = None
    personal_research_policy_assert_current = None
    personal_document_qualification_owner = None
    disclosure_host = None
    resources = None
    personal_research_dispatch_guard = None
    config4 = (
        isinstance(configuration, Mapping)
        and configuration.get("schema") in {
            "AQN-PAPER-ACCOUNT-CONFIG/4", "AQN-PAPER-ACCOUNT-CONFIG/5",
        }
    )
    config6 = (
        isinstance(configuration, Mapping)
        and configuration.get("schema") == "AQN-PAPER-ACCOUNT-CONFIG/6"
    )
    config7 = (
        isinstance(configuration, Mapping)
        and configuration.get("schema") == "AQN-PAPER-ACCOUNT-CONFIG/7"
    )
    static_open = config6 or config7
    if research_observation_input is not None and not config6:
        raise PaperRuntimeResourceError("PAPER_RESEARCH_OBSERVATION_CONFIG6_REQUIRED")
    config5 = (
        isinstance(configuration, Mapping)
        and configuration.get("schema") == "AQN-PAPER-ACCOUNT-CONFIG/5"
    )
    if config4:
        _verify_assembled_config4(profile, configuration)
    elif config6:
        _verify_assembled_config6(
            profile, configuration, profile_lease=profile_lease,
        )
    elif config7:
        _verify_assembled_config7(
            profile, configuration, profile_lease=profile_lease,
        )
    clock = LocalBoundedClock()
    trusted_clock_ready = False
    if clock_override is not None:
        # Controlled backtest assembly (C3): the caller-owned replay clock
        # replaces the NTP/local construction entirely and is trusted by
        # declaration.  Import lazily so the default path never loads the
        # backtest module (and no import cycle opens).
        from aq_next.backtest_replay import REPLAY_BACKTEST_CLOCK  # noqa: F401

        clock = clock_override
        trusted_clock_ready = bool(trusted_clock_ready_override)
        clock_evidence_override = REPLAY_BACKTEST_CLOCK
    else:
        clock_evidence_override = None
    # Resolve the signed account binding before entering the source-availability
    # fallback. An unknown identity must not probe any source or be guessed as
    # the default Microsoft binding.
    clock_source = (
        None
        if clock_override is not None
        else _resolve_clock_source(
            configuration.get("clock_binding_id", PAPER_DEFAULT_CLOCK_BINDING_ID)
        )
    )
    trusted_clock = None
    if clock_source is not None:
        try:
            trusted_clock = WindowsNtpClock(clock_binding_id=clock_source.binding_id)
        except PaperRuntimeResourceError as exc:
            trusted_clock = None
            # Keep only the validated closed-set classification on the already
            # created local clock.  The anchor, readings and timing math are
            # untouched and nothing is persisted.
            clock._clock_initialization_failure = validate_clock_initialization_failure(
                exc.clock_initialization_failure
            )
    if trusted_clock is not None:
        clock = trusted_clock
        trusted_clock_ready = True
    snapshots = SnapshotStore(profile / "imports", profile_lease=profile_lease)
    snapshot_model_input_registry = None
    if config6 or config7:
        from aq_next.data.source_settings import DataSourceSettings
        from aq_next.data.cninfo_disclosure_adapter import (
            create_configured_cninfo_disclosure_host,
        )

        def cninfo_document_admission():
            policy_assert_current = personal_research_policy_assert_current
            if policy_assert_current is None:
                raise PaperRuntimeResourceError("CNINFO_DOCUMENT_ADMISSION_REQUIRED")

            def require_original_bindings():
                service = cninfo_public_notices
                expected_owner = personal_document_qualification_owner
                if (
                    resources is None
                    or service is None
                    or disclosure_host is None
                    or expected_owner is None
                    or resources._runtime_qualification_owner is not expected_owner
                    or resources.personal_research_policy_assert_current is not policy_assert_current
                    or resources.cninfo_public_notices is not service
                    or disclosure_host.public_notices is not service
                    or resources.snapshot_store is not snapshots
                    or service._profile_lease is not profile_lease
                    or getattr(snapshots, "_profile_lease", None) is not profile_lease
                    or service._archive._snapshot_store is not snapshots
                    or service._document_admission is not cninfo_document_admission
                ):
                    raise PaperRuntimeResourceError("PERSONAL_RESEARCH_POLICY_REVOKED")

            require_original_bindings()
            profile_lease.assert_owner()
            policy = policy_assert_current()
            from aq_next.data.personal_research_policy import (
                PERSONAL_LOCAL_RESEARCH, research_policy_metadata,
            )

            if policy != research_policy_metadata(PERSONAL_LOCAL_RESEARCH):
                raise PaperRuntimeResourceError("PERSONAL_RESEARCH_POLICY_REVOKED")
            require_original_bindings()
            profile_lease.assert_owner()
            return policy

        disclosure_host = create_configured_cninfo_disclosure_host(
            settings=DataSourceSettings(profile, profile_lease=profile_lease),
            profile_lease=profile_lease,
            snapshot_store=snapshots,
            registrations=cninfo_registrations,
            document_admission=cninfo_document_admission if config7 else None,
        )
        disclosure_registry = disclosure_host.registry
        disclosure_readiness = disclosure_host.readiness
        cninfo_public_notices = disclosure_host.public_notices

    def unavailable_snapshot(_task: Any) -> Snapshot:
        raise PaperRuntimeResourceError("PAPER_DATA_NOT_READY", "no qualified market snapshot is available")

    # A real product configuration opts into the observed free-market path by
    # selecting pending-real-data.  Test/resource probes that only contain a
    # model configuration have no symbols and therefore never make a network
    # request merely by constructing resources.
    symbols = tuple(configuration.get("symbols", ()))
    all_market = configuration.get("universe_mode") == "ALL_MARKET"
    data_binding_id = str(configuration.get("data_binding_id", ""))
    market_data = None
    data_ready = False
    paper_fill_ready = False
    data_evidence = "NO_PAPER_QUALIFIED_FREE_DATA"
    analysis_provider_factories = ()
    daily_source_error = None
    if static_open and symbols:
        # Keep the original owner object available to Resources/Runtime while
        # opening CONFIG/6. Construction is lazy: no factory, clock, snapshot,
        # valuation, or resolver is called here. An implicit legacy fallback
        # is not a source-use grant, so an absent explicit adapter binds an
        # empty factory tuple rather than the ObservedPaperMarketData default.
        if config7:
            from aq_next.data.configured_daily_paper import (
                ConfiguredDailyPaperError, build_configured_daily_paper_factories,
            )

            try:
                configured_factories = build_configured_daily_paper_factories(
                    profile, data_binding_id, profile_lease=profile_lease,
                )
            except ConfiguredDailyPaperError as exc:
                configured_factories = ()
                daily_source_error = exc.code
        else:
            try:
                configured_factories = (
                    _paper_provider_factories(
                        profile, data_binding_id, profile_lease=profile_lease,
                    )
                    if data_binding_id not in {"LOCAL_REPLAY", "local-replay"}
                    else ()
                )
            except PaperRuntimeResourceError:
                configured_factories = ()
        if configured_factories is None:
            configured_factories = ()
        # Source selection is separate from minute-fill qualification. These
        # lazy factories still require host entitlement at each actual send;
        # neither selecting a source nor saving settings grants data use.
        analysis_provider_factories = tuple(configured_factories)
        try:
            if config7:
                from aq_next.data.paper_daily_market_data import supported_daily_fact_provider_contract_ids

                registered_sources = set(supported_daily_fact_provider_contract_ids())
                expected_sources = set(configuration.get("daily_bar_source_provider_contract_ids", ()))
            else:
                registered_sources = set(
                    __import__("aq_next.data.paper_market_data", fromlist=[
                        "registered_minute_bar_source_provider_contract_ids"
                    ]).registered_minute_bar_source_provider_contract_ids()
                )
                expected_sources = set(configuration.get("minute_bar_source_provider_contract_ids", ()))
        except Exception:
            registered_sources = set()
            expected_sources = set()
        if (
            not expected_sources or not expected_sources.issubset(registered_sources)
            or not configured_factories
        ):
            configured_factories = ()
        phase_registry = None
        phase_source_clock = None
        if config6:
            from aq_next.data.paper_phase_evidence import PhaseEvidenceProviderRegistry

            # The registry checks the exact bound reader on evidence acquisition.
            # The fallback preserves the empty-catalog diagnostic and cannot
            # satisfy the audited factory's Windows NTP reader requirement.
            phase_source_clock = trusted_clock.commit_reading if trusted_clock is not None else clock
            phase_registry = PhaseEvidenceProviderRegistry._from_runtime_resources(
                data_usage_capability_factory=data_usage_capability_factory,
                profile_lease=profile_lease,
                source_clock=phase_source_clock,
                runtime_configuration=configuration,
            )

        market_data = ObservedPaperMarketData(
            symbols,
            clock,
            provider_factories=tuple(configured_factories),
            probe_symbols=(symbols[:8] if all_market else None),
            scoped_snapshots=all_market,
            require_bounded_valuation=all_market,
            phase_evidence_registry=phase_registry,
            phase_source_clock=phase_source_clock,
            official_listing_directory_provider=(official_listing_directory_provider if config7 else None),
        )
        data_evidence = (daily_source_error or "PAPER_DAILY_SOURCE_NOT_QUALIFIED") if config7 else "PAPER_CONFIG6_DATA_NOT_READY"
    elif symbols and data_binding_id not in {"LOCAL_REPLAY", "local-replay"} and not static_open:
        try:
            provider_factories = (
                provider_factories_override
                if provider_factories_override is not None
                else paper_provider_factories
                if paper_provider_factories is not None
                else _paper_provider_factories(
                    profile, data_binding_id, profile_lease=profile_lease,
                )
            )
        except PaperRuntimeResourceError as exc:
            provider_factories = ()
            data_evidence = f"{exc.code}:{data_binding_id}"
        if provider_factories == () and data_evidence == "NO_PAPER_QUALIFIED_FREE_DATA":
            data_evidence = "PAPER_DATA_ADAPTER_UNAVAILABLE:" + data_binding_id
        elif provider_factories != ():
            market_data = ObservedPaperMarketData(
                symbols, clock, provider_factories=provider_factories,
                probe_symbols=(symbols[:8] if all_market else None),
                scoped_snapshots=all_market,
                require_bounded_valuation=all_market,
            )
            data_ready = market_data.probe()
            paper_fill_ready = data_ready
            if data_ready:
                data_evidence = (
                    ("OBSERVED_FREE_SAMPLE_PROBE_ONLY:" if all_market
                     else "OBSERVED_FREE_DAILY_AND_INTRADAY:") + str(market_data.provider_id)
                )
            else:
                data_evidence = "OBSERVED_FREE_UPSTREAM_UNAVAILABLE:" + str(market_data.last_error)
    elif static_open:
        # Static CONFIG/6 opening proves only saved configuration/identity. It
        # does not probe a market source or infer present-day execution data.
        data_evidence = "PAPER_DAILY_SOURCE_NOT_QUALIFIED" if config7 else "PAPER_CONFIG6_DATA_NOT_READY"

    if config6 or config7:
        from aq_next.data.snapshot_model_input import (
            LOCAL_MODEL_INPUT, REMOTE_MODEL_INPUT, SnapshotModelInputRegistry,
        )

        input_registrations = snapshot_model_input_registrations
        if config7 and type(market_data) is ObservedPaperMarketData:
            from aq_next.data.personal_research_source import build_personal_research_policy_assertion

            source_policy_assert_current = build_personal_research_policy_assertion(market_data)
            if source_policy_assert_current is not None:
                def personal_research_policy_assert_current():
                    policy = source_policy_assert_current()
                    qualification_owner = resources._issued_runtime_qualification_owner()
                    from aq_next.data.personal_research_policy import _PolicyRefusal, _record_policy_refusal

                    with qualification_owner._lock:
                        if qualification_owner._retired:
                            branch = _PolicyRefusal.OWNER_RETIRED
                        elif any(getattr(resources, name) is not expected
                                 for name, expected in qualification_owner._resource_bindings.items()):
                            branch = _PolicyRefusal.RESOURCE_BINDING
                        else:
                            branch = None
                    if branch is not None:
                        _record_policy_refusal(branch)
                        raise PaperRuntimeResourceError("PERSONAL_RESEARCH_POLICY_REVOKED")
                    return policy
            personal_research_dispatch_guard = _personal_research_dispatch_guard(
                configuration, personal_research_policy_assert_current,
            )
            # D019 permits both user-configured destinations within the
            # independently verified source/field/use matrix. A personal
            # account may bind a local runtime or a vendor cloud API, so both
            # model-input uses are approved here; the verifiers below still
            # check actual collection and current source rights on every use.
            daily_approved_uses = (LOCAL_MODEL_INPUT, REMOTE_MODEL_INPUT)
            from aq_next.data.paper_daily_snapshot_model_input import (
                build_daily_snapshot_model_input_registrations,
            )
            from aq_next.data.paper_daily_financial_source import build_daily_financial_source_readers

            _financial_preflight, financial_verify = build_daily_financial_source_readers(
                market_owner=market_data,
                approved_uses=daily_approved_uses,
            )

            # D019 permits both user-configured destinations within the
            # independently verified source/field/use matrix. The verifier
            # still checks actual collection and current source rights on
            # every use; construction grants no data or model qualification.
            # Explicit trusted host registrations keep their provider route.
            explicit_providers = {
                getattr(entry, "provider_id", None)
                for entry in input_registrations
            }
            input_registrations += tuple(
                entry for entry in build_daily_snapshot_model_input_registrations(
                    market_owner=market_data,
                    approved_uses=daily_approved_uses,
                    financial_verify=financial_verify,
                )
                if entry.provider_id not in explicit_providers
            )
        snapshot_model_input_registry = SnapshotModelInputRegistry(
            snapshot_store=snapshots,
            profile_lease=profile_lease,
            registrations=input_registrations,
        )

    provider_id = str(configuration["model_provider_id"])
    model_ready = False
    model_readiness_probe: Callable[[], str | None] | None = None
    closers: tuple[Callable[[], None], ...] = ()
    resource_close_cursor: ResourceCloseCursor | None = None
    graph_runner = None
    research_team_runner_factory = None
    research_team_record_store = None
    research_team_readiness = "NOT_CONFIGURED"
    if config4 or static_open:
        (
            client,
            graph_runner,
            model_readiness_probe,
            research_team_runner_factory,
            research_team_record_store,
            research_team_readiness,
        ) = _config4_model_resources(
            profile,
            configuration,
            clock=clock,
            trusted_clock_ready=trusted_clock_ready,
            disclosure_registry=disclosure_registry,
            profile_lease=profile_lease,
            allow_config6=config6,
            allow_config7=config7,
            personal_research_dispatch_guard=personal_research_dispatch_guard,
            model_source_profile=model_source_profile,
            model_source_lease=model_source_lease,
        )
        model_ready = False
        if config5 or static_open:
            # A configured @2 route client is not source/capacity proof. Until
            # current trusted qualifications exist, Start cannot probe models.
            model_readiness_probe = None
    elif provider_id == "kekeshop_remote_test":
        # The remote path is intentionally opt-in through the account's
        # explicit provider binding.  It never changes the default local
        # profile and still does not promote the Paper host to READY.
        from aq_next.providers.remote_test import (
            RemoteTestProviderError,
            RemoteTestContract,
        )

        try:
            contract = RemoteTestContract.from_environment()
            if contract.model_id != str(configuration["model_name"]):
                raise PaperRuntimeResourceError(
                    "PAPER_REMOTE_MODEL_BINDING_MISMATCH",
                    "configured account model_name does not match the explicit remote test model id",
                )
            client = contract.client(
                profile,
                account_id=str(configuration["model_account_id"]),
                grant_id=str(configuration["model_grant_id"]),
                grant_version=int(configuration["model_grant_version"]),
                profile_lease=profile_lease,
            )
            model_readiness_probe = lambda: (
                _verify_model_inference(client, provider_id) or "REMOTE_TEST_SERVICE"
            )
        except PaperRuntimeResourceError:
            raise
        except RemoteTestProviderError as exc:
            raise PaperRuntimeResourceError(
                "PAPER_REMOTE_TEST_CONFIGURATION_INVALID", exc.code
            ) from exc
    elif provider_id in {
        "openai-compatible", "openai-responses", "USER_CONFIGURED_OPENAI_COMPATIBLE",
        "USER_CONFIGURED_ANTHROPIC", "USER_CONFIGURED_GOOGLE_GEMINI",
    }:
        from aq_next.providers.configured_model import ConfiguredModelError

        try:
            client, graph_runner = _configured_model_client(
                profile, configuration, profile_lease=profile_lease,
            )
            # A configured endpoint is only a binding, not evidence that the
            # selected model can answer.  Keep the bounded, budgeted probe for
            # the user's explicit Start action rather than resource open/GET.
            model_readiness_probe = lambda: (
                _verify_model_inference(client, provider_id) or "USER_CONFIGURED_MODEL"
            )
        except ConfiguredModelError as exc:
            raise PaperRuntimeResourceError("PAPER_MODEL_CONFIGURATION_INVALID", exc.code) from exc
    elif provider_id == "llama-cpp" and str(configuration["model_name"]) == "aqn-qwen3-4b-pinned-candidate":
        # Launch only the project-pinned local candidate.  Any other model
        # name stays deferred instead of being silently mapped to a different
        # artifact.  The launcher owns the process and its cleanup capability.
        from aq_next.providers.local_llama import (
            LocalLlamaError,
            LocalLlamaLaunchConfig,
            LocalLlamaLauncher,
        )

        # ``resource_root`` follows the bundle when frozen.  The candidate asset
        # directory is deliberately not part of the shipped ``datas`` today, so a
        # frozen build still reaches the honest NOT_READY path below rather than
        # resolving a sibling directory that happens to sit next to the bundle.
        asset_dir = _local_model_asset_directory(configuration)
        capability = None
        try:
            capability = LocalLlamaLauncher().launch(
                LocalLlamaLaunchConfig.pinned_candidate(asset_dir)
            )
            resource_close_cursor = ResourceCloseCursor((capability.close,))
            _BUILD_RESOURCE_CLOSE_CURSOR.set(resource_close_cursor)
            closers = resource_close_cursor.compatibility_closers
            store = _ensure_deferred_grant(
                profile, configuration, profile_lease=profile_lease,
            )
            client = capability.create_budgeted_client(
                store=store,
                grant_id=str(configuration["model_grant_id"]),
                # The local Qwen3-4B produces ~4-6 output tok/s on the pinned
                # CPU profile. A 192-token ceiling truncated real role JSON
                # (observed on 2026-09-17). The verified local capability and
                # its grant both allow 512 output tokens; the compact team
                # schema keeps each universe-wide synthesis bounded. At the
                # measured rate, 512 tokens need ~85-128 s, so keep the bounded
                # 180 s deadline and fail closed on timeout.
                max_output_tokens=512,
                timeout_seconds=180.0,
                enforce_budget=False,
            )
            model_readiness_probe = lambda: (
                _verify_model_inference(client, capability.provider_id)
                or "VERIFIED_LOCAL_PROCESS_AND_INFERENCE"
            )
            from aq_next.research.controlled_graph import ControlledTradingAgentsGraphRunner

            graph_runner = ControlledTradingAgentsGraphRunner(
                resource_root() / "vendor",
                capability=capability,
                profile=profile,
                profile_lease=profile_lease,
                budget_store=store,
                budget_grant_id=str(configuration["model_grant_id"]),
                budget_request_cost=4096,
                budget_output_tokens=128,
                enforce_budget=False,
            )
        except LocalLlamaError as exc:
            raise PaperRuntimeResourceBuildError(
                "PAPER_LOCAL_MODEL_NOT_READY", exc.code,
                close_cursor=resource_close_cursor,
            ) from exc
        except Exception as exc:
            raise PaperRuntimeResourceBuildError(
                "PAPER_LOCAL_MODEL_NOT_READY", type(exc).__name__,
                close_cursor=resource_close_cursor,
            ) from exc
    else:
        client = _deferred_model_client(
            profile, configuration, profile_lease=profile_lease,
        )
    if (config4 and not config5) or static_open:
        # CONFIG/4 selects the research team and its minute-source bindings,
        # but does not carry the separate complete execution bundle required
        # for partial fills. A successful market probe alone therefore cannot
        # promote this account's Paper fill capability.
        paper_fill_ready = False
    elif config5:
        paper_fill_ready = (
            data_ready is True
            and trusted_clock_ready is True
            and _config5_fill_contract_matches(configuration, market_data)
        )
    readiness = PaperRuntimeReadinessCapability(
        model_ready=model_ready,
        data_ready=data_ready,
        trusted_clock_ready=trusted_clock_ready,
        model_evidence=(
            "VERIFIED_LOCAL_PROCESS_AND_INFERENCE"
            if model_ready and provider_id == "llama-cpp"
            else "REMOTE_TEST_SERVICE" if provider_id == "kekeshop_remote_test"
            else "USER_CONFIGURED_MODEL" if model_ready
            else getattr(client, "reason", "PAPER_MODEL_QUALIFICATION_NOT_READY") if config7
            else "DEFERRED_LOCAL_PROCESS"
        ),
        data_evidence=data_evidence,
        clock_evidence=(
            clock_evidence_override
            if clock_evidence_override is not None
            else trusted_clock.provider_id if trusted_clock_ready else "LOCAL_MONOTONIC_ENVELOPE"
        ),
        paper_fill_ready=paper_fill_ready,
        fill_evidence=(
            "PAPER_SIMULATION_FROM_OBSERVED_INTRADAY_QUOTE"
            if paper_fill_ready else "PAPER_FILL_SIMULATOR_NOT_READY"
        ),
    )
    # The research team is on by default and may be disabled explicitly with
    # ``enable_research_team=False``.  Constructing TeamRecordStore never
    # creates a file: the store only opens/creates its SQLite database on the
    # first write, so repeatedly building resources (including status-only
    # probes) leaves the profile untouched.
    research_team_runner = None
    if (config4 or static_open) and research_team_runner_factory is not None:
        research_team_runner = None
    elif not config4 and not static_open and not all_market and configuration.get("enable_research_team", True):
        research_team_runner = ResearchTeamRunner(
            record_store=TeamRecordStore(profile, profile_lease=profile_lease)
        )
    research_scope_resolver = None
    if all_market and configuration.get("research_mode") == "LAYERED":
        catalog_binding = configuration.get("catalog_binding")
        if isinstance(catalog_binding, Mapping) and callable(
            spot_directory_provider_factory or EastmoneyAshareDirectoryProvider
        ):
            try:
                from aq_next.paper_profile import (
                    PaperProfileError,
                    catalog_binding_from_configuration,
                )

                catalog_binding = catalog_binding_from_configuration(
                    "ALL_MARKET", configuration.get("research_mode"),
                    catalog_binding, symbols,
                ).body()
                quote_provider_factory = spot_directory_provider_factory
                if personal_research_policy_assert_current is not None:
                    from aq_next.data.tencent_spot_quotes import TencentSpotQuoteProvider

                    def personal_quote_factory():
                        return TencentSpotQuoteProvider(
                            symbols, source_revision=market_data._provider_factories[0].source_revision,
                            assert_current=personal_research_policy_assert_current, clock=lambda: clock().upper,
                        )

                    quote_provider_factory = personal_quote_factory
                elif quote_provider_factory is None:
                    quote_provider_factory = (
                        FourBoardSpotQuoteProvider
                        if _is_four_board_catalog_binding(catalog_binding)
                        else EastmoneyAshareDirectoryProvider
                    )
                research_universe_max = configuration.get("research_universe_max", 8)
                if type(research_universe_max) is not int or not 1 <= research_universe_max <= 10_000:
                    raise ValueError
                observation_interval = configuration.get("market_observation_interval_seconds", 60)
                if type(observation_interval) is not int or not 30 <= observation_interval <= 300:
                    raise ValueError
                research_scope_resolver = _AllMarketResearchScopeResolver(
                    symbols=symbols,
                    catalog_binding=catalog_binding,
                    quote_provider_factory=quote_provider_factory,
                    clock=clock,
                    model_client=client,
                    research_universe_max=research_universe_max,
                    # CONFIG/6 retains the original snapshot owner while
                    # opening statically, but that is not evidence that an
                    # observed provider has been bound. Research scope may use
                    # snapshots only after the existing source path selected
                    # a provider (legacy probe) or an owner already has one.
                    snapshot_ready=(
                        market_data is not None
                        and (config7 or getattr(market_data, "provider", None) is not None)
                    ),
                    observation_interval_seconds=observation_interval,
                    exclude_symbols=tuple(configuration.get("exclude_symbols", ())),
                    daily_close_screening=config7,
                    personal_policy_assert_current=personal_research_policy_assert_current,
                )
            except (PaperProfileError, TypeError, ValueError):
                research_scope_resolver = None
    # The default clocks (LocalBoundedClock / WindowsNtpClock) own a
    # ``research`` bound method and keep it verbatim here.  An override clock
    # (C3 replay clock, task B4) carries no ``research`` attribute, so the
    # research anchor falls back to the same conservative upper-bound rule
    # WindowsNtpClock.research implements: research may only consume evidence
    # available by the completed reading interval.
    research_clock = (
        (lambda: getattr(clock, "commit_reading", clock)().lower)
        if config7
        else clock.research
        if callable(getattr(clock, "research", None))
        else (lambda: clock().upper)
    )
    resources = PaperRuntimeResources(
        snapshot_store=snapshots,
        budget_client=client,
        ledger_clock=clock,
        research_clock=research_clock,
        snapshot_resolver=(
            market_data.snapshot
            if market_data is not None and (data_ready or static_open)
            else unavailable_snapshot
        ),
        closers=closers,
        model_ready=model_ready,
        data_ready=data_ready,
        paper_fill_ready=paper_fill_ready,
        trusted_clock_ready=trusted_clock_ready,
        readiness_capability=readiness,
        graph_runner=graph_runner,
        price_resolver=(market_data.price_for if data_ready and market_data is not None else None),
        event_resolver=(market_data if paper_fill_ready else None),
        research_team_runner=research_team_runner,
        research_team_runner_factory=research_team_runner_factory,
        research_team_record_store=research_team_record_store,
        research_team_readiness=research_team_readiness,
        equity_disclosure_registry=disclosure_registry,
        equity_disclosure_readiness=disclosure_readiness,
        cninfo_public_notices=cninfo_public_notices,
        personal_research_policy_assert_current=personal_research_policy_assert_current,
        personal_research_dispatch_guard=personal_research_dispatch_guard,
        snapshot_model_input_registry=snapshot_model_input_registry,
        analysis_provider_factories=analysis_provider_factories,
        analysis_source_preflight=(analysis_source_preflight if config6 else None),
        data_usage_capability_factory=(data_usage_capability_factory if static_open else None),
        data_usage_status_reader=(data_usage_status_reader if static_open else None),
        research_observation_input=research_observation_input,
        research_scope_resolver=research_scope_resolver,
        valuation_resolver=(
            market_data.daily_decision_valuation_marks
            if market_data is not None and config7
            else market_data.valuation_marks
            if market_data is not None and (
                config6
                or (data_ready and getattr(market_data.provider, "supports_bounded_valuation", False) is True)
            )
            else None
        ),
        daily_listing_resolver=(market_data.daily_listing_facts if market_data is not None and config7 else None),
        model_readiness_probe=model_readiness_probe,
        close_cursor_input=resource_close_cursor,
        _config6_readiness_token=_CONFIG6_STATIC_OPEN_TOKEN if config6 else None,
        _config7_readiness_token=_CONFIG7_STATIC_OPEN_TOKEN if config7 else None,
    )
    if config6:
        from aq_next.paper_runtime_qualification import _register_config6_runtime_owner

        resources._runtime_qualification_owner = _register_config6_runtime_owner(
            resources, profile, configuration,
        )
    elif config7:
        from aq_next.paper_runtime_qualification import _register_config7_runtime_owner

        resources._runtime_qualification_owner = _register_config7_runtime_owner(
            resources, profile, configuration,
        )
        personal_document_qualification_owner = resources._runtime_qualification_owner
        if personal_research_policy_assert_current is not None:
            from aq_next.data.cninfo_disclosure_adapter import CNInfoPersonalObservationOwner

            personal_news = CNInfoPersonalObservationOwner._from_runtime_resources(resources)
            disclosure_registry._bind_personal_observation_owner(personal_news)
            resources.equity_disclosure_readiness = {
                **dict(disclosure_readiness or {}),
                "personal_observation": {
                    "state": "PERSONAL_RESEARCH", "rights_status": "UNKNOWN",
                    "coverage_status": "UNKNOWN", "body_status": "NOT_FETCHED",
                    "acquisition": "EXISTING_PROFILE_OBSERVATIONS_ONLY",
                },
            }
    return resources


__all__ = [
    "CLOCK_INITIALIZATION_OFFSET_MISSING",
    "CLOCK_INITIALIZATION_OFFSET_OUT_OF_BOUNDS",
    "CLOCK_INITIALIZATION_PLATFORM_UNSUPPORTED",
    "CLOCK_INITIALIZATION_PROBE_EXECUTABLE_NOT_FOUND",
    "CLOCK_INITIALIZATION_PROBE_NONZERO_EXIT",
    "CLOCK_INITIALIZATION_PROBE_OS_ERROR",
    "CLOCK_INITIALIZATION_PROBE_TIMEOUT",
    "CLOCK_INITIALIZATION_SAMPLE_WINDOW_TOO_WIDE",
    "CLOCK_INITIALIZATION_UNKNOWN",
    "LocalBoundedClock",
    "WindowsNtpClock",
    "PaperRuntimeResourceError",
    "PaperRuntimeReadinessCapability",
    "PaperResearchObservationInput",
    "PaperRuntimeResources",
    "UnavailableModelClient",
    "unavailable_client_path_for_profile",
    "validate_config4_unavailable_client",
    "validate_config6_unavailable_client",
    "validate_config7_unavailable_client",
    "build_observation_only_model_dispatcher",
    "build_product_runtime_resources",
    "issue_paper_research_observation_input",
    "validate_clock_initialization_failure",
]
