"""Lazy configured daily-paper factories for an explicit EF/AK selection.

Building a factory only binds one already-saved, credential-free ``EFINANCE``
or ``AKSHARE`` connection profile to its original adapter class.  The build
step performs original Lease, saved-binding, fixed-connection-contract and
source-revision reads through ``DataSourceSettings``; it never constructs a
provider, initializes an SDK, opens a socket or probes a source.  The factory
is not a source owner and carries no Paper, model or data-usage authority.

Contracts:

* Only the explicit ids ``EFINANCE`` and ``AKSHARE`` are supported.  Any
  other id (unknown, legacy or unsupported) returns an empty tuple; nothing
  is guessed and no other vendor is ever substituted as a fallback.
* A supported id must have an explicitly saved, revision-tracked,
  credential-free binding that still matches its fixed connection contract.
  Missing or invalid configuration raises a stable ``ConfiguredDailyPaperError``
  code instead of silently adopting catalog defaults.
* ``assert_current`` and every ``__call__`` revalidate the original Lease
  lifecycle, the saved configuration and the original public source revision.
  Change, revocation or read failure raises a stable code that never carries
  credential values or underlying exception text.
* The exact daily source owner can reuse the bounded Tencent window
  transport for a STRICT AKSHARE binding with an all-SH/SZ scope.
  The existing owner handles admission and checks source rights.
* The factory cannot cover revision races that open after provider I/O has
  started.  The original source owner must call ``assert_current`` before each
  actual send, after the response arrives and before publishing a result;
  building or calling this factory never claims execution or usage eligibility.

D016 personal/non-commercial and extra-data authorization answers only pause
source-eligibility issuance elsewhere.  This pure configuration factory does
not read, derive or grant that eligibility, and it never derives
MODEL/Paper/data licenses, registry state or READY status from an
open-source adapter, a source selection or a timeout value.
"""
from __future__ import annotations

from contextlib import contextmanager, nullcontext
from pathlib import Path
from threading import local
from typing import Any

from aq_next.data.akshare_free_market_data import AkshareAshareProvider
from aq_next.data.configured_free_history import _load_free_binding
from aq_next.data.configured_history import (
    ConfiguredHistoryError,
    _ifind_binding_revision,
)
from aq_next.data.free_market_data import EfinanceAshareProvider
from aq_next.data.source_settings import DataSourceSettings, _LOCK
from aq_next.data.personal_research_policy import (
    PERSONAL_LOCAL_RESEARCH, PERSONAL_TENCENT_DAILY, STRICT,
    research_policy_metadata, validate_personal_research_attempt,
)
from aq_next.persistence.profile_lease import (
    ProfileLease,
    ProfileLeaseError,
    bind_profile_store_target,
)


class ConfiguredDailyPaperError(ValueError):
    """Stable public error code that never carries credential or adapter text."""

    def __init__(self, code: str) -> None:
        self.code = code
        super().__init__(code)


_CODE_LEASE_REQUIRED = "CONFIGURED_DAILY_PAPER_LEASE_REQUIRED"
_CODE_LEASE_ROOT_MISMATCH = "CONFIGURED_DAILY_PAPER_LEASE_ROOT_MISMATCH"
_CODE_LEASE_REVOKED = "CONFIGURED_DAILY_PAPER_LEASE_REVOKED"
_CODE_BINDING_MISSING = "CONFIGURED_DAILY_PAPER_BINDING_MISSING"
_CODE_CONFIG_INVALID = "CONFIGURED_DAILY_PAPER_CONFIG_INVALID"
_CODE_REVISION_INVALID = "CONFIGURED_DAILY_PAPER_SOURCE_REVISION_INVALID"
_CODE_REVISION_CHANGED = "CONFIGURED_DAILY_PAPER_SOURCE_REVISION_CHANGED"
_CODE_SOURCE_UNAVAILABLE = "CONFIGURED_DAILY_PAPER_SOURCE_UNAVAILABLE"
_CODE_PROVIDER_INIT_FAILED = "CONFIGURED_DAILY_PAPER_PROVIDER_INIT_FAILED"

_ADAPTER_TYPES = {
    "EFINANCE": EfinanceAshareProvider,
    "AKSHARE": AkshareAshareProvider,
}
_CONTRACT_FIELDS = (
    "provider_id",
    "connection_mode",
    "auth_mode",
    "base_url",
    "auth_env",
    "auth_header",
    "timeout",
    "research_policy_mode",
)


def _stable_error(exc: BaseException) -> ConfiguredDailyPaperError:
    """Translate one original-store failure into a fixed, text-free code."""
    if type(exc) is ConfiguredHistoryError:
        code = exc.code
        if type(code) is str:
            if code.endswith("_SOURCE_REVISION_CHANGED"):
                return ConfiguredDailyPaperError(_CODE_REVISION_CHANGED)
            if code.endswith("_SOURCE_REVISION_INVALID"):
                return ConfiguredDailyPaperError(_CODE_REVISION_INVALID)
            if (
                code.endswith("_CONFIG_INVALID")
                or code == "CONFIGURED_HISTORY_CONFIGURATION_INVALID"
            ):
                return ConfiguredDailyPaperError(_CODE_CONFIG_INVALID)
            if code == "CONFIGURED_HISTORY_CONFIGURATION_UNAVAILABLE":
                return ConfiguredDailyPaperError(_CODE_SOURCE_UNAVAILABLE)
    if type(exc) is ProfileLeaseError:
        if exc.code == "PROFILE_STORE_PATH_INVALID":
            return ConfiguredDailyPaperError(_CODE_SOURCE_UNAVAILABLE)
        return ConfiguredDailyPaperError(_CODE_LEASE_REVOKED)
    return ConfiguredDailyPaperError(_CODE_SOURCE_UNAVAILABLE)


@contextmanager
def _revision_scope(settings: DataSourceSettings):
    """One original Lease/store/lock scope around configuration validation.

    Mirrors ``configured_history._ifind_local_revision_scope`` so a settings
    save cannot land between the public revision read and the protected
    binding read; the original store lock order stays unchanged.
    """
    lease = settings._profile_lease
    with (
        lease.operation(),
        lease.store_path_scope(settings._profile_store_target),
        _LOCK,
    ):
        yield


class ConfiguredDailyPaperFactory:
    """Lazy constructor for one already-validated EF/AK adapter binding.

    Not a source owner: reading this object grants no Paper, model or data
    usage authority, and constructing it never proves source availability.
    """

    def __init__(
        self,
        *,
        provider_id: str,
        adapter_type: type,
        settings: DataSourceSettings,
        profile_lease: ProfileLease,
        lifecycle_observation: Any,
        public_revision: dict[str, Any],
        binding_revision: dict[str, Any],
        contract: dict[str, Any],
    ) -> None:
        if (
            type(settings) is not DataSourceSettings
            or type(profile_lease) is not ProfileLease
            or settings._profile_lease is not profile_lease
        ):
            raise ConfiguredDailyPaperError(_CODE_LEASE_REQUIRED)
        self._provider_id = provider_id
        self._adapter_type = adapter_type
        self._settings = settings
        self._profile_lease = profile_lease
        self._lifecycle_observation = lifecycle_observation
        self._public_revision = dict(public_revision)
        self._binding_revision = dict(binding_revision)
        self._contract = dict(contract)
        self._local_policy_validation = local()

    @property
    def provider_id(self) -> str:
        """Saved configuration id (``EFINANCE`` or ``AKSHARE``)."""
        return self._provider_id

    @property
    def adapter_type(self) -> type:
        """The original EF/AK adapter class this factory may construct."""
        return self._adapter_type

    @property
    def source_revision(self) -> str:
        """Original public source revision captured at build time."""
        return self._public_revision["source_revision"]

    @property
    def research_policy(self) -> dict[str, Any]:
        """Current saved restrictions; this description is not an authorization."""
        config = getattr(self._local_policy_validation, "config", None)
        if config is None:
            config = self._validated_config()
        return research_policy_metadata(config.get("research_policy_mode", STRICT))

    @contextmanager
    def _local_validation_scope(self):
        """Reuse policy descriptions within one synchronous local check.

        Entry and exit both read the original protected binding. No Lease/store
        lock spans the check, so a concurrent save can proceed and is rejected
        at exit. This scope holds no source right or acquisition receipt and
        must not span provider I/O.
        """
        config = self._validated_config()
        previous = getattr(self._local_policy_validation, "config", None)
        self._local_policy_validation.config = config
        try:
            yield
        finally:
            if previous is None:
                del self._local_policy_validation.config
            else:
                self._local_policy_validation.config = previous
            self._validated_config()

    def _validated_config(self) -> dict[str, Any]:
        try:
            self._profile_lease.revalidate_lifecycle(self._lifecycle_observation)
        except Exception as exc:
            raise _stable_error(exc) from None
        if self._settings._profile_lease is not self._profile_lease:
            raise ConfiguredDailyPaperError(_CODE_LEASE_REVOKED)
        try:
            with _revision_scope(self._settings):
                # The original protected binding already includes the public
                # revision from this same atomic read. Do not read/decrypt the
                # store a second time merely to obtain that identical revision.
                config = _load_free_binding(self._provider_id, self._settings)[0]
                current_binding = _ifind_binding_revision(
                    config, None, provider_id=self._provider_id,
                )
                if (current_binding != self._public_revision
                        or current_binding != self._binding_revision):
                    raise ConfiguredDailyPaperError(_CODE_REVISION_CHANGED)
                contract = {
                    field: config.get(field) for field in _CONTRACT_FIELDS
                }
                if contract != self._contract:
                    raise ConfiguredDailyPaperError(_CODE_CONFIG_INVALID)
                return config
        except ConfiguredDailyPaperError:
            raise
        except Exception as exc:
            raise _stable_error(exc) from None

    def assert_current(self) -> None:
        """Revalidate Lease, saved configuration and source revision."""
        self._validated_config()

    def _personal_attempt_guard(self, owner_guard, *, strict_daily=False):
        # The original worker keeps authority in the parent. Every child URL
        # must be accepted here before BEGIN_ACK; a child compatibility default
        # cannot weaken the saved personal policy or re-enable an EM fallback.
        from aq_next.data.analysis_snapshot_acquisition import (
            AnalysisSnapshotAttemptGuard, _ORIGINAL_ANALYSIS_ATTEMPT_CALL,
        )

        round_guard = None
        if issubclass(type(owner_guard), AnalysisSnapshotAttemptGuard):
            from aq_next.data.paper_daily_acquisition import _DailySourceAttemptGuard

            if type(owner_guard) in (AnalysisSnapshotAttemptGuard, _DailySourceAttemptGuard):
                if type(owner_guard).__call__ is not _ORIGINAL_ANALYSIS_ATTEMPT_CALL:
                    raise ConfiguredDailyPaperError(_CODE_CONFIG_INVALID)
                round_guard = owner_guard

        def current():
            # One synchronous wait/current check has two fresh configuration
            # fences. Policy descriptions read inside it reuse the entry value;
            # the scope closes before any provider send can begin.
            with self._local_validation_scope():
                if owner_guard is not None:
                    for name in ("check_wait_current", "current", "check_current"):
                        check = getattr(owner_guard, name, None)
                        if callable(check):
                            check()
                            break
            if round_guard is not None:
                round_guard._assert_round_open()

        @contextmanager
        def guarded(identity):
            self.assert_current()
            validate_personal_research_attempt(identity)
            owner_identity = identity
            if strict_daily:
                if (
                    identity["endpoint_role"] != "TENCENT_DAILY"
                    or identity.get("wire_begin") != identity.get("begin")
                    or identity.get("wire_end") != identity.get("end")
                ):
                    raise ConfiguredDailyPaperError(_CODE_CONFIG_INVALID)
                # The Tencent transport validates the URL. The STRICT owner
                # consumes the established request shape without that field.
                owner_identity = dict(identity)
                del owner_identity["endpoint_url"]
            if round_guard is None:
                admission = owner_guard(owner_identity) if owner_guard is not None else nullcontext(lambda: None)
            else:
                if type(round_guard).__call__ is not _ORIGINAL_ANALYSIS_ATTEMPT_CALL:
                    raise ConfiguredDailyPaperError(_CODE_CONFIG_INVALID)
                admission = _ORIGINAL_ANALYSIS_ATTEMPT_CALL(round_guard, owner_identity)
            with admission as original:
                if not callable(original):
                    raise ConfiguredDailyPaperError(_CODE_CONFIG_INVALID)

                def wrap(check, *, begins_wire=False):
                    def checked():
                        self.assert_current()
                        validate_personal_research_attempt(identity)
                        if round_guard is not None and begins_wire:
                            # Its exact native closure still validates the DATA
                            # attempt and marks started only after this last
                            # saved-config read and the round deadline fence.
                            check(_after_validation=self.assert_current)
                        else:
                            check()
                            self.assert_current()
                            if round_guard is not None:
                                round_guard._assert_round_open()
                    return checked

                check = wrap(original, begins_wire=True)
                # Do not collapse the original begin/current/result semantics:
                # result validation can include checks inappropriate while waiting.
                current_check = getattr(original, "check_current", None)
                result_check = getattr(original, "validate_result", None)
                check.check_current = wrap(current_check if callable(current_check) else original)
                check.validate_result = wrap(result_check if callable(result_check) else original)
                yield check
                self.assert_current()
                if round_guard is not None:
                    round_guard._assert_round_open()

        guarded.check_wait_current = current
        return guarded

    def __call__(self, *, attempt_guard=None) -> Any:
        """Construct the original EF/AK provider with its configured timeout."""
        if attempt_guard is not None and not callable(attempt_guard):
            raise ConfiguredDailyPaperError(_CODE_CONFIG_INVALID)
        config = self._validated_config()
        timeout = float(config["timeout"])
        arguments = {"timeout": timeout}
        personal = config.get("research_policy_mode", STRICT) == PERSONAL_LOCAL_RESEARCH
        strict_daily = False
        if personal and self._provider_id != "AKSHARE":
            raise ConfiguredDailyPaperError("CONFIGURED_DAILY_PAPER_UPSTREAM_EXCLUDED")
        if not personal and self._provider_id == "AKSHARE" and attempt_guard is not None:
            from aq_next.data.paper_daily_acquisition import _DailySourceAttemptGuard

            if type(attempt_guard) is _DailySourceAttemptGuard:
                if attempt_guard.lease is not self._profile_lease:
                    raise ConfiguredDailyPaperError(_CODE_LEASE_ROOT_MISMATCH)
                scope = attempt_guard.instrument_ids
                # Compatibility already uses Tencent for an SH/SZ-only
                # request. Keep its existing provider for mixed/BJ scopes.
                strict_daily = bool(scope) and all(
                    item.startswith(("CN.SH.", "CN.SZ.")) for item in scope
                )
        if personal or strict_daily:
            # This worker option selects a transport, not D041 rights. The
            # saved policy stays STRICT and the owner still admits each call.
            arguments["upstream_policy"] = PERSONAL_TENCENT_DAILY
            arguments["attempt_guard"] = self._personal_attempt_guard(
                attempt_guard, strict_daily=strict_daily,
            )
        elif attempt_guard is not None:
            arguments["attempt_guard"] = attempt_guard
        try:
            provider = self._adapter_type(**arguments)
        except Exception:
            raise ConfiguredDailyPaperError(_CODE_PROVIDER_INIT_FAILED) from None
        self.assert_current()
        return provider


def build_configured_daily_paper_factories(
    profile: str | Path,
    provider_id: str,
    *,
    profile_lease: ProfileLease,
) -> tuple[ConfiguredDailyPaperFactory, ...]:
    """Build one lazy factory for an explicit saved EF/AK binding.

    Unsupported provider ids return an empty tuple without touching the
    profile.  A supported id must have an explicitly saved, revision-tracked,
    credential-free binding that still matches its fixed connection contract;
    otherwise a stable :class:`ConfiguredDailyPaperError` is raised instead of
    falling back to catalog defaults or another vendor.  No provider, SDK or
    network operation happens in this function.
    """
    if type(provider_id) is not str or provider_id not in _ADAPTER_TYPES:
        return ()
    if type(profile_lease) is not ProfileLease:
        raise ConfiguredDailyPaperError(_CODE_LEASE_REQUIRED)
    try:
        root = Path(profile)
        bind_profile_store_target(
            profile_lease, root / "data-sources.dpapi", profile_root=root,
        )
        settings = DataSourceSettings(root, profile_lease=profile_lease)
    except ProfileLeaseError as exc:
        if exc.code == "PROFILE_STORE_PATH_INVALID":
            raise ConfiguredDailyPaperError(_CODE_LEASE_ROOT_MISMATCH) from None
        raise ConfiguredDailyPaperError(_CODE_LEASE_REVOKED) from None
    except Exception:
        raise ConfiguredDailyPaperError(_CODE_LEASE_ROOT_MISMATCH) from None
    try:
        observation = profile_lease.observe_lifecycle()
        profile_lease.revalidate_lifecycle(observation)
    except Exception as exc:
        raise _stable_error(exc) from None
    try:
        with _revision_scope(settings):
            public_revision = settings.revision(provider_id)
            status = public_revision.get("source_revision_status")
            if status == "UNSAVED":
                raise ConfiguredDailyPaperError(_CODE_BINDING_MISSING)
            if status == "STORAGE_INVALID":
                raise ConfiguredDailyPaperError(_CODE_SOURCE_UNAVAILABLE)
            if status != "TRACKED":
                raise ConfiguredDailyPaperError(_CODE_REVISION_INVALID)
            config = _load_free_binding(provider_id, settings)[0]
            binding_revision = _ifind_binding_revision(
                config, None, provider_id=provider_id,
            )
            if binding_revision != public_revision:
                raise ConfiguredDailyPaperError(_CODE_REVISION_INVALID)
            contract = {field: config.get(field) for field in _CONTRACT_FIELDS}
            if config.get("research_policy_mode", STRICT) == PERSONAL_LOCAL_RESEARCH and provider_id != "AKSHARE":
                raise ConfiguredDailyPaperError("CONFIGURED_DAILY_PAPER_UPSTREAM_EXCLUDED")
    except ConfiguredDailyPaperError:
        raise
    except Exception as exc:
        raise _stable_error(exc) from None
    return (
        ConfiguredDailyPaperFactory(
            provider_id=provider_id,
            adapter_type=_ADAPTER_TYPES[provider_id],
            settings=settings,
            profile_lease=profile_lease,
            lifecycle_observation=observation,
            public_revision=public_revision,
            binding_revision=binding_revision,
            contract=contract,
        ),
    )


__all__ = [
    "ConfiguredDailyPaperError",
    "ConfiguredDailyPaperFactory",
    "build_configured_daily_paper_factories",
]
