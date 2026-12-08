"""Typed DATA usage seam for the existing BudgetStore ledger.

The catalog/rights owner creates this capability only after it has admitted a
specific source and request. It records one usage reservation immediately
before provider I/O and settles it after the fetched payload is validated.
It does not issue source entitlement or replace provider quota enforcement.
"""

from __future__ import annotations

from dataclasses import dataclass, field
import json
from types import MappingProxyType
from typing import Any, Mapping

from aq_next.providers.budgeted import (
    BudgetGrant,
    BudgetKind,
    BudgetRequestType,
    BudgetStore,
    BudgetUsageStatus,
    BudgetedProviderError,
    ConsumptionPolicy,
    Reservation,
    ReservationStatus,
    _source_config_hash,
)


_SENSITIVE_KEYS = frozenset({
    "api_key", "apikey", "authorization", "credential", "credentials",
    "password", "secret", "token", "access_token", "refresh_token",
})


def _canonical_public_mapping(value: Mapping[str, Any], *, code: str) -> tuple[str, dict[str, Any]]:
    if not isinstance(value, Mapping) or not value:
        raise BudgetedProviderError(code, "a non-empty public mapping is required")
    copied = dict(value)
    def contains_sensitive(item: Any) -> bool:
        if isinstance(item, Mapping):
            for key, nested in item.items():
                if type(key) is not str or key.casefold() in _SENSITIVE_KEYS or contains_sensitive(nested):
                    return True
        elif isinstance(item, (tuple, list)):
            return any(contains_sensitive(nested) for nested in item)
        return False

    if contains_sensitive(copied):
        raise BudgetedProviderError(code, "secret-bearing fields are not accepted")
    def jsonable(item: Any) -> Any:
        if isinstance(item, Mapping):
            if any(type(key) is not str for key in item):
                raise TypeError("mapping keys must be text")
            return {key: jsonable(nested) for key, nested in item.items()}
        if isinstance(item, (tuple, list)):
            return [jsonable(nested) for nested in item]
        return item
    try:
        canonical = json.dumps(
            jsonable(copied), ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False,
        )
    except (TypeError, ValueError) as exc:
        raise BudgetedProviderError(code, "mapping is not canonical JSON") from exc
    return canonical, json.loads(canonical)


def _freeze_public(value: Any) -> Any:
    if isinstance(value, Mapping):
        return MappingProxyType({key: _freeze_public(item) for key, item in value.items()})
    if isinstance(value, list):
        return tuple(_freeze_public(item) for item in value)
    return value


@dataclass(frozen=True)
class DataUsageCapability:
    """One source-owner-bound handle over the MODEL/DATA BudgetStore ledger."""

    store: BudgetStore
    grant_id: str
    grant_version: int
    account_id: str
    source_config: Mapping[str, Any]
    max_input_bytes: int
    _policy_event_hash: str = field(repr=False)
    _policy_source_config_hash: str = field(repr=False)

    @classmethod
    def after_entitlement_preflight(
        cls,
        *,
        store: BudgetStore,
        grant_id: str,
        grant_version: int,
        account_id: str,
        source_config: Mapping[str, Any],
        max_input_bytes: int,
    ) -> "DataUsageCapability":
        """Bind a current source owner config after catalog/rights admission.

        This call is not a source-rights check. Its caller must be the audited
        source owner, after current provider identity and entitlement have been
        validated and before a reader or network operation begins.
        """
        if type(store) is not BudgetStore:
            raise BudgetedProviderError("BUDGET_STORE_REQUIRED", "DATA usage requires the original BudgetStore")
        _canonical_config, copied_config = _canonical_public_mapping(
            source_config, code="BUDGET_POLICY_SOURCE_INVALID",
        )
        if type(max_input_bytes) is not int or max_input_bytes < 1:
            raise BudgetedProviderError("BUDGET_POLICY_CAPACITY_INVALID", "input capacity must be positive")
        grant = store.ensure_data_usage_grant(
            grant_id,
            grant_version,
            account_id,
            source_config=copied_config,
            max_input_bytes=max_input_bytes,
        )
        if (
            grant.kind is not BudgetKind.DATA
            or grant.currency != "DATA_SOURCE_CALL_UNITS"
            or grant.grant_version != grant_version
            or grant.account_id != account_id
        ):
            raise BudgetedProviderError("GRANT_BINDING_MISMATCH", "DATA usage grant identity changed")
        policy = store.effective_policy(grant_id)
        if (
            policy.kind is not BudgetKind.DATA
            or policy.owner_id != "aq_next.providers.data.DataUsageCapability"
            or policy.consumption_policy is not ConsumptionPolicy.UNLIMITED
            or policy.grant_version != grant_version
            or policy.account_id != account_id
            or policy.source_config_hash != _source_config_hash(copied_config)
            or policy.max_input_bytes != max_input_bytes
            or policy.max_output_tokens != 1
            or policy.profile_binding_hash != BudgetStore.profile_binding_hash_for_path(store.path)
        ):
            raise BudgetedProviderError(
                "BUDGET_POLICY_STALE", "DATA usage policy changed during source-owner binding",
            )
        store.assert_active(grant_id)
        return cls(
            store, grant_id, grant_version, account_id,
            _freeze_public(copied_config), max_input_bytes, policy.event_hash,
            _source_config_hash(copied_config),
        )

    @staticmethod
    def read_persisted_usage_status(
        *, store: BudgetStore, grant_id: str, grant_version: int, account_id: str,
    ) -> BudgetUsageStatus:
        """Read the owner-issued ledger status without source config or provider I/O.

        The identity must come from the DATA owner's existing grant binding.
        This reader does not create a grant, append a policy event, or qualify
        current provider entitlement.
        """
        if type(store) is not BudgetStore:
            raise BudgetedProviderError("BUDGET_STORE_REQUIRED", "DATA usage status requires the original BudgetStore")
        try:
            return store.read_data_usage_status(
                grant_id, grant_version=grant_version, account_id=account_id,
            )
        except BudgetedProviderError as exc:
            if exc.code == "GRANT_NOT_FOUND":
                raise BudgetedProviderError(
                    "DATA_USAGE_GRANT_NOT_FOUND", "no persisted DATA usage grant exists",
                ) from exc
            raise

    def read_usage_status(self) -> BudgetUsageStatus:
        """Read this capability's current DATA ledger status without mutation."""
        return self.store.read_data_usage_status(
            self.grant_id,
            grant_version=self.grant_version,
            account_id=self.account_id,
            expected_policy_hash=self._policy_event_hash,
            expected_source_config_hash=self._policy_source_config_hash,
        )

    def reserve_provider_call(
        self, request_id: str, *, request_identity: Mapping[str, Any],
    ) -> Reservation:
        """Atomically add usage and mark DISPATCHED before the provider reader."""
        canonical_identity, _snapshot = _canonical_public_mapping(
            request_identity, code="REQUEST_INVALID",
        )
        return self.store.reserve_data_provider_call(
            self.grant_id,
            self.grant_version,
            self.account_id,
            request_id,
            request_identity=json.loads(canonical_identity),
            expected_policy_hash=self._policy_event_hash,
            max_input_bytes=self.max_input_bytes,
        )

    def complete_provider_call(self, request_id: str) -> Reservation:
        """Record success only after a provider fetch returned valid requested data."""
        reservation = self.store.finish_data_call_success(self.grant_id, request_id)
        if reservation.request_type is not BudgetRequestType.DATA_PROVIDER_CALL:
            raise BudgetedProviderError("RESERVATION_TYPE_MISMATCH", "settlement is not a DATA provider call")
        return reservation

    def fail_provider_call(
        self, request_id: str, code: str, *, indeterminate: bool,
    ) -> Reservation:
        """Settle a failed fetch without recording provider payload or cost."""
        reservation = self.store.finish_failure(
            self.grant_id, request_id, code, indeterminate=indeterminate,
        )
        if reservation.request_type is not BudgetRequestType.DATA_PROVIDER_CALL:
            raise BudgetedProviderError("RESERVATION_TYPE_MISMATCH", "settlement is not a DATA provider call")
        return reservation
