"""Per-attempt admission for the original non-executing snapshot producer.

The host supplies the source owner's entitlement preflight. This module never
infers permission from a public endpoint, saved settings or a DATA usage grant.
It neither fetches data nor owns a snapshot store or a financial ledger.
"""
from __future__ import annotations

from contextlib import contextmanager
from datetime import date, datetime
import hashlib
import json
import re
import secrets
import time
from typing import Any, Callable, Mapping

from aq_next.persistence.ledger import ClockReading
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.providers.budgeted import BudgetRequestType, Reservation, ReservationStatus
from aq_next.providers.data import DataUsageCapability, _canonical_public_mapping


MAX_ATTEMPTS = 128
MAX_REQUEST_BYTES = 32 * 1024
ROUND_SECONDS = 120


class AnalysisSnapshotAcquisitionError(ValueError):
    def __init__(self, code: str):
        self.code = code
        super().__init__(code)


def public_error_code(exc: BaseException, default: str) -> str:
    code = getattr(exc, "code", None)
    return code if type(code) is str and re.fullmatch(r"[A-Z][A-Z0-9_]{0,95}", code) else default


def _public(value: Mapping[str, Any]) -> tuple[str, dict[str, Any]]:
    return _canonical_public_mapping(value, code="ANALYSIS_SOURCE_PUBLIC_CONFIG_INVALID")


def build_eastmoney_analysis_source_preflight(
    *,
    market_preflight: Callable[[Mapping[str, Any]], Mapping[str, Any]] | None = None,
    financial_preflight: Callable[[Mapping[str, Any]], Mapping[str, Any]] | None = None,
) -> Callable[[Mapping[str, Any]], Mapping[str, Any]]:
    """Route original analysis-refresh requests to the existing host readers.

    This supports only the EF/F10 snapshot operations, not Runner history.

    Readers must check the actual source-use scope, current validity and
    revocation on every call, returning their existing public source_config.
    The request includes the guard's analysis identity plus requested_fields:
    all normalized fields fetched by this operation, never a caller-selected
    subset. These fields describe acquisition scope, not model-input rights.

    This adapter creates no permission or evidence. It returns only the
    reader's public configuration, without adding a grant or request digest.
    The original attempt guard compares that configuration on revalidation.
    Missing readers deny their own domain; no reader substitutes for another.
    """
    if any(reader is not None and not callable(reader)
           for reader in (market_preflight, financial_preflight)):
        raise AnalysisSnapshotAcquisitionError("ANALYSIS_SOURCE_PREFLIGHT_INVALID")

    from aq_next.data.free_market_data import EFINANCE_PROVIDER_ID, _instrument_id
    from aq_next.data.observed_financials import (
        MAX_REPORTS_PER_SYMBOL, MAX_RESPONSE_BYTES, MAX_ROWS_PER_RESPONSE,
        MAX_SYMBOLS, PROVIDER_ID, SOURCE_NAME, SOURCE_RESPONSE_CONTRACT,
        _identity, _METRICS,
    )
    from aq_next.data.snapshot_model_input import _MARKET_UNITS

    market_fields, financial_fields = tuple(_MARKET_UNITS), tuple(_METRICS)
    common_keys = {
        "provider_id", "provider_contract_id", "domain", "instrument_id",
        "price_basis", "operation", "analysis_request_id", "analysis_instrument_ids",
    }

    def preflight(request: Mapping[str, Any]) -> Mapping[str, Any]:
        encoded, checked = _public(request)
        invalid = "ANALYSIS_SOURCE_ATTEMPT_SCOPE_INVALID"
        if len(encoded.encode("utf-8")) > MAX_REQUEST_BYTES:
            raise AnalysisSnapshotAcquisitionError(invalid)
        analysis_id = checked.get("analysis_request_id")
        instruments = checked.get("analysis_instrument_ids")
        selected = checked.get("instrument_id")
        if (type(analysis_id) is not str
                or re.fullmatch(r"[A-Za-z0-9_.:-]{1,160}", analysis_id) is None
                or any(type(checked.get(key)) is not str for key in (
                    "provider_id", "provider_contract_id", "domain", "price_basis", "operation",
                ))
                or type(instruments) is not list or not 1 <= len(instruments) <= MAX_SYMBOLS
                or any(type(item) is not str
                       or re.fullmatch(r"CN\.(SH|SZ|BJ)\.[0-9]{6}", item) is None
                       for item in instruments)
                or len(set(instruments)) != len(instruments)
                or type(selected) is not str or selected not in instruments):
            raise AnalysisSnapshotAcquisitionError(invalid)
        try:
            if any(_instrument_id(item.split(".")[2]) != item for item in instruments):
                raise ValueError
        except (ValueError, RuntimeError):
            raise AnalysisSnapshotAcquisitionError(invalid) from None

        domain = checked.get("domain")
        if domain == "MARKET":
            if (set(checked) != common_keys | {"begin", "end"}
                    or checked["provider_id"] != EFINANCE_PROVIDER_ID
                    or checked["provider_contract_id"] != EFINANCE_PROVIDER_ID
                    or checked["price_basis"] not in {"RAW", "RESEARCH_ADJUSTED"}
                    or checked["operation"] != "DAILY_HISTORY"):
                raise AnalysisSnapshotAcquisitionError(invalid)
            try:
                dates = []
                for key in ("begin", "end"):
                    value = checked[key]
                    if type(value) is not str or re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", value) is None:
                        raise ValueError
                    dates.append(date.fromisoformat(value))
                # The original analysis snapshot asks for at most 180 days.
                if not 0 <= (dates[1] - dates[0]).days <= 180:
                    raise ValueError
            except ValueError:
                raise AnalysisSnapshotAcquisitionError(invalid) from None
            reader, fields = market_preflight, market_fields
            missing = "ANALYSIS_SOURCE_EF_MARKET_ENTITLEMENT_REQUIRED"
        elif domain == "FINANCIAL":
            scope = checked.get("scope")
            if (set(checked) != common_keys | {"upstream", "scope", "max_response_bytes"}
                    or checked["provider_id"] != PROVIDER_ID
                    or checked["provider_contract_id"] != SOURCE_RESPONSE_CONTRACT
                    or checked["upstream"] != SOURCE_NAME
                    or checked["price_basis"] != "FINANCIAL"
                    or checked["operation"] != "FETCH_FINANCIAL_REPORTS"
                    or type(scope) is not dict
                    or scope != {"report_order": "REPORT_DATE_DESC", "max_rows": MAX_ROWS_PER_RESPONSE,
                                 "max_reports": MAX_REPORTS_PER_SYMBOL}
                    or type(scope.get("max_rows")) is not int
                    or type(scope.get("max_reports")) is not int
                    or type(checked["max_response_bytes"]) is not int
                    or checked["max_response_bytes"] != MAX_RESPONSE_BYTES):
                raise AnalysisSnapshotAcquisitionError(invalid)
            try:
                _identity(selected.split(".")[2] + "." + selected.split(".")[1])
            except (ValueError, RuntimeError):
                raise AnalysisSnapshotAcquisitionError(invalid) from None
            reader, fields = financial_preflight, financial_fields
            missing = "ANALYSIS_SOURCE_F10_FINANCIAL_ENTITLEMENT_REQUIRED"
        else:
            raise AnalysisSnapshotAcquisitionError(invalid)

        if reader is None:
            raise AnalysisSnapshotAcquisitionError(missing)
        checked["requested_fields"] = list(fields)
        result = reader(checked)
        if not isinstance(result, Mapping):
            raise AnalysisSnapshotAcquisitionError("ANALYSIS_SOURCE_PUBLIC_CONFIG_INVALID")
        return _public(result)[1]

    return preflight


def build_ifind_analysis_source_preflight(*, acquisition_preflight=None):
    """Validate exact acquisition scope; only the original host can grant use."""
    if acquisition_preflight is not None and not callable(acquisition_preflight):
        raise AnalysisSnapshotAcquisitionError("ANALYSIS_SOURCE_PREFLIGHT_INVALID")

    def preflight(request):
        from aq_next.data.ifind_history import (
            MAX_RESPONSE_BYTES, SECURITY_PATH, MINUTE_PATH, TOKEN_PATH,
            _minute_time, _minute_session_time, validate_security_query,
        )
        invalid = "ANALYSIS_SOURCE_IFIND_SCOPE_INVALID"
        _, checked = _public(request)
        keys = {"provider_id", "provider_contract_id", "domain", "instrument_id", "price_basis", "operation",
                "endpoint", "symbol", "start", "end", "interval", "security_query", "source_revision",
                "source_revision_status", "max_response_bytes", "analysis_request_id", "analysis_instrument_ids"}
        operations = {"ENTITY_LOOKUP": (SECURITY_PATH, ["thscode", "name"]),
                      "MINUTE_OBSERVATION": (MINUTE_PATH, ["open", "high", "low", "close", "volume_raw", "amount_raw"]),
                      "REFRESH_ACCESS_TOKEN": (TOKEN_PATH, [])}
        try:
            instruments = checked["analysis_instrument_ids"]
            symbol = checked["symbol"]
            if (set(checked) != keys or checked["provider_id"] != "IFIND"
                    or checked["provider_contract_id"] != "ifind_minute_observation"
                    or checked["domain"] != "MARKET" or checked["price_basis"] != "RAW"
                    or checked["interval"] != "1m" or type(symbol) is not str
                    or re.fullmatch(r"[0-9]{6}\.(SH|SZ|BJ)", symbol) is None
                    or checked["instrument_id"] != "CN." + symbol[7:] + "." + symbol[:6]
                    or type(instruments) is not list or not 1 <= len(instruments) <= 8
                    or len(set(instruments)) != len(instruments)
                    or any(type(item) is not str or re.fullmatch(r"CN\.(SH|SZ|BJ)\.[0-9]{6}", item) is None for item in instruments)
                    or checked["instrument_id"] not in instruments
                    or type(checked["analysis_request_id"]) is not str
                    or re.fullmatch(r"[A-Za-z0-9_.:-]{1,160}", checked["analysis_request_id"]) is None
                    or checked["source_revision_status"] != "TRACKED"
                    or type(checked["source_revision"]) is not str
                    or re.fullmatch(r"dsr_[a-f0-9]{32}", checked["source_revision"]) is None
                    or type(checked["max_response_bytes"]) is not int or checked["max_response_bytes"] != MAX_RESPONSE_BYTES):
                raise ValueError()
            endpoint, fields = operations[checked["operation"]]
            if checked["endpoint"] != endpoint:
                raise ValueError()
            begin, finish = _minute_time(checked["start"]), _minute_time(checked["end"])
            if (begin.isoformat() != checked["start"] or finish.isoformat() != checked["end"]
                    or begin.date() != finish.date() or begin > finish
                    or not _minute_session_time(begin) or not _minute_session_time(finish)):
                raise ValueError()
            if checked["security_query"] is not None:
                validate_security_query(checked["security_query"])
            elif symbol.endswith(".BJ") or checked["operation"] == "ENTITY_LOOKUP":
                raise ValueError()
        except Exception:
            raise AnalysisSnapshotAcquisitionError(invalid) from None
        if acquisition_preflight is None:
            raise AnalysisSnapshotAcquisitionError("ANALYSIS_SOURCE_IFIND_ENTITLEMENT_REQUIRED")
        result = acquisition_preflight({**checked, "requested_fields": fields})
        return _public(result)[1]

    return preflight


class AnalysisSnapshotAttemptGuard:
    """One refresh's short-lived handle over the original DATA usage owner."""

    def __init__(
        self, *, owner: Any, instrument_ids: tuple[str, ...], request_id: str,
        assert_current: Callable[[], None], preflight_data_usage: Callable,
        data_usage_capability_factory: Callable, verify_source_clock: Callable,
        assert_wait_current: Callable[[], None] | None = None,
    ) -> None:
        from aq_next.data.snapshots import SnapshotStore

        self.owner = owner
        self.runtime = owner._runtime
        self.store = getattr(self.runtime, "_snapshot_store", None)
        self.lease = getattr(self.runtime, "profile_lease", None)
        if (type(self.store) is not SnapshotStore or type(self.lease) is not ProfileLease
                or self.store._profile_lease is not self.lease):
            raise AnalysisSnapshotAcquisitionError("ANALYSIS_SOURCE_RUNTIME_BINDING_REQUIRED")
        self.lease_generation = self.lease.lifecycle_generation
        self.clock = owner._clock
        self.instrument_ids = instrument_ids
        self.request_id = request_id
        self.host_current = assert_current
        self.host_wait_current = assert_wait_current
        self.preflight = preflight_data_usage
        self.capability_factory = data_usage_capability_factory
        self.verify_clock = verify_source_clock
        self.deadline = time.monotonic() + ROUND_SECONDS
        self.previous_reading: ClockReading | None = None
        self.pending: list[dict[str, Any]] = []
        self.blockers: set[str] = set()
        self.attempts = 0
        self.closed = False
        self.cancelled_code: str | None = None
        self.nonce = secrets.token_hex(12)

    def current(self) -> None:
        if self.cancelled_code is not None:
            raise AnalysisSnapshotAcquisitionError(self.cancelled_code)
        try:
            self._current()
        except Exception as exc:
            code = public_error_code(exc, "ANALYSIS_SOURCE_HOST_NOT_READY")
            self.cancelled_code = code
            self.blockers.add(code)
            raise AnalysisSnapshotAcquisitionError(code) from exc

    def _assert_round_open(self) -> None:
        """Fence the next boundary after validation, without a new owner read."""
        if self.cancelled_code is not None:
            raise AnalysisSnapshotAcquisitionError(self.cancelled_code)
        if self.closed or time.monotonic() >= self.deadline:
            code = "ANALYSIS_SOURCE_REFRESH_EXPIRED"
            self.cancelled_code = code
            self.blockers.add(code)
            raise AnalysisSnapshotAcquisitionError(code)

    def _current(self) -> None:
        self._assert_round_open()
        self.host_current()
        self._check_owner()
        with self.lease.operation():
            reading = self._sample_clock()
            # The host checks the exact original trusted clock and its health;
            # an origin label or self-reported timestamp is not sufficient.
            if self.verify_clock(reading) is not None:
                raise AnalysisSnapshotAcquisitionError("ANALYSIS_SOURCE_CLOCK_INVALID")
        self._accept_reading(reading)
        self._assert_round_open()

    def _check_owner(self) -> None:
        if (self.owner._runtime is not self.runtime or self.owner._clock is not self.clock
                or getattr(self.runtime, "_snapshot_store", None) is not self.store
                or getattr(self.runtime, "profile_lease", None) is not self.lease
                or self.store._profile_lease is not self.lease
                or self.lease.lifecycle_generation != self.lease_generation):
            raise AnalysisSnapshotAcquisitionError("ANALYSIS_SOURCE_OWNER_CHANGED")

    def _sample_clock(self) -> ClockReading:
        # Production's original Windows clock exposes a fail-closed,
        # non-refreshing sample reader. Waiting never refreshes NTP.
        sample_reader = getattr(self.clock, "commit_reading", None)
        reading = sample_reader() if callable(sample_reader) else self.owner._reading()
        if (type(reading) is not ClockReading
                or not isinstance(reading.lower, datetime) or not isinstance(reading.upper, datetime)
                or reading.lower.tzinfo is None or reading.upper.tzinfo is None
                or reading.lower.utcoffset() is None or reading.upper.utcoffset() is None
                or reading.lower > reading.upper):
            raise AnalysisSnapshotAcquisitionError("ANALYSIS_SOURCE_CLOCK_INVALID")
        return reading

    def _accept_reading(self, reading: ClockReading) -> None:
        previous = self.previous_reading
        if previous is not None and (reading.lower < previous.lower or reading.upper < previous.upper):
            raise AnalysisSnapshotAcquisitionError("ANALYSIS_SOURCE_CLOCK_REGRESSION")
        self.previous_reading = reading

    def _wait_current(self, item: dict[str, Any]) -> None:
        # Older controlled callers retain full validation. The production
        # host supplies its original non-I/O stop/epoch/identity/clock guard.
        if self.host_wait_current is None:
            self._revalidate(item, require_current_policy=True)
            return
        self.check_wait_current()

    def check_wait_current(self) -> None:
        """Check cancellation while a worker starts or serializes its result.

        There may be no active wire attempt at those boundaries. This uses
        the same original lightweight host check, never inventing a source
        request or reserving another DATA call merely to poll a worker.
        """
        if self.host_wait_current is None:
            self.current()
            return
        try:
            self._assert_round_open()
            self.host_wait_current()
            self._check_owner()
            if not callable(getattr(self.clock, "commit_reading", None)):
                raise AnalysisSnapshotAcquisitionError("ANALYSIS_SOURCE_CLOCK_INVALID")
            self._accept_reading(self._sample_clock())
            self._assert_round_open()
        except Exception as exc:
            code = public_error_code(exc, "ANALYSIS_SOURCE_HOST_NOT_READY")
            self.cancelled_code = code
            self.blockers.add(code)
            raise AnalysisSnapshotAcquisitionError(code) from exc

    def reading(self) -> ClockReading:
        self.current()
        assert self.previous_reading is not None
        return self.previous_reading

    def _admit(
        self, request: Mapping[str, Any], *, check_current: bool = True,
    ) -> tuple[str, dict[str, Any]]:
        if check_current:
            self.current()
        else:
            self._assert_round_open()
        try:
            config = self.preflight(json.loads(_public(request)[0]))
            return _public(config)
        except Exception as exc:
            code = public_error_code(exc, "ANALYSIS_SOURCE_ENTITLEMENT_NOT_READY")
            self.blockers.add(code)
            raise AnalysisSnapshotAcquisitionError(code) from exc

    def _request(self, raw: Mapping[str, Any]) -> dict[str, Any]:
        _, request = _public(raw)
        if (request.get("domain") not in {"MARKET", "FINANCIAL"}
                or request.get("instrument_id") not in self.instrument_ids
                or request.get("price_basis") not in {"RAW", "RESEARCH_ADJUSTED", "FINANCIAL"}
                or (request["domain"] == "FINANCIAL") != (request["price_basis"] == "FINANCIAL")
                or any(type(request.get(name)) is not str or not request[name]
                       for name in ("provider_id", "provider_contract_id", "operation"))):
            raise AnalysisSnapshotAcquisitionError("ANALYSIS_SOURCE_ATTEMPT_SCOPE_INVALID")
        request["analysis_request_id"] = self.request_id
        request["analysis_instrument_ids"] = list(self.instrument_ids)
        encoded, request = _public(request)
        if len(encoded.encode("utf-8")) > MAX_REQUEST_BYTES:
            raise AnalysisSnapshotAcquisitionError("ANALYSIS_SOURCE_ATTEMPT_SCOPE_INVALID")
        return request

    def _revalidate(
        self, item: dict[str, Any], *, require_current_policy: bool,
        check_current: bool = True,
    ) -> None:
        canonical, _ = self._admit(item["request"], check_current=check_current)
        if canonical != item["config_json"]:
            self.blockers.add("ANALYSIS_SOURCE_ENTITLEMENT_CHANGED")
            raise AnalysisSnapshotAcquisitionError("ANALYSIS_SOURCE_ENTITLEMENT_CHANGED")
        capability = item["capability"]
        try:
            capability.store.assert_active(capability.grant_id)
            if require_current_policy:
                # The original reader checks this reservation's grant/account
                # and exact owner policy before each wire call.
                capability.read_usage_status()
        except Exception as exc:
            code = public_error_code(exc, "ANALYSIS_SOURCE_DATA_USAGE_NOT_READY")
            self.cancelled_code = code
            self.blockers.add(code)
            raise AnalysisSnapshotAcquisitionError(code) from exc
        self._assert_round_open()

    @contextmanager
    def __call__(self, request: Mapping[str, Any]):
        try:
            if self.attempts >= MAX_ATTEMPTS:
                raise AnalysisSnapshotAcquisitionError("ANALYSIS_SOURCE_ATTEMPT_LIMIT")
            request = self._request(request)
            config_json, source_config = self._admit(request)
        except Exception as exc:
            code = public_error_code(exc, "ANALYSIS_SOURCE_ATTEMPT_SCOPE_INVALID")
            self.blockers.add(code)
            raise AnalysisSnapshotAcquisitionError(code) from exc
        try:
            # This capacity bounds the public request identity, not payload
            # size; each original transport separately bounds its response.
            capability = self.capability_factory(source_config=source_config, max_input_bytes=MAX_REQUEST_BYTES)
            if (type(capability) is not DataUsageCapability
                    or _public(capability.source_config)[0] != config_json
                    or capability.max_input_bytes != MAX_REQUEST_BYTES
                    or capability.store._profile_lease is not self.lease
                    or capability.store.path.resolve() != (self.lease.profile_root / "model-budget.sqlite3").resolve()):
                raise AnalysisSnapshotAcquisitionError("ANALYSIS_SOURCE_DATA_CAPABILITY_INVALID")
            self.attempts += 1
            suffix = hashlib.sha256(self.request_id.encode("utf-8")).hexdigest()[:24]
            usage_id = f"analysis-source:{suffix}:{self.nonce}:{self.attempts}"
            reservation = capability.reserve_provider_call(usage_id, request_identity=request)
        except Exception as exc:
            code = public_error_code(exc, "ANALYSIS_SOURCE_DATA_USAGE_NOT_READY")
            self.cancelled_code = code
            self.blockers.add(code)
            raise AnalysisSnapshotAcquisitionError(code) from exc
        item = dict(request=request, config_json=config_json, capability=capability,
                    usage_id=usage_id, settled=False, started=False)
        self.pending.append(item)
        if (type(reservation) is not Reservation or reservation.newly_created is not True
                or reservation.request_id != usage_id or reservation.grant_id != capability.grant_id
                or reservation.status is not ReservationStatus.DISPATCHED
                or reservation.request_type is not BudgetRequestType.DATA_PROVIDER_CALL):
            self._fail(item, "ANALYSIS_SOURCE_RESERVATION_INVALID", indeterminate=False)
            raise AnalysisSnapshotAcquisitionError("ANALYSIS_SOURCE_RESERVATION_INVALID")

        def check_current() -> None:
            self._wait_current(item)

        def validate_result() -> None:
            self._revalidate(item, require_current_policy=True)

        def before_wire(*, _after_validation: Callable[[], None] | None = None) -> None:
            validate_result()
            # Only the exact configured wrapper uses this private extension.
            # A failed final saved-configuration check is still pre-dispatch.
            if _after_validation is not None:
                _after_validation()
                self._assert_round_open()
            item["started"] = True

        # Worker startup and wait polling must detect cancellation without
        # claiming a request was sent. Keep the original callable contract;
        # the real wire/ACK boundary alone uses before_wire itself.
        before_wire.check_current = check_current
        before_wire.validate_result = validate_result

        try:
            # Entering a context is not a network dispatch. The adapter calls
            # the yielded check only at its actual wire/worker ACK boundary.
            yield before_wire
        except BaseException as exc:
            code = public_error_code(exc, "ANALYSIS_SOURCE_ATTEMPT_FAILED")
            if isinstance(exc, AnalysisSnapshotAcquisitionError):
                self.blockers.add(code)
            self._fail(item, code, indeterminate=item["started"])
            raise
        # A successful HTTP/SDK return is pending until the original producer
        # has normalized, validated and saved its requested snapshot.

    def assert_publishable(
        self, *, after_current: Callable[[], None] | None = None,
    ) -> None:
        if after_current is not None and not callable(after_current):
            raise AnalysisSnapshotAcquisitionError("ANALYSIS_SOURCE_HOST_INVALID")
        self._assert_round_open()
        for item in self.pending:
            if not item["settled"]:
                # A later admitted source may legitimately create a different
                # policy on the same DATA ledger; do not borrow it for I/O.
                # Recheck each original entitlement and current active grant.
                self._revalidate(
                    item, require_current_policy=False, check_current=False,
                )
        # Request-specific preflights above do not stand in for the final
        # whole-scope publication check. Run both callbacks even when no
        # request is pending or pending requests cover only part of the scope.
        self.current()
        if after_current is not None:
            after_current()
        self._assert_round_open()

    def _fail(self, item: dict[str, Any], code: str, *, indeterminate: bool) -> None:
        if item["settled"]:
            return
        item["capability"].fail_provider_call(item["usage_id"], code, indeterminate=indeterminate)
        item["settled"] = True

    def fail_pending(self, start: int, code: str) -> None:
        """Settle every unfinished attempt belonging to a rejected candidate."""
        error = None
        for item in self.pending[start:]:
            try:
                self._fail(item, code, indeterminate=item["started"])
            except Exception as exc:
                # One ledger failure must not skip cleanup of later attempts.
                error = error or exc
        if error is not None:
            self.blockers.add("ANALYSIS_SOURCE_SETTLEMENT_FAILED")
            raise AnalysisSnapshotAcquisitionError("ANALYSIS_SOURCE_SETTLEMENT_FAILED") from error

    def finish(
        self, *, success: bool, after_current: Callable[[], None] | None = None,
    ) -> None:
        if after_current is not None and (not success or not callable(after_current)):
            raise AnalysisSnapshotAcquisitionError("ANALYSIS_SOURCE_HOST_INVALID")
        try:
            if not success:
                self.fail_pending(0, "ANALYSIS_SOURCE_SNAPSHOT_FAILED")
                return
            if success:
                self.assert_publishable(after_current=after_current)
            for item in self.pending:
                if item["settled"]:
                    continue
                if success:
                    settled = item["capability"].complete_provider_call(item["usage_id"])
                    if (settled.status is not ReservationStatus.SUCCEEDED
                            or settled.request_type is not BudgetRequestType.DATA_PROVIDER_CALL):
                        raise AnalysisSnapshotAcquisitionError("ANALYSIS_SOURCE_SETTLEMENT_INVALID")
                    item["settled"] = True
        finally:
            self.closed = True


# The configured wrapper can extend only a callback issued by this original
# context-manager implementation, never a caller-defined callback shape.
_ORIGINAL_ANALYSIS_ATTEMPT_CALL = AnalysisSnapshotAttemptGuard.__call__
