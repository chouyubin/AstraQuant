from __future__ import annotations

import copy
from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
import hashlib
import json
import os
import re
import subprocess
import sys
import threading

import pytest

from aq_next.data.eastmoney_catalog import (
    AshareDirectory,
    CatalogRow,
    DirectoryPartition,
    MARKET,
    SCHEMA,
)
from aq_next.data.official_ashare_directory import (
    PARTITION_IDS,
    PROVIDER_ID,
    SOURCE_IDENTITY,
    COVERAGE_NOTE,
    CROSS_SOURCE_RECONCILIATION,
    OfficialAshareDirectoryProvider,
    OfficialDirectoryError,
    _directory_digest,
    _query_identity,
)
from aq_next.data.trading_calendar import (
    GRADE_SOURCE_VERIFIED,
    GRADE_SYNTHETIC_TEST,
    SOURCE_AKSHARE_SINA,
    TradingCalendarError,
    TradingCalendarProducer,
    build_calendar,
)
from aq_next.paper_account_config import (
    CONFIG6_PROSPECTIVE_CANDIDATE_SCHEMA_V2,
    Config6ProspectiveSubject,
    build_config6_prospective_candidate_v2,
    build_config6_prospective_subject,
)
from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError


ACCOUNT_ID = "paper-account-0123456789"
_CONTROLLED_OBSERVED_AT = "2026-10-14T00:00:00Z"


def _candidate(
    account_id: str = ACCOUNT_ID,
    *,
    calendar_digest: str = "d" * 64,
    trading_days: tuple[str, ...] | list[str] = ("2026-10-14", "2026-10-15"),
):
    grant_id = "paper-model-grant-" + hashlib.sha256(
        account_id.encode("utf-8")
    ).hexdigest()[:24]
    candidate = build_config6_prospective_candidate_v2(seed_payload={
        "schema": CONFIG6_PROSPECTIVE_CANDIDATE_SCHEMA_V2,
        "account_id": account_id,
        "initial_cash_minor": 10_000_000,
        "profile_binding_hash": "a" * 64,
        "profile_lease_instance_nonce": "b" * 64,
        "profile_lease_lifecycle_generation": 3,
        "canonical_choices": {
            "model_name": "mimo-v2.6-pro",
            "max_cash_fraction": "0.20",
            "max_position_lots": 2,
            "research_interval_minutes": 15,
            "market_observation_interval_seconds": 60,
            "closeout_choice": "AFTER_WINDOW_PLUS_2_MINUTES",
        },
        "public_model_route_projection_digest": "c" * 64,
        "public_model_route_generation": 4,
        "server_defaults": {
            "universe_mode": "ALL_MARKET",
            "research_mode": "LAYERED",
            "strategy_version": "paper-default@1",
            "schedule_id": "paper-default-schedule",
            "schedule_version": 2,
            "calendar_id": "CN-EXCHANGE-SSE",
            "calendar_digest": calendar_digest,
            "trading_days": list(trading_days),
            "trusted_clock_display_name": "可信系统时钟",
        },
        "planned_grant_identity": {
            "account_id": account_id,
            "model_grant_id": grant_id,
            "model_grant_version": 1,
            "model_account_id": account_id,
        },
        "selected_source_route_scope_projection": {
            "provider_id": "USER_CONFIGURED_OPENAI_COMPATIBLE",
            "requested_model_id": "mimo-v2.6-pro",
            "route_scope": {"endpoint_identity": "https://example.invalid/v1"},
        },
    })
    return candidate


def _subject(
    account_id: str = ACCOUNT_ID,
    *,
    calendar_digest: str = "d" * 64,
    trading_days: tuple[str, ...] | list[str] = ("2026-10-14", "2026-10-15"),
):
    return build_config6_prospective_subject(_candidate(
        account_id,
        calendar_digest=calendar_digest,
        trading_days=trading_days,
    ))


def _controlled_directory(
    *, observed_at: str = _CONTROLLED_OBSERVED_AT, empty: bool = False,
) -> AshareDirectory:
    # Structurally valid controlled owner facts.  This fixture is not external
    # source evidence and cannot qualify a real directory or Paper account.
    rows = () if empty else (
        CatalogRow(
            code="000001", symbol="000001.SZ", instrument_id="CN.SZ.000001",
            name="Controlled SZ", board="SZ_MAIN", last_price=None,
            turnover=None, source_as_of=None, listing_date="1991-04-03",
            product_status="CONTROLLED",
        ),
        CatalogRow(
            code="600000", symbol="600000.SH", instrument_id="CN.SH.600000",
            name="Controlled SH", board="SH_MAIN", last_price=None,
            turnover=None, source_as_of=None, listing_date="1991-04-03",
            product_status="CONTROLLED",
        ),
        CatalogRow(
            code="688001", symbol="688001.SH", instrument_id="CN.SH.688001",
            name="Controlled STAR", board="SH_STAR", last_price=None,
            turnover=None, source_as_of=None, listing_date="2019-07-22",
            product_status="CONTROLLED",
        ),
    )
    partitions = tuple(
        DirectoryPartition(
            partition_id=partition_id,
            provider_id=PROVIDER_ID,
            domain=_query_identity(partition_id)[0],
            query_identity=_query_identity(partition_id)[1],
            observed_at=observed_at,
            reported_total=(None if partition_id == "SZ_A" else (0 if empty else 1)),
            retrieved_count=(0 if empty else 1),
            eligible_count=(0 if empty else 1),
            excluded_count=0,
            exclusion_reasons=(),
            coverage_basis=_query_identity(partition_id)[2],
        )
        for partition_id in PARTITION_IDS
    )
    digest = _directory_digest(
        rows=rows, partitions=partitions, observed_at=observed_at,
    )
    row_count = len(rows)
    return AshareDirectory(
        schema=SCHEMA,
        provider_id=PROVIDER_ID,
        source_identity=SOURCE_IDENTITY,
        observed_at=observed_at,
        source_as_of=None,
        market=MARKET,
        reported_total=row_count,
        retrieved_count=row_count,
        eligible_count=row_count,
        complete=True,
        rows=rows,
        exclusion_reasons=(),
        digest=digest,
        partitions=partitions,
        listing_effective_at=None,
        cross_source_reconciliation=CROSS_SOURCE_RECONCILIATION,
        coverage_note=COVERAGE_NOTE,
    )


def _calendar(days: int = 22, *, grade: str = GRADE_SOURCE_VERIFIED):
    # Controlled ordered days exercise coverage shape only.  They are not a
    # claim about exchange holidays or live source provenance.
    start = date(2026, 10, 14)
    values = tuple((start + timedelta(days=index)).isoformat() for index in range(days))
    return build_calendar(
        days=values,
        market="CN",
        calendar_id="CN-EXCHANGE-SSE",
        source=SOURCE_AKSHARE_SINA,
        source_grade=grade,
        acquired_at="2026-10-14T00:00:00+08:00",
    )


def _provider(directory: AshareDirectory | None = None):
    provider = OfficialAshareDirectoryProvider(
        clock=lambda: datetime(2026, 10, 14, tzinfo=timezone.utc),
        monotonic=lambda: 10.0,
    )
    if directory is not None:
        provider._fetch_in_worker = lambda _deadline: directory
    return provider


def _owner_pair(
    tmp_path,
    *,
    directory: AshareDirectory | None = None,
    calendar_days: int | None = 22,
    grade: str = GRADE_SOURCE_VERIFIED,
):
    profile = tmp_path / "profile"
    profile.mkdir(parents=True)
    lease = ProfileLease.acquire(profile)
    provider = _provider(directory)
    producer = TradingCalendarProducer(
        profile,
        profile_lease=lease,
        fetch=lambda: pytest.fail("observation/pin must not fetch calendar data"),
        clock=lambda: pytest.fail("observation/pin must not sample the clock"),
        directory_provider=provider,
    )
    if directory is not None:
        provider.fetch_directory()
    if calendar_days is not None:
        producer._write_cache(_calendar(calendar_days, grade=grade))
    return lease, producer, provider


def _blocker_codes(observation) -> set[str]:
    return {item.code for item in observation.blockers}


def test_empty_original_owners_issue_generation_one_without_forbidden_callbacks(tmp_path):
    profile = tmp_path / "empty-profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    try:
        producer = TradingCalendarProducer(
            profile,
            profile_lease=lease,
            fetch=lambda: pytest.fail("calendar fetch called by observer"),
            clock=lambda: pytest.fail("clock sampled by observer"),
        )
        provider = producer._config6_directory_provider
        provider._monotonic = lambda: pytest.fail("directory clock sampled by observer")
        provider._clock = lambda: pytest.fail("directory clock sampled by observer")
        provider._fetch_in_worker = lambda _deadline: pytest.fail(
            "directory provider callback called by observer"
        )

        candidate = _candidate()
        subject = build_config6_prospective_subject(candidate)
        first = producer.observe_config6_generation(subject=subject)
        second = producer.observe_config6_generation(subject=subject)
        admission = producer.admit_candidate(candidate, subject=subject)

        assert first.owner_id == "CALENDAR"
        assert re.fullmatch(r"[0-9a-f]{64}", first.owner_instance_nonce)
        assert first.observation_generation == second.observation_generation == 1
        assert first.source_state_digest == second.source_state_digest
        assert first.subject_digest == second.subject_digest
        assert first.state == "NOT_READY"
        assert _blocker_codes(first) == {
            "NO_CALENDAR", "DIRECTORY_SOURCE_UNAVAILABLE",
        }
        assert admission["owner"] == "CALENDAR"
        assert admission["state"] == "NOT_READY"
        assert admission["code"] == first.blockers[0].code
        assert admission["source_projection"] is None
        assert not producer.cache_path.exists()
        assert sorted(path.name for path in profile.iterdir()) == [
            ".aq-next-profile.lock",
        ]
        with producer.pin_config6_generation(first):
            pass
    finally:
        lease.close()


def test_complete_controlled_pair_is_exactly_observed_and_pinned(tmp_path):
    lease, producer, provider = _owner_pair(
        tmp_path, directory=_controlled_directory(),
    )
    try:
        calendar = _calendar()
        cache_digest = hashlib.sha256(producer.cache_path.read_bytes()).hexdigest()
        candidate = _candidate(
            calendar_digest=cache_digest,
            trading_days=calendar.days[:2],
        )
        subject = build_config6_prospective_subject(candidate)
        admission = producer.admit_candidate(candidate, subject=subject)
        first = producer.observe_config6_generation(subject=subject)
        second = producer.observe_config6_generation(subject=subject)

        assert first.owner_id == "CALENDAR"
        assert first.observation_generation == 1
        assert first.state == "READY"
        assert first.blockers == ()
        assert second.observation_generation == first.observation_generation
        assert second.source_state_digest == first.source_state_digest
        assert admission["owner"] == "CALENDAR"
        assert admission["state"] == "ADMISSIBLE"
        assert admission["prospective_candidate_digest"] == candidate.prospective_candidate_digest
        assert admission["owner_generation"] == first.observation_generation
        assert admission["revocation_generation"] == 0
        assert admission["code"] is None
        projection = admission["source_projection"]
        assert projection["calendar"] == {
            "calendar_id": "CN-EXCHANGE-SSE",
            "calendar_digest": cache_digest,
            "trading_days": list(calendar.days[:2]),
            "source": calendar.source,
            "source_grade": calendar.source_grade,
            "coverage_start": calendar.coverage_start,
            "coverage_end": calendar.coverage_end,
        }
        assert projection["market_universe"]["eligible_symbol_count"] == 3
        assert len(projection["market_universe"]["directory_digest"]) == 64
        assert projection["owner_source_state_digest"] == first.source_state_digest
        with producer.pin_config6_generation(first) as pinned:
            assert pinned is None
        assert provider._config6_generation == 2
    finally:
        lease.close()


def test_subject_copy_foreign_reconstruction_and_continuation_are_rejected(tmp_path):
    lease, producer, provider = _owner_pair(
        tmp_path, directory=_controlled_directory(),
    )
    try:
        subject_a = _subject()
        subject_b = _subject("paper-account-9876543210")
        observed = producer.observe_config6_generation(subject=subject_a)
        other_subject = producer.observe_config6_generation(subject=subject_b)
        assert observed.subject_digest == subject_a.prospective_candidate_digest
        assert other_subject.subject_digest == subject_b.prospective_candidate_digest
        assert other_subject.subject_digest != observed.subject_digest

        copied = copy.copy(observed)
        with pytest.raises(TradingCalendarError) as copied_error:
            with producer.pin_config6_generation(copied):
                pass
        assert copied_error.value.code == "CALENDAR_OWNER_OBSERVATION_INVALID"

        tampered = replace(
            observed, subject_digest=subject_b.prospective_candidate_digest,
        )
        with pytest.raises(TradingCalendarError) as tampered_error:
            with producer.pin_config6_generation(tampered):
                pass
        assert tampered_error.value.code == "CALENDAR_OWNER_OBSERVATION_INVALID"

        unissued_subject = Config6ProspectiveSubject(
            schema=subject_a.schema,
            account_id=subject_a.account_id,
            initial_cash_minor=subject_a.initial_cash_minor,
            profile_binding_hash=subject_a.profile_binding_hash,
            prospective_candidate_digest=subject_a.prospective_candidate_digest,
        )
        with pytest.raises(TradingCalendarError) as subject_error:
            producer.observe_config6_generation(subject=unissued_subject)
        assert subject_error.value.code == "CALENDAR_OWNER_SUBJECT_INVALID"

        reconstructed = TradingCalendarProducer(
            producer.profile,
            profile_lease=lease,
            fetch=lambda: (),
            directory_provider=provider,
        )
        assert reconstructed._config6_owner_nonce != producer._config6_owner_nonce
        with pytest.raises(TradingCalendarError) as reconstructed_error:
            with reconstructed.pin_config6_generation(observed):
                pass
        assert reconstructed_error.value.code == "CALENDAR_OWNER_OBSERVATION_INVALID"

        with pytest.raises(TradingCalendarError) as continuation_error:
            with producer.pin_config6_generation(
                observed, own_commit_continuation=object(),
            ):
                pass
        assert continuation_error.value.code == (
            "CALENDAR_OWNER_OWN_COMMIT_CONTINUATION_UNSUPPORTED"
        )
    finally:
        lease.close()


def test_module_reload_and_reconstruction_reject_prior_observation(tmp_path):
    code = r'''
import hashlib, importlib, json, sys
from pathlib import Path
import aq_next.data.trading_calendar as calendar_module
from aq_next.paper_account_config import (
    CONFIG6_PROSPECTIVE_CANDIDATE_SCHEMA_V2,
    build_config6_prospective_candidate_v2,
    build_config6_prospective_subject,
)
from aq_next.persistence.profile_lease import ProfileLease

account_id = "paper-account-0123456789"
grant_id = "paper-model-grant-" + hashlib.sha256(
    account_id.encode("utf-8")
).hexdigest()[:24]
candidate = build_config6_prospective_candidate_v2(seed_payload={
    "schema": CONFIG6_PROSPECTIVE_CANDIDATE_SCHEMA_V2,
    "account_id": account_id,
    "initial_cash_minor": 10000000,
    "profile_binding_hash": "a" * 64,
    "profile_lease_instance_nonce": "b" * 64,
    "profile_lease_lifecycle_generation": 3,
    "canonical_choices": {
        "model_name": "mimo-v2.6-pro", "max_cash_fraction": "0.20",
        "max_position_lots": 2, "research_interval_minutes": 15,
        "market_observation_interval_seconds": 60,
        "closeout_choice": "AFTER_WINDOW_PLUS_2_MINUTES",
    },
    "public_model_route_projection_digest": "c" * 64,
    "public_model_route_generation": 4,
    "server_defaults": {
        "universe_mode": "ALL_MARKET", "research_mode": "LAYERED",
        "strategy_version": "paper-default@1", "schedule_id": "paper-default-schedule",
        "schedule_version": 2, "calendar_id": "CN-EXCHANGE-SSE",
        "calendar_digest": "d" * 64, "trading_days": ["2026-10-14", "2026-10-15"],
        "trusted_clock_display_name": "可信系统时钟",
    },
    "planned_grant_identity": {
        "account_id": account_id, "model_grant_id": grant_id,
        "model_grant_version": 1, "model_account_id": account_id,
    },
    "selected_source_route_scope_projection": {
        "provider_id": "USER_CONFIGURED_OPENAI_COMPATIBLE",
        "requested_model_id": "mimo-v2.6-pro",
        "route_scope": {"endpoint_identity": "https://example.invalid/v1"},
    },
})
subject = build_config6_prospective_subject(candidate)
profile = Path(sys.argv[1])
profile.mkdir(parents=True)
lease = ProfileLease.acquire(profile)
try:
    original = calendar_module.TradingCalendarProducer(profile, profile_lease=lease)
    old = original.observe_config6_generation(subject=subject)
    old_nonce = old.owner_instance_nonce
    provider = original._config6_directory_provider
    importlib.reload(calendar_module)
    reconstructed = calendar_module.TradingCalendarProducer(
        profile, profile_lease=lease, directory_provider=provider,
    )
    try:
        with reconstructed.pin_config6_generation(old):
            pass
    except calendar_module.TradingCalendarError as exc:
        code = exc.code
    else:
        code = "UNEXPECTED_PIN_SUCCESS"
    print(json.dumps({
        "old_nonce": old_nonce,
        "new_nonce": reconstructed._config6_owner_nonce,
        "pin_code": code,
    }, sort_keys=True))
finally:
    lease.close()
'''
    completed = subprocess.run(
        [sys.executable, "-c", code, str(tmp_path / "module-reload-profile")],
        check=True,
        capture_output=True,
        text=True,
        timeout=20,
        env={
            **os.environ,
            "PYTHONDONTWRITEBYTECODE": "1",
            "PYTHONNOUSERSITE": "1",
            "PYTEST_DISABLE_PLUGIN_AUTOLOAD": "1",
        },
    )
    result = json.loads(completed.stdout.strip().splitlines()[-1])
    assert result["old_nonce"] != result["new_nonce"]
    assert result["pin_code"] == "CALENDAR_OWNER_OBSERVATION_INVALID"


def _run_reload_lifecycle_probe(tmp_path, scenario: str) -> dict[str, object]:
    code = r'''
import importlib, json, sys, threading, types
from pathlib import Path
import test_config6_calendar_generation as helpers
import aq_next.data.trading_calendar as calendar_module
import aq_next.data.official_ashare_directory as directory_module
import aq_next.providers.secret_store as secret_store_module
import zoneinfo as zoneinfo_module
from aq_next.persistence.profile_lease import ProfileLease

scenario = sys.argv[1]
base = Path(sys.argv[2])
base.mkdir(parents=True, exist_ok=True)
lease, producer, provider = helpers._owner_pair(
    base, directory=helpers._controlled_directory(),
)
subject = helpers._subject()
observation = producer.observe_config6_generation(subject=subject)
result = {"scenario": scenario, "issued_state": observation.state}
module_name = "calendar" if "calendar" in scenario else "directory"
module = calendar_module if module_name == "calendar" else directory_module
old_class = type(producer) if module_name == "calendar" else type(provider)
old_module_token = module._MODULE_LIFECYCLE_TOKEN

def pin_code(owner=producer, observed=observation):
    try:
        with owner.pin_config6_generation(observed):
            pass
    except BaseException as exc:
        return "REJECTED:" + str(getattr(exc, "code", type(exc).__name__))
    return "PIN_ACCEPTED"

def observe_state(owner=producer):
    try:
        current = owner.observe_config6_generation(subject=subject)
    except BaseException as exc:
        return "REJECTED:" + str(getattr(exc, "code", type(exc).__name__))
    return "STATE:" + current.state

def fresh_pair():
    fresh_profile = base / "fresh-profile"
    fresh_profile.mkdir()
    fresh_lease = ProfileLease.acquire(fresh_profile)
    fresh_provider = directory_module.OfficialAshareDirectoryProvider(
        clock=lambda: helpers.datetime(2026, 10, 14, tzinfo=helpers.timezone.utc),
        monotonic=lambda: 10.0,
    )
    fresh_provider._fetch_in_worker = lambda _deadline: helpers._controlled_directory()
    fresh_provider.fetch_directory()
    fresh_producer = calendar_module.TradingCalendarProducer(
        fresh_profile,
        profile_lease=fresh_lease,
        fetch=lambda: (_ for _ in ()).throw(AssertionError("unexpected calendar fetch")),
        clock=lambda: (_ for _ in ()).throw(AssertionError("unexpected calendar clock")),
        directory_provider=fresh_provider,
    )
    fresh_producer._write_cache(calendar_module.build_calendar(
        days=[(helpers.date(2026, 10, 14) + helpers.timedelta(days=i)).isoformat()
              for i in range(22)],
        market="CN", calendar_id="CN-EXCHANGE-SSE",
        source=calendar_module.SOURCE_AKSHARE_SINA,
        source_grade=calendar_module.GRADE_SOURCE_VERIFIED,
        acquired_at="2026-10-14T00:00:00+08:00",
    ))
    fresh_observation = fresh_producer.observe_config6_generation(subject=subject)
    with fresh_producer.pin_config6_generation(fresh_observation):
        pass
    return fresh_lease, fresh_observation.state

try:
    if scenario.startswith("active-"):
        entered = threading.Event()
        release = threading.Event()
        pin_done = threading.Event()
        reload_started = threading.Event()
        reload_done = threading.Event()
        pin_result = []
        reload_result = []

        def hold_pin():
            try:
                with producer.pin_config6_generation(observation):
                    entered.set()
                    if not release.wait(10):
                        raise RuntimeError("pin release event timed out")
                pin_result.append("PIN_COMPLETED")
            except BaseException as exc:
                pin_result.append("PIN_ERROR:" + str(getattr(exc, "code", type(exc).__name__)))
            finally:
                pin_done.set()

        def reload_owner():
            reload_started.set()
            try:
                importlib.reload(module)
                reload_result.append("RELOAD_COMPLETED")
            except BaseException as exc:
                reload_result.append("RELOAD_ERROR:" + type(exc).__name__)
            finally:
                reload_done.set()

        pin_thread = threading.Thread(target=hold_pin, daemon=True)
        pin_thread.start()
        if not entered.wait(10):
            raise RuntimeError("pin entry event timed out")
        reload_thread = threading.Thread(target=reload_owner, daemon=True)
        reload_thread.start()
        if not reload_started.wait(10):
            raise RuntimeError("reload start event timed out")
        condition = module._MODULE_LIFECYCLE_CONDITION
        with condition:
            pending_seen = condition.wait_for(
                lambda: module._MODULE_LIFECYCLE_RELOAD_PENDING, timeout=10,
            )
        complete_while_pinned = reload_done.is_set()
        token_unchanged_while_pinned = module._MODULE_LIFECYCLE_TOKEN is old_module_token
        release.set()
        pin_thread.join(10)
        reload_thread.join(10)
        if pin_thread.is_alive() or reload_thread.is_alive() or not pin_done.is_set() or not reload_done.is_set():
            raise RuntimeError("reload/pin threads did not unwind")
        result.update({
            "reload_pending_seen": pending_seen,
            "reload_completed_while_pinned": complete_while_pinned,
            "token_unchanged_while_pinned": token_unchanged_while_pinned,
            "pin_result": pin_result[0],
            "reload_result": reload_result[0],
            "token_changed_after_reload": module._MODULE_LIFECYCLE_TOKEN is not old_module_token,
            "retained_pin_after_reload": pin_code(),
            "retained_observe_after_reload": observe_state(),
        })
    elif scenario.startswith("exception-"):
        try:
            with producer.pin_config6_generation(observation):
                with producer.pin_config6_generation(observation):
                    result["nested_pin"] = "NESTED_PIN_COMPLETED"
                raise RuntimeError("controlled pin body failure")
        except RuntimeError as exc:
            result["pin_exception"] = str(exc)
        importlib.reload(module)
        result["reload_after_unwind"] = "RELOAD_COMPLETED"
        result["token_changed_after_reload"] = module._MODULE_LIFECYCLE_TOKEN is not old_module_token
        result["retained_pin_after_reload"] = pin_code()
        result["retained_observe_after_reload"] = observe_state()
        fresh_lease, fresh_state = fresh_pair()
        try:
            result["fresh_owner_state"] = fresh_state
        finally:
            fresh_lease.close()
    else:
        partial = scenario.endswith("-partial")
        if partial and module_name == "calendar":
            class FailingSecretStore(types.ModuleType):
                def __getattribute__(self, name):
                    if name == "atomic_write" and types.ModuleType.__getattribute__(self, "__dict__").get("_stage26_fail_import"):
                        raise RuntimeError("CONTROLLED_IMPORT_FAILURE")
                    return types.ModuleType.__getattribute__(self, name)
            secret_store_module.__class__ = FailingSecretStore
            secret_store_module._stage26_fail_import = True
        elif partial:
            class FailingZoneInfo(types.ModuleType):
                def __getattribute__(self, name):
                    if name == "ZoneInfo" and types.ModuleType.__getattribute__(self, "__dict__").get("_stage26_fail_import"):
                        raise RuntimeError("CONTROLLED_IMPORT_FAILURE")
                    return types.ModuleType.__getattribute__(self, name)
            zoneinfo_module.__class__ = FailingZoneInfo
            zoneinfo_module._stage26_fail_import = True
        try:
            importlib.reload(module)
            result["reload_result"] = "RELOAD_COMPLETED"
        except BaseException as exc:
            result["reload_result"] = "RELOAD_FAILED:" + str(getattr(exc, "code", type(exc).__name__))
        finally:
            if partial and module_name == "calendar":
                secret_store_module._stage26_fail_import = False
                secret_store_module.__class__ = types.ModuleType
            elif partial:
                zoneinfo_module._stage26_fail_import = False
                zoneinfo_module.__class__ = types.ModuleType
        failed_reload_token = module._MODULE_LIFECYCLE_TOKEN
        result["token_changed_after_reload"] = failed_reload_token is not old_module_token
        result["retained_pin_after_reload"] = pin_code()
        result["retained_observe_after_reload"] = observe_state()
        try:
            if module_name == "calendar":
                old_class(
                    base / "old-class-profile", profile_lease=lease,
                    directory_provider=provider,
                )
            else:
                old_class()
            result["retained_class_constructor"] = "CONSTRUCTOR_ACCEPTED"
        except BaseException as exc:
            result["retained_class_constructor"] = "REJECTED:" + str(
                getattr(exc, "code", type(exc).__name__),
            )
        if partial:
            importlib.reload(module)
            result["recovery_reload"] = "RELOAD_COMPLETED"
            result["token_changed_on_recovery"] = module._MODULE_LIFECYCLE_TOKEN is not failed_reload_token
            result["retained_pin_after_recovery"] = pin_code()
            result["retained_observe_after_recovery"] = observe_state()
            try:
                if module_name == "calendar":
                    old_class(
                        base / "old-class-after-recovery", profile_lease=lease,
                        directory_provider=provider,
                    )
                else:
                    old_class()
                result["retained_class_constructor_after_recovery"] = "CONSTRUCTOR_ACCEPTED"
            except BaseException as exc:
                result["retained_class_constructor_after_recovery"] = "REJECTED:" + str(
                    getattr(exc, "code", type(exc).__name__),
                )
        fresh_lease, fresh_state = fresh_pair()
        try:
            result["fresh_owner_state"] = fresh_state
        finally:
            fresh_lease.close()
finally:
    lease.close()
print(json.dumps(result, sort_keys=True))
'''
    profile_root = tmp_path / scenario
    completed = subprocess.run(
        [sys.executable, "-c", code, scenario, str(profile_root)],
        capture_output=True,
        text=True,
        timeout=30,
        env={
            **os.environ,
            "PYTHONDONTWRITEBYTECODE": "1",
            "PYTHONNOUSERSITE": "1",
            "PYTEST_DISABLE_PLUGIN_AUTOLOAD": "1",
        },
    )
    assert completed.returncode == 0, completed.stderr or completed.stdout
    return json.loads(completed.stdout.strip().splitlines()[-1])


@pytest.mark.parametrize("scenario", [
    "calendar-successful",
    "calendar-partial",
    "directory-successful",
    "directory-partial",
])
def test_retained_owner_observation_and_class_constructor_are_revoked_on_reload(
    tmp_path, scenario,
):
    result = _run_reload_lifecycle_probe(tmp_path, scenario)
    assert result["issued_state"] == "READY"
    assert result["retained_pin_after_reload"].startswith("REJECTED:")
    assert result["retained_class_constructor"].startswith("REJECTED:")
    assert result["retained_observe_after_reload"] != "STATE:READY"
    assert result["token_changed_after_reload"] is True
    if scenario.endswith("-partial"):
        assert result["reload_result"] == "RELOAD_FAILED:RuntimeError"
        assert result["retained_pin_after_reload"].startswith("REJECTED:")
        assert result["recovery_reload"] == "RELOAD_COMPLETED"
        assert result["retained_pin_after_recovery"].startswith("REJECTED:")
        assert result["retained_observe_after_recovery"] != "STATE:READY"
        assert result["retained_class_constructor_after_recovery"].startswith("REJECTED:")
        assert result["token_changed_on_recovery"] is True
    else:
        assert result["reload_result"] == "RELOAD_COMPLETED"
    assert result["fresh_owner_state"] == "READY"


@pytest.mark.parametrize("scenario", ["active-calendar", "active-directory"])
def test_reload_waits_for_active_paired_pin_then_revokes_old_observation(
    tmp_path, scenario,
):
    result = _run_reload_lifecycle_probe(tmp_path, scenario)
    assert result["issued_state"] == "READY"
    assert result["reload_pending_seen"] is True
    assert result["reload_completed_while_pinned"] is False
    assert result["token_unchanged_while_pinned"] is True
    assert result["pin_result"] == "PIN_COMPLETED"
    assert result["reload_result"] == "RELOAD_COMPLETED"
    assert result["token_changed_after_reload"] is True
    assert result["retained_pin_after_reload"].startswith("REJECTED:")


def test_nested_pin_exception_unwinds_module_lifecycle_scope(tmp_path):
    result = _run_reload_lifecycle_probe(tmp_path, "exception-calendar")
    assert result["issued_state"] == "READY"
    assert result["nested_pin"] == "NESTED_PIN_COMPLETED"
    assert result["pin_exception"] == "controlled pin body failure"
    assert result["reload_after_unwind"] == "RELOAD_COMPLETED"
    assert result["token_changed_after_reload"] is True
    assert result["retained_pin_after_reload"].startswith("REJECTED:")
    assert result["fresh_owner_state"] == "READY"


def test_missing_malformed_short_and_unverified_calendar_facts_fail_closed(tmp_path):
    malformed_profile = tmp_path / "malformed-profile"
    malformed_profile.mkdir()
    (malformed_profile / "trading-calendar.json").write_text("{bad", encoding="utf-8")
    malformed_lease = ProfileLease.acquire(malformed_profile)
    try:
        malformed_producer = TradingCalendarProducer(
            malformed_profile,
            profile_lease=malformed_lease,
            fetch=lambda: pytest.fail("malformed cache must not refresh"),
            clock=lambda: pytest.fail("malformed cache observation must not sample clock"),
        )
        missing = malformed_producer.observe_config6_generation(subject=_subject())
        assert "CALENDAR_CACHE_UNREADABLE" in _blocker_codes(missing)
        assert "DIRECTORY_SOURCE_UNAVAILABLE" in _blocker_codes(missing)
        malformed = malformed_producer.observe_config6_generation(subject=_subject())
        assert malformed.state == "NOT_READY"
    finally:
        malformed_lease.close()

    lease, producer, _provider_owner = _owner_pair(
        tmp_path / "short", calendar_days=2,
    )
    try:
        short = producer.observe_config6_generation(subject=_subject())
        assert "CALENDAR_COVERAGE_INSUFFICIENT" in _blocker_codes(short)
    finally:
        lease.close()

    lease, producer, provider = _owner_pair(
        tmp_path / "unverified", directory=_controlled_directory(),
        grade=GRADE_SYNTHETIC_TEST,
    )
    try:
        unverified = producer.observe_config6_generation(subject=_subject())
        assert "CALENDAR_SOURCE_GRADE_NOT_VERIFIED" in _blocker_codes(unverified)
        assert unverified.state == "NOT_READY"
    finally:
        lease.close()


def test_unsupported_provider_and_empty_or_failed_directory_keep_original_reasons(tmp_path):
    profile = tmp_path / "unsupported"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)

    class LegacyProvider:
        def fetch_directory(self):
            pytest.fail("unsupported legacy provider must not be called")

    try:
        producer = TradingCalendarProducer(
            profile, profile_lease=lease, directory_provider=LegacyProvider(),
        )
        producer._write_cache(_calendar())
        unsupported = producer.observe_config6_generation(subject=_subject())
        assert "CALENDAR_DIRECTORY_PROVIDER_UNSUPPORTED" in _blocker_codes(unsupported)
        assert unsupported.state == "NOT_READY"
    finally:
        lease.close()

    lease, producer, provider = _owner_pair(
        tmp_path / "empty-dir", directory=_controlled_directory(empty=True),
    )
    try:
        empty = producer.observe_config6_generation(subject=_subject())
        assert "DIRECTORY_EMPTY" in _blocker_codes(empty)
        assert empty.state == "NOT_READY"
    finally:
        lease.close()

    lease, producer, provider = _owner_pair(
        tmp_path / "failed-dir", directory=None,
    )
    try:
        provider._fetch_in_worker = lambda _deadline: (_ for _ in ()).throw(
            OfficialDirectoryError("DIRECTORY_WORKER_UNAVAILABLE")
        )
        with pytest.raises(OfficialDirectoryError) as fetch_error:
            provider.fetch_directory()
        assert fetch_error.value.code == "DIRECTORY_WORKER_UNAVAILABLE"
        failed = producer.observe_config6_generation(subject=_subject())
        assert "DIRECTORY_WORKER_UNAVAILABLE" in _blocker_codes(failed)
        assert failed.state == "NOT_READY"
    finally:
        lease.close()


def test_directory_cache_and_coverage_transitions_invalidate_prior_pins(tmp_path):
    lease, producer, provider = _owner_pair(
        tmp_path, directory=_controlled_directory(),
    )
    try:
        subject = _subject()
        observed = producer.observe_config6_generation(subject=subject)

        provider._fetch_in_worker = lambda _deadline: _controlled_directory(
            observed_at="2026-10-15T00:00:00Z",
        )
        provider.fetch_directory()
        after_directory_publish = producer.observe_config6_generation(subject=subject)
        assert after_directory_publish.observation_generation > observed.observation_generation
        assert after_directory_publish.source_state_digest != observed.source_state_digest
        with pytest.raises(TradingCalendarError) as directory_stale:
            with producer.pin_config6_generation(observed):
                pass
        assert directory_stale.value.code == "CALENDAR_OWNER_GENERATION_STALE"

        before_cache_replace = after_directory_publish
        producer._write_cache(_calendar(2))
        after_cache_replace = producer.observe_config6_generation(subject=subject)
        assert after_cache_replace.state == "NOT_READY"
        assert "CALENDAR_COVERAGE_INSUFFICIENT" in _blocker_codes(after_cache_replace)
        assert after_cache_replace.observation_generation > before_cache_replace.observation_generation
        with pytest.raises(TradingCalendarError) as cache_stale:
            with producer.pin_config6_generation(before_cache_replace):
                pass
        assert cache_stale.value.code == "CALENDAR_OWNER_GENERATION_STALE"
    finally:
        lease.close()


@pytest.mark.parametrize("component", ["calendar", "directory"])
def test_source_identity_transitions_increment_generation_and_stale_pins(
    tmp_path, component,
):
    lease, producer, provider = _owner_pair(
        tmp_path, directory=_controlled_directory(),
    )
    try:
        subject = _subject()
        observed = producer.observe_config6_generation(subject=subject)
        assert observed.state == "READY"

        if component == "calendar":
            producer.source = "legacy-calendar-source"
            expected_blocker = "CALENDAR_CACHE_SOURCE_MISMATCH"
        else:
            provider.provider_id = "legacy-directory-provider"
            expected_blocker = "DIRECTORY_INCOMPLETE"

        changed = producer.observe_config6_generation(subject=subject)
        assert changed.state == "NOT_READY"
        assert expected_blocker in _blocker_codes(changed)
        assert changed.observation_generation > observed.observation_generation
        with pytest.raises(TradingCalendarError) as stale_error:
            with producer.pin_config6_generation(observed):
                pass
        assert stale_error.value.code == "CALENDAR_OWNER_GENERATION_STALE"
    finally:
        lease.close()


def test_external_cache_content_replacement_invalidates_prior_pin(tmp_path):
    lease, producer, _provider_owner = _owner_pair(
        tmp_path, directory=_controlled_directory(),
    )
    try:
        observed = producer.observe_config6_generation(subject=_subject())
        producer.cache_path.write_text(
            json.dumps(_calendar(22).body()), encoding="utf-8",
        )
        with pytest.raises(TradingCalendarError) as pin_error:
            with producer.pin_config6_generation(observed):
                pass
        assert pin_error.value.code == "CALENDAR_OWNER_GENERATION_STALE"
        current = producer.observe_config6_generation(subject=_subject())
        assert current.observation_generation > observed.observation_generation
        assert current.source_state_digest != observed.source_state_digest
    finally:
        lease.close()


def test_external_cache_leaf_replacement_preserves_original_path_guard(tmp_path):
    lease, producer, _provider_owner = _owner_pair(
        tmp_path, directory=_controlled_directory(),
    )
    try:
        observed = producer.observe_config6_generation(subject=_subject())
        replacement = producer.profile / "external-calendar.tmp"
        replacement.write_text(
            json.dumps(_calendar(22).body()), encoding="utf-8",
        )
        os.replace(replacement, producer.cache_path)
        with pytest.raises(ProfileLeaseError) as pin_error:
            with producer.pin_config6_generation(observed):
                pass
        assert pin_error.value.code == "PROFILE_STORE_PATH_INVALID"
    finally:
        lease.close()


def test_failed_calendar_publication_and_failed_directory_refresh_invalidate_pins(
    tmp_path, monkeypatch,
):
    lease, producer, provider = _owner_pair(
        tmp_path, directory=_controlled_directory(),
    )
    try:
        subject = _subject()
        observed = producer.observe_config6_generation(subject=subject)

        import aq_next.data.trading_calendar as calendar_module

        def failed_write(*_args, **_kwargs):
            raise OSError("controlled failed publication")

        monkeypatch.setattr(calendar_module, "atomic_write", failed_write)
        with pytest.raises(OSError):
            producer._write_cache(_calendar(22))
        with pytest.raises(TradingCalendarError) as cache_stale:
            with producer.pin_config6_generation(observed):
                pass
        assert cache_stale.value.code == "CALENDAR_OWNER_GENERATION_STALE"

        current = producer.observe_config6_generation(subject=subject)
        assert current.state == "READY"
        provider._fetch_in_worker = lambda _deadline: (_ for _ in ()).throw(
            OfficialDirectoryError("DIRECTORY_WORKER_UNAVAILABLE")
        )
        with pytest.raises(OfficialDirectoryError):
            provider.fetch_directory()
        failed = producer.observe_config6_generation(subject=subject)
        assert failed.state == "NOT_READY"
        assert "DIRECTORY_WORKER_UNAVAILABLE" in _blocker_codes(failed)
        with pytest.raises(TradingCalendarError) as directory_stale:
            with producer.pin_config6_generation(current):
                pass
        assert directory_stale.value.code == "CALENDAR_OWNER_GENERATION_STALE"
    finally:
        lease.close()


def test_same_thread_mutations_reject_before_callbacks_and_exceptions_release_pins(tmp_path):
    lease, producer, provider = _owner_pair(
        tmp_path, directory=_controlled_directory(),
    )
    calendar_calls: list[str] = []
    directory_calls: list[str] = []
    producer._fetch = lambda: (calendar_calls.append("fetch") or _calendar().days)
    producer._clock = lambda: datetime(2026, 10, 14, tzinfo=timezone(timedelta(hours=8)))
    provider._fetch_in_worker = lambda _deadline: (
        directory_calls.append("fetch") or _controlled_directory()
    )
    try:
        observed = producer.observe_config6_generation(subject=_subject())
        with producer.pin_config6_generation(observed):
            with pytest.raises(TradingCalendarError) as calendar_error:
                producer.refresh()
            with pytest.raises(OfficialDirectoryError) as directory_error:
                provider.fetch_directory()
        assert calendar_error.value.code == "CALENDAR_OWNER_MUTATION_PINNED"
        assert directory_error.value.code == "DIRECTORY_OWNER_MUTATION_PINNED"
        assert calendar_calls == []
        assert directory_calls == []

        with pytest.raises(RuntimeError, match="controlled pin body failure"):
            with producer.pin_config6_generation(observed):
                raise RuntimeError("controlled pin body failure")

        provider.fetch_directory()
        producer.refresh()
        assert directory_calls == ["fetch"]
        assert calendar_calls == ["fetch"]
    finally:
        lease.close()


def test_cross_thread_calendar_and_directory_publications_wait_for_pair_pin(tmp_path):
    lease, producer, provider = _owner_pair(
        tmp_path, directory=_controlled_directory(),
    )
    calendar_started = threading.Event()
    directory_started = threading.Event()
    calendar_entered = threading.Event()
    directory_entered = threading.Event()
    errors: list[BaseException] = []
    producer._fetch = lambda: (calendar_entered.set() or _calendar().days)
    producer._clock = lambda: datetime(2026, 10, 14, tzinfo=timezone(timedelta(hours=8)))
    provider._fetch_in_worker = lambda _deadline: (
        directory_entered.set() or _controlled_directory()
    )

    def refresh_calendar():
        calendar_started.set()
        try:
            producer.refresh()
        except BaseException as exc:
            errors.append(exc)

    def refresh_directory():
        directory_started.set()
        try:
            provider.fetch_directory()
        except BaseException as exc:
            errors.append(exc)

    try:
        observed = producer.observe_config6_generation(subject=_subject())
        with producer.pin_config6_generation(observed):
            calendar_thread = threading.Thread(target=refresh_calendar, daemon=True)
            directory_thread = threading.Thread(target=refresh_directory, daemon=True)
            calendar_thread.start()
            directory_thread.start()
            assert calendar_started.wait(2)
            assert directory_started.wait(2)
            assert not calendar_entered.wait(0.05)
            assert not directory_entered.wait(0.05)

        calendar_thread.join(3)
        directory_thread.join(3)
        assert not calendar_thread.is_alive()
        assert not directory_thread.is_alive()
        assert errors == []
        assert calendar_entered.is_set()
        assert directory_entered.is_set()
        current = producer.observe_config6_generation(subject=_subject())
        assert current.observation_generation > observed.observation_generation
    finally:
        lease.close()
