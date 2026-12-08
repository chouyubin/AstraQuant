from __future__ import annotations

import json
import re

import pytest

from aq_next.data.akshare_free_market_data import AkshareAshareProvider
from aq_next.data.configured_daily_paper import (
    ConfiguredDailyPaperError,
    ConfiguredDailyPaperFactory,
    build_configured_daily_paper_factories,
)
from aq_next.data.free_market_data import EfinanceAshareProvider
from aq_next.data.source_settings import DataSourceSettings
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.providers.secret_store import ProtectedSecretStore
from contextlib import contextmanager
from aq_next.data.personal_research_policy import PersonalResearchPolicyError


def _d041_identity():
    from aq_next.data.analysis_akshare_worker import _AttemptRequests
    proxy = _AttemptRequests(None, {"symbols": ("600519.SH",), "begin": "2026-09-16",
        "end": "2026-09-17", "timeout_seconds": 5, "upstream_policy": "PERSONAL_TENCENT_DAILY"})
    return proxy._identity("https://proxy.finance.qq.com/ifzqgtimg/appstock/app/newfqkline/get",
        {"param": "sh600519,day,2026-09-16,2026-09-17,640,"})


def test_d041_factory_preserves_parent_guard_phases_and_rejects_revised_policy(protected_settings, monkeypatch):
    settings, lease = protected_settings
    settings.save({"provider_id": "AKSHARE", "research_policy_mode": "PERSONAL_LOCAL_RESEARCH"})
    factory = _build(settings, lease, "AKSHARE")
    captured, calls = {}, []
    monkeypatch.setattr(AkshareAshareProvider, "__init__", lambda self, **kw: captured.update(kw))

    @contextmanager
    def owner(identity):
        calls.append("enter")
        def begin():
            calls.append("begin")
        begin.check_current = lambda: calls.append("current")
        begin.validate_result = lambda: calls.append("result")
        try:
            yield begin
        finally:
            calls.append("exit")
    owner.check_wait_current = lambda: calls.append("wait")
    factory(attempt_guard=owner)
    assert captured["upstream_policy"] == "PERSONAL_TENCENT_DAILY"
    guard = captured["attempt_guard"]
    guard.check_wait_current()
    with guard(_d041_identity()) as check:
        check()
        check.check_current()
        check.validate_result()
    assert calls == ["wait", "enter", "begin", "current", "result", "exit"]
    assert factory.research_policy["third_party_rights"] == "UNKNOWN"
    excluded = {**_d041_identity(), "endpoint_role": "EASTMONEY_DAILY"}
    with pytest.raises(PersonalResearchPolicyError, match="PERSONAL_RESEARCH_UPSTREAM_EXCLUDED"):
        with guard(excluded):
            pytest.fail("excluded upstream reached admission")
    assert calls[-1] == "exit"
    with pytest.raises(ConfiguredDailyPaperError, match="CONFIGURED_DAILY_PAPER_SOURCE_REVISION_CHANGED"):
        with guard(_d041_identity()) as check:
            settings.save({"provider_id": "AKSHARE", "research_policy_mode": "STRICT"})
            check.validate_result()
    with pytest.raises(ConfiguredDailyPaperError, match="CONFIGURED_DAILY_PAPER_SOURCE_REVISION_CHANGED"):
        guard.check_wait_current()


def test_d041_factory_without_owner_still_installs_policy_guard_and_lease_recheck(protected_settings, monkeypatch):
    settings, lease = protected_settings
    settings.save({"provider_id": "AKSHARE", "research_policy_mode": "PERSONAL_LOCAL_RESEARCH"})
    factory = _build(settings, lease, "AKSHARE")
    captured = {}
    monkeypatch.setattr(AkshareAshareProvider, "__init__", lambda self, **kw: captured.update(kw))
    factory()
    with captured["attempt_guard"](_d041_identity()) as check:
        check()
    lease.close()
    with pytest.raises(ConfiguredDailyPaperError, match="CONFIGURED_DAILY_PAPER_LEASE_REVOKED"):
        captured["attempt_guard"].check_wait_current()


def test_d041_personal_ef_excluded_but_original_strict_factory_kwargs_preserved(protected_settings, monkeypatch):
    settings, lease = protected_settings
    captured = []
    monkeypatch.setattr(EfinanceAshareProvider, "__init__", lambda self, **kw: captured.append(kw))
    settings.save({"provider_id": "EFINANCE", "timeout": 7})
    strict = _build(settings, lease, "EFINANCE")
    strict()
    assert captured == [{"timeout": 7.0}]
    assert strict.research_policy["mode"] == "STRICT"
    settings.save({"provider_id": "EFINANCE", "research_policy_mode": "PERSONAL_LOCAL_RESEARCH"})
    with pytest.raises(ConfiguredDailyPaperError, match="CONFIGURED_DAILY_PAPER_UPSTREAM_EXCLUDED"):
        _build(settings, lease, "EFINANCE")
    assert len(captured) == 1


@pytest.fixture
def protected_settings(tmp_path, monkeypatch):
    values = {}

    def save(store, value):
        values[str(store.path)] = value
        store.path.parent.mkdir(parents=True, exist_ok=True)
        store.path.write_bytes(b"configured-daily-paper-store")

    def read(store):
        return values.get(str(store.path), "")

    monkeypatch.setattr(ProtectedSecretStore, "save", save)
    monkeypatch.setattr(ProtectedSecretStore, "read", read)
    lease = ProfileLease.acquire(tmp_path)
    try:
        yield DataSourceSettings(tmp_path, profile_lease=lease), lease
    finally:
        lease.close()


def _build(settings, lease, provider_id):
    factories = build_configured_daily_paper_factories(
        settings.root, provider_id, profile_lease=lease,
    )
    assert len(factories) == 1
    return factories[0]


@pytest.mark.parametrize("provider_id,adapter_type", [
    ("EFINANCE", EfinanceAshareProvider),
    ("AKSHARE", AkshareAshareProvider),
])
def test_build_is_static_and_binds_exact_original_adapter(
    protected_settings, monkeypatch, provider_id, adapter_type,
):
    settings, lease = protected_settings
    settings.save({"provider_id": provider_id, "timeout": 7})

    def forbid_init(self, *args, **kwargs):
        raise AssertionError("build must not initialize any provider or SDK")

    monkeypatch.setattr(EfinanceAshareProvider, "__init__", forbid_init)
    monkeypatch.setattr(AkshareAshareProvider, "__init__", forbid_init)
    factory = _build(settings, lease, provider_id)
    assert type(factory) is ConfiguredDailyPaperFactory
    assert factory.provider_id == provider_id
    assert factory.adapter_type is adapter_type
    assert factory.source_revision == settings.revision(provider_id)["source_revision"]
    assert re.fullmatch(r"dsr_[0-9a-f]{32}", factory.source_revision) is not None
    assert factory.assert_current() is None
    assert "credentials" not in factory.__dict__
    assert "secret" not in factory.__dict__


@pytest.mark.parametrize("provider_id", [
    "TUSHARE", "IFIND", "HITHINK_FINANCE_API", "CUSTOM_REST", "TICKFLOW",
    "", "efinance", "EFINANCE ", None, 7,
])
def test_unsupported_provider_id_returns_empty_tuple(protected_settings, provider_id):
    settings, lease = protected_settings
    assert build_configured_daily_paper_factories(
        settings.root, provider_id, profile_lease=lease,
    ) == ()
    assert build_configured_daily_paper_factories(
        settings.root, provider_id, profile_lease=None,
    ) == ()


@pytest.mark.parametrize("provider_id", ["EFINANCE", "AKSHARE"])
def test_missing_saved_binding_fails_closed(protected_settings, provider_id):
    settings, lease = protected_settings
    with pytest.raises(ConfiguredDailyPaperError) as failure:
        build_configured_daily_paper_factories(
            settings.root, provider_id, profile_lease=lease,
        )
    assert failure.value.code == "CONFIGURED_DAILY_PAPER_BINDING_MISSING"
    assert str(failure.value) == failure.value.code


def test_build_requires_exact_profile_lease_and_root(protected_settings, tmp_path):
    settings, lease = protected_settings
    settings.save({"provider_id": "EFINANCE"})
    with pytest.raises(ConfiguredDailyPaperError) as failure:
        build_configured_daily_paper_factories(
            settings.root, "EFINANCE", profile_lease=object(),
        )
    assert failure.value.code == "CONFIGURED_DAILY_PAPER_LEASE_REQUIRED"
    other_root = tmp_path / "other-profile"
    other_root.mkdir()
    with pytest.raises(ConfiguredDailyPaperError) as failure:
        build_configured_daily_paper_factories(
            other_root, "EFINANCE", profile_lease=lease,
        )
    assert failure.value.code == "CONFIGURED_DAILY_PAPER_LEASE_ROOT_MISMATCH"


@pytest.mark.parametrize("provider_id,saved_timeout,effective_timeout", [
    ("EFINANCE", 7, 7.0),
    ("EFINANCE", 30, 10.0),
    ("AKSHARE", 3, 3.0),
    ("AKSHARE", 45, 5.0),
])
def test_call_passes_configured_timeout_with_original_caps(
    protected_settings, monkeypatch, provider_id, saved_timeout, effective_timeout,
):
    settings, lease = protected_settings
    settings.save({"provider_id": provider_id, "timeout": saved_timeout})
    factory = _build(settings, lease, provider_id)
    fetched = []

    def forbid_fetch(self, *args, **kwargs):
        fetched.append(provider_id)
        raise AssertionError("the factory must never fetch")

    monkeypatch.setattr(EfinanceAshareProvider, "fetch_daily", forbid_fetch)
    monkeypatch.setattr(AkshareAshareProvider, "fetch_daily", forbid_fetch)
    provider = factory()
    expected_type = (
        EfinanceAshareProvider if provider_id == "EFINANCE"
        else AkshareAshareProvider
    )
    assert type(provider) is expected_type
    assert provider._timeout_seconds == effective_timeout
    assert fetched == []
    assert factory.assert_current() is None


def test_source_revision_rotation_rejects_before_construction(
    protected_settings, monkeypatch,
):
    settings, lease = protected_settings
    settings.save({"provider_id": "EFINANCE", "timeout": 7})
    factory = _build(settings, lease, "EFINANCE")
    original_revision = factory.source_revision
    constructed = []

    def record_init(self, *args, **kwargs):
        constructed.append("EFINANCE")
        raise AssertionError("a stale revision must be rejected before construction")

    monkeypatch.setattr(EfinanceAshareProvider, "__init__", record_init)
    settings.save({"provider_id": "EFINANCE", "timeout": 9})
    with pytest.raises(ConfiguredDailyPaperError) as failure:
        factory.assert_current()
    assert failure.value.code == "CONFIGURED_DAILY_PAPER_SOURCE_REVISION_CHANGED"
    with pytest.raises(ConfiguredDailyPaperError) as failure:
        factory()
    assert failure.value.code == "CONFIGURED_DAILY_PAPER_SOURCE_REVISION_CHANGED"
    assert constructed == []
    assert factory.source_revision == original_revision


def test_lease_revocation_rejects_assert_and_call(protected_settings, monkeypatch):
    settings, lease = protected_settings
    settings.save({"provider_id": "AKSHARE", "timeout": 3})
    factory = _build(settings, lease, "AKSHARE")
    constructed = []

    def record_init(self, *args, **kwargs):
        constructed.append("AKSHARE")
        raise AssertionError("a revoked lease must be rejected before construction")

    monkeypatch.setattr(AkshareAshareProvider, "__init__", record_init)
    lease.close()
    with pytest.raises(ConfiguredDailyPaperError) as failure:
        factory.assert_current()
    assert failure.value.code == "CONFIGURED_DAILY_PAPER_LEASE_REVOKED"
    with pytest.raises(ConfiguredDailyPaperError) as failure:
        factory()
    assert failure.value.code == "CONFIGURED_DAILY_PAPER_LEASE_REVOKED"
    assert constructed == []


def test_tampered_fixed_contract_is_rejected_with_text_free_code(protected_settings):
    settings, lease = protected_settings
    settings.save({"provider_id": "EFINANCE", "timeout": 7})
    factory = _build(settings, lease, "EFINANCE")
    payload = json.loads(settings.secret_store.read())
    payload["connections"]["EFINANCE"]["config"]["base_url"] = (
        "https://tampered.invalid.example"
    )
    settings.secret_store.save(json.dumps(payload, ensure_ascii=False))
    with pytest.raises(ConfiguredDailyPaperError) as failure:
        factory.assert_current()
    assert failure.value.code == "CONFIGURED_DAILY_PAPER_CONFIG_INVALID"
    assert str(failure.value) == "CONFIGURED_DAILY_PAPER_CONFIG_INVALID"
    assert "tampered" not in str(failure.value)
    with pytest.raises(ConfiguredDailyPaperError) as failure:
        factory()
    assert failure.value.code == "CONFIGURED_DAILY_PAPER_CONFIG_INVALID"


def test_strict_sh_sz_daily_factory_uses_bounded_tencent_transport(protected_settings, monkeypatch):
    from aq_next.data.paper_daily_acquisition import _DailySourceAttemptGuard

    settings, lease = protected_settings
    settings.save({"provider_id": "AKSHARE", "research_policy_mode": "STRICT", "timeout": 7})
    factory = _build(settings, lease, "AKSHARE")
    native_owner = object.__new__(_DailySourceAttemptGuard)
    native_owner.lease = lease
    native_owner.instrument_ids = ("CN.SH.601899", "CN.SH.603992", "CN.SZ.002023")
    arguments = {}
    monkeypatch.setattr(AkshareAshareProvider, "__init__", lambda self, **kw: arguments.update(kw))

    assert type(factory(attempt_guard=native_owner)) is AkshareAshareProvider
    assert arguments["upstream_policy"] == "PERSONAL_TENCENT_DAILY"
    assert arguments["attempt_guard"] is not native_owner
    assert factory.research_policy["mode"] == "STRICT"

    native_owner.instrument_ids = ("CN.BJ.920000", "CN.SZ.002023")
    arguments.clear()
    factory(attempt_guard=native_owner)
    assert arguments == {"timeout": 7.0, "attempt_guard": native_owner}



def _run_configured_tencent_static_worker(connection, request, *, received_at, marker):
    from datetime import datetime

    from aq_next.data import analysis_akshare_worker as worker
    from test_analysis_akshare_source_capture import _controlled_capture_worker

    class CaptureClock(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime.fromisoformat(received_at).astimezone(tz)

    worker.datetime = CaptureClock
    _controlled_capture_worker(connection, request, marker=marker)


@pytest.mark.parametrize("case", ["closed", "unfinished", "unauthorized"])
def test_strict_tencent_daily_binding_preserves_cold_source_evidence(
    protected_settings, monkeypatch, case,
):
    from datetime import datetime
    from decimal import Decimal
    from functools import partial
    from types import SimpleNamespace

    from aq_next.data import analysis_akshare_worker as worker
    from aq_next.data.analysis_snapshot_acquisition import AnalysisSnapshotAcquisitionError
    from aq_next.data.paper_daily_acquisition import _DailySourceAttemptGuard
    from aq_next.data.paper_daily_market_data import PaperDailyMarketDataError, build_daily_open_bar
    from aq_next.data.snapshots import SnapshotStore, SourceOrigin
    from aq_next.persistence.ledger import ClockReading
    from aq_next.providers.budgeted import BudgetStore
    from aq_next.providers.data import DataUsageCapability
    from test_analysis_akshare_source_capture import DAYS

    settings, lease = protected_settings
    settings.save({"provider_id": "AKSHARE", "research_policy_mode": "STRICT"})
    factory = _build(settings, lease, "AKSHARE")
    day = DAYS[-1]
    symbol, instrument = "002023.SZ", "CN.SZ.002023"
    received = datetime.fromisoformat(f"{day}T{'15:34:59' if case == 'unfinished' else '15:36:00'}+08:00")
    cutoff = datetime.fromisoformat(f"{day}T16:01:00+08:00")
    reading = ClockReading(cutoff, cutoff, "CONTROLLED_TEST_CLOCK")
    store = SnapshotStore(lease.profile_root / "imports", profile_lease=lease)
    runtime = SimpleNamespace(_snapshot_store=store, profile_lease=lease)
    owner = SimpleNamespace(_runtime=runtime, _clock=lambda: reading, _reading=lambda: reading)
    budget = BudgetStore(lease.profile_root / "model-budget.sqlite3", profile_lease=lease)
    marker = lease.profile_root / "tencent-static-transport.jsonl"

    def preflight(request):
        assert request["daily_instrument_ids"] == [instrument]
        assert request["daily_source_request_id"] == "CONTROLLED-DAILY-TENCENT"
        assert "endpoint_url" not in request  # Original STRICT owner request contract.
        assert request["endpoint_role"] == "TENCENT_DAILY"
        assert request["wire_begin"] == request["wire_end"] == day
        if case == "unauthorized":
            raise AnalysisSnapshotAcquisitionError("PAPER_DAILY_SOURCE_RIGHTS_NOT_READY")
        return {"provider_id": "AKSHARE", "source_revision": factory.source_revision}

    def capability(**kwargs):
        return DataUsageCapability.after_entitlement_preflight(
            store=budget, grant_id="CONTROLLED-TENCENT:source", grant_version=1,
            account_id="CONTROLLED-TENCENT", **kwargs,
        )

    native_owner = _DailySourceAttemptGuard(
        owner=owner, instrument_ids=(instrument,), request_id="CONTROLLED-DAILY-TENCENT",
        assert_current=factory.assert_current, preflight_data_usage=preflight,
        data_usage_capability_factory=capability, verify_source_clock=lambda _: None,
    )

    static_worker = partial(
        _run_configured_tencent_static_worker, received_at=received.isoformat(), marker=str(marker),
    )
    monkeypatch.setattr(worker, "fetch_akshare_daily_guarded", partial(
        worker.fetch_akshare_daily_guarded, _worker_target=static_worker,
    ))
    provider = factory(attempt_guard=native_owner)
    if case == "unauthorized":
        with pytest.raises(AnalysisSnapshotAcquisitionError, match="PAPER_DAILY_SOURCE_RIGHTS_NOT_READY"):
            provider.fetch_daily((symbol,), begin=day, end=day)
        assert not marker.exists() and native_owner.pending == []
        return

    raw = provider.fetch_daily((symbol,), begin=day, end=day)
    qfq = provider.fetch_daily((symbol,), begin=day, end=day, adjusted=True)
    sends = [json.loads(line) for line in marker.read_text(encoding="utf-8").splitlines()]
    assert [item["role"] for item in sends] == ["TENCENT_DAILY", "TENCENT_DAILY"]
    assert [item["request"]["price_basis"] for item in native_owner.pending] == [
        "RAW", "RESEARCH_ADJUSTED",
    ]
    native_owner.assert_publishable()
    document = provider.snapshot_document(raw, qfq, snapshot_id="CONTROLLED-TENCENT-DAILY",
        revision_id="CONTROLLED-TENCENT-DATA", snapshot_at=cutoff, observed_at=cutoff)
    snapshot = store.import_json(document, knowledge_cutoff=cutoff, source_origin=SourceOrigin.OBSERVED_FREE)
    native_owner.finish(success=True)
    cold = store.load_imported_snapshot(snapshot.content_hash, knowledge_cutoff=cutoff)
    assert cold.raw_prices[0].close == Decimal("11.33")
    assert cold.research_prices[0].close == Decimal("9.33")
    assert json.loads(cold.source_evidence_json)["rights_status"] == "RIGHTS_UNKNOWN"
    if case == "unfinished":
        with pytest.raises(PaperDailyMarketDataError, match="DAILY_OPEN_CAPTURE_TOO_EARLY"):
            build_daily_open_bar(cold, instrument_id=instrument, trading_day=day, observed_at=reading)
    else:
        bar = build_daily_open_bar(cold, instrument_id=instrument, trading_day=day, observed_at=reading)
        assert bar.daily_bar_complete and bar.received_at == received
        assert bar.volume == 2900 and Decimal(bar.open) == Decimal("10.23")
