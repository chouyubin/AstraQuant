"""CONTROLLED original host/cold-store/sealed-rights integration, without I/O."""
from copy import deepcopy
from datetime import datetime
import hashlib
import json
from types import MappingProxyType, SimpleNamespace

import pytest

import aq_next.data.paper_market_data as original
import aq_next.paper_runtime_resources as resources_module
from aq_next.account_catalog import AccountCatalog
from aq_next.data.paper_daily_source_consumer import DAILY_SOURCE_USE_CONTRACT, DAILY_FACTS_PURPOSE
from aq_next.data.source_settings import DataSourceSettings
from aq_next.data.snapshots import SourceOrigin
from aq_next.execution.paper_default_policy import paper_default_daily_policy_from_config
from aq_next.paper_account_assembly import assemble_account_siblings
from aq_next.paper_account_config import save_account_configuration
from aq_next.paper_bootstrap import create_bootstrap_application
from aq_next.paper_daily_execution_bundle import build_daily_execution_bundle
from aq_next.paper_profile import policy_binding_digest, calendar_binding_digest
from aq_next.paper_scheduler import ScheduleManifest
from aq_next.persistence.ledger import ClockReading
from aq_next.research.team_binding import MODEL_ROLE_IDS
from test_daily_account_config import request as daily_configuration_request
from test_paper_account_config_v4 import _controlled_model_binding
from test_paper_daily_order_facts import DAYS
from test_snapshot_source_evidence import CUTOFF, _case
import _lease_support


class ControlledClock:
    provider_id = "CONTROLLED_DAILY_OWNER_CLOCK"
    value = "2026-09-21T16:30:00+08:00"

    def __call__(self):
        instant = datetime.fromisoformat(self.value)
        return ClockReading(instant, instant, "CONTROLLED_DAILY_OWNER_CLOCK")

    commit_reading = __call__


_FIXED_POOL_SYMBOLS = ("002023.SZ", "601899.SH", "603992.SH")


@pytest.fixture
def daily_source_host(tmp_path, monkeypatch, request):
    catalog = AccountCatalog(tmp_path / "controlled-source-catalog")
    account = catalog.create_account(name="CONTROLLED daily source", initial_cash="100000.00", command_key="source-create")
    profile = catalog.profile_path(account["account_id"])
    lease = _lease_support.open_for(profile)
    bootstrap = None
    try:
        clock_mode = getattr(request, "param", "controlled")
        if clock_mode not in {"controlled", "controlled_ntp_sample", "fixed_three_symbol_pool"}:
            raise AssertionError("unsupported daily-source clock mode")
        route, _ = _controlled_model_binding(profile, profile_lease=lease)
        routes = [{"role_id": role, "primary": deepcopy(route), "fallbacks": []} for role in MODEL_ROLE_IDS]
        payload = daily_configuration_request(account["account_id"], routes=routes)
        if clock_mode == "fixed_three_symbol_pool":
            payload["symbols"] = list(_FIXED_POOL_SYMBOLS)
        policy = paper_default_daily_policy_from_config(
            policy_id=payload["policy_id"], known_at="2026-09-18T00:00:00+08:00",
            instruments=tuple(payload["symbols"]), max_order_quantity=1000,
            max_position_lots=2, max_cash_fraction="0.20", minimum_listing_calendar_months=12,
            participation_rate="0.10",
            daily_bar_source_provider_contract_ids=tuple(payload["daily_bar_source_provider_contract_ids"]),
        )
        schedule = ScheduleManifest(
            schedule_id="CONTROLLED-SOURCE-RESEARCH", version=1, calendar_id="CN-EXCHANGE-SSE",
            trading_days=DAYS, run_times=("16:00:00",), window_start="15:05:00",
            window_end="17:00:00", freeze_time="17:00:00",
        ).body()
        payload.update(
            policy_digest=policy_binding_digest(policy.manifest()),
            daily_execution_bundle=build_daily_execution_bundle(policy),
            calendar_id=schedule["calendar_id"], calendar_digest=calendar_binding_digest(schedule["calendar_id"], DAYS),
            schedule_id=schedule["schedule_id"], schedule=schedule, data_binding_id="EFINANCE",
        )
        settings = DataSourceSettings(profile, profile_lease=lease)
        settings.save({"provider_id": "EFINANCE", "timeout": 7})
        save_account_configuration(profile, profile_lease=lease, command_key="source-save", configuration=payload)
        assemble_account_siblings(profile, lease, command_key="source-assemble")
        if clock_mode in {"controlled", "fixed_three_symbol_pool"}:
            clock = ControlledClock()
            monkeypatch.setattr(resources_module, "WindowsNtpClock", lambda **_kwargs: clock)
        elif clock_mode == "controlled_ntp_sample":
            fixed_now = datetime.fromisoformat("2026-09-21T16:30:00+08:00")

            class ControlledNtpDateTime(datetime):
                @classmethod
                def now(cls, tz=None):
                    return fixed_now.astimezone(tz) if tz is not None else fixed_now

            def sample(self, *, attempts):
                assert attempts == self._MAX_PROBE_ATTEMPTS
                return 0.0

            # Match the existing CONFIG/7 proof seam: construct the original
            # clock type and registered source with a controlled NTP sample.
            # This is deterministic test evidence, not a native-clock claim.
            monkeypatch.setattr(resources_module, "os", SimpleNamespace(name="nt"))
            monkeypatch.setattr(resources_module, "datetime", ControlledNtpDateTime)
            monkeypatch.setattr(resources_module.WindowsNtpClock, "_probe_offset", sample)
            clock = None
        else:
            raise AssertionError("unsupported daily-source clock mode")

        def forbidden(*_args, **_kwargs):
            raise AssertionError("controlled cold-source integration must not construct or probe an SDK/model")

        monkeypatch.setattr(original.EfinanceAshareProvider, "__init__", forbidden)
        monkeypatch.setattr(original.AkshareAshareProvider, "__init__", forbidden)
        monkeypatch.setattr(original.ObservedPaperMarketData, "probe", forbidden)
        monkeypatch.setattr(resources_module, "_verify_model_inference", forbidden)
        bootstrap = create_bootstrap_application(profile, lease)
        bootstrap.open_paper_application(command_key="source-open")
        bootstrap.bind_execution_policy(command_key="source-bind")
        app = bootstrap.paper_application
        resources = bootstrap._paper_resources
        if clock_mode == "controlled_ntp_sample":
            clock = resources.ledger_clock
            if type(clock) is not resources_module.WindowsNtpClock:
                raise AssertionError("the original Windows NTP clock owner was not retained by the runtime")
        market = resources.snapshot_resolver.__self__
        document, _, _ = _case()
        app._runtime.import_snapshot(json.dumps(document).encode(), cutoff=CUTOFF, source_origin=SourceOrigin.OBSERVED_FREE)
        _quote, checked_market = resources.execution_consumers_binding(
            application=app, profile_lease=lease, execution_policy=app.spec.policy,
        )
        assert checked_market is market
        scope = resources.model_qualification_probe_scope(
            application=app, profile_lease=lease, execution_policy=app.spec.policy,
        )
        yield bootstrap, app, resources, market, settings, clock, scope
    finally:
        if bootstrap is not None:
            bootstrap.close()
        _lease_support.clear()


def _controlled_catalog(monkeypatch, market, *, trusted_fixture_snapshot=False):
    """Test-only source-use callbacks, with optional explicit fixture provenance."""
    if trusted_fixture_snapshot:
        import aq_next.data.paper_daily_source_consumer as consumer

        hashes = {row["content_hash"] for row in market._runtime._snapshot_store.list_model_input_candidates(limit=64)["candidates"]}

        def fixture_provenance(actual_owner, snapshot, *, instrument_ids):
            if (actual_owner is not market or snapshot.content_hash not in hashes
                    or snapshot.snapshot_id != "CONTROLLED-source-evidence"
                    or not set(instrument_ids).issubset({"CN.SH.600000"})):
                raise original.PaperMarketDataError("PAPER_DAILY_SOURCE_ACQUISITION_NOT_VERIFIED")
            return None  # CONTROLLED fixture provenance, never production acquisition.

        monkeypatch.setattr(consumer, "validate_daily_snapshot_acquisition", fixture_provenance)
    holder = {}
    grants = set()
    revoked = set()
    evidence = hashlib.sha256(b"CONTROLLED_SOURCE_CALLBACK_NOT_THIRD_PARTY_AUTHORIZATION").hexdigest()

    def request_digest(request):
        return hashlib.sha256(original._canonical(dict(request)).encode()).hexdigest()

    def issue(owner, request):
        grant = original._PITSourceRightsOwnerGrant._issue(
            issuer_token=original._PIT_RIGHTS_OWNER_CONTRACT_TOKEN,
            provider_contract_id=DAILY_SOURCE_USE_CONTRACT, request_digest=request_digest(request),
            source_generation=1, rights_generation=1, revocation_generation=1,
            qualification="SOURCE", evidence_digest=evidence,
            _contract=holder["contract"], _owner=owner, _issuer_token=original._PIT_RIGHTS_OWNER_CONTRACT_TOKEN,
        )
        grants.add(id(grant))
        return grant

    def revalidate(owner, grant, request):
        if owner is not market or id(grant) not in grants or id(grant) in revoked or grant.request_digest != request_digest(request):
            raise original.PaperMarketDataError("CONTROLLED_DAILY_SOURCE_REVOKED")
        return grant

    def revoke(owner, grant):
        assert owner is market and id(grant) in grants
        revoked.add(id(grant))

    def bind(owner, _request):
        assert owner is market
        contract = original._PITSourceRightsOwnerContract._admit(
            issuer_token=original._PIT_RIGHTS_OWNER_CONTRACT_TOKEN,
            provider_contract_id=DAILY_SOURCE_USE_CONTRACT, provider_id="CONTROLLED_DAILY_OWNER",
            market_owner=owner, qualification="SOURCE", issue_owner_grant=issue,
            revalidate_owner_grant=revalidate, revoke_owner_grant=revoke,
        )
        holder["contract"] = contract
        return contract

    factory = original._PITSourceRightsOwnerFactory._admit(
        issuer_token=original._PIT_RIGHTS_OWNER_FACTORY_TOKEN,
        provider_contract_id=DAILY_SOURCE_USE_CONTRACT, provider_id="CONTROLLED_DAILY_OWNER",
        adapter_type=original.ObservedPaperMarketData, qualification="SOURCE", bind_owner=bind,
    )
    monkeypatch.setattr(original, "_AUDITED_PIT_SOURCE_RIGHTS_CATALOG", MappingProxyType({DAILY_SOURCE_USE_CONTRACT: factory}))


def _rights(app, resources, market, scope, purpose):
    return market.issue_qualification_source_rights(
        resources=resources, application=app, profile_lease=app._profile_lease,
        execution_policy=app.spec.policy, configuration_digest=app.spec.account_configuration_digest,
        resource_binding_digest=scope.resource_binding_digest, qualified_scope_digest=scope.qualified_scope_digest,
        symbols=scope.symbols, purpose=purpose,
    )


def test_original_daily_host_requires_separate_raw_rights_and_rechecks_revocation(daily_source_host, monkeypatch):
    _bootstrap, app, resources, market, _settings, clock, scope = daily_source_host
    before = app._runtime._ledger.snapshot()
    instruments = ("CN.SH.600000",)
    with pytest.raises(original.PaperMarketDataError, match="PAPER_DAILY_SOURCE_RIGHTS_NOT_READY"):
        market.daily_risk_observation_marks(instruments, "2026-09-21")
    _controlled_catalog(monkeypatch, market, trusted_fixture_snapshot=True)
    assert _rights(app, resources, market, scope, "MODEL_QUALIFICATION") is not None
    with pytest.raises(original.PaperMarketDataError, match="PAPER_DAILY_SOURCE_RIGHTS_NOT_READY"):
        market.daily_risk_observation_marks(instruments, "2026-09-21")
    raw = _rights(app, resources, market, scope, DAILY_FACTS_PURPOSE)
    assert raw is not None
    marks = market.daily_risk_observation_marks(instruments, "2026-09-21")
    assert marks["market_input_day"] == "2026-09-21"
    assert marks["marks"][0]["received_at"] == "2026-09-21T16:00:00+08:00"
    decision = market.daily_decision_valuation_marks(
        instruments, "2026-09-22", knowledge_cutoff="2026-09-21T16:20:00+08:00",
        decision_at="2026-09-21T16:20:00+08:00", reading=clock(), policy=app.spec.policy,
        trading_days=DAYS, account_id=before["account_id"], ledger_version=before["version"],
    )
    assert decision["market_input_day"] == marks["market_input_day"]
    closing = market.daily_closing_valuation_marks(instruments, "2026-09-21")
    assert closing["marks"][0]["raw_row_digest"] == marks["marks"][0]["raw_row_digest"]
    market.revoke_qualification_source_rights(raw)
    with pytest.raises(original.PaperMarketDataError):
        market.daily_risk_observation_marks(instruments, "2026-09-21")
    assert app._runtime._ledger.snapshot() == before
    assert not resources.model_ready and not resources.paper_fill_ready
