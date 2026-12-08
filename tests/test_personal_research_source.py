"""D041 original owner integration in new isolated profiles; no provider/model I/O."""
from copy import deepcopy
from datetime import datetime
from types import SimpleNamespace

import pytest

import aq_next.data.paper_market_data as market_module
import aq_next.paper_runtime_resources as resources_module
from aq_next.account_catalog import AccountCatalog
from aq_next.data.akshare_free_market_data import AKSHARE_TENCENT_CONTRACT_ID
from aq_next.data.paper_daily_source_consumer import _current_rights, daily_source_static_binding
from aq_next.data.personal_research_policy import PERSONAL_LOCAL_RESEARCH
from aq_next.data.personal_research_source import personal_supported_symbols
from aq_next.data.source_settings import DataSourceSettings
from aq_next.execution.paper_default_policy import paper_default_daily_policy_from_config
from aq_next.paper_account_assembly import assemble_account_siblings
from aq_next.paper_account_config import save_account_configuration
from aq_next.paper_bootstrap import create_bootstrap_application
from aq_next.paper_daily_execution_bundle import build_daily_execution_bundle
from aq_next.paper_profile import calendar_binding_digest, policy_binding_digest
from aq_next.paper_runtime_qualification import _dependency_satisfied
from aq_next.persistence.ledger import ClockReading
from aq_next.research.team_binding import MODEL_ROLE_IDS
from test_paper_account_config_v4 import _controlled_model_binding
import _lease_support


@pytest.fixture
def personal_source(tmp_path, monkeypatch, request):
    options = getattr(request, "param", PERSONAL_LOCAL_RESEARCH)
    mode = options["mode"] if type(options) is dict else options
    if type(options) is dict and options.get("official_listing") is True:
        import test_free_four_board_directory as directory

        monkeypatch.setattr(
            directory, "NOW", datetime.fromisoformat("2026-11-04T16:29:59+08:00"),
        )
    catalog = AccountCatalog(tmp_path / "personal-source-catalog")
    account = catalog.create_account(
        name="CONTROLLED personal owner", initial_cash="100000.00", command_key="source-create",
    )
    profile = catalog.profile_path(account["account_id"])
    lease = _lease_support.open_for(profile)
    bootstrap = None
    try:
        route, _ = _controlled_model_binding(profile, profile_lease=lease)
        if type(options) is dict and options.get("local_model") is True:
            from aq_next.providers.configured_model import public_connection_digest
            from aq_next.providers.settings import LLMSettingsStore

            local = {
                "base_url": "http://127.0.0.1:1234/v1", "deployment": "USER_CONFIGURED_LOCAL",
                "quick_model": "qwen3.6-35b-a3b", "deep_model": "qwen3.6-35b-a3b",
            }
            LLMSettingsStore(profile, profile_lease=lease).save(local)
            route.update(endpoint_identity=local["base_url"], deployment=local["deployment"],
                         requested_model_id=local["quick_model"])
            route["public_connection_digest"] = public_connection_digest(
                provider_id=route["provider_id"], endpoint=route["endpoint_identity"],
                protocol=route["protocol"], deployment=route["deployment"],
                credential_ref=route["credential_ref"],
            )
        routes = [{"role_id": role, "primary": deepcopy(route), "fallbacks": []} for role in MODEL_ROLE_IDS]
        from test_daily_account_config import request as daily_request

        payload = daily_request(account["account_id"], routes=routes)
        # Match the exact original Bootstrap producer identity used when the
        # assembled PaperApplication opens; this is fixture data, not a weaker
        # calendar-owner check.
        payload["calendar_id"] = "CN-EXCHANGE-SSE"
        payload["schedule"]["calendar_id"] = "CN-EXCHANGE-SSE"
        payload["calendar_digest"] = calendar_binding_digest(
            "CN-EXCHANGE-SSE", tuple(payload["schedule"]["trading_days"]),
        )
        payload["model_name"] = route["requested_model_id"]
        if type(options) is dict and "symbols" in options:
            payload["symbols"] = list(options["symbols"])
        if type(options) is dict and options.get("all_market") is True:
            from test_free_four_board_directory import _composite, _official_bse, _payload

            directory_settings = DataSourceSettings(profile, profile_lease=lease)
            directory = _composite(directory_settings, bse=_official_bse()).fetch_directory()
            scope_payload, scope_symbols = _payload(directory)
            payload.update(scope_payload, symbols=scope_symbols, research_universe_max=4)
        contracts = (AKSHARE_TENCENT_CONTRACT_ID,)
        policy = paper_default_daily_policy_from_config(
            policy_id=payload["policy_id"], known_at="2026-11-03T00:00:00+08:00",
            instruments=tuple(payload["symbols"]), max_order_quantity=1000,
            max_position_lots=2, max_cash_fraction="0.20", minimum_listing_calendar_months=12,
            participation_rate="0.10", daily_bar_source_provider_contract_ids=contracts,
        )
        payload.update(
            data_binding_id="AKSHARE", daily_bar_source_provider_contract_ids=list(contracts),
            policy_digest=policy_binding_digest(policy.manifest()),
            daily_execution_bundle=build_daily_execution_bundle(policy),
        )
        settings = DataSourceSettings(profile, profile_lease=lease)
        settings.save({"provider_id": "AKSHARE", "timeout": 7, "research_policy_mode": mode})
        saved = save_account_configuration(profile, profile_lease=lease, command_key="source-save", configuration=payload)
        assemble_account_siblings(profile, lease, command_key="source-assemble")
        if type(options) is dict and options.get("model_grant") is True:
            from aq_next.providers.budgeted import BudgetStore

            BudgetStore(profile / "model-budget.sqlite3", profile_lease=lease).ensure_model_usage_grant(
                saved["model_grant_id"], saved["model_grant_version"], saved["model_account_id"],
                source_config={"team_role_routes": saved["team_role_routes"]},
                max_output_tokens=128, max_input_bytes=200_000,
            )

        class Clock:
            provider_id = "CONTROLLED_PERSONAL_SOURCE_CLOCK"

            def __call__(self):
                initial_at = options.get("initial_at") if type(options) is dict else None
                if initial_at is None:
                    initial_at = (
                        "2026-11-05T16:30:00+08:00"
                        if type(options) is dict and options.get("all_market") is True
                        else "2026-11-04T16:30:00+08:00"
                    )
                if type(initial_at) is not str:
                    raise AssertionError("controlled source initial_at must be an ISO string")
                at = datetime.fromisoformat(initial_at)
                if at.tzinfo is None or at.utcoffset() is None:
                    raise AssertionError("controlled source initial_at must be timezone-aware")
                return ClockReading(at, at, "CONTROLLED_PERSONAL_SOURCE_CLOCK")

            commit_reading = __call__

        clock = Clock()
        monkeypatch.setattr(resources_module, "WindowsNtpClock", lambda **_kwargs: clock)

        def forbidden(*_args, **_kwargs):
            raise AssertionError("No SDK, model, market probe or network is permitted in this test")

        if not (type(options) is dict and options.get("acquisition") is True):
            monkeypatch.setattr(market_module.AkshareAshareProvider, "__init__", forbidden)
        monkeypatch.setattr(market_module.EfinanceAshareProvider, "__init__", forbidden)
        monkeypatch.setattr(market_module.ObservedPaperMarketData, "probe", forbidden)
        monkeypatch.setattr(resources_module, "_verify_model_inference", forbidden)
        bootstrap_options = {}
        directory_fetches = []
        if type(options) is dict and options.get("official_listing") is True:
            from test_free_four_board_directory import _composite, _official_bse, _official_fixture

            def directory_factory(*, minimum_listing_calendar_months):
                assert minimum_listing_calendar_months == payload["minimum_listing_calendar_months"]
                directory = _composite(settings, bse=_official_bse())

                def observed_directory():
                    directory_fetches.append("OFFICIAL_SH_SZ")
                    return _official_fixture()

                directory._official_provider.fetch_directory = observed_directory
                return directory

            bootstrap_options["catalog_provider_factory"] = directory_factory
        custom_factory_calls = []
        if type(options) is dict and options.get("custom_resources") is True:
            def resources_factory(profile_path, configuration, *, profile_lease):
                custom_factory_calls.append(configuration["account_id"])
                return resources_module.build_product_runtime_resources(
                    profile_path, configuration, profile_lease=profile_lease,
                )

            bootstrap_options["resource_factory"] = resources_factory
        bootstrap = create_bootstrap_application(profile, lease, **bootstrap_options)
        bootstrap.open_paper_application(command_key="source-open")
        bootstrap.bind_execution_policy(command_key="source-bind")
        app = bootstrap.paper_application
        resources = bootstrap._paper_resources
        market = resources.snapshot_resolver.__self__
        scope = resources.model_qualification_probe_scope(
            application=app, profile_lease=lease, execution_policy=app.spec.policy,
        )
        inputs = dict(
            resources=resources, application=app, profile_lease=lease,
            execution_policy=app.spec.policy, configuration_digest=app.spec.account_configuration_digest,
            resource_binding_digest=scope.resource_binding_digest,
            qualified_scope_digest=scope.qualified_scope_digest, symbols=scope.symbols,
            purpose="DAILY_PAPER_FACTS",
        )
        yield SimpleNamespace(
            market=market, app=app, resources=resources, lease=lease,
            settings=settings, inputs=inputs, scope=scope, clock=clock, bootstrap=bootstrap,
            clock_sample_source=(
                options.get("clock_sample_source") if type(options) is dict else None
            ),
            directory_fetches=directory_fetches, custom_factory_calls=custom_factory_calls,
        )
    finally:
        if bootstrap is not None:
            bootstrap.close()
        _lease_support.clear()


def _issue(case, **changes):
    result = case.market.issue_qualification_source_rights(**{**case.inputs, **changes})
    assert result is not None, case.market.last_qualification_source_rights_error
    return result


def _lifecycle_args(case):
    return dict(resources=case.resources, runtime=case.app._runtime, application=case.app,
                profile_lease=case.lease, execution_policy=case.app.spec.policy)


@pytest.mark.parametrize("personal_source", ["STRICT", PERSONAL_LOCAL_RESEARCH], indirect=True)
def test_static_description_validates_once_per_call_and_never_caches_revoked_policy(personal_source, monkeypatch):
    from aq_next.data.configured_daily_paper import ConfiguredDailyPaperFactory, ConfiguredDailyPaperError

    case = personal_source
    factory = case.market._provider_factories[0]
    original = ConfiguredDailyPaperFactory._validated_config
    calls = []

    def counted(self):
        if self is factory:
            calls.append(self)
        return original(self)

    monkeypatch.setattr(ConfiguredDailyPaperFactory, "_validated_config", counted)
    daily_source_static_binding(case.market, case.app.spec)
    assert len(calls) == 1
    daily_source_static_binding(case.market, case.app.spec)
    assert len(calls) == 2
    case.settings.save({"provider_id": "AKSHARE", "timeout": 9, "research_policy_mode": "STRICT"})
    with pytest.raises(ConfiguredDailyPaperError):
        daily_source_static_binding(case.market, case.app.spec)
    assert len(calls) == 3


def test_personal_original_owner_issues_two_purposes_without_source_catalog(personal_source):
    case = personal_source
    assert not market_module._AUDITED_PIT_SOURCE_RIGHTS_CATALOG
    before = case.app._runtime._ledger.snapshot()
    raw = _issue(case)
    model = _issue(case, purpose="MODEL_QUALIFICATION")
    assert raw is not model and raw.qualification == model.qualification == "PERSONAL_RESEARCH"
    assert raw._owner is case.market and raw._resources is case.resources
    assert _current_rights(case.market, case.app.spec, ("CN.SH.600000",)) is raw
    assert _current_rights(case.market, case.app.spec, ("CN.SH.600000",), purpose="MODEL_QUALIFICATION") is model
    binding = daily_source_static_binding(case.market, case.app.spec)
    assert binding["decision_id"] == "D041"
    assert binding["research_policy"]["third_party_rights"] == "UNKNOWN"
    assert binding["research_policy"]["source_authorization"] is False
    assert case.market.revalidate_qualification_source_rights(raw, **case.inputs) is raw
    assert case.app._runtime._ledger.snapshot() == before
    assert not market_module._AUDITED_PIT_SOURCE_RIGHTS_CATALOG


@pytest.mark.parametrize(
    "personal_source",
    [{"mode": PERSONAL_LOCAL_RESEARCH, "official_listing": True}],
    indirect=True,
)
def test_personal_listing_request_uses_one_revision_scope_and_rejects_same_value_save(
    personal_source, monkeypatch,
):
    case = personal_source
    from aq_next.data import paper_daily_acquisition, paper_daily_listing_source
    from aq_next.data.configured_daily_paper import ConfiguredDailyPaperError
    from aq_next.data.paper_daily_listing_source import LISTING_FACTS_PURPOSE

    directory_owner = case.bootstrap._config6_calendar_producer._config6_directory_provider
    observed = case.bootstrap.fetch_all_market_directory(
        minimum_listing_calendar_months=12,
    )
    assert directory_owner._config6_directory is observed
    assert case.directory_fetches == ["OFFICIAL_SH_SZ"]
    assert case.market._daily_listing_provider.evidence_binding()["directory_digest"] == observed.digest

    captured = []
    original_current = paper_daily_listing_source._verify_listing_request_current

    def capture_request(owner, request):
        if owner is case.market:
            captured.append((owner, dict(request)))
        return original_current(owner, request)

    monkeypatch.setattr(
        paper_daily_listing_source, "_verify_listing_request_current", capture_request,
    )
    issued = _issue(case, purpose=LISTING_FACTS_PURPOSE)
    assert issued.provider_contract_id == paper_daily_listing_source.LISTING_SOURCE_USE_CONTRACT
    assert captured
    owner, request = captured[-1]

    scope_entries = []
    original_scope = paper_daily_acquisition._factory_policy_validation_scope

    def count_scope(actual):
        if actual is owner:
            scope_entries.append(actual)
        return original_scope(actual)

    monkeypatch.setattr(
        paper_daily_acquisition, "_factory_policy_validation_scope", count_scope,
    )
    binding = paper_daily_listing_source._verify_listing_request(owner, request)
    assert binding["decision_id"] == "D041"
    assert scope_entries == [owner]

    scope_entries.clear()

    def save_same_value_after_validation(actual, current_request):
        result = original_current(actual, current_request)
        if actual is owner:
            case.settings.save({
                "provider_id": "AKSHARE",
                "timeout": 7,
                "research_policy_mode": PERSONAL_LOCAL_RESEARCH,
            })
        return result

    monkeypatch.setattr(
        paper_daily_listing_source,
        "_verify_listing_request_current",
        save_same_value_after_validation,
    )
    with pytest.raises(ConfiguredDailyPaperError) as raised:
        paper_daily_listing_source._verify_listing_request(owner, request)
    assert raised.value.code == "CONFIGURED_DAILY_PAPER_SOURCE_REVISION_CHANGED"
    assert scope_entries == [owner]


def test_personal_original_revocation_and_changed_generation_deny_consumer(personal_source):
    case = personal_source
    raw = _issue(case)
    model = _issue(case, purpose="MODEL_QUALIFICATION")
    generation = case.market._qualification_source_rights_generation
    case.market.revoke_qualification_source_rights(raw)
    assert case.market._qualification_source_rights_generation == generation + 1
    with pytest.raises(market_module.PaperMarketDataError):
        case.market.revalidate_qualification_source_rights(model, **{**case.inputs, "purpose": "MODEL_QUALIFICATION"})
    with pytest.raises(market_module.PaperMarketDataError, match="PAPER_DAILY_SOURCE_RIGHTS_NOT_READY"):
        _current_rights(case.market, case.app.spec, ("CN.SH.600000",))
    case.market.revoke_all_qualification_source_rights()
    assert {id(raw), id(model)}.issubset(case.market._qualification_source_rights_revoked)


@pytest.mark.parametrize("mode", ["STRICT", PERSONAL_LOCAL_RESEARCH])
def test_personal_saved_policy_revision_invalidates_existing_capability(personal_source, mode):
    case = personal_source
    raw = _issue(case)
    policy_check = case.resources.personal_research_policy_assert_current
    case.settings.save({"provider_id": "AKSHARE", "timeout": 8, "research_policy_mode": mode})
    with pytest.raises(Exception):
        case.market.revalidate_qualification_source_rights(raw, **case.inputs)
    with pytest.raises(market_module.PaperMarketDataError, match="PERSONAL_RESEARCH_POLICY_REVOKED"):
        policy_check()
    # Original cleanup remains possible after the policy is stale.
    case.market.revoke_qualification_source_rights(raw)


@pytest.mark.parametrize("personal_source", ["STRICT"], indirect=True)
def test_strict_default_does_not_use_personal_factory_or_guard(personal_source):
    case = personal_source
    assert case.market.issue_qualification_source_rights(**case.inputs) is None
    assert case.market.last_qualification_source_rights_error == "PAPER_DAILY_SOURCE_USE_EVIDENCE_PENDING"
    assert case.resources.personal_research_policy_assert_current is None
    assert case.resources.personal_research_dispatch_guard is None


def test_personal_wrong_scope_purpose_and_account_are_not_granted(personal_source):
    case = personal_source
    for changes in ({"symbols": ("000001.SZ",)}, {"purpose": "HISTORICAL_REPLAY"},
                    {"configuration_digest": "0" * 64}):
        with pytest.raises(market_module.PaperMarketDataError):
            case.market.issue_qualification_source_rights(**{**case.inputs, **changes})
    raw = _issue(case)
    with pytest.raises(market_module.PaperMarketDataError):
        case.market.revalidate_qualification_source_rights(raw, **{**case.inputs, "application": object()})
    assert personal_supported_symbols(case.market, ("600000.SH", "920000.BJ", "000001.XX")) == tuple(
        symbol for symbol in ("600000.SH", "920000.BJ", "000001.XX")
        if symbol.rsplit(".", 1)[-1] in case.market._provider_factories[0].research_policy["supported_exchanges"]
    )


def test_personal_source_preflight_status_is_explicit_and_does_not_issue_on_read(personal_source):
    case = personal_source
    owner = case.resources._runtime_qualification_owner
    lifecycle = owner._inference_qualification
    assert not case.market._qualification_source_rights_issued
    lifecycle.source_dependencies(**_lifecycle_args(case))
    assert not case.market._qualification_source_rights_issued
    rows = lifecycle._static_source_dependencies(**_lifecycle_args(case), issue_rights=True)
    index = {row.key: row for row in rows}
    for key in ("market.pit.source_rights", "market.daily_facts.source_rights"):
        row = index[key]
        assert row.state == "PERSONAL_RESEARCH", row.as_dict()
        assert _dependency_satisfied(row)
        assert row.as_dict()["evidence"]["third_party_rights"] == "UNKNOWN"
        assert row.as_dict()["evidence"]["scope_kind"] == "STATIC_INTERFACE_SUPPORT_NOT_DATA_COVERAGE"
    assert index["market.daily_listing.source_rights"].reason_code == "PAPER_DAILY_LISTING_WAITING_OBSERVATION"
    assert index["market.daily_financial.source_rights"].state == "PERSONAL_RESEARCH"
    assert index["news.source_rights"].state == "PERSONAL_RESEARCH"
    assert index["news.source_rights"].as_dict()["evidence"]["coverage_status"] == "UNKNOWN"
    count = len(case.market._qualification_source_rights_issued)
    assert lifecycle.source_dependencies(**_lifecycle_args(case)) == rows
    assert len(case.market._qualification_source_rights_issued) == count


def _local_context(case, **overrides):
    return dict(
        account_id=case.app.spec.account_id,
        configuration_digest=case.app.spec.account_configuration_digest,
        phase="MODEL_DISPATCH", deployment="USER_CONFIGURED_LOCAL",
        endpoint_identity="http://127.0.0.1:1234/v1", requested_model_id="qwen3.6-35b-a3b",
        **overrides,
    )


@pytest.mark.parametrize("personal_source", [{"mode": PERSONAL_LOCAL_RESEARCH, "model_grant": True}], indirect=True)
def test_resources_guard_same_factory_current_policy_and_revocation(personal_source):
    case = personal_source
    guard = case.resources.personal_research_dispatch_guard
    assert case.resources.research_team_runner_factory._personal_research_dispatch_guard is guard
    context = _local_context(case)
    assert guard(context) is None
    # Personal research is no longer tied to a local Qwen deployment: a well-formed
    # cloud route and any model name are accepted.
    # A cloud deployment is only coherent together with its https endpoint; flipping
    # the deployment label alone would describe a cloud route still speaking plaintext
    # http to a loopback host, which the validator refuses on purpose (see below).
    for change in ({"endpoint_identity": "https://token-plan-cn.xiaomimimo.com/v1"},
                   {"requested_model_id": "mimo-v2.6-flash"},
                   {"deployment": "USER_CONFIGURED_REMOTE",
                    "endpoint_identity": "https://token-plan-cn.xiaomimimo.com/v1",
                    "requested_model_id": "mimo-v2.6-flash"}):
        assert guard({**context, **change}) is None
    for change in ({"deployment": "MANAGED_LOCAL"}, {"requested_model_id": "bad model"},
                   {"endpoint_identity": "http://api.example.invalid/v1", "deployment": "USER_CONFIGURED_REMOTE"}):
        assert guard({**context, **change}) == "PERSONAL_RESEARCH_MODEL_ROUTE_UNSUPPORTED"
    assert guard({**context, "account_id": "another-account"}) == "PERSONAL_RESEARCH_POLICY_UNAVAILABLE"
    case.settings.save({"provider_id": "AKSHARE", "timeout": 7, "research_policy_mode": "STRICT"})
    assert guard(context) == "PERSONAL_RESEARCH_POLICY_REVOKED"


@pytest.mark.parametrize("personal_source", [{"mode": PERSONAL_LOCAL_RESEARCH, "model_grant": True}], indirect=True)
def test_five_role_preflight_accepts_actual_bound_remote_clients(personal_source):
    case = personal_source
    owner = case.resources._runtime_qualification_owner
    import json

    rows = owner._route_dependencies(json.loads(owner._configuration_json), case.clock(), profile_lease=case.lease)
    policies = [row for row in rows if row.key.endswith(".personal_policy")]
    assert len(policies) == 5
    assert all(row.reason_code is None for row in policies)


def test_personal_snapshot_registration_accepts_a_cloud_route(personal_source):
    from aq_next.data.paper_daily_snapshot_model_input import build_daily_snapshot_model_input_registrations
    from aq_next.data.snapshot_model_input import LOCAL_MODEL_INPUT, REMOTE_MODEL_INPUT

    case = personal_source
    local_only = build_daily_snapshot_model_input_registrations(
        market_owner=case.market, approved_uses=(LOCAL_MODEL_INPUT,),
    )
    with_remote = build_daily_snapshot_model_input_registrations(
        market_owner=case.market, approved_uses=(LOCAL_MODEL_INPUT, REMOTE_MODEL_INPUT),
    )
    assert local_only
    assert with_remote


def test_personal_guard_denies_resource_retirement_with_lease_still_open(personal_source):
    case = personal_source
    context = _local_context(case)
    guard = case.resources.personal_research_dispatch_guard
    assert guard(context) is None
    case.resources.close()
    case.lease.assert_owner()
    assert guard(context) == "PERSONAL_RESEARCH_POLICY_REVOKED"


@pytest.mark.parametrize("personal_source", [{"mode": PERSONAL_LOCAL_RESEARCH,
                                             "symbols": ("600000.SH", "920000.BJ")}], indirect=True)
def test_personal_bj_scope_follows_current_policy_without_asserting_data_coverage(personal_source):
    case = personal_source
    assert "BJ" in case.market._provider_factories[0].research_policy["supported_exchanges"]
    capability = _issue(case)
    assert set(capability.symbols) == {"600000.SH", "920000.BJ"}
    assert _current_rights(case.market, case.app.spec, ("CN.BJ.920000",)) is capability
    # No provider was called and no acquired data receipt was fabricated.
    assert case.market._runtime._snapshot_store.list_model_input_candidates(limit=64)["candidates"] == []


def test_personal_static_capability_cannot_qualify_imported_rows_without_acquisition(personal_source):
    import json
    from aq_next.data.snapshots import SourceOrigin
    from aq_next.data.paper_daily_snapshot_model_input import build_daily_snapshot_model_input_registrations
    from aq_next.data.snapshot_model_input import (
        LOCAL_MODEL_INPUT, SnapshotModelInputError, SnapshotModelInputRightsRequest,
        SnapshotModelInputSelection, _canonical, _select_records,
    )
    from test_snapshot_source_evidence import CUTOFF, _case

    case = personal_source
    _issue(case)
    _issue(case, purpose="MODEL_QUALIFICATION")
    document, _, _ = _case()
    snapshot = case.app._runtime.import_snapshot(
        json.dumps(document).encode(), cutoff=CUTOFF, source_origin=SourceOrigin.OBSERVED_FREE,
    )
    selection = SnapshotModelInputSelection("CN.SH.600000", "MARKET", ("close",), "RAW")
    records, reason = _select_records(snapshot, selection, "close", CUTOFF, 5)
    assert reason is None and records
    request = SnapshotModelInputRightsRequest(
        snapshot_store=case.resources.snapshot_store, snapshot=snapshot, binding_digest="a" * 64,
        account_id=case.app.spec.account_id, configuration_digest=case.app.spec.account_configuration_digest,
        knowledge_cutoff=CUTOFF.isoformat(), snapshot_knowledge_cutoff=CUTOFF.isoformat(),
        instrument_id="CN.SH.600000", domain="MARKET", field="close", price_basis="RAW",
        records_json=_canonical(records), required_uses=(LOCAL_MODEL_INPUT,),
    )
    registration = build_daily_snapshot_model_input_registrations(
        market_owner=case.market, approved_uses=(LOCAL_MODEL_INPUT,),
    )[0]
    with pytest.raises(SnapshotModelInputError, match="PAPER_DAILY_SOURCE_ACQUISITION_NOT_VERIFIED"):
        registration.verify(request)


def _daily_rows(case):
    report = case.resources.inspect_runtime_qualification(
        profile_lease=case.lease, execution_policy=case.app.spec.policy,
    )
    return {row.key: row for row in report.dependencies}


def test_personal_observed_evidence_qualifies_daily_source_use_without_audited_catalog(
    personal_source,
):
    """The saved observed AKShare binding alone must satisfy the daily source row."""
    case = personal_source
    assert not market_module._AUDITED_PIT_SOURCE_RIGHTS_CATALOG
    before = case.app._runtime._ledger.snapshot()
    issued = _issue(case)
    assert issued.qualification == "PERSONAL_RESEARCH"
    assert issued.provider_contract_id == "AQN-PAPER-DAILY-SOURCE-USE/1"
    rows = _daily_rows(case)
    assert rows["daily.source.binding"].state == "VERIFIED"
    row = rows["daily.source.use"]
    assert row.state == "PERSONAL_RESEARCH"
    assert row.reason_code is None
    assert _dependency_satisfied(row)
    assert not market_module._AUDITED_PIT_SOURCE_RIGHTS_CATALOG
    assert case.app._runtime._ledger.snapshot() == before


def test_daily_source_use_returns_to_not_ready_once_the_evidence_is_gone(personal_source):
    """Removing the saved personal binding must return the same row to NOT_READY."""
    case = personal_source
    _issue(case)
    assert _daily_rows(case)["daily.source.use"].state == "PERSONAL_RESEARCH"
    case.settings.save(
        {"provider_id": "AKSHARE", "timeout": 7, "research_policy_mode": "STRICT"},
    )
    issued_after, refusal = None, "NONE"
    try:
        issued_after = case.market.issue_qualification_source_rights(**case.inputs)
    except Exception as exc:  # the saved binding revision changed under the owner
        refusal = getattr(exc, "code", None) or type(exc).__name__
    assert issued_after is None
    rows = _daily_rows(case)
    row = rows["daily.source.use"]
    assert row.state == "NOT_READY"
    assert not _dependency_satisfied(row)
    assert not market_module._AUDITED_PIT_SOURCE_RIGHTS_CATALOG
