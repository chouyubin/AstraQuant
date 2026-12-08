"""CONTROLLED static daily source-rights checks; no SDK, quote or model network.

The production audited catalog stays untouched: only this test monkeypatches
it with the sealed factory built here, and only the original owner issues,
revalidates and revokes the grant.  The D016 usage fields are appended to the
original static binding exactly the way the integrator described, so the
checked request is the post-integration request shape.
"""
from __future__ import annotations

from copy import deepcopy
from types import MappingProxyType, SimpleNamespace
import hashlib

import pytest

import aq_next.data.paper_daily_source_consumer as consumer_module
import aq_next.data.paper_market_data as market_data_module
import aq_next.paper_runtime_resources as resources_module
from aq_next.account_catalog import AccountCatalog
from aq_next.data.configured_daily_paper import (
    ConfiguredDailyPaperError,
    ConfiguredDailyPaperFactory,
)
from aq_next.data.paper_daily_source_rights import (
    DAILY_SOURCE_DECISION_ID,
    DAILY_SOURCE_FIELD_MATRIX,
    DAILY_SOURCE_PROVIDER_ID,
    DAILY_SOURCE_PUBLIC_EVIDENCE,
    DAILY_SOURCE_USE_CONTRACT,
    DAILY_SOURCE_USAGE_PURPOSE,
    DAILY_FACTS_PURPOSE,
    DAILY_MODEL_PURPOSE,
    RAW_DAILY_FIELDS,
    RAW_DAILY_PRICE_BASIS,
    RESEARCH_ADJUSTED_DAILY_PRICE_BASIS,
    RESEARCH_DAILY_FIELDS,
    _daily_source_rights_factory,
    _request_digest,
    _verify_request,
    assert_daily_source_field_scope,
)
from aq_next.data.paper_market_data import (
    ObservedPaperMarketData,
    PaperMarketDataError,
    PaperMarketQualificationSourceRights,
    _PITSourceRightsOwnerFactory,
)
from aq_next.data.source_settings import DataSourceSettings
from aq_next.paper_account_assembly import assemble_account_siblings
from aq_next.paper_account_config import save_account_configuration
from aq_next.paper_bootstrap import create_bootstrap_application
from aq_next.paper_profile import calendar_binding_digest
from aq_next.research.team_binding import MARKET_PAPER_STRATEGY, MODEL_ROLE_IDS
from test_daily_account_config import request as daily_configuration
from test_paper_account_config_v4 import _controlled_model_binding
import _lease_support


@pytest.fixture
def daily_source(tmp_path, monkeypatch, request):
    def unavailable_clock(**_kwargs):
        raise resources_module.PaperRuntimeResourceError("PAPER_CLOCK_NOT_READY")

    monkeypatch.setattr(resources_module, "WindowsNtpClock", unavailable_clock)

    # The integrator appends the D016 usage fields to the original static
    # binding.  This reproduces exactly that post-integration shape and
    # changes nothing else in the production binding function.
    original_binding = consumer_module.daily_source_static_binding

    def binding_with_d016(owner, spec):
        binding = original_binding(owner, spec)
        binding["usage_purpose"] = DAILY_SOURCE_USAGE_PURPOSE
        binding["decision_id"] = DAILY_SOURCE_DECISION_ID
        return binding

    monkeypatch.setattr(
        consumer_module, "daily_source_static_binding", binding_with_d016,
    )

    catalog = AccountCatalog(tmp_path / "daily-source-rights-catalog")
    created = catalog.create_account(
        name="CONTROLLED daily source rights", initial_cash="100000.00",
        command_key="controlled-daily-source-rights-create",
    )
    profile = catalog.profile_path(created["account_id"])
    assert profile.resolve().is_relative_to(tmp_path.resolve())
    lease = _lease_support.open_for(profile)
    bootstrap = None
    state = {
        "lease_closed": False,
        "production_catalog": market_data_module._AUDITED_PIT_SOURCE_RIGHTS_CATALOG,
    }
    try:
        # One explicit, credential-free EFINANCE binding; static build only.
        DataSourceSettings(profile, profile_lease=lease).save(
            {"provider_id": "EFINANCE", "timeout": 7},
        )
        route, _config = _controlled_model_binding(profile, profile_lease=lease)
        routes = [
            {"role_id": role, "primary": deepcopy(route), "fallbacks": []}
            for role in MODEL_ROLE_IDS
        ]
        payload = daily_configuration(created["account_id"], routes=routes)
        payload["data_binding_id"] = "EFINANCE"
        payload["calendar_id"] = payload["schedule"]["calendar_id"] = "CN-EXCHANGE-SSE"
        payload["calendar_digest"] = calendar_binding_digest(
            payload["calendar_id"], tuple(payload["schedule"]["trading_days"]),
        )
        if getattr(request, "param", None) == MARKET_PAPER_STRATEGY:
            payload["strategy_version"] = MARKET_PAPER_STRATEGY
        save_account_configuration(
            profile, profile_lease=lease,
            command_key="controlled-daily-source-rights-save",
            configuration=payload,
        )
        assemble_account_siblings(
            profile, lease, command_key="controlled-daily-source-rights-assemble",
        )
        bootstrap = create_bootstrap_application(profile, lease)
        bootstrap.open_paper_application(
            command_key="controlled-daily-source-rights-open",
        )
        bootstrap.bind_execution_policy(
            command_key="controlled-daily-source-rights-bind",
        )
        app = bootstrap.paper_application
        resources = bootstrap._paper_resources
        # CONFIG/7 currently never runs the Config6-only qualification-owner
        # binder, so the original rights binding still sees this attribute as
        # None and refuses with SOURCE_OWNER_MISMATCH.  The daily owner/host
        # wiring belongs to the integrator's application/bootstrap files;
        # this fixture only supplies that one pending binding, restored by
        # monkeypatch after the test, so every original owner check runs
        # exactly as it will post-integration.
        monkeypatch.setattr(
            app, "_runtime_qualification_resources", resources, raising=False,
        )
        owner = getattr(resources.snapshot_resolver, "__self__", None)
        # Same pending gap: only the Config6 binder calls the owner's original
        # bind_runtime today, so a CONFIG/7 owner still has _runtime=None and
        # the original rights binding refuses it.  This is the integrator's
        # daily owner/host wiring; the fixture performs exactly that original
        # call (no rebind is possible: bind_runtime rejects a second runtime).
        owner.bind_runtime(app._runtime)
        assert type(owner) is ObservedPaperMarketData
        assert app._runtime._daily_research_spec is app.spec
        assert app.spec.account_configuration_schema == "AQN-PAPER-ACCOUNT-CONFIG/7"
        assert len(owner._provider_factories) == 1
        configured = owner._provider_factories[0]
        assert type(configured) is ConfiguredDailyPaperFactory
        assert configured.provider_id == "EFINANCE"

        factory = _daily_source_rights_factory()
        assert type(factory) is _PITSourceRightsOwnerFactory
        monkeypatch.setattr(
            market_data_module, "_AUDITED_PIT_SOURCE_RIGHTS_CATALOG",
            MappingProxyType({DAILY_SOURCE_USE_CONTRACT: factory}),
        )

        inputs = {
            "resources": resources,
            "application": app,
            "profile_lease": lease,
            "execution_policy": app.spec.policy,
            "configuration_digest": app.spec.account_configuration_digest,
            "resource_binding_digest": hashlib.sha256(
                b"controlled-daily-source-rights-resource-binding",
            ).hexdigest(),
            "qualified_scope_digest": hashlib.sha256(
                b"controlled-daily-source-rights-scope",
            ).hexdigest(),
            "symbols": tuple(app.spec.symbols),
            "purpose": DAILY_FACTS_PURPOSE,
        }
        yield SimpleNamespace(
            owner=owner, app=app, spec=app.spec, resources=resources,
            lease=lease, profile=profile, inputs=inputs, configured=configured,
            state=state,
        )
    finally:
        if bootstrap is not None:
            if state["lease_closed"]:
                try:
                    bootstrap.close()
                except Exception:
                    # The test deliberately closed the Lease this application
                    # still holds; its own denial was already asserted.
                    pass
            else:
                bootstrap.close()
        _lease_support.clear()


@pytest.mark.parametrize("daily_source", [MARKET_PAPER_STRATEGY], indirect=True)
def test_market_paper_account_issues_its_own_audited_daily_source_grants(daily_source):
    owner, inputs = daily_source.owner, daily_source.inputs
    assert daily_source.spec.strategy_version == MARKET_PAPER_STRATEGY
    for purpose in (DAILY_FACTS_PURPOSE, DAILY_MODEL_PURPOSE):
        scope = {**inputs, "purpose": purpose}
        grant = owner.issue_qualification_source_rights(**scope)
        assert grant is not None
        assert grant.qualification == "SOURCE"
        assert grant.configuration_digest == daily_source.spec.account_configuration_digest
        assert grant.symbols == tuple(daily_source.spec.symbols)
        assert grant.purpose == purpose
        assert owner.revalidate_qualification_source_rights(grant, **scope) is grant


@pytest.mark.parametrize("daily_source", [MARKET_PAPER_STRATEGY], indirect=True)
def test_market_paper_account_cannot_issue_without_audited_daily_source(daily_source, monkeypatch):
    owner, inputs = daily_source.owner, daily_source.inputs
    from aq_next.data.personal_research_source import personal_source_factory

    catalogs = (
        daily_source.state["production_catalog"],
        MappingProxyType({DAILY_SOURCE_USE_CONTRACT: personal_source_factory()}),
    )
    before = dict(owner._qualification_source_rights_issued)
    for catalog in catalogs:
        monkeypatch.setattr(market_data_module, "_AUDITED_PIT_SOURCE_RIGHTS_CATALOG", catalog)
        for purpose in (DAILY_FACTS_PURPOSE, DAILY_MODEL_PURPOSE):
            assert owner.issue_qualification_source_rights(**{**inputs, "purpose": purpose}) is None
            assert owner.last_qualification_source_rights_error == "PAPER_DAILY_SOURCE_RIGHTS_NOT_READY"
    assert owner._qualification_source_rights_issued == before


def _issued_grant(owner, capability):
    entry = owner._qualification_source_rights_issued[id(capability)]
    assert type(entry) is tuple and len(entry) == 5 and entry[0] is capability
    return entry[4]


def test_factory_is_a_sealed_catalog_entry_and_raw_contract_issues(daily_source):
    owner, spec, inputs = daily_source.owner, daily_source.spec, daily_source.inputs
    production_catalog = daily_source.state["production_catalog"]
    assert type(production_catalog) is MappingProxyType
    assert set(production_catalog) == set()
    assert "AQN-PAPER-PIT-SOURCE-USE/1" not in production_catalog
    # D026 pauses default production issuance; this fixture explicitly binds
    # the original sealed factory for controlled callback/contract checks.
    assert DAILY_SOURCE_USE_CONTRACT not in production_catalog

    factory = market_data_module._AUDITED_PIT_SOURCE_RIGHTS_CATALOG[
        DAILY_SOURCE_USE_CONTRACT
    ]
    assert type(factory) is _PITSourceRightsOwnerFactory
    assert factory.provider_contract_id == DAILY_SOURCE_USE_CONTRACT
    assert factory.provider_id == DAILY_SOURCE_PROVIDER_ID
    assert factory.adapter_type is ObservedPaperMarketData
    assert factory.qualification == "SOURCE"
    assert factory._issuer_token is market_data_module._PIT_RIGHTS_OWNER_FACTORY_TOKEN

    capability = owner.issue_qualification_source_rights(**inputs)
    assert type(capability) is PaperMarketQualificationSourceRights
    assert capability.schema_id == (
        market_data_module.PAPER_MARKET_QUALIFICATION_SOURCE_RIGHTS_SCHEMA_ID
    )
    assert capability.provider_contract_id == DAILY_SOURCE_USE_CONTRACT
    assert capability.purpose == DAILY_FACTS_PURPOSE
    assert capability.qualification == "SOURCE"
    assert capability.provider_id == DAILY_SOURCE_PROVIDER_ID
    assert capability.symbols == ("600000.SH",)
    for name in ("source_generation", "rights_generation", "revocation_generation"):
        value = getattr(capability, name)
        assert type(value) is int and value > 0, name
    assert capability.revocation_generation == (
        owner._qualification_source_rights_generation + 1
    )

    # The request digest is the original canonical form: tuple symbols are
    # serialized exactly like the owner's JSON list.
    request, symbols = owner._qualification_rights_binding(**inputs)
    callback_request = MappingProxyType({**request, "symbols": tuple(symbols)})
    owner_digest = hashlib.sha256(
        market_data_module._canonical(request).encode("utf-8"),
    ).hexdigest()
    assert _request_digest(callback_request) == owner_digest
    assert capability._binding_digest == owner_digest

    grant = _issued_grant(owner, capability)
    assert grant.request_digest == owner_digest
    binding = request["daily_source_binding"]
    assert binding["usage_purpose"] == DAILY_SOURCE_USAGE_PURPOSE
    assert binding["decision_id"] == DAILY_SOURCE_DECISION_ID
    assert binding["provider_id"] == "EFINANCE"
    assert binding["source_revision"] == daily_source.configured.source_revision

    # Frozen evidence carries only public, non-secret purpose and field bounds.
    payload = [
        "AQN-PAPER-DAILY-SOURCE-USE-EVIDENCE/1",
        DAILY_SOURCE_USE_CONTRACT,
        DAILY_SOURCE_PROVIDER_ID,
        "SOURCE",
        binding["provider_id"],
        binding["adapter_type"],
        binding["source_revision"],
        DAILY_SOURCE_USAGE_PURPOSE,
        DAILY_SOURCE_DECISION_ID,
        [url for _provider, url, _note in DAILY_SOURCE_PUBLIC_EVIDENCE],
        [list(row) for row in DAILY_SOURCE_FIELD_MATRIX],
    ]
    evidence_urls = {
        url for _provider, url, _note in DAILY_SOURCE_PUBLIC_EVIDENCE
    }
    assert "https://efinance.readthedocs.io/en/latest/api.html" in evidence_urls
    assert "https://akshare.akfamily.xyz/data/stock/stock.html" in evidence_urls
    expected_evidence = hashlib.sha256(
        market_data_module._canonical(payload).encode("utf-8"),
    ).hexdigest()
    assert grant.evidence_digest == expected_evidence
    # The original owner wraps the factory evidence in its own envelope.
    owner_evidence = hashlib.sha256(
        market_data_module._canonical([
            "AQN-PAPER-PIT-SOURCE-RIGHTS-EVIDENCE/1",
            owner_digest,
            DAILY_SOURCE_PROVIDER_ID,
            capability.source_generation,
            capability.rights_generation,
            capability.revocation_generation,
            capability.qualification,
            grant.evidence_digest,
        ]).encode("utf-8"),
    ).hexdigest()
    assert capability.evidence_digest == owner_evidence
    text = repr(grant).lower()
    assert "secret" not in text and "token" not in text and "api_key" not in text

    assert owner.revalidate_qualification_source_rights(capability, **inputs) is capability
    assert consumer_module._current_rights(
        owner, spec, ("CN.SH.600000",),
    ) is capability


def test_original_revocation_blocks_the_grant_and_next_issue_rises(daily_source):
    owner, inputs = daily_source.owner, daily_source.inputs
    first = owner.issue_qualification_source_rights(**inputs)
    assert type(first) is PaperMarketQualificationSourceRights
    first_grant = _issued_grant(owner, first)
    before = owner._qualification_source_rights_generation
    assert first.revocation_generation == before + 1

    owner.revoke_qualification_source_rights(first)
    assert owner._qualification_source_rights_generation == before + 1
    assert id(first) in owner._qualification_source_rights_revoked
    with pytest.raises(
        PaperMarketDataError,
        match="PAPER_CONFIG6_PIT_SOURCE_RIGHTS_NOT_CURRENT",
    ):
        owner.revalidate_qualification_source_rights(first, **inputs)

    # The revoked grant object is never edited to renew or re-date itself.
    assert first_grant.revocation_generation == before + 1
    assert first.revocation_generation == before + 1
    assert _issued_grant(owner, first) is first_grant

    second = owner.issue_qualification_source_rights(**inputs)
    assert type(second) is PaperMarketQualificationSourceRights
    assert second is not first
    assert second.revocation_generation == first.revocation_generation + 1
    assert owner.revalidate_qualification_source_rights(second, **inputs) is second


def test_configured_source_revision_change_rejects_revalidation(daily_source):
    ctx = daily_source
    owner, inputs = ctx.owner, ctx.inputs
    capability = owner.issue_qualification_source_rights(**inputs)
    assert type(capability) is PaperMarketQualificationSourceRights
    grant = _issued_grant(owner, capability)
    frozen = (grant.request_digest, grant.revocation_generation, grant.evidence_digest)

    DataSourceSettings(ctx.profile, profile_lease=ctx.lease).save(
        {"provider_id": "EFINANCE", "timeout": 9},
    )
    with pytest.raises(ConfiguredDailyPaperError) as failure:
        owner.revalidate_qualification_source_rights(capability, **inputs)
    assert failure.value.code == "CONFIGURED_DAILY_PAPER_SOURCE_REVISION_CHANGED"
    assert str(failure.value) == failure.value.code

    # No renewal: the issued grant stays byte-identical and is not reissued.
    assert (
        grant.request_digest, grant.revocation_generation, grant.evidence_digest,
    ) == frozen
    assert _issued_grant(owner, capability) is grant
    assert id(capability) not in owner._qualification_source_rights_revoked


def test_closed_profile_lease_rejects_revalidation_and_facts_consumer(daily_source):
    ctx = daily_source
    owner, spec, inputs = ctx.owner, ctx.spec, ctx.inputs
    capability = owner.issue_qualification_source_rights(**inputs)
    assert type(capability) is PaperMarketQualificationSourceRights

    ctx.lease.close()
    ctx.state["lease_closed"] = True
    with pytest.raises(
        PaperMarketDataError, match="PAPER_CONFIG6_PIT_PROFILE_LEASE_INVALID",
    ):
        owner.revalidate_qualification_source_rights(capability, **inputs)
    with pytest.raises(PaperMarketDataError):
        consumer_module._current_rights(owner, spec, ("CN.SH.600000",))


def test_model_preflight_and_daily_facts_rights_stay_isolated(daily_source):
    ctx = daily_source
    owner, spec, inputs = ctx.owner, ctx.spec, dict(ctx.inputs)

    model_inputs = dict(inputs, purpose=DAILY_MODEL_PURPOSE)
    model_capability = owner.issue_qualification_source_rights(**model_inputs)
    assert type(model_capability) is PaperMarketQualificationSourceRights
    assert model_capability.purpose == DAILY_MODEL_PURPOSE
    # A static model-input preflight is never a daily facts right.
    with pytest.raises(
        PaperMarketDataError, match="PAPER_DAILY_SOURCE_RIGHTS_NOT_READY",
    ):
        consumer_module._current_rights(owner, spec, ("CN.SH.600000",))

    facts_capability = owner.issue_qualification_source_rights(**inputs)
    assert type(facts_capability) is PaperMarketQualificationSourceRights
    assert facts_capability.purpose == DAILY_FACTS_PURPOSE
    assert facts_capability is not model_capability
    # The same grant cannot be revalidated as the other purpose.
    with pytest.raises(
        PaperMarketDataError,
        match="PAPER_CONFIG6_PIT_SOURCE_RIGHTS_NOT_CURRENT",
    ):
        owner.revalidate_qualification_source_rights(
            facts_capability, **model_inputs,
        )
    with pytest.raises(
        PaperMarketDataError,
        match="PAPER_CONFIG6_PIT_SOURCE_RIGHTS_NOT_CURRENT",
    ):
        owner.revalidate_qualification_source_rights(
            model_capability, **inputs,
        )
    assert consumer_module._current_rights(
        owner, spec, ("CN.SH.600000",),
    ) is facts_capability


def test_out_of_domain_purpose_field_and_doctored_request_are_refused(daily_source):
    ctx = daily_source
    owner, inputs = ctx.owner, ctx.inputs

    assert DAILY_SOURCE_FIELD_MATRIX == (
        (DAILY_FACTS_PURPOSE, RAW_DAILY_PRICE_BASIS, RAW_DAILY_FIELDS),
        (DAILY_MODEL_PURPOSE, RAW_DAILY_PRICE_BASIS, RESEARCH_DAILY_FIELDS),
        (
            DAILY_MODEL_PURPOSE,
            RESEARCH_ADJUSTED_DAILY_PRICE_BASIS,
            RESEARCH_DAILY_FIELDS,
        ),
    )
    assert "turnover_rate_pct" in RESEARCH_DAILY_FIELDS
    assert "turnover_rate_pct" not in RAW_DAILY_FIELDS

    # Exact static mapping for the original pipeline's two request shapes:
    # RAW maps to daily facts, while RAW and RESEARCH_ADJUSTED both map to the
    # model-input preflight over the implemented market-field set.
    for purpose, price_basis, fields in DAILY_SOURCE_FIELD_MATRIX:
        for field in fields:
            assert_daily_source_field_scope(
                purpose=purpose, price_basis=price_basis, field=field,
            )

    # RESEARCH_ADJUSTED is implemented, but never as an execution fact.
    with pytest.raises(
        PaperMarketDataError,
        match="PAPER_DAILY_SOURCE_FIELD_BASIS_OUT_OF_SCOPE",
    ):
        assert_daily_source_field_scope(
            purpose=DAILY_FACTS_PURPOSE,
            price_basis=RESEARCH_ADJUSTED_DAILY_PRICE_BASIS,
            field="close",
        )
    # fqt2/HFQ is documented upstream but is not implemented by this adapter.
    for purpose in (DAILY_FACTS_PURPOSE, DAILY_MODEL_PURPOSE):
        with pytest.raises(
            PaperMarketDataError,
            match="PAPER_DAILY_SOURCE_FIELD_BASIS_UNKNOWN",
        ):
            assert_daily_source_field_scope(
                purpose=purpose, price_basis="HFQ", field="close",
            )
    # A shorthand the adapter does not emit stays unknown too.
    with pytest.raises(
        PaperMarketDataError, match="PAPER_DAILY_SOURCE_FIELD_BASIS_UNKNOWN",
    ):
        assert_daily_source_field_scope(
            purpose=DAILY_MODEL_PURPOSE, price_basis="QFQ", field="close",
        )
    # Turnover is a normalized research/model-input field, not a FACTS_ONLY
    # daily-fact field.
    with pytest.raises(
        PaperMarketDataError, match="PAPER_DAILY_SOURCE_FIELD_OUT_OF_SCOPE",
    ):
        assert_daily_source_field_scope(
            purpose=DAILY_FACTS_PURPOSE, price_basis=RAW_DAILY_PRICE_BASIS,
            field="turnover_rate_pct",
        )
    with pytest.raises(
        PaperMarketDataError, match="PAPER_DAILY_SOURCE_PURPOSE_OUT_OF_SCOPE",
    ):
        assert_daily_source_field_scope(
            purpose="FUNDAMENTALS", price_basis=RAW_DAILY_PRICE_BASIS,
            field="close",
        )
    with pytest.raises(
        PaperMarketDataError, match="PAPER_DAILY_SOURCE_PURPOSE_OUT_OF_SCOPE",
    ):
        assert_daily_source_field_scope(
            purpose="PIT_HISTORY", price_basis=RAW_DAILY_PRICE_BASIS,
            field="close",
        )
    for field in ("f10_indicator", "cninfo_news_announcement", "minute_bar"):
        with pytest.raises(
            PaperMarketDataError, match="PAPER_DAILY_SOURCE_FIELD_OUT_OF_SCOPE",
        ):
            assert_daily_source_field_scope(
                purpose=DAILY_FACTS_PURPOSE, price_basis=RAW_DAILY_PRICE_BASIS,
                field=field,
            )
        with pytest.raises(
            PaperMarketDataError, match="PAPER_DAILY_SOURCE_FIELD_OUT_OF_SCOPE",
        ):
            assert_daily_source_field_scope(
                purpose=DAILY_MODEL_PURPOSE,
                price_basis=RESEARCH_ADJUSTED_DAILY_PRICE_BASIS,
                field=field,
            )

    with pytest.raises(
        PaperMarketDataError, match="PAPER_CONFIG6_PIT_SOURCE_PURPOSE_INVALID",
    ):
        owner.issue_qualification_source_rights(**dict(inputs, purpose="NEWS"))

    request, symbols = owner._qualification_rights_binding(**inputs)
    base = dict(request)
    base["symbols"] = tuple(symbols)
    assert type(_verify_request(owner, MappingProxyType(base))) is dict
    binding = dict(base["daily_source_binding"])

    def denied(changes, code):
        candidate = dict(base)
        candidate.update(changes)
        with pytest.raises(PaperMarketDataError, match=code):
            _verify_request(owner, MappingProxyType(candidate))

    missing_usage = dict(binding)
    missing_usage.pop("usage_purpose")
    denied({"daily_source_binding": missing_usage},
           "PAPER_DAILY_SOURCE_D016_USAGE_INVALID")
    wrong_usage = dict(binding)
    wrong_usage["usage_purpose"] = "COMMERCIAL_USE"
    denied({"daily_source_binding": wrong_usage},
           "PAPER_DAILY_SOURCE_D016_USAGE_INVALID")
    wrong_decision = dict(binding)
    wrong_decision["decision_id"] = "D-099"
    denied({"daily_source_binding": wrong_decision},
           "PAPER_DAILY_SOURCE_D016_USAGE_INVALID")
    wrong_provider = dict(binding)
    wrong_provider["provider_id"] = "TUSHARE"
    denied({"daily_source_binding": wrong_provider},
           "PAPER_DAILY_SOURCE_PROVIDER_UNSUPPORTED")
    wrong_revision = dict(binding)
    wrong_revision["source_revision"] = "dsr_00000000000000000000000000000000"
    denied({"daily_source_binding": wrong_revision},
           "PAPER_DAILY_SOURCE_BINDING_STALE")
    wrong_factory = dict(binding)
    wrong_factory["factory_identity"] = 0
    denied({"daily_source_binding": wrong_factory},
           "PAPER_DAILY_SOURCE_BINDING_STALE")
    denied({"purpose": "FUNDAMENTALS"},
           "PAPER_DAILY_SOURCE_PURPOSE_OUT_OF_SCOPE")
    denied({"policy_digest": "f" * 64}, "PAPER_DAILY_SOURCE_POLICY_CHANGED")
    denied({"owner_generation": base["owner_generation"] + 1},
           "PAPER_DAILY_SOURCE_OWNER_GENERATION_STALE")
    denied({"symbols": ("999999.SH",)},
           "PAPER_DAILY_SOURCE_SCOPE_OUT_OF_OWNER")
