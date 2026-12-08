"""D041 original ALL_MARKET owner with isolated quotes; no model/network."""
import json

import pytest

from aq_next.data.tencent_spot_quotes import TencentSpotQuoteProvider, PROVIDER_ID
from aq_next.paper_runtime_qualification import _runtime_scope_dependency, _dependency_satisfied
from aq_next.paper_runtime_resources import PaperRuntimeResources, PaperRuntimeResourceError
import aq_next.paper_runtime_resources as resources_module
from test_personal_research_source import personal_source


@pytest.fixture
def scope_case(personal_source):
    case = personal_source
    owner = case.resources.research_scope_resolver
    assert type(owner) is resources_module._AllMarketResearchScopeResolver
    arguments = dict(
        resources=case.resources, application=case.app, profile_lease=case.lease,
        execution_policy=case.app.spec.policy, configuration_digest=case.app.spec.account_configuration_digest,
        resources_scope_digest=PaperRuntimeResources.phase_selection_resources_scope_digest(
            case.resources, application=case.app, profile_lease=case.lease, execution_policy=case.app.spec.policy,
        ),
    )
    return case, owner, arguments


PERSONAL_ALL = {"mode": "PERSONAL_LOCAL_RESEARCH", "all_market": True}


@pytest.mark.parametrize("personal_source", [PERSONAL_ALL], indirect=True)
def test_original_all_market_scope_issues_personal_use_without_quotes_and_revalidates(scope_case):
    case, owner, arguments = scope_case
    assert not resources_module._AUDITED_ALL_MARKET_SCOPE_SOURCES
    assert owner._scope_rights_issued == {}
    capability = owner.issue_runtime_scope_rights(**arguments)
    assert capability.qualification == "PERSONAL_RESEARCH"
    assert capability.symbols == case.market.symbols and "920992.BJ" in capability.symbols
    assert owner.revalidate_runtime_scope_rights(capability, **arguments) is capability
    assert owner._cached_source_rights_status().state == "PERSONAL_RESEARCH"
    assert owner._directory is None
    provider = owner._quote_provider_factory()
    assert type(provider) is TencentSpotQuoteProvider
    assert provider._symbols == capability.symbols
    assert provider._assert_current is case.resources.personal_research_policy_assert_current
    assert provider.source_revision == case.market._provider_factories[0].source_revision
    configuration = json.loads(case.resources._runtime_qualification_owner._configuration_json)
    dependency = _runtime_scope_dependency(
        resources=case.resources, application=case.app, profile_lease=case.lease,
        execution_policy=case.app.spec.policy, configuration=configuration,
    )
    assert dependency.state == "PERSONAL_RESEARCH" and _dependency_satisfied(dependency)
    assert dependency.as_dict()["evidence"]["third_party_rights"] == "UNKNOWN"
    case.settings.save({"provider_id": "AKSHARE", "timeout": 9, "research_policy_mode": "STRICT"})
    with pytest.raises(Exception, match="PERSONAL_RESEARCH_POLICY_REVOKED"):
        owner.revalidate_runtime_scope_rights(capability, **arguments)
    assert owner._cached_source_rights_status().state == "NOT_READY"


def _body(symbols, *, omit=None):
    rows = []
    for symbol in symbols:
        if symbol == omit:
            continue
        code, exchange = symbol.split(".")
        fields = [""] * 50
        fields[1], fields[2], fields[3] = "CONTROLLED", code, "10"
        fields[30], fields[37] = "20261105160000", "500"
        rows.append('v_' + exchange.lower() + code + '="' + '~'.join(fields) + '";\n')
    return ''.join(rows).encode("gb18030")


@pytest.mark.parametrize("personal_source", [PERSONAL_ALL], indirect=True)
@pytest.mark.parametrize("missing", [False, True])
def test_original_all_market_observation_keeps_tencent_identity_and_actual_partial_scope(scope_case, monkeypatch, missing):
    import aq_next.data.tencent_spot_quotes as quotes
    case, owner, arguments = scope_case
    owner.issue_runtime_scope_rights(**arguments)
    calls = []

    def fetch(url, **kwargs):
        calls.append(url)
        kwargs["assert_current"]()
        return 200, _body(owner._symbols, omit="920992.BJ" if missing else None), "gb18030", None

    monkeypatch.setattr(quotes, "_fetch_page", fetch)
    owner.bind_schedule(case.app.spec.schedule)
    result = owner.observe_due({}, reading=case.clock())
    assert result["status"] == "OBSERVED", result
    view = owner.last_scope_metadata
    assert len(calls) == 1 and len(owner._symbols) == 4
    assert view["quote_provider_id"] == PROVIDER_ID
    assert view["quote_reported_total"] is None
    assert view["quote_coverage_scope"] == "EXPLICIT_REQUESTED_SYMBOLS_ONLY"
    assert view["quote_raw_count"] == (3 if missing else 4)
    assert view["missing_count"] == int(missing)
    assert view["quote_coverage"] == ("PARTIAL" if missing else "COMPLETE")
    assert view["execution_authority"] is view["paper_data_eligible"] is False
    assert view["source_time_max"] != view["quote_observed_at"]
    assert owner.observe_due({}, reading=case.clock())["status"] == "NOT_DUE"
    assert len(calls) == 1


@pytest.mark.parametrize("personal_source", [PERSONAL_ALL], indirect=True)
def test_original_all_market_revoke_foreign_binding_and_non_tencent_source_fail_closed(scope_case):
    case, owner, arguments = scope_case
    capability = owner.issue_runtime_scope_rights(**arguments)
    with pytest.raises(PaperRuntimeResourceError):
        owner.revalidate_runtime_scope_rights(capability, **{**arguments, "configuration_digest": "f" * 64})
    with pytest.raises(PaperRuntimeResourceError, match="PERSONAL_RESEARCH_QUOTE_SOURCE_MISMATCH"):
        owner._screen_authorized_directory(object(), as_of=case.clock().lower)
    owner.revoke_runtime_scope_rights(capability)
    with pytest.raises(PaperRuntimeResourceError, match="SOURCE_RIGHTS_REVOKED"):
        owner.revalidate_runtime_scope_rights(capability, **arguments)
    assert owner.observe_due({}, reading=case.clock())["status"] == "PAPER_CONFIG6_ALL_MARKET_SOURCE_RIGHTS_NOT_READY"


@pytest.mark.parametrize("personal_source", [{"mode": "STRICT", "all_market": True}], indirect=True)
def test_strict_all_market_does_not_inherit_personal_use_or_tencent(scope_case):
    case, owner, arguments = scope_case
    assert owner.issue_runtime_scope_rights(**arguments) is None
    assert owner._personal_policy_assert_current is None
    assert owner._expected_quote_provider_id != PROVIDER_ID
    assert owner._directory is None
