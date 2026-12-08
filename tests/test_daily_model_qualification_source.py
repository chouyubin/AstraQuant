"""CONTROLLED CONFIG/7 inference-qualification source-rights checks.

No model, SDK, network, broker or account-migration call is made.  The test
uses the existing daily source fixture and the original qualification owner
APIs only.
"""
from __future__ import annotations

import pytest

from aq_next.data.paper_daily_source_rights import (
    DAILY_SOURCE_USE_CONTRACT,
    DAILY_FACTS_PURPOSE,
)
from aq_next.data.paper_market_data import ObservedPaperMarketData

from test_paper_daily_source_rights import daily_source
from test_paper_model_qualification_probe import opened_config6


def _lifecycle(daily_source):
    resources = daily_source.resources
    owner = getattr(resources, "_runtime_qualification_owner", None)
    assert owner is not None
    return owner, owner._inference_qualification


def _args(daily_source):
    return dict(
        resources=daily_source.resources,
        runtime=daily_source.app._runtime,
        application=daily_source.app,
        profile_lease=daily_source.lease,
        execution_policy=daily_source.app.spec.policy,
    )


def test_config7_status_never_issues_and_reports_two_purpose_rows(daily_source, monkeypatch):
    _owner, lifecycle = _lifecycle(daily_source)
    calls = []
    original_issue = ObservedPaperMarketData.issue_qualification_source_rights

    def tracked_issue(self, **kwargs):
        calls.append(kwargs.get("purpose"))
        return original_issue(self, **kwargs)

    monkeypatch.setattr(
        ObservedPaperMarketData, "issue_qualification_source_rights", tracked_issue,
    )
    rows = lifecycle.source_dependencies(**_args(daily_source))
    index = {row.key: row for row in rows}
    assert calls == []
    assert index["market.pit.source_rights"].state == "NOT_READY"
    assert index["market.daily_facts.source_rights"].state == "NOT_READY"
    assert index["news.source_rights"].state != "VERIFIED"


def test_config7_explicit_qualification_issues_and_revalidates_two_separate_rights(
    daily_source, monkeypatch,
):
    _owner, lifecycle = _lifecycle(daily_source)
    calls = []
    seen = []
    original_issue = ObservedPaperMarketData.issue_qualification_source_rights

    def tracked_issue(self, **kwargs):
        calls.append((kwargs.get("purpose"), kwargs.get("symbols")))
        return original_issue(self, **kwargs)

    monkeypatch.setattr(
        ObservedPaperMarketData, "issue_qualification_source_rights", tracked_issue,
    )
    original_helper = lifecycle._market_source_dependency

    def tracked_helper(**kwargs):
        seen.append(kwargs.get("issue_rights"))
        return original_helper(**kwargs)

    lifecycle._market_source_dependency = tracked_helper
    rows = lifecycle._static_source_dependencies(
        **_args(daily_source), issue_rights=True,
    )
    index = {row.key: row for row in rows}
    assert seen == [True, True], (seen, rows, calls)
    assert [purpose for purpose, _symbols in calls] == [
        "MODEL_QUALIFICATION", DAILY_FACTS_PURPOSE,
    ], (calls, [(row.key, row.state, row.reason_code) for row in rows])
    assert index["market.pit.source_rights"].state == "VERIFIED"
    assert index["market.daily_facts.source_rights"].state == "VERIFIED"

    first_model = lifecycle._source_rights["pit"]
    first_facts = lifecycle._source_rights["daily"]
    assert first_model is not first_facts
    assert first_model.purpose == "MODEL_QUALIFICATION"
    assert first_facts.purpose == DAILY_FACTS_PURPOSE
    assert first_model.provider_contract_id == DAILY_SOURCE_USE_CONTRACT
    assert first_facts.provider_contract_id == DAILY_SOURCE_USE_CONTRACT
    assert first_model.symbols == first_facts.symbols
    assert tuple(sorted(set(first_model.symbols))) == first_model.symbols
    assert set(first_model.symbols) == set(daily_source.app.spec.symbols)

    calls.clear()
    seen.clear()
    status_rows = lifecycle.source_dependencies(**_args(daily_source))
    assert calls == []
    assert seen == [False, False]
    status_index = {row.key: row for row in status_rows}
    assert status_index["market.pit.source_rights"].state == "VERIFIED"
    assert status_index["market.daily_facts.source_rights"].state == "VERIFIED"
    assert lifecycle._source_rights["pit"] is first_model
    assert lifecycle._source_rights["daily"] is first_facts


def test_config7_revocation_is_not_reissued_by_lazy_status(daily_source):
    _owner, lifecycle = _lifecycle(daily_source)
    rows = lifecycle._static_source_dependencies(
        **_args(daily_source), issue_rights=True,
    )
    assert all(row.state == "VERIFIED" for row in rows if row.key.startswith("market.")), [
        (row.key, row.state, row.reason_code) for row in rows
    ]
    facts = lifecycle._source_rights["daily"]
    daily_source.owner.revoke_qualification_source_rights(facts)

    status_rows = lifecycle.source_dependencies(**_args(daily_source))
    status_index = {row.key: row for row in status_rows}
    assert status_index["market.daily_facts.source_rights"].state == "NOT_READY"
    assert lifecycle._source_rights.get("daily") is facts

    issue_rows = lifecycle._static_source_dependencies(
        **_args(daily_source), issue_rights=True,
    )
    issue_index = {row.key: row for row in issue_rows}
    assert issue_index["market.daily_facts.source_rights"].state == "VERIFIED"
    replacement = lifecycle._source_rights["daily"]
    assert replacement is not facts
    assert replacement.purpose == DAILY_FACTS_PURPOSE
    assert replacement.provider_contract_id == DAILY_SOURCE_USE_CONTRACT


def test_config6_status_shape_stays_legacy_without_daily_row(opened_config6):
    _profile, lease, bootstrap, _body = opened_config6
    app = bootstrap.paper_application
    resources = bootstrap._paper_resources
    owner = getattr(resources, "_runtime_qualification_owner", None)
    assert owner is not None
    lifecycle = owner._inference_qualification
    rows = lifecycle.source_dependencies(
        resources=resources,
        runtime=app._runtime,
        application=app,
        profile_lease=app._profile_lease,
        execution_policy=app.spec.policy,
    )
    keys = [row.key for row in rows]
    assert keys == ["market.pit.source_rights", "news.source_rights"]
    assert "market.daily_facts.source_rights" not in keys
