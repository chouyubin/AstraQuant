"""Static PIT-right owner lifecycle tests; no provider or network is invoked."""

from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import json
from types import MappingProxyType

import pytest

import aq_next.data.paper_market_data as market_data_module
import aq_next.paper_runtime_qualification as qualification_module
import aq_next.paper_runtime_resources as resources_module
from aq_next.data.paper_market_data import (
    ObservedPaperMarketData,
    PaperMarketDataError,
    PaperMarketQualificationSourceRights,
    _PITSourceRightsOwnerContract,
    _PITSourceRightsOwnerFactory,
    _PITSourceRightsOwnerGrant,
)
from test_paper_application_config6_static_open import _make_account


def _digest_request(request):
    body = dict(request)
    if type(body.get("symbols")) is tuple:
        body["symbols"] = list(body["symbols"])
    return hashlib.sha256(
        json.dumps(body, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()


@pytest.fixture
def opened_market_owner(tmp_path, monkeypatch):
    def unavailable_clock(**_kwargs):
        raise resources_module.PaperRuntimeResourceError("PAPER_CLOCK_NOT_READY")

    monkeypatch.setattr(resources_module, "WindowsNtpClock", unavailable_clock)
    profile, lease, bootstrap, body = _make_account(
        tmp_path, monkeypatch, "pit-source-rights-owner",
    )
    bootstrap.open_paper_application(command_key="pit-source-rights-open")
    bootstrap.bind_execution_policy(command_key="pit-source-rights-bind")
    app = bootstrap.paper_application
    app._scheduler_stop.set()
    app._scheduler_wake.set()
    app._research_stop.set()
    app._research_wake.set()
    for worker in (app._scheduler_thread, app._research_thread):
        if worker is not None:
            worker.join(2)
            assert not worker.is_alive()
    resources = bootstrap._paper_resources
    # Original Resources own the market source before qualification publishes it.
    # App execution consumers intentionally remain unwired until the real probe.
    owner = getattr(resources.snapshot_resolver, "__self__", None)
    assert app._event_resolver is None
    assert type(owner) is ObservedPaperMarketData
    assert owner.is_bound_to_runtime(app._runtime)
    scope = resources.model_qualification_probe_scope(
        application=app, profile_lease=lease, execution_policy=app.spec.policy,
    )
    inputs = {
        "resources": resources,
        "application": app,
        "profile_lease": lease,
        "execution_policy": app.spec.policy,
        "configuration_digest": body["digest"],
        "resource_binding_digest": scope.resource_binding_digest,
        "qualified_scope_digest": scope.qualified_scope_digest,
        "symbols": scope.symbols,
        "purpose": "MODEL_QUALIFICATION",
    }
    try:
        yield owner, inputs
    finally:
        bootstrap.close()
        lease.close()


def test_empty_production_catalog_stays_not_ready_without_owner_or_provider_calls(opened_market_owner):
    owner, inputs = opened_market_owner
    provider_calls = []
    owner._provider_factories = (lambda: provider_calls.append("factory"),)

    assert market_data_module._AUDITED_PIT_SOURCE_RIGHTS_CATALOG == {}
    assert owner.issue_qualification_source_rights(**inputs) is None
    assert owner.last_qualification_source_rights_error == "PAPER_CONFIG6_PIT_SOURCE_RIGHTS_NOT_READY"
    assert provider_calls == []
    assert owner.provider is None


def test_issue_rights_preserves_only_known_bounded_error_codes_without_provider_calls(
    opened_market_owner, monkeypatch,
):
    owner, inputs = opened_market_owner
    contract_id = "AQN-PAPER-PIT-SOURCE-USE/1"
    state = {"error_factory": None}
    bind_calls = []
    provider_calls = []

    def forbidden_provider_init(self, *_args, **_kwargs):
        provider_calls.append(type(self).__name__)
        raise AssertionError("rights diagnostics must not construct a market provider")

    monkeypatch.setattr(market_data_module.EfinanceAshareProvider, "__init__", forbidden_provider_init)
    monkeypatch.setattr(market_data_module.AkshareAshareProvider, "__init__", forbidden_provider_init)

    def bind_owner(actual_owner, _request):
        bind_calls.append(actual_owner)
        raise state["error_factory"]()

    factory = _PITSourceRightsOwnerFactory._admit(
        issuer_token=market_data_module._PIT_RIGHTS_OWNER_FACTORY_TOKEN,
        provider_contract_id=contract_id,
        provider_id="CONTROLLED_STATIC_OWNER",
        adapter_type=ObservedPaperMarketData,
        qualification="CONTROLLED",
        bind_owner=bind_owner,
    )
    monkeypatch.setattr(
        market_data_module, "_AUDITED_PIT_SOURCE_RIGHTS_CATALOG",
        MappingProxyType({contract_id: factory}),
    )

    cases = (
        (
            lambda: resources_module.PaperRuntimeResourceError(
                "PAPER_TRUSTED_CLOCK_STALE", "private clock detail",
            ),
            "PAPER_TRUSTED_CLOCK_STALE",
        ),
        (
            lambda: qualification_module.PaperRuntimeQualificationError(
                "PAPER_RUNTIME_QUALIFICATION_TRUSTED_CLOCK_NOT_READY",
            ),
            "PAPER_RUNTIME_QUALIFICATION_TRUSTED_CLOCK_NOT_READY",
        ),
        (
            lambda: PaperMarketDataError(
                "PAPER_DAILY_SOURCE_RIGHTS_NOT_CURRENT", "private source detail",
            ),
            "PAPER_DAILY_SOURCE_RIGHTS_NOT_CURRENT",
        ),
        (
            lambda: resources_module.PaperRuntimeResourceError(
                "PAPER_TRUSTED_CLOCK_STALE:private", "private clock detail",
            ),
            "PAPER_CONFIG6_PIT_SOURCE_RIGHTS_NOT_READY",
        ),
        (
            lambda: _unknown_rights_error(),
            "PAPER_CONFIG6_PIT_SOURCE_RIGHTS_NOT_READY",
        ),
    )

    for make_error, expected_code in cases:
        state["error_factory"] = make_error
        assert owner.issue_qualification_source_rights(**inputs) is None
        assert owner.last_qualification_source_rights_error == expected_code
        assert "private" not in owner.last_qualification_source_rights_error.lower()
        assert owner._qualification_source_rights_issued == {}
        assert owner.provider is None
    assert bind_calls == [owner] * len(cases)
    assert provider_calls == []


def _unknown_rights_error():
    error = RuntimeError("private arbitrary exception message")
    error.code = "PAPER_DAILY_UNTRUSTED_CODE"
    return error


def test_exact_owner_grant_issues_revalidates_and_revoke_cannot_revive_same_fact(
    opened_market_owner, monkeypatch,
):
    owner, inputs = opened_market_owner
    contract_id = "AQN-PAPER-PIT-SOURCE-USE/1"
    state = {"revoked": set(), "revocation_generation": 1}
    holder = {}
    evidence_digest = hashlib.sha256(b"controlled-static-rights-evidence").hexdigest()

    def issue_grant(actual_owner, request):
        request_digest = _digest_request(request)
        grant = _PITSourceRightsOwnerGrant._issue(
            issuer_token=market_data_module._PIT_RIGHTS_OWNER_CONTRACT_TOKEN,
            provider_contract_id=contract_id,
            request_digest=request_digest,
            source_generation=1,
            rights_generation=1,
            revocation_generation=state["revocation_generation"],
            qualification="CONTROLLED",
            evidence_digest=evidence_digest,
            _contract=holder["contract"],
            _owner=actual_owner,
            _issuer_token=market_data_module._PIT_RIGHTS_OWNER_CONTRACT_TOKEN,
        )
        state["grants"] = state.get("grants", set()) | {id(grant)}
        return grant

    def revalidate_grant(actual_owner, grant, request):
        if (
            actual_owner is not owner
            or grant._owner is not owner
            or grant._contract is not holder["contract"]
            or id(grant) not in state["grants"]
            or id(grant) in state["revoked"]
            or grant.request_digest != _digest_request(request)
            or grant.revocation_generation != state["revocation_generation"]
        ):
            raise PaperMarketDataError("PAPER_CONFIG6_PIT_SOURCE_RIGHTS_NOT_CURRENT")
        return grant

    def revoke_grant(actual_owner, grant):
        if actual_owner is not owner or id(grant) not in state["grants"]:
            raise PaperMarketDataError("PAPER_CONFIG6_PIT_SOURCE_RIGHTS_NOT_ISSUED")
        state["revoked"].add(id(grant))
        state["revocation_generation"] += 1

    def bind_owner(actual_owner, _request):
        if actual_owner is not owner:
            raise PaperMarketDataError("PAPER_CONFIG6_PIT_SOURCE_OWNER_MISMATCH")
        contract = _PITSourceRightsOwnerContract._admit(
            issuer_token=market_data_module._PIT_RIGHTS_OWNER_CONTRACT_TOKEN,
            provider_contract_id=contract_id,
            provider_id="CONTROLLED_STATIC_OWNER",
            market_owner=actual_owner,
            qualification="CONTROLLED",
            issue_owner_grant=issue_grant,
            revalidate_owner_grant=revalidate_grant,
            revoke_owner_grant=revoke_grant,
        )
        holder["contract"] = contract
        return contract

    factory = _PITSourceRightsOwnerFactory._admit(
        issuer_token=market_data_module._PIT_RIGHTS_OWNER_FACTORY_TOKEN,
        provider_contract_id=contract_id,
        provider_id="CONTROLLED_STATIC_OWNER",
        adapter_type=ObservedPaperMarketData,
        qualification="CONTROLLED",
        bind_owner=bind_owner,
    )
    monkeypatch.setattr(
        market_data_module, "_AUDITED_PIT_SOURCE_RIGHTS_CATALOG",
        MappingProxyType({contract_id: factory}),
    )

    capability = owner.issue_qualification_source_rights(**inputs)
    assert type(capability) is PaperMarketQualificationSourceRights
    assert capability.qualification == "CONTROLLED"
    assert capability.provider_id == "CONTROLLED_STATIC_OWNER"
    assert (capability.source_generation, capability.rights_generation, capability.revocation_generation) == (1, 1, 1)
    assert owner.revalidate_qualification_source_rights(capability, **inputs) is capability

    wrong_scope = dict(inputs, qualified_scope_digest="f" * 64)
    with pytest.raises(PaperMarketDataError, match="PAPER_CONFIG6_PIT_SOURCE_RIGHTS_NOT_CURRENT"):
        owner.revalidate_qualification_source_rights(capability, **wrong_scope)

    owner.revoke_qualification_source_rights(capability)
    with pytest.raises(PaperMarketDataError, match="PAPER_CONFIG6_PIT_SOURCE_RIGHTS_NOT_CURRENT"):
        owner.revalidate_qualification_source_rights(capability, **inputs)
    assert capability.qualification == "CONTROLLED"


def test_public_notice_revisions_use_the_exact_as_of_receipt_and_never_authorize_matching(tmp_path, monkeypatch):
    from datetime import timedelta
    from aq_next.data import cninfo_disclosure_adapter as module
    from aq_next.data.snapshots import SnapshotStore
    from aq_next.persistence.profile_lease import ProfileLease
    from test_cninfo_disclosure_adapter import _notice_query_row
    from test_disclosure_source_archive import _FakeCNInfoPublicSource, _public_page, _public_request

    original_time = datetime(2026, 10, 10, 12, 0, tzinfo=timezone.utc)
    fake_time = original_time

    class Fixed(datetime):
        @classmethod
        def now(cls, tz=None):
            return fake_time.astimezone(tz)

    monkeypatch.setattr(module, "datetime", Fixed)
    with ProfileLease.acquire(tmp_path) as lease:
        store = SnapshotStore(tmp_path / "imports", profile_lease=lease)
        service = module.CNInfoPublicNoticeService(profile_lease=lease, snapshot_store=store)
        first = _FakeCNInfoPublicSource({1: _public_page(1, [_notice_query_row(announcementTitle="原始版本")])})
        result = module.CNInfoPublicObservationAcquirer(service._archive, _opener=first).query_notices(_public_request())
        fake_time = original_time + timedelta(hours=2)
        next_source = _FakeCNInfoPublicSource({1: _public_page(1, [_notice_query_row(announcementTitle="后来更正")])})
        corrected = module.CNInfoPublicObservationAcquirer(service._archive, _opener=next_source).query_notices(_public_request())
        older = service.read_observations_before("CN.SH.600519", (original_time + timedelta(minutes=1)).isoformat())
        newer = service.read_observations_before("CN.SH.600519", fake_time.isoformat())
        old_row, = older["observation"]["records"]
        new_row, = newer["observation"]["records"]
        assert older["excluded_after_cutoff"] == 1
        assert older["observation"]["receipt_ref"] == result["receipt_ref"]
        assert newer["observation"]["receipt_ref"] == corrected["receipt_ref"]
        assert (old_row["title"], new_row["title"]) == ("原始版本", "后来更正")
        assert old_row["revision"] != new_row["revision"] and old_row["source"] == "CNINFO"
        assert old_row["published_at"] and old_row["observed_at"] == old_row["ingested_at"] == original_time.isoformat()
        assert old_row["use_scope"] == "DISPLAY_ONLY" and newer["observation"]["execution_authorized"] is False
