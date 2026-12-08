from datetime import datetime, timedelta
from importlib import import_module
from types import MappingProxyType

import pytest

from aq_next.paper_scheduler import BoundedClock


@pytest.fixture
def qualified_preset_host(tmp_path, monkeypatch):
    preset_tests = import_module("test_executable_preset_service")
    host = preset_tests.qualified_all_market_preset_host.__wrapped__(
        tmp_path, monkeypatch,
    )
    value = next(host)
    application = value[2].paper_application
    assert application is not None
    paper_market_data = import_module("aq_next.data.paper_market_data")
    provider_type = type("ControlledHomePresetMinuteSource", (), {})
    monkeypatch.setattr(
        paper_market_data,
        "_REGISTERED_PARTIAL_SOURCE_PROVIDERS",
        MappingProxyType({
            provider_type: ("CONTROLLED_HOME_PRESET", "minute.v7.contract"),
        }),
    )
    try:
        yield value
    finally:
        try:
            next(host)
        except StopIteration:
            pass


def _request(application, command_key, operation="SUBMIT", **fields):
    state = application._runtime._ledger.snapshot()
    return {
        "schema": "AQN-PAPER-MANUAL-ORDER-PREVIEW-REQUEST/1",
        "command_key": command_key,
        "operation": operation,
        "account_id": state["account_id"],
        "expected_ledger_version": state["version"],
        **fields,
    }


def _confirmation(preview, command_key):
    return {
        "schema": "AQN-PAPER-MANUAL-ORDER-CONFIRM-REQUEST/1",
        "command_key": command_key,
        "preview_id": preview["preview_id"],
        "preview_digest": preview["preview_digest"],
        "expected_account_id": preview["account_id"],
        "expected_ledger_version": preview["ledger_version"],
    }


def _risk_preset(
    service, *, command_key, parent=None, max_position_lots=3,
    max_cash_fraction="0.25",
):
    request = {
        "command_key": command_key,
        "title": "Home order risk binding",
        "changes": {
            "risk_envelope": {
                "max_position_lots": max_position_lots,
                "max_cash_fraction": max_cash_fraction,
            },
        },
    }
    if parent is not None:
        request["parent_preset_digest"] = parent
    return service.create(request)


def _activate(service, application, preset, *, command_key):
    preview = service.preview_activation({"preset_digest": preset["preset_digest"]})
    assert preview["state"] == "PREVIEW_AVAILABLE", preview.get("blockers")
    target = application.inspect_preset_activation_target()
    receipt = service.activate({
        "command_key": command_key,
        "preview_ref": preview["preview_ref"],
    })
    assert receipt["task_key"] == target["task_key"]
    return receipt


def _set_clock(application, value):
    owner = application._runtime._ledger.clock
    owner = getattr(owner, "__self__", None) or owner
    assert hasattr(owner, "value"), type(owner).__name__
    owner.value = value


def _claim_reserved(application, receipt):
    scheduled_for = datetime.fromisoformat(receipt["scheduled_for"])
    point = scheduled_for + timedelta(seconds=1)
    _set_clock(application, point.isoformat())
    reading = application._runtime._ledger.clock()
    result = application._scheduler.tick(BoundedClock(
        reading.lower, reading.upper, reading.origin, trusted=True,
    ))
    assert result.get("task_key") == receipt["task_key"], result
    return result


def _run_next_research_round(application, activation_receipt, *, interval_minutes=15):
    scheduled_for = datetime.fromisoformat(activation_receipt["scheduled_for"])
    point = scheduled_for + timedelta(minutes=interval_minutes, seconds=1)
    _set_clock(application, point.isoformat())
    original_runner = application._scheduler._runner
    try:
        application._scheduler._runner = lambda _task: {
            "controlled_source": "CONTROLLED_HOME_PRESET_BINDING",
        }
        reading = application._runtime._ledger.clock()
        result = application._scheduler.tick(BoundedClock(
            reading.lower, reading.upper, reading.origin, trusted=True,
        ))
        assert result.get("status") == "SUCCEEDED", result
        return result
    finally:
        application._scheduler._runner = original_runner


def _preview_owner(application):
    return getattr(
        application._runtime._coordinator,
        "_coordinator",
        application._runtime._coordinator,
    )


def _controlled_phase_resolution(
    monkeypatch, resolved, *, event_start, event_end, quantity,
):
    phase_api = import_module("aq_next.data.paper_phase_evidence")
    market_api = import_module("aq_next.data.paper_market_data")
    evidence_helpers = import_module("test_paper_phase_evidence_v1")
    registry = resolved.registry
    monkeypatch.setattr(evidence_helpers, "TARGET", resolved.request.target_date)
    raw, request, provider, _pre, _post = evidence_helpers.make_evidence(
        resolved.request,
        provider_id="minute.v7",
        event_start=event_start,
        event_end=event_end,
        quantity=quantity,
    )
    refs = raw["source_evidence_refs"]
    event_end_at = datetime.fromisoformat(event_end)
    pre_lower = (event_end_at + timedelta(seconds=58)).isoformat()
    pre_upper = (event_end_at + timedelta(seconds=60)).isoformat()
    post_lower = (event_end_at + timedelta(seconds=61)).isoformat()
    post_upper = (event_end_at + timedelta(seconds=62)).isoformat()
    raw["acquired_at"] = post_upper
    pre = evidence_helpers._receipt(
        refs["acquisition_pre_ref"], request, pre_lower, pre_upper,
        provider.provider_contract_id,
    )
    post = evidence_helpers._receipt(
        refs["acquisition_post_ref"], request, post_lower, post_upper,
        provider.provider_contract_id,
    )
    evidence = evidence_helpers.validate(raw, request, provider, pre, post)

    capability = object.__new__(phase_api.QualifiedPhaseEvidenceCapability)
    object.__setattr__(capability, "provider_contract_id", provider.provider_contract_id)
    object.__setattr__(capability, "request_digest", request.request_digest)
    object.__setattr__(capability, "evidence_digest", evidence.evidence_digest)
    object.__setattr__(capability, "registry_identity", registry._identity)
    source_capability = object.__new__(phase_api.RegisteredPhaseSourceCapability)
    object.__setattr__(source_capability, "provider_id", provider.provider_id)
    object.__setattr__(source_capability, "provider_contract_id", provider.provider_contract_id)
    object.__setattr__(source_capability, "registry_identity", registry._identity)
    object.__setattr__(source_capability, "_catalog_entry", object())
    object.__setattr__(capability, "_source_capability", source_capability)
    rights = {"active": True, "calls": 0, "evidence_digest": evidence.evidence_digest}

    def controlled_revalidate(self, candidate, candidate_request):
        rights["calls"] += 1
        if (self is not registry or candidate is not capability
                or candidate_request.request_digest != request.request_digest
                or candidate.registry_identity is not registry._identity
                or not rights["active"]
                or candidate.evidence_digest != rights["evidence_digest"]):
            raise phase_api.PhaseEvidenceError("PHASE_CAPABILITY_REVOKED", "controlled")
        return candidate

    monkeypatch.setattr(
        phase_api.PhaseEvidenceProviderRegistry,
        "revalidate_capability", controlled_revalidate,
    )
    result = phase_api.PhaseEvidenceResult(
        "PRESENT", request.request_digest, evidence, None, capability,
        "CONTROLLED_ONLY_AUTHORITY",
    )
    present = market_api.PhaseOrderResolution(
        schema_id=market_api.PAPER_PHASE_ORDER_RESOLUTION_SCHEMA_ID,
        order_id=resolved.order_id,
        ledger_version=resolved.ledger_version,
        terms_digest=resolved.terms_digest,
        execution_policy_digest=resolved.execution_policy_digest,
        phase_manifest_digest=resolved.phase_manifest_digest,
        request=request,
        result=result,
        registry=registry,
    )
    return present, rights


def test_pending_preset_keeps_base_preview_then_active_policy_applies(
    qualified_preset_host,
):
    _profile, _lease, bootstrap, base, _workspace, service = qualified_preset_host
    application = bootstrap.paper_application
    assert application is not None
    ledger = application._runtime._ledger
    instrument = application._spec.symbols[0]
    base_policy_id = application._spec.policy.policy_id

    preset = _risk_preset(service, command_key="home-pending-risk-create")
    record = service._get_record(preset["preset_digest"])
    target_policy_id = record["account_configuration"]["body"]["policy_id"]
    assert target_policy_id != base_policy_id

    before = ledger.snapshot()
    before_pending = application.preview_manual_order(request=_request(
        application, "home-preview-before-pending", instrument_id=instrument,
        side="BUY", quantity=100, limit_price="10.00",
    ))
    assert before_pending["status"] == "PREVIEW_READY", (
        before_pending.get("error_code"), before_pending.get("reason"),
    )
    assert before_pending["evidence"]["policy"]["policy_id"] == base_policy_id
    assert before_pending["evidence"]["preset_activation"]["activation_generation"] == 0

    activation = _activate(
        service, application, preset, command_key="home-pending-risk-activate",
    )
    snapshot = application.preset_activation_snapshot()
    assert snapshot["active_reference"] is None
    assert snapshot["pending_reference"]["activation_generation"] == activation[
        "activation_generation"
    ]

    pending = application.preview_manual_order(request=_request(
        application, "home-preview-while-pending", instrument_id=instrument,
        side="BUY", quantity=100, limit_price="10.00",
    ))
    assert pending["status"] == "PREVIEW_READY", pending
    assert pending["evidence"]["policy"]["policy_id"] == base_policy_id
    assert pending["evidence"]["preset_activation"]["activation_generation"] == 0
    assert ledger.snapshot() == before

    _claim_reserved(application, activation)
    _run_next_research_round(application, activation)
    active = application.preset_activation_snapshot()["active_reference"]
    assert active["activation_generation"] == activation["activation_generation"]

    current = ledger.snapshot()
    active_request = _request(
        application, "home-preview-under-active-risk", instrument_id=instrument,
        side="BUY", quantity=100, limit_price="10.00",
    )
    preview = application.preview_manual_order(request=active_request)
    assert preview["status"] == "PREVIEW_READY", preview
    assert preview["evidence"]["policy"]["policy_id"] == target_policy_id
    assert preview["evidence"]["preset_activation"]["activation_generation"] == (
        activation["activation_generation"]
    )
    assert ledger.snapshot() == current
    owner_record = _preview_owner(application)._manual_preview_record(
        active_request["command_key"],
    )[1]
    assert owner_record["operation_call"]["policy_id"] == target_policy_id

    confirm = _confirmation(preview, active_request["command_key"])
    accepted = application.confirm_manual_order_preview(request=confirm)
    assert accepted["status"] == "ACCEPTED", accepted
    order_id = accepted["operation_receipt"]["order_id"]
    assert ledger.snapshot()["orders"][order_id]["terms"]["policy_id"] == target_policy_id
    assert application.confirm_manual_order_preview(request=confirm) == accepted
    assert len(ledger.snapshot()["orders"]) == len(current["orders"]) + 1


def test_changed_active_generation_expires_preview_without_ledger_version_change(
    qualified_preset_host,
):
    _profile, _lease, bootstrap, _base, _workspace, service = qualified_preset_host
    application = bootstrap.paper_application
    assert application is not None
    ledger = application._runtime._ledger
    instrument = application._spec.symbols[0]
    risk = _risk_preset(service, command_key="home-generation-risk-create")
    first_activation = _activate(
        service, application, risk, command_key="home-generation-risk-activate",
    )
    _claim_reserved(application, first_activation)
    _run_next_research_round(application, first_activation)

    # Make the preview one second before the next slot so its existing quote/
    # expiry contract remains valid when the following generation is claimed.
    _set_clock(application, "2026-10-05T10:29:59+08:00")
    old_request = _request(
        application, "home-preview-generation-one", instrument_id=instrument,
        side="BUY", quantity=100, limit_price="10.00",
    )
    old_preview = application.preview_manual_order(request=old_request)
    assert old_preview["status"] == "PREVIEW_READY", old_preview
    before_claim = ledger.snapshot()

    cadence = service.create({
        "command_key": "home-generation-cadence-create",
        "title": "Cadence only",
        "parent_preset_digest": risk["preset_digest"],
        "changes": {
            "research_interval_minutes": 30,
            "market_observation_interval_seconds": 90,
        },
    })
    _set_clock(application, "2026-10-05T10:30:01+08:00")
    second_activation = _activate(
        service, application, cadence, command_key="home-generation-cadence-activate",
    )
    _claim_reserved(application, second_activation)
    after_claim = ledger.snapshot()
    assert after_claim["version"] == before_claim["version"]
    assert after_claim["cash"] == before_claim["cash"]
    active = application.preset_activation_snapshot()["active_reference"]
    assert active["activation_generation"] == second_activation["activation_generation"]

    stale = application.confirm_manual_order_preview(request=_confirmation(
        old_preview, old_request["command_key"],
    ))
    assert stale["status"] == "STALE", stale
    assert stale["error_code"] == "MANUAL_ORDER_PREVIEW_STALE"
    assert stale["operation_receipt"] is None
    assert ledger.snapshot() == after_claim

    _run_next_research_round(application, second_activation, interval_minutes=30)

    fresh_request = _request(
        application, "home-preview-generation-two", instrument_id=instrument,
        side="BUY", quantity=100, limit_price="10.00",
    )
    fresh_preview = application.preview_manual_order(request=fresh_request)
    assert fresh_preview["status"] == "PREVIEW_READY", fresh_preview
    assert fresh_preview["evidence"]["preset_activation"]["activation_generation"] == (
        second_activation["activation_generation"]
    )
    confirm = _confirmation(fresh_preview, fresh_request["command_key"])
    accepted = application.confirm_manual_order_preview(request=confirm)
    assert accepted["status"] == "ACCEPTED", accepted
    after_accept = ledger.snapshot()
    assert application.confirm_manual_order_preview(request=confirm) == accepted
    assert ledger.snapshot() == after_accept
    assert after_accept["orders"][accepted["operation_receipt"]["order_id"]]["terms"][
        "policy_id"
    ] == fresh_preview["evidence"]["policy"]["policy_id"]


def test_replace_uses_active_policy_and_preserves_old_partial_terms_and_fees(
    qualified_preset_host, monkeypatch,
):
    _profile, _lease, bootstrap, _base, _workspace, service = qualified_preset_host
    application = bootstrap.paper_application
    assert application is not None
    ledger = application._runtime._ledger
    instrument = application._spec.symbols[0]

    first_risk = _risk_preset(service, command_key="home-replace-risk-create-one")
    first_record = service._get_record(first_risk["preset_digest"])
    first_policy_id = first_record["account_configuration"]["body"]["policy_id"]
    first_activation = _activate(
        service, application, first_risk,
        command_key="home-replace-risk-activate-one",
    )
    _claim_reserved(application, first_activation)
    _run_next_research_round(application, first_activation)

    old_request = _request(
        application, "home-old-order-preview", instrument_id=instrument,
        side="BUY", quantity=100, limit_price="10.00",
    )
    old_preview = application.preview_manual_order(request=old_request)
    assert old_preview["status"] == "PREVIEW_READY", old_preview
    old_accepted = application.confirm_manual_order_preview(request=_confirmation(
        old_preview, old_request["command_key"],
    ))
    assert old_accepted["status"] == "ACCEPTED", old_accepted
    old_order_id = old_accepted["operation_receipt"]["order_id"]

    old_order = ledger.snapshot()["orders"][old_order_id]
    old_terms = old_order["terms"]
    old_policy = ledger.policies[old_terms["policy_id"]]
    assert old_terms["policy_id"] == first_policy_id
    assert old_policy.partial_fill_policy_id is not None
    _set_clock(application, "2026-10-05T10:19:00+08:00")
    market = _preview_owner(application)._phase_selection_resolver
    unresolved = market.resolve_phase_order(ledger.snapshot(), old_order_id)
    assert unresolved.result.status == "NOT_READY"
    resolution, _rights = _controlled_phase_resolution(
        monkeypatch, unresolved,
        event_start=f"{old_terms['target_date']}T10:16:00+08:00",
        event_end=f"{old_terms['target_date']}T10:17:00+08:00",
        quantity=500,
    )
    fill = application._runtime.confirm_phase(
        command_key="home-old-order-partial-fill",
        order_id=old_order_id,
        resolution=resolution,
    )
    assert fill["state"] == "PARTIALLY_FILLED", fill
    old_before = ledger.snapshot()["orders"][old_order_id]
    old_fee = old_before["fill_progress"]["cumulative_fees"]
    assert old_fee != "0.00"

    risk = _risk_preset(
        service, command_key="home-replace-risk-create-two",
        parent=first_risk["preset_digest"], max_position_lots=2,
        max_cash_fraction="0.20",
    )
    target_record = service._get_record(risk["preset_digest"])
    target_policy_id = target_record["account_configuration"]["body"]["policy_id"]
    assert target_policy_id != first_policy_id
    _set_clock(application, "2026-10-05T10:30:01+08:00")
    activation = _activate(
        service, application, risk, command_key="home-replace-risk-activate-two",
    )
    before_claim = ledger.snapshot()
    _claim_reserved(application, activation)
    after_claim = ledger.snapshot()
    assert after_claim["cash"] == before_claim["cash"]
    assert after_claim["orders"][old_order_id]["terms"] == old_before["terms"]
    assert after_claim["orders"][old_order_id]["fill_progress"] == old_before["fill_progress"]
    _run_next_research_round(application, activation)
    after_round = ledger.snapshot()
    assert after_round["orders"][old_order_id]["terms"] == old_before["terms"]
    assert after_round["orders"][old_order_id]["fill_progress"] == old_before["fill_progress"]

    submit_request = _request(
        application, "home-active-submit", instrument_id=instrument,
        side="BUY", quantity=100, limit_price="10.00",
    )
    submit_preview = application.preview_manual_order(request=submit_request)
    assert submit_preview["status"] == "PREVIEW_READY", submit_preview
    assert submit_preview["evidence"]["policy"]["policy_id"] == target_policy_id
    submit_result = application.confirm_manual_order_preview(request=_confirmation(
        submit_preview, submit_request["command_key"],
    ))
    assert submit_result["status"] == "ACCEPTED", submit_result
    active_order_id = submit_result["operation_receipt"]["order_id"]
    active_order_before_replace = ledger.snapshot()["orders"][active_order_id]

    replace_request = _request(
        application, "home-active-replace", operation="REPLACE",
        order_id=active_order_id, quantity=100, limit_price="10.10",
    )
    replace_preview = application.preview_manual_order(request=replace_request)
    assert replace_preview["status"] == "PREVIEW_READY", replace_preview
    assert replace_preview["original_terms"]["policy_id"] == target_policy_id
    assert replace_preview["evidence"]["policy"]["policy_id"] == target_policy_id
    replace_owner_record = _preview_owner(application)._manual_preview_record(
        replace_request["command_key"],
    )[1]
    assert replace_owner_record["operation_call"]["terms"]["policy_id"] == target_policy_id

    confirmation = _confirmation(replace_preview, replace_request["command_key"])
    replaced = application.confirm_manual_order_preview(request=confirmation)
    assert replaced["status"] == "REPLACED", replaced
    after_replace = ledger.snapshot()
    old_after = after_replace["orders"][old_order_id]
    assert old_after["terms"] == old_before["terms"]
    assert old_after["terms"]["policy_id"] == first_policy_id
    assert old_after["fill_progress"] == old_before["fill_progress"]
    assert old_after["fill_progress"]["cumulative_fees"] == old_fee
    active_after_replace = after_replace["orders"][active_order_id]
    assert active_after_replace["terms"] == active_order_before_replace["terms"]
    replacement_id = replaced["operation_receipt"]["order_id"]
    assert after_replace["orders"][replacement_id]["terms"]["policy_id"] == target_policy_id
    assert application.confirm_manual_order_preview(request=confirmation) == replaced
    assert ledger.snapshot() == after_replace
