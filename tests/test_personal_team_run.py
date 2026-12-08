"""Isolated evidence for the formal personal research task, never real inference."""
from copy import deepcopy
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
import json
from types import SimpleNamespace

import pytest

from aq_next.research.team import (
    PERSONAL_LIMITED_SYNTHESIS_SCHEMA, ResearchTeamError,
    research_team_v2_response_format, research_team_v2_role_digests,
    validate_personal_limited_synthesis,
)
from test_research_team_v2_five_roles import _evidence, _task


@pytest.fixture
def original_personal_case(tmp_path, monkeypatch, *, real_monotonic=False):
    from dataclasses import asdict
    import test_personal_research_source as source_fixture
    import aq_next.paper_application as app_module
    import aq_next.paper_runtime_resources as resources_module
    from aq_next.providers.team_model_config import default_team_model_config
    from aq_next.research.team_capacity import build_config4_team_role_routes

    original_binding = source_fixture._controlled_model_binding
    original_open = app_module.open_assembled_paper_application
    from test_personal_research_task_permit import _install_original_clock_sampling, _ORIGINAL_CLOCK

    _install_original_clock_sampling(monkeypatch)
    sampled_time = [100.0]
    from time import monotonic as _real_monotonic
    monotonic_origin = [None]

    def monotonic_reading():
        if real_monotonic and monotonic_origin[0] is not None:
            return sampled_time[0] + (_real_monotonic() - monotonic_origin[0])
        return sampled_time[0]

    def start_real_monotonic():
        if real_monotonic and monotonic_origin[0] is None:
            monotonic_origin[0] = _real_monotonic()

    def sample(clock, _offset):
        # The default fixture keeps its deterministic monotonic sample. The
        # completed-task acceptance case opts into real monotonic progression
        # while retaining the same controlled UTC anchor and clock envelope.
        clock._monotonic = monotonic_reading
        sampled = monotonic_reading()
        return sampled, datetime(2026, 11, 4, 8, 30, tzinfo=timezone.utc) + timedelta(seconds=sampled - 100)

    monkeypatch.setattr(_ORIGINAL_CLOCK, "_sample_anchor", sample)

    def bounded_binding(*args, **kwargs):
        _route, capability = original_binding(*args, **kwargs)
        # Match the approved profile's saved primary timeout for positive runs.
        routes = build_config4_team_role_routes(
            asdict(capability.config), default_team_model_config(), max_input_bytes=200_000,
            max_output_tokens=128, timeout_seconds=120, max_response_bytes=64_000,
            unknown_observed_at="2026-11-03T00:00:00+08:00",
        )
        return routes[0]["primary"], capability

    def static_open(**kwargs):
        return original_open(**{**kwargs, "auto_tick": False})

    monkeypatch.setattr(source_fixture, "_controlled_model_binding", bounded_binding)
    monkeypatch.setattr(app_module, "open_assembled_paper_application", static_open)
    request = SimpleNamespace(param={"mode": "PERSONAL_LOCAL_RESEARCH", "model_grant": True,
                                     "local_model": True, "acquisition": True})
    generator = source_fixture.personal_source.__wrapped__(tmp_path, monkeypatch, request)
    case = next(generator)
    case.clock = case.resources.ledger_clock
    case.start_real_monotonic = start_real_monotonic
    from aq_next.data import paper_daily_source_consumer as acquisition

    original_wait = acquisition.wait_for_daily_snapshot_clock

    def advance_then_wait(*args, **kwargs):
        sampled_time[0] += 2.0
        return original_wait(*args, **kwargs)

    monkeypatch.setattr(acquisition, "wait_for_daily_snapshot_clock", advance_then_wait)
    try:
        assert case.app._scheduler_thread is case.app._research_thread is case.app._source_thread is None
        yield case
    finally:
        generator.close()


def _acquired_inputs(case, monkeypatch, *, include_listing_facts=False):
    from aq_next.data import analysis_akshare_worker as worker
    from aq_next.data import baostock_observed_financials as bs
    from aq_next.data.akshare_free_market_data import AKSHARE_PROVIDER_ID, AKSHARE_TENCENT_CONTRACT_ID
    from aq_next.data.free_market_data import DailyQuote, canonical_row_sha256
    from aq_next.data.paper_daily_acquisition import acquire_daily_snapshot_from_runtime
    from aq_next.data.snapshot_source_evidence import SourceResponseCapture, _capture_metadata, _project_ak_response
    from aq_next.data.snapshot_model_input import _canonical
    from test_baostock_observed_financials import _body
    from test_personal_research_source import _issue

    if type(include_listing_facts) is not bool:
        raise TypeError("include_listing_facts must be bool")
    purposes = ["DAILY_PAPER_FACTS", "MODEL_QUALIFICATION", "DAILY_FINANCIAL_INPUT"]
    if include_listing_facts:
        listing = case.resources._prepare_personal_listing_observation(
            application=case.app, profile_lease=case.lease,
            assert_current=case.resources.personal_research_policy_assert_current,
            assert_wait_current=case.lease.assert_owner,
        )
        if listing.get("status") != "OBSERVED":
            raise AssertionError("original official listing directory was not observed")
        purposes.append("DAILY_LISTING_FACTS")
    for purpose in purposes:
        _issue(case, purpose=purpose)

    def daily(symbols, *, begin, end, adjusted, attempt_guard, upstream_policy):
        proxy = worker._AttemptRequests(None, dict(symbols=symbols, begin=begin, end=end,
            adjusted=adjusted, upstream_policy=upstream_policy, timeout_seconds=5))
        rows = []
        for symbol in symbols:
            trade_day = "2026-11-04"
            assert begin <= trade_day <= end, (begin, end)
            code, exchange = symbol.split(".")
            ticker = exchange.lower() + code
            identity = proxy._identity("https://proxy.finance.qq.com/ifzqgtimg/appstock/app/newfqkline/get",
                {"param": f"{ticker},day,{begin},{end},640,{'qfq' if adjusted else ''}"})
            with attempt_guard(identity) as check:
                check()
                body = {"data": {ticker: {"qfqday" if adjusted else "day": [
                    [trade_day, "10", "10", "10", "10", "23", "unused", "0.29", "2.53"],
                ]}}}
                capture = SourceResponseCapture(AKSHARE_PROVIDER_ID, AKSHARE_TENCENT_CONTRACT_ID,
                    "TENCENT", "CN." + exchange + "." + code, "RESEARCH_ADJUSTED" if adjusted else "RAW",
                    (("kline_dayqfq2026=" if adjusted else "kline_day2026=") + json.dumps(body)).encode(),
                    case.clock().lower.isoformat(), case.clock().upper.isoformat(), "LOCAL_SYSTEM_CLOCK")
                _capture_metadata(capture)
                indexed, _ = _project_ak_response(body, capture, "AKSHARE_TX")
                raw = indexed[trade_day][0]
                rows.append(DailyQuote(capture.instrument_id, symbol, code, date.fromisoformat(trade_day),
                    *(Decimal(str(raw[k])) for k in ("open", "high", "low", "close")), int(raw["volume"]),
                    "AKSHARE_TX_QFQ" if adjusted else "RAW_AKSHARE_TX", source="TENCENT",
                    provider_id=AKSHARE_PROVIDER_ID, provider_contract_id=AKSHARE_TENCENT_CONTRACT_ID,
                    upstream="TENCENT", raw_row_sha256=canonical_row_sha256(raw),
                    amount_cny=Decimal(str(raw["amount"])), turnover_rate_pct=Decimal(str(raw["turnover"])) * 100,
                    source_row_json=_canonical(raw), source_response=capture))
                check.validate_result()
        return tuple(rows)

    def financial(request, *, deadline, before_send):
        before_send()
        body = _body(statDate="2026-09-30", pubDate="2026-10-25")
        body["request"] = dict(request)
        return bs._encode(body)

    monkeypatch.setattr(worker, "fetch_akshare_daily_guarded", daily)
    monkeypatch.setattr(bs, "_fetch_guarded", financial)
    return acquire_daily_snapshot_from_runtime(
        case.market, SimpleNamespace(task_key="PERSONAL-TEAM-CONTROLLED"),
        include_listing_facts=include_listing_facts, include_financials=True,
    )


def _model_transport(calls):
    from test_team_role_router import _Response

    def opener(request, *, timeout):
        body = json.loads(request.data)
        bound = json.loads(body["messages"][1]["content"].split("\nEvidence:\n", 1)[0])
        role = bound["role_id"]
        calls.append(role)
        if role == "synthesizer":
            value = {"schema_id": PERSONAL_LIMITED_SYNTHESIS_SCHEMA,
                **{key: bound[key] for key in ("task_id", "snapshot_id", "strategy_version", "unavailable")},
                "intents": [], "summary": "CONTROLLED: NEWS coverage remains unknown.",
                "evidence_refs": [bound["evidence_refs"][0]],
                "next_research": {"next_research_delay_seconds": 600, "reason": "Wait for actual NEWS coverage"}}
        elif role == "counter_reviewer":
            value = {"role_id": role, "instrument_id": bound["instrument_id"],
                     "counter_items": ["NEWS coverage is missing"], "invalidation_conditions": ["Complete NEWS evidence arrives"]}
        else:
            value = {"role_id": role, "instrument_id": bound["instrument_id"], "direction": "ABSTAIN",
                     "rationale": "CONTROLLED: record available evidence and limitations",
                     "evidence_refs": [bound["evidence_refs"][0]], "invalidation_conditions": ["Evidence changes"]}
        return _Response({"model": body["model"], "choices": [{"message": {"content": json.dumps(value)}}],
                          "usage": {"prompt_tokens": 64, "completion_tokens": 16}}, request.full_url)
    return opener


def test_original_personal_runtime_five_receipts_missing_news_cold_read_and_no_orders(original_personal_case, monkeypatch):
    from aq_next.research.team_binding import MODEL_ROLE_IDS
    from aq_next.research.team_runtime import inspect_limited_team_run
    from aq_next.research.team_records import TeamRecordStore
    from aq_next.runtime import ApplicationRuntimeError
    from test_personal_cninfo_observations import _observe

    case = original_personal_case
    assert case.resources.research_team_runner_factory is not None, case.resources.research_team_readiness
    assert case.app._assert_personal_research_admission()["status"] == "ADMISSIBLE"
    snapshot = _acquired_inputs(case, monkeypatch)
    _observe(case, monkeypatch)
    runtime = case.app._runtime
    runtime._verify_issued_snapshot(snapshot)
    calls = []
    for client in case.resources.research_team_runner_factory._route_clients.values():
        monkeypatch.setattr(client, "_opener", _model_transport(calls))
    before = runtime.read_ledger()
    with case.app._intervention_gate.automatic_run(), pytest.raises(ApplicationRuntimeError) as limited:
        runtime.research_snapshot(
            snapshot, task_id="personal-five-roles", expires_at=case.clock().upper + timedelta(minutes=5),
            symbols=("600000.SH",), mode="PAPER", personal_research_application=case.app,
        )
    assert limited.value.code == "TEAM_RESEARCH_LIMITED_ANALYSIS", (limited.value, limited.value.__cause__)
    assert calls == list(MODEL_ROLE_IDS)
    store = TeamRecordStore(case.lease.profile_root, profile_lease=case.lease)
    record = inspect_limited_team_run(store, team_run_id=limited.value.team_run_id, expected_task_id="personal-five-roles")
    assert record["synthesis"]["intents"] == [] and record["execution_authority"] is False
    assert record["unavailable"] == [{"instrument_id": "CN.SH.600000", "kind": "NEWS_ANNOUNCEMENT"}]
    journals = store.list_requests(record["run_id"])
    assert len(journals) == 5 and all(row["result"]["status"] == "SUCCEEDED" for row in journals)
    assert runtime.read_ledger() == before


def _limited_response(task):
    return {
        "schema_id": PERSONAL_LIMITED_SYNTHESIS_SCHEMA,
        "task_id": task.task_id, "snapshot_id": task.snapshot_id,
        "strategy_version": task.strategy_version, "intents": [],
        "summary": "公告覆盖未知，只能记录观察；不能据此生成持有或交易结论。",
        "evidence_refs": [task.evidence_refs[0]],
        "unavailable": [{"instrument_id": task.instrument_ids[0], "kind": "NEWS_ANNOUNCEMENT"}],
        "next_research": {"next_research_delay_seconds": 600, "reason": "等待新的有效公告证据"},
    }


def test_public_personal_resume_enables_ledger_but_not_global_qualification(original_personal_case):
    case = original_personal_case
    app, runtime = case.app, case.app._runtime
    app.control("personal-pause", "PAUSE")
    paused = runtime.read_ledger()
    assert paused["new_enabled"] is False and app._scheduler.status()["plan_state"] == "PAUSED"
    admission = app.personal_research_admission()
    assert admission["status"] == "ADMISSIBLE" and admission["resume_candidate"] is True
    assert admission["account_id"] == paused["account_id"] and admission["ledger_version"] == paused["version"]
    assert admission["configuration_digest"] == app.spec.account_configuration_digest
    assert runtime.read_ledger() == paused, "a control candidate does not mutate the account"
    readiness = tuple(getattr(app.spec, key) for key in ("model_ready", "real_data_ready", "trusted_clock_ready", "paper_fill_ready"))
    result = app.control("personal-explicit-resume", "RESUME")
    resumed = runtime.read_ledger()
    assert result["research_mode"] == "PERSONAL_CURRENT_RESEARCH" and result["execution_authority"] is False
    assert result["scheduler"]["plan_state"] == "ACTIVE"
    assert result["runtime"]["action"] == "resume" and result["execution_mode"] == "PER_TASK_VALIDATION"
    assert resumed["new_enabled"] is True and resumed["orders"] == paused["orders"] and resumed["lots"] == paused["lots"]
    assert readiness == tuple(getattr(app.spec, key) for key in ("model_ready", "real_data_ready", "trusted_clock_ready", "paper_fill_ready"))
    assert app._runtime_qualified_capability is None
    assert app._assert_personal_research_admission()["status"] == "ADMISSIBLE"
    replay = app.control("personal-explicit-resume", "RESUME")
    assert replay == result and runtime.read_ledger() == resumed
    app.control("personal-pause-again", "PAUSE")
    assert app._scheduler.status()["plan_state"] == "PAUSED"
    assert not app._personal_research_request_allowed()
    app.control("personal-explicit-resume", "RESUME")
    assert app._scheduler.status()["plan_state"] == "PAUSED", "old command cannot undo a later PAUSE"
    assert runtime.read_ledger()["new_enabled"] is False


def test_personal_resume_rejects_retired_owner_and_missing_final_fence(original_personal_case):
    from aq_next.paper_application import PaperApplicationError

    case = original_personal_case
    app, runtime = case.app, case.app._runtime
    app.control("personal-denial-pause", "PAUSE")
    before = runtime.read_ledger()
    validator = runtime._ledger.risk_admission_validator
    runtime._ledger.risk_admission_validator = None
    with pytest.raises(PaperApplicationError, match="RISK_GATE_NOT_READY"):
        app.control("personal-no-fence", "RESUME")
    assert runtime.read_ledger() == before
    runtime._ledger.risk_admission_validator = validator
    case.resources._issued_runtime_qualification_owner().retire()
    admission = app.personal_research_admission()
    assert admission["resume_candidate"] is False and admission["status"] == "UNAVAILABLE"
    with pytest.raises(PaperApplicationError, match="PERSONAL_RESEARCH_POLICY_REVOKED"):
        app.control("personal-retired-owner", "RESUME")
    assert runtime.read_ledger() == before


def test_personal_resume_legacy_receipt_and_stale_start_epoch_never_enable(original_personal_case):
    import hashlib
    from aq_next.paper_application import PaperApplicationError

    app = original_personal_case.app
    app.control("personal-legacy-initial-pause", "PAUSE")
    old_key = "personal-legacy-resume"
    # Persist the old intermediate contract using its original two owners.
    legacy_key = "personal-research-resume:" + hashlib.sha256(old_key.encode()).hexdigest()
    legacy = app._runtime.pause(legacy_key, cancel_pending=False,
                                cancellation_owner=app._paper_order_cancellation_owner)
    activated = app._scheduler.control(old_key, "ACTIVATE")
    app.control("personal-legacy-later-pause", "PAUSE")
    before = app._runtime.read_ledger()
    result = app.control(old_key, "RESUME")
    assert dict(result) == {"runtime": legacy, "scheduler": activated,
                            "research_mode": "PERSONAL_CURRENT_RESEARCH", "execution_authority": False}
    assert app._runtime.read_ledger() == before
    observed = app.personal_research_admission()["intervention_epoch"]
    app.control("personal-newer-pause", "PAUSE")
    paused = app._runtime.read_ledger()
    with pytest.raises(PaperApplicationError, match="PAPER_OPERATOR_INTERVENTION_PENDING"):
        app.control("personal-stale-start", "RESUME", _expected_intervention_epoch=observed)
    assert app._runtime.read_ledger() == paused and app._scheduler.status()["plan_state"] == "PAUSED"


@pytest.mark.parametrize("version", [2, 3])
def test_router_configuration_context_uses_versioned_original_binding(tmp_path, isolated_profile_lease_factory, version):
    from aq_next.contracts import digest
    from aq_next.research.team_binding import BINDING_SCHEMA_ID_V3, build_team_binding
    from test_team_role_router import _make_router, _d041_binding, _d041_guard, _create_request

    binding = _d041_binding()
    expected = binding["preset_digest"]
    if version == 3:
        from test_preset_activation_runtime import _binding as activation_fixture

        activation = activation_fixture(binding["task_id"])
        raw = {key: value for key, value in binding.items() if key != "binding_hash"}
        raw.update(schema_id=BINDING_SCHEMA_ID_V3, preset_qualification="EXECUTABLE_PRESET_REFERENCE",
                   scheduler_task_key=binding["task_id"], preset_digest=activation["preset_digest"])
        raw.update({key: activation[key] for key in (
            "activation_task_key", "activation_command_key", "schedule_id", "manifest_version", "scheduled_for",
            "activation_generation", "configuration_digest", "qualification_report_digest", "request_digest",
        )})
        binding = build_team_binding(raw)
        expected = activation["configuration_digest"]
        assert expected != binding["preset_digest"]
    seen = []

    def guard(context):
        seen.append(dict(context))
        if context["configuration_digest"] != expected:
            return "PERSONAL_RESEARCH_POLICY_REVOKED"
        return _d041_guard(context)

    binding, records, _, router, _, openers = _make_router(
        tmp_path, binding_override=binding, personal_research_dispatch_guard=guard,
        isolated_profile_lease_factory=isolated_profile_lease_factory,
    )
    request, preflight = _create_request(binding, records, router)
    assert preflight["routes"][0]["status"] == "QUALIFIED"
    assert seen and all(row["configuration_digest"] == expected for row in seen)
    count_context = router._count_request_context(
        "market_analyst", request["request_id"], digest(binding["roles"][0]["primary"]),
        SimpleNamespace(body_digest="e" * 64, wire_bytes=128),
    )
    assert count_context["configuration_digest"] == expected
    assert count_context["binding_hash"] == binding["binding_hash"]
    assert all(not opener.calls for opener in openers.values())


def _validate(value, task):
    return validate_personal_limited_synthesis(
        value, task_id=task.task_id, snapshot_id=task.snapshot_id, strategy_version=task.strategy_version,
        unavailable=_limited_response(task)["unavailable"], evidence_refs=task.evidence_refs,
    )


def test_limited_synthesis_has_separate_bound_grammar_and_no_intent():
    task = _task(_evidence(with_news=False))
    original = research_team_v2_role_digests(task, compact=True)
    limited = research_team_v2_role_digests(task, compact=True, limited_synthesis=True)
    assert {role for role in original if original[role] != limited[role]} == {"synthesizer"}
    schema = research_team_v2_response_format("synthesizer", task, limited_synthesis=True)["json_schema"]["schema"]
    assert schema["properties"]["intents"]["maxItems"] == 0
    assert _validate(_limited_response(task), task)["intents"] == []


def test_limited_synthesis_grammar_fits_the_pinned_output_budget():
    """The 512-token Paper budget cannot carry the unbounded synthesis grammar.

    The transport grammar enforces maxLength/maxItems, so an over-wide bound
    lets the pinned local model emit a JSON object that is cut mid-string and
    then fails as TEAM_ROLE_OUTPUT_INVALID.  These ceilings are the measured
    safe region for one and two instruments.
    """
    task = _task(_evidence(with_news=False))
    schema = research_team_v2_response_format("synthesizer", task, limited_synthesis=True)["json_schema"]["schema"]
    properties = schema["properties"]
    assert properties["summary"]["maxLength"] <= 160
    assert properties["evidence_refs"]["maxItems"] == 1
    assert properties["next_research"]["properties"]["reason"]["maxLength"] <= 80
    # The bound schema must not depend on compact, or the digests a binding is
    # built from would differ from the digests used at run time.
    compact_schema = research_team_v2_response_format(
        "synthesizer", task, compact=True, limited_synthesis=True,
    )["json_schema"]["schema"]
    assert compact_schema == schema


@pytest.mark.parametrize("changed", ["hold", "missing_gap", "foreign_ref"])
def test_limited_synthesis_rejects_decision_gap_erasure_and_foreign_evidence(changed):
    task = _task(_evidence(with_news=False))
    value = deepcopy(_limited_response(task))
    if changed == "hold":
        value["intents"] = [{"instrument_id": task.instrument_ids[0], "action": "HOLD"}]
    elif changed == "missing_gap":
        value["unavailable"] = []
    else:
        value["evidence_refs"] = ["another-account:unverified"]
    with pytest.raises(ResearchTeamError, match="TEAM_SYNTHESIS_INVALID"):
        _validate(value, task)


def test_personal_news_sufficiency_label_cannot_replace_original_permit():
    from aq_next.paper_runtime_qualification import PaperRuntimeQualificationError
    from aq_next.research.team import required_evidence_unavailable

    evidence = _evidence(with_news=False)
    task = _task(evidence)
    symbol = task.instrument_ids[0]
    evidence["entries"].append({"evidence_ref": "untrusted-news", "kind": "NEWS_ANNOUNCEMENT",
        "instrument_id": symbol, "value": {"schema_id": "AQN-RUNTIME-NEWS-EVIDENCE/2",
            "instrument_id": symbol, "snapshot_hash": evidence["snapshot_hash"],
            "knowledge_cutoff": evidence["knowledge_cutoff"], "resolution": {
                "instrument_id": symbol, "knowledge_cutoff": evidence["knowledge_cutoff"],
                "status": "COVERAGE_GAP", "error_code": "PERSONAL_NEWS_REQUEST_OBSERVED", "coverage": None,
                "personal_observation": {"schema_id": "AQN-CNINFO-PERSONAL-OBSERVATION/2",
                    "request_observation": {"task_sufficiency": "SUFFICIENT"}}}}})
    assert {"instrument_id": symbol, "kind": "NEWS_ANNOUNCEMENT"} in required_evidence_unavailable(
        evidence, task.instrument_ids, evidence["knowledge_cutoff"],
    )
    for value in ({"task_sufficiency": "SUFFICIENT"}, SimpleNamespace(_task=task, _refs=task.evidence_refs)):
        with pytest.raises(PaperRuntimeQualificationError, match="PERSONAL_RESEARCH_TASK_PERMIT_REQUIRED"):
            required_evidence_unavailable(evidence, task.instrument_ids, evidence["knowledge_cutoff"],
                                          personal_research_context=value)


def test_prepared_news_only_narrows_screened_candidates_and_preserves_account_risk():
    from aq_next.paper_application import _prepared_personal_news_scope

    symbols = ("600000.SH", "000001.SZ", "688001.SH", "600519.SH")
    news = {"request_id": "prepared-1", "prepared": [{"instrument_id": "CN.SH.600000"}]}
    ledger = {"lots": [{"instrument_id": "CN.SZ.000001", "quantity": 100}],
              "orders": {"existing": {"state": "PARTIALLY_FILLED", "terms": {"instrument_id": "CN.SH.688001"}}}}
    selected, scope = _prepared_personal_news_scope(symbols, {"deferred": {}}, ledger, news)
    assert selected == symbols[:3]
    assert scope["deferred"] == {"CN.SH.600519": "WAITING_NEWS_PREPARATION"}
    assert scope["source_screened_symbols"] == list(symbols)
    assert scope["personal_news_selection_status"] == "PREPARED_SELECTED"
    assert "personal_news_request_id" not in scope  # Selection is not a completed research receipt.
    excluded = {"request_id": "prepared-2", "prepared": [{"instrument_id": "CN.BJ.920000"}]}
    unchanged, gap = _prepared_personal_news_scope(symbols, {}, ledger, excluded)
    assert unchanged == symbols and gap["personal_news_selection_status"] == "PREPARED_NOT_SELECTED"
    assert _prepared_personal_news_scope(symbols, {}, ledger, None) == (symbols, {})


def test_personal_news_checkpoint_is_bounded_original_scheduler_data(tmp_path):
    from aq_next.paper_application import PaperApplication, PaperApplicationError
    from aq_next.paper_scheduler import PaperScheduler, PaperSchedulerError
    from aq_next.persistence.profile_lease import ProfileLease
    from test_paper_research_followup_checkpoint import ACCOUNT, CONFIG, checkpoint, manifest

    news = {"request_id": "SOURCE-REFRESH-controlled", "requested_instrument_ids": ["CN.SH.600000", "CN.SZ.000001"],
        "prepared": [{"schema_id": "AQN-CNINFO-PERSONAL-PREPARATION/1", "instrument_id": "CN.SH.600000",
            "notice_receipt_ref": "disclosure-evidence:sha256:" + "b" * 64,
            "document_receipt_refs": ["disclosure-evidence:sha256:" + "c" * 64],
            "requested_window": ["2026-09-23T16:00:00+08:00", "2026-10-23T16:00:00+08:00"],
            "account_id": ACCOUNT, "configuration_digest": CONFIG, "source_generation": 1,
            "source_revision": "controlled-revision"}],
        "unprepared_instrument_ids": ["CN.SZ.000001"], "reason_code": "PERSONAL_NEWS_PARTIAL_PREPARATION"}
    profile = tmp_path / "news-checkpoint"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    scheduler = PaperScheduler.create(profile, profile_lease=lease, manifest=manifest(), command_key="create",
                                      runner=lambda _task: pytest.fail("checkpoint must not run a task"))
    value = checkpoint()
    value["report"] = PaperApplication._followup_checkpoint_report({"status": "BACKOFF", "news_preparation": news})
    try:
        assert PaperApplication._personal_news_checkpoint(news, account_id=ACCOUNT, configuration_digest=CONFIG) == news
        before = scheduler.status()
        scheduler.record_research_followup("SOURCE_REFRESH", ACCOUNT, CONFIG, value)
        assert scheduler.status() == before
        invalid = deepcopy(value)
        invalid["observation_state"] = {"ready": True}
        with pytest.raises(PaperSchedulerError, match="SCHEDULER_RESEARCH_FOLLOWUP_CHECKPOINT_INVALID"):
            scheduler.record_research_followup("SOURCE_REFRESH", ACCOUNT, CONFIG, invalid)
        for change in ("generation_bool", "raw_text", "foreign_account", "extra_batch", "lost_unprepared"):
            bad = deepcopy(news)
            row = bad["prepared"][0]
            if change == "generation_bool":
                row["source_generation"] = True
            elif change == "raw_text":
                row["raw_text"] = "must not enter scheduler"
            elif change == "foreign_account":
                row["account_id"] = "other-account"
            elif change == "extra_batch":
                row["document_receipt_refs"].append("disclosure-evidence:sha256:" + "d" * 64)
            else:
                bad["unprepared_instrument_ids"] = []
            with pytest.raises(PaperApplicationError, match="PERSONAL_NEWS_PREPARATION_INVALID"):
                PaperApplication._personal_news_checkpoint(bad, account_id=ACCOUNT, configuration_digest=CONFIG)
    finally:
        scheduler.close()
        lease.close()
    reopened_lease = ProfileLease.acquire(profile)
    reopened = PaperScheduler.open(profile, profile_lease=reopened_lease, runner=lambda _task: {})
    try:
        assert reopened.read_research_followup("SOURCE_REFRESH", ACCOUNT, CONFIG) == value
        assert reopened.read_research_followup("SOURCE_REFRESH", "other-account", CONFIG) is None
        assert reopened.status() == before
        # This proves durable locators only, not an archive read or source authorization.
        assert value["observation_state"] is None
    finally:
        reopened.close()
        reopened_lease.close()


def _assert_reviewed_workers_running(app):
    projected = app.status()
    assert projected["runtime"]["ledger"]["new_enabled"] is True
    assert projected["scheduler"]["plan_state"] == "ACTIVE"
    assert projected["scheduler_worker"]["enabled"] is True
    assert projected["scheduler_worker"]["running"] is True
    assert all(thread.is_alive() for thread in (
        app._scheduler_thread, app._research_thread, app._source_thread,
    ))


def _park_start_workers(monkeypatch):
    from aq_next.paper_application import PaperApplication

    # Use real threads and start/close logic without clock or network work.
    for method, stop in (("_scheduler_loop", "_scheduler_stop"),
                         ("_research_worker_loop", "_research_stop"),
                         ("_source_refresh_worker_loop", "_source_stop")):
        def wait_for_close(app, stop=stop):
            getattr(app, stop).wait()
        monkeypatch.setattr(PaperApplication, method, wait_for_close)


def test_personal_reviewed_start_launches_workers_and_old_receipt_stays_paused(
    original_personal_case, monkeypatch,
):
    from aq_next.paper_bootstrap import bootstrap_workbench_for
    from test_paper_start_application import _reviewed_start_payload

    _park_start_workers(monkeypatch)
    case = original_personal_case
    app = case.app
    bench = bootstrap_workbench_for(case.bootstrap)
    bench.execute("pause", {"command_key": "personal-review-paused"})
    reviewed = _reviewed_start_payload(case.bootstrap.read_current_account_identity())
    result = bench.execute("start_paper_application", reviewed)
    assert result["status"] == "STARTED", result
    _assert_reviewed_workers_running(app)
    before = app._runtime.read_ledger()
    threads = (app._scheduler_thread, app._research_thread, app._source_thread)
    assert bench.execute("start_paper_application", reviewed)["status"] == "STARTED"
    assert threads == (app._scheduler_thread, app._research_thread, app._source_thread)
    assert app._runtime.read_ledger() == before

    bench.execute("pause", {"command_key": "personal-review-later-pause"})
    paused = app._runtime.read_ledger()
    assert bench.execute("start_paper_application", reviewed)["status"] == "NOT_READY"
    assert app._runtime.read_ledger() == paused
    assert app._scheduler.status()["plan_state"] == "PAUSED"


def test_personal_reviewed_start_cold_recovers_workers_and_records_current_resume(
    original_personal_case, monkeypatch,
):
    from aq_next.paper_bootstrap import bootstrap_workbench_for, create_bootstrap_application
    from test_paper_start_application import _reviewed_start_payload

    _park_start_workers(monkeypatch)
    case = original_personal_case
    app = case.app
    bootstrap = case.bootstrap
    bootstrap.control_paper_application(command_key="personal-cold-base-pause", action="PAUSE")
    # Reproduce the old first break using the original two durable owners.
    previous = _reviewed_start_payload(bootstrap.read_current_account_identity())
    previous_resume = previous["command_key"] + ":resume"
    with app.intervention_scope("RESUME", {"command_key": previous_resume}):
        app._resume_personal_research(previous_resume)
    bootstrap.control_paper_application(command_key="personal-cold-intervening-pause", action="PAUSE")
    current = _reviewed_start_payload(bootstrap.read_current_account_identity(), nonce="ef" * 16)
    current_resume = current["command_key"] + ":resume"
    with app.intervention_scope("RESUME", {"command_key": current_resume}):
        app._resume_personal_research(current_resume)
    assert app._runtime.read_ledger()["new_enabled"] is True
    assert app.status()["scheduler_worker"]["enabled"] is False
    bootstrap.close()

    reopened = create_bootstrap_application(app.profile_dir, case.lease)
    bench = bootstrap_workbench_for(reopened)
    try:
        opened = bench.execute("open_paper_application", {"command_key": "personal-cold-open"})
        assert opened["scheduler"]["plan_state"] == "ACTIVE"
        assert opened["scheduler_worker"]["running"] is False
        ledger_without_workers = reopened.paper_application._runtime.read_ledger()
        stale = bench.execute("start_paper_application", previous)
        assert stale["steps"]["resume"]["error"] == "PAPER_OPERATOR_INTERVENTION_PENDING"
        unreviewed = bench.execute("start_paper_application", {"command_key": "personal-unreviewed-cold"})
        assert unreviewed["steps"]["resume"]["error"] == "PAPER_START_REVIEW_REQUIRED"
        assert reopened.paper_application._runtime.read_ledger() == ledger_without_workers
        assert reopened.paper_application.status()["scheduler_worker"]["running"] is False
        reviewed = _reviewed_start_payload(reopened.read_current_account_identity(), nonce="cd" * 16)
        result = bench.execute("start_paper_application", reviewed)
        assert result["status"] == "STARTED", result
        _assert_reviewed_workers_running(reopened.paper_application)
        runtime = reopened.paper_application._runtime
        receipt = runtime._ledger.command_receipt(reviewed["command_key"] + ":resume")
        assert receipt["status"] == "COMMITTED"

        bench.execute("pause", {"command_key": "personal-cold-later-pause"})
        paused = runtime.read_ledger()
        for old in (previous, current, reviewed):
            assert bench.execute("start_paper_application", old)["status"] == "NOT_READY"
            assert runtime.read_ledger() == paused
    finally:
        reopened.close()


def test_personal_reviewed_worker_failure_compensates_to_paused(original_personal_case, monkeypatch):
    from aq_next.paper_application import Thread
    from aq_next.paper_bootstrap import bootstrap_workbench_for
    from test_paper_start_application import _reviewed_start_payload

    case = original_personal_case
    app = case.app
    bench = bootstrap_workbench_for(case.bootstrap)
    bench.execute("pause", {"command_key": "personal-worker-failure-prepare"})
    reviewed = _reviewed_start_payload(case.bootstrap.read_current_account_identity())
    initial = app._runtime.read_ledger()
    start = Thread.start

    def fail_research_thread(thread):
        if thread.name == "aq-next-paper-research":
            raise RuntimeError("controlled personal worker start failure")
        return start(thread)

    monkeypatch.setattr(Thread, "start", fail_research_thread)
    failed = bench.execute("start_paper_application", reviewed)
    assert failed["status"] == "NOT_READY"
    assert failed["steps"]["resume"]["error"] == "PAPER_APPLICATION_WORKER_START_FAILED"
    state = app.status()
    ledger = state["runtime"]["ledger"]
    assert ledger["new_enabled"] is False and state["scheduler"]["plan_state"] == "PAUSED"
    assert state["scheduler_worker"]["enabled"] is False and state["scheduler_worker"]["running"] is False
    assert all(ledger[key] == initial[key] for key in ("cash", "orders", "lots"))
    assert bench.execute("start_paper_application", reviewed)["status"] == "NOT_READY"
