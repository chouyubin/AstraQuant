"""Paused CONFIG/7 research using the account's daily Data owner and local MODEL grant."""
from datetime import datetime
from hashlib import sha256

from aq_next.data.analysis_snapshot_acquisition import public_error_code
from aq_next.data.equity_disclosures import EquityDisclosureProviderRegistry, REQUIRED_LOCAL_USES
from aq_next.data.paper_market_data import canonical_instrument_identity
from aq_next.market_terminal import MarketTerminalError
from aq_next.persistence.ledger import SHANGHAI, canonical
from aq_next.research.account_review import AccountReviewError
from aq_next.research.after_close_research import _LOCAL_CLOCK, _UNAVAILABLE_CLOCK_CODES, _retained_display_daily
from aq_next.research.limited_analysis import (
    MARKET_ONLY_SOURCE_SCHEMA, MARKET_ONLY_STRATEGY, SOURCE_SCHEMA, run_limited_analysis,
)
from aq_next.research.limited_sources import collect_saved_analysis_sources


def observe_daily_account(app, command_key, instrument_id=None, *,
                          refresh_only=False, collect_only=False, market_only=False):
    from aq_next.paper_application import PaperApplicationError

    spec, lease, resources = app._spec, app._profile_lease, app._runtime_qualification_resources
    runtime, scheduler, gate = app._runtime, app._scheduler, app._intervention_gate
    scope = tuple(canonical_instrument_identity(s) for s in spec.symbols)
    excluded = {canonical_instrument_identity(s) for s in spec.exclude_symbols}
    symbols = tuple(s for s in scope if s not in excluded)
    if instrument_id is not None:
        selected = canonical_instrument_identity(instrument_id)
        if selected not in symbols:
            raise PaperApplicationError("DAILY_OBSERVATION_OUTSIDE_ACCOUNT_POOL")
        symbols = (selected,)
    if not 1 <= len(symbols) <= 8 or len(set(symbols)) != len(symbols):
        raise PaperApplicationError("DAILY_OBSERVATION_SCOPE_INVALID")
    epoch = gate.observation_epoch()
    paused_only = collect_only or market_only
    paused_states = {"PAUSED"} if paused_only else {"PAUSED", "STOPPED"}
    market_strategy = ({"strategy_version": MARKET_ONLY_STRATEGY, "announcement_policy": "NOT_CONSUMED",
                        "announcement_influence": False} if market_only else {})
    ledger = None

    def current():
        lease.assert_owner()
        runtime._assert_emergency_stop_clear()
        if (type(epoch) is not int or not gate.observation_is_current(epoch)
                or app._closed or app._closing or app._auto_tick or app._spec is not spec
                or app._runtime is not runtime or app._scheduler is not scheduler
                or app._profile_lease is not lease or app._intervention_gate is not gate
                or app._runtime_qualification_resources is not resources
                or scheduler.status().get("plan_state") not in paused_states):
            raise PaperApplicationError("DAILY_OBSERVATION_REQUIRES_SAME_PAUSED_ACCOUNT")
        if paused_only and ledger is not None and runtime._ledger.snapshot()["version"] != ledger["version"]:
            raise PaperApplicationError("DAILY_OBSERVATION_ACCOUNT_CHANGED")

    def missing(reason):
        return {"schema": "AQN-DAILY-RESEARCH-OBSERVATION/1", "account_id": spec.account_id,
                "configuration_digest": spec.account_configuration_digest, "symbols": list(symbols),
                "state": "NOT_READY", "reason_code": reason, "role_views": [],
                "trade_eligible": False, "orders_created": 0, **market_strategy}

    current()
    ledger = runtime._ledger.snapshot()
    if ledger.get("account_id") != spec.account_id:
        raise PaperApplicationError("DAILY_OBSERVATION_ACCOUNT_MISMATCH")
    if not (refresh_only or collect_only or market_only) and spec.model_provider_id != "llama-cpp":
        return missing("DAILY_OBSERVATION_VERIFIED_LOCAL_MODEL_REQUIRED")
    try:
        reading = app._research_observation_clock()
        reading.validated(spec.schedule.max_clock_uncertainty_seconds)
    except Exception as exc:
        code = public_error_code(exc, "DAILY_OBSERVATION_CLOCK_UNAVAILABLE")
        if code not in _UNAVAILABLE_CLOCK_CODES:
            raise
        report = {**missing(code), "clock_basis": _LOCAL_CLOCK, "clock_trust": "UNVERIFIED",
                  "clock_fallback_reason": code, "model_input_authorized": False,
                  "execution_authority": False, "point_in_time_qualified": False}
        if not market_only or collect_only or refresh_only:
            return report

        local = datetime.now(SHANGHAI)
        today = local.date().isoformat()
        market_day = max(
            (day for day in spec.calendar_days if day < today or (day == today and local.hour >= 16)),
            default=None,
        )
        if market_day is None:
            return {**report, "reason_code": "DAILY_OBSERVATION_RETAINED_TRADING_DAY_UNAVAILABLE"}
        references, gaps = [], []
        for instrument in symbols:
            current()
            _, exchange, stock = instrument.split(".")
            try:
                value = _retained_display_daily(f"{stock}.{exchange}", market_day, lease)
            except (AccountReviewError, MarketTerminalError) as missing_source:
                gaps.append({"instrument_id": instrument, "reason_code": missing_source.code})
            else:
                references.append({"instrument_id": instrument, **value})
        current()
        report.update(source_gaps=gaps, observed_at=local.isoformat(), daily_finality="UNVERIFIED")
        if references:
            report.update(state="PARTIAL", reason_code=_LOCAL_CLOCK, market_input_day=market_day,
                          archived_market_snapshot={"required_market_input_day": market_day, "rows": references})
        else:
            report.update(reason_code="DAILY_OBSERVATION_RETAINED_INPUT_UNAVAILABLE",
                          required_market_input_day=market_day)
        return report
    if resources is None:
        return missing("PAPER_RUNTIME_RESOURCES_REQUIRED")
    factories = resources.analysis_provider_factories
    if len(factories) != 1 or factories[0].provider_id != spec.data_binding_id:
        return missing("DAILY_OBSERVATION_CONFIGURED_PROVIDER_UNAVAILABLE")
    source = factories[0]
    source.assert_current()
    capture_args = dict(
        application=app, profile_lease=lease, instrument_ids=symbols,
        request_id="observation-" + sha256(command_key.encode()).hexdigest(),
        assert_current=current, assert_wait_current=current,
    )
    if paused_only:
        capture_args["publication_context"] = lambda: gate.observation_commit_context(epoch)
    if market_only:
        reason = resources.prepare_paused_market_only_sources(
            application=app, profile_lease=lease, assert_current=current,
        )
        if reason is not None:
            return missing(reason)
        capture = resources.refresh_daily_snapshot(**capture_args, align_personal_news=False)
    else:
        capture = resources.refresh_analysis_snapshot(
            **capture_args, **({"research_only": True} if refresh_only else {}),
        )
    if capture.get("status") != "SAVED":
        report = missing(capture.get("reason_code") or "DAILY_OBSERVATION_SOURCE_NOT_READY")
        if market_only and "archived_market_snapshot" in capture:
            report["archived_market_snapshot"] = capture["archived_market_snapshot"]
        return report
    current()
    cutoff = datetime.fromisoformat(capture["knowledge_cutoff"])
    now = app._config7_team_recovery_clock()
    if cutoff.tzinfo is None or cutoff > now.lower:
        return missing("DAILY_OBSERVATION_SOURCE_CUTOFF_UNVERIFIED")
    snapshot_hash = capture["snapshot_content_hash"]
    if refresh_only or collect_only:
        source.assert_current()
        current()
        if runtime._ledger.snapshot() != ledger:
            raise PaperApplicationError("DAILY_OBSERVATION_ACCOUNT_CHANGED")
        return {**missing(None), "state": "DATA_REFRESHED", "snapshot_id": capture["snapshot_id"],
                "snapshot_content_hash": snapshot_hash, "knowledge_cutoff": cutoff.isoformat(),
                "market_input_day": capture["market_input_day"], "model_input_authorized": False,
                "limitations": (
                    ["DAILY_LISTING_NOT_COLLECTED", "DAILY_FINANCIAL_NOT_COLLECTED"]
                    if refresh_only else capture["limitations"]
                )}
    collection = collect_saved_analysis_sources(
        application=app, profile_lease=lease, registry=resources.snapshot_model_input_registry,
        snapshot_store=resources.snapshot_store, snapshot_hashes=(snapshot_hash,),
        snapshot_ids={snapshot_hash: capture["snapshot_id"]}, snapshot_cutoffs={snapshot_hash: cutoff},
        account_id=spec.account_id, configuration_digest=spec.account_configuration_digest,
        instrument_ids=symbols, knowledge_cutoff=cutoff, required_uses=("LOCAL_MODEL_INPUT",),
        assert_current=current, **({"market_only": True} if market_only else {}),
    )
    entries = list(collection["entries"])
    admitted = tuple(row for row in entries if row["status"] == "AVAILABLE")
    if not admitted:
        report = missing("DAILY_OBSERVATION_MODEL_INPUT_NOT_QUALIFIED")
        report["source_summary"] = collection["source_summary"]
        return report

    def entry(kind, value, symbol=None, gap=None):
        row = {"instrument_id": symbol, "kind": kind, "status": "AVAILABLE" if value is not None else "NOT_QUALIFIED",
               "value": value, "model_input_authorized": value is not None, "limitations": [gap] if gap else []}
        row["evidence_ref"] = "analysis-source:" + sha256(canonical(row).encode()).hexdigest()
        entries.append(row)

    entry("ACCOUNT_SUMMARY", {"version": ledger["version"], "cash": ledger["cash"]})
    factory = resources.research_team_runner_factory
    registry = None if market_only else getattr(factory, "disclosure_registry", None)
    coverages = []
    for symbol in (() if market_only else symbols):
        if type(registry) is not EquityDisclosureProviderRegistry or not factory._clock_ready():
            entry("NEWS_ANNOUNCEMENT", None, symbol, "NEWS_SOURCE_OR_CLOCK_NOT_READY")
            continue
        result = registry.resolve_coverage_result(symbol, cutoff.isoformat(), source_clock=factory._clock,
                                                  required_uses=REQUIRED_LOCAL_USES)
        if result.coverage is None or result.status not in {"PRESENT", "NO_EVENT"}:
            entry("NEWS_ANNOUNCEMENT", None, symbol, result.error_code or result.status)
            continue
        coverages.append((symbol, result.coverage.as_dict()))
        entry("NEWS_ANNOUNCEMENT", result.as_dict(), symbol)

    def guard():
        current()
        if resources.analysis_provider_factories is not factories:
            raise PaperApplicationError("DAILY_OBSERVATION_SOURCE_CHANGED")
        source.assert_current()
        app._config7_team_recovery_clock()
        if runtime._ledger.snapshot()["version"] != ledger["version"]:
            raise PaperApplicationError("DAILY_OBSERVATION_ACCOUNT_CHANGED")
        collection["assert_model_input_current"](tuple(r["evidence_ref"] for r in admitted), entries=admitted)
        for symbol, coverage in coverages:
            registry.validate_coverage(coverage, instrument_id=symbol, knowledge_cutoff=cutoff.isoformat(),
                                       required_uses=REQUIRED_LOCAL_USES)

    guard()
    with resources.analysis_only_dispatcher(application=app, profile_lease=lease, daily_instruments=symbols) as dispatcher:
        report = run_limited_analysis(
            dispatcher=dispatcher, record_store=factory.record_store, profile_lease=lease,
            account_id=spec.account_id, configuration_digest=spec.account_configuration_digest,
            source_bundle={"schema_id": MARKET_ONLY_SOURCE_SCHEMA if market_only else SOURCE_SCHEMA,
                           "account_id": spec.account_id,
                           "configuration_digest": spec.account_configuration_digest,
                           "knowledge_cutoff": cutoff.isoformat(), "entries": entries,
                           "limitations": ["NOT_EXECUTION_QUALIFIED"]},
            source_summary=collection["source_summary"], assert_current=guard,
        )
        guard()
    return {**report, "schema": "AQN-DAILY-RESEARCH-OBSERVATION/1", "account_id": spec.account_id,
            "configuration_digest": spec.account_configuration_digest, "symbols": list(symbols),
            "snapshot_id": capture["snapshot_id"], "knowledge_cutoff": cutoff.isoformat(),
            **({"snapshot_content_hash": snapshot_hash, "market_input_day": capture["market_input_day"],
                "market_acquired": capture["acquired"]} if market_only else {})}
