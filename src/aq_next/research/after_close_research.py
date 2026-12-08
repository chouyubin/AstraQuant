"""Read-only market and news inputs for the original account review archive."""
from datetime import date, datetime
import json

from aq_next.data.analysis_snapshot_acquisition import public_error_code
from aq_next.data.public_stock_news import PUBLIC_STOCK_NEWS_MAX_SYMBOLS
from aq_next.data.snapshot_model_input import LOCAL_MODEL_INPUT, REMOTE_MODEL_INPUT
from aq_next.data.snapshot_source_evidence import project_snapshot_model_input_evidence
from aq_next.market_terminal import MarketTerminalError, read_retained_tencent_daily
from aq_next.persistence.display_preferences import DisplayPreferences
from aq_next.persistence.ledger import SHANGHAI, canonical_instrument_identity
from aq_next.providers.budgeted import ModelLocation
from aq_next.research.account_review import AccountReviewError
from aq_next.research.limited_sources import collect_saved_analysis_sources


_BATCH_SIZE = 8
_DAILY_FIELDS = ("open", "high", "low", "close", "volume")
_LOCAL_CLOCK = "LOCAL_SYSTEM_CLOCK_UNVERIFIED"
_UNAVAILABLE_CLOCK_CODES = {
    "CLOCK_NOT_TRUSTED", "CLOCK_UNCERTAINTY_EXCEEDED", "PROBE_TIMEOUT",
    "PAPER_TRUSTED_CLOCK_NOT_READY", "PAPER_TRUSTED_CLOCK_STALE", "PAPER_TRUSTED_CLOCK_REFRESHING",
    "PAPER_TRUSTED_CLOCK_REALIGNING", "PAPER_TRUSTED_CLOCK_ROLLBACK",
}


def _collect_news(reader, symbols, review_date, today):
    """Keep provider outcomes and headline citations outside model input."""
    if not symbols:
        return {}
    days = (date.fromisoformat(today) - date.fromisoformat(review_date)).days + 1
    if reader is None or not 1 <= days <= 2:
        reason = "ACCOUNT_REVIEW_NEWS_SOURCE_UNAVAILABLE" if reader is None else "ACCOUNT_REVIEW_NEWS_WINDOW_CLOSED"
        return {symbol: {"status": "UNAVAILABLE", "reason": reason, "items": []} for symbol in symbols}
    try:
        observed = reader({"symbols": list(symbols), "days": days})
        if (observed.get("schema_id") != "AQN-PUBLIC-STOCK-NEWS/1"
                or observed.get("symbols") != list(symbols)
                or observed.get("model_input_authorized") is not False
                or observed.get("execution_authorized") is not False):
            raise AccountReviewError("ACCOUNT_REVIEW_NEWS_RESULT_INVALID")
        reports = {}
        for symbol in symbols:
            sources = [{key: row[key] for key in ("search_provider", "status", "reason_code")}
                       for row in observed["sources"] if row["symbol"] == symbol]
            instrument = canonical_instrument_identity(symbol)
            dated_items = [item for item in observed["items"] if (
                item["symbol"] == symbol and item["publication_date"] in {review_date, None}
            )]
            admitted = [item for item in dated_items if (
                item["instrument_id"] == instrument and item["relevance"] in {"ISSUER_CODE_MATCH", "TITLE_MATCH"}
            )]
            items = [{
                key: item[key] for key in (
                    "evidence_id", "kind", "title", "source_url", "source_host", "reported_publisher",
                    "publication_date", "publication_date_status", "relevance",
                )
            } | {"observed_at": item.get("observed_at"), "notice_receipt_ref": item.get("notice_receipt_ref")}
                for item in admitted[:5]]
            complete_statuses = {"OBSERVED", "EMPTY", "EMPTY_OBSERVATION"}
            statuses = {row["status"] for row in sources}
            if not statuses.intersection(complete_statuses | {"PARTIAL", "PARTIAL_OBSERVATION"}):
                status = "UNAVAILABLE"
            elif (statuses <= complete_statuses and len(dated_items) == len(admitted) <= 5
                  and all(item["publication_date"] is not None for item in items)):
                status = "AVAILABLE" if items else "NO_RESULTS"
            else:
                status = "PARTIAL"
            reports[symbol] = {
                "status": status, "coverage_status": "UNKNOWN", "items": items, "sources": sources,
                "observation_clock_basis": _LOCAL_CLOCK,
            }
        return reports
    except Exception as exc:
        reason = public_error_code(exc, "ACCOUNT_REVIEW_NEWS_FAILED")
        return {symbol: {"status": "UNAVAILABLE", "reason": reason, "items": []} for symbol in symbols}


def _retained_display_daily(symbol, review_date, lease):
    """Use the existing lease- and account-bound Tencent chart display contract."""
    retained = read_retained_tencent_daily(
        symbol, limit=20, profile_root=lease.profile_root, profile_lease=lease,
    )
    data = retained["data"]
    bar = retained["bars"][-1]
    received = datetime.fromisoformat(data["retrieved_at"])
    if (bar["time"] != review_date or received.tzinfo is None
            or received.astimezone(SHANGHAI).date().isoformat() != review_date):
        raise AccountReviewError("ACCOUNT_REVIEW_DAILY_SAME_DAY_CAPTURE_UNAVAILABLE")
    if (data["price_basis"] != "RAW" or data["display_only"] is not True
            or data["model_input_authorized"] is not False):
        raise AccountReviewError("ACCOUNT_REVIEW_DAILY_DISPLAY_SCOPE_UNVERIFIED")
    return {
        "status": "PARTIAL", "model_input_authorized": False,
        "fields": {name: {
            "value": str(bar[name]), "unit": "SHARE" if name == "volume" else "CNY_PER_SHARE",
            "trade_date": review_date, "price_basis": "RAW",
        } for name in _DAILY_FIELDS if bar[name] is not None},
        "snapshot_content_hash": data["snapshot_content_hash"],
        "source_provider": data["provider_id"], "source_upstream": data["upstream"],
        "source_received_at": data["retrieved_at"], "source_clock_basis": data["clock_basis"],
    }


def _saved_model_capture(context, instrument, value, fields, review_date):
    """Read receipt times from the original response and original per-snapshot cutoff."""
    ref = value["snapshot_content_hash"]
    cutoff = context["snapshot_cutoffs"][ref]
    snapshot = context["snapshot_store"].load_imported_snapshot(ref, knowledge_cutoff=cutoff)
    captures = {}
    for name, record in fields.items():
        selection = project_snapshot_model_input_evidence(
            snapshot, instrument_id=instrument, domain="MARKET", field=name, price_basis="RAW",
            records_json=json.dumps([record]), knowledge_cutoff=cutoff,
        )["records"][0]
        capture = selection["capture"]
        received = datetime.fromisoformat(capture["acquired_at_end"])
        if received.astimezone(SHANGHAI).date().isoformat() != review_date:
            raise AccountReviewError("ACCOUNT_REVIEW_DAILY_SAME_DAY_CAPTURE_UNAVAILABLE")
        captures[name] = {
            "source_provider": capture["provider_id"], "source_upstream": capture["upstream"],
            "source_received_at": capture["acquired_at_end"], "source_clock_basis": capture["clock_basis"],
        }
    return captures


def collect_after_close_research(application, review_date, *, model_client=None, news_reader=None,
                                 observation_at=None, retained_only=False):
    """Keep public news independent of the clock and model-input rights."""
    spec = application.spec
    if review_date not in spec.calendar_days:
        raise AccountReviewError("ACCOUNT_REVIEW_TRADING_DAY_UNAVAILABLE")
    lease = application._profile_lease
    runtime = application._runtime
    resources = application._runtime_qualification_resources
    preferences = DisplayPreferences(lease).read()
    watchlist = preferences.get("chart_watchlist", ())
    configured = tuple(symbol for symbol in spec.symbols if symbol not in spec.exclude_symbols)
    eligible = tuple(symbol for symbol in watchlist if symbol not in spec.exclude_symbols) if watchlist else configured
    selected = eligible[:PUBLIC_STOCK_NEWS_MAX_SYMBOLS]
    omitted = len(eligible) - len(selected)
    instruments = tuple(canonical_instrument_identity(symbol) for symbol in selected)
    uses = (REMOTE_MODEL_INPUT if getattr(model_client, "model_location", None) is ModelLocation.REMOTE
            else LOCAL_MODEL_INPUT,)

    def current():
        lease.assert_owner()
        if application._close_admission is not None:
            application._close_admission.recheck_current_scope()
        runtime._assert_emergency_stop_clear()
        if (application._closed or application._closing or application._close_research_quiesced
                or application._runtime is not runtime or application._profile_lease is not lease
                or application._runtime_qualification_resources is not resources
                or application.spec.account_configuration_digest != spec.account_configuration_digest
                or application.spec.account_id != spec.account_id):
            raise AccountReviewError("ACCOUNT_REVIEW_RESEARCH_OWNER_CHANGED")

    def trusted_now():
        lower, _upper = application._research_observation_clock().validated(spec.schedule.max_clock_uncertainty_seconds)
        local = lower.astimezone(SHANGHAI)
        if local.date().isoformat() < review_date or (local.date().isoformat() == review_date and local.hour < 16):
            raise AccountReviewError("ACCOUNT_REVIEW_CLOSE_NOT_REACHED")
        return lower

    def read_market(cutoff, context, *, retained_only=False):
        current()
        registry = resources.snapshot_model_input_registry
        rows = {}
        checks = []
        for offset in range(0, len(instruments), _BATCH_SIZE):
            result = collect_saved_analysis_sources(
                application=application, profile_lease=lease, registry=registry,
                snapshot_store=context["snapshot_store"], snapshot_hashes=context["snapshot_hashes"],
                snapshot_ids=context["snapshot_ids"], snapshot_cutoffs=context["snapshot_cutoffs"],
                account_id=spec.account_id, configuration_digest=spec.account_configuration_digest,
                instrument_ids=instruments[offset:offset + _BATCH_SIZE], knowledge_cutoff=cutoff,
                required_uses=uses,
                assert_current=current, market_only=True,
            )
            admitted = []
            for entry in result["entries"]:
                if entry["status"] != "AVAILABLE":
                    rows[entry["instrument_id"]] = {"status": entry["status"], "reasons": entry["limitations"]}
                    continue
                value = entry["value"]
                fields = {
                    field["field"]: matches[-1]
                    for field in value["fields"] if field["field"] in _DAILY_FIELDS
                    if (matches := [row for row in field["records"] if row.get("trade_date") == review_date])
                }
                status = "AVAILABLE" if len(fields) == len(_DAILY_FIELDS) else "PARTIAL" if fields else "UNAVAILABLE"
                row = {"status": status}
                if fields and retained_only:
                    try:
                        captures = _saved_model_capture(context, entry["instrument_id"], value, fields, review_date)
                    except Exception as exc:
                        rows[entry["instrument_id"]] = {
                            "status": "UNAVAILABLE",
                            "reasons": [public_error_code(exc, "ACCOUNT_REVIEW_DAILY_CAPTURE_UNVERIFIED")],
                        }
                        continue
                    row.update(status="PARTIAL", model_input_authorized=True)
                    fields = {name: {**record, **captures[name]} for name, record in fields.items()}
                if fields:
                    admitted.append(entry)
                    row.update(fields=fields, snapshot_id=value["snapshot_id"],
                               snapshot_content_hash=value["snapshot_content_hash"])
                if status != "AVAILABLE":
                    row["reasons"] = ["ACCOUNT_REVIEW_DAILY_FIELDS_UNAVAILABLE"]
                rows[entry["instrument_id"]] = row
            if admitted:
                checks.append((result["assert_model_input_current"], tuple(admitted)))
        return rows, checks

    current()
    observed_at = (observation_at or datetime.now(SHANGHAI)).astimezone(SHANGHAI)
    news = {} if retained_only else _collect_news(news_reader, selected, review_date, observed_at.date().isoformat())
    current()
    market_reason = "ACCOUNT_REVIEW_DAILY_SOURCE_UNAVAILABLE"
    rows, checks = {}, []
    clock_reason = None
    cutoff = None
    try:
        cutoff = trusted_now()
    except Exception as exc:
        market_reason = public_error_code(exc, market_reason)
        if market_reason in _UNAVAILABLE_CLOCK_CODES:
            clock_reason = market_reason

    waiting_for_close = clock_reason is not None and (
        observed_at.date().isoformat() < review_date
        or (observed_at.date().isoformat() == review_date and observed_at.hour < 16)
    )
    if waiting_for_close:
        market_reason = "ACCOUNT_REVIEW_CLOSE_NOT_REACHED"
    local_model = (clock_reason is not None and not waiting_for_close
                   and getattr(model_client, "model_location", None) is ModelLocation.LOCAL)
    if (retained_only and cutoff is not None) or (clock_reason is not None and not waiting_for_close):
        # The only selection bound is the original receipt, never this run's
        # local wall clock. A later backfill cannot supply a prior review.
        if (local_model or (retained_only and cutoff is not None and model_client is not None)) and resources is not None:
            try:
                context = application._limited_analysis_snapshot_context(resources)
                same_day = tuple(ref for ref in context["snapshot_hashes"] if
                                 ref in context["snapshot_cutoffs"] and
                                 context["snapshot_cutoffs"][ref].astimezone(SHANGHAI).date().isoformat() == review_date
                                 and (cutoff is None or context["snapshot_cutoffs"][ref] <= cutoff))
                if same_day:
                    context = {
                        **context, "snapshot_hashes": same_day,
                        "snapshot_ids": {ref: context["snapshot_ids"][ref] for ref in same_day},
                        "snapshot_cutoffs": {ref: context["snapshot_cutoffs"][ref] for ref in same_day},
                    }
                    rows, checks = read_market(
                        max(context["snapshot_cutoffs"].values()), context, retained_only=True,
                    )
                else:
                    market_reason = "ACCOUNT_REVIEW_DAILY_SAME_DAY_CAPTURE_UNAVAILABLE"
            except Exception as exc:
                market_reason = public_error_code(exc, "ACCOUNT_REVIEW_DAILY_CAPTURE_UNVERIFIED")
        for symbol, instrument in zip(selected, instruments):
            if rows.get(instrument, {}).get("fields"):
                continue
            current()
            try:
                display = _retained_display_daily(symbol, review_date, lease)
            except (AccountReviewError, MarketTerminalError) as exc:
                row = rows.setdefault(instrument, {"status": "UNAVAILABLE", "reasons": [market_reason]})
                if exc.code not in row["reasons"]:
                    row["reasons"].append(exc.code)
            else:
                reasons = rows.get(instrument, {}).get("reasons", [market_reason])
                rows[instrument] = {**display, "reasons": reasons}
    elif cutoff is not None:
        try:
            today = cutoff.astimezone(SHANGHAI).date().isoformat()
            if resources is not None:
                rows, checks = read_market(cutoff, application._limited_analysis_snapshot_context(resources))
            # The original owner decides if a current-day refresh and each
            # source use are allowed for the actual account scope.
            if (resources is not None and review_date == today
                    and configured and len(configured) <= _BATCH_SIZE and set(configured).issubset(selected)
                    and any(rows.get(canonical_instrument_identity(s), {}).get("status") != "AVAILABLE"
                            for s in configured)):
                acquisition = application.research_observation_only(
                    command_key="after-close-review-" + review_date, _collect_market_only=True,
                )
                if acquisition["state"] == "DATA_REFRESHED":
                    rows, checks = read_market(trusted_now(), application._limited_analysis_snapshot_context(resources))
                else:
                    market_reason = acquisition.get("reason_code") or market_reason
        except Exception as exc:
            market_reason = public_error_code(exc, market_reason)
            rows, checks = {}, []

    current()
    reports = [{
        "symbol": symbol,
        "daily": rows.get(instrument, {"status": "UNAVAILABLE", "reasons": [market_reason]}),
        "news": news.get(symbol, {
            "status": "UNAVAILABLE",
            "reason": "ACCOUNT_RESEARCH_RETAINED_ONLY" if retained_only else "ACCOUNT_REVIEW_NEWS_SCOPE_LIMIT",
            "items": [],
        }),
    } for symbol, instrument in zip(selected, instruments)]
    current()
    complete = clock_reason is None and bool(reports) and not omitted and all(
        row["daily"]["status"] == "AVAILABLE" and row["news"]["status"] in {"AVAILABLE", "NO_RESULTS"}
        for row in reports
    )
    section = {
        "date": review_date, "status": "COMPLETE" if complete else "PARTIAL",
        "scope": "WATCHLIST" if watchlist else "ACCOUNT_SCOPE", "symbols": reports,
        "omitted_symbol_count": omitted, "omitted_news_symbol_count": omitted,
        "execution_authority": False,
        "research_only": True,
        "market_input_day": review_date if any(row["daily"].get("fields") for row in reports) else None,
        "daily_finality": "UNVERIFIED",
        "point_in_time_qualified": False,
        "clock_basis": "TRUSTED_CLOCK" if cutoff is not None else "UNKNOWN",
        "clock_trust": "VERIFIED" if cutoff is not None else "UNVERIFIED",
    }
    if omitted:
        section["omitted_news_reason"] = "ACCOUNT_REVIEW_NEWS_SCOPE_LIMIT"

    if clock_reason is not None:
        section.update(reason=market_reason if waiting_for_close else clock_reason,
                       clock_basis=_LOCAL_CLOCK, observation_clock_basis=_LOCAL_CLOCK,
                       clock_trust="UNVERIFIED", clock_fallback_reason=clock_reason,
                       observed_at=observed_at.isoformat(), daily_finality="UNVERIFIED",
                       point_in_time_qualified=False)
    if not checks:
        if retained_only or local_model:
            section["model_blocker"] = (
                "ACCOUNT_REVIEW_CLOSE_NOT_REACHED" if waiting_for_close or market_reason == "ACCOUNT_REVIEW_CLOSE_NOT_REACHED"
                else "ACCOUNT_RESEARCH_LOCAL_MODEL_REQUIRED" if clock_reason and not local_model and model_client is not None
                else "MODEL_CAPABILITY_NOT_READY" if model_client is None
                else "ACCOUNT_RESEARCH_MODEL_INPUT_NOT_QUALIFIED"
            )
        section.setdefault("reason", next(
            (row["reasons"][0] for row in rows.values() if row.get("reasons")), market_reason,
        ))
        return section, None

    def guard():
        if retained_only:
            from aq_next.paper_runtime_resources import retained_research_clock_reading

            with retained_research_clock_reading(runtime._ledger.clock):
                validate_dispatch()
        else:
            validate_dispatch()

    def validate_dispatch():
        current()
        if clock_reason is None:
            trusted_now()
        elif (application._config7_advisory_model_client(allow_qualified=True) is not model_client
              or model_client.model_location is not ModelLocation.LOCAL):
            raise AccountReviewError("ACCOUNT_REVIEW_MODEL_ROUTE_CHANGED")
        for check, entries in checks:
            check(tuple(row["evidence_ref"] for row in entries), entries=entries)
        current()

    return section, guard


def read_retained_close_research(application, review_date, *, model_client, observation_at):
    from aq_next.paper_runtime_resources import retained_research_clock_reading

    with retained_research_clock_reading(application._runtime._ledger.clock):
        return collect_after_close_research(
            application, review_date, model_client=model_client,
            observation_at=observation_at, retained_only=True,
        )
