"""Repeatable UAT: automatic BUY / ADD / close on real free data, multi-day.

Why this exists.  `scripts/run_paper_real_uat.py` refuses every normal call:
`main()` returns 2 as soon as `--advance-trading-days` appears, and that flag is
`required=True` in `parse_args`.  Without a driver there is no way to replay a
session, so nobody can re-check the automatic path after a change.

What it proves.  Replaying one session is not enough: a position opened on day N
is only visible to the team as POSITION_STATE on day N+1, so ADD (and any
REDUCE/EXIT) is unreachable in a single day.  This driver keeps advancing the
session, records per day what the team decided and what the ledger did, and then
prints a capability matrix.  It additionally exercises the operator close path
(`manual_order/preview` -> `manual_order/confirm`, operation CLOSE_AVAILABLE),
because the team does not sell on its own even when the position is sellable.

How it runs.  Ordinary product HTTP (`/api/workbench/*`) against the product's
own bootstrap application and resource factory; only the Paper clock is supplied
by the driver.  Nothing under `src/` is patched.

Environment:
  REPRO_ROOT        fresh data directory (must not contain a previous profile)
  REPRO_START_DAY   first session to replay, default TRADING_DAYS[0]
  REPRO_DAYS        how many sessions, default 3
  REPRO_SYMBOLS     comma separated, default "000001.SZ,000002.SZ"
  REPRO_MAX_LOTS    risk envelope max_position_lots, default 5
  REPRO_CLOSE_DAY   "*" or comma separated sessions to close on
  REPRO_POLL        status poll interval seconds, default 6

Replay dates must fall inside the window the free provider still serves (about
the last ten sessions).  A date outside it yields no rows in the provider's own
minute history, and every order for that date is refused with
`PAPER_QUOTE_NOT_READY` -- that is a data-window fact, not a policy failure.
"""
from __future__ import annotations

import json
import os
import sys
import threading
import time
from datetime import datetime, timedelta, timezone
from http.server import ThreadingHTTPServer
from pathlib import Path
from threading import Thread
from urllib.error import HTTPError
from urllib.request import Request, urlopen

SRC = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(SRC / "src"))
ROOT = Path(os.environ.get("REPRO_ROOT") or (SRC / "work" / "autotrade-data"))
os.environ["AQ_NEXT_DATA_DIR"] = str(ROOT)

from aq_next.paper_bootstrap import create_bootstrap_application  # noqa: E402
from aq_next.paper_runtime_resources import build_product_runtime_resources  # noqa: E402
from aq_next.persistence.ledger import ClockReading  # noqa: E402
from aq_next.persistence.profile_lease import ProfileLease  # noqa: E402
from aq_next.providers.settings import LLMSettingsStore  # noqa: E402
from aq_next.web import handler_for_bootstrap  # noqa: E402

SHANGHAI = timezone(timedelta(hours=8), "Asia/Shanghai")
MODEL = "qwen3.6-35b-a3b-local"
PROFILE_NAME = "profile-00000000000000000000000000000040"
SYMBOLS = [
    item.strip()
    for item in (os.environ.get("REPRO_SYMBOLS") or "000001.SZ,000002.SZ").split(",")
    if item.strip()
]
# Only sessions that already happened can be quoted.  price_for() reads the
# replayed date out of the observed provider's own minute history, and Sina
# serves a rolling window of roughly the last ten sessions.  A replay date
# ahead of the wall clock (or older than that window) has no rows at all, and
# every order for it is refused with PAPER_QUOTE_NOT_READY -- that is what
# blocked day 2026-11-20 in at12/at13, not a policy problem.
TRADING_DAYS = [
    "2026-11-09", "2026-11-10", "2026-11-11", "2026-11-12", "2026-11-13",
    "2026-11-16", "2026-11-17", "2026-11-18", "2026-11-19",
]
# A fill needs a later session to become T+1 sellable.  When the declared
# calendar stops on the last replay day the ledger refuses the opening order
# outright with SETTLEMENT_CALENDAR_MISSING (persistence/ledger.py:11817-11820
# and :12877-12880), so the manifest declares a few sessions beyond the window
# the driver actually replays.  Those tail days are never polled.
CALENDAR_TAIL = ["2026-11-20", "2026-11-23", "2026-11-24", "2026-11-25"]
OPENING_ACTIONS = {"BUY", "ADD"}
CLOSING_ACTIONS = {"REDUCE", "EXIT", "SELL"}


class ControlledPaperClock:
    def __init__(self, research_at: datetime, fill_at: datetime) -> None:
        self.current = research_at
        self._fill_at = fill_at
        self._advanced = False
        self.advance_calls = 0

    def __call__(self) -> ClockReading:
        return ClockReading(self.current, self.current, "UAT_CONTROLLED_PAPER_TIME")

    def research(self) -> datetime:
        return self.current

    def set_session(self, research_at: datetime, fill_at: datetime) -> None:
        if research_at.tzinfo is None or fill_at.tzinfo is None or fill_at < research_at:
            raise ValueError("REPRO_CLOCK_SESSION_INVALID")
        self.current = research_at
        self._fill_at = fill_at
        self._advanced = False

    def advance_for_fill(self) -> None:
        self.advance_calls += 1
        if not self._advanced:
            self.current = self._fill_at
            self._advanced = True


def dump_threads(day, polls):
    print("THREADS", day, polls, flush=True)
    frames = sys._current_frames()
    for thread in threading.enumerate():
        frame = frames.get(thread.ident)
        stack = []
        while frame is not None and len(stack) < 12:
            stack.append(
                f"{Path(frame.f_code.co_filename).name}:{frame.f_lineno} in {frame.f_code.co_name}"
            )
            frame = frame.f_back
        print("  THREAD", thread.name, thread.ident, "|", " <- ".join(stack), flush=True)


def resource_factory(clock: ControlledPaperClock):
    def factory(profile: Path, configuration, *, profile_lease: ProfileLease, **_kwargs):
        resources = build_product_runtime_resources(
            profile,
            configuration,
            profile_lease=profile_lease,
            clock_override=clock,
            trusted_clock_ready_override=True,
        )
        market = getattr(resources.snapshot_resolver, "__self__", None)
        if market is None:
            resources.close()
            raise RuntimeError("REPRO_NO_MARKET_OWNER")
        original_resolve = getattr(market, "resolve_order", None)
        original_resolve_partial = getattr(market, "resolve_partial_order", None)

        if callable(original_resolve):
            def resolve_order(order):
                clock.advance_for_fill()
                return original_resolve(order)

            market.resolve_order = resolve_order
        if callable(original_resolve_partial):
            def resolve_partial_order(ledger_snapshot, order_id):
                clock.advance_for_fill()
                return original_resolve_partial(ledger_snapshot, order_id)

            market.resolve_partial_order = resolve_partial_order
        return resources

    return factory


def replay_days() -> list[str]:
    """Sessions the manifest should schedule, honouring REPRO_START_DAY."""
    start_day = os.environ.get("REPRO_START_DAY")
    return [day for day in TRADING_DAYS if not start_day or day >= start_day]


def manifest_days() -> list[str]:
    """Replay window plus the settlement tail the ledger needs for T+1."""
    window = replay_days()
    return window + [day for day in CALENDAR_TAIL if day > window[-1]]


def minimal_configuration() -> dict:
    # The policy builder pins one board lot per instrument when the operator
    # omits the risk envelope.  A second opening order on the same instrument
    # then has rule.max_position - quantity == 0 and is refused with
    # NO_AFFORDABLE_QUANTITY, so accumulation (ADD) is structurally impossible.
    # Carrying an explicit envelope is what makes 追仓 reachable at all.
    return {
        "symbols": list(SYMBOLS),
        "max_position_lots": int(os.environ.get("REPRO_MAX_LOTS") or 5),
        "max_cash_fraction": os.environ.get("REPRO_MAX_CASH_FRACTION") or "0.20",
        "strategy_version": "paper-default@1",
        "model_name": MODEL,
        "model_provider_id": "USER_CONFIGURED_OPENAI_COMPATIBLE",
        "data_binding_id": "PAPER-DEFAULT-DATA",
        "trading_days": manifest_days(),
        "schedule": {
            "schedule_id": "R40-SCHEDULE",
            "version": 1,
            "calendar_id": "CN-EXCHANGE-SSE",
            "run_times": ["14:00:00"],
            "window_start": "09:30:00",
            "window_end": "15:00:00",
            "freeze_time": "15:00:00",
            "max_lateness_seconds": 60,
            "max_clock_uncertainty_seconds": 1,
        },
    }


def ledger_projection(state: dict) -> dict:
    ledger = ((state or {}).get("runtime") or {}).get("ledger") or {}
    return {name: ledger.get(name) for name in (
        "account_id", "cash", "available_cash", "realized_pnl", "version",
        "orders", "lots", "initial_cash", "origin", "hard_lock", "timing_pending",
    )}


def main() -> int:
    profile = ROOT / "profiles" / PROFILE_NAME
    evidence: dict = {
        "driver": "scripts/run_paper_autotrade_uat.py",
        "profile": str(profile),
        "clock_origin": "UAT_CONTROLLED_PAPER_TIME",
        "mode": "CONTINUOUS_MULTI_DAY",
        "steps": {},
    }
    if (profile / "paper.sqlite3").exists() and (profile / "paper.sqlite3").stat().st_size:
        evidence["status"] = "PROFILE_NOT_FRESH"
        print(json.dumps(evidence, ensure_ascii=False, indent=2))
        return 1
    profile.mkdir(parents=True, exist_ok=True)
    first_day = replay_days()[0]
    clock = ControlledPaperClock(
        datetime.fromisoformat(first_day + "T14:00:05+08:00"),
        datetime.fromisoformat(first_day + "T14:30:05+08:00"),
    )
    lease = ProfileLease.acquire(profile)
    application = None
    server = None
    thread = None
    codes: dict = {}
    timeout_seconds = float(os.environ.get("REPRO_TIMEOUT") or 7200.0)
    poll_seconds = float(os.environ.get("REPRO_POLL") or 6.0)

    def remember(name, func):
        try:
            value = func()
            codes[name] = "OK"
            return value
        except Exception as exc:  # noqa: BLE001
            codes[name] = {"type": type(exc).__name__, "code": getattr(exc, "code", None),
                           "message": str(exc)[:400]}
            evidence["steps"][name] = codes[name]
            raise

    try:
        with lease.operation():
            LLMSettingsStore(profile, profile_lease=lease).save({
                "provider_type": "openai-compatible",
                "base_url": "http://127.0.0.1:18998/v1",
                "quick_model": MODEL,
                "deep_model": MODEL,
                "timeout": 180.0,
                "max_retries": 1,
                "protocol": "openai-chat-completions",
                "deployment": "USER_CONFIGURED_LOCAL",
                "max_output_tokens": 1024,
                "max_input_bytes": 64000,
                "display_name": "Local Qwen",
                "enabled": True,
            })
        evidence["steps"]["model_settings"] = "SAVED"

        application = create_bootstrap_application(
            profile, lease, resource_factory=resource_factory(clock),
        )
        server = ThreadingHTTPServer(("127.0.0.1", 0), handler_for_bootstrap(application))
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        base = "http://127.0.0.1:%d" % server.server_port
        evidence["base_url"] = base

        def get(path, *, json_response=True, timeout=None):
            # A stalled status read used to look exactly like a slow model call:
            # the poll simply produced no further lines.  Bounding the read turns
            # a hang into an observable timeout on the polling thread.
            with urlopen(base + path, timeout=timeout or min(timeout_seconds, 45.0)) as response:
                raw = response.read()
            return json.loads(raw.decode("utf-8")) if (json_response and raw) else raw.decode("utf-8")

        def post(path, payload, token):
            request = Request(
                base + path,
                data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
                headers={"Content-Type": "application/json", "X-AQN-CSRF": token, "Origin": base},
                method="POST",
            )
            try:
                with urlopen(request, timeout=timeout_seconds) as response:
                    raw = response.read()
            except HTTPError as exc:
                body = ""
                try:
                    body = exc.read().decode("utf-8")[:4000]
                except Exception:  # noqa: BLE001
                    pass
                exc.close()
                raise RuntimeError("HTTP_%s %s %s" % (exc.code, path, body)) from None
            return json.loads(raw.decode("utf-8")) if raw else None

        remember("health", lambda: get("/health"))
        remember("page", lambda: get("/simulation.html", json_response=False))
        javascript = urlopen(base + "/workbench.js", timeout=60).read().decode("utf-8")
        token = json.loads(javascript.splitlines()[0].split("=", 1)[1].removesuffix(";"))

        remember("initialize", lambda: post(
            "/api/workbench/initialize_account",
            {"command_key": "r40-init", "initial_cash": "1000000.00"}, token))
        derived = remember("derive", lambda: post(
            "/api/workbench/derive_account_configuration",
            {"minimal": minimal_configuration()}, token))
        remember("configure", lambda: post(
            "/api/workbench/configure_account",
            {"command_key": "r40-config", "configuration": derived["configuration"]}, token))
        remember("assemble", lambda: post(
            "/api/workbench/assemble_account", {"command_key": "r40-assemble"}, token))
        opened = remember("open", lambda: post(
            "/api/workbench/open_paper_application", {"command_key": "r40-open"}, token))
        evidence["open_status"] = {
            key: opened.get(key) for key in ("status", "reasons", "paper_fill_ready", "model_ready")
        } if isinstance(opened, dict) else opened
        remember("bind", lambda: post(
            "/api/workbench/bind_execution_policy", {"command_key": "r40-bind"}, token))
        started = remember("start", lambda: post(
            "/api/workbench/start_paper_application", {"command_key": "r40-start"}, token))
        evidence["start_status"] = started if not isinstance(started, dict) else {
            key: started.get(key) for key in ("status", "reasons", "steps")
        }
        # The scheduler replaces an unusable runner outcome with a stable error
        # dict, which erases the evidence of *why* it was unusable.  Wrapping
        # the runner keeps the raw mapping so a PAPER_RESEARCH_OUTCOME_INVALID
        # can be diagnosed offline instead of guessed at.
        raw_outcomes: list = []

        def observed_runner(request):
            outcome = original_runner(request)
            try:
                raw_outcomes.append({
                    "scheduled_for": getattr(request, "scheduled_for", None),
                    "type": type(outcome).__name__,
                    "outcome": outcome,
                })
            except Exception:  # noqa: BLE001
                pass
            return outcome

        scheduler_owner = getattr(application.paper_application, "_scheduler", None)
        original_runner = getattr(scheduler_owner, "_runner", None)
        if callable(original_runner):
            scheduler_owner._runner = observed_runner
        evidence["raw_outcomes"] = raw_outcomes

        deadline = time.monotonic() + timeout_seconds
        window = replay_days()
        days = window[: int(os.environ.get("REPRO_DAYS") or 3)]
        day_rows = []
        seen_orders: dict[str, dict] = {}
        for index, day in enumerate(days):
            if index:
                clock.set_session(
                    datetime.fromisoformat(day + "T14:00:05+08:00"),
                    datetime.fromisoformat(day + "T14:30:05+08:00"),
                )
            polls = 0
            stalls = 0
            day_deadline = min(deadline, time.monotonic() + 900.0)
            candidate = None
            while time.monotonic() < day_deadline:
                time.sleep(poll_seconds)
                polls += 1
                print("POLL", day, polls, flush=True)
                if polls % 20 == 0:
                    dump_threads(day, polls)
                try:
                    state = get("/api/workbench")
                except Exception as stall:  # noqa: BLE001
                    print("STATUS_STALL", day, polls, type(stall).__name__, str(stall)[:200], flush=True)
                    dump_threads(day, polls)
                    stalls += 1
                    if stalls >= 3:
                        raise RuntimeError("WORKBENCH_STATUS_STALLED") from None
                    continue
                stalls = 0
                pending_timing = (((state.get("runtime") or {}).get("ledger") or {})
                                  .get("timing_pending") or [])
                if pending_timing:
                    print("PENDING_DURABILITY", day, polls, json.dumps(pending_timing)[:400], flush=True)
                    dump_threads(day, polls)
                    # D17: the writer can die between the command commit and its
                    # durability observation.  Nothing used to finish that
                    # observation, and abandon refuses a receipt that is still
                    # PENDING_DURABILITY_CHECK, so the account stayed locked with
                    # no operator action able to clear it.  Recovery is the move
                    # that observes the surviving commit now.
                    try:
                        recovered = post(
                            "/api/workbench/recover_pending_durability",
                            {"command_key": "r40-recover-" + day + "-" + str(polls)},
                            token,
                        )
                        print("D17_RECOVERED", day, polls,
                              json.dumps(recovered, ensure_ascii=False, default=str)[:400], flush=True)
                        evidence.setdefault("d17_recoveries", []).append(
                            {"day": day, "polls": polls, "result": recovered})
                    except Exception as recovery_failure:  # noqa: BLE001
                        print("D17_RECOVERY_REFUSED", day, polls,
                              str(recovery_failure)[:400], flush=True)
                        evidence.setdefault("d17_recoveries", []).append(
                            {"day": day, "polls": polls, "error": str(recovery_failure)[:400]})
                last = (state.get("scheduler") or {}).get("last_task")
                if isinstance(last, dict) and last.get("scheduled_for", "")[:10] == day \
                        and last.get("status") in {"SUCCEEDED", "FAILED"}:
                    candidate = last
                    break
            outcome = (candidate or {}).get("outcome") if isinstance(candidate, dict) else None
            rows = [row for row in ((outcome or {}).get("automatic_acceptances") or [])
                    if isinstance(row, dict)]
            actions = [row.get("action") for row in rows]

            settle_deadline = min(deadline, time.monotonic() + 240.0)
            state = get("/api/workbench")
            while time.monotonic() < settle_deadline:
                orders = (((state.get("runtime") or {}).get("ledger") or {}).get("orders") or {})
                if not any(str(order.get("state", "")).upper() in
                           {"ACCEPTED", "PARTIALLY_FILLED", "PENDING"}
                           for order in orders.values() if isinstance(order, dict)):
                    break
                time.sleep(3)
                state = get("/api/workbench")
            ledger = ledger_projection(state)
            orders = ledger.get("orders") or {}
            new_orders = {oid: order for oid, order in orders.items() if oid not in seen_orders}
            seen_orders = dict(orders)

            filled_actions = []
            for oid, order in new_orders.items():
                if not isinstance(order, dict) or order.get("state") != "FILLED":
                    continue
                terms = order.get("terms") or {}
                side = str(terms.get("side") or "").upper()
                instrument = order.get("instrument_id") or terms.get("instrument_id")
                filled_actions.append({
                    "order_id": oid, "side": side, "instrument_id": instrument,
                    "quantity": order.get("simulation_quantity"),
                    "price": order.get("price") or (order.get("result") or {}).get("price"),
                    "state": order.get("state"),
                })

            day_rows.append({
                "day": day,
                "polls": polls,
                "status": (candidate or {}).get("status") if isinstance(candidate, dict) else None,
                "actions": actions,
                "row_status": [f"{row.get('action')}:{row.get('status')}" for row in rows],
                "automatic_acceptance": (outcome or {}).get("automatic_acceptance"),
                "data_origin": (outcome or {}).get("data_origin"),
                "cash": ledger.get("cash"),
                "lots": ledger.get("lots"),
                "new_fills": filled_actions,
                "outcome_code": (outcome or {}).get("code"),
                "runner_reason": (outcome or {}).get("runner_reason"),
            })
            evidence["days"] = day_rows
            print("DAY", json.dumps(day_rows[-1], ensure_ascii=False, default=str), flush=True)

            # Operator close proves the SELL leg without waiting for the team to
            # pick REDUCE on its own: the preview freezes the sellable lots and
            # the confirm submits them, so both halves run against one verified
            # ledger read.  It is skipped unless REPRO_CLOSE_DAY names this day.
            close_days = [item.strip() for item in (os.environ.get("REPRO_CLOSE_DAY") or "").split(",")
                          if item.strip()]
            # "*" replays the operator close on every day until one of them
            # actually submits, so a run does not have to guess in advance on
            # which day the team will open the position it should close.
            held_lots = [lot for lot in (ledger.get("lots") or [])
                         if isinstance(lot, dict) and int(lot.get("quantity") or 0) > 0]
            # Nothing held means CLOSE_AVAILABLE has no sellable children and the
            # product answers 503 NOT_READY; that is a correct refusal, not a
            # driver failure, so it is not attempted.
            close_wanted = ("*" in close_days or day in close_days) and bool(held_lots)
            close_done = any((row.get("close_available") or {}).get("confirm") for row in day_rows)
            if close_wanted and not close_done:
                close: dict = {}
                try:
                    snapshot = ledger_projection(state)
                    close_key = "r40-close-" + day
                    preview_payload = {
                        "schema": "AQN-PAPER-MANUAL-ORDER-PREVIEW-REQUEST/1",
                        "command_key": close_key,
                        "operation": "CLOSE_AVAILABLE",
                        "account_id": snapshot["account_id"],
                        "expected_ledger_version": snapshot["version"],
                    }
                    shown = post("/api/workbench/manual_order/preview", preview_payload, token)
                    close["preview"] = {
                        key: shown.get(key) for key in (
                            "schema", "status", "error_code", "reason", "confirmable",
                            "preview_id", "account_id", "ledger_version",
                        )
                    }
                    close["preview_items"] = ((shown.get("proposed_terms") or {}).get("items"))
                    if shown.get("confirmable"):
                        confirmed = post(
                            "/api/workbench/manual_order/confirm",
                            {
                                "schema": "AQN-PAPER-MANUAL-ORDER-CONFIRM-REQUEST/1",
                                "command_key": close_key,
                                "preview_id": shown["preview_id"],
                                "preview_digest": shown["preview_digest"],
                                "expected_account_id": shown["account_id"],
                                "expected_ledger_version": shown["ledger_version"],
                            },
                            token,
                        )
                        close["confirm"] = {
                            key: confirmed.get(key) for key in (
                                "schema", "operation", "status", "preview_id",
                                "account_id", "ledger_version",
                                "retry_same_confirmation", "requires_new_preview",
                            )
                        }
                        close["receipt"] = confirmed.get("operation_receipt")
                        close_settle_deadline = min(deadline, time.monotonic() + 240.0)
                        while time.monotonic() < close_settle_deadline:
                            time.sleep(3)
                            state = get("/api/workbench")
                            pending = (
                                ((state.get("runtime") or {}).get("ledger") or {}).get("orders")
                                or {}
                            )
                            if not any(
                                str(order.get("state", "")).upper()
                                in {"ACCEPTED", "PARTIALLY_FILLED", "PENDING"}
                                for order in pending.values() if isinstance(order, dict)
                            ):
                                break
                        close["ledger"] = ledger_projection(state)
                        closed_orders = (close["ledger"].get("orders") or {})
                        close_fills = []
                        for oid, order in closed_orders.items():
                            if oid in seen_orders or not isinstance(order, dict):
                                continue
                            if order.get("state") != "FILLED":
                                continue
                            terms = order.get("terms") or {}
                            close_fills.append({
                                "order_id": oid,
                                "side": str(terms.get("side") or "").upper(),
                                "instrument_id": order.get("instrument_id")
                                                  or terms.get("instrument_id"),
                                "quantity": order.get("simulation_quantity"),
                                "price": order.get("price")
                                         or (order.get("result") or {}).get("price"),
                            })
                        close["fills"] = close_fills
                        seen_orders = dict(closed_orders)
                except Exception as exc:  # noqa: BLE001
                    close["error"] = {"type": type(exc).__name__, "message": str(exc)[:4000]}
                day_rows[-1]["close_available"] = close
                evidence["days"] = day_rows
                print("CLOSE", day, json.dumps(close, ensure_ascii=False, default=str)[:1800],
                      flush=True)

            state_ok = isinstance(candidate, dict) and candidate.get("status") == "SUCCEEDED"
            if not state_ok and not filled_actions:
                break

        evidence["clock"] = {"current": clock.current.isoformat(), "advance_calls": clock.advance_calls}
        state = get("/api/workbench")
        evidence["ledger"] = ledger_projection(state)
        evidence["application"] = (state or {}).get("application")
        evidence["readiness"] = (state or {}).get("readiness")
        evidence["research_team"] = (state or {}).get("research_team")

        # The operator close is only ACCEPTED when it is submitted; the fill
        # lands on a later settle pass, so the authoritative record is the final
        # ledger, not the snapshot taken inside the close block.
        final_orders = (evidence["ledger"].get("orders") or {})
        all_fills = []
        for oid, order in final_orders.items():
            if not isinstance(order, dict) or order.get("state") != "FILLED":
                continue
            terms = order.get("terms") or {}
            all_fills.append({
                "order_id": oid,
                "side": str(terms.get("side") or "").upper(),
                "instrument_id": order.get("instrument_id") or terms.get("instrument_id"),
                "quantity": order.get("simulation_quantity"),
                "price": order.get("price") or (order.get("result") or {}).get("price"),
            })
        evidence["fills"] = all_fills
        sides = [fill["side"] for fill in all_fills]
        closing_filled = [fill for fill in all_fills if fill["side"] == "SELL"]
        operator_closed = [row["day"] for row in day_rows
                           if (row.get("close_available") or {}).get("confirm")]
        opening_filled = [fill for fill in all_fills if fill["side"] == "BUY"]
        add_days = [row["day"] for row in day_rows
                    if any(str(a).upper() in {"ADD"} for a in row["actions"])]
        matrix = {
            "buy_filled": len(opening_filled),
            "sell_filled": len(closing_filled),
            "add_requested": add_days,
            "operator_close_days": operator_closed,
            "sides": sides,
            "orders_total": len(evidence["ledger"].get("orders") or {}),
        }
        evidence["capability_matrix"] = matrix
        if closing_filled:
            evidence["status"] = "PASS_ROUND_TRIP"
        elif opening_filled:
            evidence["status"] = "PASS_BUY_FILLED"
        else:
            evidence["status"] = "NO_FILL"
    except Exception as exc:  # noqa: BLE001
        evidence["status"] = "FAILED"
        evidence["codes"] = codes
        evidence["failure"] = {"type": type(exc).__name__, "code": getattr(exc, "code", None),
                               "message": str(exc)[:600]}
    finally:
        if server is not None:
            try:
                server.shutdown()
                server.server_close()
            except Exception:  # noqa: BLE001
                pass
        if thread is not None:
            try:
                thread.join(timeout=10)
            except Exception:  # noqa: BLE001
                pass
        if application is not None:
            try:
                application.close()
            except Exception as exc:  # noqa: BLE001
                evidence["close_failure"] = {"type": type(exc).__name__,
                                             "code": getattr(exc, "code", None)}
        try:
            lease.close()
        except Exception:  # noqa: BLE001
            pass
        evidence["codes"] = codes

    out = Path(os.environ.get("REPRO_EVIDENCE") or (SRC / "work" / "repro-autotrade.json"))
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(evidence, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    print(json.dumps(evidence.get("capability_matrix") or {}, ensure_ascii=False, indent=2))
    print("STATUS", evidence.get("status"))
    print("EVIDENCE_WRITTEN", out)
    return 0 if evidence.get("status") in {"PASS_ROUND_TRIP", "PASS_BUY_FILLED"} else 1


if __name__ == "__main__":
    raise SystemExit(main())
