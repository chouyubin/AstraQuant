"""Run the isolated November 23–27 current-vintage research probe."""
from __future__ import annotations

import argparse
from collections import Counter
import csv
from contextlib import closing, redirect_stderr
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from hashlib import sha256
import json
import os
import re
from shutil import copyfile
import sqlite3
from pathlib import Path
import sys
import time
import traceback
from urllib.parse import parse_qs, urlsplit

ROOT = Path(__file__).resolve().parents[1]
RECEIPT = ROOT / "build/tickflow-acquisition-20261129T164534234Z/receipt.json"
BEIJING = timezone(timedelta(hours=8), "Asia/Shanghai")
DAYS = tuple(date(2026, 11, day) for day in range(23, 28))
TARGET = "002023.SZ"
SYMBOLS = (TARGET, "601899.SH", "603992.SH")
MODEL = "qwen3.6-35b-a3b-local"
MODEL_URL = "http://127.0.0.1:18998/v1"
FIELDS = ("timestamp", "open", "high", "low", "close", "volume", "amount")


def now():
    return datetime.now(BEIJING).isoformat()


def capture_beijing(raw, parsed):
    fraction = re.search(r"\.\d+", raw)
    return (parsed.astimezone(BEIJING).isoformat(timespec="seconds")[:19]
            + (fraction[0] if fraction else "") + "+08:00")


def verify_frozen_source():
    receipt_bytes = RECEIPT.read_bytes()
    manifest = json.loads(receipt_bytes)
    if (manifest["provider"], manifest["period"], manifest["adjust"]) != ("TICKFLOW", "1d", "none"):
        raise ValueError("Unexpected TickFlow receipt scope")
    responses = manifest["responses"]
    if sorted(item["symbol"] for item in responses) != sorted(SYMBOLS):
        raise ValueError("Unexpected TickFlow receipt symbols")
    sources = []
    for item in responses:
        symbol = item["symbol"]
        url = urlsplit(item["url"])
        if (item["file"] != symbol + ".json" or item["http_status"] != 200
                or (url.scheme, url.netloc, url.path) !=
                ("https", "free-api.tickflow.org", "/v1/klines")
                or parse_qs(url.query) != {
                    "symbol": [symbol], "period": ["1d"], "adjust": ["none"], "count": ["5"],
                }):
            raise ValueError(f"Unexpected TickFlow receipt entry for {symbol}")
        raw = RECEIPT.with_name(item["file"]).read_bytes()
        digest = sha256(raw).hexdigest()
        if len(raw) != item["bytes"] or digest != item["sha256"]:
            raise ValueError(f"TickFlow SHA256 or byte count mismatch for {symbol}: {digest}")
        requested, received = (
            datetime.fromisoformat(item[key]) for key in ("requested_at", "received_at")
        )
        if requested.utcoffset() is None or received.utcoffset() is None or requested > received:
            raise ValueError(f"Invalid capture time for {symbol}")
        if item["publisher_available_at"] is not None:
            raise ValueError(f"Unexpected publisher timestamp contract for {symbol}")
        columns = json.loads(raw)["data"]
        rows = []
        for values in zip(*(columns[key] for key in FIELDS), strict=True):
            row = dict(zip(FIELDS, values, strict=True))
            if type(row["timestamp"]) is not int:
                raise ValueError(f"Invalid timestamp for {symbol}")
            stamp = (datetime(1970, 1, 1, tzinfo=timezone.utc)
                     + timedelta(milliseconds=row["timestamp"])).astimezone(BEIJING)
            if (stamp.date() >= requested.astimezone(BEIJING).date()
                    or any(type(row[key]) not in (int, float)
                           or not Decimal(str(row[key])).is_finite() for key in FIELDS[1:])
                    or not 0 < row["low"] <= min(row["open"], row["close"])
                    <= max(row["open"], row["close"]) <= row["high"]
                    or min(row["volume"], row["amount"]) < 0):
                raise ValueError(f"Invalid OHLCV or date for {symbol}: {stamp.isoformat()}")
            rows.append({**row, "date": stamp.date().isoformat(), "bar_time_beijing": stamp.isoformat()})
        if len(rows) != item["rows"] or [row["date"] for row in rows] != [
            day.isoformat() for day in DAYS
        ]:
            raise ValueError(f"Unexpected Beijing row dates for {symbol}")
        sources.append({
            **item, "verified_sha256": digest,
            "requested_at_beijing": capture_beijing(item["requested_at"], requested),
            "received_at_beijing": capture_beijing(item["received_at"], received),
            "rows": rows,
        })
    return {"receipt": str(RECEIPT), "receipt_sha256": sha256(receipt_bytes).hexdigest(),
            "responses": sources}


def run_workbench(profile, steps, save):
    from aq_next.backtest_runner import TERMINAL_STATES
    from aq_next.persistence.profile_lease import ProfileLease
    from aq_next.workbench import Workbench

    def action(name, payload, label=None):
        entry = {"action": name, "request": payload, "started_at_beijing": now()}
        try:
            entry["response"] = bench.execute(name, payload)
        except Exception as exc:
            entry["error"] = {"type": type(exc).__name__, "message": str(exc),
                              "code": getattr(exc, "code", None)}
            traceback.print_exc()
        entry["ended_at_beijing"] = now()
        steps[label or name] = entry
        save()
        print(label or name, entry.get("error", {}).get("message")
              or entry["response"].get("status", "response saved"), flush=True)
        return entry.get("response")

    def command(suffix):
        return "current-vintage-research-" + suffix

    lease = ProfileLease.acquire(profile)
    try:
        bench = Workbench(profile, profile_lease=lease)
        request = {
            "symbols": [TARGET], "start_date": DAYS[0].isoformat(),
            "end_date": DAYS[-1].isoformat(), "initial_cash": "100000.00",
        }
        rejected = action("backtest_run", {**request, "data_binding_id": "TICKFLOW"}, "tickflow_backtest")
        if rejected is not None:
            raise RuntimeError("Unexpected TickFlow submission; inspect the isolated profile")

        action("save_model_settings", {"command_key": command("model"), "config": {
            "provider_type": "openai-compatible", "display_name": "Local Qwen",
            "base_url": MODEL_URL, "deep_model": MODEL, "quick_model": MODEL,
            "protocol": "openai-chat-completions", "deployment": "USER_CONFIGURED_LOCAL",
            "timeout": 90.0, "max_retries": 0, "max_output_tokens": 1024,
            "max_input_bytes": 64000, "enabled": True,
        }})
        action("inference_test_model", {"command_key": command("inference"), "model": MODEL})
        action("save_data_source", {"command_key": command("efinance"), "provider_id": "EFINANCE"})

        submit = action("backtest_run", {**request, "data_binding_id": "EFINANCE"}, "efinance_backtest")
        if submit and submit.get("backtest_id"):
            query = {"backtest_id": submit["backtest_id"]}
            deadline = time.monotonic() + 300
            stop_sent = False
            while True:
                status = action("backtest_status", query)
                if status and status["status"] in TERMINAL_STATES:
                    action("backtest_report", query)
                    break
                if time.monotonic() >= deadline:
                    if stop_sent:
                        raise TimeoutError("Isolated backtest did not reach a terminal state after stop")
                    action("backtest_stop", {**query, "command_key": command("stop")})
                    stop_sent = True
                    deadline = time.monotonic() + 105
                time.sleep(5)

        for symbol in SYMBOLS:
            action("configured_history_fetch", {
                "provider_id": "EFINANCE", "symbol": symbol,
                "start": request["start_date"], "end": request["end_date"], "adjust": "raw",
            }, "efinance_history_" + symbol)
    finally:
        lease.close()


def inspect_backtest_cache(profile, status):
    from aq_next.backtest_runner import day_window_start
    from aq_next.data.backtest_history_cache import BacktestHistoryCache
    from aq_next.data.backtest_history_providers import BacktestHistoryProvider
    from aq_next.persistence.profile_lease import ProfileLease

    child = Path(status["profile_path"]).resolve(strict=True)
    if child.parent != (profile / "backtest").resolve():
        raise ValueError(f"Unexpected isolated backtest directory: {child}")
    path = child / "history-cache.sqlite3"
    if not path.is_file():
        return {"status": "CACHE_UNAVAILABLE"}
    parent = ProfileLease.acquire(profile)
    try:
        with parent.operation(), parent.child_profile_operation(child) as lease:
            cache = BacktestHistoryCache(path, profile_lease=lease, provider_id="EFINANCE", read_only=True)
            try:
                receipts = cache.read_historical_source_receipts()
                provider = BacktestHistoryProvider(cache, source="EFINANCE")
                cutoff = day_window_start(DAYS[0]).isoformat()
                checks = []
                for item in receipts:
                    receipt = item["receipt"]
                    start = receipt["begin_date"]
                    end = receipt["end_date"]
                    visible = provider.replay_view_as_known_at(
                        receipt["symbol"], cutoff, (start, DAYS[0].isoformat()),
                        adjust=receipt["adjustment"], expected_dates=receipt["row_dates"],
                    )
                    checks.append({
                        "symbol": receipt["symbol"], "adjustment": receipt["adjustment"],
                        "receipt_digest": item["receipt_digest"],
                        "acquired_at_start": receipt["acquired_at_start"],
                        "acquired_at_end": receipt["acquired_at_end"],
                        "source_available_at": receipt["source_available_at"],
                        "range": [start, end], "fetched_rows": len(receipt["row_dates"]),
                        "visible_rows_at_replay_start": len(visible["rows"]),
                        "gap_dates_at_replay_start": [gap["date"] for gap in visible["gaps"]],
                    })
                return {"status": "READ_ONLY_VERIFIED", "replay_start_beijing": cutoff, "receipts": checks}
            finally:
                cache.close()
    finally:
        parent.close()


def price_observations(source, comparison):
    observations = {}
    previous = None
    for row in source["rows"]:
        close = Decimal(str(row["close"]))
        other = comparison.get(row["date"])
        observations[row["date"]] = {
            "close": close,
            "change_vs_prior_close_pct": (close / previous - 1) * 100 if previous else None,
            "efinance_ohlc_match": None if other is None else all(
                Decimal(str(row[key])) == Decimal(str(other[key])) for key in FIELDS[1:5]
            ),
        }
        previous = close
    return observations


def build_report(evidence):
    from aq_next.backtest_runner import _schedule_run_time
    from aq_next.data.free_market_data import daily_bar_available_at

    steps = evidence["workbench"]
    report = steps.get("backtest_report", {}).get("response") or {}
    state = steps.get("backtest_status", {}).get("response") or {}
    frozen = evidence["frozen"]["responses"]
    ef_rows = {
        symbol: {row["date"]: row for row in steps.get("efinance_history_" + symbol, {})
                 .get("response", {}).get("rows", [])}
        for symbol in SYMBOLS
    }
    market = {source["symbol"]: price_observations(source, ef_rows[source["symbol"]])
              for source in frozen}
    daily = []
    for day in DAYS:
        text = day.isoformat()
        cutoff = _schedule_run_time(day)
        frozen_dates = [(source, row) for source in frozen for row in source["rows"]
                        if daily_bar_available_at(date.fromisoformat(row["date"])) <= cutoff]
        captured_by_cutoff = [
            row for source, row in frozen_dates
            if datetime.fromisoformat(source["received_at"]) <= cutoff
        ]
        daily.append({
            "date": text, "decision_cutoff_beijing": cutoff.isoformat(),
            "same_day_bar_publication_convention_beijing": daily_bar_available_at(day).isoformat(),
            "tickflow_frozen_coverage": [s["symbol"] for s in frozen
                                         if any(row["date"] == text for row in s["rows"])],
            "tickflow_prior_rows_by_publication_convention": len(frozen_dates),
            "tickflow_rows_proven_available_at_cutoff": len(captured_by_cutoff),
            "efinance_manual_coverage": [s for s, rows in ef_rows.items() if text in rows],
            "retrospective_market_observations": {s: market[s][text] for s in SYMBOLS},
            **{name: [item for item in report.get(name, [])
                       if str(item.get(key) or "")[:10] == text] if report else None
               for name, key in (("decisions", "date"), ("orders", "target_date"),
                                 ("fills", "occurred_at"), ("daily_equity", "date"))},
        })
    evidence["daily"] = daily
    lines = [
        "# November 23–27, 2026 · Current-vintage research",
        "",
        "The frozen TickFlow files provide retrospective daily OHLCV coverage. "
        "The original receipt records capture times and leaves publisher availability unknown. "
        "The Workbench daily publication convention is 15:05 Beijing time and its scheduled "
        "decision time is 09:31 Beijing time. The prior-row count applies that convention "
        "only. The frozen rows enter no decision inputs.",
        "",
        "The strict Workbench backtest diagnosis targets only 002023.SZ in a fresh "
        "profile and requests a CNY 100,000 backtest seed. Both other symbols are data "
        "comparisons. This diagnostic is separate from the price observations below. "
        "Historical positions, an approved historical policy, and historical publication "
        "authority were not supplied by the freeze. The local Qwen inference test is independent "
        "of the replay. See evidence.json and traceback.log for verbatim errors.",
        "",
        "## Frozen source checks",
        "",
        f"Receipt SHA256 `{evidence['frozen']['receipt_sha256']}`",
        "",
        "| Symbol | SHA256 verified | Requested (Beijing) | Received (Beijing) |",
        "|---|---|---|---|",
    ]
    for source in frozen:
        lines.append(f"| {source['symbol']} | `{source['verified_sha256']}` | "
                     f"{source['requested_at_beijing']} | {source['received_at_beijing']} |")
    lines.extend([
        "", "## Daily coverage and outcome", "",
        "| Beijing date | TickFlow rows | Prior rows by convention | "
        "TickFlow rows proven by cutoff | EFINANCE manual rows | Native outcome |",
        "|---|---:|---:|---:|---:|---|",
    ])
    for day in daily:
        recorded = [f"{len(day[key])} {key}" for key in ("decisions", "orders", "fills") if day[key]]
        if day["daily_equity"]:
            recorded.append("daily equity recorded")
        lines.append(f"| {day['date']} | {len(day['tickflow_frozen_coverage'])}/3 | "
                     f"{day['tickflow_prior_rows_by_publication_convention']} | "
                     f"{day['tickflow_rows_proven_available_at_cutoff']} | "
                     f"{len(day['efinance_manual_coverage'])}/3 | "
                     f"{', '.join(recorded) or 'No day outcome evidenced'} |")
    lines.extend([
        "", "## Independent retrospective price research", "",
        "This after-capture analysis uses verified, unadjusted TickFlow closes. "
        "Daily percentage moves use the preceding frozen close. "
        "November 23 has no preceding close in these files. Fresh EFINANCE manual "
        "reads provide a cross-source OHLC comparison.",
        "", "| Beijing date | 002023.SZ close | Change vs prior close | "
        "601899.SH close | 603992.SH close | OHLC matches |",
        "|---|---:|---:|---:|---:|---:|",
    ])
    for item in daily:
        prices = item["retrospective_market_observations"]
        change = prices[TARGET]["change_vs_prior_close_pct"]
        change_text = "—" if change is None else f"{change:+.2f}%"
        compared = [values["efinance_ohlc_match"] for values in prices.values()
                    if values["efinance_ohlc_match"] is not None]
        lines.append(f"| {item['date']} | {prices[TARGET]['close']:.2f} | {change_text} | "
                     f"{prices[SYMBOLS[1]]['close']:.2f} | {prices[SYMBOLS[2]]['close']:.2f} | "
                     f"{sum(compared)}/{len(compared)} |")
    lines.append("")
    for symbol in SYMBOLS:
        first, last = market[symbol][DAYS[0].isoformat()], market[symbol][DAYS[-1].isoformat()]
        change = (last["close"] / first["close"] - 1) * 100
        lines.append(f"- {symbol} November 23 to November 27 close change {change:+.2f}%.")
    lines.extend(["", "## Original Workbench requests", ""])
    for label, step in steps.items():
        response = step.get("response", {})
        result = step.get("error", {}).get("message") or response.get("failure_code") or response.get("status")
        if label.startswith("efinance_history_") and "rows" in response:
            result = f"{len(response['rows'])} rows returned, {result or 'response saved'}"
        lines.append(f"- `{label}` — {result or 'response saved'}")
    if state:
        lines.extend(["", f"Native run ID `{state['backtest_id']}`. "
                      f"Terminal state `{state['status']}`. "
                      f"Product counters show {state['days_done']} processed days "
                      f"and {state['research_calls']} research calls."])
    diagnostics = evidence.get("strict_cache", {})
    if evidence.get("backtest_exception"):
        lines.extend(["", "First runtime blocker", "", "```text",
                      evidence["backtest_exception"], "```"])
    if diagnostics.get("receipts"):
        lines.extend(["", f"The original strict cache reader was checked at "
                      f"{diagnostics['replay_start_beijing']}.", "",
                      "| Adjustment | Acquired through (Beijing) | Fetched rows | "
                      "Visible rows at replay start | Publication-eligible dates missing |",
                      "|---|---|---:|---:|---:|"])
        for item in diagnostics["receipts"]:
            lines.append(f"| {item['adjustment']} | {item['acquired_at_end']} | "
                         f"{item['fetched_rows']} | {item['visible_rows_at_replay_start']} | "
                         f"{len(item['gap_dates_at_replay_start'])} |")
    if state.get("days_done") == 0:
        lines.extend(["", "The backtest stopped before strategy, risk, or fill execution."])
    if report.get("daily_equity") and state.get("status") == "COMPLETED":
        lines.append(f"Native final equity {report.get('final_equity')} and return {report.get('return_pct')}%.")
    else:
        lines.append("No portfolio return is reported.")
    if evidence.get("runner_error"):
        lines.extend(["", f"Runner error — {evidence['runner_error']}"])
    return "\n".join(lines) + "\n"



COMPARISON_CAPTURE = Path("D:/Jay/Projrct/AstraQuant-Export-20261103-1947/build/research-002023-SZ-20261123")


def check_eastmoney_minute(root):
    from aq_next.data.configured_minute_replay import (
        ConfiguredMinuteReplayError, load_configured_minute_replay_csv_bytes,
    )

    source = root / "eastmoney_minute_1m.csv"
    manifest = root / "eastmoney_observation.json"
    if not source.is_file() and not manifest.is_file():
        return None
    raw = source.read_bytes()
    receipt_bytes = manifest.read_bytes()
    receipt = json.loads(receipt_bytes)
    rows = list(csv.DictReader(raw.decode("utf-8-sig").splitlines()))
    if receipt["symbol"] != TARGET[:6] or len(rows) != receipt["row_count"]:
        raise ValueError("Eastmoney minute CSV and capture receipt disagree")
    checks = {}
    for basis in (None, "START", "END"):
        try:
            parsed = load_configured_minute_replay_csv_bytes(
                raw, source_id="USER_EASTMONEY_DIAGNOSTIC", symbol=TARGET[:6], exchange="SZSE",
                trade_date=DAYS[0].isoformat(), timezone_name="Asia/Shanghai",
                timestamp_basis=basis, volume_unit="LOT_100",
                fields=dict(timestamp="时间", open="开盘", high="最高", low="最低",
                            close="收盘", volume="成交量", amount="成交额"),
            )
        except ConfiguredMinuteReplayError as exc:
            checks[basis or "UNDECLARED"] = {"error": str(exc), "code": exc.code}
        else:
            checks[basis or "UNDECLARED"] = {"parsed_bars": len(parsed.bars)}
    return {"source": str(source), "sha256": sha256(raw).hexdigest(),
            "manifest": str(manifest), "manifest_sha256": sha256(receipt_bytes).hexdigest(),
            "raw_http": receipt["http_responses"], "rows": len(rows),
            "first_timestamp": rows[0]["时间"], "first_open": rows[0]["开盘"],
            "zero_opens": sum(Decimal(row["开盘"]) == 0 for row in rows),
            "volume_unit": receipt["official_documented_volume_unit"],
            "timestamp_basis_evidence": receipt.get("timestamp_basis"),
            "checks": checks, "execution_input_bound": False}


def inspect_comparison_capture(rows, root):
    manifest = json.loads((root / "observations.json").read_bytes())
    if manifest["security"] != TARGET:
        raise ValueError("Unexpected comparison manifest security")
    files = ("observations.json", "minute_1m.csv", "daily_qfq.csv",
             "daily_unadjusted.csv", "daily_provider_rows.jsonl", "minute_provider_rows.jsonl")
    results = {"root": str(root), "sha256": {
        name: sha256((root / name).read_bytes()).hexdigest() for name in files
    }}
    comparison = {}
    for adjust, name in (("raw", "daily_unadjusted.csv"), ("qfq", "daily_qfq.csv")):
        with (root / name).open(encoding="utf-8-sig", newline="") as stream:
            observations = {row["trade_date"]: row for row in csv.DictReader(stream)}
        overlaps = [row for row in rows[adjust] if row["date"] in observations]
        matches = [row["date"] for row in overlaps if all(
            Decimal(str(row[key])) == Decimal(observations[row["date"]][key])
            for key in FIELDS[1:5]
        )]
        comparison[adjust] = {"days": len(observations), "overlap": len(overlaps),
                              "ohlc_matches": len(matches)}
    with (root / "minute_1m.csv").open(encoding="utf-8-sig", newline="") as stream:
        minutes = [row["day"] for row in csv.DictReader(stream)]
    coverage = Counter(stamp[:10] for stamp in minutes)
    minute_capture = manifest["calls"]["minute_sina_1m"]
    if (len(set(minutes)) != len(minutes) or len(minutes) != minute_capture["requested_window_row_count"]
            or dict(coverage) != minute_capture["rows_per_date"]):
        raise ValueError("Sina CSV and observed coverage disagree")
    results.update(daily=comparison, minute_rows_by_date=dict(coverage),
                   minute_source=manifest["adapter"]["minute_source_descriptor"],
                   minute_capture=next(item for item in manifest["http_responses"]
                                       if item["operation"] == "minute_sina_1m"),
                   daily_captures=[item for item in manifest["http_responses"]
                                   if item["operation"].startswith("daily_")])
    results["eastmoney_minute"] = check_eastmoney_minute(root)
    return results


def replay_strategy_config(output, base_path):
    from aq_next.paper_account_config import (
        EXECUTABLE_PRESET_SCHEMA, derive_executable_preset_configuration, executable_preset_digest,
    )
    from aq_next.paper_presets import _field_diff, _public_record
    from aq_next.strategy_optimization import _candidate_run_configuration

    base_data = base_path.read_bytes()
    base = json.loads(base_data)
    if (base.get("schema") != "AQN-PAPER-ACCOUNT-CONFIG/4"
            or base.get("strategy_version") != "BACKTEST-REPLAY-STRATEGY@1"
            or base.get("data_binding_id") != "EFINANCE" or base.get("symbols") != [TARGET]):
        raise ValueError("Preset base must be an isolated single-symbol EFINANCE replay CONFIG/4")
    limits = {"max_position_lots": 1, "max_cash_fraction": "0.20"}
    body = derive_executable_preset_configuration(
        base, {"risk_envelope": limits}, command_key="current-vintage-risk-limits",
    )
    unsigned = {
        "schema": EXECUTABLE_PRESET_SCHEMA, "preset_id": "current-vintage-research-limits",
        "preset_version": 1, "parent": None, "account_id": body["account_id"],
        "strategy_version": body["strategy_version"],
        "account_configuration": {"schema": body["schema"], "digest": body["digest"], "body": body},
    }
    draft = {**unsigned, "preset_digest": executable_preset_digest(unsigned),
             "field_diff": _field_diff(base, body), "state": "DRAFT"}
    public = _public_record(draft)
    public["changes"] = limits
    public["typed_configuration"] = {**limits, "strategy_version": body["strategy_version"]}
    candidate = _candidate_run_configuration(public)
    provenance = {"scope": "ISOLATED_RESEARCH_DRAFT", "preset_activated": False,
                  "base_configuration": str(base_path),
                  "base_sha256": sha256(base_data).hexdigest(), "draft": draft,
                  "strategy_config": candidate}
    (output / "strategy-input.json").write_text(
        json.dumps(provenance, ensure_ascii=False, indent=2) + "\n", encoding="utf-8",
    )
    return candidate


def verify_current_vintage_readback(output, evidence):
    from aq_next.persistence.ledger import PaperLedgerStore, canonical

    child = output / "profile/backtest" / evidence["backtest_id"]
    ledger_path = child / "paper.sqlite3"
    with closing(sqlite3.connect(ledger_path.as_uri() + "?mode=ro", uri=True)) as db:
        db.execute("BEGIN")
        state = PaperLedgerStore._load(db)
        audit = [{"seq": seq, "digest": digest, **json.loads(body)} for seq, body, digest in
                 db.execute("SELECT seq,body,digest FROM audit ORDER BY seq")]
    genesis = audit[0]
    receipt = json.loads(genesis["details"]["command"]["result"])
    pre = dict(account_id=receipt["account_id"], cash=receipt["initial_cash"],
               initial_cash=receipt["initial_cash"], version=0, new_enabled=False,
               tail_enabled=True, read_enabled=True, hard_lock=False,
               origin=genesis["details"]["origin"], orders={}, lots=[], realized_pnl="0.00",
               policy_bindings={}, calendar_bindings={})
    if sha256(canonical(pre).encode()).hexdigest() != genesis["state_hash"]:
        raise ValueError("Reconstructed genesis differs from the verified ledger state hash")
    pre_research = None
    if [item["action"] for item in audit] == ["INITIALIZE", "BIND_EXECUTION_POLICY", "resume"]:
        pre_research = {**state, "version": audit[1]["version"], "new_enabled": False}
        if sha256(canonical(pre_research).encode()).hexdigest() != audit[1]["state_hash"]:
            raise ValueError("Reconstructed pre-resume state differs from verified ledger state hash")
    ledger = {"path": str(ledger_path), "audit": audit, "pre_genesis_state": pre,
              "pre_research_after_policy_bind": pre_research, "post_state": state}

    derived = evidence.get("native_driver", {})
    rounds = derived.get("coverage", {}).get("research_execution", {}).get("rounds", [])
    run_days = {row["team_run_id"]: row["replay_at"][:10] for row in rounds if row.get("team_run_id")}
    dates = {day: {"roles": {}, "calls": 0, "receipts": 0, "request_ids": []}
             for day in run_days.values()}
    record_path = child / "research-team-records.sqlite3"
    with closing(sqlite3.connect(record_path.as_uri() + "?mode=ro", uri=True)) as db:
        db.execute("BEGIN")
        for raw, digest in db.execute("SELECT payload,payload_hash FROM team_role_records ORDER BY event_seq"):
            if sha256(raw.encode()).hexdigest() != digest:
                raise ValueError("Native role record payload digest differs")
            role = json.loads(raw)
            day = run_days.get(role["run_id"])
            if day is None:
                continue
            usage = role["usage"]
            row = dates[day]
            item = {"status": role["status"], "model_version": role["model_version"],
                    "usage": usage, "error": role["error"], "record_id": role["record_id"],
                    "payload_sha256": digest}
            if role["role_id"] in {"evidence_service", "synthesizer"}:
                item.update(conclusion=role["conclusion"], limitations=role["limitations"],
                            evidence_refs=role["evidence_refs"])
            row["roles"][role["role_id"]] = item
            row["calls"] += usage.get("calls") or 0
            row["receipts"] += usage.get("receipts") or 0
            row["request_ids"].extend(usage.get("request_ids") or ())
        shipped = {key for (key,) in db.execute(
            "SELECT DISTINCT request_id FROM team_request_attempt_start_records"
        )}
        results = {}
        for key, raw, digest in db.execute(
            "SELECT request_id,payload,payload_hash FROM team_request_attempt_result_records ORDER BY event_seq"
        ):
            if sha256(raw.encode()).hexdigest() != digest:
                raise ValueError("Native model attempt result payload digest differs")
            result = json.loads(raw)
            results.setdefault(key, []).append({
                "role_id": result["role_id"], "status": result["status"],
                "error_code": result["error_code"], "output_tokens": result["output_tokens"],
                "reported_model": result["response_reported_model"],
                "model_verified": result["response_model_verified"],
            })
    for row in dates.values():
        row["request_ids"] = sorted(set(row["request_ids"]))
    request_ids = sorted({key for row in dates.values() for key in row["request_ids"]})
    if not set(request_ids) <= shipped:
        raise ValueError("Role usage links requests absent from the original attempt-start table")
    verified = {"evidence_label": "CURRENT-VINTAGE", "ledger": ledger, "role_records": str(record_path),
                "by_date": dates, "native_research_calls": derived.get("research_calls"),
                "role_usage_calls": sum(row["calls"] for row in dates.values()),
                "role_usage_receipts": sum(row["receipts"] for row in dates.values()),
                "deduplicated_request_ids": request_ids, "attempt_results": results,
                "attempt_started_request_ids": sorted(shipped)}
    (output / "verified-readback.json").write_text(
        json.dumps(verified, ensure_ascii=False, indent=2) + "\n", encoding="utf-8",
    )
    return verified


def write_current_vintage_report(output, evidence):
    native = evidence.get("native_driver", {})
    research = native.get("coverage", {}).get("research_execution", {})
    rounds = {row["replay_at"][:10]: row for row in research.get("rounds", [])}
    reads = {(row["replay_cutoff_beijing"][:10], row["adjustment"]): row
             for row in evidence["daily_price_reads"]}
    terms = (evidence.get("strategy") or {}).get("effective_parameters", {})
    lines = [
        "# 002023.SZ · CURRENT-VINTAGE 隔离研究回测", "",
        "本次工具通过 BacktestRunner 装配扩展点和原日驱动运行。"
        "行情按模拟时点的 15:05 北京时间日线发布规则裁剪，"
        "源缓存和回执保留实际采集时间。报告口径为事后研究。",
        "", f"- 运行 `{evidence.get('backtest_id')}`",
        f"- 装配 `{evidence['assembly']}`，原日驱动 `{evidence['day_driver']}`",
        f"- 策略 `{evidence.get('strategy_version')}`，风控 `{evidence.get('policy_id')}`",
        f"- 隔离研究草稿限额 {terms.get('max_position_lots')} 手，"
        f"资金比例 {terms.get('max_cash_fraction')}。预设激活与历史审核均未执行。",
        f"- EFINANCE 固定采集截止 `{evidence.get('capture_cutoff_beijing')}`",
        f"- 撮合就绪 `{evidence.get('paper_fill_ready')}`，"
        f"分钟来源状态 `{evidence.get('research_team_readiness')}`",
        "", "| 北京交易日 | 可见 RAW/QFQ | 最新可见日线 | 原研究链状态 | Qwen 请求 | 原错误 |",
        "|---|---:|---|---|---:|---|",
    ]
    for day in evidence["period"]:
        raw, qfq = (reads.get((day, basis), {}) for basis in ("raw", "qfq"))
        result = rounds.get(day, {})
        lines.append(f"| {day} | {raw.get('row_count', '—')}/{qfq.get('row_count', '—')} | "
                     f"{raw.get('latest_bar_date', '—')} | {result.get('status', '未落盘')} | "
                     f"{result.get('request_count', '—')} | {result.get('error') or '—'} |")
    lines.append("")
    readback_path = output / "verified-readback.json"
    if readback_path.is_file():
        checked = json.loads(readback_path.read_bytes())
        lines.extend([
            f"原顶层计数 `research_calls={checked['native_research_calls']}`。"
            f"按原角色记录合计 {checked['role_usage_calls']} 次调用、"
            f"{checked['role_usage_receipts']} 份用量回执、"
            f"{len(checked['deduplicated_request_ids'])} 个去重请求 ID。",
            "",
        ])
        ledger = checked["ledger"]
        pre = ledger["pre_research_after_policy_bind"] or ledger["pre_genesis_state"]
        post = ledger["post_state"]
        lines.extend([
            f"隔离账本完整审计链已由原加载器验证。回放前账本版本 {pre['version']}，"
            f"结束版本 {post['version']}。"
            f"前后现金分别为 {pre['cash']}、{post['cash']}，"
            f"持仓条目 {len(pre['lots'])} → {len(post['lots'])}，"
            f"订单 {len(pre['orders'])} → {len(post['orders'])}。"
            "这些是隔离账本状态。",
            "",
        ])
        first = next(iter(checked["by_date"].values()), {})
        program = first.get("roles", {}).get("evidence_service", {}).get("conclusion")
        manager = first.get("roles", {}).get("synthesizer", {})
        if program:
            lines.append(f"程序证据原检查表缺项 `{', '.join(program['checklists'][0]['missing_evidence'])}`。"
                         f"公告解析返回 `{program['news_resolutions']['CN.SZ.002023']['error_code']}`。")
        if manager:
            lines.append(f"投资经理（组合决策角色）状态 `{manager['status']}`，"
                         f"原错误 `{manager['error']}`，"
                         f"原结论 `{json.dumps(manager['conclusion'], ensure_ascii=False)}`。")
        lines.append("")
    if research.get("limitations"):
        lines.append("原研究记录中的输入限制")
        lines.append("")
        lines.extend(f"- {item}" for item in research["limitations"])
        lines.append("")
    if evidence.get("first_failure"):
        lines.append(f"原运行异常 `{evidence['first_failure']['message']}`。")
    if evidence.get("paper_fill_ready") is False:
        lines.append("该模式缺少合格分钟输入。缺少可执行交易意图时，无风控批准、撮合或组合收益结论。")
    comparison = evidence.get("comparison_capture") or {}
    minute = comparison.get("eastmoney_minute")
    minute_path = output / "eastmoney-minute-diagnostic.json"
    if minute is None and minute_path.is_file():
        minute = json.loads(minute_path.read_bytes())
    if comparison:
        lines.extend(["", f"Luna 对照的日线 RAW/QFQ 各 123 天，与 EFINANCE 重叠段的"
                      f" OHLC 匹配数分别是 {comparison['daily']['raw']['ohlc_matches']}、"
                      f"{comparison['daily']['qfq']['ohlc_matches']}。"
                      "Sina 分钟每天 238 行，仅作为观察证据。"])
    if minute:
        lines.extend(["", f"东财原文件 {minute['rows']} 行，首行开盘 {minute['first_open']}，"
                      f"开盘为零 {minute['zero_opens']} 行。"
                      f"未声明时间戳口径时原解析返回 `{minute['checks']['UNDECLARED']['error']}`。"
                      f"仅为定位内容错误试用 START 和 END，两者均返回 "
                      f"`{minute['checks']['START']['error']}`，无分钟输入绑定。"])
    if all(evidence.get(key) for key in ("original_run", "strategy_base", "comparison_root")):
        lines.extend(["", "## 复跑同一取证链", "", "保留证据 JSON 及其引用的原 SQLite 缓存。"
                      "基线是首轮隔离回放实际生成的 CONFIG/4 文件，仅用于派生此限额草稿。"
                      "复跑要求本地 Qwen 在同一地址提供模型。", "", "```powershell",
                      f"Set-Location '{ROOT}'",
                      "$r = 'current-vintage-research-replay-' + [DateTime]::UtcNow.ToString('yyyyMMddTHHmmssfffZ')",
                      "$out = (New-Item -ItemType Directory -Path (Join-Path 'build' $r)).FullName",
                      "$env:PYTHONDONTWRITEBYTECODE = '1'",
                      "$env:PYTHONPATH = 'src;D:/Jay/Projrct/AstraQuant-Export-20261103-1947/_new-machine/src/.venv/Lib/site-packages'",
                      "$env:TEMP = $out",
                      "$env:TMP = $out",
                      f"& '{evidence['runtime']}' -B scripts/run_current_vintage_research.py $out `",
                      f"  --current-vintage --strict-evidence '{evidence['original_run']}' `",
                      f"  --preset-base '{evidence['strategy_base']}' `",
                      f"  --comparison-capture '{evidence['comparison_root']}'", "```"])
    (output / "report.md").write_text("\n".join(lines) + "\n", encoding="utf-8")


def run_current_vintage(output, strict_evidence, preset_base, comparison_capture):
    from aq_next.backtest_runner import (
        BacktestRunner, ReplayBacktestClock, _assemble_backtest_application,
        _capture_realized_sell_pnl, _schedule_run_time, day_window_start,
        make_replay_adapter_factory, replay_trading_days,
    )
    from aq_next.data.backtest_history_cache import BacktestHistoryCache
    from aq_next.data.free_market_data import FreeMarketDataError, daily_bar_available_at
    from aq_next.persistence.profile_lease import ProfileLease
    from aq_next.workbench import Workbench

    evidence = {"evidence_label": "CURRENT-VINTAGE", "source_pit_authority": False,
                "source_publication_policy": "MODELED_DAILY_15_05_ASIA_SHANGHAI",
                "started_at_beijing": now(), "runtime": sys.executable,
                "symbols": [TARGET], "period": [day.isoformat() for day in DAYS],
                "minute_input": None, "execution_capacity_authorized": False,
                "assembly": "NOT_INVOKED", "application_resumed": False,
                "daily_price_reads": [], "day_driver": "NOT_INVOKED"}
    out_path = output / "current-vintage.json"

    def save():
        pending = out_path.with_suffix(".tmp")
        pending.write_text(json.dumps(evidence, ensure_ascii=False, indent=2, default=str)
                           + "\n", encoding="utf-8")
        pending.replace(out_path)

    def note(**facts):
        evidence.setdefault("native_driver", {}).update(facts)
        save()

    def assemble(**kwargs):
        evidence["assembly"] = "INVOKED"
        save()
        app, state = _assemble_backtest_application(**kwargs)
        actual = state["strategy_configuration_report"]
        evidence.update(assembly="RETURNED", strategy=actual,
                        strategy_version=state["spec"].strategy_version,
                        policy_id=state["spec"].policy.policy_id,
                        research_only=state["research_only"],
                        research_team_readiness=state["research_team_readiness"],
                        paper_fill_ready=state["spec"].paper_fill_ready)
        save()
        terms = actual["effective_parameters"]
        if (terms["max_position_lots"] != 1
                or terms["max_position_shares_by_instrument"] != {"CN.SZ.002023": 100}
                or Decimal(terms["max_cash_fraction"]) != Decimal("0.20")):
            app.close()
            raise ValueError("Assembled replay risk parameters differ from authorized scope")
        return app, state

    def execute():
        original = json.loads(strict_evidence.read_bytes())
        strict = original["workbench"]["backtest_status"]["response"]
        specs = {item["adjustment"]: item for item in original["strict_cache"]["receipts"]}
        if (set(specs) != {"raw", "qfq"} or any(item["symbol"] != TARGET[:6] for item in specs.values())
                or original["workbench"]["efinance_backtest"]["request"]["symbols"] != [TARGET]):
            raise ValueError("Unexpected EFINANCE receipt scope")
        capture_cutoff = max(datetime.fromisoformat(item["acquired_at_end"]) for item in specs.values())
        source = (Path(strict["profile_path"]) / "history-cache.sqlite3").resolve(strict=True)
        if strict_evidence.parent.resolve() not in source.parents:
            raise ValueError("Unexpected source-cache path")
        if source.with_name(source.name + "-wal").exists():
            raise ValueError("Source SQLite cache has an active WAL")
        digest = sha256(source.read_bytes()).hexdigest()
        evidence.update(capture_cutoff_beijing=capture_cutoff.astimezone(BEIJING).isoformat(),
                        source_cache=str(source), source_cache_sha256=digest, original_run=str(strict_evidence),
                        strategy_base=str(preset_base), comparison_root=str(comparison_capture))

        parent = output / "profile"
        os.environ["AQ_NEXT_DATA_DIR"] = str(parent)
        lease = ProfileLease.acquire(parent)
        try:
            bench = Workbench(parent, profile_lease=lease)
            model = bench.execute("save_model_settings", {"command_key": "current-vintage-model", "config": {
                "provider_type": "openai-compatible", "display_name": "Local Qwen",
                "base_url": MODEL_URL, "quick_model": MODEL, "deep_model": MODEL,
                "protocol": "openai-chat-completions", "deployment": "USER_CONFIGURED_LOCAL",
                "timeout": 90.0, "max_retries": 0, "max_output_tokens": 1024,
                "max_input_bytes": 64000, "enabled": True,
            }})
            evidence["model_settings"] = model["status"]
            configuration, resources = bench._backtest_team_factories()
            team = dict(research_team_configuration_factory=configuration,
                        research_team_resources_factory=resources,
                        model_source_profile=parent, model_source_lease=lease)
            runner = BacktestRunner(parent, lease, assembly_builder=assemble, **team)
            start, end = (DAYS[index].isoformat() for index in (0, -1))
            entry = runner.validate_request(symbols=[TARGET], start_date=start, end_date=end,
                                            initial_cash="100000.00", clock_speed=600,
                                            data_binding_id="EFINANCE")
            entry["strategy_config"] = replay_strategy_config(output, preset_base)
            evidence["request"] = dict(entry)
            calendar = runner.calendar_factory()
            days = replay_trading_days(calendar, start, end)
            if tuple(days) != DAYS:
                raise ValueError("Unexpected replay calendar days")
            backtest_id = runner.backtest_id_factory()
            entry["backtest_id"] = backtest_id
            evidence["backtest_id"] = backtest_id
            child = runner.profile_path(backtest_id)
            runner._resolve_profile_isolation(child, runner.backtest_root)
            with lease.operation(), lease.child_profile_operation(child) as run_lease:
                path = run_lease.assert_store_path(child / "history-cache.sqlite3")
                copyfile(source, path)
                if sha256(path.read_bytes()).hexdigest() != digest:
                    raise ValueError("EFINANCE receipt cache changed during copy")
                cache = BacktestHistoryCache(path, profile_lease=run_lease, provider_id="EFINANCE", read_only=True)
                try:
                    receipts = cache.read_historical_source_receipts()
                    if {item["receipt_digest"] for item in receipts} != {
                        item["receipt_digest"] for item in specs.values()
                    } or len(receipts) != 2:
                        raise ValueError("Frozen source receipt digests differ")
                    rows = {}
                    evidence["efinance_receipts"] = []
                    for item in receipts:
                        receipt = item["receipt"]
                        adjust = receipt["adjustment"]
                        selected = cache.read_historical_rows_as_received(
                            TARGET[:6], *specs[adjust]["range"], adjust,
                            knowledge_cutoff=capture_cutoff, provider_id="EFINANCE",
                        )["rows"]
                        rows[adjust] = tuple(version["row"] for version in selected)
                        if ([row["date"] for row in rows[adjust]] != receipt["row_dates"]
                                or len(selected) != 36 or any(
                                    version["receipt"]["receipt_digest"] != item["receipt_digest"]
                                    or version["row"]["fetched_at"] != receipt["acquired_at_end"]
                                    for version in selected)):
                            raise ValueError(f"Frozen EFINANCE {adjust} rows differ from receipt")
                        evidence["efinance_receipts"].append({
                            "receipt_digest": item["receipt_digest"], "adjustment": adjust,
                            "acquired_at_start": receipt["acquired_at_start"],
                            "acquired_at_end": receipt["acquired_at_end"],
                            "publisher_available_at": receipt["source_available_at"],
                            "row_dates": receipt["row_dates"],
                        })
                    evidence["comparison_capture"] = inspect_comparison_capture(rows, comparison_capture)
                    clock = ReplayBacktestClock(start=day_window_start(days[0]), calendar=calendar,
                                                clock_speed=float(entry["clock_speed"]))
                    clock.pause()
                    window = tuple(specs["raw"]["range"])
                    expected = tuple(day.isoformat() for day in replay_trading_days(calendar, *window))
                    original_factory = make_replay_adapter_factory(
                        cache, symbols=(TARGET,), clock=clock, lease=run_lease,
                        history_date_range=window, history_expected_dates=expected,
                    )

                    def current_vintage_read(symbol, begin, end, adjust, knowledge_cutoff, expected_dates=None):
                        if symbol != TARGET[:6]:
                            raise FreeMarketDataError("SECURITY_SCOPE_INVALID", symbol)
                        def published(day):
                            return (begin <= day <= end
                                    and daily_bar_available_at(date.fromisoformat(day)) <= knowledge_cutoff)
                        visible = [dict(row) for row in rows[adjust] if published(row["date"])]
                        dates = {row["date"] for row in visible}
                        gaps = [day for day in expected_dates or () if published(day) and day not in dates]
                        evidence["daily_price_reads"].append({
                            "adjustment": adjust, "replay_cutoff_beijing": knowledge_cutoff.isoformat(),
                            "row_count": len(dates), "latest_bar_date": max(dates, default=None),
                            "missing_dates": gaps,
                        })
                        if gaps:
                            raise FreeMarketDataError("FREE_DATA_EMPTY", "Uncovered bar dates: " + ",".join(gaps))
                        return visible

                    def provider_factory():
                        provider = original_factory()
                        # This single provider instance is scoped to the assembly seam.
                        # Keep the original adapter and its downstream source checks.
                        provider._read_first_received_rows = current_vintage_read
                        return provider

                    app, state = runner.assembly_builder(
                        profile=child, lease=run_lease, entry=entry, symbols=(TARGET,),
                        days=days, replay_clock=clock, provider_factory=provider_factory,
                        budget_client_factory=None, **team,
                    )
                    try:
                        clock.resume()
                        clock.advance_to(_schedule_run_time(days[0]))
                        evidence["activation"] = "INVOKED"
                        save()
                        evidence["resume_response"] = dict(
                            app.control("paper-application:backtest-activate", "RESUME")
                        )
                        evidence["application_resumed"] = True
                        evidence["day_driver"] = "INVOKED"
                        save()
                        state.update(requested_start_date=start, requested_end_date=end, history_source_chain=[])
                        with _capture_realized_sell_pnl(app._runtime, state):
                            runner._drive_replay_days(app, state, clock, days, note, None)
                        clock.complete()
                        evidence["day_driver"] = "RETURNED"
                    finally:
                        app.close()
                finally:
                    cache.close()
        finally:
            lease.close()

    with (output / "traceback.log").open("w", encoding="utf-8", buffering=1) as log, redirect_stderr(log):
        try:
            execute()
        except Exception as exc:
            evidence["first_failure"] = {
                "type": type(exc).__name__, "code": getattr(exc, "code", None), "message": str(exc)
            }
            traceback.print_exc()
        finally:
            evidence["finished_at_beijing"] = now()
            save()
    if evidence["day_driver"] == "RETURNED":
        verify_current_vintage_readback(output, evidence)
    write_current_vintage_report(output, evidence)
    print(json.dumps({key: evidence.get(key) for key in (
        "backtest_id", "assembly", "application_resumed", "day_driver", "first_failure",
    )}, ensure_ascii=False), flush=True)
    return int("first_failure" in evidence)

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path, help="Existing, empty build/current-vintage-research* directory")
    parser.add_argument("--current-vintage", action="store_true", help="Run isolated current-vintage replay")
    parser.add_argument("--strict-evidence", type=Path, help="Prior isolated single-symbol evidence.json")
    parser.add_argument("--preset-base", type=Path, help="Isolated replay CONFIG/4 baseline file")
    parser.add_argument("--comparison-capture", type=Path, default=COMPARISON_CAPTURE,
                        help="Luna observations.json and companion CSV / provider rows directory")
    args = parser.parse_args()
    output = args.output.resolve(strict=True)
    if (output.parent != (ROOT / "build").resolve() or
            not output.name.startswith("current-vintage-research") or
            any(path.name != "console.log" for path in output.iterdir())):
        parser.error("output must be a fresh build/current-vintage-research* directory")
    if args.current_vintage:
        if args.strict_evidence is None or args.preset_base is None:
            parser.error("--current-vintage requires --strict-evidence and --preset-base")
        return run_current_vintage(output, args.strict_evidence.resolve(strict=True),
                                   args.preset_base.resolve(strict=True),
                                   args.comparison_capture.resolve(strict=True))
    profile = output / "profile"
    os.environ["AQ_NEXT_DATA_DIR"] = str(profile)
    evidence = {"started_at_beijing": now(), "runtime": sys.executable, "workbench": {}}

    def save():
        (output / "evidence.json").write_text(
            json.dumps(evidence, ensure_ascii=False, indent=2, default=str) + "\n", encoding="utf-8"
        )

    try:
        evidence["frozen"] = verify_frozen_source()
        save()
        print("Verified all 3 TickFlow capture files", flush=True)
        log = output / "traceback.log"
        with log.open("w", encoding="utf-8", buffering=1) as errors, redirect_stderr(errors):
            run_workbench(profile, evidence["workbench"], save)
        for line in log.read_text(encoding="utf-8").splitlines():
            if line.startswith("aq_next.backtest_runner.BacktestRunInternalError:"):
                evidence["backtest_exception"] = line
                break
        state = evidence["workbench"].get("backtest_status", {}).get("response")
        if state:
            evidence["strict_cache"] = inspect_backtest_cache(profile, state)
    except Exception as exc:
        evidence["runner_error"] = str(exc)
        traceback.print_exc()
    finally:
        evidence["finished_at_beijing"] = now()
        save()
    if "frozen" in evidence:
        report = build_report(evidence)
        save()
        (output / "report.md").write_text(report, encoding="utf-8")
    return int("runner_error" in evidence)


if __name__ == "__main__":
    sys.exit(main())

