"""Paper-account unit NAV, attribution and research-only price indicators."""
import csv
from collections import defaultdict, deque
from contextlib import closing
from datetime import date
from decimal import Decimal as D, ROUND_HALF_UP
from io import StringIO
import math
import json
import secrets
import sqlite3
from threading import Lock, Thread
from time import monotonic
from pathlib import Path
from statistics import mean, stdev

CENT = D(".01")
BENCHMARKS = ("000300.SH", "000905.SH", "399006.SZ")


class RiskScanJournal:
    """One bounded writer per account; review and shutdown can wait for it."""

    def __init__(self, path):
        self.path = path
        self.session = secrets.token_hex(8)
        self.lock = Lock()
        self.pending = deque()
        self.writer = None
        self.closed = False
        self.write_failed = False
        self.import_lock = Lock()
        self.gaps = deque(maxlen=32)
        self.recent = deque(maxlen=32)

    def submit(self, row):
        with self.lock:
            if self.closed:
                return False
            key = (row["ledger_generation"], row["trade_day"])
            if len(self.pending) >= 256:
                self.gaps.append(key)
                return False
            self.pending.append(row)
            self.recent.append(row)
            if self.writer is None:
                self.writer = Thread(target=self._drain, name="aqn-sandbox-risk-scans", daemon=True)
                try:
                    self.writer.start()
                except RuntimeError:
                    self.writer = None
                    self.gaps.append(key)
                    self.pending.clear()
                    return False
            return True

    def flush_and_close(self, timeout=15.0) -> bool:
        deadline = monotonic() + timeout
        with self.lock:
            self.closed = True
            worker = self.writer
        if worker is not None:
            worker.join(max(0.0, deadline - monotonic()))
        if not self.import_lock.acquire(timeout=max(0.0, deadline - monotonic())):
            return False
        self.import_lock.release()
        with self.lock:
            return self.writer is None and not self.pending and not self.write_failed

    def _drain(self):
        while True:
            with self.lock:
                if not self.pending:
                    self.writer = None
                    return
                batch = list(self.pending)
                self.pending.clear()
                gaps = set(self.gaps)
            try:
                self.path.parent.mkdir(parents=True, exist_ok=True)
                with closing(sqlite3.connect(self.path, timeout=0)) as db, db:
                    self._ensure(db)
                    db.executemany("INSERT INTO scans(generation,day,session,gap,payload) VALUES (?,?,?,?,?)", [
                        (r["ledger_generation"], r["trade_day"], self.session,
                         (r["ledger_generation"], r["trade_day"]) in gaps, json.dumps(r, ensure_ascii=False))
                        for r in batch])
                    db.execute("DELETE FROM scans WHERE seq <= (SELECT MAX(seq)-2048 FROM scans)")
            except (sqlite3.Error, OSError, TypeError, ValueError) as exc:
                with self.lock:
                    self.write_failed = True
                    self.gaps.extend((r["ledger_generation"], r["trade_day"]) for r in batch)
                import logging
                logging.getLogger(__name__).warning("Sandbox risk scan journal unavailable: %s", type(exc).__name__)

    @staticmethod
    def _ensure(db):
        db.execute("CREATE TABLE IF NOT EXISTS scans(seq INTEGER PRIMARY KEY, generation INTEGER, "
                   "day TEXT, session TEXT, gap INTEGER, payload TEXT)")

    def import_legacy(self, rows):
        """Use stable negative sequence numbers so retrying the import preserves old-to-new ordering."""
        with self.import_lock:
            if self.closed:
                return False
            return self._import_legacy(rows)

    def _import_legacy(self, rows):
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            with closing(sqlite3.connect(self.path, timeout=0)) as db, db:
                self._ensure(db)
                recent = rows[-2048:]
                for i, r in enumerate(recent):
                    db.execute("INSERT OR IGNORE INTO scans VALUES(?,?,?,?,?,?)",
                               (i-len(recent), 1, r["trade_day"], self.session, len(rows) > len(recent),
                                json.dumps({**r, "ledger_generation": 1}, ensure_ascii=False)))
                db.execute("DELETE FROM scans WHERE seq NOT IN (SELECT seq FROM scans ORDER BY seq DESC LIMIT 2048)")
            return True
        except (OSError, sqlite3.Error):
            return False

    def generations(self, day):
        if not self.path.is_file():
            return []
        try:
            with closing(sqlite3.connect(self.path.as_uri() + "?mode=ro", uri=True, timeout=0)) as db:
                return [r[0] for r in db.execute("SELECT DISTINCT generation FROM scans WHERE day=?", (day,))]
        except (OSError, sqlite3.Error):
            return []

    def projection(self):
        with self.lock:
            if self.recent:
                return list(self.recent)
        if not self.path.is_file():
            return []
        try:
            with closing(sqlite3.connect(self.path.as_uri() + "?mode=ro", uri=True, timeout=0)) as db:
                rows = db.execute("SELECT payload FROM scans ORDER BY seq DESC LIMIT 32").fetchall()
            return [json.loads(r[0]) for r in reversed(rows)]
        except (OSError, ValueError, sqlite3.Error):
            return []

    def read_day(self, generation, day):
        with self.lock:
            worker = self.writer
        if worker:
            worker.join(0.25)
        with self.lock:
            gap = (generation, day) in self.gaps or self.writer is not None
        if not self.path.is_file():
            return [], True
        try:
            with closing(sqlite3.connect(self.path.as_uri() + "?mode=ro", uri=True, timeout=0)) as db:
                rows = db.execute("SELECT seq,session,gap,payload FROM scans WHERE generation=? AND day=? ORDER BY seq",
                                  (generation, day)).fetchall()
                oldest = db.execute("SELECT min(seq) FROM scans").fetchone()[0]
            # Missing earlier rows and an unobserved shutdown tail cannot certify a continuous interval.
            gap = gap or any(r[1] != self.session or r[2] for r in rows) or bool(rows and rows[0][0] == oldest and oldest > 1)
            return [json.loads(r[3]) for r in rows], bool(gap or not rows)
        except (OSError, ValueError, sqlite3.Error):
            return [], True


def close_profile_risk_scans(profile_root, timeout) -> bool:
    from aq_next.sandbox_multi_agent import _SCAN_JOURNALS, _STORE_LOCKS_GUARD, _WORKERS, _WORKERS_LOCK

    deadline = monotonic() + timeout
    root = Path(profile_root).resolve()
    with _WORKERS_LOCK:
        workers = [(key, worker) for key, worker in _WORKERS.items() if worker.profile_root == root]
    for key, worker in workers:
        worker.stop(timeout=max(0.0, deadline - monotonic()))
        for thread in (worker._thread, worker._strategy_thread):
            if thread is not None and thread.is_alive():
                thread.join(max(0.0, deadline - monotonic()))
                if thread.is_alive():
                    return False
        with _WORKERS_LOCK:
            if worker.running:
                return False
            if _WORKERS.get(key) is worker:
                del _WORKERS[key]
    with _STORE_LOCKS_GUARD:
        journals = [(path, journal) for path, journal in _SCAN_JOURNALS.items()
                    if path.parent == root / "local-sandbox-paper"]
    drained = True
    for path, journal in journals:
        if not journal.flush_and_close(max(0.0, deadline - monotonic())):
            drained = False
            continue
        with _STORE_LOCKS_GUARD:
            if _SCAN_JOURNALS.get(path) is journal:
                del _SCAN_JOURNALS[path]
    return drained


def market_values(state):
    return [(D(p.get("last_price") or p["avg_cost"]) * p["quantity"]).quantize(CENT, rounding=ROUND_HALF_UP)
            for p in state["positions"].values()]


def equity(state):
    return D(state["cash"]) + D(state["reserved_cash"]) + sum(market_values(state))


def record_nav(state):
    value = equity(state)
    nav = state.setdefault("nav_history", {"units": str(value), "last_nav": "1", "days": {}})
    units = D(nav["units"])
    if units:
        nav["last_nav"] = str(value / units)
    nav["days"][state["sandbox_day"]] = {"equity": str(value), "nav": nav["last_nav"]}


def rebase_cash_flow(state, delta):
    record_nav(state)
    nav = state["nav_history"]
    # Recompute from equity to avoid residual units on a full withdrawal.
    nav["units"] = str((equity(state) + D(delta)) / D(nav["last_nav"]))


def ema(values, period):
    values = list(map(D, values))
    result = [None] * len(values)
    if period < 1:
        raise ValueError("EMA_PERIOD_INVALID")
    if len(values) >= period:
        result[period - 1] = sum(values[:period]) / period
        weight = D(2) / (period + 1)
        for i in range(period, len(values)):
            result[i] = result[i-1] + weight * (values[i] - result[i-1])
    return result


def macd(values):
    fast, slow = ema(values, 12), ema(values, 26)
    diff = [f-s if s is not None else None for f, s in zip(fast, slow)]
    signal = [None] * min(25, len(diff)) + ema(diff[25:], 9)
    return {"dif": diff, "dea": signal, "histogram": [2*(d-s) if s is not None else None for d,s in zip(diff,signal)]}


def _wilder(values, period):
    if period < 1:
        raise ValueError("INDICATOR_PERIOD_INVALID")
    result = [None] * len(values)
    if len(values) >= period:
        result[period-1] = sum(values[:period]) / period
        for i in range(period,len(values)):
            result[i] = (result[i-1]*(period-1) + values[i])/period
    return result


def rsi(values, period=14):
    values = list(map(D, values))
    changes = [b-a for a,b in zip(values, values[1:])]
    up = _wilder([max(D(0), n) for n in changes], period)
    down = _wilder([max(D(0), -n) for n in changes], period)
    return [None] * min(1,len(values)) + [
        (100*g/(g+l) if g+l else D(50)) if g is not None else None for g,l in zip(up,down)]


def boll(values, period=20, deviations=2):
    values = list(map(D, values))
    if period < 1:
        raise ValueError("INDICATOR_PERIOD_INVALID")
    result = [None] * len(values)
    for end in range(period, len(values)+1):
        window = values[end-period:end]
        mid = sum(window)/period
        distance = D(deviations)*(sum((v-mid)**2 for v in window)/period).sqrt()
        result[end-1] = {"middle": mid, "upper": mid+distance, "lower": mid-distance}
    return result


def atr(bars, period=14):
    ranges = []
    previous = None
    for bar in bars:
        high, low, close = (D(bar[k]) for k in ("high","low","close"))
        ranges.append(high-low if previous is None else max(high-low, abs(high-previous), abs(low-previous)))
        previous = close
    return _wilder(ranges, period)


def atr_stop_distance(bars, multiple=2, period=14):
    values = atr(bars, period)
    return D(multiple)*values[-1] if values and values[-1] is not None else None


def _round_trips(state):
    inventory = defaultdict(int)
    pnl = defaultdict(D)
    closed = []
    actions = defaultdict(list)
    for action in state.get("corporate_actions", {}).values():
        actions[action["after_fill_count"]].append(action)
    fills = state.get("fills", [])
    for index in range(len(fills)+1):
        for event in actions[index]:
            inventory[event["symbol"]] += event["added_quantity"]
            pnl[event["symbol"]] += D(event["realized_pnl"])
        if index == len(fills):
            break
        fill = fills[index]
        symbol = fill["symbol"]
        inventory[symbol] += fill["quantity"] if fill["side"] == "BUY" else -fill["quantity"]
        pnl[symbol] += D(fill["realized_pnl"])
        if inventory[symbol] == 0:
            closed.append(pnl.pop(symbol))
    return closed


def benchmark_closes(symbol, days, *, with_status=False):
    """Fetch only the three named index instruments, over the observed NAV window."""
    import json
    from http.client import HTTPException
    from urllib.parse import urlencode
    from aq_next.data.market_transport import open_market_url

    if symbol not in BENCHMARKS:
        raise ValueError("SANDBOX_BENCHMARK_INVALID")
    if len(days) < 2:
        return ({}, None, "INSUFFICIENT_NAV_DAYS") if with_status else {}
    code, exchange = symbol.split(".")
    instrument = exchange.lower() + code
    params = urlencode({"param": f"{instrument},day,{min(days)},{max(days)},640,"})
    url = "https://proxy.finance.qq.com/ifzqgtimg/appstock/app/newfqkline/get?" + params
    try:
        with open_market_url(url, timeout=3) as response:
            payload = json.loads(response.read(1024*1024))
        rows = payload["data"][instrument]["day"]
        prices = {row[0]: str(row[2]) for row in rows
                  if row[0] in days and math.isfinite(float(row[2])) and float(row[2]) > 0}
    except (OSError, HTTPException, ValueError, KeyError, TypeError, IndexError):
        return ({}, None, "ALL_BENCHMARK_SOURCES_UNAVAILABLE") if with_status else {}
    if with_status:
        return prices, "TENCENT" if prices else None, None if prices else "NO_VALID_BENCHMARK_CLOSES"
    return prices


def analytics_with_benchmark(state, benchmark="000300.SH", include_benchmark=True):
    days = state.get("nav_history", {}).get("days", {})
    prices, source, reason = (benchmark_closes(benchmark, days, with_status=True)
                              if include_benchmark else ({}, None, "BENCHMARK_DISABLED"))
    return analytics(state, benchmark, prices, benchmark_source=source, benchmark_unavailable_reason=reason)


def risk_checkpoint(snapshot):
    if snapshot is None:
        return None
    return {key: snapshot[key] for key in ("ledger_generation", "total_equity", "net_cash_flows", "unrealized_pnl",
                                          "fill_count", "corporate_action_ids", "cash_adjustment_ids") if key in snapshot}


def _interval_attribution(start, end, fills, actions):
    item = {"status": "未解释", "contributions": []}
    if not start or not end or start.get("ledger_generation", 1) != end.get("ledger_generation", 1):
        return item
    lo, hi = start["fill_count"], end["fill_count"]
    if not 0 <= lo <= hi <= len(fills):
        return item
    journal = fills[lo:hi]
    if any(fill.get("ledger_generation", 1) != start.get("ledger_generation", 1) for fill in journal):
        return item
    action_ids = set(end["corporate_action_ids"]) - set(start["corporate_action_ids"])
    if not action_ids.issubset(actions):
        return item
    corporate = [actions[key] for key in sorted(action_ids)]
    realized = sum((D(f["realized_pnl"]) for f in journal if f.get("realized_pnl") is not None), D(0))
    fees = sum((D(f["fees"]["total"]) for f in journal), D(0))
    corporate_pnl = sum((D(a["realized_pnl"]) for a in corporate), D(0))
    unrealized = D(end["unrealized_pnl"]) - D(start["unrealized_pnl"])
    flow = D(end["net_cash_flows"]) - D(start["net_cash_flows"])
    change = D(end["total_equity"]) - D(start["total_equity"])
    residual = change - realized - unrealized - corporate_pnl - flow
    item.update(equity_change=str(change), realized_pnl=str(realized), unrealized_change=str(unrealized),
                fees_included=str(fees), corporate_pnl=str(corporate_pnl), corporate_actions=corporate,
                net_cash_flow=str(flow), unexplained=str(residual))
    item["cash_adjustment_ids"] = sorted(set(end.get("cash_adjustment_ids", [])) - set(start.get("cash_adjustment_ids", [])))
    item["unexplained_components"] = [key for key, present in (
        ("unrealized_change", unrealized), ("corporate_actions", corporate),
        ("net_cash_flow", flow or item["cash_adjustment_ids"]), ("residual", residual),
    ) if present]
    complete = all(f.get("realized_pnl") is not None for f in journal)
    item["status"] = "已核对" if complete and residual == 0 else "未解释"
    for fill in journal:
        ref = fill.get("trusted_decision_ref")
        item["contributions"].append({"fill_id": fill["fill_id"], "order_id": fill["order_id"], "symbol": fill["symbol"],
                                      "decision_ref": ref, "realized_pnl": fill.get("realized_pnl"),
                                      "status": "待核对决策" if ref and fill.get("realized_pnl") is not None else "未解释"})
    return item


def _observed_drawdown(rows, fills, actions):
    peak_ref = peak_point = None
    previous_peak = None
    worst = D(-1)
    selected = {"status": "未解释", "contributions": []}
    for row in rows:
        peak, point = row["high_water_mark"], row["checkpoint"]
        if peak != previous_peak:
            peak_ref = peak_point = None
            previous_peak = peak
        if not point or not peak.get("equity") or D(peak["equity"]) <= 0:
            continue
        loss = D(peak["equity"]) - D(point["total_equity"]) + D(point["net_cash_flows"]) - D(peak["net_cash_flows"])
        if loss == 0:
            peak_ref, peak_point = row["receipt_ref"], point
        pct = max(D(0), loss) / D(peak["equity"])
        if pct > worst:
            worst = pct
            selected = _interval_attribution(peak_point if loss >= 0 else point, point, fills, actions)
            selected.update(peak_ref=peak_ref if loss >= 0 else row["receipt_ref"], trough_ref=row["receipt_ref"],
                            drawdown_pct=str((pct*100).quantize(CENT)))
    return selected


def segment_attribution(scans, snapshot, fills, actions, active_segment):
    """Compare witnessed checkpoints only; retain an explicit gap across re-anchors."""
    segments = {}
    for scan in scans:
        segments.setdefault(scan["segment_id"], []).append(scan)
    result = []
    for segment, rows in segments.items():
        first, last = rows[0], rows[-1]
        points = list(rows)
        if segment == active_segment:
            points.append({"receipt_ref": "EOD-" + snapshot["sandbox_day"], "checkpoint": risk_checkpoint(snapshot),
                           "high_water_mark": last["high_water_mark"]})
        item = _interval_attribution(first["checkpoint"], points[-1]["checkpoint"], fills, actions)
        item.update(segment_id=segment, start_receipt=first["receipt_ref"], end_receipt=points[-1]["receipt_ref"],
                    baseline=first["baseline"], high_water_mark=last["high_water_mark"],
                    drawdown=_observed_drawdown(points, fills, actions))
        if segment != active_segment:
            item["until_next_anchor"] = "未解释"
        result.append(item)
    return result


def uncovered_day_facts(day, segments, fills, actions, cash):
    known_fills = {r["fill_id"] for s in segments for r in s["contributions"]}
    known_actions = {r["action_id"] for s in segments for r in s.get("corporate_actions", [])}
    known_cash = {key for s in segments for key in s.get("cash_adjustment_ids", [])}
    return [*({"kind": "FILL", "fact_ref": f["fill_id"], "status": "未解释"} for f in fills
              if f["sandbox_day"] == day and f["fill_id"] not in known_fills),
            *({"kind": "CORPORATE_ACTION", "fact_ref": key, "status": "未解释"} for key, fact in actions.items()
              if fact["ex_date"] == day and key not in known_actions),
            *({"kind": "CASH_ADJUSTMENT", "fact_ref": key, "status": "未解释"} for key, fact in cash.items()
              if fact.get("sandbox_day") == day and key not in known_cash)]


def analytics(state, benchmark="000300.SH", benchmark_prices=None, *, benchmark_source=None,
              benchmark_unavailable_reason=None):
    if benchmark not in BENCHMARKS:
        raise ValueError("SANDBOX_BENCHMARK_INVALID")
    days = state.get("nav_history", {}).get("days", {})
    curve = [{"day": day, **days[day], "benchmark_nav": None, "benchmark_drawdown": None} for day in sorted(days)]
    prices = benchmark_prices or {}
    matched = [row for row in curve if prices.get(row["day"]) and D(str(prices[row["day"]])) > 0]
    if matched:
        base = D(str(prices[matched[0]["day"]]))
        benchmark_peak = 1.0
        for row in matched:
            row["benchmark_nav"] = float(D(str(prices[row["day"]]))/base)
            benchmark_peak = max(benchmark_peak, row["benchmark_nav"])
            row["benchmark_drawdown"] = 1 - row["benchmark_nav"] / benchmark_peak
    navs = [float(row["nav"]) for row in curve]
    dates = [date.fromisoformat(row["day"]) for row in curve]
    returns = [b/a-1 for a,b in zip(navs,navs[1:]) if a > 0]
    total = navs[-1]-1 if navs else None
    span = (dates[-1]-dates[0]).days if dates else 0
    cagr = math.expm1(math.log(navs[-1]) * 365.25/span) if span and navs[-1] > 0 and math.log(navs[-1])*365.25/span < 709 else None
    vol = stdev(returns)*math.sqrt(252) if len(returns)>=2 else None
    risk_free = 1.02**(1/252)-1
    excess = [v-risk_free for v in returns]
    downside = math.sqrt(mean(min(0,r)**2 for r in excess)*252) if len(excess)>=2 else None
    peak, peak_day, dd, start, trough = 1.0, (dates[0] if dates else None), 0.0, None, None
    for row, day, value in zip(curve, dates, navs):
        if value >= peak:
            peak, peak_day = value, day
        row["drawdown"] = 1 - value / peak
        if row["drawdown"] > dd:
            dd, start, trough, recovery_nav = row["drawdown"], peak_day, day, peak
    recovery = next((day for day,n in zip(dates,navs) if day>trough and n>=recovery_nav),None) if trough else None
    trips = _round_trips(state)
    gains, losses = sum(v for v in trips if v>0), -sum(v for v in trips if v<0)
    fees = D(state.get("total_fees", "0"))
    gross = D(state.get("realized_pnl","0")) + fees
    if state:
        for p in state["positions"].values():
            gross += D(p.get("last_price") or p["avg_cost"])*p["quantity"] - D(p.get("cost_basis") or D(p["avg_cost"])*p["quantity"])
    values = market_values(state) if state else []
    turnovers = sum(D(f["notional"]) for f in state.get("fills", []))
    average_equity = mean(float(row["equity"]) for row in curve) if curve else None
    alpha = (float(matched[-1]["nav"])/float(matched[0]["nav"])-matched[-1]["benchmark_nav"]) if len(matched)>=2 and float(matched[0]["nav"]) else None
    metrics = {"cumulative_return": total, "cagr": cagr, "annual_volatility": vol,
               "max_drawdown": dd if returns else None, "drawdown_start": str(start) if start else None,
               "drawdown_trough": str(trough) if trough else None, "drawdown_days": (trough-start).days if trough else None,
               "recovery_days": (recovery-trough).days if recovery else None,
               "sharpe": mean(excess)*252/vol if vol else None,
               "sortino": mean(excess)*252/downside if downside else None, "calmar": cagr/dd if dd and cagr is not None else None,
               "alpha": alpha, "round_trips": len(trips), "win_rate": sum(v>0 for v in trips)/len(trips) if trips else None,
               "profit_factor": float(gains/losses) if losses else None,
               "average_trade_pnl": float(mean(trips)) if trips else None,
               "turnover": float(turnovers)/(2*average_equity) if average_equity else None,
               "total_fees": str(fees), "fee_erosion": float(fees/gross) if gross>0 else None,
               "largest_position_weight": float(max(values)/equity(state)) if values and equity(state)>0 else None}
    if len(matched) < 2 and benchmark_unavailable_reason is None:
        benchmark_unavailable_reason = "INSUFFICIENT_COMMON_DAYS" if len(days) >= 2 else "INSUFFICIENT_NAV_DAYS"
    return {"curve": curve, "metrics": metrics, "benchmark": benchmark, "benchmark_unavailable": len(matched)<2,
            "benchmark_source": benchmark_source, "benchmark_unavailable_reason": benchmark_unavailable_reason,
            "broker_enabled": False, "live_enabled": False}


def csv_cell(value):
    text = "" if value is None else str(value)
    return "'" + text if text.lstrip().startswith(("=", "+", "-", "@")) or text.startswith(("\t","\r","\n")) else text


def export_report(report, fmt):
    if fmt == "csv":
        buf = StringIO(newline="")
        writer = csv.writer(buf)
        writer.writerow(("交易日","总权益","单位净值", report["benchmark"]))
        for row in report["curve"]:
            writer.writerow(csv_cell(row[k]) for k in ("day","equity","nav","benchmark_nav"))
        return {"filename":"sandbox-nav.csv","content":buf.getvalue(),"mime_type":"text/csv;charset=utf-8"}
    if fmt != "markdown":
        raise ValueError("SANDBOX_EXPORT_FORMAT_INVALID")
    lines = ["# 沙盒绩效复盘", "", "基准 "+report["benchmark"], "", "| 指标 | 数值 |","|---|---:|"]
    for key,value in report["metrics"].items():
        lines.append(f"| {key} | {value if value is not None else '样本不足'} |")
    return {"filename":"sandbox-review.md","content":"\n".join(lines)+"\n","mime_type":"text/markdown;charset=utf-8"}
