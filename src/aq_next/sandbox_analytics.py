"""Paper-account unit NAV, attribution and research-only price indicators."""
import csv
from collections import defaultdict
from datetime import date
from decimal import Decimal as D, ROUND_HALF_UP
from io import StringIO
import math
from statistics import mean, stdev

CENT = D(".01")
BENCHMARKS = ("000300.SH", "000905.SH", "399006.SZ")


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


def benchmark_closes(symbol, days):
    """Fetch only the three named index instruments, over the observed NAV window."""
    import json
    from http.client import HTTPException
    from urllib.parse import urlencode
    from aq_next.data.market_transport import open_market_url

    if symbol not in BENCHMARKS:
        raise ValueError("SANDBOX_BENCHMARK_INVALID")
    if len(days) < 2:
        return {}
    code, exchange = symbol.split(".")
    instrument = exchange.lower() + code
    params = urlencode({"param": f"{instrument},day,{min(days)},{max(days)},640,"})
    url = "https://proxy.finance.qq.com/ifzqgtimg/appstock/app/newfqkline/get?" + params
    try:
        with open_market_url(url, timeout=3) as response:
            payload = json.loads(response.read(1024*1024))
        rows = payload["data"][instrument]["day"]
        return {row[0]: str(row[2]) for row in rows if row[0] in days and math.isfinite(float(row[2])) and float(row[2])>0}
    except (OSError, HTTPException, ValueError, KeyError, TypeError, IndexError):
        return {}


def analytics(state, benchmark="000300.SH", benchmark_prices=None):
    if benchmark not in BENCHMARKS:
        raise ValueError("SANDBOX_BENCHMARK_INVALID")
    days = state.get("nav_history", {}).get("days", {})
    curve = [{"day": day, **days[day], "benchmark_nav": None} for day in sorted(days)]
    prices = benchmark_prices or {}
    matched = [row for row in curve if prices.get(row["day"]) and D(str(prices[row["day"]])) > 0]
    if matched:
        base = D(str(prices[matched[0]["day"]]))
        for row in matched:
            row["benchmark_nav"] = float(D(str(prices[row["day"]]))/base)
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
    for day, value in zip(dates, navs):
        if value >= peak:
            peak, peak_day = value, day
        if peak and 1-value/peak > dd:
            dd, start, trough, recovery_nav = 1-value/peak, peak_day, day, peak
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
    return {"curve": curve, "metrics": metrics, "benchmark": benchmark, "benchmark_unavailable": len(matched)<2,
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
