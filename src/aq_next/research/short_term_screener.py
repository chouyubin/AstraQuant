"""Bounded, fail-closed candidate research for the simulated Weixin workflow."""
from collections import Counter
from collections.abc import Mapping
from datetime import datetime, time, timedelta
from decimal import Decimal, InvalidOperation
import json
import re
from zoneinfo import ZoneInfo

from aq_next.execution.ashare_market_rules import MarketPhase, regular_auction_phase_at
from aq_next.execution.lot_rules import quantity_rule_for
from aq_next.home_conversation import contains_sensitive_home_text
from aq_next.persistence.ledger import LedgerError
from aq_next.sandbox_calendar import trading_day
from aq_next.sandbox_tool_middleware import canonical_research_symbol

_CN = ZoneInfo("Asia/Shanghai")
_MIN_AMOUNT = Decimal("200000000")
_MAX_QUOTE_AGE = timedelta(minutes=5)
_PRICE_PHASES = {MarketPhase.CONTINUOUS, MarketPhase.CLOSE_AUCTION}
_DATA_GAPS = {"INSUFFICIENT_QUOTE_EVIDENCE", "STALE_OR_OUT_OF_SESSION_QUOTE", "BOARD_RULE_UNAVAILABLE"}
_TOP = 18
_MAX_ITEMS = 5
_PICK = re.compile(r"(?:找|选|筛|挑|推荐).{0,10}(?:\d+|[一二两三四五])\s*(?:只|支).{0,12}(?:股|票|标的)")
_NUMBERS = {"一": 1, "二": 2, "两": 2, "三": 3, "四": 4, "五": 5}


def screening_size(goal):
    if not _PICK.search(goal) or not re.search(r"短线|短期|动量", goal):
        return None
    match = re.search(r"(\d+|[一二两三四五])\s*(?:只|支)", goal)
    if match is None:
        return None
    return max(1, min(_MAX_ITEMS, int(match[1]) if match[1].isdigit() else _NUMBERS[match[1]]))


def _number(value):
    try:
        number = Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError):
        return None
    return number if number.is_finite() else None


def _safe_label(value, limit=80):
    if not isinstance(value, str) or contains_sensitive_home_text(value):
        return ""
    return " ".join(value.split())[:limit]


def _date(value):
    try:
        return datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except (ValueError, TypeError, OverflowError):
        return None


def _quote_time_issue(value, now):
    point = _date(value)
    if not point or point.utcoffset() is None or now.utcoffset() is None or point > now:
        return "INSUFFICIENT_QUOTE_EVIDENCE"
    local, observation = now.astimezone(_CN), point.astimezone(_CN)
    if observation.date() != local.date():
        return "INSUFFICIENT_QUOTE_EVIDENCE"
    if trading_day(local.date()) is not True:
        return "STALE_OR_OUT_OF_SESSION_QUOTE"
    close = datetime.combine(local.date(), time(15), _CN)
    if local >= close:
        # After-hours research may use the closing window, not a morning tick.
        usable = close - _MAX_QUOTE_AGE <= observation <= close
    else:
        usable = (regular_auction_phase_at(local) in _PRICE_PHASES
                  and regular_auction_phase_at(observation) in _PRICE_PHASES
                  and local - observation <= _MAX_QUOTE_AGE)
    return None if usable else "STALE_OR_OUT_OF_SESSION_QUOTE"


def explicit_exclusions(disciplines):
    # An arbitrary note cannot authorize a trading action; only clear exclusions are read.
    excluded, boards = set(), set()
    for text in disciplines:
        if not isinstance(text, str) or not re.search(r"排除|避开|不要|不选|不碰|不买|禁止", text):
            continue
        excluded.update(symbol for raw in re.findall(r"(?<![0-9])[0-9]{6}(?:\.(?:SH|SZ|BJ))?(?![0-9])", text)
                        if (symbol := canonical_research_symbol(raw)))
        for word, key in (("科创板", "STAR"), ("创业板", "CHINEXT"), ("北交所", "BSE")):
            if word in text:
                boards.add(key)
    return excluded, boards


def hard_screen(quotes, *, permitted, cash, now, disciplines=(), covered_symbols=None):
    excluded, boards = explicit_exclusions(disciplines)
    accepted, skips = {}, Counter()
    cash = _number(cash)
    for row in quotes:
        if not isinstance(row, Mapping):
            continue
        symbol = canonical_research_symbol(row.get("symbol", row.get("code")))
        if not symbol or symbol not in permitted:
            skips["OUTSIDE_SCOPE"] += 1
            continue
        name = _safe_label(row.get("name"))
        listed_at = _date(row.get("listing_date"))
        price = _number(row.get("price"))
        amount = _number(row.get("amount"))
        low, high, volume = (_number(row.get(field)) for field in ("low", "high", "volume"))
        quote_issue = _quote_time_issue(row.get("as_of"), now)
        if any(item is None for item in (price, amount, high, low, volume)):
            quote_issue = "INSUFFICIENT_QUOTE_EVIDENCE"
        if quote_issue:
            skips[quote_issue] += 1
            continue
        if covered_symbols is not None:
            covered_symbols.add(symbol)
        try:
            rule = quantity_rule_for(symbol, now.astimezone(_CN).date().isoformat(), allow_history=True)
        except LedgerError:
            skips["BOARD_RULE_UNAVAILABLE"] += 1
            continue
        if not name or re.search(r"ST|退市|退$", name, re.I) or symbol in excluded or rule.board in boards:
            skips["DISCIPLINE_OR_SPECIAL_TREATMENT"] += 1
            continue
        if row.get("suspended") is True or row.get("delisted") is True or (volume is not None and volume <= 0):
            skips["SUSPENDED_OR_DELISTED"] += 1
            continue
        if listed_at and (now.astimezone(_CN).date() - listed_at.date()).days < 60:
            skips["NEW_LISTING"] += 1
            continue
        if price <= 0 or low <= 0 or not low <= price <= high or low == high:
            skips["FLAT_OR_INVALID_RANGE"] += 1
            continue
        if amount < _MIN_AMOUNT:
            skips["LOW_TURNOVER"] += 1
            continue
        if cash is None or price * rule.buy_minimum > cash:
            skips["CANNOT_AFFORD_LOT"] += 1
            continue
        change, turn, ratio = [_number(row.get(key)) or Decimal(0)
                               for key in ("change_pct", "turnover_pct", "volume_ratio")]
        score = max(Decimal(-20), min(change, Decimal(20))) + min(max(turn, 0), 30) / 10 + min(max(ratio, 0), 15)
        accepted[symbol] = {"symbol": symbol, "name": name, "price": str(price), "amount": str(amount),
                            "as_of": row["as_of"], "source": _safe_label(row.get("source")) or "已配置投研行情",
                            "score": str(score), "listing_proven": bool(listed_at),
                            "minimum_buy_shares": rule.buy_minimum}
    return sorted(accepted.values(), key=lambda row: (-Decimal(row["score"]), row["symbol"]))[:_TOP], dict(skips)


def _history(rows, now):
    bars = {}
    for row in rows:
        if not isinstance(row, Mapping):
            continue
        point = _date(row.get("date") or row.get("trade_date") or row.get("time"))
        close, volume = _number(row.get("close")), _number(row.get("volume"))
        if point and point.date() < now.astimezone(_CN).date() and close and close > 0 and volume and volume > 0:
            bars[point.date().isoformat()] = {"date": point.date().isoformat(), "close": str(close), "volume": str(volume)}
    return [bars[day] for day in sorted(bars)]


def _model_pick_order(answer, candidates, size):
    """Only explicit valid picks count; reserves or hard-screen order cannot fill missing picks."""
    allowed = {row["symbol"] for row in candidates}
    if not isinstance(answer, Mapping) or not isinstance(answer.get("picks"), list):
        return [], "FAILED"
    if not answer["picks"]:
        return [], "ABSTAIN"
    picks, rejected = [], False
    for row in answer["picks"][:_MAX_ITEMS]:
        symbol = canonical_research_symbol(row.get("symbol")) if isinstance(row, Mapping) else None
        if symbol not in allowed:
            rejected = True
        elif symbol not in picks:
            picks.append(symbol)
    if not picks:
        return [], "FAILED"
    return picks[:size], "PARTIAL" if rejected or len(picks) < size else "COMPLETE"


def run_short_term_research(*, goal, quotes, permitted, cash, now, disciplines=(), get_evidence, invoke,
                            coverage="WATCHLIST", checkpoint=None):
    # A caller label cannot grant a wider dataset than the supplied account watchlist.
    size = screening_size(goal) or 3
    covered = set()
    candidates, skipped = hard_screen(quotes, permitted=permitted, cash=cash, now=now, disciplines=disciplines,
                                     covered_symbols=covered)
    if checkpoint:
        checkpoint({"candidate_symbols": [row["symbol"] for row in candidates], "excluded_by_rule": skipped,
                    "coverage": "WATCHLIST"})
    warnings = Counter()
    qualified = []
    for row in candidates:
        data = get_evidence(row["symbol"]) or {}
        bars = _history(data.get("bars") or (), now)
        days = (now.astimezone(_CN).date() - datetime.fromisoformat(bars[0]["date"]).date()).days if bars else 0
        if len(bars) < 5 or not (row["listing_proven"] or len(bars) >= 40 and days >= 60):
            warnings["近期日线或上市时长证据不足"] += 1
            continue
        news = [_safe_label(item.get("title"), 48) for item in (data.get("news") or ())[:3] if isinstance(item, Mapping)]
        if not any(news):
            warnings["公告摘要缺失"] += 1
        moves = (Decimal(bars[-1]["close"]) / Decimal(bars[-5]["close"]) - 1) * 100
        qualified.append({**row, "five_day_move_pct": f"{moves:.2f}",
                          "five_days": bars[-5:], "untrusted_news_titles": [title for title in news if title]})
    selected = []
    research_status = ("NO_DATA" if not covered or (not qualified and
                       (candidates or len(covered) < len(permitted) or _DATA_GAPS.intersection(skipped)))
                       else "ABSTAIN")
    if qualified:
        # UTF-8 byte bound, independent of provider tokenization and Chinese text length.
        bounded = []
        for row in qualified:
            compressed = {k: v for k, v in row.items() if k not in {"five_days", "listing_proven"}}
            if len(json.dumps(bounded + [compressed], ensure_ascii=False).encode()) > 3600:
                break
            bounded.append(compressed)
        if bounded:
            candidate_payload = json.dumps(bounded, ensure_ascii=False, separators=(",", ":"))
            research_status = "FAILED"
            try:
                answer = invoke(candidate_payload, size)
            except TimeoutError:
                answer = None
            selected, research_status = _model_pick_order(answer, bounded, size)
            if research_status == "FAILED":
                warnings["模型未返回可核验排序，本轮不给出候选结论"] += 1
            elif research_status == "COMPLETE" and (warnings or len(bounded) < len(qualified)
                                                    or len(covered) < len(permitted) or _DATA_GAPS.intersection(skipped)):
                research_status = "PARTIAL"
        else:
            research_status = "NO_DATA"
    rows = {row["symbol"]: row for row in qualified}
    report = [f"短线筛选（仅供研究，不下单）· {research_status}",
              f"未获全市场覆盖证明，本轮仅筛授权自选：有效行情覆盖 {len(covered)}/{len(permitted)} 只；"
              f"证据达标 {len(qualified)} 只，选出 {len(selected)}/{size} 只。"]
    report.extend(f"{i}. {rows[sym]['name']}（{sym}）· 参考价 {rows[sym]['price']} 元 · "
                  f"量价时点 {rows[sym]['as_of']} · {rows[sym]['source']}"
                  for i, sym in enumerate(selected, 1))
    if not selected:
        report.append({
            "FAILED": "模型排序失败，未形成可用候选。",
            "ABSTAIN": "本轮不推荐候选，不凑足指定数量。",
            "NO_DATA": "未获得满足时效和证据要求的数据，不凑足指定数量。",
        }[research_status])
    if skipped:
        report.append("初筛排除：" + "、".join(f"{key} {count} 项" for key, count in sorted(skipped.items())) + "。")
    if warnings:
        report.append("数据与模型缺口：" + "；".join(warnings) + "。")
    return {"status": "FAILED" if research_status == "FAILED" else "SUCCESS",
            **({"error_code": "SCREENING_MODEL_INVALID"} if research_status == "FAILED" else {}),
            "research_status": research_status, "reply": "\n".join(report), "verified_symbols": selected,
            "screening_coverage": {"authorized": len(permitted), "covered": len(covered), "qualified": len(qualified),
                                   "requested": size, "selected": len(selected)},
            "verified_prices": {sym: rows[sym]["price"] for sym in selected},
            "screening_candidates": [{"symbol": sym, "action": "WATCH", "reason": "通过只读硬筛"} for sym in selected],
            "screening_scope": "WATCHLIST", "execution_authority": False}


def configured_watchlist_screen(*, goal, symbols, cash, disciplines, provider, now, invoke, load_quotes, timeout, source_watch=None):
    """Live source adapter uses the configured research entitlement, never a full-market scrape."""
    from concurrent.futures import ThreadPoolExecutor, wait
    from contextvars import copy_context

    symbols = tuple(dict.fromkeys(sym for value in symbols if (sym := canonical_research_symbol(value))))[:20]
    quotes = []
    first_error = None
    if symbols and provider and callable(getattr(provider, "query_quotes", None)):
        try:
            load = lambda: load_quotes(lambda: provider.query_quotes(symbols=list(symbols)))
            response = source_watch("quote", load) if source_watch else load()
        except Exception as exc:
            first_error = ("SOURCE_CIRCUIT_OPEN" if getattr(exc, "code", None) == "SOURCE_CIRCUIT_OPEN"
                           else "SCREENING_QUOTE_FAILED")
            response = {}
        if isinstance(response, Mapping):
            quotes = [{**row, "source": "平安投研参考行情"} for row in response.get("items") or () if isinstance(row, Mapping)]
    preliminary, _ = hard_screen(quotes, permitted=set(symbols), cash=cash, now=now, disciplines=disciplines)
    evidence = {}
    if preliminary:
        pool = ThreadPoolExecutor(max_workers=8, thread_name_prefix="screener-evidence")
        jobs = {}
        try:
            for row in preliminary:
                sym = row["symbol"]
                for key, name, kwargs in (
                    ("bars", "query_kline", {"symbol": sym, "last_n": 60}),
                    ("news", "search_news", {"query": sym, "top_k": 3}),
                ):
                    if callable(method := getattr(provider, name, None)):
                        observe = (lambda method=method, kwargs=kwargs, key=key:
                                   source_watch(key, lambda: method(**kwargs))) if source_watch else (
                                   lambda method=method, kwargs=kwargs: method(**kwargs))
                        jobs[pool.submit(copy_context().run, observe)] = (sym, key)
            done, _ = wait(jobs, timeout=timeout)
            for job in done:
                try:
                    out = job.result()
                except Exception:
                    continue
                sym, key = jobs[job]
                if isinstance(out, Mapping):
                    out = out.get("items") or out.get("bars") or out.get("records") or []
                if isinstance(out, list):
                    evidence.setdefault(sym, {})[key] = out
        finally:
            pool.shutdown(wait=False, cancel_futures=True)
    stages = {}
    result = run_short_term_research(goal=goal, quotes=quotes, permitted=set(symbols), cash=cash, now=now,
                                     disciplines=disciplines, get_evidence=evidence.get, invoke=invoke,
                                     coverage="WATCHLIST", checkpoint=stages.update)
    if not quotes:
        gap = ("账户自选为空" if not symbols else "行情源暂时熔断（SOURCE_CIRCUIT_OPEN）"
               if first_error == "SOURCE_CIRCUIT_OPEN" else "已配置投研行情未返回带资金量和时点的自选报价")
        result["reply"] += "\n首个缺口：" + gap + "。"
        if first_error == "SCREENING_QUOTE_FAILED":
            result.update(status="FAILED", research_status="FAILED", error_code=first_error)
            result["reply"] = result["reply"].replace("· NO_DATA", "· FAILED", 1)
    result["screening_checkpoint"] = stages
    return result
