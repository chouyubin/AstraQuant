"""Paper-only execution-card projections and local, credential-free archives."""

from __future__ import annotations

import csv
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from html import escape
from io import StringIO
import json
import os
from pathlib import Path
import re
from tempfile import NamedTemporaryFile
from threading import Lock
from typing import Any, Mapping
from uuid import uuid4

from aq_next.ashare_symbol_resolver import normalize_ashare_code_or_symbol
from aq_next.data.freshness import assess_market_freshness
from aq_next.execution.lot_rules import quantity_rule_for
from aq_next.execution.position_sizing import calculate_risk_position_size
from aq_next.home_conversation import contains_sensitive_home_text
from aq_next.persistence.path_guard import assert_owned_directory, assert_regular_owned_file
from aq_next.unified_memory import ensure_workspace_layout


_ARCHIVE_LOCK = Lock()


def _json_default(value):
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    raise TypeError(f"Unsupported execution-card value: {type(value).__name__}")


def _items(value):
    if isinstance(value, Mapping):
        return [f"{key}: {_text(item)}" for key, item in value.items()]
    if isinstance(value, str):
        return [value] if value.strip() else []
    return [item for item in value or () if item is not None and str(item).strip()]


def _text(value):
    if value is None or value == "":
        return "未提供"
    if isinstance(value, (Mapping, list, tuple)):
        return json.dumps(value, ensure_ascii=False, default=_json_default)
    return str(value)


def _finite_decimal(value, error: str) -> Decimal:
    try:
        number = Decimal(str(value))
    except InvalidOperation as exc:
        raise ValueError(error) from exc
    if not number.is_finite():
        raise ValueError(error)
    return number


def build_execution_card(
    *, symbol, direction, trigger_price=None, trigger_zone=None, stop_loss_price=None,
    trailing_take_profit_pct=None, account_equity=None, available_cash=None,
    risk_budget_pct=None, max_position_pct=25, existing_position_value=0,
    take_profit_price=None, suggested_shares=None, name="", rationale="",
    counter_evidence=(), invalidation_conditions=(), role_views=(), technical_snapshot=None,
    data_sources=(), observed_at=None, source=None, freshness=None, source_chain=(),
    run_id=None, task_id=None, research_status="COMPLETED", execution_status="RESEARCH_ONLY",
    receipt_ref=None,
) -> dict[str, Any]:
    """Build a hypothetical card; percentages use 1 for 1%, never order authority.

    Standalone previews retain the default position cap; account callers supply policy.
    """
    symbol = normalize_ashare_code_or_symbol(symbol)
    direction = str(direction).strip().upper()
    if symbol is None or direction not in {"BUY", "SELL", "HOLD", "WATCH"}:
        raise ValueError("执行卡标的或方向无效")
    low, high = None, None
    if isinstance(trigger_zone, Mapping):
        low, high = trigger_zone.get("low"), trigger_zone.get("high")
    elif isinstance(trigger_zone, (tuple, list)) and len(trigger_zone) == 2:
        low, high = trigger_zone
    if low not in (None, "") and high not in (None, ""):
        error = "INVALID_TRIGGER_ZONE"
        if _finite_decimal(low, error) > _finite_decimal(high, error):
            raise ValueError(error)
    if direction == "BUY" and stop_loss_price not in (None, "") and trigger_price not in (None, ""):
        error = "INVALID_STOP_LOSS_PRICE"
        if _finite_decimal(stop_loss_price, error) >= _finite_decimal(trigger_price, error):
            raise ValueError(error)
    error = "INVALID_TRAILING_TAKE_PROFIT"
    if trailing_take_profit_pct is not None and _finite_decimal(trailing_take_profit_pct, error) <= 0:
        raise ValueError(error)
    moment = datetime.now(timezone(timedelta(hours=8)))
    trade_date = moment.date().isoformat()
    terms = freshness or {}
    assessed = assess_market_freshness(
        source=source if source is not None else terms.get("source"),
        observed_at=observed_at if observed_at is not None else terms.get("observed_at"),
        now=moment, max_age_seconds=terms.get("max_age_seconds", 120),
        trading_day_gap=terms.get("trading_day_gap"), max_trading_gap=terms.get("max_trading_gap"),
    )
    # Preserve a supplied assessment's stricter result; a projection grants no freshness.
    if terms.get("freshness_status") in {"STALE", "UNKNOWN"}:
        if assessed["freshness_status"] == "FRESH":
            assessed["freshness_status"] = terms["freshness_status"]
    counter, invalidation = _items(counter_evidence), _items(invalidation_conditions)
    warnings = []
    if not counter or not invalidation:
        warnings.append("缺少反证或失效条件：" + "、".join(
            label for label, values in (("反证", counter), ("失效条件", invalidation)) if not values
        ))
    sizing = None
    if direction == "BUY" and suggested_shares is None:
        inputs = {"触发价": trigger_price, "止损价": stop_loss_price, "总权益": account_equity,
                  "可用现金": available_cash, "单笔止损风险预算（占总权益百分比）": risk_budget_pct,
                  "单票仓位上限": max_position_pct}
        missing = [label for label, value in inputs.items() if value is None]
        if not missing:
            sizing = calculate_risk_position_size(
                net_assets=account_equity, available_cash=available_cash, symbol=symbol,
                buy_price=trigger_price, stop_loss_price=stop_loss_price, risk_pct=risk_budget_pct,
                max_position_pct=max_position_pct, trade_date=trade_date,
                existing_position_value=existing_position_value,
            )
            suggested_shares = sizing["final_quantity"]
        else:
            warnings.append("未给建议股数：缺少" + "、".join(missing))
    if suggested_shares is not None:
        quantity = Decimal(str(suggested_shares))
        if not quantity.is_finite() or quantity < 0 or quantity != quantity.to_integral_value():
            raise ValueError("执行卡股数必须为非负整数")
        suggested_shares = int(quantity)
        if direction == "BUY" and suggested_shares:
            rule = quantity_rule_for(symbol, trade_date)
            if suggested_shares < rule.buy_minimum or (suggested_shares - rule.buy_minimum) % rule.buy_step:
                raise ValueError("执行卡股数不符合标的买入申报单位")
    card = {
        "card_id": "CARD-" + uuid4().hex[:8].upper(), "symbol": symbol, "name": name,
        "run_id": run_id, "task_id": task_id, "source_chain": list(source_chain),
        "research_status": research_status, "execution_status": execution_status, "receipt_ref": receipt_ref,
        "direction": direction, "created_at": moment.isoformat(),
        "paper_only": True, "broker_enabled": False, "live_enabled": False,
        "trigger_price": trigger_price, "trigger_zone": trigger_zone,
        "stop_loss_price": stop_loss_price, "take_profit_price": take_profit_price,
        "trailing_take_profit_pct": trailing_take_profit_pct, "max_position_pct": max_position_pct,
        "account_equity": account_equity, "available_cash": available_cash,
        "risk_budget_pct": risk_budget_pct, "suggested_shares": suggested_shares,
        "risk_amount": sizing["estimated_stop_loss"] if sizing is not None else None,
        "position_sizing": sizing,
        "sizing_assumptions": f"单票仓位上限 {_text(max_position_pct)}%；执行前须复核账户限额、持仓及挂单",
        "rationale": rationale, "counter_evidence": counter, "invalidation_conditions": invalidation,
        "role_views": role_views, "technical_snapshot": technical_snapshot,
        "data_sources": _items(data_sources), "source": assessed["source"],
        "observed_at": assessed["observed_at"], "freshness": assessed, "evidence_warnings": warnings,
    }
    return json.loads(json.dumps(card, ensure_ascii=False, default=_json_default, allow_nan=False))


_DIRECTIONS = {"BUY": "等待买入触发", "SELL": "评估减仓", "HOLD": "持有观察", "WATCH": "先观望"}
_RESEARCH_STATUS = {"COMPLETED": "研究完成", "DEGRADED": "研究降级", "FAILED": "研究未完成"}
_EXECUTION_STATUS = {"RESEARCH_ONLY": "仅模拟研究，未提交委托"}


def _points(card):
    zone = card.get("trigger_zone")
    if isinstance(zone, Mapping):
        zone = (zone.get("low"), zone.get("high"))
    if isinstance(zone, (tuple, list)):
        zone = "–".join(map(_text, zone))
    return (
        ("触发价", card.get("trigger_price")), ("触发区间", zone),
        ("整手仓位（股）", card.get("suggested_shares")), ("止损价", card.get("stop_loss_price")),
        ("参考止盈价", card.get("take_profit_price")), ("移动止盈回撤（%）", card.get("trailing_take_profit_pct")),
        ("单笔止损风险预算（%）", card.get("risk_budget_pct")), ("预计含费止损金额", card.get("risk_amount")),
        ("定仓假设", card.get("sizing_assumptions")),
    )


def _sources(card):
    return card.get("source_chain") or [
        {"label": "行情", "source": card.get("source"), "observed_at": card.get("observed_at"),
         "freshness_status": (card.get("freshness") or {}).get("freshness_status")},
        *({"label": "补充来源", "source": source} for source in card.get("data_sources") or ()
          if source != card.get("source")),
    ]


def _status_text(card):
    research = card.get("research_status", "COMPLETED")
    execution = card.get("execution_status", "RESEARCH_ONLY")
    return f"{_RESEARCH_STATUS.get(research, research)} · {_EXECUTION_STATUS.get(execution, execution)}"


def _role_sections(card):
    from aq_next.research.team import V2_ROLE_SPECS

    labels = {role.role_id: role.label for role in V2_ROLE_SPECS}
    views = card.get("role_views") or {}
    rows = views.items() if isinstance(views, Mapping) else enumerate(_items(views), 1)
    for name, view in rows:
        if not isinstance(view, Mapping):
            yield labels.get(name, name), [_text(view)]
            continue
        lines = []
        for label, key in (("观点", "direction"), ("依据", "rationale"), ("证据引用", "evidence_refs"),
                           ("反证", "counter_evidence"), ("失效条件", "invalidation_conditions"),
                           ("证据缺口", "evidence_gap"), ("数据缺项", "missing_fields"), ("行情问题", "market_errors")):
            if items := _items(view.get(key)):
                lines.append(f"{label}：{'；'.join(map(_text, items))}")
        yield labels.get(name, name), lines or ["已记录该阶段证据。"]


def render_execution_card_markdown(card) -> str:
    direction = card.get("direction")
    lines = [f"# 方向 · {_DIRECTIONS.get(direction, direction)} · {card['symbol']} {card.get('name') or ''}",
             _text(card.get("rationale")), f"{card['card_id']} · {_status_text(card)}", "## 点位与定仓"]
    lines.extend(f"- {label}：{_text(value)}" for label, value in _points(card))
    for label, key in (("反证", "counter_evidence"), ("失效条件", "invalidation_conditions"),
                       ("证据告警", "evidence_warnings")):
        lines.extend([f"## {label}", *(f"- {_text(item)}" for item in _items(card.get(key)) or ["未提供"])])
    lines.append("## 数据来源、时点与数据新鲜度")
    for row in _sources(card):
        lines.append(" · ".join(_text(row.get(key)) for key in ("label", "source", "observed_at", "freshness_status")))
    lines.append("## 各角色观点")
    for label, details in _role_sections(card):
        lines.extend([f"### {label}", *details])
    return "\n\n".join(lines) + "\n"


def render_execution_card_html(card) -> str:
    def h(value):
        return escape(_text(value), quote=True)

    def items(values):
        return "<ul>" + "".join(f"<li>{h(item)}</li>" for item in values or ["未提供"]) + "</ul>"

    points = "".join(f"<tr><th scope='row'>{h(label)}</th><td>{h(value)}</td></tr>"
                     for label, value in _points(card))
    sources = "".join("<tr>" + "".join(f"<td>{h(row.get(key))}</td>"
                      for key in ("label", "source", "observed_at", "freshness_status")) + "</tr>"
                      for row in _sources(card))
    details = "".join(f"<details><summary>{h(label)}</summary>{items(lines)}</details>"
                      for label, lines in _role_sections(card))
    direction = card.get("direction")
    run_ref = card.get("task_id") or card.get("run_id")
    identity = " · ".join(filter(None, (card["card_id"], run_ref, card.get("receipt_ref"))))
    return (
        '<!doctype html><html lang="zh-CN"><head><meta charset="utf-8">'
        '<meta name="viewport" content="width=device-width,initial-scale=1">'
        '<meta http-equiv="Content-Security-Policy" content="default-src \'none\'; style-src \'unsafe-inline\'">'
        '<title>模拟研究报告</title><style>'
        'body{margin:0;background:#eef2f6;color:#172431;font:16px/1.65 system-ui,sans-serif}'
        'main{max-width:900px;margin:auto;padding:24px;overflow-wrap:anywhere}'
        'section,header{background:#fff;border-radius:12px;padding:18px 22px;margin:0 0 16px}'
        'small{color:#475569}h1,h2,h3{margin:0 0 8px}table{width:100%;border-collapse:collapse}'
        'th,td{padding:8px;text-align:left;border-bottom:1px solid #dbe3ea}'
        '.risk{border-left:4px solid #b45309;background:#fff8e8}'
        'details{padding:8px 0;border-bottom:1px solid #dbe3ea}summary{cursor:pointer;font-weight:bold}'
        '@media print{body{background:#fff}main{padding:0}}</style></head>'
        f'<body><main><header><small>{h(identity)} · {h(_status_text(card))}</small>'
        f'<h1>{h(_DIRECTIONS.get(direction, direction))} · {h(card["symbol"])} '
        f'{h(card.get("name") or card["symbol"])}</h1><p>{h(card.get("rationale"))}</p></header>'
        f'<section><h2>点位与定仓</h2><table><tbody>{points}</tbody></table></section>'
        f'<section class="risk"><h2>反证与失效条件</h2><h3>反证</h3>{items(card.get("counter_evidence"))}'
        f'<h3>失效条件</h3>{items(card.get("invalidation_conditions"))}'
        f'<h3>证据与定仓缺口</h3>{items(card.get("evidence_warnings"))}</section>'
        '<section><h2>数据来源与时点</h2><table><thead><tr>'
        '<th>类别</th><th>来源</th><th>时点</th><th>新鲜度</th></tr></thead>'
        f'<tbody>{sources}</tbody></table></section><section><h2>逐角色观点</h2>{details}</section>'
        '</main></body></html>'
    )


def render_weixin_brief(card, *, report_hint=True) -> str:
    def compact(value):
        return " ".join(_text(value).split())

    def joined(values):
        return "；".join(dict.fromkeys(map(compact, values))) or "未提供"

    views = card.get("role_views")
    decisive = []
    if isinstance(views, Mapping):
        for role in ("synthesizer", "counter_reviewer"):
            view = views.get(role)
            if isinstance(view, Mapping):
                decisive.extend(_items(view.get("counter_evidence") or view.get("counter_items")))
    decisive.extend(_items(card.get("counter_evidence")))

    direction = card.get("direction")
    rationale = compact(card.get("rationale"))
    if len(rationale) > 100:
        rationale = rationale[:99] + "…"
    points = dict(_points(card))
    shares = card.get("suggested_shares")
    size = f"{shares} 股" if shares is not None else "暂未给出"
    if shares is None:
        missing = next((note for note in card.get("evidence_warnings", ()) if note.startswith("未给建议股数")), None)
        if missing:
            size = missing
    loss = card.get("risk_amount")
    estimate = f"。按止损价成交含费用约亏 ¥{loss}" if loss is not None else ""
    sources = "；".join(" ".join(compact(row.get(key)) for key in ("label", "source", "observed_at", "freshness_status"))
                       for row in _sources(card))
    return "\n".join((
        f"[仅模拟] {card['symbol']} {card.get('name') or ''}｜{_DIRECTIONS.get(direction, direction)}。依据：{rationale}",
        f"触发 {compact(points['触发价'] or points['触发区间'])}｜股数 {size}｜止损 {compact(points['止损价'])}"
        f"｜止盈 {compact(points['参考止盈价'])}｜移动回撤 {compact(points['移动止盈回撤（%）'])}{estimate}",
        f"反证：{joined(decisive)}\n失效条件：{joined(_items(card.get('invalidation_conditions')))}",
        f"数据：{sources}\n状态：{_status_text(card)}",
        *(("回复「详报」查看完整多角色分析。",) if report_hint else ()),
    ))


def read_execution_card(profile_root, *, symbol, card_id):
    symbol = normalize_ashare_code_or_symbol(symbol)
    if symbol is None or not isinstance(card_id, str) or not re.fullmatch(r"CARD-[A-F0-9]{8}", card_id):
        raise ValueError("执行卡归档标识无效")
    directory = Path(profile_root) / "workspace" / "symbols"
    assert_owned_directory(directory)
    path = directory / f"{symbol}_card_{card_id}.json"
    assert_regular_owned_file(path)
    card = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(card, Mapping) or card.get("card_id") != card_id or card.get("symbol") != symbol:
        raise ValueError("执行卡归档与引用不一致")
    return card


def export_cards_csv(cards) -> str:
    fields = ("card_id", "symbol", "name", "direction", "trigger_price", "trigger_zone",
              "suggested_shares", "stop_loss_price", "trailing_take_profit_pct", "risk_amount",
              "rationale", "source", "observed_at")
    output = StringIO(newline="")
    writer = csv.writer(output)
    writer.writerow(fields)
    for card in cards:
        row = ["" if card.get(key) is None else _text(card[key]) for key in fields]
        writer.writerow(["'" + value if value.lstrip().startswith(("=", "+", "-", "@")) else value for value in row])
    return output.getvalue()


def _sensitive(value):
    if isinstance(value, Mapping):
        return any(contains_sensitive_home_text(f"{key}={item}") or _sensitive(item)
                   for key, item in value.items())
    if isinstance(value, (list, tuple)):
        return any(_sensitive(item) for item in value)
    return contains_sensitive_home_text(value)


def _write_card_file(path: Path, content: str) -> None:
    temporary = None
    try:
        with NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent,
                                prefix=".card-", delete=False) as stream:
            temporary = Path(stream.name)
            stream.write(content)
            stream.flush()
            os.fsync(stream.fileno())
        assert_regular_owned_file(path, allow_missing=True)
        os.replace(temporary, path)
        temporary = None
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def archive_execution_card(profile_root: Path, card: Mapping[str, Any]) -> dict[str, Path]:
    """Reject credentials before rendering or creating any archive files."""
    if _sensitive(card):
        raise ValueError("执行卡包含敏感内容，请先脱敏")
    symbol = normalize_ashare_code_or_symbol(card.get("symbol"))
    card_id = card.get("card_id")
    if symbol is None or not isinstance(card_id, str) or not re.fullmatch(r"CARD-[A-F0-9]{8}", card_id):
        raise ValueError("执行卡归档标识无效")
    contents = {
        "json": json.dumps(dict(card), ensure_ascii=False, indent=2, default=_json_default, allow_nan=False) + "\n",
        "md": render_execution_card_markdown(card), "html": render_execution_card_html(card),
    }
    root = ensure_workspace_layout(profile_root) / "symbols"
    paths = {f"{kind}{suffix}": root / f"{symbol}_{stem}.{suffix}"
             for kind, stem in (("", f"card_{card_id}"), ("latest_", "latest_card")) for suffix in contents}
    with _ARCHIVE_LOCK:
        for path in paths.values():
            assert_regular_owned_file(path, allow_missing=True)
        for key, path in paths.items():
            _write_card_file(path, contents[key.removeprefix("latest_")])
    return paths
