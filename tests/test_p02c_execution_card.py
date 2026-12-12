"""Focused contracts for the paper execution-card projections."""

import csv
from datetime import datetime, timezone
from decimal import Decimal
from html.parser import HTMLParser
from io import StringIO
import json
from pathlib import Path
import re

import pytest

from aq_next.execution.position_sizing import calculate_risk_position_size
from aq_next.execution_card import (
    archive_execution_card,
    build_execution_card,
    export_cards_csv,
    render_execution_card_html,
    render_execution_card_markdown,
    render_weixin_brief,
)
from aq_next.persistence.path_guard import PathGuardError


def _card(**changes):
    terms = dict(symbol="cn.sz.002023", direction="buy", trigger_price="10.00",
                 stop_loss_price="9.00", account_equity="100000", available_cash="50000",
                 risk_budget_pct="1", trailing_take_profit_pct="5", name="海特高新",
                 rationale="量能改善，等待价格确认", counter_evidence=("行业资金流出",),
                 invalidation_conditions=("跌破止损价",), role_views={"研究员": "观察", "风控": "等待"},
                 data_sources=("TEST_QUOTE",), source="TEST_QUOTE",
                 observed_at=datetime.now(timezone.utc).isoformat())
    return build_execution_card(**{**terms, **changes})


def test_real_risk_sizing_and_explicit_shares():
    card = _card()
    expected = calculate_risk_position_size(
        net_assets="100000", available_cash="50000", symbol="002023.SZ", buy_price="10.00",
        stop_loss_price="9.00", risk_pct="1", max_position_pct=25, trade_date=card["created_at"][:10],
    )
    assert card["symbol"] == "002023.SZ" and card["direction"] == "BUY"
    assert card["suggested_shares"] == expected["final_quantity"] > 0
    assert card["suggested_shares"] % 100 == 0
    assert Decimal(card["risk_amount"]) == expected["estimated_stop_loss"] <= Decimal("1000")
    assert card["freshness"]["freshness_status"] == "FRESH"
    assert re.fullmatch(r"CARD-[A-F0-9]{8}", card["card_id"])
    assert card["paper_only"] is True and card["broker_enabled"] is card["live_enabled"] is False
    assert _card(suggested_shares=100, stop_loss_price=None)["suggested_shares"] == 100
    with pytest.raises(ValueError, match="申报单位"):
        _card(suggested_shares=101)


def test_missing_evidence_and_unknown_inputs_remain_explicit():
    card = _card(counter_evidence=(), invalidation_conditions=(), risk_budget_pct=None, source=None)
    assert card["counter_evidence"] == card["invalidation_conditions"] == []
    assert any("缺少反证或失效条件" in item for item in card["evidence_warnings"])
    assert card["suggested_shares"] is None and card["risk_amount"] is None
    assert card["freshness"]["freshness_status"] == "UNKNOWN"
    stale = _card(observed_at="2026-07-07T10:00:00+08:00", suggested_shares=100)
    assert stale["freshness"]["freshness_status"] == "STALE"
    assert _card(freshness={"freshness_status": "STALE"})["freshness"]["freshness_status"] == "STALE"
    for direction in ("SELL", "HOLD", "WATCH"):
        assert _card(direction=direction)["position_sizing"] is None


def test_html_is_escaped_and_offline_and_weixin_is_short():
    attack = '<script>alert("x")</script><img src="https://invalid.test/x" onerror="alert(1)">'
    card = _card(name=attack, rationale=attack * 30, counter_evidence=(attack,),
                 invalidation_conditions=(attack,), role_views={attack: attack},
                 technical_snapshot={"trend": attack}, data_sources=(attack,))
    html = render_execution_card_html(card)

    class Tags(HTMLParser):
        def __init__(self):
            super().__init__()
            self.tags = []

        def handle_starttag(self, tag, attrs):
            self.tags.append((tag, dict(attrs)))

    parser = Tags()
    parser.feed(html)
    assert "&lt;script&gt;" in html and "&quot;" in html and "<script>" not in html
    assert not any(tag in {"script", "link", "img", "iframe"} or "src" in attrs or "href" in attrs
                   for tag, attrs in parser.tags)
    assert "<style>" in html and "default-src 'none'" in html
    assert {"table", "th", "details", "summary"} <= {tag for tag, _ in parser.tags}
    assert "<pre>" not in html and "点位与定仓" in html and "反证与失效条件" in html
    markdown = render_execution_card_markdown(card)
    for label in ("方向", "触发价", "整手仓位", "止损", "移动止盈", "各角色", "反证", "失效条件", "数据新鲜度"):
        assert label in markdown
    from aq_next.personal_weixin import _message_parts

    counter = "板块的关键成交结构发生反转，" * 110 + "机构撤单尾部证据"
    invalidation = "连续两个交易日失守关键均线，" * 105 + "跌破前低立即失效"
    gap = "缺少可核验的新闻公告或发布时间"
    brief = render_weixin_brief(_card(
        counter_evidence=["反方反证", gap, counter], invalidation_conditions=[invalidation, "条件二", "条件三"],
        role_views={"synthesizer": {"counter_evidence": [counter]}, "counter_reviewer": {"counter_evidence": ["反方反证"]}},
    ))
    lines = brief.splitlines()
    assert "002023.SZ" in lines[0] and "等待买入触发" in lines[0] and "依据" in lines[0]
    assert "10.00" in lines[1] and "含费用约亏" in lines[1]
    assert lines[2] == f"反证：{counter}；反方反证；{gap}"
    assert invalidation in lines[3] and "条件三" in lines[3]
    parts = list(_message_parts(brief))
    assert len(parts) > 1 and "".join(parts) == brief
    assert "TEST_QUOTE" in lines[4] and "未提交委托" in lines[5] and "详报" in lines[-1]
    no_budget = render_weixin_brief(_card(risk_budget_pct=None))
    assert "未给建议股数：缺少单笔止损风险预算" in no_budget and "触发 10.00" in no_budget


def test_archive_and_csv_with_sensitive_and_path_boundaries(tmp_path):
    card = _card(rationale='观察,等待\n确认"价格"')
    paths = archive_execution_card(tmp_path, card)
    assert set(paths) == {"json", "md", "html", "latest_json", "latest_md", "latest_html"}
    for extension in ("json", "md", "html"):
        target = tmp_path / "workspace" / "symbols" / f"002023.SZ_card_{card['card_id']}.{extension}"
        assert paths[extension] == target and target.is_file()
        assert paths[f"latest_{extension}"].read_bytes() == target.read_bytes()
    assert json.loads(paths["json"].read_text(encoding="utf-8")) == card
    newer = _card(direction="WATCH")
    archive_execution_card(tmp_path, newer)
    assert json.loads(paths["latest_json"].read_text(encoding="utf-8")) == newer
    assert json.loads(paths["json"].read_text(encoding="utf-8")) == card
    rows = list(csv.DictReader(StringIO(export_cards_csv([card, {**newer, "name": "=1+1"}]))))
    assert len(rows) == 2 and rows[0]["rationale"] == card["rationale"]
    assert rows[1]["name"] == "'=1+1"
    secret_root = tmp_path / "sensitive"
    for changes in ({"rationale": "token=example-placeholder"}, {"technical_snapshot": {"api_key": "placeholder"}}):
        with pytest.raises(ValueError, match="敏感"):
            archive_execution_card(secret_root, {**card, **changes})
    assert not secret_root.exists()
    with pytest.raises(ValueError, match="标识"):
        archive_execution_card(tmp_path, {**card, "card_id": "../../escape"})
    # A directory at an archive filename must fail before any sibling is written.
    guarded_root = tmp_path / "guarded"
    destination = guarded_root / "workspace" / "symbols"
    destination.mkdir(parents=True)
    (destination / f"002023.SZ_latest_card.html").mkdir()
    with pytest.raises(PathGuardError, match="regular file"):
        archive_execution_card(guarded_root, card)
    assert not (destination / Path(paths["json"]).name).exists()
