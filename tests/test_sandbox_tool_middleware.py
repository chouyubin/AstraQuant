import json

from aq_next import sandbox_agent_runtime as agent
from aq_next.sandbox_composite_tools import build_research_composites


def call(tool, **args):
    return {"action": "tool", "tool": tool, "arguments": args}


def test_compact_research_has_at_most_eight_tools_and_blocks_unadvertised_mutation():
    attempted = []
    def native(_messages, schemas, _remaining):
        names = {item["function"]["name"] for item in schemas}
        assert len(names) <= 8
        assert "pingan_news" in names
        assert not {"manage_watchlist", "propose_cash_adjustment"} & names
        return {"tool_calls": [
            {"id": "test", "type": "function", "function": {
                "name": "manage_watchlist", "arguments": '{"action":"add","symbols":["002023.SZ"]}'}}]}

    result = agent.run_sandbox_agent_turn(
        "核对公告新闻", native_invoker=native, llm_invoker=lambda _: None, compact_tools=True,
        pingan_client=object(), tools={"manage_watchlist": lambda **params: attempted.append(params),
                                     "resolve_ashare_symbol": lambda **_: None},
    )
    assert attempted == []
    assert [row["summary"] for row in result["tool_trace"][:2]] == ["TOOL_NOT_ADVERTISED", "TOOL_REPEAT_SUPPRESSED"]


def test_compact_intent_limits_watchlist_mutation_and_read_tools():
    from aq_next.sandbox_action_policy import tier_of, ActionTier
    from aq_next.sandbox_tool_middleware import select_schemas

    schemas = agent._schemas(dict.fromkeys(agent._TOOLS), False)

    def names(goal):
        return {row["function"]["name"] for row in select_schemas(schemas, goal, scheduled=False)}

    watch = {"manage_watchlist", "resolve_ashare_symbol", "propose_watchlist_change", "get_account_overview"}
    assert names("把紫金矿业加入自选") == names("自选管理") == watch
    assert names("帮我把紫金矿业加到自选池") == watch
    for message in ("查询自选和委托草稿", "看下持仓与盈亏", "查询盘中提醒", "核对公告新闻", "能清仓吗？"):
        advertised = names(message)
        assert advertised and all(name.startswith("pingan_") or name == "get_stock_decision_brief"
                                  or name == "screen_short_term_candidates"
                                  or tier_of(name) is ActionTier.READ_ONLY for name in advertised)
    assert "manage_intraday_alerts" in names("设个提醒")
    assert "pingan_quotes" in names("查询行情")


def test_resolves_research_alias_before_claim_without_guessing_or_rewriting_writes():
    from aq_next.ashare_symbol_resolver import AshareSymbolResolver

    calls, writes = [], []
    resolver = AshareSymbolResolver(allow_network=False)

    def kline(symbol, **_):
        calls.append(symbol)
        return {"symbol": symbol, "close": "10.12"}

    def local(query):
        if query == "重复简称":
            return {"status": "AMBIGUOUS", "match": None,
                    "candidates": [{"symbol": "601899.SH"}, {"symbol": "002023.SZ"}]}
        return resolver.resolve_query(query)

    actions = iter([call("get_intraday_kline", symbol="紫金矿业"), call("get_intraday_kline", symbol="601899"),
                    call("get_intraday_kline", symbol="SH601899"), call("get_intraday_kline", symbol="重复简称"),
                    call("manage_watchlist", action="add", symbols=["紫金矿业"]),
                    {"action": "final", "reply": "已核对行情数据。"}])
    reply = agent.run_sandbox_agent_turn(
        "核对两股行情", llm_invoker=lambda _: next(actions),
        tools={"get_intraday_kline": kline, "_resolve_research_symbol_local": local,
               "resolve_ashare_symbol": lambda **_: (_ for _ in ()).throw(AssertionError("must not auto-resolve online")),
               "manage_watchlist": lambda **kwargs: writes.append(kwargs) or {"applied": False}},
    )
    assert calls == ["601899.SH"] and reply["status"] == "SUCCESS"
    assert [row["summary"] for row in reply["tool_trace"][1:4]] == [
        "TOOL_REPEAT_SUPPRESSED", "TOOL_REPEAT_SUPPRESSED", "INVALID_ARGUMENT",
    ]
    # The watchlist schema still rejects a non-canonical write argument.
    assert reply["tool_trace"][4]["summary"] == "INVALID_ARGUMENT" and writes == []


def test_projects_large_market_payload_without_invalid_json():
    result = {"ok": True, "source": "本地样本", "data": {"symbol": "002023.SZ", "last_price": "10.12",
                                                     "bars": [{"comment": "行情样本" * 5000}]}}
    wire = agent._project_tool_result(result, agent._tool_json(result))
    output = json.loads(wire)
    assert len(wire) <= 1800 and output["truncated"] is True
    assert output["data"]["symbol"] == "002023.SZ" and output["data"]["last_price"] == "10.12"


def test_composite_returns_scoped_quotes_daily_and_news_and_preserves_redaction():
    class Provider:
        def query_quotes(self, symbols):
            assert symbols == ["002023.SZ"]
            return {"items": [{"code": "SZ002023", "price": "10.12", "as_of": "2026-12-08T15:00:00+08:00"}]}

        def query_kline(self, symbol, last_n):
            assert (symbol, last_n) == ("002023.SZ", 5)
            return {"items": [{"trade_date": "2026-12-08", "close": "10.12", "volume": 8000}]}

        def search_news(self, query, top_k):
            assert (query, top_k) == ("002023.SZ", 3)
            return {"items": [{"title": "样本公告", "url": "https://news.example/report", "source": "样本"}]}

    composites = build_research_composites({
        "resolve_ashare_symbol": lambda query: {"match": {"symbol": "002023.SZ", "name": "海特高新"}},
        "get_account_overview": lambda: {"account_values_redacted": True, "positions": ["002023.SZ"]},
        "get_intraday_kline": lambda **_: {"ok": True, "data": {"price": "10.12", "minute_source": "样本"}},
        "screen_watchlist_quotes": lambda limit: {"items": [
            {"symbol": "002023.SZ", "price": "10.12", "change_pct": 2.5, "minute_source": "样本"},
            {"symbol": "601899.SH", "price": "29.20"},
            {"symbol": "600000.SH", "price": "12", "change_pct": 9, "name": "*ST样本"},
        ]},
    }, Provider())
    reply = composites["get_stock_decision_brief"]("海特高新")
    assert reply["quote"][0]["price"] == reply["daily"][0]["close"] == reply["intraday"]["price"]
    assert reply["news"][0]["title"] == "样本公告" and not reply["gaps"]
    assert reply["position"] == {"held": True, "values_redacted": True}
    assert reply["execution_evidence"] is False
    screened = composites["screen_short_term_candidates"]()
    assert [row["symbol"] for row in screened["items"]] == ["002023.SZ"]
    assert screened["execution_evidence"] is False


def test_external_evidence_has_read_only_provenance_and_no_confirmation_authority():
    from aq_next.sandbox_action_policy import evaluate_action_policy, external_evidence
    from aq_next.sandbox_tool_middleware import select_schemas

    schema = {"type": "function", "function": {"name": "pingan_news", "description": "公告",
              "parameters": {"type": "object", "properties": {"query": {"type": "string"}}}}}
    [chosen] = select_schemas([schema], "核对公告", scheduled=True)
    assert "NEWS" in chosen["function"]["description"]
    assert chosen["function"]["parameters"] == schema["function"]["parameters"]
    assert schema["function"]["description"] == "公告"
    for origin in ("MCP", "NEWS", "MEMORY"):
        assert external_evidence(origin)["owner_confirmation"] is False
        assert external_evidence(origin)["execution_authority"] is False
        assert evaluate_action_policy("get_account_overview", "核对", origin=origin)["decision"] == "EXECUTE"
        assert evaluate_action_policy("manage_watchlist", "加入自选", origin=origin)["decision"] == "DENY"
