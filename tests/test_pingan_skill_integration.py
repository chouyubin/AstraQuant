"""Offline contracts against the installed official Ping An Skill request formats."""
import json
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import urlsplit

import pytest

from aq_next.data import pingan_skill_client as pa
from aq_next.data.source_settings import DataSourceSettings
from aq_next.persistence.profile_lease import ProfileLease


def test_symbol_mapping_market_chunks_and_reference_authority():
    calls = []

    def transport(url, headers, payload, timeout):
        calls.append(payload)
        assert url == "https://ai.stock.pingan.com/restapi/hangqing/adapter/hangQing/stockDynamic"
        assert headers["X-Skill-ID"] == "market-query" and headers["requestId"] == headers["X-Request-ID"]
        assert headers["channelId"] == "c_lite_adapgaty_a_skill" and timeout <= 8
        assert headers["X-API-Key"] == "example"
        codes = payload["codes"]
        return 200, {"code": 0, "data": {"items": [{"code": c, "price": 7, "bid1": 7} for c in codes[:-1]],
                                          "not_found": codes[-1:]}}

    client = pa.PingAnSkillClient(transport=transport, api_key="example")
    assert pa.from_pingan_symbol(pa.to_pingan_symbol("600519.SH")) == "600519.SH"
    assert pa.from_pingan_symbol("PA90501002") == "PA90501002"
    result = client.query_quotes([f"{n:06}.SZ" for n in range(1, 8)])
    assert [len(c["codes"]) for c in calls] == [5, 2]
    assert len(result["items"]) == 5 and result["not_found"] == ["SZ000005", "SZ000007"]
    assert result["authority"] == "RESEARCH_INPUT_ONLY" and result["execution_evidence"] is False
    assert all("bid1" not in row for row in result["items"])


@pytest.mark.parametrize("method,args,kwargs,endpoint,skill,payload_subset,response", [
    ("query_sector", ["半导体"], {}, "hangqing/adapter/hangQing/blockDynamic", "market-query",
     {"sector_code": "PA90501002"}, {"code": 0, "data": {"items": []}}),
    ("query_sector_stocks", ["半导体"], {}, "hangqing/adapter/hangQing/constituentDynamic", "market-query",
     {"sector_code": "PA90501002", "limit": 5}, {"code": 0, "data": {"items": []}}),
    ("query_fundflow", [["601899.SH"]], {}, "hangqing/adapter/hangQing/capitalFlow", "market-query",
     {"codes": ["SH601899"]}, {"code": 0, "data": {"items": []}}),
    ("query_kline", ["002023.SZ"], {}, "hangqing/adapter/hangQing/klineData", "market-query",
     {"code": "SZ002023", "last_n": 20}, {"code": 0, "data": {"items": []}}),
    ("search_news", ["海特高新"], {}, "zixun/e-server-transfer-service/dify/retrieval", "news-search",
     {"knowledge_id": "1_3_237_v2", "query": "海特高新"}, {"records": [{"title": "新闻"}]}),
    ("query_hot_stocks", [], {}, "hotstock/isspContentService/hotStock/list", "hot-stock",
     {"moduleCode": "hot_stock", "typeCode": "aStock", "size": 10}, {"data": {"results": {"list": [{"name": "热股", "tagList": [1]}]}}}),
    ("filter_etfs", [], {"fields": "code,etfName"}, "jinku/omm/v2/http/mop/vault/query", "etf-filter",
     {"fields": "code,etfName", "key": "ETF_FILTER"}, {"rows": [{"etfName": "样例"}]}),
    ("query_guyouquan", ["search_circle"], {"question": "半导体"}, "guyouquan/e-server-transfer-service/dify/retrieval", "guyouquan-query",
     {"knowledge_id": "1_3_287_v2"}, {"records": [{"circleId": 118}]}),
    ("query_guyouquan", ["hot_posts"], {"question": "半导体"}, "guyouquan/e-server-transfer-service/dify/retrieval", "guyouquan-query",
     {"knowledge_id": "1_3_288_v2"}, {"records": []}),
    ("query_guyouquan", ["hot_holdings"], {"circle_id": 118}, "guyouquan/follow-svc/option/stockFriendCircle/queryHotStock", "guyouquan-query",
     {"channel": "PASkill", "body": {"circleId": 118, "sortType": "1"}}, {"results": []}),
    ("filter_mutual_funds", [], {"field": "avgreturn"}, "jinku/omm/v2/http/shelf/inside/queryFundRankList", "mutual-fund-filter",
     {"ordeField": "avgreturn", "sortType": "D"}, {"data": [{"fundName": "基金", "rankExpandList": []}]}),
])
def test_skill_wire_contract(method, args, kwargs, endpoint, skill, payload_subset, response):
    def transport(url, headers, payload, timeout):
        assert url == "https://ai.stock.pingan.com/restapi/" + endpoint
        assert headers["X-API-Key"] == "fixture" and headers["X-Skill-ID"] == skill and headers["X-Request-ID"]
        assert headers.get("Authorization", "").startswith("Bearer ") == ("dify/retrieval" in endpoint)
        assert payload_subset == {k: payload[k] for k in payload_subset}
        return 200, response

    result = getattr(pa.PingAnSkillClient(api_key="fixture", transport=transport), method)(*args, **kwargs)
    if method == "query_hot_stocks":
        assert result["list"] == [{"name": "热股"}]
    if method == "filter_mutual_funds":
        assert result == [{"fundName": "基金"}]


def test_research_tagged_empty_falls_back_and_deduplicates():
    queries = []

    def transport(url, headers, body, timeout):
        queries.append(body["query"])
        assert url.endswith("/yanbao/e-server-transfer-service/dify/retrieval")
        assert headers["requestID"].startswith("skill_") and headers["Authorization"].startswith("Bearer ")
        assert body["knowledge_id"] == "1_5_520_v2" and body["retrieval_setting"]["score_threshhold"] == 0.3
        records = [] if len(queries) == 1 else [{"title": "研报", "score": .7, "content": "摘要"}] * 2
        return 200, {"records": records}

    result = pa.PingAnSkillClient(api_key="fixture", transport=transport).search_research_reports("行业周报")
    assert json.loads(queries[0])["label_value_ids"] and queries[1] == "行业周报"
    assert len(result) == 1 and result[0]["title"] == "研报"


@pytest.mark.parametrize("failure", ["RATE_LIMIT_EXCEEDED", "DAILY_QUOTA_EXCEEDED"])
def test_shared_ttl_cooldown_and_key_priority(monkeypatch, failure):
    calls = []
    now = [10.0]
    monkeypatch.setattr(pa, "time", SimpleNamespace(monotonic=lambda: now[0]))
    monkeypatch.setenv("PINGAN_SKILL_APIKEY", "env-fixture")
    def transport(url, headers, body, timeout):
        calls.append(headers["X-API-Key"])
        if len(calls) == 3:
            return 429, {"error_code": failure}
        return 200, {"code": 0, "data": {"items": [{"code": "SH600519", "name": "茅台", "price": 1}]}}

    def new():
        return pa.PingAnSkillClient(source_settings=SimpleNamespace(pingan_skill_api_key=lambda: "saved-fixture"),
                                    api_key="explicit-fixture", transport=transport)
    new().query_quotes(["600519.SH"])
    now[0] += 14
    new().query_quotes(["600519.SH"])
    now[0] += 2
    new().query_quotes(["600519.SH"])
    with pytest.raises(pa.PingAnSkillError) as exc:
        new().query_quotes(["600519.SH"], bypass_cache=True)
    assert exc.value.code == failure and exc.value.status_code == 429
    with pytest.raises(pa.PingAnSkillError):
        new().query_fundflow(["600519.SH"])
    assert calls == ["saved-fixture"] * 3


@pytest.mark.parametrize("http_status,upstream,status", [
    (200, {"code": 0, "data": {"items": [{"code": "SH600519", "name": "贵州茅台", "price": "100.00"}]}}, "DATA_AVAILABLE"),
    (401, {}, "AUTH_INVALID"), (403, {}, "ACCESS_DENIED"),
    (429, {"error_code": "RATE_LIMIT_EXCEEDED"}, "RATE_LIMITED"),
    (429, {"error_code": "DAILY_QUOTA_EXCEEDED"}, "DAILY_QUOTA_EXCEEDED"),
])
def test_probe_uses_saved_profile_and_safe_status(tmp_path, monkeypatch, http_status, upstream, status):
    def probe(url, headers, body, timeout):
        assert body == {"codes": ["SH600519"]} and headers["X-API-Key"] == "stored-fixture"
        return http_status, upstream
    monkeypatch.setattr(pa, "_http_post", probe)
    with ProfileLease.acquire(tmp_path) as lease:
        settings = DataSourceSettings(tmp_path, profile_lease=lease)
        settings.save({"provider_id": "PINGAN_SKILL", "credentials": {"api_key": "stored-fixture"}})
        result = settings.test("PINGAN_SKILL")
        assert result["status"] == status and not result["execution_evidence"]
        assert "stored-fixture" not in json.dumps(result)
        if http_status == 200:
            assert "贵州茅台" in result["message"] and "100" in result["message"]


@pytest.mark.parametrize("message,view,subject", [
    ("查一下 601899.SH 主力资金", "fundflow", "601899.SH"),
    ("看看紫金矿业资金流向", "fundflow", "紫金矿业"),
    ("半导体板块领涨股有哪些", "sector_stocks", "半导体"),
    ("今天平安热股飙升榜有哪些", "hot", "飙升榜"),
    ("今天大家都在加什么自选", "hot", "大家都在加什么自选"),
    ("查一下海特高新最新新闻和研报", "news_research", "海特高新"),
    ("看看半导体最新平安研报", "research", "半导体"),
    ("筛选高股息低估值 ETF", "etf", "高股息低估值"),
    ("股友圈半导体圈子热门持仓", "circle_holdings", "半导体"),
    ("低回撤公募基金", "fund", "低回撤"),
])
def test_chat_readonly_views(message, view, subject):
    from aq_next.sandbox_dispatch_actions import recognize_pingan_query
    from aq_next.sandbox_session_dispatcher import validate_plan, is_write_step
    from test_sandbox_session_dispatcher import _query_plan

    params = recognize_pingan_query(message)
    assert params == {"view": view, "subject": subject}
    plan = _query_plan()
    plan["steps"][0].update(op="pingan_research_query", params=params)
    assert not is_write_step(validate_plan(plan)["steps"][0])
    plan["speech_act"] = "ACTION"
    with pytest.raises(ValueError):
        validate_plan(plan)


def test_desktop_and_weixin_saved_and_missing_key_leave_ledger_untouched(tmp_path, monkeypatch):
    from test_personal_weixin import http_sandbox, post

    monkeypatch.delenv("PINGAN_SKILL_APIKEY", raising=False)
    def transport(url, headers, body, timeout):
        assert urlsplit(url).path.endswith("/blockDynamic") and body == {"sector_code": "PA90501002"}
        return 200, {"code": 0, "data": {"items": [{"sector_name": "半导体", "change_pct": "1.25"}]}}
    monkeypatch.setattr(pa, "_http_post", transport)

    with http_sandbox(tmp_path / "profile") as (workbench, base, csrf):
        workbench.execute("local_sandbox_enable", {"initial_cash": "100000", "start_automatic": False})
        store = workbench._local_sandbox_store()
        before = store.path.read_bytes()
        settings = DataSourceSettings(workbench.root, profile_lease=workbench._profile_lease)
        rc, enabled = post(base, "/api/personal-weixin/enable", {"notifications_enabled": False}, **{"X-AQN-CSRF": csrf})
        assert rc == 200
        token = json.loads(Path(enabled["connection_file"]).read_text())["token"]
        def wx(key, msg):
            rc, result = post(base, "/api/personal-weixin/bridge/message", {
                "account_id": "wechat", "sender_id": "owner", "message_id": key, "text": msg,
            }, Authorization=f"Bearer {token}")
            assert rc == 200, result
            return result["text"]

        wx("pair", "绑定 " + enabled["pairing_code"])
        for configured in (False, True):
            if configured:
                settings.save({"provider_id": "PINGAN_SKILL", "credentials": {"api_key": "fixture"}})
            message = "看看半导体板块行情"
            desktop = workbench.execute("local_sandbox_dispatch", {"message": message})
            assert desktop["read_only"] and desktop["execution_evidence"] is False
            expected = "涨跌幅（%） 1.25" if configured else "设置 → 行情来源"
            assert expected in desktop["summary"] and expected in wx("q" + str(configured), message)
            assert store.path.read_bytes() == before


def test_pingan_market_result_accepts_null_not_found_and_items():
    def transport(url, headers, payload, timeout):
        return 200, {
            "code": 0,
            "data": {
                "items": [{"code": "SH600519", "name": "贵州茅台", "price": "1532.88"}],
                "not_found": None,
            },
        }

    client = pa.PingAnSkillClient(api_key="fixture", transport=transport)
    result = client.query_quotes(["600519.SH"])
    assert result["items"][0]["price"] == "1532.88"
    assert result["not_found"] == []


def test_pingan_verification_persists_per_revision_and_resets_on_change_or_auth_failure(tmp_path, monkeypatch):
    responses = [
        (200, {"code": 0, "data": {"items": [{"code": "SH600519", "name": "贵州茅台", "price": "1532.88"}], "not_found": None}}),
        (401, None),
    ]

    def probe(url, headers, body, timeout):
        return responses.pop(0)

    monkeypatch.setattr(pa, "_http_post", probe)
    with ProfileLease.acquire(tmp_path) as lease:
        settings = DataSourceSettings(tmp_path, profile_lease=lease)
        saved = settings.save({"provider_id": "PINGAN_SKILL", "credentials": {"api_key": "key-v1"}})
        assert saved["verified"] is False
        assert settings.pingan_skill_verified_api_key() == ""

        tested = settings.test("PINGAN_SKILL")
        assert tested["status"] == "DATA_AVAILABLE"
        assert tested["verified"] is True

        cold = DataSourceSettings(tmp_path, profile_lease=lease)
        row = next(item for item in cold.list() if item["provider_id"] == "PINGAN_SKILL")
        assert row["verified"] is True
        assert row["verified_sample"]["name"] == "贵州茅台"
        assert cold.pingan_skill_verified_api_key() == "key-v1"

        replaced = cold.save({"provider_id": "PINGAN_SKILL", "credentials": {"api_key": "key-v2"}})
        assert replaced["verified"] is False
        assert cold.pingan_skill_verified_api_key() == ""

        failed = cold.test("PINGAN_SKILL")
        assert failed["status"] == "AUTH_INVALID"
        assert failed["verified"] is False
        assert cold.pingan_skill_verified_api_key() == ""


def test_market_data_prioritizes_verified_pingan_daily_and_overlays_realtime_on_1m(tmp_path, monkeypatch):
    import threading
    import urllib.error
    import urllib.request
    from http.server import ThreadingHTTPServer

    from aq_next import market_terminal as mt
    from aq_next.paper_bootstrap import create_bootstrap_application
    from aq_next.web import handler_for_bootstrap

    fail_kline = {"enabled": False}

    def pingan_transport(url, headers, payload, timeout):
        if url.endswith("/stockDynamic"):
            return 200, {
                "code": 0,
                "data": {
                    "items": [{
                        "code": "SH600519", "name": "贵州茅台", "price": "1532.88",
                        "change": "12.88", "change_pct": "0.85", "turnover_pct": "0.42",
                        "pe_ttm": "20.1", "pb": "7.3", "as_of": "2026-12-07T14:55:00+08:00",
                    }],
                    "not_found": None,
                },
            }
        if url.endswith("/capitalFlow"):
            return 200, {
                "code": 0,
                "data": {"items": [{"code": "SH600519", "main_net_inflow": 128000000, "main_net_inflow_pct": 3.5}], "not_found": None},
            }
        if url.endswith("/klineData"):
            if fail_kline["enabled"]:
                return 503, None
            return 200, {
                "code": 0,
                "data": {
                    "items": [{
                        "code": "SH600519", "name": "贵州茅台", "period": "day", "adjust": "qfq",
                        "bars": [
                            {"date": "2026-12-04", "open": "1510.00", "high": "1525.00", "low": "1505.00", "close": "1520.00", "volume": 10000},
                            {"date": "2026-12-07", "open": "1522.00", "high": "1538.00", "low": "1519.00", "close": "1532.88", "volume": 12000},
                        ],
                    }],
                    "not_found": None,
                },
            }
        raise AssertionError(f"Unexpected PingAn url: {url}")

    monkeypatch.setattr(pa, "_http_post", pingan_transport)

    def stub_terminal_read(self, symbol, *, interval="1d", limit=120, **kwargs):
        if interval == "1m":
            return {
                "symbol": symbol, "instrument_id": "CN.SH.600519", "interval": "1m",
                "bars": [
                    {"time": "2026-12-07T14:59:00+08:00", "open": "1531.00", "high": "1532.00", "low": "1530.50", "close": "1531.50", "volume": 500,
                     "provider_id": "akshare-tencent-sina@1.18.95", "provider_contract_id": "akshare-stock-zh-a-minute-sina@1.18.95", "upstream": "SINA"},
                    {"time": "2026-12-07T15:00:00+08:00", "open": "1531.50", "high": "1533.00", "low": "1531.00", "close": "1532.88", "volume": 600,
                     "provider_id": "akshare-tencent-sina@1.18.95", "provider_contract_id": "akshare-stock-zh-a-minute-sina@1.18.95", "upstream": "SINA"},
                ],
                "quote": {"last": "1532.88", "as_of": "2026-12-07T15:00:00+08:00"},
                "data": {
                    "origin": "OBSERVED_FREE", "provider": "akshare-tencent-sina@1.18.95",
                    "provider_id": "akshare-tencent-sina@1.18.95", "source_key": "AKSHARE",
                    "provider_contract_id": "akshare-stock-zh-a-minute-sina@1.18.95", "upstream": "SINA",
                    "display": True, "display_only": True, "execution_evidence": False, "paper_data_eligible": False,
                },
            }
        return {
            "symbol": symbol, "instrument_id": "CN.SH.600519", "interval": interval,
            "bars": [{"time": "2026-12-07", "open": "1522.00", "high": "1538.00", "low": "1519.00", "close": "1532.88", "volume": 12000}],
            "quote": {"last": "1532.88", "as_of": "2026-12-07"},
            "data": {"origin": "OBSERVED_FREE", "provider": "AKSHARE", "source_key": "AKSHARE", "display": True, "display_only": True, "execution_evidence": False, "paper_data_eligible": False},
        }

    monkeypatch.setattr(mt.MarketTerminal, "read", stub_terminal_read)

    with ProfileLease.acquire(tmp_path) as lease:
        settings = DataSourceSettings(lease.profile_root, profile_lease=lease)
        settings.save({"provider_id": "PINGAN_SKILL", "credentials": {"api_key": "verified-key"}})
        assert settings.test("PINGAN_SKILL")["verified"] is True

        bootstrap = create_bootstrap_application(lease.profile_root, lease)
        handler = handler_for_bootstrap(bootstrap)
        server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
        port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            def fetch(query):
                try:
                    with urllib.request.urlopen(f"http://127.0.0.1:{port}/api/market-data?{query}", timeout=10) as r:
                        return r.status, json.loads(r.read())
                except urllib.error.HTTPError as e:
                    return e.code, json.loads(e.read())

            st, daily = fetch("symbol=600519.SH&interval=1d&limit=30")
            assert st == 200
            assert daily["data"]["source_key"] == "PINGAN_SKILL"
            assert daily["data"]["execution_evidence"] is False
            assert daily["data"]["paper_data_eligible"] is False
            assert daily["pingan_realtime"]["price"] == "1532.88"
            assert daily["pingan_realtime"]["main_net_inflow"] == 128000000

            st, minute = fetch("symbol=600519.SH&interval=1m&limit=60")
            assert st == 200
            assert minute["interval"] == "1m"
            assert minute["data"]["source_key"] == "AKSHARE"
            assert minute["pingan_realtime"]["price"] == "1532.88"
            assert minute["pingan_realtime"]["minute_kline_supported"] is False
            assert "1m" in minute["pingan_realtime"]["note"]

            st, bad = fetch("symbol=600519.SH&interval=5m&provider_id=PINGAN_SKILL")
            assert st == 503 and bad["error"] == "MARKET_PINGAN_INTERVAL_UNSUPPORTED"

            fail_kline["enabled"] = True
            pa._CACHE.clear()
            st, fallback = fetch("symbol=600519.SH&interval=1d&limit=30")
            assert st == 200
            assert fallback["data"]["source_key"] == "AKSHARE"
            assert fallback["pingan_fallback_reason"] == "PINGAN_SERVICE_UNAVAILABLE"
            assert fallback["pingan_realtime"]["price"] == "1532.88"
        finally:
            server.shutdown()
            server.server_close()
            handler._aqn_history_export_manager.close()
            bootstrap.close()
