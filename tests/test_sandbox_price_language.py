from aq_next.sandbox_price_language import parse_rule_confirmation, parse_sandbox_price_language
from aq_next.local_sandbox_paper import LocalSandboxStore
from aq_next.ashare_symbol_resolver import AshareSymbolResolver
from aq_next.sandbox_chat_router import dispatch_sandbox_chat
from aq_next.sandbox_multi_agent import SandboxMultiAgentStore


def test_rule_draft_parses_crossing_fixed_shares_and_bounded_retrigger():
    parsed = parse_sandbox_price_language("提醒海特高新上穿13.25元买入300股，当日有效，最多触发2次")
    assert parsed == {
        "kind": "draft", "complete": True, "missing": [], "threshold": "13.25",
        "condition": "CROSS_UP", "action": "BUY", "quantity": 300,
        "max_triggers": 2,
    }
    coded = parse_sandbox_price_language("提醒002023.SZ跌破8元接一手，当日有效")
    assert coded["complete"] is True
    assert (coded["threshold"], coded["condition"], coded["action"], coded["quantity"]) == (
        "8", "CROSS_DOWN", "BUY", 100,
    )
    assert parse_sandbox_price_language("8元以下接一手今天有效")["complete"] is True
    assert parse_sandbox_price_language("提醒茅台达到8元买一手当日有效")["condition"] == "AT_OR_ABOVE"
    budget = parse_sandbox_price_language("如果跌破8元买一手且总预算500")
    assert budget["complete"] is False
    assert budget["total_budget"] == "500"
    assert "当日有效" in budget["missing"]
    assert parse_sandbox_price_language("只提醒别买") is None
    assert parse_sandbox_price_language("如果海特高新从上往下跌破8元买一手当日有效")["condition"] == "CROSS_DOWN"
    two_prices = parse_sandbox_price_language("跌破8到7元再买")
    assert two_prices["complete"] is False
    assert any("单一价格阈值" in field for field in two_prices["missing"])
    estimate = parse_sandbox_price_language("如果跌破8元买一手会花多少钱")
    assert (estimate["kind"], estimate["amount"]) == ("estimate", "800.00")
    assert parse_sandbox_price_language("不要取消规则 PR-123456789ABC")["kind"] == "discussion"
    assert parse_sandbox_price_language("暂停规则会怎样")["kind"] == "question"

    chinese_count = parse_sandbox_price_language("今天002023.SZ高于8元买一手，至多触发两次")
    assert chinese_count["complete"] is True
    assert (chinese_count["condition"], chinese_count["threshold"], chinese_count["action"],
            chinese_count["quantity"], chinese_count["max_triggers"]) == (
        "ABOVE", "8", "BUY", 100, 2,
    )
    assert parse_sandbox_price_language("明天恢复规则 PR-123456789ABC")["kind"] == "scheduled_control_draft"
    correction = parse_sandbox_price_language("把刚才的规则草稿阈值改为8.20元")
    assert correction == {"kind": "correction", "fields": {"threshold": "8.20"}, "missing": []}


def test_next_trading_day_open_and_close_windows_require_explicit_supported_time():
    for phrase, expected in (("下个交易日开盘", "09:30"),
                             ("下个交易日开盘后5分钟", "09:35"),
                             ("下个交易日收盘前五分钟", "14:55")):
        parsed = parse_sandbox_price_language(f"海特高新{phrase}突破8元买一手")
        assert parsed["complete"] is True, parsed
        assert parsed["next_trading_day"] is True
        assert parsed["schedule"] == {"times": [expected], "weekdays": [1, 2, 3, 4, 5]}
        assert "valid_from" not in parsed and "valid_until" not in parsed
    ambiguous = parse_sandbox_price_language("海特高新下个交易日开盘后突破8元买一手")
    assert ambiguous["complete"] is False
    assert any("明确时刻" in item for item in ambiguous["missing"])


def test_alert_draft_requires_no_order_quantity_but_requires_today_expiry():
    parsed = parse_sandbox_price_language("提醒我贵州茅台跌破1400元，今天有效")
    assert parsed["complete"] is True
    assert parsed["condition"] == "CROSS_DOWN"
    assert parsed["action"] == "ALERT"
    assert "quantity" not in parsed
    assert parsed["max_triggers"] == 1


def test_rule_draft_is_incomplete_when_fixed_size_or_expiry_missing():
    parsed = parse_sandbox_price_language("海特高新上穿13元买入")
    assert parsed["complete"] is False
    assert "固定股数" in parsed["missing"]
    assert "当日有效" in parsed["missing"]


def test_ordinary_market_and_limit_orders_are_not_price_rules():
    assert parse_sandbox_price_language("买入海特高新100股") is None
    assert parse_sandbox_price_language("限价10元买入海特高新100股") is None


def test_rule_confirmation_is_exact_and_carries_draft_id():
    assert parse_rule_confirmation("确认创建规则 ABCD1234") == "ABCD1234"
    assert parse_rule_confirmation("确认创建规则 ABCD1234，顺便买入") is None


def test_only_explicit_price_rule_language_is_captured_and_measurement_is_read_only():
    for message in [
        "如果清空自选会怎样", "巡检间隔可以吗", "先不要撤销海特高新的挂单",
        "查询收益超过5%的持仓", "提醒我收益超过5%的持仓",
    ]:
        assert parse_sandbox_price_language(message) is None

    estimate = parse_sandbox_price_language("如果海特高新跌破8元买一手会花多少钱")
    assert estimate == {"kind": "estimate", "price": "8.00", "quantity": 100, "amount": "800.00"}


def test_unsupported_volume_ma_and_future_conditions_never_form_active_drafts():
    volume = parse_sandbox_price_language("今天海特高新放量才买100股")
    assert volume["kind"] == "draft"
    assert volume["complete"] is False
    assert any("放量" in value for value in volume["missing"])

    moving_average = parse_sandbox_price_language("站稳十日线再买一手")
    assert moving_average["complete"] is False
    assert any("均线" in value or "日线" in value for value in moving_average["missing"])

    tomorrow = parse_sandbox_price_language("如果海特高新明天跌破8元买一手")
    assert tomorrow["complete"] is False
    assert "当日有效" in tomorrow["missing"]


def test_supported_addons_are_parsed_without_losing_conditions():
    parsed = parse_sandbox_price_language(
        "海特高新高于8元买一手，限价8.1元，总预算5000元，10日均线之上且量比超过1.5倍，当日有效"
    )
    assert parsed["complete"] is True
    assert parsed["threshold"] == "8"
    assert parsed["execution_limit_price"] == "8.1"
    assert parsed["total_budget"] == "5000"
    assert parsed["filters"] == {"moving_average_days": 10, "volume_ratio_min": "1.5"}

    unrecognized = parse_sandbox_price_language(
        "海特高新高于8元买一手，总预算5000元且新闻利好，当日有效"
    )
    assert unrecognized["complete"] is False
    assert any("未识别" in field for field in unrecognized["missing"])

    scheduled = parse_sandbox_price_language(
        "交易日09:35和14:50，海特高新高于8元买一手，当日有效"
    )
    assert scheduled["complete"] is True
    assert scheduled["schedule"] == {"times": ["09:35", "14:50"], "weekdays": [1, 2, 3, 4, 5]}

    ladder = parse_sandbox_price_language(
        "海特高新跌破8元按每跌3%加仓每阶预算25%，总预算20000元，当日有效"
    )
    assert ladder["complete"] is True
    assert ladder["action"] == "ADD"
    assert ladder["add_ladder"] == [{"drop_pct": "3", "budget_pct": "25"}]
    assert ladder["total_budget"] == "20000"

    multi_ladder = parse_sandbox_price_language(
        "海特高新跌破8元每下跌3%加仓每阶预算25%，再下跌5%加仓每阶预算35%，总预算20000元，当日有效"
    )
    assert multi_ladder["complete"] is True
    assert multi_ladder["max_triggers"] == 2
    assert multi_ladder["add_ladder"] == [
        {"drop_pct": "3", "budget_pct": "25"}, {"drop_pct": "5", "budget_pct": "35"},
    ]


def test_router_previews_then_creates_only_on_same_session_confirmation(tmp_path):
    sandbox = LocalSandboxStore(tmp_path, "price-language-test")
    sandbox.enable(initial_cash="100000.00")
    team = SandboxMultiAgentStore(tmp_path, "price-language-test")
    common = {"sandbox_store": sandbox, "team_store": team, "profile_root": tmp_path,
              "allow_network_quotes": False, "payload": {"thread_id": "desktop-thread-1"},
              "resolver": AshareSymbolResolver(
                  tmp_path, allow_network=False,
                  directory_fetcher=lambda: [{"symbol": "002023.SZ", "name": "海特高新"},
                                             {"symbol": "600519.SH", "name": "贵州茅台"}],
              )}
    for message in [
        "今天海特高新放量才买100股",
        "站稳十日线再买一手",
        "如果海特高新明天跌破8元买一手",
    ]:
        reply = dispatch_sandbox_chat(**{**common, "payload": {**common["payload"], "message": message}})
        assert reply["kind"] == "RULE_STATUS"
        assert sandbox.status()["orders"] == []
        assert team.status()["price_rules"]["rules"] == []
    estimate = dispatch_sandbox_chat(**{
        **common, "payload": {**common["payload"],
                              "message": "如果海特高新跌破8元买一手会花多少钱"},
    })
    assert estimate["kind"] == "STATUS"
    assert "约 ¥800.00" in estimate["summary"]
    assert sandbox.status()["orders"] == []
    assert team.status()["price_rules"]["rules"] == []

    multi = dispatch_sandbox_chat(**{
        **common, "payload": {**common["payload"],
                              "message": "提醒海特高新和贵州茅台上穿13元买入200股，当日有效"},
    })
    assert multi["kind"] == "RULE_STATUS"
    assert team.status()["price_rules"]["rules"] == []
    draft = dispatch_sandbox_chat(**{
        **common, "payload": {**common["payload"], "message": "提醒海特高新上穿13.25元买入200股，当日有效，最多触发2次"},
    })
    assert draft["kind"] == "RULE_CONFIRM"
    assert team.status()["price_rules"]["rules"] == []
    assert sandbox.status()["orders"] == []

    corrected = dispatch_sandbox_chat(**{
        **common,
        "thread_context": {"previous_sandbox_result": draft},
        "payload": {**common["payload"], "message": "把刚才的规则草稿阈值改为13.30元"},
    })
    assert corrected["kind"] == "RULE_CONFIRM"
    assert corrected["confirmation"]["rule"]["threshold"] == "13.30"
    assert corrected["confirmation"]["rule"]["quantity"] == 200
    assert team.status()["price_rules"]["rules"] == []

    high_rule = dispatch_sandbox_chat(**{
        **common,
        "payload": {**common["payload"],
                    "message": "今天002023.SZ高于8元买一手，至多触发2次"},
    })
    assert high_rule["kind"] == "RULE_CONFIRM"
    assert high_rule["confirmation"]["rule"]["condition"] == "ABOVE"
    assert high_rule["confirmation"]["rule"]["max_triggers"] == 2
    assert sandbox.status()["orders"] == []

    addon_draft = dispatch_sandbox_chat(**{
        **common, "payload": {**common["payload"],
                              "message": "海特高新跌破8元按每跌3%加仓每阶预算25%，总预算20000元，当日有效"},
    })
    assert addon_draft["kind"] == "RULE_CONFIRM"
    addon_receipt = dispatch_sandbox_chat(**{
        **common,
        "thread_context": {"previous_sandbox_result": addon_draft},
        "payload": {**common["payload"], "command_key": "add-rule-confirm",
                    "message": addon_draft["confirmation"]["confirmation_text"]},
    })
    add_rule = addon_receipt["price_rule"]["rule"]
    assert (add_rule["action"], add_rule["total_budget"], add_rule["max_triggers"], add_rule["add_ladder"]) == (
        "ADD", "20000.00", 1, [{"drop_pct": "3", "budget_pct": "25"}],
    )
    assert sandbox.status()["orders"] == []

    scheduled_draft = dispatch_sandbox_chat(**{
        **common, "payload": {**common["payload"],
                              "message": "交易日09:35，贵州茅台高于8元买一手，限价8.1元，总预算5000元，10日均线之上且量比超过1.5倍，当日有效"},
    })
    assert scheduled_draft["kind"] == "RULE_CONFIRM"
    scheduled_receipt = dispatch_sandbox_chat(**{
        **common,
        "thread_context": {"previous_sandbox_result": scheduled_draft},
        "payload": {**common["payload"], "command_key": "scheduled-rule-confirm",
                    "message": scheduled_draft["confirmation"]["confirmation_text"]},
    })
    scheduled_rule = scheduled_receipt["price_rule"]["rule"]
    assert scheduled_rule["execution_limit_price"] == "8.10"
    assert scheduled_rule["total_budget"] == "5000.00"
    assert scheduled_rule["schedule"] == {"times": ["09:35"], "weekdays": [1, 2, 3, 4, 5]}
    assert scheduled_rule["filters"] == {"moving_average_days": 10, "volume_ratio_min": "1.5"}
    assert sandbox.status()["orders"] == []

    confirmation = draft["confirmation"]
    saved_draft = {"kind": "RULE_CONFIRM", "confirmation": confirmation}
    receipt = dispatch_sandbox_chat(**{
        **common,
        "thread_context": {"previous_sandbox_result": saved_draft},
        "payload": {**common["payload"], "command_key": "chat-confirm-1",
                    "message": confirmation["confirmation_text"]},
    })
    assert receipt["kind"] == "RULE_RECEIPT"
    rule = receipt["price_rule"]["rule"]
    assert (rule["symbol"], rule["condition"], rule["action"], rule["quantity"], rule["max_triggers"]) == (
        "002023.SZ", "CROSS_UP", "BUY", 200, 2,
    )
    assert sandbox.status()["orders"] == []

    replay = dispatch_sandbox_chat(**{
        **common,
        "thread_context": {"previous_sandbox_result": saved_draft},
        "payload": {**common["payload"], "command_key": "chat-confirm-replayed",
                    "message": confirmation["confirmation_text"]},
    })
    assert replay["price_rule"]["replayed"] is True
    assert len(team.status()["price_rules"]["rules"]) == 3

    status = dispatch_sandbox_chat(**{
        **common, "payload": {"thread_id": "desktop-thread-2", "message": "查看价格规则列表"},
    })
    assert status["kind"] == "RULE_STATUS"
    assert len(status["price_rules"]["rules"]) == 3
    paused = dispatch_sandbox_chat(**{
        **common, "payload": {"thread_id": "desktop-thread-1", "command_key": "pause-rule-1",
                              "message": "暂停它"},
        "thread_context": {"previous_sandbox_result": receipt},
    })
    assert paused["kind"] == "RULE_RECEIPT"
    assert paused["price_rule"]["rule"]["status"] == "PAUSED"
    cancelled = dispatch_sandbox_chat(**{
        **common, "payload": {"thread_id": "desktop-thread-2", "command_key": "cancel-rule-1",
                              "message": f"取消规则 {rule['rule_id']}"},
    })
    assert cancelled["kind"] == "RULE_RECEIPT"
    assert cancelled["price_rule"]["rule"]["status"] == "CANCELLED"

    tomorrow_restore = dispatch_sandbox_chat(**{
        **common, "payload": {"thread_id": "desktop-thread-2", "command_key": "future-restore",
                              "message": f"明天恢复规则 {rule['rule_id']}"},
    })
    assert tomorrow_restore["kind"] == "RULE_STATUS"
    persisted_cancelled = next(row for row in team.status()["price_rules"]["rules"]
                               if row["rule_id"] == rule["rule_id"])
    assert persisted_cancelled["status"] == "CANCELLED"

    wrong_session = dispatch_sandbox_chat(**{
        **common,
        "thread_context": {"previous_sandbox_result": saved_draft},
        "payload": {"thread_id": "different-thread", "message": confirmation["confirmation_text"]},
    })
    assert wrong_session["kind"] == "RULE_STATUS"
    assert len(team.status()["price_rules"]["rules"]) == 3
