"""Finite natural spelling -> original preview DTO; no model/order service."""
import pytest

from aq_next.home_conversation import build_preview_proposal, parse_home_action


@pytest.mark.parametrize("text,instrument,side,quantity,price", [
    ("买入600000.SH 100股，限价10.50元", "CN.SH.600000", "BUY", 100, "10.50"),
    ("卖出000001.SZ数量200股限价9.05", "CN.SZ.000001", "SELL", 200, "9.05"),
    ("请买入：430047.BJ，数量：100股，限价：10.50元。", "CN.BJ.430047", "BUY", 100, "10.50"),
    ("帮我卖出:000001.sz,数量:23股,限价:0.01元.", "CN.SZ.000001", "SELL", 23, "0.01"),
    ("买入600000．SH100股，限价10．50元", "CN.SH.600000", "BUY", 100, "10.50"),
    ("卖CN.BJ.430047数量100股限价9.05元", "CN.BJ.430047", "SELL", 100, "9.05"),
    ("买入 CN.SH.600000 100股 限价10", "CN.SH.600000", "BUY", 100, "10"),
    ("买入 CN.SH.600000 数量100 限价10.50", "CN.SH.600000", "BUY", 100, "10.50"),
])
def test_explicit_shares_bind_only_to_original_preview(text, instrument, side, quantity, price):
    parsed = parse_home_action(text)
    assert parsed.operation == "SUBMIT"
    assert "尚未预览或提交" in parsed.reply
    assert build_preview_proposal(parsed=parsed, command_key="original-home-key", account_id="controlled-a", ledger_version=17) == {
        "schema": "AQN-PAPER-MANUAL-ORDER-PREVIEW-REQUEST/1", "command_key": "original-home-key",
        "account_id": "controlled-a", "expected_ledger_version": 17, "operation": "SUBMIT",
        "instrument_id": instrument, "side": side, "quantity": quantity, "limit_price": price,
    }


@pytest.mark.parametrize("text", [
    "买入600000 100股，限价10元", "买入600000.SH，限价10元", "买入600000.SH 100股",
    "买入600000.SH 100，限价10元", "买入600000.SH 数量100，限价10元",
    "买入600000.SH 一百股，限价10元", "买入600000.SH 1手，限价10元",
    "买入600000.SH 1万股，限价10元", "买入600000.SH 1.5股，限价10元",
    "买入600000.SH 100%，限价10元", "买入600000.SH 100股，市价10元",
    "买入600000.SH 100股，限价10%", "买入600000.SH 100股，限价约10元",
    "买入600000.SH 100股，限价10元？", "买入600000.SH 100股，限价10元可以吗",
    "不要买入600000.SH 100股，限价10元", "不买入600000.SH 100股，限价10元",
    "如果涨了买入600000.SH 100股，限价10元", "买入600000.SH 100股，限价10元，如果涨了",
    "买入600000.SH 100股，限价10元；卖出000001.SZ 100股，限价11元",
    "买入600000.SH和000001.SZ 100股，限价10元", "买入600000.SH 100股，限价10元再来一笔",
    "买入CN.SH.600000100股限价10", "买入600000.SS 100股，限价10元",
    "买入600000.SH 0股，限价10元", "买入600000.SH 1000000001股，限价10元",
    "买入600000.SH 100股，限价0元", "买入600000.SH 100股，限价-1元",
    "买入600000.SH 100股，限价1e2元", "买入600000.SH 100股，限价NaN元",
])
def test_incomplete_or_ambiguous_sentence_cannot_build_preview(text):
    parsed = parse_home_action(text)
    assert parsed.operation is None
    assert parsed.fields is None
    with pytest.raises(ValueError, match="HOME_ORDER_PARSE_REQUIRED"):
        build_preview_proposal(parsed=parsed, command_key="controlled", account_id="controlled-a", ledger_version=17)


def test_compact_incomplete_intent_is_clarification_not_model_completion():
    parsed = parse_home_action("买入600000.SH 100股")
    assert parsed.action_intent is True
    assert parsed.blockers == ("ORDER_LIMIT_PRICE_REQUIRED",)
    parsed = parse_home_action("买入600000 100股，限价10元")
    assert parsed.action_intent is True
    assert parsed.blockers == ("ORDER_INSTRUMENT_ID_REQUIRED",)


def test_new_spelling_does_not_relax_original_account_ledger_binding():
    parsed = parse_home_action("买入600000.SH 100股，限价10.50元")
    for account, version in [(None, 1), ("controlled-a", "1"), ("controlled-a", True), ("controlled-a", -1)]:
        with pytest.raises(ValueError, match="HOME_ORDER_BINDING_INVALID"):
            build_preview_proposal(parsed=parsed, command_key="controlled", account_id=account, ledger_version=version)


def test_other_original_operations_keep_their_existing_terms():
    oid = "O-0123456789abcdef01234567"
    assert parse_home_action(f"撤单 {oid}").fields == {"order_id": oid}
    assert parse_home_action(f"改单 {oid} 新单数量200 限价9.05").fields == {"order_id": oid, "quantity": 200, "limit_price": "9.05"}
    assert parse_home_action("清可卖部分").operation == "CLOSE_AVAILABLE"
