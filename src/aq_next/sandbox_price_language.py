"""Deterministic Chinese language parsing for local sandbox price rules."""
from __future__ import annotations

import re
from decimal import Decimal
from datetime import datetime

_PRICE = r"(?P<threshold>\d+(?:\.\d+)?)\s*(?:元(?:/股)?|块钱|块)?"
_RULE_MARKERS = re.compile(r"(?:提醒|通知|提示).{0,40}(?:股价|价格|阈值|上穿|下穿|穿越|涨到|跌到|突破|跌破|达到|触及|超过)|阈值|价格.{0,5}(?:到|达|过)|(?:上穿|下穿|穿越|跌破|突破|站上|涨到|跌到|达到|触及|超过|高于|低于|至少|至多|以下|以上|上方|下方|连续|持续|不低于|不高于|放量|缩量|站稳|均线|日线|下个交易日|下一交易日|开盘|收盘前)")
_PRICE_RULE_NOUN = re.compile(r"价格规则|股价规则|条件(?:规则|单|委托)|价格提醒|股价提醒|提醒规则|规则草稿|草稿")
_PRICE_REFERENCE = re.compile(r"股价|价格|阈值|点位|\d+(?:\.\d+)?\s*(?:元|块钱|块)")
_RULE_ACTION = re.compile(r"买入|买进|买(?!不)|接|加仓|卖出|卖掉|卖(?!不)|提醒|通知|提示")
_UNSUPPORTED_TECHNICAL = re.compile(r"放量|缩量|站稳|均线|日线")
_UNSUPPORTED_PERSISTENCE = re.compile(
    r"站稳|连续.{0,16}(?:根|条|K线|分钟线|日线|满足|收|站|处于|保持)|持续(?:收|站|满足|位于|处于|保持)"
)
_UNSUPPORTED_DISJUNCTION = re.compile(r"或者|或(?!更高|更低)|要么|任一条件|满足其一")
_CANDLE_SEQUENCE = re.compile(
    r"(?:连续|连着)?\s*(?P<count>\d+|[一二两三四五六七八九十百千]+)\s*(?:根|条)\s*"
    r"(?P<interval>\d+\s*分钟|[一二两三四五六七八九十]+分钟)?\s*(?:K线|线)"
)
_RULE_ID = re.compile(r"(?<![A-Z0-9])(?:PR|RULE)-[A-Z0-9-]{4,48}(?![A-Z0-9])", re.I)
_SCHEDULE_ID = re.compile(r"(?<![A-Z0-9])PRSC-[A-Z0-9-]{8,48}(?![A-Z0-9])", re.I)
_CONFIRM = re.compile(r"^(?:我)?(?:确认|确定|执行)创建规则\s+(?P<draft>[A-Z0-9-]{4,64})[。！!]?$")
_SCHEDULE_CONFIRM = re.compile(r"^(?:我)?确认安排恢复\s+(?P<draft>[A-Z0-9-]{4,64})[。！!]?$")
_QUOTED_OR_REFERENTIAL = re.compile(r"[“”‘’「」『』]|(?:例如|比如|假设这句话|引用|讨论|解释一下|是什么意思|什么意思|会花多少钱|多少钱|成本多少|预算多少|会怎样|会如何|有什么影响|有何影响|后果|影响|为什么|能否|可以吗|行不行|会不会|是否|要不要|怎么理解|如何理解|[？?])")
_NEGATED_CONTROL = re.compile(r"(?:不要|别|先别|暂不|不想).{0,10}(?:暂停|停用|停止|恢复|继续|取消|删除|撤销)")
_NUM = r"(?:\d+|[零一二两三四五六七八九十百千]+)"
_TRIGGER_LIMIT = rf"(?:最多|至多|不超过|总共|共)(?:触发)?\s*{_NUM}\s*次"
_QUANTITY = re.compile(r"(?P<quantity>\d+|[零一二两三四五六七八九十百千]+)\s*(?P<unit>股|手)")
_PAUSE = re.compile(r"暂停|停用|停止")
_RESUME = re.compile(r"恢复|继续")
_CANCEL = re.compile(r"取消|删除|撤销")
_QUERY = re.compile(r"(?:查询|查看|列出|看看|有哪些|当前|状态).{0,12}(?:规则|提醒)|(?:规则|提醒).{0,8}(?:状态|列表|有哪些|详情|查询|查看)")
_FUTURE_CONTROL = re.compile(r"明天|后天|下周|以后|之后|再(?:来|去|次)")
_FUTURE_DATE = re.compile(r"明天|后天|下周")


def _number(value: str) -> int:
    if value.isdecimal():
        return int(value)
    digits = {"零": 0, "一": 1, "二": 2, "两": 2, "三": 3, "四": 4, "五": 5,
              "六": 6, "七": 7, "八": 8, "九": 9}
    units = {"十": 10, "百": 100, "千": 1_000}
    total = current = 0
    for char in value:
        if char in digits:
            current = digits[char]
        elif char in units:
            total += (current or 1) * units[char]
            current = 0
    return total + current


def _is_price_rule_domain(text: str) -> bool:
    has_control = bool(_PAUSE.search(text) or _RESUME.search(text) or _CANCEL.search(text))
    if _RULE_ID.search(text) or _SCHEDULE_ID.search(text) or _PRICE_RULE_NOUN.search(text):
        return True
    if has_control and re.search(r"规则|提醒", text):
        return True
    if has_control and re.search(r"(?:它|这条|这只|这个)(?:规则)?", text):
        return True
    if _QUERY.search(text) and re.search(r"规则|提醒", text):
        return True
    return bool(_RULE_MARKERS.search(text) and _RULE_ACTION.search(text)
                and (_PRICE_REFERENCE.search(text) or _UNSUPPORTED_TECHNICAL.search(text)
                     or re.search(r"(?:每个?交易日|交易日.{0,8}\d{1,2}:\d{2})", text)))


def _estimate_question(text: str) -> dict | None:
    if not re.search(r"会花多少钱|需要多少资金|要花多少钱|成本多少|金额多少|多少钱", text):
        return None
    quantity = _QUANTITY.search(text)
    if not quantity:
        return None
    count = _number(quantity.group("quantity")) * (100 if quantity.group("unit") == "手" else 1)
    price_text = re.sub(r"(?<!\d)\d{6}(?:\.(?:SH|SZ|BJ))?(?!\d)", " ", text, flags=re.I)
    price_text = _QUANTITY.sub(" ", price_text)
    prices = re.findall(_PRICE, price_text)
    if count <= 0 or len(prices) != 1:
        return None
    price = Decimal(prices[0])
    if price <= 0 or price > Decimal("1000000") or len(prices[0].partition(".")[2]) > 2:
        return None
    amount = price * count
    return {"kind": "estimate", "price": f"{price:.2f}", "quantity": count, "amount": f"{amount:.2f}"}


def parse_sandbox_price_language(message: str) -> dict | None:
    """Return a rule draft/control/query intent, or None for unrelated chat.

    The parser never creates or submits orders. Missing required rule terms are
    represented as an incomplete draft so the caller can ask for them safely.
    """
    text = str(message or "").strip()
    if not _is_price_rule_domain(text):
        return None
    rule_id = _RULE_ID.search(text)
    schedule_id = _SCHEDULE_ID.search(text)
    has_control = bool(_PAUSE.search(text) or _RESUME.search(text) or _CANCEL.search(text))
    if _NEGATED_CONTROL.search(text):
        return {"kind": "discussion"}
    if _QUERY.search(text) and not has_control:
        return {"kind": "query"}
    if _QUOTED_OR_REFERENTIAL.search(text):
        estimate = _estimate_question(text)
        if estimate:
            return estimate
        return {"kind": "question" if re.search(r"(?:[？?]|会花多少钱|多少钱|成本多少|会怎样|会如何|影响|后果|为什么|能否|可以吗|是否|要不要|会不会)", text) else "discussion"}
    if _CANCEL.search(text) and (schedule_id or re.search(r"安排|未来恢复|延迟恢复", text)):
        return {"kind": "scheduled_control_cancel", "schedule_id": schedule_id.group().upper() if schedule_id else None,
                "rule_id": rule_id.group().upper() if rule_id else None}
    if has_control and _FUTURE_CONTROL.search(text):
        if not _RESUME.search(text):
            return {"kind": "discussion"}
        exact_date = re.search(r"(?<!\d)(20\d{2}-\d{2}-\d{2})(?!\d)", text)
        tomorrow = bool(re.search(r"明天|明日", text))
        after_tomorrow = bool(re.search(r"后天", text))
        if exact_date:
            timing = {"effective_date": exact_date.group(1), "day_phrase": exact_date.group(1)}
        elif tomorrow or after_tomorrow:
            timing = {"relative_days": 2 if after_tomorrow else 1,
                      "day_phrase": "后天" if after_tomorrow else "明天"}
        else:
            return {"kind": "discussion"}
        return {"kind": "scheduled_control_draft", "action": "RESUME",
                "rule_id": rule_id.group().upper() if rule_id else None, **timing}
    if has_control and (rule_id or re.search(r"规则|提醒|(?:它|这条|这只|这个)(?:规则)?", text)):
        action = "CANCEL" if _CANCEL.search(text) else "RESUME" if _RESUME.search(text) else "PAUSE"
        return {"kind": "control", "action": action,
                "rule_id": rule_id.group().upper() if rule_id else None}
    if _QUERY.search(text):
        return {"kind": "query"}

    if not _RULE_MARKERS.search(text):
        # A narrowly phrased correction may refer to the previous draft. The
        # router supplies that draft and merges only these explicitly parsed fields.
        if not re.search(r"(?:草稿|刚才那条|刚才的规则).{0,12}(?:改|调整|设)|(?:把|将)(?:刚才|这条)?(?:草稿|规则).{0,8}(?:改|调整|设)", text):
            return None

    if re.search(r"(?:草稿|刚才那条|刚才的规则).{0,12}(?:改|调整|设)|(?:把|将)(?:刚才|这条)?(?:草稿|规则).{0,8}(?:改|调整|设)", text):
        correction = {"kind": "correction", "fields": {}, "missing": []}
        threshold = re.search(rf"(?:阈值|价格|触发价)(?:改为|调整为|设为|改成|调到|为)?\s*({_PRICE})", text)
        if threshold:
            correction["fields"]["threshold"] = threshold.group("threshold")
        quantity = _QUANTITY.search(text)
        if quantity:
            qty = _number(quantity.group("quantity")) * (100 if quantity.group("unit") == "手" else 1)
            correction["fields"]["quantity"] = qty
        trigger = re.search(rf"(?:最多|至多|不超过)(?:触发)?\s*({_NUM})\s*次", text)
        if trigger:
            correction["fields"]["max_triggers"] = _number(trigger.group(1))
        if not correction["fields"]:
            return {"kind": "discussion"}
        return correction

    result = {"kind": "draft", "complete": False, "missing": []}
    candle_match = _CANDLE_SEQUENCE.search(text)
    candle_filter = None
    or_conditions = None
    if candle_match:
        count = _number(candle_match.group("count"))
        interval = (candle_match.group("interval") or "").replace(" ", "")
        if interval in {"5分钟", "五分钟"} and 2 <= count <= 10:
            candle_up = bool(re.search(r"(?:收在|收于).{0,12}(?:上方|之上)|(?:收盘价|收盘).{0,10}(?:高于|站上|超过)|(?:站上|高于).{0,8}(?:阈值|价格)", text))
            candle_down = bool(re.search(r"(?:收在|收于).{0,12}(?:下方|之下)|(?:收盘价|收盘).{0,10}(?:低于|跌破|小于)|(?:跌破|低于).{0,8}(?:阈值|价格)", text))
            if candle_up != candle_down:
                candle_filter = {"interval": "5m", "count": count,
                                 "direction": "ABOVE" if candle_up else "BELOW"}
            else:
                result["missing"].append("连续K线规则须明确收盘价在阈值上方或下方")
        else:
            result["missing"].append("目前只支持连续2至10根已完结的5分钟K线")
    if _UNSUPPORTED_PERSISTENCE.search(text) and candle_filter is None:
        result["missing"].append("连续K线或持续满足条件尚未支持；不能降级为单次穿越")
    disjunction = re.split(r"或者|或", text)
    if len(disjunction) == 2:
        operator_pattern = re.compile(r"(上穿|向上穿越|突破|站上|下穿|向下穿越|跌破|高于|超过|低于|达到)\s*(\d+(?:\.\d+)?)\s*(?:元(?:/股)?|块钱|块)?")
        predicates = []
        for clause in disjunction:
            matches = list(operator_pattern.finditer(clause))
            if len(matches) != 1:
                predicates = []
                break
            op, value = matches[0].groups()
            cond = ("CROSS_UP" if op in {"上穿", "向上穿越", "突破", "站上"} else
                    "CROSS_DOWN" if op in {"下穿", "向下穿越", "跌破"} else
                    "ABOVE" if op in {"高于", "超过"} else
                    "BELOW" if op == "低于" else "AT_OR_ABOVE")
            predicates.append({"condition": cond, "threshold": value})
        if len(predicates) == 2 and not candle_filter and not _UNSUPPORTED_TECHNICAL.search(text):
            or_conditions = predicates
        elif _UNSUPPORTED_DISJUNCTION.search(text):
            result["missing"].append("“或”条件仅支持两个明确的单一价格谓词、同一动作和一次触发")
    elif _UNSUPPORTED_DISJUNCTION.search(text):
        result["missing"].append("“或”条件仅支持两个明确的单一价格谓词、同一动作和一次触发")
    if _FUTURE_DATE.search(text) and not re.search(r"\d{4}-\d{2}-\d{2}", text):
        result["missing"].append("相对未来日期不能作为立即生效规则；请提供明确有效日期")
    next_day_phrase = bool(re.search(r"下个交易日|下一交易日", text))
    derived_time = None
    if next_day_phrase:
        if re.search(r"开盘后\s*(?:5|五)\s*分钟", text):
            derived_time = "09:35"
        elif re.search(r"收盘前\s*(?:5|五)\s*分钟", text):
            derived_time = "14:55"
        elif re.search(r"开盘(?:时|钟)?(?:买|卖|提醒|通知|提示|触发|执行|委托|突破|跌破|上穿|下穿|达到|高于|低于|站上|，|,|$)", text):
            derived_time = "09:30"
        else:
            result["missing"].append("下个交易日开盘后需明确时刻；仅支持开盘09:30、开盘后5分钟09:35或收盘前5分钟14:55")
        if derived_time:
            result["next_trading_day"] = True
    # Remove share counts, trigger counts, and explicit stock codes before
    # identifying the single price threshold. Extra numbers remain visible.
    price_text = re.sub(r"(?<!\d)\d{6}(?:\.(?:SH|SZ|BJ))?(?!\d)", " ", text, flags=re.I)
    price_text = re.sub(r"\d{4}-\d{2}-\d{2}", " ", price_text)
    price_text = _CANDLE_SEQUENCE.sub(" ", price_text)
    price_text = re.sub(r"下个交易日|下一交易日|开盘后\s*(?:5|五)\s*分钟|收盘前\s*(?:5|五)\s*分钟|开盘(?:时|钟)?", " ", price_text)
    price_text = _QUANTITY.sub(" ", price_text)
    price_text = re.sub(_TRIGGER_LIMIT, " ", price_text)
    price_text = re.sub(r"限价\s*[¥￥]?\s*\d+(?:\.\d+)?\s*(?:元(?:/股)?|块钱|块)?", " ", price_text)
    price_text = re.sub(r"(?:总预算|总额|预算|累计预算|金额上限)\s*[为是:：]?\s*[¥￥]?\s*\d+(?:\.\d+)?\s*(?:元|块钱|块)?", " ", price_text)
    price_text = re.sub(r"\d{1,2}:\d{2}", " ", price_text)
    price_text = re.sub(r"\d+(?:\.\d+)?\s*[%％]", " ", price_text)
    price_text = re.sub(r"\d+\s*日均线", " ", price_text)
    price_text = re.sub(r"量比(?:达到|超过|大于)?\s*\d+(?:\.\d+)?\s*(?:倍)?", " ", price_text)
    mentions = re.findall(_PRICE, price_text)
    if or_conditions:
        result["condition_any"] = or_conditions
        result["threshold"] = or_conditions[0]["threshold"]
    elif len(mentions) == 1:
        result["threshold"] = mentions[0]
        if float(mentions[0]) <= 0 or float(mentions[0]) > 1_000_000 or len(mentions[0].partition(".")[2]) > 2:
            result["missing"].append("0.01至1000000元且最多两位小数的单一价格阈值")
    elif mentions:
        result["missing"].append("单一价格阈值（不可包含第二个价格或金额条件）")
    else:
        result["missing"].append("价格阈值")

    direction_text = re.sub(_TRIGGER_LIMIT, " ", text)
    up = bool(re.search(r"上穿|向上穿越|从下往上|突破|站上", direction_text))
    down = bool(re.search(r"下穿|向下穿越|从上往下|跌破", direction_text))
    if up and down and not or_conditions:
        result["missing"].append("只支持一个方向的单一条件")
    if or_conditions:
        result["condition"] = or_conditions[0]["condition"]
        result["max_triggers"] = 1
    elif candle_filter:
        result["condition"] = "AT_OR_ABOVE" if candle_filter["direction"] == "ABOVE" else "AT_OR_BELOW"
    elif up and not or_conditions:
        result["condition"] = "CROSS_UP"
    elif down and not or_conditions:
        result["condition"] = "CROSS_DOWN"
    elif re.search(r"至少|以上|或更高|不低于", direction_text):
        result["condition"] = "AT_OR_ABOVE"
    elif re.search(r"至多|以下|或更低|不高于|跌到", direction_text):
        result["condition"] = "AT_OR_BELOW"
    elif re.search(r"达到|涨到|触及|股价.{0,4}(?:到|达)|价格.{0,4}(?:到|达)", direction_text):
        result["condition"] = "AT_OR_ABOVE"
    elif re.search(r"高于|超过", direction_text):
        result["condition"] = "ABOVE"
    elif re.search(r"低于", direction_text):
        result["condition"] = "BELOW"
    else:
        result["missing"].append("触发方向（上穿/下穿）")
    filter_fields = {}
    if candle_filter:
        filter_fields["consecutive_candles"] = candle_filter
    ma = re.search(r"(?:站稳|高于|在)?\s*(\d+)\s*日均线(?:之上|上方)?", text)
    if ma:
        filter_fields["moving_average_days"] = int(ma.group(1))
    vol = re.search(r"(?:放量|成交量(?:达到|超过|大于)?|量比(?:达到|超过|大于)?)\s*(\d+(?:\.\d+)?)\s*(?:倍)?", text)
    if vol:
        filter_fields["volume_ratio_min"] = vol.group(1)
    if _UNSUPPORTED_TECHNICAL.search(text) and not (ma or vol):
        result["missing"].append("组合技术条件需明确均线天数或放量倍数")
    if filter_fields:
        result["filters"] = filter_fields

    action_text = re.sub(r"(?:不要|别|先不|暂不|不想|不必|不用)\s*(?:再)?(?:买入?|卖出?|接入?)", " ", text)
    add = bool(re.search(r"加仓|阶梯补仓|阶梯加仓", action_text))
    buy = bool(re.search(r"买入|买进|买(?!不)|接", action_text))
    sell = bool(re.search(r"卖出|卖掉|卖(?!不)", action_text))
    if sum((add, buy, sell)) > 1:
        result["missing"].append("单一动作（买入、阶梯加仓或卖出）")
    elif add:
        result["action"] = "ADD"
        steps = []
        for clause in re.split(r"[，,；;]|然后|接着|再(?=(?:下跌|回落|跌))", text):
            ladder = re.search(r"(?:每)?(?:下跌|回落|跌)\s*(\d+(?:\.\d+)?)\s*[%％]", clause)
            budget_percent = re.search(r"(\d+(?:\.\d+)?)\s*[%％]\s*(?:的)?(?:阶预算|预算|资金)|(?:每阶|每次|每档)预算\s*(\d+(?:\.\d+)?)\s*[%％]", clause)
            if ladder and budget_percent:
                drop = Decimal(ladder.group(1))
                pct_text = next(group for group in budget_percent.groups() if group)
                pct = Decimal(pct_text)
                if not Decimal("0") < drop < Decimal("100") or not Decimal("0") < pct <= Decimal("100"):
                    result["missing"].append("阶梯跌幅和单阶预算百分比须在有效范围内")
                steps.append({"drop_pct": str(drop), "budget_pct": str(pct)})
        if steps:
            result["add_ladder"] = steps
            result["max_triggers"] = len(steps)
            drops = [Decimal(step["drop_pct"]) for step in steps]
            if len(steps) > 10 or any(left >= right for left, right in zip(drops, drops[1:])):
                result["missing"].append("阶梯最多10档，跌幅须逐档递增")
            if sum(Decimal(step["budget_pct"]) for step in steps) > Decimal("100"):
                result["missing"].append("各阶预算百分比合计不得超过100%")
        else:
            result["missing"].append("阶梯加仓需明确每阶跌幅和预算百分比")
    elif buy and sell:
        result["missing"].append("单一动作（买入或卖出）")
    elif buy or sell:
        result["action"] = "BUY" if buy else "SELL"
        qty = _QUANTITY.search(text)
        if qty:
            count = _number(qty.group("quantity"))
            result["quantity"] = count * (100 if qty.group("unit") == "手" else 1)
            if result["quantity"] < 100 or result["quantity"] % 100 or result["quantity"] > 10_000_000:
                result["missing"].append("100股整数倍且不超过1000万股")
        else:
            result["missing"].append("固定股数")
    elif re.search(r"提醒|通知|提示", text):
        result["action"] = "ALERT"
    else:
        result["missing"].append("触发动作（提醒、买入或卖出）")

    limit_price = re.search(r"限价\s*[¥￥]?\s*(\d+(?:\.\d+)?)\s*(?:元(?:/股)?|块钱|块)?", text)
    if limit_price:
        result["execution_limit_price"] = limit_price.group(1)
    budget = re.search(r"(?<!每阶)(?<!每次)(?<!每档)(?:总预算|累计预算|总额|金额上限|预算)\s*[为是:：]?\s*[¥￥]?\s*(\d+(?:\.\d+)?)(?!\s*[%％])\s*(?:元|块钱|块)?", text)
    if budget:
        amount = Decimal(budget.group(1))
        if amount <= 0 or amount > Decimal("100000000"):
            result["missing"].append("预算须大于0且不超过100000000元")
        result["total_budget"] = str(amount)
    if result.get("action") == "ADD" and "total_budget" not in result:
        result["missing"].append("阶梯加仓需明确总预算")
    times = re.findall(r"(?<!\d)(\d{1,2}:\d{2})(?!\d)", text)
    if times and re.search(r"交易日|每天|每个工作日", text):
        if any(int(hour) > 23 or int(minute) > 59 for hour, minute in (time.split(":") for time in times)):
            result["missing"].append("交易日调度时间须为有效的24小时制时刻")
        else:
            result["schedule"] = {"times": sorted(set(times)), "weekdays": [1, 2, 3, 4, 5]}
    elif derived_time:
        result["schedule"] = {"times": [derived_time], "weekdays": [1, 2, 3, 4, 5]}
    elif re.search(r"交易日|每天|每个工作日", text) and not times:
        result["missing"].append("交易日调度需明确时刻（HH:MM）")
    if re.search(r"限价|预算|总额|限额|用\s*[¥￥]?\s*\d|[%％]|百分之", text):
        recognized_addon = bool(limit_price or budget or result.get("add_ladder") or filter_fields)
        if not recognized_addon:
            result["missing"].append("无法识别限价、预算或百分比条件")
    if re.search(r"且|并(?:且)?|同时|或者|以及|只要|除非|否则|之后|然后|再|接着|随后|另外", text):
        recognized_compound = bool(limit_price or budget or result.get("add_ladder") or filter_fields or result.get("schedule"))
        if not recognized_compound:
            result["missing"].append("不支持附加条件")
        clauses = re.split(r"[，,；;]|(?:并且|并|且|同时|或者|以及|只要|除非|否则|之后|然后|接着|随后|另外|再)", text)
        for clause in clauses[1:]:
            if not clause.strip():
                continue
            if re.search(r"买入|买进|买|卖出|卖掉|卖|接|提醒|通知|提示|股|手|限价|预算|总额|均线|日线|放量|缩量|量比|\d{1,2}:\d{2}|交易日|当日有效|今天|今日|跌|回落|上涨|上穿|下穿|突破|达到|高于|超过|低于|至少|至多|\d{4}-\d{2}-\d{2}|\d+\s*[%％]", clause) is None:
                result["missing"].append("存在未识别的附加条件，需重新说明完整规则")
                break
    dates = re.findall(r"(?<!\d)(\d{4}-\d{2}-\d{2})(?!\d)", text)
    if dates:
        try:
            parsed_dates = [datetime.strptime(value, "%Y-%m-%d").date() for value in dates]
            if len(parsed_dates) == 1:
                result["valid_until"] = parsed_dates[0].isoformat()
            elif len(parsed_dates) == 2:
                if parsed_dates[0] > parsed_dates[1]:
                    result["missing"].append("有效起止日期顺序无效")
                result["valid_from"], result["valid_until"] = parsed_dates[0].isoformat(), parsed_dates[1].isoformat()
            else:
                result["missing"].append("只支持一个有效日期或一组起止日期")
        except ValueError:
            result["missing"].append("有效日期须为真实的YYYY-MM-DD日期")
    elif result.get("next_trading_day"):
        pass
    elif re.search(r"当日有效|今天(?:有效|内|之前|以前)?|今日(?:有效|内|之前|以前)?|当天有效|仅限今天|只在今天", text):
        pass
    else:
        result["missing"].append("当日有效")
    trigger_count = re.search(rf"(?:最多|至多|不超过|总共|共)(?:触发)?\s*({_NUM})\s*次", text)
    if trigger_count:
        requested_triggers = _number(trigger_count.group(1))
        if result.get("action") == "ADD" and requested_triggers != len(result.get("add_ladder", [])):
            result["missing"].append("阶梯加仓触发次数必须与阶梯数一致")
        result["max_triggers"] = requested_triggers
        if not 1 <= result["max_triggers"] <= 10:
            result["missing"].append("有限触发次数（1至10）")
    else:
        result.setdefault("max_triggers", 1)
        if re.search(r"重触发|重复触发|再次触发", text):
            result["missing"].append("请明确规则的最多总触发次数（1至10）")
    result["complete"] = not result["missing"]
    return result


def parse_rule_confirmation(message: str) -> str | None:
    match = _CONFIRM.fullmatch(str(message or "").strip())
    return match.group("draft").upper() if match else None


def parse_scheduled_control_confirmation(message: str) -> str | None:
    match = _SCHEDULE_CONFIRM.fullmatch(str(message or "").strip())
    return match.group("draft").upper() if match else None
