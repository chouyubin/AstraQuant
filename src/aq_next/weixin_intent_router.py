"""Recognize Weixin workloads without using model output to assign authority."""
import re

_L0 = re.compile(
    r"(?:帮我|请)?(?:查(?:询|看|一下)?|看(?:看|下|一下)?|列出)"
    r"(?:我(?:的)?|当前|模拟|沙盒|本地|今天|今日|最近)*"
    r"(?:持仓|仓位|资金|余额|现金|挂单|委托|订单|成交|自选)(?:情况|详情|明细|记录|列表)?[。？?！!]?"
)
_L2 = re.compile(r"^(?:请|帮我)?(?:立即运行(?:定时任务)?|立刻运行定时任务|找|选|筛选|多角色研判|完整盘后复盘)")
_QUOTE = re.compile(
    r"(?:查(?:询|看|一下)?|看(?:看|下)?)\s*([A-Za-z0-9.\u3400-\u9fff]{2,16}?)"
    r"(?:的)?(?:现价|最新价|股价|报价)[。？?！!]?"
)
LIGHT_TOOL_STEPS = 3
LIGHT_TIMEOUT_SECONDS = 15


def route_weixin(text):
    text = text.strip()
    if _L0.fullmatch(text) or _QUOTE.fullmatch(text) or text in {"账户详情", "/last", "/memory", "/new", "下一页"} or re.fullmatch(
            r"(?:详情\s*#?[A-Fa-f0-9]{16}|/trace(?:\s+#?[A-Fa-f0-9]{16})?)", text):
        return "L0"
    return "L2" if _L2.search(text) else "L1"


def quote_query(text):
    match = _QUOTE.fullmatch(text.strip())
    return match[1] if match else None


def ad_hoc_research_kind(text):
    """Strictly opt in known read-only heavy requests; never reinterpret a mixed write."""
    from aq_next.research.short_term_screener import screening_size

    text = text.strip(" 。！!？?")
    if re.fullmatch(r"(?:请|帮我)?完整盘后复盘", text):
        return "close_review"
    if re.fullmatch(r"(?:请|帮我)?多角色研判\s*[0-9]{6}\.(?:SH|SZ|BJ)", text):
        return "team"
    if screening_size(text) and re.fullmatch(
            r"(?:请|帮我)?(?:找|选|筛选|挑选)\s*(?:[1-9][0-9]?|[一二两三四五])\s*(?:只|支)"
            r"(?:适合)?(?:短线|短期|动量)(?:买入)?(?:的)?(?:股票|标的|股)", text):
        return "short_term"
    return None
