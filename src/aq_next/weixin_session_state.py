"""Resolve short Weixin references only in explicit, allowlisted phrases."""
import re

SLOT_TTL = 1800
_SYMBOL = re.compile(r"[0-9]{6}\.(?:SH|SZ|BJ)")
_REFERENCE = re.compile(r"它|这只|该股|第\s*[0-9]{1,2}\s*只|[0-9]{1,2}(?:\s*[,，、]\s*[0-9]{1,2})+")
_READ = re.compile(r"(?:看下|看看|查看|查询|查一下)?\s*(?P<ref>" + _REFERENCE.pattern +
                   r")(?:的)?\s*(?P<field>走势|行情|股价|价格|最新价)[？?。！!]?")
_WATCH = re.compile(r"(?:请|帮我)?(?:把|将)?\s*(?P<ref>" + _REFERENCE.pattern +
                    r")\s*(?:股票|标的)?\s*(?:加入(?:我的)?自选股?|添加到自选|加自选)[。！!]?")
_HOLDING_RISK = re.compile(r"(?:它|这只|该股)?\s*(?:还能拿|能拿|还能持有|能持有)吗[。？?！!]?")
_POSITION = re.compile(r"(?:查询|查看|看看|看下)?(?:我的|当前)?(?:持仓|持有的股票)[。？?]?")


def is_position_query(message):
    return bool(_POSITION.fullmatch(message))


def listed_symbols(items):
    return list(dict.fromkeys(
        item["symbol"] for item in items if isinstance(item, dict)
        and isinstance(item.get("symbol"), str) and _SYMBOL.fullmatch(item["symbol"])
    ))[:15]


def resolve_reference(message, symbols):
    """Return (symbols, field), or None if this is not a supported reference."""
    if _HOLDING_RISK.fullmatch(message.strip()):
        return (symbols if len(symbols) == 1 else []), "持有风险"
    read = _READ.fullmatch(message)
    match = read or _WATCH.fullmatch(message)
    if not match:
        return None
    ref = match["ref"]
    if ref in {"它", "这只", "该股"}:
        selected = symbols if len(symbols) == 1 else []
    else:
        positions = [int(number) for number in re.findall(r"[0-9]+", ref)]
        selected = ([symbols[i - 1] for i in dict.fromkeys(positions)]
                    if all(1 <= i <= len(symbols) for i in positions) else [])
    return selected, (read["field"] if read else "watchlist")
