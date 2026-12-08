"""A-share name and code discovery; directory membership is not quote evidence."""

from __future__ import annotations

from collections.abc import Mapping
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import re
from tempfile import NamedTemporaryFile
from threading import RLock, Thread
from time import monotonic, time
import unicodedata
from urllib.parse import urlencode
from urllib.request import Request

from aq_next.data import market_transport


_ENDPOINT = "https://push2.eastmoney.com/api/qt/clist/get"
_TENCENT_SUGGEST = "https://smartbox.gtimg.cn/s3/"
_EASTMONEY_SUGGEST = "https://searchapi.eastmoney.com/api/suggest/get"
_SINA_SUGGEST = "https://suggest3.sinajs.cn/suggest/type=11,12,13,14,15"
_SELECTOR = "m:0+t:6,m:1+t:2,m:1+t:23,m:0+t:80,m:0+t:81+s:2048"
_TTL_SECONDS = 24 * 60 * 60
_FETCH_SECONDS = 8.0
_SUGGEST_TIMEOUT = 3.0
_CACHE_LOCK = RLock()
_PREFIXES = {"SH": ("60", "68"), "SZ": ("00", "30"), "BJ": ("43", "83", "87", "88", "92")}
_CODE = re.compile(r"(?:CN\.(SH|SZ|BJ)\.([0-9]{6})|([0-9]{6})(?:\.(SH|SZ|BJ))?)", re.I)
_CODE_MENTION = re.compile(r"(?<![a-z0-9.])(?:CN\.(?:SH|SZ|BJ)\.[0-9]{6}|[0-9]{6}(?:\.(?:SH|SZ|BJ))?)(?![a-z0-9]|\.[a-z])", re.I)
_NAME_SUFFIXES = ("股份有限责任公司", "股份有限公司", "有限责任公司", "有限公司", "股份", "集团", "公司", "股票")
_LEFT_CUES = ("添加", "加入", "关注", "监控", "跟踪", "观察", "查看", "看看", "研究", "分析", "查询", "买入", "卖出", "移除", "移出", "删除", "暂停", "恢复", "一下", "给我", "帮我", "把", "将", "对", "对比", "比较", "和", "与", "及", "以及", "还有", "、", "，", ",")
_RIGHT_CUES = ("帮我", "请", "的", "止损", "止盈", "仓位", "买入", "卖出", "行情", "股价", "策略", "关注", "添加", "加入", "移出", "移除", "删除", "暂停", "恢复", "不自动", "不要", "先别", "别", "只观察", "只看", "到", "至", "和", "与", "及", "以及", "还有", "怎么样", "值不值得", "能不能", "都", "全")
_POST_ACTION_CLAUSE = re.compile(
    r"(?:帮我|请(?:帮我)?|给我)?(?:关注并)?(?:添加|加入|加进|加到|加上|关注|监控|移出|移除|删除|删掉|剔除|取消关注|分析|研判|研究|对比|比较|买入|卖出|把|将)(?!并|一下)\s*[：:]?\s*(.*)"
)
_PRE_ACTION_CLAUSE = re.compile(
    r"^(.*?)(?:帮我|请(?:帮我)?|给我|都|全都|全部|先)?(?:关注|添加|加入|加进|加到|移出|移除|删除|删掉|取消关注|只观察|不要自动|不自动|先别自动|别自动|停止自动|暂停策略|恢复策略|止损|止盈|目标仓位|分析|研判|研究|对比|制定(?:策略)?|建策)"
)
_CLAUSE_TAIL = re.compile(
    r"(?:加到|加入|到|至|放进)(?:我的)?(?:自选|监控|关注|观察)(?:股|池|列表)?|"
    r"(?:并|同时|顺便)(?:关注|监控|分析|研判|制定|建策|把|将|设置?|调[整到]?|只观察|不自动|不要自动)|"
    r"(?:止损|止盈|目标仓位|仓位|建仓|入场|限价|价格|只观察|不自动|不要自动|先别|别自动|暂停|恢复|开启|关闭|制定|建策|对比|分析|研判|研究|怎么样|值不值得|能不能|买[入]?|卖[出]?)|"
    r"[。！？!?；;]|帮我|请帮我|谢谢"
)
_CLAUSE_PREFIX_STRIP = re.compile(
    r"^(?:请(?:帮我)?|帮我|给我|麻烦|把|将|给|对|从(?:我的)?(?:自选|监控|关注)(?:股|池|列表)?中?(?:移除|移出|删除|删掉|剔除)?|"
    r"先|再|另外|同时|还有|以及|关注并?|添加|加入|移出|移除|删除|分析|研判|研究|对比|比较|看看|查一下|查看|盯一下|盯着)+"
)
_INSTRUCTION_TOKEN = re.compile(
    r"(?:我的|自选|监控|关注|观察|盯盘|持仓|仓位|策略|风控|止损|止盈|熔断|复盘|全自动|半自动|自动交易|自动下单|"
    r"以上|以下|这[一二两三四五六七八九十几0-9个只支家些]|那[一二两三四五六七八九十几0-9个只支家些]|"
    r"它们|全部|所有|名单|列表|股票$|企业$|标的$|个股$|新增|添加|加入|移出|移除|删除|暂停|恢复|开启|关闭|"
    r"并|一下|看看|查看|查询|制定|建策|分析|研判|研究|对比|比较|推荐|选股|找股|龙头|板块|概念|行业|主题|"
    r"这些|那些|当前|现在|目前|怎么|如何|什么|哪些|多少|是否|有没有|如果|但是|然后|因为|所以|一下|谢谢)"
)
_QUANTITY_ONLY = re.compile(r"(?:这|那)?[一二两三四五六七八九十几0-9]+(?:个|只|支|家|股|手|元|万|%|％)?")

_CURATED = """
603992.SH 松霖科技 松霖
601899.SH 紫金矿业 紫金
002023.SZ 海特高新 海特
600519.SH 贵州茅台 茅台
000001.SZ 平安银行 平银
300750.SZ 宁德时代 宁德 宁王
002594.SZ 比亚迪 迪王
601318.SH 中国平安
600036.SH 招商银行 招行
300059.SZ 东方财富 东财
688981.SH 中芯国际 中芯
000858.SZ 五粮液
601888.SH 中国中免 中免
002475.SZ 立讯精密 立讯
600900.SH 长江电力 长电
601138.SH 工业富联 富联
600276.SH 恒瑞医药 恒瑞
000333.SZ 美的集团 美的
600030.SH 中信证券
002230.SZ 科大讯飞 讯飞
603259.SH 药明康德
688111.SH 金山办公
300308.SZ 中际旭创 旭创
002371.SZ 北方华创
600547.SH 山东黄金
000975.SZ 山金国际
600489.SH 中金黄金
002085.SZ 万丰奥威
000099.SZ 中信海直
688256.SH 寒武纪
601012.SH 隆基绿能 隆基
600809.SH 山西汾酒 汾酒
601919.SH 中远海控
000725.SZ 京东方A 京东方
601857.SH 中国石油 中石油
601088.SH 中国神华
600028.SH 中国石化 中石化
601398.SH 工商银行 工行
601988.SH 中国银行 中行
600000.SH 浦发银行 浦发
002415.SZ 海康威视 海康
300760.SZ 迈瑞医疗 迈瑞
600031.SH 三一重工
000651.SZ 格力电器 格力
601668.SH 中国建筑 中建
601766.SH 中国中车 中车
600887.SH 伊利股份 伊利
002352.SZ 顺丰控股 顺丰
300124.SZ 汇川技术 汇川
688041.SH 海光信息 海光
"""


def normalize_ashare_code_or_symbol(raw: str) -> str | None:
    if not isinstance(raw, str):
        return None
    match = _CODE.fullmatch(unicodedata.normalize("NFKC", raw).strip().upper())
    if match is None:
        return None
    prefix_board, prefix_code, suffix_code, suffix_board = match.groups()
    code = prefix_code or suffix_code
    board = next((exchange for exchange, prefixes in _PREFIXES.items() if code.startswith(prefixes)), None)
    if board and (prefix_board or suffix_board or board) == board:
        return f"{code}.{board}"
    return None


def _name_key(text: str) -> str:
    normalized = "".join(char for char in unicodedata.normalize("NFKC", text).casefold() if char.isalnum())
    while True:
        suffix = next((item for item in _NAME_SUFFIXES if len(normalized) >= len(item) + 2 and normalized.endswith(item)), None)
        if suffix is None:
            return normalized
        normalized = normalized[:-len(suffix)]


def _directory_row(raw):
    if not isinstance(raw, Mapping):
        return None
    symbol = normalize_ashare_code_or_symbol(raw.get("symbol", raw.get("code")))
    name = raw.get("name")
    if not symbol or not isinstance(name, str) or not 2 <= len(name.strip()) <= 96 or not _name_key(name):
        return None
    aliases = raw.get("aliases")
    return {"symbol": symbol, "name": name.strip(), "board": symbol[-2:], "aliases": [
        alias for alias in aliases[:16] if isinstance(alias, str) and 2 <= len(alias) <= 96
    ] if isinstance(aliases, (list, tuple)) else []}


def _eastmoney_page(page: int, page_size: int, deadline: float):
    remaining = deadline - monotonic()
    if remaining <= 0:
        raise TimeoutError("A-share directory deadline")
    query = urlencode({"pn": page, "pz": page_size, "po": 1, "np": 1, "fltt": 2, "invt": 2,
                       "fid": "f12", "fs": _SELECTOR, "fields": "f12,f13,f14"})
    request = Request(f"{_ENDPOINT}?{query}", headers={"User-Agent": "Mozilla/5.0", "Referer": "https://quote.eastmoney.com/"})
    with market_transport.open_market_url(request, timeout=min(2.5, remaining)) as response:
        data = json.loads(response.read(512 * 1024))["data"]
    total = int(data["total"])
    diff = data["diff"]
    if isinstance(diff, dict):
        diff = [diff[str(index)] for index in range(len(diff))]
    if not 0 < total <= 10_000 or not isinstance(diff, list) or not 0 < len(diff) <= page_size:
        raise ValueError("invalid A-share directory page")
    return total, diff


def _fetch_directory(deadline: float):
    total, rows = _eastmoney_page(1, 100, deadline)
    page_size = len(rows)
    page_count = (total + page_size - 1) // page_size
    if page_count > 100 or page_size > total:
        raise ValueError("invalid A-share directory size")
    if page_count > 1:
        pool = ThreadPoolExecutor(max_workers=3)
        try:
            pages = [pool.submit(_eastmoney_page, page, page_size, deadline) for page in range(2, page_count + 1)]
            for page_index, future in enumerate(pages, 1):
                reported_total, page_rows = future.result(timeout=max(0.0, deadline - monotonic()))
                if reported_total != total or len(page_rows) != min(page_size, total - page_index * page_size):
                    raise ValueError("incomplete A-share directory")
                rows.extend(page_rows)
        finally:
            pool.shutdown(wait=False, cancel_futures=True)
    if len({(row["f13"], row["f12"]) for row in rows}) != total:
        raise ValueError("duplicate A-share directory members")
    directory = []
    for row in rows:
        member = _directory_row({"symbol": row["f12"], "name": row.get("f14")})
        if member and str(row["f13"]) == ("1" if member["board"] == "SH" else "0"):
            directory.append(member)
    return directory


def _online_suggest_tencent(query: str, timeout: float) -> list[dict]:
    url = f"{_TENCENT_SUGGEST}?{urlencode({'v': 2, 't': 'gp', 'q': query})}"
    req = Request(url, headers={"User-Agent": "Mozilla/5.0", "Referer": "https://gu.qq.com/"})
    with market_transport.open_market_url(req, timeout=timeout) as resp:
        text = resp.read(32 * 1024).decode("utf-8", errors="replace")
    m = re.search(r'"([^"]*)"', text)
    if not m or not m.group(1):
        return []
    out = []
    for entry in m.group(1).split("^"):
        parts = entry.split("~")
        if len(parts) < 5:
            continue
        market, code, raw_name, pinyin, kind = parts[0].lower(), parts[1], parts[2], parts[3], parts[4]
        if market not in {"sh", "sz", "bj"} or "GP" not in kind.upper():
            continue
        name = re.sub(r"\\u([0-9a-fA-F]{4})", lambda m: chr(int(m[1], 16)), raw_name)
        sym = normalize_ashare_code_or_symbol(f"{code}.{market.upper()}")
        if sym and name.strip():
            aliases = [pinyin.strip()] if pinyin.strip() and len(pinyin.strip()) >= 2 else []
            row = _directory_row({"symbol": sym, "name": name.strip(), "aliases": aliases})
            if row:
                out.append(row)
    return out


def _online_suggest_eastmoney(query: str, timeout: float) -> list[dict]:
    url = f"{_EASTMONEY_SUGGEST}?{urlencode({'input': query, 'type': 14, 'token': 'D43BF722C8E33BDC906FB84D85E326E8', 'count': 8})}"
    req = Request(url, headers={"User-Agent": "Mozilla/5.0", "Referer": "https://quote.eastmoney.com/"})
    with market_transport.open_market_url(req, timeout=timeout) as resp:
        payload = json.loads(resp.read(64 * 1024).decode("utf-8", errors="replace"))
    rows = ((payload.get("QuotationCodeTable") or {}).get("Data")) or []
    out = []
    for item in rows:
        if not isinstance(item, Mapping):
            continue
        if str(item.get("Classify") or "") != "AStock":
            continue
        sym = normalize_ashare_code_or_symbol(str(item.get("Code") or ""))
        name = str(item.get("Name") or "").strip()
        pinyin = str(item.get("PinYin") or "").strip()
        if sym and name:
            row = _directory_row({"symbol": sym, "name": name, "aliases": [pinyin] if len(pinyin) >= 2 else []})
            if row:
                out.append(row)
    return out


def _online_suggest_sina(query: str, timeout: float) -> list[dict]:
    url = f"{_SINA_SUGGEST}&{urlencode({'key': query})}"
    req = Request(url, headers={"User-Agent": "Mozilla/5.0", "Referer": "https://finance.sina.com.cn/"})
    with market_transport.open_market_url(req, timeout=timeout) as resp:
        text = resp.read(64 * 1024).decode("gbk", errors="replace")
    m = re.search(r'"([^"]*)"', text)
    if not m or not m.group(1):
        return []
    out = []
    for entry in m.group(1).split(";"):
        parts = entry.split(",")
        if len(parts) < 5:
            continue
        sec_type, code, full_code, name = parts[1].strip(), parts[2].strip(), parts[3].strip().lower(), parts[4].strip()
        if sec_type not in {"11", "12", "13", "14", "15"}:
            continue
        board = "SH" if full_code.startswith("sh") else "SZ" if full_code.startswith("sz") else "BJ" if full_code.startswith("bj") else ""
        sym = normalize_ashare_code_or_symbol(f"{code}.{board}" if board else code)
        old_names = [p.strip() for p in parts[11:13] if len(parts) > 11 and p.strip()]
        if sym and name:
            row = _directory_row({"symbol": sym, "name": name, "aliases": [*parts[5:6], *old_names]})
            if row:
                out.append(row)
    return out


def _online_suggest_lookup(query: str, *, timeout: float = _SUGGEST_TIMEOUT) -> list[dict]:
    """Fast multi-provider online A-share suggest fallback (covers all 5,300+ SH/SZ/BJ stocks)."""
    q = str(query or "").strip()
    if not q or len(q) > 64:
        return []
    first = []
    wanted = _name_key(q)
    code = normalize_ashare_code_or_symbol(q)
    for fn in (_online_suggest_tencent, _online_suggest_eastmoney, _online_suggest_sina):
        try:
            rows = fn(q, timeout)
            if not first and rows:
                first = rows
            if any(row["symbol"] == code or any(wanted in _name_key(alias) for alias in [row["name"], *row["aliases"]])
                   for row in rows):
                return rows
        except Exception:
            continue
    return first


class AshareSymbolResolver:
    """Resolve against listed or curated names, never against model-generated names.

    An injected directory_fetcher is called without arguments and returns rows
    containing symbol/code, name, and optional aliases. No profile is implicit.
    """

    def __init__(
        self,
        profile_root: str | Path | None = None,
        *,
        allow_network: bool = True,
        directory_fetcher=None,
        suggest_fetcher=None,
    ):
        self.cache_path = Path(profile_root) / "local-sandbox" / "ashare-directory-cache.json" if profile_root is not None else None
        self._allow_network = allow_network
        self._fetcher = directory_fetcher
        self._suggest_fetcher = suggest_fetcher
        self._lock = RLock()
        self._index = None
        self._refresh_after = 0.0
        self._dynamic_rows: dict[str, dict] = {}
        self._suggest_cache: dict[str, list[dict]] = {}

    def _read_cache(self):
        if self.cache_path is None:
            return 0.0, []
        try:
            with _CACHE_LOCK, self.cache_path.open(encoding="utf-8") as stream:
                value = json.loads(stream.read(4 * 1024 * 1024))
            stamp = float(value["fetched_at"])
            rows = value["rows"]
            if value["version"] == 1 and 0 < stamp <= time() and isinstance(rows, list) and 0 < len(rows) <= 10_000:
                return stamp, rows
        except (OSError, ValueError, KeyError, TypeError):
            pass
        return 0.0, []

    def _write_cache(self, stamp, rows):
        if self.cache_path is None:
            return
        temp_path = None
        with _CACHE_LOCK:
            try:
                self.cache_path.parent.mkdir(parents=True, exist_ok=True)
                with NamedTemporaryFile(mode="w", encoding="utf-8", dir=self.cache_path.parent, delete=False) as stream:
                    temp_path = Path(stream.name)
                    json.dump({"version": 1, "fetched_at": stamp, "rows": rows}, stream, ensure_ascii=False, separators=(",", ":"))
                    stream.flush()
                    os.fsync(stream.fileno())
                os.replace(temp_path, self.cache_path)
            except OSError:
                if temp_path is not None:
                    try:
                        temp_path.unlink(missing_ok=True)
                    except OSError:
                        pass

    def _snapshot(self):
        with self._lock:
            if self._index is not None and time() < self._refresh_after:
                return self._index
            stamp, cached_rows = self._read_cache()
            if stamp + _TTL_SECONDS <= time() and (self._allow_network or self._fetcher is not None):
                deadline = monotonic() + _FETCH_SECONDS
                loaded = []

                def refresh():
                    try:
                        rows = self._fetcher() if self._fetcher is not None else _fetch_directory(deadline)
                        validated = []
                        for raw in rows:
                            row = _directory_row(raw)
                            if row is None or len(validated) >= 10_000 or monotonic() >= deadline:
                                return
                            validated.append(row)
                        loaded.extend(validated)
                    except Exception:
                        return

                worker = Thread(target=refresh, name="ashare-directory-refresh", daemon=True)
                worker.start()
                worker.join(max(0.0, deadline - monotonic()))
                if not worker.is_alive() and loaded:
                    stamp, cached_rows = time(), loaded
                    self._write_cache(stamp, cached_rows)
            by_symbol, names, aliases = {}, {}, {}
            for line in _CURATED.strip().splitlines():
                symbol, name, *short_names = line.split()
                by_symbol[symbol] = {"symbol": symbol, "name": name, "board": symbol[-2:], "aliases": short_names}
            for raw in (*cached_rows, *self._dynamic_rows.values()):
                row = _directory_row(raw)
                if row is not None:
                    previous = by_symbol.get(row["symbol"])
                    if previous:
                        row["aliases"] = list(dict.fromkeys([*row["aliases"], previous["name"], *previous["aliases"]]))[:16]
                    by_symbol[row["symbol"]] = row
            for symbol, row in sorted(by_symbol.items()):
                nkey = _name_key(row["name"])
                names.setdefault(nkey, []).append(symbol)
                # Strip trailing 'a' (e.g. 万科A -> 万科, 京东方A -> 京东方) as natural alias
                if len(nkey) >= 3 and nkey.endswith("a") and not nkey[-2].isascii():
                    aliases.setdefault(nkey[:-1], []).append(symbol)
                for alias in {_name_key(value) for value in row["aliases"]} - {"", nkey}:
                    aliases.setdefault(alias, []).append(symbol)
            by_initial = {}
            for key in sorted(names.keys() | aliases.keys(), key=lambda value: (-len(value), value)):
                by_initial.setdefault(key[0], []).append(key)
            self._index = (by_symbol, names, aliases, by_initial)
            self._refresh_after = max(time() + 60, stamp + _TTL_SECONDS)
            return self._index

    def _merge_dynamic_rows(self, rows: list[dict]) -> None:
        valid = [r for r in (_directory_row(raw) for raw in rows) if r is not None]
        if not valid:
            return
        with self._lock:
            changed = False
            for row in valid:
                prev = self._dynamic_rows.get(row["symbol"])
                if prev != row:
                    self._dynamic_rows[row["symbol"]] = row
                    changed = True
            if changed:
                self._index = None
                stamp, cached_rows = self._read_cache()
                merged = {}
                for raw in cached_rows:
                    r = _directory_row(raw)
                    if r:
                        merged[r["symbol"]] = r
                for sym, row in self._dynamic_rows.items():
                    merged[sym] = row
                if merged:
                    self._write_cache(stamp or time(), list(merged.values()))

    def _online_suggest(self, query: str) -> list[dict]:
        q = str(query or "").strip()
        if not q:
            return []
        if self._suggest_fetcher is None and not self._allow_network:
            return []
        cache_key = q.casefold()
        with self._lock:
            if cache_key in self._suggest_cache:
                return list(self._suggest_cache[cache_key])
        try:
            rows = self._suggest_fetcher(q) if self._suggest_fetcher is not None else _online_suggest_lookup(q)
            validated = [r for r in (_directory_row(raw) for raw in (rows or [])) if r is not None]
        except Exception:
            validated = []
        with self._lock:
            self._suggest_cache[cache_key] = validated
        if validated:
            self._merge_dynamic_rows(validated)
        return validated

    @staticmethod
    def _public(row):
        return {key: row[key] for key in ("symbol", "name", "board")}

    @classmethod
    def _result(cls, query, symbols, by_symbol):
        candidates = [cls._public(by_symbol[symbol]) for symbol in symbols]
        status = "RESOLVED" if len(candidates) == 1 else "AMBIGUOUS" if candidates else "UNRESOLVED"
        return {"status": status, "query": query, "match": candidates[0] if status == "RESOLVED" else None, "candidates": candidates}

    def _match_in_index(self, value: str, by_symbol, names, aliases) -> list[str]:
        symbol = normalize_ashare_code_or_symbol(value)
        if symbol:
            return [symbol] if symbol in by_symbol else []
        keyword = _name_key(value)
        if not keyword:
            return []
        exact = names.get(keyword) or aliases.get(keyword)
        if exact:
            return list(dict.fromkeys(exact))
        return sorted({sym for index in (names, aliases) for key, symbols in index.items()
                       if len(keyword) >= 2 and keyword in key for sym in symbols})

    def resolve_query(self, query: str, *, allow_unverified_code: bool = False) -> dict:
        value = query.strip() if isinstance(query, str) else ""
        if not value:
            return {"status": "UNRESOLVED", "query": "", "match": None, "candidates": []}
        by_symbol, names, aliases, _ = self._snapshot()
        matched = self._match_in_index(value, by_symbol, names, aliases)
        if not matched:
            symbol = normalize_ashare_code_or_symbol(value)
            suggest_key = symbol[:6] if symbol else value
            if self._online_suggest(suggest_key):
                by_symbol, names, aliases, _ = self._snapshot()
                matched = self._match_in_index(value, by_symbol, names, aliases)
            if not matched and symbol and allow_unverified_code:
                fallback = {"symbol": symbol, "name": symbol, "board": symbol[-2:]}
                return {"status": "RESOLVED", "query": value, "match": fallback, "candidates": [fallback]}
        return self._result(value, matched, by_symbol)

    def lookup_name(self, symbol: str) -> str:
        normalized = normalize_ashare_code_or_symbol(symbol)
        if not normalized:
            return ""
        name = self._snapshot()[0].get(normalized, {}).get("name", "")
        if not name and (self._allow_network or self._suggest_fetcher is not None):
            self._online_suggest(normalized[:6])
            name = self._snapshot()[0].get(normalized, {}).get("name", "")
        return name

    def search_by_keyword(self, keyword: str, limit: int = 8) -> list[dict]:
        value = keyword.strip() if isinstance(keyword, str) else ""
        key = _name_key(value)
        if not key or limit <= 0:
            return []
        by_symbol, names, aliases, _ = self._snapshot()
        code = normalize_ashare_code_or_symbol(value)
        ranked = [code] if code in by_symbol else []
        ranked.extend(names.get(key, ()))
        ranked.extend(aliases.get(key, ()))
        ranked.extend(symbol for symbol, row in sorted(by_symbol.items())
                      if key in _name_key(symbol) or key in _name_key(row["name"])
                      or any(key in _name_key(alias) for alias in row["aliases"]))
        if len(ranked) < limit and (self._allow_network or self._suggest_fetcher is not None):
            extra = self._online_suggest(value)
            if extra:
                by_symbol, names, aliases, _ = self._snapshot()
                for row in extra:
                    if row["symbol"] in by_symbol:
                        ranked.append(row["symbol"])
        return [self._public(by_symbol[symbol]) for symbol in list(dict.fromkeys(ranked))[:limit]]

    def _extract_clause_candidates(self, original: str) -> list[str]:
        """Extract candidate stock name/code tokens both BEFORE and AFTER Chinese action verbs."""
        clauses: list[str] = []
        pre = _PRE_ACTION_CLAUSE.match(original)
        if pre and pre.group(1).strip():
            clauses.append(pre.group(1).strip())
        for m in _POST_ACTION_CLAUSE.finditer(original):
            if not original[:m.start()].rstrip().endswith(("别", "不要", "不用", "不", "无需")):
                tail = _CLAUSE_TAIL.split(m.group(1), maxsplit=1)[0].strip()
                if tail:
                    clauses.append(tail)
        tokens: list[str] = []
        for clause in clauses:
            cleaned = _CLAUSE_PREFIX_STRIP.sub("", clause).strip()
            if not cleaned:
                continue
            for raw_tok in re.split(r"[、,，\s/｜|]+|(?<=[\u4e00-\u9fffA-Za-z0-9])(?:和|与|以及|及|还有)(?=[\u4e00-\u9fffA-Za-z0-9])", cleaned):
                tok = raw_tok.strip("\"'“”‘’《》()[]（）:：。！？!?；;")
                tok = _CLAUSE_PREFIX_STRIP.sub("", tok).strip()
                if any(mark in tok for mark in ("股票", "企业", "标的", "个股")):
                    tok = re.sub(r"(?:的)?(?:股票|企业|标的|个股)$", "", tok).strip()
                tok = re.sub(r"(?:这[一二两三四五六七八九十几0-9个只支家些].*|的?策略.*|都$|全$)", "", tok).strip()
                if not tok or not 2 <= len(tok) <= 32:
                    continue
                if _INSTRUCTION_TOKEN.search(tok) or _QUANTITY_ONLY.fullmatch(tok):
                    continue
                if (normalize_ashare_code_or_symbol(tok) or re.fullmatch(r"[A-Za-z]{2,12}", tok)
                        or re.fullmatch(r"[\u4e00-\u9fff*][\u4e00-\u9fffA-Za-z0-9·.-]+", tok)):
                    if tok not in tokens:
                        tokens.append(tok)
        return tokens

    def extract_mentions_from_text(self, text: str) -> dict:
        result = {"resolved": [], "ambiguous": [], "unresolved": []}
        original = unicodedata.normalize("NFKC", text or "")
        folded = original.casefold()
        if not folded.strip():
            return result
        by_symbol, names, aliases, by_initial = self._snapshot()
        offsets = {}

        def record(match, start):
            status = match["status"].lower()
            identity = match["match"]["symbol"] if status == "resolved" else _name_key(match["query"])
            if (status, identity) not in offsets:
                offsets[status, identity] = start
                result[status].append(match["match"] if status == "resolved" else match)

        offset = 0
        while offset < len(folded):
            code = _CODE_MENTION.match(folded, offset)
            if code and normalize_ashare_code_or_symbol(code.group()):
                record(self.resolve_query(original[offset:code.end()], allow_unverified_code=True), offset)
                offset = code.end()
                continue
            if offset and folded[offset - 1].isalnum() and not folded[max(0, offset - 8):offset].endswith(_LEFT_CUES):
                offset += 1
                continue
            for key in by_initial.get(folded[offset], ()):
                if not folded.startswith(key, offset):
                    continue
                end = offset + len(key)
                while suffix := next((value for value in _NAME_SUFFIXES if folded.startswith(value, end)), None):
                    end += len(suffix)
                if end == len(folded) or not folded[end].isalnum() or folded.startswith(_RIGHT_CUES, end):
                    record(self._result(original[offset:end], names.get(key) or aliases[key], by_symbol), offset)
                    offset = end
                    break
            else:
                offset += 1

        resolved_keys = {_name_key(item["name"]) for item in result["resolved"]} | {
            _name_key(item["symbol"]) for item in result["resolved"]
        }
        for token in self._extract_clause_candidates(original):
            tkey = _name_key(token)
            if not tkey or tkey in resolved_keys:
                continue
            # Avoid re-flagging a compound clause containing already-resolved names unless unknown part exists
            if any(rk and len(rk) >= 2 and rk in tkey for rk in resolved_keys):
                continue
            match = self.resolve_query(token, allow_unverified_code=True)
            record(match, folded.find(token.casefold()))
            if match["status"] == "RESOLVED" and match.get("match"):
                resolved_keys.add(_name_key(match["match"]["name"]))
        result["resolved"].sort(key=lambda item: offsets["resolved", item["symbol"]])
        return result
