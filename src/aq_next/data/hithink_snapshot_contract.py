"""Non-authorizing latest-quote parsing; page time is NOT per-symbol event time.

Pinned to the same official endpoints-prices bytes as the historical parser.
No networking, freshness certification, liquidity inference or Paper authority.
"""
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
import hashlib
import json
from urllib.parse import urlencode

from aq_next.data.hithink_contract import (
    BASE_URL, CONTRACT_ID, PROVIDER_ID, MAX_RESPONSE_BYTES, MAX_TIMESTAMP_MS,
    HithinkContractError, _constant, _decimal, _exact_keys, _integer, _pairs,
    _REQUEST_ID, _THSCODE,
)

SNAPSHOT_PATH = "/api/a-share/prices/snapshot"
# Local resource limits, not claims about the provider's service limit.
MAX_QUOTES = 1000
MAX_BATCH = 128


@dataclass(frozen=True)
class PriceSnapshotRequest:
    thscodes: tuple[str, ...] = ()
    limit: int | None = None
    offset: int | None = None

    def __post_init__(self):
        if type(self.thscodes) is not tuple:
            raise HithinkContractError("HITHINK_SNAPSHOT_REQUEST_INVALID")
        if self.thscodes:
            if (self.limit is not None or self.offset is not None
                    or len(self.thscodes) > MAX_BATCH
                    or any(type(s) is not str or _THSCODE.fullmatch(s) is None for s in self.thscodes)
                    or len(set(self.thscodes)) != len(self.thscodes)):
                raise HithinkContractError("HITHINK_SNAPSHOT_REQUEST_INVALID")
        else:
            # No accidental whole-market fetch from an empty symbol selection.
            _integer(self.limit, "limit", minimum=1, maximum=MAX_QUOTES)
            _integer(self.offset, "offset", maximum=1_000_000)

    def canonical(self):
        query = ({"thscodes": ",".join(self.thscodes)} if self.thscodes
                 else {"limit": self.limit, "offset": self.offset})
        return {"contract_id": CONTRACT_ID, "provider_id": PROVIDER_ID,
                "base_url": BASE_URL, "method": "GET", "path": SNAPSHOT_PATH,
                "query": query}

    @property
    def digest(self):
        return hashlib.sha256(json.dumps(self.canonical(), sort_keys=True,
                                        separators=(",", ":")).encode()).hexdigest()

    @property
    def path_and_query(self):
        return SNAPSHOT_PATH + "?" + urlencode(self.canonical()["query"])


@dataclass(frozen=True)
class PriceQuote:
    thscode: str
    ticker: str
    last_price: Decimal | None
    price_change: Decimal | None
    price_change_ratio_pct: Decimal | None
    open_price: Decimal | None
    high_price: Decimal | None
    low_price: Decimal | None
    prev_price: Decimal | None
    volume: int | None
    turnover: Decimal | None

    @property
    def event_time_ms(self):
        return None  # Not supplied by this endpoint; never use page timestamp.


@dataclass(frozen=True)
class PriceSnapshotResponse:
    request_digest: str
    request_id: str
    payload_hash: str
    page_latest_effective_ms: int | None
    total: int
    quotes: tuple[PriceQuote, ...]
    pagination_terminal_hint: bool | None

    @property
    def completeness(self):
        return "UNKNOWN"

    @property
    def paper_data_eligible(self):
        return False

    @property
    def execution_evidence_eligible(self):
        return False


def _number(value, field, *, signed=False):
    if value is None:
        return None
    if signed and type(value) in {int, Decimal}:
        parsed = Decimal(value)
        _decimal(parsed.copy_abs(), field, positive=False)
        return parsed
    return _decimal(value, field, positive=False)


def parse_price_snapshot_response(request: PriceSnapshotRequest, payload: bytes):
    if type(request) is not PriceSnapshotRequest:
        raise HithinkContractError("HITHINK_REQUEST_TYPE_INVALID")
    if type(payload) is not bytes or not payload or len(payload) > MAX_RESPONSE_BYTES:
        raise HithinkContractError("HITHINK_RESPONSE_SIZE_INVALID")
    try:
        body = json.loads(payload.decode("utf-8", errors="strict"), object_pairs_hook=_pairs,
                          parse_float=Decimal, parse_constant=_constant)
    except HithinkContractError:
        raise
    except (UnicodeDecodeError, ValueError, RecursionError, InvalidOperation) as exc:
        raise HithinkContractError("HITHINK_JSON_INVALID") from exc
    env = _exact_keys(body, {"code", "message", "request_id", "data"}, "envelope")
    if type(env["code"]) is not int:
        raise HithinkContractError("HITHINK_CODE_INVALID")
    if env["code"] != 0:
        raise HithinkContractError("HITHINK_UPSTREAM_ERROR", str(env["code"]))
    if type(env["message"]) is not str:
        raise HithinkContractError("HITHINK_MESSAGE_INVALID")
    rid = env["request_id"]
    if type(rid) is not str or _REQUEST_ID.fullmatch(rid) is None:
        raise HithinkContractError("HITHINK_REQUEST_ID_INVALID")
    data = _exact_keys(env["data"], {"timestamp", "total", "item"}, "data")
    stamp = data["timestamp"]
    if stamp is not None:
        _integer(stamp, "timestamp", minimum=1, maximum=MAX_TIMESTAMP_MS)
    if request.thscodes and stamp is not None:
        raise HithinkContractError("HITHINK_BATCH_TIMESTAMP_INVALID")
    total = _integer(data["total"], "total", maximum=1_000_000)
    items = data["item"]
    bound = len(request.thscodes) if request.thscodes else request.limit
    if type(items) is not list or len(items) > bound or len(items) > total:
        raise HithinkContractError("HITHINK_QUOTE_COUNT_INVALID")
    if not request.thscodes and items and request.offset + len(items) > total:
        raise HithinkContractError("HITHINK_PAGE_RANGE_INVALID")
    quotes, seen = [], set()
    fields = set(PriceQuote.__dataclass_fields__)
    for raw in items:
        row = _exact_keys(raw, fields, "quote")
        code = row["thscode"]
        if (type(code) is not str or _THSCODE.fullmatch(code) is None
                or row["ticker"] != code[:6] or code in seen
                or (request.thscodes and code not in request.thscodes)):
            raise HithinkContractError("HITHINK_QUOTE_SYMBOL_INVALID")
        seen.add(code)
        values = {key: _number(row[key], key, signed=key in {"price_change", "price_change_ratio_pct"})
                  for key in fields - {"thscode", "ticker"}}
        vol = values["volume"]
        if vol is not None:
            if vol != vol.to_integral_value() or vol > 10**15:
                raise HithinkContractError("HITHINK_VOLUME_INVALID")
            values["volume"] = int(vol)
        # Zero/null may describe unavailable market values; preserve them, never qualify.
        low, high = values["low_price"], values["high_price"]
        if low is not None and high is not None and low > high:
            raise HithinkContractError("HITHINK_OHLC_INVALID")
        for key in ("open_price", "last_price"):
            p = values[key]
            if p is not None and p > 0 and low is not None and high is not None and low > 0 and high > 0:
                if not low <= p <= high:
                    raise HithinkContractError("HITHINK_OHLC_INVALID")
        quotes.append(PriceQuote(code, row["ticker"], **values))
    return PriceSnapshotResponse(request.digest, rid, hashlib.sha256(payload).hexdigest(),
                                 stamp, total, tuple(quotes),
                                 None if request.thscodes else len(items) < request.limit)
