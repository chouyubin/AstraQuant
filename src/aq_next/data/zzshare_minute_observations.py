"""Collect after-close ZZShare observations and inspect retained minute evidence."""

from collections import Counter
from datetime import date, datetime, time, timedelta, timezone
from hashlib import sha256
import json
from math import isfinite
from pathlib import Path
import re
import sys
from tempfile import TemporaryDirectory
from uuid import uuid4

from aq_next.persistence.path_guard import assert_owned_directory, assert_regular_owned_file
from aq_next.runtime_paths import resource_root, user_data_dir


PROVIDER_ID = "ZZSHARE"
_SYMBOLS = ("002023.SZ", "601899.SH", "603992.SH")
_SOURCE = "ZZSHARE_STK_MINS"
_FIELDS = ("open", "high", "low", "close", "vol", "amount")
_INVALID = "ZZSHARE_MINUTE_OBSERVATION_INVALID"
_MAX_RAW_BYTES = 1_048_576
_NOT_FOUND = "ZZSHARE_MINUTE_OBSERVATION_NOT_FOUND"
_BEIJING = timezone(timedelta(hours=8))
_MINUTE = timedelta(minutes=1)
_NOMINAL_SESSIONS = ((time(9, 30), time(11, 30)), (time(13), time(15)))
_POST_CLOSE = "POST_CLOSE_OBSERVATION_ONLY"
_INTRADAY = "INTRADAY_OBSERVATION_ONLY"
_UNKNOWN = "UNKNOWN"
_VOLUME_UNIT = "SHARE_DOCUMENTED"
_AMOUNT_UNIT = "CNY_DOCUMENTED"
_SOURCE_SEMANTICS = {
    "volume_unit": _VOLUME_UNIT, "amount_unit": _AMOUNT_UNIT,
    "timestamp_basis": _UNKNOWN, "source_label_timezone": _UNKNOWN,
    "source_label_boundary": _UNKNOWN, "price_adjustment": _UNKNOWN,
    "source_available_at": None, "source_usage_authorization": _UNKNOWN,
}
_VERSION = re.compile(r"[0-9]{8}T[0-9]{12}Z-[0-9a-f]{8}")


def _read_bounded(path: Path, limit: int) -> bytes:
    entry = assert_regular_owned_file(path, allow_missing=True)
    if entry is None:
        raise ValueError(_NOT_FOUND)
    if not 0 < entry.st_size <= limit:
        raise ValueError(_INVALID)
    with path.open("rb") as stream:
        content = stream.read(limit + 1)
    if len(content) != entry.st_size:
        raise ValueError(_INVALID)
    return content


def _retained_rows(raw: bytes, symbol: str, trade_day: date) -> list[dict]:
    body = json.loads(raw)
    if type(body) is dict and "code" in body and body["code"] not in (200, 20000):
        raise ValueError
    data = body.get("data", body) if type(body) is dict else body
    records = data.get("list") if type(data) is dict else data
    if type(records) is not list or not 1 <= len(records) <= 1000:
        raise ValueError
    rows = []
    for record in records:
        label = record["trade_time"]
        labelled = datetime.strptime(label, "%Y%m%d%H%M")
        if (labelled.strftime("%Y%m%d%H%M") != label or labelled.date() != trade_day
                or (record.get("code") or record.get("ts_code")) != symbol):
            raise ValueError
        values = {field: record.get(field) for field in _FIELDS}
        if any(value is not None and (type(value) not in (int, float) or not isfinite(value))
               for value in values.values()):
            raise ValueError
        rows.append({"trade_time": label, **values})
    return rows


def _minute_evidence(
    rows: list[dict], trade_day: date, received: datetime, started: datetime | None,
) -> dict:
    """Compare raw labels to nominal slots under both possible bar conventions."""
    labels = [row["trade_time"] for row in rows]
    counts = Counter(labels)
    observed = set(counts)
    latest = datetime.strptime(max(labels), "%Y%m%d%H%M").replace(tzinfo=_BEIJING)
    last_label_age = received - latest
    sessions = [(datetime.combine(trade_day, start, _BEIJING),
                 datetime.combine(trade_day, end, _BEIJING)) for start, end in _NOMINAL_SESSIONS]
    boundary_labels = {stamp.strftime("%Y%m%d%H%M") for session in sessions for stamp in session}
    hypotheses = {}
    for basis, label_offset in (("START", timedelta(0)), ("END", _MINUTE)):
        nominal = {}
        for start, end in sessions:
            for offset in range((end - start) // _MINUTE):
                bar_start = start + offset * _MINUTE
                nominal[(bar_start + label_offset).strftime("%Y%m%d%H%M")] = bar_start + _MINUTE
        through_receipt = {label for label, close in nominal.items() if close <= received}
        hypotheses[basis] = {
            "nominal_slots": len(nominal),
            "expected_slots_through_receipt": len(through_receipt),
            "observed_slots_through_receipt": len(observed & through_receipt),
            "missing_labels_through_receipt": sorted(through_receipt - observed),
            "outside_session_labels": sorted(observed - nominal.keys()),
            "labels_closing_after_receipt": sorted((observed & nominal.keys()) - through_receipt),
            "last_label_implied_close_age_seconds": (last_label_age - (_MINUTE - label_offset)).total_seconds(),
        }
    return {
        "first_response_label": labels[0],
        "last_response_label": labels[-1],
        "unique_label_count": len(observed),
        "duplicate_labels": sorted(label for label, count in counts.items() if count > 1),
        "nominal_boundary_labels_present": sorted(boundary_labels & observed),
        "hypothesis_timezone": "Asia/Shanghai",
        "label_hypotheses": hypotheses,
        "request_started_at": started.isoformat() if started is not None else _UNKNOWN,
        "request_elapsed_seconds": (received - started).total_seconds() if started is not None else _UNKNOWN,
        "publisher_delay_seconds": _UNKNOWN,
    }


def _selection(payload: dict, *, collect: bool = False) -> tuple[str, date]:
    fields = {"provider_id", "symbol", "trade_date"}
    optional = {"operation"} if collect else {"knowledge_cutoff"}
    error = "CONFIGURED_HISTORY_REQUEST_INVALID" if collect else "MINUTE_OBSERVATION_READ_REQUEST_INVALID"
    if (type(payload) is not dict or not fields <= set(payload) <= fields | optional
            or payload["provider_id"] != PROVIDER_ID or payload["symbol"] not in _SYMBOLS
            or (collect and payload.get("operation") != "minute_observation_collect")):
        raise ValueError(error)
    try:
        trade_day = date.fromisoformat(payload["trade_date"])
        if trade_day.isoformat() != payload["trade_date"]:
            raise ValueError
    except (TypeError, ValueError):
        raise ValueError(error) from None
    return payload["symbol"], trade_day


def _user_capture_directory(trade_day: date) -> Path:
    return user_data_dir() / "market-observations" / "zzshare" / f"zzshare-minutes-{trade_day:%Y%m%d}"


def _version_time(received_at: datetime) -> str:
    return received_at.astimezone(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")


def read_zzshare_minute_observation(payload: dict) -> dict:
    symbol, trade_day = _selection(payload)
    cutoff = None
    if "knowledge_cutoff" in payload:
        try:
            cutoff = datetime.fromisoformat(payload["knowledge_cutoff"])
            if cutoff.utcoffset() is None:
                raise ValueError
            cutoff = cutoff.astimezone(timezone.utc)
        except (TypeError, ValueError, OverflowError):
            raise ValueError("MINUTE_OBSERVATION_READ_REQUEST_INVALID") from None
    directory = _user_capture_directory(trade_day)
    directory_stat = assert_owned_directory(directory, allow_missing=True)
    if directory_stat is None and not getattr(sys, "frozen", False) and not getattr(sys, "_MEIPASS", None):
        directory = resource_root() / "build" / "orderpath" / directory.name
        directory_stat = assert_owned_directory(directory, allow_missing=True)
    if directory_stat is None:
        raise ValueError(_NOT_FOUND)

    result = _latest_capture(directory, symbol, trade_day, cutoff)
    if result is None:
        raise ValueError(_NOT_FOUND)
    return result


def inspect_zzshare_minute_capture(directory: Path, *, symbol: str, trade_date: str) -> dict:
    """Check one retained raw/receipt pair, including an externally captured intraday sample."""
    symbol, trade_day = _selection({"provider_id": PROVIDER_ID, "symbol": symbol, "trade_date": trade_date})
    assert_owned_directory(directory)
    return _read_capture(directory, symbol, trade_day, allow_intraday=True)


def _latest_capture(directory: Path, symbol: str, trade_day: date, cutoff: datetime | None = None) -> dict | None:
    result = None
    if assert_regular_owned_file(directory / f"{symbol}.raw.json", allow_missing=True) is not None:
        legacy = _read_capture(directory, symbol, trade_day)
        if cutoff is None or _received(legacy) <= cutoff:
            result = legacy
    versions = directory / symbol
    if assert_owned_directory(versions, allow_missing=True) is not None:
        cutoff_key = _version_time(cutoff) if cutoff is not None else None
        latest = max((item.name for item in versions.iterdir() if _VERSION.fullmatch(item.name)
                      and (cutoff_key is None or item.name.split("-", 1)[0] <= cutoff_key)),
                     default=None)
        if latest is not None:
            version_dir = versions / latest
            assert_owned_directory(version_dir)
            observed = _read_capture(version_dir, symbol, trade_day)
            if _version_time(_received(observed)) != latest.split("-", 1)[0]:
                raise ValueError(_INVALID)
            if result is None or _received(observed) > _received(result):
                result = observed
    return result


def _received(observation: dict) -> datetime:
    return datetime.fromisoformat(observation["observation"]["retrieved_at"])


def _endpoint(symbol: str) -> str:
    return f"https://api.zizizaizai.com/v3/market/kline/minute/{symbol}"


def _read_capture(directory: Path, symbol: str, trade_day: date, *, allow_intraday: bool = False) -> dict:
    day_key = trade_day.strftime("%Y%m%d")
    raw = _read_bounded(directory / f"{symbol}.raw.json", _MAX_RAW_BYTES)
    receipt_bytes = _read_bounded(directory / f"{symbol}.receipt.json", 64 * 1024)
    digest = sha256(raw).hexdigest()
    endpoint = _endpoint(symbol)
    try:
        receipt = json.loads(receipt_bytes)
        classification = receipt["classification"]
        if (receipt["source"] != _SOURCE or receipt["endpoint"] != endpoint
                or receipt["symbol"] != symbol or receipt["requested_trade_date"] != trade_day.isoformat()
                or receipt["params"] != {"trade_time": day_key, "freq": "1min"}
                or not (classification == _POST_CLOSE or (allow_intraday and classification == _INTRADAY))
                or receipt["http_status"] != 200 or receipt["outcome"] != "ROWS_RETURNED"
                or receipt["sha256"] != digest or receipt["response_bytes"] != len(raw)):
            raise ValueError
        utc = datetime.fromisoformat(receipt["received_utc"])
        beijing = datetime.fromisoformat(receipt["received_beijing"])
        close = datetime.combine(trade_day, _NOMINAL_SESSIONS[-1][1], _BEIJING)
        if (utc.utcoffset() != timedelta(0) or beijing.utcoffset() != timedelta(hours=8)
                or utc != beijing or (classification == _POST_CLOSE and beijing < close)):
            raise ValueError
        if classification == _INTRADAY and (
            beijing.date() != trade_day or trade_day.weekday() >= 5
            or not any(start <= beijing.time() < end for start, end in _NOMINAL_SESSIONS)
        ):
            raise ValueError
        started = None
        if "request_started_utc" in receipt:
            started = datetime.fromisoformat(receipt["request_started_utc"])
            if started.utcoffset() != timedelta(0) or started > utc:
                raise ValueError
        rows = _retained_rows(raw, symbol, trade_day)
        if receipt["row_count"] != len(rows):
            raise ValueError
    except (AttributeError, KeyError, TypeError, ValueError, OverflowError):
        raise ValueError(_INVALID) from None

    labels = [row["trade_time"] for row in rows]
    boundary = {
        "read_only": True, "paper_data_eligible": False, "model_input_authorized": False,
        "execution_authority": False, "matching_authority": False,
    }
    observation = {
        "provider_id": PROVIDER_ID, "symbol": symbol, "interval": "1m",
        "trade_date": trade_day.isoformat(), "requested_window": "FULL_TRADING_DAY",
        "observation_kind": classification,
        "first_source_label": min(labels), "last_source_label": max(labels),
        "retrieved_at": utc.isoformat(), "retrieved_at_beijing": beijing.isoformat(),
        "bar_count": len(rows), "response_sha256": digest,
    }
    return {
        "schema_id": "AQN-ZZSHARE-MINUTE-OBSERVATION/1",
        "provider_id": PROVIDER_ID, "symbol": symbol, "interval": "1m", "rows": rows,
        "missing": [{"trade_time": row["trade_time"], "field": field}
                    for row in rows for field in _FIELDS if row[field] is None],
        "observation": observation,
        "source": {**observation, "status": "AVAILABLE", "source_id": _SOURCE, "endpoint": endpoint,
                   **_SOURCE_SEMANTICS},
        "minute_evidence": _minute_evidence(rows, trade_day, utc, started),
        "cache_status": "STORED_RAW_OBSERVATION",
        **boundary,
    }


def collect_zzshare_minute_observation(payload: dict, profile_lease) -> dict:
    """One explicit request, followed by a short lease-fenced publication."""
    import requests

    symbol, trade_day = _selection(payload, collect=True)
    started = datetime.now(timezone.utc)
    close = datetime.combine(trade_day, _NOMINAL_SESSIONS[-1][1], _BEIJING)
    if trade_day.weekday() >= 5 or started < close:
        raise ValueError("ZZSHARE_MINUTE_OBSERVATION_SESSION_NOT_CLOSED")
    with profile_lease.operation():
        profile_lease.assert_owner()
        target = _user_capture_directory(trade_day) / symbol
        assert_owned_directory(target, allow_missing=True)

    endpoint = _endpoint(symbol)
    params = {"trade_time": trade_day.strftime("%Y%m%d"), "freq": "1min"}
    try:
        with requests.Session() as session:
            session.trust_env = False
            with session.get(endpoint, params=params, headers={"sdk-key": "", "Accept": "application/json"},
                             timeout=(5, 10), allow_redirects=False, verify=True, stream=True) as response:
                if response.status_code != 200:
                    raise ValueError(f"ZZSHARE_MINUTE_OBSERVATION_HTTP_{response.status_code}")
                raw = bytearray()
                for chunk in response.iter_content(16_384):
                    raw.extend(chunk)
                    if len(raw) > _MAX_RAW_BYTES:
                        raise ValueError("ZZSHARE_MINUTE_OBSERVATION_RESPONSE_TOO_LARGE")
                received = datetime.now(timezone.utc)
    except requests.RequestException:
        raise ValueError("ZZSHARE_MINUTE_OBSERVATION_CONNECTION_FAILED") from None

    try:
        rows = _retained_rows(raw, symbol, trade_day)
        if received < started:
            raise ValueError
    except (AttributeError, KeyError, TypeError, ValueError, OverflowError):
        raise ValueError(_INVALID) from None
    receipt = {
        "source": _SOURCE, "endpoint": endpoint, "symbol": symbol,
        "requested_trade_date": trade_day.isoformat(), "params": params,
        "classification": _POST_CLOSE, "http_status": 200,
        "outcome": "ROWS_RETURNED", "sha256": sha256(raw).hexdigest(),
        "response_bytes": len(raw), "row_count": len(rows),
        "request_started_utc": started.isoformat(), "received_utc": received.isoformat(),
        "received_beijing": received.astimezone(_BEIJING).isoformat(),
        "first_source_label": min(row["trade_time"] for row in rows),
        "last_source_label": max(row["trade_time"] for row in rows),
        "vol_unit": _VOLUME_UNIT, "amount_unit": _AMOUNT_UNIT,
        "price_adjustment": _UNKNOWN, "source_label_timezone": _UNKNOWN,
        "source_label_boundary": _UNKNOWN, "source_usage_authorization": _UNKNOWN,
        "matching_authority": False,
    }
    with profile_lease.commit_operation():
        profile_lease.assert_owner()
        assert_owned_directory(target, allow_missing=True)
        previous = _latest_capture(target.parent, symbol, trade_day)
        if previous is not None and received <= _received(previous):
            raise ValueError("ZZSHARE_MINUTE_OBSERVATION_RECEIPT_TIME_NOT_ADVANCED")
        target.mkdir(parents=True, exist_ok=True)
        assert_owned_directory(target)
        version = f"{_version_time(received)}-{uuid4().hex[:8]}"
        with TemporaryDirectory(prefix=".pending-", dir=target) as temporary:
            staged = Path(temporary) / "capture"
            staged.mkdir()
            (staged / f"{symbol}.raw.json").write_bytes(raw)
            (staged / f"{symbol}.receipt.json").write_text(json.dumps(receipt), encoding="utf-8")
            staged.rename(target / version)

    return {
        "status": "MINUTE_OBSERVATION_RETAINED", "provider_id": PROVIDER_ID,
        "symbol": symbol, "trade_date": trade_day.isoformat(), "bar_count": len(rows),
        "retrieved_at": received.isoformat(), "retrieved_at_beijing": receipt["received_beijing"],
        "observation_kind": receipt["classification"], "matching_authority": False,
        "source": {"source_id": _SOURCE, "endpoint": endpoint, **_SOURCE_SEMANTICS},
        "response_sha256": receipt["sha256"],
        "minute_evidence": _minute_evidence(rows, trade_day, received, started),
    }
