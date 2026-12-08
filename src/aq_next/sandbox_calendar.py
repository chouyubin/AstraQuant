"""Shanghai-date exchange days for the local A-share sandbox."""
from datetime import date, timedelta
from functools import lru_cache
import json
from pathlib import Path

from aq_next.data.trading_calendar import (
    CACHE_FILE_NAME, GRADE_SOURCE_VERIFIED, SOURCE_AKSHARE_SINA, TradingCalendar, TradingCalendarError,
)

# SSE annual notices 2024-12-23 (no. 38) and 2025-12-22 (no. 45).
# Closed intervals include the endpoints. Weekend make-up workdays stay closed.
_CLOSURES = {
    2025: ((101, 101), (128, 204), (404, 406), (501, 505), (531, 602), (1001, 1008)),
    2026: ((101, 103), (215, 223), (404, 406), (501, 505), (619, 621), (925, 927), (1001, 1007)),
    # 2027 sandbox baseline: State Council 2026 notice 10, plus closed weekends.
    # Exchange-specific verified cache takes precedence when available.
    2027: ((101, 103), (205, 213), (403, 405), (501, 505), (609, 609), (915, 915), (1001, 1007)),
}


def _profile_calendar(profile_root):
    if profile_root is None:
        return None
    path = Path(profile_root) / CACHE_FILE_NAME
    try:
        stat = path.stat()
    except OSError:
        return None
    return _read_verified_calendar(path, stat.st_mtime_ns, stat.st_size)


@lru_cache(maxsize=8)
def _read_verified_calendar(path, mtime_ns, size):
    try:
        calendar = TradingCalendar.from_body(json.loads(path.read_text(encoding="utf-8")))
    except (OSError, UnicodeError, json.JSONDecodeError, TradingCalendarError):
        return None
    if (calendar.market == "CN" and calendar.calendar_id == "CN-EXCHANGE-SSE"
            and calendar.source_grade == GRADE_SOURCE_VERIFIED and calendar.source == SOURCE_AKSHARE_SINA):
        return calendar
    return None


def trading_day(day: date, profile_root=None) -> bool | None:
    calendar = _profile_calendar(profile_root)
    if calendar and calendar.covers(day):
        return calendar.is_trading_day(day)
    if day.year not in _CLOSURES:
        return None
    mmdd = day.month * 100 + day.day
    return day.weekday() < 5 and not any(lo <= mmdd <= hi for lo, hi in _CLOSURES[day.year])


def calendar_source(today, profile_root=None):
    calendar = _profile_calendar(profile_root)
    if calendar and calendar.covers(today):
        return "已验证交易日历缓存"
    if today.year == 2027:
        return "国务院 2027 年节假日安排与周末规则（沙盒暂定）"
    return "交易所年度休市公告" if today.year in _CLOSURES else "尚无交易日历覆盖"


def calendar_coverage_warning(today, profile_root=None):
    end = date(max(_CLOSURES), 12, 31)
    calendar = _profile_calendar(profile_root)
    if calendar and calendar.coverage_start <= (end + timedelta(days=1)).isoformat():
        end = max(end, date.fromisoformat(calendar.coverage_end))
    remaining = (end - today).days
    if remaining < 0:
        return f"交易日历覆盖已于 {end} 到期，请更新已验证交易日历。"
    if remaining <= 15:
        return f"交易日历覆盖至 {end}，剩余 {remaining} 天，请更新已验证交易日历。"
    return None


def adjacent_trading_day(day: date, direction: int, profile_root=None) -> date | None:
    while True:
        day += timedelta(days=direction)
        open_day = trading_day(day, profile_root)
        if open_day is not False:
            return day if open_day else None


def next_trading_day(day: date, profile_root=None) -> date | None:
    return adjacent_trading_day(day, 1, profile_root)
