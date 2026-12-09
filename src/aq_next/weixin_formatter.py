"""Phone-size cards and stable pages for archived read-only reports."""
from collections.abc import Mapping
from datetime import datetime, time, timedelta
import re
import textwrap
from zoneinfo import ZoneInfo

from aq_next.weixin_delivery import report_failure_hint, safe_weixin_run_text

MOBILE_LIMIT = 480
_PAGE_BODY = 400
_TABLE_SEPARATOR = re.compile(r":?-{3,}:?")
_RULE = re.compile(r"[-*_]{3,}")


def mobile_text(text):
    lines = []
    for raw in str(text or "").splitlines():
        line = raw.strip()
        if not line or _RULE.fullmatch(line) or line.startswith("```"):
            continue
        line = re.sub(r"^#{1,6}\s+", "", line)
        if line.startswith("|") and line.endswith("|"):
            cells = [cell.strip() for cell in line[1:-1].split("|")]
            line = " · ".join(cell for cell in cells if cell and not _TABLE_SEPARATOR.fullmatch(cell))
        if line:
            lines.append(line)
    return "\n".join(lines)


_CN = ZoneInfo("Asia/Shanghai")
_TIMESTAMP = r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?(?:Z|[+-]\d{2}:\d{2})"
_SCREEN_STAMP = re.compile(r"^\d+\. .*（\d{6}\.(?:SH|SZ|BJ)）\s*· 参考价 [\d.]+ 元 · 量价时点 (" + _TIMESTAMP + r") · ")
_QUOTE_STAMP = re.compile(r"^\d{6}\.(?:SH|SZ|BJ) ([^ ]+价) [\d.]+ 元（[^，]+，(" + _TIMESTAMP + r")）$")
_COVERAGE = re.compile(r"有效行情覆盖 (\d{1,3}/\d{1,3}) 只")
_RISK = re.compile(r"^(?:报价时点未核实|首个缺口|数据与模型缺口|失效条件|失效|未证风险|风险)(?:[（：(： ]|$)")
_TRACE = re.compile(r"(^Traceback \(most recent call last\):|^\s*File [\"'].*line \d+)", re.M)


def _aware_time(value):
    if not isinstance(value, str):
        return None
    try:
        point = datetime.fromisoformat(value.replace("Z", "+00:00"))
        return point.astimezone(_CN) if point.utcoffset() is not None else None
    except ValueError:
        return None


def _research_header(lines, run):
    point = None
    close_reference = False
    point_kind = "观测报价参考"
    executed = _aware_time(run.get("executed_at"))
    for line in lines:
        if match := _SCREEN_STAMP.match(line):
            kind, timestamp = "盘中观察参考", match[1]
        elif match := _QUOTE_STAMP.fullmatch(line):
            kind, timestamp = ("日线收盘参考" if match[1] == "收盘价" else "观测报价参考"), match[2]
        else:
            continue
        observation = _aware_time(timestamp)
        if observation and (point is None or observation < point):
            point, point_kind = observation, kind
            close = datetime.combine(point.date(), time(15), _CN)
            close_reference = (kind == "盘中观察参考" and (
                point == close or executed is not None and close <= executed
                and close - timedelta(minutes=5) <= point <= close
            ))
    if point is None:
        timing = "数据时点：未核实，不作当前报价。"
    else:
        kind = "盘后收盘参考（非现价）" if close_reference else point_kind
        timing = f"数据时点：{point:%m-%d %H:%M}（上海，{kind}）。"
    scope = next((m[1] for line in lines if (m := _COVERAGE.search(line))), None)
    scope_line = f"研究范围：授权自选，行情覆盖 {scope} 只。" if scope else "研究范围：仅本轮资料，不代表全市场。"
    risk = next((line for line in lines if _RISK.match(line) and len(line) <= 70), None)
    risk_line = f"失效／未证风险：{risk}" if risk else "失效／未证风险：首屏未核实，请查报告证据。"
    return [timing, scope_line, "状态：只读研究，不下单。", risk_line]


def report_preview(title, run_id, report):
    # The old text read path remains supported. The structured receipt is
    # preferred when rendering a run with a known terminal state.
    run = report if isinstance(report, Mapping) else {"summary": report}
    title = safe_weixin_run_text(title, "只读研究")
    header = f"定时任务 · {' '.join(title.split())[:50]} #{run_id}"
    raw = safe_weixin_run_text(run.get("summary"), None)
    text = mobile_text(raw) if raw and not _TRACE.search(raw) else ""
    lines = text.splitlines()
    failure = report_failure_hint(run)
    if failure:
        lines = []
    prefix = "\n".join([header, *_research_header(lines, run)])
    footer = f'\n回复「详情 #{run_id}」查看完整报告。'
    if failure:
        return f"{prefix}\n{failure}{footer}"
    if not text:
        return f"{prefix}{footer}"
    if len(prefix) + len(text) + 1 <= MOBILE_LIMIT:
        return f"{prefix}\n{text}"
    budget = MOBILE_LIMIT - len(prefix) - len(footer) - 2
    preview = text[:budget]
    if "\n" in preview and preview.rfind("\n") >= budget // 2:
        preview = preview.rsplit("\n", 1)[0]
    return f"{prefix}\n{preview.rstrip()}…{footer}"


def report_page(run_id, report, page):
    chunks = [
        part
        for line in mobile_text(report).splitlines()
        for part in textwrap.wrap(line, width=_PAGE_BODY, break_on_hyphens=False)
    ]
    pages, current = [], ""
    for part in chunks:
        if current and len(current) + len(part) + 1 > _PAGE_BODY:
            pages.append(current)
            current = ""
        current = f"{current}\n{part}" if current else part
    if current:
        pages.append(current)
    if not 0 <= page < len(pages):
        return None, False
    more = page + 1 < len(pages)
    foot = '\n回复「下一页」继续。' if more else '\n已到报告末页。'
    return f"报告 #{run_id} · {page + 1}/{len(pages)}\n{pages[page]}{foot}", more
