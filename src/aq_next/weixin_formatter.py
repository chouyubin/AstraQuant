"""Phone-size cards and stable pages for archived read-only reports."""
import re
import textwrap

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


def report_preview(title, run_id, report):
    header = f"定时任务 · {title[:70]} #{run_id}"
    text = mobile_text(report)
    card = f"{header}\n{text}"
    if len(card) <= MOBILE_LIMIT:
        return card
    footer = f'\n回复「详情 #{run_id}」查看完整报告。'
    budget = MOBILE_LIMIT - len(header) - len(footer) - 2
    # Keep the observed order and do not invent conclusions or risk labels.
    preview = text[:budget]
    if "\n" in preview and preview.rfind("\n") >= budget // 2:
        preview = preview.rsplit("\n", 1)[0]
    return f"{header}\n{preview.rstrip()}…{footer}"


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
