"""Account memory from the existing profile stores and their readable projections."""

from __future__ import annotations

from datetime import datetime, timezone
from itertools import chain
import json
import logging
from pathlib import Path, PureWindowsPath
import re
import sqlite3
from typing import Any, Mapping, Sequence

from aq_next.ashare_symbol_resolver import AshareSymbolResolver, _CODE_MENTION, normalize_ashare_code_or_symbol
from aq_next.home_conversation import contains_sensitive_home_text, redact_home_data
from aq_next.persistence.document_library import _NOTE_TITLE
from aq_next.persistence.knowledge import KnowledgeStore, format_knowledge_context
from aq_next.persistence.path_guard import PathGuardError, assert_owned_directory, assert_regular_owned_file
from aq_next.persistence.profile_lease import ProfileLeaseError
from aq_next.sandbox_chat_knowledge import _library


ROLE_KEYS = ("assistant", "watcher", "researcher", "reviewer")
_LOG = logging.getLogger(__name__)
_SUMMARY_LIMIT = 3800


def resolve_task_role_key(task: Mapping[str, Any]) -> str:
    role = task.get("role_key")
    if role in ROLE_KEYS:
        return role
    text = f"{task.get('name') or ''} {task.get('goal') or ''}"
    if re.search(r"复盘|总结|盘后", text):
        return "reviewer"
    if re.search(r"提醒|盯盘|盘中监控", text) or task.get("schedule_kind") == "intraday_interval":
        return "watcher"
    return "researcher"


def _recall_symbol_lessons(profile_root, profile_lease, account_id, message, symbols, stale_after_days,
                          account_wide=False):
    graph = {"nodes": [], "edges": []}
    scope = {"account_id": account_id, "symbols": [], "mode": "SYMBOLS"}
    try:
        if message:
            mentions = AshareSymbolResolver(profile_root, allow_network=False).extract_mentions_from_text(message)
            symbols = (*symbols, *(row["symbol"] for row in mentions["resolved"]))
        normalized = (normalize_ashare_code_or_symbol(value) for value in symbols)
        scope["symbols"] = list(dict.fromkeys(symbol for symbol in normalized if symbol))
    except (OSError, ValueError) as exc:
        _LOG.warning("Symbol scope unavailable (%s)", type(exc).__name__)
        return [], graph, "FAILED", scope
    if not scope["symbols"]:
        if not account_wide:
            return [], graph, "NO_SYMBOL", scope
        scope["mode"] = "ACCOUNT"
    if profile_lease is None or not (Path(profile_root) / "research-knowledge.sqlite3").is_file():
        return [], graph, "UNAVAILABLE" if profile_lease is None else "EMPTY", scope
    # KnowledgeStore uses this reentrant lease gate. Skip optional recall when
    # another operation owns it instead of waiting behind that operation.
    gate = profile_lease._store_scope_order_lock
    if not gate.acquire(blocking=False):
        return [], graph, "BUSY", scope
    try:
        instruments = []
        for symbol in scope["symbols"]:
            code, exchange = symbol.split(".")
            instruments.extend((f"CN.{exchange}.{code}", symbol))
        knowledge = KnowledgeStore(profile_root, profile_lease=profile_lease)
        lessons = knowledge.recall(instruments)
        graph = knowledge.causal_graph(account_id=account_id, instrument_ids=instruments)
    except (OSError, KeyError, TypeError, ValueError, ProfileLeaseError, sqlite3.Error) as exc:
        _LOG.warning("Symbol lesson recall skipped (%s)", type(exc).__name__)
        primary_code = getattr(exc, "sqlite_errorcode", 0) & 0xff
        busy = primary_code in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED)
        return [], graph, "BUSY" if busy else "FAILED", scope
    finally:
        gate.release()

    try:
        rows = _rank_symbol_lessons(lessons, graph["edges"], account_id, stale_after_days)
    except (KeyError, TypeError, ValueError) as exc:
        _LOG.warning("Symbol lesson ranking skipped (%s)", type(exc).__name__)
        return [], graph, "FAILED", scope
    return rows, graph, "READY" if rows or graph["edges"] else "EMPTY", scope


def _rank_symbol_lessons(lessons, edges, account_id, stale_after_days):
    now = datetime.now(timezone.utc)
    horizon = max(1, stale_after_days) * 86400

    def freshness(timestamp):
        observed = datetime.fromisoformat(timestamp)
        observed = observed if observed.tzinfo else observed.replace(tzinfo=timezone.utc)
        return 1 / (1 + max(0, (now - observed).total_seconds()) / horizon)

    def suggestion_key(instrument, action):
        side = {"ADD": "BUY", "EXIT": "SELL", "REDUCE": "SELL"}.get(action, action)
        return normalize_ashare_code_or_symbol(instrument), side

    # Suppression applies to the same instrument and action when the source
    # decision is available. Other decisions can still expose contrary evidence.
    by_id = {lesson["lesson_id"]: lesson for lesson in lessons}
    support, suppression, similar = {}, {}, {}
    for edge in edges:
        decision = edge["decision_ref"]
        strength = edge["weight"] * freshness(edge["observed_at"])
        if edge["relation"] in {"no_effect", "prevented"}:
            suppression[decision] = max(suppression.get(decision, 0), strength)
            lesson = by_id.get(decision)
            action = lesson["action"] if lesson else edge.get("decision_action")
            if action:
                key = suggestion_key(edge["instrument_id"], action)
                similar[key] = max(similar.get(key, 0), strength)
        else:
            support[decision] = max(support.get(decision, 0), strength)
    rows = []
    for lesson in lessons:
        try:
            recency = freshness(lesson["created_at"])
        except ValueError:
            recency = 0
        decision = lesson["lesson_id"]
        key = suggestion_key(lesson["instrument_id"], lesson["action"])
        penalty = max(suppression.get(decision, 0), similar.get(key, 0))
        weight = recency * (1 + support.get(decision, 0)) / (1 + penalty)
        outcomes = []
        for row in lesson["outcomes"]:
            detail = row["detail"]
            if not isinstance(detail, Mapping):
                raise ValueError("KNOWLEDGE_OUTCOME_DETAIL_INVALID")
            if detail.get("account_id") in (None, account_id):
                outcomes.append(row)
        if lesson["outcomes"] and not outcomes:
            continue
        rows.append({**lesson, "outcomes": outcomes, "stale": recency < 0.5,
                     "recall_weight": weight, "suppressed": penalty > 0})
    rows.sort(key=lambda row: row["recall_weight"], reverse=True)
    return rows


def _working_result_rows(result, source="query", *, submitted=False):
    """Yield structured targets in display order, with the current receipt first."""
    kind = result.get("kind")
    action = result.get("action")
    submitted = submitted or (kind == "ACTION_RECEIPT" and action == "order_submitted")
    if kind in {"TEAM", "PORTFOLIO", "SINGLE"}:
        source = "research"
    elif action in {"add", "remove", "watchlist"} or str(result.get("action_kind", "")).startswith("WATCHLIST_"):
        source = "watchlist"
    for key in ("order", "order_receipt", "action_receipt", "run", "turn"):
        child = result.get(key)
        if isinstance(child, Mapping):
            yield from _working_result_rows(child, source, submitted=submitted)
    if result.get("symbol"):
        order_id = result.get("order_id") if submitted else None
        yield result, "order_submitted" if order_id else source, order_id
    for symbol in result.get("watchlist_focus_symbols") or ():
        yield {"symbol": symbol}, "watchlist", None
    for symbol in result.get("symbols") or ():
        yield {"symbol": symbol}, source, None
    for key, row_source in (("orders", source), ("last_listed_items", source), ("items", source),
                            ("per_symbol_results", source), ("screening_candidates", "screen"),
                            ("watchlist_reference", "watchlist"), ("runs", "research"),
                            ("sub_results", source), ("stocks", "research")):
        for row in result.get(key) or ():
            if isinstance(row, Mapping):
                yield from _working_result_rows(row, row_source, submitted=submitted)


def entity_focus(result):
    focus = {}
    tasks = result.get("tasks") or []
    for row in (result, result.get("scheduled_task"), result.get("task"), result.get("rule"),
                result.get("alert"), result.get("order"), result.get("order_receipt"), result.get("action_receipt"),
                tasks[0] if isinstance(tasks, list) and len(tasks) == 1 else None):
        if not isinstance(row, Mapping):
            continue
        for key in ("last_scheduled_task_id", "last_dispatch_id", "last_alert_id", "scheduled_task_id",
                    "dispatch_task_id", "dispatch_id", "task_id", "rule_id", "alert_id", "active_task_ref", "last_task_id"):
            value = row.get(key)
            if isinstance(value, str):
                for prefix, field in (("TASK-", "last_scheduled_task_id"), ("DISP-", "last_dispatch_id"), ("ALERT-", "last_alert_id")):
                    if value.startswith(prefix):
                        focus.setdefault(field, value)
        if result.get("kind") != "ACTION_CONFIRM" and (order_id := row.get("order_id") or row.get("last_order_id")):
            focus.setdefault("last_order_id", order_id)
    symbol = result.get("last_research_symbol")
    if isinstance(result.get("card"), Mapping):
        symbol = result["card"].get("symbol") or symbol
    if result.get("kind") in {"TEAM", "PORTFOLIO", "SINGLE"} or result.get("prefetched_symbols"):
        symbol = symbol or next(iter(result.get("prefetched_symbols") or ()), None) or next(
            (item["symbol"] for item, _, _ in _working_result_rows(result)), None)
    if symbol and (normalized := normalize_ashare_code_or_symbol(symbol)):
        focus["last_research_symbol"] = normalized
    return focus


def project_working_memory(store, *, account_id, thread_id=None, chart_symbol=None,
                           exclude_request_id=None, history=None):
    """Rebuild L1 from owned messages, including the rows behind a compacted summary."""
    active, orders = {}, {}
    focus = {}
    if thread_id:
        page = history if history is not None else store.open_home_thread(account_id=account_id, thread_id=thread_id, limit=100)
        chart_symbol = chart_symbol or page["thread"].get("instrument_id")
        resolver = AshareSymbolResolver(store.profile, allow_network=False)
        while True:
            for row in reversed(page["items"]):
                if exclude_request_id is not None and (row["request_id"] or "").removesuffix(":assistant") == exclude_request_id:
                    continue
                evidence = row["evidence"]
                result = evidence.get("sandbox_chat_result") or evidence.get("ACTION_RECEIPT") or evidence
                for key, value in entity_focus({**evidence, **result}).items():
                    focus.setdefault(key, value)
                    if key in {"last_scheduled_task_id", "last_dispatch_id"}:
                        focus.setdefault("active_task_ref", value)
                for item, source, order_id in _working_result_rows(
                    result, submitted="ACTION_RECEIPT" in evidence or result.get("kind") == "ACTION_RECEIPT",
                ):
                    symbol = normalize_ashare_code_or_symbol(item["symbol"])
                    if not symbol:
                        continue
                    name = item.get("name")
                    name = name if name and name != symbol else ""
                    if symbol in active and not active[symbol]["name"]:
                        active[symbol]["name"] = name
                    if symbol not in active and len(active) < 10:
                        active[symbol] = {"symbol": symbol, "name": name, "source": source, "at": row["created_at"]}
                    if order_id and order_id not in orders and len(orders) < 5:
                        orders[order_id] = {"order_id": order_id, "symbol": symbol, "name": name,
                                            "side": item.get("side"), "at": item.get("created_at") or row["created_at"]}
            if not page["next_cursor"] or (len(active) == 10 and len(orders) == 5 and len(focus) == 6):
                break
            page = store.open_home_thread(account_id=account_id, thread_id=thread_id, limit=100, cursor=page["next_cursor"])
        for item in chain(active.values(), orders.values()):
            symbol = item["symbol"]
            if not item["name"]:
                item["name"] = active.get(symbol, {}).get("name") or resolver.lookup_name(symbol)
    return {"active_symbols": list(active.values()), "recent_order_refs": list(orders.values()),
            "focused_symbol": next(iter(active), normalize_ashare_code_or_symbol(chart_symbol)),
            "active_task_ref": None, **focus}


def assemble_unified_memory(
    store, *, profile_root: Path, account_id: str, thread_id: str | None = None,
    message: str = "", symbols: Sequence[str | None] = (), team_store=None,
    exclude_request_id: str | None = None, stale_after_days: int = 30, chart_symbol: str | None = None,
    history: Mapping[str, Any] | None = None, workspace_scope: bool = False,
) -> dict[str, Any]:
    """Read an owned conversation plus account preferences, notes and symbol lessons."""
    thread = store.read_home_thread_memory(account_id=account_id, thread_id=thread_id, limit=9) if thread_id else {}
    discipline = []
    if team_store is not None:
        with team_store._lock:
            state = team_store._load_unlocked()
        discipline = [{"value": state[key]} for key in ("strategy_style", "custom_guidance") if state.get(key)]
        discipline.extend({"value": row["text"]} for row in state.get("trading_disciplines") or ())

    library = _library(profile_root, account_id)
    notes = library.notes("", 8) if library is not None else []
    if notes and message:
        ranked = (hit for hit in library.search_relevant(message[:160], limit=4, notes_only=True)
                  if hit.title == _NOTE_TITLE)
        relevant = {}
        for hit in ranked:
            relevant.setdefault(hit.document_id, {"id": hit.document_id, "title": hit.title, "text": hit.snippet})
        if relevant:
            notes = list(relevant.values())

    working = project_working_memory(
        store, account_id=account_id, thread_id=thread_id, chart_symbol=chart_symbol,
        exclude_request_id=exclude_request_id, history=history,
    )
    if workspace_scope:
        symbols = (*symbols, working["focused_symbol"], *(row["symbol"] for row in working["active_symbols"]))
    lessons, graph, recall_status, scope = _recall_symbol_lessons(
        profile_root, store._profile_lease, account_id, message, symbols, stale_after_days, workspace_scope,
    )
    return {
        "preferences": store.list_account_preferences(account_id=account_id),
        "discipline": discipline,
        "thread_summary": thread.get("summary"),
        "recent_messages": [row for row in thread.get("items", ())
                            if exclude_request_id is None or row["request_id"] != exclude_request_id],
        "knowledge_notes": notes,
        "working_memory": working, "symbol_scope": scope,
        "symbol_lessons": lessons, "causal_graph": graph, "recall_status": recall_status,
    }


def format_unified_memory_section(memory: Mapping[str, Any]) -> str:
    """Render only new lesson evidence. Conversation history and notes have their own slots."""
    lines = []
    for lesson in memory["symbol_lessons"]:
        context = format_knowledge_context([{
            **lesson,
            "rationale": lesson["rationale"][:220],
            "counter_evidence": [text[:100] for text in lesson["counter_evidence"][:2]],
            "invalidation_conditions": [text[:100] for text in lesson["invalidation_conditions"][:2]],
            "outcomes": lesson["outcomes"][-2:],
        }])
        if contains_sensitive_home_text(context):
            continue
        flag = "[陈旧，降低权重并复核] " if lesson["stale"] else ""
        if lesson.get("suppressed"):
            flag += "[同类建议已有抑制证据，降低权重] "
        lines.append(flag + context.removeprefix("[1] "))
    return "\n".join(lines)


def _summary_line(row: Mapping[str, Any]) -> str:
    content = redact_home_data(row["content"])
    if not isinstance(content, str):
        content = json.dumps(content, ensure_ascii=False)
    if contains_sensitive_home_text(content):
        excerpt = "[敏感内容已省略]"
        symbols = ()
    else:
        symbols = tuple(dict.fromkeys(match.group() for match in _CODE_MENTION.finditer(content)))[:4]
        excerpt = " ".join(content.split())
        if len(excerpt) > 240:
            excerpt = excerpt[:140] + "…" + excerpt[-99:]
    label = " / ".join((row["created_at"], redact_home_data(row["sender_name"]), *symbols))
    return f"- {label} · {excerpt}"


def maybe_compact_thread_summary(store, *, account_id, thread_id, threshold=12, keep_recent=4):
    """Advance the summary through the older unsummarized rows using the store's CAS."""
    if not 0 <= keep_recent < threshold:
        raise ValueError("摘要阈值必须大于保留的消息数")
    from aq_next.strategy_workspace import StrategyWorkspaceError

    gate = store._profile_lease._store_scope_order_lock
    if not gate.acquire(blocking=False):
        return None
    try:
        binding = {"account_id": account_id, "thread_id": thread_id}
        memory = store.read_uncompacted_home_thread(**binding)
        messages = memory["items"]
        if len(messages) < threshold:
            return None
        older = messages[:len(messages) - keep_recent]
        previous = memory["summary"]
        previous_lines = redact_home_data(previous["summary"]).splitlines() if previous else []
        # Keep the most recent complete points within the character budget.
        lines = []
        remaining = _SUMMARY_LIMIT + 1
        for line in chain(map(_summary_line, reversed(older)), reversed(previous_lines)):
            if len(line) + 1 > remaining:
                break
            lines.append(line)
            remaining -= len(line) + 1
        return store.save_home_thread_summary(
            **binding, through_message_id=older[-1]["message_id"], summary="\n".join(reversed(lines)),
            expected_revision=previous["revision"] if previous else 0, timeout=0,
        )
    except StrategyWorkspaceError as exc:
        if exc.code == "HOME_THREAD_SUMMARY_REVISION_CONFLICT":
            return None
        raise
    except sqlite3.OperationalError as exc:
        if getattr(exc, "sqlite_errorcode", 0) & 255 in {sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED}:
            return None
        raise
    finally:
        gate.release()


def ensure_workspace_layout(profile_root: Path) -> Path:
    path = Path(profile_root) / "workspace"
    for directory in ("memory", "symbols", "factors"):
        target = path / directory
        assert_owned_directory(target, allow_missing=True)
        target.mkdir(parents=True, exist_ok=True)
    return path


def write_workspace_note(profile_root: Path, *, text: str, name: str | None = None, symbol: str | None = None) -> Path:
    """Write a UTF-8 Markdown projection, keyed by a note name or a stock symbol."""
    if (name is None) == (symbol is None) or contains_sensitive_home_text(text):
        raise ValueError("请提供一种有效的留痕名称和已脱敏的内容")
    if symbol is not None:
        code = normalize_ashare_code_or_symbol(symbol)
        if code is None:
            raise ValueError("留痕标的无效")
        relative = Path("symbols") / f"{code}_latest.md"
    else:
        if re.fullmatch(r"[\w-]{1,80}", name) is None or PureWindowsPath(f"{name}.md").is_reserved():
            raise PathGuardError("留痕名称无效")
        relative = Path("memory") / f"{name}.md"
    target = ensure_workspace_layout(profile_root) / relative
    assert_regular_owned_file(target, allow_missing=True)
    target.write_text(text.rstrip() + "\n", encoding="utf-8")
    return target
