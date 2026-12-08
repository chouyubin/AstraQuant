"""Bounded analysis of explicitly selected, independently sampled accounts.

The only persistence/model owner is the existing StrategyWorkspaceStore. This
module projects its result; it cannot launch accounts or produce proposals.
"""
from __future__ import annotations

import hashlib
import json
import re
from datetime import datetime

from aq_next.contracts import digest


COMPARISON_RESPONSE_CONTRACT = "ACCOUNT_COMPARISON_ANALYSIS/1"
SCHEMA = "AQN-ACCOUNT-COMPARISON-CHAT/1"
_LABEL = re.compile(r"^[A-Z][A-Z0-9_]{0,95}$")
_MONEY = re.compile(r"^-?[0-9]{1,20}(?:\.[0-9]{1,8})?$")
_ID = re.compile(r"^[A-Za-z0-9_.@-]{1,128}$")
_NUMBERS = ("initial_cash", "cash", "net_asset_estimate", "total_pnl_estimate",
            "unrealized_pnl_estimate", "drawdown", "latest_nav_estimate", "high_water_mark")
_TEXT = ("history_reference", "valuation_time", "valuation_provenance", "strategy_version",
         "runtime_status", "scheduler_status", "scheduler_plan_state", "scheduler_process_state",
         "scheduler_next_run_at", "scheduler_last_run_at", "scheduler_last_outcome_status")
_OUTPUT_EXECUTION_CLAIM = re.compile(
    r"(?:我|本系统|研究团队)(?:已(?:经)?|刚刚|成功)(?:为您|替您)?(?:执行了?)?"
    r"(?:买入|卖出|下单|撤单|改单|清仓|调仓|批准|激活|修改策略|调整策略|修改风险|调整风险)",
    re.IGNORECASE,
)
LIMITATIONS = [
    "仅分析明确选定账户的原只读采样；各账户来源与时点独立，不是同一时点排名。",
    "缺失值保持未知，估值与净值均保留原限定；采样不证明可执行或当前实时状态。",
    "本对话只提供分析与讨论，不执行操作；策略或风险变更须在目标账户由本人批准。",
]


def comparison_reason(value, fallback="ACCOUNT_COMPARISON_CONTEXT_UNVERIFIED"):
    return value if (type(value) is str and _LABEL.fullmatch(value)
                     and (value.startswith(("ACCOUNT_COMPARISON_", "PROFILE_", "MODEL_", "TEAM_"))
                          or value == "STRATEGY_CHAT_COMMAND_CONFLICT")) else fallback


def comparison_context(account_ids, rows):
    if type(rows) is not list or len(rows) != len(account_ids):
        raise ValueError("ACCOUNT_COMPARISON_SOURCE_INVALID")
    indexed = {}
    for row in rows:
        if type(row) is not dict or row.get("account_id") not in account_ids or row["account_id"] in indexed:
            raise ValueError("ACCOUNT_COMPARISON_SOURCE_IDENTITY_INVALID")
        indexed[row["account_id"]] = row
    projected = []
    for account_id in account_ids:
        row = indexed[account_id]
        verified = row.get("identity_verified") is True
        values = row.get("values") if type(row.get("values")) is dict else {}
        reasons = row.get("field_reasons") if type(row.get("field_reasons")) is dict else {}
        safe_values, safe_reasons = {}, {}
        for field in _NUMBERS + _TEXT:
            value = values.get(field)
            allowed = verified and type(value) is str and (
                _MONEY.fullmatch(value) is not None if field in _NUMBERS
                else 0 < len(value) <= (2048 if field == "valuation_provenance" else 512)
                and not any(ord(char) < 32 for char in value)
            )
            safe_values[field] = value if allowed else None
            if not allowed:
                code = reasons.get(field)
                safe_reasons[field] = code if verified and type(code) is str and _LABEL.fullmatch(code) else "SOURCE_VALUE_UNVERIFIED"
        projected.append({"account_id": account_id, "identity_verified": verified,
                          "status": row.get("status") if row.get("status") in {"AVAILABLE", "PARTIAL", "UNAVAILABLE"} else "UNKNOWN",
                          "values": safe_values, "field_reasons": safe_reasons})
    context = {"schema": "AQN-ACCOUNT-COMPARISON-CONTEXT/1", "account_ids": list(account_ids),
               "accounts": projected, "common_valuation_time_verified": False, "execution_authority": False}
    if len(json.dumps(context, ensure_ascii=False)) > 18_000:
        raise ValueError("ACCOUNT_COMPARISON_CONTEXT_LIMIT")
    return context


def comparison_model_answer(content):
    try:
        value = json.loads(content)
    except (ValueError, TypeError):
        raise ValueError("ACCOUNT_COMPARISON_MODEL_RESPONSE_INVALID") from None
    if (type(value) is not dict or set(value) != {"reply", "limitations"}
            or type(value["reply"]) is not str or not value["reply"].strip() or len(value["reply"]) > 4000
            or type(value["limitations"]) is not list or len(value["limitations"]) > 8
            or any(type(item) is not str or not item.strip() or len(item) > 256 for item in value["limitations"])):
        raise ValueError("ACCOUNT_COMPARISON_MODEL_RESPONSE_INVALID")
    if _OUTPUT_EXECUTION_CLAIM.search(value["reply"] + "\n" + "\n".join(value["limitations"])):
        raise ValueError("ACCOUNT_COMPARISON_ANALYSIS_ONLY")
    return value


def comparison_history_item(turn, user, assistant, *, account_id):
    """Project bounded original rows, never construct a replacement answer."""
    command = turn.get("command_key")
    recorded = turn.get("status") if turn.get("status") in {"RUNNING", "COMPLETED", "FAILED", "NOT_READY"} else None
    item = {"sequence": turn["sequence"], "command_ref": command if type(command) is str
            and re.fullmatch(r"COMPARE-[0-9a-f]{64}", command) else None,
            "question": None, "account_ids": None, "created_at": None,
            "status": "unverified", "recorded_status": recorded, "answer": None,
            "reason": "ACCOUNT_COMPARISON_HISTORY_IDENTITY_UNVERIFIED"}
    def strict_object(raw):
        def unique(pairs):
            result = {}
            for key, value in pairs:
                if key in result:
                    raise ValueError()
                result[key] = value
            return result
        return json.loads(raw, object_pairs_hook=unique)
    try:
        if (item["command_ref"] is None or user is None or user.get("sender_type") != "USER"
                or user.get("sender_id") != "user" or user.get("channel") != "room"
                or user.get("session_id") != "default" or user.get("status") != "COMPLETED"
                or user.get("request_id") != command):
            return item
        evidence = strict_object(user.get("evidence"))
        scope = evidence["home_request_scope"]
        if (type(scope) is not dict or set(scope) != {"schema", "owner_account_id", "configuration_digest",
                "selection_binding_digest", "account_ids"} or scope["schema"] != COMPARISON_RESPONSE_CONTRACT
                or scope["owner_account_id"] != account_id):
            return item
        ids = scope["account_ids"]
        question = user.get("content")
        if (type(ids) is not list or not 2 <= len(ids) <= 8 or len(set(ids)) != len(ids)
                or any(type(value) is not str or not _ID.fullmatch(value) for value in ids)
                or any(type(scope[name]) is not str or not re.fullmatch(r"[0-9a-f]{64}", scope[name])
                       for name in ("configuration_digest", "selection_binding_digest"))
                or type(question) is not str or not question.strip() or len(question) > 2000
                or digest({"channel": "room", "message": question, "response_contract": COMPARISON_RESPONSE_CONTRACT,
                           "request_scope": scope}) != turn.get("request_digest")):
            return item
        created = user.get("created_at")
        if type(created) is not str or len(created) > 64 or datetime.fromisoformat(created).tzinfo is None:
            return item
        item.update(question=question, account_ids=ids, created_at=created)
        if recorded != "COMPLETED":
            if recorded is not None and assistant is None:
                item.update(status={"RUNNING": "pending", "FAILED": "failed", "NOT_READY": "blocked"}[recorded],
                            reason=comparison_reason(turn.get("reason"), "ACCOUNT_COMPARISON_HISTORY_OUTCOME_UNCONFIRMED"))
            return item
        item["reason"] = "ACCOUNT_COMPARISON_HISTORY_ANSWER_MISSING_OR_OUTSIDE_CUT"
        if assistant is None:
            return item
        context = evidence.get("account_comparison_context")
        if (type(context) is not dict or comparison_context(ids, context.get("accounts")) != context
                or assistant.get("sender_type") != "AGENT" or assistant.get("sender_id") != "room"
                or assistant.get("session_id") != "default" or assistant.get("channel") != "room"
                or assistant.get("status") != "COMPLETED" or assistant.get("request_id") != command + ":assistant"
                or strict_object(assistant.get("evidence")).get("research_only") is not True):
            item["reason"] = "ACCOUNT_COMPARISON_HISTORY_ANSWER_UNVERIFIED"
            return item
        strict_object(assistant.get("content"))
        answer = comparison_model_answer(assistant.get("content"))
        item.update(status="completed", reason=None, answer=answer)
    except (ValueError, TypeError, KeyError, AttributeError, RecursionError):
        item.update(status="unverified", answer=None, reason="ACCOUNT_COMPARISON_HISTORY_RECORD_INVALID")
    return item


def run_account_comparison_chat(*, store, command_key, message, account_ids, comparison_loader,
                                owner_account_id, configuration_digest, selection_binding_digest, model_client, model_ready,
                                model_name=None, model_reason=None, context_guard):
    if (type(command_key) is not str or not command_key.strip() or len(command_key) > 128
            or type(message) is not str or not message.strip() or len(message) > 2000
            or type(account_ids) is not list or not 2 <= len(account_ids) <= 8
            or any(type(item) is not str or _ID.fullmatch(item) is None for item in account_ids)
            or len(set(account_ids)) != len(account_ids)):
        raise ValueError("ACCOUNT_COMPARISON_CHAT_REQUEST_INVALID")
    ids = list(account_ids)
    base = {"schema": SCHEMA, "command_key": command_key, "account_ids": ids, "execution_authority": False}
    scope = {"schema": COMPARISON_RESPONSE_CONTRACT, "owner_account_id": owner_account_id,
             "configuration_digest": configuration_digest, "selection_binding_digest": selection_binding_digest,
             "account_ids": ids}
    def blocked(code):
        return {**base, "outcome_status": "blocked", "reply": "当前无法核验比较讨论所需的原账户、配置或模型能力；请保留原请求并核对。",
                "limitations": [*LIMITATIONS, code]}
    if (type(owner_account_id) is not str or not _ID.fullmatch(owner_account_id)
            or type(configuration_digest) is not str or not re.fullmatch(r"[0-9a-f]{64}", configuration_digest)
            or type(selection_binding_digest) is not str or not re.fullmatch(r"[0-9a-f]{64}", selection_binding_digest)
            or not callable(comparison_loader) or not callable(context_guard) or store is None):
        return blocked("ACCOUNT_COMPARISON_BINDING_UNAVAILABLE")
    key = "COMPARE-" + hashlib.sha256(command_key.encode("utf-8")).hexdigest()
    try:
        context_guard()
        result = store.chat(command_key=key, channel="room", message=message,
            model_client=model_client, model_ready=model_ready is True,
            model_name=model_name, model_reason=model_reason,
            response_contract=COMPARISON_RESPONSE_CONTRACT, request_scope=scope,
            comparison_loader=lambda: comparison_context(ids, comparison_loader()), comparison_guard=context_guard)
        context_guard()
    except Exception as error:
        code = getattr(error, "code", str(error))
        code = comparison_reason(code)
        return blocked(code)
    outcome = result.get("outcome_status", result.get("status"))
    status = {"COMPLETED": "completed", "RUNNING": "pending", "FAILED": "failed", "NOT_READY": "blocked"}.get(outcome, "blocked")
    answer = None
    if status == "completed":
        try:
            answer = comparison_model_answer(result.get("assistant_message", {}).get("content"))
        except (ValueError, AttributeError):
            status = "failed"
    reason = result.get("reason")
    limitations = [*LIMITATIONS, *(answer["limitations"] if answer else [])]
    if reason is not None:
        limitations.append(comparison_reason(reason))
    return {**base, "outcome_status": status, "reply": answer["reply"] if answer else {
        "pending": "原比较请求的模型结果尚未确认；重试只核对同一请求，不会再次调用模型。",
        "failed": "原比较讨论未形成可展示结果；原失败记录保留，没有生成执行或变更提案。",
        "blocked": "当前比较讨论不可用，或请求超出只读分析范围；需要变更请回目标账户由本人操作。",
    }[status], "limitations": limitations}
