"""Historical round source proof using the original four source owners.

An attestation identifies an automatic research round. It never grants orders,
retrospectively approves Risk, reconciles commands, or changes quota history.
Source owners verify their own persisted chains; this is local integrity
evidence, not a signature or a transaction spanning independent databases.
"""
from __future__ import annotations

import hashlib
import json

from aq_next.research.decision_pipeline import research_intent_payload
from aq_next.persistence.ledger import OrderTerms, canonical


class RoundAttributionError(RuntimeError):
    def __init__(self, code):
        super().__init__(code)
        self.code = code


def _require(condition, code):
    if not condition:
        raise RoundAttributionError(code)


def _hash(value):
    return hashlib.sha256(canonical(value).encode("utf-8")).hexdigest()


def validate_round_proof(value):
    """Validate the exact persisted SOURCE_ONLY envelope, never a Risk grant."""
    fields = {"schema", "evidence_level", "account_id", "session_id", "profile_binding",
        "order_id", "round_key", "trading_day", "result_id", "intent_digest",
        "accept_command_key", "accept_version", "receipt_digest", "terms_digest",
        "scheduler", "coordinator", "ledger", "research", "prepared", "accepted",
        "confirmation", "historical_risk_approved", "proof_digest"}
    _require(type(value) is dict and set(value) == fields, "ROUND_PROOF_INVALID")
    _require(value["schema"] == "AQN-ROUND-SOURCE-PROOF/1" and value["evidence_level"] == "SOURCE_ONLY"
        and value["historical_risk_approved"] is False, "ROUND_PROOF_INVALID")

    def digest(item):
        return type(item) is str and len(item) == 64 and all(c in "0123456789abcdef" for c in item)

    def identifier(item):
        return type(item) is str and 1 <= len(item) <= 256 and not any(ord(c) < 32 for c in item)

    def positive(item):
        return type(item) is int and item >= 1

    for name in ("account_id", "session_id", "order_id", "round_key", "result_id", "accept_command_key"):
        _require(identifier(value[name]), "ROUND_PROOF_INVALID")
    for name in ("profile_binding", "intent_digest", "receipt_digest", "terms_digest", "proof_digest"):
        _require(digest(value[name]), "ROUND_PROOF_INVALID")
    from datetime import date
    try:
        _require(type(value["trading_day"]) is str and date.fromisoformat(value["trading_day"]).isoformat()
            == value["trading_day"], "ROUND_PROOF_INVALID")
    except ValueError as error:
        raise RoundAttributionError("ROUND_PROOF_INVALID") from error
    _require(positive(value["accept_version"]), "ROUND_PROOF_INVALID")

    def reference(item, owner):
        _require(type(item) is dict and set(item) == {"owner", "seq", "digest"}
            and item["owner"] == owner and positive(item["seq"]) and digest(item["digest"]), "ROUND_PROOF_INVALID")

    def session_reference(item):
        _require(type(item) is dict and set(item) == {"owner", "key", "seq", "binding_hash", "body_digest"}
            and item["owner"] == "Session" and identifier(item["key"]) and positive(item["seq"])
            and digest(item["binding_hash"]) and digest(item["body_digest"]), "ROUND_PROOF_INVALID")

    for name, owner in (("scheduler", "Scheduler"), ("coordinator", "Coordinator"), ("ledger", "Ledger")):
        reference(value[name], owner)
    for name in ("research", "prepared", "accepted"):
        session_reference(value[name])
    _require(value["research"]["seq"] < value["prepared"]["seq"] < value["accepted"]["seq"]
        and value["research"]["key"] == "research:" + value["result_id"]
        and value["prepared"]["key"].startswith("acceptance-prepared:" + value["result_id"] + ":")
        and value["accepted"]["key"] == value["prepared"]["key"].replace("acceptance-prepared:", "acceptance:", 1),
        "ROUND_PROOF_INVALID")
    confirmation = value["confirmation"]
    if confirmation is not None:
        _require(type(confirmation) is dict and set(confirmation) == {
            "command_key", "version", "receipt_digest", "session", "coordinator", "ledger"}
            and identifier(confirmation["command_key"]) and positive(confirmation["version"])
            and confirmation["version"] > value["accept_version"]
            and digest(confirmation["receipt_digest"]), "ROUND_PROOF_INVALID")
        session_reference(confirmation["session"])
        reference(confirmation["coordinator"], "Coordinator")
        reference(confirmation["ledger"], "Ledger")
        _require(confirmation["session"]["seq"] > value["accepted"]["seq"]
            and confirmation["session"]["key"] == "confirmation:" + confirmation["command_key"], "ROUND_PROOF_INVALID")
    descriptor = {key: item for key, item in value.items() if key != "proof_digest"}
    _require(_hash(descriptor) == value["proof_digest"], "ROUND_PROOF_INVALID")
    return json.loads(canonical(value))


def validate_attribution_handle(row, meta, *, prepared=None):
    """Validate new maintenance handles without issuing any command."""
    key, kind, body, binding_hash, _seq = row
    binding = body.get("binding") if type(body) is dict else None
    common = {"session_id", "profile_binding", "account_id", "mode", "command_key", "order_id",
              "proof_digest", "expected_version", "jobs_anchor_count", "jobs_anchor_digest"}
    final = kind == "ROUND_ATTRIBUTION"
    fields = common | ({"prepared_binding_hash", "receipt_hash", "ledger_version", "ledger_state_hash"}
                       if final else {"before_state_hash"})
    prefix = "round-attribution:" if final else "round-attribution-prepared:"
    _require(kind in {"ROUND_ATTRIBUTION_PREPARED", "ROUND_ATTRIBUTION"}
        and type(binding) is dict and set(binding) == fields and _hash(binding) == binding_hash
        and set(body) == ({"receipt", "binding"} if final else {"proof", "binding"})
        and all(binding.get(name) == meta[name] for name in ("session_id", "profile_binding", "account_id", "mode"))
        and binding["mode"] == "PAPER" and type(binding["command_key"]) is str
        and 1 <= len(binding["command_key"]) <= 256 and key == prefix + binding["command_key"]
        and type(binding["expected_version"]) is int and binding["expected_version"] >= 0
        and type(binding["jobs_anchor_count"]) is int and binding["jobs_anchor_count"] >= 0,
        "ROUND_ATTRIBUTION_HANDLE_INVALID")
    if not final:
        proof = validate_round_proof(body["proof"])
        _require(binding["proof_digest"] == proof["proof_digest"] and binding["order_id"] == proof["order_id"]
            and binding["expected_version"] >= proof["accept_version"]
            and proof["session_id"] == meta["session_id"] and proof["account_id"] == meta["account_id"]
            and proof["profile_binding"] == meta["profile_binding"], "ROUND_ATTRIBUTION_HANDLE_INVALID")
    else:
        _require(prepared is not None, "ROUND_ATTRIBUTION_PREPARED_MISSING")
        prior = validate_attribution_handle(prepared, meta)
        _require(all(binding[name] == prior[name] for name in ("command_key", "order_id", "proof_digest", "expected_version"))
            and binding["prepared_binding_hash"] == prepared[3] and _seq > prepared[4]
            and binding["receipt_hash"] == _hash(body["receipt"])
            and type(binding["ledger_version"]) is int and binding["ledger_version"] == prior["expected_version"] + 1,
            "ROUND_ATTRIBUTION_HANDLE_INVALID")
    for name in ({"before_state_hash"} if not final else {"ledger_state_hash", "receipt_hash", "prepared_binding_hash"}):
        value = binding[name]
        _require(type(value) is str and len(value) == 64 and all(c in "0123456789abcdef" for c in value),
            "ROUND_ATTRIBUTION_HANDLE_INVALID")
    digest = binding["jobs_anchor_digest"]
    _require((binding["jobs_anchor_count"] == 0 and digest == "GENESIS")
        or (type(digest) is str and len(digest) == 64 and all(c in "0123456789abcdef" for c in digest)),
        "ROUND_ATTRIBUTION_HANDLE_INVALID")
    return binding


def _reference(owner, row):
    return {"owner": owner, "seq": row["seq"], "digest": row["digest"]}


def _pages(owner, maximum):
    rows, cursor, head = [], None, None
    while True:
        page = owner.event_facts(cursor=cursor, limit=200)
        _require(head is None or head == page["head_seq"], "ROUND_SOURCE_CHANGED")
        head = page["head_seq"]
        _require(head <= maximum, "ROUND_SOURCE_LIMIT_EXCEEDED")
        rows.extend(page["rows"])
        cursor = page["cursor"]
        if not page["has_more"]:
            return rows, cursor
        _require(bool(page["rows"]), "ROUND_SOURCE_INVALID")


def _session_reference(row):
    return {"owner": "Session", "key": row[0], "seq": row[4],
            "binding_hash": row[3], "body_digest": _hash(row[2])}


def _session_handle(handles, key, kind, meta):
    row = handles.get(key)
    _require(row is not None and row[1] == kind, "ROUND_SESSION_HANDLE_MISSING")
    binding = row[2].get("binding")
    _require(type(binding) is dict and _hash(binding) == row[3], "ROUND_SESSION_BINDING_INVALID")
    _require(all(binding.get(name) == meta[name] for name in (
        "account_id", "session_id", "profile_binding", "mode")), "ROUND_ACCOUNT_MISMATCH")
    return row, binding


def _ledger_command(ledger, commands, key, payload, version):
    _require(type(version) is int and version >= 0, "ROUND_RECEIPT_VERSION_INVALID")
    receipt = ledger.command_receipt(key, payload=payload, expected_version=version)
    _require(receipt["status"] == "COMMITTED", "ROUND_RECEIPT_NOT_COMMITTED")
    _require(receipt["result"].get("version") == version + 1, "ROUND_RECEIPT_VERSION_INVALID")
    audit = commands.get(key)
    _require(audit is not None and json.loads(audit["body"]["details"]["command"]["body"])
        == receipt["request"], "ROUND_LEDGER_COMMAND_MISSING")
    return receipt, audit


def _anchor_matches(rows, version, state_hash):
    return type(state_hash) is str and any(row["body"].get("version") == version
        and row["body"].get("state_hash") == state_hash for row in rows)


def _recorded_admission(order_id, order, ledger, commands):
    """A recorded admission is tied to its exact original accepting command."""
    matches = []
    for key, audit in commands.items():
        command = audit["body"]["details"]["command"]
        request = json.loads(command["body"])
        payload = request["payload"]
        if (payload.get("action") in {"ACCEPT", "REPLACE"}
                and json.loads(command["result"]).get("order_id") == order_id):
            matches.append((key, payload, request["expected_version"]))
    _require(len(matches) == 1, "ROUND_ADMISSION_RECEIPT_MISSING")
    key, payload, expected = matches[0]
    _require(payload.get("risk_admission") == order["risk_admission"]
        and payload.get("terms") == order["terms"]
        and order["risk_admission"]["ledger_version"] == expected, "ROUND_ADMISSION_RECEIPT_MISMATCH")
    receipt, _audit = _ledger_command(ledger, commands, key, payload, expected)
    _require(receipt["result"].get("order_id") == order_id
        and receipt["result"].get("state") == "ACCEPTED", "ROUND_ADMISSION_RECEIPT_MISMATCH")


def _receipt_summary(receipt):
    # The original runner intentionally saves a receipt summary in Scheduler.
    # Session and Ledger retain the full receipt; verify each representation.
    from aq_next.paper_application import _acceptance_receipt_summary
    summary = _acceptance_receipt_summary(receipt)
    summary.pop("sizing", None)
    return summary


def _maintenance(proof, session, jobs, ledger, commands):
    matches = []
    for key, audit in commands.items():
        request = json.loads(audit["body"]["details"]["command"]["body"])
        if request["payload"].get("action") == "RECORD_ROUND_ATTRIBUTION" and request["payload"].get("proof") == proof:
            matches.append((key, request, audit))
    _require(len(matches) == 1, "ROUND_ATTRIBUTION_RECEIPT_INVALID")
    key, request, audit = matches[0]
    receipt, _audit = _ledger_command(ledger, commands, key, request["payload"], request["expected_version"])
    job = jobs.get("round-attribution:" + key)
    _require(job is not None and job["body"] == request["payload"] and job["plan"] == {"version": request["expected_version"]},
        "ROUND_ATTRIBUTION_PLAN_INVALID")
    handles = {row[0]: row for row in session["rows"]}
    prepared = handles.get("round-attribution-prepared:" + key)
    _require(prepared is not None, "ROUND_ATTRIBUTION_PREPARED_MISSING")
    binding = validate_attribution_handle(prepared, session["meta"])
    _require(prepared[2]["proof"] == proof and binding["expected_version"] == request["expected_version"]
        and binding["before_state_hash"] == request["payload"]["before_state_hash"], "ROUND_ATTRIBUTION_HANDLE_INVALID")
    final = handles.get("round-attribution:" + key)
    if final is not None:
        binding = validate_attribution_handle(final, session["meta"], prepared=prepared)
        _require(final[2]["receipt"] == receipt["result"] and binding["ledger_state_hash"] == audit["body"]["state_hash"],
            "ROUND_ATTRIBUTION_HANDLE_INVALID")
    return {"complete": final is not None, "request": {"order_id": proof["order_id"], "proof_digest": proof["proof_digest"],
        "expected_ledger_version": request["expected_version"], "command_key": key}}


def _confirmation(order_id, row, handles, meta, jobs, ledger, commands, ledger_rows):
    final_receipt = row["receipt"]
    candidates = [handle for handle in handles.values() if handle[1] == "CONFIRMATION"
        and _receipt_summary(handle[2]["receipt"]) == final_receipt]
    _require(len(candidates) == 1, "ROUND_CONFIRMATION_HANDLE_MISSING")
    handle = candidates[0]
    full_receipt = handle[2]["receipt"]
    evidence = handle[2].get("event_evidence")
    _require(type(evidence) is dict, "ROUND_CONFIRMATION_INVALID")
    command_key = f"paper-auto-fill:{order_id}:{_hash(evidence)[:16]}"
    handle, binding = _session_handle(handles, "confirmation:" + command_key, "CONFIRMATION", meta)
    _require(binding.get("command_key") == command_key and binding.get("order_id") == order_id
        and binding.get("event_evidence_hash") == _hash(evidence)
        and binding.get("receipt_hash") == _hash(full_receipt)
        and binding.get("ledger_version") == final_receipt.get("version")
        and _anchor_matches(ledger_rows, final_receipt.get("version"), binding.get("ledger_state_hash")),
        "ROUND_CONFIRMATION_INVALID")
    # Replans are immutable original Coordinator plans. Exactly the plan whose
    # version matches the committed Ledger request must be present.
    proof = ledger.command_receipt(command_key)
    _require(proof["status"] == "COMMITTED", "ROUND_RECEIPT_NOT_COMMITTED")
    version = proof["request"]["expected_version"]
    plans = [job for key, job in jobs.items() if (key == "confirm:" + command_key
        or key.startswith("confirm:" + command_key + ":replan:"))
        and job["plan"].get("version") == version
        and job["body"] == {"order_id": order_id, "evidence": evidence}]
    _require(len(plans) == 1, "ROUND_CONFIRMATION_PLAN_MISSING")
    proof, audit = _ledger_command(ledger, commands, command_key,
        {"action": "CONFIRM", "order_id": order_id, "evidence": evidence}, version)
    _require(proof["result"] == full_receipt and final_receipt.get("order_id") == order_id
        and final_receipt.get("state") == row["status"], "ROUND_CONFIRMATION_RECEIPT_MISMATCH")
    return {"command_key": command_key, "version": final_receipt["version"],
        "receipt_digest": _hash(full_receipt), "session": _session_reference(handle),
        "coordinator": _reference("Coordinator", plans[0]), "ledger": _reference("Ledger", audit)}


def _prove(order_id, order, task_fact, session, jobs, ledger, commands, ledger_rows):
    from aq_next.runtime import _fingerprint, _research_causality_kwargs

    task = task_fact["body"]["task"]
    outcome = task.get("outcome")
    _require(task.get("status") == "SUCCEEDED" and type(outcome) is dict
        and outcome.get("automatic_acceptance") == "COMPLETED", "ROUND_TASK_NOT_SUCCESSFUL")
    meta, results = session["meta"], session["results"]
    result = results.get(outcome.get("result_id"))
    _require(result is not None and result.acceptable_for_paper is True
        and result.task.task_id == task["task_key"] and outcome.get("task_id") == task["task_key"]
        and outcome.get("mode") == "PAPER" and outcome.get("ledger_version") == result.ledger_version
        and outcome.get("snapshot_id") == result.task.snapshot_id
        and outcome.get("data_origin") == result.provenance.data_origin,
        "ROUND_RESEARCH_RESULT_MISMATCH")
    rows = outcome.get("automatic_acceptances", [])
    rows_by_instrument = {row["instrument_id"]: row for row in rows}
    _require(len(rows_by_instrument) == len(rows) == len(result.intents)
        and set(rows_by_instrument) == {intent.instrument_id for intent in result.intents}
        and all(rows_by_instrument[intent.instrument_id]["action"] == intent.action for intent in result.intents),
        "ROUND_INTENT_MISMATCH")
    matching = [row for row in rows if row.get("receipt", {}).get("order_id") == order_id]
    _require(len(matching) == 1, "ROUND_TASK_ORDER_MISSING")
    row = matching[0]
    intent = result.intent_for(row["instrument_id"])
    binding = outcome["acceptance_binding"]
    handles = {handle[0]: handle for handle in session["rows"]}
    research, research_binding = _session_handle(handles, "research:" + result.result_id, "RESEARCH", meta)
    prepared, prepared_binding = _session_handle(handles,
        f"acceptance-prepared:{result.result_id}:{intent.instrument_id}", "ACCEPTANCE_PREPARED", meta)
    accepted, accepted_binding = _session_handle(handles,
        f"acceptance:{result.result_id}:{intent.instrument_id}", "ACCEPTANCE", meta)
    acceptance_request = _fingerprint({"result_id": result.result_id, "instrument_id": intent.instrument_id,
        **{name: binding[name] for name in ("target_date", "policy_id", "calendar_id")}})
    expected = prepared_binding.get("expected_version")
    common = {"result_id": result.result_id, "instrument_id": intent.instrument_id,
        "research_binding_hash": research[3], "acceptance_request": acceptance_request,
        "expected_version": expected, **{name: binding[name] for name in ("target_date", "policy_id", "calendar_id")}}
    receipt = accepted[2].get("receipt")
    _require(all(prepared_binding.get(name) == value and accepted_binding.get(name) == value
        for name, value in common.items()) and accepted_binding.get("prepared_binding_hash") == prepared[3]
        and type(expected) is int and type(receipt) is dict
        and receipt.get("state") == "ACCEPTED" and receipt.get("order_id") == order_id
        and receipt.get("version") == expected + 1
        and accepted_binding.get("command_version") == receipt["version"]
        and accepted_binding.get("receipt_hash") == _hash(receipt)
        and _anchor_matches(ledger_rows, receipt["version"], accepted_binding.get("ledger_state_hash"))
        and research[4] < prepared[4] < accepted[4], "ROUND_ACCEPTANCE_HANDLE_INVALID")
    command_key = "intent-" + hashlib.sha256((intent.task_id + ":" + intent.instrument_id).encode()).hexdigest()
    job = jobs.get(command_key)
    request = {"intent": research_intent_payload(intent), "research_version": expected,
        **{name: binding[name] for name in ("target_date", "policy_id", "calendar_id")},
        **_research_causality_kwargs(result, research_binding)}
    _require(job is not None and job["body"] == json.loads(canonical(request)) and job["plan"].get("expected_version") == expected
        and type(job["plan"].get("terms")) is dict, "ROUND_ACCEPTANCE_PLAN_MISMATCH")
    terms = OrderTerms(**job["plan"]["terms"]).persisted()
    _require(terms == order["terms"] and terms["instrument_id"] == intent.instrument_id
        and terms["side"] == ("BUY" if intent.action in {"BUY", "ADD"} else "SELL")
        and all(terms[name] == binding[name] for name in ("target_date", "policy_id", "calendar_id")),
        "ROUND_ORDER_TERMS_MISMATCH")
    proof, audit = _ledger_command(ledger, commands, command_key, {"action": "ACCEPT", "terms": terms}, expected)
    _require(proof["result"] == receipt, "ROUND_ACCEPTANCE_RECEIPT_MISMATCH")
    if "sizing" in accepted[2]:
        _require(accepted[2]["sizing"] == job["plan"].get("sizing") == row.get("sizing")
            and accepted_binding.get("sizing_hash") == _hash(accepted[2]["sizing"]), "ROUND_SIZING_MISMATCH")
    confirmation = None
    if row["status"] == "ACCEPTED":
        _require(row["receipt"] == _receipt_summary(receipt), "ROUND_ACCEPTANCE_RECEIPT_MISMATCH")
    else:
        _require(row["status"] in {"FILLED", "NO_FILL", "NO_EVENT"}, "ROUND_TASK_ORDER_MISSING")
        confirmation = _confirmation(order_id, row, handles, meta, jobs, ledger, commands, ledger_rows)
        _require(confirmation["version"] > receipt["version"], "ROUND_CONFIRMATION_INVALID")
    descriptor = {"schema": "AQN-ROUND-SOURCE-PROOF/1", "evidence_level": "SOURCE_ONLY",
        "account_id": meta["account_id"], "session_id": meta["session_id"],
        "profile_binding": meta["profile_binding"], "order_id": order_id, "round_key": task["task_key"],
        "trading_day": binding["target_date"], "result_id": result.result_id, "intent_digest": _fingerprint(intent),
        "accept_command_key": command_key, "accept_version": receipt["version"],
        "receipt_digest": _hash(receipt), "terms_digest": _hash(terms),
        "scheduler": _reference("Scheduler", task_fact), "coordinator": _reference("Coordinator", job),
        "ledger": _reference("Ledger", audit), "research": _session_reference(research),
        "prepared": _session_reference(prepared), "accepted": _session_reference(accepted),
        "confirmation": confirmation, "historical_risk_approved": False}
    return dict(descriptor, proof_digest=_hash(descriptor))


def verify_round_source_proof(runtime, scheduler, value):
    """Reconstruct a persisted proof from exact original references.

    Each owner still validates its complete chain and binding. Only unrelated
    tail growth is allowed; a changed/missing selected source remains a failure.
    Initial eligibility and ambiguous-candidate discovery remain in the bounded
    diagnostic. This verifier supplies no execution or historical Risk grant.
    """
    proof = validate_round_proof(value)
    store = runtime._session_store
    _require(store is not None and scheduler.profile_dir.resolve() == store.profile_dir.resolve(), "ROUND_ACCOUNT_MISMATCH")
    with store.operation_guard():
        ledger = runtime._ledger
        coordinator = getattr(runtime._coordinator, "_coordinator", runtime._coordinator)
        before = ledger.snapshot()
        _require(not before.get("hard_lock") and not before.get("timing_pending"), "ROUND_LEDGER_NOT_READY")
        _require(before["account_id"] == proof["account_id"], "ROUND_ACCOUNT_MISMATCH")
        keys = [proof[name]["key"] for name in ("research", "prepared", "accepted")]
        job_refs, ledger_refs = [proof["coordinator"]], [proof["ledger"]]
        if proof["confirmation"] is not None:
            confirmed = proof["confirmation"]
            keys.append(confirmed["session"]["key"])
            job_refs.append(confirmed["coordinator"])
            ledger_refs.append(confirmed["ledger"])
        session = runtime.persistent_round_facts(handle_keys=keys)
        handles = {row[0]: row for row in session["rows"]}
        accepted_binding = handles[proof["accepted"]["key"]][2]["binding"]
        anchors = [dict(version=accepted_binding["command_version"], state_hash=accepted_binding["ledger_state_hash"])]
        if proof["confirmation"] is not None:
            binding = handles[proof["confirmation"]["session"]["key"]][2]["binding"]
            anchors.append(dict(version=binding["ledger_version"], state_hash=binding["ledger_state_hash"]))

        def select(owner, refs, **kwargs):
            return owner.event_facts(references=[{k: ref[k] for k in ("seq", "digest")} for ref in refs], **kwargs)["rows"]

        job_rows = select(coordinator, job_refs)
        # Deadline commands have a separate durability observation. The Session
        # financial anchor may therefore differ from the original command event.
        ledger_rows = select(ledger, ledger_refs, anchors=anchors)
        task_rows = select(scheduler, [proof["scheduler"]])
        _require(len(task_rows) == 1 and task_rows[0]["kind"] == "TASK_FINISHED", "ROUND_TASK_ORDER_MISSING")
        jobs = {row["key"]: row for row in job_rows}
        commands = {row["body"]["details"]["command"]["key"]: row for row in ledger_rows
                    if row["body"]["action"] in {"ACCEPT", "CONFIRM"}}
        reconstructed = validate_round_proof(_prove(proof["order_id"], before["orders"][proof["order_id"]],
            task_rows[0], session, jobs, ledger, commands, ledger_rows))
        _require(reconstructed == proof, "ROUND_RECORDED_PROOF_MISMATCH")
        # Verified selected records, rather than current global heads, are the
        # saved immutable identity. Recheck all references after domain decoding.
        for owner, refs, rows in ((coordinator, job_refs, job_rows), (ledger, ledger_refs, ledger_rows),
                                  (scheduler, [proof["scheduler"]], task_rows)):
            _require(select(owner, refs, **({"anchors": anchors} if owner is ledger else {})) == rows, "ROUND_SOURCE_CHANGED")
        _require(ledger.snapshot() == before
            and runtime.persistent_round_facts(handle_keys=keys)["head_digest"] == session["head_digest"], "ROUND_SOURCE_CHANGED")
        return proof


def diagnose_round_attribution(runtime, scheduler, *, legacy_quota_path=None, maximum=5000):
    """Bounded verified read. Concurrent source advancement invalidates the result."""
    from aq_next.execution.round_quota_ledger import RoundQuotaLedger, RoundQuotaLedgerError
    from aq_next.runtime import _fingerprint

    _require(type(maximum) is int and 1 <= maximum <= 5000, "ROUND_SOURCE_LIMIT_EXCEEDED")
    store = runtime._session_store
    _require(store is not None, "ROUND_SOURCE_UNAVAILABLE")
    with store.operation_guard():
        ledger = runtime._ledger
        coordinator = getattr(runtime._coordinator, "_coordinator", runtime._coordinator)
        _require(scheduler.profile_dir.resolve() == store.profile_dir.resolve(), "ROUND_ACCOUNT_MISMATCH")
        before = ledger.snapshot()
        _require(not before.get("hard_lock") and not before.get("timing_pending"), "ROUND_LEDGER_NOT_READY")
        session = runtime.persistent_round_facts()
        _require(session["meta"]["account_id"] == before["account_id"], "ROUND_ACCOUNT_MISMATCH")
        ledger_rows, ledger_cursor = _pages(ledger, maximum)
        job_rows, job_cursor = _pages(coordinator, maximum)
        task_rows, task_cursor = _pages(scheduler, maximum)
        jobs = {row["key"]: row for row in job_rows}
        commands, tasks_by_order = {}, {}
        for fact in ledger_rows:
            command = fact["body"]["details"].get("command")
            if command and fact["body"]["action"] in {"ACCEPT", "REPLACE", "CONFIRM", "RECORD_ROUND_ATTRIBUTION"}:
                _require(command["key"] not in commands, "ROUND_SOURCE_INVALID")
                commands[command["key"]] = fact
        for fact in task_rows:
            if fact["kind"] != "TASK_FINISHED":
                continue
            task = fact["body"].get("task", {})
            outcome = task.get("outcome") or {}
            for row in outcome.get("automatic_acceptances", []):
                order_id = row.get("receipt", {}).get("order_id")
                if order_id:
                    tasks_by_order.setdefault(order_id, []).append(fact)
        rows = []
        for order_id, order in sorted(before["orders"].items()):
            candidates = tasks_by_order.get(order_id, [])
            try:
                if order.get("risk_admission") is not None:
                    _recorded_admission(order_id, order, ledger, commands)
                    rows.append({"order_id": order_id, "status": "ADMISSION_RECORDED", "code": None,
                        "round_key": order["risk_admission"]["round_key"], "proof": None})
                    continue
                _require(len(candidates) == 1, "ROUND_TASK_ORDER_MISSING" if not candidates else "ROUND_TASK_ORDER_AMBIGUOUS")
                proof = validate_round_proof(_prove(order_id, order, candidates[0], session, jobs, ledger, commands, ledger_rows))
                recorded = order.get("historical_round_attribution")
                _require(recorded is None or recorded == proof, "ROUND_RECORDED_PROOF_MISMATCH")
                maintenance = _maintenance(proof, session, jobs, ledger, commands) if recorded else None
                status = ("ROUND_SOURCE_RECORDED" if maintenance["complete"] else "ROUND_MAINTENANCE_PENDING") if maintenance else "ROUND_SOURCE_PROVEN"
                rows.append({"order_id": order_id, "status": status, "code": None,
                    "round_key": proof["round_key"], "proof": proof,
                    "maintenance_request": maintenance["request"] if maintenance and not maintenance["complete"] else None})
            except RoundAttributionError as error:
                rows.append({"order_id": order_id, "status": "UNKNOWN_BLOCKED", "code": error.code,
                    "round_key": None, "proof": None})
            except (KeyError, TypeError, ValueError, RuntimeError):
                rows.append({"order_id": order_id, "status": "UNKNOWN_BLOCKED", "code": "ROUND_SOURCE_CONFLICT",
                    "round_key": None, "proof": None})
        migration_code = None
        if legacy_quota_path is not None:
            try:
                RoundQuotaLedger(
                    legacy_quota_path, profile_lease=ledger.profile_lease,
                    ledger=ledger,
                )
            except RoundQuotaLedgerError as error:
                migration_code = error.code
        # Each owner supplies verified prefix cursors. Recheck all tails plus
        # the current Ledger and Session after traversing exact receipts.
        for owner, cursor in ((ledger, ledger_cursor), (coordinator, job_cursor), (scheduler, task_cursor)):
            page = owner.event_facts(cursor=cursor, limit=1)
            _require(not page["rows"] and page["head_seq"] == cursor["seq"], "ROUND_SOURCE_CHANGED")
        _require(_fingerprint(ledger.snapshot()) == _fingerprint(before)
            and runtime.persistent_round_facts()["head_digest"] == session["head_digest"], "ROUND_SOURCE_CHANGED")
        missing_admissions = sum(row["status"] not in {"ADMISSION_RECORDED", "ROUND_SOURCE_RECORDED", "ROUND_MAINTENANCE_PENDING"} for row in rows)
        return {"schema": "AQN-ROUND-ATTRIBUTION-DIAGNOSTIC/1", "account_id": before["account_id"],
            "ledger_version": before["version"], "read_only": True,
            "repair_available": migration_code is None and any(row["status"] in {"ROUND_SOURCE_PROVEN", "ROUND_MAINTENANCE_PENDING"} for row in rows),
            "execution_authority": False, "new_orders_authorized": False, "historical_risk_approved": False,
            "quota_history_code": "QUOTA_HISTORY_UNATTRIBUTED" if missing_admissions else None,
            "migration_code": migration_code, "rows": rows,
            "source_heads": {"Ledger": ledger_cursor, "Coordinator": job_cursor, "Scheduler": task_cursor,
                             "Session": {"digest": session["head_digest"], "count": len(session["rows"])}}}
