"""Rebuildable presentation of original local facts; no trading capability."""
from datetime import datetime
from contextlib import nullcontext
from copy import deepcopy
import hashlib
import json
import re
from threading import RLock
from aq_next.execution.risk_event_stream import RiskEventStreamError
from aq_next.persistence.profile_lease import ProfileLeaseError


class PaperEventProjection:
    VERSION = "AQN-PAPER-EVENT-PROJECTION/1"

    def __init__(self, stream, *, account_id, ledger, scheduler, coordinator, policies, locks, team, graph, operation_guard=None):
        self.stream, self.account_id = stream, account_id
        self._lock = RLock()
        self._operation_guard = operation_guard or nullcontext
        self.status = dict(schema=self.VERSION, code=None, has_more=False, sources=[])
        self._sources = (
            ("ledger.audit/v1", ledger.event_facts, self._ledger),
            # New additive stream for enriched lifecycle facts. Its cursor and
            # identity space are independent from the persisted v1 projection,
            # so old cache rows are never rewritten or re-hashed.
            ("ledger.lifecycle/v1", ledger.event_facts, self._ledger_lifecycle),
            ("scheduler.audit/v1", scheduler.event_facts, self._scheduler),
            ("coordinator.jobs/v1", coordinator.event_facts, self._jobs),
            ("risk.policy/v1", lambda **kw: policies.event_facts(account_id, **kw), self._policy),
            ("risk.locks/v1", locks.event_facts, self._locks),
            ("team.roles/v1", lambda **kw: team.event_facts("ROLE", **kw), self._roles),
            ("team.runs/v1", lambda **kw: team.event_facts("RUN", **kw), self._runs),
            ("research.graph/v1", graph.event_facts, self._graph),
        )

    def catch_up(self, *, limit=100):
        """One bounded pass. Source reads finish before display-cache writes."""
        with self._lock:
            states = []
            for source, read, project in self._sources:
                state = dict(source=source, code=None, has_more=False)
                try:
                    # Reuse the profile lease without the account commit mutex.
                    # Even display-cache writes stop when ownership is lost.
                    with self._operation_guard():
                        cursor = self.stream.projection_cursor(source)
                        page = read(cursor=cursor, limit=limit)
                        # RiskPolicyStore's never-created table predates the
                        # common source_page shape. Normalize only its exact
                        # empty-at-origin response; a missing/non-empty source
                        # page remains a fail-closed source error.
                        if "rows" not in page:
                            if (cursor == {"seq": 0, "digest": None}
                                    and page.get("items") == []
                                    and page.get("next_cursor") is None
                                    and page.get("head_seq") == 0):
                                page = dict(rows=[], cursor=cursor, head_seq=0, has_more=False)
                            else:
                                raise ValueError("SOURCE_FACTS_INVALID")
                        if page.get("account_id", self.account_id) != self.account_id:
                            raise ValueError("SOURCE_ACCOUNT_MISMATCH")
                        for fact in page["rows"]:
                            for ordinal, event in enumerate(project(fact, page)):
                                kind = event.pop("type")
                                self.stream.append_event(source + "/" + kind + "/" + str(ordinal),
                                    fact["seq"], kind, account_id=self.account_id, digest=fact["digest"], **event)
                        self.stream.advance_projection(source, cursor, page["cursor"])
                        state.update(cursor=page["cursor"], head_seq=page["head_seq"], has_more=page["has_more"])
                except Exception as exc:
                    code = getattr(exc, "code", None)
                    if code is None and type(exc) is ValueError and str(exc) in {
                            "SOURCE_FACTS_INVALID", "SOURCE_ACCOUNT_MISMATCH", "SOURCE_RECEIPT_UNVERIFIED",
                            "TEAM_RECORD_IMMUTABILITY_VIOLATION", "GRAPH_RECORD_IMMUTABILITY_VIOLATION"}:
                        code = str(exc)
                    state["code"] = code if isinstance(code, str) and re.fullmatch(r"[A-Z][A-Z0-9_]{1,80}", code) else "EVENT_PROJECTION_UNAVAILABLE"
                states.append(state)
            self.status = dict(schema=self.VERSION, code=next((s["code"] for s in states if s["code"]), None),
                               has_more=any(s["has_more"] for s in states), sources=states)
            return self.status

    def query_cached(self, **options):
        """Read the existing verified view. Only explicit owners run catch-up."""
        with self._lock:
            try:
                with self._operation_guard():
                    result = self.stream.query(**options)
                    # An uninitialized view has no generation or positive
                    # boundary to pin. Do not treat a disappeared old cut as
                    # an authoritative empty page or rebuild it from a GET.
                    if result["generation"] is None and (
                        options.get("generation") is not None
                        or options.get("through_event_id") not in (None, 0)
                    ):
                        raise RiskEventStreamError("EVENT_CURSOR_INVALID")
                    state = deepcopy(self.status)
            except ProfileLeaseError as error:
                raise RiskEventStreamError(error.code) from error
        result["projection"] = dict(
            state, status="CACHE_ONLY",
            source_progress=(
                "LAST_COMPLETED_PASS" if result["generation"] is not None and state["sources"]
                else "UNKNOWN"
            ),
        )
        return result

    def query(self, **options):
        """Catch up and read for an explicit owner, such as a prepared export.

        Source owners can still append. This is not a simultaneous transaction
        across their databases or the account's financial commit mutex.
        """
        with self._lock:
            try:
                with self._operation_guard():
                    # Invalid filters/cursors must not trigger cache writes.
                    self.stream.query(**options)
                    state = self.catch_up()
                    result = {} if state['code'] else self.stream.query(**options)
            except ProfileLeaseError as error:
                raise RiskEventStreamError(error.code) from error
            result['projection'] = state
            return result

    @staticmethod
    def _event(kind, payload, *, day=None, round_key=None, task_key=None, symbol=None,
               at=None, basis="SOURCE_TIME_UNKNOWN", severity="INFO", refs=None):
        # `ts` remains the compatibility display field. `occurred_at` alone is
        # occurrence time; absent source time is never replaced with ingestion.
        stamp = datetime.fromisoformat(at.replace("Z", "+00:00")) if at else None
        return dict(type=kind, payload=payload, trading_day=day, round_key=round_key,
                    task_key=task_key, symbol=symbol, severity=severity, now=stamp,
                    occurred_at=at, time_basis=basis if at else "SOURCE_TIME_UNKNOWN", references=refs or {})

    def _ledger(self, fact, page):
        audit = fact["body"]
        if audit.get("action") not in {"ACCEPT", "REPLACE", "CANCEL", "CONFIRM", "EXPIRE_UNFILLED", "DURABILITY_OBSERVATION"}:
            return
        cmd = audit.get("details", {}).get("command")
        if not cmd:
            return
        request, receipt = json.loads(cmd["body"]), json.loads(cmd["result"])
        payload = request["payload"]
        action, key = payload.get("action"), cmd["key"]
        if action not in {"ACCEPT", "REPLACE", "CANCEL", "CONFIRM", "EXPIRE_UNFILLED"}:
            return
        if fact.get("command_abandoned") is True:
            # The command committed but was later abandoned explicitly: its
            # economic effect was rolled back and no order survived, so this
            # historical unverified receipt must not keep projecting a block.
            return
        timing = receipt.get("timing_status")
        order_id = receipt.get("order_id")
        # The immutable order terms can enrich a reference. No current order
        # state/result is used to assert the past receipt's financial outcome.
        original = page.get("order_facts", {}).get(order_id, {})
        terms = payload.get("terms") or original.get("terms", {})
        admission = payload.get("risk_admission") or original.get("risk_admission", {})
        round_key = admission.get("round_key")
        refs = dict(account_id=self.account_id, order_id=order_id, ledger_transaction_id=str(fact["seq"]),
                    correlation_id=key, risk_policy_version=admission.get("risk_policy_version"),
                    risk_input_digest=admission.get("input_digest"), strategy_version=terms.get("strategy_id"))
        common = dict(day=terms.get("target_date"), round_key=round_key, symbol=terms.get("instrument_id"), refs=refs)
        if timing in {"PENDING_DURABILITY_CHECK", "UNVERIFIED"}:
            yield self._event("ERROR_RECOVERABLE", dict(component="LEDGER_DURABILITY", recoverable_code=timing,
                note="此回执尚无及时持久化成功证明"), severity="BLOCK", **common)
            return
        if receipt.get("must_commit_before") and timing != "VERIFIED":
            raise ValueError("SOURCE_RECEIPT_UNVERIFIED")
        result = receipt.get("result") or {}
        at = receipt.get("durable_at_upper") or result.get("confirmed_at") or result.get("expired_at")
        common.update(at=at, basis="TRUSTED_RECEIPT" if timing == "VERIFIED" else "LEGACY_TIME_UNCLASSIFIED")
        order = dict(order_key=order_id, reservation_key=key, instrument_id=terms.get("instrument_id"),
                     side=terms.get("side"), quantity=terms.get("quantity"), limit_price=terms.get("limit_price"), decision_key=terms.get("decision_id"))
        if action in {"ACCEPT", "REPLACE"} and receipt.get("state") == "ACCEPTED":
            if action == "REPLACE":
                order["replaced_order_key"] = payload.get("order_id")
            yield self._event("ORDER_ACCEPTED" if action == "ACCEPT" else "ORDER_REPLACED", order, **common)
            if admission:
                # Consumed/released totals at that historical instant were not
                # recorded. Do not backfill them from today's quota projection.
                yield self._event("QUOTA_RESERVATION_ACCEPTED", dict(round_key=round_key, reservation_key=key,
                    symbol=terms.get("instrument_id"), side=terms.get("side"), qty=terms.get("quantity"),
                    amount=None, caps=admission.get("caps"), used_buy=None, used_sell=None, used_total=None, orders_used=None), **common)
        elif action == "CANCEL" and receipt.get("state") == "CANCELLED":
            yield self._event("ORDER_CANCELED", order, **common)
        elif action == "CONFIRM" and receipt.get("state") == "FILLED":
            refs = dict(refs, fill_id=key)
            common["refs"] = refs
            yield self._event("FILL_RECORDED", dict(fill_key=key, order_key=order_id, reservation_key=key,
                quantity=terms.get("quantity"), price=result.get("price"), fee=result.get("fees")), **common)
        if action in {"CANCEL", "CONFIRM", "EXPIRE_UNFILLED"} and admission and receipt.get("state") in {
                "CANCELLED", "NO_FILL", "NO_EVENT", "EXPIRED_UNFILLED"}:
            yield self._event("QUOTA_RESERVATION_RELEASED", dict(round_key=round_key, reservation_key=key,
                symbol=terms.get("instrument_id"), side=terms.get("side"), qty=terms.get("quantity"),
                amount=None, reason=receipt.get("state")), **common)
        yield self._event("LEDGER_TRANSACTION_COMMITTED", dict(ledger_transaction_id=str(fact["seq"]), command_key=key), **common)

    def _ledger_lifecycle(self, fact, page):
        """Add receipt-bound durability links and partial-fill deltas.

        This versioned stream is additive. The original ``ledger.audit/v1``
        identities and their payloads remain stable for populated caches.
        """
        audit = fact.get("body", {})
        source_action = audit.get("action")
        command = audit.get("details", {}).get("command")
        if source_action not in {"DURABILITY_OBSERVATION", "CONFIRM", "CONFIRM_PHASE_V2"} or type(command) is not dict:
            return
        try:
            request = json.loads(command["body"])
            receipt = json.loads(command["result"])
        except (KeyError, TypeError, ValueError, json.JSONDecodeError):
            raise ValueError("SOURCE_FACTS_INVALID") from None
        if type(request) is not dict or type(receipt) is not dict:
            raise ValueError("SOURCE_FACTS_INVALID")
        payload = request.get("payload")
        if type(payload) is not dict:
            raise ValueError("SOURCE_FACTS_INVALID")
        action, key = payload.get("action"), command.get("key")
        if action not in {"ACCEPT", "REPLACE", "CANCEL", "CONFIRM", "CONFIRM_PHASE_V2", "EXPIRE_UNFILLED"}:
            return
        if type(key) is not str or not key:
            raise ValueError("SOURCE_FACTS_INVALID")
        order_id = receipt.get("order_id") or payload.get("order_id")
        if type(order_id) is not str or not order_id:
            raise ValueError("SOURCE_FACTS_INVALID")
        original = page.get("order_facts", {}).get(order_id, {})
        terms = payload.get("terms") or original.get("terms", {})
        admission = payload.get("risk_admission") or original.get("risk_admission", {})
        round_key = admission.get("round_key") if type(admission) is dict else None
        common_refs = dict(account_id=self.account_id, order_id=order_id,
                           correlation_id=key,
                           risk_policy_version=admission.get("risk_policy_version") if type(admission) is dict else None,
                           risk_input_digest=admission.get("input_digest") if type(admission) is dict else None,
                           strategy_version=terms.get("strategy_id") if type(terms) is dict else None)
        common = dict(day=terms.get("target_date") if type(terms) is dict else None,
                      round_key=round_key,
                      symbol=terms.get("instrument_id") if type(terms) is dict else None)

        if source_action == "DURABILITY_OBSERVATION":
            if receipt.get("timing_status") != "VERIFIED":
                return
            origin = fact.get("command_origin")
            valid_origin = (
                type(origin) is dict and set(origin) == {"seq", "digest"}
                and type(origin.get("seq")) is int and 1 <= origin["seq"] < fact.get("seq", 0)
                and type(origin.get("digest")) is str
                and re.fullmatch(r"[0-9a-f]{64}", origin["digest"]) is not None
            )
            if not valid_origin:
                yield self._event(
                    "ERROR_RECOVERABLE",
                    dict(component="LEDGER_DURABILITY", recoverable_code="COMMAND_ORIGIN_UNVERIFIED",
                         note="持久化回执无法唯一关联到原始命令，仍保留阻断状态"),
                    severity="BLOCK",
                    refs=dict(account_id=self.account_id, order_id=order_id,
                              ledger_transaction_id=str(fact["seq"]), correlation_id=key),
                    **common,
                )
                return
            receipt_state = receipt.get("state")
            if type(receipt_state) is not str or not receipt_state:
                raise ValueError("SOURCE_RECEIPT_UNVERIFIED")
            result = receipt.get("result") if type(receipt.get("result")) is dict else {}
            at = receipt.get("durable_at_upper") or result.get("confirmed_at") or result.get("expired_at")
            yield self._event(
                "LEDGER_TRANSACTION_COMMITTED",
                dict(ledger_transaction_id=str(origin["seq"]), command_key=key,
                     durability_status="VERIFIED", receipt_state=receipt_state,
                     durability_observation_seq=fact["seq"]),
                refs=dict(common_refs, ledger_transaction_id=str(origin["seq"]),
                          command_origin_digest=origin["digest"]),
                at=at, basis="TRUSTED_RECEIPT", **common,
            )

        if action in {"CANCEL", "REPLACE"} and receipt.get("timing_status") == "VERIFIED":
            terminal = page.get("terminal_order_facts", {}).get(fact.get("seq"))
            terminal_command = terminal.get("terminal_command") if type(terminal) is dict else None
            as_of = terminal.get("as_of") if type(terminal) is dict else None
            closed_order = terminal.get("order") if type(terminal) is dict else None
            terminal_progress = closed_order.get("fill_progress") if type(closed_order) is dict else None
            terminal_origin = None
            if type(terminal_command) is dict:
                terminal_origin = dict(seq=terminal_command.get("seq"), digest=terminal_command.get("digest"))
            expected_state = "CANCELLED" if action == "CANCEL" else "REPLACED"
            expected_order_id = payload.get("order_id")
            expected_body_digest = hashlib.sha256(command["body"].encode("utf-8")).hexdigest()
            requested_quantity = closed_order.get("terms", {}).get("quantity") if type(closed_order) is dict else None
            valid_terminal = (
                type(terminal) is dict
                and terminal.get("schema") == "AQN-LEDGER-TERMINAL-ORDER-FACTS/1"
                and terminal.get("account_id") == self.account_id
                and type(terminal_command) is dict
                and terminal_command.get("key") == key
                and terminal_command.get("action") == action
                and terminal_command.get("body_digest") == expected_body_digest
                and type(terminal_origin) is dict
                and type(terminal_origin.get("seq")) is int
                and 1 <= terminal_origin["seq"] <= fact.get("seq", 0)
                and type(terminal_origin.get("digest")) is str
                and re.fullmatch(r"[0-9a-f]{64}", terminal_origin["digest"]) is not None
                and type(as_of) is dict
                and type(as_of.get("head_seq")) is int
                and as_of["head_seq"] == page.get("head_seq")
                and type(as_of.get("head_digest")) is str
                and re.fullmatch(r"[0-9a-f]{64}", as_of["head_digest"]) is not None
                and as_of.get("head_digest") == page.get("head_digest")
                and type(closed_order) is dict
                and closed_order.get("order_id") == expected_order_id
                and closed_order.get("state") == expected_state
                and type(closed_order.get("terms")) is dict
                and type(requested_quantity) is int and requested_quantity > 0
                and type(terminal_progress) is dict
                and type(terminal_progress.get("filled_quantity")) is int
                and terminal_progress.get("filled_quantity") >= 0
                and type(terminal_progress.get("remaining_quantity")) is int
                and terminal_progress.get("remaining_quantity") == 0
                and type(terminal_progress.get("cancelled_quantity")) is int
                and terminal_progress.get("cancelled_quantity") >= 0
                and terminal_progress.get("filled_quantity") + terminal_progress.get("cancelled_quantity") == requested_quantity
                and type(terminal_progress.get("cumulative_fees")) is str
                and type(terminal_progress.get("cumulative_fee_lines")) is dict
            )
            if action == "REPLACE":
                valid_terminal = valid_terminal and terminal.get("new_order_id") == receipt.get("order_id")
            else:
                valid_terminal = valid_terminal and terminal.get("new_order_id") is None
            if source_action == "DURABILITY_OBSERVATION":
                valid_terminal = valid_terminal and terminal_origin == fact.get("command_origin")
            else:
                valid_terminal = valid_terminal and terminal_origin == {
                    "seq": fact.get("seq"), "digest": fact.get("digest"),
                }
            if valid_terminal:
                old_terms = closed_order["terms"]
                new_order = dict(
                    order_key=receipt.get("order_id"), reservation_key=key,
                    instrument_id=terms.get("instrument_id") if type(terms) is dict else old_terms.get("instrument_id"),
                    side=terms.get("side") if type(terms) is dict else old_terms.get("side"),
                    quantity=terms.get("quantity") if type(terms) is dict else old_terms.get("quantity"),
                    limit_price=terms.get("limit_price") if type(terms) is dict else old_terms.get("limit_price"),
                    decision_key=terms.get("decision_id") if type(terms) is dict else old_terms.get("decision_id"),
                )
                if action == "REPLACE":
                    new_order["replaced_order_key"] = expected_order_id
                    new_order.update(
                        replaced_order_filled_quantity=terminal_progress["filled_quantity"],
                        replaced_order_remaining_quantity=terminal_progress["remaining_quantity"],
                        replaced_order_cancelled_quantity=terminal_progress["cancelled_quantity"],
                        replaced_order_cumulative_fees=terminal_progress["cumulative_fees"],
                        replaced_order_cumulative_fee_lines=terminal_progress["cumulative_fee_lines"],
                    )
                else:
                    new_order.update(
                        filled_quantity=terminal_progress["filled_quantity"],
                        remaining_quantity=terminal_progress["remaining_quantity"],
                        cancelled_quantity=terminal_progress["cancelled_quantity"],
                        cumulative_fees=terminal_progress["cumulative_fees"],
                        cumulative_fee_lines=terminal_progress["cumulative_fee_lines"],
                    )
                new_order.update(
                    terminal_order_state=expected_state,
                    # Bind the terminal view to the immutable fact that
                    # established it, not to the read-time Ledger head. A
                    # later commit may advance that head while this source
                    # cursor is still behind an already-appended event.
                    terminal_as_of_seq=fact["seq"],
                    terminal_as_of_digest=fact["digest"],
                )
                terminal_terms = old_terms if action == "CANCEL" else terms
                terminal_admission = (admission if type(admission) is dict
                                      else original.get("risk_admission", {}))
                refs = dict(account_id=self.account_id, order_id=receipt.get("order_id"),
                            ledger_transaction_id=str(terminal_origin["seq"]), correlation_id=key,
                            command_origin_digest=terminal_origin["digest"],
                            risk_policy_version=terminal_admission.get("risk_policy_version")
                                if type(terminal_admission) is dict else None,
                            risk_input_digest=terminal_admission.get("input_digest")
                                if type(terminal_admission) is dict else None,
                            strategy_version=terminal_terms.get("strategy_id")
                                if type(terminal_terms) is dict else None)
                result = receipt.get("result") if type(receipt.get("result")) is dict else {}
                at = receipt.get("durable_at_upper") or result.get("confirmed_at") or result.get("expired_at")
                yield self._event(
                    "ORDER_CANCELED" if action == "CANCEL" else "ORDER_REPLACED",
                    new_order, day=terminal_terms.get("target_date") if type(terminal_terms) is dict else None,
                    round_key=round_key,
                    symbol=terminal_terms.get("instrument_id") if type(terminal_terms) is dict else None,
                    refs=refs, at=at, basis="TRUSTED_RECEIPT",
                )

        # Only the original immutable CONFIRM receipt's committed delta is
        # projected. A PENDING/UNVERIFIED receipt and today's order snapshot
        # cannot manufacture a fill. A durability-observation row may carry
        # the post-proof copy of that same command and is handled here too.
        if action not in {"CONFIRM", "CONFIRM_PHASE_V2"} or receipt.get("timing_status") != "VERIFIED":
            return
        progress = receipt.get("fill_progress")
        result = receipt.get("result")
        if type(progress) is not dict or type(result) is not dict:
            return  # legacy non-partial receipts have no progress object
        quantity = result.get("fill_quantity")
        if type(quantity) is int and quantity == 0:
            return
        fills = progress.get("fills")
        if (type(quantity) is not int or quantity < 0 or type(fills) is not list or not fills
                or receipt.get("state") not in {"PARTIALLY_FILLED", "FILLED"}):
            raise ValueError("SOURCE_RECEIPT_UNVERIFIED")
        fill = fills[-1]
        progress_matches = (
            type(fill) is dict
            and fill.get("quantity") == quantity
            and fill.get("price") == result.get("price")
            and fill.get("fees") == result.get("fees")
            and fill.get("fee_lines") == result.get("fee_lines")
            and fill.get("cumulative_quantity") == result.get("filled_quantity") == progress.get("filled_quantity")
            and fill.get("cumulative_gross") == result.get("cumulative_gross") == progress.get("cumulative_gross")
            and fill.get("cumulative_fees") == result.get("cumulative_fees") == progress.get("cumulative_fees")
            and fill.get("cumulative_fee_lines") == result.get("cumulative_fee_lines") == progress.get("cumulative_fee_lines")
            and result.get("remaining_quantity") == progress.get("remaining_quantity")
        )
        if not progress_matches:
            raise ValueError("SOURCE_RECEIPT_UNVERIFIED")
        origin = fact.get("command_origin") if source_action == "DURABILITY_OBSERVATION" else None
        transaction_seq = origin.get("seq") if type(origin) is dict else fact.get("seq")
        origin_digest = origin.get("digest") if type(origin) is dict else None
        refs = dict(common_refs, fill_id=key, ledger_transaction_id=str(transaction_seq))
        if type(origin_digest) is str and re.fullmatch(r"[0-9a-f]{64}", origin_digest):
            refs["command_origin_digest"] = origin_digest
        terms = terms if type(terms) is dict else {}
        result_at = receipt.get("durable_at_upper") or result.get("confirmed_at")
        yield self._event(
            "FILL_RECORDED",
            dict(fill_key=key, order_key=order_id, reservation_key=key,
                 quantity=quantity, price=result.get("price"), fee=result.get("fees"),
                 order_state=receipt.get("state"), filled_quantity=result.get("filled_quantity"),
                 remaining_quantity=result.get("remaining_quantity"),
                 cumulative_gross=result.get("cumulative_gross"),
                 cumulative_fees=result.get("cumulative_fees"),
                 fee_lines=result.get("fee_lines"),
                 cumulative_fee_lines=result.get("cumulative_fee_lines")),
            day=terms.get("target_date"), round_key=round_key,
            symbol=terms.get("instrument_id"), refs=refs,
            at=result_at, basis="TRUSTED_RECEIPT",
        )

    def _scheduler(self, fact, page):
        task = fact["body"].get("task")
        if not task:
            return
        key = task["task_key"]
        # task's scheduled day is part of its bound manifest, not ingestion day.
        day = datetime.fromisoformat(task["scheduled_for"]).date().isoformat()
        common = dict(day=day, round_key=key, task_key=key, refs={"account_id": self.account_id})
        if fact["kind"] == "TASK_STARTED":
            yield self._event("SCHEDULE_TASK_STARTED", dict(task_key=key, trading_day=day, strategy_version=None),
                              at=task.get("started_at"), basis="TRUSTED_OBSERVATION", **common)
        elif fact["kind"] in {"TASK_FINISHED", "TASK_INTERRUPTED"}:
            outcome = task.get("outcome") or {}
            yield self._event("SCHEDULE_TASK_FINISHED", dict(task_key=key, status=task["status"], hold=outcome.get("hold"),
                hold_reason=outcome.get("reason") or outcome.get("code")), at=task.get("finished_at"),
                basis="TRUSTED_OBSERVATION", severity="WARN" if task["status"] != "SUCCEEDED" else "INFO", **common)

    def _jobs(self, fact, page):
        request, plan, key = fact["body"], fact["plan"], fact["key"]
        terms = request.get("payload", {}).get("terms") or plan.get("terms") or {}
        admission = plan.get("risk_admission") or {}
        intent = request.get("intent") or {}
        round_key = admission.get("round_key") or request.get("round_key") or intent.get("task_id")
        refs = dict(account_id=self.account_id, correlation_id=key, decision_id=intent.get("decision_id"),
                    research_snapshot_id=intent.get("snapshot_id"), strategy_version=intent.get("strategy_version"),
                    risk_policy_version=admission.get("risk_policy_version"), risk_input_digest=admission.get("input_digest"))
        common = dict(day=request.get("target_date") or terms.get("target_date"), round_key=round_key,
                      symbol=terms.get("instrument_id") or intent.get("instrument_id"), refs=refs)
        if key.startswith("risk-admission:") and admission:
            inputs = json.loads(plan["risk_inputs"])
            common.update(at=inputs["clock_upper"], basis="TRUSTED_OBSERVATION")
            yield self._event("RISK_EVALUATED", dict(decision_id=refs["decision_id"], order_key=key[len("risk-admission:"):].rsplit(":", 1)[0],
                risk_policy_version=admission["risk_policy_version"], outcome="PASS", codes=[], evaluation_phase="INITIAL_ADMISSION"), **common)
        elif key.startswith("risk-refusal:"):
            refusal = plan["refusal"]
            refs.update(risk_policy_version=refusal.get("risk_policy_version"), risk_input_digest=refusal.get("risk_input_digest"), correlation_id=request.get("command_key"))
            common.update(round_key=refusal.get("round_key") or round_key, at=refusal.get("observed_at"), basis="TRUSTED_OBSERVATION")
            codes = [r["code"] for r in refusal.get("reasons", []) if isinstance(r, dict) and "code" in r] or [refusal["code"]]
            yield self._event("RISK_EVALUATED", dict(decision_id=None, order_key=request.get("command_key"),
                risk_policy_version=refusal.get("risk_policy_version"), outcome="REJECT", codes=codes, evaluation_phase=refusal["phase"]), severity="BLOCK", **common)
            yield self._event("RISK_BLOCKED", dict(rules=codes, metrics=None, thresholds=None, lock_id=None,
                research_continues=None, existing_orders_note="既有合法委托继续按合同处理"), severity="BLOCK", **common)
        elif intent:
            yield self._event("DECISION_PRODUCED", dict(decision_id=refs["decision_id"], snapshot_id=refs["research_snapshot_id"],
                strategy_version=refs["strategy_version"], decision=intent.get("action"), symbol=common["symbol"],
                conclusion=plan.get("reason") or intent.get("rationale")), **common)

    def _policy(self, fact, page):
        body = fact["body"]
        if body["account_id"] != self.account_id:
            return
        yield self._event("RISK_POLICY_UPDATED", dict(policy_version=body["version"], base_version=body["version"] - 1,
            actor=body["actor"], changed_fields=None), at=body["created_at"], basis="PROCESS_RECORD",
            refs=dict(account_id=self.account_id, risk_policy_version=body["version"]))

    def _locks(self, fact, page):
        body = fact["body"]
        common = dict(day=body["trading_day"], severity="BLOCK" if body["phase"] == "TRIGGER" else "INFO",
                      basis=body["time_basis"], refs=dict(account_id=self.account_id, risk_policy_version=body["risk_policy_version"],
                                                       risk_input_digest=body.get("snapshot_ref")))
        if body["phase"] == "TRIGGER":
            yield self._event("RISK_LOCK_TRIGGERED", {k: body.get(k) for k in ("lock_id", "rule", "metric_value", "threshold", "snapshot_ref", "risk_policy_version", "recovery")},
                at=body.get("triggered_at"), **common)
        else:
            outer = json.loads(body["release_evidence"]) if body.get("release_evidence") else {}
            try:
                recheck = json.loads(outer["evidence"]) if outer.get("evidence") else {}
            except (TypeError, ValueError):
                recheck = {}
            if not isinstance(recheck, dict):
                recheck = {}
            evidence = {k: recheck.get(k) for k in ("schema", "risk_policy_version", "ledger_version", "input_digest", "recovery")}
            evidence["released_by"] = outer.get("released_by")
            common["refs"].update(risk_policy_version=recheck.get("risk_policy_version"), risk_input_digest=recheck.get("input_digest"),
                                  ledger_version=recheck.get("ledger_version"))
            yield self._event("RISK_LOCK_RELEASED", dict(lock_id=body["lock_id"], rule=body["rule"], released_at=body.get("released_at"),
                recheck_evidence=evidence), at=body.get("released_at"), **common)

    def _roles(self, fact, page):
        body = fact["body"]
        analyses = (body.get("conclusion") or {}).get("analyses") or []
        summary = body["status"] + ": " + "; ".join(str(row.get("instrument_id", "")) + " " + str(row.get("direction", ""))
            + " " + str(row.get("rationale", "")) for row in analyses[:3] if isinstance(row, dict))
        yield self._event("RESEARCH_ROLE_VIEW", dict(snapshot_id=None, role=body["role_id"],
            stance=None, summary=summary),
            round_key=body["task_id"], task_key=body["task_id"], at=body.get("completed_at") or body.get("persisted_at"), basis="RESEARCH_RECORD",
            refs=dict(account_id=self.account_id, research_snapshot_ref=body["snapshot_hash"]))

    def _runs(self, fact, page):
        body = fact["body"]
        common = dict(round_key=body["task_id"], task_key=body["task_id"], at=body.get("completed_at"), basis="RESEARCH_RECORD",
            refs=dict(account_id=self.account_id, research_snapshot_ref=body["snapshot_ref"], strategy_version=body["strategy_version"], decision_id=body.get("result_id")))
        yield self._event("RESEARCH_TEAM_CONCLUSION", dict(snapshot_id=None, strategy_version=body["strategy_version"],
            roles=body["role_order"], conclusion=body["status"] + ": " + "; ".join(intent["instrument_id"] + " " + intent["action"] for intent in body["intent_actions"])), **common)
        # intent_actions is a summary, not another production of the intent.
        # The Coordinator's original intent payload provides that one fact.

    def _graph(self, fact, page):
        body, decision = fact["body"], fact["body"].get("decision")
        common = dict(symbol=body["instrument_id"], at=body["created_at"], basis="PROCESS_RECORD",
            refs=dict(account_id=self.account_id, research_snapshot_id=body["snapshot_id"], research_snapshot_ref=body["snapshot_hash"],
                      decision_id=decision.get("research_run_id") if decision else None))
        if decision:
            yield self._event("DECISION_PRODUCED", dict(decision_id=decision.get("research_run_id"), snapshot_id=body["snapshot_id"],
                decision=decision.get("action_bias"), symbol=body["instrument_id"], conclusion="图研究记录 " + body["status"]), **common)
        else:
            yield self._event("ERROR_RECOVERABLE", dict(component="GRAPH_RESEARCH", recoverable_code=body.get("error"), note="图研究失败，未据此生成交易事实"),
                severity="WARN", **common)
