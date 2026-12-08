"""Bounded, read-only adapters for account notification auxiliary sources."""

from __future__ import annotations

import hashlib
import json
import re
from datetime import datetime
from collections.abc import Mapping
from typing import Any


_STRATEGY_PAGE_SIZE = 8
_CLOSE_AVAILABLE_PAGE_SIZE = 20
_CLOSE_AVAILABLE_CURSOR_MAX_LENGTH = 4096
_CLOSE_AVAILABLE_STATUSES = frozenset({
    "SUBMITTED", "PARTIAL", "NO_AVAILABLE", "RECOVERY_REQUIRED", "UNKNOWN",
})
_CLOSE_AVAILABLE_COMPLETION_STATES = frozenset({
    "AWAITING_FILLS", "ORDERS_TERMINAL", "NO_ORDERS_SUBMITTED", "RECOVERY_REQUIRED",
})
_SAFE_CODE = re.compile(r"^[A-Z0-9_]{1,120}$")
_FOLLOWUP_REASON_CODE = re.compile(r"^[A-Z0-9_]{1,96}$")
_SHA256 = re.compile(r"^[0-9a-f]{64}$")
_FOLLOWUP_KINDS = ("SOURCE_REFRESH", "ANALYSIS_ONLY")
_FOLLOWUP_QUIET_STATUSES = frozenset({
    "PAUSE", "PAUSED", "STOP", "STOPPED", "WAITING", "RUNNING",
    "NOT_CHECKED", "LIMITED_ANALYSIS_WAITING",
})
_FOLLOWUP_CONTROL_REASONS = frozenset({
    "SOURCE_REFRESH_PLAN_NOT_ACTIVE", "INTERVENTION_PENDING",
    "AUTO_RESEARCH_SUPERSEDED", "PAPER_APPLICATION_CLOSED",
    "SOURCE_REFRESH_CONTEXT_CHANGED", "LIMITED_ANALYSIS_SOURCE_CONTEXT_CHANGED",
})
# Only original machine-readable permission/configuration facts in limitations
# can prolong a failure. Advisory model text and normal limited-research bounds
# never become notification copy or a fabricated provider failure.
_FOLLOWUP_BLOCKING_LIMITATIONS = frozenset({
    "SOURCE_AUTHENTICITY_UNVERIFIED", "MODEL_INPUT_RIGHTS_UNVERIFIED",
    "MARKET_MODEL_INPUT_RIGHTS_UNVERIFIED", "FINANCIAL_MODEL_INPUT_RIGHTS_UNVERIFIED",
    "SNAPSHOT_MODEL_INPUT_SOURCE_REGISTRATION_REQUIRED",
    "SNAPSHOT_MODEL_INPUT_RIGHTS_EVIDENCE_INVALID",
    "SNAPSHOT_MODEL_INPUT_RIGHTS_EVIDENCE_UNAVAILABLE", "SNAPSHOT_MODEL_INPUT_USE_NOT_ALLOWED",
    "ANALYSIS_SOURCE_ENTITLEMENT_PREFLIGHT_REQUIRED", "ANALYSIS_SOURCE_ENTITLEMENT_NOT_READY",
    "ANALYSIS_SOURCE_ENTITLEMENT_CHANGED", "ANALYSIS_SOURCE_CONFIGURED_PROVIDER_REQUIRED",
    "ANALYSIS_SOURCE_PROVIDER_UNAVAILABLE", "ANALYSIS_SOURCE_DATA_USAGE_OWNER_REQUIRED",
    "ANALYSIS_SOURCE_DATA_USAGE_NOT_READY", "ANALYSIS_SOURCE_TRUSTED_CLOCK_REQUIRED",
    "SOURCE_REFRESH_CONFIG6_REQUIRED", "SOURCE_REFRESH_OWNER_UNAVAILABLE",
})
# A verified saved snapshot proves these collection prerequisites worked on
# this attempt. It does not prove model-input permission or source authenticity.
_SOURCE_SAVED_RESOLVES = frozenset({
    "SOURCE_REFRESH_CONFIG6_REQUIRED", "SOURCE_REFRESH_OWNER_UNAVAILABLE",
    "SOURCE_REFRESH_SECURITY_SCOPE_EMPTY", "SOURCE_REFRESH_RESULT_INVALID",
    "SOURCE_REFRESH_UNAVAILABLE", "ANALYSIS_SOURCE_REFRESH_FAILED",
    "ANALYSIS_SOURCE_EMPTY", "ANALYSIS_SOURCE_SNAPSHOT_FAILED",
    "ANALYSIS_SOURCE_REQUEST_INVALID", "ANALYSIS_SOURCE_CONFIGURED_PROVIDER_REQUIRED",
    "ANALYSIS_SOURCE_PROVIDER_UNAVAILABLE", "ANALYSIS_SOURCE_HOST_CLOCK_REQUIRED",
    "ANALYSIS_SOURCE_TRUSTED_CLOCK_REQUIRED", "ANALYSIS_SOURCE_REFRESH_UNAVAILABLE",
    "ANALYSIS_SOURCE_ENTITLEMENT_PREFLIGHT_REQUIRED", "ANALYSIS_SOURCE_ENTITLEMENT_NOT_READY",
    "ANALYSIS_SOURCE_ENTITLEMENT_CHANGED", "ANALYSIS_SOURCE_DATA_USAGE_OWNER_REQUIRED",
    "ANALYSIS_SOURCE_DATA_USAGE_NOT_READY",
    "ANALYSIS_SOURCE_HOST_WAIT_GUARD_INVALID", "ANALYSIS_SOURCE_CLOCK_INVALID",
    "ANALYSIS_SOURCE_CLOCK_REGRESSION", "ANALYSIS_SOURCE_HOST_NOT_READY",
    "ANALYSIS_SOURCE_OWNER_CHANGED", "ANALYSIS_SOURCE_PUBLIC_CONFIG_INVALID",
    "ANALYSIS_SOURCE_RUNTIME_BINDING_REQUIRED", "ANALYSIS_SOURCE_REFRESH_BUSY",
    "ANALYSIS_SOURCE_REFRESH_EXPIRED", "ANALYSIS_SOURCE_ATTEMPT_GUARD_UNAVAILABLE",
    "ANALYSIS_SOURCE_ATTEMPT_FAILED", "ANALYSIS_SOURCE_ATTEMPT_SCOPE_INVALID",
    "ANALYSIS_SOURCE_ATTEMPT_LIMIT", "ANALYSIS_SOURCE_SETTLEMENT_FAILED",
    "ANALYSIS_SOURCE_SETTLEMENT_INVALID", "ANALYSIS_SOURCE_RESERVATION_INVALID",
    "FREE_DATA_OPERATION_TIMEOUT", "FREE_DATA_UPSTREAM_UNAVAILABLE",
})
# Minute checkpoints are saved observations, never a blanket qualification
# recovery. Only their explicit original source limitations enter this path.
_MINUTE_SOURCE_LIMITATIONS = frozenset({
    "IFIND_MINUTE_SOURCE_AUTHENTICITY_UNVERIFIED", "IFIND_MINUTE_MODEL_RIGHTS_UNVERIFIED",
    "IFIND_MINUTE_PARTIAL_SECURITY_SCOPE", "SOURCE_REFRESH_PARTIAL_SECURITY_COVERAGE",
    "IFIND_BJ_SELECTION_DISCOVERY_TRUNCATED", "HELD_SECURITY_OUTSIDE_CONFIGURED_SOURCE_SCOPE",
    "IFIND_ANALYSIS_ACQUISITION_ENTITLEMENT_REQUIRED", "IFIND_ANALYSIS_BJ_SECURITY_QUERY_REQUIRED",
})
_MINUTE_SAVED_RESOLVES = frozenset({
    "SOURCE_REFRESH_CONFIG6_REQUIRED", "SOURCE_REFRESH_OWNER_UNAVAILABLE", "SOURCE_REFRESH_SECURITY_SCOPE_EMPTY",
    "SOURCE_REFRESH_RESULT_INVALID", "SOURCE_REFRESH_UNAVAILABLE", "ANALYSIS_SOURCE_REFRESH_FAILED",
    "ANALYSIS_SOURCE_CONFIGURED_PROVIDER_REQUIRED", "ANALYSIS_SOURCE_PROVIDER_UNAVAILABLE",
    "ANALYSIS_SOURCE_HOST_CLOCK_REQUIRED", "ANALYSIS_SOURCE_TRUSTED_CLOCK_REQUIRED",
    "ANALYSIS_SOURCE_ENTITLEMENT_PREFLIGHT_REQUIRED", "ANALYSIS_SOURCE_ENTITLEMENT_NOT_READY",
    "ANALYSIS_SOURCE_ENTITLEMENT_CHANGED", "ANALYSIS_SOURCE_DATA_USAGE_OWNER_REQUIRED",
    "ANALYSIS_SOURCE_DATA_USAGE_NOT_READY", "ANALYSIS_SOURCE_RUNTIME_BINDING_REQUIRED",
    "IFIND_ANALYSIS_ACQUISITION_ENTITLEMENT_REQUIRED", "IFIND_ANALYSIS_BJ_SECURITY_QUERY_REQUIRED",
    "IFIND_MINUTE_PARTIAL_SECURITY_SCOPE", "SOURCE_REFRESH_PARTIAL_SECURITY_COVERAGE",
})
_MINUTE_INSTRUMENT = re.compile(r"^CN\.(SH|SZ|BJ)\.[0-9]{6}$")
_MINUTE_OBSERVATION = re.compile(r"^mrd_[0-9a-f]{32}$")
_MINUTE_DISCOVERY_PROGRESS = "IFIND_SAVED_SECURITY_DISCOVERY_IN_PROGRESS"

# These original role/pacing failures have a later successful five-role task
# as their recovery evidence. Unknown outcomes and accounting/settlement codes
# are deliberately absent: later success says nothing about an earlier call.
_ANALYSIS_COMPLETED_RESOLVES = frozenset({
    "LIMITED_ANALYSIS_INCOMPLETE", "LIMITED_ANALYSIS_ROLE_FAILED",
    "LIMITED_ANALYSIS_OUTPUT_INVALID", "LIMITED_ANALYSIS_OUTPUT_TOO_LARGE",
    "LIMITED_ANALYSIS_REQUEST_TOO_LARGE", "ROLE_NOT_BOUND",
    "REQUEST_PREPARATION_FAILED", "ROLE_ROUTE_CONCURRENCY_TIMEOUT",
    "REQUEST_TIMEOUT_BUDGET_EXHAUSTED", "ROLE_REQUEST_NOT_READY",
    "ROLE_PREFLIGHT_BODY_CHANGED", "ROLE_PROVIDER_RECEIPT_BINDING_MISMATCH",
})


class NotificationSourceError(RuntimeError):
    def __init__(self, code: str) -> None:
        self.code = code
        super().__init__(code)


def sandbox_notification_events(profile_root, account_id: str) -> list[dict[str, Any]]:
    """Project stable notification identities from the local sandbox ledgers."""
    from aq_next.local_sandbox_paper import LocalSandboxStore, chat_projection
    from aq_next.sandbox_multi_agent import SandboxMultiAgentStore

    sandbox = LocalSandboxStore(profile_root, account_id)
    if sandbox.account_id != account_id:
        raise NotificationSourceError("SANDBOX_NOTIFICATION_ACCOUNT_MISMATCH")
    with chat_projection():
        snapshot = sandbox.status()
    if not snapshot["enabled"]:
        return []
    team = SandboxMultiAgentStore(profile_root, account_id).status()
    events = []

    def record(event_type, rows, key):
        for row in rows:
            identifier = row.get(key)
            if type(identifier) is not str or not identifier:
                continue
            digest = hashlib.sha256(f"{account_id}:{event_type}:{identifier}".encode("utf-8")).hexdigest()
            events.append({"generation": f"sandbox:{digest}", "event_id": 1, "type": event_type})

    record("SANDBOX_FILL", snapshot["fills"][-20:], "fill_id")
    record("SANDBOX_RULE_TRIGGERED", [row for row in team["price_rules"]["execution_log"]
                                      if row["outcome"] in {"ALERTED", "ORDER_SUBMITTED",
                                                            "SKIPPED_RISK", "REJECTED_RISK"}][-20:], "id")
    record("SANDBOX_PROPOSAL_PENDING", team["pending_proposals"][-20:], "proposal_id")
    statuses = {"COMPLETED": "SANDBOX_TASK_COMPLETED", "FAILED": "SANDBOX_TASK_FAILED",
                "MISSED": "SANDBOX_TASK_MISSED"}
    for status, event_type in statuses.items():
        record(event_type, [row for row in team["scheduled_task_runs"]
                            if row["status"] == status and row.get("notify_desktop", True)][-10:], "run_id")
    record("SANDBOX_COOLDOWN_PENDING", [row for row in team.get("scheduled_cooldowns") or ()
                                        if row.get("status") == "PENDING"][-10:], "cooldown_id")
    record("SANDBOX_ALERT_TRIGGERED", [row for row in team.get("intraday_alert_events") or ()
                                       if row.get("notify_desktop", True)][-20:], "event_id")
    record("SANDBOX_CIRCUIT_BREAKER", [row for row in team["activity_log"]
                                      if row["kind"] == "CIRCUIT_BREAKER"][-10:], "id")
    return events


class AccountNotificationSources:
    """Read approval and team recovery facts from their existing durable owners."""

    def __init__(self, application: object, account_id: str) -> None:
        if type(account_id) is not str or not account_id or len(account_id) > 200:
            raise NotificationSourceError("NOTIFICATION_SOURCE_ACCOUNT_INVALID")
        self._application = application
        self._account_id = account_id

    def strategy_pending_page(self, cursor: str | None) -> dict[str, Any]:
        try:
            from aq_next.paper_bootstrap import bootstrap_workbench_for

            bootstrap_workbench = bootstrap_workbench_for(self._application)
            workbench = bootstrap_workbench._workbench_for_current_state()
            service = workbench._strategy_optimization_service()
        except Exception as exc:
            raise NotificationSourceError(self._error_code(
                exc, "STRATEGY_OPTIMIZATION_NOT_READY",
            )) from None
        if getattr(service, "_account_id", None) != self._account_id:
            raise NotificationSourceError("STRATEGY_OPTIMIZATION_ACCOUNT_MISMATCH")
        try:
            page = service.list_batches_page({"cursor": cursor, "limit": _STRATEGY_PAGE_SIZE})
        except Exception as exc:
            raise NotificationSourceError(self._error_code(
                exc, "STRATEGY_OPTIMIZATION_DIRECTORY_UNAVAILABLE",
            )) from None
        if (
            type(page) is not dict
            or page.get("account_id") != self._account_id
            or page.get("integrity_status") != "VERIFIED"
            or type(page.get("items")) is not list
            or len(page["items"]) > _STRATEGY_PAGE_SIZE
            or type(page.get("has_more")) is not bool
            or (page.get("next_cursor") is not None and (
                type(page["next_cursor"]) is not str
                or not page["next_cursor"] or len(page["next_cursor"]) > 1024
            ))
            or (page.get("has_more") is True and page.get("next_cursor") is None)
        ):
            raise NotificationSourceError("STRATEGY_OPTIMIZATION_DIRECTORY_UNVERIFIED")

        events: list[dict[str, Any]] = []
        for item in page["items"]:
            if type(item) is not dict or item.get("integrity_status") != "VERIFIED":
                raise NotificationSourceError("STRATEGY_OPTIMIZATION_BATCH_UNVERIFIED")
            batch_id = item.get("batch_id")
            if type(batch_id) is not str or not batch_id:
                raise NotificationSourceError("STRATEGY_OPTIMIZATION_BATCH_ID_INVALID")
            if (
                item.get("status") != "WAITING_FOR_APPROVAL"
                or item.get("selected") is not False
            ):
                continue
            try:
                snapshot = service.status(batch_id)
            except Exception as exc:
                raise NotificationSourceError(self._error_code(
                    exc, "STRATEGY_OPTIMIZATION_STATUS_UNAVAILABLE",
                )) from None
            if (
                type(snapshot) is not dict
                or snapshot.get("account_id") != self._account_id
                or snapshot.get("batch_id") != batch_id
            ):
                raise NotificationSourceError("STRATEGY_OPTIMIZATION_STATUS_UNVERIFIED")
            candidates = snapshot.get("candidates")
            intervals = snapshot.get("intervals")
            if (
                snapshot.get("status") != "WAITING_FOR_APPROVAL"
                or snapshot.get("selected_preset_digest") is not None
                or type(candidates) is not list or not candidates
                or type(intervals) is not list or not intervals
            ):
                continue
            if not all(self._candidate_ready(candidate, len(intervals)) for candidate in candidates):
                continue
            events.append({
                "generation": "strategy-optimization:" + batch_id,
                "event_id": 1,
                "type": "STRATEGY_CANDIDATE_PENDING",
            })
        return {
            "events": events,
            "next_cursor": page.get("next_cursor"),
            "has_more": page["has_more"],
        }

    @staticmethod
    def _candidate_ready(candidate: object, interval_count: int) -> bool:
        if type(candidate) is not dict:
            return False
        results = candidate.get("results")
        return (
            type(results) is list
            and len(results) == interval_count
            and all(
                type(result) is dict
                and result.get("status") == "COMPLETED"
                and not result.get("data_gap")
                for result in results
            )
        )

    def risk_policy_pending(self) -> list[dict[str, Any]]:
        paper_application = getattr(self._application, "paper_application", None)
        components = getattr(paper_application, "_risk_components", None)
        if type(components) is not dict:
            raise NotificationSourceError("RISK_POLICY_STORE_NOT_ASSEMBLED")
        component_account = components.get("account_id")
        store = components.get("risk_store") or components.get("policy_store")
        reader = getattr(store, "activation_status", None)
        if component_account != self._account_id or not callable(reader):
            raise NotificationSourceError("RISK_POLICY_STORE_ACCOUNT_MISMATCH")
        try:
            result = reader(self._account_id)
        except Exception as exc:
            raise NotificationSourceError(self._error_code(
                exc, "RISK_POLICY_ACTIVATION_STATUS_UNAVAILABLE",
            )) from None
        if type(result) is not dict:
            raise NotificationSourceError("RISK_POLICY_ACTIVATION_STATUS_INVALID")
        pending = result.get("pending")
        if pending is None:
            return []
        if type(pending) is not dict or pending.get("status") != "PENDING":
            return []
        approval_id = pending.get("approval_id")
        candidate_version = pending.get("candidate_risk_policy_version")
        if (
            type(approval_id) is not str or not approval_id
            or type(candidate_version) is not int or candidate_version <= 0
        ):
            raise NotificationSourceError("RISK_POLICY_PENDING_RECORD_INVALID")
        return [{
            "generation": "risk-policy:" + hashlib.sha256(
                approval_id.encode("utf-8"),
            ).hexdigest()[:32],
            "event_id": candidate_version,
            "type": "RISK_POLICY_APPROVAL_PENDING",
        }]

    def team_recovery_events(self) -> list[dict[str, Any]]:
        paper_application = getattr(self._application, "paper_application", None)
        if paper_application is None:
            raise NotificationSourceError("TEAM_RECOVERY_SCHEDULER_NOT_READY")
        spec = getattr(paper_application, "spec", None)
        if getattr(spec, "account_id", None) != self._account_id:
            raise NotificationSourceError("TEAM_RECOVERY_ACCOUNT_MISMATCH")
        scheduler = getattr(paper_application, "_scheduler", None)
        reader = getattr(scheduler, "team_recovery_status", None)
        if not callable(reader):
            raise NotificationSourceError("TEAM_RECOVERY_SCHEDULER_NOT_READY")
        try:
            projection = reader()
        except Exception as exc:
            raise NotificationSourceError(self._error_code(
                exc, "TEAM_RECOVERY_STATUS_UNAVAILABLE",
            )) from None
        if type(projection) is not dict:
            raise NotificationSourceError("TEAM_RECOVERY_STATUS_INVALID")
        subject = projection.get("subject")
        attempt = projection.get("attempt")
        notification = projection.get("notification")
        if not isinstance(attempt, Mapping) or not isinstance(notification, Mapping):
            return []
        subject_id = (
            subject.get("subject_id") if isinstance(subject, Mapping)
            else notification.get("subject_id")
        )
        attempt_id = attempt.get("attempt_id")
        attempt_number = attempt.get("attempt_number")
        if (
            type(subject_id) is not str or not subject_id
            or type(attempt_id) is not str or not attempt_id
            or type(attempt_number) is not int or attempt_number <= 0
        ):
            raise NotificationSourceError("TEAM_RECOVERY_ATTEMPT_INVALID")
        event_type = None
        if (
            projection.get("status") == "RESUMED"
            and attempt.get("status") == "RESUMED"
            and notification.get("status") == "RESUMED"
        ):
            event_type = "TEAM_RECOVERY_RESUMED"
        elif attempt.get("status") == "FAILED":
            event_type = "TEAM_RECOVERY_ATTEMPT_FAILED"
        if event_type is None:
            return []
        scope = hashlib.sha256(
            (subject_id + "\0" + attempt_id).encode("utf-8"),
        ).hexdigest()[:32]
        return [{
            "generation": "team-recovery:" + scope,
            "event_id": attempt_number,
            "type": event_type,
        }]

    def research_followup_events(self) -> list[dict[str, Any]]:
        """Read only current-scope durable follow-ups through the original App.

        No App.status(), source refresh, model call, or owner construction is
        allowed here. Empty observations do not mean a previous fault recovered.
        """
        paper_application = getattr(self._application, "paper_application", None)
        reader = getattr(paper_application, "read_research_followup_notifications", None)
        if paper_application is None or not callable(reader):
            raise NotificationSourceError("RESEARCH_FOLLOWUP_NOT_READY")
        try:
            snapshot = reader()
        except Exception as exc:
            raise NotificationSourceError(self._error_code(
                exc, "RESEARCH_FOLLOWUP_READ_UNAVAILABLE",
            )) from None
        if (
            type(snapshot) is not dict
            or snapshot.get("schema_id") != "AQN-RESEARCH-FOLLOWUP-NOTIFICATION-SNAPSHOT/1"
            or snapshot.get("account_id") != self._account_id
            or type(snapshot.get("configuration_digest")) is not str
            or _SHA256.fullmatch(snapshot["configuration_digest"]) is None
            or snapshot.get("plan_state") not in {"ACTIVE", "PAUSED", "STOPPED"}
            or type(snapshot.get("emergency_stop")) is not bool
            or type(snapshot.get("checkpoints")) is not dict
            or set(snapshot["checkpoints"]) != set(_FOLLOWUP_KINDS)
        ):
            raise NotificationSourceError("RESEARCH_FOLLOWUP_SNAPSHOT_INVALID")
        spec = getattr(paper_application, "spec", None)
        if (
            getattr(self._application, "paper_application", None) is not paper_application
            or getattr(spec, "account_id", None) != self._account_id
            or getattr(spec, "account_configuration_digest", None) != snapshot["configuration_digest"]
        ):
            raise NotificationSourceError("RESEARCH_FOLLOWUP_SCOPE_CHANGED")
        if snapshot["plan_state"] != "ACTIVE" or snapshot["emergency_stop"]:
            return []
        events = []
        for kind in _FOLLOWUP_KINDS:
            checkpoint = snapshot["checkpoints"][kind]
            if checkpoint is None:
                continue
            if (type(checkpoint) is not dict or type(checkpoint.get("report")) is not dict
                    or type(checkpoint.get("cursor")) is not int or checkpoint["cursor"] < 0
                    or type(checkpoint.get("next_run_at")) is not str):
                raise NotificationSourceError("RESEARCH_FOLLOWUP_CHECKPOINT_INVALID")
            try:
                due = datetime.fromisoformat(checkpoint["next_run_at"])
                if due.tzinfo is None or due.utcoffset() is None:
                    raise ValueError("aware checkpoint required")
                encoded = json.dumps(checkpoint, sort_keys=True, separators=(",", ":"),
                                     ensure_ascii=False, allow_nan=False).encode("utf-8")
                if len(encoded) > 66 * 1024:
                    raise ValueError("checkpoint too large")
            except (ValueError, TypeError, OverflowError, RecursionError):
                raise NotificationSourceError("RESEARCH_FOLLOWUP_CHECKPOINT_INVALID") from None
            projected = self._research_followup_observation(kind, checkpoint["report"])
            if projected is None:
                continue
            state, reasons, resolved = projected
            event = {
                "kind": kind, "account_id": self._account_id,
                "configuration_digest": snapshot["configuration_digest"],
                "state": state, "reason_codes": reasons,
                "checkpoint_digest": hashlib.sha256(encoded).hexdigest(),
            }
            if resolved:
                event["resolved_reason_codes"] = resolved
            events.append(event)
        return events

    def close_available_page(self, cursor: str | None) -> dict[str, Any]:
        """Read one bounded original directory page without executing a batch.

        The financial projection is current, whereas ``through`` freezes only
        directory membership. Missing or unreadable results are never recovery.
        """
        if cursor is not None and (
            type(cursor) is not str or not cursor.strip()
            or len(cursor) > _CLOSE_AVAILABLE_CURSOR_MAX_LENGTH
            or any(ord(character) < 0x20 for character in cursor)
        ):
            raise NotificationSourceError("CLOSE_AVAILABLE_CURSOR_INVALID")
        paper_application = getattr(self._application, "paper_application", None)
        reader = getattr(paper_application, "list_close_available_results", None)
        if paper_application is None or not callable(reader):
            raise NotificationSourceError("CLOSE_AVAILABLE_NOT_READY")
        if getattr(getattr(paper_application, "spec", None), "account_id", None) != self._account_id:
            raise NotificationSourceError("CLOSE_AVAILABLE_SCOPE_CHANGED")
        try:
            page = reader(cursor=cursor, limit=_CLOSE_AVAILABLE_PAGE_SIZE)
        except Exception as exc:
            raise NotificationSourceError(self._error_code(
                exc, "CLOSE_AVAILABLE_DIRECTORY_UNAVAILABLE",
            )) from None
        spec = getattr(paper_application, "spec", None)
        if (getattr(self._application, "paper_application", None) is not paper_application
                or getattr(spec, "account_id", None) != self._account_id):
            raise NotificationSourceError("CLOSE_AVAILABLE_SCOPE_CHANGED")
        through = page.get("through") if isinstance(page, Mapping) else None
        session_id = page.get("session_id") if isinstance(page, Mapping) else None
        if (not isinstance(page, Mapping)
                or page.get("schema") != "AQN-CLOSE-AVAILABLE-RESULT-PAGE/1"
                or page.get("account_id") != self._account_id
                or type(session_id) is not str or not 1 <= len(session_id) <= 256
                or any(ord(character) < 0x20 for character in session_id)
                or page.get("read_only") is not True or page.get("order") != "SEQUENCE_DESC"
                or page.get("financial_state_scope") != "CURRENT_READ_NOT_CUT_SNAPSHOT"
                or not isinstance(through, Mapping)
                or type(through.get("sequence")) is not int or through["sequence"] < 0
                or type(through.get("digest")) is not str
                or (through["sequence"] == 0 and through["digest"] != "GENESIS")
                or (through["sequence"] > 0 and _SHA256.fullmatch(through["digest"]) is None)
                or page.get("limit") != _CLOSE_AVAILABLE_PAGE_SIZE
                or type(page.get("items")) is not list or len(page["items"]) > _CLOSE_AVAILABLE_PAGE_SIZE
                or type(page.get("scan_limit")) is not int or not 1 <= page["scan_limit"] <= 256
                or type(page.get("scanned_count")) is not int
                or not len(page["items"]) <= page["scanned_count"] <= page["scan_limit"]):
            raise NotificationSourceError("CLOSE_AVAILABLE_DIRECTORY_INVALID")
        next_cursor = page.get("next_cursor")
        if next_cursor is not None and (
            type(next_cursor) is not str or not next_cursor.strip()
            or len(next_cursor) > _CLOSE_AVAILABLE_CURSOR_MAX_LENGTH
            or any(ord(character) < 0x20 for character in next_cursor)
            or next_cursor == cursor or page["scanned_count"] == 0
        ):
            raise NotificationSourceError("CLOSE_AVAILABLE_DIRECTORY_CURSOR_INVALID")
        events: list[dict[str, Any]] = []
        seen_keys: set[str] = set()
        previous_sequence = through["sequence"] + 1
        for row in page["items"]:
            if not isinstance(row, Mapping):
                raise NotificationSourceError("CLOSE_AVAILABLE_DIRECTORY_ITEM_INVALID")
            command_key, sequence = row.get("command_key"), row.get("sequence")
            locator = row.get("result_locator")
            status, completion = row.get("status"), row.get("completion_state")
            record_status = row.get("record_status")
            # The persisted Session may contain a legacy key outside today's
            # detail-route length/control-character limits. Preserve its exact
            # identity; the UI can link such an item to the history directory.
            key_valid = type(command_key) is str and bool(command_key)
            key_unavailable = command_key is None and record_status == "CORRUPT" and status == "UNKNOWN"
            locator_valid = (isinstance(locator, Mapping) and locator.get("command_key") == command_key
                             if key_valid else key_unavailable and locator is None)
            if (not (key_valid or key_unavailable)
                    or (key_valid and command_key in seen_keys) or type(sequence) is not int
                    or not 0 < sequence < previous_sequence
                    or not locator_valid
                    or type(status) is not str or status not in _CLOSE_AVAILABLE_STATUSES
                    or type(record_status) is not str or record_status not in {"VALID", "CORRUPT"}
                    or row.get("read_only") is not True
                    or type(row.get("current_result_available")) is not bool
                    or type(row.get("attention_digest")) is not str
                    or _SHA256.fullmatch(row["attention_digest"]) is None):
                raise NotificationSourceError("CLOSE_AVAILABLE_DIRECTORY_ITEM_INVALID")
            if row.get("error_code") == "CLOSE_AVAILABLE_PLAN_NOT_FOUND":
                raise NotificationSourceError("CLOSE_AVAILABLE_PLAN_NOT_FOUND")
            legacy_key_unavailable = (
                row.get("error_code") == "CLOSE_AVAILABLE_LEGACY_KEY_UNSUPPORTED"
                and record_status == "VALID" and row["current_result_available"] is False
                and status == "UNKNOWN"
            )
            if (row.get("error_code") == "CLOSE_AVAILABLE_LEGACY_KEY_UNSUPPORTED"
                    and not legacy_key_unavailable):
                raise NotificationSourceError("CLOSE_AVAILABLE_DIRECTORY_ITEM_INVALID")
            if record_status == "CORRUPT":
                code = row.get("error_code")
                if status != "UNKNOWN" or type(code) is not str or _SAFE_CODE.fullmatch(code) is None:
                    raise NotificationSourceError("CLOSE_AVAILABLE_DIRECTORY_ITEM_INVALID")
            elif row["current_result_available"] is not True and not legacy_key_unavailable:
                # A cold directory may be readable without a current financial
                # projection; this is source unavailability, not a new fault.
                code = row.get("error_code")
                if code == "CURRENT_RESULT_UNAVAILABLE":
                    code = "CLOSE_AVAILABLE_CURRENT_RESULT_UNAVAILABLE"
                elif type(code) is not str or _SAFE_CODE.fullmatch(code) is None:
                    code = "CLOSE_AVAILABLE_DIRECTORY_UNAVAILABLE"
                raise NotificationSourceError(code)
            if not (completion is None and status == "UNKNOWN") and (
                type(completion) is not str or completion not in _CLOSE_AVAILABLE_COMPLETION_STATES
            ):
                raise NotificationSourceError("CLOSE_AVAILABLE_DIRECTORY_ITEM_INVALID")
            if key_valid:
                seen_keys.add(command_key)
            previous_sequence = sequence
            if legacy_key_unavailable:
                # This exact producer limitation cannot obtain a current
                # result. Keep scanning without issuing or clearing alerts;
                # identity and ordering still fence the remainder of the page.
                continue
            events.append({
                "account_id": self._account_id, "session_id": session_id,
                "sequence": sequence, "command_key": command_key, "status": status,
                "completion_state": completion, "attention_digest": row["attention_digest"],
            })
        return {"events": events, "session_id": session_id,
                "through": dict(through), "next_cursor": next_cursor}

    @staticmethod
    def _minute_source_observation(report: dict, reasons: set[str], limitations: list) -> tuple[str, list[str], list[str]] | None:
        """Consume only the App's cold-verified persisted minute projection."""
        invalid = "RESEARCH_FOLLOWUP_MINUTE_OBSERVATION_UNVERIFIED"
        scope = report.get("research_scope")
        if (report.get("model_input_authorized") is not False or report.get("trade_eligible") is not False
                or report.get("hold_eligible") is not False or type(report.get("orders_created")) is not int
                or report["orders_created"] != 0 or type(scope) is not dict):
            raise NotificationSourceError(invalid)
        selected = scope.get("selected_symbols")
        if (type(selected) is not list or len(selected) > 8
                or any(type(item) is not str or _MINUTE_INSTRUMENT.fullmatch(item) is None for item in selected)
                or len(set(selected)) != len(selected) or type(scope.get("total_symbols")) is not int
                or type(scope.get("not_scanned_this_batch")) is not int
                or scope["total_symbols"] < len(selected)
                or scope["not_scanned_this_batch"] != scope["total_symbols"] - len(selected)):
            raise NotificationSourceError(invalid)
        missing = report.get("missing")
        if (type(missing) is not list or len(missing) > 8
                or any(type(item) is not dict or set(item) != {"instrument_id", "code"}
                       or item.get("instrument_id") not in selected or type(item.get("code")) is not str
                       or _FOLLOWUP_REASON_CODE.fullmatch(item["code"]) is None for item in missing)):
            raise NotificationSourceError(invalid)
        # A bounded local scan that has another page is progress, not a
        # failed provider call or a high-priority account notification.
        reasons.discard(_MINUTE_DISCOVERY_PROGRESS)
        reasons.update(item["code"] for item in missing
                       if item["code"] != _MINUTE_DISCOVERY_PROGRESS)
        reasons.update(value for value in limitations if type(value) is str and value in _MINUTE_SOURCE_LIMITATIONS)
        if report["status"] != "SAVED":
            if report["status"] not in {"NOT_READY", "FAILED", "BACKOFF", "INTERRUPTED"}:
                return None
            if (not reasons and (report.get("reason_code") == _MINUTE_DISCOVERY_PROGRESS
                    or (missing and all(item["code"] == _MINUTE_DISCOVERY_PROGRESS for item in missing)))):
                return None
            return "BLOCKED", sorted(reasons or {"SOURCE_REFRESH_UNAVAILABLE"})[:32], []
        references = report.get("observations")
        if (type(references) is not list or not 1 <= len(references) <= 8
                or any(type(item) is not dict or set(item) != {"observation_id", "content_digest", "instrument_id"}
                       or item.get("instrument_id") not in selected
                       or type(item.get("observation_id")) is not str or _MINUTE_OBSERVATION.fullmatch(item["observation_id"]) is None
                       or type(item.get("content_digest")) is not str or _SHA256.fullmatch(item["content_digest"]) is None for item in references)
                or len({item["instrument_id"] for item in references}) != len(references)
                or len({item["observation_id"] for item in references}) != len(references)):
            raise NotificationSourceError(invalid)
        try:
            value = report["knowledge_cutoff"]
            if type(value) is not str or not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{1,6})?(?:Z|[+-][0-9]{2}:[0-9]{2})", value):
                raise ValueError()
            cutoff = datetime.fromisoformat(value)
            if cutoff.tzinfo is None or cutoff.utcoffset() is None:
                raise ValueError()
        except (KeyError, TypeError, ValueError, OverflowError):
            raise NotificationSourceError(invalid) from None
        complete_scope = (not missing and scope["not_scanned_this_batch"] == 0
            and {item["instrument_id"] for item in references} == set(selected)
            and not any(type(value) is str and ("TRUNCATED" in value or value in {
                "IFIND_MINUTE_PARTIAL_SECURITY_SCOPE", "SOURCE_REFRESH_PARTIAL_SECURITY_COVERAGE",
                "HELD_SECURITY_OUTSIDE_CONFIGURED_SOURCE_SCOPE"}) for value in limitations))
        # Missing qualifiers cannot become a full recovery event, which would
        # clear unrelated existing rights/authenticity episodes in the center.
        original_bounds = {"IFIND_MINUTE_SOURCE_AUTHENTICITY_UNVERIFIED", "IFIND_MINUTE_MODEL_RIGHTS_UNVERIFIED"}
        resolved = sorted(_MINUTE_SAVED_RESOLVES - reasons) if complete_scope and original_bounds <= {value for value in limitations if type(value) is str} else []
        return ("BLOCKED", sorted(reasons)[:32], resolved) if reasons else None

    @staticmethod
    def _research_followup_observation(kind: str, report: dict) -> tuple[str, list[str], list[str]] | None:
        status = report.get("status")
        if type(status) is not str:
            raise NotificationSourceError("RESEARCH_FOLLOWUP_REPORT_INVALID")
        if status in _FOLLOWUP_QUIET_STATUSES:
            return None
        reasons = {
            value for value in (report.get("reason_code"), report.get("error_code"))
            if type(value) is str and _FOLLOWUP_REASON_CODE.fullmatch(value)
        }
        if reasons and reasons.issubset(_FOLLOWUP_CONTROL_REASONS):
            return None
        reasons.difference_update(_FOLLOWUP_CONTROL_REASONS)
        limitations = report.get("limitations", [])
        if type(limitations) is not list or len(limitations) > 64:
            raise NotificationSourceError("RESEARCH_FOLLOWUP_REPORT_INVALID")
        reasons.update(value for value in limitations
                       if type(value) is str and value in (
                           _FOLLOWUP_BLOCKING_LIMITATIONS | _SOURCE_SAVED_RESOLVES))
        if kind == "SOURCE_REFRESH" and report.get("source_kind") == "IFIND_MINUTE_OBSERVATION":
            return AccountNotificationSources._minute_source_observation(report, reasons, limitations)
        failed = status in {"NOT_READY", "FAILED", "BACKOFF", "INTERRUPTED"}
        recovered = False
        if kind == "SOURCE_REFRESH" and status == "SAVED":
            if (type(report.get("snapshot_id")) is not str or not 1 <= len(report["snapshot_id"]) <= 200
                    or type(report.get("snapshot_content_hash")) is not str
                    or _SHA256.fullmatch(report["snapshot_content_hash"]) is None):
                raise NotificationSourceError("RESEARCH_FOLLOWUP_SNAPSHOT_UNVERIFIED")
            try:
                cutoff = datetime.fromisoformat(report["knowledge_cutoff"])
                if cutoff.tzinfo is None or cutoff.utcoffset() is None:
                    raise ValueError("aware cutoff required")
            except (KeyError, TypeError, ValueError, OverflowError):
                raise NotificationSourceError("RESEARCH_FOLLOWUP_SNAPSHOT_UNVERIFIED") from None
            recovered = True
        elif kind == "ANALYSIS_ONLY" and status == "LIMITED_ANALYSIS":
            from aq_next.research.team_binding import MODEL_ROLE_IDS

            roles = report.get("role_views", [])
            unexecuted = report.get("unexecuted_roles", [])
            if (type(roles) is not list or len(roles) > len(MODEL_ROLE_IDS)
                    or any(type(role) is not dict or type(role.get("role_id")) is not str
                           for role in roles)
                    or type(unexecuted) is not list or len(unexecuted) > len(MODEL_ROLE_IDS)):
                raise NotificationSourceError("RESEARCH_FOLLOWUP_REPORT_INVALID")
            reasons.update(role["error_code"] for role in roles
                           if type(role.get("error_code")) is str and _FOLLOWUP_REASON_CODE.fullmatch(role["error_code"]))
            recovered = (
                report.get("state") == "COMPLETED" and not unexecuted
                and {role.get("role_id") for role in roles} == set(MODEL_ROLE_IDS)
                and all(role.get("status") == "LIMITED_ANALYSIS" and role.get("error_code") is None
                        for role in roles)
                and report.get("error_code") is None
            )
            failed = not recovered
        if reasons or failed:
            if not reasons:
                reasons.add("SOURCE_REFRESH_UNAVAILABLE" if kind == "SOURCE_REFRESH"
                            else "LIMITED_ANALYSIS_INCOMPLETE")
            resolved = []
            if recovered:
                domain = (_SOURCE_SAVED_RESOLVES if kind == "SOURCE_REFRESH"
                          else _ANALYSIS_COMPLETED_RESOLVES)
                resolved = sorted(domain - reasons)
            return "BLOCKED", sorted(reasons)[:32], resolved
        return ("RECOVERED", [], []) if recovered else None

    @staticmethod
    def _error_code(exc: Exception, fallback: str) -> str:
        code = getattr(exc, "code", None)
        return code if type(code) is str and _SAFE_CODE.fullmatch(code) else fallback


__all__ = ["AccountNotificationSources", "NotificationSourceError"]
