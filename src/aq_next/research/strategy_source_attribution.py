"""Order-level source references between persisted Ledger round bindings.

The strategy summary is the only consumer of this module. It reads original
owners through their existing APIs and never writes Ledger, quota, Team or
Risk state. A qualified row proves only which research round or result a
specific order adopted. It never proves that research advice caused profit,
that a historical order carried Risk approval, or that any order is currently
eligible for execution.
"""

from __future__ import annotations

import hashlib
import re
from typing import Any, Mapping

from aq_next.execution.round_attribution import validate_round_proof
from aq_next.execution.round_quota_ledger import (
    RoundQuotaAdmission,
    RoundQuotaLedgerError,
    order_round_binding,
)
from aq_next.persistence.ledger import canonical

SCHEMA_ID = "AQN-STRATEGY-SUMMARY-SOURCE-REFERENCE/1"
QUALIFIED_STATUS = "SOURCE_REFERENCE_QUALIFIED"
UNKNOWN_STATUS = "UNKNOWN"
SOURCE_ONLY_BOUNDARY = (
    "SOURCE_REFERENCE_ONLY_NOT_ADVICE_CAUSALITY_NOT_HISTORICAL_RISK_APPROVAL"
    "_NOT_CURRENT_EXECUTION_ELIGIBILITY"
)
RISK_ADMISSION_EVIDENCE = "RISK_ADMISSION_ROUND_KEY"
HISTORICAL_PROOF_EVIDENCE = "HISTORICAL_SOURCE_ONLY_PROOF"
CONFLICTING_EVIDENCE = "CONFLICTING_ROUND_BINDINGS"
NO_EVIDENCE = "NONE"

_ERROR_CODE_RE = re.compile(r"[A-Z0-9_]{1,100}")
_RUN_KEYS = (
    "run_id", "task_id", "result_id", "snapshot_hash", "strategy_version",
    "status", "created_at", "completed_at", "time_basis", "binding_status",
    "source_sha256",
)
_BINDING_KEYS = (
    "run_id", "task_id", "account_id", "strategy_version", "preset_id",
    "preset_version", "preset_digest", "binding_hash",
)
_ADMISSION_KEYS = (
    "account_id", "ledger_version", "round_key", "trading_day",
    "risk_policy_version", "caps", "input_digest",
)
_PROOF_KEYS = (
    "schema", "evidence_level", "historical_risk_approved", "account_id",
    "order_id", "round_key", "trading_day", "result_id",
    "accept_command_key", "accept_version", "receipt_digest", "terms_digest",
    "proof_digest",
)


def _error_reason(error: object, fallback: str) -> str:
    code = getattr(error, "code", None)
    if type(code) is str and _ERROR_CODE_RE.fullmatch(code) is not None:
        return code
    return fallback


def _terms_digest(terms: Mapping[str, Any]) -> str:
    return hashlib.sha256(canonical(terms).encode("utf-8")).hexdigest()


def _base_row(order: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "status": UNKNOWN_STATUS,
        "reason": None,
        "evidence_type": NO_EVIDENCE,
        "order_id": order.get("order_id"),
        "accepted_at": order.get("accepted_at"),
        "strategy_version": order.get("strategy_version"),
        "target_date": order.get("target_date"),
        "terms_digest": None,
        "round_key": None,
        "admission": None,
        "proof": None,
        "run": None,
        "binding": None,
    }


def _coverage(
    rows: list[dict[str, Any]],
    *,
    orders: list[Mapping[str, Any]],
    with_binding: int,
    runs: list[Mapping[str, Any]],
    ledger_scan_truncated: bool,
    report_scan_truncated: bool,
) -> dict[str, Any]:
    qualified = sum(1 for row in rows if row["status"] == QUALIFIED_STATUS)
    truncated = bool(ledger_scan_truncated or report_scan_truncated)
    return {
        "orders_in_range": len(orders),
        "orders_with_round_binding": with_binding,
        "qualified_references": qualified,
        "unknown_orders": len(rows) - qualified,
        "runs_considered": len(runs),
        "ledger_scan_truncated": bool(ledger_scan_truncated),
        "report_scan_truncated": bool(report_scan_truncated),
        "status": "TRUNCATED" if truncated else "COMPLETE",
    }


def _dto(rows: list[dict[str, Any]], coverage: dict[str, Any]) -> dict[str, Any]:
    return {
        "schema_id": SCHEMA_ID,
        "status": (
            "QUALIFIED_SOURCE_REFERENCES"
            if coverage["qualified_references"] else "NO_QUALIFIED_SOURCE_REFERENCES"
        ),
        "boundary": SOURCE_ONLY_BOUNDARY,
        "causal_attribution": "NOT_PROVEN",
        "historical_risk_upgraded": False,
        "rows": rows,
        "coverage": coverage,
    }


def unavailable_references(
    *,
    ledger_scan_truncated: bool,
    report_scan_truncated: bool,
) -> dict[str, Any]:
    """Shape-preserving DTO when the consumer itself cannot complete."""
    coverage = _coverage(
        [], orders=[], with_binding=0, runs=[],
        ledger_scan_truncated=ledger_scan_truncated,
        report_scan_truncated=report_scan_truncated,
    )
    coverage["status"] = "TRUNCATED" if (
        ledger_scan_truncated or report_scan_truncated
    ) else "UNKNOWN"
    for name in ("orders_in_range", "orders_with_round_binding", "qualified_references",
                 "unknown_orders", "runs_considered"):
        coverage[name] = None
    return {
        "schema_id": SCHEMA_ID,
        "status": "UNAVAILABLE",
        "boundary": SOURCE_ONLY_BOUNDARY,
        "causal_attribution": "NOT_PROVEN",
        "historical_risk_upgraded": False,
        "rows": [],
        "coverage": coverage,
    }


def collect_order_source_references(
    *,
    account_id: str,
    orders: list[Mapping[str, Any]],
    round_evidence: Mapping[str, Mapping[str, Any]],
    report_runs: list[Mapping[str, Any]],
    run_bindings: Mapping[str, Mapping[str, Any]],
    ledger_scan_truncated: bool,
    report_scan_truncated: bool,
) -> dict[str, Any]:
    """Resolve each in-range order's round binding against original Team runs.

    Admission ``round_key`` links to a Team ``task_id`` only under strict
    uniqueness plus account-bound binding and exact strategy-version agreement;
    a historical SOURCE_ONLY proof adds its ``result_id`` constraint. Anything
    else stays explicitly unknown.
    """
    rows: list[dict[str, Any]] = []
    with_binding = 0
    truncated = bool(ledger_scan_truncated or report_scan_truncated)

    for order in sorted(orders, key=lambda item: str(item.get("order_id") or "")):
        row = _base_row(order)
        rows.append(row)
        order_id = order.get("order_id")
        raw = round_evidence.get(order_id) if isinstance(order_id, str) else None
        if not isinstance(raw, Mapping):
            row["reason"] = "ROUND_EVIDENCE_UNAVAILABLE"
            continue
        has_admission = "risk_admission" in raw
        has_proof = "historical_round_attribution" in raw
        if has_admission and has_proof:
            with_binding += 1
            row["evidence_type"] = CONFLICTING_EVIDENCE
            row["reason"] = "ROUND_BINDING_CONFLICT"
            continue
        if not (has_admission or has_proof):
            row["reason"] = "ROUND_BINDING_MISSING"
            continue
        with_binding += 1
        row["evidence_type"] = (
            RISK_ADMISSION_EVIDENCE if has_admission else HISTORICAL_PROOF_EVIDENCE
        )
        payload = order_round_binding(raw)
        if not isinstance(payload, Mapping):
            row["reason"] = "ROUND_BINDING_INVALID"
            continue
        terms = raw.get("terms")
        if not isinstance(terms, Mapping):
            row["reason"] = "ORDER_TERMS_UNAVAILABLE"
            continue
        row["terms_digest"] = _terms_digest(terms)
        order_strategy = order.get("strategy_version")
        if type(order_strategy) is not str or not order_strategy:
            row["reason"] = "STRATEGY_VERSION_UNKNOWN"
            continue

        lookup_key: str
        required_result: str | None
        if has_admission:
            try:
                admission = RoundQuotaAdmission.from_payload(dict(payload))
            except (RoundQuotaLedgerError, ValueError, TypeError, KeyError, ArithmeticError) as error:
                row["reason"] = _error_reason(error, "RISK_ADMISSION_INVALID")
                continue
            persisted = admission.persisted()
            if persisted != payload:
                row["reason"] = "RISK_ADMISSION_INVALID"
                continue
            row["admission"] = {key: persisted.get(key) for key in _ADMISSION_KEYS}
            row["round_key"] = admission.round_key
            if admission.account_id != account_id:
                row["reason"] = "RISK_ADMISSION_ACCOUNT_MISMATCH"
                continue
            if admission.trading_day != terms.get("target_date"):
                row["reason"] = "TRADING_DAY_MISMATCH"
                continue
            lookup_key, required_result = admission.round_key, None
            scope_reason = "TEAM_RUN_FOR_ROUND_NOT_IN_REPORT_SCOPE"
        else:
            try:
                proof = validate_round_proof(dict(payload))
            except Exception as error:
                row["reason"] = _error_reason(error, "ROUND_PROOF_INVALID")
                continue
            row["proof"] = {key: proof.get(key) for key in _PROOF_KEYS}
            row["round_key"] = proof["round_key"]
            if proof["account_id"] != account_id:
                row["reason"] = "PROOF_ACCOUNT_MISMATCH"
                continue
            if proof["order_id"] != order_id:
                row["reason"] = "PROOF_ORDER_MISMATCH"
                continue
            if proof["trading_day"] != terms.get("target_date"):
                row["reason"] = "TRADING_DAY_MISMATCH"
                continue
            if proof["terms_digest"] != row["terms_digest"]:
                row["reason"] = "PROOF_TERMS_DIGEST_MISMATCH"
                continue
            lookup_key, required_result = proof["round_key"], proof["result_id"]
            scope_reason = "TEAM_RUN_FOR_RESULT_NOT_IN_REPORT_SCOPE"

        if truncated:
            row["reason"] = "SOURCE_SCAN_TRUNCATED"
            continue

        matched = [
            run for run in report_runs
            if isinstance(run, Mapping) and run.get("task_id") == lookup_key
        ]
        if not matched:
            row["reason"] = scope_reason
            continue
        selected = matched
        if required_result is not None:
            selected = [run for run in matched if run.get("result_id") == required_result]
            if not selected:
                row["reason"] = (
                    "TEAM_RESULT_ID_UNKNOWN"
                    if any(run.get("result_id") in (None, "") for run in matched)
                    else "TEAM_RESULT_MISMATCH"
                )
                continue
        if len(selected) != 1:
            row["reason"] = "TEAM_ROUND_REFERENCE_AMBIGUOUS"
            continue
        run = selected[0]
        run_id = run.get("run_id")
        binding = run_bindings.get(run_id) if isinstance(run_id, str) else None
        if run.get("binding_status") != "EXACT_ACCOUNT_BOUND" or not isinstance(binding, Mapping):
            # A PROFILE_ONLY legacy run never proves which account adopted it.
            row["reason"] = "TEAM_RUN_ACCOUNT_UNVERIFIED"
            continue
        if binding.get("account_id") != account_id:
            row["reason"] = "TEAM_RUN_ACCOUNT_MISMATCH"
            continue
        if binding.get("task_id") != run.get("task_id"):
            row["reason"] = "TEAM_RUN_BINDING_MISMATCH"
            continue
        run_strategy = run.get("strategy_version")
        if type(run_strategy) is not str or not run_strategy:
            row["reason"] = "STRATEGY_VERSION_UNKNOWN"
            continue
        if run_strategy != order_strategy:
            row["reason"] = "STRATEGY_VERSION_MISMATCH"
            continue
        if binding.get("strategy_version") != run_strategy:
            row["reason"] = "TEAM_RUN_BINDING_MISMATCH"
            continue

        row["status"] = QUALIFIED_STATUS
        row["reason"] = None
        row["run"] = {key: run.get(key) for key in _RUN_KEYS}
        row["binding"] = {key: binding.get(key) for key in _BINDING_KEYS if key in binding}

    coverage = _coverage(
        rows,
        orders=orders,
        with_binding=with_binding,
        runs=report_runs,
        ledger_scan_truncated=ledger_scan_truncated,
        report_scan_truncated=report_scan_truncated,
    )
    return _dto(rows, coverage)


__all__ = [
    "QUALIFIED_STATUS",
    "SCHEMA_ID",
    "SOURCE_ONLY_BOUNDARY",
    "UNKNOWN_STATUS",
    "collect_order_source_references",
    "unavailable_references",
]
