from __future__ import annotations

import hashlib
from copy import deepcopy

from aq_next.persistence.ledger import canonical
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.research.strategy_summary import StrategySummaryService

ACCOUNT = "account-attribution-a"
OTHER_ACCOUNT = "account-attribution-b"
STRATEGY = "STRATV-ATTRIBUTION"
STRATEGY_OTHER = "STRATV-ATTRIBUTION-OTHER"
PRESET_DIGEST = "a" * 64
START = "2026-10-01"
END = "2026-10-02"
ACCEPTED_AT = f"{START}T09:40:00+08:00"


def test_unavailable_ledger_source_keeps_reference_coverage_and_counts_unknown(tmp_path):
    root = tmp_path / "profile"
    with ProfileLease.acquire(root) as lease:
        summary = StrategySummaryService(
            root, lease, account_id=ACCOUNT, ledger=None, strategy_store=None, report_owner=None,
        ).generate(START, END)
    references = summary["order_source_references"]
    assert references["status"] == "UNAVAILABLE"
    assert references["coverage"]["status"] == "UNKNOWN"
    assert references["coverage"]["orders_in_range"] is None
    assert references["coverage"]["qualified_references"] is None
    assert references["coverage"]["unknown_orders"] is None
    assert summary["metrics"]["orders"]["accepted_count"] is None


def test_explainer_receives_bounded_source_facts_through_its_existing_contract(tmp_path):
    from aq_next.research.strategy_summary_explainer import _validated_input

    root = tmp_path / "profile"
    captured = []
    with ProfileLease.acquire(root) as lease:
        orders = dict([_order("O-bound", _terms())])
        orders["O-bound"]["risk_admission"] = _admission()
        service = _service(root, lease, orders, runs=[_run()], bindings={"run-1": _binding()})
        service.model_explainer = lambda facts: captured.append(deepcopy(facts)) or "Review source facts only."
        summary = service.generate(START, END)
    assert len(captured) == 1
    _request_id, facts = _validated_input(captured[0])
    references = facts["research_deviation"]["order_source_references"]
    assert references["rows"][0]["order_id"] == "O-bound"
    assert references["rows"][0]["status"] == "SOURCE_REFERENCE_QUALIFIED"
    assert references["projection_truncated"] is False
    assert references["causal_attribution"] == "NOT_PROVEN"
    assert summary["advice"]["strategy_or_risk_changes_applied"] is False


class _Ledger:
    def __init__(self, lease, account_id, orders):
        self._profile_lease = lease
        self.account_id = account_id
        self._orders = orders

    def snapshot(self):
        return {"account_id": self.account_id, "version": 9, "orders": deepcopy(self._orders)}


class _StrategyStore:
    def __init__(self, lease, account_id):
        self._profile_lease = lease
        self.account_id = account_id

    def list_executable_presets(self, *, expected_account_id):
        if expected_account_id != self.account_id:
            return []
        return [{
            "account_id": self.account_id,
            "preset_id": "PRESET-1",
            "preset_version": 1,
            "preset_digest": PRESET_DIGEST,
            "title": "Attribution baseline",
            "created_at": f"{START}T08:00:00+08:00",
            "preset": {"strategy_version": STRATEGY},
        }]

    def snapshot(self, *, model_ready):
        return {
            "strategy": {
                "current": {"version_id": STRATEGY, "title": "Current", "content": "Current"},
                "versions": [{
                    "version_id": STRATEGY,
                    "title": "Attribution baseline",
                    "content": "Attribution baseline content",
                    "content_hash": "b" * 64,
                    "state": "APPROVED",
                }],
            },
        }


class _ReportOwner:
    def __init__(self, lease, account_id, runs, bindings):
        self._profile_lease = lease
        self.account_id = account_id
        self._runs = runs
        self._bindings = bindings

    def list_runs(self):
        return deepcopy(self._runs)

    def get_binding(self, run_id):
        binding = self._bindings.get(run_id)
        return None if binding is None else deepcopy(binding)


def _run(
    run_id="run-1", task_id="task-1", result_id="result-1",
    strategy=STRATEGY, completed_at=f"{START}T09:32:00+08:00",
):
    return {
        "run_id": run_id,
        "task_id": task_id,
        "result_id": result_id,
        "snapshot_hash": "9" * 64,
        "strategy_version": strategy,
        "status": "COMPLETED",
        "created_at": f"{START}T09:30:00+08:00",
        "completed_at": completed_at,
        "intent_actions": (
            {"instrument_id": "CN.SH.600000", "action": "BUY"},
        ),
    }


def _binding(run_id="run-1", task_id="task-1", account_id=ACCOUNT, strategy=STRATEGY):
    return {
        "run_id": run_id,
        "task_id": task_id,
        "account_id": account_id,
        "strategy_version": strategy,
        "preset_id": "PRESET-1",
        "preset_version": "1",
        "preset_digest": PRESET_DIGEST,
        "binding_hash": "c" * 64,
    }


def _terms(strategy=STRATEGY, target_date=START, instrument_id="CN.SH.600000"):
    return {
        "instrument_id": instrument_id,
        "side": "BUY",
        "quantity": 100,
        "target_date": target_date,
        "strategy_id": strategy,
        "limit_price": "10.00",
    }


def _order(order_id, terms, **round_fields):
    order = {
        "terms": deepcopy(terms),
        "accepted_at": ACCEPTED_AT,
        "state": "ACCEPTED",
        "fill_progress": {"fills": []},
    }
    order.update(round_fields)
    return order_id, order


def _admission(
    account_id=ACCOUNT, round_key="task-1", trading_day=START,
    ledger_version=7, risk_policy_version=1, input_digest=None,
):
    return {
        "account_id": account_id,
        "ledger_version": ledger_version,
        "round_key": round_key,
        "trading_day": trading_day,
        "risk_policy_version": risk_policy_version,
        "caps": {},
        "input_digest": input_digest or "1" * 64,
    }


def _proof(terms, *, account_id=ACCOUNT, order_id, round_key="task-1",
           result_id="result-1", trading_day=START, proof_digest=None):
    instrument = terms["instrument_id"]
    command_key = "intent-" + hashlib.sha256(
        (round_key + ":" + instrument).encode("utf-8")
    ).hexdigest()
    descriptor = {
        "schema": "AQN-ROUND-SOURCE-PROOF/1",
        "evidence_level": "SOURCE_ONLY",
        "account_id": account_id,
        "session_id": "session-1",
        "profile_binding": "a" * 64,
        "order_id": order_id,
        "round_key": round_key,
        "trading_day": trading_day,
        "result_id": result_id,
        "intent_digest": "b" * 64,
        "accept_command_key": command_key,
        "accept_version": 3,
        "receipt_digest": "c" * 64,
        "terms_digest": hashlib.sha256(canonical(terms).encode("utf-8")).hexdigest(),
        "scheduler": {"owner": "Scheduler", "seq": 1, "digest": "d" * 64},
        "coordinator": {"owner": "Coordinator", "seq": 2, "digest": "e" * 64},
        "ledger": {"owner": "Ledger", "seq": 3, "digest": "f" * 64},
        "research": {
            "owner": "Session", "key": "research:" + result_id, "seq": 1,
            "binding_hash": "1" * 64, "body_digest": "2" * 64,
        },
        "prepared": {
            "owner": "Session", "key": f"acceptance-prepared:{result_id}:{instrument}",
            "seq": 2, "binding_hash": "3" * 64, "body_digest": "4" * 64,
        },
        "accepted": {
            "owner": "Session", "key": f"acceptance:{result_id}:{instrument}",
            "seq": 3, "binding_hash": "5" * 64, "body_digest": "6" * 64,
        },
        "confirmation": None,
        "historical_risk_approved": False,
    }
    digest = proof_digest or hashlib.sha256(
        canonical(descriptor).encode("utf-8")
    ).hexdigest()
    return dict(descriptor, proof_digest=digest)


def _service(root, lease, orders, runs=(), bindings=None, *, account_id=ACCOUNT, max_records=5000):
    return StrategySummaryService(
        root,
        lease,
        account_id=account_id,
        ledger=_Ledger(lease, account_id, orders),
        strategy_store=_StrategyStore(lease, account_id),
        report_owner=_ReportOwner(lease, account_id, list(runs), dict(bindings or {})),
        max_records=max_records,
    )


def _row(summary, order_id):
    rows = summary["order_source_references"]["rows"]
    matched = [row for row in rows if row["order_id"] == order_id]
    assert len(matched) == 1, matched
    return matched[0]


def test_qualified_round_admission_reference_replaces_the_blanket_link_claim(tmp_path):
    root = tmp_path / "profile"
    with ProfileLease.acquire(root) as lease:
        orders = dict([
            _order("O-bound", _terms()),
            _order("O-legacy", _terms()),
        ])
        orders["O-bound"]["risk_admission"] = _admission()
        service = _service(
            root, lease, orders,
            runs=[_run()],
            bindings={"run-1": _binding()},
        )
        summary = service.generate(START, END)

        row = _row(summary, "O-bound")
        assert row["status"] == "SOURCE_REFERENCE_QUALIFIED"
        assert row["reason"] is None
        assert row["evidence_type"] == "RISK_ADMISSION_ROUND_KEY"
        assert row["round_key"] == "task-1"
        assert row["admission"]["input_digest"] == "1" * 64
        assert row["run"]["run_id"] == "run-1"
        assert row["run"]["task_id"] == "task-1"
        assert row["run"]["result_id"] == "result-1"
        assert row["run"]["snapshot_hash"] == "9" * 64
        assert row["binding"]["account_id"] == ACCOUNT
        assert row["binding"]["binding_hash"] == "c" * 64

        legacy = _row(summary, "O-legacy")
        assert legacy["status"] == "UNKNOWN"
        assert legacy["reason"] == "ROUND_BINDING_MISSING"
        assert legacy["run"] is None

        coverage = summary["order_source_references"]["coverage"]
        assert coverage == {
            "orders_in_range": 2,
            "orders_with_round_binding": 1,
            "qualified_references": 1,
            "unknown_orders": 1,
            "runs_considered": 1,
            "ledger_scan_truncated": False,
            "report_scan_truncated": False,
            "status": "COMPLETE",
        }
        assert summary["order_source_references"]["status"] == "QUALIFIED_SOURCE_REFERENCES"

        reasons = [row.get("reason") for row in summary["missing"]]
        assert "RUN_TO_ORDER_LINK_NOT_PERSISTED" not in reasons
        assert {
            "source": "StrategySourceAttribution",
            "reason": "ROUND_BINDING_MISSING",
            "record_id": "O-legacy",
        } in summary["missing"]

        deviation = summary["research_deviation"]
        assert deviation["causal_attribution"] == "NOT_PROVEN"
        assert "no durable run-to-order reference is stored" not in (deviation["note"] or "")
        group, = summary["strategy_groups"]
        assert group["research_deviation"]["reason"] == "SOURCE_REFERENCE_ONLY_NOT_CAUSAL"
        assert group["research_deviation"]["causal_attribution"] == "NOT_PROVEN"

        attribution_sources = [
            source for source in summary["sources"]
            if source["owner"] == "StrategySourceAttribution"
        ]
        assert len(attribution_sources) == 1
        assert attribution_sources[0]["status"] == "AVAILABLE"
        assert attribution_sources[0]["scope"] == "ACCOUNT"
        assert len(attribution_sources[0]["head_sha256"]) == 64

        assert service.generate(START, END) == summary


def test_admission_reference_rejects_wrong_account_and_wrong_strategy(tmp_path):
    root = tmp_path / "profile"
    with ProfileLease.acquire(root) as lease:
        orders = dict([
            _order("O-account", _terms()),
            _order("O-strategy", _terms(strategy=STRATEGY_OTHER)),
        ])
        orders["O-account"]["risk_admission"] = _admission(account_id=OTHER_ACCOUNT)
        orders["O-strategy"]["risk_admission"] = _admission()
        service = _service(
            root, lease, orders,
            runs=[_run()],
            bindings={"run-1": _binding()},
        )
        summary = service.generate(START, END)

        account_row = _row(summary, "O-account")
        assert account_row["status"] == "UNKNOWN"
        assert account_row["reason"] == "RISK_ADMISSION_ACCOUNT_MISMATCH"
        assert account_row["run"] is None

        strategy_row = _row(summary, "O-strategy")
        assert strategy_row["status"] == "UNKNOWN"
        assert strategy_row["reason"] == "STRATEGY_VERSION_MISMATCH"
        assert strategy_row["run"] is None


def test_profile_only_or_foreign_binding_runs_never_prove_an_account(tmp_path):
    root = tmp_path / "profile"
    with ProfileLease.acquire(root) as lease:
        orders = dict([_order("O-bound", _terms())])
        orders["O-bound"]["risk_admission"] = _admission()

        profile_only = _service(root, lease, orders, runs=[_run()], bindings={})
        summary = profile_only.generate(START, END)
        row = _row(summary, "O-bound")
        assert row["status"] == "UNKNOWN"
        assert row["reason"] == "TEAM_RUN_ACCOUNT_UNVERIFIED"
        assert row["binding"] is None

        foreign = _service(
            root, lease, orders,
            runs=[_run()],
            bindings={"run-1": _binding(account_id=OTHER_ACCOUNT)},
        )
        summary = foreign.generate(START, END)
        row = _row(summary, "O-bound")
        assert row["status"] == "UNKNOWN"
        assert row["reason"] == "TEAM_RUN_FOR_ROUND_NOT_IN_REPORT_SCOPE"
        assert row["run"] is None
        assert any(
            item.get("reason") == "RUN_BINDING_ACCOUNT_MISMATCH"
            for item in summary["missing"]
        )


def test_historical_source_proof_reference_never_upgrades_risk_or_causality(tmp_path):
    root = tmp_path / "profile"
    with ProfileLease.acquire(root) as lease:
        terms = _terms()
        orders = dict([_order("O-proof", terms)])
        orders["O-proof"]["historical_round_attribution"] = _proof(
            terms, order_id="O-proof",
        )
        service = _service(
            root, lease, orders,
            runs=[_run()],
            bindings={"run-1": _binding()},
        )
        summary = service.generate(START, END)

        row = _row(summary, "O-proof")
        assert row["status"] == "SOURCE_REFERENCE_QUALIFIED"
        assert row["evidence_type"] == "HISTORICAL_SOURCE_ONLY_PROOF"
        assert row["proof"]["evidence_level"] == "SOURCE_ONLY"
        assert row["proof"]["historical_risk_approved"] is False
        assert row["run"]["result_id"] == "result-1"
        assert row["admission"] is None

        references = summary["order_source_references"]
        assert references["historical_risk_upgraded"] is False
        assert "SOURCE_REFERENCE_ONLY" in references["boundary"]
        assert references["causal_attribution"] == "NOT_PROVEN"
        assert summary["research_deviation"]["causal_attribution"] == "NOT_PROVEN"
        assert summary["authority"] == "READ_ONLY_FINANCIAL_STRATEGY_AND_RISK"
        assert summary["advice"]["authority"] == "ADVISORY_ONLY"
        group, = summary["strategy_groups"]
        assert group["research_deviation"]["causal_attribution"] == "NOT_PROVEN"


def test_result_mismatch_ambiguous_tasks_and_out_of_scope_runs_stay_unknown(tmp_path):
    root = tmp_path / "profile"
    with ProfileLease.acquire(root) as lease:
        mismatch_terms = _terms()
        mismatch_orders = dict([_order("O-proof", mismatch_terms)])
        mismatch_orders["O-proof"]["historical_round_attribution"] = _proof(
            mismatch_terms, order_id="O-proof", result_id="result-other",
        )
        mismatch = _service(
            root, lease, mismatch_orders,
            runs=[_run()],
            bindings={"run-1": _binding()},
        )
        summary = mismatch.generate(START, END)
        row = _row(summary, "O-proof")
        assert row["status"] == "UNKNOWN"
        assert row["reason"] == "TEAM_RESULT_MISMATCH"
        assert row["run"] is None

        ambiguous_orders = dict([_order("O-bound", _terms())])
        ambiguous_orders["O-bound"]["risk_admission"] = _admission()
        ambiguous = _service(
            root, lease, ambiguous_orders,
            runs=[_run(), _run(run_id="run-2")],
            bindings={"run-1": _binding(), "run-2": _binding(run_id="run-2")},
        )
        summary = ambiguous.generate(START, END)
        row = _row(summary, "O-bound")
        assert row["status"] == "UNKNOWN"
        assert row["reason"] == "TEAM_ROUND_REFERENCE_AMBIGUOUS"
        assert row["run"] is None

        outside_orders = dict([_order("O-bound", _terms())])
        outside_orders["O-bound"]["risk_admission"] = _admission()
        outside = _service(
            root, lease, outside_orders,
            runs=[_run(completed_at="2026-09-30T09:32:00+08:00")],
            bindings={"run-1": _binding()},
        )
        summary = outside.generate(START, END)
        row = _row(summary, "O-bound")
        assert row["status"] == "UNKNOWN"
        assert row["reason"] == "TEAM_RUN_FOR_ROUND_NOT_IN_REPORT_SCOPE"
        assert row["run"] is None


def test_invalid_proof_missing_strategy_and_truncated_scan_stay_explicitly_unknown(tmp_path):
    root = tmp_path / "profile"
    with ProfileLease.acquire(root) as lease:
        forged_terms = _terms()
        orders = dict([
            _order("O-forged", forged_terms),
            _order("O-no-strategy", _terms(strategy=None)),
        ])
        orders["O-forged"]["historical_round_attribution"] = _proof(
            forged_terms, order_id="O-forged", proof_digest="0" * 64,
        )
        orders["O-no-strategy"]["risk_admission"] = _admission()
        service = _service(root, lease, orders, runs=[], bindings={})
        summary = service.generate(START, END)

        forged = _row(summary, "O-forged")
        assert forged["status"] == "UNKNOWN"
        assert forged["reason"] == "ROUND_PROOF_INVALID"
        no_strategy = _row(summary, "O-no-strategy")
        assert no_strategy["status"] == "UNKNOWN"
        assert no_strategy["reason"] == "STRATEGY_VERSION_UNKNOWN"
        assert summary["order_source_references"]["coverage"]["qualified_references"] == 0

        truncated_orders = dict([_order("O-bound", _terms())])
        truncated_orders["O-bound"]["risk_admission"] = _admission()
        truncated = _service(
            root, lease, truncated_orders,
            runs=[_run(), _run(run_id="run-2", task_id="task-2")],
            bindings={"run-1": _binding()},
            max_records=1,
        )
        summary = truncated.generate(START, END)
        row = _row(summary, "O-bound")
        assert row["status"] == "UNKNOWN"
        assert row["reason"] == "SOURCE_SCAN_TRUNCATED"
        assert summary["order_source_references"]["coverage"]["report_scan_truncated"] is True
        assert summary["order_source_references"]["coverage"]["status"] == "TRUNCATED"
        assert any(
            item.get("reason") == "REPORT_SCAN_TRUNCATED" for item in summary["missing"]
        )


def test_legacy_orders_without_round_binding_keep_the_old_blanket_unknown(tmp_path):
    root = tmp_path / "profile"
    with ProfileLease.acquire(root) as lease:
        orders = dict([
            _order("O-one", _terms()),
            _order("O-two", _terms()),
        ])
        service = _service(
            root, lease, orders,
            runs=[_run()],
            bindings={"run-1": _binding()},
        )
        summary = service.generate(START, END)

        references = summary["order_source_references"]
        assert references["status"] == "NO_QUALIFIED_SOURCE_REFERENCES"
        assert all(row["status"] == "UNKNOWN" for row in references["rows"])
        assert all(row["reason"] == "ROUND_BINDING_MISSING" for row in references["rows"])
        assert {
            "source": "ResearchReportOwner",
            "reason": "RUN_TO_ORDER_LINK_NOT_PERSISTED",
        } in summary["missing"]
        assert summary["research_deviation"]["note"] is not None
        assert "no durable run-to-order reference is stored" in summary["research_deviation"]["note"]
        group, = summary["strategy_groups"]
        assert group["research_deviation"]["reason"] == "NO_DURABLE_RUN_TO_ORDER_REFERENCE"


def test_new_source_facts_archive_beside_the_older_summary_without_rewriting_it(tmp_path):
    root = tmp_path / "profile"
    with ProfileLease.acquire(root) as lease:
        legacy_orders = dict([_order("O-legacy", _terms())])
        older = _service(
            root, lease, legacy_orders,
            runs=[_run()],
            bindings={"run-1": _binding()},
        ).generate(START, END)
        assert older["order_source_references"]["coverage"]["qualified_references"] == 0

        bound_orders = dict([_order("O-bound", _terms())])
        bound_orders["O-bound"]["risk_admission"] = _admission()
        newer_service = _service(
            root, lease, bound_orders,
            runs=[_run()],
            bindings={"run-1": _binding()},
        )
        newer = newer_service.generate(START, END)

        assert newer["summary_id"] != older["summary_id"]
        assert newer["source_digest"] != older["source_digest"]
        assert newer["order_source_references"]["coverage"]["qualified_references"] == 1
        assert newer_service.get(older["summary_id"]) == older
        stored_older = newer_service.get(older["summary_id"])
        assert stored_older["order_source_references"]["coverage"]["qualified_references"] == 0
        assert newer_service.generate(START, END) == newer
