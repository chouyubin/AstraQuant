from __future__ import annotations

import hashlib
import json
import threading

import pytest

from aq_next.strategy_optimization import (
    MAX_OPTIMIZATIONS,
    StrategyOptimizationError,
    StrategyOptimizationService,
)
from aq_next.paper_presets import PaperPresetError, PaperPresetService
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.strategy_workspace import StrategyWorkspaceStore
from aq_next.workbench import Workbench


def _sha(value: object) -> str:
    payload = json.dumps(value, sort_keys=True, separators=(",", ":"))
    return "sha256:" + hashlib.sha256(payload.encode()).hexdigest()


class MemoryWorkspace:
    def __init__(self):
        self._messages = []
        self._by_request_id = {}

    def read_saved_strategy_version(self, version):
        # No saved workspace version exists in this harness, so the optimizer
        # binds to the active paper configuration instead.  Returning None is
        # the documented "not a saved version" answer; omitting the reader
        # entirely would fail the batch with
        # OPTIMIZATION_STRATEGY_WORKSPACE_UNAVAILABLE.
        return None

    def messages(self, *, session_id="default", channel=None):
        return [
            item for item in self._messages
            if item["session_id"] == session_id
            and (channel is None or item["channel"] == channel)
        ][-160:]

    def append_message(self, **request):
        prior = self._by_request_id.get(request["request_id"])
        if prior is not None:
            return prior
        row = {
            "session_id": request["session_id"],
            "channel": request["channel"],
            "evidence": request["evidence"],
        }
        self._messages.append(row)
        self._by_request_id[request["request_id"]] = row
        return row


class MemoryPresets:
    def __init__(self, symbols=()):
        self.configurations = {}
        self.records_by_digest = {}
        self.activate_calls = 0

    def inspect_current_strategy_version(self):
        # The optimizer binds every batch to the live strategy identity before
        # it writes anything, so a preset owner without this reader makes every
        # batch fail closed with OPTIMIZATION_STRATEGY_VERSION_UNAVAILABLE.
        return {
            "account_id": "PAPER-ACCOUNT-1",
            "strategy_version": "controlled-v1",
            "configuration_digest": "sha256:" + "d" * 64,
        }

    def create(self, request):
        command = request["command_key"]
        parent_digest = request.get("parent_preset_digest")
        if parent_digest:
            config = dict(self.records_by_digest[parent_digest]["typed_configuration"])
        else:
            config = {
                "exclude_symbols": [],
                "research_universe_max": 16,
                "max_position_lots": 1,
                "max_cash_fraction": "0.30",
                "research_interval_minutes": 15,
                "market_observation_interval_seconds": 60,
            }
        config.update(request.get("changes", {}))
        config["strategy_version"] = "controlled-v1"
        key = _sha({"command": command, "config": config})
        existing = self.records_by_digest.get(key)
        if existing is not None:
            return existing
        version = len(self.records_by_digest) + 1
        record = {
            "preset_id": "PRESET-OPT",
            "preset_version": version,
            "preset_digest": key,
            "configuration_digest": _sha(config),
            "typed_configuration": config,
            "field_diff": {name: {"after": value} for name, value in request.get("changes", {}).items()},
            "parent_preset_digest": parent_digest,
        }
        self.records_by_digest[key] = record
        return record

    def create_optimization_candidate(self, request):
        assert set(request["changes"]) <= {
            "max_position_lots", "max_cash_fraction", "exclude_symbols",
            "research_universe_max", "research_interval_minutes",
            "market_observation_interval_seconds",
        }
        return self.create(request)

    def activate(self, *_args, **_kwargs):
        self.activate_calls += 1
        raise AssertionError("optimization must not activate a candidate")


def _interval(interval_id, kind, start, end, symbols=None):
    return {
        "interval_id": interval_id,
        "kind": kind,
        "symbols": symbols or ["000001.SZ", "600000.SH"],
        "start_date": start,
        "end_date": end,
        "initial_cash": "100000.00",
        "clock_speed": 600,
        "data_binding_id": "EFINANCE",
    }


def _request(*, command_key="batch-1", goal_value="5", symbols=None):
    return {
        "command_key": command_key,
        "title": "受控优化批次",
        "user_confirmed": True,
        "goal": {
            "description": "在样本外达到目标收益",
            "criteria": [{
                "scope": "OUT_OF_SAMPLE",
                "metric": "return_pct",
                "operator": ">=",
                "value": goal_value,
            }],
        },
        "intervals": [
            _interval("is-1", "IN_SAMPLE", "2024-01-02", "2024-01-03", symbols),
            _interval("oos-1", "OUT_OF_SAMPLE", "2024-01-04", "2024-01-05", symbols),
        ],
    }


def test_paper_feedback_request_does_not_require_historical_intervals():
    from aq_next.strategy_optimization import _normalize_create_request

    command, request = _normalize_create_request({
        "command_key": "paper-feedback-1", "title": "实际模拟复盘候选",
        "user_confirmed": True, "mode": "PAPER_FEEDBACK",
        "evidence": {"review_id": "AR-" + "a" * 24,
                     "summary_id": "STRATSUM-" + "b" * 24, "run_id": "run-paper-1"},
    })
    assert command == "paper-feedback-1"
    assert request["mode"] == "PAPER_FEEDBACK"
    assert request["intervals"] == [] and request["goal"] is None


def test_paper_feedback_goal_accepts_only_a_bounded_saved_home_reference():
    from aq_next.strategy_optimization import _normalize_create_request

    reference = {
        "schema": "AQN-HOME-STRATEGY-FEEDBACK-REFERENCE/1",
        "account_id": "PAPER-ACCOUNT-1",
        "request_id": "HOME-" + "a" * 64,
    }
    request = {
        "command_key": "paper-feedback-with-goal", "title": "下轮研究范围调整",
        "user_confirmed": True, "mode": "PAPER_FEEDBACK",
        "evidence": {"review_id": "AR-1", "summary_id": "STRATSUM-1", "run_id": "run-1"},
        "goal_reference": reference,
    }
    _command, normalized = _normalize_create_request(request)
    assert normalized["goal_reference"] == reference
    assert "user_goal" not in normalized
    for invalid in (
        {**reference, "account_id": ""},
        {**reference, "request_id": "HOME-not-a-command"},
        {**reference, "untrusted_text": "browser supplied goal"},
    ):
        with pytest.raises(StrategyOptimizationError, match="PAPER_FEEDBACK_GOAL_REFERENCE_INVALID"):
            _normalize_create_request({**request, "goal_reference": invalid})
    with pytest.raises(StrategyOptimizationError, match="OPTIMIZATION_CREATE_REQUEST_INVALID"):
        _normalize_create_request({**request, "user_goal": "browser supplied goal"})


def test_feedback_model_can_report_an_unsupported_goal_without_creating_changes():
    result = StrategyOptimizationService._parse_feedback_proposal_response(json.dumps({
        "changes": {}, "unsupported": ["该目标需要修改账户风险上限，当前不支持。"],
    }))
    assert result == ({}, ["该目标需要修改账户风险上限，当前不支持。"])
    with pytest.raises(StrategyOptimizationError, match="PAPER_FEEDBACK_GOAL_UNSUPPORTED"):
        StrategyOptimizationService._parse_feedback_proposal(json.dumps({
            "changes": {}, "unsupported": ["该目标需要修改账户风险上限，当前不支持。"],
        }))


@pytest.mark.parametrize("changes", [
    {"max_position_lots": 6}, {"max_cash_fraction": "0.21"},
    {"minimum_listing_calendar_months": 1}, {"research_universe_max": True},
    {"strategy_version": "model-selected"}, {"arbitrary_code": "execute"},
])
def test_feedback_proposal_cannot_change_approved_risk_or_invent_typed_fields(changes):
    with pytest.raises((StrategyOptimizationError, ValueError)):
        StrategyOptimizationService._parse_feedback_proposal(json.dumps({
            "changes": changes, "unsupported": [],
        }))


def test_paper_feedback_refuses_unverified_input_before_model_or_candidate():
    workspace, presets, runs = MemoryWorkspace(), MemoryPresets(), ControlledRuns()
    service = _service(workspace, presets, runs, lambda *_: pytest.fail("no model without original owners"))
    with pytest.raises(StrategyOptimizationError, match="PAPER_FEEDBACK_PRESET_OWNER_REQUIRED"):
        service.create_batch({
            "command_key": "no-feedback", "title": "缺证据", "user_confirmed": True,
            "mode": "PAPER_FEEDBACK",
            "evidence": {"review_id": "AR-missing", "summary_id": "STRATSUM-missing", "run_id": "missing"},
        })
    assert workspace._messages == [] and presets.records_by_digest == {} and runs.requests == []


class ControlledRuns:
    def __init__(
        self, *, return_for_symbol_count=None, running_first=False,
        fail_status=None, data_gap=None,
    ):
        self.requests = []
        self.id_to_request = {}
        self.statuses = {}
        self.return_for_symbol_count = return_for_symbol_count or {}
        self.running_first = running_first
        self.fail_status = fail_status
        self.data_gap = data_gap or []

    def submit(self, request):
        self.requests.append(dict(request))
        backtest_id = "BT-" + str(len(self.requests))
        self.id_to_request[backtest_id] = dict(request)
        self.statuses[backtest_id] = "RUNNING" if self.running_first and len(self.requests) == 1 else "COMPLETED"
        return {"backtest_id": backtest_id, "request_key": request["request_key"], "deduplicated": False}

    def submission_status(self, _submission_id):
        return {"status": "SUBMISSION_UNKNOWN"}

    def status(self, backtest_id):
        if self.fail_status:
            return {"backtest_id": backtest_id, "status": self.fail_status, "failure_code": "BACKTEST_RUN_FAILED"}
        return {"backtest_id": backtest_id, "status": self.statuses[backtest_id]}

    def report(self, backtest_id):
        request = self.id_to_request[backtest_id]
        symbol_count = len(request["symbols"])
        return_pct = self.return_for_symbol_count.get(symbol_count, "1.00")
        cash = request["initial_cash"]
        # Deliberately unqualified: a finished replay host is not finished team
        # research, and the optimizer must refuse this report on its own.  Suites
        # that need a qualified candidate use CompleteTeamSelectionRuns in
        # test_strategy_optimization_selection.py instead of weakening this one.
        coverage = {"requested_days": 2}
        strategy_config = request.get("strategy_config")
        if strategy_config:
            coverage["strategy_configuration"] = {
                "candidate": strategy_config,
                "strategy_config_digest": _sha(strategy_config),
                "effective_parameters": strategy_config.get("parameters", {}),
                "application": {"candidate_only": True},
            }
        return {
            "backtest_id": backtest_id,
            "request_key": request["request_key"],
            "status": "COMPLETED",
            "evidence_label": "CONTROLLED/REPLAY",
            "period": {"start_date": request["start_date"], "end_date": request["end_date"]},
            "initial_cash": cash,
            "provider_id": request["data_binding_id"],
            "return_pct": return_pct,
            "daily_equity": [{"equity": cash}, {"equity": cash}],
            "fills": [{
                "order_id": "ORD-1", "state": "FILLED", "side": "BUY",
                "fill_quantity": 100, "fees": {"total": "1.00"},
            }],
            "fees": {"total": "1.00"},
            "data_gap": list(self.data_gap),
            "coverage": coverage,
        }


def _service(workspace, presets, runs, proposal, *, background=False):
    return StrategyOptimizationService(
        workspace=workspace,
        account_id="PAPER-ACCOUNT-1",
        preset_service=presets,
        submit_backtest=runs.submit,
        submission_status=runs.submission_status,
        backtest_status=runs.status,
        backtest_report=runs.report,
        propose_changes=proposal,
        background=background,
        poll_interval_seconds=0.01,
        sleeper=lambda _seconds: None,
    )


def test_batch_directory_pages_old_archive_records_without_mutation(tmp_path):
    from contextlib import closing

    from aq_next.strategy_optimization import EVENT_SCHEMA, _event_digest

    account_id = "PAPER-ACCOUNT-1"
    model_calls = []
    with ProfileLease.acquire(tmp_path) as lease:
        workspace = StrategyWorkspaceStore(tmp_path, profile_lease=lease)

        def append_event(batch_id, event_type, data, event_key="created"):
            body = {
                "schema": EVENT_SCHEMA,
                "batch_id": batch_id,
                "event_key": event_key,
                "event_type": event_type,
                "data": data,
            }
            event = {**body, "event_digest": _event_digest(body)}
            workspace.append_message(
                session_id="strategy-optimization:" + batch_id,
                channel="optimization",
                sender_type="AGENT",
                sender_id="test",
                sender_name="test",
                content=event_type,
                evidence={"strategy_optimization": event},
                request_id="directory-test:" + batch_id + ":" + event_key,
            )

        batch_ids = [f"OPT-{index:024x}" for index in range(170)]
        for index, batch_id in enumerate(batch_ids):
            append_event(batch_id, "BATCH_CREATED", {
                "account_id": account_id,
                "request": {"title": f"historical batch {index}"},
                "request_digest": "sha256:" + "a" * 64,
            })
        append_event("OPT-" + "e" * 24, "BATCH_CREATED", {
            "account_id": "ANOTHER-ACCOUNT",
            "request": {"title": "must stay private"},
            "request_digest": "sha256:" + "b" * 64,
        })
        workspace.append_message(
            session_id="strategy-optimization:OPT-" + "f" * 24,
            channel="optimization",
            sender_type="AGENT",
            sender_id="test",
            sender_name="test",
            content="future event",
            evidence={"strategy_optimization": {"schema": "future-version"}},
            request_id="directory-test:future-event",
        )

        def unused(*args, **kwargs):
            model_calls.append((args, kwargs))
            raise AssertionError("directory listing must not call model or backtest callbacks")

        service = StrategyOptimizationService(
            workspace=workspace,
            account_id=account_id,
            preset_service=MemoryPresets(),
            submit_backtest=unused,
            submission_status=unused,
            backtest_status=unused,
            backtest_report=unused,
            propose_changes=unused,
            background=False,
        )
        with closing(workspace._connect(read_only=True)) as db:
            initial_count = db.execute("SELECT COUNT(*) FROM strategy_messages").fetchone()[0]

        found = []
        warnings = []
        cursor = None
        pages = 0
        while True:
            page = service.list_batches_page({"cursor": cursor, "limit": 31})
            pages += 1
            assert page["schema"] == "AQN-STRATEGY-OPTIMIZATION-DIRECTORY/1"
            assert page["account_id"] == account_id
            found.extend(item["batch_id"] for item in page["items"])
            warnings.extend(page["warnings"])
            if page["next_cursor"] is None:
                assert page["has_more"] is False
                break
            assert page["has_more"] is True
            cursor = page["next_cursor"]
        assert pages >= 5
        assert found == list(reversed(batch_ids))
        assert len(found) == len(set(found))
        assert "must stay private" not in repr(page)
        assert any("EVENT_UNVERIFIED" in warning for warning in warnings)
        assert model_calls == []

        other_account_service = StrategyOptimizationService(
            workspace=workspace,
            account_id="PAPER-ACCOUNT-2",
            preset_service=MemoryPresets(),
            submit_backtest=unused,
            submission_status=unused,
            backtest_status=unused,
            backtest_report=unused,
            propose_changes=unused,
            background=False,
        )
        with pytest.raises(StrategyOptimizationError, match="OPTIMIZATION_DIRECTORY_CURSOR_ACCOUNT_MISMATCH"):
            other_account_service.list_batches_page({"cursor": cursor, "limit": 31})

        # A new store facade over the same profile lease can page the same
        # archive, and repeating reads does not append events or touch callbacks.
        reopened = StrategyWorkspaceStore(tmp_path, profile_lease=lease)
        reopened_service = StrategyOptimizationService(
            workspace=reopened,
            account_id=account_id,
            preset_service=MemoryPresets(),
            submit_backtest=unused,
            submission_status=unused,
            backtest_status=unused,
            backtest_report=unused,
            propose_changes=unused,
            background=False,
        )
        first_page = reopened_service.list_batches_page({"cursor": None, "limit": 20})
        assert first_page["items"][0]["batch_id"] == batch_ids[-1]
        reopened_service.list_batches_page({"cursor": None, "limit": 20})
        with closing(reopened._connect(read_only=True)) as db:
            assert db.execute("SELECT COUNT(*) FROM strategy_messages").fetchone()[0] == initial_count
        assert model_calls == []


def test_goal_hit_waits_for_user_selection_and_repeated_create_is_idempotent():
    workspace = MemoryWorkspace()
    presets = MemoryPresets()
    runs = ControlledRuns(return_for_symbol_count={2: "1.00", 1: "6.00"})
    proposals = []

    def propose(request_id, messages):
        proposals.append((request_id, messages))
        return '{"changes":{"research_universe_max":1}}'

    service = _service(workspace, presets, runs, propose)
    request = _request()
    result = service.create_batch(request)

    assert result["status"] == "WAITING_FOR_APPROVAL"
    assert result["optimizations_used"] == 1
    assert len(result["candidates"]) == 2
    baseline, candidate = result["candidates"]
    assert baseline["target_met"] is False
    assert candidate["target_met"] is True
    assert len(runs.requests) == 4  # each candidate runs IS and OOS separately
    assert candidate["results"][1]["result_ref"].startswith("backtest:BT-")
    assert candidate["results"][1]["fees"]["report"]["total"] == "1.00"
    assert candidate["results"][1]["metrics"]["max_drawdown_pct"] == "0"
    assert candidate["results"][1]["metrics"]["win_rate_pct"] is None
    assert result["comparison"]["market_benchmark_status"] == "UNAVAILABLE"
    assert "6.00" not in proposals[0][1][1]["content"]
    assert result["activated"] is False
    assert result["execution_authority"] is False

    repeated = service.create_batch(request)
    assert repeated["batch_id"] == result["batch_id"]
    assert len(proposals) == 1
    assert len(runs.requests) == 4
    selection = service.approve_candidate({
        "command_key": "select-candidate-1",
        "batch_id": result["batch_id"],
        "preset_digest": candidate["preset_digest"],
    })
    assert selection["status"] == "APPROVED_PENDING_ACTIVATION"
    assert selection["selected_preset_digest"] == candidate["preset_digest"]
    assert selection["activated"] is False
    assert presets.activate_calls == 0


def test_three_attempt_limit_and_repeat_never_spends_a_fourth_proposal():
    symbols = ["000001.SZ", "000002.SZ", "000003.SZ", "000004.SZ"]
    workspace = MemoryWorkspace()
    presets = MemoryPresets()
    runs = ControlledRuns(return_for_symbol_count={4: "0", 3: "0", 2: "0", 1: "0"})
    proposal_count = 0

    def propose(_request_id, _messages):
        nonlocal proposal_count
        proposal_count += 1
        excluded = [f"{index:06d}.SZ" for index in range(1, proposal_count + 1)]
        return json.dumps({"changes": {"exclude_symbols": excluded}})

    service = _service(workspace, presets, runs, propose)
    result = service.create_batch(_request(symbols=symbols, goal_value="99"))
    assert result["status"] == "OPTIMIZATION_LIMIT_REACHED"
    assert result["optimizations_used"] == MAX_OPTIMIZATIONS == 3
    assert len(result["candidates"]) == 4
    assert proposal_count == 3
    assert len(workspace.messages(session_id="strategy-optimization:" + result["batch_id"], channel="optimization")) < 160
    assert service.resume_batch(result["batch_id"])["optimizations_used"] == 3
    assert proposal_count == 3


def test_cold_resume_reuses_committed_backtest_and_records_each_interval(tmp_path):
    from aq_next.persistence.profile_lease import ProfileLease
    from aq_next.strategy_workspace import StrategyWorkspaceStore

    profile = tmp_path / "optimization-profile"
    lease = ProfileLease.acquire(profile)
    lease_open = True
    workspace = StrategyWorkspaceStore(profile, profile_lease=lease)
    presets = MemoryPresets()
    runs = ControlledRuns(return_for_symbol_count={2: "1.00"}, running_first=True)
    submissions = []

    def submit(request):
        receipt = runs.submit(request)
        submissions.append(receipt["backtest_id"])
        return receipt

    def propose(_request_id, _messages):
        return '{"changes":{"research_universe_max":1}}'

    sleep_entered = threading.Event()
    release_first_worker = threading.Event()
    restarted_lease = None
    initial = None

    def hold_after_pending(_seconds):
        sleep_entered.set()
        release_first_worker.wait(timeout=3)

    first = StrategyOptimizationService(
        workspace=workspace,
        account_id="PAPER-ACCOUNT-1",
        preset_service=presets,
        submit_backtest=submit,
        submission_status=runs.submission_status,
        backtest_status=runs.status,
        backtest_report=runs.report,
        propose_changes=propose,
        background=True,
        poll_interval_seconds=0.01,
        sleeper=hold_after_pending,
    )
    try:
        initial = first.create_batch(_request(goal_value="0.5"))
        assert initial["status"] == "RUNNING"
        assert sleep_entered.wait(timeout=3)
        initial = first.status(initial["batch_id"])
        assert initial["phase"] == "WAITING_FOR_BACKTEST"
        assert len(submissions) == 1
        first_backtest_id = submissions[0]

        # A cold lease and a new StrategyWorkspaceStore must recover the exact
        # submitted run from its durable event journal.
        lease.close()
        lease_open = False
        restarted_lease = ProfileLease.acquire(profile)
        cold_workspace = StrategyWorkspaceStore(profile, profile_lease=restarted_lease)
        runs.statuses[first_backtest_id] = "COMPLETED"
        restarted = _service(cold_workspace, presets, runs, propose)
        resumed = restarted.resume_batch(initial["batch_id"])
        assert resumed["status"] == "WAITING_FOR_APPROVAL"
        assert submissions.count(first_backtest_id) == 1
        assert any(
            item["interval_id"] == "oos-1"
            for candidate in resumed["candidates"] for item in candidate["results"]
        )
    finally:
        release_first_worker.set()
        worker = first._workers.get(initial["batch_id"]) if initial is not None else None
        if worker is not None:
            worker.join(timeout=3)
        if restarted_lease is not None:
            restarted_lease.close()
        elif lease_open:
            lease.close()


def test_failures_are_archived_and_not_reported_as_zero_data_gaps():
    workspace = MemoryWorkspace()
    presets = MemoryPresets()
    runs = ControlledRuns(fail_status="FAILED")
    calls = []
    service = _service(workspace, presets, runs, lambda *_args: calls.append(True))
    result = service.create_batch(_request())
    first_result = result["candidates"][0]["results"][0]
    assert result["status"] == "BLOCKED"
    assert first_result["status"] == "FAILED"
    assert first_result["failure_code"] == "BACKTEST_RUN_FAILED"
    assert first_result["data_gap"] is None
    assert calls == []


def test_reported_data_gaps_are_preserved_and_stop_optimization():
    workspace = MemoryWorkspace()
    presets = MemoryPresets()
    gaps = [{"instrument_id": "000001.SZ", "reason": "NO_SOURCE_BAR"}]
    runs = ControlledRuns(data_gap=gaps)
    calls = []
    result = _service(workspace, presets, runs, lambda *_args: calls.append(True)).create_batch(_request())
    first_result = result["candidates"][0]["results"][0]
    assert result["status"] == "BLOCKED"
    assert result["reason_code"] == "BACKTEST_DATA_GAP"
    assert first_result["metrics"]["data_gap_count"] == 1
    assert first_result["data_gap"] == gaps
    assert calls == []


def test_unavailable_proposal_is_recorded_without_echoing_exception_text():
    workspace = MemoryWorkspace()
    presets = MemoryPresets()
    runs = ControlledRuns(return_for_symbol_count={2: "1.00"})

    def unavailable_model(*_args):
        raise RuntimeError("fake-secret-value MODEL_TIMEOUT")

    result = _service(workspace, presets, runs, unavailable_model).create_batch(_request())
    assert result["status"] == "BLOCKED"
    assert result["phase"] == "MODEL_PROPOSAL_FAILED"
    assert result["reason_code"] == "OPTIMIZATION_MODEL_PROPOSAL_FAILED"
    events = workspace.messages(
        session_id="strategy-optimization:" + result["batch_id"],
        channel="optimization",
    )
    serialized = json.dumps(events, ensure_ascii=False)
    assert "fake-secret-value" not in serialized
    assert any(
        item["evidence"]["strategy_optimization"]["event_type"] == "PROPOSAL_FAILED"
        for item in events
    )


@pytest.mark.parametrize("mutator, code", [
    (lambda request: request.update(user_confirmed=False), "OPTIMIZATION_INPUT_CONFIRMATION_REQUIRED"),
    (lambda request: request["goal"]["criteria"][0].update(operator=[]), "OPTIMIZATION_GOAL_INVALID"),
    (lambda request: request["intervals"][0].update(initial_cash="10.001"), "OPTIMIZATION_INTERVAL_CASH_INVALID"),
    (lambda request: request.update(title="x" * 107), "OPTIMIZATION_TITLE_INVALID"),
])
def test_create_input_refusals_have_stable_codes(mutator, code):
    from aq_next.strategy_optimization import _normalize_create_request

    request = _request()
    mutator(request)
    with pytest.raises(StrategyOptimizationError) as error:
        _normalize_create_request(request)
    assert error.value.code == code


def test_workbench_dispatches_only_exact_batch_status_payload():
    class FakeService:
        def status(self, batch_id):
            return {"batch_id": batch_id, "execution_authority": False}

    bench = object.__new__(Workbench)
    bench._strategy_optimization_service_instance = FakeService()
    assert bench._execute_admitted(
        "strategy_optimization_status", {"batch_id": "OPT-" + "a" * 24},
    )["execution_authority"] is False
    with pytest.raises(ValueError, match="OPTIMIZATION_STATUS_REQUEST_INVALID"):
        bench._execute_admitted(
            "strategy_optimization_status", {"batch_id": "OPT-" + "a" * 24, "extra": 1},
        )


def test_preset_optimization_helper_projects_risk_fields_into_owner_change_shape():
    service = object.__new__(PaperPresetService)
    calls = []
    service.create = lambda request: calls.append(request) or {"status": "DRAFT"}
    request = {
        "command_key": "optimization-child-1",
        "title": "候选 1",
        "changes": {
            "max_position_lots": 2,
            "max_cash_fraction": "0.25",
            "research_interval_minutes": 30,
            "research_universe_max": 1,
        },
        "parent_preset_digest": _sha({"parent": 1}),
    }
    assert PaperPresetService.create_optimization_candidate(service, request) == {"status": "DRAFT"}
    assert calls[0]["changes"] == {
        "risk_envelope": {"max_position_lots": 2, "max_cash_fraction": "0.25"},
        "research_interval_minutes": 30,
        "research_universe_max": 1,
    }
    request["changes"] = {"risk_budget": "99%"}
    with pytest.raises(PaperPresetError, match="PAPER_PRESET_OPTIMIZATION_CANDIDATE_INVALID"):
        PaperPresetService.create_optimization_candidate(service, request)


def test_realized_win_rate_groups_partial_sell_fills_and_keeps_zero_sell_unknown():
    from aq_next.backtest_runner import BacktestRunner
    from aq_next.strategy_optimization import _metrics

    ledger_state = {
        "orders": {
            "partial-sell": {
                "side": "SELL",
                "state": "EXPIRED_PARTIAL",
                "terms": {"instrument_id": "CN.SH.600000", "side": "SELL"},
                "result": {"state": "EXPIRED_PARTIAL", "evidence": {}},
                "fill_progress": {"fills": [
                    {"quantity": 100, "price": "12.00", "gross": "1200.00", "fees": "1.00", "cost_basis": "1100.00", "occurred_at": "2026-09-22T10:00:00+08:00", "available_at": "2026-09-22T10:00:00+08:00"},
                    {"quantity": 100, "price": "11.00", "gross": "1100.00", "fees": "1.00", "cost_basis": "1150.00", "occurred_at": "2026-09-23T10:00:00+08:00", "available_at": "2026-09-23T10:00:00+08:00"},
                ]},
            },
            "full-sell": {
                "side": "SELL",
                "state": "FILLED",
                "terms": {"instrument_id": "CN.SH.600000", "side": "SELL", "quantity": 100},
                "result": {
                    "state": "FILLED", "price": "9.00", "gross": "900.00",
                    "fees": "1.00", "evidence": {},
                },
            },
        }
    }
    fills = BacktestRunner._fill_rows(
        ledger_state,
        {"partial-sell": {"0": "99.00", "1": "-51.00"}, "full-sell": {"0": "-52.00"}},
    )
    assert [item["realized_pnl"] for item in fills] == ["99.00", "-51.00", "-52.00"]
    report = {"return_pct": "0.00", "daily_equity": [], "fills": fills, "data_gap": []}
    metrics = _metrics(report)
    assert metrics["win_rate_pct"] == "50"
    assert metrics["win_rate_reason"] is None
    assert metrics["filled_order_count"] == 2

    no_sells = _metrics({
        "return_pct": "0.00", "daily_equity": [], "data_gap": [],
        "fills": [{"order_id": "BUY-1", "side": "BUY", "state": "FILLED", "fill_quantity": 100}],
    })
    assert no_sells["win_rate_pct"] is None
    assert no_sells["win_rate_reason"] == "NO_REALIZED_SELL_TRADES"


def test_original_runner_reports_two_interval_benchmarks_through_optimizer(tmp_path, monkeypatch):
    from datetime import date, datetime
    from types import SimpleNamespace

    from aq_next.backtest_runner import BacktestRunner, generate_backtest_id
    from aq_next.data.trading_calendar import SHANGHAI
    from aq_next.persistence.profile_lease import ProfileLease
    import aq_next.strategy_optimization as optimization_mod
    from backtest_e2e_fixtures import (
        CAL_DAYS, close_e2e_stub_budget_client_factory,
        e2e_synthetic_calendar, make_e2e_stub_budget_client_factory,
    )
    import _lease_support

    import aq_next.data.backtest_history_providers as providers_mod

    class _Stock:
        def get_quote_history(self, quote_id, *, beg, end, klt, fqt,
                              suppress_error, use_id_cache, quote_id_mode):
            first = beg[:4] + "-" + beg[4:6] + "-" + beg[6:8]
            last = end[:4] + "-" + end[4:6] + "-" + end[6:8]
            result = []
            for day in CAL_DAYS:
                if not first <= day <= last:
                    continue
                close = 10 + CAL_DAYS.index(day) / 100
                result.append({
                    "日期": day, "开盘": f"{close:.2f}",
                    "最高": f"{close + 0.10:.2f}",
                    "最低": f"{close - 0.10:.2f}",
                    "收盘": f"{close:.2f}", "成交量": "100000",
                    "成交额": f"{close * 100000:.2f}",
                    "股票名称": "Fixture", "股票代码": "600519",
                })
            return tuple(result)

    class _Transport:
        def __init__(self):
            self.stock = _Stock()

    transport = _Transport()
    monkeypatch.setattr(providers_mod, "_default_efinance_transport", lambda: transport)
    monkeypatch.setattr(optimization_mod, "MAX_OPTIMIZATIONS", 1)
    root = tmp_path / "runner-data"
    lease = ProfileLease.acquire(root)
    _lease_support.publish(lease)
    budget_factory_core = make_e2e_stub_budget_client_factory()
    runner = BacktestRunner(
        data_root=root,
        profile_lease=lease,
        today_provider=lambda: date(2026, 10, 1),
        calendar_factory=e2e_synthetic_calendar,
        backtest_id_factory=lambda: generate_backtest_id(datetime.now(SHANGHAI)),
    )
    runner.budget_client_factory = budget_factory_core
    assemble = runner.assembly_builder

    def assemble_with_run_lease(**kwargs):
        run_lease = kwargs["lease"]

        def run_budget_factory(profile, spec):
            return budget_factory_core(
                profile, spec, profile_lease=run_lease,
            )

        run_budget_factory.__dict__.update(budget_factory_core.__dict__)
        kwargs["budget_client_factory"] = run_budget_factory
        return assemble(**kwargs)

    runner.assembly_builder = assemble_with_run_lease
    actual_reports = []

    def run_original_backtest(payload):
        submission = runner.submit(**payload)
        result = runner.run(submission["backtest_id"])
        assert result["status"] == "COMPLETED", result
        actual_reports.append(runner.report(submission["backtest_id"]))
        return submission

    try:
        request = _request(command_key="actual-runner-multi-interval", goal_value="999")
        request["intervals"] = [
            _interval("is-real", "IN_SAMPLE", "2026-09-14", "2026-09-18", ["600519.SH"]),
            _interval("oos-real", "OUT_OF_SAMPLE", "2026-09-21", "2026-09-25", ["600519.SH"]),
        ]
        presets = MemoryPresets()
        service = StrategyOptimizationService(
            workspace=MemoryWorkspace(),
            account_id="PAPER-ACCOUNT-1",
            preset_service=presets,
            submit_backtest=run_original_backtest,
            submission_status=lambda _submission_id: {"status": "SUBMISSION_UNKNOWN"},
            backtest_status=runner.status,
            backtest_report=runner.report,
            propose_changes=lambda *_args: json.dumps({"changes": {
                "max_position_lots": 2,
                "max_cash_fraction": "0.25",
                "research_interval_minutes": 30,
                "market_observation_interval_seconds": 90,
            }}),
            background=False,
            poll_interval_seconds=0.01,
            sleeper=lambda _seconds: None,
        )
        result = service.create_batch(request)
        assert result["status"] == "OPTIMIZATION_LIMIT_REACHED", result
        assert len(result["candidates"]) == 2
        assert len(result["candidates"][0]["results"]) == 2
        assert len(result["candidates"][1]["results"]) == 2
        assert result["comparison"]["market_benchmark_status"] == "AVAILABLE"
        assert result["comparison"]["win_rate_status"] == "UNAVAILABLE"
        assert result["comparison"]["win_rate_reason"] == "NO_REALIZED_SELL_TRADES_IN_ANY_INTERVAL"
        for row in result["candidates"][0]["results"]:
            benchmark = row["coverage"]["market_benchmark"]
            compared = row["coverage"]["market_benchmark_comparison"]
            assert benchmark["status"] == "AVAILABLE"
            assert benchmark["source_provider_id"] == "EFINANCE"
            assert benchmark["start_date"] == row["coverage"]["market_benchmark"]["requested_start_date"]
            assert benchmark["return_pct"] != "0.00"
            assert compared["status"] == "AVAILABLE"
            assert compared["excess_return_pct"] is not None
            assert row["metrics"]["win_rate_pct"] is None
            assert row["metrics"]["win_rate_reason"] == "NO_REALIZED_SELL_TRADES"
        assert result["activated"] is False
        assert result["execution_authority"] is False
        assert len(actual_reports) == 4
        assert all(report["fees"]["status"] == "REPORTED" for report in actual_reports)
        assert all(report["coverage"]["market_benchmark"]["status"] == "AVAILABLE" for report in actual_reports)
        report_configuration = {
            report["coverage"]["strategy_configuration"]["preset_version"]: report["coverage"]["strategy_configuration"]
            for report in actual_reports
        }
        assert set(report_configuration) == {1, 2}
        assert report_configuration[1]["source"] == "PaperPresetService.typed_configuration"
        assert report_configuration[2]["source"] == "PaperPresetService.typed_configuration"
        assert report_configuration[1]["effective_parameters"]["max_position_lots"] == 1
        assert report_configuration[2]["effective_parameters"]["max_position_lots"] == 2
        assert report_configuration[1]["effective_parameters"]["max_cash_fraction"] == "0.30"
        assert report_configuration[2]["effective_parameters"]["max_cash_fraction"] == "0.25"
        assert report_configuration[1]["effective_parameters"]["research_interval_minutes"] == 15
        assert report_configuration[2]["effective_parameters"]["research_interval_minutes"] == 30
        assert report_configuration[1]["application"]["cadence_fields"]["research_interval_minutes"].startswith("BOUND_TO_PAPER_APPLICATION_SPEC")
        assert report_configuration[2]["application"]["cadence_fields"]["market_observation_interval_seconds"].endswith("NOT_EXERCISED_BY_DAILY_REPLAY")
        baseline_keys = {
            (report["period"]["start_date"], report["period"]["end_date"]): report["request_key"]
            for report in actual_reports
            if report["coverage"]["strategy_configuration"]["preset_version"] == 1
        }
        candidate_keys = {
            (report["period"]["start_date"], report["period"]["end_date"]): report["request_key"]
            for report in actual_reports
            if report["coverage"]["strategy_configuration"]["preset_version"] == 2
        }
        assert baseline_keys.keys() == candidate_keys.keys()
        assert all(baseline_keys[period] != candidate_keys[period] for period in baseline_keys)
        candidate = result["candidates"][1]
        approved = service.approve_candidate({
            "command_key": "actual-runner-candidate-selection",
            "batch_id": result["batch_id"],
            "preset_digest": candidate["preset_digest"],
        })
        assert approved["status"] == "APPROVED_PENDING_ACTIVATION"
        assert approved["activated"] is False
        assert approved["execution_authority"] is False
        assert presets.activate_calls == 0

        class _MissingEndBarCache:
            def read_daily_bars(self, symbol, begin, end, adjust):
                return ({
                    "date": begin, "close": "10.00", "provider_id": "EFINANCE",
                },)

        unavailable = BacktestRunner._market_benchmark(
            {
                "spec": SimpleNamespace(data_binding_id="EFINANCE"),
                "market": SimpleNamespace(provider=SimpleNamespace(
                    _cache=_MissingEndBarCache(), _symbols=("600519.SH",),
                )),
                "requested_start_date": "2026-09-14",
                "requested_end_date": "2026-09-18",
            },
            (date(2026, 9, 14), date(2026, 9, 18)),
        )
        assert unavailable["status"] == "UNAVAILABLE"
        assert unavailable["reason_code"] == "BENCHMARK_SOURCE_BAR_MISSING_OR_INVALID"
        assert unavailable["missing_bars"] == [{"symbol": "600519.SH", "date": "2026-09-18"}]
    finally:
        close_e2e_stub_budget_client_factory(budget_factory_core)
        _lease_support.clear(lease)


def test_model_cannot_expand_parent_research_scope():
    current = {"typed_configuration": {
        "exclude_symbols": ["000001.SZ"],
        "research_universe_max": 1,
    }}
    intervals = _request()["intervals"]
    assert not StrategyOptimizationService._proposal_scope_is_narrower(
        {"exclude_symbols": ["600000.SH"]}, current, intervals,
    )  # replacing prior exclusions would reintroduce 000001.SZ
    assert not StrategyOptimizationService._proposal_scope_is_narrower(
        {"research_universe_max": 2}, current, intervals,
    )
    assert not StrategyOptimizationService._proposal_scope_is_narrower(
        {"exclude_symbols": ["000001.SZ", "999999.SZ"]}, current, intervals,
    )
