"""Controlled two-instrument CONFIG/7 integration over the original daily owners.

No remote transport, real credentials, native Windows qualification, or live
order. Only the isolated fixture's platform, clock samples, and upstream bytes
are controlled; App, Scheduler, source rights, and Ledger are not replaced.
"""

from datetime import date, datetime
from contextlib import contextmanager
from decimal import Decimal
import base64
import hashlib
import json
import os
import socket
import subprocess
import sys
import threading
import tempfile
import time
from types import SimpleNamespace

import pytest

from aq_next.data import analysis_akshare_worker as ak_worker
from aq_next.data import baostock_observed_financials as bs
from aq_next.data import paper_daily_acquisition as daily_source
from aq_next.data.akshare_free_market_data import AKSHARE_PROVIDER_ID, AKSHARE_TENCENT_CONTRACT_ID
from aq_next.data.free_market_data import DailyQuote, canonical_row_sha256
from aq_next.data.paper_daily_acquisition_receipt import (
    validate_daily_financial_snapshot_acquisition,
    validate_daily_listing_snapshot_acquisition,
    validate_daily_snapshot_acquisition,
)
from aq_next.data.personal_research_policy import PERSONAL_LOCAL_RESEARCH
from aq_next.data.snapshot_source_evidence import SourceResponseCapture, _project_ak_response
from aq_next.persistence.ledger import canonical
from test_baostock_observed_financials import _body as _financial_body
from test_personal_research_source import _issue, personal_source
from test_personal_research_task_permit import personal_task_case, personal_task_clock


DAY, TARGET, SELLABLE = "2026-11-04", "2026-11-05", "2026-11-06"
SYMBOLS = ("000001.SZ", "600000.SH")
INSTRUMENTS = ("CN.SH.600000", "CN.SZ.000001")


@pytest.fixture(autouse=True)
def original_boundary_fixture(monkeypatch, tmp_path):
    """Supply opaque in-test tokens and prohibit even accidental socket I/O."""
    from aq_next import paper_runtime_resources
    from aq_next.providers import secret_store
    import test_daily_account_config as account_config_fixture

    monkeypatch.setenv("AQ_NEXT_DATA_DIR", str(tmp_path / "isolated-user-data"))
    monkeypatch.setattr(paper_runtime_resources, "os", SimpleNamespace(name="nt"))

    envelopes = {}

    def protect_controlled_fixture(raw, *, decrypt):
        if decrypt:
            assert raw in envelopes, "a secret not issued by this test must not be read"
            return envelopes[raw]
        token = b"ONLY-THIS-TEST:" + hashlib.sha256(raw).digest()
        envelopes[token] = raw
        return token

    monkeypatch.setattr(secret_store, "_crypt", protect_controlled_fixture)

    attempts = []

    def no_transport(*_args, **_kwargs):
        attempts.append(True)
        raise AssertionError("no real socket transport is allowed in this fixture")

    monkeypatch.setattr(socket, "create_connection", no_transport)
    monkeypatch.setattr(socket, "getaddrinfo", no_transport)
    monkeypatch.setattr(socket.socket, "connect", no_transport)
    monkeypatch.setattr(socket.socket, "connect_ex", no_transport)
    monkeypatch.setattr(socket.socket, "sendto", no_transport)

    base_request = account_config_fixture.request

    def controlled_daily_schedule(*args, **kwargs):
        value = base_request(*args, **kwargs)
        value["schedule"]["run_times"] = ["16:30:00"]
        value["schedule"]["trading_days"].append(SELLABLE)
        return value

    monkeypatch.setattr(account_config_fixture, "request", controlled_daily_schedule)
    yield envelopes
    assert attempts == []


def _install_wire_captures(case, monkeypatch):
    calls = []
    timings = getattr(case, "phase_timings", None)
    budget_clock = getattr(case, "budget_clock", None)

    def record_budget(stage, deadline=None, event="point", **details):
        if budget_clock is None:
            return None
        if deadline is None:
            point = {
                "stage": stage, "status": "reached",
                "monotonic": budget_clock.sample_monotonic(),
                "deadline_monotonic": None, "remaining_seconds": None,
                "deadline_status": "actual source guard not established yet",
            }
        else:
            point = budget_clock.checkpoint(stage, deadline)
        point["event"] = event
        point.update(details)
        case.budget_checkpoints.append(point)
        print("AQ_COLD_PROGRESS=" + json.dumps(point, separators=(",", ":")), flush=True)
        return point

    case.record_budget = record_budget

    def actual_guard(attempt_guard):
        guard = attempt_guard
        if not hasattr(guard, "deadline"):
            implementation = getattr(attempt_guard, "__wrapped__", None)
            names = getattr(getattr(implementation, "__code__", None), "co_freevars", ())
            cells = getattr(implementation, "__closure__", None) or ()
            closure = dict(zip(names, (cell.cell_contents for cell in cells)))
            guard = closure.get("round_guard")
        if not hasattr(guard, "deadline"):
            raise AssertionError("the original attempt guard is unavailable")
        return guard

    def observe_guard_boundary(guard, method_name, deadline):
        original = getattr(guard, method_name)

        def observed(*args, _original=original, _name=method_name, **kwargs):
            details = {"success": kwargs.get("success")} if _name == "finish" else {}
            if _name == "assert_publishable":
                details["checks"] = "source authorization, Lease, Scheduler"
            record_budget(f"guard.{_name}", deadline, "enter", **details)
            try:
                if (_name == "assert_publishable"
                        and case.storage_boundary.get("event") == "return"):
                    result = observed_wire_check(
                        lambda: _original(*args, **kwargs),
                        basis="FINAL_PUBLICATION", instrument_id="daily-scope",
                        deadline=deadline, observer_phase="publication",
                        extra_diagnostic_targets=publication_diagnostic_targets(
                            guard, kwargs.get("after_current"),
                        ),
                    )
                else:
                    result = _original(*args, **kwargs)
            except BaseException as exc:
                point = record_budget(
                    f"guard.{_name}", deadline, "raise",
                    error=type(exc).__name__, code=getattr(exc, "code", None),
                )
                if _name == "finish":
                    case.guard_finish_checkpoint = point
                raise
            point = record_budget(f"guard.{_name}", deadline, "return", **details)
            if _name == "finish":
                case.guard_finish_checkpoint = point
            return result

        monkeypatch.setattr(guard, method_name, observed)

    from aq_next.data import (
        paper_daily_source_consumer as source_consumer,
        paper_market_data as market_data,
    )
    from aq_next.data.analysis_snapshot_acquisition import AnalysisSnapshotAttemptGuard
    from aq_next.daily_scope_source import (
        _ORDER_SELECTOR, _daily_read_source_rights_binding_from_view,
        _order_owners, current_daily_scope_source_view,
    )
    from aq_next.paper_scheduler import PaperScheduler
    from aq_next.persistence.profile_lease import ProfileLease
    from aq_next.providers.budgeted import BudgetStore

    lease_operation = getattr(ProfileLease.operation, "__wrapped__", None)
    if not callable(lease_operation):
        raise AssertionError("the original Lease operation code is unavailable")
    wire_diagnostic_targets = (
        ("source_authorization", "source.daily_rights",
         source_consumer._current_rights_unscoped),
        ("source_authorization", "source.owner_rights",
         market_data.ObservedPaperMarketData.revalidate_qualification_source_rights),
        ("source_authorization", "source.rights_binding",
         market_data.ObservedPaperMarketData._qualification_rights_binding),
        ("source_authorization", "source.owner_grant_validation",
         market_data.ObservedPaperMarketData._validate_pit_owner_grant),
        ("source_authorization", "source.current_scope_view",
         current_daily_scope_source_view),
        ("source_authorization", "source.read_binding_projection",
         _daily_read_source_rights_binding_from_view),
        ("lease", "lease.lifecycle", ProfileLease.revalidate_lifecycle),
        ("lease", "lease.owner", ProfileLease.assert_owner),
        ("lease", "lease.operation", lease_operation),
        ("scheduler", "scheduler.order_owners", _order_owners),
        ("scheduler", "scheduler.order_selector", _ORDER_SELECTOR),
        ("scheduler", "scheduler.read_verified", PaperScheduler._read_verified),
    )
    wire_diagnostic_targets = tuple(
        (category, label, function.__code__, function.__module__ + "." + function.__qualname__)
        for category, label, function in wire_diagnostic_targets
    )

    def publication_diagnostic_targets(guard, after_current):
        from aq_next.persistence import profile_lease as lease_module

        targets = (
            ("guard", "guard.assert_publishable", AnalysisSnapshotAttemptGuard.assert_publishable),
            ("guard", "guard.current", guard.current),
            ("guard", "guard.current_impl", guard._current),
            ("guard", "guard.revalidate", guard._revalidate),
            ("guard", "guard.admit", guard._admit),
            ("guard", "guard.request_preflight", guard.preflight),
            ("guard", "guard.host_current", guard.host_current),
            ("guard", "guard.after_current", after_current),
            ("storage", "budget.assert_active", BudgetStore.assert_active),
            ("storage", "budget.assert_active_body",
             getattr(BudgetStore.assert_active, "__wrapped__", BudgetStore.assert_active)),
            ("storage", "budget.verify_integrity", BudgetStore._verify_integrity),
            ("storage", "budget.connect", BudgetStore._connect),
            ("lease", "lease.sqlite_connection_scope",
             getattr(ProfileLease.sqlite_connection_scope, "__wrapped__",
                     ProfileLease.sqlite_connection_scope)),
            ("lease", "lease.store_path_scope",
             getattr(ProfileLease.store_path_scope, "__wrapped__", ProfileLease.store_path_scope)),
            ("lease", "lease.profile_store_budget_owner_scope",
             lease_module._profile_store_budget_owner_mutation_scope),
        )
        unique = []
        seen = set()
        for category, label, function in targets:
            implementation = getattr(function, "__func__", function)
            code = getattr(implementation, "__code__", None)
            if code is None or code in seen:
                continue
            seen.add(code)
            unique.append((category, label, implementation))
        return tuple(unique)

    def observed_wire_check(
        checked, *, basis, instrument_id, deadline, observer_phase="wire",
        extra_diagnostic_targets=(),
    ):
        if budget_clock is None:
            return checked()
        wire_probe = "AQ_WIRE_MONITOR_V2"
        phase_label = (
            "wire" if observer_phase == "wire"
            else "result validation" if observer_phase == "result_validation"
            else observer_phase.replace("_", " ")
        )
        case.wire_observer_sequence = getattr(case, "wire_observer_sequence", 0) + 1
        wire_check_id = case.wire_observer_sequence
        checked_thread_id = threading.get_ident()
        monitoring = getattr(sys, "monitoring", None)
        if monitoring is None:
            raise AssertionError("Python 3.12 sys.monitoring is unavailable")

        dynamic_targets = []
        owner = getattr(case, "market_owner", None)
        issued = getattr(owner, "_qualification_source_rights_issued", None)
        seen_callback_codes = set()
        if type(issued) is dict:
            for entry in reversed(tuple(issued.values())):
                if type(entry) is not tuple or len(entry) != 5:
                    continue
                contract = entry[3]
                callback = getattr(contract, "_revalidate_owner_grant", None)
                implementation = getattr(callback, "__func__", callback)
                code = getattr(implementation, "__code__", None)
                if code is None or code in seen_callback_codes:
                    continue
                seen_callback_codes.add(code)
                label = (
                    "source.owner_grant_callback" if not dynamic_targets
                    else f"source.owner_grant_callback.{len(dynamic_targets) + 1}"
                )
                dynamic_targets.append((
                    "source_authorization", label, code,
                    f"{getattr(implementation, '__module__', '<unknown>')}."
                    f"{getattr(implementation, '__qualname__', code.co_qualname)}",
                ))
        seen_extra_codes = {code for _category, _label, code, _implementation in wire_diagnostic_targets}
        seen_extra_codes.update(code for _category, _label, code, _implementation in dynamic_targets)
        for category, label, function in extra_diagnostic_targets:
            implementation = getattr(function, "__func__", function)
            code = getattr(implementation, "__code__", None)
            if code is None or code in seen_extra_codes:
                continue
            seen_extra_codes.add(code)
            dynamic_targets.append((
                category, label, code,
                f"{getattr(implementation, '__module__', '<unknown>')}."
                f"{getattr(implementation, '__qualname__', code.co_qualname)}",
            ))
        active_targets = (*wire_diagnostic_targets, *dynamic_targets)
        targets = {code: [] for _category, _label, code, _implementation in active_targets}
        for category, label, code, implementation in active_targets:
            targets[code].append((category, label, implementation))
        def empty_event_counts():
            return {
                "entries": 0, "returns": 0, "raises": 0,
                "yields": 0, "resumes": 0, "orphan_events": 0,
                "last_outcome": None, "elapsed_seconds": 0.0,
                "max_call_seconds": 0.0,
            }

        counters = {
            label: {
                "category": category, "implementation": implementation,
                "total": empty_event_counts(),
                "checked_thread": empty_event_counts(),
                "other_threads": empty_event_counts(),
            }
            for category, label, _code, implementation in active_targets
        }
        active_calls = {label: {} for _category, label, _code, _impl in active_targets}
        visible_invocations = {
            "source_authorization": 4, "lease": 6, "scheduler": 6,
            "guard": 6, "storage": 4,
        }
        target_categories = {
            label: category for category, label, _code, _impl in active_targets
        }
        target_methods = {
            label: implementation
            for _category, label, _code, implementation in active_targets
        }

        def monitor_snapshot():
            target_state = {}
            outstanding = []
            running_calls = []
            for _category, label, _code, implementation in active_targets:
                counts = counters[label]
                total = counts["total"]
                checked = counts["checked_thread"]
                other = counts["other_threads"]
                checked_active = tuple(active_calls[label].get(checked_thread_id, ()))
                other_active = tuple(
                    (thread_id, tuple(stack))
                    for thread_id, stack in tuple(active_calls[label].items())
                    if thread_id != checked_thread_id and stack
                )
                other_active_count = sum(len(stack) for _thread_id, stack in other_active)
                running = sum(item["phase"] == "running" for item in checked_active)
                yielded = sum(item["phase"] == "yielded" for item in checked_active)
                status = (
                    "not reached" if checked["entries"] == 0
                    else "in progress" if running
                    else "yielded" if yielded
                    else "raised at wire scope exit"
                    if checked["last_outcome"] == "scope_raise"
                    else "raised" if checked["last_outcome"] == "raise"
                    else "returned"
                )
                target_state[label] = {
                    "category": counts["category"],
                    "implementation": implementation,
                    "status": status,
                    "entries": total["entries"],
                    "returns": total["returns"],
                    "raises": total["raises"],
                    "yields": total["yields"],
                    "resumes": total["resumes"],
                    "orphan_events": total["orphan_events"],
                    "checked_thread_id": checked_thread_id,
                    "checked_thread_counts": checked,
                    "other_thread_counts": other,
                    "other_threads_active_frames": other_active_count,
                    "other_threads_active_thread_count": len(other_active),
                    "running_frames": running,
                    "yielded_frames": yielded,
                }
                for item in checked_active:
                    observed = {
                        "category": counts["category"],
                        "target": label,
                        "implementation": implementation,
                        "thread_id": checked_thread_id,
                        "invocation": item["invocation"],
                        "phase": item["phase"],
                        "started_monotonic": item["started_monotonic"],
                    }
                    outstanding.append(observed)
                    if item["phase"] == "running":
                        running_calls.append(observed)
            most_recent = max(
                running_calls,
                key=lambda item: item["started_monotonic"],
                default=None,
            )
            return target_state, outstanding, most_recent

        record_budget(
            f"{basis} {instrument_id} {phase_label} local-event observer",
            deadline, "preparing",
            wire_probe=wire_probe,
            observer_phase=observer_phase,
            monitor="sys.monitoring.set_local_events",
            removed_global_sys_setprofile=True,
            sampling="source first 4; Lease/Scheduler first 6; in-memory counts and same-clock durations",
            wire_check_id=wire_check_id,
            checked_thread_id=checked_thread_id,
            dynamic_owner_grant_callbacks=len(dynamic_targets),
        )
        tool_id = next((
            candidate for candidate in range(6)
            if monitoring.get_tool(candidate) is None
        ), None)
        if tool_id is None:
            raise AssertionError("no free sys.monitoring tool id")
        local_event_names = ("PY_START", "PY_RESUME", "PY_RETURN", "PY_YIELD")
        event_names = local_event_names
        event_values = {
            name: getattr(monitoring.events, name, None) for name in event_names
        }
        missing_events = [name for name, value in event_values.items() if value is None]
        if missing_events:
            raise AssertionError(
                "sys.monitoring lacks required local events: " + ",".join(missing_events)
            )

        callback_bindings = []
        local_codes = tuple(targets)
        enabled_codes = []
        watch_stop = threading.Event()
        watch_thread = None
        watch_count = 0
        tool_acquired = False
        outcome = {"event": "return"}

        def on_event(event_name):
            def callback(code, *_args):
                for category, label, implementation in targets.get(code, ()):
                    counts = counters[label]
                    thread_id = threading.get_ident()
                    thread_role = (
                        "checked_thread" if thread_id == checked_thread_id
                        else "other_threads"
                    )
                    role_counts = counts[thread_role]
                    total_counts = counts["total"]
                    active_by_thread = active_calls[label]
                    active = active_by_thread.setdefault(thread_id, [])
                    if event_name == "PY_START":
                        total_counts["entries"] += 1
                        role_counts["entries"] += 1
                        invocation = role_counts["entries"]
                        item = {
                            "invocation": invocation, "phase": "running",
                            "thread_id": thread_id,
                            "started_monotonic": budget_clock.monotonic(),
                        }
                        active.append(item)
                        transition = "enter"
                    elif event_name == "PY_RESUME":
                        if active and active[-1]["phase"] == "yielded":
                            item = active[-1]
                        else:
                            total_counts["entries"] += 1
                            role_counts["entries"] += 1
                            total_counts["orphan_events"] += 1
                            role_counts["orphan_events"] += 1
                            item = {
                                "invocation": role_counts["entries"], "phase": "running",
                                "thread_id": thread_id,
                                "started_monotonic": budget_clock.monotonic(),
                            }
                            active.append(item)
                        total_counts["resumes"] += 1
                        role_counts["resumes"] += 1
                        item["phase"] = "running"
                        invocation = item["invocation"]
                        transition = "resume"
                    elif event_name == "PY_YIELD":
                        if not active:
                            total_counts["orphan_events"] += 1
                            role_counts["orphan_events"] += 1
                            continue
                        item = active[-1]
                        item["phase"] = "yielded"
                        total_counts["yields"] += 1
                        role_counts["yields"] += 1
                        invocation = item["invocation"]
                        transition = "yield"
                    elif event_name == "PY_RETURN":
                        if not active:
                            total_counts["orphan_events"] += 1
                            role_counts["orphan_events"] += 1
                            continue
                        item = active.pop()
                        invocation = item["invocation"]
                        if event_name == "PY_RETURN":
                            duration = max(
                                0.0,
                                budget_clock.monotonic() - item["started_monotonic"],
                            )
                            for event_counts in (total_counts, role_counts):
                                event_counts["elapsed_seconds"] += duration
                                event_counts["max_call_seconds"] = max(
                                    event_counts["max_call_seconds"], duration,
                                )
                            item["phase"] = "returned"
                            total_counts["returns"] += 1
                            role_counts["returns"] += 1
                            role_counts["last_outcome"] = "return"
                            transition = "return"
                        if not active:
                            active_by_thread.pop(thread_id, None)
                    else:
                        continue
                    if thread_role != "checked_thread":
                        continue
                    if invocation > visible_invocations[category]:
                        continue
                    event_details = {}
                    if (label == "source.current_scope_view"
                            and event_name == "PY_START"):
                        sampled_frame = sys._current_frames().get(thread_id)
                        if sampled_frame is not None:
                            sampled_frame = sampled_frame.f_back
                        if sampled_frame is not None:
                            sampled_frame = sampled_frame.f_back
                        caller_stack = []
                        while sampled_frame is not None and len(caller_stack) < 8:
                            code = sampled_frame.f_code
                            caller_stack.append({
                                "file": os.path.basename(code.co_filename),
                                "function": code.co_name,
                                "line": sampled_frame.f_lineno,
                            })
                            sampled_frame = sampled_frame.f_back
                        event_details["caller_stack"] = caller_stack
                    record_budget(
                        f"{basis} {instrument_id} {phase_label} local call {label}",
                        deadline, transition,
                        wire_probe=wire_probe,
                        observer_phase=observer_phase,
                        wire_check_id=wire_check_id,
                        monitor_event=event_name,
                        monitor="sys.monitoring.set_local_events",
                        category=category,
                        probe_target=label,
                        implementation=implementation,
                        thread_id=thread_id,
                        thread_role=thread_role,
                        invocation=invocation,
                        entries=total_counts["entries"],
                        returns=total_counts["returns"],
                        raises=total_counts["raises"],
                        yields=total_counts["yields"],
                        resumes=total_counts["resumes"],
                        checked_thread_counts=role_counts,
                        phase=item["phase"],
                        started_monotonic=item["started_monotonic"],
                        **event_details,
                    )
            return callback

        def watch_active_calls():
            nonlocal watch_count
            last_active_key = None
            same_active_count = 0
            stack_sample_count = 0
            while watch_count < 36 and not watch_stop.wait(5.0):
                target_state, outstanding, most_recent = monitor_snapshot()
                if most_recent is None:
                    last_active_key = None
                    same_active_count = 0
                    continue
                watch_count += 1
                active_key = (
                    most_recent["thread_id"], most_recent["target"],
                    most_recent["invocation"],
                )
                if active_key == last_active_key:
                    same_active_count += 1
                else:
                    last_active_key = active_key
                    same_active_count = 1
                checked_thread_stack = None
                if (same_active_count >= 2
                        and (same_active_count - 2) % 3 == 0
                        and stack_sample_count < 8):
                    frame = sys._current_frames().get(checked_thread_id)
                    frames = []
                    while frame is not None and len(frames) < 20:
                        code = frame.f_code
                        frames.append({
                            "file": os.path.basename(code.co_filename),
                            "function": code.co_name,
                            "line": frame.f_lineno,
                        })
                        frame = frame.f_back
                    checked_thread_stack = {
                        "thread_id": checked_thread_id,
                        "target": most_recent["target"],
                        "invocation": most_recent["invocation"],
                        "sampled_monotonic": budget_clock.monotonic(),
                        "frames": frames,
                    }
                    stack_sample_count += 1
                record_budget(
                    f"{basis} {instrument_id} {phase_label} active-call state",
                    deadline, "watch",
                    wire_probe=wire_probe,
                    observer_phase=observer_phase,
                    wire_check_id=wire_check_id,
                    monitor="sys.monitoring.set_local_events",
                    watch_index=watch_count,
                    targets=target_state,
                    outstanding=outstanding,
                    most_recent_unreturned_call=most_recent,
                    checked_thread_stack=checked_thread_stack,
                )

        try:
            monitoring.use_tool_id(tool_id, f"aq-rights-r4-{observer_phase}")
            tool_acquired = True
            monitoring.set_events(tool_id, 0)
            event_mask = 0
            for name, event in event_values.items():
                callback = on_event(name)
                monitoring.register_callback(tool_id, event, callback)
                callback_bindings.append((event, callback))
                if name in local_event_names:
                    event_mask |= event
            for code in local_codes:
                monitoring.set_local_events(tool_id, code, event_mask)
                enabled_codes.append(code)
            record_budget(
                f"{basis} {instrument_id} {phase_label} local-event observer",
                deadline, "armed",
                wire_probe=wire_probe,
                observer_phase=observer_phase,
                wire_check_id=wire_check_id,
                monitor="sys.monitoring.set_local_events",
                global_events="none; exception exits use the enclosing wire-scope marker",
                local_code_objects=len(local_codes),
                checked_thread_id=checked_thread_id,
                dynamic_owner_grant_callbacks=len(dynamic_targets),
                target_categories=target_categories,
                target_methods=target_methods,
            )
            watch_thread = threading.Thread(
                target=watch_active_calls,
                name="aq-rights-r4-wire-watch",
                daemon=True,
            )
            watch_thread.start()
            try:
                return checked()
            except BaseException as exc:
                scope_unwound_calls = []
                scope_suspended_calls = []
                for _category, label, _code, implementation in active_targets:
                    checked_active = active_calls[label].get(checked_thread_id, ())
                    running = [item for item in checked_active if item["phase"] == "running"]
                    suspended = [item for item in checked_active if item["phase"] == "yielded"]
                    for item in running:
                        scope_unwound_calls.append({
                            "target": label,
                            "implementation": implementation,
                            "thread_id": checked_thread_id,
                            "invocation": item["invocation"],
                            "phase": "running at wire-scope exception",
                            "started_monotonic": item["started_monotonic"],
                        })
                    for item in suspended:
                        scope_suspended_calls.append({
                            "target": label,
                            "implementation": implementation,
                            "thread_id": checked_thread_id,
                            "invocation": item["invocation"],
                            "phase": "yielded at wire-scope exception",
                            "started_monotonic": item["started_monotonic"],
                        })
                    if running:
                        counters[label]["checked_thread"]["last_outcome"] = "scope_raise"
                        active_calls[label][checked_thread_id] = [
                            item for item in checked_active
                            if item["phase"] != "running"
                        ]
                        if not active_calls[label][checked_thread_id]:
                            active_calls[label].pop(checked_thread_id, None)
                outcome = {
                    "event": "raise", "error": type(exc).__name__,
                    "code": getattr(exc, "code", None),
                    "scope_unwound_calls": scope_unwound_calls,
                    "scope_suspended_calls": scope_suspended_calls,
                }
                record_budget(
                    f"{basis} {instrument_id} {phase_label} exception scope",
                    deadline, "scope_raise",
                    wire_probe=wire_probe,
                    observer_phase=observer_phase,
                    wire_check_id=wire_check_id,
                    checked_thread_id=checked_thread_id,
                    error=type(exc).__name__,
                    code=getattr(exc, "code", None),
                    scope_unwound_calls=scope_unwound_calls,
                    scope_suspended_calls=scope_suspended_calls,
                )
                raise
        finally:
            watch_stop.set()
            if watch_thread is not None:
                watch_thread.join()
            if tool_acquired:
                for code in enabled_codes:
                    monitoring.set_local_events(tool_id, code, 0)
                monitoring.set_events(tool_id, 0)
                for event, _callback in callback_bindings:
                    monitoring.register_callback(tool_id, event, None)
                monitoring.free_tool_id(tool_id)
            target_state, outstanding, most_recent = monitor_snapshot()
            record_budget(
                f"{basis} {instrument_id} {phase_label} local-event observer state",
                deadline, "state",
                wire_probe=wire_probe,
                observer_phase=observer_phase,
                wire_check_id=wire_check_id,
                monitor="sys.monitoring.set_local_events",
                wire_outcome=outcome,
                targets=target_state,
                outstanding=outstanding,
                most_recent_unreturned_call=most_recent,
            )
    def tencent(symbols, *, begin, end, adjusted, attempt_guard, upstream_policy):
        guard = actual_guard(attempt_guard)
        deadline = guard.deadline
        case.guard_deadline = deadline
        case.actual_guard = guard
        if budget_clock is not None and not case.budget_start_recorded:
            start = budget_clock.start_checkpoint(deadline)
            start["event"] = "start"
            case.budget_checkpoints.append(start)
            case.guard_start_checkpoint = start
            print("AQ_COLD_PROGRESS=" + json.dumps(start, separators=(",", ":")), flush=True)
            for method_name in ("assert_publishable", "fail_pending", "finish"):
                observe_guard_boundary(guard, method_name, deadline)
            case.guard_observers_installed = True
            case.budget_start_recorded = True
        record_budget(
            "daily provider request context", deadline, "enter",
            basis="RAW" if not adjusted else "RESEARCH_ADJUSTED",
            instrument_count=len(symbols),
        )
        proxy = ak_worker._AttemptRequests(
            None, dict(symbols=symbols, begin=begin, end=end, adjusted=adjusted,
                       upstream_policy=upstream_policy, timeout_seconds=5),
        )
        quotes = []
        assert end in (DAY, TARGET), (begin, end)
        for symbol in symbols:
            assert symbol in SYMBOLS
            code, exchange = symbol.split(".")
            ticker = exchange.lower() + code
            instrument_id = f"CN.{exchange}.{code}"
            basis = "RESEARCH_ADJUSTED" if adjusted else "RAW"
            attempt_started = time.perf_counter()
            acquisition_started_at = getattr(case, "acquisition_started_at", None)
            if (timings is not None and acquisition_started_at is not None
                    and not getattr(case, "first_provider_stage_recorded", False)):
                timings.append({
                    "stage": "acquisition entry to first provider callback",
                    "seconds": attempt_started - acquisition_started_at,
                })
                case.first_provider_stage_recorded = True
            identity = proxy._identity(
                "https://proxy.finance.qq.com/ifzqgtimg/appstock/app/newfqkline/get",
                {"param": f"{ticker},day,{begin},{end},640,{'qfq' if adjusted else ''}"},
            )
            validation_finished_at = None

            @contextmanager
            def timed_attempt_scope():
                record_budget(
                    f"{basis} {instrument_id} request context", deadline, "enter",
                )
                try:
                    with attempt_guard(identity) as checked:
                        record_budget(
                            f"{basis} {instrument_id} source/Lease/Scheduler admission and DATA reservation",
                            deadline, "return",
                        )
                        yield checked
                except BaseException as exc:
                    record_budget(
                        f"{basis} {instrument_id} request context", deadline, "raise",
                        error=type(exc).__name__, code=getattr(exc, "code", None),
                    )
                    raise
                else:
                    record_budget(
                        f"{basis} {instrument_id} request context", deadline, "return",
                    )
                finally:
                    if timings is not None and validation_finished_at is not None:
                        timings.append({
                            "stage": f"{basis} {instrument_id} provider guard exit",
                            "seconds": time.perf_counter() - validation_finished_at,
                        })

            with timed_attempt_scope() as checked:
                admitted_at = time.perf_counter()
                record_budget(
                    f"{basis} {instrument_id} source/Lease/Scheduler wire check",
                    deadline, "enter",
                )
                record_budget(
                    f"{basis} {instrument_id} request before", deadline, "enter",
                    checks="source authorization, Lease, Scheduler",
                )
                try:
                    observed_wire_check(
                        checked, basis=basis, instrument_id=instrument_id,
                        deadline=deadline,
                    )
                except BaseException as exc:
                    record_budget(
                        f"{basis} {instrument_id} source/Lease/Scheduler wire check",
                        deadline, "raise", error=type(exc).__name__,
                        code=getattr(exc, "code", None),
                    )
                    raise
                else:
                    record_budget(
                        f"{basis} {instrument_id} source/Lease/Scheduler wire check",
                        deadline, "return",
                    )
                began_at = time.perf_counter()
                reading = case.clock.commit_reading()
                calls.append((basis, instrument_id, end))
                prices = ("10.00", "20.00") if end == DAY else ("10.03", "19.98")
                price = prices[INSTRUMENTS.index(instrument_id)]
                missing_target = getattr(case, "source_mode", None) == "missing" and end == TARGET
                volume = getattr(case, "daily_volume", 230) if end == TARGET else 230
                rows = [] if missing_target else [[
                    end, price, price, price, price, str(volume), "unused", "0.29", "2.53",
                ]]
                body = {"data": {ticker: {"qfqday" if adjusted else "day": rows}}}
                response = ("kline_dayqfq2026=" if adjusted else "kline_day2026=") + json.dumps(body)
                record_budget(
                    f"{basis} {instrument_id} response received", deadline, "return",
                    response_source="controlled fixture",
                )
                capture = SourceResponseCapture(
                    AKSHARE_PROVIDER_ID, AKSHARE_TENCENT_CONTRACT_ID, "TENCENT",
                    instrument_id, basis, response.encode(), reading.lower.isoformat(),
                    reading.upper.isoformat(), "LOCAL_SYSTEM_CLOCK",
                )
                indexed, _ = _project_ak_response(body, capture, "AKSHARE_TX")
                if indexed.get(end):
                    raw = indexed[end][0]
                    quotes.append(DailyQuote(
                        instrument_id, symbol, code, date.fromisoformat(end),
                        *(Decimal(str(raw[key])) for key in ("open", "high", "low", "close")),
                        int(raw["volume"]), "AKSHARE_TX_QFQ" if adjusted else "RAW_AKSHARE_TX",
                        source="TENCENT", provider_id=AKSHARE_PROVIDER_ID,
                        provider_contract_id=AKSHARE_TENCENT_CONTRACT_ID, upstream="TENCENT",
                        raw_row_sha256=canonical_row_sha256(raw),
                        amount_cny=Decimal(str(raw["amount"])),
                        turnover_rate_pct=Decimal(str(raw["turnover"])) * 100,
                        source_row_json=canonical(raw), source_response=capture,
                    ))
                projected_at = time.perf_counter()
                if (getattr(case, "source_mode", None) == "timeout" and end == TARGET
                        and basis == "RAW" and budget_clock is not None):
                    budget_clock.expire_after_original_limit()
                validation_started = time.perf_counter()
                record_budget(
                    f"{basis} {instrument_id} result validation", deadline, "enter",
                    checks="source authorization, Lease, Scheduler",
                )
                validation_thread_id = threading.get_ident()
                validation_stack_stop = threading.Event()

                def watch_validation_stack():
                    if validation_stack_stop.wait(10.0):
                        return
                    for sample_index in range(8):
                        frame = sys._current_frames().get(validation_thread_id)
                        frames = []
                        while frame is not None and len(frames) < 20:
                            code = frame.f_code
                            frames.append({
                                "file": os.path.basename(code.co_filename),
                                "function": code.co_name,
                                "line": frame.f_lineno,
                            })
                            frame = frame.f_back
                        record_budget(
                            f"{basis} {instrument_id} result validation stack",
                            deadline, "watch",
                            validation_scope="checked.validate_result",
                            checked_thread_id=validation_thread_id,
                            sample_index=sample_index + 1,
                            frames=frames,
                        )
                        if sample_index < 7 and validation_stack_stop.wait(15.0):
                            return

                validation_stack_thread = threading.Thread(
                    target=watch_validation_stack,
                    name="aq-result-validation-stack-watch",
                    daemon=True,
                )
                validation_stack_thread.start()
                try:
                    observed_wire_check(
                        checked.validate_result,
                        basis=basis, instrument_id=instrument_id,
                        deadline=deadline, observer_phase="result_validation",
                    )
                except BaseException as exc:
                    record_budget(
                        f"{basis} {instrument_id} result validation", deadline, "raise",
                        error=type(exc).__name__, code=getattr(exc, "code", None),
                        checks="source authorization, Lease, Scheduler",
                    )
                    raise
                else:
                    record_budget(
                        f"{basis} {instrument_id} result validation", deadline, "return",
                        checks="source authorization, Lease, Scheduler",
                    )
                finally:
                    validation_stack_stop.set()
                    validation_stack_thread.join()
                    validation_finished_at = time.perf_counter()
                    if timings is not None:
                        timings.extend((
                            {"stage": f"{basis} {instrument_id} final validation",
                             "seconds": time.perf_counter() - validation_started},
                        {"stage": f"{basis} {instrument_id} admission and reservation",
                         "seconds": admitted_at - attempt_started},
                        {"stage": f"{basis} {instrument_id} begin check",
                         "seconds": began_at - admitted_at},
                        {"stage": f"{basis} {instrument_id} response projection",
                         "seconds": projected_at - began_at},
                        ))
        record_budget(
            "daily provider request context", deadline, "return",
            basis="RAW" if not adjusted else "RESEARCH_ADJUSTED",
            instrument_count=len(symbols),
        )
        return tuple(quotes)

    def financial(request, *, deadline, before_send):
        before_send()
        code = request["code"]
        assert code in {"sh.600000", "sz.000001"}
        calls.append(("FINANCIAL", code, request["quarter"]))
        body = _financial_body(code=code, statDate="2026-09-30", pubDate="2026-10-25")
        body["request"] = dict(request)
        if request["quarter"] != 3:
            body["rows"] = []
        return bs._encode(body)

    monkeypatch.setattr(ak_worker, "fetch_akshare_daily_guarded", tencent)
    monkeypatch.setattr(bs, "_fetch_guarded", financial)
    return calls


class _AcquisitionBudgetClock:
    """Real monotonic measurements with a controlled overrun for one test."""

    def __init__(self, limit_seconds):
        self._real_monotonic = time.monotonic
        self._limit_seconds = limit_seconds
        self._start = None
        self._offset = 0.0

    def monotonic(self):
        now = self._real_monotonic() + self._offset
        if self._start is None:
            self._start = now
        return now

    def sample_monotonic(self):
        return self._real_monotonic() + self._offset

    def start_checkpoint(self, deadline):
        if self._start is None:
            raise AssertionError("the actual guard budget has not started")
        if abs((deadline - self._start) - self._limit_seconds) > 1e-6:
            raise AssertionError("budget start does not match the actual guard deadline")
        return {
            "stage": "guard budget start",
            "status": "reached",
            "monotonic": self._start,
            "deadline_monotonic": deadline,
            "remaining_seconds": deadline - self._start,
        }

    def checkpoint(self, stage, deadline):
        now = self.monotonic()
        return {
            "stage": stage,
            "status": "reached",
            "monotonic": now,
            "deadline_monotonic": deadline,
            "remaining_seconds": deadline - now,
        }

    def expire_after_original_limit(self):
        if self._start is None:
            raise AssertionError("the original acquisition budget has not started")
        current = self._real_monotonic() + self._offset
        self._offset += max(0.0, self._start + self._limit_seconds + 1.0 - current)

    @property
    def elapsed(self):
        return 0.0 if self._start is None else self.monotonic() - self._start


def _cold_daily_settlement_child():
    """Open the persisted D-day profile in a distinct OS process and settle it."""
    import json
    import os
    import socket
    from pathlib import Path
    from types import SimpleNamespace

    import pytest

    isolation_root = Path(os.environ["AQ_COLD_ISOLATION_ROOT"]).resolve()
    isolated_environment_names = (
        "APPDATA", "LOCALAPPDATA", "USERPROFILE", "TEMP", "TMP",
    )
    if any(Path(os.environ[name]).resolve() != isolation_root
           for name in isolated_environment_names):
        raise AssertionError("cold child environment is not isolated")
    service_config_tokens = (
        "API_KEY", "TOKEN", "SECRET", "SERVICE", "ENDPOINT", "BASE_URL", "PROXY",
    )
    if any(any(token in name.upper() for token in service_config_tokens)
           for name in os.environ):
        raise AssertionError("cold child inherited service configuration")
    print("AQ_COLD_PROGRESS=" + json.dumps({
        "stage": "cold child environment isolation", "event": "verified",
        "user_dirs_equal_isolation_root": True, "service_config_variables": 0,
    }, separators=(",", ":")), flush=True)

    from aq_next import paper_application as app_module
    from aq_next import paper_runtime_resources as resources_module
    from aq_next.data import analysis_snapshot_acquisition as acquisition
    from aq_next.data import analysis_akshare_worker as ak_worker
    from aq_next.data import paper_daily_acquisition as daily_source
    from aq_next.paper_bootstrap import create_bootstrap_application
    from aq_next.persistence.profile_lease import ProfileLease
    from aq_next.providers import secret_store
    from test_personal_research_task_permit import _install_original_clock_sampling

    monkeypatch = pytest.MonkeyPatch()
    profile = Path(os.environ["AQ_COLD_PROFILE"])
    order_id = os.environ["AQ_COLD_ORDER_ID"]
    mode = os.environ["AQ_COLD_MODE"]
    initial_at = os.environ["AQ_COLD_INITIAL_AT"]
    envelopes = {
        base64.b64decode(key): base64.b64decode(value)
        for key, value in json.loads(base64.b64decode(os.environ["AQ_COLD_ENVELOPES_B64"]))
    }

    def controlled_crypt(raw, *, decrypt):
        if decrypt:
            assert raw in envelopes, "cold child received an unissued test-only secret envelope"
            return envelopes[raw]
        token = b"ONLY-THIS-TEST:" + hashlib.sha256(raw).digest()
        envelopes[token] = raw
        return token

    def no_transport(*_args, **_kwargs):
        raise AssertionError("cold daily settlement child attempted external I/O")

    monkeypatch.setattr(secret_store, "_crypt", controlled_crypt)
    monkeypatch.setattr(socket, "create_connection", no_transport)
    monkeypatch.setattr(socket, "getaddrinfo", no_transport)
    monkeypatch.setattr(socket.socket, "connect", no_transport)
    monkeypatch.setattr(socket.socket, "connect_ex", no_transport)
    monkeypatch.setattr(socket.socket, "sendto", no_transport)
    sample_source = _install_original_clock_sampling(monkeypatch, initial_at=initial_at)
    original_open = app_module.open_assembled_paper_application
    monkeypatch.setattr(
        app_module, "open_assembled_paper_application",
        lambda **kwargs: original_open(**{**kwargs, "auto_tick": False}),
    )

    budget_clock = _AcquisitionBudgetClock(acquisition.ROUND_SECONDS)
    monkeypatch.setattr(acquisition, "time", SimpleNamespace(monotonic=budget_clock.monotonic))
    lease = ProfileLease.acquire(profile)
    bootstrap = None
    try:
        opened_at = time.perf_counter()
        bootstrap = create_bootstrap_application(profile, lease)
        bootstrap.open_paper_application(command_key="AQ-COLD-DPLUS1-OPEN")
        open_seconds = time.perf_counter() - opened_at
        app = bootstrap.paper_application
        resources = bootstrap._paper_resources
        market = resources.snapshot_resolver.__self__
        phase_timings = []
        case = SimpleNamespace(
            clock=resources.ledger_clock, wire_calls=[], phase_timings=phase_timings,
            source_mode=mode, daily_volume=5000, budget_clock=budget_clock,
            budget_checkpoints=[], budget_start_recorded=False, guard_deadline=None,
            market_owner=market, wire_observer_sequence=0,
            storage_boundary={
                "stage": "snapshot import/storage boundary", "status": "not reached",
            },
        )
        case.wire_calls = _install_wire_captures(case, monkeypatch)

        from aq_next.data import paper_daily_acquisition_receipt as daily_receipt

        original_runtime_acquisition = daily_source.acquire_daily_snapshot_from_runtime

        def timed_runtime_acquisition(*args, **kwargs):
            started = case.record_budget(
                "runtime daily acquisition", case.guard_deadline, "enter",
            )
            try:
                result = original_runtime_acquisition(*args, **kwargs)
            except BaseException as exc:
                case.record_budget(
                    "runtime daily acquisition", case.guard_deadline, "raise",
                    error=type(exc).__name__, code=getattr(exc, "code", None),
                    started_monotonic=started["monotonic"],
                )
                raise
            point = case.record_budget(
                "runtime daily acquisition", case.guard_deadline, "return",
                started_monotonic=started["monotonic"],
            )
            case.runtime_acquisition_return = point
            return result

        monkeypatch.setattr(
            daily_source, "acquire_daily_snapshot_from_runtime", timed_runtime_acquisition,
        )

        original_record_runtime_acquisition = daily_receipt._record_runtime_acquisition

        def timed_record_runtime_acquisition(owner, snapshot, guard):
            deadline = getattr(guard, "deadline", case.guard_deadline)
            started = case.record_budget(
                "runtime acquisition receipt publication", deadline, "enter",
            )
            try:
                result = original_record_runtime_acquisition(owner, snapshot, guard)
            except BaseException as exc:
                case.record_budget(
                    "runtime acquisition receipt publication", deadline, "raise",
                    error=type(exc).__name__, code=getattr(exc, "code", None),
                )
                raise
            point = case.record_budget(
                "runtime acquisition receipt publication", deadline, "return",
                started_monotonic=started["monotonic"],
            )
            case.runtime_receipt_publication_return = point
            return result

        monkeypatch.setattr(
            daily_receipt, "_record_runtime_acquisition", timed_record_runtime_acquisition,
        )

        original_acquire = daily_source._acquire_daily_snapshot

        def timed_acquisition(*args, **kwargs):
            started = time.perf_counter()
            case.acquisition_started_at = started
            case.first_provider_stage_recorded = False
            try:
                result = original_acquire(*args, **kwargs)
            except BaseException as exc:
                if case.guard_deadline is not None:
                    case.record_budget(
                        "daily acquisition failure cleanup returned", case.guard_deadline,
                        "raise", error=type(exc).__name__, code=getattr(exc, "code", None),
                    )
                raise
            else:
                if case.guard_deadline is not None:
                    case.record_budget(
                        "daily acquisition returned", case.guard_deadline, "return",
                    )
                return result
            finally:
                phase_timings.append({
                    "stage": "original 120-second guarded acquisition",
                    "seconds": time.perf_counter() - started,
                })

        monkeypatch.setattr(daily_source, "_acquire_daily_snapshot", timed_acquisition)

        original_import = app._runtime.import_snapshot

        def timed_import(*args, **kwargs):
            if case.guard_deadline is None:
                raise AssertionError("the actual daily guard deadline was not captured")
            case.storage_boundary = case.record_budget(
                "snapshot import/storage boundary", case.guard_deadline, "enter",
            )
            started = time.perf_counter()
            try:
                result = original_import(*args, **kwargs)
            except BaseException as exc:
                case.storage_boundary = case.record_budget(
                    "snapshot import/storage boundary", case.guard_deadline, "raise",
                    error=type(exc).__name__, code=getattr(exc, "code", None),
                )
                raise
            else:
                case.storage_boundary = case.record_budget(
                    "snapshot import/storage boundary", case.guard_deadline, "return",
                )
                return result
            finally:
                phase_timings.append({"stage": "snapshot validation and import",
                                      "seconds": time.perf_counter() - started})

        monkeypatch.setattr(app._runtime, "import_snapshot", timed_import)

        original_confirm = app._runtime.confirm
        case.ledger_fill_write_sequence = 0

        def timed_confirm(*args, **kwargs):
            case.ledger_fill_write_sequence += 1
            invocation = case.ledger_fill_write_sequence
            started_point = case.record_budget(
                f"ledger fill write #{invocation}", case.guard_deadline, "enter",
            )
            started = time.perf_counter()
            try:
                result = original_confirm(*args, **kwargs)
            except BaseException as exc:
                case.record_budget(
                    f"ledger fill write #{invocation}", case.guard_deadline, "raise",
                    error=type(exc).__name__, code=getattr(exc, "code", None),
                )
                raise
            else:
                case.record_budget(
                    f"ledger fill write #{invocation}", case.guard_deadline, "return",
                    started_monotonic=started_point["monotonic"],
                )
            finally:
                phase_timings.append({
                    "stage": "ledger fill confirmation",
                    "seconds": time.perf_counter() - started,
                })
            return result

        monkeypatch.setattr(app._runtime, "confirm", timed_confirm)

        original_process_pending_fills = app._process_pending_fills
        case.pending_fill_sequence = 0

        def timed_process_pending_fills(*args, **kwargs):
            case.pending_fill_sequence += 1
            invocation = case.pending_fill_sequence
            role = {
                1: "preavailability check",
                2: "primary settlement",
                3: "post-fill same-process idempotency replay",
            }.get(invocation, "additional invocation")
            stage = f"_process_pending_fills #{invocation} {role}"
            started = case.record_budget(stage, case.guard_deadline, "enter")
            try:
                result = original_process_pending_fills(*args, **kwargs)
            except BaseException as exc:
                case.record_budget(
                    stage, case.guard_deadline, "raise",
                    error=type(exc).__name__, code=getattr(exc, "code", None),
                )
                raise
            case.record_budget(
                stage, case.guard_deadline, "return",
                started_monotonic=started["monotonic"],
            )
            return result

        monkeypatch.setattr(app, "_process_pending_fills", timed_process_pending_fills)

        before = app._runtime.read_ledger()
        usage_before = dict(resources.data_usage_status_reader())
        backoff_wait_seconds = 0.0
        if mode == "success":
            sample_source.advance_to(case.clock, TARGET + "T15:31:00+08:00")
            started = time.perf_counter()
            app._process_pending_fills()
            preavailability_seconds = time.perf_counter() - started
            assert app._runtime.read_ledger() == before
            assert case.wire_calls == []
            assert dict(resources.data_usage_status_reader()) == usage_before
            retry = next((row for row in app._evidence_backoff.snapshot()
                          if row["order_id"] == order_id), None)
            retry_seconds = retry["next_retry_seconds"] if retry is not None else 0
            assert type(retry_seconds) is int and 0 <= retry_seconds <= 30, retry
            backoff_started = time.perf_counter()
            if retry_seconds:
                time.sleep(retry_seconds + 0.05)
            backoff_wait_seconds = time.perf_counter() - backoff_started
            sample_source.advance_to(case.clock, TARGET + "T15:36:00+08:00")
        else:
            preavailability_seconds = None
            sample_source.advance_to(case.clock, TARGET + "T15:36:00+08:00")

        started = time.perf_counter()
        app._process_pending_fills()
        settlement_seconds = time.perf_counter() - started
        after = app._runtime.read_ledger()
        order = after["orders"][order_id]
        usage = dict(resources.data_usage_status_reader())
        fill_error = getattr(app, "_fill_errors", {}).get(order_id)
        if mode == "success":
            if order["state"] != "FILLED":
                print("AQ_COLD_DIAGNOSTIC=" + json.dumps({
                    "state": order["state"], "fill_error": fill_error,
                    "terms": {key: order["terms"].get(key) for key in (
                        "target_date", "timing_policy_id", "fill_policy_id",
                        "simulation_closeout_policy_id", "limit_price", "freeze_at",
                    )},
                    "wire_calls": case.wire_calls,
                    "phase_timings": phase_timings, "data_usage": usage,
                    "data_usage_before": usage_before,
                    "data_usage_delta": {
                        key: usage[key] - usage_before[key]
                        for key in ("succeeded_calls", "failed_calls", "indeterminate_calls")
                    },
                    "guard_deadline_monotonic": case.guard_deadline,
                    "budget_checkpoints": case.budget_checkpoints,
                    "storage_boundary": case.storage_boundary,
                    "cash_before": before["cash"], "cash_after": after["cash"],
                    "fills": order.get("fill_progress", {}).get("fills", []),
                    "clock": case.clock.commit_reading().lower.isoformat(),
                    "daily_market_owner": app._daily_pending_fill_market_owner() is not None,
                    "pending_event": getattr(app, "_pending_fill_evidence", {}).get(order_id),
                }, separators=(",", ":")), flush=True)
                raise AssertionError("cold settlement did not fill")
            assert order["reserved_cash"] == "0.00"
            assert len(order["fill_progress"]["fills"]) == 1
            assert order["fill_progress"]["fills"][0]["quantity"] == 100
            assert len(after["lots"]) == 1 and after["lots"][0]["quantity"] == 100
            first_calls = tuple(case.wire_calls)
            app._process_pending_fills()
            replay_after = app._runtime.read_ledger()
            replay_usage = dict(resources.data_usage_status_reader())
            assert replay_after == after
            assert replay_usage == usage
            assert tuple(case.wire_calls) == first_calls
        elif mode in {"timeout", "missing"}:
            assert order["state"] == "ACCEPTED", (order["state"], fill_error)
            assert order["reserved_cash"] != "0.00"
            assert after["lots"] == []
            assert after["cash"] == before["cash"]
            assert order["reserved_cash"] == before["orders"][order_id]["reserved_cash"]
        elif mode == "replay":
            assert order["state"] == "FILLED", fill_error
            assert order["reserved_cash"] == "0.00"
            assert len(order["fill_progress"]["fills"]) == 1
            assert len(after["lots"]) == 1 and after["lots"][0]["quantity"] == 100
            assert case.wire_calls == []
        else:
            raise AssertionError(f"unsupported cold settlement mode: {mode}")

        sample_started = case.record_budget(
            "final ledger and DATA usage sampling", case.guard_deadline, "enter",
        )
        sampled_ledger = app._runtime.read_ledger()
        sampled_usage = dict(resources.data_usage_status_reader())
        sampled_fill_error = getattr(app, "_fill_errors", {}).get(order_id)
        sample_finished = case.record_budget(
            "final ledger and DATA usage sampling", case.guard_deadline, "return",
            started_monotonic=sample_started["monotonic"],
        )
        assert sampled_ledger == after
        assert sampled_usage == usage
        after, usage, fill_error = sampled_ledger, sampled_usage, sampled_fill_error
        order = after["orders"][order_id]

        guard_start = getattr(case, "guard_start_checkpoint", None)
        guard_finish = getattr(case, "guard_finish_checkpoint", None)
        source_guard_elapsed = (
            guard_finish["monotonic"] - guard_start["monotonic"]
            if guard_start is not None and guard_finish is not None else None
        )
        total_elapsed_end_monotonic = budget_clock.sample_monotonic()
        total_elapsed = (
            total_elapsed_end_monotonic - guard_start["monotonic"]
            if guard_start is not None else budget_clock.elapsed
        )

        return {
            "mode": mode,
            "open_seconds": open_seconds,
            "preavailability_seconds": preavailability_seconds,
            "backoff_wait_seconds": backoff_wait_seconds,
            "settlement_seconds": settlement_seconds,
            # Preserve the original end-to-end budget-clock endpoint. It runs
            # through fill replay and final ledger/DATA sampling; it is not the
            # source guard duration.
            "guard_elapsed_seconds": total_elapsed,
            "total_elapsed_seconds": total_elapsed,
            "total_elapsed_end_monotonic": total_elapsed_end_monotonic,
            "source_guard_elapsed_seconds": source_guard_elapsed,
            "source_guard_finish_event": (
                guard_finish.get("event") if guard_finish is not None else None
            ),
            "guard_limit_seconds": acquisition.ROUND_SECONDS,
            "guard_deadline_monotonic": case.guard_deadline,
            "budget_checkpoints": case.budget_checkpoints,
            "storage_boundary": case.storage_boundary,
            "final_sample_boundary": {
                "enter": sample_started, "return": sample_finished,
            },
            "runtime_receipt_publication_return": getattr(
                case, "runtime_receipt_publication_return", None,
            ),
            "runtime_acquisition_return": getattr(
                case, "runtime_acquisition_return", None,
            ),
            "order_state": order["state"],
            "ledger_version": after["version"],
            "reserved_cash": order["reserved_cash"],
            "cash": after["cash"],
            "fills": order.get("fill_progress", {}).get("fills", []),
            "lots": after["lots"],
            "wire_calls": case.wire_calls,
            "fill_error": fill_error,
            "data_usage": usage,
            "data_usage_before": usage_before,
            "data_usage_delta": {
                key: usage[key] - usage_before[key]
                for key in ("succeeded_calls", "failed_calls", "indeterminate_calls")
            },
            "phase_timings": phase_timings,
        }
    finally:
        if bootstrap is not None:
            bootstrap.close()
        lease.close()
        monkeypatch.undo()


def _run_cold_daily_process(profile, order_id, *, mode, initial_at, envelopes):
    project = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
    encoded = base64.b64encode(json.dumps([
        [base64.b64encode(key).decode("ascii"), base64.b64encode(value).decode("ascii")]
        for key, value in envelopes.items()
    ]).encode("utf-8")).decode("ascii")
    source = (
        "import json; from test_paper_v2_two_symbol_daily import _cold_daily_settlement_child; "
        "print('AQ_COLD_RESULT=' + json.dumps(_cold_daily_settlement_child(), separators=(',', ':')))"
    )

    def progress_rows(output):
        if isinstance(output, bytes):
            output = output.decode("utf-8", errors="replace")
        rows = []
        for line in (output or "").splitlines():
            if not line.startswith("AQ_COLD_PROGRESS="):
                continue
            try:
                rows.append(json.loads(line.split("=", 1)[1]))
            except json.JSONDecodeError:
                continue
        return rows

    def wire_monitor_state(rows):
        monitor_rows = [
            row for row in rows
            if row.get("wire_probe") == "AQ_WIRE_MONITOR_V2"
            and row.get("wire_check_id") is not None
        ]
        if not monitor_rows:
            return {
                "observation": "no local-event monitor marker",
                "by_category": {"source_authorization": {}, "lease": {}, "scheduler": {}},
                "most_recent_unreturned_call": None,
                "wire_segments": [],
                "wire_event_sequence": [],
                "wire_call_sequence": [],
            }
        ordered_check_ids = list(dict.fromkeys(
            row["wire_check_id"] for row in monitor_rows
        ))
        segments_by_check_id = {}
        sequenced_rows = []
        for offline_sequence, row in enumerate(monitor_rows, 1):
            check_id = row["wire_check_id"]
            segment = segments_by_check_id.setdefault(check_id, {
                "wire_check_id": check_id,
                "start_sequence": offline_sequence,
                "armed_sequence": None,
                "state_sequence": None,
                "monitor_event_count": 0,
                "first_monotonic": row.get("monotonic"),
                "last_monotonic": row.get("monotonic"),
            })
            segment["monitor_event_count"] += 1
            segment["last_monotonic"] = row.get("monotonic")
            if row.get("event") == "armed":
                segment["armed_sequence"] = offline_sequence
            elif row.get("event") == "state":
                segment["state_sequence"] = offline_sequence
            sequenced = dict(row)
            sequenced["offline_sequence"] = offline_sequence
            sequenced_rows.append(sequenced)
        wire_segments = [
            {
                **segment,
                "status": "closed at state" if segment["state_sequence"] is not None
                else "open; no state marker",
            }
            for segment in segments_by_check_id.values()
        ]
        completed_check_ids = {
            row["wire_check_id"] for row in monitor_rows
            if row.get("event") == "state"
        }
        active_check_ids = [
            check_id for check_id in ordered_check_ids
            if check_id not in completed_check_ids
        ]
        selected_check_id = (
            active_check_ids[-1] if active_check_ids else ordered_check_ids[-1]
        )
        rows = [
            row for row in rows
            if row.get("wire_probe") == "AQ_WIRE_MONITOR_V2"
            and row.get("wire_check_id") == selected_check_id
        ]
        wire_event_sequence = [
            row for row in sequenced_rows
            if row.get("wire_check_id") == selected_check_id
        ]
        wire_call_by_key = {}
        wire_call_sequence = []

        def ensure_wire_call(active, *, observed_sequence, observed_from):
            key = (
                active.get("thread_id"), active.get("target"),
                active.get("invocation"),
            )
            call = wire_call_by_key.get(key)
            if call is None:
                call = {
                    "offline_call_sequence": len(wire_call_sequence) + 1,
                    "thread_id": active.get("thread_id"),
                    "target": active.get("target"),
                    "implementation": active.get("implementation"),
                    "invocation": active.get("invocation"),
                    "first_observed_sequence": observed_sequence,
                    "first_observed_from": observed_from,
                    "started_monotonic": active.get("started_monotonic"),
                    "transitions": [],
                    "status": active.get("phase", "in progress"),
                }
                wire_call_by_key[key] = call
                wire_call_sequence.append(call)
            call["last_observed_sequence"] = observed_sequence
            return call

        for row in wire_event_sequence:
            event = row.get("event")
            sequence = row["offline_sequence"]
            if event == "watch":
                checkpoint = {
                    "monotonic": row.get("monotonic"),
                    "deadline_monotonic": row.get("deadline_monotonic"),
                    "remaining_seconds": row.get("remaining_seconds"),
                    "watch_index": row.get("watch_index"),
                }
                for active in row.get("outstanding", ()):
                    call = ensure_wire_call(
                        active, observed_sequence=sequence,
                        observed_from="active-call watch snapshot",
                    )
                    call["last_checkpoint"] = checkpoint
                    call["status"] = active.get("phase", "in progress")
                continue
            if event == "scope_raise":
                for active in row.get("scope_unwound_calls", ()):
                    call = ensure_wire_call(
                        active, observed_sequence=sequence,
                        observed_from="wire-scope exception marker",
                    )
                    call["transitions"].append({
                        "offline_sequence": sequence,
                        "event": "scope_raise",
                        "monotonic": row.get("monotonic"),
                        "deadline_monotonic": row.get("deadline_monotonic"),
                        "remaining_seconds": row.get("remaining_seconds"),
                        "phase": active.get("phase"),
                    })
                    call["status"] = "scope_raise"
                    call["ended_monotonic"] = row.get("monotonic")
                continue
            target = row.get("probe_target")
            invocation = row.get("invocation")
            thread_id = row.get("thread_id")
            if target is None or invocation is None or thread_id is None:
                continue
            active = {
                "thread_id": thread_id,
                "target": target,
                "implementation": row.get("implementation"),
                "invocation": invocation,
                "started_monotonic": row.get("started_monotonic"),
                "phase": row.get("phase", "in progress"),
            }
            if event in {"enter", "resume", "yield", "return", "raise"}:
                call = ensure_wire_call(
                    active, observed_sequence=sequence,
                    observed_from="local-event row",
                )
                call["transitions"].append({
                    "offline_sequence": sequence,
                    "event": event,
                    "monitor_event": row.get("monitor_event"),
                    "monotonic": row.get("monotonic"),
                    "deadline_monotonic": row.get("deadline_monotonic"),
                    "remaining_seconds": row.get("remaining_seconds"),
                    "phase": row.get("phase"),
                })
                if event in {"return", "raise"}:
                    call["status"] = event
                    call["ended_monotonic"] = row.get("monotonic")
                elif event == "yield":
                    call["status"] = "yielded"
                else:
                    call["status"] = "in progress"
        unreturned_calls = [
            call for call in wire_call_sequence
            if call["status"] not in {"return", "raise", "scope_raise"}
        ]
        most_recent_unreturned_call = max(
            unreturned_calls,
            key=lambda call: call.get("last_observed_sequence", 0),
            default=None,
        )
        category_by_target = {}
        implementation_by_target = {}
        latest_by_target = {}
        running = {}
        yielded = {}
        latest_watch = None
        completed_state = next((
            row for row in reversed(rows)
            if row.get("wire_probe") == "AQ_WIRE_MONITOR_V2"
            and row.get("event") == "state"
        ), None)
        for row in rows:
            if row.get("wire_probe") != "AQ_WIRE_MONITOR_V2":
                continue
            if row.get("event") == "armed":
                category_by_target.update(row.get("target_categories", {}))
                implementation_by_target.update(row.get("target_methods", {}))
                continue
            if row.get("event") == "watch":
                latest_watch = row
                continue
            target = row.get("probe_target")
            if target is None:
                continue
            category_by_target[target] = row.get(
                "category", category_by_target.get(target, "unknown"),
            )
            invocation = row.get("invocation")
            key = (target, invocation)
            event = row.get("event")
            latest_by_target[target] = row
            if event in {"enter", "resume"}:
                yielded.pop(key, None)
                running[key] = row
            elif event == "yield":
                running.pop(key, None)
                yielded[key] = row
            elif event in {"return", "raise"}:
                running.pop(key, None)
                yielded.pop(key, None)

        def grouped(target_rows):
            result = {"source_authorization": {}, "lease": {}, "scheduler": {}}
            for label, row in target_rows.items():
                category = row.get("category", category_by_target.get(label, "unknown"))
                result.setdefault(category, {})[label] = row
            return result

        if completed_state is not None:
            states = completed_state.get("targets", {})
            return {
                "observation": "wire check exited; full local-event counters",
                "wire_check_id": selected_check_id,
                "wire_segments": wire_segments,
                "wire_event_sequence": wire_event_sequence,
                "wire_call_sequence": wire_call_sequence,
                "by_category": grouped(states),
                "most_recent_unreturned_call": completed_state.get(
                    "most_recent_unreturned_call",
                ) or most_recent_unreturned_call,
            }

        if latest_watch is not None:
            return {
                "observation": "periodic local-event state while a target call remained active",
                "wire_check_id": selected_check_id,
                "wire_segments": wire_segments,
                "wire_event_sequence": wire_event_sequence,
                "wire_call_sequence": wire_call_sequence,
                "by_category": grouped(latest_watch.get("targets", {})),
                "most_recent_unreturned_call": latest_watch.get(
                    "most_recent_unreturned_call",
                ) or most_recent_unreturned_call,
            }

        sampled = {}
        for label, category in category_by_target.items():
            latest = latest_by_target.get(label)
            if latest is None:
                sampled[label] = {
                    "category": category, "status": "not reached",
                    "implementation": implementation_by_target.get(label),
                    "entries_observed": 0, "returns_observed": 0,
                }
                continue
            key = (label, latest.get("invocation"))
            if key in running:
                status = "in progress"
                latest = running[key]
            elif key in yielded:
                status = "yielded"
                latest = yielded[key]
            elif latest.get("event") == "raise":
                status = "raised"
            elif latest.get("event") == "return":
                status = "returned at last emitted sample"
            else:
                status = "last sampled event: " + str(latest.get("event"))
            sampled[label] = {
                "category": category, "status": status,
                "implementation": latest.get(
                    "implementation", implementation_by_target.get(label),
                ),
                "invocation": latest.get("invocation"),
                "entries_observed": latest.get("entries"),
                "returns_observed": latest.get("returns"),
                "raises_observed": latest.get("raises"),
                "last_event": latest.get("event"),
                "monotonic": latest.get("monotonic"),
                "deadline_monotonic": latest.get("deadline_monotonic"),
                "remaining_seconds": latest.get("remaining_seconds"),
                "sampling_limit_may_hide_later_calls": (
                    latest.get("invocation", 0)
                    >= {"source_authorization": 4, "lease": 6, "scheduler": 6}.get(category, 0)
                ),
            }
        active_rows = list(running.values())
        most_recent = max(active_rows, key=lambda row: row.get("monotonic", float("-inf"))) if active_rows else None
        return {
            "observation": "bounded local-event samples; full counters require state marker",
            "wire_check_id": selected_check_id,
            "wire_segments": wire_segments,
            "wire_event_sequence": wire_event_sequence,
            "wire_call_sequence": wire_call_sequence,
            "by_category": grouped(sampled),
            "most_recent_unreturned_call": most_recent_unreturned_call or most_recent,
        }

    with tempfile.TemporaryDirectory(prefix="aq-cold-child-") as isolation_dir:
        isolation_dir = os.path.abspath(isolation_dir)
        safe_names = ("PATH", "SYSTEMROOT", "WINDIR")
        child_env = {name: os.environ[name] for name in safe_names if name in os.environ}
        child_env.update({
            "APPDATA": isolation_dir,
            "LOCALAPPDATA": isolation_dir,
            "USERPROFILE": isolation_dir,
            "TEMP": isolation_dir,
            "TMP": isolation_dir,
            "HOME": isolation_dir,
            "PYTHONPATH": os.pathsep.join((os.path.join(project, "src"), os.path.join(project, "tests"))),
            "PYTHONNOUSERSITE": "1",
            "PYTHONDONTWRITEBYTECODE": "1",
            "AQ_NEXT_DATA_DIR": isolation_dir,
            "AQ_COLD_ISOLATION_ROOT": isolation_dir,
            "AQ_COLD_PROFILE": str(profile),
            "AQ_COLD_ORDER_ID": order_id,
            "AQ_COLD_MODE": mode,
            "AQ_COLD_INITIAL_AT": initial_at,
            "AQ_COLD_ENVELOPES_B64": encoded,
        })
        try:
            # subprocess.run drains both pipes with communicate; flushed child
            # progress markers remain available if its fixed timeout expires.
            completed = subprocess.run(
                [sys.executable, "-c", source], cwd=project, env=child_env,
                capture_output=True, text=True, timeout=180, check=False,
            )
        except subprocess.TimeoutExpired as exc:
            rows = progress_rows(exc.stdout)
            last_marker = rows[-1] if rows else None
            wire_state = wire_monitor_state(rows)
            last_completed = next((
                row for row in reversed(wire_state["wire_event_sequence"])
                if row.get("event") == "return"
            ), None)
            if last_completed is None:
                last_completed = next((
                    row for row in reversed(rows)
                    if row.get("wire_probe") != "AQ_WIRE_MONITOR_V2"
                    and row.get("event") == "return"
                ), None)
            first_not_returned = wire_state["most_recent_unreturned_call"]
            if first_not_returned is None:
                first_not_returned = next((
                    row for row in reversed(rows)
                    if row.get("event") == "enter"
                    and str(row.get("stage", "")).endswith("request before")
                ), last_marker)

            def captured_text(output):
                if isinstance(output, bytes):
                    return output.decode("utf-8", errors="replace")
                return output or ""

            raise AssertionError("AQ_COLD_TIMEOUT_DIAGNOSTIC=" + json.dumps({
                "command": exc.cmd,
                "timeout_seconds": exc.timeout,
                "last_successful_boundary": last_completed,
                "first_not_returned_boundary": first_not_returned,
                "wire_subchecks": wire_state["by_category"],
                "most_recent_unreturned_wire_call": wire_state["most_recent_unreturned_call"],
                "remaining_seconds_at_last_marker": (
                    None if last_marker is None else last_marker.get("remaining_seconds")
                ),
                "last_marker": last_marker,
                "captured_child_stdout": captured_text(exc.stdout),
                "captured_child_stderr": captured_text(exc.stderr),
            }, separators=(",", ":"))) from exc
    print("AQ_COLD_CHILD_CAPTURE=" + json.dumps({
        "mode": mode,
        "stdout": completed.stdout,
        "stderr": completed.stderr,
    }, separators=(",", ":")), flush=True)
    if completed.returncode != 0:
        diagnostic = next((line.split("=", 1)[1] for line in completed.stdout.splitlines()
                           if line.startswith("AQ_COLD_DIAGNOSTIC=")), None)
        rows = progress_rows(completed.stdout)
        last_marker = rows[-1] if rows else None
        wire_state = wire_monitor_state(rows)
        if diagnostic is not None:
            raise AssertionError("cold child failed; last_marker="
                                 + json.dumps(last_marker, separators=(",", ":"))
                                 + "; wire_subchecks="
                                 + json.dumps(wire_state["by_category"], separators=(",", ":"))
                                 + "; diagnostic=" + diagnostic)
        raise AssertionError(
            "cold child failed; last_marker="
            + json.dumps(last_marker, separators=(",", ":"))
            + "; wire_subchecks="
            + json.dumps(wire_state["by_category"], separators=(",", ":"))
            + "; output=" + (completed.stderr[-2500:] or completed.stdout[-2500:])
        )
    result_lines = [line[len("AQ_COLD_RESULT="):] for line in completed.stdout.splitlines()
                    if line.startswith("AQ_COLD_RESULT=")]
    assert len(result_lines) == 1, completed.stdout
    result = json.loads(result_lines[0])
    print("AQ_COLD_RESULT_SUMMARY=" + json.dumps({
        "guard_deadline_monotonic": result.get("guard_deadline_monotonic"),
        "guard_elapsed_seconds": result.get("guard_elapsed_seconds"),
        "total_elapsed_seconds": result.get("total_elapsed_seconds"),
        "total_elapsed_end_monotonic": result.get("total_elapsed_end_monotonic"),
        "source_guard_elapsed_seconds": result.get("source_guard_elapsed_seconds"),
        "source_guard_finish_event": result.get("source_guard_finish_event"),
        "runtime_receipt_publication_return": result.get(
            "runtime_receipt_publication_return",
        ),
        "runtime_acquisition_return": result.get("runtime_acquisition_return"),
        "final_sample_boundary": result.get("final_sample_boundary"),
        "budget_checkpoints": result.get("budget_checkpoints"),
        "storage_boundary": result.get("storage_boundary"),
        "phase_timings": result.get("phase_timings"),
        "data_usage_before": result.get("data_usage_before"),
        "data_usage": result.get("data_usage"),
        "data_usage_delta": result.get("data_usage_delta"),
        "order_state": result.get("order_state"),
        "reserved_cash": result.get("reserved_cash"),
        "fills": result.get("fills"),
        "lots": result.get("lots"),
    }, separators=(",", ":")), flush=True)
    return result


def _d_day_validation_probe(case):
    """Observe only the low-frequency validation code objects on this thread."""
    import inspect
    import sys
    import threading
    from collections import defaultdict
    from time import monotonic

    from aq_next.daily_scope_source import (
        _DailyScopeSourceView, _ORDER_SELECTOR, _order_owners,
        current_daily_scope_source_view, daily_manual_preset_context,
    )
    from aq_next.data.paper_market_data import ObservedPaperMarketData
    from aq_next.paper_application import PaperApplication
    from aq_next.paper_runtime_qualification import _RuntimeQualificationOwner
    from aq_next.paper_runtime_resources import PaperRuntimeResources
    from aq_next.paper_scheduler import PaperScheduler
    from aq_next.persistence.profile_lease import ProfileLease

    monitoring = getattr(sys, "monitoring", None)
    if monitoring is None:
        raise AssertionError("Python 3.12 sys.monitoring is unavailable")
    runtime_type = type(case.app._runtime)
    coordinator_fence_type = type(case.app._runtime._coordinator)
    raw_coordinator = getattr(
        case.app._runtime._coordinator, "_coordinator",
        case.app._runtime._coordinator,
    )
    coordinator_type = type(raw_coordinator)

    def original(owner, name):
        return inspect.unwrap(getattr(owner, name))

    specs = [
        ("app.preview", original(PaperApplication, "preview_manual_order")),
        ("app.confirm", original(PaperApplication, "confirm_manual_order_preview")),
        ("app.active_binding", PaperApplication._manual_order_active_binding),
        ("app.active_binding_locked", PaperApplication._manual_order_active_binding_locked),
        ("app.daily_context", PaperApplication._manual_order_daily_context),
        ("app.preset_context", PaperApplication._manual_order_preset_context),
        ("app.daily_exit_selection", PaperApplication._manual_order_daily_exit_selection),
        ("app.admission", PaperApplication._assert_manual_order_admission),
        ("app.replay_lookup", PaperApplication._manual_order_exact_confirmation_replay),
        ("app.preview_record", PaperApplication._manual_order_preview_record_for_command),
        ("runtime.preview", original(runtime_type, "preview_manual_order")),
        ("runtime.confirm", original(runtime_type, "confirm_manual_order_preview")),
        ("runtime.daily_scope", original(runtime_type, "_manual_daily_scope_source_scope")),
        ("qualification.manual_admission",
         _RuntimeQualificationOwner.assert_personal_manual_order_admission),
        ("lease.assert_owner", ProfileLease.assert_owner),
        ("lease.operation", original(ProfileLease, "operation")),
        ("coordinator.fence_confirm", original(coordinator_fence_type, "confirm_manual_order_preview")),
        ("coordinator.confirm", original(coordinator_type, "confirm_manual_order_preview")),
        ("coordinator.confirm_current", original(coordinator_type, "_confirm_manual_order_preview_current")),
        ("coordinator.preview_current", original(coordinator_type, "_manual_preview_current")),
        ("coordinator.submit", original(coordinator_type, "submit_manual_order")),
        ("coordinator.commit_guard", original(coordinator_type, "_manual_preview_commit_guard")),
        ("coordinator.manual_plan", original(coordinator_type, "_manual_plan")),
        ("app.order_context", original(PaperApplication, "_resolve_daily_scope_order_context")),
        ("scheduler.read_verified", PaperScheduler._read_verified),
        ("scheduler.status", PaperScheduler.status),
        ("scheduler.order_owners", _order_owners),
        ("scheduler.order_selector", _ORDER_SELECTOR),
        ("source.current_scope_view", current_daily_scope_source_view),
        ("source.view_assert_current", original(_DailyScopeSourceView, "assert_current")),
        ("source.daily_preset_context", daily_manual_preset_context),
        ("source.manual_resources_digest",
         PaperRuntimeResources.daily_manual_resources_scope_digest),
        ("source.rights_revalidate",
         ObservedPaperMarketData.revalidate_qualification_source_rights),
    ]
    labels_by_code = defaultdict(list)
    for label, function in specs:
        code = getattr(function, "__code__", None)
        if code is not None:
            if label not in labels_by_code[code]:
                labels_by_code[code].append(label)
    codes = tuple(labels_by_code)
    if not codes:
        raise AssertionError("no D-day validation code objects were available")
    tool_id = next((candidate for candidate in range(6)
                    if monitoring.get_tool(candidate) is None), None)
    if tool_id is None:
        raise AssertionError("no free sys.monitoring tool id")

    thread_id = threading.get_ident()
    phase = {"value": "preview"}
    deadline = {"monotonic": None}

    def fresh_counts():
        return {
            "entries": 0, "returns": 0,
            "elapsed_seconds": 0.0, "max_call_seconds": 0.0,
        }

    counters = {
        label: {
            name: {
                region: fresh_counts()
                for region in ("outside_confirm_current", "confirm_current")
            }
            for name in ("preview", "confirm")
        }
        for labels in labels_by_code.values() for label in labels
    }
    active = {label: [] for label in counters}
    confirm_current_depth = 0
    sequence = defaultdict(int)
    emitted = defaultdict(int)
    unmatched_returns = []
    callback_bindings = []
    enabled_codes = []
    started = False

    def emit(label, edge, call, now, elapsed=None):
        key = (label, call["phase"], call["region"], edge)
        emitted[key] += 1
        if emitted[key] > 2:
            return
        deadline_mono = deadline["monotonic"]
        row = {
            "phase": call["phase"], "region": call["region"],
            "target": label, "event": edge,
            "invocation": call["invocation"], "monotonic": round(now, 6),
            "remaining_seconds": (
                round(deadline_mono - now, 3) if deadline_mono is not None else None
            ),
        }
        if elapsed is not None:
            row["call_elapsed_seconds"] = round(elapsed, 6)
        print("AQ_DDAY_VALIDATION_TRACE=" + json.dumps(row, separators=(",", ":")), flush=True)

    def on_start(code, _instruction_offset):
        nonlocal confirm_current_depth
        if threading.get_ident() != thread_id:
            return
        now = monotonic()
        labels = labels_by_code[code]
        current_call = "coordinator.confirm_current" in labels
        inside_current = confirm_current_depth > 0 or current_call
        region = "confirm_current" if phase["value"] == "confirm" and inside_current else "outside_confirm_current"
        for label in labels:
            sequence[label] += 1
            call = {
                "invocation": sequence[label], "started": now,
                "phase": phase["value"], "region": region,
            }
            active[label].append(call)
            counters[label][call["phase"]][region]["entries"] += 1
            emit(label, "enter", call, now)
        if current_call:
            confirm_current_depth += 1

    def on_exit(code, edge):
        nonlocal confirm_current_depth
        if threading.get_ident() != thread_id:
            return
        now = monotonic()
        labels = labels_by_code[code]
        for label in labels:
            if not active[label]:
                unmatched_returns.append({"edge": edge, "target": label})
                continue
            call = active[label].pop()
            elapsed = max(0.0, now - call["started"])
            counts = counters[label][call["phase"]][call["region"]]
            counts["returns"] += 1
            counts["elapsed_seconds"] += elapsed
            counts["max_call_seconds"] = max(counts["max_call_seconds"], elapsed)
            emit(label, edge, call, now, elapsed)
        if "coordinator.confirm_current" in labels:
            confirm_current_depth = max(0, confirm_current_depth - 1)

    def on_return(code, _instruction_offset, _retval):
        on_exit(code, "return")

    def start():
        nonlocal started
        monitoring.use_tool_id(tool_id, "aq-dday-local-boundary")
        monitoring.set_events(tool_id, 0)
        for event_name, callback in (("PY_START", on_start), ("PY_RETURN", on_return)):
            event = getattr(monitoring.events, event_name, None)
            if event is None:
                raise AssertionError("sys.monitoring lacks local " + event_name)
            monitoring.register_callback(tool_id, event, callback)
            callback_bindings.append((event, callback))
        event_mask = monitoring.events.PY_START | monitoring.events.PY_RETURN
        for code in codes:
            monitoring.set_local_events(tool_id, code, event_mask)
            enabled_codes.append(code)
        started = True
        print("AQ_DDAY_VALIDATION_TRACE=" + json.dumps({
            "event": "armed", "monitor": "sys.monitoring.set_local_events",
            "global_events": "none", "checked_thread_id": thread_id,
            "local_code_objects": len(codes), "phase": phase["value"],
        }, separators=(",", ":")), flush=True)

    def stop():
        if not started:
            return
        for code in enabled_codes:
            monitoring.set_local_events(tool_id, code, 0)
        monitoring.set_events(tool_id, 0)
        for event, _callback in callback_bindings:
            monitoring.register_callback(tool_id, event, None)
        monitoring.free_tool_id(tool_id)
        summary = {
            label: values for label, values in counters.items()
        }
        outstanding = {
            label: [call["invocation"] for call in calls]
            for label, calls in active.items() if calls
        }
        print("AQ_DDAY_VALIDATION_SUMMARY=" + json.dumps({
            "checked_thread_id": thread_id, "counters": summary,
            "outstanding": outstanding,
            "unmatched_returns": unmatched_returns,
        }, separators=(",", ":")), flush=True)

    return {
        "start": start,
        "stop": stop,
        "set_phase": lambda value: phase.__setitem__("value", value),
        "set_deadline": lambda value: deadline.__setitem__("monotonic", value),
    }


def _accept_and_pause_d_day_order(
    case, personal_task_clock, *, command_key="AQ-COLD-DAY-ACCEPT",
    diagnostic_probe=False,
):
    from datetime import datetime
    import hashlib
    from time import monotonic

    from test_personal_manual_order import (
        _enable as enable_personal_manual,
        _persist_controlled_manual_scheduler_round,
    )
    from test_paper_application_manual_preview import (
        _confirm_request, _paper_preview_request,
    )

    started = monotonic()

    def mark(phase):
        print("AQ_DDAY_PROGRESS=" + json.dumps({
            "phase": phase,
            "elapsed_seconds": round(monotonic() - started, 3),
        }, sort_keys=True), flush=True)

    mark("start")
    enable_personal_manual(case)
    mark("personal-admission-enabled")
    personal_task_clock.advance_to(case.clock, DAY + "T16:30:00+08:00")
    round_key = _persist_controlled_manual_scheduler_round(case)
    assert case.app._scheduler.current_round_key(case.clock.commit_reading()) == round_key
    mark("scheduler-round-persisted")
    prepared = case.resources._prepare_personal_listing_observation(
        application=case.app, profile_lease=case.lease,
        assert_current=case.app._assert_manual_order_admission,
        assert_wait_current=case.app._assert_manual_order_admission,
    )
    assert prepared["status"] == "OBSERVED", prepared
    mark("listing-observation-returned")
    _root_snapshot(case)
    mark("root-snapshot-returned")
    probe = _d_day_validation_probe(case) if diagnostic_probe else None
    runtime = case.app._runtime
    session_store = runtime._session_store
    assert session_store is not None
    manual_ledger_key = "manual-" + hashlib.sha256(
        command_key.encode("utf-8"),
    ).hexdigest()
    ledger_before = runtime.read_ledger()
    assert session_store.load_control_receipt(
        action="MANUAL_ORDER", control_key=command_key,
    ) is None
    command_before = runtime._ledger.command_receipt(manual_ledger_key)
    assert command_before["status"] == "ABSENT", command_before
    if probe is not None:
        probe["start"]()
    try:
        shown = case.app.preview_manual_order(request=_paper_preview_request(
            case.app, command_key, "SUBMIT", instrument_id="CN.SH.600000",
            side="BUY", quantity=100, limit_price="10.05",
        ))
    except BaseException:
        if probe is not None:
            probe["stop"]()
        raise
    assert shown["status"] == "PREVIEW_READY", shown
    mark("preview-ready")
    preview_expires_at = datetime.fromisoformat(shown["expires_at"])
    clock_before_confirm = case.clock.commit_reading()
    remaining_before_confirm = (
        preview_expires_at - clock_before_confirm.upper
    ).total_seconds()
    print("AQ_DDAY_CONFIRM_BOUNDARY=" + json.dumps({
        "stage": "before",
        "elapsed_seconds": round(monotonic() - started, 3),
        "preview_remaining_seconds": round(remaining_before_confirm, 3),
    }, sort_keys=True), flush=True)
    confirmation = _confirm_request(shown, command_key)
    confirm_started = monotonic()
    if probe is not None:
        probe["set_deadline"](confirm_started + remaining_before_confirm)
        probe["set_phase"]("confirm")
    mark("confirmation-started")
    try:
        accepted = dict(case.app.confirm_manual_order_preview(
            request=confirmation,
        ))
        confirm_returned = monotonic()
    finally:
        if probe is not None:
            probe["stop"]()
    clock_after_confirm = case.clock.commit_reading()
    remaining_after_confirm = (
        preview_expires_at - clock_after_confirm.upper
    ).total_seconds()
    print("AQ_DDAY_CONFIRM_BOUNDARY=" + json.dumps({
        "stage": "returned",
        "elapsed_seconds": round(confirm_returned - started, 3),
        "call_elapsed_seconds": round(confirm_returned - confirm_started, 3),
        "preview_remaining_seconds": round(remaining_after_confirm, 3),
        "status": accepted.get("status"),
        "error_code": accepted.get("error_code"),
    }, sort_keys=True), flush=True)
    assert accepted["status"] == "ACCEPTED", accepted
    mark("first-confirmation-accepted")
    receipt = accepted["operation_receipt"]
    order_id = receipt["order_id"]
    state = runtime.read_ledger()
    order = state["orders"][order_id]
    assert order["state"] == "ACCEPTED"
    assert order["terms"]["target_date"] == TARGET
    assert order["reserved_cash"] != "0.00"
    assert len(state["orders"]) == len(ledger_before["orders"]) + 1
    reserved_before = {
        key for key, item in ledger_before["orders"].items()
        if item["reserved_cash"] != "0.00"
    }
    reserved_after = {
        key for key, item in state["orders"].items()
        if item["reserved_cash"] != "0.00"
    }
    assert reserved_after - reserved_before == {order_id}
    assert len(reserved_after) == len(reserved_before) + 1
    assert state["lots"] == ledger_before["lots"]
    assert order["fill_progress"]["fills"] == []
    session_receipt = session_store.load_control_receipt(
        action="MANUAL_ORDER", control_key=command_key,
    )
    assert session_receipt == receipt
    session_rows = session_store.load()[1]
    matching_session_rows = [
        row for row in session_rows
        if row[0] == "control:MANUAL_ORDER:" + command_key
    ]
    assert len(matching_session_rows) == 1
    assert matching_session_rows[0][1] == "CONTROL"
    command_receipt = runtime._ledger.command_receipt(manual_ledger_key)
    assert command_receipt["status"] == "COMMITTED", command_receipt
    assert command_receipt["result"] == receipt
    assert command_receipt["result"]["order_id"] == order_id
    mark("ledger-and-session-receipts-verified")

    case.app.control("AQ-COLD-DAY-PAUSE", "PAUSE")
    assert runtime.read_ledger()["new_enabled"] is False
    mark("paused")
    paused_ledger = runtime.read_ledger()
    session_rows_before_replay = session_store.load()
    command_receipt_before_replay = runtime._ledger.command_receipt(
        manual_ledger_key,
    )
    replayed = dict(case.app.confirm_manual_order_preview(request=confirmation))
    assert replayed["status"] == "ACCEPTED", replayed
    assert replayed == accepted
    assert runtime.read_ledger() == paused_ledger
    assert session_store.load() == session_rows_before_replay
    assert session_store.load_control_receipt(
        action="MANUAL_ORDER", control_key=command_key,
    ) == receipt
    assert runtime._ledger.command_receipt(manual_ledger_key) == command_receipt_before_replay
    mark("same-key-replay-no-change")
    print("AQ_DDAY_RECEIPT=" + json.dumps({
        "command_key": command_key,
        "ledger_command_status": command_receipt["status"],
        "session_receipt_matches_ledger": session_receipt == receipt,
        "same_key_replay_matches": replayed == accepted,
        "order_id": order_id,
        "reserved_order_count": len(reserved_after),
    }, sort_keys=True), flush=True)
    return order_id


def test_d_day_order_is_accepted_once_and_session_receipt_replays(
    daily_case, personal_task_clock,
):
    """A fresh D-day account commits one reservation and one Session receipt."""
    _accept_and_pause_d_day_order(daily_case, personal_task_clock)


def test_d_day_manual_confirmation_boundary_probe(daily_case, personal_task_clock):
    """Measure the preview/confirm inner validation boundaries on a new account."""
    _accept_and_pause_d_day_order(
        daily_case, personal_task_clock,
        command_key="AQ-DAY-CONFIRM-PROBE-20261127-R4",
        diagnostic_probe=True,
    )


def test_daily_order_fills_once_in_next_day_os_process_and_cold_replay(
    daily_case, personal_task_clock, original_boundary_fixture,
):
    """Accepted D-day order survives pause/close and settles after D+1 RAW capture."""
    case = daily_case
    import hashlib

    command_suffix = hashlib.sha256(
        str(case.lease.profile_root.resolve()).encode("utf-8"),
    ).hexdigest()[:24]
    order_id = _accept_and_pause_d_day_order(
        case, personal_task_clock,
        command_key="AQ-DAY-D1-ACCEPT-" + command_suffix,
    )
    profile = case.lease.profile_root
    case.bootstrap.close()
    case.lease.close()

    first = _run_cold_daily_process(
        profile, order_id, mode="success", initial_at=TARGET + "T15:30:00+08:00",
        envelopes=original_boundary_fixture,
    )
    assert first["order_state"] == "FILLED"
    assert first["reserved_cash"] == "0.00"
    assert len(first["fills"]) == 1 and first["fills"][0]["quantity"] == 100
    assert len(first["lots"]) == 1 and first["lots"][0]["quantity"] == 100
    assert first["guard_limit_seconds"] == 120
    assert 0 < first["source_guard_elapsed_seconds"] < first["guard_limit_seconds"]
    assert first["source_guard_finish_event"] == "return"
    assert first["guard_elapsed_seconds"] == first["total_elapsed_seconds"]
    assert first["total_elapsed_seconds"] >= first["source_guard_elapsed_seconds"]
    assert len(first["wire_calls"]) == 2
    assert {(call[0], call[2]) for call in first["wire_calls"]} == {
        ("RAW", TARGET), ("RESEARCH_ADJUSTED", TARGET),
    }
    checkpoints = first["budget_checkpoints"]

    def budget_point(stage, event):
        return next(
            row for row in checkpoints
            if row.get("stage") == stage and row.get("event") == event
        )

    guard_finish = budget_point("guard.finish", "return")
    receipt_publish = budget_point("runtime acquisition receipt publication", "return")
    runtime_return = budget_point("runtime daily acquisition", "return")
    ledger_write = budget_point("ledger fill write #1", "return")
    replay_fill = budget_point(
        "_process_pending_fills #3 post-fill same-process idempotency replay", "return",
    )
    sample_end = first["final_sample_boundary"]["return"]
    assert guard_finish["monotonic"] < receipt_publish["monotonic"]
    assert checkpoints.index(receipt_publish) < checkpoints.index(runtime_return)
    assert receipt_publish["monotonic"] <= runtime_return["monotonic"]
    assert receipt_publish["deadline_monotonic"] == first["guard_deadline_monotonic"]
    assert receipt_publish["remaining_seconds"] > 0
    assert runtime_return["remaining_seconds"] > 0
    assert runtime_return["monotonic"] < ledger_write["monotonic"]
    assert ledger_write["monotonic"] < replay_fill["monotonic"]
    assert replay_fill["monotonic"] < sample_end["monotonic"]
    assert sample_end["monotonic"] <= first["total_elapsed_end_monotonic"]
    assert first["storage_boundary"]["stage"] == "snapshot import/storage boundary"
    assert first["storage_boundary"]["event"] == "return"
    assert any(
        row["stage"] == "snapshot validation and import"
        for row in first["phase_timings"]
    )
    assert first["data_usage"]["succeeded_calls"] == (
        first["data_usage_before"]["succeeded_calls"] + 2
    )
    assert first["data_usage"]["failed_calls"] == first["data_usage_before"]["failed_calls"]
    assert first["data_usage"]["indeterminate_calls"] == (
        first["data_usage_before"]["indeterminate_calls"]
    )
    print("AQ-COLD-DPLUS1-PHASES=" + json.dumps(first["phase_timings"], sort_keys=True))
    print("AQ-COLD-DPLUS1-BUDGET=" + json.dumps({
        "guard_deadline_monotonic": first["guard_deadline_monotonic"],
        "checkpoints": first["budget_checkpoints"],
        "storage_boundary": first["storage_boundary"],
    }, sort_keys=True))

    replay = _run_cold_daily_process(
        profile, order_id, mode="replay", initial_at=TARGET + "T15:30:00+08:00",
        envelopes=original_boundary_fixture,
    )
    assert replay["order_state"] == "FILLED"
    assert replay["ledger_version"] == first["ledger_version"]
    assert replay["cash"] == first["cash"]
    assert replay["fills"] == first["fills"]
    assert replay["lots"] == first["lots"]
    assert replay["wire_calls"] == []
    # Evaluate the original end-to-end 120-second benchmark only after the
    # independent cold-process replay evidence has been checked.
    assert first["total_elapsed_seconds"] < first["guard_limit_seconds"]
    assert first["total_elapsed_seconds"] < 180


@pytest.mark.parametrize("mode", ["timeout", "missing"])
def test_daily_order_cold_settlement_fails_closed_on_timeout_or_missing_bar(
    daily_case, personal_task_clock, original_boundary_fixture, mode,
):
    case = daily_case
    order_id = _accept_and_pause_d_day_order(
        case, personal_task_clock,
        command_key=f"AQ-DAY-D1-{mode.upper()}-20261127-R8",
    )
    profile = case.lease.profile_root
    case.bootstrap.close()
    case.lease.close()

    result = _run_cold_daily_process(
        profile, order_id, mode=mode, initial_at=TARGET + "T15:30:00+08:00",
        envelopes=original_boundary_fixture,
    )
    assert result["order_state"] == "ACCEPTED"
    assert result["reserved_cash"] != "0.00"
    assert result["lots"] == []
    assert result["data_usage"].get("reserved_calls", 0) == 0
    if mode == "timeout":
        assert result["guard_limit_seconds"] == 120
        assert result["source_guard_elapsed_seconds"] >= 120
        assert result["total_elapsed_seconds"] >= 120
        assert result["total_elapsed_seconds"] < 180
        assert result["guard_elapsed_seconds"] == result["total_elapsed_seconds"]
        assert result["fill_error"] == "ANALYSIS_SOURCE_REFRESH_EXPIRED"
        assert result["data_usage"]["indeterminate_calls"] == (
            result["data_usage_before"]["indeterminate_calls"] + 1
        )
        assert result["data_usage"]["succeeded_calls"] == result["data_usage_before"]["succeeded_calls"]
        assert result["data_usage"]["failed_calls"] == result["data_usage_before"]["failed_calls"]
        assert len(result["wire_calls"]) == 1 and result["wire_calls"][0][0] == "RAW", result
    else:
        assert result["source_guard_elapsed_seconds"] < 120
        assert result["total_elapsed_seconds"] < 120
        assert result["guard_elapsed_seconds"] == result["total_elapsed_seconds"]
        assert result["fill_error"] is not None
        assert result["wire_calls"] == [["RAW", "CN.SH.600000", TARGET]], result
        assert result["data_usage"]["succeeded_calls"] == result["data_usage_before"]["succeeded_calls"]
        assert result["data_usage"]["failed_calls"] == result["data_usage_before"]["failed_calls"]
        assert result["data_usage"]["indeterminate_calls"] == (
            result["data_usage_before"]["indeterminate_calls"] + 1
        )


pytestmark = [
    pytest.mark.parametrize("personal_task_clock", [DAY + "T16:26:00+08:00"], indirect=True),
    pytest.mark.parametrize("personal_source", [{
        "mode": PERSONAL_LOCAL_RESEARCH, "local_model": True, "model_grant": True,
        "acquisition": True, "official_listing": True, "symbols": list(SYMBOLS),
    }], indirect=True),
]


@pytest.fixture
def daily_case(personal_task_case, monkeypatch):
    case = personal_task_case
    app = case.app
    assert app.spec.account_configuration_schema == "AQN-PAPER-ACCOUNT-CONFIG/7"
    assert app.spec.symbols == SYMBOLS
    assert app._scheduler_thread is app._research_thread is app._source_thread is None
    assert app._runtime_qualified_capability is None
    assert app.personal_research_admission()["status"] == "ADMISSIBLE"
    app.control("controlled-two-daily-operator-pause", "PAUSE")
    resumed = app.control("controlled-two-daily-operator-resume", "RESUME")
    assert resumed["research_mode"] == "PERSONAL_CURRENT_RESEARCH"
    assert resumed["scheduler"]["plan_state"] == "ACTIVE"
    assert app._runtime.read_ledger()["new_enabled"] is True

    # The original Bootstrap-issued listing provider needs its controlled
    # directory observation to precede the controlled D decision clock.
    import test_free_four_board_directory as directory_fixture

    monkeypatch.setattr(directory_fixture, "NOW", datetime.fromisoformat(DAY + "T16:25:00+08:00"))
    listing = case.resources._prepare_personal_listing_observation(
        application=app, profile_lease=case.lease,
        assert_current=case.resources.personal_research_policy_assert_current,
        assert_wait_current=case.lease.assert_owner,
    )
    assert listing["status"] == "OBSERVED"
    for purpose in ("DAILY_PAPER_FACTS", "MODEL_QUALIFICATION", "DAILY_FINANCIAL_INPUT", "DAILY_LISTING_FACTS"):
        right = _issue(case, purpose=purpose)
        assert set(right.symbols) == set(SYMBOLS)
    case.wire_calls = _install_wire_captures(case, monkeypatch)

    def unexpected_model_call(*_args, **_kwargs):
        pytest.fail("this boundary must not send any model request")

    factory = case.resources.research_team_runner_factory
    assert factory is not None, case.resources.research_team_readiness
    for client in factory._route_clients.values():
        monkeypatch.setattr(client, "_opener", unexpected_model_call)
    return case


def _root_snapshot(case, *, target=None):
    arguments = (
        {"daily_range": (target, target)} if target is not None
        else {"include_listing_facts": True, "include_financials": True}
    )
    snapshot = daily_source.acquire_daily_snapshot_from_runtime(
        case.market, SimpleNamespace(task_key="CONTROLLED-ROOT-TWO-NAME-OBSERVATION-" + (target or DAY)),
        symbols=SYMBOLS, **arguments,
    )
    receipt = validate_daily_snapshot_acquisition(case.market, snapshot, instrument_ids=INSTRUMENTS)
    assert receipt.scope == INSTRUMENTS
    if target is None:
        assert receipt.listing_scope == receipt.financial_scope == INSTRUMENTS
        assert receipt is validate_daily_listing_snapshot_acquisition(case.market, snapshot, instrument_ids=INSTRUMENTS)
        assert receipt is validate_daily_financial_snapshot_acquisition(case.market, snapshot, instrument_ids=INSTRUMENTS)
    return snapshot


def test_common_daily_source_has_two_independent_names_and_keeps_d_plus_one_completion(
    daily_case, personal_task_clock,
):
    """Actual Source receipts, not a result/acceptance or a D+1 fill."""
    from aq_next.data.paper_daily_market_data import build_daily_open_bar
    from aq_next.data.paper_market_data import PaperMarketDataError

    case = daily_case
    app = case.app
    ledger_before = app._runtime.read_ledger()
    scheduler_before = app._scheduler._read_verified()["head"]
    source = _root_snapshot(case)
    assert [source.raw_bar(item, date.fromisoformat(DAY)).close
            for item in INSTRUMENTS] == [Decimal("10.00"), Decimal("20.00")]
    calls_after_d = tuple(case.wire_calls)
    assert len(calls_after_d) == 6 and set(calls_after_d) == {
        (basis, instrument, DAY)
        for instrument in INSTRUMENTS for basis in ("RAW", "RESEARCH_ADJUSTED")
    } | {("FINANCIAL", "sh.600000", 3), ("FINANCIAL", "sz.000001", 3)}

    # A target opening price cannot be inferred from D's close or queried
    # before the completion of the D+1 daily bar. This is not an order.
    personal_task_clock.advance_to(case.clock, TARGET + "T15:34:10+08:00")
    with pytest.raises(PaperMarketDataError, match="^PAPER_DAILY_ACQUISITION_RANGE_INVALID$"):
        _root_snapshot(case, target=TARGET)
    assert tuple(case.wire_calls) == calls_after_d
    personal_task_clock.advance_to(case.clock, TARGET + "T15:35:10+08:00")
    target_snapshot = _root_snapshot(case, target=TARGET)
    assert target_snapshot.content_hash != source.content_hash
    cold = case.resources.snapshot_store.load_imported_snapshot(
        target_snapshot.content_hash, knowledge_cutoff=target_snapshot.knowledge_cutoff,
    )
    receipts = [
        build_daily_open_bar(cold, instrument_id=item, trading_day=TARGET, observed_at=case.clock.commit_reading())
        for item in INSTRUMENTS
    ]
    assert [row.instrument_id for row in receipts] == list(INSTRUMENTS)
    assert [Decimal(row.open) for row in receipts] == [Decimal("10.03"), Decimal("19.98")]
    assert all(row.trading_day == TARGET and row.received_at <= cold.knowledge_cutoff for row in receipts)
    assert len({row.source_row_digest for row in receipts}) == 2
    assert len(case.wire_calls) == len(calls_after_d) + 4
    assert set(case.wire_calls[len(calls_after_d):]) == {
        (basis, instrument, TARGET)
        for instrument in INSTRUMENTS for basis in ("RAW", "RESEARCH_ADJUSTED")
    }
    assert app._runtime.read_ledger() == ledger_before
    assert app._scheduler._read_verified()["head"] == scheduler_before
