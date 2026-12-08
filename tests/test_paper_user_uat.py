from importlib.util import module_from_spec, spec_from_file_location
from copy import deepcopy
from datetime import datetime
import json
from pathlib import Path
import sys
from types import SimpleNamespace

from aq_next.paper_runtime_resources import PaperRuntimeResourceError

_SPEC = spec_from_file_location(
    "paper_user_uat_driver",
    Path(__file__).resolve().parents[1] / "scripts" / "run_paper_user_uat.py",
)
assert _SPEC is not None and _SPEC.loader is not None
_DRIVER = module_from_spec(_SPEC)
_SPEC.loader.exec_module(_DRIVER)
_full_trade_cycle = _DRIVER._full_trade_cycle
_configuration_symbols = _DRIVER._configuration_symbols
_persist_evidence = _DRIVER._persist_evidence
_slot_for_local_time = _DRIVER._slot_for_local_time
_workbench_checkpoint = _DRIVER._workbench_checkpoint
_unbounded_model_budget = _DRIVER._unbounded_model_budget
_validated_symbols = _DRIVER._validated_symbols
_resume_evidence = _DRIVER._resume_evidence
_resume_preflight = _DRIVER._resume_preflight
_cash_account_identity = _DRIVER._cash_account_identity
_resume_over_product_http = _DRIVER._resume_over_product_http
_bind_resume_identity = _DRIVER._bind_resume_identity
_validate_ledger_continuity = _DRIVER._validate_ledger_continuity
_automation_technical_flow_passed = _DRIVER._automation_technical_flow_passed
_begin_observation_session = _DRIVER._begin_observation_session
_finish_observation_session = _DRIVER._finish_observation_session
_new_acceptance_dimensions = _DRIVER._new_acceptance_dimensions
_record_observed_task = _DRIVER._record_observed_task
_refresh_tracked_linked_orders = _DRIVER._refresh_tracked_linked_orders
_task_observation_fingerprint = _DRIVER._task_observation_fingerprint
_task_summary = _DRIVER._task_summary


def _ledger(*, sell_date="2026-09-25", remaining=0, realized_pnl="-10.00"):
    return {
        "realized_pnl": realized_pnl,
        "orders": {
            "BUY-1": {
                "state": "FILLED",
                "terms": {
                    "instrument_id": "CN.SZ.000001", "side": "BUY",
                    "quantity": 100, "target_date": "2026-09-24",
                },
                "result": {"fees": "5.00"},
            },
            "SELL-1": {
                "state": "FILLED",
                "terms": {
                    "instrument_id": "CN.SZ.000001", "side": "SELL",
                    "quantity": 100, "target_date": sell_date,
                },
                "lot_allocations": [{"lot_id": "BUY-1", "quantity": 100}],
                "result": {"fees": "5.00"},
            },
        },
        "lots": [{
            "order_id": "BUY-1", "instrument_id": "CN.SZ.000001",
            "quantity": remaining, "sellable_date": "2026-09-25",
        }],
    }


def test_symbol_arguments_normalize_to_canonical_instrument_ids():
    assert _validated_symbols(["000001.SZ", "600000.SH"]) == (
        "CN.SZ.000001", "CN.SH.600000",
    )
    assert _configuration_symbols(("CN.SZ.000001", "CN.SH.600000")) == [
        "000001.SZ", "600000.SH",
    ]


def test_symbol_arguments_reject_duplicates_and_non_a_share_ids():
    for values in (["000001.SZ", "CN.SZ.000001"], ["BTC"], [], ["000001.SZ"] * 9):
        try:
            _validated_symbols(values)
        except RuntimeError as exc:
            assert str(exc) == "UAT_SYMBOL_LIST_INVALID"
        else:
            raise AssertionError("invalid symbol set was accepted")


def test_full_trade_cycle_requires_a_filled_t1_sell_allocated_to_filled_buy():
    result = _full_trade_cycle(_ledger(), ("CN.SZ.000001",))
    assert result == {
        "status": "BUY_T1_SELL_FILLED",
        "instrument_id": "CN.SZ.000001",
        "buy_order_ids": ["BUY-1"],
        "sell_order_ids": ["SELL-1"],
        "sellable_date": "2026-09-25",
        "realized_pnl": "-10.00",
        "fees": "10.00",
        "remaining_quantity": 0,
    }


def test_full_trade_cycle_rejects_same_day_sell_even_if_order_says_filled():
    assert _full_trade_cycle(
        _ledger(sell_date="2026-09-24"), ("000001.SZ",)
    )["status"] == "BUY_T1_SELL_NOT_OBSERVED"


def test_full_trade_cycle_requires_flat_positions_and_readable_realized_pnl():
    assert _full_trade_cycle(
        _ledger(remaining=100), ("CN.SZ.000001",)
    )["status"] == "POSITION_REMAINS"
    zero_pnl = _full_trade_cycle(_ledger(realized_pnl="0.00"), ("CN.SZ.000001",))
    assert zero_pnl["status"] == "BUY_T1_SELL_FILLED"
    assert zero_pnl["realized_pnl"] == "0.00"
    assert _full_trade_cycle(
        _ledger(realized_pnl=None), ("CN.SZ.000001",)
    )["status"] == "PNL_OR_FEES_INVALID"


def test_full_trade_cycle_requires_related_orders_to_be_terminal():
    ledger = _ledger()
    ledger["orders"]["SELL-2"] = {
        "state": "ACCEPTED",
        "terms": {
            "instrument_id": "CN.SZ.000001", "side": "SELL",
            "quantity": 100, "target_date": "2026-09-25",
        },
        "lot_allocations": [{"lot_id": "BUY-1", "quantity": 100}],
        "result": None,
    }
    assert _full_trade_cycle(ledger, ("CN.SZ.000001",))["status"] == "RELATED_ORDER_PENDING"


def test_long_running_uat_persists_atomic_progress_checkpoints(tmp_path):
    target = tmp_path / "profile" / "real-clock-paper-uat.json"
    _persist_evidence(target, {"progress_status": "WAITING", "calls": 2})
    assert '"calls": 2' in target.read_text(encoding="utf-8")
    _persist_evidence(target, {"progress_status": "COMPLETE", "calls": 3})
    assert '"progress_status": "COMPLETE"' in target.read_text(encoding="utf-8")
    assert not target.with_name(target.name + ".tmp").exists()


def test_multiday_runner_can_launch_after_close_and_wait_for_next_session():
    now = datetime.fromisoformat("2026-09-24T15:18:00")
    slot, missed = _slot_for_local_time(now, allow_next_session=True)
    assert slot.isoformat() == "2026-09-24T14:45:00"
    assert missed is True
    try:
        _slot_for_local_time(now, allow_next_session=False)
    except RuntimeError as exc:
        assert str(exc) == "INSUFFICIENT_REMAINING_TRADING_SESSION"
    else:
        raise AssertionError("single-session UAT accepted a late launch")


def test_schedule_slot_is_inside_session_and_respects_startup_time():
    early, early_missed = _slot_for_local_time(
        datetime.fromisoformat("2026-09-25T09:15:00"), allow_next_session=True,
    )
    active, active_missed = _slot_for_local_time(
        datetime.fromisoformat("2026-09-25T10:00:00"), allow_next_session=True,
    )
    assert early.isoformat() == "2026-09-25T09:45:00"
    assert early_missed is False
    assert active.isoformat() == "2026-09-25T10:06:00"
    assert active_missed is False


def test_slot_after_real_time_retries_only_the_fixed_ntp_provider(monkeypatch):
    provider_id = _DRIVER.WindowsNtpClock.PROVIDER_ID
    attempts = []
    lower = datetime.fromisoformat("2026-09-24T01:30:00+00:00")

    class Clock:
        PROVIDER_ID = provider_id

        def __init__(self):
            attempts.append("probe")
            if len(attempts) == 1:
                raise PaperRuntimeResourceError("PAPER_TRUSTED_CLOCK_NOT_READY")

        def __call__(self):
            return SimpleNamespace(origin=provider_id, lower=lower)

    monkeypatch.setattr(_DRIVER, "WindowsNtpClock", Clock)
    monkeypatch.setattr(_DRIVER.time, "sleep", lambda _seconds: None)
    sampled, slot, day, missed = _DRIVER._slot_after_real_time(allow_next_session=True)

    assert sampled == lower.isoformat()
    assert (slot, day, missed) == ("09:36:00", "2026-09-24", False)
    assert attempts == ["probe", "probe"]


def test_slot_after_real_time_remains_closed_when_all_ntp_probes_fail(monkeypatch):
    provider_id = _DRIVER.WindowsNtpClock.PROVIDER_ID
    attempts = []

    class Clock:
        PROVIDER_ID = provider_id

        def __init__(self):
            attempts.append("probe")
            raise PaperRuntimeResourceError("PAPER_TRUSTED_CLOCK_NOT_READY")

    monkeypatch.setattr(_DRIVER, "WindowsNtpClock", Clock)
    monkeypatch.setattr(_DRIVER.time, "sleep", lambda _seconds: None)
    try:
        _DRIVER._slot_after_real_time(allow_next_session=True)
    except PaperRuntimeResourceError as exc:
        assert exc.code == "PAPER_TRUSTED_CLOCK_NOT_READY"
    else:
        raise AssertionError("UAT startup used an untrusted clock fallback")
    assert attempts == ["probe", "probe", "probe"]


def test_unbounded_model_budget_applies_only_to_the_isolated_copy():
    saved = {
        "budget_max_calls": 32,
        "budget_total_units": "64",
        "budget_max_request_units": "4",
        "quick_model": "mimo-v2.5",
    }
    actual = _unbounded_model_budget(saved)

    assert actual == {
        "budget_max_calls": 1_000_000,
        "budget_total_units": "4000000",
        "budget_max_request_units": "4",
        "quick_model": "mimo-v2.5",
    }
    assert saved["budget_max_calls"] == 32
    assert saved["budget_total_units"] == "64"


def test_unbounded_model_budget_rejects_invalid_units():
    try:
        _unbounded_model_budget({
            "budget_max_calls": 32,
            "budget_total_units": "64",
            "budget_max_request_units": "NaN",
        })
    except RuntimeError as exc:
        assert str(exc) == "UAT_MODEL_BUDGET_CONFIGURATION_INVALID"
    else:
        raise AssertionError("invalid unit budget was accepted")


def test_workbench_checkpoint_persists_readiness_without_provider_secrets():
    state = {
        "stage": "ENGINEERING_VALIDATION",
        "user_paper_uat": "NOT_READY",
        "readiness": {"model": True, "data": True, "clock": False},
        "application": {"status": "NOT_READY", "reasons": ["TRUSTED_CLOCK_NOT_READY"]},
        "scheduler": {
            "plan_state": "ACTIVE", "worker_status": "RUNNING",
            "next_run_at": "2026-09-28T14:45:00+08:00",
        },
        "broker_enabled": False,
        "live_enabled": False,
        "settings": {"api_key": "must-not-be-copied"},
    }
    summary = _workbench_checkpoint(state)

    assert summary == {
        "schema": "AQN-UAT-WORKBENCH-CHECKPOINT/1",
        "stage": "ENGINEERING_VALIDATION",
        "user_paper_uat": "NOT_READY",
        "application_status": "NOT_READY",
        "application_reasons": ["TRUSTED_CLOCK_NOT_READY"],
        "readiness": {
            "model": True, "data": True, "clock": False, "fill": None, "policy": None,
        },
        "scheduler": {
            "plan_state": "ACTIVE", "worker_status": "RUNNING",
            "next_run_at": "2026-09-28T14:45:00+08:00", "last_task": None,
        },
        "broker_enabled": False,
        "live_enabled": False,
    }
    assert "must-not-be-copied" not in str(summary)


def _resume_fixture(profile: Path):
    symbols = ("CN.SZ.000001", "CN.SH.600000")
    account_id = "paper-account-resume"
    configuration = {
        "account_id": account_id,
        "initial_cash": "100000.00",
        "digest": "c" * 64,
        "symbols": ["000001.SZ", "600000.SH"],
        "model_name": "mimo-v2.5",
        "model_provider_id": "openai-compatible",
        "model_grant_id": "paper-model-grant-resume",
        "model_grant_version": 1,
        "model_account_id": "paper-model-account-resume",
        "strategy_version": "paper-default@1",
        "policy_id": "PAPER_DEFAULT_POLICY",
        "policy_digest": "p" * 64,
        "calendar_id": "PAPER-DEFAULT-CALENDAR",
        "calendar_digest": "k" * 64,
        "schedule_id": "real-clock-uat-2026-09-24",
        "schedule_version": 1,
        "data_binding_id": "PAPER-DEFAULT-DATA",
        "clock_binding_id": "PAPER-DEFAULT-CLOCK",
    }
    common = {
        "broker_enabled": False,
        "live_enabled": False,
        "account_setup": {
            "status": "INITIALIZED",
            "account": {
                "account_id": account_id,
                "initial_cash": "100000.00",
                "cash": "100000.00",
                "available_cash": "100000.00",
                "version": 2,
                "new_enabled": True,
                "tail_enabled": True,
                "read_enabled": True,
                "hard_lock": False,
                "origin": "PAPER_DEFAULT",
                "orders": {},
                "lots": [],
                "realized_pnl": "0.00",
                "policy_bindings": {},
                "calendar_bindings": {},
                "timing_pending": [],
            },
        },
        "account_configuration": {"status": "CONFIGURED", "configuration": configuration},
        "account_assembly": {
            "status": "ASSEMBLED",
            "assembly": {
                "account_id": account_id,
                "initial_cash": "100000.00",
                "configuration_digest": configuration["digest"],
                "digest": "a" * 64,
                "schedule_id": configuration["schedule_id"],
                "schedule_version": 1,
            },
        },
        "assembled_runtime": {
            "assembled": True,
            "account_id": account_id,
            "configuration_digest": configuration["digest"],
            "symbols": configuration["symbols"],
            "broker_enabled": False,
            "live_enabled": False,
        },
        "model_settings": {
            "enabled": True,
            "api_key_set": True,
            "quick_model": "mimo-v2.5",
        },
    }
    before = {
        **deepcopy(common),
        "application": {
            "status": "NOT_READY", "mode": "PAPER",
            "broker_capability": False, "live_capability": False,
        },
    }
    opened = {
        **deepcopy(common),
        "application": {
            "status": "READY", "mode": "PAPER", "reasons": [],
            "broker_capability": False, "live_capability": False,
            "paper_order_capability": {"submit": True, "fill": True, "live_submit": False},
            "scheduler_worker": {"enabled": True, "running": True, "last_error": None},
        },
        "readiness": {name: True for name in ("model", "data", "clock", "fill", "policy")},
        "runtime": {
            "mode": "PAPER",
            "ledger_capability": True,
            "broker_capability": False,
            "live_capability": False,
            "ledger": {
                "account_id": account_id,
                "version": 2,
                "origin": "PAPER_DEFAULT",
                "initial_cash": "100000.00",
                "cash": "100000.00",
                "available_cash": "100000.00",
                "realized_pnl": "0.00",
                "orders": {},
                "lots": [],
                "read_enabled": True,
                "new_enabled": True,
                "tail_enabled": True,
                "hard_lock": False,
                "timing_pending": [],
            },
        },
        "scheduler": {
            "plan_state": "ACTIVE",
            "process_state": "RUNNING",
            "worker_status": "WAITING",
            "next_run_at": "2026-09-28T14:45:00+08:00",
            "last_task": None,
        },
    }
    evidence = {
        "schema": "AQN-REAL-CLOCK-PAPER-UAT/1",
        "driver_sha256": "d" * 64,
        "profile": str(profile.resolve()),
        "model_name": "mimo-v2.5",
        "symbols": list(symbols),
        "acceptance_target": "BUY_T1_SELL_AND_RESTART",
        "mode": "PAPER",
        "broker_capability": False,
        "live_capability": False,
        "real_submission": False,
        "progress_status": "WAITING_FOR_NATURAL_BUY_T1_SELL",
        "latest_workbench": {"scheduler": {"plan_state": "ACTIVE"}},
        "post_task_ledger": {
            "version": 2,
            "initial_cash": "100000.00",
            "cash": "100000.00",
            "available_cash": "100000.00",
            "realized_pnl": "0.00",
            "orders": {},
            "lots": [],
            "broker_capability": False,
            "live_capability": False,
        },
    }
    return symbols, evidence, before, opened


def test_resume_evidence_binds_exact_profile_symbols_and_safe_paper_mode(tmp_path):
    profile = tmp_path / "profile"
    profile.mkdir()
    symbols, evidence, _, _ = _resume_fixture(profile)
    out = tmp_path / "real-clock-paper-uat.json"
    out.write_text(json.dumps(evidence), encoding="utf-8")

    loaded = _resume_evidence(out, profile.resolve(), symbols, "BUY_T1_SELL_AND_RESTART")
    assert loaded["driver_sha256"] == "d" * 64

    for field, value, code in (
        ("profile", str(tmp_path / "foreign"), "UAT_RESUME_PROFILE_MISMATCH"),
        ("symbols", ["CN.SZ.000002"], "UAT_RESUME_SYMBOL_MISMATCH"),
        ("acceptance_target", "ONE_NATURAL_CYCLE", "UAT_RESUME_TARGET_MISMATCH"),
        ("real_submission", True, "UAT_RESUME_UNSAFE_MODE"),
    ):
        changed = deepcopy(evidence)
        changed[field] = value
        out.write_text(json.dumps(changed), encoding="utf-8")
        try:
            _resume_evidence(out, profile.resolve(), symbols, "BUY_T1_SELL_AND_RESTART")
        except RuntimeError as exc:
            assert str(exc) == code
        else:
            raise AssertionError(f"unsafe resume evidence accepted: {field}")


def test_bound_resume_reads_full_configured_symbols_from_evidence_and_config_including_bj(tmp_path):
    profile = tmp_path / "profile"
    profile.mkdir()
    symbols = tuple(f"CN.SH.{value:06d}" for value in range(1, 5419)) + ("CN.BJ.430047",)
    _old_symbols, evidence, before, _opened = _resume_fixture(profile)
    configuration = before["account_configuration"]["configuration"]
    configuration["symbols"] = _configuration_symbols(symbols)
    before["assembled_runtime"]["symbols"] = list(configuration["symbols"])
    evidence["symbols"] = list(symbols)
    out = tmp_path / "real-clock-paper-uat.json"
    out.write_text(json.dumps(evidence), encoding="utf-8")

    loaded = _resume_evidence(
        out, profile.resolve(), None, "BUY_T1_SELL_AND_RESTART",
    )
    identity = _resume_preflight(before, loaded, symbols)
    assert len(identity["symbols"]) == 5_419
    assert identity["symbols"][-1] == "CN.BJ.430047"

    bad_runtime = deepcopy(before)
    bad_runtime["assembled_runtime"]["symbols"][-1] = "430048.BJ"
    try:
        _resume_preflight(bad_runtime, loaded, symbols)
    except RuntimeError as exc:
        assert str(exc) == "UAT_RESUME_ASSEMBLED_RUNTIME_MISMATCH"
    else:
        raise AssertionError("bound evidence was accepted against a different assembled symbol set")


def test_adopt_cli_omits_symbol_arguments_and_reads_them_from_original_config(monkeypatch, tmp_path):
    captured = {}

    def controlled_run(_profile, _source, **kwargs):
        captured.update(kwargs)
        return {
            "user_paper_uat": "NOT_READY",
            "acceptance_dimensions": {
                "automated_technical_flow": {"status": "NOT_READY"},
            },
        }

    monkeypatch.setattr(_DRIVER, "run", controlled_run)
    monkeypatch.setattr(sys, "argv", [
        "run_paper_user_uat.py", "--profile", str(tmp_path / "profile"),
        "--out", str(tmp_path / "evidence.json"), "--require-buy-sell",
        "--adopt-configured", "--expected-account-id", "controlled-account",
    ])
    assert _DRIVER.main() == 1
    assert captured["symbols"] is None


def test_resume_preflight_rejects_incomplete_or_mismatched_assembled_profile(tmp_path):
    symbols, evidence, before, _ = _resume_fixture(tmp_path / "profile")
    identity = _resume_preflight(before, evidence, symbols)
    assert identity["account_id"] == "paper-account-resume"
    assert identity["account_type"] == "PAPER_CASH"
    assert "account_type" not in before["account_setup"]["account"]

    changes = []
    bad = deepcopy(before)
    bad["account_configuration"]["status"] = "UNCONFIGURED"
    changes.append((bad, "UAT_RESUME_CONFIGURATION_INVALID"))
    bad = deepcopy(before)
    bad["account_assembly"]["assembly"]["configuration_digest"] = "f" * 64
    changes.append((bad, "UAT_RESUME_ASSEMBLY_MISMATCH"))
    bad = deepcopy(before)
    bad["model_settings"]["api_key_set"] = False
    changes.append((bad, "UAT_RESUME_MODEL_BINDING_NOT_READY"))
    bad = deepcopy(before)
    bad["application"]["broker_capability"] = True
    changes.append((bad, "UAT_RESUME_UNSAFE_MODE"))
    bad = deepcopy(before)
    bad["account_setup"]["account"].update({
        "account_type": "PAPER_CREDIT",
        "execution_status": "CREDIT_NOT_CONNECTED",
        "credit_capability_status": "CONTRACT_ONLY_NOT_CONNECTED",
    })
    changes.append((bad, "UAT_RESUME_ACCOUNT_IDENTITY_INVALID"))
    bad = deepcopy(before)
    bad["account_setup"]["account"]["origin"] = "UNKNOWN"
    changes.append((bad, "UAT_RESUME_ACCOUNT_IDENTITY_INVALID"))
    bad = deepcopy(before)
    bad["account_setup"]["account"]["account_type"] = "PAPER_CASH"
    changes.append((bad, "UAT_RESUME_ACCOUNT_IDENTITY_INVALID"))
    for state, code in changes:
        try:
            _resume_preflight(state, evidence, symbols)
        except RuntimeError as exc:
            assert str(exc) == code
        else:
            raise AssertionError(f"invalid assembled profile accepted: {code}")


def test_resume_identity_requires_proven_history_and_rejects_prior_mismatch(tmp_path):
    symbols, evidence, before, _ = _resume_fixture(tmp_path / "profile")
    identity = _resume_preflight(before, evidence, symbols)

    try:
        _bind_resume_identity(evidence, identity)
    except RuntimeError as exc:
        assert str(exc) == "UAT_RESUME_IDENTITY_HISTORY_UNPROVEN"
    else:
        raise AssertionError("unbound historical identity was accepted")
    assert "resume_identity" not in evidence
    assert _bind_resume_identity(
        evidence, identity, history_proven=True,
    ) == "REGISTERED_CURRENT_RUN"
    assert _bind_resume_identity(evidence, identity) == "VERIFIED_EXISTING"
    assert evidence["resume_identity"]["historical_identity_proven"] is True
    assert evidence["resume_identity"]["acceptance_scope"] == "CURRENT_RUN_FULL_HISTORY"
    recorded = deepcopy(evidence["resume_identity"])

    for field, replacement in (
        ("account_id", "paper-account-foreign"),
        ("configuration_digest", "x" * 64),
        ("assembly_digest", "y" * 64),
        ("model_grant_id", "paper-model-grant-foreign"),
        ("strategy_version", "paper-default@2"),
        ("calendar_digest", "z" * 64),
        ("schedule_id", "foreign-schedule"),
    ):
        changed = deepcopy(identity)
        changed[field] = replacement
        try:
            _bind_resume_identity(evidence, changed)
        except RuntimeError as exc:
            assert str(exc) == "UAT_RESUME_IDENTITY_MISMATCH"
        else:
            raise AssertionError(f"changed persistent identity was accepted: {field}")
        assert evidence["resume_identity"] == recorded

    changed = deepcopy(identity)
    changed["calendar_digest"] = "z" * 64
    legacy_continuation = {"continuations": [{"identity": changed}]}
    try:
        _bind_resume_identity(legacy_continuation, identity)
    except RuntimeError as exc:
        assert str(exc) == "UAT_RESUME_CONTINUATION_IDENTITY_MISMATCH"
    else:
        raise AssertionError("mismatched continuation identity was accepted")
    assert "resume_identity" not in legacy_continuation


def test_ledger_continuity_requires_same_version_projection_and_valid_order_evolution():
    terms = {
        "instrument_id": "CN.SZ.000001", "side": "BUY", "quantity": 100,
        "target_date": "2026-09-24",
    }
    prior = {
        "account_id": "paper-account-resume",
        "version": 2,
        "origin": "PAPER_DEFAULT",
        "initial_cash": "100000.00",
        "cash": "90000.00",
        "available_cash": "90000.00",
        "realized_pnl": "0.00",
        "orders": {"BUY-1": {"state": "ACCEPTED", "terms": terms}},
        "lots": [],
        "read_enabled": True,
        "new_enabled": True,
        "tail_enabled": True,
        "hard_lock": False,
        "timing_pending": [],
        "broker_capability": False,
        "live_capability": False,
    }
    same = deepcopy(prior)
    _validate_ledger_continuity(prior, same)
    same["cash"] = "100000.00"
    try:
        _validate_ledger_continuity(prior, same)
    except RuntimeError as exc:
        assert str(exc) == "UAT_RESUME_LEDGER_SAME_VERSION_CHANGED"
    else:
        raise AssertionError("same ledger version accepted a changed projection")

    advanced = deepcopy(prior)
    advanced["version"] = 3
    advanced["orders"]["BUY-1"] = {
        "state": "FILLED", "terms": deepcopy(terms), "result": {"fees": "5.00"},
    }
    _validate_ledger_continuity(prior, advanced)
    advanced["orders"]["BUY-1"]["terms"]["quantity"] = 200
    try:
        _validate_ledger_continuity(prior, advanced)
    except RuntimeError as exc:
        assert str(exc) == "UAT_RESUME_ORDER_TERMS_CHANGED"
    else:
        raise AssertionError("advanced ledger rewrote immutable order terms")

    invalid_state = deepcopy(prior)
    invalid_state["orders"]["BUY-1"]["state"] = "AWAITING_EVIDENCE"
    regressed = deepcopy(invalid_state)
    regressed["version"] = 3
    regressed["orders"]["BUY-1"]["state"] = "ACCEPTED"
    try:
        _validate_ledger_continuity(invalid_state, regressed)
    except RuntimeError as exc:
        assert str(exc) == "UAT_RESUME_ORDER_STATE_INVALID"
    else:
        raise AssertionError("invalid order state regression was accepted")

    terminal = deepcopy(advanced)
    terminal["orders"]["BUY-1"]["terms"] = deepcopy(terms)
    terminal_prior = deepcopy(terminal)
    terminal_prior["version"] = 3
    terminal["version"] = 4
    terminal["orders"]["BUY-1"]["result"]["fees"] = "0.00"
    try:
        _validate_ledger_continuity(terminal_prior, terminal)
    except RuntimeError as exc:
        assert str(exc) == "UAT_RESUME_TERMINAL_ORDER_CHANGED"
    else:
        raise AssertionError("terminal order mutation was accepted")


def test_resume_uses_only_product_open_and_keeps_existing_active_state(tmp_path):
    symbols, evidence, before, opened = _resume_fixture(tmp_path / "profile")
    _bind_resume_identity(
        evidence, _resume_preflight(before, evidence, symbols), history_proven=True,
    )

    class Http:
        def __init__(self):
            self.states = [before, opened]
            self.posts = []

        def get(self, path):
            assert path == "/api/workbench"
            return self.states.pop(0)

        def post(self, action, payload):
            self.posts.append((action, payload))
            if action == "open_paper_application":
                return {"status": "READY", "host_origin": "OPENED_NOW"}
            raise AssertionError(f"resume attempted forbidden mutation: {action}")

    http = Http()
    continued_state, record = _resume_over_product_http(
        http, evidence, symbols, 1
    )

    assert [action for action, _ in http.posts] == ["open_paper_application"]
    assert record["recovered"]["real_submission"] is False
    assert record["identity_status"] == "VERIFIED_EXISTING"
    assert continued_state["runtime"]["ledger"]["version"] == 2


def test_resume_preserves_deferred_open_and_uses_restricted_active_only_start(tmp_path):
    symbols, evidence, before, opened = _resume_fixture(tmp_path / "profile")
    _bind_resume_identity(
        evidence, _resume_preflight(before, evidence, symbols), history_proven=True,
    )
    deferred = deepcopy(opened)
    deferred["application"]["status"] = "NOT_READY"
    deferred["application"]["reasons"] = ["MODEL_CAPABILITY_NOT_READY"]
    deferred["readiness"]["model"] = False

    class Http:
        def __init__(self):
            self.states = [before, deferred, opened]
            self.posts = []

        def get(self, path):
            assert path == "/api/workbench"
            return deepcopy(self.states.pop(0))

        def post(self, action, payload):
            self.posts.append((action, deepcopy(payload)))
            if action == "open_paper_application":
                return {"status": "NOT_READY", "host_origin": "OPENED_NOW"}
            if action == "start_paper_application":
                return {
                    "status": "STARTED",
                    "active_only": True,
                    "steps": {"model_readiness": {"status": "READY"}},
                }
            raise AssertionError(f"resume attempted unexpected action: {action}")

    http = Http()
    recovered, record = _resume_over_product_http(http, evidence, symbols, 7)
    assert record["open"] == {"status": "NOT_READY", "host_origin": "OPENED_NOW"}
    assert record["open_recovered"]["application_status"] == "NOT_READY"
    assert record["recovery_start"] == {
        "status": "STARTED", "active_only": True, "model_readiness": "READY",
    }
    assert record["recovered"]["application_status"] == "READY"
    assert recovered["application"]["status"] == "READY"
    assert [action for action, _ in http.posts] == [
        "open_paper_application", "start_paper_application",
    ]
    assert http.posts[1][1]["active_only"] is True


def test_resume_identity_mismatch_is_rejected_before_any_product_post(tmp_path):
    symbols, evidence, before, _ = _resume_fixture(tmp_path / "profile")
    identity = _resume_preflight(before, evidence, symbols)
    wrong = deepcopy(identity)
    wrong["configuration_digest"] = "x" * 64
    evidence["resume_identity"] = {
        "schema": "AQN-UAT-RESUME-IDENTITY/1",
        "identity": wrong,
        "historical_identity_proven": True,
        "acceptance_scope": "CURRENT_RUN_FULL_HISTORY",
        "baseline_status": "NOT_REQUIRED",
    }

    class Http:
        def __init__(self):
            self.posts = []

        def get(self, path):
            assert path == "/api/workbench"
            return before

        def post(self, action, payload):
            self.posts.append((action, payload))
            raise AssertionError("identity mismatch reached product mutation")

    http = Http()
    try:
        _resume_over_product_http(http, evidence, symbols, 1)
    except RuntimeError as exc:
        assert str(exc) == "UAT_RESUME_IDENTITY_MISMATCH"
    else:
        raise AssertionError("mismatched identity was accepted")
    assert http.posts == []

    _, continuation_evidence, continuation_before, _ = _resume_fixture(
        tmp_path / "continuation-profile"
    )
    continuation_identity = _resume_preflight(
        continuation_before, continuation_evidence, symbols,
    )
    wrong_continuation = deepcopy(continuation_identity)
    wrong_continuation["calendar_digest"] = "z" * 64
    continuation_evidence["continuations"] = [{"identity": wrong_continuation}]

    class ContinuationHttp(Http):
        def get(self, path):
            assert path == "/api/workbench"
            return continuation_before

    continuation_http = ContinuationHttp()
    try:
        _resume_over_product_http(
            continuation_http, continuation_evidence, symbols, 2,
        )
    except RuntimeError as exc:
        assert str(exc) == "UAT_RESUME_CONTINUATION_IDENTITY_MISMATCH"
    else:
        raise AssertionError("mismatched continuation identity was accepted")
    assert continuation_http.posts == []


def test_open_only_diagnostic_reuses_registered_continuation_identity_guard(tmp_path):
    symbols, evidence, before, _opened = _resume_fixture(tmp_path / "profile")
    identity = _resume_preflight(before, evidence, symbols)
    _bind_resume_identity(evidence, identity, history_proven=True)
    mismatched = deepcopy(identity)
    mismatched["calendar_digest"] = "x" * 64
    evidence["continuations"] = [{"identity": mismatched}]

    class Http:
        def __init__(self):
            self.posts = []

        def get(self, _path):
            return before

        def post(self, action, payload):
            self.posts.append((action, payload))
            raise AssertionError("diagnostic opened after continuation identity mismatch")

    http = Http()
    try:
        _DRIVER._open_resume_diagnostic_over_product_http(http, evidence, symbols, 2)
    except RuntimeError as exc:
        assert str(exc) == "UAT_RESUME_CONTINUATION_IDENTITY_MISMATCH"
    else:
        raise AssertionError("diagnostic accepted a mismatched earlier continuation")
    assert http.posts == []


def test_resume_does_not_revoke_an_existing_pause_or_call_start(tmp_path):
    symbols, evidence, before, opened = _resume_fixture(tmp_path / "profile")
    _bind_resume_identity(
        evidence, _resume_preflight(before, evidence, symbols), history_proven=True,
    )
    opened["scheduler"]["plan_state"] = "PAUSED"

    class Http:
        def __init__(self):
            self.states = [before, opened]
            self.posts = []

        def get(self, _path):
            return self.states.pop(0)

        def post(self, action, _payload):
            self.posts.append(action)
            if action == "open_paper_application":
                return {"status": "READY", "host_origin": "OPENED_NOW"}
            raise AssertionError("paused profile reached start")

    http = Http()
    try:
        _resume_over_product_http(http, evidence, symbols, 1)
    except RuntimeError as exc:
        assert str(exc) == "UAT_RESUME_SCHEDULER_NOT_ACTIVE"
    else:
        raise AssertionError("paused profile was resumed")
    assert http.posts == ["open_paper_application"]


def test_resume_rejects_runtime_with_real_submit_authority_before_start(tmp_path):
    symbols, evidence, before, opened = _resume_fixture(tmp_path / "profile")
    _bind_resume_identity(
        evidence, _resume_preflight(before, evidence, symbols), history_proven=True,
    )
    opened["application"]["paper_order_capability"]["live_submit"] = True

    class Http:
        def __init__(self):
            self.states = [before, opened]
            self.posts = []

        def get(self, _path):
            return self.states.pop(0)

        def post(self, action, _payload):
            self.posts.append(action)
            if action == "open_paper_application":
                return {"status": "READY", "host_origin": "OPENED_NOW"}
            raise AssertionError("unsafe runtime reached start")

    http = Http()
    open_diagnostics = []
    try:
        _resume_over_product_http(
            http, evidence, symbols, 1, open_diagnostic_sink=open_diagnostics.append,
        )
    except RuntimeError as exc:
        assert str(exc) == "UAT_RESUME_RUNTIME_UNSAFE"
    else:
        raise AssertionError("runtime with real-submit authority was resumed")
    assert http.posts == ["open_paper_application"]
    assert open_diagnostics[0]["phase"] == "AFTER_OPEN"
    assert open_diagnostics[0]["application"]["live_submit"] is True


def test_resume_open_only_records_allowlisted_current_state_and_never_recovers(monkeypatch, tmp_path):
    symbols, template_evidence, before, ready = _resume_fixture(tmp_path / "template")

    def ready_state(state):
        return state

    def model_not_ready(state):
        state["application"]["status"] = "NOT_READY"
        state["application"]["reasons"] = ["MODEL_CAPABILITY_NOT_READY"]
        state["readiness"]["model"] = False
        return state

    def data_not_ready(state):
        state["application"]["status"] = "NOT_READY"
        state["application"]["reasons"] = ["REAL_DATA_NOT_READY"]
        state["readiness"]["data"] = False
        return state

    def clock_not_ready(state):
        state["application"]["status"] = "NOT_READY"
        state["application"]["reasons"] = ["TRUSTED_CLOCK_NOT_READY"]
        state["readiness"]["clock"] = False
        state["application"]["clock"] = {
            "trusted": False, "status": "NOT_READY", "code": "TRUSTED_CLOCK_NOT_READY",
            "sample_age_seconds": 91.0, "max_sample_age_seconds": 60.0,
        }
        return state

    def fill_not_ready(state):
        state["application"]["status"] = "NOT_READY"
        state["application"]["reasons"] = ["PAPER_FILL_NOT_READY"]
        state["readiness"]["fill"] = False
        return state

    def worker_fault(state):
        state["application"]["scheduler_worker"]["last_error"] = (
            "PAPER_CLOCK_UNAVAILABLE"
        )
        return state

    def redacted_diagnostic_values(state):
        state["application"]["status"] = "NOT_READY"
        state["application"]["reasons"] = ["private.example.com"]
        state["application"]["scheduler_worker"]["last_error"] = "sk-secret-value"
        state["readiness"]["model"] = False
        return state

    cases = (
        ("ready", ready_state, "READY"),
        ("model", model_not_ready, "NOT_READY"),
        ("data", data_not_ready, "NOT_READY"),
        ("clock", clock_not_ready, "NOT_READY"),
        ("fill", fill_not_ready, "NOT_READY"),
        ("worker", worker_fault, "READY"),
        ("redacted", redacted_diagnostic_values, "NOT_READY"),
    )

    for name, alter_state, expected_status in cases:
        profile = tmp_path / name
        profile.mkdir()
        evidence = deepcopy(template_evidence)
        evidence["profile"] = str(profile.resolve())
        identity = _resume_preflight(before, evidence, symbols)
        _bind_resume_identity(evidence, identity, history_proven=True)
        out = tmp_path / f"{name}-resume-evidence.json"
        out.write_text(json.dumps(evidence), encoding="utf-8")
        opened_state = alter_state(deepcopy(ready))
        activity = {"posts": [], "gets": 0, "closed": False}
        lease = SimpleNamespace(close=lambda: activity.update(lease_closed=True))
        app = SimpleNamespace(close=lambda: activity.update(application_closed=True))

        class FakeHttp:
            def initialize(self):
                return {"/index.html": 200}

            def get(self, path):
                assert path == "/api/workbench"
                activity["gets"] += 1
                return deepcopy(before if activity["gets"] == 1 else opened_state)

            def post(self, action, payload):
                activity["posts"].append((action, deepcopy(payload)))
                assert action == "open_paper_application"
                return {"status": "OPENED", "host_origin": "OPENED_NOW"}

            def close(self):
                activity["closed"] = True

        http = FakeHttp()
        monkeypatch.setattr(_DRIVER.ProfileLease, "acquire", lambda _profile: lease)
        monkeypatch.setattr(_DRIVER, "create_bootstrap_application", lambda _profile, _lease: app)
        monkeypatch.setattr(_DRIVER, "ProductHttp", lambda _app: http)

        result = _DRIVER.run(
            profile, profile, initial_cash="100000.00", max_wait=120,
            symbols=symbols, require_buy_sell=True, out=out,
            resume_existing=True, resume_open_only=True,
        )

        continuation = result["continuations"][-1]
        diagnostic = continuation["open_diagnostic"]
        assert continuation["status"] == "DIAGNOSTIC_ONLY_NOT_RESUMED"
        assert continuation["host_closed_by_driver"] is True
        assert result["progress_status"] == "RESUME_OPEN_DIAGNOSTIC_ONLY_NOT_READY"
        assert result["user_paper_uat"] == "NOT_READY"
        assert result["latest_workbench_current"] is False
        assert result["latest_workbench_observation"]["status"] == "CURRENT_OPEN_DIAGNOSTIC_ONLY"
        assert diagnostic["phase"] == "AFTER_OPEN"
        assert diagnostic["sequence"] == 1
        assert diagnostic["workbench"]["application_status"] == expected_status
        assert diagnostic["ledger"]["account_id"] == "paper-account-resume"
        assert diagnostic["ledger"]["orders_count"] == 0
        assert diagnostic["ledger"]["lots_count"] == 0
        assert activity["posts"] == [("open_paper_application", {
            "command_key": "real-clock-uat-open-diagnostic-1:open",
        })]
        assert activity["gets"] == 2
        assert activity["closed"] is True
        assert activity["application_closed"] is True
        assert activity["lease_closed"] is True
        assert "start_paper_application" not in json.dumps(result)
        assert "must-not-be-recorded" not in json.dumps(diagnostic)
        assert "sk-secret-value" not in json.dumps(diagnostic)
        assert "private.example.com" not in json.dumps(diagnostic)
        if name == "data":
            assert diagnostic["workbench"]["readiness"]["data"] is False
        if name == "clock":
            assert diagnostic["workbench"]["readiness"]["clock"] is False
        if name == "fill":
            assert diagnostic["workbench"]["readiness"]["fill"] is False
        if name == "clock":
            assert diagnostic["application"]["clock"] == {
                "trusted": False,
                "status": "NOT_READY",
                "code": "TRUSTED_CLOCK_NOT_READY",
                "sample_age_seconds": 91.0,
                "max_sample_age_seconds": 60.0,
            }
        if name == "worker":
            assert diagnostic["application"]["scheduler_worker"]["last_error"] == (
                "PAPER_CLOCK_UNAVAILABLE"
            )
        if name == "redacted":
            assert diagnostic["workbench"]["application_reasons"] == ["PRESENT_REDACTED"]
            assert diagnostic["application"]["scheduler_worker"]["last_error"] == (
                "PRESENT_REDACTED"
            )
        assert json.loads(out.read_text(encoding="utf-8"))["continuations"][-1][
            "open_diagnostic"
        ] == diagnostic
    assert _DRIVER._diagnostic_code("sk-secret-value") == "PRESENT_REDACTED"
    assert _DRIVER._diagnostic_code("private.example.com") == "PRESENT_REDACTED"
    assert _DRIVER._diagnostic_code("PAPER_CLOCK_UNAVAILABLE:private.example.com") == (
        "PRESENT_REDACTED"
    )


def test_scoped_automation_flow_accepts_natural_hold_without_claiming_user_acceptance():
    ledger = _ledger()
    recovery = {
        "ledger": deepcopy(ledger),
        "open_status": "READY",
        "host_origin": "OPENED_NOW",
        "application_status": "READY",
        "scheduler_task_key_matches": True,
        "scheduler_task_snapshot_matches": True,
        "broker_capability": False,
        "live_capability": False,
        "real_submission": False,
    }
    pause = {
        "confirmed": True,
        "plan_state": "PAUSED",
        "stable_samples": 2,
        "business_projection_matches_expected": True,
        "ledger": deepcopy(ledger),
        "trade_flow": {"status": "BUY_T1_SELL_NOT_OBSERVED"},
    }
    task = {
        "task_key": "natural-hold-1", "status": "SUCCEEDED",
        "clock_origin": _DRIVER.WindowsNtpClock.PROVIDER_ID,
        "actions": ["HOLD"], "order_ids": [],
    }
    assert _automation_technical_flow_passed(task, ledger, recovery, pause)

    task["actions"] = ["BUY_T1_SELL"]
    assert not _automation_technical_flow_passed(task, ledger, recovery, pause)
    task["actions"] = ["HOLD"]
    task["status"] = "FAILED"
    assert not _automation_technical_flow_passed(task, ledger, recovery, pause)
    task["status"] = "SUCCEEDED"
    task["order_ids"] = ["unexpected-hold-order"]
    assert not _automation_technical_flow_passed(task, ledger, recovery, pause)

    task["order_ids"] = []
    changed_recovery = deepcopy(recovery)
    changed_recovery["ledger"]["cash"] = "1.00"
    assert not _automation_technical_flow_passed(task, ledger, changed_recovery, pause)

    deferred_recovery = deepcopy(recovery)
    deferred_recovery["open_status"] = "NOT_READY"
    deferred_recovery["recovery_start"] = {
        "status": "STARTED", "active_only": True, "model_readiness": "READY",
    }
    assert _automation_technical_flow_passed(task, ledger, deferred_recovery, pause)
    deferred_recovery["recovery_start"]["model_readiness"] = "ALREADY_READY"
    assert _automation_technical_flow_passed(task, ledger, deferred_recovery, pause)
    deferred_recovery.pop("recovery_start")
    assert not _automation_technical_flow_passed(task, ledger, deferred_recovery, pause)


def test_action_observations_keep_exact_semantics_and_do_not_count_a_trading_day():
    state = {"scheduler": {"last_task": {
        "task_key": "natural-task-1", "status": "SUCCEEDED",
        "scheduled_for": "2026-11-16T14:45:00+08:00",
        "started_at": "2026-11-16T14:45:01+08:00",
        "finished_at": "2026-11-16T14:46:00+08:00",
        "clock_origin": _DRIVER.WindowsNtpClock.PROVIDER_ID,
        "outcome": {"automatic_acceptances": [
            {"action": "ADD", "status": "ACCEPTED"},
            {"action": "SELL", "status": "ACCEPTED"},
            {"action": "BUY_T1_SELL", "status": "ACCEPTED"},
        ]},
    }}}
    task = _task_summary(state)
    assert task["actions"] == ["ADD", "UNKNOWN_ACTION", "UNKNOWN_ACTION"]

    evidence = {"acceptance_dimensions": _new_acceptance_dimensions()}
    identity = {"account_id": "controlled", "configuration_digest": "digest-a"}
    session = _begin_observation_session(evidence, identity)
    _record_observed_task(evidence, session, task, {"orders": {}})
    dimensions = evidence["acceptance_dimensions"]
    assert dimensions["action_coverage"]["ADD"]["natural_observation"] == (
        "MODEL_INTENT_OBSERVED"
    )
    assert dimensions["action_coverage"]["BUY"]["natural_observation"] == "NOT_OBSERVED"
    assert dimensions["action_coverage"]["SELL"]["natural_observation"] == "NOT_OBSERVED"
    assert dimensions["action_coverage"]["SELL"]["model_intent"] == (
        "NOT_A_MODEL_INTENT_SELL_IS_A_LEDGER_ORDER_SIDE"
    )
    assert dimensions["action_coverage"]["ADD"]["controlled_capability"] == (
        "NOT_VERIFIED_BY_RUNTIME_OBSERVATION"
    )
    natural = dimensions["natural_observation"]
    assert natural["observed_trading_dates"] == ["2026-11-16"]
    assert natural["complete_trading_dates"] == []
    assert natural["observed_tasks"][0]["counts_toward_five_day_requirement"] is False

    evidence["test_cleanup_pause"] = {"confirmed": True, "plan_state": "PAUSED"}
    _finish_observation_session(evidence, session)
    assert session["end_event"] == "CONFIRMED_CLEANUP_PAUSE"
    assert natural["complete_day_count"] == 0
    assert natural["continuity_interruptions"][-1]["effect"] == "CONTINUITY_NOT_PROVEN"
    assert dimensions["user_acceptance"]["status"] == "NOT_RECORDED"


def test_same_scheduler_task_key_preserves_distinct_terminal_observations():
    evidence = {"acceptance_dimensions": _new_acceptance_dimensions()}
    session = _begin_observation_session(evidence, {"account_id": "controlled"})
    first = {
        "task_key": "paper-task-same-slot", "status": "FAILED",
        "scheduled_for": "2026-11-16T14:45:00+08:00",
        "started_at": "2026-11-16T14:45:01+08:00", "finished_at": None,
        "clock_origin": _DRIVER.WindowsNtpClock.PROVIDER_ID,
        "actions": [], "acceptance_statuses": [], "acceptance_records": [],
        "order_ids": [], "failure_code": "PAPER_RESEARCH_RUNNER_FAILED",
    }
    first_row = _record_observed_task(evidence, session, first, {"orders": {}})
    changed = deepcopy(first)
    changed.update(
        status="INTERRUPTED", failure_code="PROCESS_INTERRUPTED_NO_REPLAY",
    )
    second_row = _record_observed_task(evidence, session, changed, {"orders": {}})
    assert second_row["task_key"] == first_row["task_key"]
    assert second_row["revision_for_task_key"] == 2
    assert second_row["supersedes_observation_id"] == first_row["observation_id"]
    assert _record_observed_task(evidence, session, changed, {"orders": {}}) is None
    assert len(evidence["acceptance_dimensions"]["natural_observation"]["observed_tasks"]) == 2


def test_sell_coverage_requires_linked_sell_ledger_fill_not_reduce_or_exit_text():
    state = {"scheduler": {"last_task": {
        "task_key": "natural-exit-1", "status": "SUCCEEDED",
        "scheduled_for": "2026-11-16T14:45:00+08:00",
        "started_at": "2026-11-16T14:45:01+08:00",
        "finished_at": "2026-11-16T14:46:00+08:00",
        "clock_origin": _DRIVER.WindowsNtpClock.PROVIDER_ID,
        "outcome": {"automatic_acceptances": [{
            "action": "EXIT", "status": "ACCEPTED",
            "receipt": {"order_id": "SELL-1"},
        }]},
    }}}
    task = _task_summary(state)
    ledger = {"orders": {"SELL-1": {
        "state": "FILLED",
        "terms": {"side": "SELL", "quantity": 50, "target_date": "2026-11-16"},
        "result": {"gross": "500.00", "fees": "1.00"},
    }}}
    evidence = {"acceptance_dimensions": _new_acceptance_dimensions()}
    session = _begin_observation_session(evidence, {"account_id": "controlled"})
    _record_observed_task(evidence, session, task, ledger)
    actions = evidence["acceptance_dimensions"]["action_coverage"]
    assert actions["EXIT"]["natural_observation"] == "MODEL_INTENT_OBSERVED"
    assert actions["EXIT"]["execution_evidence"] == "FILLED"
    assert actions["SELL"]["natural_observation"] == "SELL_FILL_OBSERVED"
    assert actions["SELL"]["filled_order_ids"] == ["SELL-1"]

    text_only = deepcopy(task)
    text_only["acceptance_records"][0]["order_id"] = None
    text_only["order_ids"] = []
    text_only_evidence = {"acceptance_dimensions": _new_acceptance_dimensions()}
    text_only_session = _begin_observation_session(
        text_only_evidence, {"account_id": "controlled"},
    )
    _record_observed_task(text_only_evidence, text_only_session, text_only, ledger)
    assert text_only_evidence["acceptance_dimensions"]["action_coverage"]["SELL"][
        "natural_observation"
    ] == "NOT_OBSERVED"


def test_same_task_sell_fill_arrival_is_recorded_once_and_coverage_never_downgrades():
    state = {"scheduler": {"last_task": {
        "task_key": "same-task",
        "status": "SUCCEEDED",
        "scheduled_for": "2026-11-16T14:45:00+08:00",
        "started_at": "2026-11-16T14:45:01+08:00",
        "finished_at": "2026-11-16T14:46:00+08:00",
        "clock_origin": _DRIVER.WindowsNtpClock.PROVIDER_ID,
        "outcome": {"automatic_acceptances": [{
            "action": "EXIT", "status": "ACCEPTED",
            "receipt": {"order_id": "SELL-1"},
        }]},
    }}}
    task = _task_summary(state)
    pending_ledger = {"orders": {"SELL-1": {
        "state": "ACCEPTED",
        "terms": {"side": "SELL", "quantity": 50, "target_date": "2026-11-16"},
    }}}
    evidence = {"acceptance_dimensions": _new_acceptance_dimensions()}
    session = _begin_observation_session(evidence, {"account_id": "controlled"})

    first = _record_observed_task(evidence, session, task, pending_ledger)
    sell = evidence["acceptance_dimensions"]["action_coverage"]["SELL"]
    assert sell["natural_observation"] == "SELL_ORDER_OBSERVED_FILL_NOT_PROVEN"
    assert sell["task_keys"] == ["same-task"]
    assert len(sell["order_observations"]) == 1

    filled_ledger = {"orders": {"SELL-1": {
        "state": "FILLED",
        "terms": {"side": "SELL", "quantity": 50, "target_date": "2026-11-16"},
        "result": {"gross": "500.00", "fees": "1.00"},
    }}}
    second = _record_observed_task(evidence, session, task, filled_ledger)
    assert second["revision_for_task_key"] == 2
    assert second["supersedes_observation_id"] == first["observation_id"]
    assert evidence["acceptance_dimensions"]["action_coverage"]["EXIT"][
        "execution_evidence"
    ] == "FILLED"
    assert sell["natural_observation"] == "SELL_FILL_OBSERVED"
    assert sell["filled_order_ids"] == ["SELL-1"]
    assert [row["fill_status"] for row in sell["order_observations"]] == [
        "NOT_PROVEN", "FILLED",
    ]

    later_task = deepcopy(task)
    later_task["acceptance_records"].append({
        "action": "EXIT", "status": "ACCEPTED", "order_id": "SELL-2",
    })
    later_task["actions"].append("EXIT")
    later_task["acceptance_statuses"].append("ACCEPTED")
    later_task["order_ids"].append("SELL-2")
    mixed_ledger = deepcopy(filled_ledger)
    mixed_ledger["orders"]["SELL-2"] = {
        "state": "ACCEPTED",
        "terms": {"side": "SELL", "quantity": 10, "target_date": "2026-11-16"},
    }
    third = _record_observed_task(evidence, session, later_task, mixed_ledger)
    assert third["revision_for_task_key"] == 3
    assert sell["task_keys"] == ["same-task"]
    assert sell["order_ids"] == ["SELL-1", "SELL-2"]
    assert sell["filled_order_ids"] == ["SELL-1"]
    assert sell["natural_observation"] == "SELL_FILL_OBSERVED"
    assert [row["fill_status"] for row in sell["order_observations"]] == [
        "NOT_PROVEN", "FILLED", "NOT_PROVEN",
    ]

    observation_count = len(evidence["acceptance_dimensions"]["natural_observation"][
        "observed_tasks"
    ])
    sell_order_observation_count = len(sell["order_observations"])
    assert _record_observed_task(evidence, session, later_task, mixed_ledger) is None
    assert len(evidence["acceptance_dimensions"]["natural_observation"][
        "observed_tasks"
    ]) == observation_count
    assert len(sell["order_observations"]) == sell_order_observation_count
    assert sell["task_keys"] == ["same-task"]


def test_prior_task_sell_fill_is_refreshed_while_new_hold_is_last_across_resume():
    identity = {
        "account_id": "controlled-account",
        "configuration_digest": "config-digest",
        "assembly_digest": "assembly-digest",
    }

    def task_state(task_key, actions):
        return {"scheduler": {"last_task": {
            "task_key": task_key,
            "status": "SUCCEEDED",
            "scheduled_for": "2026-11-16T14:45:00+08:00",
            "started_at": "2026-11-16T14:45:01+08:00",
            "finished_at": "2026-11-16T14:46:00+08:00",
            "clock_origin": _DRIVER.WindowsNtpClock.PROVIDER_ID,
            "outcome": {"automatic_acceptances": actions},
        }}}

    task_a_state = task_state("task-A", [
        {"action": "EXIT", "status": "ACCEPTED", "receipt": {"order_id": "SELL-A1"}},
        {"action": "EXIT", "status": "ACCEPTED", "receipt": {"order_id": "SELL-A2"}},
    ])
    task_b_state = task_state("task-B", [
        {"action": "HOLD", "status": "ACCEPTED", "receipt": {}},
    ])
    task_a = _task_summary(task_a_state)
    task_b = _task_summary(task_b_state)

    def order(state, quantity, result=None):
        row = {
            "state": state,
            "terms": {"side": "SELL", "quantity": quantity, "target_date": "2026-11-16"},
        }
        if result is not None:
            row["result"] = result
        return row

    pending_ledger = {
        "account_id": identity["account_id"],
        "orders": {
            "SELL-A1": order("ACCEPTED", 50),
            "SELL-A2": order("ACCEPTED", 10),
            "UNLINKED-SELL": order("FILLED", 1, {"gross": "12.00", "fees": "0.01"}),
        },
    }
    evidence = {"acceptance_dimensions": _new_acceptance_dimensions()}
    session = _begin_observation_session(evidence, identity)
    _record_observed_task(evidence, session, task_a, pending_ledger)
    observed_a = evidence["acceptance_dimensions"]["natural_observation"]["observed_tasks"][0]
    assert [row["order_id"] for row in observed_a["acceptance_records"]] == [
        "SELL-A1", "SELL-A2",
    ]
    # Model a prior persisted observation: it has the validated receipt links in
    # order_observations, but predates the copied acceptance_records and identity
    # marker on each per-order row.
    del observed_a["acceptance_records"]
    for row in evidence["acceptance_dimensions"]["action_coverage"]["SELL"][
        "order_observations"
    ]:
        row.pop("account_identity_sha256", None)
    assert _refresh_tracked_linked_orders(evidence, pending_ledger, session, identity) is False

    wrong_account_ledger = deepcopy(pending_ledger)
    wrong_account_ledger["account_id"] = "different-account"
    try:
        _refresh_tracked_linked_orders(evidence, wrong_account_ledger, session, identity)
    except RuntimeError as exc:
        assert str(exc) == "UAT_OBSERVATION_LEDGER_ACCOUNT_IDENTITY_MISMATCH"
    else:
        raise AssertionError("tracked receipts were applied to a different account ledger")

    _record_observed_task(evidence, session, task_b, pending_ledger)
    b_fingerprint = _task_observation_fingerprint(task_b, pending_ledger)
    assert _refresh_tracked_linked_orders(evidence, pending_ledger, session, identity) is False

    poll_ledger = deepcopy(pending_ledger)
    poll_ledger["orders"]["SELL-A1"] = order(
        "FILLED", 50, {"gross": "500.00", "fees": "1.00"},
    )
    assert _task_observation_fingerprint(task_b, poll_ledger) == b_fingerprint
    assert _record_observed_task(evidence, session, task_b, poll_ledger) is None
    assert _refresh_tracked_linked_orders(evidence, poll_ledger, session, identity) is True

    sell = evidence["acceptance_dimensions"]["action_coverage"]["SELL"]
    assert sell["task_keys"] == ["task-A"]
    assert sell["order_ids"] == ["SELL-A1", "SELL-A2"]
    assert sell["filled_order_ids"] == ["SELL-A1"]
    assert sell["natural_observation"] == "SELL_FILL_OBSERVED"
    assert "UNLINKED-SELL" not in sell["order_ids"]
    assert all(
        row["account_identity_sha256"] == session["account_identity_sha256"]
        for row in sell["order_observations"] if row["fill_status"] == "FILLED"
    )
    assert len(evidence["acceptance_dimensions"]["natural_observation"]["observed_tasks"]) == 2

    resumed_evidence = json.loads(json.dumps(evidence))
    resumed_session = _begin_observation_session(resumed_evidence, identity)
    interruptions = resumed_evidence["acceptance_dimensions"]["natural_observation"][
        "continuity_interruptions"
    ]
    assert interruptions[-1]["kind"] == "PRIOR_SESSION_CHECKPOINT_LEFT_IN_PROGRESS"
    recovered_ledger = deepcopy(poll_ledger)
    recovered_ledger["orders"]["SELL-A2"] = order(
        "FILLED", 10, {"gross": "100.00", "fees": "0.50"},
    )
    assert _task_observation_fingerprint(task_b, recovered_ledger) == b_fingerprint
    assert _record_observed_task(resumed_evidence, resumed_session, task_b, recovered_ledger) is None
    assert _refresh_tracked_linked_orders(
        resumed_evidence, recovered_ledger, resumed_session, identity,
    ) is True

    resumed_sell = resumed_evidence["acceptance_dimensions"]["action_coverage"]["SELL"]
    assert resumed_sell["task_keys"] == ["task-A"]
    assert resumed_sell["filled_order_ids"] == ["SELL-A1", "SELL-A2"]
    assert resumed_sell["natural_observation"] == "SELL_FILL_OBSERVED"
    assert len(resumed_sell["order_observations"]) == 4
    assert [(row["order_id"], row["fill_status"])
            for row in resumed_sell["order_observations"]] == [
                ("SELL-A1", "NOT_PROVEN"),
                ("SELL-A2", "NOT_PROVEN"),
                ("SELL-A1", "FILLED"),
                ("SELL-A2", "FILLED"),
            ]
    assert len(resumed_evidence["acceptance_dimensions"]["natural_observation"][
        "observed_tasks"
    ]) == 2
    assert all(row["task_observation_id"] ==
               resumed_evidence["acceptance_dimensions"]["natural_observation"]["observed_tasks"][0][
                   "observation_id"
               ] for row in resumed_sell["order_observations"])
    assert _refresh_tracked_linked_orders(
        resumed_evidence, recovered_ledger, resumed_session, identity,
    ) is False
    assert len(resumed_sell["order_observations"]) == 4


def test_observation_continuation_rejects_account_identity_change():
    evidence = {"acceptance_dimensions": _new_acceptance_dimensions()}
    _begin_observation_session(evidence, {"account_id": "account-a"})
    try:
        _begin_observation_session(evidence, {"account_id": "account-b"})
    except RuntimeError as exc:
        assert str(exc) == "UAT_OBSERVATION_ACCOUNT_IDENTITY_MISMATCH"
    else:
        raise AssertionError("observation continuation accepted a different account")


def test_resume_run_does_not_load_source_binding_or_raise_budget(monkeypatch, tmp_path):
    profile = tmp_path / "profile"
    profile.mkdir()
    symbols, evidence, _, _ = _resume_fixture(profile)
    out = tmp_path / "real-clock-paper-uat.json"
    out.write_text(json.dumps(evidence), encoding="utf-8")
    original = out.read_bytes()
    calls = []

    def forbidden_source(_source):
        calls.append("load-source")
        raise AssertionError("resume loaded source model settings")

    def stop_after_branch(_profile):
        calls.append("lease")
        raise RuntimeError("EXPECTED_TEST_STOP")

    monkeypatch.setattr(_DRIVER, "_load_model_binding", forbidden_source)
    monkeypatch.setattr(_DRIVER.ProfileLease, "acquire", stop_after_branch)
    result = _DRIVER.run(
        profile,
        tmp_path / "source-must-not-be-read",
        initial_cash="999999.99",
        max_wait=1,
        symbols=symbols,
        require_buy_sell=True,
        out=out,
        resume_existing=True,
    )

    assert calls == ["lease"]
    assert result["failure"] == "EXPECTED_TEST_STOP"
    assert out.read_bytes() == original

    try:
        _DRIVER.run(
            profile,
            tmp_path / "source-must-not-be-read",
            initial_cash="100000.00",
            max_wait=1,
            symbols=symbols,
            require_buy_sell=True,
            out=out,
            unbounded_model_budget=True,
            resume_existing=True,
        )
    except RuntimeError as exc:
        assert str(exc) == "UAT_RESUME_BUDGET_CHANGE_FORBIDDEN"
    else:
        raise AssertionError("resume accepted a budget increase")
    assert out.read_bytes() == original


def test_fresh_final_restart_failure_closes_host_without_cleanup_pause(monkeypatch, tmp_path):
    profile = tmp_path / "fresh-profile"
    out = tmp_path / "real-clock-paper-uat.json"
    symbols, _fixture_evidence, _before, opened = _resume_fixture(profile)
    configuration = deepcopy(opened["account_configuration"]["configuration"])
    task_state = deepcopy(opened)
    task_state["scheduler"]["last_task"] = {
        "task_key": "paper-task-hold",
        "status": "SUCCEEDED",
        "scheduled_for": "2026-09-28T14:45:00+08:00",
        "started_at": "2026-09-28T14:45:01+08:00",
        "finished_at": "2026-09-28T14:45:05+08:00",
        "clock_origin": "WINDOWS_NTP_FIXED_V1",
        "outcome": {
            "automatic_acceptance": "COMPLETED",
            "automatic_acceptances": [{"action": "HOLD", "status": "NO_ACTION"}],
        },
    }

    class Lease:
        def close(self):
            pass

    class Application:
        def close(self):
            pass

    class Http:
        created = 0

        def __init__(self, _application):
            self.generation = Http.created
            Http.created += 1
            self.posts = []
            self.states = [deepcopy(opened), deepcopy(task_state), deepcopy(task_state)]

        def initialize(self):
            return {"/index.html": 200}

        def get(self, path):
            if path == "/api/runtime-activity":
                return {
                    "schema": "AQN-RUNTIME-ACTIVITY/1",
                    "application_open": True,
                    "worker_enabled": True,
                    "worker_running": True,
                    "closed": False,
                    "execution_authority": False,
                    "current": None,
                    "queued_count": 0,
                    "last_error": None,
                }
            assert path == "/api/workbench"
            return deepcopy(self.states.pop(0))

        def post(self, action, payload):
            self.posts.append((action, deepcopy(payload)))
            if action == "save_model_settings":
                return {"status": "SAVED", "config": {"enabled": True, "api_key_set": True}}
            if action == "initialize_account":
                return {"status": "INITIALIZED"}
            if action == "derive_account_configuration":
                return {"configuration": deepcopy(configuration), "calendar_provenance": {}}
            if action == "configure_account":
                return {"status": "CONFIGURED"}
            if action == "assemble_account":
                return {"status": "ASSEMBLED"}
            if action == "start_paper_application":
                return {"status": "STARTED", "reasons": [], "steps": {}}
            raise AssertionError(f"unexpected action on host {self.generation}: {action}")

        def close(self):
            pass

    http_instances = []
    applications = []

    def http_factory(application):
        http = Http(application)
        http_instances.append(http)
        return http

    def fail_final_restart(_http, _evidence, _symbols, sequence, **_kwargs):
        assert sequence == "final-restart"
        raise RuntimeError("SIMULATED_FINAL_RESTART_FAILURE")

    monkeypatch.setattr(_DRIVER, "_slot_after_real_time", lambda **_kwargs: (
        "2026-09-28T01:00:00+00:00", "09:45:00", "2026-09-28", False,
    ))
    monkeypatch.setattr(
        _DRIVER, "_load_model_binding", lambda _source: ({"fixture": True}, "mimo-v2.5")
    )
    monkeypatch.setattr(_DRIVER.ProfileLease, "acquire", lambda _profile: Lease())
    monkeypatch.setattr(
        _DRIVER, "create_bootstrap_application",
        lambda *_args: applications.append(Application()) or applications[-1],
    )
    monkeypatch.setattr(_DRIVER, "ProductHttp", http_factory)
    monkeypatch.setattr(_DRIVER, "_resume_over_product_http", fail_final_restart)

    result = _DRIVER.run(
        profile,
        tmp_path / "unused-source",
        initial_cash="100000.00",
        max_wait=5,
        symbols=symbols,
        require_buy_sell=False,
        out=out,
    )

    assert result["user_paper_uat"] == "NOT_READY"
    assert result["failure"] == "SIMULATED_FINAL_RESTART_FAILURE"
    assert len(http_instances) == 2
    assert [action for action, _ in http_instances[0].posts][-1] == "start_paper_application"
    assert not any(action == "pause" for action, _ in http_instances[0].posts)
    assert http_instances[1].posts == []
    assert len(applications) == 2


def test_resume_run_archives_historical_pass_and_fails_closed_on_first_refresh_error(
    monkeypatch, tmp_path,
):
    profile = tmp_path / "profile"
    profile.mkdir()
    symbols, evidence, before, opened = _resume_fixture(profile)
    historical_flow = {
        "status": "BUY_T1_SELL_FILLED",
        "instrument_id": "CN.SZ.000001",
    }
    historical_tasks = [{"task_key": "old-task", "status": "SUCCEEDED"}]
    evidence["trade_flow"] = deepcopy(historical_flow)
    evidence["completed_tasks"] = deepcopy(historical_tasks)
    evidence["user_paper_uat"] = "PASS_BUY_T1_SELL_AND_RECOVERY"
    _bind_resume_identity(
        evidence, _resume_preflight(before, evidence, symbols), history_proven=True,
    )
    out = tmp_path / "real-clock-paper-uat.json"
    out.write_text(json.dumps(evidence), encoding="utf-8")

    class Lease:
        def __init__(self):
            self.closed = False

        def close(self):
            self.closed = True

    lease = Lease()

    class Application:
        def close(self):
            pass

    class Http:
        def __init__(self, _application):
            self.states = [before, opened]
            self.posts = []

        def initialize(self):
            return {"/index.html": 200}

        def get(self, path):
            if self.states:
                return self.states.pop(0)
            raise _DRIVER.HttpFailure(503, "TEMPORARY_UNAVAILABLE")

        def post(self, action, _payload):
            self.posts.append(action)
            if action == "open_paper_application":
                return {"status": "READY", "host_origin": "OPENED_NOW"}
            raise AssertionError(f"unexpected resume mutation: {action}")

        def close(self):
            pass

    http_instances = []

    def http_factory(application):
        instance = Http(application)
        http_instances.append(instance)
        return instance

    original_persist = _DRIVER._persist_evidence
    writes = []

    def checked_persist(path, body):
        assert lease.closed is False
        writes.append(body.get("progress_status"))
        original_persist(path, body)

    monotonic = iter((0.0, 0.0, 0.0, 2.0))
    monkeypatch.setattr(_DRIVER.ProfileLease, "acquire", lambda _profile: lease)
    monkeypatch.setattr(_DRIVER, "create_bootstrap_application", lambda *_args: Application())
    monkeypatch.setattr(_DRIVER, "ProductHttp", http_factory)
    monkeypatch.setattr(_DRIVER, "_persist_evidence", checked_persist)
    monkeypatch.setattr(_DRIVER.time, "monotonic", lambda: next(monotonic))
    monkeypatch.setattr(_DRIVER.time, "sleep", lambda _seconds: None)

    result = _DRIVER.run(
        profile,
        tmp_path / "source-must-not-be-read",
        initial_cash="100000.00",
        max_wait=1,
        symbols=symbols,
        require_buy_sell=True,
        out=out,
        resume_existing=True,
    )

    assert result["user_paper_uat"] == "NOT_READY"
    assert result["trade_flow"] == {"status": "BUY_T1_SELL_NOT_OBSERVED"}
    assert result["completed_tasks"] == []
    continuation = result["continuations"][-1]
    assert continuation["prior_trade_flow"] == historical_flow
    assert continuation["prior_completed_tasks"] == historical_tasks
    assert continuation["status"] == "FAILED"
    assert result["failure"] == "SCHEDULED_RESEARCH_TIMEOUT"
    assert http_instances[0].posts == ["open_paper_application"]
    assert lease.closed is True
    assert writes
    persisted = json.loads(out.read_text(encoding="utf-8"))
    assert persisted["user_paper_uat"] == "NOT_READY"
    assert persisted["trade_flow"]["status"] == "BUY_T1_SELL_NOT_OBSERVED"


def test_resume_run_rejects_unbound_legacy_evidence_before_product_open(monkeypatch, tmp_path):
    profile = tmp_path / "profile"
    profile.mkdir()
    symbols, evidence, before, opened = _resume_fixture(profile)
    nonpristine = {
        "account_id": "paper-account-resume",
        "version": 7,
        "origin": "PAPER_DEFAULT",
        "initial_cash": "100000.00",
        "cash": "99990.00",
        "available_cash": "99990.00",
        **_ledger(),
        "read_enabled": True,
        "new_enabled": True,
        "tail_enabled": True,
        "hard_lock": False,
        "timing_pending": [],
    }
    opened["runtime"]["ledger"] = nonpristine
    evidence["post_task_ledger"] = _DRIVER._ledger_summary(opened)
    out = tmp_path / "real-clock-paper-uat.json"
    out.write_text(json.dumps(evidence), encoding="utf-8")

    class Lease:
        def close(self):
            pass

    class Application:
        def close(self):
            pass

    class Http:
        def __init__(self, _application):
            self.states = [before]
            self.posts = []

        def initialize(self):
            return {"/index.html": 200}

        def get(self, path):
            assert path == "/api/workbench"
            return deepcopy(self.states.pop(0))

        def post(self, action, _payload):
            self.posts.append(action)
            raise AssertionError("unbound legacy evidence reached product mutation")

        def close(self):
            pass

    instances = []

    def http_factory(application):
        instance = Http(application)
        instances.append(instance)
        return instance

    monkeypatch.setattr(_DRIVER.ProfileLease, "acquire", lambda _profile: Lease())
    monkeypatch.setattr(_DRIVER, "create_bootstrap_application", lambda *_args: Application())
    monkeypatch.setattr(_DRIVER, "ProductHttp", http_factory)

    result = _DRIVER.run(
        profile,
        tmp_path / "source-must-not-be-read",
        initial_cash="100000.00",
        max_wait=5,
        symbols=symbols,
        require_buy_sell=True,
        out=out,
        resume_existing=True,
    )

    assert result["user_paper_uat"] == "NOT_READY"
    assert result["failure"] == "UAT_RESUME_IDENTITY_HISTORY_UNPROVEN"
    assert "resume_identity" not in result
    assert instances[0].posts == []


def test_resume_run_rejects_trade_committed_between_recovery_check_and_pause(
    monkeypatch, tmp_path,
):
    profile = tmp_path / "profile"
    profile.mkdir()
    symbols, evidence, before, opened = _resume_fixture(profile)
    completed_ledger = {
        "account_id": "paper-account-resume",
        "version": 7,
        "origin": "PAPER_DEFAULT",
        "initial_cash": "100000.00",
        "cash": "99990.00",
        "available_cash": "99990.00",
        **_ledger(),
        "read_enabled": True,
        "new_enabled": True,
        "tail_enabled": True,
        "hard_lock": False,
        "timing_pending": [],
    }
    opened["runtime"]["ledger"] = deepcopy(completed_ledger)
    opened["scheduler"]["last_task"] = {
        "task_key": "paper-task-complete",
        "status": "SUCCEEDED",
        "scheduled_for": "2026-09-25T14:45:00+08:00",
        "started_at": "2026-09-25T14:45:01+08:00",
        "finished_at": "2026-09-25T14:45:05+08:00",
        "clock_origin": "WINDOWS_NTP_FIXED_V1",
        "outcome": {
            "automatic_acceptance": "COMPLETED",
            "automatic_acceptances": [
                {"action": "BUY", "status": "FILLED", "receipt": {"order_id": "BUY-1"}},
                {"action": "SELL", "status": "FILLED", "receipt": {"order_id": "SELL-1"}},
            ],
        },
    }
    evidence["post_task_ledger"] = _DRIVER._ledger_summary(opened)
    identity = _resume_preflight(before, evidence, symbols)
    evidence["resume_identity"] = {
        "schema": "AQN-UAT-RESUME-IDENTITY/1",
        "identity": deepcopy(identity),
        "registered_at": "2026-09-24T00:00:00+00:00",
        "time_source": "LOCAL_PROCESS_TIME_EVIDENCE_ONLY",
        "source": "CURRENT_RUN_TEST_FIXTURE",
        "historical_identity_proven": True,
        "acceptance_scope": "CURRENT_RUN_FULL_HISTORY",
        "baseline_status": "NOT_REQUIRED",
    }
    out = tmp_path / "real-clock-paper-uat.json"
    out.write_text(json.dumps(evidence), encoding="utf-8")

    raced = deepcopy(opened)
    raced["scheduler"]["plan_state"] = "PAUSED"
    raced_ledger = raced["runtime"]["ledger"]
    raced_ledger["version"] = 9
    raced_ledger["new_enabled"] = False
    raced_ledger["cash"] = "98990.00"
    raced_ledger["available_cash"] = "98990.00"
    raced_ledger["orders"]["BUY-2"] = {
        "state": "FILLED",
        "terms": {
            "instrument_id": "CN.SZ.000001",
            "side": "BUY",
            "quantity": 100,
            "target_date": "2026-09-25",
        },
        "result": {"fees": "5.00"},
    }
    raced_ledger["lots"].append({
        "order_id": "BUY-2",
        "instrument_id": "CN.SZ.000001",
        "quantity": 100,
        "sellable_date": "2026-09-28",
    })

    activity = {
        "schema": "AQN-RUNTIME-ACTIVITY/1",
        "application_open": True,
        "worker_enabled": True,
        "worker_running": True,
        "closed": False,
        "execution_authority": False,
        "current": None,
        "queued_count": 0,
        "last_error": None,
    }

    class Lease:
        def close(self):
            pass

    class Application:
        def close(self):
            pass

    class Http:
        created = 0

        def __init__(self, _application):
            self.generation = Http.created
            Http.created += 1
            self.posts = []
            self.workbench = (
                [before, opened, opened, opened]
                if self.generation == 0 else [before, opened, raced]
            )

        def initialize(self):
            return {"/index.html": 200}

        def get(self, path):
            if path == "/api/runtime-activity":
                return deepcopy(activity)
            assert path == "/api/workbench"
            return deepcopy(self.workbench.pop(0))

        def post(self, action, _payload):
            self.posts.append(action)
            if action == "open_paper_application":
                return {"status": "READY", "host_origin": "OPENED_NOW"}
            if action == "pause":
                return {
                    "runtime": {"new_enabled": False},
                    "scheduler": {"plan_state": "PAUSED"},
                }
            raise AssertionError(f"unexpected mutation: {action}")

        def close(self):
            pass

    instances = []

    def http_factory(application):
        instance = Http(application)
        instances.append(instance)
        return instance

    monkeypatch.setattr(_DRIVER.ProfileLease, "acquire", lambda _profile: Lease())
    monkeypatch.setattr(_DRIVER, "create_bootstrap_application", lambda *_args: Application())
    monkeypatch.setattr(_DRIVER, "ProductHttp", http_factory)
    monkeypatch.setattr(_DRIVER.time, "monotonic", lambda: 0.0)
    monkeypatch.setattr(_DRIVER.time, "sleep", lambda _seconds: None)

    result = _DRIVER.run(
        profile,
        tmp_path / "source-must-not-be-read",
        initial_cash="100000.00",
        max_wait=5,
        symbols=symbols,
        require_buy_sell=True,
        out=out,
        resume_existing=True,
    )

    assert result["user_paper_uat"] == "NOT_READY"
    assert result["progress_status"] != "COMPLETE"
    assert result["failure"] == "UAT_POST_PAUSE_LEDGER_CHANGED"
    assert instances[0].posts == ["open_paper_application"]
    assert instances[1].posts == ["open_paper_application", "pause"]
    assert "start_paper_application" not in instances[0].posts + instances[1].posts
    persisted = json.loads(out.read_text(encoding="utf-8"))
    assert persisted["user_paper_uat"] == "NOT_READY"
    assert persisted["continuations"][-1]["status"] == "FAILED"


def test_product_http_open_recovers_active_worker_without_start_action(tmp_path):
    from aq_next.paper_bootstrap import create_bootstrap_application
    from aq_next.persistence.profile_lease import ProfileLease
    from test_paper_start_application import _assembled_profile, _ready_resource_factory

    profile = _assembled_profile(tmp_path)
    first_lease = ProfileLease.acquire(profile)
    first = create_bootstrap_application(
        profile, first_lease, resource_factory=_ready_resource_factory()
    )
    try:
        assert first.start_paper_application(command_key="fixture-active")["status"] == "STARTED"
    finally:
        first.close()

    # The UAT's final recovery check keeps one lease across host teardown and
    # rebuild, closing the profile race between checkpoint and verification.
    resumed_lease = first_lease
    resumed = create_bootstrap_application(
        profile, resumed_lease, resource_factory=_ready_resource_factory()
    )
    http = _DRIVER.ProductHttp(resumed)
    try:
        http.initialize()
        opened = http.post(
            "open_paper_application", {"command_key": "fixture-recover-open-only"}
        )
        state = http.get("/api/workbench")
        assert opened["host_origin"] == "OPENED_NOW"
        assert state["scheduler"]["plan_state"] == "ACTIVE"
        assert state["scheduler"]["process_state"] == "RUNNING"
        assert state["application"]["scheduler_worker"] == {
            "enabled": True,
            "running": True,
            "last_error": None,
        }
        assert state["runtime"]["ledger"]["new_enabled"] is True
        assert state["runtime"]["ledger"]["read_enabled"] is True
        assert state["runtime"]["ledger"]["hard_lock"] is False
        cash_account = state["account_setup"]["account"]
        assert "account_type" not in cash_account
        assert cash_account["origin"] == "PAPER_DEFAULT"
        assert "execution_status" not in cash_account
        account_id, initial_cash = _cash_account_identity(cash_account)
        assert account_id == cash_account["account_id"]
        assert initial_cash == state["runtime"]["ledger"]["initial_cash"]
    finally:
        http.close()
        resumed.close()
        resumed_lease.close()


def _actual_active_resume_fixture(tmp_path):
    from aq_next.paper_bootstrap import bootstrap_workbench_for, create_bootstrap_application
    from aq_next.persistence.profile_lease import ProfileLease
    from aq_next.providers.settings import LLMSettingsStore
    from test_paper_start_application import _ready_resource_factory

    profile = tmp_path / "profile"
    profile.mkdir(parents=True, exist_ok=True)
    lease = ProfileLease.acquire(profile)
    LLMSettingsStore(profile, profile_lease=lease).save({
        "provider_type": "openai-compatible",
        "base_url": "http://127.0.0.1:1/v1",
        "quick_model": "fixture-model",
        "deep_model": "fixture-model",
        "deployment": "USER_CONFIGURED_REMOTE",
        "enabled": True,
        "display_name": "Controlled fixture",
        "api_key": "test-only-secret",
    })
    setup = create_bootstrap_application(profile, lease)
    workbench = bootstrap_workbench_for(setup)
    try:
        workbench.execute("initialize_account", {
            "command_key": "real-http-resume-init", "initial_cash": "90000.00",
        })
        from test_paper_open_assembled import _config_payload

        account_configuration = _config_payload()
        account_configuration.update({
            "model_name": "fixture-model",
            "model_provider_id": "openai-compatible",
            "model_grant_id": "paper-model-grant",
            "model_grant_version": 1,
            "model_account_id": "paper-model-account",
        })
        workbench.execute("configure_account", {
            "command_key": "real-http-resume-configure",
            "configuration": account_configuration,
        })
        workbench.execute("assemble_account", {"command_key": "real-http-resume-assemble"})
    finally:
        setup.close()
    bootstrap = create_bootstrap_application(
        profile, lease, resource_factory=_ready_resource_factory(),
    )
    http = _DRIVER.ProductHttp(bootstrap)
    try:
        http.initialize()
        started = http.post("start_paper_application", {
            "command_key": "real-http-resume-seed",
        })
        assert started["status"] == "STARTED"
        state = http.get("/api/workbench")
        configuration = state["account_configuration"]["configuration"]
        symbols = _validated_symbols(configuration["symbols"])
        evidence = {
            "schema": "AQN-REAL-CLOCK-PAPER-UAT/1",
            "profile": str(profile.resolve()),
            "model_name": configuration["model_name"],
            "symbols": list(symbols),
            "post_task_ledger": _DRIVER._ledger_summary(state),
            "continuations": [],
        }
        session_rows = bootstrap.paper_application._runtime._session_store.load()[1]
        scheduler_commands = len(bootstrap.paper_application._scheduler._read_verified()["commands"])
    finally:
        http.close()
        bootstrap.close()
    return profile, lease, state, symbols, evidence, session_rows, scheduler_commands


def test_resume_helper_uses_real_http_and_rebuilt_deferred_bootstrap(tmp_path):
    from aq_next.paper_bootstrap import create_bootstrap_application
    from test_paper_start_application import _deferred_resources

    profile, lease, original, symbols, evidence, rows, commands = (
        _actual_active_resume_fixture(tmp_path)
    )
    probes = []
    resumed = create_bootstrap_application(
        profile, lease,
        resource_factory=lambda profile_dir, configuration, *, profile_lease: _deferred_resources(
            profile_dir, configuration, lambda: probes.append("probe") or "USER_CONFIGURED_MODEL",
            profile_lease=profile_lease,
        ),
    )
    http = _DRIVER.ProductHttp(resumed)
    try:
        http.initialize()
        recovered, record = _resume_over_product_http(
            http, evidence, symbols, "final-restart", history_proven=True,
        )
        assert record["open"] == {"status": "NOT_READY", "host_origin": "OPENED_NOW"}
        assert record["open_recovered"]["application_status"] == "NOT_READY"
        assert record["recovery_start"] == {
            "status": "STARTED", "active_only": True, "model_readiness": "READY",
        }
        assert record["recovered"]["application_status"] == "READY"
        assert recovered["application"]["status"] == "READY"
        assert record["identity_status"] == "REGISTERED_CURRENT_RUN"
        assert probes == ["probe"]
        assert _DRIVER._ledger_summary(recovered) == _DRIVER._ledger_summary(original)
        assert resumed.account_configuration() == original["account_configuration"]
        assert resumed.paper_application._runtime._session_store.load()[1] == rows
        assert len(resumed.paper_application._scheduler._read_verified()["commands"]) == commands
    finally:
        http.close()
        resumed.close()
        lease.close()


def test_real_http_get_then_pause_blocks_active_only_start_without_probe(tmp_path):
    from aq_next.paper_bootstrap import create_bootstrap_application
    from test_paper_start_application import _deferred_resources

    profile, lease, _original, _symbols, _evidence, _rows, _commands = (
        _actual_active_resume_fixture(tmp_path)
    )
    probes = []
    resumed = create_bootstrap_application(
        profile, lease,
        resource_factory=lambda profile_dir, configuration, *, profile_lease: _deferred_resources(
            profile_dir, configuration, lambda: probes.append("probe") or "USER_CONFIGURED_MODEL",
            profile_lease=profile_lease,
        ),
    )
    http = _DRIVER.ProductHttp(resumed)
    try:
        http.initialize()
        opened = http.post("open_paper_application", {"command_key": "get-pause-open"})
        after_get = http.get("/api/workbench")
        assert opened["host_origin"] == "OPENED_NOW"
        assert after_get["application"]["status"] == "NOT_READY"
        assert after_get["scheduler"]["plan_state"] == "ACTIVE"
        assert after_get["runtime"]["ledger"]["new_enabled"] is True
        paused = http.post("pause", {"command_key": "get-pause-control"})
        before_start_rows = resumed.paper_application._runtime._session_store.load()[1]
        started = http.post("start_paper_application", {
            "command_key": "get-pause-active-only",
            "active_only": True,
        })
        after_start = http.get("/api/workbench")
        assert paused["scheduler"]["plan_state"] == "PAUSED"
        assert started["status"] == "NOT_READY"
        assert probes == []
        assert after_start["scheduler"]["plan_state"] == "PAUSED"
        assert after_start["runtime"]["ledger"]["new_enabled"] is False
        assert resumed.paper_application._runtime._session_store.load()[1] == before_start_rows
        assert resumed.paper_application.spec.model_ready is False
    finally:
        http.close()
        resumed.close()
        lease.close()


def test_fresh_final_restart_probe_failure_closes_real_host_without_controls(monkeypatch, tmp_path):
    from aq_next.paper_bootstrap import create_bootstrap_application
    from test_paper_start_application import _deferred_resources

    real_profile, real_lease, original, symbols, _evidence, _rows, _commands = (
        _actual_active_resume_fixture(tmp_path / "real-recovery")
    )
    configuration = deepcopy(original["account_configuration"]["configuration"])
    task_state = deepcopy(original)
    task_state["scheduler"]["last_task"] = {
        "task_key": "paper-task-final-restart-controlled",
        "status": "SUCCEEDED",
        "scheduled_for": "2026-09-28T14:45:00+08:00",
        "started_at": "2026-09-28T14:45:01+08:00",
        "finished_at": "2026-09-28T14:45:05+08:00",
        "clock_origin": "WINDOWS_NTP_FIXED_V1",
        "outcome": {
            "automatic_acceptance": "COMPLETED",
            "automatic_acceptances": [{"action": "HOLD", "status": "NO_ACTION"}],
        },
    }
    probes = []

    def fail_probe():
        probes.append("probe")
        raise PaperRuntimeResourceError("PAPER_MODEL_INFERENCE_NOT_READY")

    real_app = create_bootstrap_application(
        real_profile,
        real_lease,
        resource_factory=lambda profile_dir, account_config, *, profile_lease: _deferred_resources(
            profile_dir, account_config, fail_probe, profile_lease=profile_lease,
        ),
    )
    closed = {"application": False, "http": False}
    original_app_close = real_app.close

    def tracked_app_close():
        closed["application"] = True
        original_app_close()

    real_app.close = tracked_app_close

    fresh_profile = tmp_path / "fresh-run-profile"
    out = tmp_path / "fresh-run-evidence.json"

    class FakeLease:
        def close(self):
            pass

    class FakeApplication:
        def close(self):
            pass

    class FakeHttp:
        def __init__(self):
            self.posts = []
            self.states = [deepcopy(original), deepcopy(task_state), deepcopy(task_state)]

        def initialize(self):
            return {"/index.html": 200}

        def get(self, path):
            if path == "/api/runtime-activity":
                return {
                    "schema": "AQN-RUNTIME-ACTIVITY/1",
                    "application_open": True,
                    "worker_enabled": True,
                    "worker_running": True,
                    "closed": False,
                    "execution_authority": False,
                    "current": None,
                    "queued_count": 0,
                    "last_error": None,
                }
            assert path == "/api/workbench"
            return deepcopy(self.states.pop(0))

        def post(self, action, payload):
            self.posts.append((action, deepcopy(payload)))
            if action == "save_model_settings":
                return {"status": "SAVED", "config": {"enabled": True, "api_key_set": True}}
            if action == "initialize_account":
                return {"status": "INITIALIZED"}
            if action == "derive_account_configuration":
                return {"configuration": deepcopy(configuration), "calendar_provenance": {}}
            if action == "configure_account":
                return {"status": "CONFIGURED"}
            if action == "assemble_account":
                return {"status": "ASSEMBLED"}
            if action == "start_paper_application":
                return {"status": "STARTED", "reasons": [], "steps": {}}
            raise AssertionError(f"unexpected fresh-host action: {action}")

        def close(self):
            pass

    fake_http = FakeHttp()
    application_calls = []
    http_calls = []
    real_product_http = _DRIVER.ProductHttp

    def application_factory(*_args):
        if not application_calls:
            application_calls.append(FakeApplication())
        else:
            application_calls.append(real_app)
        return application_calls[-1]

    def http_factory(application):
        if application is real_app:
            http = real_product_http(application)
            actual_post = http.post
            actual_close = http.close

            def tracked_post(action, payload):
                http_calls.append((action, deepcopy(payload)))
                return actual_post(action, payload)

            def tracked_http_close():
                closed["http"] = True
                actual_close()

            http.post = tracked_post
            http.close = tracked_http_close
            return http
        return fake_http

    monkeypatch.setattr(_DRIVER, "_slot_after_real_time", lambda **_kwargs: (
        "2026-09-28T01:00:00+00:00", "09:45:00", "2026-09-28", False,
    ))
    monkeypatch.setattr(
        _DRIVER, "_load_model_binding", lambda _source: ({"fixture": True}, configuration["model_name"])
    )
    monkeypatch.setattr(_DRIVER.ProfileLease, "acquire", lambda _profile: FakeLease())
    monkeypatch.setattr(_DRIVER, "create_bootstrap_application", application_factory)
    monkeypatch.setattr(_DRIVER, "ProductHttp", http_factory)

    result = _DRIVER.run(
        fresh_profile,
        tmp_path / "unused-source",
        initial_cash=configuration["initial_cash"],
        max_wait=5,
        symbols=symbols,
        require_buy_sell=False,
        out=out,
    )

    assert result["user_paper_uat"] == "NOT_READY"
    assert result["failure"] == "UAT_RESUME_ACTIVE_ONLY_START_NOT_READY"
    assert probes == ["probe"]
    assert [action for action, _ in http_calls] == [
        "open_paper_application", "start_paper_application",
    ]
    assert all(payload.get("active_only") is True for action, payload in http_calls
               if action == "start_paper_application")
    assert closed == {"application": True, "http": True}
    assert real_app._closed is True
    real_lease.close()

