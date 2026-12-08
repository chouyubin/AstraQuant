from __future__ import annotations

import copy
import dataclasses
import hashlib
import importlib.util
import json
import os
import re
import shutil
import subprocess
import textwrap
import sys
import threading
import uuid
from pathlib import Path

import pytest

from aq_next.contracts import digest
from aq_next.execution import paper_default_policy as canonical_policy
from aq_next.paper_account_config import (
    CONFIG6_PROSPECTIVE_CANDIDATE_SCHEMA_V2,
    build_config6_prospective_candidate_v2,
    build_config6_prospective_subject,
)


ACCOUNT_ID = "paper-account-0123456789"
LEGACY_POLICY_2_MANIFEST_SHA256 = (
    "be07194d5227f4211262d0bf9f77910ef749ef96a0377442c6ff548a5411c9c0"
)


def _seed() -> dict[str, object]:
    grant_id = "paper-model-grant-" + hashlib.sha256(
        ACCOUNT_ID.encode("utf-8")
    ).hexdigest()[:24]
    return {
        "schema": CONFIG6_PROSPECTIVE_CANDIDATE_SCHEMA_V2,
        "account_id": ACCOUNT_ID,
        "initial_cash_minor": 10_000_000,
        "profile_binding_hash": "a" * 64,
        "profile_lease_instance_nonce": "b" * 64,
        "profile_lease_lifecycle_generation": 3,
        "canonical_choices": {
            "model_name": "mimo-v2.6-pro",
            "max_cash_fraction": "0.20",
            "max_position_lots": 2,
            "research_interval_minutes": 15,
            "market_observation_interval_seconds": 60,
            "closeout_choice": "AFTER_WINDOW_PLUS_2_MINUTES",
        },
        "public_model_route_projection_digest": "c" * 64,
        "public_model_route_generation": 4,
        "server_defaults": {
            "universe_mode": "ALL_MARKET",
            "research_mode": "LAYERED",
            "strategy_version": "paper-default@1",
            "schedule_id": "paper-default-schedule",
            "schedule_version": 2,
            "calendar_id": "CN-TRADE-DAYS-2026",
            "calendar_digest": "d" * 64,
            "trading_days": ["2026-10-14", "2026-10-15"],
            "trusted_clock_display_name": "可信系统时钟",
        },
        "planned_grant_identity": {
            "account_id": ACCOUNT_ID,
            "model_grant_id": grant_id,
            "model_grant_version": 1,
            "model_account_id": ACCOUNT_ID,
        },
        "selected_source_route_scope_projection": {
            "provider_id": "USER_CONFIGURED_OPENAI_COMPATIBLE",
            "requested_model_id": "mimo-v2.6-pro",
            "route_scope": {"endpoint_identity": "https://example.invalid/v1"},
        },
    }


def _load_owner_module():
    module_name = f"_stage11_policy_source_{uuid.uuid4().hex}"
    source = Path(canonical_policy.__file__).resolve()
    spec = importlib.util.spec_from_file_location(module_name, source)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    spec.loader.exec_module(module)
    return module_name, module


@pytest.fixture
def policy_module():
    module_name, module = _load_owner_module()
    try:
        yield module
    finally:
        sys.modules.pop(module_name, None)


@pytest.fixture
def subject():
    candidate = build_config6_prospective_candidate_v2(seed_payload=_seed())
    return build_config6_prospective_subject(candidate)


def _canonical_owner_digest(module) -> str:
    source_hash = hashlib.sha256(
        Path(module.__file__).resolve().read_bytes()
    ).hexdigest()
    return digest({
        "schema": "AQN-PAPER-POLICY-SOURCE-STATE/1",
        "owner_source_sha256": source_hash,
        "implementations": tuple(
            f"paper-default-policy/{version}" for version in range(2, 9)
        ),
        "fee_schedule_binding": module.fee_schedule_binding(),
        "lot_rule_binding": module._config6_policy_lot_rule_binding(),
        "revocation_generation": module._CONFIG6_POLICY_OWNER_STATE.revocation_generation,
    })


def test_real_source_snapshot_is_stable_subject_bound_and_read_only(
    policy_module, subject, monkeypatch,
):
    copied_subject = copy.copy(subject)
    with pytest.raises(policy_module.LedgerError) as subject_error:
        policy_module.observe_config6_generation(subject=copied_subject)
    assert subject_error.value.code == "PAPER_DEFAULT_POLICY_SUBJECT_INVALID"

    def forbidden_factory(**kwargs):
        pytest.fail("observation must not construct a configured policy")

    monkeypatch.setattr(policy_module, "paper_default_policy_from_config", forbidden_factory)
    first = policy_module.observe_config6_generation(subject=subject)
    second = policy_module.observe_config6_generation(subject=subject)

    assert first.owner_id == "POLICY_SOURCE"
    assert first.owner_instance_nonce == first.owner_instance_nonce.lower()
    assert len(first.owner_instance_nonce) == 64
    assert first.observation_generation == 1
    assert second.observation_generation == 1
    assert second.owner_instance_nonce == first.owner_instance_nonce
    assert first.subject_digest == subject.prospective_candidate_digest
    assert first.source_state_digest == _canonical_owner_digest(policy_module)
    assert second.source_state_digest == first.source_state_digest
    assert first.state == "READY"
    assert first.blockers == ()
    with policy_module.pin_config6_generation(first) as pinned:
        assert pinned is None


def test_policy_source_generation_rejects_copies_tampering_foreign_and_continuation(
    policy_module, subject,
):
    observed = policy_module.observe_config6_generation(subject=subject)

    copied = copy.copy(observed)
    with pytest.raises(policy_module.LedgerError) as copied_error:
        with policy_module.pin_config6_generation(copied):
            pass
    assert copied_error.value.code == "PAPER_DEFAULT_POLICY_GENERATION_STALE"

    tampered = policy_module.observe_config6_generation(subject=subject)
    object.__setattr__(tampered, "source_state_digest", "0" * 64)
    with pytest.raises(policy_module.LedgerError) as tampered_error:
        with policy_module.pin_config6_generation(tampered):
            pass
    assert tampered_error.value.code == "PAPER_DEFAULT_POLICY_GENERATION_STALE"

    foreign_name, foreign_module = _load_owner_module()
    try:
        foreign = foreign_module.observe_config6_generation(subject=subject)
        assert foreign.owner_instance_nonce != observed.owner_instance_nonce
        with pytest.raises(policy_module.LedgerError) as foreign_error:
            with policy_module.pin_config6_generation(foreign):
                pass
        assert foreign_error.value.code == "PAPER_DEFAULT_POLICY_GENERATION_STALE"
    finally:
        sys.modules.pop(foreign_name, None)

    with pytest.raises(policy_module.LedgerError) as continuation_error:
        with policy_module.pin_config6_generation(
            observed, own_commit_continuation=object(),
        ):
            pass
    assert continuation_error.value.code == (
        "PAPER_DEFAULT_POLICY_OWN_COMMIT_CONTINUATION_UNSUPPORTED"
    )


def test_policy_source_reload_revokes_prior_observation_and_reissues_nonce(
    policy_module, subject,
):
    prior = policy_module.observe_config6_generation(subject=subject)
    state = policy_module._CONFIG6_POLICY_OWNER_STATE
    original_lock = state.lock
    original_pin_depth = state.pin_depth
    loader = policy_module.__spec__.loader
    assert loader is not None
    loader.exec_module(policy_module)

    current = policy_module.observe_config6_generation(subject=subject)
    assert state is policy_module._CONFIG6_POLICY_OWNER_STATE
    assert state.lock is original_lock
    assert state.pin_depth is original_pin_depth
    assert current.owner_instance_nonce != prior.owner_instance_nonce
    assert current.observation_generation == prior.observation_generation + 1
    assert current.source_state_digest != prior.source_state_digest
    with pytest.raises(policy_module.LedgerError) as stale_error:
        with policy_module.pin_config6_generation(prior):
            pass
    assert stale_error.value.code == "PAPER_DEFAULT_POLICY_GENERATION_STALE"


def test_reload_inside_same_thread_pin_is_rejected_without_reset(
    policy_module, subject,
):
    observed = policy_module.observe_config6_generation(subject=subject)
    state = policy_module._CONFIG6_POLICY_OWNER_STATE
    original_nonce = state.nonce
    loader = policy_module.__spec__.loader
    assert loader is not None

    with policy_module.pin_config6_generation(observed):
        with pytest.raises(policy_module.LedgerError) as reload_error:
            loader.exec_module(policy_module)
        assert reload_error.value.code == "PAPER_DEFAULT_POLICY_RELOAD_DURING_PIN"
        assert state.nonce == original_nonce
        assert state.pin_depth[threading.get_ident()] == 1
        with policy_module.pin_config6_generation(observed):
            pass

    assert threading.get_ident() not in state.pin_depth
    current = policy_module.observe_config6_generation(subject=subject)
    assert current.owner_instance_nonce == observed.owner_instance_nonce
    assert current.observation_generation == observed.observation_generation


def test_reload_waits_for_other_thread_pin_then_invalidates_old_ticket(
    policy_module, subject,
):
    observed = policy_module.observe_config6_generation(subject=subject)
    loader = policy_module.__spec__.loader
    assert loader is not None
    started = threading.Event()
    finished = threading.Event()
    failure: list[BaseException] = []

    def reload_owner():
        started.set()
        try:
            loader.exec_module(policy_module)
        except BaseException as exc:
            failure.append(exc)
        finally:
            finished.set()

    with policy_module.pin_config6_generation(observed):
        thread = threading.Thread(target=reload_owner)
        thread.start()
        assert started.wait(2)
        assert not finished.wait(0.05)
    thread.join(5)

    assert not thread.is_alive()
    assert not failure
    assert finished.is_set()
    current = policy_module.observe_config6_generation(subject=subject)
    assert current.owner_instance_nonce != observed.owner_instance_nonce
    assert current.observation_generation == observed.observation_generation + 1
    with pytest.raises(policy_module.LedgerError) as stale_error:
        with policy_module.pin_config6_generation(observed):
            pass
    assert stale_error.value.code == "PAPER_DEFAULT_POLICY_GENERATION_STALE"


def test_failed_policy_reload_revokes_state_and_can_retry(
    policy_module, subject, monkeypatch,
):
    prior = policy_module.observe_config6_generation(subject=subject)
    state = policy_module._CONFIG6_POLICY_OWNER_STATE
    loader = policy_module.__spec__.loader
    assert loader is not None

    import builtins

    original_import = builtins.__import__

    def fail_contract_digest_import(name, globals=None, locals=None, fromlist=(), level=0):
        if name == "aq_next.contracts" and "digest" in tuple(fromlist or ()):
            raise ImportError("injected aq_next.contracts failure")
        return original_import(name, globals, locals, fromlist, level)

    with monkeypatch.context() as patch:
        patch.setattr(builtins, "__import__", fail_contract_digest_import)
        with pytest.raises(ImportError, match="injected aq_next.contracts failure"):
            loader.exec_module(policy_module)

    assert state.reloading is False
    assert state.recovery_required is True
    assert state.nonce is None
    assert state.observations == {}
    assert state.pin_depth == {}

    lock_results = []

    def probe_owner_lock():
        acquired = state.lock.acquire(blocking=False)
        lock_results.append(acquired)
        if acquired:
            state.lock.release()

    lock_probe = threading.Thread(target=probe_owner_lock)
    lock_probe.start()
    lock_probe.join(2)
    assert not lock_probe.is_alive()
    assert lock_results == [True]

    with pytest.raises(policy_module.LedgerError) as unavailable:
        policy_module.observe_config6_generation(subject=subject)
    assert unavailable.value.code == "PAPER_DEFAULT_POLICY_OWNER_STATE_UNAVAILABLE"

    loader.exec_module(policy_module)
    assert state.recovery_required is False
    current = policy_module.observe_config6_generation(subject=subject)
    assert current.owner_instance_nonce != prior.owner_instance_nonce
    assert current.observation_generation == prior.observation_generation + 1
    with pytest.raises(policy_module.LedgerError) as stale_error:
        with policy_module.pin_config6_generation(prior):
            pass
    assert stale_error.value.code == "PAPER_DEFAULT_POLICY_GENERATION_STALE"


def test_reload_fence_covers_full_module_execution_until_commit(
    policy_module, subject, tmp_path, monkeypatch,
):
    prior = policy_module.observe_config6_generation(subject=subject)
    state = policy_module._CONFIG6_POLICY_OWNER_STATE
    loader = policy_module.__spec__.loader
    assert loader is not None

    entered = threading.Event()
    resume = threading.Event()
    reload_errors = []
    original_dataclass = dataclasses.dataclass
    reload_thread_name = "stage11-r3-reload-window"

    def gated_dataclass(*args, **kwargs):
        if threading.current_thread().name == reload_thread_name:
            entered.set()
            if not resume.wait(5):
                raise TimeoutError("reload-window test gate timed out")
            raise RuntimeError("injected failure after former reload-commit point")
        return original_dataclass(*args, **kwargs)

    def reload_owner():
        try:
            loader.exec_module(policy_module)
        except BaseException as exc:
            reload_errors.append(f"{type(exc).__name__}: {exc}")

    monkeypatch.setattr(dataclasses, "dataclass", gated_dataclass)
    reload_thread = threading.Thread(
        target=reload_owner, name=reload_thread_name,
    )
    reload_thread.start()
    gate_reached = entered.wait(5)
    if not gate_reached:
        resume.set()
        reload_thread.join(5)
        pytest.fail("reload did not reach the post-former-commit dataclass gate")

    state_at_gate = {
        "reloading": state.reloading,
        "recovery_required": state.recovery_required,
        "loaded": state.loaded,
    }
    during = None
    try:
        during = policy_module.observe_config6_generation(subject=subject)
        observation_during_reload = "READY" if during.state == "READY" else during.state
        with policy_module.pin_config6_generation(during):
            pin_during_reload = True
    except policy_module.LedgerError as exc:
        observation_during_reload = exc.code
        pin_during_reload = False
    finally:
        resume.set()
        reload_thread.join(5)

    assert not reload_thread.is_alive()
    abort_state = {
        "reloading": state.reloading,
        "recovery_required": state.recovery_required,
        "nonce_cleared": state.nonce is None,
        "observations_cleared": state.observations == {},
        "pin_depth_cleared": state.pin_depth == {},
    }
    try:
        policy_module.observe_config6_generation(subject=subject)
    except policy_module.LedgerError as exc:
        fail_closed_error = exc.code
    else:
        fail_closed_error = None

    lock_results = []

    def probe_owner_lock():
        acquired = state.lock.acquire(blocking=False)
        lock_results.append(acquired)
        if acquired:
            state.lock.release()

    lock_probe = threading.Thread(target=probe_owner_lock)
    lock_probe.start()
    lock_probe.join(2)
    lock_free_after_abort = not lock_probe.is_alive() and lock_results == [True]

    retry_error = None
    try:
        loader.exec_module(policy_module)
    except BaseException as exc:
        retry_error = f"{type(exc).__name__}: {exc}"
    recovered = not state.recovery_required and not state.reloading
    fresh = policy_module.observe_config6_generation(subject=subject)

    def stale_error(ticket):
        try:
            with policy_module.pin_config6_generation(ticket):
                pass
        except policy_module.LedgerError as exc:
            return exc.code
        return None

    prior_ticket_error = stale_error(prior)
    during_ticket_error = stale_error(during) if during is not None else None
    evidence = {
        "schema": "AQN-STAGE11-RELOAD-COMPLETION-WINDOW/1",
        "candidate_policy_source": str(Path(policy_module.__file__).resolve()),
        "candidate_policy_source_sha256": hashlib.sha256(
            Path(policy_module.__file__).resolve().read_bytes()
        ).hexdigest(),
        "candidate_test_source": str(Path(__file__).resolve()),
        "candidate_test_source_sha256": hashlib.sha256(
            Path(__file__).resolve().read_bytes()
        ).hexdigest(),
        "gate_reached_after_former_commit_point": gate_reached,
        "state_at_dataclass_gate": state_at_gate,
        "observation_during_incomplete_reload": observation_during_reload,
        "pin_during_incomplete_reload": pin_during_reload,
        "reload_errors": reload_errors,
        "abort_state": abort_state,
        "fail_closed_error_before_retry": fail_closed_error,
        "owner_lock_free_after_abort": lock_free_after_abort,
        "retry_error": retry_error,
        "recovered_after_complete_retry": recovered,
        "prior_ticket_error_after_retry": prior_ticket_error,
        "incomplete_reload_ticket_error_after_retry": during_ticket_error,
        "fresh_generation": fresh.observation_generation,
        "fresh_nonce_differs_from_prior": fresh.owner_instance_nonce != prior.owner_instance_nonce,
    }
    evidence_path = Path(os.environ.get(
        "AQ_STAGE11_RELOAD_WINDOW_PATH",
        tmp_path / "reload-completion-window.json",
    ))
    evidence_path.parent.mkdir(parents=True, exist_ok=True)
    evidence_path.write_text(
        json.dumps(evidence, ensure_ascii=False, sort_keys=True, indent=2),
        encoding="utf-8",
    )

    assert gate_reached is True
    assert state_at_gate["reloading"] is True
    assert state_at_gate["recovery_required"] is False
    assert observation_during_reload == (
        "PAPER_DEFAULT_POLICY_OWNER_STATE_UNAVAILABLE"
    )
    assert pin_during_reload is False
    assert reload_errors == [
        "RuntimeError: injected failure after former reload-commit point"
    ]
    assert abort_state == {
        "reloading": False,
        "recovery_required": True,
        "nonce_cleared": True,
        "observations_cleared": True,
        "pin_depth_cleared": True,
    }
    assert fail_closed_error == "PAPER_DEFAULT_POLICY_OWNER_STATE_UNAVAILABLE"
    assert lock_free_after_abort is True
    assert retry_error is None
    assert recovered is True
    assert fresh.observation_generation > prior.observation_generation
    assert fresh.owner_instance_nonce != prior.owner_instance_nonce
    assert prior_ticket_error == "PAPER_DEFAULT_POLICY_GENERATION_STALE"
    if during is not None:
        assert during_ticket_error == "PAPER_DEFAULT_POLICY_GENERATION_STALE"

def test_lot_rule_source_bytes_are_bound_into_owner_generation(tmp_path):
    candidate_root = Path(os.environ.get(
        "AQ_STAGE11_CANDIDATE_ROOT", Path(__file__).resolve().parents[1],
    )).resolve()
    probe_root = tmp_path / "lot-rule-probe"
    probe_source = probe_root / "src"
    probe_package = probe_source / "aq_next"
    shutil.copytree(
        candidate_root / "src" / "aq_next",
        probe_package,
        ignore=shutil.ignore_patterns("__pycache__", "*.pyc"),
    )

    policy_file = probe_package / "execution" / "paper_default_policy.py"
    lot_rules_file = probe_package / "execution" / "lot_rules.py"
    policy_hash = hashlib.sha256(policy_file.read_bytes()).hexdigest()
    lot_rules_text = lot_rules_file.read_text(encoding="utf-8")
    old_rule = '    "STAR", 200, 1,'
    assert lot_rules_text.count(old_rule) == 1

    program = textwrap.dedent("""\
        import hashlib
        import json
        import os
        from pathlib import Path
        from aq_next.execution import paper_default_policy as policy
        from aq_next.execution.lot_rules import board_lot_for
        from aq_next.paper_account_config import (
            build_config6_prospective_candidate_v2,
            build_config6_prospective_subject,
        )

        seed = json.loads(os.environ["AQ_STAGE11_LOT_PROBE_SEED"])
        candidate = build_config6_prospective_candidate_v2(seed_payload=seed)
        subject = build_config6_prospective_subject(candidate)
        observation = policy.observe_config6_generation(subject=subject)
        print(json.dumps({
            "star_min_quantity": board_lot_for("688001.SH").min_quantity,
            "lot_rule_binding": policy._config6_policy_lot_rule_binding(),
            "source_state_digest": observation.source_state_digest,
            "policy_source_sha256": hashlib.sha256(
                Path(policy.__file__).read_bytes()
            ).hexdigest(),
        }, sort_keys=True))
    """)
    env = os.environ.copy()
    env["AQ_STAGE11_LOT_PROBE_SEED"] = json.dumps(
        _seed(), ensure_ascii=False, sort_keys=True,
    )
    inherited_paths = []
    candidate_source = (candidate_root / "src").resolve()
    for raw_path in env.get("PYTHONPATH", "").split(os.pathsep):
        if not raw_path:
            continue
        try:
            if Path(raw_path).resolve() == candidate_source:
                continue
        except (OSError, RuntimeError):
            pass
        inherited_paths.append(raw_path)
    env["PYTHONPATH"] = os.pathsep.join([str(probe_source), *inherited_paths])

    def read_probe():
        result = subprocess.run(
            [sys.executable, "-c", program],
            cwd=probe_root,
            env=env,
            check=True,
            capture_output=True,
            text=True,
            timeout=30,
        )
        return json.loads(result.stdout)

    before = read_probe()
    lot_rules_text = lot_rules_text.replace(old_rule, '    "STAR", 201, 1,')
    lot_rules_file.write_text(lot_rules_text, encoding="utf-8")
    after = read_probe()
    differential = {
        "schema": "AQN-STAGE11-LOT-RULE-DIFFERENTIAL/1",
        "candidate_root": str(candidate_root),
        "disposable_probe_root": str(probe_root),
        "policy_source_sha256_unchanged": policy_hash,
        "before": before,
        "after": after,
    }
    differential_path = os.environ.get("AQ_STAGE11_LOT_DIFF_PATH")
    if differential_path:
        destination = Path(differential_path)
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_text(
            json.dumps(differential, ensure_ascii=False, sort_keys=True, indent=2),
            encoding="utf-8",
        )

    assert before["star_min_quantity"] == 200

    assert after["star_min_quantity"] == 201
    assert before["policy_source_sha256"] == policy_hash
    assert after["policy_source_sha256"] == policy_hash
    assert (
        before["lot_rule_binding"]["source_sha256"]
        != after["lot_rule_binding"]["source_sha256"]
    )
    assert before["source_state_digest"] != after["source_state_digest"]

def test_legacy_policy_2_manifest_bytes_hash_and_dataclass_shape_are_unchanged():
    policy = canonical_policy.paper_default_policy_from_config(
        policy_id="PAPER_DEFAULT_POLICY",
        known_at="2026-09-15T17:00:00+08:00",
        instruments=("600000.SH", "000001.SZ"),
    )
    raw = json.dumps(
        policy.manifest(), ensure_ascii=False, sort_keys=True,
        separators=(",", ":"), allow_nan=False,
    ).encode("utf-8")
    assert hashlib.sha256(raw).hexdigest() == LEGACY_POLICY_2_MANIFEST_SHA256
    assert policy.manifest()["implementation"] == "paper-default-policy/2"
    assert tuple(canonical_policy.PaperDefaultPolicy.__dataclass_fields__) == (
        "policy_id", "fee_profiles", "rules", "known_at", "max_cash_fraction",
        "max_pairs", "simulation_closeout_policy_id", "quantity_contract_id",
        "max_order_quantity", "partial_fill_policy_id", "capacity_policy_id",
        "participation_rate", "fee_policy_id",
        "minute_bar_source_provider_contract_ids", "phase_execution_json",
    )


def test_actual_process_source_and_test_provenance_is_candidate_local(tmp_path):
    candidate_root = Path(os.environ.get(
        "AQ_STAGE11_CANDIDATE_ROOT", Path(__file__).resolve().parents[1],
    )).resolve()
    source_root = candidate_root / "src"
    policy_path = Path(canonical_policy.__file__).resolve()
    test_path = Path(__file__).resolve()
    assert policy_path.is_relative_to(source_root)
    assert test_path.is_relative_to(candidate_root / "tests")

    imported = []
    for name, module in sorted(sys.modules.items()):
        if name != "aq_next" and not name.startswith("aq_next."):
            continue
        raw_path = getattr(module, "__file__", None)
        if not raw_path:
            continue
        path = Path(raw_path).resolve()
        if path.is_file() and path.suffix == ".py":
            assert path.is_relative_to(source_root)
            imported.append({
                "module": name,
                "path": str(path),
                "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
            })
    assert any(item["path"] == str(policy_path) for item in imported)
    assert any(item["path"].endswith("paper_account_config.py") for item in imported)

    candidate = build_config6_prospective_candidate_v2(seed_payload=_seed())
    subject = build_config6_prospective_subject(candidate)
    owner_observation = canonical_policy.observe_config6_generation(subject=subject)
    assert owner_observation.owner_id == "POLICY_SOURCE"
    assert owner_observation.observation_generation == 1
    assert owner_observation.subject_digest == subject.prospective_candidate_digest
    assert owner_observation.source_state_digest == _canonical_owner_digest(canonical_policy)
    with canonical_policy.pin_config6_generation(owner_observation):
        pass
    cache_value = os.environ.get("PYTHONPYCACHEPREFIX")
    cache_root = Path(cache_value).resolve() if cache_value else None
    cache_files = sorted(str(path) for path in cache_root.rglob("*.pyc")) if cache_root else []
    assert not cache_files
    provenance = {
        "schema": "AQN-STAGE11-ACTUAL-TEST-PROCESS/1",
        "pid": os.getpid(),
        "python": sys.executable,
        "cwd": os.getcwd(),
        "candidate_root": str(candidate_root),
        "source_root": str(source_root),
        "pythonpath": os.environ.get("PYTHONPATH", ""),
        "source_test": {
            "path": str(test_path),
            "sha256": hashlib.sha256(test_path.read_bytes()).hexdigest(),
        },
        "canonical_policy_source": {
            "path": str(policy_path),
            "sha256": hashlib.sha256(policy_path.read_bytes()).hexdigest(),
        },
        "imported_aq_next_modules": imported,
        "owner_observation": {
            "owner_id": owner_observation.owner_id,
            "owner_instance_nonce": owner_observation.owner_instance_nonce,
            "observation_generation": owner_observation.observation_generation,
            "subject_digest": owner_observation.subject_digest,
            "source_state_digest": owner_observation.source_state_digest,
            "lot_rule_dependency": canonical_policy._config6_policy_lot_rule_binding(),
            "state": owner_observation.state,
            "blockers": [
                {"owner": item.owner, "code": item.code}
                for item in owner_observation.blockers
            ],
        },
        "pycache_prefix": str(cache_root) if cache_root else None,
        "pycache_files_before_write": cache_files,
    }
    destination = Path(os.environ.get(
        "AQ_STAGE11_PROVENANCE_PATH", tmp_path / "actual-source-process.json",
    ))
    destination.parent.mkdir(parents=True, exist_ok=True)
    destination.write_text(
        json.dumps(provenance, ensure_ascii=False, sort_keys=True, indent=2),
        encoding="utf-8",
    )