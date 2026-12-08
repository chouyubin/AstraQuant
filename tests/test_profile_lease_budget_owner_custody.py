from __future__ import annotations

from contextlib import contextmanager
from decimal import Decimal
import os
from pathlib import Path
import threading
from types import SimpleNamespace

import pytest

import aq_next.persistence.profile_lease as profile_lease_module
from aq_next.persistence.profile_lease import (
    ProfileLease,
    ProfileLeaseError,
    profile_store_sqlite_commit,
    profile_store_sqlite_operation,
)
from aq_next.providers import budgeted
from aq_next.providers.budgeted import (
    BudgetGrant,
    BudgetKind,
    BudgetStore,
    ConsumptionPolicy,
)


def _owner(lease: ProfileLease, target: Path) -> BudgetStore:
    value = BudgetStore.__new__(BudgetStore)
    value._profile_lease = lease
    value._profile_store_target = target
    value.path = target
    return value


def test_pytest_imports_the_frozen_candidate_modules():
    candidate_root = Path(__file__).resolve().parents[1]
    for module in (profile_lease_module, budgeted):
        assert Path(module.__file__).resolve().is_relative_to(candidate_root)


def test_exact_original_owner_is_deduplicated_per_canonical_target_and_order(tmp_path):
    target_names = (
        ("remote-test-model-budget.sqlite3", "model-budget.sqlite3"),
        ("model-budget.sqlite3", "remote-test-model-budget.sqlite3"),
    )
    for index, names in enumerate(target_names):
        profile = tmp_path / f"profile-{index}"
        lease = ProfileLease.acquire(profile)
        try:
            owners = {}
            for name in names:
                target = profile / name
                owner = lease.get_or_create_budget_store_owner(
                    target, factory=lambda path: _owner(lease, path)
                )
                assert owner._profile_lease is lease
                assert owner._profile_store_target == target
                assert not target.exists()
                owners[name] = owner
                assert lease.get_or_create_budget_store_owner(
                    target, factory=lambda path: pytest.fail("cached owner invoked its factory")
                ) is owner
            assert owners[names[0]] is not owners[names[1]]
            assert len(lease._budget_store_owners) == 2
        finally:
            lease.close()
        assert lease._budget_store_owners == {}
        assert lease._budget_store_owner_bindings == {}


def test_same_target_concurrent_misses_publish_one_setdefault_winner(tmp_path, monkeypatch):
    profile = tmp_path / "profile"
    lease = ProfileLease.acquire(profile)
    target = profile / "model-budget.sqlite3"
    candidates = []
    returned = []
    failures = []
    barrier = threading.Barrier(2)

    @contextmanager
    def overlapping_path_scope(path, *, allow_leaf_replacement=False):
        canonical = lease.assert_store_path(path)
        try:
            yield canonical
        finally:
            lease.assert_store_path(path)

    # Keep the real path guard while allowing both controlled misses to reach
    # the lifecycle-condition setdefault concurrently on Windows too.
    monkeypatch.setattr(lease, "store_path_scope", overlapping_path_scope)

    def worker():
        def factory(path):
            candidate = _owner(lease, path)
            candidates.append(candidate)
            barrier.wait(timeout=5)
            return candidate

        try:
            returned.append(lease.get_or_create_budget_store_owner(target, factory=factory))
        except BaseException as exc:
            failures.append(exc)

    first = threading.Thread(target=worker)
    second = threading.Thread(target=worker)
    first.start()
    second.start()
    first.join(5)
    second.join(5)
    try:
        assert not first.is_alive() and not second.is_alive()
        assert not failures
        assert len(candidates) == 2
        assert len(returned) == 2
        assert returned[0] is returned[1]
        winner = returned[0]
        assert sum(candidate is winner for candidate in candidates) == 1
        assert all(candidate is winner or candidate not in returned for candidate in candidates)
        assert list(lease._budget_store_owners.values()) == [winner]
    finally:
        lease.close()


def test_invalid_factory_results_and_reentrant_mutation_leave_no_cached_owner(tmp_path):
    profile = tmp_path / "profile"
    lease = ProfileLease.acquire(profile)
    target = profile / "model-budget.sqlite3"
    other = profile / "other.sqlite3"
    outside = tmp_path / "outside.sqlite3"
    factory_calls = []
    try:
        with pytest.raises(ProfileLeaseError) as outside_path:
            lease.get_or_create_budget_store_owner(
                outside, factory=lambda path: factory_calls.append(path)
            )
        assert outside_path.value.code == "PROFILE_STORE_PATH_INVALID"
        assert factory_calls == []

        with pytest.raises(ProfileLeaseError) as wrong_type:
            lease.get_or_create_budget_store_owner(target, factory=lambda _path: object())
        assert wrong_type.value.code == "PROFILE_BUDGET_OWNER_FACTORY_INVALID"
        assert lease._budget_store_owners == {}

        with pytest.raises(ProfileLeaseError) as wrong_target:
            lease.get_or_create_budget_store_owner(
                target, factory=lambda path: _owner(lease, other)
            )
        assert wrong_target.value.code == "PROFILE_BUDGET_OWNER_FACTORY_INVALID"
        assert lease._budget_store_owners == {}

        def reentrant_factory(path):
            with pytest.raises(ProfileLeaseError) as nested:
                lease.get_or_create_budget_store_owner(
                    other, factory=lambda nested_path: _owner(lease, nested_path)
                )
            assert nested.value.code == "PROFILE_BUDGET_OWNER_FACTORY_REENTRANT"
            with pytest.raises(ProfileLeaseError) as close_attempt:
                lease.close()
            assert close_attempt.value.code == "PROFILE_BUDGET_OWNER_FACTORY_REENTRANT"
            return _owner(lease, path)

        with pytest.raises(ProfileLeaseError) as reentrant:
            lease.get_or_create_budget_store_owner(target, factory=reentrant_factory)
        assert reentrant.value.code == "PROFILE_BUDGET_OWNER_FACTORY_REENTRANT"
        assert lease.lifecycle_state == "ACTIVE"
        assert lease._fd >= 0
        assert lease._budget_store_owners == {}

        owner = lease.get_or_create_budget_store_owner(
            target, factory=lambda path: _owner(lease, path)
        )
        assert lease.get_or_create_budget_store_owner(
            target, factory=lambda _path: pytest.fail("failed factory poisoned the cache")
        ) is owner
        assert not target.exists()
    finally:
        lease.close()


def test_owner_references_are_cleared_on_close_release_uncertainty_and_reconstruction(
    tmp_path, monkeypatch
):
    profile = tmp_path / "profile"
    first = ProfileLease.acquire(profile)
    target = profile / "model-budget.sqlite3"
    original = first.get_or_create_budget_store_owner(
        target, factory=lambda path: _owner(first, path)
    )
    first.close()
    assert first._budget_store_owners == {}

    reconstructed = ProfileLease.acquire(profile)
    try:
        assert reconstructed is not first
        assert reconstructed._budget_store_owners == {}
        replacement = reconstructed.get_or_create_budget_store_owner(
            target, factory=lambda path: _owner(reconstructed, path)
        )
        assert replacement is not original
    finally:
        reconstructed.close()

    uncertain = ProfileLease.acquire(tmp_path / "uncertain")
    uncertain_target = uncertain.profile_root / "model-budget.sqlite3"
    uncertain.get_or_create_budget_store_owner(
        uncertain_target, factory=lambda path: _owner(uncertain, path)
    )

    def fail_unlock(_fd):
        raise OSError("controlled unlock uncertainty")

    monkeypatch.setattr(profile_lease_module, "_unlock", fail_unlock)
    with pytest.raises(ProfileLeaseError) as failed_close:
        uncertain.close()
    assert failed_close.value.code == "PROFILE_LEASE_RELEASE_FAILED"
    assert uncertain.lifecycle_state == "RELEASE_UNCERTAIN"
    assert uncertain._budget_store_owners == {}


@pytest.mark.skipif(not hasattr(os, "fork"), reason="host has no fork support")
def test_fork_child_invalidates_custodied_owners_without_clearing_parent(tmp_path):
    lease = ProfileLease.acquire(tmp_path / "profile")
    target = lease.profile_root / "model-budget.sqlite3"
    owner = lease.get_or_create_budget_store_owner(
        target, factory=lambda path: _owner(lease, path)
    )
    read_fd, write_fd = os.pipe()
    child = os.fork()
    if child == 0:
        try:
            os.close(read_fd)
            valid = lease.lifecycle_state == "FORK_INVALID" and lease._budget_store_owners == {}
            os.write(write_fd, b"1" if valid else b"0")
        finally:
            os.close(write_fd)
            os._exit(0)
    os.close(write_fd)
    try:
        result = os.read(read_fd, 1)
        _, status = os.waitpid(child, 0)
        assert os.waitstatus_to_exitcode(status) == 0
        assert result == b"1"
        assert lease._budget_store_owners[lease._store_path_key(target)] is owner
    finally:
        os.close(read_fd)
        lease.close()


def test_legacy_budget_store_decorator_keeps_behavior_when_owner_seam_is_absent(tmp_path, monkeypatch):
    monkeypatch.setattr(BudgetStore, "_profile_lease_owner_mutation_scope", None)
    assert vars(BudgetStore).get("_profile_lease_owner_mutation_scope") is None
    lease = ProfileLease.acquire(tmp_path / "profile")
    target = lease.profile_root / "model-budget.sqlite3"
    store = object.__new__(BudgetStore)
    store._profile_lease = lease
    store._profile_store_target = target
    store.path = target

    @profile_store_sqlite_operation
    def read_probe(self):
        assert lease._sqlite_connection_scopes
        return "legacy-path"

    try:
        assert read_probe(store) == "legacy-path"
        assert lease._budget_store_owners == {}
        assert lease._sqlite_connection_scopes == {}
        assert not target.exists()
    finally:
        lease.close()


def test_direct_object_new_wrapper_dispatches_owner_gate_before_sqlite(tmp_path, monkeypatch):
    lease = ProfileLease.acquire(tmp_path / "profile")
    target = lease.profile_root / "model-budget.sqlite3"
    wrapper = object.__new__(BudgetStore)
    wrapper._profile_lease = lease
    wrapper._profile_store_target = target
    wrapper.path = target
    events = []
    original_sqlite_scope = lease.sqlite_connection_scope

    @classmethod
    @contextmanager
    def owner_scope(cls, *, lease, target, wrapper):
        owner = lease.get_or_create_budget_store_owner(
            target, factory=lambda path: _owner(lease, path)
        )
        assert owner is not wrapper
        events.append("gate-enter")
        try:
            yield
        finally:
            events.append("gate-exit")

    @contextmanager
    def observed_sqlite_scope(*, target=None):
        events.append("sqlite-enter")
        assert events[-2] == "gate-enter"
        with original_sqlite_scope(target=target):
            yield
        events.append("sqlite-exit")

    monkeypatch.setattr(
        BudgetStore, "_profile_lease_owner_mutation_scope", owner_scope, raising=False
    )
    monkeypatch.setattr(lease, "sqlite_connection_scope", observed_sqlite_scope)

    @profile_store_sqlite_operation
    def direct_resources_read(self):
        events.append("body")
        return "attached"

    try:
        assert direct_resources_read(wrapper) == "attached"
        assert events == ["gate-enter", "sqlite-enter", "body", "sqlite-exit", "gate-exit"]
        assert len(lease._budget_store_owners) == 1
    finally:
        lease.close()


def test_actual_nested_data_reservation_uses_same_owner_gate_before_each_sqlite_scope(
    tmp_path, monkeypatch
):
    lease = ProfileLease.acquire(tmp_path / "profile")
    target = lease.profile_root / "remote-test-model-budget.sqlite3"
    store = object.__new__(BudgetStore)
    store._profile_lease = lease
    store._profile_store_target = target
    store.path = target
    events = []
    gate_depth = 0
    path_depth = 0
    gate_lock = threading.RLock()
    original_path_scope = lease.store_path_scope
    original_sqlite_scope = lease.sqlite_connection_scope
    policy_hash = "a" * 64
    policy = SimpleNamespace(
        kind=BudgetKind.DATA,
        owner_id=budgeted._DATA_USAGE_POLICY_OWNER_ID,
        consumption_policy=ConsumptionPolicy.UNLIMITED,
        grant_version=4,
        account_id="account-controlled-test",
        event_hash=policy_hash,
        max_input_bytes=budgeted.DEFAULT_MAX_INPUT_BYTES,
    )

    @contextmanager
    def observed_path_scope(path, *, allow_leaf_replacement=False):
        nonlocal path_depth
        with original_path_scope(path, allow_leaf_replacement=allow_leaf_replacement):
            path_depth += 1
            try:
                yield
            finally:
                path_depth -= 1

    @contextmanager
    def observed_sqlite_scope(*, target=None):
        assert path_depth > 0
        assert gate_depth > 0
        events.append(("sqlite-enter", gate_depth))
        with original_sqlite_scope(target=target):
            yield
        events.append(("sqlite-exit", gate_depth))

    @classmethod
    @contextmanager
    def owner_scope(cls, *, lease, target, wrapper):
        nonlocal gate_depth
        owner = lease.get_or_create_budget_store_owner(
            target, factory=lambda path: _owner(lease, path)
        )
        assert wrapper._profile_lease is lease
        assert lease._store_path_key(wrapper._profile_store_target) == lease._store_path_key(target)
        with gate_lock:
            gate_depth += 1
            events.append(("gate-enter", gate_depth, id(owner)))
            try:
                yield
            finally:
                events.append(("gate-exit", gate_depth, id(owner)))
                gate_depth -= 1

    @profile_store_sqlite_operation
    def fake_effective_policy(self, grant_id):
        assert grant_id == "grant-controlled-test"
        return policy

    @profile_store_sqlite_commit
    def fake_reserve(self, *args, **kwargs):
        return "controlled-reservation"

    monkeypatch.setattr(
        BudgetStore, "_profile_lease_owner_mutation_scope", owner_scope, raising=False
    )
    monkeypatch.setattr(BudgetStore, "effective_policy", fake_effective_policy)
    monkeypatch.setattr(BudgetStore, "reserve", fake_reserve)
    monkeypatch.setattr(lease, "store_path_scope", observed_path_scope)
    monkeypatch.setattr(lease, "sqlite_connection_scope", observed_sqlite_scope)

    try:
        result = store.reserve_data_provider_call(
            "grant-controlled-test",
            4,
            "account-controlled-test",
            "request-controlled-test",
            request_identity={"method": "GET", "resource": "/controlled"},
            expected_policy_hash=policy_hash,
            max_input_bytes=budgeted.DEFAULT_MAX_INPUT_BYTES,
        )
        assert result == "controlled-reservation"
        gate_enters = [event for event in events if event[0] == "gate-enter"]
        gate_exits = [event for event in events if event[0] == "gate-exit"]
        sqlite_enters = [event for event in events if event[0] == "sqlite-enter"]
        assert len(gate_enters) == len(gate_exits) == len(sqlite_enters) == 3
        assert all(event[1] > 0 for event in sqlite_enters)
        assert len({event[2] for event in gate_enters}) == 1
        assert gate_depth == 0
        assert path_depth == 0
        assert len(lease._budget_store_owners) == 1
        assert not target.exists()
    finally:
        lease.close()

def _install_owner_gate(monkeypatch, calls):
    @classmethod
    @contextmanager
    def owner_scope(cls, *, lease, target, wrapper):
        calls.append((cls, lease, target, wrapper))
        yield

    monkeypatch.setattr(
        BudgetStore, "_profile_lease_owner_mutation_scope", owner_scope, raising=False
    )


def _reject_sqlite_connect(monkeypatch):
    calls = []

    def fail_if_connected(*args, **kwargs):
        calls.append((args, kwargs))
        raise AssertionError("SQLite connection must not open on rejected custody")

    monkeypatch.setattr(budgeted.sqlite3, "connect", fail_if_connected)
    return calls


def test_factory_rejects_budgetstore_path_split_from_bound_target(tmp_path):
    lease = ProfileLease.acquire(tmp_path / "profile")
    target = lease.profile_root / "model-budget.sqlite3"
    outside = tmp_path / "outside.sqlite3"
    split = _owner(lease, target)
    split.path = outside
    try:
        with pytest.raises(ProfileLeaseError) as rejected:
            lease.get_or_create_budget_store_owner(
                target, factory=lambda _path: split
            )
        assert rejected.value.code == "PROFILE_BUDGET_OWNER_FACTORY_INVALID"
        assert lease._budget_store_owners == {}
        assert not target.exists()
        assert not outside.exists()
    finally:
        lease.close()


def test_cached_budgetstore_path_mutation_is_rejected_and_poison_evicted(
    tmp_path, monkeypatch
):
    lease = ProfileLease.acquire(tmp_path / "profile")
    target = lease.profile_root / "model-budget.sqlite3"
    outside = tmp_path / "outside.sqlite3"
    owner = lease.get_or_create_budget_store_owner(
        target, factory=lambda path: _owner(lease, path)
    )
    target_key = lease._store_path_key(target)
    owner.path = outside
    owner._profile_store_target = outside
    owner._profile_store_target_seal = outside
    gate_calls = []
    connect_calls = _reject_sqlite_connect(monkeypatch)
    _install_owner_gate(monkeypatch, gate_calls)

    try:
        with pytest.raises(ProfileLeaseError) as wrapper_rejected:
            owner.effective_policy("grant-controlled-test")
        assert wrapper_rejected.value.code == "PROFILE_BUDGET_OWNER_SEAM_INVALID"
        assert gate_calls == []
        assert connect_calls == []

        with pytest.raises(ProfileLeaseError) as cache_rejected:
            lease.get_or_create_budget_store_owner(
                target, factory=lambda path: _owner(lease, path)
            )
        assert cache_rejected.value.code == "PROFILE_BUDGET_OWNER_LOST"
        assert target_key not in lease._budget_store_owners
        assert not outside.exists()

        replacement = lease.get_or_create_budget_store_owner(
            target, factory=lambda path: _owner(lease, path)
        )
        assert replacement is not owner
        assert replacement.path == target
        assert connect_calls == []
    finally:
        lease.close()


@pytest.mark.parametrize(
    "decorator",
    [profile_store_sqlite_operation, profile_store_sqlite_commit],
    ids=["read", "commit"],
)
@pytest.mark.parametrize("path_case", ["missing", "empty", "outside"])
def test_budgetstore_sqlite_wrappers_reject_invalid_path_before_gate_body_or_connect(
    tmp_path, monkeypatch, decorator, path_case
):
    lease = ProfileLease.acquire(tmp_path / f"profile-{path_case}-{decorator.__name__}")
    target = lease.profile_root / "model-budget.sqlite3"
    outside = tmp_path / "outside.sqlite3"
    wrapper = _owner(lease, target)
    if path_case == "missing":
        del wrapper.path
    elif path_case == "empty":
        wrapper.path = ""
    else:
        wrapper.path = outside
    gate_calls = []
    body_calls = []
    connect_calls = _reject_sqlite_connect(monkeypatch)
    _install_owner_gate(monkeypatch, gate_calls)

    @decorator
    def read_probe(self):
        body_calls.append(True)
        return "body-ran"

    try:
        with pytest.raises(ProfileLeaseError) as rejected:
            read_probe(wrapper)
        assert rejected.value.code == "PROFILE_BUDGET_OWNER_SEAM_INVALID"
        assert gate_calls == []
        assert body_calls == []
        assert connect_calls == []
        assert lease._sqlite_connection_scopes == {}
        assert not outside.exists()
    finally:
        lease.close()


def test_budgetstore_reparse_path_is_rejected_before_owner_gate_or_body(tmp_path, monkeypatch):
    lease = ProfileLease.acquire(tmp_path / "profile")
    target = lease.profile_root / "model-budget.sqlite3"
    outside = tmp_path / "outside.sqlite3"
    reparse_path = lease.profile_root / "redirected-budget.sqlite3"
    sentinel = b"outside-store-preserved"
    outside.write_bytes(sentinel)
    try:
        os.symlink(outside, reparse_path)
    except OSError as exc:
        lease.close()
        pytest.skip(f"platform cannot create test reparse point: {exc}")

    wrapper = _owner(lease, target)
    wrapper.path = reparse_path
    gate_calls = []
    body_calls = []
    connect_calls = _reject_sqlite_connect(monkeypatch)
    _install_owner_gate(monkeypatch, gate_calls)

    @profile_store_sqlite_operation
    def read_probe(self):
        body_calls.append(True)
        return "body-ran"

    try:
        with pytest.raises(ProfileLeaseError) as rejected:
            read_probe(wrapper)
        assert rejected.value.code == "PROFILE_BUDGET_OWNER_SEAM_INVALID"
        assert gate_calls == []
        assert body_calls == []
        assert connect_calls == []
        assert not target.exists()
        assert outside.read_bytes() == sentinel
    finally:
        lease.close()


def test_original_budgetstore_hook_fails_closed_for_subclass_with_spoofed_hook(
    tmp_path, monkeypatch
):
    lease = ProfileLease.acquire(tmp_path / "profile")
    target = lease.profile_root / "model-budget.sqlite3"
    gate_calls = []
    subclass_gate_calls = []
    body_calls = []
    connect_calls = _reject_sqlite_connect(monkeypatch)

    class BudgetStoreSubclass(BudgetStore):
        @classmethod
        @contextmanager
        def _profile_lease_owner_mutation_scope(cls, *, lease, target, wrapper):
            subclass_gate_calls.append((cls, lease, target, wrapper))
            yield

    wrapper = object.__new__(BudgetStoreSubclass)
    wrapper._profile_lease = lease
    wrapper._profile_store_target = target
    wrapper.path = target

    @classmethod
    @contextmanager
    def original_owner_scope(cls, *, lease, target, wrapper):
        gate_calls.append((cls, lease, target, wrapper))
        yield

    monkeypatch.setattr(
        BudgetStore, "_profile_lease_owner_mutation_scope", original_owner_scope, raising=False
    )

    @profile_store_sqlite_operation
    def read_probe(self):
        body_calls.append(True)
        return "body-ran"

    try:
        with pytest.raises(ProfileLeaseError) as rejected:
            read_probe(wrapper)
        assert rejected.value.code == "PROFILE_BUDGET_OWNER_SUBCLASS_UNSUPPORTED"
        assert gate_calls == []
        assert subclass_gate_calls == []
        assert body_calls == []
        assert connect_calls == []
        assert lease._sqlite_connection_scopes == {}
    finally:
        lease.close()

def test_legacy_budgetstore_wrapper_still_rejects_split_path_without_owner_hook(
    tmp_path, monkeypatch
):
    monkeypatch.setattr(BudgetStore, "_profile_lease_owner_mutation_scope", None)
    assert vars(BudgetStore).get("_profile_lease_owner_mutation_scope") is None
    lease = ProfileLease.acquire(tmp_path / "profile")
    target = lease.profile_root / "model-budget.sqlite3"
    outside = tmp_path / "outside.sqlite3"
    wrapper = _owner(lease, target)
    wrapper.path = outside
    body_calls = []
    connect_calls = _reject_sqlite_connect(monkeypatch)

    @profile_store_sqlite_operation
    def read_probe(self):
        body_calls.append(True)
        return "body-ran"

    try:
        with pytest.raises(ProfileLeaseError) as rejected:
            read_probe(wrapper)
        assert rejected.value.code == "PROFILE_BUDGET_STORE_PATH_INVALID"
        assert body_calls == []
        assert connect_calls == []
        assert not outside.exists()
    finally:
        lease.close()


def _r3_race_grant(grant_id: str) -> BudgetGrant:
    return BudgetGrant(
        grant_id=grant_id,
        grant_version=1,
        account_id="r3-path-race-account",
        kind=BudgetKind.MODEL,
        currency="USD",
        total_limit=Decimal("5"),
        max_request_cost=Decimal("1"),
        max_calls=5,
        max_output_tokens=16,
        consumption_policy=ConsumptionPolicy.LIMITED,
    )


def _r3_store(tmp_path, operation: str):
    lease = ProfileLease.acquire(tmp_path / "profile")
    target = lease.profile_root / "model-budget.sqlite3"
    store = BudgetStore(target, profile_lease=lease)
    grant_id = "r3-seed-read-grant"
    if operation == "read":
        store.register_grant(_r3_race_grant(grant_id))
    return lease, store, target, grant_id


def _ledger_snapshot(connect, path: Path) -> tuple[tuple[tuple[object, ...], ...], ...]:
    connection = connect(path)
    try:
        return tuple(
            tuple(tuple(row) for row in connection.execute(query))
            for query in (
                "SELECT * FROM budget_grants ORDER BY grant_id",
                "SELECT * FROM budget_reservations ORDER BY grant_id,request_id",
                "SELECT * FROM budget_policy_events ORDER BY grant_id,event_seq",
            )
        )
    finally:
        connection.close()


def _install_r3_owner_gate(monkeypatch, events):
    @classmethod
    @contextmanager
    def owner_scope(cls, *, lease, target, wrapper):
        events.append("enter")
        try:
            yield
        finally:
            events.append("exit")

    monkeypatch.setattr(
        BudgetStore,
        "_profile_lease_owner_mutation_scope",
        owner_scope,
        raising=False,
    )


def _invoke_r3_path_operation(store, operation: str, grant_id: str):
    if operation == "read":
        return store.effective_policy(grant_id)
    return store.register_grant(_r3_race_grant("r3-raced-write-grant"))


def _assert_r3_grant_absent(sqlite_connect, target: Path, grant_id: str) -> None:
    connection = sqlite_connect(target)
    try:
        row = connection.execute(
            "SELECT grant_id FROM budget_grants WHERE grant_id=?", (grant_id,)
        ).fetchone()
        assert row is None
    finally:
        connection.close()


@pytest.mark.parametrize("operation", ["read", "commit"], ids=["real-read", "real-commit"])
@pytest.mark.parametrize("redirect", ["sibling", "outside"], ids=["sibling-db", "outside-profile"])
@pytest.mark.parametrize("mutate_binding", [False, True], ids=["path-only", "binding-and-path"])
def test_real_budgetstore_read_and_commit_reject_mutation_after_owner_admission(
    tmp_path, monkeypatch, operation, redirect, mutate_binding
):
    lease, store, target, grant_id = _r3_store(tmp_path, operation)
    redirected = (
        lease.profile_root / "paper-risk.sqlite3"
        if redirect == "sibling"
        else tmp_path / "outside-profile" / "paper-risk.sqlite3"
    )
    gate_events = []
    _install_r3_owner_gate(monkeypatch, gate_events)
    connect_entered = threading.Event()
    allow_connect = threading.Event()
    outcomes = {}
    original_connect = BudgetStore._connect
    original_sqlite_connect = budgeted.sqlite3.connect
    opened = []

    def block_at_real_connection(self):
        connect_entered.set()
        if not allow_connect.wait(10):
            raise AssertionError("test did not release the admitted connection")
        return original_connect(self)

    def observe_sqlite_connect(database, *args, **kwargs):
        opened.append(str(database))
        return original_sqlite_connect(database, *args, **kwargs)

    monkeypatch.setattr(BudgetStore, "_connect", block_at_real_connection)
    monkeypatch.setattr(budgeted.sqlite3, "connect", observe_sqlite_connect)

    def invoke():
        try:
            outcomes["result"] = _invoke_r3_path_operation(store, operation, grant_id)
        except BaseException as exc:
            outcomes["error"] = exc

    worker = threading.Thread(target=invoke)
    try:
        worker.start()
        assert connect_entered.wait(10)
        assert gate_events == ["enter"]
        store.path = redirected
        store._profile_store_target = redirected
        store._profile_store_target_seal = redirected
        if mutate_binding:
            store._profile_store_target = redirected
        allow_connect.set()
        worker.join(10)
        assert not worker.is_alive()
        assert isinstance(outcomes.get("error"), ProfileLeaseError)
        assert opened == []
        assert not redirected.exists()
        assert gate_events == ["enter", "exit"]
        if operation == "commit":
            _assert_r3_grant_absent(
                original_sqlite_connect, target, "r3-raced-write-grant"
            )
    finally:
        allow_connect.set()
        if worker.ident is not None:
            worker.join(10)
        store.path = target
        store._profile_store_target = target
        store._profile_store_target_seal = target
        lease.close()


@pytest.mark.parametrize("operation", ["read", "commit"], ids=["real-read", "real-commit"])
@pytest.mark.parametrize("redirect", ["sibling", "outside"], ids=["sibling-db", "outside-profile"])
@pytest.mark.parametrize(
    "pause_phase", ["before_sqlite_open", "after_sqlite_open"],
    ids=["between-check-and-connect", "after-connect-before-postcheck"],
)
def test_budgetstore_connection_uses_one_admitted_path_through_postcheck(
    tmp_path, monkeypatch, operation, redirect, pause_phase
):
    lease, store, target, grant_id = _r3_store(tmp_path, operation)
    canonical_target = lease.assert_store_path(target)
    redirected = (
        lease.profile_root / "paper-risk.sqlite3"
        if redirect == "sibling"
        else tmp_path / "outside-profile" / "paper-risk.sqlite3"
    )
    sibling_bytes = None
    if redirect == "sibling":
        sibling_store = BudgetStore(redirected, profile_lease=lease)
        sibling_store.register_grant(_r3_race_grant("r4-event-sibling-ledger"))
        sibling_bytes = redirected.read_bytes()
    gate_events = []
    _install_r3_owner_gate(monkeypatch, gate_events)
    connect_entered = threading.Event()
    allow_connect = threading.Event()
    outcomes = {}
    original_sqlite_connect = budgeted.sqlite3.connect
    opened = []

    def pause_real_sqlite_connect(database, *args, **kwargs):
        opened.append(str(database))
        if pause_phase == "before_sqlite_open":
            connect_entered.set()
            if not allow_connect.wait(10):
                raise AssertionError("test did not release SQLite before opening")
            return original_sqlite_connect(database, *args, **kwargs)
        connection = original_sqlite_connect(database, *args, **kwargs)
        connect_entered.set()
        if not allow_connect.wait(10):
            connection.close()
            raise AssertionError("test did not release the open SQLite connection")
        return connection

    monkeypatch.setattr(budgeted.sqlite3, "connect", pause_real_sqlite_connect)

    def invoke():
        try:
            outcomes["result"] = _invoke_r3_path_operation(store, operation, grant_id)
        except BaseException as exc:
            outcomes["error"] = exc

    worker = threading.Thread(target=invoke)
    try:
        worker.start()
        assert connect_entered.wait(10)
        assert gate_events == ["enter"]
        store.path = redirected
        store._profile_store_target_seal = redirected
        allow_connect.set()
        worker.join(10)
        assert not worker.is_alive()
        assert isinstance(outcomes.get("error"), ProfileLeaseError)
        assert opened == [str(canonical_target)]
        assert target.is_file()
        if redirect == "outside":
            assert not redirected.exists()
        else:
            assert redirected.is_file()
            assert redirected.read_bytes() == sibling_bytes
        assert gate_events == ["enter", "exit"]
        if operation == "commit":
            _assert_r3_grant_absent(
                original_sqlite_connect, target, "r3-raced-write-grant"
            )
    finally:
        allow_connect.set()
        if worker.ident is not None:
            worker.join(10)
        store.path = target
        store._profile_store_target = target
        store._profile_store_target_seal = target
        lease.close()


def test_v8_live_capture_uses_the_snapshot_path_if_owner_binding_changes_during_connect(
    tmp_path, monkeypatch
):
    lease, store, target, _grant_id = _r3_store(tmp_path, "commit")
    store.register_grant(_r3_race_grant("r3-v8-capture-grant"))
    canonical_target = lease.assert_store_path(target)
    redirected = lease.profile_root / "paper-risk.sqlite3"
    original_sqlite_connect = budgeted.sqlite3.connect
    opened = []
    connect_entered = threading.Event()
    mutation_done = threading.Event()
    outcomes = {}

    def pause_before_v8_sqlite_open(database, *args, **kwargs):
        opened.append(str(database))
        connect_entered.set()
        if not mutation_done.wait(10):
            raise AssertionError("test did not mutate the live owner path")
        return original_sqlite_connect(database, *args, **kwargs)

    monkeypatch.setattr(budgeted.sqlite3, "connect", pause_before_v8_sqlite_open)

    def mutate_during_capture():
        if not connect_entered.wait(10):
            outcomes["mutation_error"] = AssertionError("V8 capture did not reach SQLite")
            mutation_done.set()
            return
        store.path = redirected
        store._profile_store_target = redirected
        store._profile_store_target_seal = redirected
        mutation_done.set()

    mutator = threading.Thread(target=mutate_during_capture)
    try:
        with lease.snapshot_barrier() as snapshot_cut:
            mutator.start()
            try:
                outcomes["result"] = store.capture_profile_backup_v8_cut_owner_row(
                    snapshot_cut=snapshot_cut,
                    expected_account_id="r3-path-race-account",
                )
            except BaseException as exc:
                outcomes["error"] = exc
            mutator.join(10)
            assert not mutator.is_alive()
            assert "mutation_error" not in outcomes
            store.path = target
            store._profile_store_target = target
            store._profile_store_target_seal = target
        assert isinstance(outcomes.get("error"), budgeted.BudgetedProviderError)
        assert opened == [canonical_target.as_uri() + "?mode=ro&immutable=1"]
        assert target.is_file()
        assert not redirected.exists()
    finally:
        mutation_done.set()
        if mutator.ident is not None:
            mutator.join(10)
        store.path = target
        store._profile_store_target = target
        store._profile_store_target_seal = target
        lease.close()


def test_cached_owner_cannot_retarget_to_a_valid_sibling_ledger(tmp_path, monkeypatch):
    lease = ProfileLease.acquire(tmp_path / "profile")
    target = lease.profile_root / "model-budget.sqlite3"
    sibling = lease.profile_root / "paper-risk.sqlite3"
    original_store = BudgetStore(target, profile_lease=lease)
    original_store.register_grant(_r3_race_grant("r4-original-ledger"))
    sibling_store = BudgetStore(sibling, profile_lease=lease)
    sibling_store.register_grant(_r3_race_grant("r4-sibling-ledger"))
    cached_owner = lease.get_or_create_budget_store_owner(
        target, factory=lambda canonical: _owner(lease, canonical),
    )
    original_before = _ledger_snapshot(budgeted.sqlite3.connect, target)
    sibling_before = _ledger_snapshot(budgeted.sqlite3.connect, sibling)
    original_bytes = target.read_bytes()
    sibling_bytes = sibling.read_bytes()
    original_connect = budgeted.sqlite3.connect
    actual_connects = []
    gate_calls = []

    def observe_connect(database, *args, **kwargs):
        actual_connects.append(str(database))
        return original_connect(database, *args, **kwargs)

    monkeypatch.setattr(budgeted.sqlite3, "connect", observe_connect)
    _install_owner_gate(monkeypatch, gate_calls)
    cached_owner.path = sibling
    cached_owner._profile_store_target = sibling
    cached_owner._profile_store_target_seal = sibling

    try:
        with pytest.raises(ProfileLeaseError) as rejected:
            cached_owner.reserve(
                "r4-sibling-ledger", "r4-redirect-attempt", "r4-payload", Decimal("1"), 1,
            )
        assert rejected.value.code == "PROFILE_BUDGET_OWNER_SEAM_INVALID"
        assert actual_connects == []
        assert gate_calls == []
        assert _ledger_snapshot(original_connect, target) == original_before
        assert _ledger_snapshot(original_connect, sibling) == sibling_before
        assert target.read_bytes() == original_bytes
        assert sibling.read_bytes() == sibling_bytes
    finally:
        lease.close()


def test_budgetstore_connect_requires_scope_and_pathless_read_only_uses_lease_binding(
    tmp_path, monkeypatch,
):
    lease = ProfileLease.acquire(tmp_path / "profile")
    target = lease.profile_root / "model-budget.sqlite3"
    writer = BudgetStore(target, profile_lease=lease)
    writer.register_grant(_r3_race_grant("r4-scope-grant"))
    reader = BudgetStore.open_existing_read_only(target, profile_lease=lease)
    original_connect = budgeted.sqlite3.connect
    actual_connects = []

    def observe_connect(database, *args, **kwargs):
        actual_connects.append((str(database), kwargs.copy()))
        return original_connect(database, *args, **kwargs)

    monkeypatch.setattr(budgeted.sqlite3, "connect", observe_connect)

    try:
        with pytest.raises(ProfileLeaseError) as no_scope:
            writer._connect()
        assert no_scope.value.code == "PROFILE_SQLITE_SCOPE_REQUIRED"
        assert actual_connects == []

        with lease.operation(), lease.sqlite_connection_scope():
            connection = reader._connect()
            try:
                assert connection.execute("PRAGMA query_only").fetchone()[0] == 1
            finally:
                connection.close()
        assert [value.casefold() for value, _kwargs in actual_connects] == [
            (target.as_uri() + "?mode=ro").casefold()
        ]
        assert actual_connects[0][1] == {
            "uri": True, "timeout": 10, "isolation_level": None,
        }

        sibling = lease.profile_root / "paper-risk.sqlite3"
        with lease.operation(), lease.sqlite_connection_scope(target=sibling):
            with pytest.raises(ProfileLeaseError) as wrong_target:
                reader._connect()
        assert wrong_target.value.code == "PROFILE_BUDGET_STORE_PATH_INVALID"
        assert len(actual_connects) == 1
    finally:
        lease.close()


def test_budgetstore_nested_scopes_and_healthy_two_target_operations(tmp_path, monkeypatch):
    lease = ProfileLease.acquire(tmp_path / "profile")
    first_path = lease.profile_root / "model-budget.sqlite3"
    second_path = lease.profile_root / "paper-risk.sqlite3"
    first = BudgetStore(first_path, profile_lease=lease)
    second = BudgetStore(second_path, profile_lease=lease)
    first.register_grant(_r3_race_grant("r4-first-grant"))
    second.register_grant(_r3_race_grant("r4-second-grant"))
    original_connect = budgeted.sqlite3.connect
    actual_connects = []

    def observe_connect(database, *args, **kwargs):
        actual_connects.append(str(database))
        return original_connect(database, *args, **kwargs)

    monkeypatch.setattr(budgeted.sqlite3, "connect", observe_connect)

    def assert_target_connections(targets, *, expect_immutable_reads):
        normalized = [value.casefold() for value in actual_connects]
        immutable_marker = "?mode=ro&immutable=1"
        writer_paths = [value for value in normalized if immutable_marker not in value]
        immutable_reads = [value for value in normalized if immutable_marker in value]
        assert writer_paths == [str(path).casefold() for path in targets]
        expected_immutable_reads = (
            [(path.as_uri() + immutable_marker).casefold() for path in targets]
            if expect_immutable_reads else []
        )
        assert immutable_reads == expected_immutable_reads

    try:
        with lease.operation():
            with lease.sqlite_connection_scope(target=first_path):
                with lease.sqlite_connection_scope():
                    connection = first._connect()
                    connection.close()
        with lease.operation():
            with lease.sqlite_connection_scope():
                with lease.sqlite_connection_scope(target=second_path):
                    connection = second._connect()
                    connection.close()
        assert_target_connections((first_path, second_path), expect_immutable_reads=False)

        actual_connects.clear()
        assert first.effective_policy("r4-first-grant").grant_id == "r4-first-grant"
        assert second.effective_policy("r4-second-grant").grant_id == "r4-second-grant"
        assert_target_connections((first_path, second_path), expect_immutable_reads=False)

        actual_connects.clear()
        first.revoke_grant("r4-first-grant")
        second.revoke_grant("r4-second-grant")
        assert_target_connections((first_path, second_path), expect_immutable_reads=True)
    finally:
        lease.close()


def test_resources_style_object_new_binds_once_and_unregistered_object_fails_closed(
    tmp_path, monkeypatch,
):
    lease = ProfileLease.acquire(tmp_path / "profile")
    target = lease.profile_root / "model-budget.sqlite3"
    initialized = BudgetStore(target, profile_lease=lease)
    initialized.register_grant(_r3_race_grant("r4-resource-grant"))

    # Match paper_runtime_resources' constructorless Resource initialization:
    # Lease first, then the one original target assignment, then path.
    resource_owner = object.__new__(BudgetStore)
    resource_owner._profile_lease = lease
    resource_owner._profile_store_target = profile_lease_module.bind_profile_store_target(
        lease, target, profile_root=lease.profile_root,
    )
    resource_owner.path = target
    resource_owner._read_only = True
    assert lease._budget_store_owner_target(resource_owner) == target

    unregistered = object.__new__(BudgetStore)
    object.__setattr__(unregistered, "_profile_lease", lease)
    object.__setattr__(unregistered, "_profile_store_target", target)
    object.__setattr__(unregistered, "_profile_store_target_seal", target)
    object.__setattr__(unregistered, "path", target)
    original_connect = budgeted.sqlite3.connect
    actual_connects = []

    def observe_connect(database, *args, **kwargs):
        actual_connects.append(str(database))
        return original_connect(database, *args, **kwargs)

    monkeypatch.setattr(budgeted.sqlite3, "connect", observe_connect)
    try:
        with lease.operation(), lease.sqlite_connection_scope():
            connection = resource_owner._connect()
            connection.close()
            with pytest.raises(ProfileLeaseError) as missing_binding:
                unregistered._connect()
        assert missing_binding.value.code == "PROFILE_BUDGET_OWNER_LOST"
        assert actual_connects == [(target.as_uri() + "?mode=ro").casefold()]
    finally:
        lease.close()

