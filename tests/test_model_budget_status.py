"""Display the limiting budget without granting or spending it."""
from decimal import localcontext
import hashlib
import json
from types import SimpleNamespace

from aq_next.providers.budgeted import BudgetStore
from aq_next.workbench import Workbench
from test_budgeted_provider import RecordingOpener, _client, _grant


def test_request_count_is_limited_by_cost_not_just_call_count_and_is_read_only(tmp_path, *, isolated_profile_lease_factory):
    path = tmp_path / "budget.sqlite3"
    store = BudgetStore(path, profile_lease=isolated_profile_lease_factory(path, parent=True))
    store.register_grant(_grant(total="64", per_request="4", calls=32))
    for index in range(11):
        store.reserve("model-main-v1", f"controlled-{index}", f"hash-{index}", "4", 16)
    opener = RecordingOpener()
    client = _client(store, opener, cost="4")
    before = hashlib.sha256(path.read_bytes()).hexdigest()
    result = client.budget_status()
    assert result["remaining_calls"] == 21
    assert result["available_request_count"] == 5
    assert result["remaining_units"] == "20"
    assert result["execution_authority"] is False
    assert result["status"] == "AVAILABLE"
    assert hashlib.sha256(path.read_bytes()).hexdigest() == before
    assert opener.calls == 0
    assert "secret" not in json.dumps(result)
    assert "127.0.0.1" not in json.dumps(result)


def test_small_decimal_context_cannot_round_up_affordability(tmp_path, *, isolated_profile_lease_factory):
    store = BudgetStore(tmp_path / "budget.sqlite3", profile_lease=isolated_profile_lease_factory(tmp_path / "budget.sqlite3", parent=True))
    store.register_grant(_grant(total="1.999999999", per_request="1", calls=20))
    client = _client(store, RecordingOpener())
    with localcontext() as context:
        context.prec = 3
        assert client.budget_status()["available_request_count"] == 1


def test_exhausted_revoked_and_unknown_cost_do_not_claim_affordable_requests(tmp_path, *, isolated_profile_lease_factory):
    store = BudgetStore(tmp_path / "budget.sqlite3", profile_lease=isolated_profile_lease_factory(tmp_path / "budget.sqlite3", parent=True))
    store.register_grant(_grant(total="1", calls=5))
    client = _client(store, RecordingOpener())
    unknown = _client(store, RecordingOpener(), cost=None)
    assert unknown.budget_status()["available_request_count"] is None
    assert unknown.budget_status()["status"] == "UNKNOWN"
    store.reserve("model-main-v1", "controlled", "hash", "1", 16)
    assert client.budget_status()["status"] == "EXHAUSTED"
    store.revoke_grant("model-main-v1")
    assert client.budget_status()["status"] == "REVOKED"
    assert client.budget_status()["available_request_count"] == 0


def test_budget_display_failure_exposes_no_exception_payload(tmp_path, *, isolated_profile_lease_factory):
    lease = isolated_profile_lease_factory(tmp_path)
    bench = Workbench(tmp_path, profile_lease=lease)
    assert bench._model_budget_status()["status"] == "UNAVAILABLE"
    assert not (tmp_path / "model-budget.sqlite3").exists()

    def failure():
        raise RuntimeError("credential=must-not-be-displayed")

    bench.application = SimpleNamespace(strategy_model_client=SimpleNamespace(budget_status=failure))
    result = bench._model_budget_status()
    assert result == {"status": "UNKNOWN", "error": "MODEL_BUDGET_READ_FAILED", "execution_authority": False}
