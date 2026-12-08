import pytest
from test_close_available_preview_chain import make_env, _preview, _confirm
from test_manual_confirmation_lookup import original_rows, forbid_mutations


@pytest.mark.parametrize("confirmed", [False, True])
def test_aggregate_lookup_never_confirms_or_prepares_recovery(make_env, monkeypatch, confirmed):
    env = make_env()
    _, request = _preview(env, "batch-lookup")
    if confirmed:
        accepted = _confirm(env, request)
        assert accepted["status"] == "SUBMITTED", accepted
    before, jobs = env.ledger.snapshot(), original_rows(env.raw)
    plan = env.runtime._session_store.load_close_available_plan(request["command_key"])
    def forbidden(*args, **kwargs): pytest.fail("lookup cannot execute or prepare an aggregate")
    forbid_mutations(monkeypatch, env.raw)
    for name in ("confirm_close_available_preview", "prepare_close_available_replay", "close_available", "_assert_runtime_active"):
        monkeypatch.setattr(env.runtime, name, forbidden)
    result = env.runtime.read_manual_order_confirmation(request=request)
    assert result["read_only"] is True
    if confirmed:
        assert result["status"] == "RESOLVED", result
        receipt = result["result"]["operation_receipt"]
        assert receipt["items"] == accepted["operation_receipt"]["items"]
        assert receipt["receipt_state_meaning"] == "ACCEPTED_IS_NOT_FILLED"
        assert result["result"]["retry_same_confirmation"] is False
    else:
        assert result["status"] == "UNKNOWN" and result["result"] is None
    assert env.ledger.snapshot() == before and original_rows(env.raw) == jobs
    assert env.runtime._session_store.load_close_available_plan(request["command_key"]) == plan


def test_partially_committed_batch_remains_unknown_without_replaying_missing_child(make_env, monkeypatch):
    env = make_env()
    _, request = _preview(env, "partial-batch-lookup")
    original_submit = env.raw.submit_manual_order
    calls = []
    def one_only(*args, **kwargs):
        calls.append(kwargs.get("command_key"))
        if len(calls) > 1:
            raise RuntimeError("controlled interruption before second child commit")
        return original_submit(*args, **kwargs)
    with monkeypatch.context() as scope:
        scope.setattr(env.raw, "submit_manual_order", one_only)
        _confirm(env, request)
    assert len(env.ledger.snapshot()["orders"]) == 1
    before, jobs = env.ledger.snapshot(), original_rows(env.raw)
    forbid_mutations(monkeypatch, env.raw)
    result = env.runtime.read_manual_order_confirmation(request=request)
    assert result["status"] == "UNKNOWN" and result["result"] is None
    assert env.ledger.snapshot() == before and original_rows(env.raw) == jobs
