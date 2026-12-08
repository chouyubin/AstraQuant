"""Generated real Ledger command histories, compared with a small test oracle."""
from dataclasses import replace
from decimal import Decimal
from pathlib import Path
import tempfile

from hypothesis import HealthCheck, given, settings, strategies as st

from aq_next.persistence.ledger import LedgerError
from test_ledger_round_quota import accept, admission
from test_transaction_ledger import make, terms, _store_at


@settings(max_examples=30, deadline=None, database=None, derandomize=True,
          suppress_health_check=[HealthCheck.function_scoped_fixture])
@given(history=st.lists(st.tuples(st.sampled_from(["ACCEPT", "CANCEL", "REPLACE", "REOPEN"]), st.sampled_from([25, 50, 100])), min_size=1, max_size=16))
def test_rejections_replay_replacement_and_restart_preserve_quota(history, tmp_path):
    with tempfile.TemporaryDirectory(dir=tmp_path) as directory:
        assert Path(directory).resolve().is_relative_to(tmp_path.resolve())
        store, _ = make(Path(directory))
        caps = {"round_max_buy_qty": 150, "round_max_orders": 4}
        accepted_count, active = 0, {}
        for i, (operation, quantity) in enumerate(history):
            before = store.snapshot()
            if operation == "REOPEN":
                store = _store_at(store.path)
                assert store.snapshot() == before
            elif operation == "CANCEL" and active:
                old_id = next(iter(active))
                store.cancel("cancel:"+str(i), before["version"], old_id)
                del active[old_id]
            elif operation in {"ACCEPT", "REPLACE"}:
                t = terms(quantity=quantity)
                old_id = next(iter(active)) if operation == "REPLACE" and active else None
                key = "command:"+str(i)
                used = sum(active.values()) - (active.get(old_id, 0) if old_id else 0)
                admissible = accepted_count < 4 and used + quantity <= 150
                try:
                    if old_id:
                        bound = admission(store, t, caps=caps)
                        result = store.replace(key, before["version"], old_id, t, risk_admission=bound)
                        assert store.replace(key, before["version"], old_id, t, risk_admission=bound) == result
                    else:
                        result, bound = accept(store, key, t, caps=caps)
                        assert store.accept(key, before["version"], t, risk_admission=bound) == result
                except LedgerError as exc:
                    assert not admissible
                    if exc.code == "INSUFFICIENT_CASH":
                        available = Decimal(before["available_cash"]) + (Decimal("10.20") * active[old_id] + 5 if old_id else 0)
                        assert available < Decimal("10.20") * quantity + 5
                    else:
                        assert exc.code.startswith("QUOTA_EXCEEDED_")
                    assert store.snapshot() == before
                    assert store.command_receipt(key)["status"] == "ABSENT"
                else:
                    assert admissible
                    accepted_count += 1
                    if old_id:
                        del active[old_id]
                    active[result["order_id"]] = quantity
            usage = store.quota_view("persistent-task-1", caps=caps)
            assert usage["orders_used"] == accepted_count <= 4
            assert usage["bought_qty"] == usage["total_qty"] == sum(active.values()) <= 150
            assert usage["sold_qty"] == 0
            assert Decimal(usage["buy_amount"]) == Decimal("10.20") * sum(active.values())
            assert not usage["unknown"]
