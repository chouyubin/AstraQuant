"""Current-home integration boundary; no real profile, data or model calls."""
from types import SimpleNamespace
from threading import RLock

from aq_next.workbench import Workbench


def make_workbench(ledger):
    workbench = Workbench.__new__(Workbench)
    workbench.application = SimpleNamespace(
        spec=SimpleNamespace(account_id="account-a", strategy_version="v1", account_configuration_digest="a"*64),
        _runtime=SimpleNamespace(_ledger=ledger),
    )
    workbench._lock=RLock()
    workbench.snapshots={}
    workbench.graph_records=[]
    workbench.results={}
    workbench.validation_session=None
    workbench.strategy_store=SimpleNamespace(messages=lambda **kwargs: [])
    return workbench


def test_home_context_uses_bound_account_and_refuses_foreign_ledger():
    wb=make_workbench(SimpleNamespace(snapshot=lambda: {"account_id":"account-b","version":3,"cash":"555.00","lots":[]}))
    value=wb._home_model_context()
    context=value["home_account_context"]
    assert context["account"]["account_id"] == "account-a"
    assert "555.00" not in str(context)
    assert value["same_account_home_conversation"] == []


def test_home_context_does_not_leak_read_failure_or_fetch_sources():
    def unreadable():
        raise RuntimeError("PRIVATE_EXCEPTION_DETAIL")
    wb=make_workbench(SimpleNamespace(snapshot=unreadable))
    wb.data_sources=lambda: (_ for _ in ()).throw(AssertionError("must not open source settings"))
    value=wb._home_model_context()
    assert "PRIVATE_EXCEPTION_DETAIL" not in str(value)
    assert value["home_account_context"]["data_inventory"]["model_input_authorized"] is None
    assert value["home_account_context"]["data_inventory"]["execution_authority"] is False


def test_home_gateway_preserves_original_graph_snapshot_binding_and_inventory_bound():
    wb=make_workbench(SimpleNamespace(snapshot=lambda: {"account_id":"account-a","version":3,"cash":"555.00","lots":[]}))
    wb.summary=lambda snapshot: snapshot
    wb.snapshots={str(i):{"snapshot_id":f"snapshot-{i}","content_hash":"b"*64,"origin":"OBSERVED_FREE","source_provider_id":"IFIND","cutoff":"2026-10-30T15:00:00+08:00"} for i in range(10)}
    wb.graph_records=[{"record_id":"graph-one","snapshot_hash":"b"*64,"status":"COMPLETED","decision":{"bull_thesis":"original recorded conclusion"}}]
    context=wb._home_model_context()
    inventory=context["home_account_context"]["data_inventory"]
    assert len(inventory["snapshots"]) == 8
    assert inventory["snapshots_truncated"] is True
    assert context["graph_record"]["recorded_summary"]["bull_thesis"] == "original recorded conclusion"
    assert context["graph_record"]["current_market_freshness"] == "UNKNOWN"
