"""CONTROLLED daily public Start routing; no source/model transport or UAT."""
from __future__ import annotations

import pytest

from aq_next.paper_application import PaperApplicationError
from test_paper_daily_source_rights import daily_source


@pytest.fixture(autouse=True)
def _open_original_host_without_background_pump(monkeypatch):
    import aq_next.paper_application as application_module

    original = application_module.open_assembled_paper_application

    def controlled_open(**kwargs):
        # Use the original factory's supported controlled mode. The real
        # desktop bootstrap still supplies auto_tick=True in production.
        return original(**{**kwargs, "auto_tick": False})

    monkeypatch.setattr(application_module, "open_assembled_paper_application", controlled_open)


@pytest.mark.parametrize("entry", ("inference", "start"))
def test_daily_explicit_start_reaches_original_owner_and_retains_missing_qualification(
    daily_source, entry,
):
    app = daily_source.app
    assert app._scheduler_thread is app._research_thread is app._source_thread is None
    assert app._scheduler_iteration_active == 0
    app.control("CONTROLLED-DAILY-PAUSE-FOR-QUALIFICATION", "PAUSE")
    assert app._scheduler.status()["plan_state"] == "PAUSED"
    before = app._runtime._ledger.snapshot()
    if entry == "inference":
        result = app.qualify_model_inference(command_key="CONTROLLED-DAILY-INFERENCE-ENTRY")
        probe = result
    else:
        result = app.qualify_runtime(start_key="CONTROLLED-DAILY-START-ENTRY")
        probe = result["inference_probe"]
    # The original owner reports actual absent prerequisites; accepting the
    # daily schema does not manufacture model, data or execution readiness.
    assert probe["state"] == "NOT_READY"
    assert probe["reason_codes"]
    assert probe["attempted_role_ids"] == []
    assert probe["broker_capability"] is False
    assert probe["live_capability"] is False
    assert app.spec.model_ready is False
    assert app.spec.paper_fill_ready is False
    assert app._runtime._ledger.snapshot() == before
    with pytest.raises(PaperApplicationError, match="PAPER_APPLICATION_CONFIG7_CAPABILITY_NOT_READY"):
        app._publish_model_readiness(object())
