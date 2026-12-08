"""CONTROLLED original Scheduler admission fences for daily preset reads."""
from copy import deepcopy

import pytest

from aq_next.paper_account_config import inspect_account_configuration
from aq_next.paper_scheduler import PaperScheduler
from aq_next.runtime import ApplicationRuntimeError, _validate_preset_activation_binding
from test_daily_source_consumer_binding import daily_source_host


@pytest.fixture(autouse=True)
def original_host_without_background_pump(monkeypatch):
    import aq_next.paper_application as application_module

    original = application_module.open_assembled_paper_application
    monkeypatch.setattr(
        application_module, "open_assembled_paper_application",
        lambda **kwargs: original(**{**kwargs, "auto_tick": False}),
    )


def test_daily_execution_scope_requires_stored_scheduler_admission(daily_source_host, monkeypatch):
    _bootstrap, app, _resources, _market, _settings, _clock, _scope = daily_source_host
    runtime = app._runtime
    before = deepcopy(runtime._ledger.snapshot())
    configured = inspect_account_configuration(app._profile_dir)
    body = configured["configuration"]
    task_id = "CONTROLLED-UNADMITTED-DAILY-PRESET"
    activation = {
        "schema_id": "AQN-PAPER-PRESET-TASK-BINDING/1",
        "activation_command_key": "CONTROLLED-NOT-AN-ACTIVATION",
        "activation_task_key": task_id,
        "task_key": task_id,
        "schedule_id": body["schedule_id"],
        "manifest_version": body["schedule"]["version"],
        "scheduled_for": "2026-09-21T16:00:00+08:00",
        "preset_ref": {"preset_id": "CONTROLLED-UNADMITTED", "version": 1},
        "preset_digest": "a" * 64,
        "configuration_digest": body["digest"],
        "qualification_report_digest": "b" * 64,
        "request_digest": "c" * 64,
        "activation_generation": 1,
    }
    assert _validate_preset_activation_binding(activation, task_key=task_id) == activation
    checked = []
    original = PaperScheduler.assert_preset_activation_current

    def record_original(owner, binding):
        checked.append(owner)
        return original(owner, binding)

    monkeypatch.setattr(PaperScheduler, "assert_preset_activation_current", record_original)
    with runtime._daily_research_execution_scope(None, None, task_id="CONTROLLED-BASE"):
        assert not hasattr(runtime._daily_research_execution, "value")
    with pytest.raises(ApplicationRuntimeError, match="DAILY_RESEARCH_BINDING_INVALID") as refused:
        with runtime._daily_research_execution_scope(body, activation, task_id=task_id):
            pytest.fail("a supplied configuration must not admit a task")
    assert checked == [app._scheduler]
    assert getattr(refused.value.__cause__, "code", None) == "PRESET_ACTIVATION_STALE_RESULT"
    assert not hasattr(runtime._daily_research_execution, "value")
    assert runtime._daily_research_spec.policy is app.spec.policy
    assert runtime._ledger.snapshot() == before
