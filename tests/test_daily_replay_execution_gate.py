from pathlib import Path
from types import MappingProxyType, SimpleNamespace

from aq_next.data import paper_market_data
from aq_next.daily_replay_execution_gate import refuse_unqualified_daily_replay


def _arguments(runtime, qualification, *, historical_reader, execute):
    return {
        "runtime": runtime,
        "qualification": qualification,
        "resources": object(),
        "application": object(),
        "profile_lease": object(),
        "execution_policy": object(),
        "knowledge_cutoff": "2026-09-21T16:00:00+08:00",
        "decision_at": "2026-09-21T16:00:00+08:00",
        "wall_valid_until": "2026-11-08T18:00:00+08:00",
        "historical_reader": historical_reader,
        "execute": execute,
    }


def test_empty_catalog_binds_then_refuses_and_clears_without_read_or_execute(monkeypatch):
    monkeypatch.setattr(
        paper_market_data, "_AUDITED_PIT_SOURCE_RIGHTS_CATALOG", MappingProxyType({}),
    )
    events = []

    class Runtime:
        def bind_daily_replay_market_time(self, **kwargs):
            events.append(("bind", kwargs))

        def clear_daily_replay_market_time(self):
            events.append(("clear",))

    class Qualification:
        def inspect(self, **kwargs):
            events.append(("inspect", kwargs))
            return SimpleNamespace(
                reason_codes=("PAPER_REPLAY_HISTORICAL_SOURCE_NOT_QUALIFIED",),
            )

    def forbidden(*_args, **_kwargs):
        events.append(("forbidden",))

    result = refuse_unqualified_daily_replay(**_arguments(
        Runtime(), Qualification(), historical_reader=forbidden, execute=forbidden,
    ))

    assert [event[0] for event in events] == ["bind", "inspect", "clear"]
    assert events[0][1] == {
        "knowledge_cutoff": "2026-09-21T16:00:00+08:00",
        "decision_at": "2026-09-21T16:00:00+08:00",
        "wall_valid_until": "2026-11-08T18:00:00+08:00",
    }
    assert result == {
        "execution_status": "NOT_EXECUTED",
        "code": "PAPER_REPLAY_HISTORICAL_SOURCE_NOT_QUALIFIED",
        "source_qualified": False,
        "model_called": False,
        "orders_submitted": False,
        "final_acceptance": False,
    }


def test_inspection_reason_code_is_preserved_and_execution_is_not_called(monkeypatch):
    monkeypatch.setattr(
        paper_market_data, "_AUDITED_PIT_SOURCE_RIGHTS_CATALOG", MappingProxyType({}),
    )
    events = []

    class Runtime:
        def bind_daily_replay_market_time(self, **_kwargs):
            events.append("bind")

        def clear_daily_replay_market_time(self):
            events.append("clear")

    class Qualification:
        def inspect(self, **_kwargs):
            events.append("inspect")
            return SimpleNamespace(reason_codes=("PAPER_REPLAY_OWNER_BINDING_INVALID",))

    def forbidden(*_args, **_kwargs):
        events.append("forbidden")

    result = refuse_unqualified_daily_replay(**_arguments(
        Runtime(), Qualification(), historical_reader=forbidden, execute=forbidden,
    ))

    assert result["code"] == "PAPER_REPLAY_OWNER_BINDING_INVALID"
    assert result["execution_status"] == "NOT_EXECUTED"
    assert events == ["bind", "inspect", "clear"]


def test_bind_failure_skips_inspection_and_execution_but_attempts_clear(monkeypatch):
    monkeypatch.setattr(
        paper_market_data, "_AUDITED_PIT_SOURCE_RIGHTS_CATALOG", MappingProxyType({}),
    )
    events = []

    class Runtime:
        def bind_daily_replay_market_time(self, **_kwargs):
            events.append("bind")
            error = RuntimeError("market time rejected")
            error.code = "DAILY_REPLAY_MARKET_TIME_INVALID"
            raise error

        def clear_daily_replay_market_time(self):
            events.append("clear")

    class Qualification:
        def inspect(self, **_kwargs):
            events.append("inspect")

    def forbidden(*_args, **_kwargs):
        events.append("forbidden")

    result = refuse_unqualified_daily_replay(**_arguments(
        Runtime(), Qualification(), historical_reader=forbidden, execute=forbidden,
    ))

    assert result["code"] == "DAILY_REPLAY_MARKET_TIME_INVALID"
    assert result["execution_status"] == "NOT_EXECUTED"
    assert events == ["bind", "clear"]


def test_clear_failure_after_bind_is_reported_and_execution_is_not_called(monkeypatch):
    monkeypatch.setattr(
        paper_market_data, "_AUDITED_PIT_SOURCE_RIGHTS_CATALOG", MappingProxyType({}),
    )
    events = []

    class Runtime:
        def bind_daily_replay_market_time(self, **_kwargs):
            events.append("bind")

        def clear_daily_replay_market_time(self):
            events.append("clear")
            error = RuntimeError("clear failed")
            error.code = "PAPER_REPLAY_MARKET_TIME_CLEAR_FAILED"
            raise error

    class Qualification:
        def inspect(self, **_kwargs):
            events.append("inspect")
            return SimpleNamespace(reason_codes=("PAPER_REPLAY_OWNER_BINDING_INVALID",))

    def forbidden(*_args, **_kwargs):
        events.append("forbidden")

    result = refuse_unqualified_daily_replay(**_arguments(
        Runtime(), Qualification(), historical_reader=forbidden, execute=forbidden,
    ))

    assert result["code"] == "PAPER_REPLAY_MARKET_TIME_CLEAR_FAILED"
    assert result["execution_status"] == "NOT_EXECUTED"
    assert events == ["bind", "inspect", "clear"]


def test_execute_entry_refuses_before_profile_http_or_reader(tmp_path, monkeypatch, capsys):
    import importlib.util

    script = Path(__file__).resolve().parents[1] / "scripts" / "run_paper_real_uat.py"
    spec = importlib.util.spec_from_file_location("daily_replay_execution_driver", script)
    driver = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(driver)

    def forbidden(*_args, **_kwargs):
        raise AssertionError("replay entry touched a profile or runtime")

    for name in (
        "_assert_fresh_profile", "create_bootstrap_application",
        "build_product_runtime_resources", "handler_for_bootstrap", "ThreadingHTTPServer",
    ):
        monkeypatch.setattr(driver, name, forbidden)
    monkeypatch.setattr(driver.ProfileLease, "acquire", forbidden)

    code = driver.main([
        "--daily-replay-execute",
        "--knowledge-cutoff", "2026-09-21T16:00:00+08:00",
        "--decision-at", "2026-09-21T16:00:00+08:00",
        "--wall-valid-until", "2026-11-08T18:00:00+08:00",
    ])
    captured = capsys.readouterr()
    assert code == 2
    assert captured.err.strip() == "PAPER_REPLAY_HISTORICAL_SOURCE_NOT_QUALIFIED"
    assert captured.out == ""
    assert list(tmp_path.iterdir()) == []

    legacy = driver.main([
        "--profile", str(tmp_path / "would-be-profile"),
        "--advance-trading-days",
        "--run-date", "2026-09-21",
        "--run-time", "16:00:00",
    ])
    legacy_captured = capsys.readouterr()
    assert legacy == 2
    assert legacy_captured.err.strip() == "PAPER_REPLAY_HISTORICAL_SOURCE_NOT_QUALIFIED"
    assert legacy_captured.out == ""
    assert not (tmp_path / "would-be-profile").exists()
