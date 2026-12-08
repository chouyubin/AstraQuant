"""Focused DATA-only preparation checks using the original CONFIG/7 fixture."""

from copy import deepcopy
import importlib.util
import json
from pathlib import Path

import pytest

from aq_next import paper_account_config
from aq_next.paper_scheduler import ScheduleManifest
from test_daily_account_config import body as fixture_body
from test_daily_account_config import request as fixture_request


_SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "run_paper_real_uat.py"
_SPEC = importlib.util.spec_from_file_location("daily_replay_preparation_driver", _SCRIPT)
assert _SPEC is not None and _SPEC.loader is not None
driver = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(driver)


def _rebound_fixture(days: tuple[str, ...]) -> dict:
    payload = deepcopy(fixture_request())
    prior = payload["schedule"]
    schedule = ScheduleManifest(
        schedule_id=prior["schedule_id"],
        version=prior["version"],
        calendar_id=prior["calendar_id"],
        trading_days=days,
        run_times=tuple(prior["run_times"]),
        window_start=prior["window_start"],
        window_end=prior["window_end"],
        freeze_time=prior["freeze_time"],
        max_lateness_seconds=prior["max_lateness_seconds"],
        max_clock_uncertainty_seconds=prior["max_clock_uncertainty_seconds"],
        timezone=prior["timezone"],
        schema=prior["schema"],
    ).validated().body()
    payload["schedule"] = schedule
    policy_digest, calendar_digest = paper_account_config.expected_binding_digests(
        policy_id=payload["policy_id"],
        symbols=payload["symbols"],
        calendar_id=payload["calendar_id"],
        trading_days=days,
        risk=paper_account_config._risk_envelope(payload),
        schedule=schedule,
        selected_source_ids=payload["daily_bar_source_provider_contract_ids"],
        daily_execution_bundle=payload["daily_execution_bundle"],
    )
    payload["policy_digest"] = policy_digest
    payload["calendar_digest"] = calendar_digest
    normalized = paper_account_config._normalize_request(
        payload, account_id="CONTROLLED-CONFIG7-ACCOUNT", initial_cash="100000.00",
    )
    result = paper_account_config._build_body(
        command_key="controlled-daily-replay-config", request=normalized,
    )
    assert paper_account_config._parse_body(
        paper_account_config._canonical(result).encode("utf-8")
    ) == result
    return result


def _write_config(path: Path, configuration: dict) -> bytes:
    content = json.dumps(configuration, sort_keys=True).encode("utf-8")
    path.write_bytes(content)
    return content


def _forbid_business_side_effect(*_args, **_kwargs):
    pytest.fail("daily replay preparation invoked a profile, lease, model, or host path")


def _forbid_driver_side_effects(monkeypatch) -> None:
    for name in (
        "_assert_fresh_profile", "create_bootstrap_application",
        "build_product_runtime_resources", "handler_for_bootstrap", "ThreadingHTTPServer",
    ):
        monkeypatch.setattr(driver, name, _forbid_business_side_effect)
    monkeypatch.setattr(driver.ProfileLease, "acquire", _forbid_business_side_effect)


def _run_rejected(argv: list[str], *, code: str, output: Path | None, capsys) -> None:
    assert driver.main(argv) == 2
    captured = capsys.readouterr()
    assert captured.err.strip() == code
    assert captured.out == ""
    if output is not None:
        assert not output.exists()


def test_daily_replay_cli_builds_unqualified_plan_without_runtime_side_effects(
    tmp_path: Path, monkeypatch, capsys,
):
    _forbid_driver_side_effects(monkeypatch)
    configuration = fixture_body()
    config_path = tmp_path / "public-daily-config.json"
    _write_config(config_path, configuration)
    output_path = tmp_path / "daily-plan.json"

    assert driver.main([
        "--daily-replay-plan",
        "--daily-replay-config", str(config_path),
        "--expected-account-id", "CONTROLLED-CONFIG7-ACCOUNT",
        "--market-days", "2026-11-03",
        "--out", str(output_path),
    ]) == 0
    captured = capsys.readouterr()
    assert captured.out == "PREPARATION_ONLY\n"
    assert captured.err == ""

    plan = json.loads(output_path.read_text(encoding="utf-8"))
    assert plan["status"] == "PREPARATION_ONLY"
    assert plan["execution_status"] == "NOT_EXECUTED"
    assert plan["evidence_class"] == "HISTORICAL_REPLAY_PREPARATION"
    assert plan["qualification"] == "DATA_ONLY_UNQUALIFIED"
    assert plan["source_qualified"] is False
    assert plan["model_called"] is False
    assert plan["execution_enabled"] is False
    assert plan["clock_contract"] == "AQN-PAPER-DAILY-REPLAY-DUAL-TIME/1"
    assert plan["market_time_domain"] == "HISTORICAL_MARKET_TIMELINE"
    assert plan["wall_time_domain"] == "REAL_LEDGER_CLOCK"
    assert plan["execution_status"] == "NOT_EXECUTED"
    assert plan["final_acceptance"] is False
    assert plan["slots"][0]["market_day"] == "2026-11-03"
    assert plan["slots"][0]["research_slots"][0]["scheduled_time"] == "16:00:00"
    assert plan["slots"][0]["next_trading_day_target"] == {
        "market_day": "2026-11-04",
        "open_time": "09:30:00",
        "timezone": "Asia/Shanghai",
        "timing_policy_id": "NEXT_TRADING_DAY_DAILY_OPEN@1",
    }
    assert plan["slots"][0]["post_decision_settlement_dependency"] == {
        "market_day": "2026-11-04",
        "earliest_complete_daily_bar_time": "15:35:00",
        "timezone": "Asia/Shanghai",
        "model_research_input": False,
        "arrival_or_confirmation_promised": False,
    }
    assert configuration["digest"] == plan["configuration"]["digest"]
    assert "account_id" not in plan["configuration"]


def test_daily_replay_cli_rejects_identity_calendar_and_path_failures_without_writes(
    tmp_path: Path, monkeypatch, capsys,
):
    _forbid_driver_side_effects(monkeypatch)
    standard = fixture_body()
    config_path = tmp_path / "public-daily-config.json"
    source_bytes = _write_config(config_path, standard)

    def run_case(*, expected_id: str, day: str, code: str, suffix: str):
        output = tmp_path / f"{suffix}.json"
        _run_rejected([
            "--daily-replay-plan",
            "--daily-replay-config", str(config_path),
            "--expected-account-id", expected_id,
            "--market-days", day,
            "--out", str(output),
        ], code=code, output=output, capsys=capsys)
        assert config_path.read_bytes() == source_bytes

    run_case(
        expected_id="CONTROLLED-OTHER-ACCOUNT", day="2026-11-03",
        code="DAILY_REPLAY_ACCOUNT_ID_MISMATCH", suffix="wrong-identity",
    )
    run_case(
        expected_id="CONTROLLED-CONFIG7-ACCOUNT", day="2026-11-02",
        code="DAILY_REPLAY_MARKET_DAY_OUTSIDE_SAVED_CALENDAR", suffix="missing-day",
    )

    gap_path = tmp_path / "public-gap-config.json"
    gap_bytes = _write_config(gap_path, _rebound_fixture(("2026-11-03", "2026-11-05")))
    gap_output = tmp_path / "nontrading-day.json"
    _run_rejected([
        "--daily-replay-plan",
        "--daily-replay-config", str(gap_path),
        "--expected-account-id", "CONTROLLED-CONFIG7-ACCOUNT",
        "--market-days", "2026-11-04",
        "--out", str(gap_output),
    ], code="DAILY_REPLAY_MARKET_DAY_NOT_TRADING", output=gap_output, capsys=capsys)
    assert gap_path.read_bytes() == gap_bytes

    run_case(
        expected_id="CONTROLLED-CONFIG7-ACCOUNT", day="2026-11-05",
        code="DAILY_REPLAY_CALENDAR_TAIL_MISSING", suffix="calendar-tail",
    )

    _run_rejected([
        "--daily-replay-plan",
        "--daily-replay-config", str(config_path),
        "--expected-account-id", "CONTROLLED-CONFIG7-ACCOUNT",
        "--market-days", "2026-11-03",
        "--out", str(config_path),
    ], code="DAILY_REPLAY_INPUT_OUTPUT_COLLISION", output=None, capsys=capsys)
    assert config_path.read_bytes() == source_bytes

    existing_output = tmp_path / "existing-plan.json"
    existing_output.write_text("preserve", encoding="utf-8")
    _run_rejected([
        "--daily-replay-plan",
        "--daily-replay-config", str(config_path),
        "--expected-account-id", "CONTROLLED-CONFIG7-ACCOUNT",
        "--market-days", "2026-11-03",
        "--out", str(existing_output),
    ], code="DAILY_REPLAY_OUTPUT_ALREADY_EXISTS", output=tmp_path / "not-created.json", capsys=capsys)
    assert existing_output.read_text(encoding="utf-8") == "preserve"
