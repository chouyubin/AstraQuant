from __future__ import annotations

import importlib.util
import json
from copy import deepcopy
from pathlib import Path

import pytest


REPO = Path(__file__).resolve().parents[1]
SCRIPT = REPO / "scripts" / "run_research_observation.py"
INPUT_ROOT = REPO / "work" / "d6-real-history-paper-c71" / "data" / "research-input"
MANIFEST = "manifest.success-20261016T053233Z.json"


def _driver():
    spec = importlib.util.spec_from_file_location("test_research_observation_driver_impl", SCRIPT)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_default_validation_consumes_verified_observation_cache_offline():
    driver = _driver()

    result = driver.validate_local_input(INPUT_ROOT, MANIFEST)

    assert result["state"] == "INPUT_VALIDATED"
    assert result["mode"] == "DRY_RUN"
    assert result["input"]["symbol"] == "600000.SH"
    assert result["input"]["row_count"] == 20
    assert result["input"]["paper_data_eligible"] is False
    assert result["input"]["rights_status"] == "UNKNOWN"
    assert result["input"]["publisher_available_at_status"] == "UNKNOWN"
    assert result["input"]["source_revision_status"] == "UNKNOWN"
    assert result["input"]["daily_bar_finality_status"] == "UNKNOWN"
    assert result["input_consumption"]["source"] == "BACKTEST_HISTORY_OBSERVATION_REPLAY_CACHE"
    assert result["input_consumption"]["replay_identity"] == "OBSERVATION/REPLAY"
    assert result["input_consumption"]["paper_data_eligible"] is False
    assert result["input_consumption"]["read_only"] is True
    assert result["input_consumption"]["receipt_sequence"] == 1
    assert len(result["input_consumption"]["row_link_bindings"]) == 20
    manifest = json.loads((INPUT_ROOT / MANIFEST).read_text(encoding="utf-8"))
    expected_source_hashes = [
        item["canonical_sha256"] for item in manifest["per_row_hashes"]
    ]
    assert all(
        binding["source_row_sha256"] == expected_source_hashes[index]
        and binding["incoming_row_sha256"] == binding["stored_row_sha256"]
        for index, binding in enumerate(result["input_consumption"]["row_link_bindings"])
    )
    assert result["model_calls"] is False
    assert result["data_requests"] is False
    assert result["cache_reads"] is True
    assert result["execution_evidence"] is False


def _released_and_cache_view(driver):
    loaded, digest = driver.load_released_input(INPUT_ROOT, MANIFEST)
    view = driver._cache_observation_view(loaded["manifest"])
    return loaded, digest, view


def test_cache_input_binding_rejects_non_observation_and_missing_rows():
    driver = _driver()
    loaded, _digest, view = _released_and_cache_view(driver)

    non_observation = deepcopy(view)
    non_observation["replay_identity"] = "HISTORICAL"
    with pytest.raises(driver.ObservationDriverError) as error:
        driver._cache_input_from_view(non_observation, manifest=loaded["manifest"])
    assert error.value.code == "D6_OBSERVATION_CACHE_NOT_QUALIFIED"

    missing = deepcopy(view)
    missing["rows"].pop()
    with pytest.raises(driver.ObservationDriverError) as error:
        driver._cache_input_from_view(missing, manifest=loaded["manifest"])
    assert error.value.code == "D6_OBSERVATION_CACHE_NOT_QUALIFIED"


def test_cache_input_binding_rejects_tampered_row_link():
    driver = _driver()
    loaded, _digest, view = _released_and_cache_view(driver)
    tampered = deepcopy(view)
    tampered["source_lineage"]["rows"][0]["receipts"][0]["row_link"][
        "source_row_sha256"
    ] = "0" * 64

    with pytest.raises(driver.ObservationDriverError) as error:
        driver._cache_input_from_view(tampered, manifest=loaded["manifest"])
    assert error.value.code == "D6_OBSERVATION_CACHE_ROW_LINK_INVALID"


def test_cache_input_binding_rejects_cache_row_values_that_do_not_match_release():
    driver = _driver()
    loaded, _digest, view = _released_and_cache_view(driver)
    tampered = deepcopy(view)
    tampered["rows"][0]["close"] += 0.01

    with pytest.raises(driver.ObservationDriverError) as error:
        driver._cache_input_from_view(tampered, manifest=loaded["manifest"])
    assert error.value.code == "D6_OBSERVATION_CACHE_RELEASE_ROW_MISMATCH"


def test_execute_uses_dispatcher_and_holds_both_leases(monkeypatch):
    driver = _driver()
    calls = []

    class Lease:
        def __init__(self):
            self.closed = False

        def close(self):
            self.closed = True

    account_lease = Lease()
    source_lease = Lease()
    dispatcher = object()
    facts = {"manifest_sha256": "released-manifest"}
    bars = [{"time": "2026-10-16"}]
    loaded = {"manifest": {"fixture": True}, "bars": [{"time": "cache-row"}]}
    consumption = {"source": "BACKTEST_HISTORY_OBSERVATION_REPLAY_CACHE"}

    class ObservationInput:
        def facts(self):
            return facts

        def bars(self):
            return bars

    class Bootstrap:
        def close(self):
            calls.append(("close",))

    bootstrap = Bootstrap()
    monkeypatch.setattr(
        driver,
        "load_cache_backed_input",
        lambda *_args, **_kwargs: (loaded, "released-manifest", consumption),
    )
    monkeypatch.setattr(
        driver,
        "_prepare_observation_dispatcher",
        lambda **_kwargs: (bootstrap, dispatcher, account_lease, source_lease),
    )
    import aq_next.paper_runtime_resources as runtime_resources
    import aq_next.research.observation as observation

    monkeypatch.setattr(
        runtime_resources,
        "issue_paper_research_observation_input",
        lambda loaded, *, manifest_sha256: (
            calls.append(("issue", manifest_sha256)) or ObservationInput()
        ),
    )
    monkeypatch.setattr(
        observation,
        "run_paper_research_observation",
        lambda **kwargs: calls.append(("execute", kwargs)) or {
            "schema": "AQN-PAPER-RESEARCH-OBSERVATION/1",
            "state": "COMPLETED",
            "command_key": kwargs["task_command_key"],
            "capacity_preflight": "BYTE_BOUNDED_TOKEN_ESTIMATE_UNQUALIFIED",
            "paper_data_eligible": False,
            "broker_capability": False,
            "live_capability": False,
            "execution_evidence": False,
            "orders_created": False,
            "readiness_promoted": False,
        },
    )

    result = driver.execute_observation(
        input_root=INPUT_ROOT,
        manifest_file=MANIFEST,
        account_profile=REPO / "work" / "account",
        model_source_profile=REPO / "work" / "source",
        command_key="D6-RESEARCH-OBSERVATION-test-1",
    )

    assert result["state"] == "COMPLETED"
    assert result["input_consumption"] is consumption
    assert result["historical_model_run_attribution"] == "NOT_CLAIMED"
    assert calls[0] == ("issue", "released-manifest")
    execute_call = next(entry for entry in calls if entry[0] == "execute")
    assert execute_call[1]["context"] is dispatcher
    assert execute_call[1]["task_command_key"] == "D6-RESEARCH-OBSERVATION-test-1"
    assert execute_call[1]["input_facts"] is facts
    assert execute_call[1]["bars"] is bars
    assert calls[-1] == ("close",)
    assert account_lease.closed is True
    assert source_lease.closed is True


def test_error_output_does_not_include_exception_text(monkeypatch):
    driver = _driver()

    class Lease:
        def close(self):
            pass

    class Bootstrap:
        def close(self):
            pass

    monkeypatch.setattr(
        driver,
        "load_cache_backed_input",
        lambda *_args, **_kwargs: ({"manifest": {}, "bars": []}, "released-manifest", {}),
    )
    monkeypatch.setattr(
        driver,
        "_prepare_observation_dispatcher",
        lambda **_kwargs: (Bootstrap(), object(), Lease(), Lease()),
    )
    import aq_next.paper_runtime_resources as runtime_resources
    import aq_next.research.observation as observation
    monkeypatch.setattr(
        runtime_resources,
        "issue_paper_research_observation_input",
        lambda *_args, **_kwargs: type("Input", (), {
            "facts": lambda _self: {}, "bars": lambda _self: [],
        })(),
    )
    monkeypatch.setattr(
        observation,
        "run_paper_research_observation",
        lambda **_kwargs: (_ for _ in ()).throw(RuntimeError("provider_secret=do-not-print")),
    )

    with pytest.raises(driver.ObservationDriverError) as error:
        driver.execute_observation(
            input_root=INPUT_ROOT,
            manifest_file=MANIFEST,
            account_profile=REPO / "work" / "account",
            model_source_profile=REPO / "work" / "source",
            command_key="D6-RESEARCH-OBSERVATION-test-2",
        )

    assert error.value.code == "D6_RESEARCH_OBSERVATION_FAILED"
    assert error.value.stage == "FIVE_ROLE_MODEL_OBSERVATION"
    assert error.value.error_type == "RuntimeError"
    assert "provider_secret" not in str(error.value)
    public_error = driver._public_error(error.value)
    assert public_error == {
        "stage": "FIVE_ROLE_MODEL_OBSERVATION",
        "type": "RuntimeError",
        "code": "D6_RESEARCH_OBSERVATION_FAILED",
    }
    assert "provider_secret" not in json.dumps(public_error)


def test_main_defaults_to_local_validation_and_writes_exclusive_receipt(tmp_path, monkeypatch):
    driver = _driver()
    monkeypatch.setattr(driver, "_DEFAULT_OUTPUT_ROOT", tmp_path)
    monkeypatch.setattr(
        driver,
        "_prepare_observation_dispatcher",
        lambda **_kwargs: pytest.fail("dry run must not prepare a model dispatcher"),
    )

    exit_code = driver.main(["--input-dir", str(INPUT_ROOT), "--manifest", MANIFEST])

    assert exit_code == 0
    reports = list(tmp_path.glob("observation-*.json"))
    assert len(reports) == 1
    payload = json.loads(reports[0].read_text(encoding="utf-8"))
    assert payload["mode"] == "DRY_RUN"
    assert payload["state"] == "INPUT_VALIDATED"
    assert payload["model_calls"] is False
    assert payload["input_consumption"]["source"] == "BACKTEST_HISTORY_OBSERVATION_REPLAY_CACHE"


def test_execute_flag_requires_explicit_profiles_and_account_identity(tmp_path, monkeypatch):
    driver = _driver()
    monkeypatch.setattr(driver, "_DEFAULT_OUTPUT_ROOT", tmp_path)
    monkeypatch.setattr(
        driver,
        "_prepare_observation_dispatcher",
        lambda **_kwargs: pytest.fail("invalid execute request must fail before host preparation"),
    )

    exit_code = driver.main(["--execute-model"])

    assert exit_code == 2
    reports = list(tmp_path.glob("observation-*.json"))
    assert len(reports) == 1
    payload = json.loads(reports[0].read_text(encoding="utf-8"))
    assert payload["mode"] == "EXECUTE_MODEL"
    assert payload["state"] == "NOT_READY"
    assert payload["error"]["code"] == "D6_EXECUTION_PROFILES_REQUIRED"
    assert payload["broker_capability"] is False
    assert payload["live_capability"] is False


def test_profile_guard_accepts_only_assembled_config3_observation_account():
    driver = _driver()

    class Bootstrap:
        def account_configuration(self):
            return {
                "status": "CONFIGURED",
                "configuration": {
                    "schema": "AQN-PAPER-ACCOUNT-CONFIG/3",
                    "account_id": "account-a",
                    "initial_cash": "100000.00",
                    "digest": "digest-a",
                },
            }

        def account_assembly(self):
            return {
                "status": "ASSEMBLED",
                "assembly": {
                    "account_id": "account-a",
                    "configuration_digest": "digest-a",
                },
            }

        def account_setup(self):
            return {
                "status": "INITIALIZED",
                "account": {"account_id": "account-a", "initial_cash": "100000.00"},
            }

    assert driver._verify_existing_profile(Bootstrap(), expected_account_id="account-a")["schema"] == "AQN-PAPER-ACCOUNT-CONFIG/3"
    with pytest.raises(driver.ObservationDriverError) as error:
        driver._verify_existing_profile(Bootstrap(), expected_account_id="account-b")
    assert error.value.code == "D6_ACCOUNT_ID_MISMATCH"


@pytest.mark.parametrize(
    ("reported", "preflight", "expected"),
    [
        (None, None, True),
        (0, None, True),
        (85, None, True),
        (-1, None, False),
        (True, None, False),
        ("85", None, False),
        (None, 12, True),
        (12, 12, True),
        (13, 12, False),
    ],
)
def test_provider_input_token_receipt_is_well_typed_without_capacity_claim(
    reported, preflight, expected,
):
    from aq_next.research.observation import _provider_input_tokens_valid

    assert _provider_input_tokens_valid(reported, preflight_tokens=preflight) is expected
