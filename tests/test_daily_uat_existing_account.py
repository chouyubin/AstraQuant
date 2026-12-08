"""Controlled adoption refusals only; no actual account, server, model or UAT."""

from copy import deepcopy
from types import SimpleNamespace

import pytest

from test_daily_uat_model_public_identity import _daily_public_case
from test_paper_user_uat import _DRIVER


def test_bad_adopt_flags_fail_before_profile_or_source_access(monkeypatch):
    class ForbiddenPath:
        def resolve(self):
            raise AssertionError("invalid mode reached path resolution")

    def forbidden_source(*_args):
        raise AssertionError("adopt mode read source credentials")

    monkeypatch.setattr(_DRIVER, "_load_model_binding", forbidden_source)
    cases = [
        ({"adopt_configured": True}, "UAT_ADOPT_ACCOUNT_ID_REQUIRED"),
        ({"adopt_configured": True, "expected_account_id": "controlled", "resume_existing": True},
         "UAT_ADOPT_EXCLUSIVE_WITH_RESUME"),
        ({"adopt_configured": True, "expected_account_id": "controlled", "unbounded_model_budget": True},
         "UAT_ADOPT_BUDGET_CHANGE_FORBIDDEN"),
        ({"expected_account_id": "controlled"}, "UAT_ADOPT_ACCOUNT_ID_REQUIRES_ADOPT"),
    ]
    for flags, code in cases:
        with pytest.raises(RuntimeError, match="^" + code + "$"):
            _DRIVER.run(ForbiddenPath(), ForbiddenPath(), initial_cash="100000", max_wait=1,
                        symbols=("CN.SH.600000",), require_buy_sell=True, **flags)


def test_adopt_keeps_existing_failure_evidence_without_opening_profile(tmp_path, monkeypatch):
    profile = tmp_path / "must-remain-absent"
    out = tmp_path / "preserved-failure.json"
    original = b'{"failure":"PRESERVED_ORIGINAL_FAILURE"}\n'
    out.write_bytes(original)

    def forbidden(*_args):
        raise AssertionError("existing evidence must be refused before source/Lease access")

    monkeypatch.setattr(_DRIVER, "_load_model_binding", forbidden)
    monkeypatch.setattr(_DRIVER, "ProfileLease", SimpleNamespace(acquire=forbidden))
    with pytest.raises(RuntimeError, match="^UAT_ADOPT_EVIDENCE_ALREADY_EXISTS$"):
        _DRIVER.run(profile, tmp_path / "forbidden-source", initial_cash="100000", max_wait=1,
                    symbols=("CN.SH.600000",), require_buy_sell=True, adopt_configured=True,
                    expected_account_id="controlled-account", out=out)
    assert out.read_bytes() == original and not profile.exists()


def test_adopt_preflight_requires_current_exact_fresh_account_without_mutating_refusals(tmp_path):
    symbols, seed_evidence, state = _daily_public_case(tmp_path)
    account_id = state["account_setup"]["account"]["account_id"]
    evidence = deepcopy(seed_evidence)
    identity = _DRIVER._adopt_configured_preflight(state, evidence, symbols, account_id, "100000")
    assert identity["account_id"] == account_id
    assert "resume_identity" not in evidence and "completed_tasks" not in evidence
    assert "historical_identity_proven" not in evidence
    for change, expected in (
        ("identity", "UAT_ADOPT_ACCOUNT_ID_MISMATCH"),
        ("cash", "UAT_ADOPT_ACCOUNT_NOT_FRESH"),
        ("orders", "UAT_ADOPT_ACCOUNT_NOT_FRESH"),
        ("schema", "UAT_ADOPT_CONFIG_NOT_CONFIG7"),
    ):
        bad = deepcopy(state)
        requested_id = account_id
        if change == "identity":
            requested_id = "foreign-account"
        elif change == "cash":
            bad["account_setup"]["account"].update(cash="99999.00", available_cash="99999.00")
        elif change == "orders":
            bad["account_setup"]["account"]["orders"] = {"old": {"fills": [{"quantity": 100}]}}
        else:
            bad["account_configuration"]["configuration"]["schema"] = "AQN-PAPER-ACCOUNT-CONFIG/6"
        refused_evidence = deepcopy(seed_evidence)
        untouched = deepcopy((bad, refused_evidence))
        with pytest.raises(RuntimeError, match="^" + expected + "$"):
            _DRIVER._adopt_configured_preflight(bad, refused_evidence, symbols, requested_id, "100000")
        assert (bad, refused_evidence) == untouched


def test_adopt_preflight_derives_full_config7_symbols_from_original_state_including_bj(tmp_path):
    _seed_symbols, seed_evidence, state = _daily_public_case(tmp_path)
    symbols = tuple(f"CN.SH.{value:06d}" for value in range(1, 5419)) + ("CN.BJ.430047",)
    configuration = state["account_configuration"]["configuration"]
    configuration["symbols"] = _DRIVER._configuration_symbols(symbols)
    state["assembled_runtime"]["symbols"] = list(configuration["symbols"])
    evidence = deepcopy(seed_evidence)
    account_id = state["account_setup"]["account"]["account_id"]

    identity = _DRIVER._adopt_configured_preflight(
        state, evidence, None, account_id, "100000",
    )

    assert len(identity["symbols"]) == 5_419
    assert identity["symbols"][-1] == "CN.BJ.430047"
    assert evidence["symbols"] == list(symbols)
    assert evidence["configuration_symbols"] == configuration["symbols"]

    with pytest.raises(RuntimeError, match="^UAT_ADOPT_SYMBOL_MISMATCH$"):
        _DRIVER._adopt_configured_preflight(
            state, deepcopy(seed_evidence), ("CN.SH.000001",), account_id, "100000",
        )

    mismatch = deepcopy(state)
    mismatch["assembled_runtime"]["symbols"][-1] = "430048.BJ"
    refused_evidence = deepcopy(seed_evidence)
    untouched = deepcopy((mismatch, refused_evidence))
    with pytest.raises(RuntimeError, match="^UAT_RESUME_ASSEMBLED_RUNTIME_MISMATCH$"):
        _DRIVER._adopt_configured_preflight(
            mismatch, refused_evidence, None, account_id, "100000",
        )
    assert (mismatch, refused_evidence) == untouched


def test_adopted_account_observation_binds_identity_without_candidate_or_user_acceptance(tmp_path):
    symbols, seed_evidence, state = _daily_public_case(tmp_path)
    before = deepcopy(state)
    account_id = state["account_setup"]["account"]["account_id"]
    evidence = deepcopy(seed_evidence)
    identity = _DRIVER._adopt_configured_preflight(
        state, evidence, symbols, account_id, "100000",
    )

    session = _DRIVER._begin_observation_session(evidence, identity)
    dimensions = evidence["acceptance_dimensions"]
    natural = dimensions["natural_observation"]
    assert natural["account_identity_status"] == "VERIFIED_BY_PRODUCT_HTTP_PREFLIGHT"
    assert natural["account_identity_sha256"] == _DRIVER._identity_digest(identity)
    assert natural["candidate_identity_status"] == "NOT_EXPOSED_BY_PRODUCT_WORKBENCH"
    assert natural["candidate_technical_acceptance_status"] == (
        "NOT_AVAILABLE_FROM_PRODUCT_WORKBENCH"
    )
    assert session["complete_natural_trading_day"] is False
    assert dimensions["user_acceptance"]["status"] == "NOT_RECORDED"
    assert state == before


def test_admission_refusal_keeps_original_reason_and_never_controls_foreign_account(tmp_path, monkeypatch):
    symbols, _, state = _daily_public_case(tmp_path)
    profile = tmp_path / "controlled-placeholder"
    profile.mkdir()
    # Existence marker for the input seam, not a SQLite database or Paper account.
    (profile / "paper.sqlite3").write_bytes(b"CONTROLLED-PLACEHOLDER-NOT-AN-ACCOUNT")
    calls = []
    account_id = state["account_setup"]["account"]["account_id"]

    def forbidden_source(*_args):
        raise AssertionError("adopt mode read source credentials")

    class Http:
        def __init__(self, _app):
            pass

        def initialize(self):
            return {"CONTROLLED": 200}

        def get(self, route):
            assert route == "/api/workbench"
            return deepcopy(state)

        def post(self, action, payload):
            calls.append(action)
            assert action == "start_paper_application"
            return {"status": "NOT_READY", "reasons": ["TRUSTED_CLOCK_NOT_READY"], "steps": {}}

        def close(self):
            calls.append("close-http")

    monkeypatch.setattr(_DRIVER, "_load_model_binding", forbidden_source)
    monkeypatch.setattr(_DRIVER, "ProfileLease", SimpleNamespace(
        acquire=lambda _profile: SimpleNamespace(close=lambda: calls.append("close-lease"))))
    monkeypatch.setattr(_DRIVER, "create_bootstrap_application", lambda *_args:
                        SimpleNamespace(close=lambda: calls.append("close-bootstrap")))
    monkeypatch.setattr(_DRIVER, "ProductHttp", Http)
    for wrong_id in (True, False):
        calls.clear()
        result = _DRIVER.run(profile, tmp_path / "forbidden-source", initial_cash="100000", max_wait=1,
                             symbols=symbols, require_buy_sell=True, adopt_configured=True,
                             expected_account_id="foreign" if wrong_id else account_id)
        assert result["user_paper_uat"] == "NOT_READY"
        if wrong_id:
            assert result["failure"] == "UAT_ADOPT_ACCOUNT_ID_MISMATCH"
            assert "start_paper_application" not in calls
        else:
            assert result["failure"] == "PAPER_APPLICATION_START_NOT_READY"
            assert result["start"]["reasons"] == ["TRUSTED_CLOCK_NOT_READY"]
            assert calls.count("start_paper_application") == 1
            assert result["configured_account_baseline"]["historical_identity_proven"] is False
        assert "resume_identity" not in result and "completed_tasks" not in result
        assert not any(action in calls for action in ("pause", "stop", "initialize_account", "save_model_settings"))
        assert calls[-1] == "close-lease"
