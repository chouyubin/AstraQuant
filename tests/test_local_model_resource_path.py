from __future__ import annotations

import json
from pathlib import Path

import pytest

from aq_next.data.source_settings import DataSourceSettings
from aq_next.paper_account_config import (
    PaperAccountConfigError,
    _build_body,
    _normalize_request,
    _parse_body,
    derive_account_request,
    inspect_account_configuration,
)
from aq_next.paper_account_assembly import inspect_account_assembly
from aq_next.paper_runtime_resources import (
    PaperRuntimeResourceError,
    _local_model_asset_directory,
)
from aq_next.paper_daily_configuration import local_daily_model_team_role_routes
from aq_next.paper_bootstrap import (
    BootstrapApplicationError, bootstrap_workbench_for, create_bootstrap_application,
)
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.persistence.ledger import PaperLedgerStore
from aq_next.runtime_paths import resource_root


MODEL_NAME = "aqn-qwen3-4b-pinned-candidate"
TRADING_DAYS = ["2026-09-15", "2026-09-16"]


def _derive(*, local_dir: str | None = None, provider_id: str = "llama-cpp"):
    minimal = {
        "symbols": ["600000.SH", "000001.SZ"],
        "strategy_version": "paper-default@1",
        "model_name": MODEL_NAME,
        "model_provider_id": provider_id,
        "trading_days": list(TRADING_DAYS),
    }
    if local_dir is not None:
        minimal["local_model_resource_dir"] = local_dir
    return derive_account_request(
        minimal, account_id="acct-local-model-path", initial_cash="125000.00",
    )


def test_explicit_directory_round_trips_in_digest_bound_configuration(tmp_path):
    selected = str(tmp_path / "approved-model-assets")
    derived = _derive(local_dir=selected)
    assert derived["local_model_resource_dir"] == selected

    normalized = _normalize_request(
        derived, account_id="acct-local-model-path", initial_cash="125000.00",
    )
    body = _build_body(command_key="local-model-path-test", request=normalized)
    parsed = _parse_body(json.dumps(body, sort_keys=True).encode("utf-8"))
    assert parsed["local_model_resource_dir"] == selected

    body["local_model_resource_dir"] = str(tmp_path / "different-assets")
    with pytest.raises(PaperAccountConfigError) as changed:
        _parse_body(json.dumps(body, sort_keys=True).encode("utf-8"))
    assert changed.value.code == "ACCOUNT_CONFIG_DIGEST_INVALID"


@pytest.mark.parametrize(
    "directory",
    ("models\\qwen3", r"\\server\share\qwen3", r"D:\models\..\other"),
)
def test_account_configuration_rejects_relative_network_and_parent_paths(directory):
    with pytest.raises(PaperAccountConfigError) as invalid:
        _derive(local_dir=directory)
    assert invalid.value.code == "ACCOUNT_CONFIG_FIELD_INVALID"


def test_directory_can_only_bind_to_the_pinned_local_model():
    with pytest.raises(PaperAccountConfigError) as invalid:
        _derive(local_dir=r"D:\approved-model", provider_id="USER_CONFIGURED_OPENAI_COMPATIBLE")
    assert invalid.value.code == "ACCOUNT_CONFIG_FIELD_INVALID"


def test_runtime_uses_selected_directory_and_keeps_default_fallback(tmp_path):
    selected = tmp_path / "approved-model-assets"
    assert _local_model_asset_directory({"local_model_resource_dir": str(selected)}) == selected
    assert _local_model_asset_directory({}) == (
        resource_root() / "build" / "local-model-candidate-20260915-qwen3-4b"
    )


def test_runtime_rejects_relative_directory_without_fallback():
    with pytest.raises(PaperRuntimeResourceError) as invalid:
        _local_model_asset_directory({"local_model_resource_dir": "models/qwen3"})
    assert invalid.value.code == "PAPER_LOCAL_MODEL_RESOURCE_DIR_INVALID"


def test_daily_local_route_set_is_fixed_five_role_and_credential_free():
    routes = local_daily_model_team_role_routes(
        observed_at="2026-11-26T14:00:00+00:00",
    )
    assert [row["role_id"] for row in routes] == [
        "market_analyst", "fundamental_analyst", "news_announcement_analyst",
        "counter_reviewer", "synthesizer",
    ]
    assert all(row["primary"]["provider_id"] == "llama-cpp" for row in routes)
    assert all(
        row["primary"]["requested_model_id"] == MODEL_NAME
        and row["primary"]["credential_ref"] is None
        and row["primary"]["deployment"] == "PROJECT_PINNED_LOCAL"
        and row["fallbacks"] == []
        for row in routes
    )


def test_daily_local_model_preview_and_save_bind_identity_and_resource_directory(
    tmp_path, monkeypatch,
):
    profile = tmp_path / "profile"
    lease = ProfileLease.acquire(profile)
    application = None

    def forbidden_remote_model(*_args, **_kwargs):
        raise AssertionError("local daily derivation must not consult a remote model route")

    try:
        application = create_bootstrap_application(profile, lease)
        workbench = bootstrap_workbench_for(application)
        workbench.execute(
            "initialize_account",
            {"command_key": "daily-local-model-init", "initial_cash": "100000.00"},
        )
        DataSourceSettings(profile, profile_lease=lease).save(
            {"provider_id": "EFINANCE", "timeout": 7},
        )
        import aq_next.providers.configured_model as configured_model
        import aq_next.providers.settings as model_settings
        import aq_next.paper_bootstrap as bootstrap_module

        monkeypatch.setattr(configured_model, "load_configured_model", forbidden_remote_model)
        monkeypatch.setattr(model_settings, "LLMSettingsStore", forbidden_remote_model)
        monkeypatch.setattr(
            bootstrap_module, "_build_current_config4_team_role_routes",
            forbidden_remote_model,
        )
        selected = str(tmp_path / "approved-model-assets")
        invalid_source = {
            "data_binding_id": "EFINANCE",
            "model_name": MODEL_NAME,
            "model_source": "llama-cpp",
            "universe_mode": "ALL_MARKET",
            "research_mode": "LAYERED",
            "trading_days": list(TRADING_DAYS),
        }
        for invalid_model_source in ("llama-cpp", []):
            invalid_source["model_source"] = invalid_model_source
            with pytest.raises(BootstrapApplicationError) as invalid:
                workbench.execute(
                    "derive_daily_account_configuration", {"minimal": invalid_source},
                )
            assert invalid.value.code == "ACCOUNT_CONFIG_DAILY_DERIVATION_INVALID"
        receipt = workbench.execute(
            "derive_daily_account_configuration",
            {"minimal": {
                "data_binding_id": "EFINANCE",
                "model_name": MODEL_NAME,
                "model_source": "PINNED_LOCAL_QWEN",
                "local_model_resource_dir": selected,
                "symbols": ["600000.SH"],
                "max_cash_fraction": "0.20",
                "max_position_lots": 2,
                "trading_days": list(TRADING_DAYS),
            }},
        )
        configuration = receipt["configuration"]
        assert receipt["status"] == "DERIVED"
        assert configuration["model_name"] == MODEL_NAME
        assert configuration["model_provider_id"] == "llama-cpp"
        assert configuration["local_model_resource_dir"] == selected
        assert all(
            route["primary"]["provider_id"] == "llama-cpp"
            and route["primary"]["credential_ref"] is None
            and not route["fallbacks"]
            for route in configuration["team_role_routes"]
        )

        saved = workbench.execute(
            "configure_account",
            {"command_key": "daily-local-model-configure", "configuration": configuration},
        )
        assert saved["status"] == "CONFIGURED"
        persisted = inspect_account_configuration(profile)
        assert persisted["status"] == "CONFIGURED"
        assert persisted["configuration"]["model_provider_id"] == "llama-cpp"
        assert persisted["configuration"]["model_name"] == MODEL_NAME
        assert persisted["configuration"]["local_model_resource_dir"] == selected
        assert "model_source" not in persisted["configuration"]
    finally:
        if application is not None:
            application.close()
        lease.close()


def test_bootstrap_paper_role_ask_uses_saved_pinned_route_without_opening_paper(
    tmp_path, monkeypatch,
):
    from types import SimpleNamespace

    import aq_next.providers.local_llama as local_llama
    from aq_next.paper_daily_configuration import local_daily_model_team_role_routes

    profile = tmp_path / "profile"
    lease = ProfileLease.acquire(profile)
    application = None
    calls = []
    launch_configs = []

    class FakeRoleClient:
        def assert_usage_grant_active(self):
            budget_owner.assert_active(configuration["model_grant_id"])

        def complete(self, request_id, messages):
            calls.append((request_id, messages))
            return SimpleNamespace(
                content="先区分已验证事实、假设和缺失证据。",
                model=MODEL_NAME,
                provider_id="llama-cpp",
                evidence_origin=SimpleNamespace(value="VERIFIED_LOCAL_PROCESS"),
            )

    role_client = FakeRoleClient()

    class FakeCapability:
        closed = False

        def create_budgeted_client(self, **kwargs):
            assert kwargs["store"] is budget_owner
            assert kwargs["grant_id"] == configuration["model_grant_id"]
            assert kwargs["enforce_budget"] is True
            assert kwargs["usage_policy_source_config"] == {
                "team_role_routes": configuration["team_role_routes"],
            }
            return role_client

        def __enter__(self):
            return self

        def __exit__(self, *_exc):
            self.closed = True
            return False

        def close(self):
            self.closed = True

    capability = FakeCapability()

    def controlled_launch(config):
        launch_configs.append(config)
        return capability

    monkeypatch.setattr(local_llama.LocalLlamaLauncher, "launch", lambda _self, config: controlled_launch(config))
    try:
        application = create_bootstrap_application(profile, lease)
        workbench = bootstrap_workbench_for(application)
        workbench.execute(
            "initialize_account",
            {"command_key": "role-ask-init", "initial_cash": "100000.00"},
        )
        DataSourceSettings(profile, profile_lease=lease).save(
            {"provider_id": "EFINANCE", "timeout": 7},
        )
        selected = str(tmp_path / "approved-model-assets")
        derived = workbench.execute(
            "derive_daily_account_configuration",
            {"minimal": {
                "data_binding_id": "EFINANCE",
                "model_name": MODEL_NAME,
                "model_source": "PINNED_LOCAL_QWEN",
                "local_model_resource_dir": selected,
                "symbols": ["002023.SZ"],
                "max_cash_fraction": "0.20",
                "max_position_lots": 2,
                "trading_days": list(TRADING_DAYS),
            }},
        )
        configuration = derived["configuration"]
        assert configuration["team_role_routes"] == local_daily_model_team_role_routes(
            observed_at=configuration["team_role_routes"][0]["primary"]["capacity"]["capacity_basis"]["observed_at"],
        )
        workbench.execute(
            "configure_account",
            {"command_key": "role-ask-configure", "configuration": configuration},
        )
        # A legitimate status reader can leave an empty WAL and SHM on Windows.
        # Cold backup/readiness must still fail closed; a role ask must check the
        # live SQLite snapshot and the complete saved grant.
        import sqlite3
        from contextlib import closing
        from aq_next.paper_runtime_resources import _read_only_config4_model_grant

        path = profile / "model-budget.sqlite3"
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as reader:
            reader.execute("SELECT count(*) FROM sqlite_schema").fetchone()
            assert Path(str(path) + "-wal").stat().st_size == 0
            assert Path(str(path) + "-shm").is_file()
            assert _read_only_config4_model_grant(
                profile, configuration, profile_lease=lease, config6_static=True,
            ) == "PAPER_MODEL_GRANT_STATE_UNKNOWN"
            def interactive(config):
                return _read_only_config4_model_grant(
                    profile, config, profile_lease=lease, config6_static=True,
                    interactive_role_ask=True,
                )
            assert interactive(configuration) == "ACTIVE"
            assert interactive(dict(configuration, model_grant_id="absent-grant")) == "PAPER_MODEL_GRANT_MISSING"
            with pytest.raises(PaperRuntimeResourceError, match="PAPER_MODEL_BUDGET_BINDING_MISMATCH"):
                interactive(dict(configuration, model_account_id="another-account"))

        # Exclusive access to the same initialized WAL DB is not proof of an
        # absent or invalid grant. The role must not continue on a busy read.
        with closing(sqlite3.connect(path, isolation_level=None)) as locker:
            locker.execute("PRAGMA locking_mode=EXCLUSIVE")
            locker.execute("BEGIN EXCLUSIVE")
            assert interactive(configuration) == "PAPER_MODEL_BUDGET_BUSY"
            locker.rollback()

        saved_configuration = inspect_account_configuration(profile)["configuration"]
        assert inspect_account_assembly(profile)["status"] == "NOT_ASSEMBLED"
        ledger_path = profile / "paper.sqlite3"
        ledger_before = PaperLedgerStore(
            ledger_path, policies={}, calendars={}, profile_lease=lease,
        ).snapshot()
        assert ledger_before["orders"] == {}
        budget_owner = application._config6_budget_owner_instance()
        grant_before = budget_owner.grant(configuration["model_grant_id"]).canonical()
        used_before = budget_owner.state(configuration["model_grant_id"]).used_calls

        result = workbench.execute("paper_role_ask", {
            "command_key": "role-ask-one-role",
            "role_id": "market_analyst",
            "message": "怎样区分证据和假设？",
        })

        assert result["status"] == "COMPLETED"
        assert result["assistant_message"]["content"] == "先区分已验证事实、假设和缺失证据。"
        role_scope = result["user_message"]["evidence"]["home_request_scope"]
        assert role_scope == {
            "role_id": "market_analyst",
            "account_id": saved_configuration["account_id"],
            "configuration_digest": saved_configuration["digest"],
        }
        assert len(calls) == len(launch_configs) == 1
        assert calls[0][0] == "strategy-chat:role-ask-one-role"
        prompt = calls[0][1][1]["content"]
        assert "当前角色：行情分析师" in prompt
        assert "已核验的账户研究回执：未附带" in prompt
        assert application.paper_application is None
        assert capability.closed is True
        role_workbench = workbench._workbench_for_current_state()
        role_workspace = role_workbench.strategy_store.snapshot(model_ready=False)
        assert not any(
            row["channel"].startswith("paper-role:") for row in role_workspace["messages"]
        )
        from aq_next.strategy_workspace import (
            PAPER_ROLE_CHAT_RESPONSE_CONTRACT,
            StrategyWorkspaceError,
        )
        with pytest.raises(StrategyWorkspaceError, match="STRATEGY_CHAT_COMMAND_CONFLICT"):
            role_workbench.strategy_store.chat(
                command_key="role-ask-one-role",
                channel="paper-role:market_analyst",
                message="怎样区分证据和假设？",
                model_client=role_client,
                model_ready=True,
                model_name=MODEL_NAME,
                model_reason=None,
                context={},
                response_contract=PAPER_ROLE_CHAT_RESPONSE_CONTRACT,
                request_scope={
                    "role_id": "market_analyst",
                    "account_id": "another-account",
                    "configuration_digest": "b" * 64,
                },
                paper_role_guard=lambda: pytest.fail("changed account scope must not replay an old answer"),
            )
        assert len(calls) == 1
        ledger_after = PaperLedgerStore(
            ledger_path, policies={}, calendars={}, profile_lease=lease,
        ).snapshot()
        assert ledger_after == ledger_before
        assert budget_owner.grant(configuration["model_grant_id"]).canonical() == grant_before
        assert budget_owner.state(configuration["model_grant_id"]).used_calls == used_before

        # Keep a reader on the pre-revocation view so SQLite cannot checkpoint
        # the revocation into the main file. Only the product owner writes.
        grant_id = configuration["model_grant_id"]
        def main_digest():
            import hashlib
            return hashlib.sha256(path.read_bytes()).hexdigest()

        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as pinned_reader:
            pinned_reader.execute("BEGIN")
            pinned_reader.execute("SELECT count(*) FROM budget_grants").fetchone()
            prior_digest = main_digest()
            budget_owner.revoke_grant(grant_id)
            assert main_digest() == prior_digest
            assert Path(str(path) + "-wal").stat().st_size > 0
            assert interactive(configuration) == "PAPER_MODEL_GRANT_STATE_UNKNOWN"
            assert len(calls) == 1
    finally:
        if application is not None:
            application.close()
        lease.close()
