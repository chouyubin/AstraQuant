from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import json
import os
from pathlib import Path

import pytest

from aq_next.data.akshare_free_market_data import AKSHARE_TENCENT_CONTRACT_ID
from aq_next.data.source_settings import DataSourceSettings
from aq_next.paper_account_config import FILE_NAME, _parse_body
from aq_next.paper_bootstrap import (
    BootstrapApplicationError, bootstrap_workbench_for, create_bootstrap_application,
)
from aq_next.paper_daily_source_transition import (
    _ASSEMBLY_ARCHIVE, _COMPLETE, _CONFIG_ARCHIVE, _JOURNAL, _target,
    daily_source_transition_bind_cut,
)
from aq_next.persistence.ledger import PaperLedgerStore
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.providers.settings import LLMSettingsStore
from test_config6_http_flow import _bootstrap_http, _post
from test_daily_bootstrap_derivation import _human
from test_paper_start_application import _reviewed_start_payload


pytestmark = pytest.mark.skipif(os.name != "nt", reason="uses the Windows profile leaf exchange")
ACTION = "switch_daily_source_to_personal"
PATH = "/api/workbench/" + ACTION


@contextmanager
def host(profile):
    lease = ProfileLease.acquire(profile)
    app = create_bootstrap_application(profile, lease)
    try:
        yield app, bootstrap_workbench_for(app), lease
    finally:
        app.close()
        lease.close()


def state(profile, lease):
    return PaperLedgerStore(profile / "paper.sqlite3", policies={}, calendars={},
                            profile_lease=lease).snapshot()


def configure(bench, profile, lease, *, pause=True):
    bench.execute("initialize_account", {"command_key": "init", "initial_cash": "100000.00"})
    model = "qwen3.6-35b-a3b-local"
    LLMSettingsStore(profile, profile_lease=lease).save({
        "provider_type": "openai-compatible", "base_url": "http://127.0.0.1:18998/v1",
        "quick_model": model, "deep_model": model, "deployment": "USER_CONFIGURED_LOCAL",
        "enabled": True, "display_name": "Controlled local Qwen",
    })
    DataSourceSettings(profile, profile_lease=lease).save({"provider_id": "EFINANCE"})
    derived = bench.execute("derive_daily_account_configuration", {"minimal": _human(
        model_name=model, symbols=["002023.SZ"], max_position_lots=1,
    )})
    before = bench.execute("configure_account", {
        "command_key": "configure", "configuration": derived["configuration"],
    })
    bench.execute("assemble_account", {"command_key": "assemble"})
    bench.execute("open_paper_application", {"command_key": "open"})
    bench.execute("bind_execution_policy", {"command_key": "bind"})
    if pause:
        bench.execute("pause", {"command_key": "pause"})
    return before


def request(before):
    return {"command_key": "switch", "expected_configuration_digest": before["digest"]}


def test_real_shape_http_replay_and_cold_read(tmp_path):
    profile = tmp_path / "profile"
    with host(profile) as (app, bench, lease):
        before = configure(bench, profile, lease)
        config_bytes = (profile / FILE_NAME).read_bytes()
        assembly_bytes = (profile / "paper-account-assembly.json").read_bytes()
        initial = state(profile, lease)
        previous_review = _reviewed_start_payload(app.read_current_account_identity())
        assert initial["version"] == 2
        assert not initial["new_enabled"] and initial["tail_enabled"]
        assert app.paper_application.status()["scheduler"]["plan_state"] == "PAUSED"
        with _bootstrap_http(app) as (url, token):
            with ThreadPoolExecutor(2) as pool:
                futures = [pool.submit(_post, url, token, json.dumps(request(before)), path=PATH)
                           for _ in range(2)]
                one, two = [future.result() for future in futures]
            assert one == two
            assert one[0] == 200, one
            result = one[1]
        assert result["status"] == "SWITCHED"
        assert result["required_next_action"] == "REVIEW_AND_START"
        assert app.paper_application is None
        assert (profile / _CONFIG_ARCHIVE).read_bytes() == config_bytes
        assert (profile / _ASSEMBLY_ARCHIVE).read_bytes() == assembly_bytes
        new = app.account_configuration()["configuration"]
        assert new["daily_bar_source_provider_contract_ids"] == [AKSHARE_TENCENT_CONTRACT_ID]
        assert new["schedule"] == before["schedule"]
        assert new["strategy_version"] == before["strategy_version"]
        assert new["max_position_lots"] == 1 and new["max_cash_fraction"] == "0.20"
        assert new["policy_id"] != before["policy_id"]
        after = state(profile, lease)
        assert after["version"] == 3
        assert set(after["policy_bindings"]) == {before["policy_id"], new["policy_id"]}
        assert after["policy_bindings"][before["policy_id"]] == initial["policy_bindings"][before["policy_id"]]
        for key in ("cash", "account_id", "initial_cash", "orders", "lots", "realized_pnl",
                    "new_enabled", "tail_enabled", "calendar_bindings"):
            assert after[key] == initial[key]

    with host(profile) as (app, bench, lease):
        assert bench.execute(ACTION, request(before)) == result
        with pytest.raises(BootstrapApplicationError, match="DAILY_SOURCE_TRANSITION_COMMAND_CONFLICT"):
            bench.execute(ACTION, {**request(before), "command_key": "different"})
        old_review = bench.execute("start_paper_application", previous_review)
        assert "PAPER_START_REVIEW_STALE" in old_review["reasons"]
        assert state(profile, lease)["version"] == 3
        opened = bench.execute("open_paper_application", {"command_key": "open-after-switch"})
        assert opened["scheduler"]["plan_state"] == "PAUSED"
        assert opened["scheduler"]["activation_recorded"] is False
        assert app.paper_application.spec.data_binding_id == "AKSHARE"
        assert app._paper_resources.personal_research_policy_assert_current()["mode"] == "PERSONAL_LOCAL_RESEARCH"
        assert state(profile, lease)["version"] == 3
        reader = PaperLedgerStore(profile / "paper.sqlite3", policies={}, calendars={}, profile_lease=lease)
        assert daily_source_transition_bind_cut(profile, new, reader) is not None
        with pytest.raises(BootstrapApplicationError, match="PAPER_STOCK_POOL_PRIOR_TRANSITION_UNSUPPORTED"):
            bench.execute("preview_stock_pool_addition", {"command_key": "add", "symbol": "601899.SH"})


def test_running_plan_refused_without_any_transition_writes(tmp_path):
    profile = tmp_path / "profile"
    with host(profile) as (app, bench, lease):
        before = configure(bench, profile, lease, pause=False)
        initial = state(profile, lease)
        raw = (profile / FILE_NAME).read_bytes()
        assert app.paper_application.status()["scheduler"]["plan_state"] == "ACTIVE"
        with pytest.raises(BootstrapApplicationError, match="DAILY_SOURCE_TRANSITION_PAUSE_REQUIRED"):
            bench.execute(ACTION, request(before))
        assert state(profile, lease) == initial
        assert (profile / FILE_NAME).read_bytes() == raw
        assert not (profile / _JOURNAL).exists()
        assert DataSourceSettings(profile, profile_lease=lease).research_policy_binding("AKSHARE")[
            "configured"
        ] is False


def test_reassembly_failure_is_resumed_after_restart_without_second_bind(tmp_path, monkeypatch):
    import aq_next.paper_daily_source_transition as transition

    profile = tmp_path / "profile"
    with host(profile) as (app, bench, lease):
        before = configure(bench, profile, lease)
        original_receipt = (profile / "paper-account-assembly.json").read_bytes()
        original = state(profile, lease)
        with monkeypatch.context() as fault:
            def fail(*args, **kwargs):
                from aq_next.paper_account_assembly import PaperAccountAssemblyError

                raise PaperAccountAssemblyError("CONTROLLED_REASSEMBLY_FAILURE")

            fault.setattr(transition, "reassemble_account_siblings", fail)
            with pytest.raises(BootstrapApplicationError, match="CONTROLLED_REASSEMBLY_FAILURE"):
                bench.execute(ACTION, request(before))
        after_bind = state(profile, lease)
        assert after_bind["version"] == original["version"] + 1
        assert (profile / "paper-account-assembly.json").read_bytes() == original_receipt
        assert not (profile / _COMPLETE).exists()
        with pytest.raises(BootstrapApplicationError, match="DAILY_SOURCE_TRANSITION_PENDING"):
            bench.execute("open_paper_application", {"command_key": "open-pending"})

    with host(profile) as (app, bench, lease):
        with pytest.raises(BootstrapApplicationError, match="DAILY_SOURCE_TRANSITION_PENDING"):
            bench.execute("reassemble_account", {"command_key": "other-owner"})
        result = bench.execute(ACTION, request(before))
        assert result["status"] == "SWITCHED"
        assert state(profile, lease) == after_bind
        opened = bench.execute("open_paper_application", {"command_key": "open-fixed"})
        assert opened["scheduler"]["plan_state"] == "PAUSED"


def test_read_only_qa_projection_round_trips_when_snapshot_is_available():
    raw = Path("build/qa-paused-source-switch-20261129T174601917Z/paper-account-config.before.json")
    if not raw.is_file():
        pytest.skip("optional QA evidence snapshot is local")
    before = _parse_body(raw.read_bytes())
    target, _policy = _target(before, "isolated-qa-shape")
    assert target["schedule"] == before["schedule"]
    assert target["account_id"] == before["account_id"]
    assert target["schema"] == before["schema"]
    assert target["strategy_version"] == before["strategy_version"]
    assert target["max_position_lots"] == 1 and target["max_cash_fraction"] == "0.20"


def test_prepared_source_save_is_recovered_once_and_cold_stale_replay_is_historical(tmp_path, monkeypatch):
    import aq_next.data.configured_daily_paper as daily

    profile = tmp_path / "profile"
    with host(profile) as (app, bench, lease):
        before = configure(bench, profile, lease)
        initial = state(profile, lease)
        raw = (profile / FILE_NAME).read_bytes()
        with monkeypatch.context() as fault:
            def fail(*args, **kwargs):
                assert (profile / _JOURNAL).is_file()
                raise daily.ConfiguredDailyPaperError("CONTROLLED_PARTIAL_SOURCE_SAVE")

            fault.setattr(daily, "build_configured_daily_paper_factories", fail)
            with pytest.raises(BootstrapApplicationError, match="CONTROLLED_PARTIAL_SOURCE_SAVE"):
                bench.execute(ACTION, request(before))
        saved_source = DataSourceSettings(profile, profile_lease=lease).research_policy_binding("AKSHARE")
        plan = json.loads((profile / _JOURNAL).read_bytes())
        assert plan["target_revision"] == saved_source["source_revision"]
        assert plan["prior_target"]["source_revision"] is None
        assert state(profile, lease) == initial and (profile / FILE_NAME).read_bytes() == raw

    with host(profile) as (app, bench, lease):
        finished = bench.execute(ACTION, request(before))
        assert finished["source_revision"] == saved_source["source_revision"]
        original = state(profile, lease)
        settings = DataSourceSettings(profile, profile_lease=lease)
        bench.execute("open_paper_application", {"command_key": "open-before-drift"})
        for mode in ("PERSONAL_LOCAL_RESEARCH", "STRICT"):
            settings.save({"provider_id": "AKSHARE", "research_policy_mode": mode})
            drifted = bench.execute(ACTION, request(before))
            assert drifted["status"] == "SOURCE_REVISION_CHANGED"
            assert drifted["historical_status"] == "SWITCHED"
            assert drifted["current_research_policy_mode"] == mode
            assert drifted["source_revision"] == finished["source_revision"]
            assert drifted["current_source_revision"] != drifted["source_revision"]
            assert state(profile, lease) == original
            with pytest.raises(BootstrapApplicationError, match="DAILY_SOURCE_TRANSITION_TARGET_REVISION_CHANGED"):
                bench.execute("open_paper_application", {"command_key": "open-stale-" + mode})
            with pytest.raises(BootstrapApplicationError, match="DAILY_SOURCE_TRANSITION_TARGET_REVISION_CHANGED"):
                bench.execute("resume", {"command_key": "resume-stale-" + mode})


@pytest.mark.parametrize("drift", ["EFINANCE", "AKSHARE"])
def test_prepared_source_transition_refuses_concurrent_resave_before_bind(tmp_path, monkeypatch, drift):
    profile = tmp_path / "profile"
    with host(profile) as (_app, bench, lease):
        before = configure(bench, profile, lease)
        initial = state(profile, lease)
        raw = (profile / FILE_NAME).read_bytes()
        with monkeypatch.context() as fault:
            def fail(*args, **kwargs):
                assert (profile / _JOURNAL).is_file()
                raise ValueError("CONTROLLED_BEFORE_SOURCE_SAVE")

            fault.setattr(DataSourceSettings, "_commit_personal_tencent_revision", fail)
            with pytest.raises(BootstrapApplicationError, match="DAILY_SOURCE_TRANSITION_FAILED"):
                bench.execute(ACTION, request(before))
        details = json.loads((profile / _JOURNAL).read_bytes())
        settings = DataSourceSettings(profile, profile_lease=lease)
        assert settings.research_policy_binding("AKSHARE") == details["prior_target"]
        settings.save({"provider_id": drift})
        error = "OLD" if drift == "EFINANCE" else "TARGET"
        with pytest.raises(BootstrapApplicationError, match=f"DAILY_SOURCE_TRANSITION_{error}_REVISION_CHANGED"):
            bench.execute(ACTION, request(before))
        assert state(profile, lease) == initial
        assert (profile / FILE_NAME).read_bytes() == raw
        assert not (profile / _COMPLETE).exists()


def test_old_config_cannot_open_after_new_ledger_binding(tmp_path, monkeypatch):
    from aq_next.paper_account_config import PaperAccountConfigError, _validate_config6_ledger_binding

    profile = tmp_path / "profile"
    with host(profile) as (_app, bench, lease):
        before = configure(bench, profile, lease)
        original = state(profile, lease)
        raw = (profile / FILE_NAME).read_bytes()
        with monkeypatch.context() as fault:
            swap = ProfileLease.replace_store_leaf
            def fail(self, target, *args, **kwargs):
                if Path(target).name == FILE_NAME:
                    raise OSError("CONTROLLED_AFTER_BIND_BEFORE_PUBLICATION")
                return swap(self, target, *args, **kwargs)

            fault.setattr(ProfileLease, "replace_store_leaf", fail)
            with pytest.raises(BootstrapApplicationError, match="DAILY_SOURCE_TRANSITION_FAILED"):
                bench.execute(ACTION, request(before))
        frozen = state(profile, lease)
        assert frozen["version"] == original["version"] + 1
        assert frozen["new_enabled"] is False
        assert (profile / FILE_NAME).read_bytes() == raw
        with pytest.raises(PaperAccountConfigError, match="ACCOUNT_CONFIG_LEDGER_BINDING_INVALID"):
            _validate_config6_ledger_binding(profile, before, profile_lease=lease)
        assert bench.execute(ACTION, request(before))["status"] == "SWITCHED"
        assert state(profile, lease) == frozen


def test_restarts_after_new_session_paused_before_final_receipt(tmp_path, monkeypatch):
    import aq_next.paper_daily_source_transition as transition

    profile = tmp_path / "profile"
    with host(profile) as (app, bench, lease):
        before = configure(bench, profile, lease)
        with monkeypatch.context() as fault:
            archive = transition._archive
            def fail_completion(profile, lease, name, raw):
                if name == _COMPLETE:
                    raise OSError("CONTROLLED_BEFORE_COMPLETION")
                return archive(profile, lease, name, raw)

            fault.setattr(transition, "_archive", fail_completion)
            with pytest.raises(BootstrapApplicationError, match="DAILY_SOURCE_TRANSITION_FAILED"):
                bench.execute(ACTION, request(before))
        new = app.account_configuration()["configuration"]
        assembly_before_retry = app.account_assembly()["assembly"]
        assert new["digest"] == assembly_before_retry["configuration_digest"]
        assert not (profile / _COMPLETE).exists()
        ledger_before_retry = state(profile, lease)

    with host(profile) as (app, bench, lease):
        with pytest.raises(BootstrapApplicationError, match="DAILY_SOURCE_TRANSITION_PENDING"):
            bench.execute("open_paper_application", {"command_key": "open-pending-finish"})
        assert bench.execute(ACTION, request(before))["status"] == "SWITCHED"
        assert app.account_assembly()["assembly"] == assembly_before_retry
        assert state(profile, lease) == ledger_before_retry
        opened = bench.execute("open_paper_application", {"command_key": "open-recovered"})
        assert opened["scheduler"]["plan_state"] == "PAUSED"
        assert opened["scheduler"]["activation_recorded"] is False



def test_paused_stock_pool_addition_preview_confirmation_and_cold_reopen(tmp_path, monkeypatch):
    from aq_next import paper_daily_source_transition as transition
    from aq_next.persistence.display_preferences import DisplayPreferences

    profile = tmp_path / "profile"
    addition = "601899.SH"
    key = "stock-pool-addition"
    preview_action = "preview_stock_pool_addition"
    confirm_action = "confirm_stock_pool_addition"
    now = [1000.0]
    monkeypatch.setattr(transition, "monotonic", lambda: now[0])

    with host(profile) as (app, bench, lease):
        before = configure(bench, profile, lease, pause=False)
        prefs = DisplayPreferences(lease)
        prefs.save({"watchlist_symbol": addition, "watchlist_present": True})
        prefs.save({"candidate_symbols": [addition], "expected_candidate_symbols": []})
        request = {"command_key": key, "symbol": addition}
        with pytest.raises(BootstrapApplicationError, match="PAPER_STOCK_POOL_PAUSE_REQUIRED"):
            bench.execute(preview_action, request)
        bench.execute("pause", {"command_key": "stock-pool-pause"})
        initial = state(profile, lease)
        assert not initial["orders"] and not initial["lots"]
        with pytest.raises(BootstrapApplicationError, match="PAPER_STOCK_POOL_EXECUTION_RULE_UNAVAILABLE"):
            bench.execute(preview_action, {**request, "symbol": "900901.SH"})
        snapshot = PaperLedgerStore.snapshot

        for field, value in (("orders", {"historical": {"state": "FILLED"}}), ("lots", [{"quantity": 100}])):
            with monkeypatch.context() as patch:
                patch.setattr(PaperLedgerStore, "snapshot", lambda self: {**snapshot(self), field: value})
                with pytest.raises(BootstrapApplicationError, match="PAPER_STOCK_POOL_NOT_QUIESCENT"):
                    bench.execute(preview_action, request)
        # The same check also prevents editing a previously started account now paused.
        scheduler = app.paper_application._scheduler
        scheduler_status = scheduler.status
        with monkeypatch.context() as patch:
            patch.setattr(scheduler, "status", lambda: {**scheduler_status(), "activation_recorded": True})
            with pytest.raises(BootstrapApplicationError, match="PAPER_STOCK_POOL_NOT_QUIESCENT"):
                bench.execute(preview_action, request)

        with _bootstrap_http(app) as (url, token):
            def post(action, payload):
                return _post(url, token, json.dumps(payload), path="/api/workbench/" + action)

            status, view = post(preview_action, request)
            assert status == 200, view
            assert view["previous_symbols"] == before["symbols"] == ["002023.SZ"]
            assert view["symbols"] == ["002023.SZ", addition]
            assert view["ledger_version"] == initial["version"]
            assert view["configuration_digest"] == before["digest"]
            assert view["execution_authority"] is False
            assert state(profile, lease) == initial
            assert not (profile / _JOURNAL).exists()
            confirm = {"command_key": key, "preview_ref": view["preview_ref"]}

            with monkeypatch.context() as patch:
                patch.setattr(PaperLedgerStore, "snapshot",
                              lambda self: {**snapshot(self), "version": initial["version"] + 1})
                status, refusal = post(confirm_action, confirm)
                assert status != 200 and refusal["error"] == "PAPER_STOCK_POOL_PREVIEW_STALE"
            now[0] += view["expires_in_seconds"]
            status, refusal = post(confirm_action, confirm)
            assert status != 200 and refusal["error"] == "PAPER_STOCK_POOL_PREVIEW_EXPIRED"
            assert state(profile, lease) == initial
            assert not (profile / _JOURNAL).exists()

            status, fresh = post(preview_action, request)
            assert status == 200, fresh
            confirm = {"command_key": key, "preview_ref": fresh["preview_ref"]}
            status, applied = post(confirm_action, confirm)
            assert status == 200, applied
            assert applied["status"] == "APPLIED" and applied["orders_created"] == 0
            assert applied["symbols"] == view["symbols"]
            assert applied["plan_state_at_apply"] == "PAUSED"
            assert applied["execution_authority"] is False

        after = state(profile, lease)
        assert after["version"] == initial["version"] + 1 == applied["ledger_version"]
        for name in ("account_id", "initial_cash", "cash", "lots", "orders", "calendar_bindings", "new_enabled"):
            assert initial[name] == after[name]
        new = app.account_configuration()["configuration"]
        difference = {name for name in new if new[name] != before.get(name)}
        assert difference == {"symbols", "policy_id", "policy_digest", "daily_execution_bundle", "digest", "command_key"}
        old_rules = before["daily_execution_bundle"]["policy_manifest"]["rules"]
        new_rules = new["daily_execution_bundle"]["policy_manifest"]["rules"]
        assert new_rules[:-1] == old_rules and new_rules[-1]["instrument_id"] == addition

    with host(profile) as (app, bench, lease):
        assert bench.execute(confirm_action, confirm) == applied
        opened = bench.execute("open_paper_application", {"command_key": "open-after-pool-addition"})
        assert opened["scheduler"]["plan_state"] == "PAUSED"
        assert opened["scheduler"]["activation_recorded"] is False
        assert app.paper_application.spec.account_id == before["account_id"]
        assert tuple(app.paper_application.spec.symbols) == tuple(new["symbols"])
        assert state(profile, lease) == after



def test_stock_pool_preview_and_status_source_read_share_profile_lock_order(tmp_path, monkeypatch):
    from threading import Event

    from aq_next import paper_daily_source_transition as transition
    from aq_next.data.source_settings import _LOCK as source_lock
    from aq_next.persistence.display_preferences import DisplayPreferences

    profile = tmp_path / "profile"
    with host(profile) as (app, bench, lease):
        before = configure(bench, profile, lease)
        prefs = DisplayPreferences(lease)
        symbol = "601899.SH"
        prefs.save({"watchlist_symbol": symbol, "watchlist_present": True})
        prefs.save({"candidate_symbols": [symbol], "expected_candidate_symbols": []})
        initial = state(profile, lease)
        settings = DataSourceSettings(profile, profile_lease=lease)
        at_source = Event()
        status_has_path = Event()
        source_revision = transition._pool_source_revision

        def preview_source(*args):
            at_source.set()
            assert status_has_path.wait(5), "status must hold the original store scope"
            return source_revision(*args)

        def status_source_read():
            assert at_source.wait(5), "preview must enter its source check"
            # The same store-path then settings-lock sequence as Workbench's
            # DataSourceSettings.list(). Bound the wait so the old cycle unwinds.
            with lease.operation(), lease.store_path_scope(settings._profile_store_target):
                status_has_path.set()
                if not source_lock.acquire(timeout=2):
                    return False
                try:
                    return bool(settings.list())
                finally:
                    source_lock.release()

        monkeypatch.setattr(transition, "_pool_source_revision", preview_source)
        with _bootstrap_http(app) as (url, token), ThreadPoolExecutor(2) as pool:
            status_read = pool.submit(status_source_read)
            preview = pool.submit(
                _post, url, token, json.dumps({"command_key": "overlap", "symbol": symbol}),
                path="/api/workbench/preview_stock_pool_addition",
            )
            assert status_read.result(timeout=10), "a status read is blocked by the preview's settings lock"
            code, result = preview.result(timeout=10)
            assert code == 200 and result["status"] == "PREVIEW_AVAILABLE"
            assert result["execution_authority"] is False

        assert state(profile, lease) == initial
        assert app.account_configuration()["configuration"]["digest"] == before["digest"]
        assert not (profile / _JOURNAL).exists()
