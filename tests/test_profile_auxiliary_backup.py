from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path

from aq_next import runtime_paths
from aq_next.data.plugin_sources import PluginSourceStore
from aq_next.paper_bootstrap import bootstrap_workbench_for, create_bootstrap_application
from aq_next.persistence.host_preferences import HostPreferences
from aq_next.persistence.profile_backup import capture_profile_backup_v8, verify_profile_backup
from aq_next.persistence.profile_cut_authority import ProfileCutAuthority
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.persistence.profile_restore_stage import (
    restore_profile_backup_to_stage,
    verify_restore_pending_marker,
)
from aq_next.providers.mcp_workbench import McpSourceStore
from aq_next.research.account_review import AccountReviewService
from aq_next.research.account_review_schedule import AccountReviewSchedule
from aq_next.research.strategy_summary import StrategySummaryService, _digest as strategy_digest
from aq_next.research.strategy_summary_schedule import StrategySummarySchedule
from aq_next.notifications import AccountNotificationCenter


def _digest(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _canonical(value: object) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _schedule_digests(profile: Path, account_id: str) -> tuple[str, str]:
    canonical = os.path.normcase(os.path.normpath(str(profile.resolve())))
    return _digest(canonical), _digest(account_id)


def _seed_account_review_schedule(profile: Path, account_id: str) -> None:
    profile_digest, account_digest = _schedule_digests(profile, account_id)
    path = (
        profile.parent / ".aqn-account-review-schedules"
        / f"{profile_digest}-{account_digest}.json"
    )
    path.parent.mkdir(parents=True, exist_ok=True)
    value = {
        "schema": "AQN-ACCOUNT-REVIEW-SCHEDULE/1",
        "profile_digest": profile_digest,
        "account_digest": account_digest,
        "enabled": False,
        "last_success": None,
        "attempt_date": None,
        "attempt_count": 0,
        "retry_after": None,
        "last_error": None,
    }
    path.write_text(_canonical(value), encoding="utf-8")


def test_v8_backup_restores_optional_owner_records_and_rebinds_sidecars(
    tmp_path: Path, monkeypatch,
):
    run = tmp_path / "auxiliary-v8-roundtrip"
    run.mkdir()
    user_data = run / "user-data"
    user_data.mkdir()
    monkeypatch.setattr(runtime_paths, "user_data_dir", lambda: user_data)

    authority = ProfileCutAuthority.open(run / "authority")
    authority.initialize()
    source = run / "source-profile"
    source.mkdir()
    bundles = run / "bundles"
    bundles.mkdir()

    now = datetime(2026, 10, 20, 8, 0, tzinfo=timezone.utc)
    mcp_source_id = "mcp-src-0123456789abcdef0123456789abcdef"
    plugin_source_id = None
    review_id = "AR-0123456789abcdef01234567"
    summary_id = "STRATSUM-89abcdef0123456789abcdef"
    account_id = None
    receipt = None

    with ProfileLease.acquire(source) as source_lease:
        app = create_bootstrap_application(source, source_lease)
        try:
            bench = bootstrap_workbench_for(app)
            initialized = bench.execute(
                "initialize_account",
                {"command_key": "auxiliary-v8-init", "initial_cash": "100000.00"},
            )
            assert initialized["status"] == "INITIALIZED"
            account_id = initialized["account_id"]
            derived = bench.execute(
                "derive_account_configuration",
                {"minimal": {
                    "symbols": ["600519.SH"],
                    "strategy_version": "paper-default@1",
                    "model_name": "controlled-no-inference",
                    "model_provider_id": "openai-compatible",
                    "trading_days": ["2026-09-28", "2026-09-29"],
                }},
            )
            assert derived["status"] == "DERIVED"
            configured = bench.execute(
                "configure_account",
                {"command_key": "auxiliary-v8-configure",
                 "configuration": derived["configuration"]},
            )
            assert configured["status"] == "CONFIGURED"
            assembled = bench.execute(
                "assemble_account", {"command_key": "auxiliary-v8-assemble"},
            )
            assert assembled["status"] == "ASSEMBLED"

            mcp_record = {
                "schema": "AQN-MCP-RESEARCH-SOURCE/1",
                "source_id": mcp_source_id,
                "server_id": "synthetic-research-server",
                "tool_name": "saved_fixture_lookup",
                "arguments": {"query": "synthetic attached research source"},
                "result": {"summary": "synthetic-source-payload"},
                "result_digest": _digest("synthetic-source-payload"),
                "result_bytes": len("synthetic-source-payload"),
                "truncated": False,
                "created_at": now.isoformat().replace("+00:00", "Z"),
                "unverified": True,
                "paper_data_eligible": False,
                "execution_authority": False,
            }
            McpSourceStore(source, profile_lease=source_lease).put(mcp_record)

            plugin_source = PluginSourceStore(
                source, profile_lease=source_lease,
            ).save("fixture.reader", "1.0.0", {"rows": [{"symbol": "600519.SH"}]})
            plugin_source_id = plugin_source["source_id"]

            review_store = AccountReviewService(
                source, source_lease, account_id=account_id, ledger=None,
            )
            review_store._ensure_database()
            review_store._append_report({
                "schema": "AQN-ACCOUNT-DAILY-REVIEW/1",
                "review_id": review_id,
                "account_id": account_id,
                "date": "2026-10-19",
                "generated_at": now.isoformat(),
                "status": "PARTIAL",
                "source_digest": _digest("synthetic-review-source"),
                "facts_digest": _digest("synthetic-review-facts"),
                "sources": [],
                "missing": [],
                "sections": {"fixture": "synthetic"},
                "limitations": ["synthetic fixture"],
                "strategy_change_requires_user_approval": True,
            })

            summary_store = StrategySummaryService(
                source, source_lease, account_id=account_id,
                ledger=None, strategy_store=None, report_owner=None,
            )
            summary = {
                "summary_id": summary_id,
                "account_id": account_id,
                "period": {
                    "start_date": "2026-09-28",
                    "end_date": "2026-10-04",
                    "date_basis": "ASIA_SHANGHAI",
                },
                "generated_at": now.isoformat(),
                "source_digest": _digest("synthetic-summary-source"),
                "fixture": "synthetic strategy summary",
            }
            summary["summary_digest"] = strategy_digest(summary)
            summary_store._append_summary(summary)

            HostPreferences(source_lease).save_notification_config(
                {"digest_interval_minutes": 37},
            )
            _seed_account_review_schedule(source, account_id)
            strategy_schedule = StrategySummarySchedule(
                source, source_lease,
                account_setup=lambda: {
                    "status": "INITIALIZED", "account": {"account_id": account_id},
                },
                execute_workbench=lambda *_args: (_ for _ in ()).throw(
                    AssertionError("disabled synthetic schedule must not run"),
                ),
                clock=lambda: now,
            )
            assert strategy_schedule.set_enabled(False)["enabled"] is False
            strategy_schedule.close()

            notification_center = AccountNotificationCenter(
                source, source_lease, account_id,
            )
            notification_center.ingest_source_notifications(
                [{
                    "generation": "synthetic-generation",
                    "event_id": 1,
                    "type": "STRATEGY_CANDIDATE_PENDING",
                }],
                now=now,
                windows_enabled=False,
                source_cursor_name="strategy_optimization",
                source_cursor="synthetic-notification-cursor",
            )

            receipt = capture_profile_backup_v8(
                profile_lease=source_lease,
                destination_parent=bundles,
                profile_cut_authority=authority,
                timeout_seconds=10,
            )
            assert receipt.cut_receipt is not None, receipt.issues
        finally:
            app.close()

    assert account_id is not None
    assert plugin_source_id is not None
    assert receipt is not None
    bundle = Path(receipt.bundle_path)
    cold = verify_profile_backup(
        bundle, expected_manifest_sha256=receipt.manifest_sha256,
    )
    assert cold.status == "PASS", cold.issues

    target = run / "restored-profile"
    restore_profile_backup_to_stage(
        target_profile_id=receipt.cut_receipt.profile_id,
        bundle_dir=bundle,
        destination_profile_root=target,
        expected_manifest_sha256=receipt.manifest_sha256,
        profile_cut_authority=authority,
        cut_receipt=receipt.cut_receipt,
    )
    assert verify_restore_pending_marker(target) == "PENDING"
    assert not (target / "profile_auxiliary").exists()

    with ProfileLease.acquire(target) as target_lease:
        assert McpSourceStore(target, profile_lease=target_lease).get(mcp_source_id) == mcp_record
        assert PluginSourceStore(target, profile_lease=target_lease).get_source(
            plugin_source_id,
        )["result"] == {"rows": [{"symbol": "600519.SH"}]}
        assert AccountReviewService(
            target, target_lease, account_id=account_id, ledger=None,
        ).get(review_id)["review_id"] == review_id
        assert StrategySummaryService(
            target, target_lease, account_id=account_id,
            ledger=None, strategy_store=None, report_owner=None,
        ).get(summary_id)["fixture"] == "synthetic strategy summary"
        assert HostPreferences(target_lease).read_notification_config() == {
            "digest_interval_minutes": 37, "persisted": True,
        }
        restored_notifications = AccountNotificationCenter(
            target, target_lease, account_id,
        ).list_notifications(limit=10)
        assert len(restored_notifications["items"]) == 1
        assert restored_notifications["items"][0]["title"] == "Strategy approval is pending"

        account_schedule = AccountReviewSchedule(
            target, target_lease,
            account_setup=lambda: {
                "status": "INITIALIZED", "account": {"account_id": account_id},
            },
            execute_workbench=lambda *_args: (_ for _ in ()).throw(
                AssertionError("disabled synthetic schedule must not run"),
            ),
            clock=lambda: now,
        )
        account_schedule.tick()
        assert account_schedule.status()["state"] == "DISABLED"
        account_schedule.close()

        restored_strategy_schedule = StrategySummarySchedule(
            target, target_lease,
            account_setup=lambda: {
                "status": "INITIALIZED", "account": {"account_id": account_id},
            },
            execute_workbench=lambda *_args: (_ for _ in ()).throw(
                AssertionError("disabled synthetic schedule must not run"),
            ),
            clock=lambda: now,
        )
        restored_strategy_schedule.tick()
        assert restored_strategy_schedule.status()["enabled"] is False
        restored_strategy_schedule.close()
