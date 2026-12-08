from __future__ import annotations

from contextlib import contextmanager
from http.server import ThreadingHTTPServer
import json
import re
from threading import Thread
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import pytest

from aq_next.data.minute_replay_imports import (
    MinuteReplayImportError,
    MinuteReplayImportStore,
)
from aq_next.persistence.profile_lease import ProfileLease


_FIELDS = {
    "timestamp": "time",
    "open": "open",
    "high": "high",
    "low": "low",
    "close": "close",
    "volume": "volume",
}


def _payload(*, label="local minute sample", close="10.1", trade_date="2026-10-19"):
    return {
        "label": label,
        "entries": [{
            "csv_text": (
                "time,open,high,low,close,volume\n"
                f"{trade_date} 09:30:00,10,10.2,9.9,{close},100\n"
                f"{trade_date} 09:31:00,{close},10.3,10,{close},101\n"
            ),
            "source_id": "USER_MINUTE_IMPORT_TEST",
            "symbol": "600519",
            "exchange": "SSE",
            "trade_date": trade_date,
            "timezone_name": "Asia/Shanghai",
            "timestamp_basis": "START",
            "volume_unit": "SHARE",
            "fields": dict(_FIELDS),
        }],
    }


@contextmanager
def _http_workbench(profile, lease, *, bootstrap=False):
    from aq_next.web import handler_for_profile
    from aq_next.workbench import Workbench

    application = None
    if bootstrap:
        from aq_next.paper_bootstrap import create_bootstrap_application, bootstrap_workbench_for
        from aq_next.web import handler_for_bootstrap

        application = create_bootstrap_application(profile, lease)
        workbench = bootstrap_workbench_for(application)
        handler = handler_for_bootstrap(application)
    else:
        workbench = Workbench(profile, profile_lease=lease)
        handler = handler_for_profile(profile, workbench=workbench, profile_lease=lease)
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
    server.daemon_threads = True
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    root = f"http://127.0.0.1:{server.server_port}"
    try:
        with urlopen(root + "/workbench.js", timeout=5) as response:
            boot = response.read().decode("utf-8")
        match = re.match(r"window\.__AQN_TOKEN=(\".*?\");", boot)
        assert match, "profile-bound entry must expose its server-issued CSRF token"
        yield root, json.loads(match.group(1)), workbench
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)
        if application is not None:
            application.close()


def _post(root, token, action, payload):
    request = Request(
        root + f"/api/workbench/{action}",
        data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
        headers={"Content-Type": "application/json", "X-AQN-CSRF": token},
        method="POST",
    )
    try:
        with urlopen(request, timeout=5) as response:
            return response.status, json.loads(response.read().decode("utf-8"))
    except HTTPError as exc:
        return exc.code, json.loads(exc.read().decode("utf-8"))


def test_import_is_idempotent_and_cold_list_resolve_are_account_bound(
    tmp_path, isolated_profile_lease_factory,
):
    profile = tmp_path / "account-a"
    lease = isolated_profile_lease_factory(profile)
    store = MinuteReplayImportStore(profile, profile_lease=lease)

    first = store.import_dataset(_payload())
    repeated = store.import_dataset(_payload())
    changed = store.import_dataset(_payload(close="10.2"))

    assert repeated == first
    assert first["dataset_id"] != changed["dataset_id"]
    assert set(first) == {
        "dataset_id", "label", "symbols", "start_date", "end_date", "bar_count",
        "evidence_class", "paper_data_eligible",
    }
    assert first["symbols"] == ["600519.SH"]
    assert first["evidence_class"] == "USER_CONFIGURED_LOCAL_MINUTE_REPLAY"
    assert first["paper_data_eligible"] is False

    cold_store = MinuteReplayImportStore(profile, profile_lease=lease)
    assert cold_store.list_datasets() == sorted(
        [first, changed],
        key=lambda row: (
            row["start_date"], row["end_date"], row["label"], row["dataset_id"],
        ),
    )
    resolved = cold_store.resolve(first["dataset_id"])
    changed_resolved = cold_store.resolve(changed["dataset_id"])
    source_receipt = resolved.dataset.receipt()["inputs"][0]
    assert resolved.content_digest != changed_resolved.content_digest
    assert source_receipt["source_id"] == "USER_MINUTE_IMPORT_TEST"
    assert source_receipt["symbol"] == "600519.SH"
    assert source_receipt["rights_status"] == "UNKNOWN"
    assert source_receipt["publisher_available_at_status"] == "UNKNOWN"
    assert source_receipt["queue_fill_evidence"] is False
    assert source_receipt["executable_capacity_evidence"] is False
    assert source_receipt["paper_data_eligible"] is False

    other_profile = tmp_path / "account-b"
    other_lease = isolated_profile_lease_factory(other_profile)
    other_store = MinuteReplayImportStore(other_profile, profile_lease=other_lease)
    with pytest.raises(MinuteReplayImportError) as missing:
        other_store.resolve(first["dataset_id"])
    assert missing.value.code == "MINUTE_REPLAY_DATASET_NOT_FOUND"


def test_resolve_rejects_changed_csv_bytes_and_list_rejects_bad_manifest_types(
    tmp_path, isolated_profile_lease_factory,
):
    profile = tmp_path / "account"
    lease = isolated_profile_lease_factory(profile)
    store = MinuteReplayImportStore(profile, profile_lease=lease)
    summary = store.import_dataset(_payload())
    dataset_directory = store.root / summary["dataset_id"]
    manifest_path = dataset_directory / "dataset.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    csv_path = dataset_directory / manifest["entries"][0]["file"]
    csv_path.write_text(_payload(close="10.2")["entries"][0]["csv_text"], encoding="utf-8")

    with pytest.raises(MinuteReplayImportError) as changed:
        store.resolve(summary["dataset_id"])
    assert changed.value.code == "MINUTE_REPLAY_DATASET_INTEGRITY_INVALID"

    # Restore the bytes and corrupt a manifest field used by list summaries.
    csv_path.write_text(_payload()["entries"][0]["csv_text"], encoding="utf-8")
    manifest["entries"][0]["trade_date"] = []
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    with pytest.raises(MinuteReplayImportError) as bad_manifest:
        store.list_datasets()
    assert bad_manifest.value.code == "MINUTE_REPLAY_DATASET_INTEGRITY_INVALID"


def test_profile_http_import_and_list_need_no_model_runtime(tmp_path):
    profile = tmp_path / "http-account"
    lease = ProfileLease.acquire(profile)
    try:
        with _http_workbench(profile, lease) as (root, token, workbench):
            assert workbench.budget_client_factory is None
            status, imported = _post(
                root, token, "minute_replay_import", _payload(),
            )
            assert status == 200
            assert imported["dataset"]["symbols"] == ["600519.SH"]
            status, listed = _post(root, token, "minute_replay_list", {})
            assert status == 200
            assert [item["dataset_id"] for item in listed["datasets"]] == [
                imported["dataset"]["dataset_id"]
            ]
            assert all("profile_path" not in item for item in listed["datasets"])
    finally:
        lease.close()


def test_desktop_bootstrap_http_import_is_available_before_setup_and_account_isolated(tmp_path):
    profiles = [tmp_path / "desktop-a", tmp_path / "desktop-b"]
    leases = [ProfileLease.acquire(profile) for profile in profiles]
    try:
        with _http_workbench(profiles[0], leases[0], bootstrap=True) as (root_a, token_a, wb_a), \
             _http_workbench(profiles[1], leases[1], bootstrap=True) as (root_b, token_b, wb_b):
            assert wb_a.application.paper_application is None
            assert wb_b.application.paper_application is None
            assert _post(root_a, token_a, "minute_replay_list", {}) == (200, {"datasets": []})
            status, imported = _post(root_a, token_a, "minute_replay_import", _payload())
            assert status == 200, imported
            assert imported["dataset"]["paper_data_eligible"] is False
            assert _post(root_a, token_a, "minute_replay_list", {}) == (
                200, {"datasets": [imported["dataset"]]},
            )
            assert _post(root_b, token_b, "minute_replay_list", {}) == (200, {"datasets": []})
            status, other = _post(root_b, token_b, "minute_replay_import", _payload(close="10.2"))
            assert status == 200, other
            assert other["dataset"]["dataset_id"] != imported["dataset"]["dataset_id"]
            assert _post(root_a, token_a, "minute_replay_list", {}) == (
                200, {"datasets": [imported["dataset"]]},
            )
            status, error = _post(root_a, token_a, "research", {})
            assert status == 422
            assert "PAPER_BOOTSTRAP_NOT_READY" in json.dumps(error)
            assert wb_a.application.paper_application is None
            assert wb_b.application.paper_application is None
        for profile in profiles:
            assert not (profile / "paper.sqlite3").exists()
            assert not (profile / "model-budget.sqlite3").exists()
    finally:
        for lease in leases:
            lease.close()


def test_import_rejects_unhashable_metadata_as_request_error(tmp_path, isolated_profile_lease_factory):
    profile = tmp_path / "invalid-account"
    lease = isolated_profile_lease_factory(profile)
    store = MinuteReplayImportStore(profile, profile_lease=lease)
    payload = _payload()
    payload["entries"][0]["exchange"] = []

    with pytest.raises(MinuteReplayImportError) as invalid:
        store.import_dataset(payload)
    assert invalid.value.code == "MINUTE_REPLAY_IMPORT_ENTRY_INVALID"
    assert not store.root.exists()
