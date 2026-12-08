from __future__ import annotations

from datetime import datetime
import hashlib
import json
from io import BytesIO
from pathlib import Path
import sqlite3
import zipfile

import pytest

from aq_next.data import plugin_sources
from aq_next.data.plugin_manager import PluginManager
from aq_next.data.plugin_sources import PluginSourceError, PluginSourceStore
from aq_next.data.plugin_workbench import DataPluginWorkbench, PluginWorkbenchError
from aq_next.persistence.profile_lease import ProfileLease


def _archive_bytes() -> bytes:
    source = b"def read(request):\n    return {'symbol': request['parameters'].get('symbol')}\n"
    manifest = {
        "schema_version": 1,
        "plugin_id": "fixture.reader",
        "version": "1.0.0",
        "license": "MIT",
        "entrypoint": "reader:read",
        "capabilities": ["data.read"],
        "dependencies": [],
        "files": {"reader.py": hashlib.sha256(source).hexdigest()},
    }
    output = BytesIO()
    with zipfile.ZipFile(output, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        archive.writestr("plugin.json", json.dumps(manifest, separators=(",", ":")))
        archive.writestr("reader.py", source)
    return output.getvalue()


class ControlledIsolation:
    available = True
    status = "controlled-test-boundary"

    def __init__(self, result=None, *, state="ok", error_code=""):
        self.result = result if result is not None else {"rows": [{"symbol": "600000.SH"}]}
        self.state = state
        self.error_code = error_code
        self.calls = 0

    def run_readonly(self, **_kwargs):
        self.calls += 1
        payload = {"state": self.state}
        if self.state == "ok":
            payload["result"] = self.result
        else:
            payload["error_code"] = self.error_code or "CONTROLLED_READ_UNAVAILABLE"
        return json.dumps(payload, ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode("utf-8")


def _service(profile: Path, lease: ProfileLease, isolation: ControlledIsolation) -> DataPluginWorkbench:
    return DataPluginWorkbench(
        profile,
        lease,
        manager_factory=lambda root: PluginManager(root, isolation=isolation),
    )


def _install_fixture_reader(service: DataPluginWorkbench) -> None:
    package = _archive_bytes()
    preview = service.execute("data_plugin_preview", {"archive_bytes": package})
    installed = service.execute("data_plugin_install", {
        "archive_bytes": package,
        "approval_token": preview["preview_token"],
    })
    assert installed["plugin"]["active_version"] == "1.0.0"


def _read(service: DataPluginWorkbench, *, note: str = "request-only-marker") -> dict:
    return service.execute("data_plugin_run_readonly", {
        "plugin_id": "fixture.reader",
        "parameters": {"symbol": "600000.SH", "note": note},
    })


def test_successful_read_is_durable_cold_readable_and_keeps_only_source_identity(tmp_path: Path):
    profile = tmp_path / "profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    isolation = ControlledIsolation({"rows": [{"symbol": "600000.SH", "close": 10.5}]})
    service = _service(profile, lease, isolation)
    try:
        _install_fixture_reader(service)
        response = _read(service, note="PARAMETERS_MUST_NOT_BE_STORED")

        assert isolation.calls == 1
        assert response["state"] == "ok"
        assert response["result"] == isolation.result
        assert response["source_saved"] is True
        source_id = response["source_id"]
        summary = service.execute("data_plugin_list_sources", {"limit": 32})
        assert summary["next_cursor"] is None
        assert summary["sources"] == [{
            "source_id": source_id,
            "plugin_id": "fixture.reader",
            "active_version": "1.0.0",
            "created_at": summary["sources"][0]["created_at"],
            "result_digest": summary["sources"][0]["result_digest"],
            "source_state": "UNVERIFIED_LOCAL_PLUGIN",
            "paper_data_eligible": False,
            "execution_authority": False,
        }]
        assert "result" not in summary["sources"][0]
        assert datetime.fromisoformat(summary["sources"][0]["created_at"].replace("Z", "+00:00")).tzinfo
        first = service.execute("data_plugin_get_source", {"source_id": source_id})["source"]
        assert first["result"] == isolation.result
        assert first["source_id"] == source_id
        assert first["plugin_id"] == "fixture.reader"
        assert first["active_version"] == "1.0.0"
        assert first["source_state"] == "UNVERIFIED_LOCAL_PLUGIN"
        assert first["paper_data_eligible"] is False
        assert first["execution_authority"] is False
        assert first["result_digest"] == hashlib.sha256(
            json.dumps(isolation.result, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
        ).hexdigest()
        assert "package_digest" not in first

        raw_db = sqlite3.connect(profile / plugin_sources.DATABASE_NAME)
        try:
            stored = raw_db.execute("SELECT result_json FROM plugin_sources").fetchone()[0]
        finally:
            raw_db.close()
        assert "PARAMETERS_MUST_NOT_BE_STORED" not in stored
        assert "note" not in stored
    finally:
        lease.close()

    cold_lease = ProfileLease.acquire(profile)

    def manager_must_not_be_loaded(_root):
        raise AssertionError("source history reads must not execute or load a plugin")

    cold_service = DataPluginWorkbench(
        profile,
        cold_lease,
        manager_factory=manager_must_not_be_loaded,
    )
    try:
        restored = cold_service.execute("data_plugin_get_source", {"source_id": source_id})["source"]
        assert restored == first
        assert cold_service.execute("data_plugin_list_sources", {})["sources"][0]["source_id"] == source_id
    finally:
        cold_lease.close()


def test_successful_reads_have_stable_keyset_pages_bound_to_one_profile(tmp_path: Path):
    profile_a = tmp_path / "profile-a"
    profile_b = tmp_path / "profile-b"
    profile_a.mkdir()
    profile_b.mkdir()
    lease_a = ProfileLease.acquire(profile_a)
    lease_b = ProfileLease.acquire(profile_b)
    isolation = ControlledIsolation({"rows": [1]})
    service_a = _service(profile_a, lease_a, isolation)
    service_b = DataPluginWorkbench(
        profile_b,
        lease_b,
        manager_factory=lambda _root: pytest.fail("listing source history must not construct a plugin manager"),
    )
    try:
        _install_fixture_reader(service_a)
        first_read = _read(service_a, note="page-one")
        second_read = _read(service_a, note="page-two")
        page_one = service_a.execute("data_plugin_list_sources", {"limit": 1})
        assert len(page_one["sources"]) == 1
        assert page_one["next_cursor"]
        page_two = service_a.execute("data_plugin_list_sources", {
            "limit": 1,
            "cursor": page_one["next_cursor"],
        })
        assert len(page_two["sources"]) == 1
        assert page_two["next_cursor"] is None
        assert {page_one["sources"][0]["source_id"], page_two["sources"][0]["source_id"]} == {
            first_read["source_id"], second_read["source_id"],
        }
        assert str(profile_a) not in page_one["next_cursor"]
        assert service_b.execute("data_plugin_list_sources", {}) == {"sources": [], "next_cursor": None}
        with pytest.raises(PluginWorkbenchError, match="DATA_PLUGIN_SOURCE_CURSOR_INVALID"):
            service_b.execute("data_plugin_list_sources", {"limit": 1, "cursor": page_one["next_cursor"]})
    finally:
        lease_a.close()
        lease_b.close()


def test_sensitive_oversized_and_deep_results_fail_save_without_changing_read_state(tmp_path: Path, monkeypatch):
    profile = tmp_path / "profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    isolation = ControlledIsolation({"safe": True})
    service = _service(profile, lease, isolation)
    try:
        _install_fixture_reader(service)

        monkeypatch.setattr(plugin_sources, "MAX_SOURCE_RESULT_BYTES", 16)
        isolation.result = {"payload": "x" * 100}
        too_large = _read(service)
        assert too_large["state"] == "ok"
        assert too_large["result"] == isolation.result
        assert too_large["source_saved"] is False
        assert too_large["source_save_error"] == "DATA_PLUGIN_SOURCE_RESULT_TOO_LARGE"
        assert "source_id" not in too_large

        monkeypatch.setattr(plugin_sources, "MAX_SOURCE_RESULT_BYTES", 64 * 1024)
        monkeypatch.setattr(plugin_sources, "MAX_SOURCE_RESULT_DEPTH", 2)
        isolation.result = {"one": {"two": {"three": "value"}}}
        too_deep = _read(service)
        assert too_deep["state"] == "ok"
        assert too_deep["result"] == isolation.result
        assert too_deep["source_saved"] is False
        assert too_deep["source_save_error"] == "DATA_PLUGIN_SOURCE_RESULT_TOO_DEEP"

        monkeypatch.setattr(plugin_sources, "MAX_SOURCE_RESULT_DEPTH", 16)
        isolation.result = {"api_token": "controlled-secret-value"}
        sensitive = _read(service)
        assert sensitive["state"] == "ok"
        assert sensitive["result"] == isolation.result
        assert sensitive["source_saved"] is False
        assert sensitive["source_save_error"] == "DATA_PLUGIN_SOURCE_SENSITIVE_RESULT"
        assert service.execute("data_plugin_list_sources", {})["sources"] == []
        assert not (profile / plugin_sources.DATABASE_NAME).exists()
    finally:
        lease.close()


def test_store_failure_is_reported_without_claiming_save_and_non_success_is_not_recorded(
    tmp_path: Path, monkeypatch,
):
    profile = tmp_path / "profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    isolation = ControlledIsolation({"rows": [1]})
    service = _service(profile, lease, isolation)
    try:
        _install_fixture_reader(service)

        def fail_save(*_args, **_kwargs):
            raise PluginSourceError("DATA_PLUGIN_SOURCE_STORE_FAILED")

        monkeypatch.setattr(service._source_store, "save", fail_save)
        failed_save = _read(service)
        assert failed_save["state"] == "ok"
        assert failed_save["result"] == isolation.result
        assert failed_save["source_saved"] is False
        assert failed_save["source_save_error"] == "DATA_PLUGIN_SOURCE_STORE_FAILED"
        assert "source_id" not in failed_save

        monkeypatch.undo()
        isolation.state = "unsupported"
        isolation.error_code = "OS_ISOLATION_UNAVAILABLE"
        unsupported = _read(service)
        assert unsupported["state"] == "unsupported"
        assert unsupported["error_code"] == "OS_ISOLATION_UNAVAILABLE"
        assert "source_saved" not in unsupported
        assert service.execute("data_plugin_list_sources", {})["sources"] == []
    finally:
        lease.close()


def test_source_history_survives_uninstall_and_sqlite_records_are_immutable(tmp_path: Path):
    profile = tmp_path / "profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    isolation = ControlledIsolation({"rows": [1]})
    service = _service(profile, lease, isolation)
    try:
        _install_fixture_reader(service)
        response = _read(service)
        source_id = response["source_id"]
        database_path = profile / plugin_sources.DATABASE_NAME
        db = sqlite3.connect(database_path)
        try:
            with pytest.raises(sqlite3.IntegrityError, match="immutable"):
                db.execute("UPDATE plugin_sources SET active_version='9.9.9' WHERE source_id=?", (source_id,))
            db.rollback()
            with pytest.raises(sqlite3.IntegrityError, match="immutable"):
                db.execute("DELETE FROM plugin_sources WHERE source_id=?", (source_id,))
            db.rollback()
        finally:
            db.close()

        service.execute("data_plugin_uninstall", {"plugin_id": "fixture.reader", "confirm": True})
        source = service.execute("data_plugin_get_source", {"source_id": source_id})["source"]
        assert source["result"] == {"rows": [1]}
        assert service.execute("data_plugin_list_sources", {})["sources"][0]["source_id"] == source_id
    finally:
        lease.close()


def test_source_store_rejects_invalid_pagination_and_oversized_values(tmp_path: Path):
    profile = tmp_path / "profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    try:
        store = PluginSourceStore(profile, profile_lease=lease)
        with pytest.raises(PluginSourceError, match="DATA_PLUGIN_SOURCE_LIMIT_INVALID"):
            store.list_sources(limit=65)
        with pytest.raises(PluginSourceError, match="DATA_PLUGIN_SOURCE_CURSOR_INVALID"):
            store.list_sources(cursor="from-another-account")
        with pytest.raises(PluginSourceError, match="DATA_PLUGIN_SOURCE_RESULT_TOO_LARGE"):
            store.save("fixture.reader", "1.0.0", {"large": "x" * (64 * 1024)})
    finally:
        lease.close()


def test_optional_package_digest_is_included_only_when_the_manager_exposes_a_package_hash():
    digest = "a" * 64
    assert DataPluginWorkbench._package_digest({
        "active_version": "1.0.0",
        "installed_versions": [{"version": "1.0.0", "archive_sha256": digest}],
    }) == digest
    assert DataPluginWorkbench._package_digest({
        "active_version": "1.0.0",
        "installed_versions": [{"version": "1.0.0", "manifest_sha256": digest}],
    }) is None
