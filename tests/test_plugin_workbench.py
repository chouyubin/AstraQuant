from __future__ import annotations

import hashlib
import json
import re
import zipfile
from io import BytesIO
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import pytest

from aq_next.data import plugin_workbench
from aq_next.data.plugin_manager import PluginManager
from aq_next.data.plugin_workbench import (
    DataPluginWorkbench,
    MAX_PLUGIN_UPLOAD_BYTES,
    PluginWorkbenchError,
)
from aq_next.desktop import start_backend
from aq_next.paper_bootstrap import create_bootstrap_application
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.web import handler_for_bootstrap


def _archive_bytes(version: str, *, source: bytes | None = None) -> bytes:
    payload = {"reader.py": source or b"def read(request):\n    return {'symbol': request['parameters'].get('symbol')}\n"}
    manifest = {
        "schema_version": 1,
        "plugin_id": "fixture.reader",
        "version": version,
        "license": "MIT",
        "entrypoint": "reader:read",
        "capabilities": ["data.read"],
        "dependencies": [],
        "files": {name: hashlib.sha256(data).hexdigest() for name, data in payload.items()},
    }
    output = BytesIO()
    with zipfile.ZipFile(output, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        archive.writestr("plugin.json", json.dumps(manifest, separators=(",", ":")))
        for name, data in payload.items():
            archive.writestr(name, data)
    return output.getvalue()


@pytest.fixture
def plugin_service(tmp_path: Path):
    profile = tmp_path / "profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    service = DataPluginWorkbench(
        profile,
        lease,
        manager_factory=lambda root: PluginManager(root, isolation=None),
    )
    try:
        yield service, profile
    finally:
        lease.close()


def test_preview_is_read_only_and_approval_rejects_changed_bytes(plugin_service):
    service, profile = plugin_service
    package = _archive_bytes("1.0.0")

    preview = service.execute("data_plugin_preview", {"archive_bytes": package})

    assert preview["plugin_id"] == "fixture.reader"
    assert preview["version"] == "1.0.0"
    assert preview["lifecycle_action"] == "install"
    assert preview["archive_sha256"] == hashlib.sha256(package).hexdigest()
    assert preview["files"] == [{
        "path": "reader.py",
        "sha256": hashlib.sha256(b"def read(request):\n    return {'symbol': request['parameters'].get('symbol')}\n").hexdigest(),
    }]
    assert preview["paper_data_eligible"] is False
    assert preview["execution_authority"] is False
    assert service._manager().inspect() == []
    assert list((profile / "data-plugins" / "staging").iterdir()) == []

    swapped = _archive_bytes("1.0.1")
    with pytest.raises(PluginWorkbenchError, match="DATA_PLUGIN_APPROVAL_BYTES_CHANGED"):
        service.execute("data_plugin_install", {
            "archive_bytes": swapped,
            "approval_token": preview["preview_token"],
        })
    assert service._manager().inspect() == []

    installed = service.execute("data_plugin_install", {
        "archive_bytes": package,
        "approval_token": preview["preview_token"],
    })
    assert installed["operation"] == "install"
    assert installed["plugin"]["active_version"] == "1.0.0"
    assert service._manager().inspect("fixture.reader")["active_version"] == "1.0.0"
    with pytest.raises(PluginWorkbenchError, match="DATA_PLUGIN_PREVIEW_EXPIRED_OR_UNKNOWN"):
        service.execute("data_plugin_install", {
            "archive_bytes": package,
            "approval_token": preview["preview_token"],
        })


def test_upgrade_explicit_rollback_and_confirmed_uninstall(plugin_service):
    service, _profile = plugin_service
    first = _archive_bytes("1.0.0")
    first_preview = service.execute("data_plugin_preview", {"archive_bytes": first})
    service.execute("data_plugin_install", {
        "archive_bytes": first,
        "approval_token": first_preview["preview_token"],
    })

    second = _archive_bytes("2.0.0")
    second_preview = service.execute("data_plugin_preview", {"archive_bytes": second})
    assert second_preview["lifecycle_action"] == "upgrade"
    upgraded = service.execute("data_plugin_upgrade", {
        "archive_bytes": second,
        "approval_token": second_preview["preview_token"],
    })
    assert upgraded["plugin"]["active_version"] == "2.0.0"
    assert {item["version"] for item in upgraded["plugin"]["installed_versions"]} == {"1.0.0", "2.0.0"}

    request = {"plugin_id": "fixture.reader", "version": "1.0.0", "confirm": False}
    with pytest.raises(PluginWorkbenchError, match="DATA_PLUGIN_ROLLBACK_CONFIRMATION_REQUIRED"):
        service.execute("data_plugin_rollback", request)
    rolled_back = service.execute("data_plugin_rollback", {**request, "confirm": True})
    assert rolled_back["plugin"]["active_version"] == "1.0.0"

    with pytest.raises(PluginWorkbenchError, match="DATA_PLUGIN_UNINSTALL_CONFIRMATION_REQUIRED"):
        service.execute("data_plugin_uninstall", {"plugin_id": "fixture.reader", "confirm": False})
    removed = service.execute("data_plugin_uninstall", {"plugin_id": "fixture.reader", "confirm": True})
    assert removed["uninstalled"] is True
    assert service.execute("data_plugin_list", {})["plugins"] == []


def test_read_request_is_explicit_and_reports_exact_isolation_reason(plugin_service):
    service, _profile = plugin_service
    package = _archive_bytes("1.0.0")
    preview = service.execute("data_plugin_preview", {"archive_bytes": package})
    service.execute("data_plugin_install", {
        "archive_bytes": package,
        "approval_token": preview["preview_token"],
    })

    result = service.execute("data_plugin_run_readonly", {
        "plugin_id": "fixture.reader",
        "parameters": {"symbol": "600000.SH"},
    })

    assert result["state"] == "unsupported"
    assert result["error_code"] == "OS_ISOLATION_UNAVAILABLE"
    assert result["source_state"] == "UNVERIFIED_LOCAL_PLUGIN"
    assert result["paper_data_eligible"] is False
    assert result["execution_authority"] is False
    with pytest.raises(PluginWorkbenchError, match="DATA_PLUGIN_PACKAGE_SIZE_INVALID"):
        service.execute("data_plugin_preview", {"archive_bytes": b"x" * (MAX_PLUGIN_UPLOAD_BYTES + 1)})
    with pytest.raises(PluginWorkbenchError, match="DATA_PLUGIN_READ_FAILED"):
        service.execute("data_plugin_run_readonly", {
            "plugin_id": "fixture.reader",
            "parameters": {"account_id": "must-be-rejected"},
        })


def test_read_result_is_returned_only_after_the_explicit_read_action(tmp_path: Path):
    profile = tmp_path / "profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)

    class FakeIsolation:
        available = True
        status = "controlled-test-boundary"

        def __init__(self):
            self.calls = 0

        def run_readonly(self, **_kwargs):
            self.calls += 1
            return b'{"state":"ok","result":{"rows":[{"symbol":"600000.SH"}]}}'

    isolation = FakeIsolation()
    service = DataPluginWorkbench(
        profile,
        lease,
        manager_factory=lambda root: PluginManager(root, isolation=isolation),
    )
    package = _archive_bytes("1.0.0")
    try:
        preview = service.execute("data_plugin_preview", {"archive_bytes": package})
        service.execute("data_plugin_install", {
            "archive_bytes": package,
            "approval_token": preview["preview_token"],
        })
        assert isolation.calls == 0
        result = service.execute("data_plugin_run_readonly", {
            "plugin_id": "fixture.reader",
            "parameters": {"symbol": "600000.SH"},
        })
        assert isolation.calls == 1
        assert result["state"] == "ok"
        assert result["result"] == {"rows": [{"symbol": "600000.SH"}]}
        assert result["source_state"] == "UNVERIFIED_LOCAL_PLUGIN"
        assert result["paper_data_eligible"] is False
        assert result["execution_authority"] is False
    finally:
        lease.close()


def test_plugin_storage_is_bound_to_the_exact_profile_lease(tmp_path: Path):
    profile_a = tmp_path / "profile-a"
    profile_b = tmp_path / "profile-b"
    profile_a.mkdir()
    profile_b.mkdir()
    lease_a = ProfileLease.acquire(profile_a)
    lease_b = ProfileLease.acquire(profile_b)
    factory = lambda root: PluginManager(root, isolation=None)
    service_a = DataPluginWorkbench(profile_a, lease_a, manager_factory=factory)
    service_b = DataPluginWorkbench(profile_b, lease_b, manager_factory=factory)
    package = _archive_bytes("1.0.0")
    try:
        preview = service_a.execute("data_plugin_preview", {"archive_bytes": package})
        service_a.execute("data_plugin_install", {
            "archive_bytes": package,
            "approval_token": preview["preview_token"],
        })
        assert [item["plugin_id"] for item in service_a.execute("data_plugin_list", {})["plugins"]] == [
            "fixture.reader"
        ]
        assert service_b.execute("data_plugin_list", {})["plugins"] == []
        with pytest.raises(PluginWorkbenchError, match="DATA_PLUGIN_PROFILE_LEASE_MISMATCH"):
            DataPluginWorkbench(profile_b, lease_a, manager_factory=factory)
    finally:
        lease_a.close()
        lease_b.close()


def _http_csrf_token(base_url: str) -> str:
    with urlopen(base_url + "workbench.js", timeout=3) as response:
        source = response.read().decode("utf-8")
    match = re.search(r"window\.__AQN_TOKEN=(.*?);", source)
    assert match is not None
    return json.loads(match.group(1))


def _http_post_archive(base_url: str, token: str, action: str, package: bytes, approval: str = ""):
    headers = {
        "Content-Type": "application/octet-stream",
        "X-AQN-CSRF": token,
    }
    if approval:
        headers["X-AQN-PLUGIN-APPROVAL"] = approval
    request = Request(
        base_url + "api/workbench/data_plugin_" + action,
        data=package,
        headers=headers,
    )
    try:
        with urlopen(request, timeout=3) as response:
            return response.status, json.load(response)
    except HTTPError as response:
        return response.code, json.load(response)


def test_bootstrap_http_plugin_lifecycle_uses_bounded_raw_upload(tmp_path: Path, monkeypatch):
    profile = tmp_path / "profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    bootstrap = create_bootstrap_application(profile, lease)
    monkeypatch.setattr(
        plugin_workbench,
        "PluginManager",
        lambda root: PluginManager(root, isolation=None),
    )
    backend = start_backend(handler=handler_for_bootstrap(bootstrap))
    try:
        token = _http_csrf_token(backend.url)
        package = _archive_bytes("1.0.0")
        status, preview = _http_post_archive(backend.url, token, "preview", package)
        assert status == 200
        assert preview["lifecycle_action"] == "install"

        status, oversized = _http_post_archive(
            backend.url, token, "preview", b"x" * (MAX_PLUGIN_UPLOAD_BYTES + 1)
        )
        assert status == 413
        assert oversized["error"] == "REQUEST_SIZE_INVALID"

        status, response = _http_post_archive(
            backend.url,
            token,
            "install",
            _archive_bytes("1.0.1"),
            preview["preview_token"],
        )
        assert status == 422
        assert response["error"] == "DATA_PLUGIN_APPROVAL_BYTES_CHANGED"

        status, installed = _http_post_archive(
            backend.url, token, "install", package, preview["preview_token"]
        )
        assert status == 200
        assert installed["plugin"]["active_version"] == "1.0.0"

        request = Request(
            backend.url + "api/workbench/data_plugin_run_readonly",
            data=json.dumps({
                "plugin_id": "fixture.reader",
                "parameters": {"symbol": "600000.SH"},
            }).encode("utf-8"),
            headers={"Content-Type": "application/json", "X-AQN-CSRF": token},
        )
        with urlopen(request, timeout=3) as response:
            unsupported = json.load(response)
        assert unsupported["state"] == "unsupported"
        assert unsupported["error_code"] == "OS_ISOLATION_UNAVAILABLE"
        assert unsupported["paper_data_eligible"] is False
        assert bootstrap.paper_application is None
    finally:
        backend.close()
        bootstrap.close()
        lease.close()
