"""HTTP transfer routing only; no server, profile, package or credentials."""
from email.message import Message
from io import BytesIO
from types import SimpleNamespace
import json

import pytest

from aq_next import web


def handler(path, service, payload=None, csrf=True):
    request = object.__new__(web.Handler)
    request.path = path
    request.connection = SimpleNamespace(settimeout=lambda _: None)
    request._host_allowed = lambda: True
    request._host_exit_authorize = lambda *_: True
    request._restore_marker_status = lambda: "ABSENT"
    request._send = lambda status, body, *args, **_: (status, body)
    request._aqn_profile_backup_service = service
    request._aqn_host_exit_owner = None
    body = json.dumps(payload or {}).encode()
    request.rfile = BytesIO(body)
    request.headers = Message()
    request.headers["Content-Length"] = str(len(body))
    request.headers["Content-Type"] = "application/json"
    if csrf:
        request.headers["X-AQN-CSRF"] = request.csrf_token
    return request


@pytest.mark.parametrize("suffix,method", [
    ("prepare", "transfer_prepare"),
    ("target-request", "transfer_target_request"),
    ("export", "transfer_export"),
    ("import", "transfer_import"),
])
def test_transfer_post_routes_keep_payload_and_owner_status(suffix, method):
    calls = []
    def execute(payload):
        calls.append(payload)
        return 202, {"status": "PENDING"}
    request = handler("/api/profile-backup/transfer/" + suffix,
                      SimpleNamespace(**{method: execute}), {"command_key": "key"})
    assert request.do_POST() == (202, {"status": "PENDING"})
    assert calls == [{"command_key": "key"}]


def test_transfer_requires_csrf_before_service_dispatch():
    request = handler("/api/profile-backup/transfer/prepare", object(), csrf=False)
    assert request.do_POST() == (403, {"error": "CSRF_REJECTED"})


def test_transfer_does_not_expand_request_limit():
    request = handler("/api/profile-backup/transfer/import", object())
    request.headers.replace_header("Content-Length", str(web._MAX_REJECT_DRAIN_BYTES + 1))
    assert request.do_POST() == (413, {"error": "REQUEST_SIZE_INVALID"})
    assert request.rfile.tell() == 0


def test_status_remains_readable_during_pending_restore():
    request = handler("/api/profile-backup/transfer/status",
                      SimpleNamespace(transfer_status=lambda: {"status": "TARGET_PENDING"}))
    request._restore_marker_status = lambda: "PENDING"
    assert request.do_GET() == (200, {"status": "TARGET_PENDING"})


def test_status_does_not_expose_unstructured_exception():
    def fail():
        raise RuntimeError("internal details")
    request = handler("/api/profile-backup/transfer/status", SimpleNamespace(transfer_status=fail))
    assert request.do_GET() == (503, {"error": "PROFILE_TRANSFER_STATE_INVALID",
                                      "code": "PROFILE_TRANSFER_STATE_INVALID"})


def test_standalone_transfer_module_has_csrf_without_state_loading():
    request = handler("/js/pages/profile-backup.js", None)
    request._display_preferences_prefix = lambda: pytest.fail("unrelated profile read")
    status, body = request.do_GET()
    assert status == 200
    prefix = ("window.__AQN_TOKEN=" + json.dumps(request.csrf_token) + ";\n").encode()
    assert body.startswith(prefix)
    assert body[len(prefix):] == (web.ROOT / "js/pages/profile-backup.js").read_bytes()


@pytest.mark.parametrize("action", ["prepare", "export"])
def test_completed_transfer_checks_original_service_before_dispatch(action):
    calls = []
    service = SimpleNamespace(require_completed_transfer_source=lambda: calls.append("guard"))
    setattr(service, "transfer_" + action, lambda payload: (200, {"status": "NEXT"}))
    request = handler("/api/profile-backup/transfer/" + action, service)
    request._restore_marker_status = lambda: "COMPLETED"
    assert request.do_POST() == (200, {"status": "NEXT"})
    assert calls == ["guard"]


def test_completed_transfer_missing_or_rejecting_guard_stays_closed():
    request = handler("/api/profile-backup/transfer/prepare", object())
    assert not request._completed_restore_route_allowed("POST", request.path)
    def reject():
        raise ValueError("not a completed transfer target")
    request._aqn_profile_backup_service = SimpleNamespace(require_completed_transfer_source=reject)
    assert not request._completed_restore_route_allowed("POST", request.path)


@pytest.mark.parametrize("action", ["transfer/target-request", "transfer/import", "capture", "restore"])
def test_completed_transfer_exception_does_not_admit_other_writes(action):
    request = handler("/api/profile-backup/" + action, object())
    assert not request._completed_restore_route_allowed("POST", request.path)


def test_completed_exit_needs_issued_owner_without_disk_guard(monkeypatch):
    import aq_next.paper_host_lifecycle as lifecycle
    owner = object()
    monkeypatch.setattr(lifecycle, "is_issued_host_exit_owner", lambda candidate: candidate is owner)
    request = handler("/api/host-exit/status", object())
    assert not request._completed_restore_route_allowed("GET", request.path)
    request._aqn_host_exit_owner = owner
    assert request._completed_restore_route_allowed("GET", request.path)
    for action in ("request", "retry", "confirm"):
        assert request._completed_restore_route_allowed("POST", "/api/host-exit/" + action)
    assert not request._completed_restore_route_allowed("POST", "/api/host-exit/cancel")
