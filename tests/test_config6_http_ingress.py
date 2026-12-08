from contextlib import contextmanager
from http.server import ThreadingHTTPServer
from threading import Thread
from urllib.error import HTTPError
from urllib.request import Request, urlopen
import json

import pytest


CONFIGURE_PATH = "/api/workbench/configure_account"
CONFIG6_SCHEMA = "AQN-PAPER-CONFIG6-CONFIGURE-REQUEST/1"
CONFIG6_RESULT = "AQN-PAPER-CONFIG6-CONFIGURE-RESULT/1"
CONFIG6_REF = "A" * 43


class CaptureWorkbench:
    def __init__(self):
        self.calls = []

    def execute(self, action, payload):
        self.calls.append((action, payload))
        return {"action": action, "payload": payload}


@contextmanager
def _serve(handler):
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield server
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def _post(server, body, *, csrf=None, content_type="application/json", origin=None):
    headers = {"Content-Type": content_type}
    if csrf is not None:
        headers["X-AQN-CSRF"] = csrf
    if origin is not None:
        headers["Origin"] = origin
    request = Request(
        f"http://127.0.0.1:{server.server_port}{CONFIGURE_PATH}",
        data=body,
        headers=headers,
    )
    try:
        with urlopen(request, timeout=5) as response:
            return response.status, json.loads(response.read())
    except HTTPError as exc:
        return exc.code, json.loads(exc.read())


def _capture(web, monkeypatch):
    workbench = CaptureWorkbench()
    monkeypatch.setattr(web, "WORKBENCH", workbench)
    return workbench


@pytest.mark.parametrize("body", [b"{", b"[]"])
def test_malformed_or_non_object_json_keeps_early_invalid_json_response(
    body, monkeypatch,
):
    import aq_next.web as web

    captured = _capture(web, monkeypatch)
    restore_checks = []
    monkeypatch.setattr(
        web.Handler,
        "_restore_marker_status",
        lambda self: restore_checks.append(True) or "PENDING",
    )
    with _serve(web.Handler) as server:
        status, result = _post(server, body, csrf=web._CSRF_TOKEN)

    assert status == 400
    assert result == {"error": "INVALID_JSON"}
    assert restore_checks == []
    assert captured.calls == []


@pytest.mark.parametrize(
    "body",
    [
        (
            b'{"schema":"AQN-PAPER-CONFIG6-CONFIGURE-REQUEST/1",'
            b'"schema":"legacy","command_key":"configure-key"}'
        ),
        (
            b'{"schema":"legacy","schema":"AQN-PAPER-CONFIG6-CONFIGURE-REQUEST/1",'
            b'"command_key":"configure-key"}'
        ),
    ],
)
def test_duplicate_schema_is_config6_in_either_order(body, monkeypatch):
    import aq_next.web as web

    captured = _capture(web, monkeypatch)
    with _serve(web.Handler) as server:
        status, result = _post(server, body, csrf=web._CSRF_TOKEN)

    assert status == 200
    assert result == {
        "schema": CONFIG6_RESULT,
        "status": "REJECTED",
        "command_key": "configure-key",
        "code": "ACCOUNT_CONFIG_CONFIGURE_REQUEST_INVALID",
    }
    assert captured.calls == []


def test_config6_marker_takes_precedence_over_legacy_fields_without_mutating_dto(
    monkeypatch,
):
    import aq_next.web as web

    captured = _capture(web, monkeypatch)
    payload = {
        "schema": CONFIG6_SCHEMA,
        "command_key": "configure-key",
        "derivation_ref": CONFIG6_REF,
        "configuration": {"legacy": True},
        "unexpected": "kept for Bootstrap validation",
    }
    with _serve(web.Handler) as server:
        status, result = _post(
            server, json.dumps(payload).encode(), csrf=web._CSRF_TOKEN
        )

    assert status == 200
    assert result == {"action": "configure_account", "payload": payload}
    assert captured.calls == [("configure_account", payload)]
    assert type(captured.calls[0][1]) is dict


def test_duplicate_command_key_is_null_and_duplicate_derivation_ref_keeps_unique_key(
    monkeypatch,
):
    import aq_next.web as web

    captured = _capture(web, monkeypatch)
    duplicate_command = (
        b'{"schema":"' + CONFIG6_SCHEMA.encode() + b'",'
        b'"command_key":"first","command_key":"second"}'
    )
    duplicate_ref = (
        b'{"derivation_ref":"' + CONFIG6_REF.encode() + b'",'
        b'"derivation_ref":"' + (b"B" * 43) + b'",'
        b'"command_key":"unique-key"}'
    )
    with _serve(web.Handler) as server:
        first_status, first = _post(
            server, duplicate_command, csrf=web._CSRF_TOKEN
        )
        second_status, second = _post(server, duplicate_ref, csrf=web._CSRF_TOKEN)

    expected = {
        "schema": CONFIG6_RESULT,
        "status": "REJECTED",
        "code": "ACCOUNT_CONFIG_CONFIGURE_REQUEST_INVALID",
    }
    assert first_status == second_status == 200
    assert first == {**expected, "command_key": None}
    assert second == {**expected, "command_key": "unique-key"}
    assert captured.calls == []


def test_nested_config6_marker_and_unmarked_legacy_duplicates_keep_legacy_parse(
    monkeypatch,
):
    import aq_next.web as web

    captured = _capture(web, monkeypatch)
    nested = {
        "command_key": "legacy-key",
        "configuration": {
            "schema": CONFIG6_SCHEMA,
            "derivation_ref": CONFIG6_REF,
        },
    }
    duplicate_legacy = (
        b'{"command_key":"legacy-key","configuration":{},'
        b'"schema":"legacy-first","schema":"legacy-last"}'
    )
    with _serve(web.Handler) as server:
        nested_status, nested_result = _post(
            server, json.dumps(nested).encode(), csrf=web._CSRF_TOKEN
        )
        legacy_status, legacy_result = _post(
            server, duplicate_legacy, csrf=web._CSRF_TOKEN
        )

    legacy_payload = {
        "command_key": "legacy-key",
        "configuration": {},
        "schema": "legacy-last",
    }
    assert nested_status == legacy_status == 200
    assert nested_result == {"action": "configure_account", "payload": nested}
    assert legacy_result == {
        "action": "configure_account",
        "payload": legacy_payload,
    }
    assert captured.calls == [
        ("configure_account", nested),
        ("configure_account", legacy_payload),
    ]


def test_unmarked_unknown_object_and_valid_config6_are_forwarded_unchanged(
    monkeypatch,
):
    import aq_next.web as web

    captured = _capture(web, monkeypatch)
    unknown = {"command_key": "legacy-key", "unexpected": True}
    config6 = {
        "schema": CONFIG6_SCHEMA,
        "command_key": "configure-key",
        "derivation_ref": CONFIG6_REF,
    }
    with _serve(web.Handler) as server:
        unknown_status, unknown_result = _post(
            server, json.dumps(unknown).encode(), csrf=web._CSRF_TOKEN
        )
        config_status, config_result = _post(
            server, json.dumps(config6).encode(), csrf=web._CSRF_TOKEN
        )

    assert unknown_status == config_status == 200
    assert unknown_result == {"action": "configure_account", "payload": unknown}
    assert config_result == {"action": "configure_account", "payload": config6}
    assert captured.calls == [
        ("configure_account", unknown),
        ("configure_account", config6),
    ]


def test_csrf_fence_precedes_config6_duplicate_classification(monkeypatch):
    import aq_next.web as web

    captured = _capture(web, monkeypatch)
    duplicate = (
        b'{"schema":"' + CONFIG6_SCHEMA.encode() + b'",'
        b'"schema":"legacy"}'
    )
    with _serve(web.Handler) as server:
        status, result = _post(server, duplicate, csrf="invalid-token")

    assert status == 403
    assert result == {"error": "CSRF_REJECTED"}
    assert captured.calls == []


def test_restore_fence_precedes_duplicate_rejection_and_malformed_json_stays_early(
    monkeypatch,
):
    import aq_next.web as web

    captured = _capture(web, monkeypatch)
    restore_checks = []
    host_exit_checks = []
    monkeypatch.setattr(
        web.Handler,
        "_restore_marker_status",
        lambda self: restore_checks.append(True) or "PENDING",
    )
    monkeypatch.setattr(
        web.Handler,
        "_host_exit_authorize",
        lambda self, method, path: host_exit_checks.append((method, path)) or True,
    )
    duplicate = (
        b'{"schema":"' + CONFIG6_SCHEMA.encode() + b'",'
        b'"schema":"legacy"}'
    )
    with _serve(web.Handler) as server:
        malformed_status, malformed = _post(
            server, b"{", csrf=web._CSRF_TOKEN
        )
        pending_status, pending = _post(
            server, duplicate, csrf=web._CSRF_TOKEN
        )

    assert malformed_status == 400
    assert malformed == {"error": "INVALID_JSON"}
    assert pending_status == 409
    assert pending == {
        "error": "PROFILE_RESTORE_PENDING",
        "code": "PROFILE_RESTORE_PENDING",
    }
    assert len(restore_checks) == 1
    assert host_exit_checks == []
    assert captured.calls == []


def test_host_exit_fence_precedes_config6_duplicate_rejection(monkeypatch):
    import aq_next.web as web

    captured = _capture(web, monkeypatch)

    class FencedOwner:
        def __init__(self):
            self.routes = []

        def register_handler(self, thread):
            pass

        def handler_finished(self, thread):
            pass

        def _register_route(self, thread, method, path, server):
            self.routes.append((method, path))
            return False, "PAPER_HOST_EXIT_FENCED"

    owner = FencedOwner()

    class HostExitFencedHandler(web.Handler):
        _aqn_host_exit_owner = owner

    duplicate = (
        b'{"schema":"' + CONFIG6_SCHEMA.encode() + b'",'
        b'"schema":"legacy"}'
    )
    with _serve(HostExitFencedHandler) as server:
        status, result = _post(server, duplicate, csrf=web._CSRF_TOKEN)

    assert status == 503
    assert result == {
        "error": "PAPER_HOST_EXIT_FENCED",
        "code": "PAPER_HOST_EXIT_FENCED",
    }
    assert owner.routes == [("POST", CONFIGURE_PATH)]
    assert captured.calls == []
