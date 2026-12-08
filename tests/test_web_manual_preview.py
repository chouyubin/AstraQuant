from http.server import ThreadingHTTPServer
import json
import re
from threading import Thread
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import pytest

import test_paper_application as app_fixtures
import test_paper_application_manual_preview as manual_preview_fixtures
from aq_next.web import handler_for_workbench
from aq_next.workbench import Workbench


def test_preview_and_confirm_routes_return_typed_not_ready_without_mutation(tmp_path):
    app, profile, lease, _snapshots, _client, _clock = app_fixtures._create(
        tmp_path, "http://127.0.0.1:1/v1"
    )
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler_for_workbench(
        Workbench(profile, application=app)
    ))
    server.daemon_threads = True
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    root = f"http://127.0.0.1:{server.server_port}"
    try:
        with urlopen(root + "/workbench.js", timeout=3) as response:
            match = re.match(r"window\.__AQN_TOKEN=(.*?);", response.read().decode())
        token = json.loads(match[1])
        before = app._runtime._ledger.snapshot()
        preview_request = {
            "schema": "AQN-PAPER-MANUAL-ORDER-PREVIEW-REQUEST/1",
            "command_key": "d3-preview-web-1",
            "operation": "SUBMIT",
            "account_id": before["account_id"],
            "expected_ledger_version": before["version"],
            "instrument_id": "CN.SH.600519",
            "side": "BUY",
            "quantity": 100,
            "limit_price": "10.00",
            "phase_id": "CONTINUOUS",
        }
        preview_url = root + "/api/workbench/manual_order/preview"
        preview_http = Request(
            preview_url,
            data=json.dumps(preview_request).encode(),
            headers={"Content-Type": "application/json", "X-AQN-CSRF": token},
        )
        with pytest.raises(HTTPError) as raised:
            urlopen(preview_http, timeout=5)
        assert raised.value.code == 503
        preview = json.loads(raised.value.read())
        assert preview["schema"] == "AQN-PAPER-MANUAL-ORDER-PREVIEW/1"
        assert preview["status"] == "NOT_READY"
        assert preview["error_code"] == "PAPER_DEFAULT_ACCOUNT_REQUIRED"
        assert app._runtime._ledger.snapshot() == before

        confirm_request = {
            "schema": "AQN-PAPER-MANUAL-ORDER-CONFIRM-REQUEST/1",
            "command_key": "d3-preview-web-1",
            "preview_id": "missing-owner-preview",
            "preview_digest": "missing-owner-digest",
            "expected_account_id": before["account_id"],
            "expected_ledger_version": before["version"],
        }
        confirm_http = Request(
            root + "/api/workbench/manual_order/confirm",
            data=json.dumps(confirm_request).encode(),
            headers={"Content-Type": "application/json", "X-AQN-CSRF": token},
        )
        with pytest.raises(HTTPError) as raised:
            urlopen(confirm_http, timeout=5)
        assert raised.value.code == 503
        confirmed = json.loads(raised.value.read())
        assert confirmed["schema"] == "AQN-PAPER-MANUAL-ORDER-CONFIRM/1"
        assert confirmed["status"] == "NOT_READY"
        assert confirmed["operation_receipt"] is None
        assert app._runtime._ledger.snapshot() == before
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=3)
        app.close()
        lease.close()


def test_guard_on_paper_default_preview_and_confirm_use_original_risk_owner(tmp_path, monkeypatch):
    app, profile, lease, clock = manual_preview_fixtures._create_paper_default_application(tmp_path)
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler_for_workbench(
        Workbench(profile, application=app)
    ))
    server.daemon_threads = True
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    root = f"http://127.0.0.1:{server.server_port}"
    direct_submit_calls = []
    original_submit = app.submit_manual_order

    def observe_submit(**kwargs):
        direct_submit_calls.append(kwargs)
        return original_submit(**kwargs)

    monkeypatch.setattr(app, "submit_manual_order", observe_submit)
    try:
        with urlopen(root + "/workbench.js", timeout=3) as response:
            match = re.match(r"window\.__AQN_TOKEN=(.*?);", response.read().decode())
        token = json.loads(match[1])
        state = app._runtime._ledger.snapshot()
        legacy_request = {
            "command_key": "d3-web-legacy-direct-submit",
            "instrument_id": manual_preview_fixtures.INSTRUMENT,
            "side": "BUY",
            "quantity": 100,
            "limit_price": "9.05",
            "phase_id": "CONTINUOUS",
        }
        legacy_http = Request(
            root + "/api/workbench/manual_order",
            data=json.dumps(legacy_request).encode(),
            headers={"Content-Type": "application/json", "X-AQN-CSRF": token},
        )
        with pytest.raises(HTTPError) as raised:
            urlopen(legacy_http, timeout=5)
        assert raised.value.code == 409
        rejected = json.loads(raised.value.read())
        assert rejected == {
            "error": "MANUAL_ORDER_PREVIEW_REQUIRED",
            "code": "MANUAL_ORDER_PREVIEW_REQUIRED",
            "preview_path": "/api/workbench/manual_order/preview",
            "confirm_path": "/api/workbench/manual_order/confirm",
        }
        assert direct_submit_calls == []
        assert app._runtime._ledger.snapshot() == state

        preview_request = {
            "schema": "AQN-PAPER-MANUAL-ORDER-PREVIEW-REQUEST/1",
            "command_key": "d3-web-risk-on-submit",
            "operation": "SUBMIT",
            "account_id": state["account_id"],
            "expected_ledger_version": state["version"],
            "instrument_id": manual_preview_fixtures.INSTRUMENT,
            "side": "BUY",
            "quantity": 100,
            "limit_price": "9.05",
            "phase_id": "CONTINUOUS",
        }
        preview_http = Request(
            root + "/api/workbench/manual_order/preview",
            data=json.dumps(preview_request).encode(),
            headers={"Content-Type": "application/json", "X-AQN-CSRF": token},
        )
        with urlopen(preview_http, timeout=5) as response:
            assert response.status == 200
            preview = json.loads(response.read())
        assert preview["status"] == "PREVIEW_READY", preview
        assert preview["confirmable"] is True
        assert app._runtime._ledger.snapshot() == state

        confirm_request = manual_preview_fixtures._confirm_request(
            preview, preview_request["command_key"],
        )
        confirm_http = Request(
            root + "/api/workbench/manual_order/confirm",
            data=json.dumps(confirm_request).encode(),
            headers={"Content-Type": "application/json", "X-AQN-CSRF": token},
        )
        with urlopen(confirm_http, timeout=5) as response:
            assert response.status == 200
            confirmed = json.loads(response.read())
        assert confirmed["status"] == "ACCEPTED", confirmed
        order = app._runtime._ledger.snapshot()["orders"][
            confirmed["operation_receipt"]["order_id"]
        ]
        assert order["risk_admission"]["round_key"] == app._scheduler.current_round_key(clock())
        assert order["risk_admission"]["risk_policy_version"] == 2
        coordinator = getattr(app._runtime._coordinator, "_coordinator", app._runtime._coordinator)
        assert coordinator.risk_gate_required is True
        assert app._runtime._ledger.require_risk_admission is True
        assert app._runtime._ledger.require_current_risk_policy is True
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=3)
        app.close()
        lease.close()
