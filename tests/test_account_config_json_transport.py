"""CONFIG/7 issuance survives the browser's JSON number representation."""

from __future__ import annotations

import json
import shutil
import socket
import subprocess
import urllib.request

import pytest

from aq_next.data.source_settings import DataSourceSettings
from aq_next.paper_account_config import inspect_account_configuration
from aq_next.paper_bootstrap import (
    _configuration_fingerprint,
    bootstrap_workbench_for,
    create_bootstrap_application,
)
from aq_next.persistence.profile_lease import ProfileLease


def _browser_json_round_trip(value):
    node = shutil.which("node")
    assert node is not None, "Node is required to reproduce the browser JSON boundary"
    script = "process.stdout.write(JSON.stringify(JSON.parse(require('fs').readFileSync(0, 'utf8'))))"
    completed = subprocess.run(
        [node, "-e", script],
        input=json.dumps(value, allow_nan=False).encode("utf-8"),
        capture_output=True,
        check=True,
        timeout=10,
    )
    return json.loads(completed.stdout)


def test_daily_akshare_qwen_config_survives_browser_json_round_trip(
    tmp_path, monkeypatch,
):
    def forbid_network(*_args, **_kwargs):
        raise AssertionError("NETWORK_DISABLED_FOR_ISOLATED_CONFIG_TEST")

    monkeypatch.setattr(socket, "create_connection", forbid_network)
    monkeypatch.setattr(socket.socket, "connect", forbid_network)
    monkeypatch.setattr(urllib.request, "urlopen", forbid_network)

    profile = tmp_path / "isolated-profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    application = None
    try:
        application = create_bootstrap_application(profile, lease)
        workbench = bootstrap_workbench_for(application)
        workbench.execute(
            "initialize_account",
            {"command_key": "roundtrip-init", "initial_cash": "100000.00"},
        )
        sources = DataSourceSettings(profile, profile_lease=lease)
        sources.save({"provider_id": "AKSHARE", "research_policy_mode": "STRICT"})
        assert sources.research_policy_binding("AKSHARE")["research_policy_mode"] == "STRICT"

        minimal = {
            "data_binding_id": "AKSHARE",
            "model_name": "aqn-qwen3-4b-pinned-candidate",
            "model_source": "PINNED_LOCAL_QWEN",
            "local_model_resource_dir": r"C:\AQ-Test\qwen3-4b",
            "symbols": ["002023.SZ"],
            "trading_days": ["2026-11-25", "2026-11-26"],
            "max_cash_fraction": "0.20",
            "max_position_lots": 2,
            "minimum_listing_calendar_months": 12,
        }
        receipt = workbench.execute(
            "derive_daily_account_configuration", {"minimal": minimal},
        )
        assert receipt["status"] == "DERIVED"
        assert inspect_account_configuration(profile)["status"] == "UNCONFIGURED"
        issued = receipt["configuration"]
        assert issued["data_binding_id"] == "AKSHARE"
        assert issued["model_name"] == minimal["model_name"]
        assert issued["local_model_resource_dir"] == minimal["local_model_resource_dir"]
        issued_fingerprint = _configuration_fingerprint(issued)
        assert issued_fingerprint in application._issued_configurations

        round_trip = _browser_json_round_trip(receipt)
        received = round_trip["configuration"]
        numeric_type_changes = set()

        def compare_fields(before, after, field="$"):
            if type(before) is dict and type(after) is dict:
                assert set(before) == set(after)
                for key in before:
                    compare_fields(before[key], after[key], f"{field}.{key}")
            elif type(before) in (list, tuple) and type(after) is list:
                assert len(before) == len(after)
                for index, (left, right) in enumerate(zip(before, after)):
                    compare_fields(left, right, f"{field}[{index}]")
            elif type(before) is not type(after):
                assert type(before) is float and type(after) is int and before == after
                numeric_type_changes.add(field)
            else:
                assert before == after

        compare_fields(issued, received)
        assert numeric_type_changes == {
            f"$.team_role_routes[{index}].primary.timeout_seconds"
            for index in range(5)
        }
        assert received["local_model_resource_dir"] == minimal["local_model_resource_dir"]

        number_probe = _browser_json_round_trip({"integral_float": 10.0, "negative_zero": -0.0})
        assert number_probe == {"integral_float": 10, "negative_zero": 0}
        assert _configuration_fingerprint({"number": 10.0}) == _configuration_fingerprint(
            {"number": 10}
        )
        assert _configuration_fingerprint({"number": -0.0}) == _configuration_fingerprint(
            {"number": 0}
        )
        received_fingerprint = _configuration_fingerprint(received)
        assert received_fingerprint == issued_fingerprint
        assert received_fingerprint in application._issued_configurations

        saved = workbench.execute(
            "configure_account",
            {"command_key": "roundtrip-configure", "configuration": received},
        )
        assert saved["status"] == "CONFIGURED"
        persisted = inspect_account_configuration(profile)
        assert persisted["status"] == "CONFIGURED"
        assert persisted["configuration"]["data_binding_id"] == "AKSHARE"
        assert persisted["configuration"]["local_model_resource_dir"] == minimal[
            "local_model_resource_dir"
        ]
        assert application.paper_application is None
    finally:
        if application is not None:
            application.close()
        lease.close()
