"""Root CONTROLLED counterexample on the real assembled application/RiskHub.

The original product resource factory and WindowsNtpClock are retained.
The resource module's platform check, w32tm transport and clock boundaries
are simulated, not native Windows validation.
There is no live provider, model inference, resume, financial command or UAT.
"""
from datetime import datetime, timedelta
import subprocess
from types import SimpleNamespace

import pytest

from aq_next import paper_runtime_resources as resources
from aq_next.paper_bootstrap import create_bootstrap_application, bootstrap_workbench_for
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.portfolio_view import indicative_portfolio
from test_paper_start_application import _assembled_profile


@pytest.mark.parametrize("sample_state", ["fresh", "stale", "expires_during_cached_clock_read", "worker_refresh"])
def test_real_status_with_assembled_risk_hub_never_refreshes_clock(tmp_path, monkeypatch, sample_state):
    calls, monotonic, clocks = [], [10.0], []
    base = datetime.fromisoformat("2026-09-16T13:00:00+08:00")

    def transport(command, **kwargs):
        calls.append(command)
        return subprocess.CompletedProcess(command, 0, stdout=b"13:00:00, +0.000s\n", stderr=b"")

    monkeypatch.setattr(resources.subprocess, "run", transport)

    def factory(profile_dir, configuration, *, profile_lease):
        with monkeypatch.context() as controlled_platform:
            controlled_platform.setattr(resources, "os", SimpleNamespace(name="nt"))
            built = resources.build_product_runtime_resources(
                profile_dir, configuration,
                profile_lease=profile_lease,
                provider_factories_override=(),
            )
        clock = built.ledger_clock
        assert type(clock) is resources.WindowsNtpClock
        clock._monotonic = lambda: monotonic[0]
        clock._utcnow = lambda: base + timedelta(seconds=monotonic[0])
        clock._sampled_at_monotonic = monotonic[0]
        clock._sampled_at_utc = base
        clocks.append(clock)
        return built

    profile = _assembled_profile(tmp_path)
    lease = ProfileLease.acquire(profile)
    bootstrap = create_bootstrap_application(profile, lease, resource_factory=factory)
    try:
        # Use the existing quiescent review host; the risk test below runs
        # its write path explicitly instead of racing a sleeping pump.
        bootstrap.open_paper_application(
            command_key="CONTROLLED-clock-display-open", _maintenance_review=True,
        )
        application = bootstrap.paper_application
        assert application is not None
        initial = application.status()
        hub = application._risk_components
        assert isinstance(hub, dict) and application._risk_hub_error is None
        assert hub["snapshots"].read("2026-09-16") is None
        assert len(calls) == 1
        before = application._runtime._ledger.snapshot()
        clock = clocks[0]
        clock._sampled_at_utc = base.replace(hour=16, minute=1)
        observed = []
        if sample_state == "stale":
            monotonic[0] += clock._MAX_SAMPLE_AGE_SECONDS
        elif sample_state == "worker_refresh":
            clock._utcnow = lambda: clock._sampled_at_utc + timedelta(seconds=monotonic[0] - clock._sampled_at_monotonic)
            monotonic[0] += clock._MAX_SAMPLE_AGE_SECONDS
            application._risk_settlement_tick(allow_external=True)
        elif sample_state == "expires_during_cached_clock_read":
            original = clock.commit_reading

            def expire_then_read():
                observed.append("cached_sample")
                monotonic[0] += clock._MAX_SAMPLE_AGE_SECONDS
                return original()

            monkeypatch.setattr(clock, "commit_reading", expire_then_read)
        status = application.status()
        expected_calls = 2 if sample_state == "worker_refresh" else 1
        assert len(calls) == expected_calls, "display status refreshed NTP from an assembled RiskHub"
        assert status["status"] == initial["status"] == "NOT_READY"
        assert status["broker_capability"] is False and status["live_capability"] is False
        if sample_state in {"fresh", "worker_refresh"}:
            assert status["clock"]["trusted"] is True
            assert "reading" in status["clock"]
            row = hub["snapshots"].read("2026-09-16")
            if sample_state == "worker_refresh":
                assert hub["snapshots"].qualified_facts(row, application.spec.account_id)
            else:
                assert row is None  # A fresh GET does not record closing NAV.
        else:
            assert status["clock"]["trusted"] is False
            assert "reading" not in status["clock"]
            assert hub["snapshots"].read("2026-09-16") is None
        if sample_state == "expires_during_cached_clock_read":
            assert observed == ["cached_sample"]
            assert status["clock"]["code"] == "PAPER_TRUSTED_CLOCK_STALE"
        projected = bootstrap_workbench_for(bootstrap).status()["application"]["clock"]
        view = indicative_portfolio(before, {}, clock_status=projected)
        assert view["availability"]["status"] == ("AVAILABLE" if sample_state in {"fresh", "worker_refresh"} else "UNAVAILABLE")
        assert application._runtime._ledger.snapshot() == before
        assert len(calls) == expected_calls
    finally:
        bootstrap.close()
        lease.close()
