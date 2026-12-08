from __future__ import annotations

import subprocess
from datetime import datetime, timedelta, timezone
from threading import Event, RLock, Thread
from types import SimpleNamespace

import pytest

from aq_next import paper_runtime_resources as resources
from aq_next.paper_application import PaperApplication


def _completed(returncode: int, output: bytes = b"") -> subprocess.CompletedProcess:
    return subprocess.CompletedProcess(args=("w32tm",), returncode=returncode, stdout=output, stderr=b"")


def _windows(monkeypatch) -> None:
    monkeypatch.setattr(resources.os, "name", "nt")
    monkeypatch.setattr(resources.time, "sleep", lambda _seconds: None)


def test_ntp_probe_retries_two_transient_failures_then_uses_the_third_sample(monkeypatch) -> None:
    _windows(monkeypatch)
    no_window = 0x08000000
    monkeypatch.setattr(resources.subprocess, "CREATE_NO_WINDOW", no_window, raising=False)
    outcomes = [
        subprocess.TimeoutExpired("w32tm", 5),
        _completed(1, b"temporary rejection"),
        _completed(0, b"14:40:00, +0.125s\n"),
    ]
    calls = []
    delays = []

    def run(command, **kwargs):
        calls.append((command, kwargs))
        outcome = outcomes.pop(0)
        if isinstance(outcome, BaseException):
            raise outcome
        return outcome

    monkeypatch.setattr(resources.subprocess, "run", run)
    monkeypatch.setattr(resources.time, "sleep", delays.append)
    clock = resources.WindowsNtpClock()
    reading = clock()

    assert len(calls) == 3
    assert delays == [0.5, 1.0]
    assert all(call[1]["timeout"] == 5 for call in calls)
    assert all(call[1]["shell"] is False for call in calls)
    assert all(call[1]["creationflags"] == no_window for call in calls)
    assert reading.origin == resources.WindowsNtpClock.PROVIDER_ID
    assert (reading.upper - reading.lower).total_seconds() == 1


@pytest.mark.parametrize(
    "binding_id,server,provider_id",
    [
        ("PAPER-DEFAULT-CLOCK", "ntp.aliyun.com", "WINDOWS_NTP_TIME_ALIYUN_COM@1"),
        ("system-clock", "time.windows.com", "WINDOWS_NTP_TIME_WINDOWS_COM@1"),
        (
            "PAPER-CLOCK-WINDOWS-NTP-CLOUDFLARE-V1",
            "time.cloudflare.com",
            "WINDOWS_NTP_TIME_CLOUDFLARE_COM@1",
        ),
    ],
)
def test_registered_clock_binding_pins_target_and_instance_identity(
    monkeypatch, binding_id, server, provider_id,
):
    _windows(monkeypatch)
    calls = []
    monkeypatch.setattr(
        resources.subprocess, "run",
        lambda command, **kwargs: calls.append((command, kwargs))
        or _completed(0, b"14:40:00, +0.125s\n"),
    )

    clock = resources.WindowsNtpClock(clock_binding_id=binding_id)
    reading = clock.commit_reading()

    assert len(calls) == 1
    assert calls[0][0] == [
        "w32tm", "/stripchart", f"/computer:{server}", "/dataonly", "/samples:1",
    ]
    assert calls[0][1]["shell"] is False
    assert clock.provider_id == provider_id
    assert reading.origin == provider_id
    assert clock.status()["provider"] == provider_id
    # The class-level identity tracks the platform default binding.\n    assert (\n        resources.WindowsNtpClock.PROVIDER_ID\n        == "WINDOWS_NTP_TIME_ALIYUN_COM@1"\n    )
    with pytest.raises(AttributeError):
        clock.provider_id = "WINDOWS_NTP_TIME_WINDOWS_COM@1"


def test_registered_clock_bindings_keep_the_existing_three_attempt_limit(monkeypatch):
    _windows(monkeypatch)
    calls = []

    def reject(command, **kwargs):
        calls.append((command, kwargs))
        return _completed(1, b"rejected")

    monkeypatch.setattr(resources.subprocess, "run", reject)
    with pytest.raises(resources.PaperRuntimeResourceError) as caught:
        resources.WindowsNtpClock(
            clock_binding_id="PAPER-CLOCK-WINDOWS-NTP-CLOUDFLARE-V1"
        )

    assert caught.value.code == "PAPER_TRUSTED_CLOCK_NOT_READY"
    assert len(calls) == 3
    assert all(call[0][2] == "/computer:time.cloudflare.com" for call in calls)


@pytest.mark.parametrize("binding_id", ["unknown-clock", "", None])
def test_unknown_clock_binding_fails_before_any_factory_probe(
    monkeypatch, tmp_path, binding_id, isolated_profile_lease_factory
):
    _windows(monkeypatch)
    profile = tmp_path / "profile"
    profile.mkdir()
    calls = []
    monkeypatch.setattr(resources.subprocess, "run", lambda *args, **kwargs: calls.append(args))

    with pytest.raises(resources.PaperRuntimeResourceError) as caught:
        resources.build_product_runtime_resources(
            profile,
            {**_configuration(), "clock_binding_id": binding_id},
            profile_lease=isolated_profile_lease_factory(profile),
        )

    assert caught.value.code == "PAPER_CLOCK_BINDING_UNSUPPORTED"
    assert calls == []


def test_cloudflare_resource_factory_preserves_provider_identity(
    monkeypatch, tmp_path, isolated_profile_lease_factory
):
    _windows(monkeypatch)
    calls = []
    monkeypatch.setattr(
        resources.subprocess, "run",
        lambda command, **kwargs: calls.append((command, kwargs))
        or _completed(0, b"14:40:00, +0.125s\n"),
    )
    monkeypatch.setattr(resources, "_configured_model_client", lambda profile, config, *, profile_lease=None: (object(), None))
    monkeypatch.setattr(resources, "_verify_model_inference", lambda *args: None)
    built = resources.build_product_runtime_resources(
        tmp_path,
        {
            **_configuration(),
            "clock_binding_id": "PAPER-CLOCK-WINDOWS-NTP-CLOUDFLARE-V1",
        },
        profile_lease=isolated_profile_lease_factory(tmp_path),
    )

    assert built.trusted_clock_ready is True
    assert built.readiness_capability.clock_evidence == "WINDOWS_NTP_TIME_CLOUDFLARE_COM@1"
    assert built.ledger_clock.provider_id == "WINDOWS_NTP_TIME_CLOUDFLARE_COM@1"
    assert built.ledger_clock().origin == "WINDOWS_NTP_TIME_CLOUDFLARE_COM@1"
    assert built.ledger_clock.status()["provider"] == "WINDOWS_NTP_TIME_CLOUDFLARE_COM@1"
    assert calls[0][0][2] == "/computer:time.cloudflare.com"


def test_research_clock_uses_conservative_upper_bound(monkeypatch) -> None:
    clock, _monotonic, _calls = _leased_clock(
        monkeypatch, [_completed(0, b"14:40:00, +0.125s\n")]
    )
    reading = clock()
    assert clock.research() == reading.upper


def test_ntp_startup_rejects_utc_sample_not_paired_with_monotonic_time(monkeypatch) -> None:
    monotonic = [10.0]
    base = datetime(2026, 9, 24, 8, 0, 0, tzinfo=timezone.utc)
    original_datetime = resources.datetime

    class DelayedDateTime(original_datetime):
        @classmethod
        def now(cls, tz=None):
            monotonic[0] += 4.0
            return base + timedelta(seconds=monotonic[0])

    monkeypatch.setattr(resources.os, "name", "nt")
    monkeypatch.setattr(
        resources,
        "time",
        SimpleNamespace(monotonic=lambda: monotonic[0], sleep=lambda _seconds: None),
    )
    monkeypatch.setattr(resources, "datetime", DelayedDateTime)
    calls = []
    monkeypatch.setattr(
        resources.subprocess,
        "run",
        lambda *args, **kwargs: calls.append((args, kwargs))
        or _completed(0, b"14:40:00, +0.125s\n"),
    )

    with pytest.raises(resources.PaperRuntimeResourceError) as caught:
        resources.WindowsNtpClock()

    assert caught.value.code == "PAPER_TRUSTED_CLOCK_SAMPLE_WINDOW_TOO_WIDE"
    assert len(calls) == 1


def _leased_clock(monkeypatch, outcomes, *, refresh_delay_seconds: float = 0.0):
    _windows(monkeypatch)
    calls = []
    monotonic = [10.0]

    def run(command, **kwargs):
        calls.append((command, kwargs))
        outcome = outcomes.pop(0)
        if len(calls) > 1:
            monotonic[0] += refresh_delay_seconds
        if isinstance(outcome, BaseException):
            raise outcome
        return outcome

    monkeypatch.setattr(resources.subprocess, "run", run)
    clock = resources.WindowsNtpClock()
    base = datetime(2026, 9, 24, 8, 0, 0, tzinfo=timezone.utc)
    clock._monotonic = lambda: monotonic[0]
    clock._utcnow = lambda: base + timedelta(seconds=monotonic[0])
    clock._sampled_at_monotonic = monotonic[0]
    clock._sampled_at_utc = base + timedelta(seconds=monotonic[0] + 0.125)
    return clock, monotonic, calls


def test_ntp_sample_is_renewed_before_commit_lease_edge(monkeypatch) -> None:
    clock, monotonic, calls = _leased_clock(
        monkeypatch,
        [
            _completed(0, b"14:40:00, +0.125s\n"),
            _completed(0, b"14:41:00, +0.125s\n"),
        ],
    )
    initial_generation = clock._calibration_generation
    refresh_at_age = clock._MAX_SAMPLE_AGE_SECONDS - clock._REFRESH_EARLY_SECONDS
    monotonic[0] += refresh_at_age - 0.001
    assert clock.status()["trusted"] is True
    clock()
    assert len(calls) == 1
    # The local commit reader remains cached and non-networked before expiry.
    assert clock.commit_reading().origin == clock.PROVIDER_ID
    assert len(calls) == 1

    monotonic[0] += 0.001
    assert clock.status() == {
        "trusted": True,
        "provider": clock.PROVIDER_ID,
        "sample_age_seconds": refresh_at_age,
        "max_sample_age_seconds": 60.0,
        "code": None,
        "calibration_generation": initial_generation,
        "last_refresh_failure_classification": None,
        "last_refresh_failure_age_seconds": None,
        "last_refresh_cause_code": None,
        "last_refresh_probe_failure": None,
    }
    reading = clock()

    assert len(calls) == 2
    assert clock.status()["trusted"] is True
    assert clock._calibration_generation == initial_generation + 1
    assert reading.origin == clock.PROVIDER_ID
    assert reading.lower == datetime(2026, 9, 24, 8, 0, 55, 125000, tzinfo=timezone.utc)


def test_failed_early_ntp_refresh_does_not_extend_the_existing_sample(monkeypatch) -> None:
    clock, monotonic, calls = _leased_clock(
        monkeypatch,
        [
            _completed(0, b"14:40:00, +0.125s\n"),
            OSError("network unavailable"),
            _completed(0, b"14:41:00, +0.125s\n"),
        ],
    )
    initial_generation = clock.calibration_generation
    monotonic[0] += clock._MAX_SAMPLE_AGE_SECONDS - clock._REFRESH_EARLY_SECONDS

    with pytest.raises(resources.PaperRuntimeResourceError) as caught:
        clock()

    assert caught.value.code == "PAPER_TRUSTED_CLOCK_STALE"
    failed_status = clock.status()
    assert failed_status["trusted"] is False
    assert failed_status["sample_age_seconds"] == 45.0
    assert failed_status["calibration_generation"] == initial_generation
    assert failed_status["last_refresh_failure_classification"] == (
        "PAPER_TRUSTED_CLOCK_REFRESH_FAILED"
    )
    assert failed_status["last_refresh_failure_age_seconds"] == 0.0
    assert failed_status["last_refresh_cause_code"] == "PAPER_TRUSTED_CLOCK_NOT_READY"
    assert failed_status["last_refresh_probe_failure"] == resources.CLOCK_INITIALIZATION_PROBE_OS_ERROR

    application = SimpleNamespace(
        _activity=None,
        _scheduler_thread=None,
        _auto_tick=False,
        _last_worker_error=lambda: None,
        _closed=False,
        _evidence_backoff=None,
        _runtime=SimpleNamespace(_ledger=SimpleNamespace(clock=clock)),
    )
    activity_status = PaperApplication.activity_status(application)
    assert activity_status["clock"]["code"] == "PAPER_TRUSTED_CLOCK_REFRESH_FAILED"
    assert activity_status["clock"]["calibration_generation"] == initial_generation
    assert activity_status["clock"]["last_refresh_failure_classification"] == (
        "PAPER_TRUSTED_CLOCK_REFRESH_FAILED"
    )
    assert activity_status["clock"]["last_refresh_cause_code"] == "PAPER_TRUSTED_CLOCK_NOT_READY"
    assert activity_status["clock"]["last_refresh_probe_failure"] == resources.CLOCK_INITIALIZATION_PROBE_OS_ERROR
    assert "network unavailable" not in repr(activity_status)

    with pytest.raises(resources.PaperRuntimeResourceError) as commit_error:
        clock.commit_reading()
    assert commit_error.value.code == "PAPER_TRUSTED_CLOCK_STALE"
    assert len(calls) == 2

    monotonic[0] += clock._REFRESH_RETRY_SECONDS
    assert clock().origin == clock.PROVIDER_ID
    recovered_status = clock.status()
    assert recovered_status["trusted"] is True
    assert recovered_status["calibration_generation"] == initial_generation + 1
    assert recovered_status["last_refresh_failure_classification"] is None
    assert recovered_status["last_refresh_failure_age_seconds"] is None
    assert recovered_status["last_refresh_cause_code"] is None
    assert recovered_status["last_refresh_probe_failure"] is None
    assert len(calls) == 3


def test_ntp_refresh_anchors_time_after_slow_probe_completes(monkeypatch) -> None:
    clock, monotonic, calls = _leased_clock(
        monkeypatch,
        [
            _completed(0, b"14:40:00, +0.125s\n"),
            _completed(0, b"14:41:00, +0.125s\n"),
        ],
        refresh_delay_seconds=4.0,
    )
    monotonic[0] += clock._MAX_SAMPLE_AGE_SECONDS

    reading = clock()

    assert len(calls) == 2
    assert reading.lower == datetime(2026, 9, 24, 8, 1, 14, 125000, tzinfo=timezone.utc)
    assert clock.status()["sample_age_seconds"] == 0.0


def test_ntp_refresh_accepts_overlapping_sample_with_small_clock_jitter(monkeypatch) -> None:
    clock, monotonic, calls = _leased_clock(
        monkeypatch,
        [
            _completed(0, b"14:40:00, +0.125s\n"),
            _completed(0, b"14:41:00, +0.125s\n"),
        ],
    )
    # The prior sample is one millisecond ahead of the next paired sample.
    # Their one-second confidence intervals overlap, so this is ordinary
    # resampling jitter, not evidence that the source moved back in time.
    clock._sampled_at_utc += timedelta(milliseconds=1)
    monotonic[0] += clock._MAX_SAMPLE_AGE_SECONDS

    with pytest.raises(resources.PaperRuntimeResourceError) as caught:
        clock()
    assert caught.value.code == "PAPER_TRUSTED_CLOCK_REALIGNING"
    assert clock.status()["trusted"] is False

    monotonic[0] += 0.001
    reading = clock()
    assert len(calls) == 2
    assert reading.lower == datetime(2026, 9, 24, 8, 1, 10, 126000, tzinfo=timezone.utc)
    assert clock.status()["trusted"] is True


def test_ntp_refresh_rejects_utc_monotonic_pair_wider_than_clock_envelope(monkeypatch) -> None:
    clock, monotonic, calls = _leased_clock(
        monkeypatch,
        [
            _completed(0, b"14:40:00, +0.125s\n"),
            _completed(0, b"14:41:00, +0.125s\n"),
        ],
    )
    monotonic[0] += clock._MAX_SAMPLE_AGE_SECONDS
    original_utcnow = clock._utcnow

    def delayed_utcnow():
        monotonic[0] += 4.0
        return original_utcnow()

    clock._utcnow = delayed_utcnow

    with pytest.raises(resources.PaperRuntimeResourceError) as caught:
        clock()

    assert caught.value.code == "PAPER_TRUSTED_CLOCK_STALE"
    assert clock.status()["trusted"] is False
    assert clock.status()["code"] == "PAPER_TRUSTED_CLOCK_SAMPLE_WINDOW_TOO_WIDE"
    assert len(calls) == 2


def test_expired_ntp_sample_fails_closed_and_refresh_retries_are_bounded(monkeypatch) -> None:
    clock, monotonic, calls = _leased_clock(
        monkeypatch,
        [
            _completed(0, b"14:40:00, +0.125s\n"),
            OSError("network unavailable"),
        ],
    )
    monotonic[0] += clock._MAX_SAMPLE_AGE_SECONDS

    with pytest.raises(resources.PaperRuntimeResourceError) as caught:
        clock()
    assert caught.value.code == "PAPER_TRUSTED_CLOCK_STALE"
    assert clock.status()["trusted"] is False
    assert clock.status()["code"] == "PAPER_TRUSTED_CLOCK_REFRESH_FAILED"

    with pytest.raises(resources.PaperRuntimeResourceError) as caught_again:
        clock()
    assert caught_again.value.code == "PAPER_TRUSTED_CLOCK_STALE"
    assert len(calls) == 2


def test_clock_status_does_not_block_while_a_refresh_holds_the_clock_lock(monkeypatch) -> None:
    clock, _monotonic, _calls = _leased_clock(
        monkeypatch, [_completed(0, b"14:40:00, +0.125s\n")]
    )
    acquired = Event()
    release = Event()

    def hold_refresh_lock():
        with clock._lock:
            acquired.set()
            release.wait(timeout=2)

    worker = Thread(target=hold_refresh_lock, daemon=True)
    worker.start()
    assert acquired.wait(timeout=1)
    try:
        status = clock.status()
    finally:
        release.set()
        worker.join(timeout=1)

    assert worker.is_alive() is False
    assert status["trusted"] is False
    assert status["code"] == "PAPER_TRUSTED_CLOCK_REFRESHING"


def test_ntp_refresh_that_would_move_time_backwards_is_rejected(monkeypatch) -> None:
    clock, monotonic, calls = _leased_clock(
        monkeypatch,
        [
            _completed(0, b"14:40:00, +0.125s\n"),
            _completed(0, b"14:41:00, +0.125s\n"),
        ],
    )
    monotonic[0] += clock._MAX_SAMPLE_AGE_SECONDS
    clock._utcnow = lambda: datetime(2026, 9, 24, 8, 0, 0, tzinfo=timezone.utc)

    with pytest.raises(resources.PaperRuntimeResourceError) as caught:
        clock()

    assert caught.value.code == "PAPER_TRUSTED_CLOCK_ROLLBACK"
    assert clock.status()["trusted"] is False
    assert clock.status()["code"] == "PAPER_TRUSTED_CLOCK_ROLLBACK"
    assert len(calls) == 2


def test_application_status_reports_a_stale_dynamic_trusted_clock() -> None:
    app = object.__new__(PaperApplication)
    clock = SimpleNamespace(
        PROVIDER_ID=resources.WindowsNtpClock.PROVIDER_ID,
        status=lambda: {
            "trusted": False,
            "provider": resources.WindowsNtpClock.PROVIDER_ID,
            "code": "PAPER_TRUSTED_CLOCK_STALE",
        },
    )
    app._lock = RLock()
    app._closed = False
    app._runtime = SimpleNamespace(
        _ledger=SimpleNamespace(clock=clock),
        status=lambda: {
            "mode": "PAPER",
            "broker_capability": False,
            "live_capability": False,
            "ledger": {"policy_bindings": {"test-policy": {}}},
        },
    )
    app._scheduler = SimpleNamespace(
        status=lambda: {
            "mode": "PAPER",
            "broker_capability": False,
            "live_capability": False,
        }
    )
    app._spec = SimpleNamespace(
        model_ready=True,
        real_data_ready=True,
        trusted_clock_ready=True,
        paper_fill_ready=True,
        policy=SimpleNamespace(policy_id="test-policy"),
        account_id="test-account",
        account_configuration_digest="test-config-digest",
        account_configuration_schema=None,
    )
    app._team_runner = None
    app._auto_tick = False
    app._scheduler_thread = None
    app._scheduler_error = None
    app._evidence_backoff = SimpleNamespace(snapshot=lambda: [])
    app._risk_snapshot_day = None
    app._risk_snapshot_error = None
    # ``status()`` now reads the risk-hub / host-recovery / close-admission
    # slots that the real constructor always initialises, plus the request
    # identity tuple; a bare ``__new__`` status seam must provide them.
    app._risk_components = None
    app._risk_hub_lock = RLock()
    app._risk_hub_error = None
    app._risk_recovery_error = None
    app._risk_recovery_checks = ()
    app._safe15_status = {}
    app._safe15_last_attempt = {}
    app._host_recovery_lock = RLock()
    app._host_recovery_verified_generation = 0
    app._profile_lease = None
    app._runtime_qualification_resources = None
    app._closing = False
    app._close_research_quiesced = False

    status = app.status()

    assert status["status"] == "NOT_READY"
    assert status["clock"]["trusted"] is False
    assert status["clock"]["code"] == "PAPER_TRUSTED_CLOCK_STALE"
    assert "PAPER_TRUSTED_CLOCK_STALE" in status["reasons"]
    assert status["broker_capability"] is False
    assert status["live_capability"] is False


def _display_status_application(clock):
    """Status-only application seam; no model, market, scheduler or Ledger I/O."""
    app = object.__new__(PaperApplication)
    app._lock = RLock()
    app._closed = False
    app._runtime = SimpleNamespace(
        _ledger=SimpleNamespace(clock=clock),
        status=lambda: {"mode": "PAPER", "broker_capability": False, "live_capability": False,
                        "ledger": {"policy_bindings": {"test-policy": {}}}},
    )
    app._scheduler = SimpleNamespace(status=lambda: {
        "mode": "PAPER", "broker_capability": False, "live_capability": False})
    app._spec = SimpleNamespace(model_ready=False, real_data_ready=False, trusted_clock_ready=True,
                               paper_fill_ready=False, policy=SimpleNamespace(policy_id="test-policy"),
                               account_id="test-account",
                               account_configuration_digest="test-config-digest",
                               account_configuration_schema=None)
    app._team_runner = None
    app._auto_tick = False
    app._scheduler_thread = None
    app._scheduler_error = None
    app._evidence_backoff = SimpleNamespace(snapshot=lambda: [])
    app._risk_snapshot_day = None
    app._risk_snapshot_error = None
    # ``status()`` now reads the risk-hub / host-recovery / close-admission
    # slots that the real constructor always initialises, plus the request
    # identity tuple; a bare ``__new__`` status seam must provide them.
    app._risk_components = None
    app._risk_hub_lock = RLock()
    app._risk_hub_error = None
    app._risk_recovery_error = None
    app._risk_recovery_checks = ()
    app._safe15_status = {}
    app._safe15_last_attempt = {}
    app._host_recovery_lock = RLock()
    app._host_recovery_verified_generation = 0
    app._profile_lease = None
    app._runtime_qualification_resources = None
    app._closing = False
    app._close_research_quiesced = False
    return app


@pytest.mark.parametrize("sample_state", ["fresh", "stale", "expires_during_read"])
def test_display_reading_uses_only_the_original_cached_windows_clock(monkeypatch, sample_state):
    clock, monotonic, calls = _leased_clock(monkeypatch, [_completed(0, b"14:40:00, +0.125s\n")])
    app = _display_status_application(clock)
    if sample_state == "stale":
        monotonic[0] += clock._MAX_SAMPLE_AGE_SECONDS
    elif sample_state == "expires_during_read":
        original = clock.commit_reading

        def expired_reading():
            monotonic[0] += clock._MAX_SAMPLE_AGE_SECONDS
            return original()

        monkeypatch.setattr(clock, "commit_reading", expired_reading)
    status = app.status()
    assert len(calls) == 1  # Constructor transport only; status never refreshes NTP.
    assert status["status"] == "NOT_READY" and status["broker_capability"] is False
    assert status["live_capability"] is False
    if sample_state == "fresh":
        reading = clock.commit_reading()
        assert status["clock"]["reading"] == {
            "lower": reading.lower.isoformat(), "upper": reading.upper.isoformat(), "origin": reading.origin}
    else:
        assert "reading" not in status["clock"]
    if sample_state == "stale":
        assert status["clock"]["trusted"] is False


def test_display_does_not_invoke_or_promote_a_foreign_clock_reader():
    calls = []
    clock = SimpleNamespace(provider_id="CONTROLLED_FOREIGN_CLOCK",
        status=lambda: {"trusted": True, "provider": "CONTROLLED_FOREIGN_CLOCK",
                        "reading": {"lower": "2026-09-16T10:00:00+08:00"}},
        commit_reading=lambda: calls.append("read"))
    status = _display_status_application(clock).status()
    assert "reading" not in status["clock"] and calls == []


def test_application_status_does_not_mislabel_instance_after_status_failure() -> None:
    app = object.__new__(PaperApplication)
    clock = SimpleNamespace(
        provider_id="WINDOWS_NTP_TIME_CLOUDFLARE_COM@1",
        PROVIDER_ID=resources.WindowsNtpClock.PROVIDER_ID,
        status=lambda: (_ for _ in ()).throw(RuntimeError("status failed")),
    )
    app._lock = RLock()
    app._closed = False
    app._runtime = SimpleNamespace(
        _ledger=SimpleNamespace(clock=clock),
        status=lambda: {
            "mode": "PAPER", "broker_capability": False,
            "live_capability": False, "ledger": {"policy_bindings": {"test-policy": {}}},
        },
    )
    app._scheduler = SimpleNamespace(status=lambda: {
        "mode": "PAPER", "broker_capability": False, "live_capability": False,
    })
    app._spec = SimpleNamespace(
        model_ready=True, real_data_ready=True, trusted_clock_ready=True,
        paper_fill_ready=True, policy=SimpleNamespace(policy_id="test-policy"),
        account_id="test-account", account_configuration_digest="test-config-digest",
        account_configuration_schema=None,
    )
    app._team_runner = None
    app._auto_tick = False
    app._scheduler_thread = None
    app._scheduler_error = None
    app._evidence_backoff = SimpleNamespace(snapshot=lambda: [])
    app._risk_snapshot_day = None
    app._risk_snapshot_error = None
    # ``status()`` now reads the risk-hub / host-recovery / close-admission
    # slots that the real constructor always initialises, plus the request
    # identity tuple; a bare ``__new__`` status seam must provide them.
    app._risk_components = None
    app._risk_hub_lock = RLock()
    app._risk_hub_error = None
    app._risk_recovery_error = None
    app._risk_recovery_checks = ()
    app._safe15_status = {}
    app._safe15_last_attempt = {}
    app._host_recovery_lock = RLock()
    app._host_recovery_verified_generation = 0
    app._profile_lease = None
    app._runtime_qualification_resources = None
    app._closing = False
    app._close_research_quiesced = False

    status = app.status()

    assert status["clock"]["provider"] == "WINDOWS_NTP_TIME_CLOUDFLARE_COM@1"
    assert status["clock"]["trusted"] is False
    assert status["clock"]["code"] == "TRUSTED_CLOCK_STATUS_UNAVAILABLE"


def test_application_status_rejects_a_provider_report_that_disagrees_with_instance() -> None:
    app = object.__new__(PaperApplication)
    clock = SimpleNamespace(
        provider_id="WINDOWS_NTP_TIME_CLOUDFLARE_COM@1",
        PROVIDER_ID=resources.WindowsNtpClock.PROVIDER_ID,
        status=lambda: {
            "trusted": True,
            "provider": resources.WindowsNtpClock.PROVIDER_ID,
        },
    )
    app._lock = RLock()
    app._closed = False
    app._runtime = SimpleNamespace(
        _ledger=SimpleNamespace(clock=clock),
        status=lambda: {
            "mode": "PAPER", "broker_capability": False,
            "live_capability": False, "ledger": {"policy_bindings": {"test-policy": {}}},
        },
    )
    app._scheduler = SimpleNamespace(status=lambda: {
        "mode": "PAPER", "broker_capability": False, "live_capability": False,
    })
    app._spec = SimpleNamespace(
        model_ready=True, real_data_ready=True, trusted_clock_ready=True,
        paper_fill_ready=True, policy=SimpleNamespace(policy_id="test-policy"),
        account_id="test-account", account_configuration_digest="test-config-digest",
        account_configuration_schema=None,
    )
    app._team_runner = None
    app._auto_tick = False
    app._scheduler_thread = None
    app._scheduler_error = None
    app._evidence_backoff = SimpleNamespace(snapshot=lambda: [])
    app._risk_snapshot_day = None
    app._risk_snapshot_error = None
    # ``status()`` now reads the risk-hub / host-recovery / close-admission
    # slots that the real constructor always initialises, plus the request
    # identity tuple; a bare ``__new__`` status seam must provide them.
    app._risk_components = None
    app._risk_hub_lock = RLock()
    app._risk_hub_error = None
    app._risk_recovery_error = None
    app._risk_recovery_checks = ()
    app._safe15_status = {}
    app._safe15_last_attempt = {}
    app._host_recovery_lock = RLock()
    app._host_recovery_verified_generation = 0
    app._profile_lease = None
    app._runtime_qualification_resources = None
    app._closing = False
    app._close_research_quiesced = False

    status = app.status()

    assert status["clock"]["trusted"] is False
    assert status["clock"]["provider"] is None
    assert status["clock"]["code"] == "TRUSTED_CLOCK_STATUS_INVALID"


def test_all_transient_ntp_failures_remain_not_ready(monkeypatch) -> None:
    _windows(monkeypatch)
    outcomes = [
        subprocess.TimeoutExpired("w32tm", 5),
        OSError("temporary process failure"),
        _completed(1, b"temporary rejection"),
    ]
    calls = []

    def run(*args, **kwargs):
        calls.append((args, kwargs))
        outcome = outcomes.pop(0)
        if isinstance(outcome, BaseException):
            raise outcome
        return outcome

    monkeypatch.setattr(resources.subprocess, "run", run)

    with pytest.raises(resources.PaperRuntimeResourceError) as caught:
        resources.WindowsNtpClock()

    assert caught.value.code == "PAPER_TRUSTED_CLOCK_NOT_READY"
    assert len(calls) == 3


@pytest.mark.parametrize("output", (b"offset unavailable\n", b"14:40:00, +300.001s\n"))
def test_invalid_or_out_of_bound_ntp_output_is_not_retried_or_accepted(monkeypatch, output: bytes) -> None:
    _windows(monkeypatch)
    calls = []

    def run(*args, **kwargs):
        calls.append((args, kwargs))
        return _completed(0, output)

    monkeypatch.setattr(resources.subprocess, "run", run)

    with pytest.raises(resources.PaperRuntimeResourceError) as caught:
        resources.WindowsNtpClock()

    assert caught.value.code == "PAPER_TRUSTED_CLOCK_NOT_READY"
    assert len(calls) == 1


def test_source_reported_sample_failure_retries_instead_of_failing_the_parse(monkeypatch) -> None:
    """``w32tm`` answers an untakeable sample with exit 0 and an error code.

    Observed on this host as ``00:19:30, <localized>: 0x800705B4`` (ERROR_TIMEOUT)
    in place of the offset line.  Because the sample never completed, the probe
    must retry like any other transient failure; classifying it as a terminal
    parse failure made trusted-clock qualification fail ~30% of the time.
    """
    _windows(monkeypatch)
    incomplete = (
        b"\xd5\xfd\xd4\xda\xb8\xfa\xd7\xd9 time.windows.com [52.231.114.183:123]\xa1\xa3\n"
        b"00:19:30, \xb4\xed\xce\xf3: 0x800705B4\n"
    )
    outcomes = [
        _completed(0, incomplete),
        _completed(0, incomplete),
        _completed(0, b"00:19:31, +00.7614417s\n"),
    ]
    calls = []
    delays = []

    def run(*args, **kwargs):
        calls.append((args, kwargs))
        return outcomes.pop(0)

    monkeypatch.setattr(resources.subprocess, "run", run)
    monkeypatch.setattr(resources.time, "sleep", delays.append)

    clock = resources.WindowsNtpClock()

    assert len(calls) == 3
    assert delays == [0.5, 1.0]
    assert clock().origin == resources.WindowsNtpClock.PROVIDER_ID


def test_source_reported_sample_failure_stays_not_ready_after_every_attempt(monkeypatch) -> None:
    _windows(monkeypatch)
    incomplete = b"00:19:30, error: 0x800705B4\n"
    calls = []

    def run(*args, **kwargs):
        calls.append((args, kwargs))
        return _completed(0, incomplete)

    monkeypatch.setattr(resources.subprocess, "run", run)

    with pytest.raises(resources.PaperRuntimeResourceError) as caught:
        resources.WindowsNtpClock()

    assert caught.value.code == "PAPER_TRUSTED_CLOCK_NOT_READY"
    assert caught.value.clock_initialization_failure == "PROBE_TIMEOUT"
    assert len(calls) == 3


def test_unrecognized_error_code_stays_a_terminal_parse_failure(monkeypatch) -> None:
    """Only a sample-failure code is a retry; other garbage keeps the old path."""
    _windows(monkeypatch)
    calls = []

    def run(*args, **kwargs):
        calls.append((args, kwargs))
        return _completed(0, b"00:19:30, error: 0x80070005\n")

    monkeypatch.setattr(resources.subprocess, "run", run)

    with pytest.raises(resources.PaperRuntimeResourceError) as caught:
        resources.WindowsNtpClock()

    assert caught.value.clock_initialization_failure == "OFFSET_MISSING"
    assert len(calls) == 1


def _configuration() -> dict:
    return {
        "model_provider_id": "openai-compatible",
        "symbols": (),
        "enable_research_team": False,
    }


def test_resource_build_retries_clock_but_defers_model_probe_until_start(
    monkeypatch, tmp_path, isolated_profile_lease_factory,
) -> None:
    _windows(monkeypatch)
    outcomes = [
        subprocess.TimeoutExpired("w32tm", 5),
        OSError("temporary process failure"),
        _completed(0, b"14:40:00, -0.050s\n"),
    ]
    ntp_calls = []
    model_probes = []
    client = object()

    def run(*args, **kwargs):
        ntp_calls.append((args, kwargs))
        outcome = outcomes.pop(0)
        if isinstance(outcome, BaseException):
            raise outcome
        return outcome

    monkeypatch.setattr(resources.subprocess, "run", run)
    monkeypatch.setattr(resources, "_configured_model_client", lambda profile, configuration, *, profile_lease=None: (client, None))
    monkeypatch.setattr(resources, "_verify_model_inference", lambda candidate, provider: model_probes.append((candidate, provider)))

    built = resources.build_product_runtime_resources(
        tmp_path, _configuration(),
        profile_lease=isolated_profile_lease_factory(tmp_path),
    )

    assert len(ntp_calls) == 3
    assert model_probes == []
    assert built.model_ready is False
    assert built.trusted_clock_ready is True
    assert built.readiness_capability.clock_evidence == resources.WindowsNtpClock.PROVIDER_ID
    built.ensure_model_ready()
    assert model_probes == [(client, "openai-compatible")]
    assert built.model_ready is True


@pytest.mark.parametrize(
    "binding_id,server",
    [
        ("PAPER-DEFAULT-CLOCK", "ntp.aliyun.com"),
        ("PAPER-CLOCK-WINDOWS-NTP-CLOUDFLARE-V1", "time.cloudflare.com"),
    ],
)
def test_resource_build_keeps_local_clock_untrusted_after_three_failures(
    monkeypatch, tmp_path, binding_id, server, isolated_profile_lease_factory,
) -> None:
    _windows(monkeypatch)
    ntp_calls = []
    model_probes = []
    client = object()

    def reject(*args, **kwargs):
        ntp_calls.append((args, kwargs))
        return _completed(1, b"temporary rejection")

    monkeypatch.setattr(resources.subprocess, "run", reject)
    monkeypatch.setattr(resources, "_configured_model_client", lambda profile, configuration, *, profile_lease=None: (client, None))
    monkeypatch.setattr(resources, "_verify_model_inference", lambda candidate, provider: model_probes.append((candidate, provider)))

    built = resources.build_product_runtime_resources(
        tmp_path, {**_configuration(), "clock_binding_id": binding_id},
        profile_lease=isolated_profile_lease_factory(tmp_path),
    )
    reading = built.ledger_clock()

    assert len(ntp_calls) == 3
    assert model_probes == []
    assert built.model_ready is False
    assert built.trusted_clock_ready is False
    assert built.readiness_capability.trusted_clock_ready is False
    assert built.readiness_capability.clock_evidence == "LOCAL_MONOTONIC_ENVELOPE"
    assert isinstance(built.ledger_clock, resources.LocalBoundedClock)
    assert reading.origin == "LOCAL_MONOTONIC_ENVELOPE"
    assert all(call[0][0][2] == f"/computer:{server}" for call in ntp_calls)
    built.ensure_model_ready()
    assert model_probes == [(client, "openai-compatible")]
    assert built.model_ready is True

# ---------------------------------------------------------------------------
# WP-0929-CLOCK-DIAGNOSTIC: closed initialization-failure classification.
# Labels come only from real control-flow branches; subprocess/time/platform
# boundaries are faked, never the network.  No new NTP or internet traffic.
# ---------------------------------------------------------------------------


def _probe_windows(monkeypatch) -> None:
    """Windows platform with silent sleeps, but the real clock constructor."""
    monkeypatch.setattr(resources.os, "name", "nt")
    monkeypatch.setattr(resources.time, "sleep", lambda _seconds: None)


def test_platform_unsupported_branch_carries_the_platform_label(monkeypatch) -> None:
    calls = []
    monkeypatch.setattr(resources.os, "name", "posix")
    monkeypatch.setattr(
        resources.subprocess, "run", lambda *args, **kwargs: calls.append(args)
    )

    with pytest.raises(resources.PaperRuntimeResourceError) as caught:
        resources.WindowsNtpClock()

    assert caught.value.code == "PAPER_TRUSTED_CLOCK_NOT_READY"
    assert caught.value.clock_initialization_failure == "PLATFORM_UNSUPPORTED"
    assert calls == []


@pytest.mark.parametrize(
    "run_outcome,expected_label",
    [
        (FileNotFoundError(2, "w32tm not found"), "PROBE_EXECUTABLE_NOT_FOUND"),
        (subprocess.TimeoutExpired("w32tm", 5), "PROBE_TIMEOUT"),
        (OSError("access denied"), "PROBE_OS_ERROR"),
        (_completed(1, b"rejected"), "PROBE_NONZERO_EXIT"),
        (_completed(0, b"no offset here\n"), "OFFSET_MISSING"),
        (_completed(0, b"14:40:00, +300.001s\n"), "OFFSET_OUT_OF_BOUNDS"),
    ],
)
def test_each_terminal_probe_branch_maps_to_its_closed_label(
    monkeypatch, run_outcome, expected_label,
) -> None:
    _probe_windows(monkeypatch)
    calls = []

    def run(*args, **kwargs):
        calls.append((args, kwargs))
        if isinstance(run_outcome, BaseException):
            raise run_outcome
        return run_outcome

    monkeypatch.setattr(resources.subprocess, "run", run)

    with pytest.raises(resources.PaperRuntimeResourceError) as caught:
        resources.WindowsNtpClock()

    assert caught.value.code == "PAPER_TRUSTED_CLOCK_NOT_READY"
    assert caught.value.clock_initialization_failure == expected_label
    # Probes (and only probes) retry; parser branches never retry.
    if expected_label in {"OFFSET_MISSING", "OFFSET_OUT_OF_BOUNDS"}:
        assert len(calls) == 1
    else:
        assert len(calls) == 3


def test_initial_pairing_failure_carries_the_sample_window_label(monkeypatch) -> None:
    monotonic = [10.0]
    base = datetime(2026, 9, 24, 8, 0, 0, tzinfo=timezone.utc)
    original_datetime = resources.datetime

    class DelayedDateTime(original_datetime):
        @classmethod
        def now(cls, tz=None):
            monotonic[0] += 4.0
            return base + timedelta(seconds=monotonic[0])

    monkeypatch.setattr(resources.os, "name", "nt")
    monkeypatch.setattr(
        resources,
        "time",
        SimpleNamespace(monotonic=lambda: monotonic[0], sleep=lambda _seconds: None),
    )
    monkeypatch.setattr(resources, "datetime", DelayedDateTime)
    monkeypatch.setattr(
        resources.subprocess,
        "run",
        lambda *args, **kwargs: _completed(0, b"14:40:00, +0.125s\n"),
    )

    with pytest.raises(resources.PaperRuntimeResourceError) as caught:
        resources.WindowsNtpClock()

    assert caught.value.code == "PAPER_TRUSTED_CLOCK_SAMPLE_WINDOW_TOO_WIDE"
    assert caught.value.clock_initialization_failure == "SAMPLE_WINDOW_TOO_WIDE"


def test_terminal_failure_label_names_the_last_attempt_not_earlier_ones(
    monkeypatch,
) -> None:
    """Earlier failure kinds are forgotten once a later attempt fails too."""
    _probe_windows(monkeypatch)
    outcomes = [
        FileNotFoundError(2, "w32tm not found"),
        subprocess.TimeoutExpired("w32tm", 5),
        _completed(1, b"rejected"),
    ]

    def run(*args, **kwargs):
        outcome = outcomes.pop(0)
        if isinstance(outcome, BaseException):
            raise outcome
        return outcome

    monkeypatch.setattr(resources.subprocess, "run", run)

    with pytest.raises(resources.PaperRuntimeResourceError) as caught:
        resources.WindowsNtpClock()

    assert caught.value.clock_initialization_failure == "PROBE_NONZERO_EXIT"


def test_success_after_earlier_failures_leaves_no_initialization_failure(
    monkeypatch,
) -> None:
    _probe_windows(monkeypatch)
    outcomes = [
        subprocess.TimeoutExpired("w32tm", 5),
        _completed(1, b"rejected"),
        _completed(0, b"14:40:00, +0.125s\n"),
    ]

    def run(*args, **kwargs):
        outcome = outcomes.pop(0)
        if isinstance(outcome, BaseException):
            raise outcome
        return outcome

    monkeypatch.setattr(resources.subprocess, "run", run)

    clock = resources.WindowsNtpClock()

    assert clock._last_error is None
    assert clock.commit_reading().origin == clock.PROVIDER_ID


def test_lease_refresh_failure_stays_an_initialization_free_stale_event(
    monkeypatch,
) -> None:
    """A mid-lease refresh failure is not an initialization outcome."""
    clock, monotonic, calls = _leased_clock(
        monkeypatch,
        [
            _completed(0, b"14:40:00, +0.125s\n"),
            _completed(1, b"refresh rejected"),
        ],
    )
    # The first reading consumes only the startup sample.
    reading = clock()
    assert len(calls) == 1

    # Once the lease expires the refresh attempts a fresh sample; a failed
    # refresh is a STALE event and never an initialization classification.
    monotonic[0] += clock._MAX_SAMPLE_AGE_SECONDS
    with pytest.raises(resources.PaperRuntimeResourceError) as caught:
        clock()

    assert caught.value.code == "PAPER_TRUSTED_CLOCK_STALE"
    assert caught.value.clock_initialization_failure is None
    assert len(calls) == 2


def test_factory_fallback_keeps_validated_label_and_local_clock_math(
    monkeypatch, tmp_path, isolated_profile_lease_factory,
) -> None:
    _probe_windows(monkeypatch)
    monkeypatch.setattr(
        resources,
        "_configured_model_client",
        lambda profile, configuration, *, profile_lease=None: (object(), None),
    )
    monkeypatch.setattr(resources, "_verify_model_inference", lambda *args: None)
    monkeypatch.setattr(
        resources.subprocess,
        "run",
        lambda *args, **kwargs: (_ for _ in ()).throw(
            subprocess.TimeoutExpired("w32tm", 5)
        ),
    )

    built = resources.build_product_runtime_resources(
        tmp_path, _configuration(),
        profile_lease=isolated_profile_lease_factory(tmp_path),
    )

    assert built.trusted_clock_ready is False
    assert built.readiness_capability.trusted_clock_ready is False
    local_clock = built.ledger_clock
    assert type(local_clock) is resources.LocalBoundedClock
    assert local_clock.clock_initialization_failure == "PROBE_TIMEOUT"
    # The local anchor, reading and research math are unchanged.
    reading = local_clock()
    assert reading.origin == "LOCAL_MONOTONIC_ENVELOPE"
    assert (reading.upper - reading.lower).total_seconds() == 1
    assert local_clock.research() == reading.lower


def test_factory_fallback_clears_stale_label_when_probe_later_succeeds(
    monkeypatch, tmp_path, isolated_profile_lease_factory,
) -> None:
    """A fresh build whose probe succeeds reports no stale label."""
    _probe_windows(monkeypatch)
    monkeypatch.setattr(
        resources,
        "_configured_model_client",
        lambda profile, configuration, *, profile_lease=None: (object(), None),
    )
    monkeypatch.setattr(resources, "_verify_model_inference", lambda *args: None)
    monkeypatch.setattr(
        resources.subprocess,
        "run",
        lambda *args, **kwargs: _completed(0, b"14:40:00, +0.125s\n"),
    )

    built = resources.build_product_runtime_resources(
        tmp_path, _configuration(),
        profile_lease=isolated_profile_lease_factory(tmp_path),
    )

    assert built.trusted_clock_ready is True
    assert isinstance(built.ledger_clock, resources.WindowsNtpClock)


def test_positional_construction_stays_valid_and_invalid_labels_degrade_to_unknown():
    error = resources.PaperRuntimeResourceError("SOME_CODE", "message")
    assert error.code == "SOME_CODE"
    assert error.clock_initialization_failure is None
    # Any non-member or non-string object degrades to UNKNOWN, and the
    # validator never stringifies arbitrary diagnostic objects.
    sentinel_object = type("Sentinel", (), {"__repr__": lambda self: "SECRET-REPR"})()
    for candidate in (
        "probe_timeout",
        "",
        42,
        sentinel_object,
        {"initialization_failure": "PROBE_TIMEOUT"},
    ):
        assert resources.validate_clock_initialization_failure(candidate) == "UNKNOWN"


def test_label_metadata_is_read_only_and_not_persisted(monkeypatch) -> None:
    local = resources.LocalBoundedClock()
    assert local.clock_initialization_failure is None
    with pytest.raises(AttributeError):
        local.clock_initialization_failure = "PROBE_TIMEOUT"

def test_real_public_status_payload_from_controlled_factory_fallback(
    monkeypatch, tmp_path, isolated_profile_lease_factory,
) -> None:
    """Redacted real payload: the only public surface this change adds."""
    _probe_windows(monkeypatch)
    monkeypatch.setattr(
        resources,
        "_configured_model_client",
        lambda profile, configuration, *, profile_lease=None: (object(), None),
    )
    monkeypatch.setattr(resources, "_verify_model_inference", lambda *args: None)
    monkeypatch.setattr(
        resources.subprocess,
        "run",
        lambda *args, **kwargs: (_ for _ in ()).throw(
            subprocess.TimeoutExpired("w32tm", 5)
        ),
    )
    built = resources.build_product_runtime_resources(
        tmp_path, _configuration(),
        profile_lease=isolated_profile_lease_factory(tmp_path),
    )

    public_label = built.ledger_clock.clock_initialization_failure

    # The public payload is exactly the closed-set label: no command, path,
    # URL, stdout/stderr text or exception wording.
    assert public_label == "PROBE_TIMEOUT"
    assert " " not in public_label and "/" not in public_label
    assert "w32tm" not in public_label and "stripchart" not in public_label
    assert "expired" not in public_label.lower()
