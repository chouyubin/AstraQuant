from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import importlib.util
import json
from pathlib import Path

import pytest

from aq_next.persistence.profile_lease import ProfileLease


_SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "run_paper_real_uat.py"
_SPEC = importlib.util.spec_from_file_location("d6_real_uat_driver", _SCRIPT)
assert _SPEC is not None and _SPEC.loader is not None
driver = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(driver)


class _Resolver:
    def __init__(self) -> None:
        self._clock = None
        self.order_calls = 0
        self.partial_calls = []

    def snapshot(self, _task):
        return None

    def resolve_order(self, order):
        self.order_calls += 1
        return order

    def resolve_partial_order(self, ledger_snapshot, order_id):
        self.partial_calls.append((ledger_snapshot, order_id))
        return {"snapshot": ledger_snapshot, "order_id": order_id}


@dataclass
class _Resources:
    model_ready: bool
    data_ready: bool
    trusted_clock_ready: bool
    paper_fill_ready: bool
    event_resolver: object | None
    snapshot_resolver: object
    research_team_runner_factory: object | None
    research_team_readiness: str
    account_id: str
    configuration_digest: str
    ledger_clock: object = None
    research_clock: object = None
    qualification_owner_calls: int = 0
    binding_calls: int = 0
    close_calls: int = 0

    def close(self):
        self.close_calls += 1

    def _issued_runtime_qualification_owner(self):
        self.qualification_owner_calls += 1
        return object()

    def runtime_qualification_binding(self):
        self.binding_calls += 1
        return {
            "schema": "AQN-PAPER-ACCOUNT-CONFIG/6",
            "account_id": self.account_id,
            "configuration_digest": self.configuration_digest,
        }


class _TeamFactory:
    pass


def _resources_for(resolver: _Resolver) -> _Resources:
    return _Resources(
        False,
        False,
        True,
        False,
        None,
        resolver.snapshot,
        _TeamFactory(),
        "PAPER_TEAM_CAPACITY_NOT_QUALIFIED",
        "d6-account-1",
        "config-digest-1",
    )


def _install_fake_builder(
    monkeypatch: pytest.MonkeyPatch,
    resources: _Resources,
    *,
    captured: dict[str, object] | None = None,
) -> None:
    team_factory_module = __import__("aq_next.research.team_factory", fromlist=["PaperTeamRunnerFactory"])
    monkeypatch.setattr(team_factory_module, "PaperTeamRunnerFactory", _TeamFactory)

    def fake_build(profile, configuration, **kwargs):
        if captured is not None:
            captured["profile"] = profile
            captured["configuration"] = configuration
            captured.update(kwargs)
        clock = kwargs["clock_override"]
        resources.ledger_clock = clock
        resources.research_clock = clock.research
        resources.snapshot_resolver.__self__._clock = clock
        return resources

    monkeypatch.setattr(driver, "build_product_runtime_resources", fake_build)


def test_resource_factory_binds_leases_and_preserves_static_config6_owner_state(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    account_profile = tmp_path / "d6-account"
    model_profile = tmp_path / "protected-model-owner"
    account_profile.mkdir()
    model_profile.mkdir()
    clock = driver.ControlledPaperClock(
        datetime(2026, 9, 28, 14, 50, tzinfo=timezone(timedelta(hours=8))),
        datetime(2026, 9, 28, 14, 59, tzinfo=timezone(timedelta(hours=8))),
    )
    resolver = _Resolver()
    resources = _resources_for(resolver)
    captured: dict[str, object] = {}
    _install_fake_builder(monkeypatch, resources, captured=captured)
    with ProfileLease.acquire(account_profile) as account_lease:
        with ProfileLease.acquire(model_profile) as model_lease:
            factory = driver.resource_factory_for(
                clock,
                profile_lease=account_lease,
                model_source_profile=model_profile,
                model_source_lease=model_lease,
            )
            configuration = {
                "schema": "AQN-PAPER-ACCOUNT-CONFIG/6",
                "account_id": resources.account_id,
                "digest": resources.configuration_digest,
                "model_provider_id": "provider",
            }
            built = factory(
                account_profile,
                configuration,
                profile_lease=account_lease,
            )

            assert captured["profile"] == account_profile
            assert captured["configuration"] == configuration
            assert captured["profile_lease"] is account_lease
            assert captured["model_source_profile"] == model_profile
            assert captured["model_source_lease"] is model_lease
            assert captured["clock_override"] is clock
            assert captured["trusted_clock_ready_override"] is True
            assert "api_key" not in captured
            assert built is resources
            assert built.event_resolver is None
            assert built.model_ready is False
            assert built.data_ready is False
            assert built.paper_fill_ready is False
            assert built.research_team_readiness == "PAPER_TEAM_CAPACITY_NOT_QUALIFIED"
            assert built.ledger_clock is clock
            assert built.research_clock == clock.research
            assert resolver._clock is clock
            assert built.qualification_owner_calls == 1
            assert built.binding_calls == 1
            market = built.snapshot_resolver.__self__
            order = {"order_id": "ordinary-1"}
            assert market.resolve_order(order) is order
            assert resolver.order_calls == 1
            assert clock.current == clock._fill_at

            with pytest.raises(driver.DriverOwnerError, match="D6_PROFILE_LEASE_MISMATCH"):
                factory(account_profile, {}, profile_lease=object())


def test_partial_fill_resolver_advances_controlled_clock_and_preserves_owner_call(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    account_profile = tmp_path / "d6-account"
    model_profile = tmp_path / "protected-model-owner"
    account_profile.mkdir()
    model_profile.mkdir()
    research_at = datetime(2026, 9, 28, 14, 50, tzinfo=timezone(timedelta(hours=8)))
    fill_at = datetime(2026, 9, 28, 14, 59, tzinfo=timezone(timedelta(hours=8)))
    clock = driver.ControlledPaperClock(research_at, fill_at)
    resolver = _Resolver()
    resources = _resources_for(resolver)
    _install_fake_builder(monkeypatch, resources)
    with ProfileLease.acquire(account_profile) as account_lease:
        with ProfileLease.acquire(model_profile) as model_lease:
            factory = driver.resource_factory_for(
                clock,
                profile_lease=account_lease,
                model_source_profile=model_profile,
                model_source_lease=model_lease,
            )
            built = factory(
                account_profile,
                {
                    "schema": "AQN-PAPER-ACCOUNT-CONFIG/6",
                    "account_id": resources.account_id,
                    "digest": resources.configuration_digest,
                },
                profile_lease=account_lease,
            )

            snapshot = object()
            market = built.snapshot_resolver.__self__
            result = market.resolve_partial_order(snapshot, "order-1")
            assert result == {"snapshot": snapshot, "order_id": "order-1"}
            assert resolver.partial_calls == [(snapshot, "order-1")]
            assert clock.current == fill_at

            # Worker retries may invoke the owner resolver again, while the
            # controlled replay clock must advance only once for this session.
            market.resolve_partial_order(snapshot, "order-1")
            assert resolver.partial_calls == [(snapshot, "order-1"), (snapshot, "order-1")]
            assert clock.current == fill_at


def test_driver_boundary_receipt_omits_provider_exception_text() -> None:
    sentinel = "SENSITIVE_PROVIDER_RESPONSE_SENTINEL"
    metadata = driver._safe_error_metadata(RuntimeError(f"provider response: {sentinel}"))

    assert metadata["type"] == "RuntimeError"
    assert sentinel not in json.dumps(metadata)


def test_d6_arguments_require_explicit_historical_and_protected_owner_inputs() -> None:
    values = [
        "--profile", r"D:\Jay\Project\AstraQuant-Next\work\d6-real-history-paper-c71\integration\account",
        "--out", r"D:\Jay\Project\AstraQuant-Next\work\d6-real-history-paper-c71\integration\run.json",
        "--symbols", "600519.SH",
        "--run-date", "2026-09-28",
        "--calendar-id", "captured-calendar@1",
        "--data-binding-id", "captured-history@1",
        "--trading-days", "2026-09-28", "2026-09-29",
        "--model-provider-id", "configured-provider",
        "--model-name", "configured-model",
        "--model-source-profile", r"D:\Jay\Project\AstraQuant-Next\work\model-owner",
        "--advance-trading-days",
    ]
    args = driver.parse_args(values)
    assert args.run_date == "2026-09-28"
    assert args.trading_days == ["2026-09-28", "2026-09-29"]
    assert args.data_binding_id == "captured-history@1"
    assert args.model_source_profile == Path(r"D:\Jay\Project\AstraQuant-Next\work\model-owner")

    missing_reference = [value for value in values if value not in {
        "--model-source-profile", r"D:\Jay\Project\AstraQuant-Next\work\model-owner",
    }]
    with pytest.raises(SystemExit):
        driver.parse_args(missing_reference)
