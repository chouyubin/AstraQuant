"""Read-only CFG7 binding and retirement for the original replay owner."""
from __future__ import annotations

import pytest

from aq_next.paper_replay_qualification import ReplayQualificationReport
from aq_next.persistence.ledger import canonical
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.paper_runtime_resources import PaperRuntimeResourceError
from test_daily_preset_owner import daily_preset_host


def _tree_signature(root):
    return tuple(sorted(
        (
            path.relative_to(root).as_posix(),
            path.is_dir(),
            path.stat().st_size,
            path.stat().st_mtime_ns,
        )
        for path in root.rglob("*")
    ))


def test_config7_historical_replay_inspection_stays_not_ready_without_side_effects(
    daily_preset_host, monkeypatch,
):
    host = daily_preset_host
    runtime = host.application._runtime
    market = host.resources.snapshot_resolver.__self__
    before_ledger = canonical(runtime._ledger.snapshot())
    before_profile = _tree_signature(host.profile)
    before_source_state = (
        market._qualification_source_rights_generation,
        len(market._qualification_source_rights_issued),
        len(market._qualification_source_rights_revoked),
        market.last_snapshot_provider_call_count,
    )

    report = host.resources.inspect_historical_replay_qualification(
        application=host.application,
        profile_lease=host.lease,
        execution_policy=host.application.spec.policy,
    )

    assert type(report) is ReplayQualificationReport
    assert report.state == "NOT_READY"
    assert report.reason_codes == ("PAPER_REPLAY_WALL_CLOCK_NOT_READY",)
    assert canonical(runtime._ledger.snapshot()) == before_ledger
    assert _tree_signature(host.profile) == before_profile
    assert (
        market._qualification_source_rights_generation,
        len(market._qualification_source_rights_issued),
        len(market._qualification_source_rights_revoked),
        market.last_snapshot_provider_call_count,
    ) == before_source_state

    def reject_cfg6_phase_scope(**_kwargs):
        raise AssertionError("CONFIG/7 historical replay must use its daily root scope")

    monkeypatch.setattr(
        host.resources, "phase_selection_resources_scope_digest",
        reject_cfg6_phase_scope,
    )
    with pytest.raises(PaperRuntimeResourceError) as missing_clock:
        host.resources.historical_replay_resources_scope_digest(
            application=host.application,
            profile_lease=host.lease,
            execution_policy=host.application.spec.policy,
        )
    assert missing_clock.value.code == "PAPER_REPLAY_WALL_CLOCK_NOT_READY"
    assert canonical(runtime._ledger.snapshot()) == before_ledger
    assert _tree_signature(host.profile) == before_profile
    assert (
        market._qualification_source_rights_generation,
        len(market._qualification_source_rights_issued),
        len(market._qualification_source_rights_revoked),
        market.last_snapshot_provider_call_count,
    ) == before_source_state


def test_historical_replay_inspection_rejects_foreign_lease_and_closed_owner(
    daily_preset_host, tmp_path,
):
    host = daily_preset_host
    foreign_root = tmp_path / "foreign-profile"
    foreign_root.mkdir()
    foreign_lease = ProfileLease.acquire(foreign_root)
    try:
        foreign = host.resources.inspect_historical_replay_qualification(
            application=host.application,
            profile_lease=foreign_lease,
            execution_policy=host.application.spec.policy,
        )
        assert foreign.state == "NOT_READY"
        assert foreign.reason_codes == ("PAPER_REPLAY_LEASE_BINDING_INVALID",)
    finally:
        foreign_lease.close()

    host.resources.close()
    retired = host.resources.inspect_historical_replay_qualification(
        application=host.application,
        profile_lease=host.lease,
        execution_policy=host.application.spec.policy,
    )
    assert type(retired) is ReplayQualificationReport
    assert retired.state == "NOT_READY"
    assert retired.reason_codes == ("PAPER_REPLAY_OWNER_RETIRED",)
