"""CONTROLLED future-age data/planner/archive seam; grants no Source rights."""
from datetime import datetime

import pytest
import _lease_support

from aq_next.daily_scope_archive import archive_daily_scope_proposal, read_daily_scope_proposal
from aq_next.daily_scope_versions import DailyScopeVersionError, plan_daily_universe_version
from aq_next.data.snapshots import SnapshotStore
from test_daily_future_listing_age import (
    ACTUAL_OBSERVED_AT, REFERENCE_DAY, _assemble, _boundary_source,
    _isolated_test_lease, _provider,
)


def test_actual_observation_and_distinct_future_age_digest_survive_original_archive(tmp_path):
    original = _provider(tmp_path)
    future = _provider(tmp_path, listing_age_reference_day=REFERENCE_DAY)
    current_directory = _assemble(original, _boundary_source())
    directory = _assemble(future, _boundary_source())
    current_symbols = tuple(row.symbol for row in current_directory.rows)
    args = {
        "base_id": "CONTROLLED-RANGE", "current_id": "CONTROLLED-RANGE",
        "current_symbols": current_symbols,
        "known_at": datetime.fromisoformat("2026-11-05T03:01:00+00:00"),
        "eligibility_day": REFERENCE_DAY.isoformat(), "minimum_listing_calendar_months": 12,
    }
    proposal = plan_daily_universe_version(directory, **args)
    assert proposal is not None
    assert "600002.SH" in proposal.items and "600002.SH" not in current_symbols
    assert "600003.SH" not in proposal.items
    assert proposal.source_observed_at == directory.observed_at == ACTUAL_OBSERVED_AT
    assert proposal.effective_from == "2026-11-06"
    assert proposal.source_digest == directory.digest != current_directory.digest
    store = SnapshotStore(tmp_path / "imports" / "market_snapshots", profile_lease=_lease_support.at(tmp_path))
    reference = archive_daily_scope_proposal(
        store, proposal, account_id="controlled-future-scope", configuration_digest="a" * 64,
    )
    cold = read_daily_scope_proposal(
        store, reference, expected_account_id="controlled-future-scope", expected_configuration_digest="a" * 64,
    )
    assert cold.record() == proposal.record()
    assert cold.record()["source_authority"] is False and cold.record()["activation_authority"] is False
    with pytest.raises(DailyScopeVersionError, match="DIRECTORY_DIGEST_INVALID"):
        plan_daily_universe_version(directory, **{**args, "eligibility_day": "2026-11-07"})
