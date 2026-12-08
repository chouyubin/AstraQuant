from decimal import Decimal
import json

import pytest

from aq_next.contracts import Mode, RiskStatus, PreTradeStatus
from aq_next.execution.broker import LockedBrokerAdapter
from aq_next.persistence.repository import JsonRepository
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.service import AstraQuantNextService


@pytest.fixture
def profile_lease(tmp_path):
    with ProfileLease.acquire(tmp_path / "profile") as lease:
        yield lease


def test_paper_vertical_slice_and_reopen(tmp_path, profile_lease):
    service = AstraQuantNextService(tmp_path / "profile", profile_lease=profile_lease)
    record = service.run("600519.SH", Mode.PAPER)
    assert record["research_decision"].instrument_id == "CN.SH.600519"
    assert record["research_decision"].dataset_revision_id.startswith("DSR-")
    assert record["risk"].status is RiskStatus.PASS
    assert record["pretrade"].status is PreTradeStatus.PASS
    assert record["order"].quantity == 100
    assert record["fill"] is not None
    assert record["ledger"].positions[0].quantity == 100
    assert record["ledger"].cash < Decimal("1000000.00")
    reopened = JsonRepository(tmp_path / "profile", profile_lease=profile_lease).latest()
    assert reopened is not None
    assert reopened["fill"]["fill_id"] == record["fill"].fill_id


def test_shadow_does_not_mutate_paper(tmp_path, profile_lease):
    service = AstraQuantNextService(tmp_path / "profile", profile_lease=profile_lease)
    paper = service.run("600519.SH", Mode.PAPER)
    shadow = service.run("600519.SH", Mode.SHADOW)
    assert shadow["shadow_outcome"].no_submit_lock is True
    assert shadow["order"] is None
    assert shadow["fill"] is None
    assert paper["fill"].fill_id != shadow["shadow_outcome"].shadow_outcome_id


def test_broker_is_permanently_locked():
    adapter = LockedBrokerAdapter()
    assert adapter.submit({"side": "BUY"}) == {"status": "BROKER_LOCKED", "external_call_count": 0}
    assert adapter.cancel("x") == {"status": "BROKER_LOCKED", "external_call_count": 0}
    assert adapter.profile.broker_enabled is False
    assert adapter.profile.real_submit_authorized is False
