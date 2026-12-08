from __future__ import annotations

import json

import pytest

from aq_next.daily_scope_archive import (
    ARCHIVE_SCHEMA_ID,
    DailyScopeArchiveError,
    archive_daily_scope_proposal,
    read_daily_scope_proposal,
)
from aq_next.daily_scope_versions import DailyScopeVersionProposal
from aq_next.data.snapshots import SnapshotStore
from aq_next.persistence.profile_lease import ProfileLease


ACCOUNT_ID = "acct-001"
CONFIGURATION_DIGEST = "c" * 64


def _proposal() -> DailyScopeVersionProposal:
    return DailyScopeVersionProposal(
        kind="CALENDAR",
        base_id="calendar-base",
        current_id="calendar-current",
        version_id="dsv1-" + "a" * 64,
        items=("2026-01-01", "2026-01-02"),
        effective_from="2026-01-03",
        source_provider_id="provider-public",
        source_digest="b" * 64,
        source_observed_at="2026-01-01T00:00:00+08:00",
        minimum_listing_calendar_months=None,
    )


@pytest.fixture
def archive_env(tmp_path):
    profile_root = tmp_path / "profile"
    lease = ProfileLease.acquire(profile_root)
    store = SnapshotStore(
        profile_root / "imports" / "market_snapshots",
        profile_lease=lease,
    )
    try:
        yield store, lease
    finally:
        try:
            lease.close()
        except Exception:
            pass


def _canonical(value) -> bytes:
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")


def _envelope(base_proposal: DailyScopeVersionProposal, **overrides) -> dict:
    envelope = {
        "schema_id": ARCHIVE_SCHEMA_ID,
        "account_id": ACCOUNT_ID,
        "configuration_digest": CONFIGURATION_DIGEST,
        "proposal": base_proposal.record(),
        "activation_authority": False,
        "source_authority": False,
    }
    envelope.update(overrides)
    return envelope


def test_positive_roundtrip_and_dedup_preserve_facts(archive_env):
    store, _lease = archive_env
    proposal = _proposal()

    first = archive_daily_scope_proposal(
        store,
        proposal,
        account_id=ACCOUNT_ID,
        configuration_digest=CONFIGURATION_DIGEST,
    )
    second = archive_daily_scope_proposal(
        store,
        proposal,
        account_id=ACCOUNT_ID,
        configuration_digest=CONFIGURATION_DIGEST,
    )

    assert first == second
    assert first.startswith("snapshot-content:sha256:")

    restored = read_daily_scope_proposal(
        store,
        first,
        expected_account_id=ACCOUNT_ID,
        expected_configuration_digest=CONFIGURATION_DIGEST,
    )
    assert restored == proposal
    assert restored.record() == proposal.record()
    assert restored.record()["activation_authority"] is False
    assert restored.record()["source_authority"] is False
    assert restored.effective_from == proposal.effective_from
    assert restored.source_observed_at == proposal.source_observed_at


def test_reference_account_configuration_and_strict_json_refusals(archive_env):
    store, _lease = archive_env
    proposal = _proposal()
    reference = archive_daily_scope_proposal(
        store,
        proposal,
        account_id=ACCOUNT_ID,
        configuration_digest=CONFIGURATION_DIGEST,
    )

    with pytest.raises(DailyScopeArchiveError) as wrong_reference:
        read_daily_scope_proposal(
            store,
            "not-a-reference",
            expected_account_id=ACCOUNT_ID,
            expected_configuration_digest=CONFIGURATION_DIGEST,
        )
    assert wrong_reference.value.code == "DAILY_SCOPE_ARCHIVE_REFERENCE_INVALID"

    with pytest.raises(DailyScopeArchiveError) as wrong_account:
        read_daily_scope_proposal(
            store,
            reference,
            expected_account_id="acct-other",
            expected_configuration_digest=CONFIGURATION_DIGEST,
        )
    assert wrong_account.value.code == "DAILY_SCOPE_ARCHIVE_ACCOUNT_MISMATCH"

    with pytest.raises(DailyScopeArchiveError) as wrong_config:
        read_daily_scope_proposal(
            store,
            reference,
            expected_account_id=ACCOUNT_ID,
            expected_configuration_digest="d" * 64,
        )
    assert wrong_config.value.code == "DAILY_SCOPE_ARCHIVE_CONFIGURATION_MISMATCH"

    tampered_record = proposal.record()
    tampered_record["kind"] = "UNIVERSE"
    tampered_reference = store.store_disclosure_artifact(
        _canonical(_envelope(proposal, proposal=tampered_record))
    )
    with pytest.raises(DailyScopeArchiveError) as tampered:
        read_daily_scope_proposal(
            store,
            tampered_reference,
            expected_account_id=ACCOUNT_ID,
            expected_configuration_digest=CONFIGURATION_DIGEST,
        )
    assert tampered.value.code == "DAILY_SCOPE_ARCHIVE_RECORD_INVALID"

    valid_raw = _canonical(_envelope(proposal))
    duplicate_raw = valid_raw[:-1] + b',"account_id":"acct-other"}'
    duplicate_reference = store.store_disclosure_artifact(duplicate_raw)
    with pytest.raises(DailyScopeArchiveError) as duplicate:
        read_daily_scope_proposal(
            store,
            duplicate_reference,
            expected_account_id=ACCOUNT_ID,
            expected_configuration_digest=CONFIGURATION_DIGEST,
        )
    assert duplicate.value.code == "DAILY_SCOPE_ARCHIVE_ENVELOPE_INVALID"

    non_object_reference = store.store_disclosure_artifact(b"[]")
    with pytest.raises(DailyScopeArchiveError) as non_object:
        read_daily_scope_proposal(
            store,
            non_object_reference,
            expected_account_id=ACCOUNT_ID,
            expected_configuration_digest=CONFIGURATION_DIGEST,
        )
    assert non_object.value.code == "DAILY_SCOPE_ARCHIVE_ENVELOPE_INVALID"

    nan_reference = store.store_disclosure_artifact(b'{"schema_id":NaN}')
    with pytest.raises(DailyScopeArchiveError) as nan:
        read_daily_scope_proposal(
            store,
            nan_reference,
            expected_account_id=ACCOUNT_ID,
            expected_configuration_digest=CONFIGURATION_DIGEST,
        )
    assert nan.value.code == "DAILY_SCOPE_ARCHIVE_ENVELOPE_INVALID"

    extra_reference = store.store_disclosure_artifact(
        _canonical(_envelope(proposal, extra_key="unexpected"))
    )
    with pytest.raises(DailyScopeArchiveError) as extra:
        read_daily_scope_proposal(
            store,
            extra_reference,
            expected_account_id=ACCOUNT_ID,
            expected_configuration_digest=CONFIGURATION_DIGEST,
        )
    assert extra.value.code == "DAILY_SCOPE_ARCHIVE_ENVELOPE_INVALID"


def test_changed_original_artifact_body_and_deep_json_are_refused(archive_env):
    store, _lease = archive_env
    reference = archive_daily_scope_proposal(
        store, _proposal(), account_id=ACCOUNT_ID, configuration_digest=CONFIGURATION_DIGEST,
    )
    digest = reference.rsplit(":", 1)[1]
    path = store._disclosure_object_path("artifacts", digest, suffix="", create=False)
    raw = path.read_bytes()
    changed = raw.replace(b'"source_digest":"' + b"b" * 64, b'"source_digest":"' + b"d" * 64)
    assert changed != raw and len(changed) == len(raw)
    path.write_bytes(changed)  # CONTROLLED corruption of this test's own artifact.
    with pytest.raises(DailyScopeArchiveError, match="CONTENT_HASH_MISMATCH"):
        read_daily_scope_proposal(
            store, reference, expected_account_id=ACCOUNT_ID,
            expected_configuration_digest=CONFIGURATION_DIGEST,
        )
    nested = store.store_disclosure_artifact(b"[" * 1100 + b"0" + b"]" * 1100)
    with pytest.raises(DailyScopeArchiveError, match="ENVELOPE_INVALID"):
        read_daily_scope_proposal(
            store, nested, expected_account_id=ACCOUNT_ID,
            expected_configuration_digest=CONFIGURATION_DIGEST,
        )


def test_closed_unleased_and_foreign_store_refusals(archive_env):
    store, lease = archive_env
    proposal = _proposal()
    reference = archive_daily_scope_proposal(
        store,
        proposal,
        account_id=ACCOUNT_ID,
        configuration_digest=CONFIGURATION_DIGEST,
    )

    original_lease = store._profile_lease
    store._profile_lease = None
    with pytest.raises(DailyScopeArchiveError) as unleased:
        read_daily_scope_proposal(
            store,
            reference,
            expected_account_id=ACCOUNT_ID,
            expected_configuration_digest=CONFIGURATION_DIGEST,
        )
    assert unleased.value.code == "DAILY_SCOPE_ARCHIVE_STORE_INVALID"
    store._profile_lease = original_lease

    store._profile_lease = object()
    with pytest.raises(DailyScopeArchiveError) as foreign:
        archive_daily_scope_proposal(
            store,
            proposal,
            account_id=ACCOUNT_ID,
            configuration_digest=CONFIGURATION_DIGEST,
        )
    assert foreign.value.code == "DAILY_SCOPE_ARCHIVE_STORE_INVALID"
    store._profile_lease = original_lease

    lease.close()
    with pytest.raises(DailyScopeArchiveError) as closed:
        read_daily_scope_proposal(
            store,
            reference,
            expected_account_id=ACCOUNT_ID,
            expected_configuration_digest=CONFIGURATION_DIGEST,
        )
    assert closed.value.code == "DAILY_SCOPE_ARCHIVE_STORE_INVALID"

