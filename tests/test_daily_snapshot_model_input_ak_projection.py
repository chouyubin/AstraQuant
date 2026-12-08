"""Controlled AkShare projection work, not a model call or Paper order."""
from base64 import b64decode, b64encode
from collections import Counter
from contextlib import nullcontext
from copy import deepcopy
from datetime import timedelta
from hashlib import sha256
import json
from time import perf_counter
from types import SimpleNamespace

import pytest

from aq_next.data import paper_daily_financial_source, paper_daily_source_consumer
from aq_next.data import snapshot_source_evidence as evidence
from aq_next.data.snapshot_model_input import (
    LOCAL_MODEL_INPUT,
    SnapshotModelInputError,
)
from aq_next.data.snapshots import SnapshotStore
from aq_next.runtime import _ResearchRuntime
from test_paper_v2_two_symbol_daily import (
    INSTRUMENTS,
    TARGET,
    _root_snapshot,
    daily_case,
    original_boundary_fixture,
    personal_source,
    personal_task_case,
    personal_task_clock,
    pytestmark,
)


@pytest.fixture
def projection_case(daily_case, personal_task_clock):
    case = daily_case
    snapshot = _root_snapshot(case)
    # Leave all authenticated response captures to the left of the actual
    # field verifiers' clock intervals. No verifier/capability is simulated.
    personal_task_clock.advance_to(case.clock, case.clock().upper + timedelta(seconds=2))
    return case, snapshot


def _observe_query_work(monkeypatch, *snapshots):
    bodies = {
        b64decode(body)
        for snapshot in snapshots for body in json.loads(snapshot.source_evidence_json)["bodies"].values()
    }
    counts = Counter()
    projection_time = [0.0]
    original_project = evidence._project_ak_response

    def project(*args, **kwargs):
        started = perf_counter()
        counts["sdk_projections"] += 1
        try:
            return original_project(*args, **kwargs)
        finally:
            projection_time[0] += perf_counter() - started

    def hash_body(payload=b"", **kwargs):
        if payload in bodies:
            counts["body_hashes"] += 1
        return sha256(payload, **kwargs)

    def wrap(owner, name, label):
        original = getattr(owner, name)

        def observed(*args, **kwargs):
            counts[label] += 1
            return original(*args, **kwargs)
        monkeypatch.setattr(owner, name, observed)

    monkeypatch.setattr(evidence, "_project_ak_response", project)
    monkeypatch.setattr(evidence, "hashlib", SimpleNamespace(sha256=hash_body))
    wrap(SnapshotStore, "load_imported_snapshot", "cold_reads")
    wrap(paper_daily_source_consumer, "_current_rights", "market_rights_checks")
    wrap(paper_daily_financial_source, "_current_financial_rights", "financial_rights_checks")
    return counts, projection_time


def test_daily_multi_name_resolution_reuses_only_pure_rows_in_each_pass(
    projection_case, personal_task_clock, monkeypatch,
):
    case, snapshot = projection_case
    # As in a live profile, the immutable directory has an unrelated
    # revision. The original scan still validates it every single read.
    personal_task_clock.advance_to(case.clock, TARGET + "T15:35:10+08:00")
    other = _root_snapshot(case, target=TARGET)
    assert other.content_hash != snapshot.content_hash
    registry = case.resources.snapshot_model_input_registry
    selections = _ResearchRuntime._personal_model_input_selections(snapshot, INSTRUMENTS)
    query = dict(application=case.app, snapshot_id=snapshot.snapshot_id,
                 content_hash=snapshot.content_hash, knowledge_cutoff=snapshot.knowledge_cutoff,
                 snapshot_knowledge_cutoff=snapshot.knowledge_cutoff, selections=selections,
                 required_uses=(LOCAL_MODEL_INPUT,), max_records_per_field=1)
    ledger_before = case.app._runtime.read_ledger()
    wires_before = tuple(case.wire_calls)
    counts, projection_time = _observe_query_work(monkeypatch, snapshot, other)

    def measure(fn):
        counts.clear()
        projection_time[0] = 0.0
        started = perf_counter()
        value = fn()
        profile = counts.copy()
        print(f"daily input {dict(profile)}: total={perf_counter() - started:.3f}s, "
              f"pinned pandas={projection_time[0]:.3f}s")
        return value, profile

    # Disable only the new memo to measure the exact original authorities and
    # archived verification, then compare the complete returned payload.
    with monkeypatch.context() as cold:
        cold.setattr(evidence, "_local_ak_cold_projection_memo", lambda _epoch: nullcontext())
        baseline, original = measure(lambda: registry.resolve(**query))
    optimized, repeated = measure(lambda: registry.resolve(**query))
    assert baseline.status == optimized.status == "AVAILABLE", optimized.as_dict()["fields"]
    assert baseline.as_dict() == optimized.as_dict()
    assert baseline.capability is not None and optimized.capability is not None
    # Each cold load originally projects four bodies from each archived
    # revision and four from the selected document; only the first standalone
    # load stays outside the daily field-verification scope.
    assert original.pop("sdk_projections") == 19 * 3 * 4
    assert repeated.pop("sdk_projections") == (3 + 2) * 4
    assert repeated == original
    assert repeated["cold_reads"] == 19 and repeated["body_hashes"] > 19
    assert repeated["market_rights_checks"] > 19 and repeated["financial_rights_checks"] == 16

    _, dispatched = measure(lambda: optimized.capability.revalidate_for_dispatch(
        payload=optimized.as_dict(), required_uses=(LOCAL_MODEL_INPUT,),
    ))
    assert dispatched.pop("sdk_projections") == (3 + 2) * 4
    assert dispatched == original

    # Revocation must still invalidate the original dispatched payload. The
    # source evidence and conversions by themselves never supply that right.
    capability = next(
        entry[0] for entry in case.market._qualification_source_rights_issued.values()
        if entry[0].purpose == "MODEL_QUALIFICATION"
    )
    case.market.revoke_qualification_source_rights(capability)
    with pytest.raises(SnapshotModelInputError, match="^SNAPSHOT_MODEL_INPUT_EVIDENCE_CHANGED$"):
        optimized.capability.revalidate_for_dispatch(
            payload=optimized.as_dict(), required_uses=(LOCAL_MODEL_INPUT,),
        )
    assert getattr(evidence._AK_COLD_PROJECTION, "memo", None) is None
    assert tuple(case.wire_calls) == wires_before
    assert case.app._runtime.read_ledger() == ledger_before


def test_warm_scope_checks_changed_rows_bodies_limits_and_epoch(projection_case, monkeypatch):
    case, snapshot = projection_case
    archived = case.resources.snapshot_store.import_dir / f"{snapshot.content_hash}.json"
    document = json.loads(archived.read_bytes())
    counts, _ = _observe_query_work(monkeypatch, snapshot)
    epoch = [1]

    with evidence._local_ak_cold_projection_memo(lambda: epoch[0]):
        original = evidence.validate_snapshot_source_evidence(document)
        assert counts["sdk_projections"] == 4
        assert evidence.validate_snapshot_source_evidence(document) == original
        assert counts["sdk_projections"] == 4  # Same scope actually warmed.

        # An archive whose original captures would happen to be equal still
        # proves its own projection once; it must not consume another identity.
        different_document = deepcopy(document)
        different_document["snapshot_id"] = "CONTROLLED-INDEPENDENT-ARCHIVE"
        different_document["source_evidence"]["snapshot_id"] = different_document["snapshot_id"]
        foreign = evidence.validate_snapshot_source_evidence(different_document)
        assert foreign != original and counts["sdk_projections"] == 8
        assert evidence.validate_snapshot_source_evidence(document) == original
        assert evidence.validate_snapshot_source_evidence(different_document) == foreign
        assert counts["sdk_projections"] == 8

        changed_row = deepcopy(document)
        raw = changed_row["prices"]["raw"][0]
        raw["close"] = "999"
        saved = next(row for row in changed_row["source_evidence"]["rows"]
                     if row["price_basis"] == "RAW" and row["instrument_id"] == raw["instrument_id"])
        saved["normalized_row_sha256"] = evidence._hash(raw)
        with pytest.raises(evidence.SnapshotSourceEvidenceError, match="NORMALIZED_ROW_MISMATCH"):
            evidence.validate_snapshot_source_evidence(changed_row)
        assert counts["sdk_projections"] == 8

        changed_body = deepcopy(document)
        bodies = changed_body["source_evidence"]["bodies"]
        key = next(iter(bodies))
        bodies[key] = b64encode(b64decode(bodies[key]) + b" ").decode()
        with pytest.raises(evidence.SnapshotSourceEvidenceError, match="BODY_HASH_MISMATCH"):
            evidence.validate_snapshot_source_evidence(changed_body)

        with monkeypatch.context() as small_budget:
            small_budget.setattr(evidence, "MAX_TOTAL_BODY_BYTES", 1)
            with pytest.raises(evidence.SnapshotSourceEvidenceError, match="RESPONSE_LIMIT"):
                evidence.validate_snapshot_source_evidence(document)

        # A changed live generation permanently prevents reuse in this pass,
        # even if the identity later appears to equal the original.
        epoch[0] = 2
        assert evidence.validate_snapshot_source_evidence(document) == original
        assert counts["sdk_projections"] == 12
        epoch[0] = 1
        assert evidence.validate_snapshot_source_evidence(document) == original
        assert counts["sdk_projections"] == 16

    assert evidence.validate_snapshot_source_evidence(document) == original
    assert counts["sdk_projections"] == 20  # Nothing survives exit.
