import pytest

from test_ifind_minute_observation_storage import observation
from aq_next.data.minute_replay_imports import MinuteReplayImportStore, MinuteReplayImportError
from aq_next.data.configured_history import configured_history_fetch, ConfiguredHistoryError


PAYLOAD = {"provider_id": "IFIND", "interval": "1m", "operation": "list"}


def test_partial_cold_catalog_keeps_verified_records_and_separates_unavailable_without_writing(tmp_path, isolated_profile_lease_factory):
    lease = isolated_profile_lease_factory(tmp_path)
    store = MinuteReplayImportStore(tmp_path, profile_lease=lease)
    source, raw, rows = observation()
    healthy = store.store_ifind_price_observation(source, raw, rows)
    source = dict(source, fetched_at="2026-10-30T09:00:00Z")
    rows = [{**row, "fetched_at": source["fetched_at"]} for row in rows]
    damaged = store.store_ifind_price_observation(source, raw, rows)
    damaged_file = store.root / damaged["dataset_id"] / "source-response.json"
    damaged_file.write_bytes(b"{broken-controlled-response")
    unknown = store.root / ("mrd_" + "0" * 32)
    unknown.mkdir()
    (unknown / "dataset.json").write_bytes(b"{}")
    before = {str(p.relative_to(store.root)): p.read_bytes() for p in store.root.rglob("*") if p.is_file()}
    result = configured_history_fetch(PAYLOAD, profile_root=tmp_path, profile_lease=lease)
    assert result["observations"] == [healthy]
    assert result["unavailable_count"] == 2 and result["unavailable_truncated"] is False
    gaps = {item["dataset_id"]: item for item in result["unavailable"]}
    assert gaps[damaged["dataset_id"]]["evidence_class"] == "IFIND_MINUTE_PRICE_ONLY"
    assert gaps[unknown.name]["evidence_class"] == "UNKNOWN"
    assert all(item["code"] == "MINUTE_REPLAY_DATASET_INTEGRITY_INVALID" for item in gaps.values())
    assert store.read_price_observation(healthy["dataset_id"])["price_observation"] == healthy
    with pytest.raises(MinuteReplayImportError): store.read_price_observation(damaged["dataset_id"])
    with pytest.raises(MinuteReplayImportError): store.list_price_observations()
    after = {str(p.relative_to(store.root)): p.read_bytes() for p in store.root.rglob("*") if p.is_file()}
    assert before == after
    assert all(set(item) == {"dataset_id", "code", "evidence_class"} for item in result["unavailable"])
    assert not result["paper_data_eligible"] and not result["execution_authority"]


def test_unavailable_catalog_is_bounded_and_reports_full_count(tmp_path, isolated_profile_lease_factory):
    lease = isolated_profile_lease_factory(tmp_path)
    store = MinuteReplayImportStore(tmp_path, profile_lease=lease)
    store.root.mkdir()
    for index in range(103):
        item = store.root / ("mrd_" + format(index, "032x"))
        item.mkdir()
        (item / "dataset.json").write_bytes(b"{}")
    result = configured_history_fetch(PAYLOAD, profile_root=tmp_path, profile_lease=lease)
    assert result["observations"] == [] and len(result["unavailable"]) == 100
    assert result["unavailable_count"] == 103 and result["unavailable_truncated"] is True
    assert all(item["evidence_class"] == "UNKNOWN" for item in result["unavailable"])


def test_catalog_root_failure_is_not_misrepresented_as_empty_or_per_object_gap(tmp_path, isolated_profile_lease_factory):
    lease = isolated_profile_lease_factory(tmp_path)
    (tmp_path / "minute-replay-datasets").write_bytes(b"controlled-not-a-directory")
    with pytest.raises(ConfiguredHistoryError, match="MINUTE_REPLAY_STORE_UNAVAILABLE"):
        configured_history_fetch(PAYLOAD, profile_root=tmp_path, profile_lease=lease)


def test_catalog_profile_loss_is_refused_before_exposing_any_observation(tmp_path, isolated_profile_lease_factory):
    lease = isolated_profile_lease_factory(tmp_path)
    store = MinuteReplayImportStore(tmp_path, profile_lease=lease)
    store.store_ifind_price_observation(*observation())
    lease.close()
    with pytest.raises(ConfiguredHistoryError, match="PROFILE_LEASE_NOT_OWNER"):
        configured_history_fetch(PAYLOAD, profile_root=tmp_path, profile_lease=lease)
