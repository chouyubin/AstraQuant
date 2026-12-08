"""Original backup closure for the selected-security minute observation."""
import hashlib

from aq_next.data.minute_replay_imports import MinuteReplayImportStore
from aq_next.persistence import profile_backup as backup
from test_data_source_revision import revision_store
from test_ifind_selected_minute_observation import acquire_selected, fetch
from test_profile_backup_minute_replay import copied_records


def test_dual_original_responses_are_required_by_v8_backup_closure(revision_store, monkeypatch, tmp_path):
    payload, calls = acquire_selected(revision_store, monkeypatch)
    result = fetch(revision_store, payload)
    assert calls == ["entities", "minute"]
    store = MinuteReplayImportStore(revision_store[0].root, profile_lease=revision_store[2])
    source = store.root / result["observation"]["observation_id"]
    bundle = tmp_path / "isolated-bundle"
    bundle.mkdir()
    records = copied_records(source, bundle)
    assert {row["relative_path"].rsplit("/", 1)[-1] for row in records} == {
        "dataset.json", "source-response.json", "security-response.json",
    }
    security = next(row for row in records if row["relative_path"].endswith("/security-response.json"))
    assert (security["class_id"], security["format_id"]) == ("MINUTE_REPLAY_SOURCE_RESPONSE", "MINUTE_REPLAY_JSON")
    assert backup._classify(security["relative_path"], set(), backup.MANIFEST_SCHEMA_V7) is None
    assert backup._classify(security["relative_path"].replace("/security-response.json", "/nested/security-response.json"),
                            set(), backup.MANIFEST_SCHEMA_V8) is None
    accepted = backup._minute_replay_cold_closure(bundle, records, backup._Deadline(30))
    assert accepted["issues"] == []
    assert all(item["result"] == "PASS" and item["facts"]["rights_status"] == "UNKNOWN"
               and item["facts"]["execution_authority"] is False
               for item in accepted["validator_results"].values())
    missing = backup._minute_replay_cold_closure(bundle, [row for row in records if row is not security], backup._Deadline(30))
    assert missing["issues"]

    copied = bundle / security["relative_path"]
    original = copied.read_bytes()
    tampered = original.replace(b"920001.BJ", b"920002.BJ")
    assert tampered != original
    copied.write_bytes(tampered)
    security["artifact_sha256"] = hashlib.sha256(tampered).hexdigest()
    security["artifact_bytes"] = len(tampered)
    rejected = backup._minute_replay_cold_closure(bundle, records, backup._Deadline(30))
    assert rejected["issues"]
    assert all(item["result"] == "FAIL" for item in rejected["validator_results"].values())
