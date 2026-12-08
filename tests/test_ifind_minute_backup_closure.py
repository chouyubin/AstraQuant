"""Original V8 backup boundary for immutable iFinD price observations."""
from aq_next.persistence import profile_backup as backup


def test_ifind_response_is_only_admitted_at_exact_v8_owner_path():
    base = 'minute-replay-datasets/mrd_' + 'a'*32
    expected = ('MINUTE_REPLAY_SOURCE_RESPONSE', 'MINUTE_REPLAY_JSON')
    assert backup._classify(base + '/source-response.json', set(), backup.MANIFEST_SCHEMA_V8) == expected
    for wrong in (base + '/other-response.json', base + '/nested/source-response.json',
                  base + '/../source-response.json', base.upper() + '/source-response.json'):
        assert backup._classify(wrong, set(), backup.MANIFEST_SCHEMA_V8) is None
    assert backup._classify(base + '/source-response.json', set(), backup.MANIFEST_SCHEMA_V7) is None


def test_existing_backup_closure_accepts_original_price_only_and_rejects_rehashed_tampering(tmp_path):
    import hashlib
    from aq_next.persistence.profile_lease import ProfileLease
    from aq_next.data.minute_replay_imports import MinuteReplayImportStore
    from test_ifind_minute_observation_storage import observation
    from test_profile_backup_minute_replay import copied_records

    source_root = tmp_path / 'source'; source_root.mkdir()
    source, raw, rows = observation()
    with ProfileLease.acquire(source_root) as lease:
        store = MinuteReplayImportStore(source_root, profile_lease=lease)
        saved = store.store_ifind_price_observation(source, raw, rows)
    directory = source_root / 'minute-replay-datasets' / saved['observation_id']
    bundle = tmp_path / 'bundle'; bundle.mkdir()
    items = copied_records(directory, bundle)
    result = backup._minute_replay_cold_closure(bundle, items, backup._Deadline(30))
    assert result['issues'] == []
    assert len(items) == 2
    for validation in result['validator_results'].values():
        assert validation['result'] == 'PASS'
        assert validation['facts']['rights_status'] == 'UNKNOWN'
        assert validation['facts']['model_input_authorized'] is False
        assert validation['facts']['paper_data_eligible'] is False
        assert validation['facts']['execution_authority'] is False
    source_entry = next(item for item in items if item['class_id'] == 'MINUTE_REPLAY_SOURCE_RESPONSE')
    file = bundle / source_entry['relative_path']
    modified = file.read_bytes().replace(b'10.5', b'10.4')
    assert modified != raw
    file.write_bytes(modified)
    source_entry['artifact_sha256'] = hashlib.sha256(modified).hexdigest()
    source_entry['artifact_bytes'] = len(modified)
    rejected = backup._minute_replay_cold_closure(bundle, items, backup._Deadline(30))
    assert rejected['issues']
    assert all(value['result'] == 'FAIL' for value in rejected['validator_results'].values())
