from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import sqlite3
from urllib.error import HTTPError

import pytest

from aq_next.workbench import Workbench
from test_runtime_chain import _snapshot_payload


def import_document(bench, *, cutoff="2026-09-14T18:00:00+08:00", revision=None):
    document = _snapshot_payload()
    if revision:
        document["snapshot_id"] = "snapshot-" + revision
        document["revision_id"] = revision
    return bench.execute("import", {"document": json.dumps(document), "cutoff": cutoff})


def test_restart_restores_distinct_views_of_same_original_bytes_without_trust_upgrade(
    tmp_path, isolated_profile_lease_factory
):
    root = tmp_path / "profile"
    lease = isolated_profile_lease_factory(root)
    before = Workbench(root, profile_lease=lease)
    first = import_document(before)
    second = import_document(before, cutoff="2026-09-14T19:00:00+08:00")
    assert first["id"] != second["id"]
    assert first["content_hash"] == second["content_hash"]
    original = root / "imports" / (first["content_hash"] + ".json")
    raw, modified = original.read_bytes(), original.stat().st_mtime_ns
    restored = Workbench(root, profile_lease=lease).status()
    assert restored["snapshots"] == [first, second]
    assert restored["recovery_errors"] == []
    assert all(item["origin"] == "IMPORTED_UNVERIFIED" for item in restored["snapshots"])
    assert all(item["real_data_eligible"] is False for item in restored["snapshots"])
    assert original.read_bytes() == raw and original.stat().st_mtime_ns == modified
    assert hashlib.sha256(raw).hexdigest() == first["content_hash"]
    assert restored["runtime"] is None
    assert not list(root.rglob("paper.sqlite3"))


def test_corrupt_original_is_reported_without_overwrite_or_implicit_repair(
    tmp_path, isolated_profile_lease_factory
):
    lease = isolated_profile_lease_factory(tmp_path)
    first = import_document(Workbench(tmp_path, profile_lease=lease))
    original = tmp_path / "imports" / (first["content_hash"] + ".json")
    original.write_bytes(b"corrupt original evidence")
    restored = Workbench(tmp_path, profile_lease=lease)
    assert restored.status()["recovery_errors"]
    assert restored.status()["snapshots"] == []
    with pytest.raises(ValueError, match="IMPORT_VIEW_RECOVERY_REQUIRED"):
        import_document(restored)
    assert original.read_bytes() == b"corrupt original evidence"


def test_corrupt_index_binding_cannot_silently_change_knowledge_cutoff(
    tmp_path, isolated_profile_lease_factory
):
    lease = isolated_profile_lease_factory(tmp_path)
    import_document(Workbench(tmp_path, profile_lease=lease))
    with sqlite3.connect(tmp_path / "import_views.sqlite3") as db:
        db.execute("UPDATE import_views SET cutoff='2026-09-15T18:00:00+08:00'")
    state = Workbench(tmp_path, profile_lease=lease).status()
    assert state["snapshots"] == []
    assert any("IMPORT_VIEW_INDEX_INVALID" in error for error in state["recovery_errors"])


def test_separate_workbenches_append_without_losing_existing_views(
    tmp_path, isolated_profile_lease_factory
):
    lease = isolated_profile_lease_factory(tmp_path)
    benches = [
        Workbench(tmp_path, profile_lease=lease),
        Workbench(tmp_path, profile_lease=lease),
    ]
    with ThreadPoolExecutor(max_workers=2) as executor:
        results = list(executor.map(lambda pair: import_document(pair[1], revision=f"revision-{pair[0]}"), enumerate(benches)))
    state = Workbench(tmp_path, profile_lease=lease).status()
    assert {item["id"] for item in state["snapshots"]} == {item["id"] for item in results}
    assert not state["recovery_errors"]


def test_failed_index_write_reports_retryable_storage_error_and_preserves_original(
    tmp_path, monkeypatch, isolated_profile_lease_factory
):
    from test_workbench_http import serving
    lease = isolated_profile_lease_factory(tmp_path)
    bench = Workbench(tmp_path, profile_lease=lease)
    document = json.dumps(_snapshot_payload())
    payload = {"document": document, "cutoff": "2026-09-14T18:00:00+08:00"}
    def unavailable(*args, **kwargs):
        raise sqlite3.OperationalError("injected full disk or unavailable index")
    with serving(bench) as (request, _, _):
        with monkeypatch.context() as patch:
            patch.setattr(bench._view_index, "record", unavailable)
            with pytest.raises(HTTPError) as failure:
                request("import", payload)
            assert failure.value.code == 503
            assert json.load(failure.value)["error"] == "LOCAL_STORAGE_UNAVAILABLE"
        raw = list((tmp_path / "imports").glob("*.json"))
        assert len(raw) == 1 and raw[0].read_bytes() == document.encode()
        accepted = request("import", payload)
    assert Workbench(tmp_path, profile_lease=lease).status()["snapshots"] == [accepted]


def test_state_read_failure_is_explicit_without_fabricated_account_status(
    tmp_path, monkeypatch, isolated_profile_lease_factory
):
    from test_workbench_http import serving
    root = tmp_path / "unused"
    lease = isolated_profile_lease_factory(root)
    bench = Workbench(root, profile_lease=lease)
    before = sorted(path.name for path in root.rglob("*"))
    def unavailable():
        raise sqlite3.OperationalError("injected state read failure")
    with serving(bench) as (request, _, _), monkeypatch.context() as patch:
        patch.setattr(bench, "status", unavailable)
        with pytest.raises(HTTPError) as failure:
            request()
        assert failure.value.code == 503
        assert json.load(failure.value) == {"error": "WORKBENCH_STATE_UNAVAILABLE"}
    # The refused read must not fabricate a profile state: the root only holds
    # what constructing the benchmark itself materialized, nothing more.
    assert sorted(path.name for path in root.rglob("*")) == before
    assert not (root / "paper.sqlite3").exists()


def test_real_snapshot_storage_path_failure_is_503_but_invalid_input_is_422(
    tmp_path, isolated_profile_lease_factory
):
    from test_workbench_http import serving
    lease = isolated_profile_lease_factory(tmp_path)
    bench = Workbench(tmp_path, profile_lease=lease)
    # Actual OS path conflict, without mocking a storage exception class.
    (tmp_path / "imports").write_text("preserve this obstructing file", encoding="utf-8")
    payload = {"document": json.dumps(_snapshot_payload()), "cutoff": "2026-09-14T18:00:00+08:00"}
    with serving(bench) as (request, _, _):
        with pytest.raises(HTTPError) as failure:
            request("import", payload)
        assert failure.value.code == 503
        assert json.load(failure.value)["code"] == "STORE_PATH_UNSAFE"
        with pytest.raises(HTTPError) as invalid:
            request("import", {**payload, "document": "not JSON"})
        assert invalid.value.code == 422
    assert (tmp_path / "imports").read_text() == "preserve this obstructing file"
    assert not (tmp_path / "import_views.sqlite3").exists()
