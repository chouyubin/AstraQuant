from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import sqlite3
from urllib.error import HTTPError

import pytest

from aq_next.persistence.import_views import ImportViewIndex
from aq_next.persistence.path_guard import PathGuardError
from aq_next.persistence.profile_lease import ProfileLeaseError
from aq_next.workbench import Workbench
from test_snapshot_concurrency import CUTOFF, _payload
from test_workbench_http import serving


CONTENT_HASH = "1" * 64

# A linked store target is refused by the profile-lease path binding at
# construction time (PROFILE_STORE_PATH_INVALID) and by the path guard at
# operation time; both layers are real refusals, so both satisfy "rejected".
REFUSED = (PathGuardError, ProfileLeaseError)


def _create_database(path: Path) -> None:
    with sqlite3.connect(path) as connection:
        connection.execute("CREATE TABLE sentinel(value TEXT)")
        connection.execute("INSERT INTO sentinel VALUES('unchanged')")


def _tables(path: Path) -> list[str]:
    with sqlite3.connect(f"{path.resolve().as_uri()}?mode=ro", uri=True) as connection:
        return [row[0] for row in connection.execute(
            "SELECT name FROM sqlite_master WHERE type='table' ORDER BY name"
        )]


def _link(source: Path, destination: Path, kind: str) -> None:
    if kind == "hardlink":
        os.link(source, destination)
        return
    try:
        os.symlink(source, destination)
    except OSError as exc:
        pytest.skip(f"platform cannot create test symlinks: {exc}")


@pytest.mark.parametrize("kind", ["hardlink", "symlink"])
@pytest.mark.parametrize("operation", ["read", "record"])
def test_import_view_main_database_link_is_rejected_without_external_change(
    tmp_path, kind, operation, isolated_profile_lease_factory
):
    profile = tmp_path / f"profile-{kind}-{operation}"
    profile.mkdir()
    external = tmp_path / f"external-{kind}-{operation}.sqlite3"
    _create_database(external)
    linked = profile / "import_views.sqlite3"
    _link(external, linked, kind)
    before_bytes = external.read_bytes()
    before_tables = _tables(external)

    def attempt():
        index = ImportViewIndex(
            linked, profile_lease=isolated_profile_lease_factory(profile)
        )
        index.read() if operation == "read" else index.record(
            CONTENT_HASH, CUTOFF.isoformat()
        )

    with pytest.raises(REFUSED):
        attempt()
    assert external.read_bytes() == before_bytes
    assert _tables(external) == before_tables


@pytest.mark.parametrize("suffix", ["-journal", "-wal", "-shm"])
@pytest.mark.parametrize("kind", ["hardlink", "symlink"])
def test_import_view_sidecar_link_is_rejected_before_sqlite_can_touch_it(
    tmp_path, suffix, kind, isolated_profile_lease_factory
):
    profile = tmp_path / f"profile-{suffix[1:]}-{kind}"
    index = ImportViewIndex(
        profile / "import_views.sqlite3",
        profile_lease=isolated_profile_lease_factory(profile),
    )
    index.record(CONTENT_HASH, CUTOFF.isoformat())
    external = tmp_path / f"external-{suffix[1:]}-{kind}"
    external.write_bytes(b"EXTERNAL-SENTINEL")
    linked = Path(str(index.path) + suffix)
    _link(external, linked, kind)
    before = external.read_bytes()

    with pytest.raises(REFUSED):
        index.read()
    with pytest.raises(REFUSED):
        index.record("2" * 64, CUTOFF.isoformat())
    assert external.read_bytes() == before


@pytest.mark.parametrize("operation", ["read", "record"])
def test_import_view_profile_directory_link_is_rejected(
    tmp_path, operation, isolated_profile_lease_factory
):
    external = tmp_path / f"external-directory-{operation}"
    external.mkdir()
    linked = tmp_path / f"linked-directory-{operation}"
    try:
        os.symlink(external, linked, target_is_directory=True)
    except OSError as exc:
        pytest.skip(f"platform cannot create test directory symlinks: {exc}")

    def attempt():
        index = ImportViewIndex(
            linked / "import_views.sqlite3",
            profile_lease=isolated_profile_lease_factory(tmp_path),
        )
        index.read() if operation == "read" else index.record(
            CONTENT_HASH, CUTOFF.isoformat()
        )

    with pytest.raises(REFUSED):
        attempt()
    assert list(external.iterdir()) == []


@pytest.mark.parametrize("kind", ["hardlink", "symlink"])
def test_http_import_returns_503_after_index_is_replaced_by_link(
    tmp_path, kind, isolated_profile_lease_factory
):
    profile = tmp_path / f"http-{kind}"
    bench = Workbench(
        profile, profile_lease=isolated_profile_lease_factory(profile)
    )
    first = json.loads(_payload().decode())
    bench.execute("import", {"document": json.dumps(first), "cutoff": CUTOFF.isoformat()})
    index_path = profile / "import_views.sqlite3"
    index_path.unlink()
    external = tmp_path / f"http-external-{kind}.sqlite3"
    _create_database(external)
    _link(external, index_path, kind)
    before_bytes = external.read_bytes()
    before_tables = _tables(external)
    second = json.loads(_payload(revision="r2", supersedes="r1").decode())

    with serving(bench) as (request, _, _):
        with pytest.raises(HTTPError) as failure:
            request("import", {"document": json.dumps(second), "cutoff": CUTOFF.isoformat()})
        assert failure.value.code == 503
        assert json.load(failure.value)["error"] == "LOCAL_STORAGE_INTEGRITY_ERROR"
    assert external.read_bytes() == before_bytes
    assert _tables(external) == before_tables
    assert hashlib.sha256(external.read_bytes()).digest() == hashlib.sha256(before_bytes).digest()


@pytest.mark.parametrize("component", ["main", "-journal", "-shm"])
@pytest.mark.parametrize("kind", ["hardlink", "symlink"])
def test_preexisting_index_links_make_recovery_explicit_and_block_http_import(
    tmp_path, component, kind, isolated_profile_lease_factory
):
    profile = tmp_path / f"startup-{component.lstrip('-')}-{kind}"
    profile.mkdir()
    index_path = profile / "import_views.sqlite3"
    if component == "main":
        external = tmp_path / f"startup-external-main-{kind}.sqlite3"
        _create_database(external)
        linked = index_path
        before_tables = _tables(external)
    else:
        ImportViewIndex(
            index_path, profile_lease=isolated_profile_lease_factory(profile)
        ).record(CONTENT_HASH, CUTOFF.isoformat())
        external = tmp_path / f"startup-external-{component[1:]}-{kind}"
        external.write_bytes(b"EXTERNAL-SENTINEL")
        linked = Path(str(index_path) + component)
        before_tables = None
    _link(external, linked, kind)
    before_bytes = external.read_bytes()

    bench = Workbench(
        profile, profile_lease=isolated_profile_lease_factory(profile)
    )
    status = bench.status()
    assert status["snapshots"] == []
    assert len(status["recovery_errors"]) == 1
    assert status["recovery_errors"][0].startswith("IMPORT_VIEW_INDEX_UNAVAILABLE: ")
    with serving(bench) as (request, _, _):
        assert request()["recovery_errors"] == status["recovery_errors"]
        with pytest.raises(HTTPError) as failure:
            request("import", {
                "document": _payload().decode(),
                "cutoff": CUTOFF.isoformat(),
            })
        assert failure.value.code == 503
        assert json.load(failure.value)["error"] == "LOCAL_STORAGE_INTEGRITY_ERROR"
    assert external.read_bytes() == before_bytes
    if before_tables is not None:
        assert _tables(external) == before_tables
    assert not (profile / "imports").exists()
