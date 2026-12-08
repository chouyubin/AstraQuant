from __future__ import annotations

import os
import tempfile
from pathlib import Path

import pytest

from aq_next.persistence.profile_lease import ProfileLease

_DATA_DIR_ENV = "AQ_NEXT_DATA_DIR"
_PRODUCT_DIR_NAME = "AstraQuant-Next"
_SESSION_ROOT_PREFIX = "aq-next-pytest-user-data-"


def _production_user_data_dir() -> Path | None:
    """The real product directory, resolved without ever consulting the override.

    This mirrors only the fallback branch of ``aq_next.runtime_paths.user_data_dir``
    so the suite can assert it never resolves there while the override is active.
    """
    if os.name != "nt":
        return None
    base = os.environ.get("LOCALAPPDATA")
    if not base:
        return None
    return Path(base) / _PRODUCT_DIR_NAME


def _is_within(candidate: Path, root: Path) -> bool:
    try:
        candidate.relative_to(root)
    except ValueError:
        return False
    return True


def _resolved(path: str | Path) -> Path:
    return Path(path).expanduser().resolve()


def _isolation_error(message: str) -> RuntimeError:
    return RuntimeError(
        "[AQN-TEST-ISOLATION] "
        + message
        + " Refusing to run: the suite must never read or write the real user data "
        "directory. Use AQ_NEXT_DATA_DIR to point at a disposable directory instead."
    )


def _select_session_data_dir() -> Path:
    """Pick the session's user-data root, never the production directory."""
    production = _production_user_data_dir()
    inherited = os.environ.get(_DATA_DIR_ENV)
    if inherited:
        candidate = _resolved(inherited)
        if production is not None and _is_within(candidate, _resolved(production)):
            os.environ.pop(_DATA_DIR_ENV, None)
            print(
                f"[test-isolation] refused inherited {_DATA_DIR_ENV}={inherited!r}: "
                "it is the production user data directory"
            )
        elif candidate.is_dir():
            return candidate
    session_root = _resolved(
        tempfile.mkdtemp(prefix=_SESSION_ROOT_PREFIX, dir=tempfile.gettempdir())
    )
    selected = session_root / "user-data"
    selected.mkdir(parents=True, exist_ok=True)
    return selected


def _assert_isolated(selected: Path) -> None:
    """Fail loudly if the resolved user-data root is inside the production directory."""
    from aq_next.runtime_paths import user_data_dir

    resolved = _resolved(user_data_dir())
    if resolved != selected:
        raise _isolation_error(
            f"runtime_paths.user_data_dir() resolved to {str(resolved)!r} but the test "
            f"session installed {str(selected)!r}."
        )
    production = _production_user_data_dir()
    if production is not None and _is_within(resolved, _resolved(production)):
        raise _isolation_error(
            f"runtime_paths.user_data_dir() resolved inside the production directory "
            f"{str(production)!r}."
        )


def _install_isolated_user_data_dir() -> Path:
    """Install the session data root at import time, before any collection happens.

    ``runtime_paths.user_data_dir()`` reads the environment on every call and caches
    nothing, so a value installed before test modules are imported also covers
    collection-time code and every subprocess that inherits this environment.
    """
    selected = _select_session_data_dir()
    os.environ[_DATA_DIR_ENV] = str(selected)
    _assert_isolated(selected)
    return selected


# Captured before we overwrite it so the finalizer can put the caller's
# environment back exactly as it was.
_ORIGINAL_DATA_DIR_ENV = os.environ.get(_DATA_DIR_ENV)
_SESSION_DATA_DIR = _install_isolated_user_data_dir()


@pytest.fixture(scope="session", autouse=True)
def isolated_user_data_dir():
    """Keep every test off the real user data directory for the whole session.

    The environment value is installed at conftest import time (see above); this
    fixture re-asserts the boundary before the first test runs and restores the
    caller's original environment when the session ends. Tests that override
    ``AQ_NEXT_DATA_DIR`` with ``monkeypatch.setenv`` still win for their own body
    and are restored to this session value afterwards.
    """
    _assert_isolated(_SESSION_DATA_DIR)
    yield _SESSION_DATA_DIR


def pytest_sessionfinish(session, exitstatus):
    """Leave no trace: restore whatever AQ_NEXT_DATA_DIR the caller had."""
    if _ORIGINAL_DATA_DIR_ENV is None:
        os.environ.pop(_DATA_DIR_ENV, None)
    else:
        os.environ[_DATA_DIR_ENV] = _ORIGINAL_DATA_DIR_ENV


@pytest.fixture
def isolated_profile_lease_factory(request):
    """Acquire explicit real Leases for test-owned isolated roots.

    Tests must call this factory and pass the returned exact object to every
    store using that root. No store constructor is patched or auto-authorized.
    """
    leases: dict[str, ProfileLease] = {}

    def acquire(root: str | Path, *, parent: bool = False) -> ProfileLease:
        selected = Path(root).expanduser()
        if parent:
            selected = selected.parent
        selected = selected.absolute()
        key = os.path.normcase(os.path.normpath(str(selected)))
        existing = leases.get(key)
        if existing is not None:
            existing.assert_owner()
            return existing
        lease = ProfileLease.acquire(selected)
        leases[key] = lease
        request.addfinalizer(lease.close)
        return lease

    return acquire
