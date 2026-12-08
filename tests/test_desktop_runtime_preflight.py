import json
from types import SimpleNamespace
import importlib
import importlib.util
from pathlib import Path
import sys
import tempfile

import pytest

from aq_next import desktop
from aq_next.persistence.profile_lease import ProfileLease


def _qa_diagnostic_root(tmp_path, monkeypatch):
    local = tmp_path / "Local"
    local.mkdir()
    monkeypatch.setattr(tempfile, "tempdir", None)
    monkeypatch.setattr(sys, "_aqn_qa_package", False, raising=False)
    monkeypatch.setattr(sys, "_aqn_qa_startup_diagnostic", None, raising=False)
    hook_path = Path(__file__).resolve().parents[1] / "packaging" / "qa_runtime_hook.py"
    spec = importlib.util.spec_from_file_location("aq_desktop_startup_hook_test", hook_path)
    hook = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(hook)
    layout = hook._activate_qa_runtime(
        environ={"LOCALAPPDATA": str(local)}, argv=(),
        executable=local / hook.EXE_NAME,
    )
    return local, layout.data_root, layout.data_root / "logs" / "desktop-startup-diagnostic.jsonl"


def test_startup_diagnostic_is_absent_from_standard_package(monkeypatch, tmp_path):
    local = tmp_path / "Local"
    local.mkdir()
    monkeypatch.setattr(sys, "_aqn_qa_package", False, raising=False)
    writer_calls = []
    monkeypatch.setattr(sys, "_aqn_qa_startup_diagnostic", writer_calls.append, raising=False)

    with desktop._qa_desktop_startup_diagnostics():
        desktop._qa_startup_stage("standard_test")

    assert writer_calls == []
    assert not (local / "AstraQuant-Next-QA" / "logs").exists()


def test_real_startup_diagnostic_marks_webview_failure_before_profile_lease(
    monkeypatch, tmp_path,
):
    local, data_root, log_path = _qa_diagnostic_root(tmp_path, monkeypatch)
    install_root = local / "Programs" / "QuantVista-QA"
    missing_loader = install_root / "WebView2Loader.dll"
    monkeypatch.setattr(sys, "frozen", True, raising=False)
    notices = []
    monkeypatch.setattr(desktop, "_show_desktop_startup_error", notices.append)

    def fail_webview_load():
        missing = FileNotFoundError(2, "missing loader", str(missing_loader))
        missing.winerror = 2
        raise RuntimeError("API_KEY=never-record-this") from missing

    def forbidden_lease(*_args, **_kwargs):
        pytest.fail("WebView startup must be diagnosed before profile lease acquisition")

    monkeypatch.setattr(desktop, "_load_webview", fail_webview_load)
    monkeypatch.setattr(ProfileLease, "acquire", forbidden_lease)
    profile = data_root / "profile"
    with pytest.raises(SystemExit) as exit_state:
        desktop.main(["--profile-root", str(profile)])

    assert exit_state.value.code == 1
    assert len(notices) == 1
    assert not profile.exists()
    records = [json.loads(line) for line in log_path.read_text(encoding="utf-8").splitlines()]
    phase_events = [record["phase"] for record in records if record["event"] == "phase"]
    assert phase_events == [
        "background_dependencies", "profile_path_resolution", "webview_preflight",
    ]
    failure = next(record for record in records if record["event"] == "exception")
    assert failure["phase"] == "webview_preflight"
    assert failure["missing_resource"] == {
        "path": str(missing_loader), "boundary": "QA_INSTALL",
    }
    assert failure["exceptions"][-1] == {"class": "FileNotFoundError", "winerror": 2}
    assert "API_KEY" not in log_path.read_text(encoding="utf-8")


def test_windows_runtime_failure_precedes_profile_or_backend(monkeypatch, tmp_path):
    monkeypatch.setitem(sys.modules, "webview", SimpleNamespace())
    monkeypatch.setattr(desktop, "os", SimpleNamespace(name="nt", environ={}))

    original_import = importlib.import_module

    def failing_import(name, package=None):
        if name == "aq_next.windows_webview2":
            raise RuntimeError("controlled WebView2 loader failure")
        return original_import(name, package)

    def forbidden(*args, **kwargs):
        pytest.fail("a GUI runtime failure must not acquire an account or start a host")

    monkeypatch.setattr(importlib, "import_module", failing_import)
    monkeypatch.setattr(ProfileLease, "acquire", forbidden)
    monkeypatch.setattr(desktop, "start_host_exit_backend", forbidden)
    profile = tmp_path / "unopened-profile"
    with pytest.raises(RuntimeError, match="Windows desktop runtime could not load") as exc:
        desktop._run_background_desktop(
            profile_root=profile, opener=desktop.urlopen, sleeper=lambda _: None,
        )
    assert str(exc.value.__cause__) == "controlled WebView2 loader failure"
    assert not profile.exists()


def test_windows_preflight_rejects_non_native_backend_selection(monkeypatch):
    monkeypatch.setattr(
        desktop, "os",
        SimpleNamespace(name="nt", environ={"AQ_NEXT_DESKTOP_BACKEND": "qt"}),
    )

    def forbidden(name):
        pytest.fail("an unsupported Windows host must not initialize a browser backend")

    monkeypatch.setattr(importlib, "import_module", forbidden)
    with pytest.raises(RuntimeError, match="unsupported selection: qt"):
        desktop._load_webview()
