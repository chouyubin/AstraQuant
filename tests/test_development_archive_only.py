"""New static archive checks only; no executable, DLL or provider is run."""
from __future__ import annotations

import importlib.util
import json
from pathlib import Path, PurePosixPath
import sys
from types import SimpleNamespace

import pytest


ROOT = Path(__file__).resolve().parents[1]
RESOURCES = {
    "aq_next/static/js/history-records.js",
    "aq_next/static/js/pages/history.js",
}
MODULES = {
    "aq_next.desktop", "aq_next.history_export",
    "aq_next.execution.close_available_archives",
    "aq_next.execution.close_available_continuation",
    "aq_next.execution.close_available_directory",
    "aq_next.execution.close_available_preview",
}


class Archive:
    def __init__(self):
        self.toc = {name.replace("/", "\\"): (0, 1, 1, 0, "x") for name in RESOURCES}
        self.toc.update({name: (0, 1, 1, 0, "b") for name in (
            "py_mini_racer/mini_racer.dll", "py_mini_racer/icudtl.dat",
        )})
        self.toc["PYZ.pyz"] = (0, 1, 1, 0, "z")
        self.modules = {name: (0, 0, 1) for name in MODULES}
        self.extracted = []
        self.empty = None

    def open_embedded_archive(self, name):
        assert name == "PYZ.pyz"
        return SimpleNamespace(toc=self.modules)

    def extract(self, name):
        self.extracted.append(name)
        return b"" if name == self.empty else b"present"


@pytest.fixture
def verifier(monkeypatch):
    spec = importlib.util.spec_from_file_location("dev_archive_verifier", ROOT / "packaging" / "verify_frozen_archive.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    archive = Archive()
    monkeypatch.setattr(module, "CArchiveReader", lambda _path: archive)
    monkeypatch.setattr(module, "declared_archive_members", lambda _root: (set(RESOURCES), set(MODULES)))

    def forbidden(*_args, **_kwargs):
        raise AssertionError("static archive verification must not execute or extract to disk")

    monkeypatch.setattr(module.subprocess, "run", forbidden)
    monkeypatch.setattr(module.tempfile, "TemporaryDirectory", forbidden)
    return module, archive


def test_archive_only_checks_declared_modules_resources_and_binary_bytes_without_execution(verifier):
    module, archive = verifier
    module.verify(Path("unused.exe"), declared_workspace=ROOT, archive_only=True)
    assert archive.extracted == list(module.REQUIRED_MEMBERS)


@pytest.mark.parametrize("missing", ["resource", "module"])
def test_archive_only_refuses_missing_declared_member(verifier, missing):
    module, archive = verifier
    if missing == "resource":
        del archive.toc["aq_next\\static\\js\\pages\\history.js"]
    else:
        del archive.modules["aq_next.execution.close_available_directory"]
    with pytest.raises(RuntimeError, match=f"missing declared {missing}"):
        module.verify(Path("unused.exe"), declared_workspace=ROOT, archive_only=True)


@pytest.mark.parametrize("empty", [False, True])
def test_archive_only_refuses_missing_or_empty_required_binary(verifier, empty):
    module, archive = verifier
    name = module.REQUIRED_MEMBERS[0]
    if empty:
        archive.empty = name
    else:
        del archive.toc[name]
    with pytest.raises(RuntimeError, match="empty required member|missing required py_mini_racer"):
        module.verify(Path("unused.exe"), declared_workspace=ROOT, archive_only=True)


def test_archive_only_accepts_only_exact_desktop_script_fallback(verifier):
    module, archive = verifier
    del archive.modules["aq_next.desktop"]
    archive.toc["desktop"] = (0, 1, 1, 0, "s")
    module.verify(Path("unused.exe"), declared_workspace=ROOT, archive_only=True)
    archive.toc["desktop"] = (0, 1, 1, 0, "x")
    with pytest.raises(RuntimeError, match="missing declared module: aq_next.desktop"):
        module.verify(Path("unused.exe"), declared_workspace=ROOT, archive_only=True)


def test_archive_only_does_not_use_other_same_stem_scripts_as_module_proof(verifier):
    module, archive = verifier
    del archive.modules["aq_next.execution.close_available_preview"]
    archive.toc["close_available_preview"] = (0, 1, 1, 0, "s")
    with pytest.raises(RuntimeError, match="missing declared module: aq_next.execution.close_available_preview"):
        module.verify(Path("unused.exe"), declared_workspace=ROOT, archive_only=True)


def test_archive_only_requires_a_declaration(verifier):
    module, _archive = verifier
    with pytest.raises(ValueError, match="requires the declared workspace"):
        module.verify(Path("unused.exe"), archive_only=True)


def test_archive_only_qa_hook_check_needs_no_current_source_declaration(verifier):
    module, archive = verifier
    archive.toc["qa_runtime_hook"] = (0, 1, 1, 0, "s")

    module.verify(Path("unused.exe"), archive_only=True, require_qa_runtime_hook=True)

    assert archive.extracted == list(module.REQUIRED_MEMBERS)


def test_archive_only_qa_hook_cli_needs_no_current_source_declaration(verifier, monkeypatch, capsys):
    module, archive = verifier
    archive.toc["qa_runtime_hook"] = (0, 1, 1, 0, "s")
    monkeypatch.setattr(sys, "argv", ["verify_frozen_archive.py", "--executable", "unused.exe",
                                     "--archive-only", "--require-qa-runtime-hook"])

    assert module.main() == 0
    output = capsys.readouterr().out
    assert "FROZEN_QA_RUNTIME_HOOK=PASS" in output
    assert "FROZEN_ARCHIVE_ONLY=PASS" in output
    assert "FROZEN_DECLARED_MEMBERS=PASS" not in output


def test_archive_only_cli_does_not_claim_runtime_probe(verifier, monkeypatch, capsys):
    module, _archive = verifier
    monkeypatch.setattr(sys, "argv", ["verify_frozen_archive.py", "--executable", "unused.exe",
                                     "--declared-workspace", str(ROOT), "--archive-only"])
    assert module.main() == 0
    output = capsys.readouterr().out
    assert "FROZEN_DECLARED_MEMBERS=PASS" in output
    assert "FROZEN_ARCHIVE_ONLY=PASS" in output
    assert "FROZEN_PY_MINI_RACER_PROBE=PASS" not in output


def test_declared_member_mapping_includes_src_vendor_packages_and_exact_static_targets(monkeypatch):
    spec = importlib.util.spec_from_file_location("dev_archive_mapping", ROOT / "packaging" / "verify_frozen_archive.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    paths = [PurePosixPath(value) for value in (
        "src/aq_next/__init__.py", "src/aq_next/history_export.py",
        "src/aq_next/static/js/history-records.js", "vendor/example/__init__.py",
        "vendor/example/worker.py", "vendor/example/static/template.html", "vendor/example/LICENSE.txt",
    )]
    monkeypatch.setitem(sys.modules, "freeze_source", SimpleNamespace(
        _project_root=lambda root: root,
        _read_release_manifest=lambda root: {"paths": paths},
        _is_static_resource=lambda path: "static" in path.parts,
    ))
    resources, modules = module.declared_archive_members(ROOT)
    assert resources == {"aq_next/static/js/history-records.js", "example/static/template.html"}
    assert modules == {"aq_next", "aq_next.history_export", "example", "example.worker"}


def test_frozen_manifest_requires_the_declared_vendor_resource_and_module(verifier, monkeypatch, tmp_path):
    module, archive = verifier
    monkeypatch.syspath_prepend(str(ROOT / "packaging"))
    manifest = tmp_path / "source-manifest.json"
    manifest.write_text(json.dumps({"source_files": [{"path": path} for path in (
        "src/aq_next/desktop.py",
        "vendor/cli/main.py",
        "vendor/cli/static/welcome.txt",
    )]}), encoding="utf-8")

    with pytest.raises(RuntimeError, match=r"missing declared resource: cli/static/welcome.txt"):
        module.verify(Path("unused.exe"), frozen_source_manifest=manifest, archive_only=True)

    archive.toc["cli/static/welcome.txt"] = (0, 1, 1, 0, "x")
    with pytest.raises(RuntimeError, match=r"missing declared module: cli\.main"):
        module.verify(Path("unused.exe"), frozen_source_manifest=manifest, archive_only=True)

    archive.modules["cli.main"] = (0, 0, 1)
    module.verify(Path("unused.exe"), frozen_source_manifest=manifest, archive_only=True)
