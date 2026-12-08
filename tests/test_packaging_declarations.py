"""Portable declaration checks, including sanitized archives without Git history.

These do not freeze sources, qualify a package, or replace Git-visible/native
build checks. The production freeze policy remains the candidate authority.
"""
from __future__ import annotations

import importlib.util
from pathlib import Path, PurePosixPath
import tomllib

from packaging.requirements import Requirement
from packaging.utils import canonicalize_name

ROOT = Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location(
    "packaging_declaration_freeze", ROOT / "packaging/freeze_source.py",
)
freeze = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(freeze)


def test_release_manifest_covers_present_production_files_without_git():
    policy = freeze._read_release_manifest(ROOT)
    discovered = set()
    for directory in (ROOT / "src", ROOT / "vendor"):
        for path in directory.rglob("*"):
            if not path.is_file() or "__pycache__" in path.parts:
                continue
            relative = PurePosixPath(path.relative_to(ROOT).as_posix())
            if freeze._production_kind(relative) is not None:
                # Retain the original regular-file and path-escape checks.
                freeze._assert_regular_path(ROOT, relative)
                discovered.add(relative)
    launcher = freeze.INDEPENDENT_LAUNCHER_PATH
    if ROOT.joinpath(*launcher.parts).is_file():
        freeze._assert_regular_path(ROOT, launcher)
        discovered.add(launcher)
    assert discovered == set(policy["paths"]), {
        "undeclared": sorted(map(str, discovered - set(policy["paths"]))),
        "missing": sorted(map(str, set(policy["paths"]) - discovered)),
    }


def test_desktop_shared_requirements_agree_with_canonical_project():
    project = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))["project"]
    canonical = {
        canonicalize_name(req.name): req
        for value in project["dependencies"] + project["optional-dependencies"]["tradingagents"]
        for req in [Requirement(value)]
    }
    desktop = {}
    for line in (ROOT / "packaging/desktop_requirements.txt").read_text(encoding="utf-8").splitlines():
        line = line.partition("#")[0].strip()
        if not line:
            continue
        req = Requirement(line)
        name = canonicalize_name(req.name)
        assert name not in desktop, f"Duplicate desktop requirement: {name}"
        desktop[name] = req
    for name in desktop.keys() & canonical.keys():
        pins = list(desktop[name].specifier)
        assert len(pins) == 1 and pins[0].operator == "==", name
        assert canonical[name].specifier.contains(pins[0].version), name
    # These runtime owners must not silently disappear from desktop packaging.
    for name in ("langgraph-checkpoint", "langgraph-checkpoint-sqlite"):
        assert name in desktop
        assert desktop[name].specifier == canonical[name].specifier
