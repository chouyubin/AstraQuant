"""ADV-12: a frozen build must resolve the resources the spec actually ships.

The audit round inferred "the frozen build cannot locate its resources" from a
repository-wide ``grep`` for ``_MEIPASS`` returning nothing.  Absence of that
one name is not evidence: a lookup expressed relative to the module file
(``Path(__file__).parent / "static"``) happens to be correct in a bundle too,
because PyInstaller reports frozen module paths as
``<_MEIPASS>/<package>/<module>.py``.

What *is* evidence is the pair (lookup expression, spec ``datas`` destination).
These tests pin that pair for the two resources the frozen entry point needs,
and pin the shared resolver that the vendor lookups now use.

The probe in ``scripts/probe_frozen_resource_paths.py`` prints the full table
for every lookup in the tree; this file guards the two that matter.
"""

from __future__ import annotations

import ast
import json
from pathlib import Path
import sys

import pytest

from aq_next import web
from aq_next.runtime_paths import resource_root

PROJECT_ROOT = Path(__file__).resolve().parents[1]
SPEC_NAME = "QuantVista-Simulation-x64.spec"
ARTIFACT_NAME = "QuantVista-Simulation-x64.exe"


def _completed_generated_spec() -> Path:
    """Find the spec beside the output of a completed Windows build."""
    candidates = []
    committed_candidates = []
    for spec in (PROJECT_ROOT / "build").glob(f"*/{SPEC_NAME}"):
        output = PROJECT_ROOT / "dist" / spec.parent.name
        manifest_path = output / "build-manifest.json"
        if not (output / ARTIFACT_NAME).is_file() or not manifest_path.is_file():
            continue
        try:
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue
        if manifest.get("build_id") != spec.parent.name:
            continue
        candidates.append(spec)
        if manifest.get("source_origin") == "GIT_COMMIT":
            committed_candidates.append(spec)
    candidates = committed_candidates or candidates
    if not candidates:
        pytest.skip("no completed generated Windows spec and executable are available")
    return max(candidates, key=lambda path: path.stat().st_mtime_ns)


def _spec_datas() -> tuple[tuple[str, str], ...]:
    """Read literal data entries passed to the generated ``Analysis(...)``.

    Kept local rather than imported from the probe script so the guard cannot
    be weakened by editing a script that has no other consumer.
    """
    tree = ast.parse(_completed_generated_spec().read_text(encoding="utf-8"))
    data_expression = None
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        if not (isinstance(node.func, ast.Name) and node.func.id == "Analysis"):
            continue
        for keyword in node.keywords:
            if keyword.arg == "datas":
                data_expression = keyword.value
                break
    if isinstance(data_expression, ast.Name):
        for node in tree.body:
            if not isinstance(node, ast.Assign):
                continue
            if any(
                isinstance(target, ast.Name)
                and target.id == data_expression.id
                for target in node.targets
            ):
                data_expression = node.value
                break
    if isinstance(data_expression, (ast.List, ast.Tuple)):
        return tuple(
            (
                ast.literal_eval(element.elts[0]),
                ast.literal_eval(element.elts[1]),
            )
            for element in data_expression.elts
        )
    raise AssertionError("the spec no longer declares a datas argument")


def _spec_collects_submodules(package: str) -> bool:
    tree = ast.parse(_completed_generated_spec().read_text(encoding="utf-8"))
    return any(
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id == "collect_submodules"
        and node.args
        and isinstance(node.args[0], ast.Constant)
        and node.args[0].value == package
        for node in ast.walk(tree)
    )


def _shipped_under(relative: str) -> tuple[str, ...]:
    target = Path(relative)
    return tuple(
        destination
        for _source, destination in _spec_datas()
        if Path(destination) == target or target in Path(destination).parents
    )


def test_resource_root_is_the_project_root_from_a_checkout(monkeypatch) -> None:
    monkeypatch.delattr(sys, "_MEIPASS", raising=False)
    assert resource_root() == PROJECT_ROOT


def test_resource_root_follows_the_bundle_when_frozen(monkeypatch, tmp_path) -> None:
    monkeypatch.setattr(sys, "_MEIPASS", str(tmp_path / "bundle"), raising=False)
    assert resource_root() == tmp_path / "bundle"
    assert resource_root() != PROJECT_ROOT


def test_the_generated_spec_collects_vendor_graph_modules() -> None:
    """The frozen graph code is collected as imports, not a vendor data tree.

    ``ControlledTradingAgentsGraphRunner`` puts this directory on ``sys.path``,
    while the Windows build spec collects the ``tradingagents`` modules into
    the archive. Requiring ``vendor/`` as spec data would reject the build's
    actual packaging strategy.
    """
    vendor = resource_root() / "vendor"
    assert vendor.is_dir(), "the checkout must contain vendor/"
    assert (vendor / "tradingagents").is_dir()
    assert _spec_collects_submodules("tradingagents"), (
        "the generated spec must collect the graph package into the frozen archive"
    )


def test_the_spec_ships_static_under_the_package_name_the_handler_uses() -> None:
    """``web.ROOT`` is module-relative, so the datas destination must match it.

    This is the lookup that already worked in a bundle; the test exists so a
    future move of ``static`` out of the package, or a rename of the datas
    destination, is caught rather than discovered in a frozen build.
    """
    assert web.ROOT.name == "static"
    assert web.ROOT.parent == Path(web.__file__).parent
    package_name = Path(web.__file__).parent.name
    assert f"{package_name}/static" in {destination for _source, destination in _spec_datas()}


def test_the_vendor_root_is_put_on_sys_path_from_the_bundle(monkeypatch, tmp_path) -> None:
    """The runner must accept a bundle-resolved vendor root, not just a checkout."""
    from aq_next.research.controlled_graph import ControlledTradingAgentsGraphRunner
    from aq_next.persistence.profile_lease import ProfileLease

    bundle = tmp_path / "bundle"
    (bundle / "vendor" / "tradingagents").mkdir(parents=True)
    profile = tmp_path / "profile"
    lease = ProfileLease.acquire(profile)
    monkeypatch.setattr(sys, "_MEIPASS", str(bundle), raising=False)
    monkeypatch.setattr(sys, "path", list(sys.path))
    try:
        runner = ControlledTradingAgentsGraphRunner(
            resource_root() / "vendor", capability=object(), profile=profile,
            profile_lease=lease,
        )
        assert str((bundle / "vendor").resolve()) in sys.path
        assert runner is not None
    finally:
        lease.close()


def test_no_resource_lookup_escapes_the_bundle_for_the_shipped_trees() -> None:
    """Guard the shipped trees specifically, not every lookup in the tree.

    ``data/imports/market_snapshots`` and the appcontainer test directory still
    resolve outside a bundle.  They are recorded in the evidence file rather
    than silently changed, because both need a product decision (a writable
    import location, and a test-only path).  This test fails if a *shipped*
    tree starts escaping.
    """
    for relative in ("aq_next/static",):
        shipped = _shipped_under(relative)
        assert shipped, f"{relative} is not shipped by the spec"
        for destination in shipped:
            assert not Path(destination).is_absolute()
            assert ".." not in Path(destination).parts
    assert _spec_collects_submodules("tradingagents")


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(pytest.main([__file__, "-q"]))
