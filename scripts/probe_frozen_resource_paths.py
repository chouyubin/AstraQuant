"""Measure every ``__file__``-anchored resource root against the frozen layout.

The audit round claimed "no ``_MEIPASS`` anywhere, therefore the frozen build
cannot locate its resources".  That conclusion was inferred from a grep.  This
probe measures instead:

* how PyInstaller reports a frozen module path,
* where each resource expression resolves in a checkout and in a bundle,
* whether the resolved bundle-relative path is actually shipped by the spec's
  ``datas`` map.

The frozen rule is not assumed.  It is read from the installed PyInstaller
loader, ``PyInstaller/loader/pyimod02_importers.py``:

* ``PyiFrozenLoader.__init__`` (line 424) sets ``self.path`` to
  ``<_MEIPASS>/<pkg>/<mod>.py`` for modules and
  ``<_MEIPASS>/<pkg>/__init__.py`` for packages (lines 416 and 418), and
  ``find_spec`` uses that as the spec origin, so ``__file__`` becomes it.
* ``_fixup_frozen_stdlib`` (line 725) uses ``.pyc`` only for Python's own
  frozen stdlib modules, which this project does not import from ``aq_next``.

Run from the project root::

    .venv/Scripts/python.exe scripts/probe_frozen_resource_paths.py
"""

from __future__ import annotations

import ast
from pathlib import Path
import sys

PROJECT_ROOT = Path(__file__).resolve().parents[1]
SOURCE_ROOT = PROJECT_ROOT / "src"
SPEC_PATH = PROJECT_ROOT / "AstraQuant-Next-Simulation-x64.spec"

# An absolute anchor, so a lookup that walks *above* the bundle is detectable.
# With a relative anchor the ``parents[N]`` walk collapses at the filesystem
# root and an escaping lookup would look like a path inside the bundle.
MEIPASS = Path("C:/__bundle__/__MEIPASS__")

SOURCE = "source"
FROZEN = "frozen"


def spec_datas(spec_path: Path) -> tuple[tuple[str, str], ...]:
    """Read the ``datas`` argument of the spec's ``Analysis(...)`` call."""
    tree = ast.parse(spec_path.read_text(encoding="utf-8"))
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        if not (isinstance(node.func, ast.Name) and node.func.id == "Analysis"):
            continue
        for keyword in node.keywords:
            if keyword.arg != "datas":
                continue
            return tuple(
                (element.elts[0].value, element.elts[1].value)
                for element in keyword.value.elts
            )
    return ()


def frozen_file(module: Path) -> Path:
    """The ``__file__`` PyInstaller reports for ``module`` in a onefile bundle."""
    relative = module.relative_to(SOURCE_ROOT)
    return MEIPASS / relative.parent / (relative.stem + ".py")


def resolve(node: ast.AST, module: Path, mode: str) -> Path | None:
    """Resolve a resource path expression as ``module`` sees it in ``mode``."""
    if isinstance(node, ast.Call):
        func = node.func
        if isinstance(func, ast.Name) and func.id == "Path" and len(node.args) == 1:
            return resolve(node.args[0], module, mode)
        if isinstance(func, ast.Name) and func.id == "resource_root":
            return PROJECT_ROOT if mode == SOURCE else MEIPASS
        if isinstance(func, ast.Attribute) and func.attr == "resolve":
            return resolve(func.value, module, mode)
        return None
    if isinstance(node, ast.Name) and node.id == "__file__":
        return module if mode == SOURCE else frozen_file(module)
    if isinstance(node, ast.Attribute) and node.attr == "parent":
        base = resolve(node.value, module, mode)
        return base.parent if base is not None else None
    if (
        isinstance(node, ast.Subscript)
        and isinstance(node.value, ast.Attribute)
        and node.value.attr == "parents"
    ):
        base = resolve(node.value.value, module, mode)
        if base is None:
            return None
        index = node.slice
        if not (isinstance(index, ast.Constant) and isinstance(index.value, int)):
            return None
        for _ in range(index.value + 1):
            base = base.parent
        return base
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Div):
        left = resolve(node.left, module, mode)
        if left is None:
            return None
        if isinstance(node.right, ast.Constant) and isinstance(node.right.value, str):
            return left / node.right.value
        right = resolve(node.right, module, mode)
        return left / right if right is not None else None
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return Path(node.value)
    return None


def mentions_resource_anchor(node: ast.AST) -> bool:
    for inner in ast.walk(node):
        if isinstance(inner, ast.Name) and inner.id == "__file__":
            return True
        if isinstance(inner, ast.Name) and inner.id == "resource_root":
            return True
    return False


def verdict(bundle_path: Path, datas: tuple[tuple[str, str], ...]) -> str:
    if bundle_path != MEIPASS and MEIPASS not in bundle_path.parents:
        return "ESCAPES_BUNDLE"
    relative = bundle_path.relative_to(MEIPASS)
    for _source, destination in datas:
        destination_path = Path(destination)
        if relative == destination_path or destination_path in relative.parents:
            return "OK"
    return "NOT_IN_DATAS"


def main() -> int:
    datas = spec_datas(SPEC_PATH)
    print(f"spec: {SPEC_PATH.name}")
    print(f"frozen __file__ rule: {MEIPASS}/<package>/<module>.py  (PyInstaller loader line 424)")
    print("spec datas (source -> bundle destination)")
    for source, destination in datas:
        print(f"  {source}\n    -> {destination}")
    print()

    rows = []
    for module in sorted(SOURCE_ROOT.rglob("*.py")):
        tree = ast.parse(module.read_text(encoding="utf-8"))
        nested = {
            id(inner)
            for outer in ast.walk(tree)
            if isinstance(outer, ast.BinOp)
            for inner in ast.walk(outer)
            if isinstance(inner, ast.BinOp) and inner is not outer
        }
        for node in ast.walk(tree):
            if not isinstance(node, ast.BinOp) or not mentions_resource_anchor(node):
                continue
            # Report only the outermost join of each expression; the inner
            # joins are prefixes of the same lookup, not separate resources.
            if id(node) in nested:
                continue
            source_path = resolve(node, module, SOURCE)
            bundle_path = resolve(node, module, FROZEN)
            if source_path is None or bundle_path is None:
                continue
            rows.append(
                (
                    str(module.relative_to(PROJECT_ROOT)),
                    node.lineno,
                    source_path,
                    bundle_path,
                    verdict(bundle_path, datas),
                )
            )

    width = max((len(row[0]) for row in rows), default=10)
    header = f"{'module'.ljust(width)}  line  verdict         source (exists)              bundle"
    print(header)
    print("-" * len(header))
    for module_name, lineno, source_path, bundle_path, result in rows:
        try:
            shown_source = str(source_path.relative_to(PROJECT_ROOT))
        except ValueError:
            shown_source = str(source_path)
        exists = "yes" if source_path.exists() else "NO "
        print(
            f"{module_name.ljust(width)}  {lineno:>4}  {result:<15} "
            f"{shown_source} ({exists})  ->  {bundle_path}"
        )

    print()
    for result in ("OK", "NOT_IN_DATAS", "ESCAPES_BUNDLE"):
        count = sum(1 for row in rows if row[4] == result)
        print(f"{result}: {count}")
    print(f"total: {len(rows)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
