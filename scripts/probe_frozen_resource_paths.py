"""Offline GitCommit source-set and static resource-path probe.

Reuse the Windows freeze selection and declaration checks without invoking
the Windows output guard, PyInstaller, a built executable or any provider.
The PowerShell recipe generates its spec; a pre-existing .spec is not input.
"""
from __future__ import annotations

import argparse
import ast
from collections import Counter
from pathlib import Path, PurePosixPath
import re
import sys

PROJECT_ROOT = Path(__file__).resolve().parents[1]
SOURCE_ROOT = PROJECT_ROOT / "src"
PACKAGING_ROOT = PROJECT_ROOT / "packaging"
sys.path.insert(0, str(PACKAGING_ROOT))
import freeze_source as source

# An absolute anchor, so a lookup that walks *above* the bundle is detectable.
# With a relative anchor the ``parents[N]`` walk collapses at the filesystem
# root and an escaping lookup would look like a path inside the bundle.
MEIPASS = Path("/__bundle__/__MEIPASS__")

SOURCE = "source"
FROZEN = "frozen"


def shipped_static_paths(paths, recipe):
    app_mapping = re.search(
        r"""--add-data "\$\(Join-Path \$aqFrozenSource '([^']+)'\);([^"]+)" """.rstrip(), recipe,
    )
    if not app_mapping or "^vendor/(.+/static/.+)$" not in recipe:
        raise ValueError("FROZEN_RESOURCE_BUILD_MAPPING_UNRECOGNIZED")
    app_source = PurePosixPath("src", app_mapping[1].replace("\\", "/"))
    app_destination = PurePosixPath(app_mapping[2])
    result = {}
    for path in paths:
        if not source._is_static_resource(path):
            continue
        if path.is_relative_to(app_source):
            target = app_destination / path.relative_to(app_source)
        elif path.parts[0] == "vendor":
            target = PurePosixPath(*path.parts[1:])
        else:
            raise ValueError(f"FROZEN_STATIC_MAPPING_MISSING:{path}")
        result[path] = target
    return result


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


def verdict(source_path: Path, bundle_path: Path, shipped: set[Path]) -> str:
    relative_source = source_path.relative_to(PROJECT_ROOT) if source_path.is_relative_to(PROJECT_ROOT) else source_path
    # Source-only build/config paths are not static assets. Keep them visible
    # in the table without treating a modeled resource match as an EXE test.
    is_static = "static" in relative_source.parts
    if not is_static:
        return "SOURCE_ONLY_OR_UNMODELED"
    if bundle_path != MEIPASS and MEIPASS not in bundle_path.parents:
        return "ESCAPES_BUNDLE"
    return "OK" if bundle_path.relative_to(MEIPASS) in shipped else "NOT_IN_DATAS"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--since", help="verify every added/changed src/aq_next path since this Git revision")
    args = parser.parse_args()
    head = source.git(PROJECT_ROOT, "rev-parse", "--verify", "HEAD^{commit}").decode().strip()
    files = source._freeze_commit(PROJECT_ROOT, head)
    policy = source._read_committed_release_manifest(PROJECT_ROOT, head, None)
    selected = {path for path, _ in files}
    source._assert_release_paths(policy["paths"], list(selected))
    guard = source._source_guard(files, include_hashes=False)
    recipe = source.git(PROJECT_ROOT, "show", f"{head}:packaging/build_windows.ps1").decode()
    archive_resources = shipped_static_paths(selected, recipe)
    shipped = set()
    for resource in archive_resources.values():
        path = Path(resource.as_posix())
        shipped.add(path)
        shipped.update(path.parents)
    print(f"commit: {head}")
    print(f"FROZEN_SOURCE_SELECTION=PASS declared={len(policy['paths'])} selected={len(selected)}"
          f" python={sum(path.suffix == '.py' for path in selected)} static={len(archive_resources)}"
          f" text_scanned={guard['scanned_file_count']} secret_findings={guard['findings']}")
    if args.since:
        changed = [PurePosixPath(name.decode()) for name in source.git(
            PROJECT_ROOT, "diff", "--name-only", "--no-renames", "--diff-filter=ACMRTUXB", "-z",
            args.since, head, "--", "src/aq_next/",
        ).split(b"\0") if name]
        missing = set(changed) - selected
        if not changed and args.since != head:
            print("FROZEN_CHANGED_PATHS: selected revision range changed no production files.")
        for path in changed:
            print(f"  {'MISSING' if path in missing else 'SELECTED'} {path}")
        print(f"FROZEN_CHANGED_PATHS={'FAIL' if missing else 'PASS'} total={len(changed)} missing={len(missing)}")
        if missing:
            return 1
    print("static source mapping: packaging/build_windows.ps1 + packaging/release-sources.json")
    rows = []
    for relative, data in files:
        if relative.suffix != ".py" or relative.parts[0] != "src":
            continue
        module = PROJECT_ROOT.joinpath(*relative.parts)
        tree = ast.parse(data.decode("utf-8"))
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
                    verdict(source_path, bundle_path, shipped),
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
    counts = Counter(row[4] for row in rows)
    for result in ("OK", "NOT_IN_DATAS", "ESCAPES_BUNDLE", "SOURCE_ONLY_OR_UNMODELED"):
        print(f"{result}: {counts[result]}")
    passed = bool(counts["OK"]) and not (counts["NOT_IN_DATAS"] or counts["ESCAPES_BUNDLE"])
    print(f"FROZEN_RESOURCE_PATHS={'PASS' if passed else 'FAIL'} static analysis only")
    return 0 if passed else 1


if __name__ == "__main__":
    sys.exit(main())
