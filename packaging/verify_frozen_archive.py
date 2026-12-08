"""Check frozen resources, with an explicit static-only development mode."""

from __future__ import annotations

import argparse
import json
from pathlib import Path, PurePosixPath
import subprocess
import sys
import tempfile
from typing import Iterable

from PyInstaller.archive.readers import CArchiveReader


REQUIRED_MEMBERS = (
    "py_mini_racer/mini_racer.dll",
    "py_mini_racer/icudtl.dat",
)


def missing_required_members(member_names: Iterable[str]) -> tuple[str, ...]:
    """Return required members absent from the exact paths PyMiniRacer opens."""
    names = {str(name).replace("\\", "/") for name in member_names}
    return tuple(name for name in REQUIRED_MEMBERS if name not in names)


def declared_archive_members(workspace: Path) -> tuple[set[str], set[str]]:
    # Use the same reviewed declaration and target mapping as the developer
    # spec. Reading the declaration does not snapshot or hash source contents.
    import freeze_source as source

    root = source._project_root(workspace)
    return _archive_members(source._read_release_manifest(root)["paths"])


def frozen_archive_members(manifest: Path) -> tuple[set[str], set[str]]:
    import freeze_source as source

    payload = json.loads(manifest.read_text(encoding="utf-8-sig"))
    paths = [source._relative(entry["path"]) for entry in payload["source_files"]]
    if PurePosixPath("src/aq_next/desktop.py") not in paths:
        raise ValueError("frozen source manifest is missing the desktop entrypoint")
    return _archive_members(paths)


def _archive_members(paths: Iterable[PurePosixPath]) -> tuple[set[str], set[str]]:
    import freeze_source as source

    resources: set[str] = set()
    modules: set[str] = set()
    for relative in paths:
        parts = relative.parts
        if source._is_static_resource(relative):
            resources.add(PurePosixPath(*parts[1:]).as_posix())
        elif relative.suffix == ".py" and parts[0] in {"src", "vendor"}:
            module_parts = list(parts[1:])
            module_parts[-1] = relative.stem
            if module_parts[-1] == "__init__":
                module_parts.pop()
            if module_parts and all(part.isidentifier() for part in module_parts):
                modules.add(".".join(module_parts))
    return resources, modules


def verify_declared_members(
    archive, archive_names: dict[str, str], declared_members: tuple[set[str], set[str]],
) -> None:
    resources, modules = declared_members
    missing_resources = sorted(resources - archive_names.keys())
    if missing_resources:
        raise RuntimeError("frozen executable is missing declared resource: " + missing_resources[0])
    embedded_modules: set[str] = set()
    for name, entry in archive.toc.items():
        if entry[-1] == "z":
            embedded_modules.update(archive.open_embedded_archive(name).toc)
    missing_modules = modules - embedded_modules
    # PyInstaller may place the actual executable entry solely in the outer
    # script archive. Do not treat arbitrary same-stem scripts as modules.
    desktop_entry = archive_names.get("desktop")
    if desktop_entry is not None and archive.toc[desktop_entry][-1] == "s":
        missing_modules.discard("aq_next.desktop")
    if missing_modules:
        raise RuntimeError("frozen executable is missing declared module: " + sorted(missing_modules)[0])


QA_RUNTIME_HOOK_MEMBER = "qa_runtime_hook"
SSL_CA_BUNDLE_MEMBER = "codex-rejected-cas.pem"
SSL_CA_RUNTIME_HOOK_MEMBER = "ssl_ca_runtime_hook"


def verify(
    executable: Path, *, declared_workspace: Path | None = None,
    frozen_source_manifest: Path | None = None,
    archive_only: bool = False, require_qa_runtime_hook: bool = False,
    require_ssl_ca_bundle: bool = False,
) -> None:
    if declared_workspace is not None and frozen_source_manifest is not None:
        raise ValueError("select one source declaration for archive verification")
    if (archive_only and declared_workspace is None and frozen_source_manifest is None
            and not require_qa_runtime_hook and not require_ssl_ca_bundle):
        raise ValueError("archive-only verification requires the declared workspace")
    archive = CArchiveReader(str(executable))
    archive_names = {str(name).replace("\\", "/"): str(name) for name in archive.toc}
    if require_qa_runtime_hook and QA_RUNTIME_HOOK_MEMBER not in archive_names:
        raise RuntimeError("QA frozen executable is missing its early runtime isolation hook")
    if require_ssl_ca_bundle:
        # The interpreter this workspace ships (a locally patched ssl.py) loads
        # its CA allow-list from os.path.dirname(ssl.__file__).  Inside a
        # one-file build that directory is base_library.zip, so both the bundle
        # and the hook that realigns ssl.__file__ must be present or the frozen
        # application raises FileNotFoundError in create_default_context().
        for member in (SSL_CA_BUNDLE_MEMBER, SSL_CA_RUNTIME_HOOK_MEMBER):
            if member not in archive_names:
                raise RuntimeError(
                    "frozen executable is missing the SSL CA bundle member: " + member
                )
    missing = missing_required_members(archive_names)
    if missing:
        raise RuntimeError(
            "frozen executable is missing required py_mini_racer archive "
            "members: " + ", ".join(missing)
        )

    if declared_workspace is not None:
        verify_declared_members(archive, archive_names, declared_archive_members(declared_workspace))
    elif frozen_source_manifest is not None:
        verify_declared_members(archive, archive_names, frozen_archive_members(frozen_source_manifest))
    if archive_only:
        # Read/decompress required binary members without extracting a source
        # tree, loading a DLL, starting the app or rerunning the runtime probe.
        for name in REQUIRED_MEMBERS:
            if not archive.extract(archive_names[name]):
                raise RuntimeError("frozen executable contains empty required member: " + name)
        return

    # Validate not just the TOC names, but that the shipped bytes can be
    # extracted at the paths py_mini_racer/_dll.py expects and loaded.
    with tempfile.TemporaryDirectory(prefix="aq-frozen-mini-racer-") as temp_dir:
        root = Path(temp_dir)
        for name in REQUIRED_MEMBERS:
            target = root.joinpath(*name.split("/"))
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(archive.extract(archive_names[name]))

        probe = (
            "import sys; "
            "sys._MEIPASS = sys.argv[1]; "
            "from py_mini_racer import MiniRacer; "
            "result = MiniRacer().eval('1 + 1'); "
            "raise SystemExit(0 if result == 2 else 3)"
        )
        result = subprocess.run(
            [sys.executable, "-c", probe, str(root)],
            capture_output=True,
            text=True,
            check=False,
        )
        if result.returncode != 0:
            raise RuntimeError(
                "MiniRacer resource-load probe failed "
                f"(exit {result.returncode}): {result.stderr.strip()}"
            )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--executable", required=True, type=Path)
    declaration = parser.add_mutually_exclusive_group()
    declaration.add_argument("--declared-workspace", type=Path)
    declaration.add_argument("--frozen-source-manifest", type=Path)
    parser.add_argument("--archive-only", action="store_true")
    parser.add_argument("--require-qa-runtime-hook", action="store_true")
    parser.add_argument("--require-ssl-ca-bundle", action="store_true")
    args = parser.parse_args()
    if (args.archive_only and args.declared_workspace is None and args.frozen_source_manifest is None
            and not args.require_qa_runtime_hook and not args.require_ssl_ca_bundle):
        parser.error("--archive-only requires --declared-workspace or --frozen-source-manifest")
    verify(
        args.executable, declared_workspace=args.declared_workspace,
        frozen_source_manifest=args.frozen_source_manifest,
        archive_only=args.archive_only,
        require_qa_runtime_hook=args.require_qa_runtime_hook,
        require_ssl_ca_bundle=args.require_ssl_ca_bundle,
    )
    print("FROZEN_PY_MINI_RACER_ASSETS=PASS")
    if args.declared_workspace is not None or args.frozen_source_manifest is not None:
        print("FROZEN_DECLARED_MEMBERS=PASS")
    if args.require_qa_runtime_hook:
        print("FROZEN_QA_RUNTIME_HOOK=PASS")
    if args.require_ssl_ca_bundle:
        print("FROZEN_SSL_CA_BUNDLE=PASS")
    print("FROZEN_ARCHIVE_ONLY=PASS" if args.archive_only else "FROZEN_PY_MINI_RACER_PROBE=PASS")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
