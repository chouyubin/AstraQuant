"""Check a packaged artifact against its declared source and current bytes.

File modification time is not evidence of which source a build contains: a copy
can be touched, and a build directory can be re-created without its inputs
changing.  The build manifest records, per artifact, the git commit it was built
from and the sha256 of every source file that went into it, so the delta can be
computed exactly. Explicit WORKSPACE builds bind their source snapshot rather
than claiming dirty and untracked files belong to the recorded Git commit.
An exit code of zero means the checked artifact matches the current source;
it does not constitute product, provider or native-window acceptance.

Run from the project root::

    .venv/Scripts/python.exe scripts/check_artifact_freshness.py
    .venv/Scripts/python.exe scripts/check_artifact_freshness.py --build-id <id>
"""

from __future__ import annotations

import argparse
import hashlib
import importlib.util
import json
from pathlib import Path
import subprocess
import sys

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DIST = PROJECT_ROOT / "dist"


def workspace_source_set_matches(data: dict, paths: list[str]) -> bool:
    """Use the producer's read-only policy parser and complete source inventory."""
    producer_path = Path(__file__).resolve().parents[1] / "packaging/freeze_source.py"
    spec = importlib.util.spec_from_file_location("aq_artifact_freeze_source", producer_path)
    producer = importlib.util.module_from_spec(spec)
    try:
        spec.loader.exec_module(producer)
        policy = producer._read_release_manifest(PROJECT_ROOT)
        current = producer._workspace_paths(PROJECT_ROOT, policy["paths"])
        return (data.get("release_manifest_path") == policy["path"]
                and data.get("release_manifest_sha256") == policy["sha256"]
                and paths == [path.as_posix() for path in current])
    except (OSError, ValueError, subprocess.CalledProcessError):
        return False


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def sha256_bytes(payload: bytes) -> str:
    return hashlib.sha256(payload).hexdigest()


def git(*args: str) -> bytes:
    return subprocess.run(
        ["git", *args], cwd=PROJECT_ROOT, check=True, capture_output=True
    ).stdout


def load_manifest(manifest_path: Path) -> dict:
    """Read a build manifest.

    Some manifests were written with a UTF-8 BOM, so plain ``utf-8`` raises and a
    naive sweep would silently skip them.  ``utf-8-sig`` accepts both, and
    anything that still fails is reported rather than dropped.
    """
    return json.loads(manifest_path.read_text(encoding="utf-8-sig"))


def manifests() -> tuple[list[tuple[str, Path]], list[tuple[Path, str]]]:
    """Return ``(readable, unreadable)`` manifest lists."""
    readable: list[tuple[str, Path]] = []
    unreadable: list[tuple[Path, str]] = []
    for manifest_path in DIST.glob("*/build-manifest.json"):
        try:
            data = load_manifest(manifest_path)
        except (OSError, json.JSONDecodeError) as exc:
            unreadable.append((manifest_path, type(exc).__name__))
            continue
        build_id = data.get("build_id")
        if build_id:
            readable.append((build_id, manifest_path))
        else:
            unreadable.append((manifest_path, "no build_id"))
    return sorted(readable), sorted(unreadable)


def newest() -> tuple[str, Path]:
    readable, unreadable = manifests()
    for path, reason in unreadable:
        print(f"WARNING: unreadable manifest {path.relative_to(PROJECT_ROOT)} ({reason})")
    if not readable:
        raise SystemExit("no readable build manifests under dist/")
    return readable[-1]


def report(build_id: str, manifest_path: Path, *, verbose: bool) -> int:
    data = load_manifest(manifest_path)
    build_dir = manifest_path.parent
    executable = build_dir / data["executable"]
    head = git("rev-parse", "HEAD").decode().strip()
    recorded_head = data["git_head"]
    origin = data.get("source_origin", "GIT_COMMIT")
    valid_origin = origin in {"GIT_COMMIT", "WORKSPACE"}

    print(f"build_id      : {data['build_id']}")
    print(f"directory     : {build_dir.relative_to(PROJECT_ROOT)}")
    print(f"git_head      : {recorded_head}")
    print(f"  subject     : {git('log', '--oneline', '-1', recorded_head).decode().strip()}")
    print(f"current HEAD  : {head}")
    print(f"source origin : {origin}")

    ancestor = subprocess.run(
        ["git", "merge-base", "--is-ancestor", recorded_head, "HEAD"], cwd=PROJECT_ROOT
    ).returncode == 0
    if not ancestor:
        print("  relation    : NOT an ancestor of HEAD (diverged history)")
    else:
        distance = int(git("rev-list", "--count", f"{recorded_head}..HEAD").decode().strip())
        print(f"  relation    : ancestor of HEAD, {distance} commit(s) behind")

    executable_matches = False
    if executable.is_file():
        actual = sha256_file(executable)
        declared = data["sha256"].lower()
        executable_matches = actual == declared
        print(f"executable    : {executable.name}")
        print(f"  manifest sha: {declared}")
        print(f"  actual   sha: {actual}")
        print(f"  hash match  : {actual == declared}")
        if data["sha256"] != declared:
            print(f"  NOTE        : manifest stores the digest as {data['sha256']!r} (not lowercase)")
    else:
        print(f"executable    : MISSING ({executable.name})")

    print(f"gates         : user_paper_uat={data.get('user_paper_uat')} "
          f"real_provider={data.get('real_provider')} native_ui={data.get('native_ui')}")

    files = data.get("source_files", [])
    recorded_digest = data.get("source_manifest_sha256")
    canonical = json.dumps(files, ensure_ascii=False, separators=(",", ":"), sort_keys=True).encode("utf-8")
    snapshot_matches = bool(files) and (
        sha256_bytes(canonical) == recorded_digest
        if recorded_digest is not None else origin == "GIT_COMMIT"
    )
    paths = [entry["path"] for entry in files]
    snapshot_matches = snapshot_matches and len(paths) == len(set(paths))
    policy_matches = origin != "WORKSPACE" or workspace_source_set_matches(data, paths)
    consistent = 0
    inconsistent = []
    changed_since = []
    missing = []
    for entry in files:
        path = PROJECT_ROOT / entry["path"]
        recorded = entry["sha256"].lower()
        if origin == "GIT_COMMIT":
            try:
                blob = git("show", f"{recorded_head}:{entry['path']}")
            except subprocess.CalledProcessError:
                inconsistent.append((entry["path"], "absent at recorded commit"))
            else:
                if sha256_bytes(blob) == recorded:
                    consistent += 1
                else:
                    inconsistent.append((entry["path"], "manifest hash != recorded commit"))
        if not path.is_file():
            missing.append(entry["path"])
            continue
        if sha256_file(path) != recorded:
            changed_since.append(entry["path"])

    print()
    print(f"source files  : {len(files)} recorded")
    print(f"  source snapshot digest and paths     : {snapshot_matches}")
    if origin == "GIT_COMMIT":
        print(f"  manifest matches the recorded commit : {consistent}/{len(files)}")
    elif origin == "WORKSPACE":
        print("  commit comparison                    : N/A (explicit workspace snapshot)")
        print(f"  current release policy and file set  : {policy_matches}")
    print(f"  manifest inconsistencies             : {len(inconsistent)}")
    for path, reason in inconsistent[:20]:
        print(f"    {path}: {reason}")
    print(f"  changed since recorded snapshot      : {len(changed_since)}")
    for path in changed_since[:40]:
        print(f"    {path}")
    if len(changed_since) > 40:
        print(f"    ... and {len(changed_since) - 40} more")
    print(f"  absent from the working tree         : {len(missing)}")
    if verbose:
        for path in missing:
            print(f"    {path}")

    companion_errors = []
    companions = data.get("companions", [])
    if origin == "WORKSPACE" and len(companions) != 1:
        companion_errors.append("missing declared license companion")
    for entry in companions:
        if entry.get("path") != "TRADINGAGENTS-LICENSE.txt" or entry.get("source_path") != "vendor/TRADINGAGENTS-LICENSE":
            companion_errors.append("unexpected companion declaration")
            continue
        license_path = build_dir / entry["path"]
        if not license_path.is_file() or sha256_file(license_path) != entry.get("sha256"):
            companion_errors.append("license companion missing or changed")
    for reason in companion_errors:
        print(f"  companion error                      : {reason}")

    current = (valid_origin and executable_matches and snapshot_matches and policy_matches
               and not inconsistent and not changed_since and not missing and not companion_errors)
    print(f"ARTIFACT_SOURCE_MATCH={'PASS' if current else 'FAIL'}")
    return 0 if current else 1


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--build-id", help="manifest to inspect; defaults to the newest")
    parser.add_argument("--list", action="store_true", help="list every manifest and exit")
    parser.add_argument("--verbose", action="store_true")
    args = parser.parse_args()

    if args.list:
        readable, unreadable = manifests()
        for build_id, manifest_path in readable:
            print(build_id, manifest_path.relative_to(PROJECT_ROOT))
        for manifest_path, reason in unreadable:
            print("UNREADABLE", manifest_path.relative_to(PROJECT_ROOT), reason)
        return 0

    if args.build_id:
        readable, _unreadable = manifests()
        match = [(b, p) for b, p in readable if b == args.build_id]
        if not match:
            raise SystemExit(f"no manifest with build_id {args.build_id!r}")
        build_id, manifest_path = match[0]
    else:
        build_id, manifest_path = newest()
    return report(build_id, manifest_path, verbose=args.verbose)


if __name__ == "__main__":
    sys.exit(main())
