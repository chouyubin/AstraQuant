"""The opt-in workspace build freezes only reviewed, guarded product paths."""
from __future__ import annotations

import hashlib
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys

import pytest


ROOT = Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location(
    "freeze_workspace_source", ROOT / "packaging/freeze_source.py",
)
module = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(module)

DESKTOP = "src/aq_next/desktop.py"
LICENSE = "vendor/TRADINGAGENTS-LICENSE"


def git(root: Path, *args: str, input_bytes: bytes | None = None) -> bytes:
    return subprocess.run(
        ["git", "-C", str(root), *args], input=input_bytes, check=True,
        capture_output=True,
    ).stdout.strip()


def write_release_manifest(repo: Path, *extra_paths: str) -> Path:
    path = repo / "packaging/release-sources.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    body = {
        "schema_version": 1,
        "paths": sorted({DESKTOP, LICENSE, *extra_paths}),
        "license_companions": [{
            "source": LICENSE,
            "output": "TRADINGAGENTS-LICENSE.txt",
        }],
    }
    path.write_text(json.dumps(body, indent=2) + "\n", encoding="utf-8")
    return path


def repo_with_entrypoint(tmp_path: Path) -> tuple[Path, Path]:
    repo = tmp_path / "repo"
    repo.mkdir()
    git(repo, "init", "-q")
    entry = repo / DESKTOP
    entry.parent.mkdir(parents=True)
    entry.write_text("print('committed')\n", encoding="utf-8")
    license_path = repo / LICENSE
    license_path.parent.mkdir(parents=True)
    license_path.write_text("Apache License test fixture\n", encoding="utf-8")
    git(repo, "add", "src", "vendor")
    git(
        repo, "-c", "user.name=Build Test", "-c",
        "user.email=build@example.invalid", "commit", "-qm", "source",
    )
    (repo / "build").mkdir()
    write_release_manifest(repo)
    return repo, entry


def frozen_target(repo: Path, name: str = "frozen") -> Path:
    return repo / "build" / name


def manifest_digest(entries: list[dict]) -> str:
    canonical = json.dumps(
        entries, ensure_ascii=False, separators=(",", ":"), sort_keys=True,
    ).encode("utf-8")
    return hashlib.sha256(canonical).hexdigest()


def test_workspace_freeze_includes_only_declared_dirty_and_untracked_code(tmp_path: Path):
    repo, entry = repo_with_entrypoint(tmp_path)
    deleted = repo / "src/aq_next/deleted.py"
    deleted.write_text("obsolete = True\n", encoding="utf-8")
    git(repo, "add", "src/aq_next/deleted.py")
    git(
        repo, "-c", "user.name=Build Test", "-c",
        "user.email=build@example.invalid", "commit", "-qm", "deleted source",
    )
    deleted.unlink()
    entry.write_text("print('reviewed dirty edit')\n", encoding="utf-8")
    prototype = repo / "src/aq_next/new_feature.py"
    prototype.write_text("enabled = True\n", encoding="utf-8")
    (repo / ".gitignore").write_text("src/aq_next/ignored_secret.py\n", encoding="utf-8")
    ignored = repo / "src/aq_next/ignored_secret.py"
    ignored.write_text("token = 'not-for-delivery'\n", encoding="utf-8")
    (repo / "src/aq_next/profile.json").write_text('{"token":"not-source"}', encoding="utf-8")
    (repo / "src/aq_next/local.secret").write_text("not-source", encoding="utf-8")
    (repo / "outside.py").write_text("excluded = True\n", encoding="utf-8")
    policy = write_release_manifest(repo, "src/aq_next/new_feature.py")

    destination = frozen_target(repo)
    snapshot = module.freeze(repo, destination, "workspace")

    assert snapshot["source_origin"] == "WORKSPACE"
    assert snapshot["git_head"] == git(repo, "rev-parse", "HEAD").decode()
    assert snapshot["release_manifest_sha256"] == hashlib.sha256(policy.read_bytes()).hexdigest()
    assert snapshot["source_guard"]["findings"] == 0
    assert snapshot["source_guard"]["scanned_file_count"] == 2
    assert (destination / "aq_next/desktop.py").read_bytes() == entry.read_bytes()
    assert (destination / "aq_next/new_feature.py").read_bytes() == prototype.read_bytes()
    assert (destination / "vendor/TRADINGAGENTS-LICENSE").exists()
    assert not (destination / "aq_next/profile.json").exists()
    assert not (destination / "aq_next/deleted.py").exists()
    assert not (destination / "aq_next/ignored_secret.py").exists()
    assert snapshot["source_manifest_sha256"] == manifest_digest(snapshot["source_files"])
    assert {item["path"] for item in snapshot["source_files"]} == {
        DESKTOP, LICENSE, "src/aq_next/new_feature.py",
    }
    with pytest.raises(FileExistsError):
        module.freeze(repo, destination, "workspace")


def test_workspace_rejects_undeclared_resource_then_includes_it_when_reviewed(tmp_path: Path):
    repo, _ = repo_with_entrypoint(tmp_path)
    resource = repo / "src/aq_next/static/assets/required.json"
    resource.parent.mkdir(parents=True)
    resource.write_text('{"required":true}\n', encoding="utf-8")
    destination = frozen_target(repo)

    with pytest.raises(ValueError, match="BUILD_SOURCE_UNDECLARED_PATH:src/aq_next/static/assets/required.json"):
        module.freeze(repo, destination, "workspace")
    assert not destination.exists()

    write_release_manifest(repo, "src/aq_next/static/assets/required.json")
    snapshot = module.freeze(repo, destination, "workspace")
    assert (destination / "aq_next/static/assets/required.json").read_bytes() == resource.read_bytes()
    assert "src/aq_next/static/assets/required.json" in {
        item["path"] for item in snapshot["source_files"]
    }


def test_git_commit_mode_includes_committed_static_resource_and_license(tmp_path: Path):
    repo, _ = repo_with_entrypoint(tmp_path)
    resource = repo / "src/aq_next/static/assets/required.json"
    resource.parent.mkdir(parents=True)
    resource.write_text('{"version":"committed"}\n', encoding="utf-8")
    write_release_manifest(repo)
    git(repo, "add", "src/aq_next/static/assets/required.json", "packaging/release-sources.json")
    git(
        repo, "-c", "user.name=Build Test", "-c",
        "user.email=build@example.invalid", "commit", "-qm", "static resource",
    )
    committed = git(repo, "show", "HEAD:src/aq_next/static/assets/required.json") + b"\n"
    resource.write_text('{"version":"dirty"}\n', encoding="utf-8")

    destination = frozen_target(repo)
    policy = write_release_manifest(repo, "src/aq_next/static/assets/required.json")
    with pytest.raises(ValueError, match="BUILD_SOURCE_UNDECLARED_PATH:src/aq_next/static/assets/required.json"):
        module.freeze(repo, destination)
    assert not destination.exists()

    git(repo, "add", "packaging/release-sources.json")
    git(repo, "-c", "user.name=Build Test", "-c", "user.email=build@example.invalid",
        "commit", "-qm", "declare static resource")
    snapshot = module.freeze(repo, destination)

    assert snapshot["source_origin"] == "GIT_COMMIT"
    assert snapshot["release_manifest_sha256"] == hashlib.sha256(
        module.git(repo, "show", "HEAD:packaging/release-sources.json")
    ).hexdigest()
    assert (destination / "aq_next/static/assets/required.json").read_bytes() == committed
    assert (destination / "vendor/TRADINGAGENTS-LICENSE").exists()
    assert snapshot["license_companions"] == [{
        "source": LICENSE, "output": "TRADINGAGENTS-LICENSE.txt",
    }]

    policy = write_release_manifest(repo, "src/aq_next/static/assets/required.json", "src/aq_next/missing.py")
    git(repo, "add", policy.relative_to(repo).as_posix())
    git(repo, "-c", "user.name=Build Test", "-c", "user.email=build@example.invalid",
        "commit", "-qm", "declare missing file")
    bad_target = frozen_target(repo, "invalid")
    with pytest.raises(ValueError, match="BUILD_RELEASE_SOURCE_MISSING:src/aq_next/missing.py"):
        module.freeze(repo, bad_target)
    assert not bad_target.exists()


@pytest.mark.parametrize(
    ("name", "content", "kind", "secret"),
    [
        ("runtime_secret.py", "TOKEN = 'sensitive-value'\n", "HARDCODED_SECRET_LITERAL", "sensitive-value"),
        ("api_key.py", "OPENAI_API_KEY = 'sk-abcdefghijklmnopqrstuvwxyz'\n", "OPENAI_STYLE_TOKEN", "sk-abcdefghijklmnopqrstuvwxyz"),
        ("private_key.py", "KEY = '''-----BEGIN PRIVATE KEY-----\nabc\n'''\n", "PRIVATE_KEY", "abc"),
    ],
)
def test_workspace_secret_guard_fails_before_writing_without_echoing_value(
    tmp_path: Path, name: str, content: str, kind: str, secret: str,
):
    repo, _ = repo_with_entrypoint(tmp_path)
    relative = f"src/aq_next/{name}"
    (repo / relative).write_text(content, encoding="utf-8")
    write_release_manifest(repo, relative)
    destination = frozen_target(repo)

    with pytest.raises(ValueError) as error:
        module.freeze(repo, destination, "workspace")
    message = str(error.value)
    assert message == f"BUILD_SOURCE_SECRET_DETECTED:{relative}:{kind}"
    assert secret not in message
    assert not destination.exists()


def test_secret_store_implementation_name_is_not_a_secret_finding(tmp_path: Path):
    repo, _ = repo_with_entrypoint(tmp_path)
    relative = "src/aq_next/providers/secret_store.py"
    source = repo / relative
    source.parent.mkdir(parents=True)
    source.write_text(
        "def load_secret(reference):\n    return reference.read_from_os_store()\n",
        encoding="utf-8",
    )
    write_release_manifest(repo, relative)

    snapshot = module.freeze(repo, frozen_target(repo), "workspace")
    assert snapshot["source_guard"]["findings"] == 0


@pytest.mark.parametrize(
    ("body", "secret"),
    [
        ({"api_key": "synthetic-sensitive-value"}, "synthetic-sensitive-value"),
        ({"outer": [{"Access-Token": "nested-sensitive-value"}]}, "nested-sensitive-value"),
        ({"CLIENT_SECRET": ["array-sensitive-value"]}, "array-sensitive-value"),
    ],
)
def test_workspace_json_secret_keys_are_recursive_and_never_echo_values(
    tmp_path: Path, body: dict, secret: str,
):
    repo, _ = repo_with_entrypoint(tmp_path)
    relative = "src/aq_next/static/config.json"
    source = repo / relative
    source.parent.mkdir(parents=True)
    source.write_text(json.dumps(body, indent=2) + "\n", encoding="utf-8")
    write_release_manifest(repo, relative)
    destination = frozen_target(repo)

    with pytest.raises(ValueError) as error:
        module.freeze(repo, destination, "workspace")

    message = str(error.value)
    assert message == f"BUILD_SOURCE_SECRET_DETECTED:{relative}:JSON_SENSITIVE_KEY"
    assert secret not in message
    assert not destination.exists()


def test_workspace_json_secret_placeholder_is_allowed(tmp_path: Path):
    repo, _ = repo_with_entrypoint(tmp_path)
    relative = "src/aq_next/static/config.json"
    source = repo / relative
    source.parent.mkdir(parents=True)
    source.write_text('{"api-key":"placeholder"}\n', encoding="utf-8")
    write_release_manifest(repo, relative)

    snapshot = module.freeze(repo, frozen_target(repo), "workspace")

    assert snapshot["source_guard"]["findings"] == 0


@pytest.mark.parametrize("content", [
    '{"api_key":"duplicate-sensitive-value","api_key":"placeholder"}',
    '{"outer":[{"api_key":"duplicate-sensitive-value","api_key":"placeholder"}]}',
    '{"outer":{"api_key":"duplicate-sensitive-value"},"outer":{}}',
    '{"api_key":"duplicate-sensitive-value","api_\\u006bey":"placeholder"}',
    '{"label":"placeholder","label":"placeholder"}',
    '{"value":NaN}',
    '{"value":Infinity}',
    '{"value":-Infinity}',
])
def test_workspace_rejects_ambiguous_json_before_output(tmp_path: Path, content: str):
    repo, _ = repo_with_entrypoint(tmp_path)
    relative = "src/aq_next/static/config.json"
    source = repo / relative
    source.parent.mkdir(parents=True)
    source.write_text(content, encoding="utf-8")
    write_release_manifest(repo, relative)
    destination = frozen_target(repo)

    with pytest.raises(ValueError) as error:
        module.freeze(repo, destination, "workspace")

    assert str(error.value) == f"BUILD_SOURCE_JSON_INVALID:{relative}"
    assert "duplicate-sensitive-value" not in str(error.value)
    assert "duplicate-sensitive-value" not in str(error.value.__cause__)
    assert not destination.exists()


def test_workspace_invalid_json_fails_closed_before_writing(tmp_path: Path):
    repo, _ = repo_with_entrypoint(tmp_path)
    relative = "src/aq_next/static/config.json"
    source = repo / relative
    source.parent.mkdir(parents=True)
    source.write_text('{"api_key":', encoding="utf-8")
    write_release_manifest(repo, relative)
    destination = frozen_target(repo)

    with pytest.raises(ValueError, match=f"BUILD_SOURCE_JSON_INVALID:{relative}"):
        module.freeze(repo, destination, "workspace")
    assert not destination.exists()


def test_workspace_invalid_utf8_json_fails_closed_before_writing(tmp_path: Path):
    repo, _ = repo_with_entrypoint(tmp_path)
    relative = "src/aq_next/static/config.json"
    source = repo / relative
    source.parent.mkdir(parents=True)
    source.write_bytes(b'{"api_key":"\xff"}')
    write_release_manifest(repo, relative)
    destination = frozen_target(repo)

    with pytest.raises(ValueError, match=f"BUILD_SOURCE_TEXT_ENCODING_INVALID:{relative}"):
        module.freeze(repo, destination, "workspace")
    assert not destination.exists()


def test_workspace_freeze_rejects_source_link_escape_before_writing(tmp_path: Path):
    repo, _ = repo_with_entrypoint(tmp_path)
    outside = tmp_path / "outside.py"
    outside.write_text("value = True\n", encoding="utf-8")
    relative = "src/aq_next/escape.py"
    link = repo / relative
    try:
        os.symlink(outside, link)
    except OSError as exc:
        pytest.skip(f"symlink creation unavailable: {exc}")
    write_release_manifest(repo, relative)

    destination = frozen_target(repo)
    with pytest.raises(ValueError, match="BUILD_SOURCE_LINK_OR_REPARSE_INVALID"):
        module.freeze(repo, destination, "workspace")
    assert not destination.exists()


def test_output_parent_link_is_rejected_without_external_write(tmp_path: Path):
    repo, _ = repo_with_entrypoint(tmp_path)
    outside = tmp_path / "outside"
    outside.mkdir()
    redirect = repo / "build/redirect"
    try:
        os.symlink(outside, redirect, target_is_directory=True)
    except OSError as exc:
        pytest.skip(f"directory symlink creation unavailable: {exc}")

    for leaf in ("frozen", "source-manifest.json"):
        with pytest.raises(ValueError, match="BUILD_OUTPUT_ANCESTOR_REPARSE_INVALID"):
            module.validate_new_output_path(repo, redirect / leaf, "build")
        assert not (outside / leaf).exists()


@pytest.mark.skipif(os.name != "nt", reason="Windows delete-sharing semantics")
def test_freeze_holds_output_ancestor_across_source_guard(tmp_path: Path, monkeypatch):
    repo, _ = repo_with_entrypoint(tmp_path)
    job = repo / "build/job"
    job.mkdir()
    destination = job / "source"
    moved = repo / "build/job-moved"
    outside = tmp_path / "outside"
    outside.mkdir()
    original = module._source_guard

    def replace_after_scan(files):
        evidence = original(files)
        os.rename(job, moved)
        os.symlink(outside, job, target_is_directory=True)
        return evidence

    monkeypatch.setattr(module, "_source_guard", replace_after_scan)
    with pytest.raises(ValueError, match="BUILD_OUTPUT_GUARD_VIOLATION"):
        module.freeze(repo, destination, "workspace")

    assert job.is_dir()
    assert not moved.exists()
    assert not list(outside.iterdir())


@pytest.mark.skipif(os.name != "nt", reason="Windows delete-sharing semantics")
def test_freeze_holds_destination_before_first_file_write(tmp_path: Path, monkeypatch):
    repo, _ = repo_with_entrypoint(tmp_path)
    destination = frozen_target(repo)
    moved = repo / "build/frozen-moved"
    outside = tmp_path / "outside"
    outside.mkdir()
    original = module._guard_checkpoint

    def replace_at_first_file(name, guard):
        original(name, guard)
        if name == "before_source_file":
            os.rename(destination, moved)
            os.symlink(outside, destination, target_is_directory=True)

    monkeypatch.setattr(module, "_guard_checkpoint", replace_at_first_file)
    with pytest.raises(ValueError, match="BUILD_OUTPUT_GUARD_VIOLATION"):
        module.freeze(repo, destination, "workspace")

    assert destination.is_dir()
    assert not moved.exists()
    assert not list(outside.iterdir())


@pytest.mark.skipif(os.name != "nt", reason="Windows delete-sharing semantics")
def test_build_guard_holds_work_and_dist_until_stdin_closes(tmp_path: Path):
    repo, _ = repo_with_entrypoint(tmp_path)
    work = repo / "build/job"
    output = repo / "dist/job"
    environment = {
        **os.environ,
        "AQ_BUILD_GUARD_WORK": str(work),
        "AQ_BUILD_GUARD_OUTPUT": str(output),
    }
    process = subprocess.Popen(
        [
            sys.executable, str(ROOT / "packaging/freeze_source.py"),
            "--root", str(repo), "--hold-build-guard",
        ],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=environment,
    )
    try:
        assert process.stdout is not None
        assert process.stdout.readline().rstrip("\r\n") == "GUARD_READY"
        with pytest.raises(PermissionError):
            os.rename(work, repo / "build/job-moved")
        with pytest.raises(PermissionError):
            os.rename(output, repo / "dist/job-moved")
    finally:
        assert process.stdin is not None
        process.stdin.close()
        code = process.wait(timeout=5)
    assert code == 0, process.stderr.read() if process.stderr else ""


def test_cli_rejects_manifest_parent_link_before_freezing_destination(tmp_path: Path):
    repo, _ = repo_with_entrypoint(tmp_path)
    outside = tmp_path / "manifest-outside"
    outside.mkdir()
    redirect = repo / "build/manifest-redirect"
    try:
        os.symlink(outside, redirect, target_is_directory=True)
    except OSError as exc:
        pytest.skip(f"directory symlink creation unavailable: {exc}")
    destination = frozen_target(repo)
    manifest = redirect / "source-manifest.json"

    result = subprocess.run(
        [
            sys.executable, str(ROOT / "packaging/freeze_source.py"),
            "--root", str(repo), "--destination", str(destination),
            "--manifest", str(manifest), "--source-mode", "workspace",
            "--release-manifest", str(repo / "packaging/release-sources.json"),
        ],
        capture_output=True, text=True,
    )

    assert result.returncode != 0
    assert "BUILD_OUTPUT_ANCESTOR_REPARSE_INVALID" in result.stderr
    assert not destination.exists()
    assert not (outside / "source-manifest.json").exists()


@pytest.mark.parametrize("output_root", ["build", "dist"])
def test_build_or_dist_root_reparse_is_rejected_without_external_write(
    tmp_path: Path, output_root: str,
):
    repo, _ = repo_with_entrypoint(tmp_path)
    root_path = repo / output_root
    if root_path.exists():
        root_path.rmdir()
    outside = tmp_path / f"outside-{output_root}"
    outside.mkdir()
    try:
        os.symlink(outside, root_path, target_is_directory=True)
    except OSError as exc:
        pytest.skip(f"directory symlink creation unavailable: {exc}")

    with pytest.raises(ValueError, match="BUILD_OUTPUT_ANCESTOR_REPARSE_INVALID"):
        module.prepare_output_directory(repo, root_path / "new-build", output_root)
    assert not (outside / "new-build").exists()


@pytest.mark.skipif(os.name != "nt", reason="Windows junction semantics")
def test_windows_junction_output_parent_is_rejected(tmp_path: Path):
    repo, _ = repo_with_entrypoint(tmp_path)
    outside = tmp_path / "junction-outside"
    outside.mkdir()
    junction = repo / "build/junction"
    result = subprocess.run(
        ["cmd.exe", "/d", "/c", "mklink", "/J", str(junction), str(outside)],
        capture_output=True, text=True,
    )
    if result.returncode != 0:
        pytest.skip(f"junction creation unavailable: {result.stderr or result.stdout}")
    try:
        with pytest.raises(ValueError, match="BUILD_OUTPUT_ANCESTOR_REPARSE_INVALID"):
            module.validate_new_output_path(repo, junction / "frozen", "build")
        assert not (outside / "frozen").exists()
    finally:
        os.rmdir(junction)


def test_workspace_freeze_rejects_change_between_scans(tmp_path: Path, monkeypatch):
    repo, entry = repo_with_entrypoint(tmp_path)
    original = module._read_workspace
    calls = 0

    def mutate_after_first_read(root, paths):
        nonlocal calls
        files = original(root, paths)
        calls += 1
        if calls == 1:
            entry.write_text("print('changed during scan')\n", encoding="utf-8")
        return files

    monkeypatch.setattr(module, "_read_workspace", mutate_after_first_read)
    destination = frozen_target(repo)
    with pytest.raises(ValueError, match="BUILD_WORKSPACE_CHANGED_DURING_SCAN"):
        module.freeze(repo, destination, "workspace")
    assert not destination.exists()


def test_workspace_freeze_rejects_destination_mapping_conflict(tmp_path: Path):
    repo, _ = repo_with_entrypoint(tmp_path)
    first = repo / "src/vendor/tool.py"
    second = repo / "vendor/tool.py"
    first.parent.mkdir(parents=True)
    second.parent.mkdir(parents=True, exist_ok=True)
    first.write_text("origin = 'src'\n", encoding="utf-8")
    second.write_text("origin = 'vendor'\n", encoding="utf-8")
    write_release_manifest(repo, "src/vendor/tool.py", "vendor/tool.py")

    with pytest.raises(ValueError, match="BUILD_SOURCE_PATH_CONFLICT"):
        module.freeze(repo, frozen_target(repo), "workspace")


def test_workspace_freeze_rejects_unmerged_source_path(tmp_path: Path):
    repo, entry = repo_with_entrypoint(tmp_path)
    base = git(repo, "rev-parse", f"HEAD:{DESKTOP}").decode()
    ours = git(repo, "hash-object", "-w", "--stdin", input_bytes=b"print('ours')\n").decode()
    theirs = git(repo, "hash-object", "-w", "--stdin", input_bytes=b"print('theirs')\n").decode()
    git(repo, "update-index", "--force-remove", DESKTOP)
    index_info = (
        f"100644 {base} 1\t{DESKTOP}\n"
        f"100644 {ours} 2\t{DESKTOP}\n"
        f"100644 {theirs} 3\t{DESKTOP}\n"
    ).encode("ascii")
    git(repo, "update-index", "--index-info", input_bytes=index_info)
    assert entry.exists()

    with pytest.raises(ValueError, match="BUILD_SOURCE_UNMERGED_PATH"):
        module.freeze(repo, frozen_target(repo), "workspace")


def test_project_release_manifest_covers_all_git_visible_production_paths():
    policy = module._read_release_manifest(ROOT)
    discovered = module._workspace_paths(ROOT, policy["paths"])
    assert discovered == policy["paths"]
    assert "src/aq_next/static/assets/sample-snapshot.json" in {
        item.as_posix() for item in discovered
    }
    assert module.LICENSE_PATH in discovered
