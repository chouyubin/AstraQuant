"""Exercise the frozen native installer against synthetic, previously used profiles."""
from __future__ import annotations

from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
import stat
import subprocess
import sys
import tempfile

EXE = "QuantVista-Simulation-x64.exe"
MANIFEST = "build-manifest.json"
LICENSE = "TRADINGAGENTS-LICENSE.txt"
ENVIRONMENT = "environment.txt"
REFERENCE = re.compile(r"preassembly-backup-[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}")
REPARSE = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400)


class UpgradeGateError(RuntimeError):
    pass


def _require(ok, mode: str, stage: str) -> None:
    if not ok:
        raise UpgradeGateError(f"SETUP_USED_PROFILE_UPGRADE_FAILED:{mode}:{stage}")


def _hash(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def _identity(package: Path, manifest: dict) -> dict:
    environment = package / ENVIRONMENT
    return {
        "build_id": manifest["build_id"],
        "executable_sha256": manifest["sha256"].lower(),
        "manifest_sha256": _hash(package / MANIFEST),
        "license_sha256": manifest["companions"][0]["sha256"].lower(),
        "environment_sha256": _hash(environment) if environment.exists() else "ABSENT",
    }


def _stage_package(package: Path, destination: Path, identity: dict) -> None:
    destination.mkdir()
    names = [EXE, MANIFEST, LICENSE]
    if identity["environment_sha256"] != "ABSENT":
        names.append(ENVIRONMENT)
    for name in names:
        shutil.copyfile(package / name, destination / name)


def _environment(case: Path) -> dict:
    env = {key: value for key, value in os.environ.items()
           if not key.upper().startswith(("AQN_QA_", "AQ_NEXT_"))}
    locations = {
        "AQ_NEXT_DATA_DIR": "data", "LOCALAPPDATA": "localappdata", "APPDATA": "appdata",
        "USERPROFILE": "home", "TEMP": "temp", "TMP": "temp",
    }
    for key, relative in locations.items():
        path = case / relative
        path.mkdir(exist_ok=True)
        env[key] = str(path)
    return env


def _run(command: list[str], case: Path, env: dict, mode: str, stage: str) -> None:
    try:
        result = subprocess.run(command, cwd=case, env=env, timeout=300,
                                stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                                stderr=subprocess.DEVNULL,
                                creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise UpgradeGateError(f"SETUP_USED_PROFILE_UPGRADE_FAILED:{mode}:{stage}") from exc
    _require(result.returncode == 0, mode, f"{stage}_EXIT_{result.returncode}")


def _install(engine: Path, package: Path, target: Path, identity: dict,
             case: Path, env: dict, mode: str, stage: str) -> dict:
    support = package / f".aqn-native-install-support-{mode}-{stage}.txt"
    command = [str(engine), "--aqn-internal-native-install", "--package-directory", str(package),
               "--install-directory", str(target), "--support-result-file", str(support)]
    for key, value in identity.items():
        command.extend((f"--expected-{key.replace('_', '-')}", value))
    _run(command, case, env, mode, stage)
    receipt = json.loads((target / "install-receipt.json").read_text(encoding="utf-8"))
    _require(receipt.get("build_id") == identity["build_id"]
             and receipt.get("sha256") == identity["executable_sha256"]
             and receipt.get("manifest_sha256") == identity["manifest_sha256"]
             and _hash(target / MANIFEST) == identity["manifest_sha256"]
             and _hash(target / EXE) == identity["executable_sha256"], mode, f"{stage}_IDENTITY")
    return receipt


def _is_weixin_cache_dir(rel: str) -> bool:
    if rel == "personal-weixin/runtime-tools":
        return True
    parts = rel.split("/")
    return (
        len(parts) == 4
        and parts[0] == "personal-weixin"
        and parts[1] == "managed-runtime"
        and re.fullmatch(r"[0-9a-f]{32}", parts[2]) is not None
        and parts[3] in {"agents", "client", "connector", "control", "home", "media", "state", "tmp", "workspace"}
    )


def _is_weixin_cache_file(rel: str) -> bool:
    parts = rel.split("/")
    if not (
        len(parts) >= 4
        and parts[0] == "personal-weixin"
        and parts[1] == "managed-runtime"
        and re.fullmatch(r"[0-9a-f]{32}", parts[2]) is not None
    ):
        return False
    tail = "/".join(parts[3:])
    return tail in {
        "config-journal-fingerprint.key", "openclaw.json", "openclaw.json.bak",
        "openclaw.json.bak.1", "openclaw.json.bak.2", "openclaw.json.bak.3", "openclaw.json.bak.4",
        "openclaw-weixin/ref-messages.sqlite",
        "openclaw-weixin/ref-messages.sqlite-shm",
        "openclaw-weixin/ref-messages.sqlite-wal",
    }


def _persistent_files(profile: Path, mode: str) -> dict[str, str]:
    contents = {}
    for folder, directories, names in os.walk(profile):
        base = Path(folder)
        for name in directories + names:
            path = base / name
            info = path.lstat()
            _require(not stat.S_ISLNK(info.st_mode)
                     and not getattr(info, "st_file_attributes", 0) & REPARSE, mode, "PROFILE_PATH")
        directories[:] = [
            name for name in directories
            if (rel := (base / name).relative_to(profile).as_posix())
            not in {"webview2-user-data", "local-sandbox-paper/execution-quotes/snapshots"}
            and not _is_weixin_cache_dir(rel)
        ]
        for name in names:
            path = base / name
            rel = path.relative_to(profile).as_posix()
            if (name.endswith(("-wal", "-shm", "-journal", ".tmp"))
                    or _is_weixin_cache_file(rel)
                    or name in {".aq-next-profile.lock", ".aqn-profile-child-family.json",
                                "local-host.json", "ashare-directory-cache.json"}):
                continue
            if path.suffix in {".sqlite", ".sqlite3"}:
                digest = hashlib.sha256()
                with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as connection:
                    for statement in connection.iterdump():
                        digest.update(statement.encode("utf-8") + b"\n")
                contents[rel] = digest.hexdigest()
            else:
                contents[rel] = _hash(path)
    return contents


def _verify_scenario(root: Path, case: Path, mode: str, baseline: Path, previous: dict,
                     candidate: Path, current: dict) -> dict:
    case.mkdir()
    env = _environment(case)
    data = Path(env["AQ_NEXT_DATA_DIR"])
    profile, install = data / "profile", case / "install"
    engine = candidate / EXE
    fresh = _install(baseline / EXE, baseline, install, previous, case, env, mode, "FRESH")
    _require("upgrade" not in fresh, mode, "FRESH_RECEIPT")
    _run([sys.executable, "-B", str(root / "scripts" / "seed_upgrade_compatibility.py"),
          str(install), mode], case, env, mode, "SEED")
    before = _persistent_files(profile, mode)
    required = {"personal-weixin/state.json", "personal-weixin/connection.json"}
    if mode == "assembled":
        required.update(("paper.sqlite3", "paper-account-assembly.json"))
        _require(any(name.startswith("personal-weixin/managed-runtime/")
                     and name.endswith("/channel-extension/sync-cursor.json") for name in before),
                 mode, "SEED_WEIXIN_EXTENSION")
    _require(required.issubset(before) and any(name.startswith("local-sandbox-paper/") and name.endswith(".json")
                                               for name in before), mode, "SEED_CONTENT")
    installed = _install(engine, candidate, install, current, case, env, mode, "UPGRADE")
    upgrade = installed.get("upgrade", {})
    _require(upgrade.get("previous_build_id") == previous["build_id"]
             and upgrade.get("previous_sha256") == previous["executable_sha256"],
             mode, "UPGRADE_PREVIOUS_IDENTITY")
    rollback = Path(upgrade.get("rollback_directory", ""))
    _require(rollback.is_absolute() and rollback.parent == case
             and re.fullmatch(re.escape(install.name) + r"\.rollback-[0-9a-f]{32}", rollback.name)
             and rollback.resolve() == rollback
             and _hash(rollback / EXE) == previous["executable_sha256"]
             and _hash(rollback / MANIFEST) == previous["manifest_sha256"], mode, "ROLLBACK_IDENTITY")
    profiles = upgrade.get("pre_upgrade_profiles", [])
    _require(len(profiles) == 1 and isinstance(profiles[0], dict), mode, "BACKUP_RECEIPT")
    reference = profiles[0].get("bundle_ref")
    _require(isinstance(reference, str) and REFERENCE.fullmatch(reference)
             and (data / "preassembly-upgrade-backups" / reference).is_file(),
             mode, "BACKUP_RECEIPT")
    _require(_persistent_files(profile, mode) == before, mode, "PROFILE_CHANGED")
    profile.rename(data / "profile-before-restore")
    _run([str(install / EXE), "--aqn-restore-preassembly-upgrade", reference],
         case, env, mode, "RESTORE")
    _require(_persistent_files(profile, mode) == before, mode, "RESTORED_PROFILE_CHANGED")
    return {"scenario": mode, "status": "PASSED", "profile_files_verified": len(before)}


def verify_used_profile_upgrade(root: Path, baseline: Path, baseline_manifest: dict,
                                candidate: Path, candidate_manifest: dict) -> dict:
    previous = _identity(baseline, baseline_manifest)
    current = _identity(candidate, candidate_manifest)
    with tempfile.TemporaryDirectory(prefix="upgrade-gate-", dir=root / "dist") as temporary:
        work = Path(temporary).resolve(strict=True)
        old_package, new_package = work / "old-package", work / "new-package"
        _stage_package(baseline, old_package, previous)
        _stage_package(candidate, new_package, current)
        scenarios = []
        for mode in ("sandbox", "assembled"):
            try:
                scenarios.append(_verify_scenario(root, work / mode, mode, old_package,
                                                  previous, new_package, current))
            except (OSError, ValueError, sqlite3.Error) as exc:
                raise UpgradeGateError(f"SETUP_USED_PROFILE_UPGRADE_FAILED:{mode}:EVIDENCE_INVALID") from exc
    return {"status": "PASSED", "baseline": previous, "candidate": current, "scenarios": scenarios}
