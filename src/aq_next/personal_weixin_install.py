"""Install the pinned Windows Weixin tools privately on first use."""
from __future__ import annotations

import hashlib
from http.client import HTTPException
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import threading
from urllib.error import URLError
from urllib.request import urlopen
import zipfile

from aq_next.personal_weixin_login import _launch, _stop


NODE_RELEASE = "node-v24.23.0-win-x64"
NODE_URL = f"https://nodejs.org/dist/v24.23.0/{NODE_RELEASE}.zip"
NODE_MIRROR = f"https://npmmirror.com/mirrors/node/v24.23.0/{NODE_RELEASE}.zip"
NODE_SHA256 = "7f8cb5585b380e593928948c25f94dedea987f5f5a8d51fbbf3b2a1511cc8772"
NPM_OFFICIAL_REGISTRY = "https://registry.npmjs.org"
NPM_MIRROR_REGISTRY = "https://registry.npmmirror.com"
_MANIFESTS = Path(__file__).parent / "static" / "integrations" / "weixin-runtime"
_INSTALL_LOCK = threading.Lock()
_RENAME_RETRY_ATTEMPTS = 20
_RENAME_RETRY_DELAY = 0.25


class WeixinSetupError(RuntimeError):
    def __init__(self, reason):
        self.code = "PERSONAL_WEIXIN_SETUP_" + reason
        super().__init__(self.code)


def _check_cancel(cancel):
    if cancel.is_set():
        raise WeixinSetupError("CANCELLED")


def _rename_with_retry(src: Path, dst: Path, cancel: threading.Event):
    """Retry directory renames briefly when Windows AV/Defender scans fresh files."""
    for attempt in range(_RENAME_RETRY_ATTEMPTS):
        _check_cancel(cancel)
        try:
            src.rename(dst)
            return
        except OSError as exc:
            is_locked = isinstance(exc, PermissionError) or getattr(exc, "winerror", None) in {5, 32}
            if not is_locked or attempt + 1 >= _RENAME_RETRY_ATTEMPTS:
                raise WeixinSetupError("INSTALL_FAILED") from exc
            cancel.wait(_RENAME_RETRY_DELAY)


def _stage_lockfile(source_lock: Path, target_lock: Path, registry: str):
    """Copy package-lock.json and rewrite registry origin when using a mirror.

    Every package's pinned SHA-512 integrity hash stays untouched so ``npm ci``
    still cryptographically verifies every downloaded tarball.
    """
    if registry == NPM_OFFICIAL_REGISTRY:
        shutil.copyfile(source_lock, target_lock)
        return
    lock = json.loads(source_lock.read_text(encoding="utf-8"))
    official_prefix = NPM_OFFICIAL_REGISTRY.rstrip("/") + "/"
    mirror_prefix = registry.rstrip("/") + "/"
    for info in (lock.get("packages") or {}).values():
        if isinstance(info, dict):
            resolved = info.get("resolved")
            if isinstance(resolved, str) and resolved.startswith(official_prefix):
                info["resolved"] = mirror_prefix + resolved[len(official_prefix):]
    target_lock.write_text(json.dumps(lock, ensure_ascii=True, indent=2) + "\n", encoding="utf-8")


def _paths(directory):
    modules = directory / "app" / "node_modules"
    return (directory / "node" / "node.exe", modules / "openclaw" / "openclaw.mjs",
            modules / "@tencent-weixin" / "openclaw-weixin")


def _ready(directory):
    node, cli, plugin = _paths(directory)
    return node.is_file() and cli.is_file() and (plugin / "openclaw.plugin.json").is_file()


def _install_node(stage, cancel):
    archive = stage / "node.zip"
    saw_integrity_mismatch = False
    last_download_error = None
    downloaded = False
    for url in (NODE_MIRROR, NODE_URL):
        _check_cancel(cancel)
        digest = hashlib.sha256()
        archive.unlink(missing_ok=True)
        try:
            with urlopen(url, timeout=120) as response, archive.open("wb") as output:
                while chunk := response.read(256 * 1024):
                    _check_cancel(cancel)
                    digest.update(chunk)
                    output.write(chunk)
        except WeixinSetupError:
            raise
        except (URLError, TimeoutError, ConnectionError, HTTPException, OSError) as exc:
            last_download_error = exc
            archive.unlink(missing_ok=True)
            continue
        if digest.hexdigest() == NODE_SHA256:
            downloaded = True
            break
        saw_integrity_mismatch = True
        archive.unlink(missing_ok=True)
    if not downloaded:
        if saw_integrity_mismatch:
            raise WeixinSetupError("INTEGRITY_FAILED")
        raise WeixinSetupError("DOWNLOAD_FAILED") from last_download_error
    try:
        with zipfile.ZipFile(archive) as package:
            for entry in package.infolist():
                _check_cancel(cancel)
                package.extract(entry, stage)
    except WeixinSetupError:
        raise
    except (zipfile.BadZipFile, OSError) as exc:
        raise WeixinSetupError("INSTALL_FAILED") from exc
    _rename_with_retry(stage / NODE_RELEASE, stage / "node", cancel)
    archive.unlink(missing_ok=True)


def _install_packages(stage, cache_root, cancel):
    app = stage / "app"
    app.mkdir()
    shutil.copyfile(_MANIFESTS / "package.json", app / "package.json")
    node = stage / "node"
    npm = node / "node_modules" / "npm" / "bin" / "npm-cli.js"
    env = {k: v for k, v in os.environ.items() if not k.lower().startswith("npm_config_")}
    env.pop("NODE_OPTIONS", None)
    env["PATH"] = str(node) + os.pathsep + env.get("PATH", "")
    env["OPENCLAW_STATE_DIR"] = str(app)  # private working directory for the child
    env["NPM_CONFIG_USERCONFIG"] = str(stage / "empty-user.npmrc")
    env["NPM_CONFIG_GLOBALCONFIG"] = str(stage / "empty-global.npmrc")
    command = [
        str(node / "node.exe"), str(npm), "ci", "--ignore-scripts", "--omit=optional",
        "--no-audit", "--no-fund", "--update-notifier=false", "--fetch-timeout=180000",
        "--cache", str(cache_root / "npm-cache"),
    ]
    for registry in (NPM_MIRROR_REGISTRY, NPM_OFFICIAL_REGISTRY):
        _check_cancel(cancel)
        shutil.rmtree(app / "node_modules", ignore_errors=True)
        _stage_lockfile(_MANIFESTS / "package-lock.json", app / "package-lock.json", registry)
        process, job = _launch([*command, "--registry=" + registry], env, capture=False)
        try:
            while True:
                _check_cancel(cancel)
                try:
                    if process.wait(timeout=.3) == 0:
                        return
                    break
                except subprocess.TimeoutExpired:
                    continue
        finally:
            _stop(process, job)
            process.wait()
    raise WeixinSetupError("INSTALL_FAILED")


def ensure_weixin_tools(cache_root: Path, cancel_event: threading.Event):
    """Return Node, OpenClaw CLI and Tencent channel paths after an atomic install."""
    lock_hash = hashlib.sha256((_MANIFESTS / "package-lock.json").read_bytes()).hexdigest()[:12]
    target = Path(cache_root) / f"24.23.0-{lock_hash}"
    if _ready(target):
        return _paths(target)
    while not _INSTALL_LOCK.acquire(timeout=.3):
        _check_cancel(cancel_event)
    try:
        _check_cancel(cancel_event)
        if not _ready(target):
            target.parent.mkdir(parents=True, exist_ok=True)
            with tempfile.TemporaryDirectory(
                prefix="install-", dir=target.parent, ignore_cleanup_errors=True,
            ) as tmp:
                stage = Path(tmp)
                _install_node(stage, cancel_event)
                _install_packages(stage, target.parent, cancel_event)
                _check_cancel(cancel_event)
                if not _ready(stage):
                    raise WeixinSetupError("INSTALL_FAILED")
                # Rename the finished tree together; interrupted staging is never selected.
                if target.exists():  # incomplete tools from a damaged prior installation
                    _rename_with_retry(target, target.with_name(target.name + "-" + stage.name), cancel_event)
                _rename_with_retry(stage, target, cancel_event)
        return _paths(target)
    finally:
        _INSTALL_LOCK.release()
