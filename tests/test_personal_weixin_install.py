import hashlib
from http.client import IncompleteRead
import io
import json
from pathlib import Path
import ssl
from threading import Event
import zipfile

import pytest

from aq_next import personal_weixin_install as installer


def test_private_tools_are_published_together_and_reused(tmp_path, monkeypatch):
    attempts = []

    def node(stage, cancel):
        (stage / "node").mkdir()
        (stage / "node" / "node.exe").touch()

    def packages(stage, cache_root, cancel):
        attempts.append(stage)
        if len(attempts) == 1:
            raise installer.WeixinSetupError("INSTALL_FAILED")
        _, cli, channel = installer._paths(stage)
        cli.parent.mkdir(parents=True)
        cli.touch()
        channel.mkdir(parents=True)
        (channel / "openclaw.plugin.json").touch()

    monkeypatch.setattr(installer, "_install_node", node)
    monkeypatch.setattr(installer, "_install_packages", packages)
    with pytest.raises(installer.WeixinSetupError, match="INSTALL_FAILED"):
        installer.ensure_weixin_tools(tmp_path, Event())
    assert not list(tmp_path.iterdir())
    result = installer.ensure_weixin_tools(tmp_path, Event())
    assert installer.ensure_weixin_tools(tmp_path, Event()) == result
    assert len(attempts) == 2 and all(path.exists() for path in result)


def test_invalid_runtime_archive_is_rejected_before_extraction(tmp_path, monkeypatch):
    monkeypatch.setattr(installer, "urlopen", lambda *_args, **_kwargs: io.BytesIO(b"wrong bytes"))
    with pytest.raises(installer.WeixinSetupError, match="INTEGRITY_FAILED"):
        installer.ensure_weixin_tools(tmp_path, Event())
    assert not list(tmp_path.iterdir())


def test_release_lock_pins_registry_artifacts():
    root = Path(installer._MANIFESTS)
    manifest = json.loads((root / "package.json").read_text())
    packages = json.loads((root / "package-lock.json").read_text())["packages"]
    assert manifest["dependencies"] == packages[""]["dependencies"]
    for name, version in manifest["dependencies"].items():
        assert packages["node_modules/" + name]["version"] == version
    for path, info in packages.items():
        if info.get("inBundle"):
            parent = path.rsplit("/node_modules/", 1)[0]
            while packages[parent].get("inBundle"):
                parent = parent.rsplit("/node_modules/", 1)[0]
            assert packages[parent]["integrity"].startswith("sha512-")
        elif path:
            assert info["resolved"].startswith("https://registry.npmjs.org/")
            assert info["integrity"].startswith("sha512-")


def _valid_node_zip_bytes():
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr(f"{installer.NODE_RELEASE}/node.exe", b"MZ-stub")
    return buf.getvalue()


@pytest.mark.parametrize("first_exc", [
    ssl.SSLError("UNEXPECTED_EOF_WHILE_READING"),
    IncompleteRead(b"partial", expected=100),
])
def test_install_node_falls_back_on_tls_or_incomplete_read(tmp_path, monkeypatch, first_exc):
    payload = _valid_node_zip_bytes()
    monkeypatch.setattr(installer, "NODE_SHA256", hashlib.sha256(payload).hexdigest())
    seen = []

    class _FailingStream:
        def __enter__(self):
            return self
        def __exit__(self, *_):
            return False
        def read(self, _size=-1):
            raise first_exc

    def fake_urlopen(url, timeout=0):
        seen.append(url)
        if len(seen) == 1:
            return _FailingStream()
        return io.BytesIO(payload)

    monkeypatch.setattr(installer, "urlopen", fake_urlopen)
    installer._install_node(tmp_path, Event())
    assert seen == [installer.NODE_MIRROR, installer.NODE_URL]
    assert (tmp_path / "node" / "node.exe").is_file()
    assert not (tmp_path / "node.zip").exists()


def test_stage_lockfile_rewrites_mirror_resolved_and_preserves_integrity(tmp_path):
    source_lock = Path(installer._MANIFESTS) / "package-lock.json"
    mirror_lock = tmp_path / "mirror-lock.json"
    installer._stage_lockfile(source_lock, mirror_lock, installer.NPM_MIRROR_REGISTRY)
    original = json.loads(source_lock.read_text(encoding="utf-8"))
    rewritten = json.loads(mirror_lock.read_text(encoding="utf-8"))
    for pkg_path, orig_info in original["packages"].items():
        new_info = rewritten["packages"][pkg_path]
        if "integrity" in orig_info:
            assert new_info["integrity"] == orig_info["integrity"]
        if orig_info.get("resolved", "").startswith("https://registry.npmjs.org/"):
            assert new_info["resolved"].startswith("https://registry.npmmirror.com/")


def test_rename_with_retry_recovers_from_transient_av_lock(tmp_path, monkeypatch):
    src = tmp_path / "stage-dir"
    dst = tmp_path / "final-dir"
    src.mkdir()
    (src / "marker.txt").write_text("ok", encoding="utf-8")
    real_rename = Path.rename
    calls = {"count": 0}

    def flaky_rename(self, target):
        calls["count"] += 1
        if calls["count"] < 3:
            raise PermissionError(13, "Access is denied")
        return real_rename(self, target)

    monkeypatch.setattr(Path, "rename", flaky_rename)
    monkeypatch.setattr(installer, "_RENAME_RETRY_DELAY", 0.0)
    installer._rename_with_retry(src, dst, Event())
    assert calls["count"] == 3
    assert (dst / "marker.txt").read_text(encoding="utf-8") == "ok"
