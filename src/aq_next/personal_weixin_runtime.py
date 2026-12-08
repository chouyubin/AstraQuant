"""Private OpenClaw configuration and authenticated Tencent QR receipts."""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import socket
import tempfile
import threading

from aq_next.persistence.path_guard import assert_owned_directory, assert_regular_owned_file
from aq_next.providers.secret_store import atomic_write


CONNECTOR_FILES = ("package.json", "openclaw.plugin.json", "index.js", "README.txt")
CONNECTOR_SOURCE = Path(__file__).resolve().parent / "static" / "integrations" / "quantvista-weixin"
_CHANNEL = "openclaw-weixin"
_CONNECTOR = "quantvista-weixin"
_BOT_ID = re.compile(r"[a-z0-9][a-z0-9-]{0,239}-im-bot")
_USER_ID = re.compile(r"[^:\s@\x00-\x1f\x7f]+@im\.wechat")


class WeixinManagedRuntime:
    def __init__(self, connection_file, sandbox_account, profile_lease):
        root = connection_file.parent
        account_key = hashlib.sha256(sandbox_account.encode()).hexdigest()[:32]
        self.cache_root = root / "runtime-tools"
        self.state_dir = root / "managed-runtime" / account_key
        self._connection_file = connection_file
        self._lease = profile_lease
        self._lock = threading.Lock()
        self._gateway_port = None
        self._gateway_token = secrets.token_urlsafe(32)
        self._before_login = None
        self._prepared = None

    def prepare(self, cancel):
        from aq_next.personal_weixin_install import ensure_weixin_tools

        with self._lock:
            self._require_active(cancel)
            config_path = self.state_dir / "openclaw.json"
            if self._prepared is not None:
                with self._lease.store_path_scope(self.state_dir):
                    assert_regular_owned_file(config_path)
                prefix, env = self._prepared
                return list(prefix), env.copy()
            self._lease.assert_store_path(self.cache_root)
            node, openclaw, channel = ensure_weixin_tools(self.cache_root, cancel)
            self._require_active(cancel)
            connector = self.state_dir / "connector"
            home = self.state_dir / "home"
            temporary = self.state_dir / "tmp"
            with self._lease.operation():
                for folder in (connector, home, temporary):
                    self._lease.assert_store_path(folder)
                    folder.mkdir(mode=0o700, parents=True, exist_ok=True)
                for name in CONNECTOR_FILES:
                    self._write(connector / name, (CONNECTOR_SOURCE / name).read_bytes())
                if self._gateway_port is None:
                    with socket.socket() as probe:
                        probe.bind(("127.0.0.1", 0))
                        self._gateway_port = probe.getsockname()[1]
                config = self._config(connector, channel)
                self._write_config(config_path, json.dumps(config, ensure_ascii=True).encode())
            prefix = (str(node), str(openclaw))
            env = self._environment(node, home, temporary, config_path)
            self._prepared = prefix, env
            return list(prefix), env.copy()

    def prepare_login(self, cancel):
        command = self.prepare(cancel)
        self._require_active(cancel)
        self._before_login = self.account_receipt()
        return command

    def fresh_identity(self, receipt):
        if receipt is None or receipt == self._before_login:
            return None
        account_id, user_id, saved_at = receipt
        if (self._before_login is not None
                and self._before_login[0] == account_id and self._before_login[2] == saved_at):
            return None
        if not user_id or len(user_id) > 256 or not _USER_ID.fullmatch(user_id):
            return None
        return {"account_id": account_id, "sender_id": user_id}

    def account_receipt(self):
        """Return metadata for one indexed private credential, never the credential."""
        account_root = self.state_dir / _CHANNEL
        try:
            index = self._read_receipt_leaf(account_root / "accounts.json")
            if (not isinstance(index, list) or len(index) != 1 or not isinstance(index[0], str)
                    or not _BOT_ID.fullmatch(index[0])):
                return None
            account_id = index[0]
            record = self._read_receipt_leaf(account_root / "accounts" / (account_id + ".json"))
        except (FileNotFoundError, UnicodeDecodeError, json.JSONDecodeError):
            return None
        if not isinstance(record, dict) or not isinstance(record.get("token"), str) or not record["token"].strip():
            return None
        saved_at = record.get("savedAt")
        if not isinstance(saved_at, str) or not re.fullmatch(
            r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z", saved_at,
        ):
            return None
        user_id = record.get("userId")
        return account_id, user_id if isinstance(user_id, str) else None, saved_at

    @staticmethod
    def _require_active(cancel):
        if cancel.is_set():
            raise RuntimeError("PERSONAL_WEIXIN_PREPARE_CANCELLED")

    def _read_receipt_leaf(self, target):
        # Tencent owns these mutable leaves and may replace them during login.
        # Bind their directory to the lease and verify the file opened for this read.
        self._lease.assert_owner()
        if assert_owned_directory(target.parent, allow_missing=True) is None:
            raise FileNotFoundError(target.parent)
        with self._lease.store_path_scope(target.parent):
            expected = assert_regular_owned_file(target, allow_missing=True)
            if expected is None:
                raise FileNotFoundError(target)
            with target.open(encoding="utf-8") as handle:
                opened = os.fstat(handle.fileno())
                if not os.path.samestat(expected, opened):
                    raise ValueError("PERSONAL_WEIXIN_RUNTIME_FILE_CHANGED")
                return json.load(handle)

    def _write_config(self, target, value):
        # OpenClaw atomically replaces its own config during initial login.
        # Pin the protected directory, leaving the CLI-managed leaf replaceable.
        with self._lease.commit_operation(), self._lease.store_path_scope(target.parent):
            assert_regular_owned_file(target, allow_missing=True)
            with tempfile.NamedTemporaryFile(prefix=".openclaw-", dir=target.parent, delete=False) as handle:
                staged = Path(handle.name)
                try:
                    handle.write(value)
                    handle.flush()
                    os.fsync(handle.fileno())
                except BaseException:
                    handle.close()
                    staged.unlink(missing_ok=True)
                    raise
            try:
                assert_regular_owned_file(target, allow_missing=True)
                os.replace(staged, target)
            finally:
                staged.unlink(missing_ok=True)

    def _write(self, target, value):
        with self._lease.store_path_scope(target):
            try:
                if target.read_bytes() == value:
                    return
            except FileNotFoundError:
                pass
        atomic_write(target, value, profile_lease=self._lease)

    def _config(self, connector, channel):
        return {
            "gateway": {
                "mode": "local", "bind": "loopback", "port": self._gateway_port,
                "auth": {"mode": "token", "token": self._gateway_token},
                "controlUi": {"enabled": False},
            },
            "plugins": {
                "enabled": True, "allow": [_CHANNEL, _CONNECTOR],
                "slots": {"memory": "none"},
                "load": {"paths": [str(channel), str(connector)]},
                "entries": {
                    _CHANNEL: {"enabled": True},
                    _CONNECTOR: {
                        "enabled": True, "hooks": {"allowConversationAccess": True},
                        "config": {"connectionFile": str(self._connection_file)},
                    },
                },
            },
            "channels": {_CHANNEL: {"enabled": True}},
            "commands": {"native": False, "nativeSkills": False, "text": False, "restart": False},
            "tools": {"deny": ["*"]},
            "cron": {"enabled": False},
            "browser": {"enabled": False},
            "discovery": {"mdns": {"mode": "off"}},
            "update": {"checkOnStart": False},
            "agents": {"defaults": {"skipBootstrap": True, "workspace": str(self.state_dir / "workspace")}},
        }

    def _environment(self, node, home, temporary, config_path):
        system_keys = {"SYSTEMROOT", "WINDIR", "COMSPEC", "PATHEXT", "LANG", "LC_ALL"}
        env = {key: value for key, value in os.environ.items() if key.upper() in system_keys}
        system_root = next((value for key, value in env.items() if key.upper() == "SYSTEMROOT"), None)
        system_path = [str(Path(system_root) / "System32"), system_root] if system_root else ["/usr/bin", "/bin"]
        env.update({
            "PATH": os.pathsep.join([str(node.parent), *system_path]),
            "HOME": str(home), "USERPROFILE": str(home), "APPDATA": str(home),
            "LOCALAPPDATA": str(home), "TEMP": str(temporary), "TMP": str(temporary),
            "OPENCLAW_HOME": str(home), "OPENCLAW_STATE_DIR": str(self.state_dir),
            "OPENCLAW_CONFIG_PATH": str(config_path), "OPENCLAW_NO_RESPAWN": "1",
            "OPENCLAW_GATEWAY_PORT": str(self._gateway_port),
            "OPENCLAW_DISABLE_BONJOUR": "1", "OPENCLAW_NO_AUTO_UPDATE": "1",
        })
        return env
