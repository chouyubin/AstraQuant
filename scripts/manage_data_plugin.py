from __future__ import annotations

import argparse
import json
import stat
import sys
from pathlib import Path
from typing import Any


_MAX_REQUEST_FILE_BYTES = 1024 * 1024


def _is_reparse_point(path: Path) -> bool:
    try:
        attributes = getattr(path.stat(follow_symlinks=False), "st_file_attributes", 0)
    except OSError:
        return True
    return bool(attributes & getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400))


def _reject_constant(_value: str) -> None:
    raise ValueError("non-finite JSON values are forbidden")


def _json_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON key")
        result[key] = value
    return result


def _read_request(path_text: str) -> dict[str, Any]:
    path = Path(path_text)
    if not path.is_absolute():
        path = Path.cwd() / path
    if path.is_symlink() or _is_reparse_point(path) or not path.is_file():
        raise ValueError("request file must be a regular file")
    if path.stat().st_size > _MAX_REQUEST_FILE_BYTES:
        raise ValueError("request file exceeds its size limit")
    if path.is_symlink() or _is_reparse_point(path):
        raise ValueError("request file changed while it was being opened")
    with path.open("rb") as stream:
        raw = stream.read(_MAX_REQUEST_FILE_BYTES + 1)
    if len(raw) > _MAX_REQUEST_FILE_BYTES:
        raise ValueError("request file exceeds its size limit")
    payload = json.loads(
        raw.decode("utf-8"),
        object_pairs_hook=_json_object,
        parse_constant=_reject_constant,
    )
    if not isinstance(payload, dict):
        raise ValueError("request file must contain a JSON object")
    return payload


def _archive_path(path_text: str) -> Path:
    path = Path(path_text)
    return path if path.is_absolute() else Path.cwd() / path


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="manage_data_plugin.py")
    parser.add_argument("--root", required=True, help="absolute plugin state root")
    subparsers = parser.add_subparsers(dest="command", required=True)

    install = subparsers.add_parser("install", help="install a verified plugin archive")
    install.add_argument("archive")

    inspect = subparsers.add_parser("inspect", help="inspect installed plugin versions")
    inspect.add_argument("--plugin-id")

    run = subparsers.add_parser("run-readonly", help="request one bounded read operation")
    run.add_argument("plugin_id")
    run.add_argument("--request", required=True, help="JSON request file")

    upgrade = subparsers.add_parser("upgrade", help="install and activate a new immutable version")
    upgrade.add_argument("archive")

    rollback = subparsers.add_parser("rollback", help="activate a retained verified version")
    rollback.add_argument("plugin_id")
    rollback.add_argument("--version")

    uninstall = subparsers.add_parser("uninstall", help="remove verified package-owned files")
    uninstall.add_argument("plugin_id")
    uninstall.add_argument("--version")
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    arguments = parser.parse_args(argv)
    root = Path(arguments.root)
    if not root.is_absolute():
        parser.error("--root must be an absolute path")
    # Direct script execution starts with scripts/ on sys.path. Add only the
    # project source tree so this CLI can import its manager without installing it.
    project_src = Path(__file__).resolve().parents[1] / "src"
    sys.path.insert(0, str(project_src))
    from aq_next.data.plugin_manager import PluginManager, PluginManagerError

    try:
        manager = PluginManager(root)
        if arguments.command == "install":
            result = manager.install(_archive_path(arguments.archive))
        elif arguments.command == "inspect":
            result = manager.inspect(arguments.plugin_id)
        elif arguments.command == "run-readonly":
            result = manager.run_readonly(arguments.plugin_id, _read_request(arguments.request))
        elif arguments.command == "upgrade":
            result = manager.upgrade(_archive_path(arguments.archive))
        elif arguments.command == "rollback":
            result = manager.rollback(arguments.plugin_id, arguments.version)
        elif arguments.command == "uninstall":
            result = manager.uninstall(arguments.plugin_id, arguments.version)
        else:  # pragma: no cover - argparse enforces the command set.
            parser.error("unknown command")
            return 2
    except (PluginManagerError, OSError, UnicodeDecodeError, json.JSONDecodeError, ValueError) as exc:
        sys.stdout.write(json.dumps({"state": "error", "error": str(exc)[:240], "error_type": type(exc).__name__}, ensure_ascii=False) + "\n")
        return 2
    sys.stdout.write(json.dumps(result, ensure_ascii=False, allow_nan=False, separators=(",", ":")) + "\n")
    if isinstance(result, dict) and result.get("state") == "unsupported":
        return 3
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

