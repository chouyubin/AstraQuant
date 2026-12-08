"""Fail-closed per-user data-root selection for the opt-in QA frozen build.

PyInstaller runs this module before importing ``aq_next.desktop``. Keep it
stdlib-only so a malformed environment cannot reach application imports first.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import stat
import sys
import tempfile
import traceback
from typing import MutableMapping, Sequence


QA_DATA_DIRECTORY = "AstraQuant-Next-QA"
QA_INSTALL_PARTS = ("Programs", "QuantVista-QA")
QA_PACKAGE_MARKER = "AQN_QA_PACKAGE"
QA_DATA_ROOT_MARKER = "AQN_QA_DATA_ROOT"
DATA_ROOT_VARIABLE = "AQ_NEXT_DATA_DIR"
EXE_NAME = "QuantVista-Simulation-x64.exe"
_UPGRADE_STAGE = re.compile(r"\.QuantVista-QA\.upgrade-[0-9a-f]{32}\Z")
_UPGRADE_RESULT = re.compile(r"\.aqn-upgrade-[0-9a-f]{32}\.json\Z")


class QAIsolationError(RuntimeError):
    """Stable non-sensitive error raised before the application is imported."""


class QARootLayout:
    def __init__(self, local_app_data: Path) -> None:
        self.local_app_data = local_app_data
        self.data_root = local_app_data / QA_DATA_DIRECTORY
        self.install_root = local_app_data.joinpath(*QA_INSTALL_PARTS)
        self.temp_root = self.data_root / "temp"


_QA_RUNTIME_LAYOUT: QARootLayout | None = None


def _absolute_path(value: object, code: str) -> Path:
    if isinstance(value, os.PathLike):
        try:
            value = os.fspath(value)
        except (OSError, TypeError, ValueError):
            raise QAIsolationError(code) from None
    if type(value) is not str or not value or value != value.strip():
        raise QAIsolationError(code)
    if any(ord(character) < 32 for character in value) or any(character in value for character in '"<>|'):
        raise QAIsolationError(code)
    if value.startswith(("\\\\?\\", "\\\\.\\")):
        raise QAIsolationError(code)
    parts = re.split(r"[\\/]+", value)
    if any(part in {".", ".."} for part in parts):
        raise QAIsolationError(code)
    candidate = Path(value)
    if not candidate.is_absolute():
        raise QAIsolationError(code)
    try:
        normalized = Path(os.path.abspath(str(candidate)))
    except (OSError, ValueError):
        raise QAIsolationError(code) from None
    return normalized


def _path_key(path: Path) -> str:
    return os.path.normcase(os.path.abspath(str(path)))


def _is_within(root: Path, candidate: Path, *, allow_equal: bool = False) -> bool:
    try:
        common = os.path.commonpath((str(root), str(candidate)))
    except (OSError, ValueError):
        return False
    common_key = os.path.normcase(os.path.abspath(common))
    root_key = _path_key(root)
    candidate_key = _path_key(candidate)
    if common_key != root_key:
        return False
    return allow_equal or candidate_key != root_key


def _overlap(left: Path, right: Path) -> bool:
    return _is_within(left, right, allow_equal=True) or _is_within(right, left, allow_equal=True)


def _assert_no_reparse(path: Path, *, allow_missing: bool, code: str) -> None:
    candidate = Path(os.path.abspath(str(path)))
    components = tuple(reversed((candidate, *candidate.parents)))
    missing_seen = False
    for component in components:
        try:
            info = component.lstat()
        except FileNotFoundError:
            missing_seen = True
            continue
        except OSError:
            raise QAIsolationError(code) from None
        if missing_seen or stat.S_ISLNK(info.st_mode):
            raise QAIsolationError(code)
        reparse_attribute = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0)
        if reparse_attribute and getattr(info, "st_file_attributes", 0) & reparse_attribute:
            raise QAIsolationError(code)
        if not stat.S_ISDIR(info.st_mode):
            raise QAIsolationError(code)
    if missing_seen and not allow_missing:
        raise QAIsolationError(code)


def _assert_regular_file_leaf(
    path: Path, *, allow_missing: bool, code: str,
) -> None:
    candidate = Path(os.path.abspath(str(path)))
    _assert_no_reparse(candidate.parent, allow_missing=False, code=code)
    try:
        info = candidate.lstat()
    except FileNotFoundError:
        if allow_missing:
            return
        raise QAIsolationError(code) from None
    except OSError:
        raise QAIsolationError(code) from None
    reparse_attribute = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0)
    if (
        stat.S_ISLNK(info.st_mode)
        or reparse_attribute and getattr(info, "st_file_attributes", 0) & reparse_attribute
        or not stat.S_ISREG(info.st_mode)
        or getattr(info, "st_nlink", 1) != 1
    ):
        raise QAIsolationError(code)


def _children(args: Sequence[str], option: str) -> list[str]:
    values: list[str] = []
    for index, token in enumerate(args):
        if token == option:
            if index + 1 >= len(args) or args[index + 1].startswith("--"):
                raise QAIsolationError("QA_HELPER_ARGUMENT_INVALID")
            values.append(args[index + 1])
        elif token.startswith(option + "="):
            values.append(token[len(option) + 1 :])
    return values


def _one_child(args: Sequence[str], option: str) -> Path:
    values = _children(args, option)
    if len(values) != 1:
        raise QAIsolationError("QA_HELPER_ARGUMENT_INVALID")
    return _absolute_path(values[0], "QA_HELPER_PATH_REJECTED")


def _qa_child_path(raw: str, layout: QARootLayout, *, allow_equal: bool = False) -> Path:
    candidate = _absolute_path(raw, "QA_HELPER_PATH_REJECTED")
    if not _is_within(layout.data_root, candidate, allow_equal=allow_equal):
        raise QAIsolationError("QA_HELPER_PATH_REJECTED")
    _assert_no_reparse(candidate, allow_missing=True, code="QA_HELPER_PATH_REPARSE_REJECTED")
    return candidate


def _qa_file_path(
    raw: str, layout: QARootLayout, *, allow_missing: bool,
) -> Path:
    candidate = _absolute_path(raw, "QA_HELPER_PATH_REJECTED")
    if not _is_within(layout.data_root, candidate):
        raise QAIsolationError("QA_HELPER_PATH_REJECTED")
    _assert_regular_file_leaf(
        candidate, allow_missing=allow_missing, code="QA_HELPER_FILE_REJECTED",
    )
    return candidate


def _qa_profile_path(raw: str, layout: QARootLayout) -> Path:
    profile = _qa_child_path(raw, layout)
    _qa_child_path(str(profile / "webview2-user-data"), layout)
    return profile


def _validate_qa_argument_contract(args: Sequence[str]):
    class _Parser(argparse.ArgumentParser):
        def error(self, _message: str) -> None:
            raise QAIsolationError("QA_ARGUMENTS_REJECTED")

    parser = _Parser(add_help=False, allow_abbrev=False)
    command = args[0] if args else None
    values = args[1:] if command and command.startswith("--aqn-internal-") else args
    if command == "--aqn-internal-native-install":
        parser.add_argument("--package-directory", required=True)
        parser.add_argument("--install-directory", required=True)
        parser.add_argument("--expected-build-id", required=True)
        parser.add_argument("--expected-manifest-sha256", required=True)
        parser.add_argument("--expected-executable-sha256", required=True)
        parser.add_argument("--expected-license-sha256", required=True)
        parser.add_argument("--expected-environment-sha256", required=True)
        parser.add_argument("--support-result-file", required=True)
        parser.add_argument("--qa-package", action="store_true")
    elif command == "--aqn-internal-prepare-upgrade":
        parser.add_argument("--result-file", required=True)
        parser.add_argument("--profile-root", action="append", default=[])
    elif command == "--aqn-internal-record-technical-review":
        parser.add_argument("--profile-root", required=True)
        parser.add_argument("--review-report", required=True)
        parser.add_argument("--evidence-root", required=True)
    elif command in {
        "--aqn-internal-sina-minute-worker",
        "--aqn-internal-eastmoney-catalog-worker",
        "--aqn-internal-official-ashare-directory-worker",
        "--aqn-internal-trading-calendar-worker",
    }:
        parser.add_argument("request_path")
        parser.add_argument("result_path")
    elif command and command.startswith("--aqn-internal-"):
        raise QAIsolationError("QA_ARGUMENTS_REJECTED")
    else:
        command = None
        parser.add_argument("--validation-session")
        parser.add_argument("--profile-root")
        parser.add_argument("--personal-local-services-root")

    try:
        options = parser.parse_args(values)
    except QAIsolationError:
        raise
    except (SystemExit, TypeError, ValueError):
        raise QAIsolationError("QA_ARGUMENTS_REJECTED") from None
    if command is None and options.validation_session is not None and (
        options.profile_root is not None or options.personal_local_services_root is not None
    ):
        raise QAIsolationError("QA_ARGUMENTS_REJECTED")
    return command, options


def _validate_helper_arguments(
    args: Sequence[str], layout: QARootLayout, executable: object, options: object,
) -> None:
    for raw in _children(args, "--profile-root"):
        _qa_profile_path(raw, layout)
    for option in ("--validation-session", "--personal-local-services-root"):
        for raw in _children(args, option):
            _qa_child_path(raw, layout)

    if not args or not args[0].startswith("--aqn-internal-"):
        return
    command = args[0]
    if command == "--aqn-internal-native-install":
        if not getattr(options, "qa_package", False):
            raise QAIsolationError("QA_HELPER_ARGUMENT_INVALID")
        install_directory = _one_child(args, "--install-directory")
        if _path_key(install_directory) != _path_key(layout.install_root):
            raise QAIsolationError("QA_INSTALL_PATH_REJECTED")
        package_directory = _one_child(args, "--package-directory")
        _assert_no_reparse(
            package_directory, allow_missing=False, code="QA_PACKAGE_PATH_REJECTED",
        )
        support_path = _one_child(args, "--support-result-file")
        if not _is_within(layout.temp_root, support_path):
            raise QAIsolationError("QA_HELPER_PATH_REJECTED")
        _qa_file_path(
            str(support_path), layout, allow_missing=True,
        )
        return

    if command == "--aqn-internal-prepare-upgrade":
        executable_path = _absolute_path(executable, "QA_UPGRADE_EXECUTABLE_REJECTED")
        stage = executable_path.parent
        expected_parent = layout.install_root.parent
        if (
            executable_path.name.casefold() != EXE_NAME.casefold()
            or _path_key(stage.parent) != _path_key(expected_parent)
            or _UPGRADE_STAGE.fullmatch(stage.name) is None
        ):
            raise QAIsolationError("QA_UPGRADE_EXECUTABLE_REJECTED")
        _assert_no_reparse(stage, allow_missing=False, code="QA_UPGRADE_EXECUTABLE_REJECTED")
        result_path = _one_child(args, "--result-file")
        if (
            _path_key(result_path.parent) != _path_key(stage)
            or _UPGRADE_RESULT.fullmatch(result_path.name) is None
        ):
            raise QAIsolationError("QA_HELPER_PATH_REJECTED")
        _assert_regular_file_leaf(
            result_path, allow_missing=True, code="QA_HELPER_FILE_REJECTED",
        )
        return

    if command == "--aqn-internal-record-technical-review":
        _qa_file_path(
            str(_one_child(args, "--review-report")), layout, allow_missing=False,
        )
        _qa_child_path(str(_one_child(args, "--evidence-root")), layout)
        return

    worker_commands = {
        "--aqn-internal-sina-minute-worker",
        "--aqn-internal-eastmoney-catalog-worker",
        "--aqn-internal-official-ashare-directory-worker",
        "--aqn-internal-trading-calendar-worker",
    }
    if command in worker_commands:
        if len(args) != 3:
            raise QAIsolationError("QA_HELPER_ARGUMENT_INVALID")
        _qa_file_path(args[1], layout, allow_missing=False)
        _qa_file_path(args[2], layout, allow_missing=True)
        return

    raise QAIsolationError("QA_HELPER_UNSUPPORTED")


def configure_qa_runtime(
    *,
    environ: MutableMapping[str, str] | None = None,
    argv: Sequence[str] | None = None,
    executable: object | None = None,
) -> QARootLayout:
    """Bind this process and its children to the isolated QA root."""
    environment = os.environ if environ is None else environ
    arguments = list(sys.argv[1:] if argv is None else argv)
    _command, options = _validate_qa_argument_contract(arguments)
    local_app_data = _absolute_path(environment.get("LOCALAPPDATA"), "QA_LOCALAPPDATA_REQUIRED")
    _assert_no_reparse(
        local_app_data, allow_missing=False, code="QA_LOCALAPPDATA_INVALID",
    )
    layout = QARootLayout(local_app_data)
    _assert_no_reparse(layout.data_root, allow_missing=True, code="QA_DATA_ROOT_REPARSE_REJECTED")
    _assert_no_reparse(layout.install_root, allow_missing=True, code="QA_INSTALL_ROOT_REPARSE_REJECTED")
    if _overlap(layout.data_root, layout.install_root):
        raise QAIsolationError("QA_ROOTS_COLLIDE")

    for variable in (DATA_ROOT_VARIABLE, QA_DATA_ROOT_MARKER):
        if variable not in environment:
            continue
        override = _absolute_path(environment.get(variable), "QA_DATA_OVERRIDE_MALFORMED")
        if _path_key(override) != _path_key(layout.data_root):
            raise QAIsolationError("QA_DATA_OVERRIDE_REJECTED")
        _assert_no_reparse(override, allow_missing=True, code="QA_DATA_ROOT_REPARSE_REJECTED")

    _validate_helper_arguments(
        arguments, layout, sys.executable if executable is None else executable, options,
    )
    if (
        (not arguments or not arguments[0].startswith("--aqn-internal-"))
        and "--validation-session" not in arguments
        and not _children(arguments, "--profile-root")
    ):
        _qa_profile_path(str(layout.data_root / "profile"), layout)

    _assert_no_reparse(layout.temp_root, allow_missing=True, code="QA_TEMP_ROOT_REPARSE_REJECTED")
    try:
        layout.temp_root.mkdir(parents=True, exist_ok=True)
    except OSError:
        raise QAIsolationError("QA_TEMP_ROOT_UNAVAILABLE") from None
    _assert_no_reparse(layout.temp_root, allow_missing=False, code="QA_TEMP_ROOT_REPARSE_REJECTED")

    environment[DATA_ROOT_VARIABLE] = str(layout.data_root)
    environment[QA_DATA_ROOT_MARKER] = str(layout.data_root)
    environment[QA_PACKAGE_MARKER] = "1"
    environment["TEMP"] = str(layout.temp_root)
    environment["TMP"] = str(layout.temp_root)
    tempfile.tempdir = str(layout.temp_root)
    return layout


def _log_startup_failure(error: QAIsolationError) -> None:
    code = str(error)
    if re.fullmatch(r"[A-Z0-9_]{1,96}", code) is None:
        code = "QA_RUNTIME_POLICY_FAILED"
    try:
        local_app_data = _absolute_path(os.environ.get("LOCALAPPDATA"), "QA_LOCALAPPDATA_INVALID")
        _assert_no_reparse(local_app_data, allow_missing=False, code="QA_LOCALAPPDATA_INVALID")
        layout = QARootLayout(local_app_data)
        _assert_no_reparse(layout.data_root, allow_missing=True, code="QA_DATA_ROOT_REPARSE_REJECTED")
        log_directory = layout.data_root / "logs"
        _assert_no_reparse(log_directory, allow_missing=True, code="QA_STARTUP_LOG_PATH_REJECTED")
        log_directory.mkdir(parents=True, exist_ok=True)
        _assert_no_reparse(log_directory, allow_missing=False, code="QA_STARTUP_LOG_PATH_REJECTED")
        log_path = log_directory / "qa-startup-errors.log"
        _assert_regular_file_leaf(log_path, allow_missing=True, code="QA_STARTUP_LOG_PATH_REJECTED")
        flags = os.O_WRONLY | os.O_CREAT | os.O_APPEND | getattr(os, "O_BINARY", 0)
        flags |= getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NOINHERIT", 0)
        descriptor = os.open(str(log_path), flags, 0o600)
        try:
            info = os.fstat(descriptor)
            reparse_attribute = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0)
            if (
                not stat.S_ISREG(info.st_mode)
                or getattr(info, "st_nlink", 1) != 1
                or reparse_attribute and getattr(info, "st_file_attributes", 0) & reparse_attribute
            ):
                return
            os.write(descriptor, ("QA_ISOLATION_FATAL=" + code + "\n").encode("ascii"))
        finally:
            os.close(descriptor)
    except Exception:
        pass


def _startup_failure(error: QAIsolationError) -> None:
    code = str(error)
    if re.fullmatch(r"[A-Z0-9_]{1,96}", code) is None:
        code = "QA_RUNTIME_POLICY_FAILED"
    _log_startup_failure(QAIsolationError(code))
    stream = getattr(sys, "stderr", None)
    if stream is not None:
        print("QA_ISOLATION_FATAL=" + code, file=stream)
    raise SystemExit(78)


def _diagnostic_path(value: object, roots: tuple[tuple[str, Path], ...]) -> dict[str, str]:
    try:
        raw = os.fspath(value)
        if isinstance(raw, bytes):
            raw = os.fsdecode(raw)
        if type(raw) is not str or not raw or any(ord(char) < 32 for char in raw):
            raise ValueError
        candidate = Path(os.path.abspath(raw))
    except (OSError, TypeError, ValueError):
        return {"basename": "<unavailable>", "boundary": "INVALID"}
    for boundary, root in roots:
        root_path = os.path.abspath(str(root))
        try:
            common = os.path.commonpath((root_path, str(candidate)))
        except (OSError, ValueError):
            continue
        if os.path.normcase(os.path.abspath(common)) == os.path.normcase(root_path):
            return {"path": str(candidate), "boundary": boundary}
    return {"basename": candidate.name or "<root>", "boundary": "OUTSIDE_QA"}


def _diagnostic_exception(error: BaseException, roots: tuple[tuple[str, Path], ...]) -> dict[str, object]:
    chain: list[BaseException] = []
    current: BaseException | None = error
    seen: set[int] = set()
    while current is not None and id(current) not in seen and len(chain) < 8:
        seen.add(id(current))
        chain.append(current)
        current = current.__cause__ or current.__context__
    safe_chain: list[dict[str, object]] = []
    for item in chain:
        name = type(item).__name__
        if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,79}", name) is None:
            name = "Exception"
        winerror = getattr(item, "winerror", None)
        safe_chain.append({"class": name, "winerror": winerror if type(winerror) is int else None})
    deepest = chain[-1]
    frames = traceback.extract_tb(deepest.__traceback__) if deepest.__traceback__ is not None else ()
    stack: list[str] = []
    for frame in frames[-24:]:
        location = _diagnostic_path(frame.filename, roots)
        label = location.get("path") or f"{location['basename']} [{location['boundary']}]"
        stack.append(f"{label}:{frame.lineno}")
    missing_resource = None
    for item in chain:
        if isinstance(item, FileNotFoundError) and getattr(item, "filename", None) is not None:
            missing_resource = _diagnostic_path(item.filename, roots)
            break
    return {
        "exceptions": safe_chain,
        "stack": stack,
        "missing_resource": missing_resource,
    }


def _write_qa_startup_diagnostic(
    event: str,
    *,
    phase: str,
    error: BaseException | None = None,
    state: str | None = None,
) -> None:
    layout = _QA_RUNTIME_LAYOUT
    if layout is None or event not in {"phase", "startup", "exception"}:
        return
    if re.fullmatch(r"[a-z0-9_]{1,64}", phase) is None:
        phase = "unknown"
    roots: tuple[tuple[str, Path], ...] = (
        ("QA_DATA", layout.data_root), ("QA_INSTALL", layout.install_root),
    )
    extraction_root = getattr(sys, "_MEIPASS", None)
    if isinstance(extraction_root, (str, os.PathLike)):
        try:
            roots += (("QA_EXTRACT", Path(os.path.abspath(extraction_root))),)
        except (OSError, TypeError, ValueError):
            pass
    record: dict[str, object] = {"event": event, "phase": phase}
    if state in {"begin", "complete", "failed"}:
        record["state"] = state
    if event == "exception" and error is not None:
        record.update(_diagnostic_exception(error, roots))
    record["timestamp_utc"] = datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
    try:
        _assert_no_reparse(layout.data_root, allow_missing=False, code="QA_DIAGNOSTIC_ROOT_REJECTED")
        log_directory = layout.data_root / "logs"
        _assert_no_reparse(log_directory, allow_missing=True, code="QA_DIAGNOSTIC_PATH_REJECTED")
        log_directory.mkdir(parents=True, exist_ok=True)
        _assert_no_reparse(log_directory, allow_missing=False, code="QA_DIAGNOSTIC_PATH_REJECTED")
        log_path = log_directory / "desktop-startup-diagnostic.jsonl"
        _assert_regular_file_leaf(log_path, allow_missing=True, code="QA_DIAGNOSTIC_PATH_REJECTED")
        flags = os.O_WRONLY | os.O_CREAT | os.O_APPEND | getattr(os, "O_BINARY", 0)
        flags |= getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NOINHERIT", 0)
        descriptor = os.open(str(log_path), flags, 0o600)
        try:
            info = os.fstat(descriptor)
            reparse_attribute = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0)
            if (
                not stat.S_ISREG(info.st_mode)
                or getattr(info, "st_nlink", 1) != 1
                or reparse_attribute and getattr(info, "st_file_attributes", 0) & reparse_attribute
            ):
                return
            payload = (json.dumps(record, ensure_ascii=True, sort_keys=True, separators=(",", ":")) + "\n").encode("utf-8")
            if len(payload) > 32768:
                return
            offset = 0
            while offset < len(payload):
                offset += os.write(descriptor, payload[offset:])
        finally:
            os.close(descriptor)
    except Exception:
        # Diagnostic failure must never change desktop startup behavior.
        return


def _activate_qa_runtime(
    *,
    environ: MutableMapping[str, str] | None = None,
    argv: Sequence[str] | None = None,
    executable: object | None = None,
) -> QARootLayout:
    """Configure the isolated root and mark this process as QA-only."""
    global _QA_RUNTIME_LAYOUT
    layout = configure_qa_runtime(
        environ=environ, argv=argv, executable=executable,
    )
    _QA_RUNTIME_LAYOUT = layout
    sys._aqn_qa_startup_diagnostic = _write_qa_startup_diagnostic
    sys._aqn_qa_package = True
    return layout


if getattr(sys, "frozen", False) and getattr(sys, "_MEIPASS", None):
    try:
        _activate_qa_runtime()
    except QAIsolationError as error:
        _startup_failure(error)
    except Exception:
        _startup_failure(QAIsolationError("QA_RUNTIME_POLICY_FAILED"))
