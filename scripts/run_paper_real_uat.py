"""Repeatable product-level Paper UAT driver.

Promoted out of ``build/`` so the real journey can be re-run without a developer
hand-editing a throwaway script.  It drives the *ordinary product HTTP route*
(``/api/workbench/*``) against a real profile, using the product's own resource
factory, and writes a structured evidence file.

What is real and what is controlled is stated explicitly in the evidence file:

* model, market data and fill evidence come from the product factory unchanged;
* only the Paper clock is supplied by this driver, and only to trigger a chosen
  intraday slot deterministically.  That substitution is recorded as
  ``clock_origin=UAT_CONTROLLED_PAPER_TIME`` and must not be reported as a real
  wall-clock trading session.

Broker/Live/real-submit stay locked: this driver never enables them.
"""

from __future__ import annotations

import argparse
from datetime import datetime, time as wall_time, timedelta, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import sys
import time
from http.server import ThreadingHTTPServer
from threading import Thread
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from aq_next.paper_bootstrap import create_bootstrap_application
from aq_next.paper_runtime_resources import build_product_runtime_resources
from aq_next.persistence.ledger import ClockReading
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.web import handler_for_bootstrap


SHANGHAI = timezone(timedelta(hours=8), "Asia/Shanghai")
_SAFE_BOUNDARY_CODE = re.compile(r"[A-Z][A-Z0-9_]{0,95}")
_DAILY_REPLAY_LEGACY_OPTIONS = frozenset({
    "--profile", "--symbols", "--initial-cash", "--run-date", "--run-time",
    "--fill-time", "--freeze-time", "--strategy-version", "--calendar-id",
    "--data-binding-id", "--trading-days", "--schedule-id", "--model-provider-id",
    "--model-name", "--model-source-profile", "--timeout-seconds",
    "--status-retries", "--command-prefix", "--advance-trading-days",
    "--verify-restart",
})


class _DailyReplayArgumentFailure(ValueError):
    pass


class _DailyReplayArgumentParser(argparse.ArgumentParser):
    def error(self, message: str) -> None:
        # argparse's default error may echo a supplied path or credential-like
        # argument. The preparation mode reports only a stable safe code.
        raise _DailyReplayArgumentFailure("DAILY_REPLAY_ARGUMENTS_INVALID")


def _daily_replay_absolute(path: Path) -> Path:
    return Path(os.path.abspath(os.fspath(path)))


def _daily_replay_reparse_point(value: os.stat_result) -> bool:
    flag = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400)
    return bool(getattr(value, "st_file_attributes", 0) & flag)


def _daily_replay_check_path_components(path: Path, *, require_file: bool) -> None:
    current = Path(path.anchor)
    components = path.parts[1:]
    for index, component in enumerate(components):
        current = current / component
        try:
            value = current.lstat()
        except OSError as exc:
            raise ValueError("DAILY_REPLAY_INPUT_PATH_INVALID") from exc
        if stat.S_ISLNK(value.st_mode) or _daily_replay_reparse_point(value):
            raise ValueError("DAILY_REPLAY_PATH_ALIAS_REJECTED")
        final = index == len(components) - 1
        if final:
            if require_file and not stat.S_ISREG(value.st_mode):
                raise ValueError("DAILY_REPLAY_INPUT_PATH_INVALID")
            if not require_file and not stat.S_ISDIR(value.st_mode):
                raise ValueError("DAILY_REPLAY_OUTPUT_PARENT_INVALID")
        elif not stat.S_ISDIR(value.st_mode):
            raise ValueError("DAILY_REPLAY_INPUT_PATH_INVALID")


def _daily_replay_reject_profile_location(path: Path, *, config_file: bool) -> None:
    from aq_next.paper_account_config import FILE_NAME

    if config_file and path.name.casefold() == FILE_NAME.casefold():
        raise ValueError("DAILY_REPLAY_PUBLIC_CONFIG_COPY_REQUIRED")
    for parent in path.parents:
        try:
            parent.joinpath("paper.sqlite3").lstat()
        except FileNotFoundError:
            continue
        except OSError as exc:
            raise ValueError("DAILY_REPLAY_PATH_INVALID") from exc
        raise ValueError("DAILY_REPLAY_PROFILE_PATH_REJECTED")


def _daily_replay_plan_arguments(argv: list[str]) -> argparse.Namespace:
    for value in argv:
        option = value.partition("=")[0]
        if option in _DAILY_REPLAY_LEGACY_OPTIONS:
            raise _DailyReplayArgumentFailure("DAILY_REPLAY_MODE_MIXED_ACTIONS")
    parser = _DailyReplayArgumentParser(
        description="Prepare a DATA-only plan for explicit historical CONFIG/7 replay.",
    )
    parser.add_argument("--daily-replay-plan", action="store_true", required=True)
    parser.add_argument("--daily-replay-config", required=True, type=Path)
    parser.add_argument("--expected-account-id", required=True)
    parser.add_argument("--market-days", required=True, nargs="+")
    parser.add_argument("--out", required=True, type=Path)
    return parser.parse_args(argv)


def _daily_replay_plan_main(argv: list[str]) -> int:
    try:
        args = _daily_replay_plan_arguments(argv)
        input_path = _daily_replay_absolute(args.daily_replay_config)
        output_path = _daily_replay_absolute(args.out)
        if os.path.normcase(str(input_path)) == os.path.normcase(str(output_path)):
            raise ValueError("DAILY_REPLAY_INPUT_OUTPUT_COLLISION")

        _daily_replay_check_path_components(input_path, require_file=True)
        _daily_replay_check_path_components(output_path.parent, require_file=False)
        _daily_replay_reject_profile_location(input_path, config_file=True)
        _daily_replay_reject_profile_location(output_path, config_file=False)
        try:
            output_path.lstat()
        except FileNotFoundError:
            pass
        else:
            raise ValueError("DAILY_REPLAY_OUTPUT_ALREADY_EXISTS")

        input_state = input_path.lstat()
        if input_state.st_nlink > 1:
            raise ValueError("DAILY_REPLAY_PATH_ALIAS_REJECTED")
        from aq_next import paper_account_config

        if input_state.st_size > paper_account_config.MAX_BYTES:
            raise ValueError("ACCOUNT_CONFIG_FILE_INVALID")
        raw = input_path.read_bytes()
        try:
            configuration = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ValueError("ACCOUNT_CONFIG_FILE_INVALID") from exc

        from aq_next.daily_replay_preparation import build_daily_replay_preparation

        plan = build_daily_replay_preparation(
            configuration,
            expected_account_id=args.expected_account_id,
            market_days=args.market_days,
        )
        payload = (paper_account_config._canonical(plan) + "\n").encode("utf-8")
        descriptor = os.open(
            output_path,
            os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_BINARY", 0),
            0o600,
        )
        try:
            with os.fdopen(descriptor, "wb") as output:
                output.write(payload)
                output.flush()
                os.fsync(output.fileno())
        except Exception:
            try:
                output_path.unlink()
            except OSError:
                pass
            raise
        print("PREPARATION_ONLY")
        return 0
    except _DailyReplayArgumentFailure as exc:
        print(str(exc), file=sys.stderr)
        return 2
    except Exception as exc:
        code = getattr(exc, "code", None)
        if type(code) is not str or _SAFE_BOUNDARY_CODE.fullmatch(code) is None:
            code = str(exc) if _SAFE_BOUNDARY_CODE.fullmatch(str(exc)) else "DAILY_REPLAY_PLAN_FAILED"
        print(code, file=sys.stderr)
        return 2


class DriverBoundaryError(RuntimeError):
    """Safe failure label for a driver-owned HTTP boundary."""

    def __init__(self, code: str, path: str) -> None:
        if _SAFE_BOUNDARY_CODE.fullmatch(code) is None or not path.startswith("/"):
            raise ValueError("driver boundary label is invalid")
        super().__init__(code)
        self.code = code
        self.path = path


class DriverOwnerError(RuntimeError):
    """Safe failure label for a mismatched or fail-closed runtime owner."""

    def __init__(self, code: str) -> None:
        if _SAFE_BOUNDARY_CODE.fullmatch(code) is None:
            raise ValueError("driver owner label is invalid")
        super().__init__(code)
        self.code = code


def _safe_error_metadata(exc: BaseException) -> dict[str, object]:
    """Keep provider response bodies, exception messages, and credentials out of receipts."""
    result: dict[str, object] = {"type": type(exc).__name__[:96]}
    code = getattr(exc, "code", None)
    if type(code) is str and _SAFE_BOUNDARY_CODE.fullmatch(code):
        result["code"] = code
    elif type(code) is int and 100 <= code <= 599:
        result["http_status"] = code
    path = getattr(exc, "path", None)
    if type(path) is str and path.startswith("/") and len(path) <= 256:
        result["path"] = path
    return result


class ControlledPaperClock:
    """Driver-owned Paper clock.

    ``current`` drives research/scheduling; ``fill_time`` is advanced only when
    the deterministic fill resolver is asked to resolve an accepted order, so a
    later qualifying observation can exist for the same trading day.
    """

    def __init__(self, research_at: datetime, fill_at: datetime) -> None:
        self.current = research_at
        self._fill_at = fill_at
        self._advanced = False

    def set_session(self, research_at: datetime, fill_at: datetime) -> None:
        if research_at.tzinfo is None or fill_at.tzinfo is None or fill_at < research_at:
            raise ValueError("controlled Paper session timestamps are invalid")
        self.current = research_at
        self._fill_at = fill_at
        self._advanced = False

    def __call__(self) -> ClockReading:
        # Snapshot availability and the research decision must share one
        # bounded instant. A positive uncertainty interval would stamp the
        # fetched snapshot after the driver's decision clock and correctly
        # fail the runtime's SNAPSHOT_FROM_FUTURE guard.
        return ClockReading(self.current, self.current, "UAT_CONTROLLED_PAPER_TIME")

    def research(self) -> datetime:
        return self.current

    def advance_for_fill(self) -> None:
        if not self._advanced:
            self.current = self._fill_at
            self._advanced = True


def _trading_days(run_date: str, extra: int = 3) -> list[str]:
    """Return the run date plus enough following weekdays for T+1 settlement.

    The Paper ledger must resolve a next trading day to compute ``sellable_date``;
    a single-day calendar makes settlement unresolvable and the ledger correctly
    fails closed with SETTLEMENT_CALENDAR_MISSING.
    """
    day = datetime.fromisoformat(run_date).date()
    days = [day.isoformat()]
    cursor = day
    while len(days) < extra + 1:
        cursor = cursor + timedelta(days=1)
        if cursor.weekday() < 5:
            days.append(cursor.isoformat())
    return days


def build_minimal_configuration(args: argparse.Namespace) -> dict[str, object]:
    day = args.run_date
    trading_days = list(args.trading_days) if args.trading_days else _trading_days(day)
    return {
        "symbols": list(args.symbols),
        "strategy_version": args.strategy_version,
        "model_name": args.model_name,
        "model_provider_id": args.model_provider_id,
        "data_binding_id": args.data_binding_id,
        "trading_days": trading_days,
        "schedule": {
            "schedule_id": args.schedule_id,
            "version": 1,
            "calendar_id": args.calendar_id,
            "run_times": [args.run_time],
            "window_start": "09:30:00",
            "window_end": args.freeze_time,
            "freeze_time": args.freeze_time,
            "max_lateness_seconds": 600,
            "max_clock_uncertainty_seconds": 1,
        },
    }


def _ledger_projection(state: dict) -> dict:
    ledger = ((state.get("runtime") or {}).get("ledger") or {})
    return {
        name: ledger.get(name)
        for name in (
            "account_id", "cash", "available_cash", "realized_pnl",
            "orders", "lots", "initial_cash", "origin",
        )
    }


def _ledger_digest(state: dict) -> str:
    encoded = json.dumps(
        _ledger_projection(state), ensure_ascii=False, sort_keys=True,
        separators=(",", ":"), default=str,
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def resource_factory_for(
    clock: ControlledPaperClock,
    *,
    profile_lease: ProfileLease,
    model_source_profile: Path,
    model_source_lease: ProfileLease,
):
    account_lease = profile_lease
    protected_model_lease = model_source_lease
    model_not_ready_statuses = {
        "PAPER_MODEL_GRANT_MISSING",
        "PAPER_MODEL_GRANT_REVOKED",
        "PAPER_MODEL_GRANT_STATE_UNKNOWN",
        "PAPER_MODEL_CREDENTIAL_NOT_READY",
        "PAPER_MODEL_CONNECTION_NOT_READY",
        "PAPER_MODEL_SETTINGS_NOT_READY",
        "PAPER_MODEL_ROUTE_NOT_READY",
    }
    static_team_statuses = {
        "PAPER_TEAM_MINUTE_SOURCE_NOT_READY",
        "PAPER_TEAM_CAPACITY_NOT_QUALIFIED",
    }

    def factory(
        profile: Path,
        config: dict[str, object],
        *,
        profile_lease: ProfileLease,
    ):
        if profile_lease is not account_lease:
            raise DriverOwnerError("D6_PROFILE_LEASE_MISMATCH")
        if (
            Path(profile).resolve(strict=True)
            != account_lease.profile_root.resolve(strict=True)
        ):
            raise DriverOwnerError("D6_PROFILE_ROOT_MISMATCH")
        if (
            protected_model_lease.profile_root.resolve(strict=True)
            != model_source_profile.resolve(strict=True)
        ):
            raise DriverOwnerError("D6_MODEL_SOURCE_LEASE_MISMATCH")
        resources = build_product_runtime_resources(
            profile,
            config,
            profile_lease=profile_lease,
            model_source_profile=model_source_profile,
            model_source_lease=protected_model_lease,
            clock_override=clock,
            trusted_clock_ready_override=True,
        )
        try:
            team_status = resources.research_team_readiness
            if type(team_status) is not str or _SAFE_BOUNDARY_CODE.fullmatch(team_status) is None:
                raise DriverOwnerError("D6_TEAM_READINESS_STATUS_INVALID")
            team_factory = resources.research_team_runner_factory
            if team_factory is None:
                if team_status not in model_not_ready_statuses:
                    raise DriverOwnerError("D6_TEAM_FACTORY_OWNER_STATUS_MISMATCH")
            else:
                from aq_next.research.team_factory import PaperTeamRunnerFactory

                if (
                    type(team_factory) is not PaperTeamRunnerFactory
                    or team_status not in static_team_statuses
                ):
                    raise DriverOwnerError("D6_TEAM_FACTORY_OWNER_STATUS_MISMATCH")

            owner_reader = getattr(resources, "_issued_runtime_qualification_owner", None)
            binding_reader = getattr(resources, "runtime_qualification_binding", None)
            if not callable(owner_reader) or not callable(binding_reader):
                raise DriverOwnerError("D6_RUNTIME_QUALIFICATION_OWNER_NOT_BOUND")
            qualification_owner = owner_reader()
            binding = binding_reader()
            if (
                qualification_owner is None
                or type(binding) is not dict
                or binding.get("schema") != "AQN-PAPER-ACCOUNT-CONFIG/6"
                or binding.get("account_id") != config.get("account_id")
                or binding.get("configuration_digest") != config.get("digest")
            ):
                raise DriverOwnerError("D6_RUNTIME_QUALIFICATION_BINDING_MISMATCH")

            snapshot_resolver = resources.snapshot_resolver
            market = getattr(snapshot_resolver, "__self__", None)
            if (
                market is None
                or getattr(snapshot_resolver, "__func__", None)
                is not type(market).snapshot
                or getattr(market, "_clock", None) is not clock
                or resources.ledger_clock is not clock
                or getattr(resources.research_clock, "__self__", None) is not clock
                or resources.event_resolver not in (None, market)
            ):
                raise DriverOwnerError("D6_DATA_RUNTIME_OWNER_BINDING_MISMATCH")

            original_resolve = getattr(market, "resolve_order", None)
            original_resolve_partial = getattr(market, "resolve_partial_order", None)
            if not callable(original_resolve):
                raise DriverOwnerError("D6_PAPER_MARKET_RESOLVER_NOT_READY")
            if not callable(original_resolve_partial):
                raise DriverOwnerError("D6_PARTIAL_FILL_RESOLVER_NOT_READY")

            # Static CONFIG6 open deliberately leaves model/data/fill unqualified.
            # Keep its original resource and qualification-owner identity; only
            # wrap the original fill resolvers with the controlled replay clock.
            def resolve_order(order):
                clock.advance_for_fill()
                return original_resolve(order)

            def resolve_partial_order(ledger_snapshot, order_id):
                clock.advance_for_fill()
                return original_resolve_partial(ledger_snapshot, order_id)

            market.resolve_order = resolve_order
            market.resolve_partial_order = resolve_partial_order
            return resources
        except Exception:
            resources.close()
            raise

    return factory


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", required=True, type=Path)
    parser.add_argument("--out", type=Path, default=None)
    parser.add_argument("--symbols", nargs="+", required=True)
    parser.add_argument("--initial-cash", default="100000.00")
    parser.add_argument("--run-date", required=True)
    parser.add_argument("--run-time", default="14:50:00")
    parser.add_argument("--fill-time", default="14:59:00")
    parser.add_argument("--freeze-time", default="15:00:00")
    parser.add_argument("--strategy-version", default="paper-default@1")
    parser.add_argument("--calendar-id", required=True)
    parser.add_argument("--data-binding-id", required=True)
    parser.add_argument(
        "--trading-days",
        nargs="+",
        required=True,
        help="Explicit historical session dates from admitted source coverage.",
    )
    parser.add_argument("--schedule-id", default="uat-intraday")
    parser.add_argument("--model-provider-id", required=True)
    parser.add_argument("--model-name", required=True)
    parser.add_argument(
        "--model-source-profile", type=Path, required=True,
        help="original protected model owner profile; credentials remain with that owner",
    )
    parser.add_argument("--timeout-seconds", type=float, default=600.0)
    parser.add_argument(
        "--status-retries",
        type=int,
        default=3,
        help="Stop after this many consecutive 503 responses from GET /api/workbench "
             "instead of waiting out the whole timeout budget.",
    )
    parser.add_argument("--command-prefix", default="uat")
    parser.add_argument(
        "--advance-trading-days", action="store_true", required=True,
        help="run every explicitly supplied --trading-days slot with the controlled historical clock",
    )
    parser.add_argument(
        "--verify-restart", action="store_true",
        help="reopen the same profile and compare its authoritative ledger after the final task",
    )
    args = parser.parse_args(argv)
    if args.advance_trading_days:
        if not args.trading_days or args.trading_days[0] != args.run_date:
            parser.error("--advance-trading-days requires explicit --trading-days beginning with --run-date")
        if len(args.trading_days) != len(set(args.trading_days)):
            parser.error("--trading-days must not contain duplicate dates")
        if args.trading_days != sorted(args.trading_days):
            parser.error("--trading-days must be chronological")
    return args


def _clock_time(value: str):
    """Parse a bare HH:MM[:SS] wall-clock string into a ``time``."""
    parts = [int(part) for part in value.split(":")]
    if len(parts) == 2:
        parts.append(0)
    if len(parts) != 3:
        raise ValueError(f"expected HH:MM or HH:MM:SS, got {value!r}")
    return wall_time(*parts)


def _assert_fresh_profile(profile: Path) -> None:
    """Refuse to reuse an already-initialized profile.

    Re-running the driver against an existing account fails deep inside the
    bootstrap with PAPER_ACCOUNT_HISTORY_INVALID, which reads like a product
    fault.  Fail early and say exactly what to do instead.
    """
    ledger = profile / "paper.sqlite3"
    if ledger.is_file() and ledger.stat().st_size > 0:
        raise SystemExit(
            f"profile {profile} already holds a Paper account; this driver only "
            f"initializes a fresh empty account. Pass a new --profile path."
        )


class _ReplayEntryRuntime:
    """In-memory bind/clear only. This entry never replaces a ledger clock."""

    def __init__(self) -> None:
        self.bound = None

    def bind_daily_replay_market_time(self, *, knowledge_cutoff, decision_at, wall_valid_until) -> None:
        self.bound = {
            "knowledge_cutoff": knowledge_cutoff,
            "decision_at": decision_at,
            "wall_valid_until": wall_valid_until,
        }

    def clear_daily_replay_market_time(self) -> None:
        self.bound = None


class _ReplayEntryQualification:
    def inspect(self, **_kwargs):
        return {"reason_codes": ("PAPER_REPLAY_HISTORICAL_SOURCE_NOT_QUALIFIED",)}


def _argv_option(argv: list[str], name: str) -> str | None:
    for index, value in enumerate(argv):
        option, separator, inline = value.partition("=")
        if option != name:
            continue
        if separator:
            return inline
        if index + 1 < len(argv) and not argv[index + 1].startswith("--"):
            return argv[index + 1]
    return None


def _daily_replay_execute_arguments(argv: list[str]) -> argparse.Namespace:
    for value in argv:
        option = value.partition("=")[0]
        if option in _DAILY_REPLAY_LEGACY_OPTIONS or option == "--daily-replay-plan":
            raise _DailyReplayArgumentFailure("DAILY_REPLAY_MODE_MIXED_ACTIONS")
    parser = _DailyReplayArgumentParser(
        description="Refuse historical daily replay execution until source qualification exists.",
    )
    parser.add_argument("--daily-replay-execute", action="store_true", required=True)
    parser.add_argument("--knowledge-cutoff", required=True)
    parser.add_argument("--decision-at", required=True)
    parser.add_argument("--wall-valid-until", required=True)
    return parser.parse_args(argv)


def _legacy_replay_times(argv: list[str]) -> tuple[str, str, str]:
    run_date = _argv_option(argv, "--run-date")
    run_time = _argv_option(argv, "--run-time") or "16:00:00"
    if type(run_date) is not str or type(run_time) is not str:
        raise ValueError("DAILY_REPLAY_ARGUMENTS_INVALID")
    decision = datetime.combine(
        datetime.fromisoformat(run_date).date(),
        _clock_time(run_time),
        tzinfo=SHANGHAI,
    )
    wall = datetime.now(SHANGHAI) + timedelta(minutes=5)
    if wall <= decision:
        wall = decision + timedelta(minutes=5)
    stamp = decision.isoformat()
    return stamp, stamp, wall.isoformat()


def _daily_replay_execution_refused(argv: list[str]) -> int:
    """Stop before profile, HTTP, source read, model call, or order submission."""
    runtime = _ReplayEntryRuntime()
    called = False

    def forbidden(*_args, **_kwargs):
        nonlocal called
        called = True
        raise RuntimeError("PAPER_REPLAY_EXECUTION_NOT_AUTHORIZED")

    try:
        if any(value.partition("=")[0] == "--daily-replay-execute" for value in argv):
            args = _daily_replay_execute_arguments(argv)
            times = (args.knowledge_cutoff, args.decision_at, args.wall_valid_until)
        else:
            times = _legacy_replay_times(argv)
        from aq_next.daily_replay_execution_gate import refuse_unqualified_daily_replay

        result = refuse_unqualified_daily_replay(
            runtime=runtime,
            qualification=_ReplayEntryQualification(),
            resources=object(),
            application=object(),
            profile_lease=object(),
            execution_policy=object(),
            knowledge_cutoff=times[0],
            decision_at=times[1],
            wall_valid_until=times[2],
            historical_reader=forbidden,
            execute=forbidden,
        )
    except _DailyReplayArgumentFailure as exc:
        print(str(exc), file=sys.stderr)
        return 2
    except Exception as exc:
        code = getattr(exc, "code", None)
        if type(code) is not str or _SAFE_BOUNDARY_CODE.fullmatch(code) is None:
            code = str(exc) if _SAFE_BOUNDARY_CODE.fullmatch(str(exc)) else "DAILY_REPLAY_ARGUMENTS_INVALID"
        print(code, file=sys.stderr)
        return 2
    if called or runtime.bound is not None:
        print("PAPER_REPLAY_EXECUTION_NOT_AUTHORIZED", file=sys.stderr)
        return 2
    code = result.get("code") if type(result) is dict else None
    if (
        type(result) is not dict
        or result.get("execution_status") != "NOT_EXECUTED"
        or result.get("source_qualified") is not False
        or result.get("model_called") is not False
        or result.get("orders_submitted") is not False
        or type(code) is not str
        or _SAFE_BOUNDARY_CODE.fullmatch(code) is None
    ):
        code = "PAPER_REPLAY_HISTORICAL_SOURCE_NOT_QUALIFIED"
    print(code, file=sys.stderr)
    return 2


def main(argv: list[str] | None = None) -> int:
    command_line = list(sys.argv[1:] if argv is None else argv)
    selected = {value.partition("=")[0] for value in command_line}
    if "--daily-replay-execute" in selected or "--advance-trading-days" in selected:
        if "--daily-replay-plan" in selected or (
            "--daily-replay-execute" in selected and "--advance-trading-days" in selected
        ):
            print("DAILY_REPLAY_MODE_MIXED_ACTIONS", file=sys.stderr)
            return 2
        return _daily_replay_execution_refused(command_line)
    if "--daily-replay-plan" in selected:
        return _daily_replay_plan_main(command_line)
    args = parse_args(command_line)
    profile = Path(args.profile).resolve()
    _assert_fresh_profile(profile)
    model_source_profile = args.model_source_profile.resolve(strict=True)
    if model_source_profile == profile:
        raise SystemExit("model source owner profile must differ from the isolated Paper account")
    profile.mkdir(parents=True, exist_ok=True)
    out_path = Path(args.out) if args.out else profile / "uat-evidence.json"

    day = datetime.fromisoformat(args.run_date).date()
    research_at = datetime.combine(day, _clock_time(args.run_time), tzinfo=SHANGHAI)
    fill_at = datetime.combine(day, _clock_time(args.fill_time), tzinfo=SHANGHAI)
    clock = ControlledPaperClock(research_at, fill_at)

    lease = ProfileLease.acquire(profile)
    model_source_lease = None
    application = None
    server = None
    thread = None
    http_statuses: dict[str, int] = {}
    operation_statuses: dict[str, object] = {}
    evidence: dict[str, object] = {
        "driver": "scripts/run_paper_real_uat.py",
        "profile": str(profile),
        "run_date": args.run_date,
        "run_time": args.run_time,
        "symbols": list(args.symbols),
        "clock_origin": "UAT_CONTROLLED_PAPER_TIME",
        "clock_uncertainty_seconds": 0,
        "clock_note": (
            "Only the Paper clock is driver-supplied, to trigger the chosen intraday slot "
            "deterministically. Model, market data and fill evidence come from the product "
            "factory unchanged. This is not a real wall-clock trading session."
        ),
        "evidence_class": (
            "HISTORICAL_CONTROLLED_REPLAY" if args.advance_trading_days
            else "CONTROLLED_PAPER_CYCLE"
        ),
        "user_paper_uat": "NOT_READY",
        "model_binding": {
            "binding_mode": "ORIGINAL_PROTECTED_OWNER_REFERENCE",
            "provider_id": args.model_provider_id,
            "model": args.model_name,
            "source_profile_path_sha256": hashlib.sha256(
                os.path.normcase(str(model_source_profile)).encode("utf-8")
            ).hexdigest(),
        },
    }
    prefix = args.command_prefix
    try:
        model_source_lease = ProfileLease.acquire(model_source_profile)
        application = create_bootstrap_application(
            profile,
            lease,
            resource_factory=resource_factory_for(
                clock,
                profile_lease=lease,
                model_source_profile=model_source_profile,
                model_source_lease=model_source_lease,
            ),
        )
        server = ThreadingHTTPServer(("127.0.0.1", 0), handler_for_bootstrap(application))
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        base = f"http://127.0.0.1:{server.server_port}"
        evidence["base_url"] = base

        def get(path: str, *, json_response: bool = True):
            deadline = time.monotonic() + args.timeout_seconds
            transient_503 = 0
            while True:
                try:
                    with urlopen(base + path, timeout=args.timeout_seconds) as response:
                        raw = response.read()
                        http_statuses[f"GET {path}"] = response.status
                    return json.loads(raw.decode("utf-8")) if (json_response and raw) else raw.decode("utf-8")
                except HTTPError as exc:
                    if exc.code != 503 or time.monotonic() >= deadline:
                        http_statuses[f"GET {path}"] = exc.code
                        exc.close()
                        raise DriverBoundaryError(f"HTTP_{exc.code}", path) from None
                    transient_503 += 1
                    http_statuses[f"GET {path} (transient 503 #{transient_503})"] = exc.code
                    exc.close()
                    evidence.setdefault("transient_status_failures", []).append(
                        {"path": path, "attempt": transient_503, "status": 503}
                    )
                    # A persistent 503 is a product defect worth reporting, not
                    # something to wait out for the whole timeout budget.
                    if transient_503 >= args.status_retries:
                        raise DriverBoundaryError("PERSISTENT_503", path) from None
                    time.sleep(0.5)

        def post(path: str, payload: dict[str, object], token: str):
            request = Request(
                base + path,
                data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
                headers={"Content-Type": "application/json", "X-AQN-CSRF": token, "Origin": base},
                method="POST",
            )
            try:
                with urlopen(request, timeout=args.timeout_seconds) as response:
                    raw = response.read()
                    http_statuses[f"POST {path}"] = response.status
            except HTTPError as exc:
                http_statuses[f"POST {path}"] = exc.code
                exc.close()
                raise DriverBoundaryError(f"HTTP_{exc.code}", path) from None
            return json.loads(raw.decode("utf-8")) if raw else None

        get("/health")
        get("/simulation.html", json_response=False)
        javascript = urlopen(base + "/workbench.js", timeout=60).read().decode("utf-8")
        token = json.loads(javascript.splitlines()[0].split("=", 1)[1].removesuffix(";"))

        operation_statuses["initialize"] = post(
            "/api/workbench/initialize_account",
            {"command_key": prefix + "-init", "initial_cash": args.initial_cash},
            token,
        ).get("status")
        derived = post(
            "/api/workbench/derive_account_configuration",
            {"minimal": build_minimal_configuration(args)},
            token,
        )
        operation_statuses["derive"] = derived.get("status")
        evidence["calendar_provenance"] = derived.get("calendar_provenance")
        operation_statuses["configure"] = post(
            "/api/workbench/configure_account",
            {"command_key": prefix + "-config", "configuration": derived["configuration"]},
            token,
        ).get("status")
        operation_statuses["assemble"] = post(
            "/api/workbench/assemble_account", {"command_key": prefix + "-assemble"}, token
        ).get("status")
        operation_statuses["open"] = post(
            "/api/workbench/open_paper_application", {"command_key": prefix + "-open"}, token
        ).get("status")

        scheduler = application.paper_application._scheduler
        original_runner = scheduler._runner

        def observed_runner(task):
            try:
                return original_runner(task)
            except Exception as exc:  # noqa: BLE001
                evidence.setdefault("runner_exceptions", []).append(_safe_error_metadata(exc))
                raise

        scheduler._runner = observed_runner
        state = get("/api/workbench")
        operation_statuses["bind_policy"] = post(
            "/api/workbench/bind_execution_policy", {"command_key": prefix + "-bind"}, token
        ).get("status")
        operation_statuses["resume"] = post(
            "/api/workbench/resume", {"command_key": prefix + "-resume"}, token
        )

        deadline = time.monotonic() + args.timeout_seconds
        last_task = None
        task_history: list[dict[str, object]] = []
        run_dates = (
            list(args.trading_days)
            if args.advance_trading_days
            else [args.run_date]
        )
        replay_stopped_reason = None
        for session_index, target_date in enumerate(run_dates):
            if session_index:
                day = datetime.fromisoformat(target_date).date()
                clock.set_session(
                    datetime.combine(day, _clock_time(args.run_time), tzinfo=SHANGHAI),
                    datetime.combine(day, _clock_time(args.fill_time), tzinfo=SHANGHAI),
                )
            matched_task = False
            while time.monotonic() < deadline:
                time.sleep(2)
                state = get("/api/workbench")
                candidate = (state.get("scheduler") or {}).get("last_task")
                if (
                    isinstance(candidate, dict)
                    and candidate.get("scheduled_for", "")[:10] == target_date
                    and candidate.get("status") in {"SUCCEEDED", "FAILED"}
                ):
                    last_task = candidate
                    task_history.append(candidate)
                    matched_task = True
                    break
            if not matched_task:
                replay_stopped_reason = "SCHEDULED_TASK_TIMEOUT"
                break
            if last_task.get("status") != "SUCCEEDED":
                replay_stopped_reason = "SCHEDULED_TASK_FAILED"
                break

            # Let the existing Paper fill worker finish before moving the
            # controlled clock to the next historical session.
            settle_deadline = min(deadline, time.monotonic() + 15)
            while time.monotonic() < settle_deadline:
                time.sleep(1)
                state = get("/api/workbench")
                order_values = (
                    (((state.get("runtime") or {}).get("ledger") or {}).get("orders") or {}).values()
                )
                if not any(
                    str(order.get("state", "")).upper()
                    in {"ACCEPTED", "PARTIALLY_FILLED", "PENDING"}
                    for order in order_values
                    if isinstance(order, dict)
                ):
                    break
            order_values = (
                (((state.get("runtime") or {}).get("ledger") or {}).get("orders") or {}).values()
            )
            if any(
                str(order.get("state", "")).upper()
                in {"ACCEPTED", "PARTIALLY_FILLED", "PENDING"}
                for order in order_values
                if isinstance(order, dict)
            ):
                replay_stopped_reason = "PAPER_FILL_PENDING_AT_SESSION_BOUNDARY"
                break

        # The status endpoint must stay readable AFTER the task has finished and
        # any order/fill has been committed.  Without this extra read a driver
        # that stops as soon as the task reports SUCCEEDED would never observe a
        # post-fill status outage.
        time.sleep(2)
        state = get("/api/workbench")
        post_task_status_read = True
        evidence["post_task_status_read"] = post_task_status_read

        if args.verify_restart:
            ledger_before = _ledger_projection(state)
            digest_before = _ledger_digest(state)
            version_before = ((state.get("runtime") or {}).get("ledger") or {}).get("version")
            try:
                server.shutdown()
                server.server_close()
                if thread is not None:
                    thread.join(timeout=10)
                server = None
                thread = None
                application.close()
                application = None

                application = create_bootstrap_application(
                    profile,
                    lease,
                    resource_factory=resource_factory_for(
                        clock,
                        profile_lease=lease,
                        model_source_profile=model_source_profile,
                        model_source_lease=model_source_lease,
                    ),
                )
                server = ThreadingHTTPServer(
                    ("127.0.0.1", 0), handler_for_bootstrap(application)
                )
                thread = Thread(target=server.serve_forever, daemon=True)
                thread.start()
                base = f"http://127.0.0.1:{server.server_port}"
                get("/health")
                get("/simulation.html", json_response=False)
                script = urlopen(base + "/workbench.js", timeout=args.timeout_seconds).read().decode("utf-8")
                token = json.loads(script.splitlines()[0].split("=", 1)[1].removesuffix(";"))
                reopen = post(
                    "/api/workbench/open_paper_application",
                    {"command_key": prefix + "-restart-open"}, token,
                )
                rebind = post(
                    "/api/workbench/bind_execution_policy",
                    {"command_key": prefix + "-restart-bind"}, token,
                )
                resume = post(
                    "/api/workbench/resume",
                    {"command_key": prefix + "-restart-resume"}, token,
                )
                restarted_state = get("/api/workbench")
                ledger_after = _ledger_projection(restarted_state)
                version_after = ((restarted_state.get("runtime") or {}).get("ledger") or {}).get("version")
                same_account = ledger_before.get("account_id") == ledger_after.get("account_id")
                same_ledger = digest_before == _ledger_digest(restarted_state)
                evidence["restart"] = {
                    "status": "PASS" if same_account and same_ledger else "FAILED",
                    "same_account": same_account,
                    "same_ledger": same_ledger,
                    "ledger_sha256_before": digest_before,
                    "ledger_sha256_after": _ledger_digest(restarted_state),
                    "ledger_version_before": version_before,
                    "ledger_version_after": version_after,
                    "application_status": (restarted_state.get("application") or {}).get("status"),
                    "readiness": restarted_state.get("readiness"),
                    "open_status": reopen.get("status"),
                    "bind_status": rebind.get("status"),
                    "resume_runtime_action": (resume.get("runtime") or {}).get("action"),
                }
                state = restarted_state
            except Exception as restart_exc:  # noqa: BLE001 - keep the run evidence if recovery fails
                evidence["restart"] = {
                    "status": "FAILED",
                    "same_account": False,
                    "same_ledger": False,
                    "error_type": type(restart_exc).__name__,
                    "error_code": getattr(restart_exc, "code", None),
                }

        ledger = ((state or {}).get("runtime") or {}).get("ledger") or {}
        outcomes = [task.get("outcome") for task in task_history]
        all_acceptances = [
            row
            for outcome in outcomes
            if isinstance(outcome, dict)
            for row in outcome.get("automatic_acceptances", [])
            if isinstance(row, dict)
        ]
        fills = [row for row in all_acceptances if row.get("status") == "FILLED"]
        actions = [row.get("action") for row in all_acceptances]
        task_succeeded = bool(task_history) and len(task_history) == len(run_dates) and all(
            task.get("status") == "SUCCEEDED"
            and isinstance(task.get("outcome"), dict)
            and task["outcome"].get("automatic_acceptance") == "COMPLETED"
            for task in task_history
        )
        buy_filled = any(row.get("action") == "BUY" for row in fills)
        sell_filled = any(row.get("action") in {"SELL", "EXIT", "REDUCE"} for row in fills)
        ledger_flat = not ledger.get("lots") and not any(
            str(order.get("state", "")).upper() in {"ACCEPTED", "PARTIALLY_FILLED", "PENDING"}
            for order in ledger.get("orders", {}).values()
            if isinstance(order, dict)
        )
        filled_round_trip = buy_filled and sell_filled and ledger_flat
        # A normal HOLD is a correct product outcome, not a failure: the model
        # decided not to trade.  Reporting it as FAILED would hide a healthy run
        # and would also let an all-HOLD product masquerade as "no failures".
        held_only = bool(actions) and set(actions) == {"HOLD"}
        restart_ok = (not args.verify_restart) or (
            (state or {}).get("application", {}).get("status") == "READY"
            and evidence.get("restart", {}).get("same_ledger") is True
        )
        if filled_round_trip and args.verify_restart and restart_ok:
            run_status = "PASS_BUY_T1_SELL_AND_RESTART"
        elif filled_round_trip and args.verify_restart and not restart_ok:
            run_status = "ROUND_TRIP_RESTART_FAILED"
        elif filled_round_trip:
            run_status = "PASS_BUY_T1_SELL_REPLAY"
        elif buy_filled and not sell_filled:
            run_status = "BUY_FILLED_T1_SELL_PENDING"
        elif task_succeeded and held_only and not ledger.get("orders"):
            run_status = "COMPLETED_HOLD"
        elif task_succeeded:
            run_status = "TASKS_COMPLETED_WITHOUT_ROUND_TRIP"
        else:
            run_status = "FAILED"
        evidence["capability_status"] = (
            "PASS_HISTORICAL_PAPER_ROUND_TRIP"
            if run_status == "PASS_BUY_T1_SELL_AND_RESTART"
            else "INCOMPLETE"
        )
        evidence.update(
            {
                "status": run_status,
                "http_statuses": http_statuses,
                "operation_statuses": operation_statuses,
                "application": {
                    "status": (state or {}).get("application", {}).get("status"),
                    "reasons": (state or {}).get("application", {}).get("reasons"),
                    "paper_order_capability": (state or {}).get("application", {}).get("paper_order_capability"),
                    "broker_capability": (state or {}).get("application", {}).get("broker_capability"),
                    "live_capability": (state or {}).get("application", {}).get("live_capability"),
                },
                "research_team": (state or {}).get("research_team"),
                "graph_research": (state or {}).get("graph_research"),
                "readiness": (state or {}).get("readiness"),
                "last_task": last_task,
                "task_history": task_history,
                "replay_dates": run_dates,
                "replay_stopped_reason": replay_stopped_reason,
                "actions": actions,
                "automatic_acceptances": all_acceptances,
                "ledger": {
                    "cash": ledger.get("cash"),
                    "available_cash": ledger.get("available_cash"),
                    "realized_pnl": ledger.get("realized_pnl"),
                    "version": ledger.get("version"),
                    "orders": ledger.get("orders"),
                    "lots": ledger.get("lots"),
                    "timing_pending": ledger.get("timing_pending"),
                    "initial_cash": ledger.get("initial_cash"),
                    "origin": ledger.get("origin"),
                },
            }
        )
    except Exception as exc:  # noqa: BLE001
        evidence.update(
            {
                "status": "FAILED",
                "failure": _safe_error_metadata(exc),
                "http_statuses": http_statuses,
                "operation_statuses": operation_statuses,
            }
        )
    finally:
        cleanup_failures: list[dict[str, object]] = []

        def attempt_cleanup(owner: str, action) -> None:
            try:
                action()
            except Exception as cleanup_exc:  # noqa: BLE001 - continue releasing every owner
                cleanup_failures.append(
                    {"owner": owner, **_safe_error_metadata(cleanup_exc)}
                )

        if server is not None:
            attempt_cleanup("http_server_shutdown", server.shutdown)
            attempt_cleanup("http_server_close", server.server_close)
        if thread is not None:
            attempt_cleanup("http_server_thread_join", lambda: thread.join(timeout=10))
            if thread.is_alive():
                cleanup_failures.append(
                    {"owner": "http_server_thread", "status": "STILL_RUNNING"}
                )
        if application is not None:
            attempt_cleanup("paper_application", application.close)
        if model_source_lease is not None:
            attempt_cleanup("model_source_lease", model_source_lease.close)
        attempt_cleanup("paper_account_lease", lease.close)
        if cleanup_failures:
            evidence["cleanup_failures"] = cleanup_failures
            if evidence.get("status") in {
                "PASS_BUY_T1_SELL_AND_RESTART", "PASS_BUY_T1_SELL_REPLAY", "COMPLETED_HOLD",
            }:
                evidence["status"] = "FAILED_CLEANUP"

    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(evidence, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    print(json.dumps(evidence, ensure_ascii=False, indent=2, default=str))
    print("EVIDENCE_WRITTEN", out_path)
    # A correct HOLD is a healthy product run even though it produced no fill.
    return 0 if evidence.get("status") in {
        "PASS_BUY_T1_SELL_AND_RESTART", "PASS_BUY_T1_SELL_REPLAY", "COMPLETED_HOLD",
    } else 1


if __name__ == "__main__":
    raise SystemExit(main())
