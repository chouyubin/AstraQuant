"""Recover a verified CONFIG/7 replacement and its same-ledger binding."""
from __future__ import annotations

from copy import deepcopy
from hashlib import sha256
import json
import os
import re
from pathlib import Path
import tempfile
from time import monotonic
from uuid import uuid4

from aq_next.data.akshare_free_market_data import AKSHARE_TENCENT_CONTRACT_ID
from aq_next.data.free_market_data import EFINANCE_PROVIDER_ID
from aq_next.data.personal_research_policy import (
    PERSONAL_LOCAL_RESEARCH, STRICT, validate_personal_research_model_route,
)
from aq_next.data.source_settings import _LOCK as _SOURCE_SETTINGS_LOCK
from aq_next.paper_account_assembly import (
    RECEIPT_NAME, _parse_receipt, _read_receipt, _rename_without_replace,
    inspect_account_assembly, reassemble_account_siblings,
)
from aq_next.paper_account_config import (
    FILE_NAME, SCHEMA_V7, _BOOKKEEPING_FIELDS, _build_body, _canonical, _command_key, _normalize_request,
    _parse_body, _preset_policy_risk_terms, validate_config4_current_bindings,
)
from aq_next.paper_daily_execution_bundle import build_daily_execution_bundle
from aq_next.paper_profile import policy_binding_digest
from aq_next.persistence.ledger import PaperLedgerStore, canonical
from aq_next.persistence.path_guard import assert_regular_owned_file


_JOURNAL = "paper-daily-source-transition.json"
_COMPLETE = "paper-daily-source-transition.complete.json"
_CONFIG_ARCHIVE = "paper-account-config.source-transition-before.json"
_ASSEMBLY_ARCHIVE = "paper-account-assembly.source-transition-before.json"
_SCHEMA = "AQN-PAPER-DAILY-SOURCE-TRANSITION/1"
_POOL_SCHEMA = "AQN-PAPER-STOCK-POOL-ADDITION/1"
_POOL_PREVIEW_SECONDS = 300


class DailySourceTransitionError(ValueError):
    def __init__(self, code):
        self.code = code
        super().__init__(code)


def _read(profile, name, *, optional=False):
    path = profile / name
    state = assert_regular_owned_file(path, allow_missing=optional)
    return path.read_bytes() if state is not None else None


def _staged(profile, name, raw):
    handle, temporary = tempfile.mkstemp(prefix=f".{name}.", suffix=".tmp", dir=profile)
    path = Path(temporary)
    try:
        with os.fdopen(handle, "wb") as writer:
            writer.write(raw)
            writer.flush()
            os.fsync(writer.fileno())
        return path
    except BaseException:
        path.unlink(missing_ok=True)
        raise


def _archive(profile, lease, name, raw):
    path = lease.assert_store_path(profile / name)
    existing = _read(profile, name, optional=True)
    if existing is not None:
        if existing != raw:
            raise DailySourceTransitionError("DAILY_SOURCE_TRANSITION_ARCHIVE_MISMATCH")
        return
    staged = _staged(profile, name, raw)
    try:
        _rename_without_replace(staged, path)
    finally:
        staged.unlink(missing_ok=True)


def _validate_plan_request(request):
    if type(request) is not dict or set(request) != {"command_key", "expected_configuration_digest"}:
        raise DailySourceTransitionError("DAILY_SOURCE_TRANSITION_REQUEST_INVALID")
    key = _command_key(request["command_key"])
    digest = request["expected_configuration_digest"]
    if type(digest) is not str or len(digest) != 64 or any(c not in "0123456789abcdef" for c in digest):
        raise DailySourceTransitionError("DAILY_SOURCE_TRANSITION_REQUEST_INVALID")
    return key, digest


def _target(before, key):
    from aq_next.execution.daily_open_policy import daily_policy_from_manifest

    if (before["schema"] != SCHEMA_V7 or before["data_binding_id"] != "EFINANCE"
            or before["daily_bar_source_provider_contract_ids"] != [EFINANCE_PROVIDER_ID]):
        raise DailySourceTransitionError("DAILY_SOURCE_TRANSITION_SOURCE_INVALID")
    manifest = deepcopy(before["daily_execution_bundle"]["policy_manifest"])
    manifest["policy_id"] = "PAPER-DAILY-TENCENT-" + before["digest"][:32]
    manifest["daily_open_simulation"]["source_provider_contract_ids"] = [AKSHARE_TENCENT_CONTRACT_ID]
    policy = daily_policy_from_manifest(manifest)
    request = {name: value for name, value in before.items()
               if name not in _BOOKKEEPING_FIELDS | {"digest"}}
    request.update(
        data_binding_id="AKSHARE",
        daily_bar_source_provider_contract_ids=[AKSHARE_TENCENT_CONTRACT_ID],
        policy_id=policy.policy_id, policy_digest=policy_binding_digest(manifest),
        daily_execution_bundle=build_daily_execution_bundle(policy),
    )
    request = _normalize_request(request, account_id=before["account_id"], initial_cash=before["initial_cash"])
    return _build_body(command_key=key, request=request), policy


def _pool_target(before, key, symbol):
    from aq_next.execution.daily_open_policy import daily_policy_from_config, daily_policy_from_manifest

    if (before["schema"] != SCHEMA_V7 or before.get("universe_mode") is not None
            or before.get("data_binding_id") not in {"AKSHARE", "EFINANCE"}):
        raise DailySourceTransitionError("PAPER_STOCK_POOL_CONFIGURATION_UNSUPPORTED")
    old_symbols = before["symbols"]
    if (type(symbol) is not str or re.fullmatch(r"[0-9]{6}\.(SH|SZ)", symbol) is None
            or symbol in old_symbols or symbol in before.get("exclude_symbols", ())):
        raise DailySourceTransitionError("PAPER_STOCK_POOL_ADDITION_INVALID")
    symbols = [*old_symbols, symbol]
    try:
        manifest = before["daily_execution_bundle"]["policy_manifest"]
        rules = manifest["rules"]
        lower = {rule["lower"] for rule in rules}
        upper = {rule["upper"] for rule in rules}
        lots, _cash, months = _preset_policy_risk_terms(manifest)
        if len(lower) != 1 or len(upper) != 1:
            raise ValueError("no common approved price bounds")
        identity = sha256(_canonical([before["digest"], symbol]).encode()).hexdigest()
        new_rule_policy = daily_policy_from_config(
            policy_id="PAPER-DAILY-POOL-" + identity[:32], known_at=manifest["known_at"],
            instruments=(symbol,), lower=next(iter(lower)), upper=next(iter(upper)),
            max_position_lots=lots, max_cash_fraction=manifest["max_cash_fraction"],
            minimum_listing_calendar_months=months,
            participation_rate=manifest["daily_open_simulation"]["participation_rate"],
            daily_bar_source_provider_contract_ids=tuple(before["daily_bar_source_provider_contract_ids"]),
            max_order_quantity=manifest["quantity_contract"]["max_order_quantity"],
        )
        # Derive only the added security's rule. Preserve the original fee
        # profiles, risk representation, and source/timing contracts exactly.
        rebuilt = {**manifest, "policy_id": new_rule_policy.policy_id,
                   "rules": [*rules, *new_rule_policy.manifest()["rules"]]}
        policy = daily_policy_from_manifest(rebuilt)
        request = {name: val for name, val in before.items()
                   if name not in _BOOKKEEPING_FIELDS | {"digest"}}
        request.update(
            symbols=symbols, policy_id=policy.policy_id, policy_digest=policy_binding_digest(rebuilt),
            daily_execution_bundle=build_daily_execution_bundle(policy),
        )
        normalized = _normalize_request(request, account_id=before["account_id"], initial_cash=before["initial_cash"])
        return _build_body(command_key=key, request=normalized), policy
    except (KeyError, TypeError, ArithmeticError, ValueError) as exc:
        raise DailySourceTransitionError("PAPER_STOCK_POOL_EXECUTION_RULE_UNAVAILABLE") from exc


def _valid_preview_ref(value):
    return type(value) is str and re.fullmatch(r"POOL-[0-9a-f]{32}", value) is not None


def _valid_revision(value):
    return type(value) is str and re.fullmatch(r"dsr_[0-9a-f]{32}", value) is not None


def _tracked(binding, *, provider, mode):
    return (type(binding) is dict and binding.get("provider_id") == provider
            and binding.get("configured") is True and binding.get("research_policy_mode") == mode
            and binding.get("source_revision_status") == "TRACKED"
            and _valid_revision(binding.get("source_revision")))


def _valid_target_prior(binding):
    return (_tracked(binding, provider="AKSHARE", mode=STRICT)
            or _tracked(binding, provider="AKSHARE", mode=PERSONAL_LOCAL_RESEARCH)
            or (type(binding) is dict and binding.get("provider_id") == "AKSHARE"
                and binding.get("configured") is False and binding.get("research_policy_mode") == STRICT
                and binding.get("source_revision_status") == "UNSAVED"
                and binding.get("source_revision") is None))


def _is_current_target(binding, plan):
    return (_tracked(binding, provider="AKSHARE", mode=PERSONAL_LOCAL_RESEARCH)
            and binding["source_revision"] == plan["target_revision"])


def _plan(profile):
    raw = _read(profile, _JOURNAL, optional=True)
    if raw is None:
        return None
    try:
        plan = json.loads(raw)
        if type(plan) is not dict or type(plan.get("ledger_version")) is not int:
            raise ValueError("invalid transition record")
        common = {"schema", "command_key", "before_sha256", "assembly_sha256", "ledger_version",
                  "old_config_digest", "new_config_digest"}
        pool_addition = plan.get("schema") == _POOL_SCHEMA
        if pool_addition:
            if (set(plan) != common | {"symbol", "preview_ref", "source_revision"}
                    or not _valid_preview_ref(plan["preview_ref"])
                    or not _valid_revision(plan["source_revision"])):
                raise ValueError("invalid stock pool transition record")
        else:
            if plan.get("schema") != _SCHEMA or set(plan) != common | {"old_source", "prior_target", "target_revision"}:
                raise ValueError("invalid source transition record")
            prior = plan["prior_target"]
            if (not _tracked(plan["old_source"], provider="EFINANCE", mode=STRICT)
                    or not _valid_target_prior(prior) or not _valid_revision(plan["target_revision"])
                    or ((prior["research_policy_mode"] == PERSONAL_LOCAL_RESEARCH)
                        != (prior["source_revision"] == plan["target_revision"]))):
                raise ValueError("invalid source revision in transition plan")
        before_raw = _read(profile, _CONFIG_ARCHIVE)
        assembly_raw = _read(profile, _ASSEMBLY_ARCHIVE)
        before = _parse_body(before_raw)
        assembly = _parse_receipt(assembly_raw)
        key, _ = _validate_plan_request({
            "command_key": plan["command_key"], "expected_configuration_digest": plan["old_config_digest"],
        })
        target, policy = _pool_target(before, key, plan["symbol"]) if pool_addition else _target(before, key)
        if (sha256(before_raw).hexdigest() != plan["before_sha256"]
                or sha256(assembly_raw).hexdigest() != plan["assembly_sha256"]
                or before["digest"] != plan["old_config_digest"]
                or target["digest"] != plan["new_config_digest"]
                or assembly["configuration_digest"] != before["digest"]
                or assembly["account_id"] != before["account_id"]
                or assembly["initial_cash"] != before["initial_cash"]):
            raise ValueError("transition archive does not match plan")
    except (ValueError, OSError, KeyError, TypeError) as exc:
        raise DailySourceTransitionError("DAILY_SOURCE_TRANSITION_JOURNAL_INVALID") from exc
    return plan, before, target, policy, assembly_raw


def _transition_keys(plan):
    if plan["schema"] == _POOL_SCHEMA:
        identity = sha256(_canonical([plan["command_key"], plan["new_config_digest"],
                                      plan["preview_ref"]]).encode()).hexdigest()
        return "stock-pool-bind:" + identity, "stock-pool-assembly:" + identity
    identity = sha256(_canonical([plan["command_key"], plan["new_config_digest"],
                                  plan["target_revision"]]).encode()).hexdigest()
    return "daily-source-bind:" + identity, "daily-source-assembly:" + identity


def _binding_proof(ledger, plan, before, target, *, missing_allowed=False):
    bind_key, _ = _transition_keys(plan)
    payload = {
        "action": "BIND_EXECUTION_POLICY", "policy_id": target["policy_id"],
        "policy_digest": target["policy_digest"], "calendar_id": target["calendar_id"],
        "calendar_days": target["schedule"]["trading_days"],
    }
    receipt = ledger.command_receipt(bind_key)
    if missing_allowed and receipt["status"] == "ABSENT":
        return False
    result = receipt.get("result") or {}
    state = ledger.snapshot()
    old_manifest = canonical(before["daily_execution_bundle"]["policy_manifest"])
    new_manifest = canonical(target["daily_execution_bundle"]["policy_manifest"])
    if (receipt["status"] != "COMMITTED" or receipt.get("request") != {
            "expected_version": plan["ledger_version"], "payload": payload}
            or result != {"status": "BOUND", "policy_id": target["policy_id"],
                          "calendar_id": target["calendar_id"], "version": plan["ledger_version"] + 1}
            or state["account_id"] != before["account_id"] or state["initial_cash"] != before["initial_cash"]
            or state["policy_bindings"].get(before["policy_id"]) != old_manifest
            or state["policy_bindings"].get(target["policy_id"]) != new_manifest
            or state["calendar_bindings"].get(target["calendar_id"]) != payload["calendar_days"]):
        raise DailySourceTransitionError("DAILY_SOURCE_TRANSITION_LEDGER_PROOF_INVALID")
    return True


def archived_daily_source_policy(profile, configuration, *, profile_lease):
    """Recognize the retired base only by the exact original Ledger append and archive."""
    context = _plan(profile)
    if context is None:
        return {}
    plan, before, target, _policy, _assembly = context
    if configuration != target:
        return {}
    ledger = PaperLedgerStore(profile / "paper.sqlite3", policies={}, calendars={},
                              profile_lease=profile_lease)
    _binding_proof(ledger, plan, before, target)
    return {before["policy_id"]: canonical(before["daily_execution_bundle"]["policy_manifest"])}


def daily_source_transition_bind_cut(profile, configuration, ledger):
    """Return the exact BIND audit boundary already adopted by the new Session."""
    context = _plan(profile)
    if context is None:
        return None
    plan, before, target, _policy, _archive_bytes = context
    if configuration != target:
        return None
    if not _completion(profile, plan):
        raise DailySourceTransitionError("DAILY_SOURCE_TRANSITION_PENDING")
    _binding_proof(ledger, plan, before, target)
    rows = ledger.event_facts(command_key=_transition_keys(plan)[0])["rows"]
    if len(rows) != 1 or type(rows[0].get("seq")) is not int:
        raise DailySourceTransitionError("DAILY_SOURCE_TRANSITION_LEDGER_PROOF_INVALID")
    return rows[0]["seq"]


def _is_assembled(profile, plan):
    assembly = _read_receipt(profile)
    return (assembly is not None and assembly["configuration_digest"] == plan["new_config_digest"]
            and assembly["command_key"] == _transition_keys(plan)[1])


def _completion(profile, plan):
    raw = _read(profile, _COMPLETE, optional=True)
    if raw is None:
        return False
    assembly = _read_receipt(profile)
    if (not _is_assembled(profile, plan) or json.loads(raw) != {
            "configuration_digest": plan["new_config_digest"], "assembly_digest": assembly["digest"]}):
        raise DailySourceTransitionError("DAILY_SOURCE_TRANSITION_COMPLETION_INVALID")
    return True


def assert_daily_source_transition_complete(profile, *, settings=None):
    context = _plan(profile)
    if context is not None:
        plan, _before, target, _policy, _assembly = context
        if not _completion(profile, plan) or _parse_body(_read(profile, FILE_NAME)) != target:
            raise DailySourceTransitionError("DAILY_SOURCE_TRANSITION_PENDING")
        if (plan["schema"] == _SCHEMA and settings is not None
                and not _is_current_target(settings().research_policy_binding("AKSHARE"), plan)):
            raise DailySourceTransitionError("DAILY_SOURCE_TRANSITION_TARGET_REVISION_CHANGED")


def _require_paused(ledger, scheduler):
    if ledger.get("new_enabled") is not False or scheduler.get("plan_state") != "PAUSED":
        raise DailySourceTransitionError("DAILY_SOURCE_TRANSITION_PAUSE_REQUIRED")
    if (ledger.get("hard_lock") or ledger.get("timing_pending") or "pending_changes" in ledger
            or not ledger.get("read_enabled") or not ledger.get("tail_enabled")
            or ledger.get("lots") or ledger.get("orders") or scheduler.get("emergency_stop")
            or scheduler.get("activation_recorded") is not False or scheduler.get("last_task") is not None):
        raise DailySourceTransitionError("DAILY_SOURCE_TRANSITION_NOT_QUIESCENT")


def switch_daily_source(bootstrap, request):
    """One owner command. Ledger bind, config publish and reassembly can resume independently."""
    from aq_next.data.configured_daily_paper import build_configured_daily_paper_factories
    from aq_next.paper_scheduler import PaperScheduler

    key, expected_digest = _validate_plan_request(request)
    profile, lease = bootstrap.profile_dir, bootstrap._profile_lease
    if os.name != "nt":
        raise DailySourceTransitionError("DAILY_SOURCE_TRANSITION_WINDOWS_REQUIRED")
    context = _plan(profile)
    config_raw = _read(profile, FILE_NAME)
    current = _parse_body(config_raw)
    ledger = PaperLedgerStore(profile / "paper.sqlite3", policies={}, calendars={}, profile_lease=lease)
    state = ledger.snapshot()
    if context is None:
        if current["digest"] != expected_digest:
            raise DailySourceTransitionError("DAILY_SOURCE_TRANSITION_CONFIGURATION_CHANGED")
        before = current
        target, policy = _target(before, key)
        assembly_raw = _read(profile, RECEIPT_NAME)
        if inspect_account_assembly(profile)["status"] != "ASSEMBLED":
            raise DailySourceTransitionError("DAILY_SOURCE_TRANSITION_ASSEMBLY_REQUIRED")
        paper = bootstrap.paper_application
        if paper is None and (bootstrap._paper_resources is not None
                              or bootstrap._partial_resource_close_cursor is not None):
            raise DailySourceTransitionError("DAILY_SOURCE_TRANSITION_HOST_NOT_QUIESCENT")
        scheduler = paper._scheduler if paper is not None else PaperScheduler(
            profile, profile_lease=lease, runner=lambda _task: None,
        )
        _require_paused(state, scheduler.status())
        if (state["origin"] != "PAPER_DEFAULT" or state["account_id"] != before["account_id"]
                or state["initial_cash"] != before["initial_cash"]
                or state["policy_bindings"] != {
                    before["policy_id"]: canonical(before["daily_execution_bundle"]["policy_manifest"])}
                or state["calendar_bindings"] != {before["calendar_id"]: before["schedule"]["trading_days"]}):
            raise DailySourceTransitionError("DAILY_SOURCE_TRANSITION_OLD_BINDING_INVALID")
        # Verify the saved model owner and D041 routes before changing files.
        validate_config4_current_bindings(profile, target, profile_lease=lease)
        for role in target["team_role_routes"]:
            for route in (role["primary"], *role["fallbacks"]):
                validate_personal_research_model_route(route, execution_mode="PAPER")
        settings = bootstrap._config6_data_source_settings_instance()
        old_source = settings.research_policy_binding("EFINANCE")
        prior_target = settings.research_policy_binding("AKSHARE")
        if not _tracked(old_source, provider="EFINANCE", mode=STRICT) or not _valid_target_prior(prior_target):
            raise DailySourceTransitionError("DAILY_SOURCE_TRANSITION_SOURCE_INVALID")
        target_revision = (prior_target["source_revision"]
                           if _tracked(prior_target, provider="AKSHARE", mode=PERSONAL_LOCAL_RESEARCH)
                           else "dsr_" + uuid4().hex)
        _detach_prepared_host(bootstrap)
        if ledger.snapshot() != state:
            raise DailySourceTransitionError("DAILY_SOURCE_TRANSITION_LEDGER_CHANGED")
        plan = {
            "schema": _SCHEMA, "command_key": key, "ledger_version": state["version"],
            "before_sha256": sha256(config_raw).hexdigest(),
            "assembly_sha256": sha256(assembly_raw).hexdigest(),
            "old_config_digest": before["digest"], "new_config_digest": target["digest"],
            "old_source": old_source, "prior_target": prior_target, "target_revision": target_revision,
        }
        _archive(profile, lease, _CONFIG_ARCHIVE, config_raw)
        _archive(profile, lease, _ASSEMBLY_ARCHIVE, assembly_raw)
        _archive(profile, lease, _JOURNAL, (_canonical(plan) + "\n").encode("utf-8"))
    else:
        plan, before, target, policy, assembly_raw = context
        if plan["schema"] != _SCHEMA:
            raise DailySourceTransitionError("DAILY_SOURCE_TRANSITION_AFTER_STOCK_POOL_UNSUPPORTED")
        if plan["command_key"] != key or plan["old_config_digest"] != expected_digest:
            raise DailySourceTransitionError("DAILY_SOURCE_TRANSITION_COMMAND_CONFLICT")
        if current not in (before, target):
            raise DailySourceTransitionError("DAILY_SOURCE_TRANSITION_CONFIGURATION_CHANGED")

    bound = _binding_proof(ledger, plan, before, target, missing_allowed=True)
    settings = bootstrap._config6_data_source_settings_instance()
    with _SOURCE_SETTINGS_LOCK:
        committed = current == target and _completion(profile, plan)
        if not committed:
            if state["new_enabled"] is not False or state.get("lots") or state.get("orders"):
                raise DailySourceTransitionError("DAILY_SOURCE_TRANSITION_PAUSE_REQUIRED")
            if not bound:
                if settings.research_policy_binding("EFINANCE") != plan["old_source"]:
                    raise DailySourceTransitionError("DAILY_SOURCE_TRANSITION_OLD_REVISION_CHANGED")
                try:
                    settings._commit_personal_tencent_revision(plan["prior_target"], plan["target_revision"])
                except ValueError as exc:
                    if str(exc) == "DAILY_SOURCE_TRANSITION_TARGET_REVISION_CHANGED":
                        raise DailySourceTransitionError(str(exc)) from exc
                    raise
            if not _is_current_target(settings.research_policy_binding("AKSHARE"), plan):
                raise DailySourceTransitionError("DAILY_SOURCE_TRANSITION_TARGET_REVISION_CHANGED")
            build_configured_daily_paper_factories(profile, "AKSHARE", profile_lease=lease)
            _complete_replacement(profile, lease, ledger, plan, before, target, policy, assembly_raw,
                                  current=current, state=state, bound=bound)
        elif not bound:
            raise DailySourceTransitionError("DAILY_SOURCE_TRANSITION_LEDGER_PROOF_INVALID")
        target_binding = settings.research_policy_binding("AKSHARE")
        current_valid = _is_current_target(target_binding, plan)
    assembly = inspect_account_assembly(profile)["assembly"]
    return {
        "status": "SWITCHED" if current_valid else "SOURCE_REVISION_CHANGED",
        "historical_status": "SWITCHED",
        "source_revision": plan["target_revision"],
        "current_source_revision": target_binding["source_revision"],
        "current_research_policy_mode": target_binding["research_policy_mode"],
        "command_key": key, "account_id": target["account_id"],
        "configuration_digest": target["digest"], "previous_configuration_digest": before["digest"],
        "previous_configuration_sha256": plan["before_sha256"], "assembly_digest": assembly["digest"],
        "previous_policy_id": before["policy_id"], "policy_id": target["policy_id"],
        "data_binding_id": "AKSHARE", "research_policy_mode": PERSONAL_LOCAL_RESEARCH,
        "required_next_action": "REVIEW_AND_START" if current_valid else "SOURCE_REVIEW_REQUIRED",
    }



def _complete_replacement(profile, lease, ledger, plan, before, target, policy, assembly_raw, *, current, state, bound):
    from aq_next.paper_scheduler import PaperScheduler
    from aq_next.paper_session import PaperSessionStore, _ledger_binding

    bind_key, assembly_key = _transition_keys(plan)
    if not bound:
        if current != before or state["version"] != plan["ledger_version"]:
            raise DailySourceTransitionError("DAILY_SOURCE_TRANSITION_LEDGER_CHANGED")
        owner = PaperLedgerStore(
            profile / "paper.sqlite3", policies={policy.policy_id: policy},
            calendars={target["calendar_id"]: tuple(target["schedule"]["trading_days"])},
            profile_lease=lease,
        )
        owner.bind_execution_policy(
            bind_key, plan["ledger_version"], policy=policy, calendar_id=target["calendar_id"],
            calendar_days=target["schedule"]["trading_days"],
        )
        _binding_proof(ledger, plan, before, target)
    if current == before:
        path = lease.assert_store_path(profile / FILE_NAME)
        payload = (_canonical(target) + "\n").encode("utf-8")
        staged = _staged(profile, FILE_NAME, payload)
        # As with Session replacement, the lease owns ambiguous
        # swap recovery and must retain its staged material.
        with lease.store_path_scope(path, allow_leaf_replacement=True):
            lease.replace_store_leaf(path, staged)
    # The original reassembly owner archives Session and Scheduler and appends
    # its Jobs sentinel. A committed BIND alone is never a completion signal.
    if not _is_assembled(profile, plan):
        if _read_receipt(profile) is None:
            _archive(profile, lease, RECEIPT_NAME, assembly_raw)
        reassemble_account_siblings(profile, lease, command_key=assembly_key)
    scheduler = PaperScheduler.open(profile, profile_lease=lease, runner=lambda _task: None)
    try:
        scheduler.control(assembly_key + ":pause", "PAUSE")
        paused_state = ledger.snapshot()
        _require_paused(paused_state, scheduler.status())
    finally:
        scheduler.close()
    if paused_state["version"] != plan["ledger_version"] + 1:
        raise DailySourceTransitionError("DAILY_SOURCE_TRANSITION_LEDGER_CHANGED")
    session = PaperSessionStore(profile, profile_lease=lease, configuration_digest=target["digest"])
    meta, _rows, _head, _previous = session._read_verified()
    if meta.get("ledger_binding_hash") != _ledger_binding(paused_state):
        raise DailySourceTransitionError("DAILY_SOURCE_TRANSITION_SESSION_BINDING_INVALID")
    final_assembly = inspect_account_assembly(profile)["assembly"]
    complete = {"configuration_digest": target["digest"], "assembly_digest": final_assembly["digest"]}
    _archive(profile, lease, _COMPLETE, (_canonical(complete) + "\n").encode("utf-8"))


def _detach_prepared_host(bootstrap):
    paper = bootstrap.paper_application
    if paper is not None:
        paper.close()
        bootstrap._paper_application = None
        bootstrap._paper_resources = None
        bootstrap._paper_runtime_open_state = "UNKNOWN"
        bootstrap._close_application_state = "UNKNOWN"
        bootstrap._close_resources_state = "UNKNOWN"


def _assert_pool_pause(bootstrap, state):
    from aq_next.paper_scheduler import PaperScheduler

    paper = bootstrap.paper_application
    if paper is None and (bootstrap._paper_resources is not None
                          or bootstrap._partial_resource_close_cursor is not None):
        raise DailySourceTransitionError("PAPER_STOCK_POOL_NOT_QUIESCENT")
    if paper is not None:
        if paper._auto_tick or any(
            worker is not None and worker.is_alive()
            for worker in (paper._scheduler_thread, paper._research_thread, paper._source_thread)
        ):
            raise DailySourceTransitionError("PAPER_STOCK_POOL_NOT_QUIESCENT")
        schedule = paper._scheduler.status()
    else:
        owner = PaperScheduler.open(bootstrap.profile_dir, profile_lease=bootstrap._profile_lease,
                                    runner=lambda _task: None)
        try:
            schedule = owner.status()
        finally:
            owner.close()
    try:
        _require_paused(state, schedule)
    except DailySourceTransitionError as exc:
        code = ("PAPER_STOCK_POOL_PAUSE_REQUIRED" if exc.code.endswith("_PAUSE_REQUIRED")
                else "PAPER_STOCK_POOL_NOT_QUIESCENT")
        raise DailySourceTransitionError(code) from exc


def _pool_source_revision(bootstrap, configuration):
    from aq_next.data.configured_daily_paper import build_configured_daily_paper_factories

    provider = configuration["data_binding_id"]
    try:
        factories = build_configured_daily_paper_factories(
            bootstrap.profile_dir, provider, profile_lease=bootstrap._profile_lease,
        )
        if len(factories) != 1 or not _valid_revision(factories[0].source_revision):
            raise ValueError("missing configured source owner")
        return factories[0].source_revision
    except (OSError, ValueError) as exc:
        raise DailySourceTransitionError("PAPER_STOCK_POOL_SOURCE_BINDING_UNAVAILABLE") from exc


def _pool_inputs(bootstrap, before, state, symbol):
    from aq_next.persistence.display_preferences import DisplayPreferences

    _assert_pool_pause(bootstrap, state)
    assembly = inspect_account_assembly(bootstrap.profile_dir)
    if assembly["status"] != "ASSEMBLED":
        raise DailySourceTransitionError("PAPER_STOCK_POOL_ASSEMBLY_REQUIRED")
    if (state["origin"] != "PAPER_DEFAULT" or state["account_id"] != before["account_id"]
            or state["initial_cash"] != before["initial_cash"]
            or state["policy_bindings"] != {
                before["policy_id"]: canonical(before["daily_execution_bundle"]["policy_manifest"])}
            or state["calendar_bindings"] != {before["calendar_id"]: before["schedule"]["trading_days"]}):
        raise DailySourceTransitionError("PAPER_STOCK_POOL_BINDING_UNSUPPORTED")
    preferences = DisplayPreferences(bootstrap._profile_lease).read()
    if (symbol not in preferences.get("candidate_symbols", ())
            or symbol not in preferences.get("chart_watchlist", ())):
        raise DailySourceTransitionError("PAPER_STOCK_POOL_SAVED_CANDIDATE_REQUIRED")
    return assembly["assembly"]["digest"], _pool_source_revision(bootstrap, before)


def preview_stock_pool_addition(bootstrap, request):
    if type(request) is not dict or set(request) != {"command_key", "symbol"}:
        raise DailySourceTransitionError("PAPER_STOCK_POOL_REQUEST_INVALID")
    key = _command_key(request["command_key"])
    profile, lease = bootstrap.profile_dir, bootstrap._profile_lease
    if os.name != "nt":
        raise DailySourceTransitionError("PAPER_STOCK_POOL_WINDOWS_REQUIRED")
    if _plan(profile) is not None:
        raise DailySourceTransitionError("PAPER_STOCK_POOL_PRIOR_TRANSITION_UNSUPPORTED")
    before = _parse_body(_read(profile, FILE_NAME))
    target, _policy = _pool_target(before, key, request["symbol"])
    state = PaperLedgerStore(profile / "paper.sqlite3", policies={}, calendars={},
                             profile_lease=lease).snapshot()
    assembly, revision = _pool_inputs(bootstrap, before, state, request["symbol"])
    validate_config4_current_bindings(profile, target, profile_lease=lease)
    receipt = {
        "status": "PREVIEW_AVAILABLE", "command_key": key, "preview_ref": "POOL-" + uuid4().hex,
        "expires_in_seconds": _POOL_PREVIEW_SECONDS, "account_id": before["account_id"],
        "configuration_digest": before["digest"], "ledger_version": state["version"],
        "previous_symbols": list(before["symbols"]), "symbols": list(target["symbols"]),
        "added_symbol": request["symbol"], "strategy_version": before["strategy_version"],
        "execution_authority": False,
    }
    bootstrap._stock_pool_preview = {
        **receipt, "target_digest": target["digest"], "assembly_digest": assembly,
        "source_revision": revision, "deadline": monotonic() + _POOL_PREVIEW_SECONDS,
    }
    return receipt


def confirm_stock_pool_addition(bootstrap, request):
    from aq_next.data.configured_daily_paper import _revision_scope

    if (type(request) is not dict or set(request) != {"command_key", "preview_ref"}
            or not _valid_preview_ref(request["preview_ref"])):
        raise DailySourceTransitionError("PAPER_STOCK_POOL_REQUEST_INVALID")
    key = _command_key(request["command_key"])
    ref = request["preview_ref"]
    profile, lease = bootstrap.profile_dir, bootstrap._profile_lease
    if os.name != "nt":
        raise DailySourceTransitionError("PAPER_STOCK_POOL_WINDOWS_REQUIRED")
    context = _plan(profile)
    raw = _read(profile, FILE_NAME)
    current = _parse_body(raw)
    ledger = PaperLedgerStore(profile / "paper.sqlite3", policies={}, calendars={}, profile_lease=lease)
    state = ledger.snapshot()
    if context is None:
        preview = bootstrap._stock_pool_preview
        if preview is None or preview["preview_ref"] != ref or preview["command_key"] != key:
            raise DailySourceTransitionError("PAPER_STOCK_POOL_PREVIEW_UNKNOWN")
        if monotonic() >= preview["deadline"]:
            raise DailySourceTransitionError("PAPER_STOCK_POOL_PREVIEW_EXPIRED")
        before = current
        if (before["digest"] != preview["configuration_digest"] or state["version"] != preview["ledger_version"]
                or state["account_id"] != preview["account_id"]):
            raise DailySourceTransitionError("PAPER_STOCK_POOL_PREVIEW_STALE")
        symbol = preview["added_symbol"]
        target, policy = _pool_target(before, key, symbol)
        assembly, revision = _pool_inputs(bootstrap, before, state, symbol)
        if (assembly != preview["assembly_digest"] or revision != preview["source_revision"]
                or target["digest"] != preview["target_digest"]):
            raise DailySourceTransitionError("PAPER_STOCK_POOL_PREVIEW_STALE")
        validate_config4_current_bindings(profile, target, profile_lease=lease)
        assembly_raw = _read(profile, RECEIPT_NAME)
        _detach_prepared_host(bootstrap)
        if ledger.snapshot() != state:
            raise DailySourceTransitionError("PAPER_STOCK_POOL_PREVIEW_STALE")
        if monotonic() >= preview["deadline"]:
            raise DailySourceTransitionError("PAPER_STOCK_POOL_PREVIEW_EXPIRED")
        plan = {
            "schema": _POOL_SCHEMA, "command_key": key, "preview_ref": ref, "symbol": symbol,
            "source_revision": revision, "ledger_version": state["version"],
            "before_sha256": sha256(raw).hexdigest(), "assembly_sha256": sha256(assembly_raw).hexdigest(),
            "old_config_digest": before["digest"], "new_config_digest": target["digest"],
        }
    else:
        plan, before, target, policy, assembly_raw = context
        if plan["schema"] != _POOL_SCHEMA:
            raise DailySourceTransitionError("PAPER_STOCK_POOL_PRIOR_TRANSITION_UNSUPPORTED")
        if plan["command_key"] != key or plan["preview_ref"] != ref:
            raise DailySourceTransitionError("PAPER_STOCK_POOL_CONFIRMATION_CONFLICT")
        if current not in (before, target):
            raise DailySourceTransitionError("PAPER_STOCK_POOL_CONFIGURATION_CHANGED")

    # Fence the source revision through the local commit. The configured-data
    # owner takes the Windows profile path gate before the settings mutex.
    settings = bootstrap._config6_data_source_settings_instance()
    with _revision_scope(settings):
        if context is None:
            if (_pool_source_revision(bootstrap, before) != plan["source_revision"]
                    or ledger.snapshot() != state or monotonic() >= preview["deadline"]):
                raise DailySourceTransitionError("PAPER_STOCK_POOL_PREVIEW_STALE")
            _archive(profile, lease, _CONFIG_ARCHIVE, raw)
            _archive(profile, lease, _ASSEMBLY_ARCHIVE, assembly_raw)
            _archive(profile, lease, _JOURNAL, (_canonical(plan) + "\n").encode("utf-8"))
            bootstrap._stock_pool_preview = None
        bound = _binding_proof(ledger, plan, before, target, missing_allowed=True)
        if current != target or not _completion(profile, plan):
            if (state["new_enabled"] is not False or state.get("orders") or state.get("lots")
                    or state.get("hard_lock") or state.get("timing_pending")):
                raise DailySourceTransitionError("PAPER_STOCK_POOL_NOT_QUIESCENT")
            if _pool_source_revision(bootstrap, before) != plan["source_revision"]:
                raise DailySourceTransitionError("PAPER_STOCK_POOL_SOURCE_BINDING_CHANGED")
            if not bound:
                _assert_pool_pause(bootstrap, ledger.snapshot())
            _complete_replacement(profile, lease, ledger, plan, before, target, policy, assembly_raw,
                                  current=current, state=state, bound=bound)
        elif not bound:
            raise DailySourceTransitionError("PAPER_STOCK_POOL_LEDGER_PROOF_INVALID")
    return {
        "status": "APPLIED", "command_key": key, "account_id": target["account_id"],
        "previous_configuration_digest": before["digest"], "configuration_digest": target["digest"],
        "ledger_version": plan["ledger_version"] + 1, "previous_symbols": before["symbols"],
        "symbols": target["symbols"], "strategy_version": target["strategy_version"],
        "plan_state_at_apply": "PAUSED", "orders_created": 0, "execution_authority": False,
    }
