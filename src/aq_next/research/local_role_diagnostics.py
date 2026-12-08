"""Run the saved local role routes on fixed, non-executable diagnostic input."""
from datetime import datetime, timezone
import json
import re

from aq_next.paper_account_config import inspect_account_configuration
from aq_next.providers.budgeted import BudgetedProviderError, BudgetStore
from aq_next.providers.configured_model import (
    ConfiguredModelError, _role_client_credential_dispatch_fence, load_configured_model,
)
from aq_next.research.decision_pipeline import ResearchTask
from aq_next.research.team import (
    PERSONAL_LIMITED_SYNTHESIS_SCHEMA, ResearchTeamError, ResearchTeamRunner,
    _load_json_object, research_team_v2_response_format, validate_personal_limited_synthesis,
)
from aq_next.research.team_binding import MODEL_ROLE_IDS, digest


_INSTRUMENT = "CONTROLLED_DIAGNOSTIC"
_REF = "D1"
_GRANT = "local-role-diagnostics@1"
_USAGE_ACCOUNT = "local-role-diagnostics-account"


def _diagnostic_request(role_id, model_id, task, unavailable):
    limited = role_id == "synthesizer"
    response_format = research_team_v2_response_format(role_id, task, compact=True, limited_synthesis=limited)
    properties = response_format["json_schema"]["schema"]["properties"]
    if "instrument_id" in properties:
        properties["instrument_id"] = {"type": "string", "enum": [_INSTRUMENT]}
    if "direction" in properties:
        properties["direction"] = {"type": "string", "enum": ["ABSTAIN"]}
    for name in ("rationale", "summary"):
        if name in properties:
            properties[name]["maxLength"] = 64
    for name in ("counter_items", "invalidation_conditions"):
        if name in properties:
            properties[name]["maxItems"] = 1
            properties[name]["items"]["maxLength"] = 48
    if "evidence_refs" in properties:
        properties["evidence_refs"]["maxItems"] = 1
        properties["evidence_refs"]["items"] = {"type": "string", "enum": [_REF]}
    prompt = "Diagnostic only. Return short valid JSON. Skip reasoning."
    if model_id.casefold().startswith("qwen3"):
        prompt += " /no_think"
    controlled_input = {"role_id": role_id, "instrument_id": _INSTRUMENT, "evidence_refs": [_REF]}
    if limited:
        properties["unavailable"]["maxItems"] = 1
        properties["next_research"]["properties"]["reason"]["maxLength"] = 48
        controlled_input.update(
            schema_id=PERSONAL_LIMITED_SYNTHESIS_SCHEMA, task_id=task.task_id, snapshot_id=task.snapshot_id,
            strategy_version=task.strategy_version, unavailable=unavailable, intents=[],
        )
    controlled_input["evidence"] = "D1: No observations."
    messages = [
        {"role": "system", "content": prompt},
        {"role": "user", "content": json.dumps(controlled_input, separators=(",", ":"))},
    ]
    return messages, response_format


def _validate_output(role_id, content, task, unavailable):
    def resolve(refs):
        if refs != [_REF]:
            raise ResearchTeamError("TEAM_ROLE_OUTPUT_INVALID")
        return (_REF,)

    if role_id == "synthesizer":
        validate_personal_limited_synthesis(
            _load_json_object(content, strict_v2=True), task_id=task.task_id,
            snapshot_id=task.snapshot_id, strategy_version=task.strategy_version,
            unavailable=unavailable, evidence_refs=task.evidence_refs,
        )
    elif role_id == "counter_reviewer":
        ResearchTeamRunner._parse_counter(
            content, task=task, allowed_refs={_REF}, resolve=resolve,
            instrument_id=_INSTRUMENT, strict_v2=True,
        )
    else:
        analysis = ResearchTeamRunner._parse_analysis(
            content, role_id=role_id, task=task, allowed_refs={_REF}, resolve=resolve,
            expected_instrument_id=_INSTRUMENT,
        )
        if analysis["direction"] != "ABSTAIN":
            raise ResearchTeamError("TEAM_ROLE_OUTPUT_INVALID")


def run_local_role_diagnostics(profile, *, profile_lease, command_key):
    configuration_state = inspect_account_configuration(profile)
    configuration = configuration_state.get("configuration") or {}
    if (configuration_state.get("status") != "CONFIGURED"
            or configuration.get("schema") not in {"AQN-PAPER-ACCOUNT-CONFIG/6", "AQN-PAPER-ACCOUNT-CONFIG/7"}):
        raise ValueError("LOCAL_ROLE_DIAGNOSTICS_CONFIGURATION_REQUIRED")
    routes = configuration["team_role_routes"]
    if (tuple(row["role_id"] for row in routes) != MODEL_ROLE_IDS
            or any(row["primary"]["deployment"] != "USER_CONFIGURED_LOCAL" for row in routes)):
        raise ValueError("LOCAL_ROLE_DIAGNOSTICS_LOCAL_BINDING_REQUIRED")
    diagnostic_id = digest([configuration["digest"], command_key])
    task = ResearchTask(
        "TD" + diagnostic_id[:8], "SD" + diagnostic_id[:8], "paper-default@1",
        (_INSTRUMENT,), (_REF,), "", "", "CONTROLLED_DIAGNOSTIC", decision_schema_version=2,
    )
    unavailable = [{"instrument_id": _INSTRUMENT, "kind": "MARKET"}]
    report = {
        "schema": "AQN-LOCAL-ROLE-DIAGNOSTICS/1", "diagnostic_id": diagnostic_id,
        "status": "COMPLETED", "execution_authority": False, "qualification_published": False,
        "input_kind": "CONTROLLED_DIAGNOSTIC", "roles": [], "attempted_role_ids": [], "reason_code": None,
    }
    store = BudgetStore(profile / "model-budget.sqlite3", profile_lease=profile_lease)
    source_config = {"team_role_routes": routes}
    current_role = None
    phase = "BINDING"
    try:
        model = load_configured_model(
            profile, expected_model=configuration["model_name"], profile_lease=profile_lease,
        )
        if not model.config.enabled or model.model_location != "LOCAL":
            raise ConfiguredModelError("LOCAL_ROLE_DIAGNOSTICS_LOCAL_BINDING_REQUIRED")
        store.ensure_model_usage_grant(
            _GRANT, 1, _USAGE_ACCOUNT, source_config=source_config,
            max_output_tokens=max(row["primary"]["capacity"]["output_tokens"] for row in routes),
            max_input_bytes=max(row["primary"]["capacity"]["max_input_bytes"] for row in routes),
        )
        clients = {}
        for row in routes:
            current_role = row["role_id"]
            clients[current_role] = model.create_role_usage_client(
                row["primary"], store=store, grant_id=_GRANT, grant_version=1,
                account_id=_USAGE_ACCOUNT, usage_policy_source_config=source_config,
                output_cap=320 if current_role == "synthesizer" else 224,
            )
        for row in routes:
            current_role = row["role_id"]
            phase = "BINDING"
            client = clients[current_role]
            model_id = row["primary"]["requested_model_id"]
            messages, schema = _diagnostic_request(current_role, model_id, task, unavailable)
            with _role_client_credential_dispatch_fence(client):
                phase = "INFERENCE"
                report["attempted_role_ids"].append(current_role)
                completion = client.complete(
                    f"local-role:{diagnostic_id}:{current_role}",
                    messages, response_format=schema,
                )
            phase = "OUTPUT_VALIDATION"
            _validate_output(current_role, completion.content, task, unavailable)
            report["roles"].append({
                "role_id": current_role, "status": "VALIDATED", "request_id": completion.request_id,
                "model": model_id, "cached": completion.cached,
                "output_tokens": completion.output_tokens, "response_digest": digest(completion.content),
                "checked_at": datetime.now(timezone.utc).isoformat(),
            })
    except (ConfiguredModelError, BudgetedProviderError, ResearchTeamError) as exc:
        raw = getattr(exc, "code", None)
        code = raw if isinstance(raw, str) and re.fullmatch(r"[A-Z][A-Z0-9_]{2,120}", raw) else "LOCAL_ROLE_DIAGNOSTICS_FAILED"
        report.update(status="FAILED", reason_code=code, failed_role_id=current_role, failed_phase=phase)
    return report
