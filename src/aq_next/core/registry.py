from __future__ import annotations

from datetime import datetime
import re
from typing import Any, Iterable, Mapping

from .models import Envelope, Registry, RegistryValidation


SPEC = "AQN-IR/0.1.1"
REF_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_.-]*@[1-9][0-9]*$")
WORLDS = {"SHARED", "A", "B", "C_CONFLICT", "C_RELIABLE", "D"}
ORIGINS = {"OBSERVED", "SYNTHETIC"}
ALLOWED_TYPES = {
    "Source", "Subject", "FieldMappingResult", "ReferenceEventEvidence", "FeeProfile", "FeeContext",
    "ResourceBoundResult", "ImportEvidence", "HistoricalResponse", "RuleProjection", "PriceModelProjection",
    "CalendarProjection", "StatusProjection", "EventDefinition", "FeeUniverse", "ProviderContract",
    "TransformSpec", "Criterion", "SufficiencyStandard", "MethodSpec", "ComputationPolicy",
    "LicenseProjection", "AuthorityRecord", "LotProjection", "ObligationProjection", "AllocationProjection",
    "VerificationReceipt", "RawInput", "AcceptedOrderProjection", "ConfirmationInputProjection",
    "GateProjection", "BoundRequest", "Case", "InvalidExample", "SampleCertificate",
}

# None means one of the controlled evidence/basis projection types.
REF_FIELDS: dict[str, set[str] | None] = {
    "source_ref": {"Source"},
    "subject_ref": {"Subject"},
    "definition_ref": {"EventDefinition"},
    "mapping_refs": {"FieldMappingResult"},
    "source_refs": {"Source"},
    "calendar_ref": {"CalendarProjection"},
    "status_refs": {"StatusProjection"},
    "contract_ref": {"ProviderContract"},
    "transform_ref": {"TransformSpec"},
    "standard_ref": {"SufficiencyStandard"},
    "coverage_standard_ref": {"SufficiencyStandard"},
    "criterion_ref": {"Criterion"},
    "criterion_refs": {"Criterion"},
    "universe_ref": {"FeeUniverse"},
    "rules_ref": {"RuleProjection"},
    "quantity_rule_ref": {"RuleProjection"},
    "price_model_ref": {"PriceModelProjection"},
    "method_ref": {"MethodSpec"},
    "input_ref": {"BoundRequest", "RawInput"},
    "domain_ref": {"BoundRequest"},
    "fee_profile_ref": {"FeeProfile"},
    "fee_context_ref": {"FeeContext"},
    "calendar_ref": {"CalendarProjection"},
    "computation_policy_ref": {"ComputationPolicy"},
    "allocation_plan_ref": {"AllocationProjection"},
    "lot_refs": {"LotProjection"},
    "obligation_refs": {"ObligationProjection"},
    "policy_ref": {"AuthorityRecord"},
    "authority_ref": {"AuthorityRecord"},
    "authority_record_ref": {"AuthorityRecord"},
    "verified_result_ref": {"ResourceBoundResult"},
    "evidence_ref": {"VerificationReceipt"},
    "target_ref": {"ResourceBoundResult"},
    "order_ref": {"AcceptedOrderProjection"},
    "event_ref": {"ReferenceEventEvidence"},
    "proposal_ref": {"BoundRequest"},
    "bound_ref": {"ResourceBoundResult"},
    "historical_response_ref": {"HistoricalResponse"},
    "request_evidence_ref": {"Source"},
    "raw_response_ref": {"Source"},
    "import_ref": {"ImportEvidence"},
    "canonicalizer_ref": {"MethodSpec"},
    "license_basis_refs": {"LicenseProjection"},
    "supersedes": None,
    "evidence_refs": None,
    "basis_refs": None,
    "assumptions": None,
    "invalidation_dependencies": None,
    "price_domain_basis_refs": None,
    "aggregation_basis_refs": None,
    "coverage_basis_refs": None,
    "closure_refs": None,
    "contradiction_refs": None,
    "conflicting_refs": None,
    "proof_refs": None,
    "page_refs": None,
    "termination_basis_refs": None,
    "description_ref": {"RuleProjection"},
}

EVIDENCE_TYPES = {
    "Source", "ImportEvidence", "HistoricalResponse", "RuleProjection", "FeeUniverse", "FeeContext",
    "CalendarProjection", "StatusProjection", "FieldMappingResult", "EventDefinition", "PriceModelProjection",
    "FeeProfile", "LotProjection", "ObligationProjection", "AllocationProjection", "LicenseProjection",
    "ProviderContract", "TransformSpec", "BoundRequest",
}


def _instant(raw: Any) -> datetime | None:
    if not isinstance(raw, str):
        return None
    try:
        value = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    except ValueError:
        return None
    return value if value.tzinfo is not None and value.utcoffset() is not None else None


def registry_from_dict(payload: Mapping[str, Any]) -> Registry:
    if set(payload) != {"spec", "entries"} or not isinstance(payload.get("entries"), list):
        raise ValueError("registry requires exactly spec and entries")
    entries: list[Envelope] = []
    for index, raw in enumerate(payload["entries"]):
        if not isinstance(raw, Mapping) or set(raw) != {"spec", "id", "type", "world", "available_at", "origin", "value"}:
            raise ValueError(f"entry {index} has missing or unknown envelope fields")
        if not isinstance(raw["value"], Mapping):
            raise ValueError(f"entry {index} value must be an object")
        entries.append(Envelope(**raw))
    return Registry(spec=payload["spec"], entries=tuple(entries))


def _walk_refs(value: Any, path: str = "value") -> Iterable[tuple[str, str, set[str] | None]]:
    if isinstance(value, Mapping):
        for key, child in value.items():
            child_path = f"{path}.{key}"
            # Raw source/negative fixture payload and human-facing diagnostics
            # are data, never executable reference fields.
            if key in {"content", "expected", "limitations", "message", "raw_text"}:
                continue
            if key in REF_FIELDS:
                allowed = REF_FIELDS[key]
                if child is None:
                    continue
                values = child if isinstance(child, list) else [child]
                for item in values:
                    if isinstance(item, str):
                        yield child_path, item, allowed
                    else:
                        yield child_path, "<non-string>", allowed
            else:
                yield from _walk_refs(child, child_path)
    elif isinstance(value, list):
        for index, child in enumerate(value):
            yield from _walk_refs(child, f"{path}[{index}]")


def validate_registry(
    registry: Registry,
    *,
    roots: tuple[str, ...] = (),
    knowledge_cutoff: str | None = None,
) -> RegistryValidation:
    errors: list[str] = []
    if registry.spec != SPEC or not registry.entries:
        errors.append("REGISTRY_SPEC_OR_EMPTY")
    by_id: dict[str, Envelope] = {}
    for entry in registry.entries:
        if entry.id in by_id:
            errors.append(f"DUPLICATE_ID:{entry.id}")
        by_id[entry.id] = entry
        if entry.spec != SPEC:
            errors.append(f"SPEC_INVALID:{entry.id}")
        if not REF_RE.fullmatch(entry.id):
            errors.append(f"REF_INVALID:{entry.id}")
        if entry.type not in ALLOWED_TYPES:
            errors.append(f"TYPE_INVALID:{entry.id}")
        if entry.world not in WORLDS:
            errors.append(f"WORLD_INVALID:{entry.id}")
        if entry.origin not in ORIGINS:
            errors.append(f"ORIGIN_INVALID:{entry.id}")
        envelope_time = _instant(entry.available_at)
        if envelope_time is None:
            errors.append(f"INSTANT_INVALID:{entry.id}.available_at")
        def check_nested_times(value: Any, path: str = "value") -> None:
            if isinstance(value, Mapping):
                acquired = _instant(value.get("acquired_at")) if "acquired_at" in value else None
                available = _instant(value.get("available_at")) if "available_at" in value else None
                if "acquired_at" in value and acquired is None:
                    errors.append(f"INSTANT_INVALID:{entry.id}:{path}.acquired_at")
                if "available_at" in value and available is None:
                    errors.append(f"INSTANT_INVALID:{entry.id}:{path}.available_at")
                if acquired is not None and available is not None and acquired > available:
                    errors.append(f"TIME_ORDER_INVALID:{entry.id}:{path}")
                for key, child in value.items():
                    child_path = f"{path}.{key}"
                    if key in {"content", "expected", "limitations", "message", "raw_text"}:
                        continue
                    if key in {"available_at", "known_at", "executed_at"}:
                        inner_time = _instant(child)
                        if inner_time is None or (envelope_time is not None and inner_time > envelope_time):
                            errors.append(f"TIME_AFTER_ENVELOPE:{entry.id}:{child_path}")
                    elif isinstance(child, (Mapping, list)):
                        check_nested_times(child, child_path)
            elif isinstance(value, list):
                for index, child in enumerate(value):
                    check_nested_times(child, f"{path}[{index}]")

        check_nested_times(entry.value)
    graph: dict[str, list[str]] = {entry.id: [] for entry in registry.entries}
    for entry in registry.entries:
        def find_unknown_ref_fields(value: Any, path: str = "value") -> None:
            if isinstance(value, Mapping):
                for key, child in value.items():
                    child_path = f"{path}.{key}"
                    if key in {"content", "expected", "limitations", "message", "raw_text"}:
                        continue
                    if (key.endswith("_ref") or key.endswith("_refs")) and key not in REF_FIELDS:
                        errors.append(f"REF_FIELD_UNSUPPORTED:{entry.id}:{child_path}")
                    else:
                        find_unknown_ref_fields(child, child_path)
            elif isinstance(value, list):
                for index, child in enumerate(value):
                    find_unknown_ref_fields(child, f"{path}[{index}]")

        find_unknown_ref_fields(entry.value)
        for path, ref, allowed in _walk_refs(entry.value):
            if not REF_RE.fullmatch(ref):
                errors.append(f"REF_INVALID:{entry.id}:{path}:{ref}")
                continue
            target = by_id.get(ref)
            if target is None:
                errors.append(f"MISSING_REF:{entry.id}:{ref}")
                continue
            graph[entry.id].append(ref)
            expected = EVIDENCE_TYPES if allowed is None and path.split(".")[-1] != "supersedes" else allowed
            if path.endswith("supersedes"):
                expected = {entry.type}
            if expected is not None and target.type not in expected:
                errors.append(f"WRONG_TYPE:{entry.id}:{ref}:{target.type}")
    visiting: set[str] = set()
    visited: set[str] = set()

    def visit(node: str) -> None:
        if node in visiting:
            errors.append(f"REFERENCE_CYCLE:{node}")
            return
        if node in visited:
            return
        visiting.add(node)
        for child in graph.get(node, []):
            visit(child)
        visiting.remove(node)
        visited.add(node)

    for node in graph:
        visit(node)

    selected_roots = roots or tuple(graph)
    cutoff = _instant(knowledge_cutoff) if knowledge_cutoff is not None else None
    if knowledge_cutoff is not None and cutoff is None:
        errors.append("KNOWLEDGE_CUTOFF_INVALID")
    synthetic: set[str] = set()

    def closure(root: str) -> set[str]:
        result: set[str] = set()
        stack = [root]
        while stack:
            current = stack.pop()
            if current in result or current not in by_id:
                continue
            result.add(current)
            stack.extend(graph.get(current, []))
        return result

    for root in selected_roots:
        if root not in by_id:
            errors.append(f"MISSING_ROOT:{root}")
            continue
        root_entry = by_id[root]
        nodes = closure(root)
        for node in nodes:
            entry = by_id[node]
            if root_entry.world == "SHARED" and entry.world != "SHARED":
                errors.append(f"WORLD_CLOSURE:{root}:{node}")
            elif root_entry.world != "SHARED" and entry.world not in {"SHARED", root_entry.world}:
                errors.append(f"WORLD_CLOSURE:{root}:{node}")
            if cutoff is not None:
                available = _instant(entry.available_at)
                if available is None or available > cutoff:
                    errors.append(f"AFTER_KNOWLEDGE_CUTOFF:{root}:{node}")
        if any(by_id[node].origin == "SYNTHETIC" for node in nodes):
            synthetic.add(root)
            if root_entry.origin == "OBSERVED":
                errors.append(f"SYNTHETIC_WRAPPED_AS_OBSERVED:{root}")
    return RegistryValidation(valid=not errors, errors=tuple(dict.fromkeys(errors)), synthetic_refs=tuple(sorted(synthetic)))
