"""Explicit, account-bound handoff through the original profile-cut Authority.

Only public request/bundle digests cross machines. The source user's confirmed
target request and the target user's independently entered final package digest
are the trust boundary; a digest supplied inside a package is never trusted.
Financial capture, restore, successor validation and completion retain their
original owners. No transfer phase grants trading or clears a risk lock.
"""

from __future__ import annotations

from dataclasses import asdict
from pathlib import Path
import os
import re
import secrets
import uuid

from aq_next.persistence.path_guard import assert_owned_directory, assert_regular_owned_file
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.persistence.profile_cut_authority import (
    ProfileCutAuthority, ProfileCutAuthorityError, ProfileCutReceipt,
    _canonical, _sha256, _parse_json, _read_owned_file_bytes,
    _is_digest, _valid_uuid, _PRODUCTION_SCOPE, _sign,
    _receipt_from_mapping, _receipt_body, _cut_evidence_from_mapping,
    _evidence_matches_receipt,
)
from aq_next.providers.secret_store import atomic_write


TRANSFER_MARKER_NAME = "aqn-profile-transfer.json"
_MARKER_SCHEMA = "AQN-PROFILE-TRANSFER-BINDING/1"
_STATE_SCHEMA = "AQN-PROFILE-TRANSFER-STATE/1"
_REQUEST_SCHEMA = "AQN-PROFILE-TRANSFER-TARGET-REQUEST/1"
_PACKAGE_SCHEMA = "AQN-PROFILE-TRANSFER-PACKAGE/1"
_MAX_MARKER_BYTES = 4096
_MAX_PACKAGE_BYTES = 8 * 1024 * 1024
_BUNDLE_REF = re.compile(r"^profile-backup-[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$")
_PHASE_ERRORS = {
    "SOURCE_PREPARED": "PROFILE_TRANSFER_PENDING",
    "SOURCE_RETIRED": "PROFILE_TRANSFER_SOURCE_RETIRED",
    "TARGET_PENDING": "PROFILE_TRANSFER_TARGET_PENDING",
    "TARGET_READY": None,
}
_BINDING_KEYS = {
    "transfer_id", "profile_id", "account_id", "profile_binding", "role",
    "request_sha256",
}


def _invalid() -> ProfileCutAuthorityError:
    return ProfileCutAuthorityError("PROFILE_TRANSFER_STATE_INVALID")


def _text(value: object) -> bool:
    return type(value) is str and 0 < len(value) <= 200 and value.strip() == value


def _destination_binding(path: Path) -> str:
    # The original Paper manifest hashes a resolved path, but a restore target
    # must not exist yet. Resolve its already-owned parent with the same rules.
    assert_owned_directory(path.parent)
    canonical = os.path.normcase(str(path.parent.resolve(strict=True) / path.name))
    return _sha256(canonical.encode("utf-8"))


def _require_authority(authority: object) -> ProfileCutAuthority:
    if type(authority) is not ProfileCutAuthority or authority._scope != _PRODUCTION_SCOPE:
        raise _invalid()
    return authority


def validate_transfer_binding_bytes(raw: bytes) -> dict:
    if type(raw) is not bytes or not raw or len(raw) > _MAX_MARKER_BYTES:
        raise _invalid()
    value = _parse_json(raw, code="PROFILE_TRANSFER_STATE_INVALID")
    if (
        type(value) is not dict
        or set(value) != {"schema", "authority_id", "transfer_id", "profile_id",
                          "account_id", "profile_binding", "record_sha256"}
        or value["schema"] != _MARKER_SCHEMA
        or not _valid_uuid(value["authority_id"])
        or not _valid_uuid(value["transfer_id"])
        or not _text(value["profile_id"])
        or not _text(value["account_id"])
        or not _is_digest(value["profile_binding"])
        or not _is_digest(value["record_sha256"])
    ):
        raise _invalid()
    return value


def read_transfer_binding(profile_lease: ProfileLease) -> dict | None:
    try:
        if type(profile_lease) is not ProfileLease:
            raise _invalid()
        profile_lease.assert_owner()
        path = profile_lease.assert_store_path(profile_lease.profile_root / TRANSFER_MARKER_NAME)
        if assert_regular_owned_file(path, allow_missing=True) is None:
            return None
        return validate_transfer_binding_bytes(_read_owned_file_bytes(path, max_bytes=_MAX_MARKER_BYTES))
    except Exception as exc:
        if isinstance(exc, ProfileCutAuthorityError) and exc.code == "PROFILE_TRANSFER_STATE_INVALID":
            raise
        raise _invalid() from exc


def _binding(control: dict) -> dict:
    return {key: control[key] for key in sorted(_BINDING_KEYS)}


def _marker(authority_id: str, control: dict) -> dict:
    return {
        "schema": _MARKER_SCHEMA, "authority_id": authority_id,
        "transfer_id": control["transfer_id"], "profile_id": control["profile_id"],
        "account_id": control["account_id"], "profile_binding": control["profile_binding"],
        "record_sha256": _sha256(_canonical(_binding(control))),
    }


def _write_binding(profile_lease: ProfileLease, authority_id: str, control: dict, *, state=None) -> None:
    expected = _marker(authority_id, control)
    current = read_transfer_binding(profile_lease)
    if current is not None:
        if current == expected:
            return
        # A committed successor may precede publication of its profile hint.
        # Only the signed lineage permits advancing that hint, never rollback.
        if state is None:
            raise _invalid()
        lineage = _control_lineage(state, control["profile_id"], control["profile_binding"])
        if (not lineage or lineage[-1] != control
                or current not in [_marker(authority_id, item) for item in lineage[:-1]]):
            raise _invalid()
    atomic_write(
        profile_lease.profile_root / TRANSFER_MARKER_NAME,
        _canonical(expected) + b"\n", profile_lease=profile_lease,
    )


def _projection(control: dict | None) -> dict:
    return {
        "schema": _STATE_SCHEMA,
        "phase": control["phase"] if control else "NONE",
        "execution_allowed": control is None or control["phase"] == "TARGET_READY",
        "transfer_id": control["transfer_id"] if control else None,
        "profile_id": control["profile_id"] if control else None,
        "account_id": control["account_id"] if control else None,
        "reason_code": _PHASE_ERRORS[control["phase"]] if control else None,
        "target_request_sha256": control["request_sha256"] if control else None,
        "package_sha256": control["package_sha256"] if control else None,
        "activation_evidence": ("VERIFIED_LOCAL_RESTORE_COMPLETION" if control and control["phase"] == "TARGET_READY"
                                else "NOT_ESTABLISHED" if control else "NOT_A_TRANSFER"),
        "offline_copy_exclusivity_established": False,
    }


def _profile_identity(profile_lease: ProfileLease):
    from aq_next.paper_profile import load_paper_profile, profile_binding

    profile_lease.assert_owner()
    profile = load_paper_profile(profile_lease)
    binding = profile_binding(profile_lease.profile_root)
    if profile.profile_binding != binding:
        raise _invalid()
    return profile, binding


def _control_lineage(state, profile_id: str, binding: str) -> list[dict]:
    """Resolve the unique signed head without discarding historical controls."""
    matches = [
        control for control in state.transfer_controls.values()
        if control["profile_binding"] == binding or control["profile_id"] == profile_id
    ]
    if not matches:
        return []
    heads = [item for item in matches if item["transfer_id"] not in state.transfer_supersessions]
    if len(heads) != 1:
        raise _invalid()
    lineage = [heads[0]]
    while True:
        predecessors = [old for old, new in state.transfer_supersessions.items()
                        if new == lineage[0]["transfer_id"]]
        if not predecessors:
            break
        if len(predecessors) != 1:
            raise _invalid()
        predecessor = state.transfer_controls.get(predecessors[0])
        if predecessor is None or predecessor in lineage:
            raise _invalid()
        lineage.insert(0, predecessor)
    if {item["transfer_id"] for item in lineage} != {item["transfer_id"] for item in matches}:
        raise _invalid()
    return lineage


def _control_for_profile(state, profile_lease: ProfileLease, marker: dict | None) -> dict | None:
    if not state.transfer_controls and marker is None:
        return None
    profile, binding = _profile_identity(profile_lease)
    return _control_for_identity(state, profile, binding, marker)


def _control_for_identity(state, profile, binding: str, marker: dict | None) -> dict | None:
    lineage = _control_lineage(state, profile.profile_id, binding)
    if not lineage:
        if marker is not None:
            raise _invalid()
        return None
    control = lineage[-1]
    if control["profile_id"] != profile.profile_id or control["account_id"] != profile.account_id:
        raise _invalid()
    if marker is not None and marker not in [_marker(state.authority_id, item) for item in lineage]:
        raise _invalid()
    if control["profile_binding"] != binding:
        # A source retirement also bars a local restore of the same account
        # under a different path. A target never inherits that permission.
        if control["phase"] not in {"SOURCE_PREPARED", "SOURCE_RETIRED"}:
            raise _invalid()
    if control["phase"] == "TARGET_READY":
        completion = state.restore_completions.get(control["migration_id"])
        if completion is None or completion.target_profile_binding != binding:
            raise _invalid()
    return control


def _completed_source_control(state, control: dict | None, completed):
    if control is None or completed is None:
        raise _invalid()
    lineage = _control_lineage(state, control["profile_id"], control["profile_binding"])
    if not lineage or lineage[-1] != control:
        raise _invalid()
    origin = lineage[0]
    completion = state.restore_completions.get(origin["migration_id"])
    if (
        origin["phase"] != "TARGET_READY"
        or control["phase"] not in {"TARGET_READY", "SOURCE_PREPARED", "SOURCE_RETIRED"}
        or completion is None
        or (completed.completion_id, completed.migration_id, completed.cut_id,
            completed.profile_id, completed.account_id, completed.target_profile_binding)
        != (completion.completion_id, origin["migration_id"], origin["cut_id"],
            control["profile_id"], control["account_id"], control["profile_binding"])
    ):
        raise _invalid()
    return origin


def _source_restore_completion(authority: ProfileCutAuthority, profile_lease: ProfileLease):
    from aq_next.persistence.profile_restore_stage import (
        verify_profile_restore_completion, verify_restore_pending_marker,
    )

    restore_status = verify_restore_pending_marker(profile_lease.profile_root)
    if restore_status == "ABSENT":
        return None
    if restore_status != "COMPLETED":
        raise _invalid()
    try:
        return verify_profile_restore_completion(
            profile_cut_authority=authority, target_profile_lease=profile_lease,
        )
    except Exception as exc:
        raise _invalid() from exc


def require_completed_profile_transfer_source(
    *, authority: ProfileCutAuthority, profile_lease: ProfileLease,
) -> dict:
    """Qualify completed-transfer maintenance, never grant execution permission.

    The original completion marker must match the original signed completion.
    A subsequent prepared/retired source remains eligible only for maintenance;
    its ordinary execution gate continues to reject new execution.
    """
    from aq_next.persistence.profile_restore_stage import verify_profile_restore_completion

    try:
        _require_authority(authority)
        if assert_owned_directory(authority.root, allow_missing=True) is None:
            raise _invalid()
        with profile_lease.operation():
            completed = verify_profile_restore_completion(
                profile_cut_authority=authority, target_profile_lease=profile_lease,
            )
            marker = read_transfer_binding(profile_lease)
            with authority._locked() as (lease, store):
                state = authority._load_state(lease, store)
                control = _control_for_profile(state, profile_lease, marker)
                origin = _completed_source_control(state, control, completed)
                return {**_projection(control), "completed_transfer_id": origin["transfer_id"],
                        "migration_id": completed.migration_id,
                        "completion_id": completed.completion_id}
    except Exception as exc:
        raise _invalid() from exc


def read_profile_transfer_state(*, profile_lease: ProfileLease) -> dict:
    """Read current execution restriction; never initialize or infer trust."""
    try:
        marker = read_transfer_binding(profile_lease)
        authority = ProfileCutAuthority.open()
        if assert_owned_directory(authority.root, allow_missing=True) is None:
            if marker is not None:
                raise _invalid()
            return _projection(None)
        with authority._locked() as (lease, store):
            state = authority._load_state(lease, store)
            control = _control_for_profile(state, profile_lease, marker)
            profile_lease.assert_owner()
            return _projection(control)
    except Exception as exc:
        if isinstance(exc, ProfileCutAuthorityError) and exc.code == "PROFILE_TRANSFER_STATE_INVALID":
            raise
        raise _invalid() from exc


def read_profile_transfer_package(
    *, authority: ProfileCutAuthority, profile_lease: ProfileLease, transfer_id: str,
) -> dict:
    """Return an exact historical public package without changing its authority."""
    _require_authority(authority)
    if (not _valid_uuid(transfer_id)
            or assert_owned_directory(authority.root, allow_missing=True) is None):
        raise _invalid()
    with profile_lease.operation():
        profile, binding = _profile_identity(profile_lease)
        marker = read_transfer_binding(profile_lease)
        with authority._locked() as (lease, store):
            state = authority._load_state(lease, store)
            current = _control_for_identity(state, profile, binding, marker)
            control = state.transfer_controls.get(transfer_id)
            if (control is None or current is None
                    or (control["profile_id"], control["account_id"], control["profile_binding"])
                    != (profile.profile_id, profile.account_id, binding)):
                raise _invalid()
            package = state.transfer_packages.get(transfer_id)
            if package is None or control["package_sha256"] != _sha256(_canonical(package)):
                raise _invalid()
            return {"package": package, "package_sha256": control["package_sha256"],
                    "state": _projection(current), "package_transfer_id": transfer_id}


def _validate_request(request: object) -> dict:
    if (
        type(request) is not dict
        or set(request) != {"schema", "request_id", "target_authority_id", "target_key_id",
                            "challenge", "destination_binding", "profile_id", "account_id"}
        or request["schema"] != _REQUEST_SCHEMA
        or not _valid_uuid(request["request_id"])
        or not _valid_uuid(request["target_authority_id"])
        or not all(_is_digest(request[key]) for key in ("target_key_id", "challenge", "destination_binding"))
        or not all(_text(request[key]) for key in ("profile_id", "account_id"))
    ):
        raise _invalid()
    return request


def create_profile_transfer_target_request(
    *, authority: ProfileCutAuthority, destination_profile_root: str | Path,
    profile_id: str, account_id: str,
) -> dict:
    """Issue a public challenge for a new destination; no source is trusted yet."""
    _require_authority(authority)
    destination = Path(destination_profile_root).expanduser().absolute()
    with authority._locked() as (lease, store):
        state = authority._load_state(lease, store)
        request = _validate_request({
            "schema": _REQUEST_SCHEMA, "request_id": str(uuid.uuid4()),
            "target_authority_id": state.authority_id, "target_key_id": state.key_id,
            "challenge": secrets.token_hex(32), "destination_binding": _destination_binding(destination),
            "profile_id": profile_id, "account_id": account_id,
        })
        prior = [item for item in state.transfer_requests.values() if item["destination_binding"] == request["destination_binding"]]
        if prior:
            if len(prior) != 1 or (prior[0]["profile_id"], prior[0]["account_id"], prior[0]["target_authority_id"]) != (profile_id, account_id, state.authority_id):
                raise ProfileCutAuthorityError("PROFILE_TRANSFER_TARGET_ALREADY_RESERVED")
            return {"request": prior[0], "request_sha256": _sha256(_canonical(prior[0]))}
        if assert_owned_directory(destination, allow_missing=True) is not None:
            raise ProfileCutAuthorityError("PROFILE_TRANSFER_TARGET_EXISTS")
        authority._append_event(lease, store, state, "PROFILE_TRANSFER_TARGET_REQUESTED", {"request": request})
        return {"request": request, "request_sha256": _sha256(_canonical(request))}


def prepare_profile_transfer_source(
    *, authority: ProfileCutAuthority, profile_lease: ProfileLease,
    target_request: dict, confirmed_target_request_sha256: str,
    timeout_seconds: float = 30.0,
) -> dict:
    """Persist a no-cancel source fence before quiescence and the final V8 cut."""
    _require_authority(authority)
    request = _validate_request(target_request)
    request_sha256 = _sha256(_canonical(request))
    if not _is_digest(confirmed_target_request_sha256) or confirmed_target_request_sha256 != request_sha256:
        raise ProfileCutAuthorityError("PROFILE_TRANSFER_TARGET_CONFIRMATION_REQUIRED")
    profile, binding = _profile_identity(profile_lease)
    if (request["profile_id"], request["account_id"]) != (profile.profile_id, profile.account_id):
        raise _invalid()
    marker = read_transfer_binding(profile_lease)
    # Freeze and drain original commits before publishing the durable fence.
    with profile_lease.snapshot_barrier(timeout_seconds=timeout_seconds) as cut:
        # Recheck the original physical completion under the same barrier as
        # source preparation. An ordinary restore is not migration authority.
        completed = _source_restore_completion(authority, profile_lease)
        with authority._locked() as (lease, store):
            state = authority._load_state(lease, store)
            if request["target_authority_id"] == state.authority_id:
                raise ProfileCutAuthorityError("PROFILE_TRANSFER_TARGET_NOT_DISTINCT")
            prior = _control_for_identity(state, profile, binding, marker)
            if completed is not None:
                _completed_source_control(state, prior, completed)
            elif prior is not None:
                lineage = _control_lineage(state, profile.profile_id, binding)
                if lineage[0]["role"] == "TARGET":
                    raise _invalid()
            if prior is not None and prior["role"] == "SOURCE":
                if prior["request_sha256"] != request_sha256 or prior["profile_binding"] != binding:
                    raise _invalid()
                control = prior
            else:
                if prior is None and marker is not None:
                    raise _invalid()
                control = {
                    "transfer_id": str(uuid.uuid4()), "profile_id": profile.profile_id,
                    "account_id": profile.account_id, "profile_binding": binding,
                    "role": "SOURCE", "request_sha256": request_sha256,
                    "phase": "SOURCE_PREPARED", "cut_id": None,
                    "package_sha256": None, "migration_id": None,
                }
                profile_lease.assert_snapshot_cut(cut)
                payload = {"control": control, "request": request}
                if prior is not None:
                    if completed is None or prior["phase"] != "TARGET_READY":
                        raise _invalid()
                    payload["supersedes_transfer_id"] = prior["transfer_id"]
                authority._append_event(lease, store, state, "PROFILE_TRANSFER_SOURCE_PREPARED", payload)
            authority_id = state.authority_id
    # The original snapshot API forbids commits to the frozen profile. Publish
    # the hint using its original atomic writer only after the journal fence
    # has committed and the snapshot has ended. A crash here remains fenced.
    _write_binding(profile_lease, authority_id, control, state=state)
    return _projection(control)


def _validate_control(control: object) -> dict:
    if (
        type(control) is not dict
        or set(control) != _BINDING_KEYS | {"phase", "cut_id", "package_sha256", "migration_id"}
        or not _valid_uuid(control["transfer_id"])
        or not _text(control["profile_id"]) or not _text(control["account_id"])
        or not _is_digest(control["profile_binding"]) or not _is_digest(control["request_sha256"])
        or control["phase"] not in _PHASE_ERRORS
        or control["role"] not in {"SOURCE", "TARGET"}
        or not control["phase"].startswith(control["role"] + "_")
        or (control["cut_id"] is not None and not _valid_uuid(control["cut_id"]))
        or (control["migration_id"] is not None and not _valid_uuid(control["migration_id"]))
        or (control["package_sha256"] is not None and not _is_digest(control["package_sha256"]))
    ):
        raise _invalid()
    return control


def _validate_package(package: object) -> tuple[dict, ProfileCutReceipt, object]:
    if (
        type(package) is not dict
        or set(package) != {"schema", "transfer_id", "bundle_ref", "source_authority_id", "source_key_id",
                            "target_request", "source_receipt", "source_evidence", "source_signature"}
        or package["schema"] != _PACKAGE_SCHEMA
        or not _valid_uuid(package["transfer_id"])
        or type(package["bundle_ref"]) is not str or _BUNDLE_REF.fullmatch(package["bundle_ref"]) is None
        or not _valid_uuid(package["source_authority_id"])
        or not _is_digest(package["source_key_id"])
        or not _is_digest(package["source_signature"])
        or len(_canonical(package)) > _MAX_PACKAGE_BYTES
    ):
        raise _invalid()
    request = _validate_request(package["target_request"])
    receipt = _receipt_from_mapping(package["source_receipt"])
    evidence = _cut_evidence_from_mapping(package["source_evidence"], receipt)
    if (
        receipt.scope != _PRODUCTION_SCOPE
        or (receipt.authority_id, receipt.key_id) != (package["source_authority_id"], package["source_key_id"])
        or (receipt.profile_id, receipt.account_id) != (request["profile_id"], request["account_id"])
        or package["source_authority_id"] == request["target_authority_id"]
    ):
        raise _invalid()
    return request, receipt, evidence


def _require_source_closed(application: object, close_id: str, host_exit_owner: object | None) -> ProfileLease:
    from aq_next.paper_bootstrap import require_issued_bootstrap_application
    from aq_next import paper_host_lifecycle

    application = require_issued_bootstrap_application(application)
    lease = application._profile_lease
    if host_exit_owner is None:
        with paper_host_lifecycle._OWNERS_LOCK:
            candidates = [reference() for reference in paper_host_lifecycle._OWNERS.values()]
        candidates = [item for item in candidates if item is not None and item.matches_bootstrap(application, lease)]
        if len(candidates) != 1:
            raise ProfileCutAuthorityError("PROFILE_TRANSFER_SOURCE_CLOSE_UNAVAILABLE")
        host_exit_owner = candidates[0]
    if not paper_host_lifecycle.is_issued_host_exit_owner(host_exit_owner) or not host_exit_owner.matches_bootstrap(application, lease):
        raise ProfileCutAuthorityError("PROFILE_TRANSFER_SOURCE_CLOSE_UNAVAILABLE")
    status = host_exit_owner.host_exit_status(close_id=close_id)
    attempt = application.close_attempt_status(close_id=close_id)
    if (
        status.get("reason_code") != "PROFILE_TRANSFER_READY_FOR_CAPTURE"
        or status.get("host_worker_alive") is not False
        or attempt.state != "READY_FOR_LEASE_RELEASE"
        or attempt.close_worker_alive is not False
        or attempt.pending_paper_orders != 0
        or attempt.active_bootstrap_calls != 0
        or attempt.active_application_write_scopes != 0
    ):
        raise ProfileCutAuthorityError("PROFILE_TRANSFER_SOURCE_CLOSE_UNAVAILABLE")
    lease.assert_owner()
    return lease


def retire_profile_transfer_source(
    *, authority: ProfileCutAuthority, source_application: object,
    close_id: str | None, transfer_id: str, capture: object | None,
    source_host_exit_owner: object | None = None,
) -> dict:
    """Commit irreversible retirement only after original host drain and V8 cut.

    A retry of an already-retired transfer returns the same public package,
    including after process restart, without another capture or close attempt.
    """
    _require_authority(authority)
    if not _valid_uuid(transfer_id):
        raise _invalid()
    profile_lease = getattr(source_application, "_profile_lease", None)
    profile, binding = _profile_identity(profile_lease)
    with authority._locked() as (lease, store):
        state = authority._load_state(lease, store)
        control = state.transfer_controls.get(transfer_id)
        if control is None or (control["profile_id"], control["account_id"], control["profile_binding"]) != (profile.profile_id, profile.account_id, binding):
            raise _invalid()
        if control["phase"] == "SOURCE_RETIRED":
            _write_binding(profile_lease, state.authority_id, control, state=state)
            package = state.transfer_packages.get(transfer_id)
            if package is None:
                raise _invalid()
            return {"package": package, "package_sha256": control["package_sha256"], "state": _projection(control)}
    if not _valid_uuid(close_id):
        raise ProfileCutAuthorityError("PROFILE_TRANSFER_SOURCE_CLOSE_UNAVAILABLE")
    profile_lease = _require_source_closed(source_application, close_id, source_host_exit_owner)
    from aq_next.persistence.profile_backup import ProfileBackupReceipt

    if type(capture) is not ProfileBackupReceipt or capture.status != "COMPLETE" or type(capture.cut_receipt) is not ProfileCutReceipt:
        raise ProfileCutAuthorityError("PROFILE_TRANSFER_CAPTURE_REQUIRED")
    with profile_lease.snapshot_barrier(timeout_seconds=30.0) as cut:
        completed = _source_restore_completion(authority, profile_lease)
        with authority._locked() as (lease, store):
            state = authority._load_state(lease, store)
            control = state.transfer_controls.get(transfer_id)
            if control is None or control["phase"] != "SOURCE_PREPARED" or read_transfer_binding(profile_lease) != _marker(state.authority_id, control):
                raise _invalid()
            lineage = _control_lineage(state, profile.profile_id, binding)
            if not lineage or lineage[-1] != control:
                raise _invalid()
            if lineage[0]["role"] == "TARGET" or completed is not None:
                _completed_source_control(state, control, completed)
            admission = state.transfer_source_cuts.get(transfer_id)
            if admission is None or admission["cut_id"] != capture.cut_receipt.cut_id or admission["close_id"] != close_id:
                raise ProfileCutAuthorityError("PROFILE_TRANSFER_FRESH_CAPTURE_REQUIRED")
            checked = authority._revalidate_cut_locked(state, capture.cut_receipt, bundle_dir=capture.bundle_path)
            receipt = checked.receipt
            root_identity = assert_owned_directory(profile_lease.profile_root)
            if (
                (receipt.profile_id, receipt.account_id, receipt.profile_binding_sha256) != (profile.profile_id, profile.account_id, binding)
                or root_identity is None
                or (receipt.source_volume_id, receipt.source_file_id) != (str(int(root_identity.st_dev)), str(int(root_identity.st_ino)))
            ):
                raise _invalid()
            requests = [item for item in state.transfer_requests.values() if _sha256(_canonical(item)) == control["request_sha256"]]
            if len(requests) != 1:
                raise _invalid()
            unsigned = {
                "schema": _PACKAGE_SCHEMA, "transfer_id": transfer_id,
                "bundle_ref": Path(capture.bundle_path).name,
                "source_authority_id": state.authority_id, "source_key_id": state.key_id,
                "target_request": requests[0], "source_receipt": asdict(receipt),
                "source_evidence": _parse_json(_canonical(asdict(checked.source_evidence)), code="PROFILE_TRANSFER_STATE_INVALID"),
            }
            package = {**unsigned, "source_signature": _sign(state.key, unsigned)}
            control = {**control, "phase": "SOURCE_RETIRED", "cut_id": receipt.cut_id,
                       "package_sha256": _sha256(_canonical(package))}
            profile_lease.assert_snapshot_cut(cut)
            authority._append_event(lease, store, state, "PROFILE_TRANSFER_SOURCE_RETIRED", {"control": control, "package": package})
            return {"package": package, "package_sha256": control["package_sha256"], "state": _projection(control)}


def import_profile_transfer_package(
    *, authority: ProfileCutAuthority, bundle_dir: str | Path,
    destination_profile_root: str | Path, package: dict,
    confirmed_source_package_sha256: str,
) -> dict:
    """Admit a foreign cut only with the independently confirmed source digest."""
    _require_authority(authority)
    request, source_receipt, source_evidence = _validate_package(package)
    digest = _sha256(_canonical(package))
    if not _is_digest(confirmed_source_package_sha256) or confirmed_source_package_sha256 != digest:
        raise ProfileCutAuthorityError("PROFILE_TRANSFER_SOURCE_CONFIRMATION_REQUIRED")
    destination = Path(destination_profile_root).expanduser().absolute()
    if request["destination_binding"] != _destination_binding(destination) or Path(bundle_dir).name != package["bundle_ref"]:
        raise _invalid()
    with authority._locked() as (lease, store):
        state = authority._load_state(lease, store)
        if (
            state.transfer_requests.get(request["request_id"]) != request
            or (request["target_authority_id"], request["target_key_id"]) != (state.authority_id, state.key_id)
        ):
            raise ProfileCutAuthorityError("PROFILE_TRANSFER_TARGET_REQUEST_UNVERIFIED")
        owner = authority._load_profile_backup_owner()
        cold = authority._verify_cold_cut(owner, bundle_dir, source_receipt.manifest_sha256)
        authority._validate_cut_evidence(owner, cold, source_receipt.manifest_sha256)
        if _canonical(asdict(cold)) != _canonical(asdict(source_evidence)):
            raise ProfileCutAuthorityError("PROFILE_CUT_MANIFEST_MISMATCH")
        existing = state.transfer_controls.get(package["transfer_id"])
        if existing is not None:
            if existing["role"] != "TARGET" or existing["package_sha256"] != digest or existing["profile_binding"] != request["destination_binding"]:
                raise _invalid()
            receipt = state.receipts.get(existing["cut_id"])
            if receipt is None:
                raise _invalid()
            authority._revalidate_cut_locked(state, receipt, bundle_dir=bundle_dir)
            current = _control_lineage(state, existing["profile_id"], existing["profile_binding"])[-1]
            return {"transfer_id": existing["transfer_id"], "cut_receipt": receipt,
                    "state": _projection(current), "replayed": True}
        if assert_owned_directory(destination, allow_missing=True) is not None:
            raise ProfileCutAuthorityError("PROFILE_TRANSFER_TARGET_EXISTS")
        if any(item["profile_id"] == request["profile_id"] or item["profile_binding"] == request["destination_binding"] for item in state.transfer_controls.values()):
            raise _invalid()
        # A locally signed receipt preserves every cold-verified original owner
        # fact. It is an imported cut, never represented as a new live capture.
        unsigned = {**_receipt_body(source_receipt), "authority_id": state.authority_id,
                    "key_id": state.key_id, "cut_id": str(uuid.uuid4()),
                    "issued_sequence": state.sequence + 1, "cut_generation": 1}
        receipt = ProfileCutReceipt(**unsigned, signature=_sign(state.key, unsigned))
        control = {
            "transfer_id": package["transfer_id"], "profile_id": receipt.profile_id,
            "account_id": receipt.account_id, "profile_binding": request["destination_binding"],
            "role": "TARGET", "request_sha256": _sha256(_canonical(request)),
            "phase": "TARGET_PENDING", "cut_id": receipt.cut_id,
            "package_sha256": digest, "migration_id": None,
        }
        authority._append_event(lease, store, state, "PROFILE_TRANSFER_IMPORTED", {
            "control": control, "package": package, "receipt": asdict(receipt),
            "source_evidence": _parse_json(_canonical(asdict(cold)), code="PROFILE_TRANSFER_STATE_INVALID"),
            "confirmed_package_sha256": confirmed_source_package_sha256,
        })
        return {"transfer_id": control["transfer_id"], "cut_receipt": receipt,
                "state": _projection(control), "replayed": False}


def bind_profile_transfer_target(*, authority: ProfileCutAuthority, target_profile_lease: ProfileLease, transfer_id: str) -> dict:
    """Bind the newly published target marker; original restore stays pending."""
    _require_authority(authority)
    profile, binding = _profile_identity(target_profile_lease)
    with authority._locked() as (lease, store):
        state = authority._load_state(lease, store)
        control = state.transfer_controls.get(transfer_id)
        if (
            control is None or control["role"] != "TARGET"
            or (control["profile_id"], control["account_id"], control["profile_binding"]) != (profile.profile_id, profile.account_id, binding)
        ):
            raise _invalid()
        current = _control_for_identity(state, profile, binding, read_transfer_binding(target_profile_lease))
        if current is None:
            raise _invalid()
        _write_binding(target_profile_lease, state.authority_id, current, state=state)
        return _projection(current)


def finish_profile_transfer_target(
    *, authority: ProfileCutAuthority, target_profile_lease: ProfileLease,
    transfer_id: str, migration_id: str,
) -> dict:
    """Lift only this transfer gate after the original all-owner completion."""
    from aq_next.persistence.profile_restore_stage import verify_profile_restore_completion

    _require_authority(authority)
    completed = verify_profile_restore_completion(profile_cut_authority=authority, target_profile_lease=target_profile_lease)
    profile, binding = _profile_identity(target_profile_lease)
    if completed.migration_id != migration_id:
        raise _invalid()
    with authority._locked() as (lease, store):
        state = authority._load_state(lease, store)
        control = state.transfer_controls.get(transfer_id)
        if (
            control is None or control["role"] != "TARGET"
            or (control["profile_id"], control["account_id"], control["profile_binding"]) != (profile.profile_id, profile.account_id, binding)
            or completed.cut_id != control["cut_id"]
            or completed.target_profile_binding != binding
            or migration_id not in state.restore_completions
        ):
            raise _invalid()
        current = _control_for_identity(state, profile, binding, read_transfer_binding(target_profile_lease))
        if current is None:
            raise _invalid()
        _write_binding(target_profile_lease, state.authority_id, current, state=state)
        if current["transfer_id"] != transfer_id:
            if control["phase"] != "TARGET_READY" or control["migration_id"] != migration_id:
                raise _invalid()
            return _projection(current)
        if control["phase"] != "TARGET_READY":
            control = {**control, "phase": "TARGET_READY", "migration_id": migration_id}
            authority._append_event(lease, store, state, "PROFILE_TRANSFER_TARGET_READY", {"control": control})
        elif control["migration_id"] != migration_id:
            raise _invalid()
        return _projection(control)


def _apply_transfer_event(state, event: dict) -> None:
    """Replay only inside the original Authority's authenticated journal chain."""
    if state.scope != _PRODUCTION_SCOPE:
        raise _invalid()
    payload, kind = event["payload"], event["kind"]
    if kind == "PROFILE_TRANSFER_TARGET_REQUESTED":
        if set(payload) != {"request"}:
            raise _invalid()
        request = _validate_request(payload["request"])
        if (
            request["request_id"] in state.transfer_requests
            or request["target_authority_id"] != state.authority_id
            or request["target_key_id"] != state.key_id
        ):
            raise _invalid()
        state.transfer_requests[request["request_id"]] = request
        return
    if kind == "PROFILE_TRANSFER_SOURCE_PREPARED":
        if set(payload) not in ({"control", "request"}, {"control", "request", "supersedes_transfer_id"}):
            raise _invalid()
        request = _validate_request(payload["request"])
        control = _validate_control(payload["control"])
        if (
            control["phase"] != "SOURCE_PREPARED"
            or any(control[key] is not None for key in ("cut_id", "package_sha256", "migration_id"))
            or control["request_sha256"] != _sha256(_canonical(request))
            or control["profile_id"] != request["profile_id"]
            or control["account_id"] != request["account_id"]
            or request["target_authority_id"] == state.authority_id
            or control["transfer_id"] in state.transfer_controls
            or request["request_id"] in state.transfer_requests
        ):
            raise _invalid()
        lineage = _control_lineage(state, control["profile_id"], control["profile_binding"])
        if "supersedes_transfer_id" in payload:
            if not lineage or payload["supersedes_transfer_id"] != lineage[-1]["transfer_id"]:
                raise _invalid()
            prior = lineage[-1]
            completion = state.restore_completions.get(prior["migration_id"])
            if (
                prior["phase"] != "TARGET_READY" or completion is None
                or (prior["profile_id"], prior["account_id"], prior["profile_binding"])
                != (control["profile_id"], control["account_id"], control["profile_binding"])
                or (completion.profile_id, completion.account_id, completion.target_profile_binding,
                    completion.cut_id) != (control["profile_id"], control["account_id"],
                                           control["profile_binding"], prior["cut_id"])
                or prior["request_sha256"] == control["request_sha256"]
            ):
                raise _invalid()
            state.transfer_supersessions[prior["transfer_id"]] = control["transfer_id"]
        elif lineage:
            raise _invalid()
        state.transfer_controls[control["transfer_id"]] = control
        state.transfer_requests[request["request_id"]] = request
        return
    if kind == "PROFILE_TRANSFER_SOURCE_CUT_BOUND":
        if set(payload) != {"transfer_id", "cut_id", "close_id"}:
            raise _invalid()
        control = state.transfer_controls.get(payload["transfer_id"])
        receipt = state.receipts.get(payload["cut_id"])
        if (
            control is None or control["phase"] != "SOURCE_PREPARED"
            or receipt is None or not _valid_uuid(payload["close_id"])
            or receipt.profile_id != control["profile_id"]
            or receipt.account_id != control["account_id"]
            or receipt.profile_binding_sha256 != control["profile_binding"]
        ):
            raise _invalid()
        state.transfer_source_cuts[payload["transfer_id"]] = dict(payload)
        return
    if kind == "PROFILE_TRANSFER_SOURCE_RETIRED":
        if set(payload) != {"control", "package"}:
            raise _invalid()
        control = _validate_control(payload["control"])
        prior = state.transfer_controls.get(control["transfer_id"])
        request, receipt, evidence = _validate_package(payload["package"])
        package = payload["package"]
        admission = state.transfer_source_cuts.get(control["transfer_id"])
        if (
            prior is None or prior["phase"] != "SOURCE_PREPARED"
            or _binding(prior) != _binding(control) or control["phase"] != "SOURCE_RETIRED"
            or admission is None or admission["cut_id"] != receipt.cut_id
            or control["cut_id"] != receipt.cut_id or control["migration_id"] is not None
            or control["package_sha256"] != _sha256(_canonical(package))
            or state.receipts.get(receipt.cut_id) != receipt
            or receipt.cut_id in state.revocations
            or state.cut_evidence.get(receipt.cut_id) != evidence
            or state.transfer_requests.get(request["request_id"]) != request
            or package["source_authority_id"] != state.authority_id
            or package["source_key_id"] != state.key_id
            or package["source_signature"] != _sign(state.key, {k: v for k, v in package.items() if k != "source_signature"})
        ):
            raise _invalid()
        state.transfer_controls[control["transfer_id"]] = control
        state.transfer_packages[control["transfer_id"]] = package
        return
    if kind == "PROFILE_TRANSFER_IMPORTED":
        if set(payload) != {"control", "package", "receipt", "source_evidence", "confirmed_package_sha256"}:
            raise _invalid()
        control = _validate_control(payload["control"])
        request, source_receipt, source_evidence = _validate_package(payload["package"])
        receipt = _receipt_from_mapping(payload["receipt"])
        evidence = _cut_evidence_from_mapping(payload["source_evidence"], receipt)
        digest = _sha256(_canonical(payload["package"]))
        if (
            control["phase"] != "TARGET_PENDING" or control["migration_id"] is not None
            or control["transfer_id"] != payload["package"]["transfer_id"]
            or control["cut_id"] != receipt.cut_id or receipt.cut_id in state.receipts
            or control["package_sha256"] != digest or payload["confirmed_package_sha256"] != digest
            or control["request_sha256"] != _sha256(_canonical(request))
            or state.transfer_requests.get(request["request_id"]) != request
            or (request["target_authority_id"], request["target_key_id"]) != (state.authority_id, state.key_id)
            or (control["profile_id"], control["account_id"], control["profile_binding"]) != (request["profile_id"], request["account_id"], request["destination_binding"])
            or any(item["profile_id"] == control["profile_id"] or item["profile_binding"] == control["profile_binding"] for item in state.transfer_controls.values())
            or receipt.authority_id != state.authority_id or receipt.key_id != state.key_id
            or receipt.scope != _PRODUCTION_SCOPE or receipt.cut_generation != 1
            or receipt.issued_sequence != event["sequence"]
            or receipt.signature != _sign(state.key, _receipt_body(receipt))
            or not _evidence_matches_receipt(source_evidence, receipt)
            or _canonical(asdict(evidence)) != _canonical(asdict(source_evidence))
        ):
            raise _invalid()
        state.receipts[receipt.cut_id] = receipt
        state.receipt_digests[receipt.cut_id] = _sha256(_canonical(asdict(receipt)))
        state.cut_generations[receipt.cut_id] = 1
        state.cut_evidence[receipt.cut_id] = evidence
        state.transfer_controls[control["transfer_id"]] = control
        state.transfer_packages[control["transfer_id"]] = payload["package"]
        return
    if kind == "PROFILE_TRANSFER_TARGET_READY":
        if set(payload) != {"control"}:
            raise _invalid()
        control = _validate_control(payload["control"])
        prior = state.transfer_controls.get(control["transfer_id"])
        completion = state.restore_completions.get(control["migration_id"])
        if (
            prior is None or prior["phase"] != "TARGET_PENDING" or control["phase"] != "TARGET_READY"
            or {**prior, "phase": "TARGET_READY", "migration_id": control["migration_id"]} != control
            or completion is None or completion.cut_id != control["cut_id"]
            or completion.target_profile_binding != control["profile_binding"]
            or completion.profile_id != control["profile_id"] or completion.account_id != control["account_id"]
        ):
            raise _invalid()
        state.transfer_controls[control["transfer_id"]] = control
        return
    raise _invalid()


def _bind_transfer_source_cut(authority, authority_lease, store, state, source_lease, receipt) -> None:
    """Called only after the original live-capture admission was consumed."""
    from aq_next import paper_host_lifecycle

    matching = [item for item in state.transfer_controls.values() if item["profile_id"] == receipt.profile_id and item["role"] == "SOURCE"]
    if not matching:
        return
    if len(matching) != 1:
        raise _invalid()
    if matching[0]["phase"] == "SOURCE_RETIRED":
        return  # Read-only archival backups do not issue another handoff.
    with paper_host_lifecycle._OWNERS_LOCK:
        owners = [reference() for reference in paper_host_lifecycle._OWNERS.values()]
    owners = [item for item in owners if item is not None and getattr(item, "_lease", None) is source_lease]
    if len(owners) != 1:
        return  # A regular backup is valid, but cannot become a final handoff.
    owner = owners[0]
    status = owner.host_exit_status()
    try:
        _require_source_closed(owner.bootstrap, status["close_id"], owner)
    except Exception as exc:
        if getattr(exc, "code", None) in {"PROFILE_TRANSFER_SOURCE_CLOSE_UNAVAILABLE", "PAPER_HOST_EXIT_CLOSE_ID_NOT_FOUND", "PAPER_HOST_EXIT_CLOSE_ID_INVALID"}:
            return
        raise
    authority._append_event(authority_lease, store, state, "PROFILE_TRANSFER_SOURCE_CUT_BOUND", {
        "transfer_id": matching[0]["transfer_id"], "cut_id": receipt.cut_id, "close_id": status["close_id"],
    })


def _assert_transfer_grant_allowed(state, grant: dict) -> None:
    for control in state.transfer_controls.values():
        if control["role"] == "SOURCE" and control["profile_id"] == grant.get("profile_id"):
            raise ProfileCutAuthorityError(_PHASE_ERRORS[control["phase"]] or "PROFILE_TRANSFER_STATE_INVALID")
        if control["role"] == "TARGET" and control["cut_id"] == grant.get("cut_id"):
            if control["profile_binding"] != grant.get("destination_path_sha256") or control["phase"] != "TARGET_PENDING":
                raise _invalid()
