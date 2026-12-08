"""Changed seam only: optimization context across original preset activation."""
import pytest

from aq_next.paper_presets import PaperPresetError, PaperPresetService
from test_executable_preset_service import (
    qualified_preset_host, _create_admissible_controlled_preset,
)


def test_optimization_preview_rechecks_before_new_activation_and_replays_receipt(qualified_preset_host):
    _, _, bootstrap, _, workspace, service = qualified_preset_host
    created, _ = _create_admissible_controlled_preset(service)
    digest = created["preset_digest"]
    calls = []
    allowed = [True]

    def guard(batch_id, preset_digest):
        calls.append((batch_id, preset_digest))
        if not allowed[0]:
            raise PaperPresetError("OPTIMIZATION_CANDIDATE_NOT_COMPLETE")
        return {"account_id": service._account_id, "batch_id": batch_id,
                "preset_digest": preset_digest}

    service._optimization_candidate_guard = guard
    preview = service.preview_activation({"preset_digest": digest, "optimization_batch_id": "batch-one"})
    assert preview["state"] == "PREVIEW_AVAILABLE"
    assert service._previews[preview["preview_ref"]]["optimization_batch_id"] == "batch-one"
    request = {"command_key": "optimization-reviewed-activation", "preview_ref": preview["preview_ref"]}
    before = service._application._runtime._ledger.snapshot()
    allowed[0] = False
    with pytest.raises(PaperPresetError, match="OPTIMIZATION_CANDIDATE_NOT_COMPLETE"):
        service.activate(request)
    assert service._application.preset_activation_receipt(request["command_key"]) is None
    assert service._application._runtime._ledger.snapshot() == before
    allowed[0] = True
    receipt = service.activate(request)
    assert len(calls) == 3
    allowed[0] = False
    assert service.activate(request) == receipt
    cold = PaperPresetService(application=bootstrap.paper_application, workspace=workspace,
                              optimization_candidate_guard=guard)
    assert cold.activate(request) == receipt
    assert len(calls) == 3  # A committed receipt stays recoverable with unavailable reports.


def test_optimization_preview_refuses_missing_or_mismatched_guard_without_affecting_manual(qualified_preset_host):
    _, _, _, _, _, service = qualified_preset_host
    created, manual = _create_admissible_controlled_preset(service)
    digest = created["preset_digest"]
    assert "optimization_batch_id" not in service._previews[manual["preview_ref"]]
    before_previews = set(service._previews)
    with pytest.raises(PaperPresetError, match="PAPER_PRESET_OPTIMIZATION_GUARD_UNAVAILABLE"):
        service.preview_activation({"preset_digest": digest, "optimization_batch_id": "batch-one"})
    for override in ({"account_id": "another-account"}, {"batch_id": "another-batch"},
                     {"preset_digest": "sha256:" + "0" * 64}):
        service._optimization_candidate_guard = lambda batch_id, preset_digest: {
            "account_id": service._account_id, "batch_id": batch_id,
            "preset_digest": preset_digest, **override,
        }
        with pytest.raises(PaperPresetError, match="PAPER_PRESET_OPTIMIZATION_BINDING_INVALID"):
            service.preview_activation({"preset_digest": digest, "optimization_batch_id": "batch-one"})
    with pytest.raises(PaperPresetError, match="PAPER_PRESET_OPTIMIZATION_BATCH_INVALID"):
        service.preview_activation({"preset_digest": digest, "optimization_batch_id": None})
    assert set(service._previews) == before_previews
