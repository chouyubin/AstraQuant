from __future__ import annotations

from dataclasses import replace
from datetime import datetime
from decimal import Decimal
from hashlib import sha256
from http.client import HTTPMessage
from io import BytesIO
import json
from pathlib import Path
import threading
from urllib.error import HTTPError

import pytest

import test_equity_disclosure_coverage as disclosure_fixtures
import test_team_role_router as router_fixtures
import test_research_team_v2_five_roles as team_fixtures
from aq_next.contracts import digest
from aq_next.data.equity_disclosures import (
    REMOTE_MODEL_INPUT,
    REQUIRED_LOCAL_USES,
    DisclosureCoverageRequest,
    EquityDisclosureProviderRegistry,
    QualifiedNewsDispatchCapability,
)
from aq_next.persistence.ledger import ClockReading
from aq_next.research.team import ResearchTeamRunner, ResearchTeamError
from aq_next.research.team_router import TeamRoleRouterError, TrustedTeamRoleRouter


_NEWS_CUTOFF = "2026-10-04T09:00:02+08:00"
_NEWS_SOURCE_AS_OF = _NEWS_CUTOFF
_NEWS_USES = tuple(sorted((*REQUIRED_LOCAL_USES, REMOTE_MODEL_INPUT)))


def _registry_evidence(snapshot_hash: str):
    request = disclosure_fixtures._request(_NEWS_CUTOFF)
    revision = disclosure_fixtures._ledger([], complete_through=_NEWS_CUTOFF, revisions=[])
    base, adapter, repository, _ = disclosure_fixtures._make_registry(
        request=request,
        records=[],
        revision=revision,
        source_as_of=_NEWS_SOURCE_AS_OF,
        rights_uses=_NEWS_USES,
    )
    registration = base._contracts[disclosure_fixtures.CONTRACT_ID]
    registration = replace(
        registration,
        resolve_request=lambda instrument_id, cutoff: (
            request if instrument_id == request.instrument_id and cutoff == request.knowledge_cutoff else None
        ),
    )
    registry = EquityDisclosureProviderRegistry((registration,))
    coverage = registry.issue_coverage(
        disclosure_fixtures.CONTRACT_ID,
        request,
        source_clock=disclosure_fixtures._trusted_clock(),
    )
    qualified = registry.validate_coverage(
        coverage,
        instrument_id=request.instrument_id,
        knowledge_cutoff=request.knowledge_cutoff,
        required_uses=_NEWS_USES,
    )
    assert qualified.status == "NO_EVENT"
    value = {
        "schema_id": "AQN-RUNTIME-NEWS-EVIDENCE/1",
        "snapshot_hash": snapshot_hash,
        "instrument_id": request.instrument_id,
        "knowledge_cutoff": request.knowledge_cutoff,
        "coverage": qualified.as_dict(),
    }
    entry = {
        "evidence_ref": f"news_announcement:{snapshot_hash}:{request.instrument_id}:{qualified.result_digest}",
        "kind": "NEWS_ANNOUNCEMENT",
        "instrument_id": request.instrument_id,
        "value": value,
    }
    evidence = {
        "schema": "AQN-RUNTIME-EVIDENCE/0.1",
        "snapshot_ref": "snapshot:v2:controlled-news-test",
        "snapshot_hash": snapshot_hash,
        "knowledge_cutoff": request.knowledge_cutoff,
        "data_origin": "SYNTHETIC",
        "provider_id": "CONTROLLED_TEST_SOURCE",
        "entries": [entry],
    }
    return registry, adapter, repository, request, coverage, evidence


def _revoke_remote_input(repository, request: DisclosureCoverageRequest) -> None:
    rights_ref = "receipt:rights:sse"
    basis_ref = "receipt:rights-basis:sse"
    rights = repository.read_evidence(rights_ref).payload()
    basis = repository.read_evidence(basis_ref).payload()
    local = list(REQUIRED_LOCAL_USES)
    rights["permitted_uses"] = local
    basis["permitted_uses"] = local
    repository.put_receipt(basis_ref, "RIGHTS_BASIS", basis)
    repository.put_receipt(rights_ref, "RIGHTS", rights)


def _build_formal_router(
    tmp_path,
    *,
    fallback=False,
    opener_overrides=None,
    isolated_profile_lease_factory,
):
    base_binding, records, budget, base_router, clients, openers = router_fixtures._make_router(
        tmp_path,
        fallback=fallback,
        persist_binding=False,
        opener_overrides=opener_overrides,
        isolated_profile_lease_factory=isolated_profile_lease_factory,
    )
    registry, adapter, repository, request, coverage, evidence = _registry_evidence(
        base_binding["snapshot_hash"],
    )
    binding_payload = {key: value for key, value in base_binding.items() if key != "binding_hash"}
    binding_payload["evidence_digest"] = digest(evidence)
    from aq_next.research.team_binding import build_team_binding

    binding = build_team_binding(binding_payload)
    records.put_binding(binding)
    capability = registry.issue_dispatch_capability(
        binding=binding,
        evidence=evidence,
        instrument_ids=(request.instrument_id,),
        required_uses=_NEWS_USES,
    )
    router = TrustedTeamRoleRouter(
        binding=binding,
        record_store=records,
        route_clients=clients,
        capacity_registry=base_router._capacity_registry,
        clock=lambda: ClockReading(router_fixtures._POINT, router_fixtures._POINT, "CONTROLLED_TEST_CLOCK"),
        clock_ready=lambda: True,
        news_dispatch_capability=capability,
    )
    return binding, records, budget, router, openers, registry, adapter, repository, request, coverage, evidence, capability


class _RevokeThenFail:
    def __init__(self, revoke):
        self.revoke = revoke
        self.calls = []

    def __call__(self, request, *, timeout):
        self.calls.append((request, timeout))
        self.revoke()
        raise HTTPError(request.full_url, 500, "controlled failure", HTTPMessage(), BytesIO(b"ignored"))


class _TrackingSemaphore:
    def __init__(self, inner):
        self.inner = inner
        self._lock = threading.Lock()
        self._active = 0
        self.waiting = threading.Event()

    def acquire(self, timeout=None):
        with self._lock:
            if self._active:
                self.waiting.set()
        acquired = self.inner.acquire(timeout=timeout)
        if acquired:
            with self._lock:
                self._active += 1
        return acquired

    def release(self):
        with self._lock:
            self._active -= 1
        self.inner.release()


def test_revoked_news_rights_after_primary_failure_block_fallback(
    tmp_path, *, isolated_profile_lease_factory
):
    planned = router_fixtures._binding(fallback=True)
    primary = next(row for row in planned["roles"] if row["role_id"] == "market_analyst")["primary"]
    secondary = next(row for row in planned["roles"] if row["role_id"] == "market_analyst")["fallbacks"][0]
    primary_opener = _RevokeThenFail(lambda: _revoke_remote_input(repository, request))
    fallback_opener = router_fixtures._Opener(content='{"ok":true}')
    overrides = {digest(primary): primary_opener, digest(secondary): fallback_opener}
    binding, records, budget, router, openers, registry, adapter, repository, request, coverage, evidence, capability = (
        _build_formal_router(
            tmp_path, fallback=True, opener_overrides=overrides,
            isolated_profile_lease_factory=isolated_profile_lease_factory,
        )
    )
    # Rebind the callback after fixture construction, so it mutates the exact
    # repository held by the issued capability.
    primary_opener.revoke = lambda: _revoke_remote_input(repository, request)
    request_row, _ = router_fixtures._create_request(
        binding, records, router, role_id="market_analyst", request_id="rights-revoked-after-primary",
    )

    with pytest.raises(TeamRoleRouterError, match="NEWS_DISPATCH_NOT_AUTHORIZED"):
        router.complete_role("market_analyst", request_row["request_id"], router_fixtures._MESSAGES,
                             router_fixtures._RESPONSE_FORMAT)

    journal = records.list_requests(binding["run_id"])[0]
    assert [row["start"]["route_index"] for row in journal["attempts"]] == [0]
    assert journal["attempts"][0]["result"]["status"] == "FAILED"
    assert journal["attempts"][0]["result"]["error_code"] == "HTTP_ERROR"
    assert journal["result"]["status"] == "FAILED"
    assert journal["result"]["error_code"] == "NEWS_DISPATCH_NOT_AUTHORIZED"
    assert len(primary_opener.calls) == 1
    assert fallback_opener.calls == []
    assert budget.state(router_fixtures._GRANT_ID).used_calls == 1
    assert adapter.calls == 1


def test_rights_revoked_while_waiting_for_shared_route_queue_blocks_send(
    tmp_path, *, isolated_profile_lease_factory
):
    entered = threading.Event()
    release = threading.Event()

    def hold_primary(_request):
        entered.set()
        assert release.wait(5)

    opener = router_fixtures._Opener(content='{"ok":true}', before_response=hold_primary)
    route = router_fixtures._route()
    binding, records, budget, router, openers, registry, adapter, repository, request, coverage, evidence, capability = (
        _build_formal_router(
            tmp_path, opener_overrides={digest(route): opener},
            isolated_profile_lease_factory=isolated_profile_lease_factory,
        )
    )
    tracked = _TrackingSemaphore(next(iter(router._semaphores.values())))
    for key in tuple(router._semaphores):
        router._semaphores[key] = tracked
    first, _ = router_fixtures._create_request(
        binding, records, router, role_id="market_analyst", request_id="queue-first",
    )
    second, _ = router_fixtures._create_request(
        binding, records, router, role_id="fundamental_analyst", request_id="queue-second",
    )
    results = {}

    def complete(label, row, role):
        try:
            results[label] = router.complete_role(role, row["request_id"], router_fixtures._MESSAGES,
                                                  router_fixtures._RESPONSE_FORMAT)
        except Exception as exc:  # captured for assertion in the main test thread
            results[label] = exc

    first_thread = threading.Thread(target=complete, args=("first", first, "market_analyst"))
    second_thread = threading.Thread(target=complete, args=("second", second, "fundamental_analyst"))
    first_thread.start()
    assert entered.wait(5)
    second_thread.start()
    assert tracked.waiting.wait(5)
    _revoke_remote_input(repository, request)
    release.set()
    first_thread.join(5)
    second_thread.join(5)

    assert not first_thread.is_alive() and not second_thread.is_alive()
    assert not isinstance(results["first"], Exception)
    assert isinstance(results["second"], TeamRoleRouterError)
    assert results["second"].code == "NEWS_DISPATCH_NOT_AUTHORIZED"
    journals = {row["request"]["request_id"]: row for row in records.list_requests(binding["run_id"])}
    assert len(journals[first["request_id"]]["attempts"]) == 1
    assert journals[first["request_id"]]["result"]["status"] == "SUCCEEDED"
    assert journals[second["request_id"]]["attempts"] == ()
    assert journals[second["request_id"]]["result"] is None
    assert journals[second["request_id"]]["attempts"] == ()
    assert len(opener.calls) == 1
    assert budget.state(router_fixtures._GRANT_ID).used_calls == 1
    assert adapter.calls == 1


def test_authorized_fallback_selects_one_durable_attempt_and_cached_replay_skips_news_fetch(
    tmp_path, *, isolated_profile_lease_factory
):
    planned = router_fixtures._binding(fallback=True)
    role = next(row for row in planned["roles"] if row["role_id"] == "market_analyst")
    primary_opener = router_fixtures._FailingOpener()
    fallback_opener = router_fixtures._Opener(content='{"ok":true}')
    binding, records, budget, router, openers, registry, adapter, repository, request, coverage, evidence, capability = (
        _build_formal_router(
            tmp_path,
            fallback=True,
            opener_overrides={digest(role["primary"]): primary_opener,
                              digest(role["fallbacks"][0]): fallback_opener},
            isolated_profile_lease_factory=isolated_profile_lease_factory,
        )
    )
    request_row, _ = router_fixtures._create_request(
        binding, records, router, role_id="market_analyst", request_id="authorized-fallback",
    )
    first = router.complete_role("market_analyst", request_row["request_id"], router_fixtures._MESSAGES,
                                 router_fixtures._RESPONSE_FORMAT)
    assert first.selected_attempt_id.endswith(digest(role["fallbacks"][0])[:16])
    assert [row.route_index for row in first.attempts] == [0, 1]
    assert len(primary_opener.calls) == len(fallback_opener.calls) == 1
    assert budget.state(router_fixtures._GRANT_ID).used_calls == 2
    assert adapter.calls == 1

    _revoke_remote_input(repository, request)
    replay = router.complete_role("market_analyst", request_row["request_id"], router_fixtures._MESSAGES,
                                  router_fixtures._RESPONSE_FORMAT)
    assert replay.receipt.content == first.receipt.content
    assert replay.selected_attempt_id == first.selected_attempt_id
    assert len(primary_opener.calls) == len(fallback_opener.calls) == 1
    assert adapter.calls == 1
    journal = records.list_requests(binding["run_id"])[0]
    assert journal["result"]["selected_attempt_id"] == first.selected_attempt_id


def test_formal_team_rejects_missing_source_sidecar_before_persisting_binding(
    tmp_path, *, isolated_profile_lease_factory
):
    binding, records, budget, router, _openers, registry, adapter, repository, request, coverage, evidence, capability = (
        _build_formal_router(
            tmp_path, isolated_profile_lease_factory=isolated_profile_lease_factory
        )
    )
    runner = ResearchTeamRunner(
        role_spec_version=team_fixtures.ROLE_SPEC_VERSION,
        record_store=records,
        role_router=router,
        news_dispatch_capability=capability,
    )
    task = team_fixtures._task(evidence)
    without_news = json.loads(json.dumps(evidence))
    without_news["entries"] = []

    with pytest.raises(ResearchTeamError, match="NEWS dispatch qualification failed"):
        runner.run(
            task=task,
            evidence=without_news,
            evidence_refs=(),
            complete=None,
            now=team_fixtures.NOW,
            completion_clock=lambda: team_fixtures.DONE,
            local_projection=None,
            team_binding=binding,
        )

    assert records.list_requests(binding["run_id"]) == ()
    assert records.get_binding(binding["run_id"]) is not None  # already durable before this Team call
    assert budget.state(router_fixtures._GRANT_ID).used_calls == 0
    assert adapter.calls == 1

