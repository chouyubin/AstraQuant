import json
import re
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import pytest

from aq_next.desktop import start_backend
from aq_next.paper_bootstrap import (
    BootstrapApplicationError,
    bootstrap_workbench_for,
    create_bootstrap_application,
)
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.web import handler_for_bootstrap


def _bootstrap(profile):
    profile.mkdir(parents=True, exist_ok=True)
    lease = ProfileLease.acquire(profile)
    try:
        return create_bootstrap_application(profile, lease), lease
    except BaseException:
        lease.close()
        raise


def _csrf_token(base_url):
    with urlopen(base_url + "workbench.js", timeout=3) as response:
        source = response.read().decode("utf-8")
    match = re.search(r"window\.__AQN_TOKEN=(.*?);", source)
    assert match is not None
    return json.loads(match.group(1))


def _post(base_url, token, action, payload):
    request = Request(
        base_url + "api/workbench/" + action,
        data=json.dumps(payload).encode("utf-8"),
        headers={
            "Content-Type": "application/json",
            "X-AQN-CSRF": token,
        },
    )
    try:
        with urlopen(request, timeout=3) as response:
            return response.status, json.load(response)
    except HTTPError as response:
        return response.code, json.load(response)


def test_cninfo_public_http_query_and_cold_read_preserve_partial_scope_and_profile_isolation(tmp_path, monkeypatch):
    import threading
    from aq_next.data.cninfo_disclosure_adapter import CNInfoPublicObservationAcquirer
    from test_cninfo_disclosure_adapter import _notice_query_row, _PUBLIC_SERVICE_QUERY
    from test_disclosure_source_archive import _FakeCNInfoPublicSource, _public_page

    profile, other = tmp_path / "public-profile", tmp_path / "foreign-profile"
    bootstrap, lease = _bootstrap(profile)
    foreign, other_lease = _bootstrap(other)
    backend = start_backend(handler=handler_for_bootstrap(bootstrap))
    foreign_backend = start_backend(handler=handler_for_bootstrap(foreign))
    page = _public_page(1, [_notice_query_row()])
    page["totalpages"] = 0  # observed frontend field may not establish page closure
    source = _FakeCNInfoPublicSource({1: page})

    def fetch(request, timeout):
        assert lease._active_operations.get(threading.get_ident(), 0) == 0
        return source(request, timeout)

    monkeypatch.setattr(CNInfoPublicObservationAcquirer, "_open_https", staticmethod(fetch))
    try:
        token, foreign_token = _csrf_token(backend.url), _csrf_token(foreign_backend.url)
        status, result = _post(backend.url, token, "cninfo_public_query", dict(_PUBLIC_SERVICE_QUERY))
        assert status == 200
        assert result["schema_id"] == "AQN-CNINFO-PUBLIC-NOTICE-QUERY/1"
        assert result["row_count"] == 1 and result["data_status"] == "PARTIAL_OBSERVATION"
        assert "PAGINATION_TOTAL_PAGES_UNAVAILABLE" in result["anomalies"]
        assert result["records"][0]["title"] == "<em>原样</em>公告标题"
        assert result["records"][0]["source_time_value"] == _notice_query_row()["announcementTime"]
        assert result["records"][0]["response_ref"].startswith("snapshot-content:sha256:")
        assert result["body_status"] == "NOT_FETCHED" and result["coverage_status"] == "UNKNOWN"
        assert result["model_input_authorized"] is result["execution_authorized"] is False
        assert bootstrap.paper_application is foreign.paper_application is None
        receipt = {"receipt_ref": result["receipt_ref"]}
        assert _post(backend.url, token, "cninfo_public_read", receipt) == (200, result)
        status, refused = _post(foreign_backend.url, foreign_token, "cninfo_public_read", receipt)
        assert status == 422 and "SOURCE_ATTEMPT_UNAVAILABLE" in refused["error"]
        assert len(source.requests) == 2
    finally:
        foreign_backend.close()
        foreign.close()
        other_lease.close()
        backend.close()
        bootstrap.close()
        lease.close()

    monkeypatch.setattr(CNInfoPublicObservationAcquirer, "_open_https",
                        staticmethod(lambda *_: pytest.fail("cold HTTP read fetched upstream")))
    reopened, reopened_lease = _bootstrap(profile)
    backend = start_backend(handler=handler_for_bootstrap(reopened))
    try:
        assert _post(backend.url, _csrf_token(backend.url), "cninfo_public_read", receipt) == (200, result)
        assert reopened.paper_application is None
        assert not (profile / "data-sources.dpapi").exists()
        assert not (profile / "model-budget.sqlite3").exists()
    finally:
        backend.close()
        reopened.close()
        reopened_lease.close()


@pytest.mark.parametrize("transfer_code", ("PROFILE_TRANSFER_PENDING", "PROFILE_TRANSFER_SOURCE_RETIRED"))
def test_cninfo_public_http_transfer_blocks_acquisition_but_keeps_original_receipt_read(tmp_path, monkeypatch, transfer_code):
    from aq_next.data.cninfo_disclosure_adapter import CNInfoPublicObservationAcquirer
    from aq_next.persistence import profile_cut_authority
    from test_cninfo_disclosure_adapter import _PUBLIC_SERVICE_QUERY
    from test_disclosure_source_archive import _FakeCNInfoPublicSource, _public_page

    bootstrap, lease = _bootstrap(tmp_path / "transfer-profile")
    backend = start_backend(handler=handler_for_bootstrap(bootstrap))
    source = _FakeCNInfoPublicSource({1: _public_page(0, [])})
    monkeypatch.setattr(CNInfoPublicObservationAcquirer, "_open_https", staticmethod(source))
    original_guard = profile_cut_authority.assert_profile_transfer_execution_allowed

    def refuse(*, profile_lease):
        assert profile_lease is lease
        original_guard(profile_lease=profile_lease)
        raise profile_cut_authority.ProfileCutAuthorityError(transfer_code)

    try:
        token = _csrf_token(backend.url)
        status, result = _post(backend.url, token, "cninfo_public_query", dict(_PUBLIC_SERVICE_QUERY))
        assert status == 200 and result["data_status"] == "EMPTY_OBSERVATION"
        monkeypatch.setattr(profile_cut_authority, "assert_profile_transfer_execution_allowed", refuse)
        status, rejected = _post(backend.url, token, "cninfo_public_query", dict(_PUBLIC_SERVICE_QUERY))
        assert status >= 400 and transfer_code in rejected["error"]
        assert _post(backend.url, token, "cninfo_public_read", {"receipt_ref": result["receipt_ref"]}) == (200, result)
        assert len(source.requests) == 2
    finally:
        backend.close()
        bootstrap.close()
        lease.close()


def test_cninfo_public_http_invalid_input_and_closed_bootstrap_cannot_fetch(tmp_path, monkeypatch):
    from aq_next.data.cninfo_disclosure_adapter import CNInfoPublicObservationAcquirer
    from test_cninfo_disclosure_adapter import _PUBLIC_SERVICE_QUERY

    bootstrap, lease = _bootstrap(tmp_path / "closed-profile")
    backend = start_backend(handler=handler_for_bootstrap(bootstrap))
    monkeypatch.setattr(CNInfoPublicObservationAcquirer, "_open_https",
                        staticmethod(lambda *_: pytest.fail("rejected HTTP operation fetched")))
    try:
        token = _csrf_token(backend.url)
        status, rejected = _post(backend.url, token, "cninfo_public_query", {**_PUBLIC_SERVICE_QUERY, "rights_status": "READY"})
        assert status == 422 and "CNINFO_PUBLIC_QUERY_INVALID" in rejected["error"]
        bootstrap.close()
        for action, payload in (
            ("cninfo_public_query", dict(_PUBLIC_SERVICE_QUERY)),
            ("cninfo_public_read", {"receipt_ref": "disclosure-evidence:sha256:" + "a" * 64}),
        ):
            status, rejected = _post(backend.url, token, action, payload)
            # The original factory guard revokes a closed Bootstrap identity.
            assert status == 422 and rejected["error"] == "PAPER_BOOTSTRAP_NOT_FACTORY_ISSUED"
    finally:
        backend.close()
        bootstrap.close()
        lease.close()


def test_cninfo_public_http_close_latch_drains_admitted_query_and_blocks_new_requests(tmp_path, monkeypatch):
    from aq_next.data.cninfo_disclosure_adapter import CNInfoPublicObservationAcquirer
    from aq_next.paper_resource_close import PaperCloseAdmission
    from aq_next.web import handler_for_workbench
    from aq_next.workbench import Workbench
    from test_cninfo_disclosure_adapter import _PUBLIC_SERVICE_QUERY
    from test_disclosure_source_archive import _FakeCNInfoPublicSource, _public_page

    profile = tmp_path / "draining-profile"
    lease = ProfileLease.acquire(profile)
    gate = PaperCloseAdmission()
    workbench = Workbench(profile, profile_lease=lease, _close_admission=gate)
    backend = start_backend(handler=handler_for_workbench(workbench))
    source = _FakeCNInfoPublicSource({1: _public_page(0, [])})
    issued = []

    def fetch(request, timeout):
        if not issued:
            issued.append(gate.begin_generation("controlled-public-query-drain", 5.0)[0])
        return source(request, timeout)

    monkeypatch.setattr(CNInfoPublicObservationAcquirer, "_open_https", staticmethod(fetch))
    try:
        token = _csrf_token(backend.url)
        status, result = _post(backend.url, token, "cninfo_public_query", dict(_PUBLIC_SERVICE_QUERY))
        # Original close contract drains the already-admitted bounded request.
        # A latch is not a new supplier failure and cannot authorize new work.
        assert status == 200 and result["data_status"] == "EMPTY_OBSERVATION"
        assert gate.snapshot()["active_workbench_scopes"] == 0
        for action, payload in (
            ("cninfo_public_query", dict(_PUBLIC_SERVICE_QUERY)),
            ("cninfo_public_read", {"receipt_ref": result["receipt_ref"]}),
        ):
            status, rejected = _post(backend.url, token, action, payload)
            assert status >= 400 and "PAPER_CLOSE_ADMISSION_LATCHED" in rejected["error"]
        assert len(source.requests) == 2
    finally:
        backend.close()
        if issued:
            gate.mark_finished(issued[0])
        lease.close()


def test_unstarted_bootstrap_routes_archive_list_and_report_over_http(tmp_path):
    profile = tmp_path / "profile"
    bootstrap, lease = _bootstrap(profile)
    backend = start_backend(handler=handler_for_bootstrap(bootstrap))
    try:
        token = _csrf_token(backend.url)
        status, body = _post(
            backend.url, token, "backtest_archived_list", {}
        )
        assert status == 200
        assert body == {"evidence_label": "CONTROLLED/REPLAY", "reports": []}
        # Listing an absent archive is read-only and must not create its root.
        assert not (profile / "backtest").exists()

        # The finance reader is dispatched too; an unstarted host without a
        # ledger owner keeps its own fail-closed error instead of the bootstrap
        # catch-all action error.
        status, body = _post(backend.url, token, "finance_archive_page", {})
        assert status == 422
        assert body["error"] == "FINANCE_ARCHIVE_OWNER_INVALID"

        status, body = _post(
            backend.url,
            token,
            "backtest_archived_report",
            {"backtest_id": "bt-20261008T000000Z-abcdef12"},
        )
        assert status == 404
        assert body["code"] == "BACKTEST_RUN_NOT_FOUND"

        status, body = _post(backend.url, token, "unreleased_action", {})
        assert status == 422
        assert "PAPER_BOOTSTRAP_NOT_READY" in body["error"]
    finally:
        backend.close()
        bootstrap.close()
        lease.close()


def test_existing_host_delegates_only_the_three_archive_reads(tmp_path):
    profile = tmp_path / "profile"
    bootstrap, lease = _bootstrap(profile)
    try:
        workbench = bootstrap_workbench_for(bootstrap)
        calls = []

        class DelegatedWorkbench:
            def execute(self, action, payload):
                calls.append((action, payload))
                return {"action": action, "payload": payload}

        # Exercise the already-open-host route selection without constructing a
        # Paper runtime: the delegated Workbench is the host's existing owner.
        class PaperHostStub:
            def close(self):
                pass

        bootstrap._paper_application = PaperHostStub()
        workbench._delegated_workbench = DelegatedWorkbench()
        requests = [
            ("finance_archive_page", {}),
            ("backtest_archived_list", {}),
            ("backtest_archived_report", {"backtest_id": "bt-20261008T000000Z-abcdef12"}),
        ]
        for action, payload in requests:
            assert workbench.execute(action, payload) == {
                "action": action,
                "payload": payload,
            }
        assert calls == requests

        with pytest.raises(BootstrapApplicationError) as failure:
            workbench.execute("unreleased_action", {})
        assert failure.value.code == "PAPER_BOOTSTRAP_NOT_READY"
    finally:
        bootstrap.close()
        lease.close()


def test_restore_pending_web_guard_still_blocks_archive_reads(tmp_path):
    profile = tmp_path / "profile"
    profile.mkdir(parents=True)
    (profile / "restore_pending.json").write_text(
        json.dumps({
            "schema_id": "AQN-PROFILE-RESTORE-PENDING/1",
            "state": "RESTORE_PENDING",
            "runtime_state": "STOPPED",
            "activation_authorized": False,
            "source_manifest_sha256": "a" * 64,
        }),
        encoding="utf-8",
    )
    lease = ProfileLease.acquire(profile)
    try:
        bootstrap = create_bootstrap_application(profile, lease)
    except BaseException:
        lease.close()
        raise
    backend = start_backend(handler=handler_for_bootstrap(bootstrap))
    try:
        token = _csrf_token(backend.url)
        status, body = _post(
            backend.url, token, "backtest_archived_list", {}
        )
        assert status == 409
        assert body == {
            "error": "PROFILE_RESTORE_PENDING",
            "code": "PROFILE_RESTORE_PENDING",
        }
    finally:
        backend.close()
        bootstrap.close()
        lease.close()


def test_restore_attempt_history_uses_issued_runtime_identity_without_manifest(
    tmp_path, monkeypatch
):
    import aq_next.paper_application as paper_application
    import aq_next.paper_profile as paper_profile
    import aq_next.persistence.profile_restore_attempt_history as history_owner

    profile = tmp_path / "profile"
    bootstrap, lease = _bootstrap(profile)
    profile_id = "paper-profile:" + "a" * 64
    page = {
        "schema_id": "AQN-PROFILE-RESTORE-ATTEMPT-PAGE/1",
        "profile_id": profile_id,
        "through_seq": 0,
        "through_digest": None,
        "events": [],
        "next_cursor": None,
    }
    calls = []

    class IssuedPaperHost:
        def _safe15_identity(self):
            return {"profile_id": profile_id}

        def close(self):
            pass

    issued = IssuedPaperHost()
    bootstrap._paper_application = issued
    monkeypatch.setattr(
        paper_application, "require_issued_paper_application", lambda value: value
    )
    monkeypatch.setattr(
        paper_profile,
        "load_paper_profile",
        lambda *_args, **_kwargs: pytest.fail(
            "an issued runtime identity must not require the optional manifest"
        ),
    )
    monkeypatch.setattr(
        history_owner,
        "query_attempts",
        lambda **kwargs: calls.append(kwargs) or dict(page),
    )
    try:
        result = bootstrap_workbench_for(bootstrap).execute(
            "restore_attempt_history_page", {"limit": 5}
        )
        assert result == {**page, "execution_authority": False}
        assert calls == [
            {"target_profile_id": profile_id, "cursor": None, "limit": 5}
        ]
    finally:
        bootstrap.close()
        lease.close()


def test_unstarted_bootstrap_without_profile_identity_rejects_history_read_without_writes(
    tmp_path, monkeypatch
):
    import aq_next.persistence.profile_restore_attempt_history as history_owner

    profile = tmp_path / "profile"
    bootstrap, lease = _bootstrap(profile)
    backend = start_backend(handler=handler_for_bootstrap(bootstrap))
    owner_calls = []
    monkeypatch.setattr(
        history_owner,
        "query_attempts",
        lambda **kwargs: owner_calls.append(kwargs),
    )
    try:
        token = _csrf_token(backend.url)
        assert bootstrap.paper_application is None
        assert not (profile / "paper-profile.json").exists()

        def profile_snapshot():
            snapshot = {}
            for path in profile.rglob("*"):
                if not path.is_file():
                    continue
                relative = path.relative_to(profile).as_posix()
                if path.name == ".aq-next-profile.lock":
                    stat = path.stat()
                    snapshot[relative] = (
                        "LOCK_METADATA", stat.st_size, stat.st_mtime_ns, stat.st_ino
                    )
                else:
                    snapshot[relative] = ("CONTENT", path.read_bytes())
            return snapshot

        before = profile_snapshot()
        status, body = _post(
            backend.url, token, "restore_attempt_history_page", {"limit": 5}
        )
        after = profile_snapshot()

        assert status == 422
        assert body == {"error": "PAPER_PROFILE_PATH_UNTRUSTED"}
        assert owner_calls == []
        assert after == before
        assert not (profile / "paper-profile.json").exists()
        assert not (profile / "paper-session.sqlite3").exists()
        assert bootstrap.paper_application is None
    finally:
        backend.close()
        bootstrap.close()
        lease.close()
