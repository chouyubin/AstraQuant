"""Operation-local policy reuse with original stores and revocation fences."""
from concurrent.futures import ThreadPoolExecutor
from time import perf_counter
import json
import socket

import pytest

from aq_next.data.akshare_free_market_data import AkshareAshareProvider
from aq_next.data.configured_daily_paper import ConfiguredDailyPaperError
from aq_next.data.source_settings import DataSourceSettings
from test_configured_daily_paper import protected_settings, _build, _d041_identity
from test_personal_task_execution import execution_case


@pytest.fixture(autouse=True)
def no_external_transport(monkeypatch):
    attempts = []

    def forbidden(*_args, **_kwargs):
        attempts.append(True)
        raise AssertionError("local validation tests must not access external transport")

    monkeypatch.setattr(socket, "create_connection", forbidden)
    monkeypatch.setattr(socket, "getaddrinfo", forbidden)
    monkeypatch.setattr(socket.socket, "connect", forbidden)
    monkeypatch.setattr(socket.socket, "connect_ex", forbidden)
    monkeypatch.setattr(socket.socket, "sendto", forbidden)
    yield
    assert not attempts


def _personal_factory(protected_settings):
    settings, lease = protected_settings
    settings.save({"provider_id": "AKSHARE", "research_policy_mode": "PERSONAL_LOCAL_RESEARCH"})
    return settings, lease, _build(settings, lease, "AKSHARE")


def test_local_scope_uses_one_protected_read_per_boundary_and_keeps_revision_status(protected_settings, monkeypatch):
    settings, _lease, factory = _personal_factory(protected_settings)
    expected = settings.revision("AKSHARE")
    original = DataSourceSettings._read
    reads = []

    def counted(store):
        reads.append(store)
        return original(store)

    monkeypatch.setattr(DataSourceSettings, "_read", counted)
    config = factory._validated_config()
    assert {key: config[key] for key in expected} == expected
    assert len(reads) == 1
    reads.clear()
    with factory._local_validation_scope():
        for _ in range(50):
            policy = factory.research_policy
            assert policy["mode"] == "PERSONAL_LOCAL_RESEARCH"
            assert policy["third_party_rights"] == "UNKNOWN"
            policy["mode"] = "STRICT"  # A returned description cannot modify the scope.
        assert len(reads) == 1
    assert len(reads) == 2
    assert factory.research_policy["mode"] == "PERSONAL_LOCAL_RESEARCH"
    assert len(reads) == 3


@pytest.mark.parametrize("change", ["same_save", "strict", "config", "lease"])
def test_local_scope_refuses_saved_revision_or_lease_changes_at_exit(protected_settings, change):
    settings, lease, factory = _personal_factory(protected_settings)
    code = "LEASE_REVOKED" if change == "lease" else "SOURCE_REVISION_CHANGED"
    with pytest.raises(ConfiguredDailyPaperError, match=code):
        with factory._local_validation_scope():
            if change == "lease":
                lease.close()
            else:
                payload = {"provider_id": "AKSHARE", "research_policy_mode": "PERSONAL_LOCAL_RESEARCH"}
                if change == "strict":
                    payload["research_policy_mode"] = "STRICT"
                elif change == "config":
                    payload["timeout"] = 9
                settings.save(payload)
            # Intermediate reads are only a local description, never a result
            # or permission to dispatch. The exit above must reject this field.
            assert factory.research_policy["mode"] == "PERSONAL_LOCAL_RESEARCH"
    with pytest.raises(ConfiguredDailyPaperError, match=code):
        factory.research_policy


def test_scope_does_not_cache_explicit_provider_or_send_result_checks(protected_settings, monkeypatch):
    settings, _lease, factory = _personal_factory(protected_settings)
    captured, constructions = {}, []

    def provider_init(_self, **kwargs):
        constructions.append(True)
        captured.update(kwargs)

    monkeypatch.setattr(AkshareAshareProvider, "__init__", provider_init)
    factory()
    guard = captured["attempt_guard"]
    with pytest.raises(ConfiguredDailyPaperError, match="SOURCE_REVISION_CHANGED"):
        with factory._local_validation_scope():
            with guard(_d041_identity()) as check:
                check()
                settings.save({"provider_id": "AKSHARE", "research_policy_mode": "STRICT"})
                for fresh_check in (factory.assert_current, factory, guard.check_wait_current,
                                    check, check.check_current, check.validate_result):
                    with pytest.raises(ConfiguredDailyPaperError, match="SOURCE_REVISION_CHANGED"):
                        fresh_check()
    assert constructions == [True]


def test_scope_refuses_untracked_revision_with_unchanged_connection_values(protected_settings):
    settings, _lease, factory = _personal_factory(protected_settings)
    with pytest.raises(ConfiguredDailyPaperError, match="SOURCE_REVISION_CHANGED"):
        with factory._local_validation_scope():
            # Only this fixture's synthetic protected store is edited. Public
            # connection values stay the same; losing TRACKED status must fail.
            saved = json.loads(settings.secret_store.read())
            saved["connections"]["AKSHARE"]["config"].pop("source_revision")
            settings.secret_store.save(json.dumps(saved))
            assert settings.revision("AKSHARE")["source_revision_status"] == "LEGACY_UNTRACKED"
    with pytest.raises(ConfiguredDailyPaperError, match="SOURCE_REVISION_CHANGED"):
        factory.research_policy


def test_scope_is_thread_local_and_cleans_up_after_exception(protected_settings, monkeypatch):
    _settings, _lease, factory = _personal_factory(protected_settings)
    original = DataSourceSettings._read
    reads = []

    def counted(store):
        reads.append(store)
        return original(store)

    monkeypatch.setattr(DataSourceSettings, "_read", counted)
    with pytest.raises(RuntimeError, match="controlled local failure"):
        with factory._local_validation_scope():
            with ThreadPoolExecutor(max_workers=1) as pool:
                assert pool.submit(lambda: factory.research_policy).result(timeout=10)["mode"] == "PERSONAL_LOCAL_RESEARCH"
            assert len(reads) == 2  # Entry + the other thread's actual current read.
            raise RuntimeError("controlled local failure")
    assert len(reads) == 3  # Exceptional exit still checks current configuration.
    factory.research_policy
    assert len(reads) == 4  # Nothing survives for the next operation.


def test_nine_local_fields_without_profiler(execution_case, monkeypatch):
    from aq_next.data.snapshot_model_input import LOCAL_MODEL_INPUT
    from test_personal_team_run import _acquired_inputs

    case = execution_case
    snapshot = _acquired_inputs(case, monkeypatch)
    runtime = case.app._runtime
    selections = runtime._personal_model_input_selections(snapshot, ("CN.SH.600000",))
    started = perf_counter()
    result = case.resources.snapshot_model_input_registry.resolve(
        application=case.app, snapshot_id=snapshot.snapshot_id, content_hash=snapshot.content_hash,
        knowledge_cutoff=snapshot.knowledge_cutoff, snapshot_knowledge_cutoff=snapshot.knowledge_cutoff,
        selections=selections, required_uses=(LOCAL_MODEL_INPUT,), max_records_per_field=1,
    )
    elapsed = perf_counter() - started
    print("LOCAL_FIELDS_WITHOUT_CPROFILE_SECONDS", round(elapsed, 6), flush=True)
    fields = result.as_dict()["fields"]
    assert len(fields) == 9
    assert result.status == "AVAILABLE", [(row["field"], row["status"]) for row in fields]
    assert all(row["records"] and row["rights_evidence"]["allowed_uses"] == [LOCAL_MODEL_INPUT]
               for row in fields)
