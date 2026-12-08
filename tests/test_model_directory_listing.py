"""Discovering the model ids an OpenAI-compatible endpoint actually serves.

The settings form used to require a model id *before* anything could be
checked: the user had to guess an id, save it, run a connection test, and only
then be told the id was wrong.  This action answers the question directly --
give it a Base URL and an optional API Key and it returns the advertised ids.

These tests drive the **delivered** host: ``handler_for_bootstrap``, which is
what ``python -m aq_next.web`` and the packaged entry point serve.  That matters
and is not incidental.  An earlier version of this feature was added to the
legacy ``/api/provider/*`` endpoints, and the tests passed -- because they used
the legacy handler.  In the real host ``legacy_enabled`` is False, so every one
of those endpoints answers 410 and the feature was unreachable.  The first test
below pins that lesson: the product boundary serves the action, the legacy path
does not.

Three properties matter more than the happy path, and each has a test:

* the **unsaved** form values are used, including the interface type.  That is
  the whole point: the ids are wanted before the configuration is committed.
* nothing is **persisted**, and the API key is never echoed back.
* the **same endpoint rules** apply.  A probe must not become a way to reach a
  host that ``validate_user_endpoint`` would refuse for real execution.

An endpoint that does not expose a directory is reported as
``MODELS_NOT_EXPOSED`` rather than as an error: it is a legitimate
configuration, and the user can still type an id by hand.
"""

from __future__ import annotations

import json
import re
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import pytest

from aq_next.persistence.profile_lease import ProfileLease
from test_acceptance_phase1 import FakeLLMHandler, fake_llm_url  # noqa: F401 - fixture


# The interface type is part of the form, and the saved default is the offline
# demo, which has no endpoint to ask.  Every probe payload names it.
_COMPATIBLE = {"provider_type": "openai-compatible"}


def _form(fake_llm_url: str, **extra) -> dict:
    payload = {**_COMPATIBLE, "base_url": fake_llm_url, "deployment": "USER_CONFIGURED_LOCAL"}
    payload.update(extra)
    return payload


@pytest.fixture()
def product_host(tmp_path):
    """The delivered host: a factory-issued bootstrap behind its own handler."""
    from aq_next.desktop import start_backend
    from aq_next.paper_bootstrap import create_bootstrap_application
    from aq_next.web import handler_for_bootstrap

    profile = tmp_path / "profile"
    profile.mkdir(parents=True, exist_ok=True)
    lease = ProfileLease.acquire(profile)
    try:
        bootstrap = create_bootstrap_application(profile, lease)
    except BaseException:
        lease.close()
        raise
    backend = start_backend(handler=handler_for_bootstrap(bootstrap))

    with urlopen(backend.url + "workbench.js", timeout=5) as response:
        csrf = json.loads(
            re.match(r"window\.__AQN_TOKEN=(.*?);", response.read().decode())[1]
        )

    def call(path, payload=None, *, method="POST"):
        if method == "GET":
            with urlopen(backend.url + path, timeout=15) as response:
                return response.status, json.loads(response.read())
        body = json.dumps(payload).encode() if payload is not None else b"{}"
        request = Request(
            backend.url + path, data=body,
            headers={"Content-Type": "application/json", "X-AQN-CSRF": csrf},
        )
        with urlopen(request, timeout=15) as response:
            return response.status, json.loads(response.read())

    try:
        yield profile, call, lease
    finally:
        backend.close()
        bootstrap.close()
        lease.close()


def _save(profile, fake_llm_url, *, profile_lease, **overrides):
    """Persist a working configuration so the probe has something to inherit."""
    from aq_next.providers.settings import LLMSettingsStore

    payload = {
        "provider_type": "openai-compatible", "base_url": fake_llm_url,
        "quick_model": "quick-model", "deep_model": "deep-model",
        "timeout": 5, "max_retries": 0, "deployment": "USER_CONFIGURED_LOCAL",
        "api_key": "test-key",
    }
    payload.update(overrides)
    LLMSettingsStore(profile, profile_lease=profile_lease).save(payload)


def test_product_inference_route_records_usage_and_deduplicates_commands(product_host, monkeypatch, *, isolated_profile_lease_factory):
    from aq_next.providers import budgeted
    from aq_next.providers.budgeted import BudgetStore
    from test_budgeted_provider import RecordingOpener

    profile, call, profile_lease = product_host
    _save(profile, "http://127.0.0.1:9999/v1", profile_lease=profile_lease, enabled=True, max_output_tokens=16)
    opener = RecordingOpener()
    monkeypatch.setattr(budgeted, "_default_opener", opener)
    payload = {"command_key": "inference-route-1", "model": "deep-model"}
    status, result = call("api/workbench/inference_test_model", payload)
    assert status == 200
    assert result["status"] == "INFERENCE_COMPLETED"
    assert result["model"] == "deep-model"
    assert call("api/workbench/inference_test_model", payload)[1] == result
    assert opener.calls == 1
    store = BudgetStore(profile / "model-budget.sqlite3", profile_lease=profile_lease)
    with profile_lease.operation():
        with profile_lease.sqlite_connection_scope(target=store.path):
            with store._connect() as connection:
                rows = connection.execute("SELECT request_id, status FROM budget_reservations").fetchall()
    assert [(row[0], row[1]) for row in rows] == [("settings-inference:inference-route-1", "SUCCEEDED")]


# --- 0. the action is on the path the product actually serves --------------


def test_the_action_is_served_by_the_product_boundary_and_not_the_legacy_one(
    product_host, fake_llm_url
) -> None:
    """The regression guard for the mistake this feature was first built with.

    The legacy endpoints answer 410 in the delivered host.  If the action were
    only wired there it would look tested and be unreachable.
    """
    _profile, call, _profile_lease = product_host

    with pytest.raises(HTTPError) as legacy:
        call("api/provider/models", _form(fake_llm_url))
    assert legacy.value.code == 410, "the legacy path must stay retired"

    status, body = call("api/workbench/list_model_directory", _form(fake_llm_url))
    assert status == 200
    assert body["status"] == "MODELS_LISTED"


def test_workbench_distinguishes_declared_efforts_from_unknown(product_host, fake_llm_url, monkeypatch):
    _profile, call, _lease = product_host
    requests = []

    def directory(handler):
        requests.append(handler.path)
        handler._reply(200, {"data": [
            {"id": "local-deep", "supported_reasoning_efforts": ["high", "unsupported", "low"]},
            {"id": "explicit-empty", "supported_reasoning_efforts": []},
            {"id": "name-only-reasoner"},
            {"id": "malformed", "supported_reasoning_efforts": "high"},
        ]})

    monkeypatch.setattr(FakeLLMHandler, "do_GET", directory)
    status, body = call("api/workbench/list_model_directory", _form(fake_llm_url))

    assert requests == ["/v1/models"]
    assert status == 200
    assert body["status"] == "MODELS_LISTED"
    rows = {row["id"]: row for row in body["model_details"]}
    assert rows["local-deep"]["reasoning_effort_status"] == "PROVIDER_REPORTED"
    assert rows["local-deep"]["supported_reasoning_efforts"] == ["high", "low"]
    assert rows["explicit-empty"]["reasoning_effort_status"] == "PROVIDER_REPORTED"
    assert rows["explicit-empty"]["supported_reasoning_efforts"] == []
    for model in ("name-only-reasoner", "malformed"):
        assert rows[model]["reasoning_effort_status"] == "UNKNOWN"
        assert "supported_reasoning_efforts" not in rows[model]


def test_the_action_works_before_any_account_exists(product_host, fake_llm_url) -> None:
    """It must not depend on the Paper host being opened.

    A user configures the model before there is any account, so requiring an
    opened host would make the feature useless exactly when it is needed.
    """
    _profile, call, _profile_lease = product_host

    status, body = call("api/workbench/list_model_directory", _form(fake_llm_url))

    assert status == 200
    assert body["models"] == ["deep-model", "quick-model"]


@pytest.mark.parametrize("preserve_separate_deep", [False, True])
def test_selected_directory_model_saves_and_reads_back_through_workbench(
    product_host, fake_llm_url, preserve_separate_deep: bool
) -> None:
    """A listed ID must survive the real save command and public status read."""
    _profile, call, _profile_lease = product_host

    if preserve_separate_deep:
        initial = call(
            "api/workbench/save_model_settings",
            {
                "command_key": "settings-before-directory-selection",
                "config": {
                    "provider_type": "openai-compatible",
                    "base_url": fake_llm_url,
                    "quick_model": "deep-model",
                    "deep_model": "deep-model",
                    "deployment": "USER_CONFIGURED_LOCAL",
                    "timeout": 5,
                    "max_retries": 0,
                    "enabled": True,
                    "api_key": "test-key",
                },
            },
        )
        assert initial[1]["status"] == "SAVED"
        listed_status, directory = call("api/workbench/list_model_directory", {})
    else:
        listed_status, directory = call(
            "api/workbench/list_model_directory", _form(fake_llm_url, api_key="test-key")
        )

    assert listed_status == 200
    assert directory["status"] == "MODELS_LISTED"
    selected_model = next(model for model in directory["models"] if model == "quick-model")
    deep_model = "deep-model" if preserve_separate_deep else selected_model
    status, saved = call(
        "api/workbench/save_model_settings",
        {
            "command_key": "settings-save-directory-selection",
            "config": {
                "provider_type": "openai-compatible",
                "base_url": fake_llm_url,
                "quick_model": selected_model,
                "deep_model": deep_model,
                "deployment": "USER_CONFIGURED_LOCAL",
                "timeout": 5,
                "max_retries": 0,
                "enabled": True,
                "api_key": "test-key",
            },
        },
    )
    assert status == 200
    assert saved["status"] == "SAVED"
    assert saved["config"]["quick_model"] == selected_model
    assert saved["config"]["deep_model"] == deep_model

    status, workbench = call("/api/workbench", method="GET")
    assert status == 200
    settings = workbench["model_settings"]
    assert settings["quick_model"] == selected_model
    assert settings["deep_model"] == deep_model
    assert settings["api_key_set"] is True


# --- 1. the happy path ------------------------------------------------------


def test_the_saved_endpoint_lists_its_advertised_models(product_host, fake_llm_url) -> None:
    profile, call, profile_lease = product_host
    _save(profile, fake_llm_url, profile_lease=profile_lease)

    status, body = call("api/workbench/list_model_directory", {})

    assert status == 200
    assert body["status"] == "MODELS_LISTED"
    assert body["models"] == ["deep-model", "quick-model"]
    assert body["count"] == 2


# --- 2. the unsaved form values are what the user is asking about -----------


def test_the_unsaved_base_url_from_the_form_is_used(product_host, fake_llm_url) -> None:
    """The ids are wanted *before* saving -- that is the point of the feature."""
    from aq_next.providers.settings import LLMSettingsStore

    profile, call, profile_lease = product_host
    assert LLMSettingsStore(profile, profile_lease=profile_lease).public_config()["base_url"] != fake_llm_url

    status, body = call("api/workbench/list_model_directory", _form(fake_llm_url))

    assert status == 200
    assert body["models"] == ["deep-model", "quick-model"]


def test_the_unsaved_api_key_from_the_form_is_used(product_host, fake_llm_url) -> None:
    """With nothing saved and no key stored, the form's key is the only one."""
    _profile, call, _profile_lease = product_host
    FakeLLMHandler.auth_required = True
    try:
        status, body = call(
            "api/workbench/list_model_directory",
            _form(fake_llm_url, api_key="test-key"),
        )

        assert status == 200
        assert body["models"] == ["deep-model", "quick-model"]
    finally:
        FakeLLMHandler.auth_required = False


def test_a_missing_key_is_reported_rather_than_retried(product_host, fake_llm_url) -> None:
    _profile, call, _profile_lease = product_host
    FakeLLMHandler.auth_required = True
    try:
        with pytest.raises(HTTPError) as failure:
            call("api/workbench/list_model_directory", _form(fake_llm_url))

        assert failure.value.code == 422
        assert json.loads(failure.value.read())["error"] == "AUTH_FAILED"
    finally:
        FakeLLMHandler.auth_required = False


def test_the_stored_key_is_used_when_the_form_leaves_it_blank(
    product_host, fake_llm_url
) -> None:
    """The key field is optional: leaving it empty must not mean "no key"."""
    profile, call, profile_lease = product_host
    _save(profile, fake_llm_url, profile_lease=profile_lease)
    FakeLLMHandler.auth_required = True
    try:
        status, body = call(
            "api/workbench/list_model_directory", _form(fake_llm_url, api_key="")
        )

        assert status == 200
        assert body["models"] == ["deep-model", "quick-model"]
    finally:
        FakeLLMHandler.auth_required = False


def test_directory_does_not_forward_saved_key_to_an_unsaved_endpoint(
    product_host, fake_llm_url,
) -> None:
    profile, call, lease = product_host
    saved_endpoint = fake_llm_url.replace("/v1", "/different/v1")
    _save(profile, saved_endpoint, profile_lease=lease)
    FakeLLMHandler.auth_required = True
    try:
        with pytest.raises(HTTPError) as failure:
            call("api/workbench/list_model_directory", _form(fake_llm_url))
        assert failure.value.code == 422
        assert json.loads(failure.value.read())["error"] == "AUTH_FAILED"
    finally:
        FakeLLMHandler.auth_required = False


# --- 3. a probe is not a second way to configure the provider --------------


def test_listing_persists_nothing(product_host, fake_llm_url) -> None:
    """Including the key: a probe must not become a way to store a credential."""
    from aq_next.providers.settings import LLMSettingsStore

    profile, call, profile_lease = product_host
    _save(profile, fake_llm_url, profile_lease=profile_lease)
    before_config = LLMSettingsStore(profile, profile_lease=profile_lease).public_config()
    before_key = LLMSettingsStore(profile, profile_lease=profile_lease).api_key()

    status, _body = call(
        "api/workbench/list_model_directory",
        _form(fake_llm_url, api_key="must-not-be-saved"),
    )

    assert status == 200
    assert LLMSettingsStore(profile, profile_lease=profile_lease).public_config() == before_config
    assert LLMSettingsStore(profile, profile_lease=profile_lease).api_key() == before_key


def test_the_api_key_is_never_echoed_back(product_host, fake_llm_url) -> None:
    profile, call, profile_lease = product_host
    _save(profile, fake_llm_url, profile_lease=profile_lease)

    status, body = call(
        "api/workbench/list_model_directory",
        _form(fake_llm_url, api_key="super-secret-value"),
    )

    assert status == 200
    assert "super-secret-value" not in json.dumps(body)


def test_the_endpoint_rules_apply_to_the_probe_too(product_host) -> None:
    """A plain-HTTP public host is refused here exactly as it is for execution.

    Otherwise the probe would be a way to make the server fetch a host that
    ``validate_user_endpoint`` rejects, which is the shape of an SSRF bypass.
    """
    _profile, call, _profile_lease = product_host

    with pytest.raises(HTTPError) as failure:
        call("api/workbench/list_model_directory", {
            **_COMPATIBLE,
            "base_url": "http://example.com/v1",
            "deployment": "USER_CONFIGURED_REMOTE",
        })

    assert failure.value.code == 422
    assert json.loads(failure.value.read())["error"] == "MODEL_REMOTE_TLS_REQUIRED"


def test_an_offline_demo_provider_is_refused(product_host) -> None:
    """An empty payload keeps the saved offline demo, which has no endpoint."""
    _profile, call, _profile_lease = product_host

    with pytest.raises(HTTPError) as failure:
        call("api/workbench/list_model_directory", {})

    assert failure.value.code == 422
    assert json.loads(failure.value.read())["error"] == "OFFLINE_DEMO_PROVIDER"


def test_a_non_object_payload_is_refused(product_host) -> None:
    _profile, call, _profile_lease = product_host

    with pytest.raises(HTTPError) as failure:
        call("api/workbench/list_model_directory", ["not", "an", "object"])

    assert failure.value.code in {400, 422}


# --- 4. "no directory" is an outcome, not a failure ------------------------


def test_an_endpoint_without_a_model_directory_says_so(product_host, fake_llm_url) -> None:
    """Some OpenAI-compatible servers answer 404 on /models.

    That is a legitimate endpoint, so it is reported as a distinct status with
    guidance, not as an error -- a model id can still be typed in by hand.
    """
    _profile, call, _profile_lease = product_host
    FakeLLMHandler.models_available = False
    try:
        status, body = call("api/workbench/list_model_directory", _form(fake_llm_url))

        assert status == 200
        assert body["status"] == "MODELS_NOT_EXPOSED"
        assert body["models"] == []
        assert "/v1" in body["message"], "the guidance must name the usual cause"
    finally:
        FakeLLMHandler.models_available = True


def test_an_empty_directory_is_also_reported_as_not_exposed(product_host, fake_llm_url) -> None:
    profile, call, lease = product_host
    _save(profile, fake_llm_url, profile_lease=lease)
    FakeLLMHandler.models = set()
    try:
        status, body = call("api/workbench/list_model_directory", _form(fake_llm_url))

        assert status == 200
        assert body["status"] == "MODELS_NOT_EXPOSED"
        assert body["models"] == []
        status, receipt = call("api/workbench/test_model_settings", {
            "command_key": "empty-directory-connection", "model": "quick-model",
        })
        assert status == 200
        assert receipt["status"] == "CONNECTED_NO_MODEL_DIRECTORY"
        assert receipt["model"] == "quick-model"
    finally:
        FakeLLMHandler.models = {"quick-model", "deep-model"}
