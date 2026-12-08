from __future__ import annotations

from contextlib import contextmanager
from decimal import Decimal
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import io
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import threading
import time
from types import SimpleNamespace
from urllib.error import HTTPError

import pytest

import aq_next.providers.budgeted as budgeted_module
import aq_next.providers.local_llama as local_llama_module
from aq_next.providers.budgeted import BudgetGrant, BudgetKind, BudgetStore, BudgetedProviderError, ReservationStatus
from aq_next.providers.local_llama import (
    LOCAL_CONTEXT_TOKEN_CAPACITY,
    LocalLlamaError,
    LocalLlamaLaunchConfig,
    LocalLlamaLauncher,
    TRUSTED_QWEN3_4B_Q4_K_M,
)


def _digest(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


class FakeProcess:
    def __init__(self):
        self.pid = 7319
        self.returncode = None
        self.terminated = False
        self.killed = False

    def poll(self):
        return self.returncode

    def terminate(self):
        self.terminated = True
        self.returncode = -15

    def kill(self):
        self.killed = True
        self.returncode = -9

    def wait(self, timeout=None):
        del timeout
        return self.returncode


class FakeJob:
    platform_status = "WINDOWS_JOB_OBJECT"

    def __init__(self, events=None, *, configure_failure=None, assign_failure=None, close_failure=None):
        self.events = events if events is not None else []
        self.configure_failure = configure_failure
        self.assign_failure = assign_failure
        self.close_failure = close_failure
        self.configured = False
        self.assigned = False
        self.closed = False
        self.close_calls = 0
        self.memory_limit_bytes = None

    def configure(self, memory_limit_bytes):
        self.events.append("configure")
        if self.configure_failure is not None:
            raise self.configure_failure
        self.configured = True
        self.memory_limit_bytes = memory_limit_bytes

    def assign(self, process):
        self.events.append("assign")
        assert getattr(process, "executed", False) is False
        if self.assign_failure is not None:
            raise self.assign_failure
        self.assigned = True

    def close(self):
        self.close_calls += 1
        self.events.append("close")
        if self.close_failure is not None:
            raise self.close_failure
        self.closed = True


class FakeResponse:
    def __init__(self, payload: dict, url: str):
        self._raw = json.dumps(payload).encode("utf-8")
        self._url = url
        self.closed = False

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, traceback):
        self.closed = True
        return False

    def geturl(self):
        return self._url

    def read(self, limit=-1):
        return self._raw if limit < 0 else self._raw[:limit]


class CompletionOpener:
    def __init__(self, failure=None):
        self.failure = failure
        self.calls = 0
        self.requests = []

    def __call__(self, request, *, timeout):
        self.calls += 1
        self.requests.append((request, timeout))
        if self.failure is not None:
            raise self.failure
        return FakeResponse(
            {
                "choices": [{"message": {"content": "verified local answer"}}],
                "usage": {"completion_tokens": 7},
            },
            request.full_url,
        )


def _artifact_config(tmp_path: Path, *, trusted_fields: bool = False) -> tuple[LocalLlamaLaunchConfig, dict[str, Path]]:
    runtime = tmp_path / "runtime"
    runtime.mkdir(parents=True)
    executable = runtime / "llama-server.exe"
    library = runtime / "ggml.dll"
    executable.write_bytes(b"pinned llama server")
    library.write_bytes(b"pinned runtime library")
    runtime_files = {
        executable.name: _digest(executable.read_bytes()),
        library.name: _digest(library.read_bytes()),
    }
    runtime_manifest = tmp_path / "runtime-files.json"
    runtime_manifest.write_text(json.dumps(runtime_files, sort_keys=True), encoding="utf-8")

    model = tmp_path / (TRUSTED_QWEN3_4B_Q4_K_M.model_filename if trusted_fields else "model.gguf")
    model.write_bytes(b"GGUF-pinned-model-content")
    model_digest = _digest(model.read_bytes())
    source_manifest = tmp_path / "source-manifest.json"
    source_manifest.write_text(
        json.dumps({
            "model_revision": "model-revision-fixed",
            "runtime_tag": "runtime-revision-fixed",
            "assets": [{"name": model.name, "size": model.stat().st_size, "sha256": model_digest}],
        }),
        encoding="utf-8",
    )
    pins = TRUSTED_QWEN3_4B_Q4_K_M if trusted_fields else None
    config = LocalLlamaLaunchConfig(
        runtime_dir=runtime,
        runtime_manifest_path=runtime_manifest,
        runtime_manifest_sha256=pins.runtime_manifest_sha256 if pins else _digest(runtime_manifest.read_bytes()),
        source_manifest_path=source_manifest,
        model_path=model,
        model_sha256=pins.model_sha256 if pins else model_digest,
        model_size_bytes=pins.model_size_bytes if pins else model.stat().st_size,
        model_revision=pins.model_revision if pins else "model-revision-fixed",
        runtime_revision=pins.runtime_revision if pins else "runtime-revision-fixed",
        model_alias=pins.model_alias if pins else "aqn-pinned-local",
        context_capacity_tokens=4096,
        cpu_threads=4 if pins else 2,
        startup_timeout_seconds=10,
    )
    return config, {
        "runtime": runtime,
        "executable": executable,
        "library": library,
        "runtime_manifest": runtime_manifest,
        "source_manifest": source_manifest,
        "model": model,
    }


def _launch(
    tmp_path: Path,
    monkeypatch,
    *,
    job: FakeJob | None = None,
    process: FakeProcess | None = None,
    resume_failure: BaseException | None = None,
    listener_owners=None,
) -> tuple[object, FakeProcess, dict, dict[str, Path]]:
    config, paths = _artifact_config(tmp_path, trusted_fields=True)
    process = process if process is not None else FakeProcess()
    process.executed = False
    captured = {}
    events = []
    job = job if job is not None else FakeJob(events)
    job.events = events
    verified = local_llama_module._VerifiedArtifacts(
        TRUSTED_QWEN3_4B_Q4_K_M.runtime_manifest_sha256,
        TRUSTED_QWEN3_4B_Q4_K_M.model_sha256,
        TRUSTED_QWEN3_4B_Q4_K_M.executable_sha256,
        ("ggml.dll", "llama-server.exe"),
    )

    def fake_popen(argv, **kwargs):
        events.append("popen")
        captured["argv"] = tuple(argv)
        captured.update(kwargs)
        return process

    def fake_resume(resumed_process):
        assert resumed_process is process
        assert job.assigned is True
        events.append("resume")
        if resume_failure is not None:
            raise resume_failure
        process.executed = True

    monkeypatch.setattr(local_llama_module.subprocess, "Popen", fake_popen)
    monkeypatch.setattr(local_llama_module, "_new_process_job", lambda: job)
    monkeypatch.setattr(local_llama_module, "_resume_process", fake_resume)
    monkeypatch.setattr(local_llama_module, "_is_real_popen", lambda process: isinstance(process, FakeProcess))
    monkeypatch.setattr(local_llama_module, "_wait_until_ready", lambda *args: None)
    monkeypatch.setattr(local_llama_module, "_pick_loopback_port", lambda: 12345)
    monkeypatch.setattr(local_llama_module, "_windows_process_id", lambda child: child.pid)
    if listener_owners is None:
        listener_owners = lambda _port: (("127.0.0.1", process.pid),)
    monkeypatch.setattr(local_llama_module, "_windows_loopback_listener_owners", listener_owners)
    monkeypatch.setattr(local_llama_module, "_verify_artifacts", lambda config: verified)
    captured["job"] = job
    captured["events"] = events
    return LocalLlamaLauncher().launch(config), process, captured, paths


def _local_store(tmp_path: Path, *, isolated_profile_lease_factory) -> BudgetStore:
    store = BudgetStore(tmp_path / "budget.sqlite3", profile_lease=isolated_profile_lease_factory(tmp_path / "budget.sqlite3", parent=True))
    store.register_grant(BudgetGrant(
        grant_id="local-model-v1",
        grant_version=1,
        account_id="local-model-account",
        kind=BudgetKind.MODEL,
        currency=LOCAL_CONTEXT_TOKEN_CAPACITY,
        total_limit=Decimal("8192"),
        max_request_cost=Decimal("4096"),
        max_calls=2,
        max_output_tokens=512,
    ))
    return store


def test_launcher_does_not_issue_capability_if_process_exits_after_ready(tmp_path, monkeypatch):
    config, _paths = _artifact_config(tmp_path, trusted_fields=True)
    process = FakeProcess()
    verified = local_llama_module._VerifiedArtifacts(
        TRUSTED_QWEN3_4B_Q4_K_M.runtime_manifest_sha256,
        TRUSTED_QWEN3_4B_Q4_K_M.model_sha256,
        TRUSTED_QWEN3_4B_Q4_K_M.executable_sha256,
        ("ggml.dll", "llama-server.exe"),
    )
    monkeypatch.setattr(local_llama_module.subprocess, "Popen", lambda *_args, **_kwargs: process)
    job = FakeJob()
    monkeypatch.setattr(local_llama_module, "_new_process_job", lambda: job)
    monkeypatch.setattr(local_llama_module, "_resume_process", lambda _process: None)
    monkeypatch.setattr(local_llama_module, "_verify_artifacts", lambda _config: verified)

    def exit_after_ready(*_args):
        process.returncode = 1

    monkeypatch.setattr(local_llama_module, "_wait_until_ready", exit_after_ready)

    with pytest.raises(LocalLlamaError) as failure:
        LocalLlamaLauncher().launch(config)
    assert failure.value.code == "LOCAL_PROCESS_EXITED"


def test_launcher_hashes_all_runtime_files_and_rejects_hardlinks(tmp_path):
    config, paths = _artifact_config(tmp_path)
    paths["library"].write_bytes(b"tampered runtime library")
    with pytest.raises(LocalLlamaError) as mismatch:
        local_llama_module._verify_artifacts(config)
    assert mismatch.value.code == "RUNTIME_FILE_HASH_MISMATCH"

    config, paths = _artifact_config(tmp_path / "second")
    os.link(paths["library"], paths["runtime"] / "library-hardlink.dll")
    with pytest.raises(LocalLlamaError) as linked:
        local_llama_module._verify_artifacts(config)
    assert linked.value.code == "RUNTIME_DIRECTORY_CONTENT_MISMATCH"


def test_runtime_directory_rejects_extra_unmanifested_file(tmp_path):
    config, paths = _artifact_config(tmp_path)
    (paths["runtime"] / "unlisted-plugin.dll").write_bytes(b"not pinned")

    with pytest.raises(LocalLlamaError) as extra:
        local_llama_module._verify_artifacts(config)

    assert extra.value.code == "RUNTIME_DIRECTORY_CONTENT_MISMATCH"


def test_self_consistent_caller_pins_cannot_issue_verified_capability(tmp_path, monkeypatch):
    config, _paths = _artifact_config(tmp_path)
    called = False

    def forbidden_popen(*args, **kwargs):
        nonlocal called
        called = True
        raise AssertionError("untrusted assets reached process creation")

    monkeypatch.setattr(local_llama_module.subprocess, "Popen", forbidden_popen)
    with pytest.raises(LocalLlamaError) as untrusted:
        LocalLlamaLauncher().launch(config)
    assert untrusted.value.code == "TRUSTED_LOCAL_SPEC_REQUIRED"
    assert called is False


def test_private_seal_cannot_directly_construct_capability(tmp_path):
    config, _paths = _artifact_config(tmp_path)
    with pytest.raises(LocalLlamaError) as forged:
        local_llama_module.LocalLlamaProcessCapability(
            seal=local_llama_module._CAPABILITY_SEAL,
            config=config,
            artifacts=local_llama_module._verify_artifacts(config),
            process=FakeProcess(),
            process_nonce="caller",
            api_key="caller",
            base_url="http://127.0.0.1:1/v1",
            argv=("forged",),
            locks=local_llama_module._ArtifactLocks(()),
        )
    assert forged.value.code == "LOCAL_CAPABILITY_FORGED"


def test_launcher_rejects_manifest_model_and_revision_mismatch(tmp_path):
    config, paths = _artifact_config(tmp_path)
    paths["runtime_manifest"].write_text("{}", encoding="utf-8")
    with pytest.raises(LocalLlamaError) as manifest:
        local_llama_module._verify_artifacts(config)
    assert manifest.value.code == "RUNTIME_MANIFEST_HASH_MISMATCH"

    config, paths = _artifact_config(tmp_path / "model-case")
    paths["model"].write_bytes(b"X" * config.model_size_bytes)
    with pytest.raises(LocalLlamaError) as model:
        local_llama_module._verify_artifacts(config)
    assert model.value.code == "MODEL_HASH_MISMATCH"

    config, paths = _artifact_config(tmp_path / "revision-case")
    source = json.loads(paths["source_manifest"].read_text(encoding="utf-8"))
    source["model_revision"] = "different-revision"
    paths["source_manifest"].write_text(json.dumps(source), encoding="utf-8")
    with pytest.raises(LocalLlamaError) as revision:
        local_llama_module._verify_artifacts(config)
    assert revision.value.code == "SOURCE_REVISION_MISMATCH"


def test_launcher_uses_fixed_loopback_security_arguments_and_memory_only_key(tmp_path, monkeypatch):
    capability, process, captured, _paths = _launch(tmp_path, monkeypatch)
    argv = captured["argv"]
    environment = captured["env"]
    assert argv[argv.index("--host") + 1] == "127.0.0.1"
    assert 0 < int(argv[argv.index("--port") + 1]) < 65536
    assert argv[argv.index("-np") + 1] == "1"
    assert argv[argv.index("-n") + 1] == "512"
    assert argv[argv.index("--timeout") + 1] == "60"
    for fixed in ("--offline", "--no-agent", "--no-webui", "--no-ui-mcp-proxy", "--no-context-shift"):
        assert fixed in argv
    assert environment["LLAMA_API_KEY"] not in argv
    assert len(environment["LLAMA_API_KEY"]) >= 32
    assert len(environment["AQ_NEXT_PROCESS_NONCE"]) == 64
    assert captured["shell"] is False and captured["close_fds"] is True
    if os.name == "nt":
        assert captured["creationflags"] & local_llama_module._WINDOWS_CREATE_SUSPENDED
        assert captured["events"][:4] == ["configure", "popen", "assign", "resume"]
        assert capability.isolation_status == {
            "process_lifecycle": "WINDOWS_JOB_OBJECT",
            "single_process_limit": True,
            "process_memory_limit_bytes": local_llama_module.DEFAULT_LOCAL_PROCESS_MEMORY_LIMIT_BYTES,
            "filesystem_sandbox": "UNKNOWN",
            "network_sandbox": "UNKNOWN",
        }
    else:
        assert capability.isolation_status["process_lifecycle"] == "UNKNOWN"
        assert capability.isolation_status["single_process_limit"] == "UNKNOWN"
        assert capability.isolation_status["process_memory_limit_bytes"] == "UNKNOWN"
    assert capability.process is process
    assert capability.provider_id.endswith(capability.binding_id)
    assert capability.provider_config().max_retries == 0
    capability.close()
    assert process.terminated is True


def test_job_create_and_configure_fail_before_process_start_and_release_locks(tmp_path, monkeypatch):
    config, paths = _artifact_config(tmp_path, trusted_fields=True)
    verified = local_llama_module._VerifiedArtifacts(
        TRUSTED_QWEN3_4B_Q4_K_M.runtime_manifest_sha256,
        TRUSTED_QWEN3_4B_Q4_K_M.model_sha256,
        TRUSTED_QWEN3_4B_Q4_K_M.executable_sha256,
        ("ggml.dll", "llama-server.exe"),
    )
    monkeypatch.setattr(local_llama_module, "_verify_artifacts", lambda _config: verified)
    process_started = False

    def forbidden_popen(*_args, **_kwargs):
        nonlocal process_started
        process_started = True
        raise AssertionError("process must not start before job setup")

    monkeypatch.setattr(local_llama_module.subprocess, "Popen", forbidden_popen)
    monkeypatch.setattr(
        local_llama_module,
        "_new_process_job",
        lambda: (_ for _ in ()).throw(LocalLlamaError("LOCAL_JOB_CREATE_FAILED", "injected")),
    )
    with pytest.raises(LocalLlamaError) as create:
        LocalLlamaLauncher().launch(config)
    assert create.value.code == "LOCAL_JOB_CREATE_FAILED"
    assert process_started is False
    paths["library"].write_bytes(b"released after create failure")

    config, paths = _artifact_config(tmp_path / "configure", trusted_fields=True)
    failing_job = FakeJob(
        configure_failure=LocalLlamaError("LOCAL_JOB_CONFIG_FAILED", "injected")
    )
    monkeypatch.setattr(local_llama_module, "_new_process_job", lambda: failing_job)
    with pytest.raises(LocalLlamaError) as configure:
        LocalLlamaLauncher().launch(config)
    assert configure.value.code == "LOCAL_JOB_CONFIG_FAILED"
    assert failing_job.close_calls == 1
    assert process_started is False
    paths["library"].write_bytes(b"released after configure failure")


def test_assign_and_resume_failures_stop_process_close_job_and_release_locks(tmp_path, monkeypatch):
    assign_job = FakeJob(
        assign_failure=LocalLlamaError("LOCAL_JOB_ASSIGN_FAILED", "injected")
    )
    assign_process = FakeProcess()
    with pytest.raises(LocalLlamaError) as assign:
        _launch(tmp_path / "assign", monkeypatch, job=assign_job, process=assign_process)
    assert assign.value.code == "LOCAL_JOB_ASSIGN_FAILED"
    assert assign_job.close_calls == 1
    assert assign_job.closed is True
    assert assign_job.events == ["configure", "popen", "assign", "close"]
    assert assign_process.terminated is True
    (tmp_path / "assign" / "runtime" / "ggml.dll").write_bytes(b"assign lock released")

    resume_job = FakeJob()
    resume_process = FakeProcess()
    with pytest.raises(LocalLlamaError) as resume:
        _launch(
            tmp_path / "resume",
            monkeypatch,
            job=resume_job,
            process=resume_process,
            resume_failure=LocalLlamaError("LOCAL_JOB_RESUME_FAILED", "injected"),
        )
    assert resume.value.code == "LOCAL_JOB_RESUME_FAILED"
    assert resume_job.close_calls == 1
    assert resume_job.closed is True
    assert resume_job.events == ["configure", "popen", "assign", "resume", "close"]
    assert resume_process.terminated is True
    (tmp_path / "resume" / "runtime" / "ggml.dll").write_bytes(b"resume lock released")


def test_job_close_failure_retains_capability_and_retries_exact_owner(tmp_path, monkeypatch):
    job = FakeJob()
    capability, process, _captured, paths = _launch(tmp_path, monkeypatch, job=job)
    job.close_failure = LocalLlamaError("LOCAL_JOB_CLOSE_FAILED", "injected")

    with pytest.raises(LocalLlamaError) as close:
        capability.close()
    assert close.value.code == "LOCAL_JOB_CLOSE_FAILED"
    assert job.close_calls == 1
    with pytest.raises(OSError):
        paths["library"].write_bytes(b"lock retained")

    job.close_failure = None
    capability.close()
    assert process.poll() is not None
    assert job.close_calls == 2
    paths["library"].write_bytes(b"released after job close")
    with pytest.raises(LocalLlamaError) as duplicate:
        capability.close()
    assert duplicate.value.code == "LOCAL_PROCESS_CAPABILITY_REQUIRED"
    assert job.close_calls == 2


def test_windows_job_rejects_forged_handles():
    for handle in (0, -1, 123, True, object()):
        with pytest.raises(LocalLlamaError) as invalid:
            local_llama_module._WindowsProcessJob(handle)
        assert invalid.value.code == "LOCAL_JOB_HANDLE_INVALID"


def test_process_memory_limit_is_bounded_and_exact_integer(tmp_path):
    configured = LocalLlamaLaunchConfig.pinned_candidate(
        tmp_path,
        process_memory_limit_bytes=local_llama_module.MIN_LOCAL_PROCESS_MEMORY_LIMIT_BYTES,
    )
    assert configured.process_memory_limit_bytes == local_llama_module.MIN_LOCAL_PROCESS_MEMORY_LIMIT_BYTES
    for value in (
        True,
        local_llama_module.MIN_LOCAL_PROCESS_MEMORY_LIMIT_BYTES - 1,
        local_llama_module.MAX_LOCAL_PROCESS_MEMORY_LIMIT_BYTES + 1,
    ):
        with pytest.raises(LocalLlamaError) as invalid:
            LocalLlamaLaunchConfig.pinned_candidate(tmp_path, process_memory_limit_bytes=value)
        assert invalid.value.code == "ARTIFACT_CONFIG_INVALID"


@pytest.mark.skipif(os.name != "nt", reason="Windows suspended-process and Job Object semantics")
def test_windows_child_cannot_execute_before_job_assignment_and_resume(tmp_path):
    marker = tmp_path / "child-executed.txt"
    job = local_llama_module._WindowsProcessJob.create()
    job.configure(local_llama_module.DEFAULT_LOCAL_PROCESS_MEMORY_LIMIT_BYTES)
    process = subprocess.Popen(
        [
            sys._base_executable,
            "-c",
            f"from pathlib import Path; import time; Path({str(marker)!r}).write_text('ran'); time.sleep(30)",
        ],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        creationflags=subprocess.CREATE_NO_WINDOW | local_llama_module._WINDOWS_CREATE_SUSPENDED,
        close_fds=True,
    )
    try:
        time.sleep(0.15)
        assert marker.exists() is False
        job.assign(process)
        time.sleep(0.15)
        assert marker.exists() is False
        local_llama_module._resume_process(process)
        deadline = time.monotonic() + 5
        while not marker.exists() and time.monotonic() < deadline:
            time.sleep(0.02)
        assert process.poll() is None, f"child exited with {process.returncode}"
        assert marker.read_text(encoding="utf-8") == "ran"
        job.close()
        process.wait(timeout=5)
        assert process.poll() is not None
        job.close()
        assert job.closed is True
    finally:
        if not job.closed:
            job.close()
        if process.poll() is None:
            process.kill()
            process.wait(timeout=5)


@pytest.mark.skipif(os.name != "nt", reason="Windows file-sharing semantics")
def test_launcher_holds_no_write_no_delete_sharing_handles_until_close(tmp_path, monkeypatch):
    capability, _process, _captured, paths = _launch(tmp_path, monkeypatch)
    with pytest.raises(OSError):
        paths["library"].write_bytes(b"replacement blocked")

    capability.close()
    paths["library"].write_bytes(b"replacement allowed after close")


def test_verified_local_dispatch_uses_context_capacity_budget_and_marks_identity(tmp_path, monkeypatch, *, isolated_profile_lease_factory):
    capability, _process, _captured, _paths = _launch(tmp_path, monkeypatch)
    store = _local_store(tmp_path, isolated_profile_lease_factory=isolated_profile_lease_factory)
    opener = CompletionOpener()
    monkeypatch.setattr(budgeted_module, "_default_opener", opener)
    client = capability.create_budgeted_client(
        store=store,
        grant_id="local-model-v1",
        max_output_tokens=128,
        timeout_seconds=30,
    )

    result = client.complete("local-1", [{"role": "user", "content": "analyze evidence"}])

    assert result.content == "verified local answer"
    assert result.real_ai_verified is True
    assert result.reserved_cost == Decimal("4096")
    assert store.grant("local-model-v1").currency == LOCAL_CONTEXT_TOKEN_CAPACITY
    assert store.reservation("local-model-v1", "local-1").status is ReservationStatus.SUCCEEDED
    assert opener.calls == 1
    request, timeout = opener.requests[0]
    assert timeout == 30
    assert request.full_url.startswith(capability.base_url + "/")
    capability.close()


def test_dead_or_tampered_process_binding_fails_before_dispatch_without_refund(tmp_path, monkeypatch, *, isolated_profile_lease_factory):
    capability, process, _captured, paths = _launch(tmp_path, monkeypatch)
    store = _local_store(tmp_path, isolated_profile_lease_factory=isolated_profile_lease_factory)
    opener = CompletionOpener()
    monkeypatch.setattr(budgeted_module, "_default_opener", opener)
    client = capability.create_budgeted_client(store=store, grant_id="local-model-v1", max_output_tokens=64)
    process.returncode = 7

    with pytest.raises(BudgetedProviderError) as dead:
        client.complete("dead", [{"role": "user", "content": "one"}])
    assert dead.value.code == "LOCAL_PROCESS_NOT_RUNNING"
    assert store.reservation("local-model-v1", "dead").status is ReservationStatus.FAILED
    assert store.state("local-model-v1").reserved_cost == Decimal("4096")
    assert opener.calls == 0

    capability.close()
    capability, _process, _captured, _paths = _launch(tmp_path / "tamper", monkeypatch)
    store = _local_store(tmp_path / "tamper", isolated_profile_lease_factory=isolated_profile_lease_factory)
    client = capability.create_budgeted_client(store=store, grant_id="local-model-v1", max_output_tokens=64)
    def tampered_artifacts(config):
        raise LocalLlamaError("MODEL_HASH_MISMATCH", "GGUF SHA-256 changed")

    monkeypatch.setattr(local_llama_module, "_verify_artifacts", tampered_artifacts)
    with pytest.raises(BudgetedProviderError) as tampered:
        client.complete("tampered", [{"role": "user", "content": "two"}])
    assert tampered.value.code == "MODEL_HASH_MISMATCH"
    assert store.reservation("local-model-v1", "tampered").status is ReservationStatus.FAILED
    capability.close()


def test_local_timeout_is_indeterminate_retained_and_never_retried(tmp_path, monkeypatch, *, isolated_profile_lease_factory):
    capability, _process, _captured, _paths = _launch(tmp_path, monkeypatch)
    store = _local_store(tmp_path, isolated_profile_lease_factory=isolated_profile_lease_factory)
    opener = CompletionOpener(failure=TimeoutError("unknown local result"))
    monkeypatch.setattr(budgeted_module, "_default_opener", opener)
    client = capability.create_budgeted_client(store=store, grant_id="local-model-v1", max_output_tokens=64)

    with pytest.raises(BudgetedProviderError) as timeout:
        client.complete("timeout", [{"role": "user", "content": "one call"}])
    assert timeout.value.code == "TIMEOUT"
    assert store.reservation("local-model-v1", "timeout").status is ReservationStatus.INDETERMINATE
    assert store.state("local-model-v1").reserved_cost == Decimal("4096")
    with pytest.raises(BudgetedProviderError) as repeat:
        client.complete("timeout", [{"role": "user", "content": "one call"}])
    assert repeat.value.code == "TIMEOUT"
    assert opener.calls == 1
    capability.close()


def test_local_http_gateway_timeout_is_indeterminate(tmp_path, monkeypatch, *, isolated_profile_lease_factory):
    capability, _process, _captured, _paths = _launch(tmp_path, monkeypatch)
    store = _local_store(tmp_path, isolated_profile_lease_factory=isolated_profile_lease_factory)
    response_body = io.BytesIO(b"upstream timeout")
    opener = CompletionOpener(failure=HTTPError(capability.base_url, 504, "timeout", {}, response_body))
    monkeypatch.setattr(budgeted_module, "_default_opener", opener)
    client = capability.create_budgeted_client(store=store, grant_id="local-model-v1", max_output_tokens=64)

    with pytest.raises(BudgetedProviderError) as timeout:
        client.complete("http-timeout", [{"role": "user", "content": "one call"}])

    assert timeout.value.code == "TIMEOUT"
    assert store.reservation("local-model-v1", "http-timeout").status is ReservationStatus.INDETERMINATE
    assert response_body.closed is True
    assert opener.calls == 1
    capability.close()


def test_partial_body_and_drip_deadline_are_indeterminate(tmp_path, monkeypatch, *, isolated_profile_lease_factory):
    capability, _process, _captured, _paths = _launch(tmp_path, monkeypatch)
    store = _local_store(tmp_path, isolated_profile_lease_factory=isolated_profile_lease_factory)

    class Partial(FakeResponse):
        def __init__(self, url):
            super().__init__({"short": True}, url)
            self.headers = {"Content-Length": str(len(self._raw) + 10)}

    monkeypatch.setattr(budgeted_module, "_default_opener", lambda request, timeout: Partial(request.full_url))
    client = capability.create_budgeted_client(store=store, grant_id="local-model-v1", max_output_tokens=64)
    with pytest.raises(BudgetedProviderError) as partial:
        client.complete("partial", [{"role": "user", "content": "one"}])
    assert partial.value.code == "RESULT_UNKNOWN"
    assert store.reservation("local-model-v1", "partial").status is ReservationStatus.INDETERMINATE
    capability.close()

    capability, _process, _captured, _paths = _launch(tmp_path / "drip", monkeypatch)
    store = _local_store(tmp_path / "drip", isolated_profile_lease_factory=isolated_profile_lease_factory)

    class Drip(FakeResponse):
        def __init__(self, url):
            super().__init__({"choices": [{"message": {"content": "answer"}}], "usage": {"completion_tokens": 1}}, url)
            self.headers = {"Content-Length": str(len(self._raw))}
            self.offset = 0

        def read1(self, limit):
            time.sleep(0.04)
            block = self._raw[self.offset:self.offset + min(10, limit)]
            self.offset += len(block)
            return block

    monkeypatch.setattr(budgeted_module, "_default_opener", lambda request, timeout: Drip(request.full_url))
    client = capability.create_budgeted_client(
        store=store, grant_id="local-model-v1", max_output_tokens=64, timeout_seconds=0.1,
    )
    started = time.monotonic()
    with pytest.raises(BudgetedProviderError) as drip:
        client.complete("drip", [{"role": "user", "content": "one"}])
    assert drip.value.code == "TIMEOUT"
    assert time.monotonic() - started < 0.4
    assert store.reservation("local-model-v1", "drip").status is ReservationStatus.INDETERMINATE
    capability.close()


def test_close_failure_retains_capability_and_locks_until_exit_confirmed(tmp_path, monkeypatch):
    capability, process, _captured, paths = _launch(tmp_path, monkeypatch)
    process.terminate = lambda: (_ for _ in ()).throw(OSError("terminate failed"))
    process.wait = lambda timeout=None: (_ for _ in ()).throw(OSError("wait failed"))
    process.kill = lambda: (_ for _ in ()).throw(OSError("kill failed"))
    with pytest.raises(LocalLlamaError) as stop:
        capability.close()
    assert stop.value.code == "LOCAL_PROCESS_STOP_FAILED"
    with pytest.raises(OSError):
        paths["library"].write_bytes(b"still locked")
    process.returncode = 1
    process.poll = lambda: process.returncode
    capability.close()
    paths["library"].write_bytes(b"released after confirmed exit")


def test_verified_local_requires_explicit_capacity_unit_and_output_cap(tmp_path, monkeypatch, *, isolated_profile_lease_factory):
    capability, _process, _captured, _paths = _launch(tmp_path, monkeypatch)
    wrong_unit = BudgetStore(tmp_path / "wrong-unit.sqlite3", profile_lease=isolated_profile_lease_factory(tmp_path / "wrong-unit.sqlite3", parent=True))
    wrong_unit.register_grant(BudgetGrant(
        "wrong-unit", 1, "local-account", BudgetKind.MODEL, "USD",
        Decimal("4096"), Decimal("4096"), 1, 512,
    ))
    with pytest.raises(BudgetedProviderError) as unit:
        capability.create_budgeted_client(store=wrong_unit, grant_id="wrong-unit")
    assert unit.value.code == "LOCAL_MODEL_BUDGET_UNIT_REQUIRED"

    store = _local_store(tmp_path, isolated_profile_lease_factory=isolated_profile_lease_factory)
    with pytest.raises(BudgetedProviderError) as output:
        capability.create_budgeted_client(store=store, grant_id="local-model-v1", max_output_tokens=513)
    assert output.value.code == "OUTPUT_TOKEN_LIMIT"
    capability.close()


@pytest.mark.skipif(os.name != "nt", reason="Windows listener checks")
def test_windows_listener_query_decodes_only_the_bound_ipv4_endpoint(monkeypatch):
    import ctypes
    import struct

    rows = (
        ("127.0.0.1", 12345, 7319),
        ("0.0.0.0", 12345, 7320),
        ("192.0.2.10", 12345, 7321),
        ("127.0.0.1", 12346, 7322),
    )
    payload = struct.pack("=I", len(rows)) + b"".join(
        struct.pack(
            "=I4s4I", 2, socket.inet_aton(address), socket.htons(port) | 0xffff0000, 0, 0, pid,
        )
        for address, port, pid in rows
    )
    buffer_sizes = []

    def get_table(buffer, size, ordered, family, table_class, reserved):
        assert (ordered, family, table_class, reserved) == (False, socket.AF_INET, 3, 0)
        buffer_sizes.append(len(buffer))
        if len(buffer_sizes) == 1:
            size._obj.value = 8192
            return 122
        ctypes.memmove(buffer, payload, len(payload))
        size._obj.value = len(payload)
        return 0

    def load_library(name, **_kwargs):
        assert name == "iphlpapi"
        return SimpleNamespace(GetExtendedTcpTable=get_table)

    monkeypatch.setattr(ctypes, "WinDLL", load_library)
    assert local_llama_module._windows_loopback_listener_owners(12345) == (
        ("127.0.0.1", 7319), ("0.0.0.0", 7320),
    )
    assert buffer_sizes == [4096, 8192]


@pytest.mark.skipif(os.name != "nt", reason="Windows listener checks")
@pytest.mark.parametrize(
    ("owners", "expected_error"),
    [
        ((("127.0.0.1", 7319),), None),
        ((), "LOCAL_STARTUP_TIMEOUT"),
        ((("127.0.0.1", 7320),), "LOCAL_LISTENER_OWNER_MISMATCH"),
        ((("0.0.0.0", 7319),), "LOCAL_LISTENER_OWNER_MISMATCH"),
        (None, "LOCAL_LISTENER_QUERY_FAILED"),
    ],
)
def test_startup_health_requires_owned_loopback_listener(monkeypatch, owners, expected_error):
    process = FakeProcess()
    now = [0.0]
    sent = []
    monkeypatch.setattr(local_llama_module, "time", SimpleNamespace(
        monotonic=lambda: now[0],
        sleep=lambda duration: now.__setitem__(0, now[0] + duration),
    ))
    monkeypatch.setattr(local_llama_module, "_windows_process_id", lambda child: child.pid)

    def lookup(port):
        assert port == 12345
        if owners is None:
            raise LocalLlamaError("LOCAL_LISTENER_QUERY_FAILED", "controlled query failure")
        return owners

    monkeypatch.setattr(local_llama_module, "_windows_loopback_listener_owners", lookup)

    @contextmanager
    def fake_connection(address, *, timeout):
        assert address == ("127.0.0.1", 12345) and timeout > 0
        assert expected_error is None
        yield SimpleNamespace(
            settimeout=lambda _timeout: None,
            sendall=sent.append,
            recv=lambda _size: b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n",
        )

    monkeypatch.setattr(local_llama_module.socket, "create_connection", fake_connection)

    def await_ready():
        local_llama_module._wait_until_ready(
            process, "http://127.0.0.1:12345/v1", "controlled", 0.1,
        )

    if expected_error is None:
        await_ready()
        assert len(sent) == 1
    else:
        with pytest.raises(LocalLlamaError) as error:
            await_ready()
        assert error.value.code == expected_error
        assert sent == []


@pytest.mark.skipif(os.name != "nt", reason="Windows listener checks")
def test_launcher_rechecks_listener_before_issuance_and_dispatch(tmp_path, monkeypatch):
    owners = [()]
    lookup = lambda _port: owners[0]
    unbound_child = FakeProcess()

    with pytest.raises(LocalLlamaError) as error:
        _launch(tmp_path, monkeypatch, process=unbound_child, listener_owners=lookup)
    assert error.value.code == "LOCAL_LISTENER_NOT_BOUND"
    assert unbound_child.terminated

    process = FakeProcess()
    owners[0] = (("127.0.0.1", process.pid),)
    capability, *_ = _launch(
        tmp_path / "second-launch", monkeypatch, process=process, listener_owners=lookup,
    )
    with capability:
        capability.assert_dispatch_binding(capability.binding_id)
        owners[0] = (("127.0.0.1", process.pid + 1),)
        with pytest.raises(LocalLlamaError) as changed:
            capability.assert_dispatch_binding(capability.binding_id)
        assert changed.value.code == "LOCAL_LISTENER_OWNER_MISMATCH"


def test_startup_health_probe_obeys_total_deadline_under_header_drip(monkeypatch):
    monkeypatch.setattr(local_llama_module, "_bound_listener_is_ready", lambda *_: True)

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_args):
            pass

        def do_GET(self):
            raw = b"HTTP/1.0 200 OK\r\nContent-Length: 0\r\n\r\n"
            try:
                for offset in range(0, len(raw), 4):
                    self.wfile.write(raw[offset:offset + 4])
                    self.wfile.flush()
                    time.sleep(0.03)
            except (ConnectionError, OSError):
                pass

    class RunningProcess:
        @staticmethod
        def poll():
            return None

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    started = time.monotonic()
    try:
        with pytest.raises(LocalLlamaError) as failure:
            local_llama_module._wait_until_ready(
                RunningProcess(), f"http://127.0.0.1:{server.server_port}/v1", "secret", 0.10,
            )
        assert failure.value.code == "LOCAL_STARTUP_TIMEOUT"
        assert time.monotonic() - started < 0.25
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)


def test_startup_health_rejects_incomplete_headers_and_huge_timeouts(tmp_path, monkeypatch):
    monkeypatch.setattr(local_llama_module, "_bound_listener_is_ready", lambda *_: True)
    listener = socket.socket()
    listener.bind(("127.0.0.1", 0))
    listener.listen()
    port = listener.getsockname()[1]
    stopped = threading.Event()

    def serve():
        while not stopped.is_set():
            try:
                listener.settimeout(0.1)
                connection, _address = listener.accept()
            except (TimeoutError, OSError):
                continue
            with connection:
                try:
                    connection.recv(4096)
                    connection.sendall(b"HTTP/1.1 200 OK\r\n")
                except OSError:
                    pass

    class RunningProcess:
        @staticmethod
        def poll():
            return None

    thread = threading.Thread(target=serve, daemon=True)
    thread.start()
    try:
        with pytest.raises(LocalLlamaError) as incomplete:
            local_llama_module._wait_until_ready(
                RunningProcess(), f"http://127.0.0.1:{port}/v1", "secret", 0.12,
            )
        assert incomplete.value.code == "LOCAL_STARTUP_TIMEOUT"
    finally:
        stopped.set()
        listener.close()
        thread.join(timeout=2)

    with pytest.raises(LocalLlamaError) as config_timeout:
        LocalLlamaLaunchConfig.pinned_candidate(tmp_path, startup_timeout_seconds=10**1000)
    assert config_timeout.value.code == "ARTIFACT_CONFIG_INVALID"

    config = LocalLlamaLaunchConfig.pinned_candidate(tmp_path)
    capability = object.__new__(local_llama_module.LocalLlamaProcessCapability)
    object.__setattr__(capability, "_config", config)
    object.__setattr__(capability, "_base_url", "http://127.0.0.1:9/v1")
    with pytest.raises(LocalLlamaError) as provider_timeout:
        capability.provider_config(timeout_seconds=10**1000)
    assert provider_timeout.value.code == "LOCAL_TIMEOUT_INVALID"
