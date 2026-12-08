from scripts import smoke_native_launch


def test_offline_pages_never_request_provider_backed_market_data(monkeypatch):
    requested = []

    class Response:
        status = 200

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def read(self):
            return b"local page"

    def open_local(url, *, timeout):
        assert url.startswith("http://127.0.0.1:12345/")
        assert "/api/market-data" not in url
        requested.append(url)
        return Response()

    monkeypatch.setattr(smoke_native_launch, "urlopen", open_local)
    pages = smoke_native_launch.probe_pages(12345, offline=True)
    assert "/api/workbench" in pages
    assert "/research.html" in pages
    assert len(requested) == len(smoke_native_launch.NATIVE_PATHS) - 1


def test_default_pages_retain_market_data_probe(monkeypatch):
    requested = []

    def offline_stub(url, *, timeout):
        requested.append(url)
        raise OSError("controlled unavailable endpoint")

    monkeypatch.setattr(smoke_native_launch, "urlopen", offline_stub)
    smoke_native_launch.probe_pages(12345)
    assert any("/api/market-data?" in url for url in requested)


def test_safe_exit_uses_original_protocol_without_recording_csrf(monkeypatch):
    from aq_next import paper_background_host
    import io

    calls = []

    def exit_original(url, token):
        calls.append((url, token))
        return {"state": "HTTP_DRAINING", "reason_code": None, "unrelated": "not evidence"}

    monkeypatch.setattr(paper_background_host, "request_safe_host_exit", exit_original)
    # The bounded response read may end inside a UTF-8 character in the JS
    # body. Only the ASCII token header is needed by the exit protocol.
    body = b'window.__AQN_TOKEN="local-test-token";\n' + "界".encode("utf-8") * 1024
    monkeypatch.setattr(smoke_native_launch, "urlopen", lambda url, timeout: io.BytesIO(body))
    result = smoke_native_launch.request_backend_exit(12345)
    assert calls == [("http://127.0.0.1:12345", "local-test-token")]
    assert result == {"state": "HTTP_DRAINING", "reason_code": None}


def test_safe_exit_missing_csrf_never_submits(monkeypatch):
    from aq_next import paper_background_host
    import io

    def forbidden(*args):
        raise AssertionError("must not submit without local CSRF")

    monkeypatch.setattr(paper_background_host, "request_safe_host_exit", forbidden)
    monkeypatch.setattr(smoke_native_launch, "urlopen", lambda url, timeout: io.BytesIO(b'local page'))
    assert smoke_native_launch.request_backend_exit(12345)["state"] == "UNAVAILABLE"


def test_native_smoke_ignores_preexisting_astra_backend(monkeypatch):
    monkeypatch.setattr(smoke_native_launch, "loopback_listeners", lambda: [(53956, 101), (54001, 202)])
    monkeypatch.setattr(
        smoke_native_launch,
        "probe_health",
        lambda port: {"port": port, "status": 200, "body": "astraquant-next"},
    )

    assert smoke_native_launch.find_new_backend({101}) == {
        "port": 54001, "status": 200, "body": "astraquant-next", "owner_pid": 202,
    }


def test_native_smoke_does_not_reuse_only_preexisting_backend(monkeypatch):
    monkeypatch.setattr(smoke_native_launch, "loopback_listeners", lambda: [(53956, 101)])
    monkeypatch.setattr(
        smoke_native_launch,
        "probe_health",
        lambda port: {"port": port, "status": 200, "body": "astraquant-next"},
    )

    assert smoke_native_launch.find_new_backend({101}) is None


def test_native_smoke_probes_only_its_exact_executable_processes(monkeypatch):
    monkeypatch.setattr(smoke_native_launch, "loopback_listeners", lambda: [(53000, 101), (54000, 202)])
    probed = []

    def health(port):
        probed.append(port)
        return {"port": port, "status": 200}

    monkeypatch.setattr(smoke_native_launch, "probe_health", health)
    assert smoke_native_launch.find_new_backend(set(), allowed_pids={202})["owner_pid"] == 202
    assert probed == [54000]
