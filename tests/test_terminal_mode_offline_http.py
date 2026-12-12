"""The mode chooser and offline document are exact, non-profile HTTP surfaces."""

from contextlib import contextmanager
from html.parser import HTMLParser
from http.client import HTTPConnection
from http.server import ThreadingHTTPServer
import json
from threading import Thread

import pytest

from aq_next.web import Handler


class OfflineModeTestHandler(Handler):
    """Exercise the real routing/CSP with no account, lease or runtime."""

    streamed = False

    def log_message(self, _format, *args):
        if not args or args[0] != self.requestline:
            return
        entry = [self.command, self.path, int(args[1])]
        self.server.seen.append(entry)
        if self.streamed:
            print(json.dumps({"request": entry}), flush=True)

    def _restore_marker_status(self):
        self.server.restore_reads.append(self.path)
        return self.server.restore_marker

    @property
    def workbench(self):
        self.server.workbench_touches.append(self.path)
        return self

    def status(self):
        # Structure is just enough for the real terminal's read-only startup.
        return {"stage": "CONTROLLED_OFFLINE_TEST", "runtime": None}

    def runtime_activity(self):
        return {"state": "IDLE", "activities": []}

    def execute(self, *_args, **_kwargs):
        pytest.fail("mode selection must never invoke a workbench command")


@contextmanager
def mode_server(*, streamed=False):
    class ControlledHandler(OfflineModeTestHandler):
        pass

    ControlledHandler.streamed = streamed
    server = ThreadingHTTPServer(("127.0.0.1", 0), ControlledHandler)
    server.seen = []
    server.restore_reads = []
    server.restore_marker = "ABSENT"
    server.workbench_touches = []
    if streamed:
        print(json.dumps({"url": f"http://127.0.0.1:{server.server_port}"}), flush=True)
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield server
    finally:
        server.shutdown()
        thread.join(timeout=5)
        server.server_close()


def _get(server, path, **headers):
    with _connection(server) as client:
        client.request("GET", path, headers=headers)
        response = client.getresponse()
        return response.status, dict(response.getheaders()), response.read().decode("utf-8")


@contextmanager
def _connection(server):
    client = HTTPConnection("127.0.0.1", server.server_port, timeout=3)
    try:
        yield client
    finally:
        client.close()


def test_launch_aliases_open_paper_without_selecting_account_or_starting():
    with mode_server() as server:
        for base in ("/", "/index.html", "/app", "/app/", "/ui/terminal.html"):
            for suffix in ("", "?mode=offline"):
                status, headers, body = _get(server, base + suffix)
                assert status == 303 and headers["Location"] == "/app/?mode=paper"
                assert body == ""
        assets = (("/design-system/offline-workbench.css", "text/css"), ("/js/offline-workbench.js", "text/javascript"))
        for asset, kind in assets:
            status, headers, text = _get(server, asset)
            assert status == 200 and headers["Content-Type"].startswith(kind)
            assert "window.__AQN_TOKEN" not in text
        assert server.restore_reads == server.workbench_touches == []

        for base in ("/", "/index.html", "/app", "/app/", "/ui/terminal.html"):
            status, headers, terminal = _get(server, base + "?mode=paper")
            assert status == 200 and 'data-page="terminal"' in terminal
            assert "/js/terminal.js" in terminal and "/assets/account-context.js" in terminal
            assert "connect-src 'self'" in headers["Content-Security-Policy"]
            assert "切换模式" not in terminal and "离线体验" not in terminal
        assert len(server.restore_reads) == 5 and not server.workbench_touches
        status, _, script = _get(server, "/js/terminal.js")
        assert status == 200 and script.startswith("window.__AQN_TOKEN=")


@pytest.mark.parametrize("query", [
    "mode", "mode=OFFLINE", "mode=%70aper", "mode=paper&mode=offline",
    "mode=offline&extra=1", "mode=paper&start=yes", "account=fake&start=yes",
])
def test_noncanonical_modes_and_account_hints_cannot_select_context(query):
    with mode_server() as server:
        status, _, chooser = _get(server, "/app?" + query)
        assert status == 400 and json.loads(chooser) == {"error": "INVALID_ENTRY_QUERY"}
        assert not server.restore_reads and not server.workbench_touches


def test_static_mode_routes_keep_host_guard_and_bypass_only_exact_bundled_paths():
    with mode_server() as server:
        status, _, result = _get(server, "/app?mode=offline", Host="example.invalid")
        assert status == 403 and json.loads(result)["error"] == "HOST_REJECTED"
        host = f"localhost:{server.server_port}"
        status, headers, _ = _get(server, "/app?mode=offline", Host=host)
        assert status == 303 and headers["Location"] == "/app/?mode=paper"
        asset = "/js/offline-workbench.js"
        status, _, plain = _get(server, asset)
        status_with_query, _, with_query = _get(server, asset + "?mode=paper&start=yes")
        assert status == status_with_query == 200 and plain == with_query
        assert not server.restore_reads and not server.workbench_touches
        disallowed = ("/js/offline-workbench.js/other", "/ui/offline-demo.html", "/ui/launch-mode.html")
        for path in disallowed:
            status, _, _ = _get(server, path)
            assert status == 404
        assert server.restore_reads == list(disallowed)


def test_v4_static_mime_root_guard_and_terminal_token(tmp_path, monkeypatch):
    from aq_next import web

    static = tmp_path / "static"
    v4 = static / "assets" / "v4"
    v4.mkdir(parents=True)
    monkeypatch.setattr(web, "ROOT", static)
    (tmp_path / "outside.js").write_text("outside", encoding="utf-8")
    js = static / "js"
    js.mkdir()
    (js / "terminal.js").write_text("// terminal", encoding="utf-8")
    with mode_server() as server:
        for suffix, mime in {"js": "text/javascript", "css": "text/css", "json": "application/json",
                             "svg": "image/svg+xml", "woff2": "font/woff2"}.items():
            (v4 / f"test.{suffix}").write_text("bundle", encoding="utf-8")
            status, headers, body = _get(server, f"/assets/v4/test.{suffix}")
            assert status == 200 and headers["Content-Type"].split(";")[0] == mime
            assert body == "bundle"
        assert _get(server, "/assets/v4/../../../outside.js")[0] == 404
        status, headers, body = _get(server, "/js/terminal.js")
        assert status == 200 and body.startswith("window.__AQN_TOKEN=") and body.endswith("// terminal")
        assert "script-src 'self'" in headers["Content-Security-Policy"]


def test_offline_does_not_examine_restore_state_and_account_api_does():
    with mode_server() as server:
        server.restore_marker = "PENDING"
        assert _get(server, "/app?mode=offline")[0] == 303
        assert not server.restore_reads
        status, _, result = _get(server, "/api/accounts/current")
        assert status == 409 and json.loads(result)["error"] == "PROFILE_RESTORE_PENDING"
        assert server.restore_reads == ["/api/accounts/current"]
        assert not server.workbench_touches


def test_explicit_legacy_research_link_still_loads_formal_team_terminal():
    links = []

    class LinkTarget(HTMLParser):
        def handle_starttag(self, tag, attrs):
            if tag == "a":
                links.append(dict(attrs).get("href"))

    with mode_server() as server:
        status, _, research = _get(server, "/research.html")
        assert status == 200
        LinkTarget().feed(research)
        link = "/app/?mode=paper#/team"
        assert link in links
        status, _, terminal = _get(server, link.split("#")[0])
        assert status == 200 and 'data-page="terminal"' in terminal and 'id="v3-app"' in terminal
        assert not server.workbench_touches


if __name__ == "__main__":
    # Used only by the in-process Chromium regression, never by product code.
    from threading import Event

    with mode_server(streamed=True):
        Event().wait()
