from __future__ import annotations

from http.server import BaseHTTPRequestHandler
from http.client import HTTPConnection
import threading
import time

from aq_next.desktop import start_backend


def test_backend_tracks_actual_request_thread_from_before_start_through_death():
    entered = threading.Event()
    release = threading.Event()

    class SlowHandler(BaseHTTPRequestHandler):
        def do_GET(self):
            entered.set()
            assert release.wait(3.0)
            body = b"ok"
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, _format, *_args):
            pass

    backend = start_backend(handler=SlowHandler)
    connection = HTTPConnection("127.0.0.1", backend.server.server_address[1], timeout=3.0)
    try:
        connection.request("GET", "/slow")
        assert entered.wait(2.0)
        active = backend.server.actual_request_threads()
        assert len(active) == 1
        request_thread = active[0]
        assert request_thread.is_alive()
        release.set()
        response = connection.getresponse()
        assert response.status == 200
        assert response.read() == b"ok"
        deadline = time.monotonic() + 2.0
        while request_thread.is_alive() and time.monotonic() < deadline:
            request_thread.join(timeout=0.02)
        assert not request_thread.is_alive()
        assert backend.server.actual_request_threads() == ()
    finally:
        release.set()
        connection.close()
        backend.close()

