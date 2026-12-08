"""Changed HTTP streaming failure boundaries; no live account or server."""
from io import BytesIO
from types import SimpleNamespace

from aq_next.web import Handler


EXPORT_ID = "a" * 43


class Stream(BytesIO):
    def __init__(self, data, *, close_error=False):
        super().__init__(data)
        self.close_error = close_error

    def close(self):
        super().close()
        if self.close_error:
            raise OSError("controlled close failure")


def download(stream, byte_count, *, disconnect=False):
    released = []
    flushed = []
    headers = []
    body = BytesIO()

    def write(chunk):
        if disconnect:
            raise BrokenPipeError("controlled disconnected client")
        return body.write(chunk)

    manager = SimpleNamespace(
        open_download=lambda *args, **kwargs: (stream, {
            "byte_count": byte_count, "filename": "history.json",
            "content_type": "application/json",
        }),
        close_download=released.append,
    )
    handler = SimpleNamespace(
        _aqn_history_export_manager=manager,
        _history_export_job_context=lambda export_id: ("controlled", "unused"),
        send_response=lambda code: headers.append(code),
        send_header=lambda *args: headers.append(args),
        end_headers=lambda: None,
        _send=lambda *args: (_ for _ in ()).throw(AssertionError(args)),
        wfile=SimpleNamespace(write=write, flush=lambda: flushed.append(True)),
        close_connection=False,
    )
    Handler._history_export_get(handler, f"/api/history/export/{EXPORT_ID}/download")
    return handler, released, flushed, body.getvalue(), headers


def test_short_body_closes_connection_and_releases_download():
    stream = Stream(b"abc")
    handler, released, flushed, body, headers = download(stream, 10)
    assert handler.close_connection is True
    assert released == [EXPORT_ID]
    assert stream.closed
    assert flushed == []
    assert body == b"abc"
    assert headers.count(200) == 1


def test_file_close_failure_still_releases_download():
    stream = Stream(b"abc", close_error=True)
    handler, released, flushed, body, _ = download(stream, 3)
    assert handler.close_connection is True
    assert released == [EXPORT_ID]
    assert stream.closed and flushed == [True] and body == b"abc"


def test_disconnected_client_and_close_failure_release_once():
    stream = Stream(b"abc", close_error=True)
    handler, released, flushed, body, _ = download(stream, 3, disconnect=True)
    assert handler.close_connection is True
    assert released == [EXPORT_ID]
    assert stream.closed and flushed == [] and body == b""
