import io
from types import SimpleNamespace

import pytest
import requests

from feapder.network.downloader import _requests
from feapder.network.downloader._requests import (
    RequestsDownloader,
    RequestsSessionDownloader,
)
from feapder.network.downloader.base import Downloader, RenderDownloader
from feapder.network.response import Response


def _make_raw_response(url="http://localhost/page"):
    raw = requests.Response()
    raw.status_code = 200
    raw.url = url
    raw._content = b"<html><title>ok</title></html>"
    raw.encoding = "utf-8"
    raw.raw = io.BytesIO()
    return raw


def _make_request(**requests_kwargs):
    return SimpleNamespace(
        method="POST", url="http://localhost/page", requests_kwargs=requests_kwargs
    )


def test_requests_downloader_passes_kwargs_and_wraps_response(monkeypatch):
    calls = []
    raw = _make_raw_response()

    def fake_request(method, url, **kwargs):
        calls.append((method, url, kwargs))
        return raw

    monkeypatch.setattr(_requests.requests, "request", fake_request)

    response = RequestsDownloader().download(_make_request(timeout=3, data={"a": 1}))

    assert calls == [
        ("POST", "http://localhost/page", {"timeout": 3, "data": {"a": 1}})
    ]
    assert isinstance(response, Response)
    assert response.status_code == 200
    assert response.text == "<html><title>ok</title></html>"


def test_requests_downloader_close_returns_none():
    assert RequestsDownloader().close(Response(_make_raw_response())) is None


def test_session_downloader_creates_and_reuses_class_session(monkeypatch):
    monkeypatch.setattr(RequestsSessionDownloader, "session", None)

    first = RequestsSessionDownloader()._session
    second = RequestsSessionDownloader()._session

    assert isinstance(first, requests.Session)
    assert first is second
    assert RequestsSessionDownloader.session is first
    adapter = first.adapters["http"]
    assert adapter._pool_connections == 1000
    assert adapter._pool_maxsize == 1000


def test_session_downloader_download_uses_session(monkeypatch):
    calls = []
    raw = _make_raw_response()

    class FakeSession:
        def request(self, method, url, **kwargs):
            calls.append((method, url, kwargs))
            return raw

    monkeypatch.setattr(RequestsSessionDownloader, "session", FakeSession())

    response = RequestsSessionDownloader().download(_make_request(timeout=5))

    assert calls == [("POST", "http://localhost/page", {"timeout": 5})]
    assert isinstance(response, Response)
    assert response.url == "http://localhost/page"


def test_base_downloader_download_not_implemented():
    with pytest.raises(NotImplementedError):
        Downloader().download(_make_request())


def test_render_downloader_default_hooks_return_none():
    class DummyRender(RenderDownloader):
        def download(self, request):
            return None

    downloader = DummyRender()

    assert downloader.put_back(object()) is None
    assert downloader.close(object()) is None
    assert downloader.close_all() is None


def test_render_downloader_download_not_implemented():
    with pytest.raises(NotImplementedError):
        RenderDownloader().download(_make_request())
