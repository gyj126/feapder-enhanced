from types import SimpleNamespace

import pytest

from feapder.network.proxy_pool import BaseProxyPool, ProxyPool
from feapder.network.proxy_pool import base as proxy_base
from feapder.network.proxy_pool import proxy_pool as proxy_module


class FakeResp:
    def __init__(self, text):
        self.text = text
        self.closed = False

    def close(self):
        self.closed = True


@pytest.fixture
def counters(monkeypatch):
    calls = []
    monkeypatch.setattr(
        proxy_module.metrics,
        "emit_counter",
        lambda key, count, classify: calls.append((key, count, classify)),
    )
    return calls


@pytest.fixture
def fake_get(monkeypatch):
    state = SimpleNamespace(text="", urls=[], responses=[])

    def get(url):
        state.urls.append(url)
        resp = FakeResp(state.text)
        state.responses.append(resp)
        return resp

    monkeypatch.setattr(proxy_module.requests, "get", get)
    return state


def test_init_uses_setting_api_by_default(monkeypatch):
    monkeypatch.setattr(
        proxy_module.setting, "PROXY_EXTRACT_API", "http://localhost/api"
    )

    assert ProxyPool().proxy_api == "http://localhost/api"
    assert ProxyPool("http://localhost/other").proxy_api == "http://localhost/other"


def test_format_proxy():
    assert ProxyPool("x").format_proxy("1.1.1.1:80") == {
        "http": "http://1.1.1.1:80",
        "https": "http://1.1.1.1:80",
    }


def test_pull_proxies_splits_crlf(fake_get):
    fake_get.text = " 1.1.1.1:80\r\n2.2.2.2:81\n"

    assert ProxyPool("http://localhost/api").pull_proxies() == [
        "1.1.1.1:80",
        "2.2.2.2:81",
    ]
    assert fake_get.urls == ["http://localhost/api"]
    assert fake_get.responses[0].closed


@pytest.mark.parametrize("text", ['{"code": 1}', "  "])
def test_pull_proxies_retries_then_raises(monkeypatch, fake_get, text):
    monkeypatch.setattr("feapder.utils.tools.time.sleep", lambda _: None)
    fake_get.text = text

    with pytest.raises(Exception, match="获取代理失败"):
        ProxyPool("http://localhost/api").pull_proxies()

    assert len(fake_get.urls) == 3


def test_get_proxy_pulls_and_rotates(fake_get, counters):
    fake_get.text = "1.1.1.1:80\r\n2.2.2.2:81"
    pool = ProxyPool("http://localhost/api")

    first = pool.get_proxy()
    second = pool.get_proxy()
    third = pool.get_proxy()

    assert first == {"http": "http://1.1.1.1:80", "https": "http://1.1.1.1:80"}
    assert second == {"http": "http://2.2.2.2:81", "https": "http://2.2.2.2:81"}
    assert third == first
    assert len(fake_get.urls) == 1
    assert counters.count(("total", 1, "proxy")) == 2
    assert counters.count(("used_times", 1, "proxy")) == 3


def test_get_proxy_failure_sends_msg(monkeypatch, counters):
    msgs = []
    pool = ProxyPool("http://localhost/api")

    def fail():
        raise ValueError("no proxy")

    monkeypatch.setattr(pool, "pull_proxies", fail)
    monkeypatch.setattr(
        proxy_module.tools, "send_msg", lambda msg, level: msgs.append((msg, level))
    )

    with pytest.raises(Exception, match="获取代理失败"):
        pool.get_proxy()

    assert msgs == [("获取代理失败", "warning")]


def test_del_proxy(counters):
    pool = ProxyPool("http://localhost/api")
    pool.proxy_queue.put_nowait("1.1.1.1:80")
    pool.proxy_queue.put_nowait("2.2.2.2:81")

    pool.del_proxy("1.1.1.1:80")
    pool.del_proxy("9.9.9.9:99")

    assert list(pool.proxy_queue.queue) == ["2.2.2.2:81"]
    assert counters == [("invalid", 1, "proxy")]


def test_base_proxy_pool_defaults(monkeypatch):
    warnings = []
    monkeypatch.setattr(proxy_base, "log", SimpleNamespace(warning=warnings.append))
    pool = BaseProxyPool()

    with pytest.raises(NotImplementedError):
        pool.get_proxy()
    with pytest.raises(NotImplementedError):
        pool.del_proxy("1.1.1.1:80")
    assert pool.tag_proxy(flag=1) is None
    assert warnings == ["暂不支持标记代理"]
