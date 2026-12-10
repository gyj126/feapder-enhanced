import pytest

from feapder.network.proxy_pool import proxy_pool as proxy_module
from feapder.network.proxy_pool.proxy_pool import ProxyPool


def test_get_proxy_failure_chains_original_error(monkeypatch):
    pool = ProxyPool("http://localhost/api")
    error = ValueError("no proxy")

    def fail():
        raise error

    monkeypatch.setattr(pool, "pull_proxies", fail)
    monkeypatch.setattr(proxy_module.tools, "send_msg", lambda msg, level: None)

    with pytest.raises(Exception, match="获取代理失败") as exc_info:
        pool.get_proxy()

    assert exc_info.value.__cause__ is error
