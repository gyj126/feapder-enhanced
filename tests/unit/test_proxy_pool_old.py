import json
import os
import queue
import time
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from feapder.network import proxy_pool_old as old
from feapder.network.proxy_pool_old import ProxyItem, ProxyPool, ProxyPoolBase

PROXIES_A = {"http": "http://1.1.1.1:80", "https": "http://1.1.1.1:80"}
PROXIES_B = {"http": "http://2.2.2.2:81", "https": "http://2.2.2.2:81"}


@pytest.fixture
def proxy_dir(monkeypatch, tmp_path):
    monkeypatch.setattr(old, "proxy_path", str(tmp_path))
    return tmp_path


@pytest.fixture
def silent_logger():
    records = []
    return SimpleNamespace(
        debug=lambda *args: records.append(args),
        warning=lambda *args: records.append(args),
        exception=lambda *args: records.append(args),
        records=records,
    )


def test_get_proxies_by_host_and_id():
    assert old.get_proxies_by_host("1.1.1.1", 80) == PROXIES_A
    assert old.get_proxies_by_id("1.1.1.1:80") == PROXIES_A


def test_get_proxy_from_file_parses_formats(proxy_dir):
    (proxy_dir / "p.txt").write_text(
        "1.1.1.1:80\n\nu:p@2.2.2.2:81\n3.3.3.3:82:https\nbad\n:83\n"
    )

    assert old.get_proxy_from_file("p.txt") == [
        PROXIES_A,
        {"https": "http://u:p@2.2.2.2:81", "http": "http://u:p@2.2.2.2:81"},
        {"https": "https://3.3.3.3:82"},
    ]


def test_get_proxy_from_http_caches_file(monkeypatch, proxy_dir):
    urls = []

    def fake_get(url, timeout):
        urls.append((url, timeout))
        return SimpleNamespace(text="1.1.1.1:80\n")

    monkeypatch.setattr(old.requests, "get", fake_get)
    url = "http://localhost/proxy.txt"

    assert old.get_proxy_from_http(url) == [PROXIES_A]
    assert old.get_proxy_from_http(url) == [PROXIES_A]
    assert urls == [(url, 20)]
    assert old.get_proxy_from_http(url, local_proxy_file_cache_timeout=0) == [PROXIES_A]
    assert len(urls) == 2

    filename = proxy_dir / (old.tools.get_md5(url) + ".txt")
    old_ts = time.time() - 120
    os.utime(filename, (old_ts, old_ts))
    old.get_proxy_from_http(url)
    assert len(urls) == 3


def test_get_proxy_from_redis(monkeypatch):
    calls = []

    class FakeRedis:
        def zrange(self, key, start, end):
            calls.append((key, start, end))
            return [b"1.1.1.1:80"]

    monkeypatch.setattr(old.redis.Redis, "from_url", lambda url: FakeRedis())

    assert old.get_proxy_from_redis(
        "redis://localhost:6379/0", redis_proxies_key="proxies"
    ) == [{"https": "http://1.1.1.1:80", "http": "http://1.1.1.1:80"}]
    assert calls == [("proxies", 0, -1)]
    with pytest.raises(AssertionError, match="redis_proxies_key"):
        old.get_proxy_from_redis("redis://localhost:6379/0")


def test_get_proxy_from_url_requires_source():
    with pytest.raises(ValueError, match="no specify proxy_source_url"):
        old.get_proxy_from_url()
    with pytest.raises(ValueError, match="no specify proxy_source_url"):
        old.get_proxy_from_url(proxy_source_url="")


def test_get_proxy_from_url_dispatches(monkeypatch):
    calls = []
    monkeypatch.setattr(
        old,
        "get_proxy_from_http",
        lambda url, **kwargs: calls.append(("http", url, kwargs)) or [PROXIES_A],
    )
    monkeypatch.setattr(
        old,
        "get_proxy_from_redis",
        lambda url, **kwargs: calls.append(("redis", url, kwargs)) or [PROXIES_B],
    )
    monkeypatch.setattr(old.random, "shuffle", lambda items: items.reverse())

    result = old.get_proxy_from_url(
        proxy_source_url=["http://localhost/p", "redis://localhost/0", "ftp://x"],
        redis_proxies_key="k",
    )

    assert result == [PROXIES_B, PROXIES_A]
    assert calls == [
        ("http", "http://localhost/p", {"redis_proxies_key": "k"}),
        ("redis", "redis://localhost/0", {"redis_proxies_key": "k"}),
    ]


class FakeSocket:
    def __init__(self, *args, fail=False):
        self.fail = fail
        self.timeout = None
        self.address = None
        self.closed = False

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def settimeout(self, timeout):
        self.timeout = timeout

    def connect(self, address):
        self.address = address
        if self.fail:
            raise OSError("refused")

    def close(self):
        self.closed = True


@pytest.mark.parametrize(("fail", "expected"), [(False, 1), (True, 0)])
def test_check_proxy_socket(monkeypatch, silent_logger, fail, expected):
    sockets = []

    def fake_socket(*args):
        sockets.append(FakeSocket(*args, fail=fail))
        return sockets[-1]

    monkeypatch.setattr(old.socket, "socket", fake_socket)

    ok = old.check_proxy("1.1.1.1", "80", timeout=3, logger=silent_logger)

    assert ok == expected
    sock = sockets[0]
    assert (sock.timeout, sock.address, sock.closed) == (3, ("1.1.1.1", 80), True)
    assert len(silent_logger.records) == (1 if fail else 0)


@pytest.mark.parametrize(("fail", "expected"), [(False, 1), (True, 0)])
def test_check_proxy_requests(monkeypatch, silent_logger, fail, expected):
    calls = []
    closed = []

    def fake_get(url, proxies, timeout, stream):
        calls.append((url, proxies, timeout, stream))
        if fail:
            raise OSError("refused")
        return SimpleNamespace(close=lambda: closed.append(True))

    monkeypatch.setattr(old.requests, "get", fake_get)

    ok = old.check_proxy("1.1.1.1", "80", type=1, timeout=2, logger=silent_logger)

    assert ok == expected
    assert calls == [("http://www.baidu.com", PROXIES_A, 2, True)]
    assert closed == ([] if fail else [True])


@pytest.mark.parametrize(
    ("proxies", "expected"),
    [
        (None, {}),
        ({}, {}),
        (
            PROXIES_A,
            {
                "protocol": ["http", "https"],
                "ip": "1.1.1.1",
                "port": "80",
                "user": "",
                "password": "",
                "ip_port": "1.1.1.1:80",
            },
        ),
        (
            json.dumps({"https": "u:p@2.2.2.2"}),
            {
                "protocol": ["https"],
                "ip": "2.2.2.2",
                "port": "80",
                "user": "u",
                "password": "p",
                "ip_port": "2.2.2.2:80",
            },
        ),
    ],
)
def test_proxy_item_parse_proxies(proxies, expected):
    assert ProxyItem.parse_proxies(proxies) == expected


def test_proxy_item_ids_and_get_proxies():
    item = ProxyItem(PROXIES_A)
    auth_item = ProxyItem({"http": "http://u:p@2.2.2.2:81"})

    assert item.proxy_id == "1.1.1.1:80"
    assert item.proxy_ip_port == "1.1.1.1:80"
    assert auth_item.proxy_id == "u:p@2.2.2.2:81"
    assert auth_item.proxy_ip_port == "2.2.2.2:81"
    assert item.get_proxies() == PROXIES_A
    assert item.use_num == 1
    assert not item.is_delay()
    item.flag = 1
    assert item.is_delay()


def _item(silent_logger, **kwargs):
    item = ProxyItem(PROXIES_A, **kwargs)
    item.logger = silent_logger
    return item


def test_proxy_item_is_valid_rejections(silent_logger):
    item = _item(silent_logger, max_proxy_use_num=1)
    item.use_num = 2
    assert item.is_valid() == 0

    item = _item(silent_logger)
    item.flag = -1
    assert item.is_valid() == 0


def test_proxy_item_is_valid_delay_and_interval(silent_logger):
    item = _item(silent_logger, delay=30)
    item.flag = 1
    item.flag_ts = time.time()
    assert item.is_valid() == 2

    item.flag_ts = time.time() - 60
    item.update_ts = time.time()
    assert item.is_valid() == 1
    assert item.flag == 0

    item = _item(silent_logger, use_interval=60)
    item.use_ts = time.time()
    assert item.is_valid() == 2


def test_proxy_item_is_valid_checks(monkeypatch, silent_logger):
    calls = []
    monkeypatch.setattr(
        old,
        "check_proxy",
        lambda **kwargs: calls.append(kwargs) or 0,
    )
    item = _item(silent_logger, valid_timeout=7)

    assert item.is_valid(type=1) == 0
    assert calls == [
        {"proxies": PROXIES_A, "type": 1, "timeout": 7, "logger": silent_logger}
    ]
    assert item.update_ts > 0
    assert item.is_valid() == 1
    assert len(calls) == 1

    item = _item(silent_logger, valid_timeout=0)
    assert item.is_valid(force=1) == 1
    assert len(calls) == 1


def test_proxy_pool_base():
    with pytest.raises(NotImplementedError):
        ProxyPoolBase(1, a=2).get()


@pytest.fixture
def make_pool(monkeypatch, silent_logger):
    source = {"proxies": [PROXIES_A, PROXIES_B], "calls": 0}

    def fake_from_url(**kwargs):
        source["calls"] += 1
        return list(source["proxies"])

    monkeypatch.setattr(old, "get_proxy_from_url", fake_from_url)
    monkeypatch.setattr(old.random, "random", lambda: 0.9)

    def factory(**kwargs):
        kwargs.setdefault("proxy_source_url", "http://localhost/p")
        kwargs.setdefault("logger", silent_logger)
        return ProxyPool(**kwargs)

    factory.source = source
    return factory


def test_proxy_pool_init(monkeypatch, silent_logger):
    monkeypatch.setattr(old.setting, "PROXY_EXTRACT_API", None)
    pool = ProxyPool(logger=silent_logger)

    assert pool.proxy_source_url == []
    assert pool.max_queue_size == -1
    assert pool.queue_size == 0
    assert silent_logger.records == [("need set proxy_source_url or proxy_instance",)]

    pool = ProxyPool(proxy_source_url="http://localhost/p", logger=silent_logger)
    assert pool.proxy_source_url == ["http://localhost/p"]
    assert pool.kwargs["proxy_source_url"] == ["http://localhost/p"]


def test_proxy_pool_get_resets_and_returns(make_pool):
    pool = make_pool(check_valid=False)

    first = pool.get()
    second = pool.get_proxy()

    assert {json.dumps(first), json.dumps(second)} == {
        json.dumps(PROXIES_A),
        json.dumps(PROXIES_B),
    }
    assert pool.queue_size == 2
    assert make_pool.source["calls"] == 1
    assert set(pool.proxy_dict) == {"1.1.1.1:80", "2.2.2.2:81"}


def test_proxy_pool_get_drops_invalid(make_pool, monkeypatch):
    monkeypatch.setattr(ProxyItem, "is_valid", lambda self, **kwargs: 0)
    pool = make_pool(reset_interval=1000)

    assert pool.get() is None
    assert pool.proxy_dict == {}
    assert set(pool.invalid_proxy_dict) == {"1.1.1.1:80", "2.2.2.2:81"}
    assert pool.no_valid_proxy_times == 1


def test_proxy_pool_get_valid_records_update_ts(make_pool, monkeypatch):
    monkeypatch.setattr(ProxyItem, "is_valid", lambda self, **kwargs: 1)
    pool = make_pool(use_interval=10)

    proxies = pool.get()

    item = pool.get_proxy_item(proxies=proxies)
    assert item.use_num == 1
    assert item.use_ts > 0
    assert item.proxy_id in pool.proxy_item_update_ts_dict


def test_proxy_pool_get_keeps_proxy_not_ready_for_use(make_pool, monkeypatch):
    monkeypatch.setattr(ProxyItem, "is_valid", lambda self, **kwargs: 2)
    pool = make_pool(reset_interval=1000)

    assert pool.get() is None
    assert set(pool.proxy_dict) == {"1.1.1.1:80", "2.2.2.2:81"}
    assert set(pool.proxy_item_update_ts_dict) == {"1.1.1.1:80", "2.2.2.2:81"}
    assert pool.invalid_proxy_dict == {}
    assert pool.no_valid_proxy_times == 1


def test_proxy_pool_get_logs_reset_failure(make_pool, silent_logger, monkeypatch):
    pool = make_pool(check_valid=False)
    error = RuntimeError("reset failed")
    monkeypatch.setattr(pool, "reset_proxy_pool", Mock(side_effect=error))

    assert pool.get() is None
    assert (error,) in silent_logger.records


def test_proxy_pool_append_proxies_skips_duplicates_and_invalid(make_pool):
    pool = make_pool()
    pool.proxy_queue = queue.Queue()
    pool.invalid_proxy_dict["2.2.2.2:81"] = 1
    pool.proxy_item_update_ts_dict["1.1.1.1:80"] = 123

    assert pool.append_proxies(PROXIES_A) == 1
    assert pool.append_proxies([PROXIES_A, PROXIES_B, None]) == 0
    assert pool.proxy_dict["1.1.1.1:80"].update_ts == 123
    assert pool.queue_size == 1


def test_proxy_pool_reset_limits_size(make_pool, monkeypatch):
    monkeypatch.setattr(old.random, "sample", lambda items, n: items[:n])
    pool = make_pool(size=1)

    pool.reset_proxy_pool()

    assert pool.real_max_proxy_count == 2
    assert list(pool.proxy_dict) == ["1.1.1.1:80"]


def test_proxy_pool_reset_too_fast_is_skipped(make_pool):
    pool = make_pool(reset_interval=1000)
    pool.reset_proxy_pool()

    pool.reset_proxy_pool(force=True)

    assert make_pool.source["calls"] == 1
    assert pool.reset_fast_count == 1


def test_proxy_pool_tag_and_lookup(make_pool):
    pool = make_pool()
    pool.reset_proxy_pool()

    assert pool.tag_proxy([], 1) is False
    assert pool.tag_proxy(PROXIES_A, 5) is False
    assert pool.tag_proxy([PROXIES_A, None, {"http": "http://9.9.9.9:9"}], 1, delay=5)
    item = pool.get_proxy_item("1.1.1.1:80")
    assert (item.flag, item.delay) == (1, 5)
    assert item.flag_ts > 0
    assert pool.get_proxy_item(proxies=PROXIES_B).proxy_id == "2.2.2.2:81"
    assert pool.get_proxy_item() is None


def test_proxy_pool_clear_copy_all(make_pool):
    pool = make_pool()
    pool.reset_proxy_pool()
    pool.invalid_proxy_dict = {
        "old": old.datetime.datetime.now() - old.datetime.timedelta(minutes=20),
        "new": old.datetime.datetime.now(),
    }
    pool.proxy_item_update_ts_dict = {"old": 0, "new": time.time()}

    pool.clear()

    assert pool.proxy_queue is None
    assert pool.proxy_dict == {}
    assert list(pool.invalid_proxy_dict) == ["new"]
    assert list(pool.proxy_item_update_ts_dict) == ["new"]
    assert pool.all() == [PROXIES_A, PROXIES_B]
    copied = pool.copy()
    assert isinstance(copied, ProxyPool)
    assert copied.kwargs == pool.kwargs
    pool.warn()
    assert pool.warn_flag
