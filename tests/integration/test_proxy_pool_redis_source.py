import pytest

from feapder.network import proxy_pool_old as old

pytestmark = pytest.mark.integration

REDIS_URL = "redis://127.0.0.1:16379/0"


def test_get_proxy_from_redis_reads_zset(redis_db):
    redis_db.zadd("test:proxies", ["1.1.1.1:80", "2.2.2.2:81"], [1, 2])

    assert old.get_proxy_from_redis(REDIS_URL, redis_proxies_key="test:proxies") == [
        {"https": "http://1.1.1.1:80", "http": "http://1.1.1.1:80"},
        {"https": "http://2.2.2.2:81", "http": "http://2.2.2.2:81"},
    ]


def test_proxy_pool_loads_from_redis(redis_db):
    redis_db.zadd("test:proxies", ["1.1.1.1:80"], [1])
    pool = old.ProxyPool(
        proxy_source_url=REDIS_URL,
        redis_proxies_key="test:proxies",
        check_valid=False,
    )

    assert pool.get() == {"https": "http://1.1.1.1:80", "http": "http://1.1.1.1:80"}
    assert pool.queue_size == 1
