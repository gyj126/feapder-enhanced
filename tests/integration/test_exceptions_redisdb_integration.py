import pytest
import redis
from redis.exceptions import AuthenticationError

from feapder.db import redisdb

pytestmark = pytest.mark.integration


class SleepCalledError(Exception):
    pass


@pytest.fixture
def no_retry(monkeypatch):
    """原实现遇到认证错误会无限重试，第一次 sleep 时中断，避免测试卡住。"""

    def sleep(_):
        raise SleepCalledError

    monkeypatch.setattr(redisdb.time, "sleep", sleep)


def test_wrong_credentials_raise_instead_of_retrying(redis_db, no_retry):
    # 测试服务的 default 用户为 nopass，接受任意密码，需用不存在的用户名触发 WRONGPASS
    credentials = {"username": "nobody", "password": "xxx"}
    kwargs = redis_db._kwargs
    redis_db._kwargs = {**kwargs, "username": "nobody"}
    redis_db._user_pass = "xxx"
    redis_db._RedisDB__redis = redis.Redis(host="127.0.0.1", port=16379, **credentials)

    try:
        with pytest.raises(AuthenticationError):
            redis_db._redis  # noqa: B018
    finally:
        redis_db._kwargs = kwargs
        redis_db._user_pass = None
        redis_db.get_connect()


def test_dropped_connection_reconnects(redis_db, no_retry):
    redis_db._RedisDB__redis.set("feapder:test:key", "1")
    redis_db._RedisDB__redis = redis.Redis(host="127.0.0.1", port=1)

    assert redis_db._redis.get("feapder:test:key") == "1"
