from unittest.mock import Mock

import pytest
from redis.exceptions import (
    AuthenticationError,
    AuthorizationError,
    BusyLoadingError,
    ConnectionError,
    TimeoutError,
)

from feapder.db import redisdb
from feapder.db.redisdb import RedisDB


@pytest.fixture
def db(monkeypatch):
    monkeypatch.setattr(redisdb.time, "sleep", Mock())
    monkeypatch.setattr(redisdb, "log", Mock())
    db = RedisDB.__new__(RedisDB)
    db._RedisDB__redis = Mock()
    db._reconnect = Mock(return_value=True)
    return db


@pytest.mark.parametrize(
    "error", [ConnectionError("down"), TimeoutError("slow"), BusyLoadingError("load")]
)
def test_redis_reconnects_on_connection_errors(db, error):
    db._RedisDB__redis.ping.side_effect = error

    db._redis  # noqa: B018

    db._reconnect.assert_called_once_with()


def test_redis_reconnects_when_ping_is_false(db):
    db._RedisDB__redis.ping.return_value = False

    db._redis  # noqa: B018

    db._reconnect.assert_called_once_with()


@pytest.mark.parametrize(
    "error",
    [AuthenticationError("WRONGPASS"), AuthorizationError("NOPERM"), ValueError("x")],
)
def test_redis_raises_configuration_and_unexpected_errors(db, error):
    db._RedisDB__redis.ping.side_effect = error

    with pytest.raises(type(error)):
        db._redis  # noqa: B018

    db._reconnect.assert_not_called()


@pytest.fixture
def reconnect_db(monkeypatch):
    monkeypatch.setattr(redisdb.time, "sleep", Mock())
    monkeypatch.setattr(redisdb, "log", Mock())
    db = RedisDB.__new__(RedisDB)
    db.get_connect = Mock()
    return db


def test_reconnect_retries_connection_errors(reconnect_db):
    reconnect_db.get_connect.side_effect = [
        ConnectionError("down"),
        TimeoutError("slow"),
        True,
    ]

    assert reconnect_db._reconnect() is True
    assert reconnect_db.get_connect.call_count == 3
    assert redisdb.time.sleep.call_count == 2


@pytest.mark.parametrize(
    "error", [AuthenticationError("WRONGPASS"), AuthorizationError("NOPERM")]
)
def test_reconnect_raises_auth_errors_instead_of_retrying(reconnect_db, error):
    reconnect_db.get_connect.side_effect = [error, True]

    with pytest.raises(type(error)):
        reconnect_db._reconnect()

    assert reconnect_db.get_connect.call_count == 1
