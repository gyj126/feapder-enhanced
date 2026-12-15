from unittest.mock import Mock

import pytest

import feapder.buffer.request_buffer as request_buffer_module
import feapder.setting as setting
from feapder.buffer.request_buffer import AirSpiderRequestBuffer, RequestBuffer
from feapder.db.memorydb import MemoryDB
from feapder.dedup import Dedup
from feapder.network.request import Request


@pytest.fixture(autouse=True)
def reset_dedup(monkeypatch):
    monkeypatch.setattr(setting, "REQUEST_FILTER_ENABLE", False)
    monkeypatch.setattr(AirSpiderRequestBuffer, "dedup", None)
    monkeypatch.setattr(RequestBuffer, "dedup", None)


@pytest.fixture
def lite_dedup(monkeypatch):
    monkeypatch.setattr(setting, "REQUEST_FILTER_ENABLE", True)
    monkeypatch.setattr(
        setting, "REQUEST_FILTER_SETTING", {"filter_type": Dedup.LiteFilter}
    )


def test_air_spider_buffer_defaults_to_memory_db():
    buffer = AirSpiderRequestBuffer()

    assert isinstance(buffer._db, MemoryDB)
    assert AirSpiderRequestBuffer.dedup is None


def test_air_spider_buffer_puts_requests():
    db = Mock()
    buffer = AirSpiderRequestBuffer(db=db)
    request = Request("http://localhost/a")

    buffer.put_request(request)
    buffer.put_request(request, ignore_max_size=False)

    assert db.add.call_args_list[0].kwargs == {"ignore_max_size": True}
    assert db.add.call_args_list[1].kwargs == {"ignore_max_size": False}


def test_air_spider_buffer_dedup(lite_dedup):
    db = Mock()
    buffer = AirSpiderRequestBuffer(db=db, dedup_name="spider")

    assert buffer.is_exist_request(Request("http://localhost/a")) is False
    assert buffer.is_exist_request(Request("http://localhost/a")) is True
    assert (
        buffer.is_exist_request(Request("http://localhost/a", filter_repeat=False))
        is False
    )

    buffer.put_request(Request("http://localhost/b"))
    buffer.put_request(Request("http://localhost/b"))
    assert db.add.call_count == 1


def test_dedup_name_setting_takes_precedence(monkeypatch):
    monkeypatch.setattr(setting, "REQUEST_FILTER_ENABLE", True)
    monkeypatch.setattr(
        setting,
        "REQUEST_FILTER_SETTING",
        {"filter_type": Dedup.LiteFilter, "name": "custom"},
    )
    fake_dedup = Mock(BloomFilter=Dedup.BloomFilter)
    monkeypatch.setattr(request_buffer_module, "Dedup", fake_dedup)

    AirSpiderRequestBuffer(db=Mock(), dedup_name="spider")

    fake_dedup.assert_called_once_with(
        to_md5=False, filter_type=Dedup.LiteFilter, name="custom"
    )


@pytest.fixture
def redis_db(monkeypatch):
    db = Mock(zexists=Mock(return_value=[]))
    monkeypatch.setattr(request_buffer_module, "RedisDB", lambda: db)
    return db


def test_request_buffer_flush_zadds_with_priorities(redis_db):
    buffer = RequestBuffer("spider:key")
    first = Request("http://localhost/a", priority=1)
    second = Request("http://localhost/b", priority=5)

    buffer.put_request(first)
    buffer.put_request(second)
    assert buffer.get_requests_count() == 2
    buffer.flush()

    redis_db.zadd.assert_called_once_with(
        "spider:key:z_requests", [str(first.to_dict), str(second.to_dict)], [1, 5]
    )
    assert buffer.get_requests_count() == 0
    assert buffer.is_adding_to_db() is False


def test_request_buffer_runs_callbacks_and_deletes_done(redis_db):
    buffer = RequestBuffer("spider:key")
    callback = Mock()

    buffer.put_request(callback)
    buffer.put_del_request("done")
    buffer.flush()

    callback.assert_called_once_with()
    redis_db.zadd.assert_not_called()
    redis_db.zrem.assert_called_once_with("spider:key:z_requests", ["done"])


def test_request_buffer_keeps_just_added_request(redis_db):
    buffer = RequestBuffer("spider:key")
    request = Request("http://localhost/a")

    buffer.put_request(request)
    buffer.put_del_request(str(request.to_dict))
    buffer.flush()

    redis_db.zrem.assert_not_called()


def test_request_buffer_flushes_when_over_max(monkeypatch, redis_db):
    monkeypatch.setattr(request_buffer_module, "MAX_URL_COUNT", 2)
    buffer = RequestBuffer("spider:key")

    for i in range(3):
        buffer.put_request(Request(f"http://localhost/{i}"))

    assert buffer.get_requests_count() == 0
    assert redis_db.zadd.call_count == 1


def test_request_buffer_dedup(lite_dedup, redis_db):
    buffer = RequestBuffer("spider:key")

    buffer.put_request(Request("http://localhost/a"))
    buffer.put_request(Request("http://localhost/a"))
    buffer.flush()

    assert len(redis_db.zadd.call_args.args[1]) == 1


def test_put_failed_request(redis_db):
    buffer = RequestBuffer("spider:key")
    request = Request("http://localhost/a", priority=3)

    buffer.put_failed_request(request)
    buffer.put_failed_request(request, table="other")

    assert redis_db.zadd.call_args_list[0].args == (
        "spider:key:z_failed_requests",
        request.to_dict,
        3,
    )
    assert redis_db.zadd.call_args_list[1].args[0] == "other"


def test_put_failed_request_logs_errors(monkeypatch, redis_db):
    log = Mock()
    monkeypatch.setattr(request_buffer_module, "log", log)
    redis_db.zadd.side_effect = RuntimeError("boom")
    buffer = RequestBuffer("spider:key")

    with pytest.raises(RuntimeError, match="boom"):
        buffer.put_failed_request(Request("http://localhost/a"))
    buffer.put_request(Request("http://localhost/a"))
    buffer.flush()

    assert log.exception.call_count == 2


def test_callback_exception_is_logged(monkeypatch, redis_db):
    log = Mock()
    monkeypatch.setattr(request_buffer_module, "log", log)
    buffer = RequestBuffer("spider:key")
    after = Mock()

    buffer.put_request(Mock(side_effect=RuntimeError("boom")))
    buffer.put_request(after)
    buffer.flush()

    log.exception.assert_called_once()
    after.assert_called_once_with()
