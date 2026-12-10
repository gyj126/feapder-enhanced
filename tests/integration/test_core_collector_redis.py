import time
from unittest.mock import Mock

import pytest

import feapder.setting as setting
from feapder.core import collector as collector_module
from feapder.core.collector import Collector
from feapder.network.request import Request

pytestmark = pytest.mark.integration


@pytest.fixture
def collector(redis_db, monkeypatch):
    monkeypatch.setattr(setting, "COLLECTOR_TASK_COUNT", 10)
    monkeypatch.setattr(setting, "SPIDER_THREAD_COUNT", 1)
    monkeypatch.setattr(setting, "REQUEST_LOST_TIMEOUT", 600)
    monkeypatch.setattr(collector_module, "time", Mock())
    return Collector("core_collector")


def test_collector_pulls_due_requests_and_marks_them_lost(collector, redis_db):
    table = "core_collector:z_requests"
    due = str(Request("https://example.com/due").to_dict)
    future = str(Request("https://example.com/future").to_dict)
    redis_db.zadd(table, [due, future], [300, int(time.time()) + 3600])

    collector._Collector__input_data()

    assert collector.is_collector_task() is True
    request = collector.get_request()
    assert request["request_redis"] == due
    assert request["request_obj"].url == "https://example.com/due"
    assert collector._todo_requests.qsize() == 0
    # 取出的任务分数被改为 当前时间 + REQUEST_LOST_TIMEOUT，超时未完成会被重新下发
    lost_score = redis_db._redis.zscore(table, due)
    assert lost_score >= time.time() + 600 - 5
    assert redis_db._redis.zscore(table, future) > time.time()


def test_get_requests_count_falls_back_to_redis(collector, redis_db):
    redis_db.zadd(
        "core_collector:z_requests",
        [str(Request(f"https://example.com/{i}").to_dict) for i in range(3)],
        [int(time.time()) + 3600] * 3,
    )

    assert collector.get_requests_count() == 3


def test_empty_redis_does_not_collect(collector):
    collector._Collector__input_data()

    assert collector.is_collector_task() is False
    assert collector.get_requests_count() == 0
