from unittest.mock import Mock

import pytest

import feapder.setting as setting
from feapder.core import collector as collector_module
from feapder.core.collector import Collector
from feapder.network.request import Request


@pytest.fixture
def collector(monkeypatch):
    monkeypatch.setattr(setting, "COLLECTOR_TASK_COUNT", 4)
    monkeypatch.setattr(setting, "SPIDER_THREAD_COUNT", 1)
    monkeypatch.setattr(collector_module, "RedisDB", Mock)
    monkeypatch.setattr(collector_module, "time", Mock())
    return Collector("spider")


def input_data(collector):
    collector._Collector__input_data()


def test_init_uses_redis_key_for_request_table(collector):
    assert collector._tab_requests == "spider:z_requests"
    assert collector._todo_requests.maxsize == 4
    assert collector.is_collector_task() is False


def test_input_data_puts_requests_into_queue(collector):
    raw = str(Request("https://example.com/a").to_dict)
    collector._db.zrangebyscore_set_score.return_value = [raw]

    input_data(collector)

    assert collector.is_collector_task() is True
    request = collector.get_request()
    assert request["request_redis"] == raw
    assert request["request_obj"].url == "https://example.com/a"
    kwargs = collector._db.zrangebyscore_set_score.call_args.kwargs
    assert kwargs["priority_min"] == "-inf"
    assert kwargs["score"] == kwargs["priority_max"] + setting.REQUEST_LOST_TIMEOUT
    assert kwargs["count"] == 4


def test_input_data_skips_unparsable_request(collector):
    raw = str(Request("https://example.com/a").to_dict)
    collector._db.zrangebyscore_set_score.return_value = ["not a dict", raw]

    input_data(collector)

    assert collector._todo_requests.qsize() == 1


def test_input_data_sleeps_when_no_request(collector):
    collector._db.zrangebyscore_set_score.return_value = []

    input_data(collector)

    assert collector.is_collector_task() is False
    collector_module.time.sleep.assert_called_once_with(0.1)


def test_input_data_waits_when_queue_has_enough_requests(collector):
    for _ in range(2):
        collector._todo_requests.put({})

    input_data(collector)

    collector._db.zrangebyscore_set_score.assert_not_called()


def test_get_request_returns_none_when_empty(collector, monkeypatch):
    monkeypatch.setattr(
        collector._todo_requests, "get", Mock(side_effect=collector_module.Empty)
    )

    assert collector.get_request() is None


@pytest.mark.parametrize(
    ("queued", "redis_count", "expected"),
    [(2, 5, 2), (0, 5, 5), (0, 0, 0)],
)
def test_get_requests_count_prefers_local_queue(
    collector, queued, redis_count, expected
):
    for _ in range(queued):
        collector._todo_requests.put({})
    collector._db.zget_count.return_value = redis_count

    assert collector.get_requests_count() == expected


def test_run_stops_and_resets_collector_flag(collector):
    def input_once():
        collector._is_collector_task = True
        collector.stop()

    collector._Collector__input_data = input_once

    collector.run()

    assert collector.is_collector_task() is False


def test_run_logs_exception_and_continues(collector, monkeypatch):
    log = Mock()
    monkeypatch.setattr(collector_module, "log", log)
    calls = []

    def input_data_once():
        calls.append(1)
        if len(calls) == 1:
            raise RuntimeError("boom")
        collector.stop()

    collector._Collector__input_data = input_data_once

    collector.run()

    assert len(calls) == 2
    log.exception.assert_called_once()
