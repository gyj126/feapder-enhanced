import time
from unittest.mock import Mock

import pytest

import feapder.setting as setting
from feapder.core import scheduler as scheduler_module
from feapder.core.base_parser import BaseParser
from feapder.core.parser_control import ParserControl
from feapder.core.scheduler import Scheduler
from feapder.network.item import Item
from feapder.network.request import Request


@pytest.fixture(autouse=True)
def no_delay(monkeypatch):
    monkeypatch.setattr(scheduler_module.tools, "delay_time", Mock())


def make_scheduler(**attrs):
    scheduler = Scheduler.__new__(Scheduler)
    scheduler._redis_key = "spider"
    scheduler._spider_name = "MySpider"
    scheduler._parsers = []
    scheduler._parser_controls = []
    scheduler._collector = Mock(
        is_collector_task=Mock(return_value=False),
        get_requests_count=Mock(return_value=0),
    )
    scheduler._item_buffer = Mock(
        get_items_count=Mock(return_value=0), is_adding_to_db=Mock(return_value=False)
    )
    scheduler._request_buffer = Mock(
        get_requests_count=Mock(return_value=0),
        is_adding_to_db=Mock(return_value=False),
    )
    scheduler._redisdb = Mock()
    scheduler._tab_spider_status = "spider:h_spider_status"
    scheduler._tab_requests = "spider:z_requests"
    scheduler._tab_failed_requests = "spider:z_failed_requests"
    scheduler._batch_interval = 0
    scheduler._keep_alive = False
    scheduler._stop_spider = False
    scheduler._begin_callback = Mock()
    scheduler._end_callback = Mock()
    scheduler._status_reporter = None
    scheduler.send_msg = Mock()
    for key, value in attrs.items():
        setattr(scheduler, key, value)
    return scheduler


class Parser(BaseParser):
    def __init__(self, results=None):
        self.results = results


def test_add_parser_instantiates_parser_with_kwargs():
    scheduler = make_scheduler()

    scheduler.add_parser(Parser, results=[1])

    (parser,) = scheduler._parsers
    assert isinstance(parser, Parser)
    assert parser.results == [1]


def test_add_parser_rejects_non_base_parser():
    scheduler = make_scheduler()

    with pytest.raises(ValueError, match="类型错误"):
        scheduler.add_parser(object)


class TestAllThreadIsDone:
    def test_true_when_everything_idle(self):
        scheduler = make_scheduler(
            _parser_controls=[Mock(is_not_task=Mock(return_value=True))]
        )

        assert scheduler.all_thread_is_done() is True

    @pytest.mark.parametrize(
        "busy",
        ["collector", "parser_control", "item_buffer", "request_buffer"],
    )
    def test_false_when_any_component_busy(self, busy):
        parser_control = Mock(is_not_task=Mock(return_value=busy != "parser_control"))
        scheduler = make_scheduler(_parser_controls=[parser_control])
        if busy == "collector":
            scheduler._collector.get_requests_count.return_value = 1
        elif busy == "item_buffer":
            scheduler._item_buffer.is_adding_to_db.return_value = True
        elif busy == "request_buffer":
            scheduler._request_buffer.get_requests_count.return_value = 1

        assert scheduler.all_thread_is_done() is False


class TestAddTask:
    def add_task(self, scheduler):
        scheduler._Scheduler__add_task()

    def test_skips_when_requests_left(self):
        parser = Mock()
        scheduler = make_scheduler(_parsers=[parser])
        scheduler._collector.get_requests_count.return_value = 3

        self.add_task(scheduler)

        parser.start_requests.assert_not_called()

    def test_dispatches_start_requests_results(self):
        request = Request("https://example.com")
        item = Item(title="t")

        def request_callback():
            return None

        def item_callback():
            return None

        parser = Parser()
        parser.start_requests = lambda: [request, request_callback, item, item_callback]
        scheduler = make_scheduler(_parsers=[parser])

        self.add_task(scheduler)

        assert request.parser_name == "Parser"
        put_requests = [
            c.args[0] for c in scheduler._request_buffer.put_request.call_args_list
        ]
        put_items = [c.args[0] for c in scheduler._item_buffer.put_item.call_args_list]
        assert put_requests == [request, request_callback]
        assert put_items == [item, item_callback]
        scheduler._request_buffer.flush.assert_called_once()
        scheduler._item_buffer.flush.assert_called_once()

    @pytest.mark.parametrize(
        ("results", "error", "match"),
        [
            (1, Exception, "start_requests返回值必须可迭代"),
            (["text"], TypeError, "start_requests yield result type error"),
        ],
    )
    def test_invalid_start_requests(self, results, error, match):
        parser = Parser()
        parser.start_requests = lambda: results
        scheduler = make_scheduler(_parsers=[parser])

        with pytest.raises(error, match=match):
            self.add_task(scheduler)


class TestCheckTaskStatus:
    @pytest.fixture(autouse=True)
    def settings(self, monkeypatch):
        monkeypatch.setattr(setting, "WARNING_FAILED_COUNT", 10)
        monkeypatch.setattr(setting, "WARNING_SUCCESS_RATE_MIN_COUNT", 100)
        monkeypatch.setattr(setting, "WARNING_CHECK_TASK_COUNT_INTERVAL", 60)
        monkeypatch.setattr(setting, "EXPORT_DATA_MAX_FAILED_TIMES", 10)

    def make(self, monkeypatch, total, failed_count=0, todo_count=0):
        monkeypatch.setattr(
            ParserControl, "get_task_status_count", Mock(return_value=(0, 0, total))
        )
        scheduler = make_scheduler(
            _last_check_task_status_time=0,
            _last_export_failed_times=0,
            _last_task_count=0,
            _last_check_task_count_time=0,
        )
        scheduler._item_buffer.export_falied_times = 0
        scheduler._redisdb.zget_count.side_effect = lambda table: (
            failed_count if table == scheduler._tab_failed_requests else todo_count
        )
        return scheduler

    def prefixes(self, scheduler):
        return [c.kwargs["message_prefix"] for c in scheduler.send_msg.call_args_list]

    def test_only_checks_once_per_minute(self, monkeypatch):
        scheduler = self.make(monkeypatch, total=0, failed_count=100)
        scheduler._last_check_task_status_time = time.time()

        scheduler.check_task_status()

        scheduler.send_msg.assert_not_called()

    def test_failed_request_count_warning(self, monkeypatch):
        scheduler = self.make(monkeypatch, total=0, failed_count=11)

        scheduler.check_task_status()

        assert self.prefixes(scheduler) == ["《MySpider》爬虫当前失败请求数报警"]

    def test_stalled_spider_alerts_when_task_count_unchanged(self, monkeypatch):
        scheduler = self.make(monkeypatch, total=5, todo_count=3)

        scheduler.check_task_status()
        assert scheduler._last_task_count == 5
        scheduler.send_msg.assert_not_called()

        scheduler._last_check_task_status_time = 0
        scheduler._last_check_task_count_time = 0
        scheduler.check_task_status()

        assert self.prefixes(scheduler) == ["《MySpider》爬虫停滞"]
        assert scheduler.send_msg.call_args.kwargs["level"] == "error"

    def test_no_stall_alert_when_queue_empty(self, monkeypatch):
        scheduler = self.make(monkeypatch, total=5, todo_count=0)
        scheduler._last_task_count = 5

        scheduler.check_task_status()

        scheduler.send_msg.assert_not_called()


@pytest.mark.parametrize(
    ("delete_keys", "expected_patterns"),
    [
        (True, ["spider*"]),
        (1, ["spider*"]),
        ("*z_requests", ["spider*z_requests"]),
        (["spider:a", ":b"], ["spider:a", "spider:b"]),
    ],
)
def test_delete_tables_patterns(delete_keys, expected_patterns):
    scheduler = make_scheduler()
    scheduler._redisdb.getkeys.side_effect = lambda pattern: [pattern + ":key"]

    scheduler.delete_tables(delete_keys)

    assert [c.args[0] for c in scheduler._redisdb.getkeys.call_args_list] == (
        expected_patterns
    )
    assert [c.args[0] for c in scheduler._redisdb.clear.call_args_list] == [
        pattern + ":key" for pattern in expected_patterns
    ]


@pytest.mark.parametrize(
    ("batch_interval", "end_time_offset", "expected"),
    [
        (0, None, True),
        (1, None, True),
        (1, 3600, False),
        (1, 86400 * 2, True),
    ],
)
def test_is_reach_next_spider_time(batch_interval, end_time_offset, expected):
    scheduler = make_scheduler(_batch_interval=batch_interval)
    scheduler._redisdb.hget.return_value = (
        None if end_time_offset is None else int(time.time()) - end_time_offset
    )

    assert scheduler.is_reach_next_spider_time() is expected


@pytest.mark.parametrize(("batch_interval", "recorded"), [(0, False), (1, True)])
def test_record_end_time(batch_interval, recorded):
    scheduler = make_scheduler(_batch_interval=batch_interval)

    scheduler.record_end_time()

    assert scheduler._redisdb.hset.called is recorded


def test_spider_begin_records_start_time_once():
    parser = Mock()
    scheduler = make_scheduler(_parsers=[parser])
    scheduler._redisdb.hexists.return_value = False

    scheduler.spider_begin()

    scheduler._begin_callback.assert_called_once()
    parser.start_callback.assert_called_once()
    table, key, _ = scheduler._redisdb.hset.call_args.args
    assert (table, key) == ("spider:h_spider_status", "spider_start_time")
    scheduler.send_msg.assert_called_once_with("《MySpider》爬虫开始", level="info")


@pytest.mark.parametrize("keep_alive", [False, True])
def test_spider_end(monkeypatch, keep_alive):
    fake_metrics = Mock()
    monkeypatch.setattr(scheduler_module, "metrics", fake_metrics)
    monkeypatch.setattr(Request, "render_downloader", None)
    parser = Mock()
    reporter = Mock()
    scheduler = make_scheduler(
        _parsers=[parser], _keep_alive=keep_alive, _status_reporter=reporter
    )
    scheduler._redisdb.hget.return_value = str(int(time.time()) - 5)
    scheduler._redisdb.getkeys.return_value = []

    scheduler.spider_end()

    scheduler._end_callback.assert_called_once()
    parser.end_callback.assert_called_once()
    assert parser.close.called is not keep_alive
    assert fake_metrics.close.called is not keep_alive
    assert fake_metrics.flush.called is keep_alive
    assert reporter.join.called is not keep_alive
    assert "爬虫结束" in scheduler.send_msg.call_args.args[0]
    assert scheduler._redisdb.getkeys.called is not keep_alive


def test_join_returns_immediately_when_not_started():
    scheduler = Scheduler.__new__(Scheduler)
    scheduler._started = Mock(is_set=Mock(return_value=False))

    assert scheduler.join() is None


def test_stop_spider_and_heartbeat_flags():
    scheduler = make_scheduler(_stop_heartbeat=False)

    scheduler.stop_spider()
    scheduler.heartbeat_stop()

    assert scheduler._stop_spider is True
    assert scheduler._stop_heartbeat is True


def test_send_msg_delegates_to_tools(monkeypatch):
    send_msg = Mock()
    monkeypatch.setattr(scheduler_module.tools, "send_msg", send_msg)
    scheduler = Scheduler.__new__(Scheduler)

    scheduler.send_msg("hello", level="error", message_prefix="p")

    send_msg.assert_called_once_with(msg="hello", level="error", message_prefix="p")


def test_shutdown_without_spider_end_stops_reporter_once(monkeypatch):
    fake_metrics = Mock()
    monkeypatch.setattr(scheduler_module, "metrics", fake_metrics)
    reporter = Mock()
    scheduler = make_scheduler(_status_reporter=reporter, _started=Mock())
    scheduler._stop_all_thread()
    scheduler._stop_all_thread()
    reporter.stop.assert_called_once()
    reporter.join.assert_called_once()
    fake_metrics.close.assert_called_once()


def test_start_failure_releases_reporter(monkeypatch):
    fake_metrics = Mock()
    monkeypatch.setattr(scheduler_module, "metrics", fake_metrics)
    monkeypatch.setattr(setting, "RETRY_FAILED_ITEMS", False)
    scheduler = make_scheduler(_started=Mock())
    scheduler.heartbeat_start = Mock()
    scheduler.spider_begin = Mock()
    scheduler._request_buffer.start.side_effect = RuntimeError("start")
    with pytest.raises(RuntimeError, match="start"):
        scheduler._start()
    fake_metrics.SpiderStatusReporter.return_value.stop.assert_called_once()
    fake_metrics.SpiderStatusReporter.return_value.join.assert_called_once()
    fake_metrics.close.assert_called_once()
