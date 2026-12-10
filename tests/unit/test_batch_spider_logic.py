import datetime
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

import feapder.core.spiders.batch_spider as batch_spider_module
import feapder.setting as setting
from feapder.core.scheduler import Scheduler
from feapder.core.spiders.batch_spider import BatchSpider, DebugBatchSpider
from feapder.network.item import Item
from feapder.network.request import Request
from feapder.utils.perfect_dict import PerfectDict

NOW = datetime.datetime(2024, 1, 10, 12, 0, 0)


class Stop(BaseException):
    """跳出 ``except Exception`` 包裹的死循环。"""


def make_spider(cls=BatchSpider, **attrs):
    spider = cls.__new__(cls)
    spider._mysqldb = Mock()
    spider._redisdb = Mock()
    spider._request_buffer = Mock()
    spider._item_buffer = Mock(get_items_count=Mock(return_value=0))
    spider._task_table = "task"
    spider._batch_record_table = "batch_record"
    spider._batch_name = "测试批次"
    spider._batch_interval = 1
    spider._date_format = "%Y-%m-%d"
    spider._task_keys = ["id", "url"]
    spider._task_state = "state"
    spider._task_limit = 10
    spider._task_condition_prefix_and = ""
    spider._task_condition_prefix_where = ""
    spider._task_order_by = ""
    spider._related_task_tables = ["test:z_requests"]
    spider._related_batch_record = None
    spider._parsers = []
    spider._is_more_parsers = False
    spider._redis_key = "test"
    spider._spider_name = "test_spider"
    spider._min_task_count = 5
    spider._check_task_interval = 0
    spider._keep_alive = False
    spider._stop_spider = False
    spider._is_notify_end = False
    spider._auto_start_next_batch = True
    spider._batch_date_cache = None
    spider.init_batch_property()
    spider.send_msg = Mock()
    for key, value in attrs.items():
        setattr(spider, key, value)
    return spider


@pytest.fixture
def frozen_now(monkeypatch):
    class FrozenDatetime(datetime.datetime):
        current = NOW

        @classmethod
        def now(cls, tz=None):
            return cls.current

    monkeypatch.setattr(
        batch_spider_module,
        "datetime",
        SimpleNamespace(datetime=FrozenDatetime, timedelta=datetime.timedelta),
    )
    return FrozenDatetime


@pytest.fixture
def fake_scheduler_init(monkeypatch):
    def init(self, **kwargs):
        self._parsers = []
        self._batch_interval = kwargs["batch_interval"]
        self.init_kwargs = kwargs

    monkeypatch.setattr(Scheduler, "__init__", init)
    monkeypatch.setattr(Scheduler, "reset_task", lambda self: None)
    monkeypatch.setattr(batch_spider_module, "RedisDB", Mock)
    monkeypatch.setattr(batch_spider_module, "MysqlDB", Mock)


@pytest.mark.parametrize(
    ("batch_interval", "date_format"),
    [
        (7, "%Y-%m-%d"),
        (1, "%Y-%m-%d"),
        (1 / 24, "%Y-%m-%d %H"),
        (0.5, "%Y-%m-%d %H"),
        (1 / 24 / 60, "%Y-%m-%d %H:%M"),
    ],
)
def test_init_date_format_by_batch_interval(
    fake_scheduler_init, batch_interval, date_format
):
    spider = BatchSpider(
        task_table="task",
        batch_record_table="batch_record",
        batch_name="批次",
        batch_interval=batch_interval,
        task_keys=["id"],
        redis_key="rk",
        related_redis_key="other",
        task_condition="type = 1",
        task_order_by="id",
    )

    assert spider._date_format == date_format
    assert spider._related_task_tables == ["rk:z_requests", "other:z_requests"]
    assert spider._task_condition_prefix_and == " and type = 1"
    assert spider._task_condition_prefix_where == " where type = 1"
    assert spider._task_order_by == " order by id"
    assert spider._batch_timeout is False
    assert spider.init_kwargs["auto_start_requests"] is False


def test_add_parser_passes_batch_settings():
    spider = make_spider()
    parser_cls = Mock()

    spider.add_parser(parser_cls, extra=1)

    parser_cls.assert_called_once_with(
        "task", "batch_record", "state", "%Y-%m-%d", spider._mysqldb, extra=1
    )
    assert spider._parsers == [parser_cls.return_value]


class Recorder:
    def __init__(self, name, results):
        self.name = name
        self.results = results
        self.tasks = []

    def start_requests(self, task):
        self.tasks.append(task)
        return self.results


def test_distribute_task_to_every_parser(monkeypatch):
    monkeypatch.setattr(setting, "ITEM_MAX_CACHED_COUNT", 1)
    spider = make_spider()
    request = Request("https://localhost/a")
    item = Item(a=1)

    def after_request():
        return None

    def after_item():
        return None

    first = Recorder("First", [request, after_request, item, after_item])
    second = Recorder("Second", None)
    spider._parsers = [first, second]
    spider._item_buffer.get_items_count.return_value = 1

    spider.distribute_task([(1, "https://localhost/a")])

    task = first.tasks[0]
    assert isinstance(task, PerfectDict)
    assert (task.id, task.url, task[1]) == (1, "https://localhost/a", task.url)
    assert second.tasks[0].url == "https://localhost/a"
    assert request.parser_name == "First"
    assert [c.args[0] for c in spider._request_buffer.put_request.call_args_list] == [
        request,
        after_request,
    ]
    assert [c.args[0] for c in spider._item_buffer.put_item.call_args_list] == [
        item,
        after_item,
    ]
    assert spider._item_buffer.flush.call_count == 3
    spider._request_buffer.flush.assert_called_once()


def test_distribute_task_rejects_non_iterable_result():
    spider = make_spider()
    spider._parsers = [Recorder("Parser", 1)]

    with pytest.raises(Exception, match="必须可迭代"):
        spider.distribute_task([(1, "u")])


def test_distribute_task_routes_to_named_parser(monkeypatch):
    monkeypatch.setattr(setting, "ITEM_MAX_CACHED_COUNT", 1)
    spider = make_spider(_is_more_parsers=True, _task_keys=["id", "parser_name"])
    request = Request("https://localhost/a", parser_name="Keep")
    item = Item(a=1)

    def callback():
        return None

    first = Recorder("First", [])
    second = Recorder("Second", [request, item, callback])
    spider._parsers = [first, second]
    spider._item_buffer.get_items_count.return_value = 1

    spider.distribute_task([(1, "Second"), (2, "Missing")])

    assert first.tasks == []
    assert second.tasks[0].parser_name == "Second"
    assert request.parser_name == "Keep"
    spider._request_buffer.put_request.assert_called_once_with(request)
    assert [c.args[0] for c in spider._item_buffer.put_item.call_args_list] == [
        item,
        callback,
    ]


@pytest.mark.parametrize(
    ("results", "error", "match"),
    [
        (1, Exception, "必须可迭代"),
        (["bad"], TypeError, "yield result type error"),
    ],
)
def test_distribute_task_named_parser_errors(results, error, match):
    spider = make_spider(_is_more_parsers=True)
    spider._parsers = [Recorder("Parser", results)]

    with pytest.raises(error, match=match):
        spider.distribute_task([(1, "Parser")])


def test_get_task_state_count_aggregates_states():
    spider = make_spider(_task_condition_prefix_where=" where type = 1")
    spider._mysqldb.find.return_value = [(0, 5), (1, 3), (2, 1), (-1, 2)]

    assert spider._BatchSpider__get_task_state_count() == {
        "total_count": 11,
        "done_count": 5,
        "failed_count": 2,
    }
    spider._mysqldb.find.assert_called_once_with(
        "select state, count(1) from task where type = 1 group by state"
    )


@pytest.mark.parametrize(
    ("batch_interval", "interval", "unit"),
    [
        (2, 2, "day"),
        (0.5, 12.0, "hour"),
    ],
)
def test_update_task_done_count(monkeypatch, batch_interval, interval, unit):
    monkeypatch.setenv("batch_date", "2024-01-10")
    spider = make_spider(_batch_interval=batch_interval)
    spider._mysqldb.find.return_value = [(1, 3), (-1, 1), (0, 2)]

    spider.update_task_done_count()

    spider._mysqldb.update.assert_called_once_with(
        "update batch_record set done_count = 4, total_count = 6, fail_count = 1, "
        f"update_time = CURRENT_TIME, is_done=0, `interval` = {interval}, "
        f"interval_unit = '{unit}' where batch_date = '2024-01-10'"
    )


def test_update_is_done(monkeypatch):
    monkeypatch.setenv("batch_date", "2024-01-10")
    spider = make_spider()

    spider.update_is_done()

    spider._mysqldb.update.assert_called_once_with(
        "update batch_record set is_done = 1, update_time = CURRENT_TIME "
        "where batch_date = '2024-01-10' and is_done = 0"
    )


def test_task_queries_use_condition_order_and_limit():
    spider = make_spider(
        _task_condition_prefix_and=" and type = 1", _task_order_by=" order by id"
    )
    spider._mysqldb.find.return_value = [(1, "a"), (2, "b")]

    assert spider.get_todo_task_from_mysql() == [(1, "a"), (2, "b")]
    spider.get_doing_task_from_mysql()
    spider.reset_lose_task_from_mysql()

    todo_sql, doing_sql = (c.args[0] for c in spider._mysqldb.find.call_args_list)
    assert todo_sql == (
        "select `id`, `url` from task where state = 0 and type = 1 order by id limit 10"
    )
    assert doing_sql == todo_sql.replace("state = 0", "state = 2")
    assert [c.args[0] for c in spider._mysqldb.update.call_args_list] == [
        "update task set state = 2 where id in (1, 2)",
        "update task set state = 0 where state = 2 and type = 1",
    ]


def test_get_todo_task_skips_update_without_tasks():
    spider = make_spider()
    spider._mysqldb.find.return_value = []

    assert spider.get_todo_task_from_mysql() == []
    spider._mysqldb.update.assert_not_called()


@pytest.mark.parametrize(
    ("date_format", "sql_format"),
    [
        ("%Y-%m-%d", "%Y-%m-%d"),
        ("%Y-%m-%d %H:%M", "%Y-%m-%d %H:%i"),
    ],
)
def test_get_lose_task_count(date_format, sql_format):
    spider = make_spider(_date_format=date_format)
    spider._mysqldb.find.return_value = [("2024-01-10", 10, 4)]

    assert spider.get_lose_task_count() == 6
    assert (
        f'date_format(batch_date, "{sql_format}")'
        in (spider._mysqldb.find.call_args.args[0])
    )


def test_get_deal_speed(frozen_now):
    spider = make_spider()
    batch_start = NOW - datetime.timedelta(hours=12)

    assert spider.get_deal_speed(100, 10, batch_start) is None

    frozen_now.current = NOW + datetime.timedelta(hours=1)
    deal_speed, need_time, overflow_time, calculate_time = spider.get_deal_speed(
        100, 20, batch_start
    )

    assert deal_speed == 10
    assert need_time == 8 * 3600
    assert overflow_time == (13 + 8 - 24) * 3600
    assert calculate_time == "2024-01-10 13:00:00"

    frozen_now.current = NOW + datetime.timedelta(hours=2)
    assert spider.get_deal_speed(100, 20, batch_start)[0] == 10
    assert spider._spider_last_done_time == NOW + datetime.timedelta(hours=1)


def test_init_batch_property_resets_speed_cache():
    spider = make_spider(
        _spider_deal_speed_cached=(1,),
        _spider_last_done_time=NOW,
        _spider_last_done_count=1,
        _batch_timeout=True,
    )

    spider.init_batch_property()

    assert spider._spider_deal_speed_cached is None
    assert spider._spider_last_done_time is None
    assert spider._spider_last_done_count is None
    assert spider._batch_timeout is False


def test_init_task_sql():
    spider = make_spider(_task_condition_prefix_where=" where type = 1")
    spider._mysqldb.update.return_value = 3

    assert spider.init_task() == 3
    spider._mysqldb.update.assert_called_once_with(
        "update task set state = 0 where type = 1"
    )


def batch_spider_for_check(batch_info, task_state_count=None, **attrs):
    spider = make_spider(**attrs)
    spider._mysqldb.find.side_effect = [batch_info, task_state_count or []]
    spider.related_spider_is_done = Mock(return_value=True)
    spider.update_is_done = Mock()
    spider.init_task = Mock(return_value=1)
    spider.record_batch = Mock(return_value=1)
    spider.have_alive_spider = Mock(return_value=False)
    return spider


def test_check_batch_without_record_starts_first_batch(frozen_now):
    spider = batch_spider_for_check([])

    assert spider.check_batch() is False
    spider.record_batch.assert_called_once()
    spider.init_task.assert_called_once()


def test_check_batch_requeries_task_table_within_batch(frozen_now):
    spider = batch_spider_for_check(
        [("2024-01-10", 5, 5, 0)], task_state_count=[(1, 5), (0, 2)]
    )

    assert spider.check_batch() is None
    spider.update_is_done.assert_not_called()
    spider.send_msg.assert_not_called()


@pytest.mark.parametrize(
    ("batch_date", "timed_out"),
    [
        ("2024-01-10", False),
        ("2024-01-08", True),
    ],
)
def test_check_batch_waits_for_related_spider(frozen_now, batch_date, timed_out):
    spider = batch_spider_for_check(
        [(batch_date, 5, 5, 0)],
        task_state_count=[(1, 5)],
        _related_batch_record="related_record",
    )
    spider.related_spider_is_done.return_value = False

    assert spider.check_batch() is False

    spider.update_is_done.assert_not_called()
    assert spider.send_msg.called is timed_out
    assert spider._batch_timeout is timed_out
    if timed_out:
        assert "related_record" in spider.send_msg.call_args.args[0]
        assert spider.send_msg.call_args.kwargs["level"] == "warning"


@pytest.mark.parametrize(
    ("is_first_check", "messages"),
    [
        (True, []),
        (False, ["本批次完成", "下次批次时间未到"]),
    ],
)
def test_check_batch_done_before_next_batch(frozen_now, is_first_check, messages):
    spider = batch_spider_for_check(
        [("2024-01-10", 5, 5, 0)], task_state_count=[(1, 5)]
    )

    assert spider.check_batch(is_first_check) is True

    spider.update_is_done.assert_called_once()
    sent = [c.args[0] for c in spider.send_msg.call_args_list]
    assert len(sent) == len(messages)
    for text, keyword in zip(sent, messages):
        assert keyword in text


def test_check_batch_done_recovers_from_timeout_with_warning(frozen_now):
    spider = batch_spider_for_check(
        [("2024-01-10", 5, 5, 1)], task_state_count=[(1, 5)], _batch_timeout=True
    )

    assert spider.check_batch() is True

    spider.update_is_done.assert_not_called()
    assert spider.send_msg.call_args_list[0].kwargs == {"level": "warning"}
    assert spider._batch_timeout is False


def test_check_batch_skips_next_batch_when_auto_start_disabled(frozen_now):
    spider = batch_spider_for_check(
        [("2024-01-08", 5, 5, 1)], _auto_start_next_batch=False
    )

    assert spider.check_batch() is True
    spider.init_task.assert_not_called()


@pytest.mark.parametrize("have_alive_spider", [False, True])
def test_check_batch_starts_next_batch(monkeypatch, frozen_now, have_alive_spider):
    delay_time = Mock()
    monkeypatch.setattr(batch_spider_module.tools, "delay_time", delay_time)
    spider = batch_spider_for_check(
        [("2024-01-08", 5, 5, 1)],
        _auto_start_next_batch=False,
        _batch_timeout=True,
    )
    spider.have_alive_spider.return_value = have_alive_spider

    assert spider.check_batch(is_first_check=True) is False

    spider.init_task.assert_called_once()
    spider.record_batch.assert_called_once()
    assert spider._batch_timeout is False
    assert "下一批次开始" in spider.send_msg.call_args.args[0]
    assert delay_time.called is have_alive_spider


@pytest.mark.parametrize(
    ("init_result", "record_result", "expected"),
    [
        (False, 1, None),
        (None, 0, True),
    ],
)
def test_check_batch_next_batch_failures(
    frozen_now, init_result, record_result, expected
):
    spider = batch_spider_for_check([("2024-01-08", 5, 5, 1)])
    spider.init_task.return_value = init_result
    spider.record_batch.return_value = record_result

    assert spider.check_batch() is expected


def test_check_batch_timeout_alert(frozen_now):
    spider = batch_spider_for_check([("2024-01-08", 10, 2, 0)])
    spider.get_deal_speed = Mock(return_value=(100, 3600, 7200, "2024-01-10 12:00:00"))

    assert spider.check_batch() is None

    msg = spider.send_msg.call_args.args[0]
    assert "本批次已超时1天" in msg
    assert "期望时间1天" in msg
    assert "约 100条/小时" in msg
    assert "预计总超时" in msg
    assert spider.send_msg.call_args.kwargs == {
        "level": "warning",
        "message_prefix": "《测试批次》批次超时",
    }
    assert spider._batch_timeout is True


def test_check_batch_timeout_alert_in_hours_without_speed(frozen_now):
    spider = batch_spider_for_check(
        [("2024-01-10 10", 10, 2, 0)],
        _batch_interval=1 / 24,
        _date_format="%Y-%m-%d %H",
    )

    spider.check_batch()

    msg = spider.send_msg.call_args.args[0]
    assert "期望时间1.0小时" in msg
    assert "处理速度" not in msg


@pytest.mark.parametrize(
    ("batch_interval", "date_format", "batch_date", "speed", "alert", "keyword"),
    [
        (1, "%Y-%m-%d", "2024-01-10", (100, 1, 3600, "t"), True, "可能会超时"),
        (1, "%Y-%m-%d", "2024-01-10", (100, 1, -3600, "t"), False, "预计提前"),
        (1 / 2, "%Y-%m-%d %H", "2024-01-10 11", None, False, "期望时间12.0小时"),
        (1, "%Y-%m-%d", "2024-01-10", (100, 1, 0, "t"), False, "期望时间1天"),
    ],
)
def test_check_batch_in_progress(
    frozen_now, batch_interval, date_format, batch_date, speed, alert, keyword
):
    spider = batch_spider_for_check(
        [(batch_date, 10, 2, 0)],
        _batch_interval=batch_interval,
        _date_format=date_format,
    )
    spider.get_deal_speed = Mock(return_value=speed)

    assert spider.check_batch() is None

    assert spider.send_msg.called is alert
    assert spider._batch_timeout is alert
    if alert:
        assert spider.send_msg.call_args.kwargs["message_prefix"] == (
            "《测试批次》批次可能超时"
        )


def test_check_batch_in_progress_message(monkeypatch, frozen_now):
    log = Mock()
    monkeypatch.setattr(batch_spider_module, "log", log)
    spider = batch_spider_for_check([("2024-01-10", 10, 2, 0)])
    spider.get_deal_speed = Mock(return_value=(100, 1, -3600, "t"))

    spider.check_batch()

    msg = log.info.call_args.args[0]
    assert "本批次正在进行" in msg
    assert "批次进度 2/10" in msg
    assert "预计提前" in msg


def test_related_spider_not_done_when_redis_tasks_exist():
    spider = make_spider()
    spider._redisdb.exists_key.return_value = True

    assert spider.related_spider_is_done() is False


@pytest.mark.parametrize(
    ("related_batch_record", "rows", "expected"),
    [
        (None, None, True),
        ("related_record", [], True),
        ("related_record", [(0,)], False),
        ("related_record", [(1,)], True),
    ],
)
def test_related_spider_is_done_by_batch_record(related_batch_record, rows, expected):
    spider = make_spider(_related_batch_record=related_batch_record)
    spider._redisdb.exists_key.return_value = False
    spider._mysqldb.find.return_value = rows

    assert spider.related_spider_is_done() is expected


@pytest.mark.parametrize(
    ("batch_interval", "interval", "unit", "affect_count"),
    [
        (1, 1, "day", 1),
        (1 / 24, 1.0, "hour", 0),
    ],
)
def test_record_batch(monkeypatch, batch_interval, interval, unit, affect_count):
    monkeypatch.setenv("batch_date", "old")
    monkeypatch.setattr(
        batch_spider_module.tools, "get_current_date", Mock(return_value="2024-01-10")
    )
    spider = make_spider(_batch_interval=batch_interval)
    spider._mysqldb.find.return_value = [(8,)]
    spider._mysqldb.add.return_value = affect_count
    spider.spider_begin = Mock()

    assert spider.record_batch() == affect_count

    batch_spider_module.tools.get_current_date.assert_called_once_with("%Y-%m-%d")
    spider._mysqldb.add.assert_called_once_with(
        "insert into batch_record (batch_date, done_count, total_count, `interval`, "
        f"interval_unit, create_time) values ('2024-01-10', 0, 8, {interval}, "
        f"'{unit}', CURRENT_TIME)"
    )
    assert spider.spider_begin.called is bool(affect_count)
    if affect_count:
        assert spider._batch_date_cache == "2024-01-10"
        assert batch_spider_module.os.environ["batch_date"] == "2024-01-10"
    else:
        assert batch_spider_module.os.environ["batch_date"] == "old"


class FakeLock:
    def __init__(self, locked):
        self.locked = locked

    def __call__(self, key):
        self.key = key
        return self

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False


def test_task_is_done_raises_when_query_fails():
    spider = make_spider()
    spider._mysqldb.find.return_value = None

    with pytest.raises(Exception, match="查询批次信息失败"):
        spider.task_is_done()


def test_task_is_done_without_batch_record():
    spider = make_spider()
    spider._mysqldb.find.return_value = []

    assert spider.task_is_done() is False


@pytest.mark.parametrize(
    ("locked", "unfinished", "expected"),
    [
        (True, [], 1),
        (True, [(1,)], False),
        (False, [], False),
    ],
)
def test_task_is_done_checks_task_table_with_lock(
    monkeypatch, locked, unfinished, expected
):
    monkeypatch.setenv("batch_date", "old")
    lock = FakeLock(locked)
    monkeypatch.setattr(batch_spider_module, "RedisLock", lock)
    spider = make_spider()
    spider._mysqldb.find.side_effect = [[("2024-01-10", 5, 5, 1)], unfinished]

    assert spider.task_is_done() == expected

    assert lock.key == "test_spider"
    assert spider._batch_date_cache == "2024-01-10"
    assert batch_spider_module.os.environ["batch_date"] == "2024-01-10"
    assert spider._mysqldb.update.called is bool(unfinished)
    if unfinished:
        assert spider._mysqldb.update.call_args.args[0] == (
            'update batch_record set is_done = 0 where batch_date = "2024-01-10"'
        )


def test_task_is_done_unfinished_batch_skips_task_table(monkeypatch):
    monkeypatch.setenv("batch_date", "old")
    spider = make_spider()
    spider._mysqldb.find.return_value = [("2024-01-10", 5, 3, 0)]

    assert spider.task_is_done() == 0
    spider._mysqldb.find.assert_called_once()


@pytest.fixture
def no_sleep(monkeypatch):
    monkeypatch.setattr(batch_spider_module, "time", Mock())


def monitor_spider(check_results, todo_counts, **attrs):
    spider = make_spider(**attrs)
    spider.create_batch_record_table = Mock()
    spider.add_task = Mock()
    spider.update_task_done_count = Mock()
    spider.check_batch = Mock(side_effect=check_results)
    spider._redisdb.zget_count.side_effect = todo_counts
    spider.get_todo_task_from_mysql = Mock(return_value=[])
    spider.get_doing_task_from_mysql = Mock(return_value=[])
    spider.get_lose_task_count = Mock(return_value=0)
    spider.reset_lose_task_from_mysql = Mock(return_value=1)
    spider.distribute_task = Mock()
    return spider


def test_start_monitor_task_distributes_todo_tasks(no_sleep):
    spider = monitor_spider([False, True], [0])
    spider.get_todo_task_from_mysql.return_value = [(1, "a")]

    spider.start_monitor_task()

    assert spider._parsers == [spider]
    spider.create_batch_record_table.assert_called_once()
    spider.add_task.assert_called_once()
    spider.distribute_task.assert_called_once_with([(1, "a")])


def test_start_monitor_task_takes_few_lost_tasks(no_sleep):
    spider = monitor_spider([False, True], [0])
    spider.get_lose_task_count.return_value = 3
    spider.get_doing_task_from_mysql.return_value = [(2, "b")]

    spider.start_monitor_task()

    spider.reset_lose_task_from_mysql.assert_not_called()
    spider.distribute_task.assert_called_once_with([(2, "b")])


@pytest.mark.parametrize("reset_result", [1, 0])
def test_start_monitor_task_resets_many_lost_tasks(no_sleep, reset_result):
    spider = monitor_spider([False, False, True], [0, 0])
    spider.get_lose_task_count.side_effect = [51, 0]
    spider.reset_lose_task_from_mysql.return_value = reset_result

    spider.start_monitor_task()

    spider.reset_lose_task_from_mysql.assert_called_once()
    spider.get_doing_task_from_mysql.assert_not_called()
    spider.distribute_task.assert_not_called()


def test_start_monitor_task_waits_while_redis_has_tasks(no_sleep):
    parser = Mock()
    spider = monitor_spider(
        [False, False, True], [3, 100], _parsers=[parser], _is_more_parsers=True
    )

    spider.start_monitor_task()

    assert spider._is_more_parsers is False
    parser.add_task.assert_called_once()
    spider.get_todo_task_from_mysql.assert_called_once()
    spider.get_lose_task_count.assert_not_called()
    spider.distribute_task.assert_not_called()


def test_start_monitor_task_keep_alive_and_logs_errors(no_sleep):
    spider = monitor_spider(
        [True, RuntimeError("boom"), Stop],
        [],
        _keep_alive=True,
        _parsers=[Mock(), Mock()],
        _is_more_parsers=True,
    )

    with pytest.raises(Stop):
        spider.start_monitor_task()

    assert spider._is_more_parsers is True
    assert [c.args for c in spider.check_batch.call_args_list] == [
        (True,),
        (True,),
        (True,),
    ]
    spider.update_task_done_count.assert_not_called()


def test_run_stops_when_tasks_done(monkeypatch):
    monkeypatch.setattr(batch_spider_module.tools, "delay_time", Mock())
    spider = make_spider()
    spider.create_batch_record_table = Mock()
    spider._start = Mock()
    spider.task_is_done = Mock(side_effect=[False, True])
    spider.all_thread_is_done = Mock(return_value=True)
    spider.check_task_status = Mock()
    spider.spider_end = Mock()
    spider._stop_all_thread = Mock()

    spider.run()

    assert spider._parsers == [spider]
    spider.spider_end.assert_called_once()
    spider._stop_all_thread.assert_called_once()
    spider.check_task_status.assert_called_once()


def test_run_keep_alive_notifies_end_once(monkeypatch):
    monkeypatch.setattr(
        batch_spider_module.tools, "delay_time", Mock(side_effect=[None, None, Stop])
    )
    spider = make_spider(_keep_alive=True, _stop_spider=True)
    spider.create_batch_record_table = Mock()
    spider._start = Mock()
    spider.check_task_status = Mock(side_effect=[None, RuntimeError("boom"), None])
    spider.spider_end = Mock()

    with pytest.raises(Stop):
        spider.run()

    spider.spider_end.assert_called_once()
    assert spider.check_task_status.call_count == 3


@pytest.fixture
def debug_settings(monkeypatch):
    monkeypatch.setattr(Scheduler, "__custom_setting__", {})
    monkeypatch.setattr(
        DebugBatchSpider,
        "__debug_custom_setting__",
        {
            key: value
            for key, value in DebugBatchSpider.__debug_custom_setting__.items()
            if key != "ITEM_PIPELINES"
        },
    )
    parent_init = Mock()
    monkeypatch.setattr(BatchSpider, "__init__", parent_init)
    return parent_init


def test_debug_spider_requires_task_or_task_id(debug_settings):
    with pytest.warns(Warning, match="debug"), pytest.raises(Exception, match="null"):
        DebugBatchSpider(redis_key="rk")


@pytest.mark.parametrize(
    ("save_to_db", "pipelines"),
    [
        (False, [batch_spider_module.CONSOLE_PIPELINE_PATH]),
        (True, None),
    ],
)
def test_debug_spider_init(debug_settings, save_to_db, pipelines):
    with pytest.warns(Warning, match="debug"):
        spider = DebugBatchSpider(
            task=(1, "u"),
            save_to_db=save_to_db,
            update_task=True,
            redis_key="rk",
            batch_name="b",
        )

    debug_settings.assert_called_once_with(redis_key="rk_debug", batch_name="b")
    assert spider._task == (1, "u")
    assert spider._task_id is None
    assert spider._update_task is True
    assert Scheduler.__custom_setting__.get("ITEM_PIPELINES") == pipelines
    assert Scheduler.__custom_setting__["DELETE_KEYS"] is True


@pytest.fixture
def restore_debug_class():
    bases, name = DebugBatchSpider.__bases__, DebugBatchSpider.__name__
    yield
    DebugBatchSpider.__bases__, DebugBatchSpider.__name__ = bases, name


def test_to_debug_batch_spider_rebases_debug_class(debug_settings, restore_debug_class):
    class MySpider(BatchSpider):
        pass

    with pytest.warns(Warning, match="debug"):
        spider = MySpider.to_DebugBatchSpider(task_id=3, redis_key="rk")

    assert isinstance(spider, MySpider)
    assert type(spider).__name__ == "MySpider"
    assert spider._task_id == 3


def test_debug_start_monitor_task_with_task(monkeypatch):
    monkeypatch.setenv("batch_date", "")
    batch_spider_module.os.environ.pop("batch_date")
    spider = make_spider(DebugBatchSpider, _task=(1, "u"), _task_id=None)
    spider.distribute_task = Mock()

    spider.start_monitor_task()

    assert spider._parsers == [spider]
    spider.distribute_task.assert_called_once_with([(1, "u")])
    assert batch_spider_module.os.environ["batch_date"] == "1970-00-00"


def test_debug_start_monitor_task_with_task_id(monkeypatch):
    monkeypatch.setenv("batch_date", "2024-01-10")
    spider = make_spider(
        DebugBatchSpider, _task=None, _task_id=7, _parsers=[Mock()], _is_more_parsers=1
    )
    spider._mysqldb.find.return_value = [(7, "u")]
    spider.distribute_task = Mock()

    spider.start_monitor_task()

    assert spider._is_more_parsers is False
    spider._mysqldb.find.assert_called_once_with(
        "select `id`, `url` from task where id=7"
    )
    spider.distribute_task.assert_called_once_with([(7, "u")])
    assert batch_spider_module.os.environ["batch_date"] == "2024-01-10"


def test_debug_start_monitor_task_missing_task_id():
    spider = make_spider(DebugBatchSpider, _task=None, _task_id=7)
    spider._mysqldb.find.return_value = []

    with pytest.raises(Exception, match="task_id: 7"):
        spider.start_monitor_task()


def test_debug_update_task_batch():
    spider = make_spider(DebugBatchSpider, _update_task=False)
    assert spider.update_task_batch(1) is None

    spider._update_task = True
    item = spider.update_task_batch(1, state=-1, remark="x")

    assert item.to_dict == {"remark": "x", "id": 1, "state": -1}
    assert item.table_name == "task"
    assert item.name_underline == "task_item"


def test_debug_save_cached_is_noop():
    spider = make_spider(DebugBatchSpider)

    assert spider.save_cached(Mock(), Mock(), "table") is None


def test_debug_run(monkeypatch):
    monkeypatch.setattr(batch_spider_module.tools, "delay_time", Mock())
    spider = make_spider(DebugBatchSpider)
    spider.start_monitor_task = Mock()
    spider._start = Mock()
    spider.all_thread_is_done = Mock(side_effect=[RuntimeError("boom"), True])
    spider._stop_all_thread = Mock()
    spider.delete_tables = Mock()

    spider.run()

    assert spider._parsers == [spider]
    spider._stop_all_thread.assert_called_once()
    spider.delete_tables.assert_called_once_with(["test*"])
