from unittest.mock import Mock

import pytest

import feapder.core.spiders.task_spider as task_spider_module
import feapder.setting as setting
from feapder.core.scheduler import Scheduler
from feapder.core.spiders.task_spider import DebugTaskSpider, TaskSpider
from feapder.network.item import Item, UpdateItem
from feapder.network.request import Request
from feapder.utils.perfect_dict import PerfectDict


class Stop(BaseException):
    """跳出 ``except Exception`` 包裹的死循环。"""


def make_spider(cls=TaskSpider, **attrs):
    spider = cls.__new__(cls)
    spider._mysqldb = Mock()
    spider._redisdb = Mock()
    spider._request_buffer = Mock()
    spider._item_buffer = Mock(get_items_count=Mock(return_value=0))
    spider._task_table = "task"
    spider._task_table_type = "mysql"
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
    spider._min_task_count = 5
    spider._check_task_interval = 0
    spider._keep_alive = False
    spider._stop_spider = False
    spider._is_notify_end = False
    for key, value in attrs.items():
        setattr(spider, key, value)
    return spider


@pytest.fixture
def fake_scheduler_init(monkeypatch):
    def init(self, **kwargs):
        self._parsers = []
        self._redis_key = kwargs["redis_key"]
        self.init_kwargs = kwargs

    monkeypatch.setattr(Scheduler, "__init__", init)
    monkeypatch.setattr(Scheduler, "reset_task", lambda self: None)
    monkeypatch.setattr(task_spider_module, "RedisDB", Mock)
    monkeypatch.setattr(task_spider_module, "MysqlDB", Mock)


class Recorder:
    def __init__(self, name, results):
        self.name = name
        self.results = results
        self.tasks = []

    def start_requests(self, task):
        self.tasks.append(task)
        return self.results


def test_init_builds_conditions_and_related_tables(fake_scheduler_init):
    spider = TaskSpider(
        redis_key="rk",
        task_table="task",
        task_keys=["id"],
        related_redis_key="other",
        task_condition="type = 1",
        task_order_by="id desc",
    )

    assert spider._task_condition_prefix_and == " and type = 1"
    assert spider._task_condition_prefix_where == " where type = 1"
    assert spider._task_order_by == " order by id desc"
    assert spider._related_task_tables == ["rk:z_requests", "other:z_requests"]
    assert spider.init_kwargs["auto_start_requests"] is False
    assert spider.init_kwargs["task_table"] == "task"


def test_init_without_mysql(fake_scheduler_init):
    spider = TaskSpider(
        redis_key="rk", task_table="seeds", task_table_type="redis", use_mysql=False
    )

    assert spider._mysqldb is None
    assert spider._task_condition_prefix_and == ""


def test_init_mysql_requires_task_keys(fake_scheduler_init):
    with pytest.raises(Exception, match="task_keys"):
        TaskSpider(redis_key="rk", task_table="task")


def test_add_parser_passes_task_settings():
    spider = make_spider()
    parser_cls = Mock()

    spider.add_parser(parser_cls, extra=1)

    parser_cls.assert_called_once_with("task", "state", spider._mysqldb, extra=1)
    assert spider._parsers == [parser_cls.return_value]


def test_get_task_from_mysql_todo():
    spider = make_spider()
    spider.get_todo_task_from_mysql = Mock(return_value=[(1, "a")])
    spider.get_doing_task_from_mysql = Mock()

    assert spider.get_task(0) == [(1, "a")]
    spider.get_doing_task_from_mysql.assert_not_called()


@pytest.mark.parametrize(
    ("todo_task_count", "expected"),
    [
        (0, [(2, "lost")]),
        (3, []),
    ],
)
def test_get_task_from_mysql_lost_tasks(todo_task_count, expected):
    spider = make_spider()
    spider.get_todo_task_from_mysql = Mock(return_value=[])
    spider.get_doing_task_from_mysql = Mock(return_value=[(2, "lost")])

    assert spider.get_task(todo_task_count) == expected


def test_get_task_from_redis_table():
    spider = make_spider(_task_table_type="redis")
    spider._redisdb.zget.return_value = ['{"url": "a"}', "{'url': 'b'}"]

    assert spider.get_task(0) == [{"url": "a"}, {"url": "b"}]
    spider._redisdb.zget.assert_called_once_with("task", count=10, is_pop=False)
    spider._redisdb.zrem.assert_called_once_with(
        "task", spider._redisdb.zget.return_value
    )


def test_get_task_rejects_unknown_table_type():
    with pytest.raises(Exception, match="expect mysql or redis"):
        make_spider(_task_table_type="mongo").get_task(0)


def test_distribute_tuple_task_to_self_as_perfect_dict(monkeypatch):
    monkeypatch.setattr(setting, "ITEM_MAX_CACHED_COUNT", 1)
    spider = make_spider()
    request = Request("https://localhost/a")
    item = Item(a=1)

    def after_request():
        return None

    def after_item():
        return None

    parser = Recorder("Parser", [request, after_request, item, after_item])
    spider._parsers = [parser]
    spider._item_buffer.get_items_count.return_value = 1

    spider.distribute_task([(1, "https://localhost/a")])

    (task,) = parser.tasks
    assert isinstance(task, PerfectDict)
    assert task.url == "https://localhost/a"
    assert task[0] == 1
    assert request.parser_name == "Parser"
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


def test_distribute_dict_task_to_every_parser():
    spider = make_spider()
    first = Recorder("First", None)
    second = Recorder("Second", [])
    spider._parsers = [first, second]

    spider.distribute_task([{"id": 1, "url": "u"}])

    assert isinstance(first.tasks[0], PerfectDict)
    assert (first.tasks[0].id, first.tasks[0].url) == (1, "u")
    assert second.tasks[0].url == "u"


def test_distribute_keeps_existing_parser_name():
    spider = make_spider()
    request = Request("https://localhost/a", parser_name="Other")
    spider._parsers = [Recorder("Parser", [request])]

    spider.distribute_task([(1, "u")])

    assert request.parser_name == "Other"


def test_distribute_rejects_non_iterable_result():
    spider = make_spider()
    spider._parsers = [Recorder("Parser", 1)]

    with pytest.raises(Exception, match="必须可迭代"):
        spider.distribute_task([(1, "u")])


def test_distribute_routes_task_to_named_parser():
    spider = make_spider(_is_more_parsers=True)
    request = Request("https://localhost/a")
    first = Recorder("First", [])
    second = Recorder("Second", [request])
    spider._parsers = [first, second]
    spider._task_keys = ["id", "parser_name"]

    spider.distribute_task([(1, "Second"), {"id": 2, "Second": 1}, (3, "Missing")])

    assert first.tasks == []
    assert second.tasks[0].parser_name == "Second"
    assert second.tasks[1].id == 2
    assert request.parser_name == "Second"


def test_distribute_named_parser_rejects_unknown_result_type():
    spider = make_spider(_is_more_parsers=True)
    spider._parsers = [Recorder("Parser", ["bad"])]

    with pytest.raises(TypeError, match="yield result type error"):
        spider.distribute_task([(1, "Parser")])


def test_distribute_named_parser_rejects_non_iterable_result():
    spider = make_spider(_is_more_parsers=True)
    spider._parsers = [Recorder("Parser", 1)]

    with pytest.raises(Exception, match="必须可迭代"):
        spider.distribute_task([(1, "Parser")])


def test_distribute_named_parser_buffers_items(monkeypatch):
    monkeypatch.setattr(setting, "ITEM_MAX_CACHED_COUNT", 1)
    spider = make_spider(_is_more_parsers=True)
    item = Item(a=1)

    def callback():
        return None

    spider._parsers = [Recorder("Parser", [item, callback])]
    spider._item_buffer.get_items_count.return_value = 1

    spider.distribute_task([(1, "Parser")])

    assert [c.args[0] for c in spider._item_buffer.put_item.call_args_list] == [
        item,
        callback,
    ]
    spider._request_buffer.put_request.assert_not_called()
    assert spider._item_buffer.flush.call_count == 3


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
    ("table_type", "count", "expected"),
    [
        ("mysql", [], True),
        ("mysql", [(1,)], False),
        ("redis", 0, True),
        ("redis", 3, False),
    ],
)
def test_task_is_done(table_type, count, expected):
    spider = make_spider(_task_table_type=table_type)
    spider._mysqldb.find.return_value = count
    spider._redisdb.zget_count.return_value = count

    assert spider.task_is_done() is expected


def test_task_is_done_rejects_unknown_table_type():
    with pytest.raises(Exception, match="expect mysql or redis"):
        make_spider(_task_table_type="mongo").task_is_done()


def test_mysql_queries_use_condition_order_and_limit():
    spider = make_spider(
        _task_condition_prefix_and=" and type = 1", _task_order_by=" order by id"
    )
    spider._mysqldb.find.return_value = [(3,)]

    spider.get_doing_task_from_mysql()
    assert spider.get_lose_task_count() == 3
    spider.reset_lose_task_from_mysql()

    doing_sql, lose_sql = (c.args[0] for c in spider._mysqldb.find.call_args_list)
    assert doing_sql == (
        "select `id`, `url` from task where state = 2 and type = 1 order by id limit 10"
    )
    assert lose_sql == "select count(1) from task where state = 2 and type = 1"
    spider._mysqldb.update.assert_called_once_with(
        "update task set state = 0 where state = 2 and type = 1"
    )


def test_get_todo_task_marks_tasks_doing():
    spider = make_spider()
    spider._mysqldb.find.return_value = [(1, "a")]
    spider._mysqldb.update.return_value = 1

    assert spider.get_todo_task_from_mysql() == [(1, "a")]
    spider._mysqldb.update.assert_called_once_with(
        "update task set state = 2 where id in (1) and state = 0"
    )


def test_claim_uses_id_even_when_it_is_not_the_first_column():
    spider = make_spider(_task_keys=["url", "id"])
    spider._mysqldb.find.return_value = [("path", 7)]
    spider._mysqldb.update.return_value = 1
    assert spider.get_todo_task_from_mysql() == [("path", 7)]
    assert "where id in (7) and state = 0" in spider._mysqldb.update.call_args.args[0]


def test_get_todo_task_skips_update_without_tasks():
    spider = make_spider()
    spider._mysqldb.find.return_value = []

    assert spider.get_todo_task_from_mysql() == []
    spider._mysqldb.update.assert_not_called()


@pytest.fixture
def no_sleep(monkeypatch):
    monkeypatch.setattr(task_spider_module, "time", Mock())


def test_start_monitor_task_distributes_then_stops(no_sleep):
    spider = make_spider()
    spider._redisdb.zget_count.side_effect = [0, 0]
    spider.get_task = Mock(side_effect=[[(1, "a")], []])
    spider.distribute_task = Mock()
    spider.have_alive_spider = Mock(return_value=False)
    spider.related_spider_is_done = Mock(return_value=True)
    spider.add_task = Mock()

    spider.start_monitor_task()

    assert spider._parsers == [spider]
    assert spider._is_more_parsers is False
    spider.add_task.assert_called_once()
    spider.distribute_task.assert_called_once_with([(1, "a")])


def test_start_monitor_task_waits_for_alive_and_related_spiders(no_sleep):
    parser = Mock()
    spider = make_spider(_is_more_parsers=True, _parsers=[parser])
    spider._redisdb.zget_count.side_effect = [10, 0, 0, 0]
    spider.get_task = Mock(return_value=[])
    spider.distribute_task = Mock()
    spider.have_alive_spider = Mock(side_effect=[True, False, False])
    spider.related_spider_is_done = Mock(side_effect=[False, True])

    spider.start_monitor_task()

    assert spider._is_more_parsers is False
    parser.add_task.assert_called_once()
    assert spider.get_task.call_count == 3
    spider.distribute_task.assert_not_called()


def test_start_monitor_task_keep_alive_and_logs_errors(no_sleep):
    spider = make_spider(
        _keep_alive=True, _parsers=[Mock(), Mock()], _is_more_parsers=True
    )
    spider._redisdb.zget_count.side_effect = [
        RuntimeError("boom"),
        0,
        Stop,
    ]
    spider.get_task = Mock(return_value=[])

    with pytest.raises(Stop):
        spider.start_monitor_task()

    assert spider._is_more_parsers is True


def test_run_returns_before_next_spider_time():
    spider = make_spider()
    spider.is_reach_next_spider_time = Mock(return_value=False)
    spider._start = Mock()

    spider.run()

    spider._start.assert_not_called()


def test_run_stops_when_everything_done(monkeypatch):
    monkeypatch.setattr(task_spider_module.tools, "delay_time", Mock())
    spider = make_spider()
    spider.is_reach_next_spider_time = Mock(return_value=True)
    spider._start = Mock()
    spider.all_thread_is_done = Mock(side_effect=[False, True])
    spider.task_is_done = Mock(return_value=True)
    spider.related_spider_is_done = Mock(return_value=True)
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
        task_spider_module.tools,
        "delay_time",
        Mock(side_effect=[None, None, Stop]),
    )
    spider = make_spider(_keep_alive=True)
    spider.is_reach_next_spider_time = Mock(return_value=True)
    spider._start = Mock()
    spider.all_thread_is_done = Mock(return_value=True)
    spider.task_is_done = Mock(return_value=True)
    spider.related_spider_is_done = Mock(return_value=True)
    spider.check_task_status = Mock(side_effect=[None, RuntimeError("boom"), None])
    spider.spider_end = Mock()

    with pytest.raises(Stop):
        spider.run()

    spider.spider_end.assert_called_once()
    assert spider.check_task_status.call_count == 3


@pytest.fixture
def debug_settings(monkeypatch):
    monkeypatch.setattr(Scheduler, "__custom_setting__", {})
    parent_init = Mock()
    monkeypatch.setattr(TaskSpider, "__init__", parent_init)
    return parent_init


def test_debug_spider_requires_task_or_task_id(debug_settings):
    with pytest.warns(Warning, match="debug"), pytest.raises(Exception, match="为空"):
        DebugTaskSpider(redis_key="rk")


@pytest.mark.parametrize(
    ("save_to_db", "pipelines"),
    [
        (False, [task_spider_module.CONSOLE_PIPELINE_PATH]),
        (True, None),
    ],
)
def test_debug_spider_init(debug_settings, save_to_db, pipelines):
    with pytest.warns(Warning, match="debug"):
        spider = DebugTaskSpider(
            task_id=1, save_to_db=save_to_db, redis_key="rk", task_table="task"
        )

    debug_settings.assert_called_once_with(redis_key="rk_debug", task_table="task")
    assert spider._task_id == 1
    assert spider._task is None
    assert spider._update_task is False
    assert spider._custom_setting().get("ITEM_PIPELINES") == pipelines
    assert spider._custom_setting()["SPIDER_THREAD_COUNT"] == 1
    assert Scheduler.__custom_setting__ == {}


@pytest.fixture
def restore_debug_class():
    bases, name = DebugTaskSpider.__bases__, DebugTaskSpider.__name__
    yield
    DebugTaskSpider.__bases__, DebugTaskSpider.__name__ = bases, name


def test_to_debug_task_spider_rebases_debug_class(debug_settings, restore_debug_class):
    class MySpider(TaskSpider):
        pass

    with pytest.warns(Warning, match="debug"):
        spider = MySpider.to_DebugTaskSpider(task={"id": 1}, redis_key="rk")

    assert isinstance(spider, MySpider)
    assert type(spider).__name__ == "MySpider"
    assert spider._task == {"id": 1}


def test_debug_start_monitor_task_with_task():
    spider = make_spider(DebugTaskSpider, _task={"id": 1}, _task_id=None)
    spider.distribute_task = Mock()

    spider.start_monitor_task()

    assert spider._parsers == [spider]
    spider.distribute_task.assert_called_once_with([{"id": 1}])


def test_debug_start_monitor_task_with_task_id():
    spider = make_spider(
        DebugTaskSpider, _task=None, _task_id=7, _parsers=[Mock()], _is_more_parsers=1
    )
    spider._mysqldb.find.return_value = [(7, "u")]
    spider.distribute_task = Mock()

    spider.start_monitor_task()

    assert spider._is_more_parsers is False
    spider._mysqldb.find.assert_called_once_with(
        "select `id`, `url` from task where id=7"
    )
    spider.distribute_task.assert_called_once_with([(7, "u")])


def test_debug_start_monitor_task_missing_task_id():
    spider = make_spider(DebugTaskSpider, _task=None, _task_id=7)
    spider._mysqldb.find.return_value = []

    with pytest.raises(Exception, match="task_id: 7"):
        spider.start_monitor_task()


def test_debug_update_task_batch():
    spider = make_spider(DebugTaskSpider, _update_task=False)
    assert spider.update_task_batch(1) is None

    spider._update_task = True
    item = spider.update_task_batch(1, state=-1, remark="x")

    assert isinstance(item, UpdateItem)
    assert item.to_dict == {"remark": "x", "id": 1, "state": -1}
    assert item.table_name == "task"


def test_debug_save_cached_is_noop():
    spider = make_spider(DebugTaskSpider)

    assert spider.save_cached(Mock(), Mock(), "table") is None


def test_debug_run(monkeypatch):
    monkeypatch.setattr(task_spider_module.tools, "delay_time", Mock())
    spider = make_spider(DebugTaskSpider)
    spider.start_monitor_task = Mock()
    spider._start = Mock()
    spider.all_thread_is_done = Mock(side_effect=[RuntimeError("boom"), True])
    spider._stop_all_thread = Mock()
    spider.delete_tables = Mock()

    spider.run()

    assert spider._parsers == [spider]
    spider._stop_all_thread.assert_called_once()
    spider.delete_tables.assert_called_once_with(["test*"])
