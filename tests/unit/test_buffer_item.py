import time
from unittest.mock import Mock

import pytest

import feapder.setting as setting
from feapder.buffer.item_buffer import ItemBuffer
from feapder.dedup import Dedup
from feapder.network.item import Item, UpdateItem
from feapder.pipelines import BasePipeline
from feapder.pipelines.mysql_pipeline import MysqlPipeline

CONSOLE_PIPELINE = "feapder.pipelines.console_pipeline.ConsolePipeline"


class FakePipeline(BasePipeline):
    def __init__(self, ok=True):
        self.ok = ok
        self.saved = []
        self.updated = []
        self.closed = False

    def save_items(self, table, items):
        self.saved.append((table, list(items)))
        return self.ok

    def update_items(self, table, items, update_keys=tuple):
        self.updated.append((table, list(items), update_keys))
        return self.ok

    def close(self):
        self.closed = True


@pytest.fixture(autouse=True)
def buffer_settings(monkeypatch):
    monkeypatch.setattr(setting, "ITEM_PIPELINES", [CONSOLE_PIPELINE])
    monkeypatch.setattr(setting, "ITEM_FILTER_ENABLE", False)
    monkeypatch.setattr(setting, "ITEM_UPLOAD_BATCH_MAX_SIZE", 1000)
    monkeypatch.setattr(setting, "EXPORT_DATA_MAX_FAILED_TIMES", 10)
    monkeypatch.setattr(setting, "EXPORT_DATA_MAX_RETRY_TIMES", 10)
    monkeypatch.setattr(ItemBuffer, "dedup", None)
    redis_db = Mock(zexists=Mock(return_value=[1]))
    monkeypatch.setattr(ItemBuffer, "_ItemBuffer__redis_db", redis_db)
    return redis_db


@pytest.fixture
def redis_db(buffer_settings):
    return buffer_settings


def make_buffer(pipeline=None, redis_key="spider:key", task_table=None):
    buffer = ItemBuffer(redis_key, task_table=task_table)
    buffer._pipelines = [pipeline or FakePipeline()]
    return buffer


def make_item(table="goods", cls=Item, **kwargs):
    item = cls(**kwargs)
    item.table_name = table
    return item


def test_init_reads_setting():
    buffer = ItemBuffer("spider:key", task_table="task")

    assert buffer._table_request == "spider:key:z_requests"
    assert buffer._table_failed_items == "spider:key:s_failed_items"
    assert buffer._items_queue.maxsize == setting.ITEM_MAX_CACHED_COUNT
    assert [type(p).__name__ for p in buffer._pipelines] == ["ConsolePipeline"]
    assert buffer._have_mysql_pipeline is False
    assert buffer.is_adding_to_db() is False
    assert buffer.export_retry_times == buffer.export_falied_times == 0


def test_load_pipelines_rejects_non_pipeline(monkeypatch):
    monkeypatch.setattr(setting, "ITEM_PIPELINES", ["collections.OrderedDict"])

    with pytest.raises(ValueError, match="需继承"):
        ItemBuffer("spider:key")


def test_put_item_calls_pre_to_db_only_for_items():
    buffer = make_buffer()
    item = make_item(title="a")
    item.pre_to_db = Mock()
    callback = Mock()

    buffer.put_item(item)
    buffer.put_item(callback)

    item.pre_to_db.assert_called_once_with()
    assert buffer.get_items_count() == 2
    callback.assert_not_called()


def test_flush_routes_items_updates_callbacks_and_requests(redis_db):
    pipeline = FakePipeline()
    buffer = make_buffer(pipeline)
    update_item = make_item(cls=UpdateItem, id=2, title="b")
    update_item.update_key = "title"
    callback = Mock()

    buffer.put_item(make_item(id=1, title="a"))
    buffer.put_item(update_item)
    buffer.put_item(callback)
    buffer.put_item("request-1")
    buffer.flush()

    assert pipeline.saved == [("goods", [{"id": 1, "title": "a"}])]
    assert pipeline.updated == [("goods", [{"id": 2, "title": "b"}], ("title",))]
    callback.assert_called_once_with()
    redis_db.zrem.assert_called_once_with("spider:key:z_requests", ["request-1"])
    assert buffer.get_items_count() == 0
    assert buffer.is_adding_to_db() is False


def test_flush_groups_items_by_table():
    pipeline = FakePipeline()
    buffer = make_buffer(pipeline)

    for table, i in [("a", 1), ("b", 2), ("a", 3)]:
        buffer.put_item(make_item(table, id=i))
    buffer.flush()

    assert sorted(pipeline.saved) == [
        ("a", [{"id": 1}, {"id": 3}]),
        ("b", [{"id": 2}]),
    ]


def test_flush_splits_batches(monkeypatch):
    monkeypatch.setattr(setting, "ITEM_UPLOAD_BATCH_MAX_SIZE", 2)
    pipeline = FakePipeline()
    buffer = make_buffer(pipeline)

    for i in range(5):
        buffer.put_item(make_item(id=i))
    buffer.flush()

    assert [len(items) for _, items in pipeline.saved] == [2, 2, 1]


def test_item_pipelines_route_to_given_instances():
    global_pipeline = FakePipeline()
    item_pipeline = FakePipeline()
    buffer = make_buffer(global_pipeline)
    item = make_item(id=1)
    item.pipelines = [item_pipeline]

    buffer.put_item(item)
    buffer.flush()

    assert item_pipeline.saved == [("goods", [{"id": 1}])]
    assert global_pipeline.saved == []


def test_task_table_update_only_uses_mysql_pipeline():
    pipeline = FakePipeline()
    buffer = make_buffer(pipeline, task_table="task")
    mysql_pipeline = Mock(spec=MysqlPipeline)
    mysql_pipeline.update_items.return_value = True
    buffer._mysql_pipeline = mysql_pipeline
    item = make_item("task", cls=UpdateItem, id=1, state=1)
    item.update_key = ["state"]

    buffer.put_item(item)
    buffer.flush()

    assert pipeline.updated == []
    mysql_pipeline.update_items.assert_called_once_with(
        "task", [{"id": 1, "state": 1}], update_keys=["state"]
    )


def test_task_table_update_failure_counts_as_failure():
    buffer = make_buffer(task_table="task")
    buffer._mysql_pipeline = Mock(update_items=Mock(return_value=False))

    buffer.put_item(make_item("task", cls=UpdateItem, id=1))
    buffer.flush()

    assert buffer.export_falied_times == 1


def test_mysql_pipeline_is_lazy(monkeypatch):
    created = []
    monkeypatch.setattr(
        "feapder.buffer.item_buffer.tools.import_cls",
        lambda path: lambda: created.append(path) or "pipeline",
    )
    buffer = ItemBuffer.__new__(ItemBuffer)
    buffer._mysql_pipeline = None

    assert buffer.mysql_pipeline == "pipeline"
    assert buffer.mysql_pipeline == "pipeline"
    assert created == ["feapder.pipelines.mysql_pipeline.MysqlPipeline"]


def test_failed_export_skips_callbacks_and_retries(redis_db):
    buffer = make_buffer(FakePipeline(ok=False))
    callback = Mock()

    buffer.put_item(make_item(id=1))
    buffer.put_item(callback)
    buffer.put_item("request-1")
    buffer.flush()

    callback.assert_not_called()
    redis_db.zrem.assert_not_called()
    redis_db.zadd.assert_called_once_with("spider:key:z_requests", ["request-1"], 300)
    assert buffer.export_retry_times == 1
    assert buffer.export_falied_times == 1


def test_failed_export_over_retry_limit_records_failed_items(monkeypatch, redis_db):
    monkeypatch.setattr(setting, "EXPORT_DATA_MAX_RETRY_TIMES", 0)
    buffer = make_buffer(FakePipeline(ok=False))
    update_item = make_item(cls=UpdateItem, id=2)
    update_item.update_key = "id"

    buffer.put_item(make_item(id=1))
    buffer.put_item("request-1")
    buffer.flush()
    buffer.put_item(make_item(id=1))
    buffer.put_item(update_item)
    buffer.put_item("request-1")
    buffer.flush()

    redis_db.sadd.assert_called_once_with(
        "spider:key:s_failed_items",
        {
            "add": [{"table": "goods", "datas": [{"id": 1}]}],
            "update": [
                {"table": "goods", "datas": [{"id": 2}], "update_keys": ("id",)}
            ],
            "requests": ["request-1"],
        },
    )
    redis_db.zrem.assert_called_once_with("spider:key:z_requests", ["request-1"])
    assert buffer.export_retry_times == 0
    assert buffer.export_falied_times == 3


def test_air_spider_does_not_retry_or_record(monkeypatch, redis_db):
    monkeypatch.setattr(setting, "EXPORT_DATA_MAX_RETRY_TIMES", 0)
    buffer = ItemBuffer("air_spider", air_spider=True)
    buffer._pipelines = [FakePipeline(ok=False)]

    for _ in range(3):
        buffer.put_item(make_item(id=1))
        buffer.flush()

    redis_db.sadd.assert_not_called()
    assert buffer.export_retry_times == 0
    assert buffer.export_falied_times == 3


def test_callback_exception_is_logged(monkeypatch):
    log = Mock()
    monkeypatch.setattr("feapder.buffer.item_buffer.log", log)
    buffer = make_buffer()
    after = Mock()

    buffer.put_item(Mock(side_effect=RuntimeError("boom")))
    buffer.put_item(after)
    buffer.flush()

    log.exception.assert_called_once()
    after.assert_called_once_with()


def test_flush_logs_pipeline_exception(monkeypatch):
    log = Mock()
    monkeypatch.setattr("feapder.buffer.item_buffer.log", log)
    pipeline = FakePipeline()
    pipeline.save_items = Mock(side_effect=RuntimeError("boom"))
    buffer = make_buffer(pipeline)

    buffer.put_item(make_item(id=1))
    buffer.flush()

    log.exception.assert_called_once()
    assert buffer.get_items_count() == 0


def test_is_adding_to_db_during_export():
    states = []
    pipeline = FakePipeline()
    buffer = make_buffer(pipeline)
    pipeline.save_items = lambda table, items: states.append(buffer.is_adding_to_db())

    buffer.put_item(make_item(id=1))
    buffer.flush()

    assert states == [True]
    assert buffer.is_adding_to_db() is False


@pytest.fixture
def lite_dedup(monkeypatch):
    monkeypatch.setattr(setting, "ITEM_FILTER_ENABLE", True)
    monkeypatch.setattr(
        setting, "ITEM_FILTER_SETTING", {"filter_type": Dedup.LiteFilter}
    )


def test_dedup_is_created_once_per_class(lite_dedup):
    first = ItemBuffer("spider:key")
    second = ItemBuffer("spider:key")

    assert isinstance(ItemBuffer.dedup, Dedup)
    assert first.dedup is second.dedup


def test_dedup_skips_items_already_exported(lite_dedup):
    pipeline = FakePipeline()
    buffer = make_buffer(pipeline)

    buffer.put_item(make_item(id=1))
    buffer.flush()
    buffer.put_item(make_item(id=1))
    buffer.put_item(make_item(id=2))
    buffer.flush()

    assert pipeline.saved == [("goods", [{"id": 1}]), ("goods", [{"id": 2}])]


def test_dedup_not_recorded_when_export_fails(lite_dedup):
    pipeline = FakePipeline(ok=False)
    buffer = make_buffer(pipeline)

    buffer.put_item(make_item(id=1))
    buffer.flush()
    pipeline.ok = True
    buffer.put_item(make_item(id=1))
    buffer.flush()

    assert pipeline.saved == [("goods", [{"id": 1}])] * 2


def test_metric_datas_emits_counters(monkeypatch):
    emit = Mock()
    monkeypatch.setattr("feapder.buffer.item_buffer.metrics.emit_counter", emit)
    buffer = make_buffer()

    buffer.metric_datas("goods", [{"a": 1, "b": ""}, {"a": 0, "b": "x"}])

    assert [(*c.args, c.kwargs["classify"]) for c in emit.call_args_list] == [
        ("a", 1, "goods"),
        ("b", 0, "goods"),
        ("a", 0, "goods"),
        ("b", 1, "goods"),
        ("total count", 2, "goods"),
    ]


def test_close_ignores_pipeline_errors():
    bad = FakePipeline()
    bad.close = Mock(side_effect=RuntimeError("boom"))
    good = FakePipeline()
    buffer = make_buffer()
    buffer._pipelines = [bad, good]

    buffer.close()

    assert good.closed is True


def test_run_flushes_until_stopped(monkeypatch):
    monkeypatch.setattr(setting, "ITEM_UPLOAD_INTERVAL", 0.01)
    pipeline = FakePipeline()
    buffer = make_buffer(pipeline)
    buffer.daemon = True
    buffer.put_item(make_item(id=1))

    buffer.start()
    deadline = time.time() + 5
    while not pipeline.saved and time.time() < deadline:
        time.sleep(0.01)
    buffer.stop()
    while not pipeline.closed and time.time() < deadline:
        time.sleep(0.01)

    assert pipeline.saved == [("goods", [{"id": 1}])]
    assert pipeline.closed is True
