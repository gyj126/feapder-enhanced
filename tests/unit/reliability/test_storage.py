"""增强版兼容性与可靠性探针，断言表示期望行为。"""

from __future__ import annotations

from contextlib import suppress
from unittest.mock import Mock

import pytest

from feapder import BaseParser, Item, Request, Response, setting
from feapder.buffer.item_buffer import ItemBuffer
from feapder.core.parser_control import ParserControl
from feapder.db.mysqldb import MysqlDB
from feapder.pipelines.mysql_pipeline import MysqlPipeline


def test_no_ack_after_failed_batch_at_boundary(monkeypatch):
    monkeypatch.setattr(setting, "ITEM_UPLOAD_BATCH_MAX_SIZE", 1)
    buffer = ItemBuffer("demo")
    pipeline = Mock()
    pipeline.save_items.return_value = False
    buffer._pipelines = [pipeline]
    buffer.put_item(Item(value=1))
    buffer.put_item("request-raw")
    buffer.flush()
    assert pipeline.save_items.called
    buffer.redis_db.zrem.assert_not_called()


def test_no_mysql_success_after_failed_commit():
    db = MysqlDB.__new__(MysqlDB)
    conn, cursor = Mock(), Mock()
    cursor.executemany.return_value = 1
    conn.commit.side_effect = OSError("simulated commit failure")
    db.get_connection = Mock(return_value=(conn, cursor))
    pipeline = MysqlPipeline()
    pipeline._to_db = db
    assert not pipeline.save_items("demo", [{"value": 1}])


def test_debug_then_normal_does_not_delete_live_keys(monkeypatch):
    from feapder.core import scheduler
    from feapder.core.spiders.spider import DebugSpider, Spider

    for name in ("RequestBuffer", "Collector"):
        monkeypatch.setattr(scheduler, name, Mock())
    monkeypatch.setattr(scheduler.Scheduler, "reset_task", Mock())
    for name in DebugSpider.__debug_custom_setting__:
        monkeypatch.setattr(setting, name, getattr(setting, name, None), raising=False)
    monkeypatch.setattr(setting, "DELETE_KEYS", [])
    monkeypatch.setattr(Request, "cached_redis_key", None)
    monkeypatch.setattr(Request, "cached_expire_time", 1200)
    store = Mock()
    store.getkeys.side_effect = lambda pattern: (
        ["live:z_requests"] if pattern == "live*" else []
    )
    monkeypatch.setattr(scheduler, "RedisDB", Mock(return_value=store))
    with pytest.warns(Warning, match="debug"):
        DebugSpider(redis_key="demo", request=Request("http://localhost/"))
    store.reset_mock()
    normal = Spider(redis_key="live")
    assert (store.clear.call_count, normal._item_buffer._pipelines) == (0, [])


def test_failed_item_cleanup_follows_success(monkeypatch):
    from feapder.buffer import request_buffer

    class Demo(BaseParser):
        def failed_request(self, request, response, e):
            yield Item(value="xxx")
            yield cleanup

    cleanup = Mock()
    monkeypatch.setattr(request_buffer, "RedisDB", Mock())
    items = ItemBuffer("demo")
    pipeline = Mock()
    pipeline.save_items.return_value = False
    items._pipelines = [pipeline]
    requests = request_buffer.RequestBuffer("demo")
    control = ParserControl(Mock(), "demo", requests, items)
    parser = Demo()
    control.add_parser(parser)
    request = Request(
        "http://localhost/", parser_name=parser.name, validate=lambda req, resp: False
    )
    monkeypatch.setattr(
        Request, "get_response", Mock(return_value=Response.from_text("x"))
    )
    control.deal_request({"request_obj": request, "request_redis": "raw"})
    requests.flush()
    items.flush()
    assert pipeline.save_items.called
    cleanup.assert_not_called()


def test_failed_store_error_does_not_ack(monkeypatch):
    from redis.exceptions import ConnectionError as RedisConnectionError

    from feapder.buffer import request_buffer

    class Demo(BaseParser):
        def validate(self, request, response):
            return False

    monkeypatch.setattr(request_buffer, "RedisDB", Mock())
    monkeypatch.setattr(
        Request, "get_response", Mock(return_value=Response.from_text("x"))
    )
    buffer = request_buffer.RequestBuffer("demo")
    buffer._db.zadd.side_effect = RedisConnectionError("unavailable")
    parser = Demo()
    control = ParserControl(Mock(), "demo", buffer, Mock())
    control.add_parser(parser)
    request = Request("http://localhost/", parser_name=parser.name)
    # 写入失败可上抛并保留原请求。
    with suppress(RedisConnectionError):
        control.deal_request(
            {"request_obj": request, "request_redis": str(request.to_dict)}
        )
    assert buffer._db.zadd.called
    buffer.flush()
    buffer._db.zrem.assert_not_called()


@pytest.mark.parametrize("name", ["add", "add_batch", "update", "delete", "execute"])
def test_unknown_commit_rolls_back_and_closes(name):
    db = MysqlDB.__new__(MysqlDB)
    conn, cursor = Mock(), Mock()
    db.get_connection = Mock(return_value=(conn, cursor))
    conn.commit.side_effect = OSError("unknown")
    args = ("sql", [[1]]) if name == "add_batch" else ("sql",)
    assert getattr(db, name)(*args) is None
    conn.rollback.assert_called_once()
    cursor.close.assert_called_once()
    conn.close.assert_called_once()


@pytest.mark.parametrize("size", [1, 2, 1000])
def test_delivery_keeps_failed_parent_and_acks_independent_request(monkeypatch, size):
    from feapder.buffer import request_buffer

    class Demo(BaseParser):
        def parse(self, request, response):
            for _ in range(3):
                item = Item(value=1)
                item.table_name = request.table
                yield item
            yield request.finished

    monkeypatch.setattr(setting, "ITEM_UPLOAD_BATCH_MAX_SIZE", size)
    monkeypatch.setattr(request_buffer, "RedisDB", Mock())
    requests = request_buffer.RequestBuffer("demo")
    items = ItemBuffer("demo")
    pipeline = Mock()
    pipeline.save_items.side_effect = lambda table, data: table != "broken"
    items._pipelines = [pipeline]
    control = ParserControl(Mock(), "demo", requests, items)
    parser = Demo()
    control.add_parser(parser)
    bad, good = Mock(), Mock()
    for table, cb in [("broken", bad), ("healthy", good)]:
        request = Request(
            "http://localhost/",
            auto_request=False,
            parser_name=parser.name,
            table=table,
            finished=cb,
        )
        control.deal_request({"request_obj": request, "request_redis": table})
    requests.flush()
    items.flush()
    requests.flush()
    bad.assert_not_called()
    good.assert_called_once()


def test_task_update_waits_for_sibling_writes(monkeypatch):
    from feapder import UpdateItem
    from feapder.buffer import request_buffer

    monkeypatch.setattr(request_buffer, "RedisDB", Mock())
    monkeypatch.setattr(setting, "ITEM_UPLOAD_BATCH_MAX_SIZE", 1)
    requests = request_buffer.RequestBuffer("demo")
    items = ItemBuffer("demo", task_table="jobs")
    items._mysql_pipeline = Mock()
    items._pipelines = [Mock(save_items=Mock(return_value=False))]
    task = UpdateItem(id=1, state=1)
    task.table_name = "jobs"
    with requests.delivery("raw", None).producing():
        items.put_item(task)
        items.put_item(Item(value="data"))
    items.flush()
    items._mysql_pipeline.update_items.assert_not_called()


def test_replay_malformed_record_is_retained(monkeypatch):
    from feapder.core.handle_failed_requests import HandleFailedRequests

    handler = HandleFailedRequests.__new__(HandleFailedRequests)
    handler._table_failed_request = "demo"
    handler._redisdb = Mock()
    handler._redisdb.zget.return_value = ["dict(url='x')"]
    handler.reput_failed_requests_to_requests()
    handler._redisdb.zrem.assert_not_called()
    assert handler._redisdb.zget.call_args.kwargs["is_pop"] is False


def test_custom_pipeline_error_counts_failure(monkeypatch):
    from feapder.buffer import request_buffer

    class PipelineError(Exception):
        pass

    monkeypatch.setattr(request_buffer, "RedisDB", Mock())
    requests = request_buffer.RequestBuffer("demo")
    requests._db.get_redis_obj.return_value.zscore.return_value = 12
    items = ItemBuffer("demo")
    items._pipelines = [Mock(save_items=Mock(side_effect=PipelineError("down")))]
    monkeypatch.setattr(setting, "EXPORT_DATA_MAX_RETRY_TIMES", 0)
    with requests.delivery(str(Request("http://localhost/").to_dict), 12).producing():
        items.put_item(Item(value=1))
    items.flush()
    requests._db.zadd.assert_called_once()
    assert items.export_falied_times == 1


def test_read_during_replay_cannot_replace_acknowledgement():
    from feapder.core.handle_failed_requests import HandleFailedRequests

    handler = HandleFailedRequests.__new__(HandleFailedRequests)
    handler._table_failed_request = "demo"
    handler._redisdb = Mock()
    first = "{'url': 'http://localhost/first'}"
    second = "{'url': 'http://localhost/second'}"
    handler._redisdb.zget.side_effect = [[first], [second], []]
    handler._request_buffer = Mock()
    handler._request_buffer.flush.side_effect = lambda: handler.get_failed_requests(
        is_pop=False
    )
    handler._request_buffer.get_requests_count.return_value = 0
    handler.reput_failed_requests_to_requests()
    handler._redisdb.zrem.assert_called_once_with("demo", [first])


def test_batch_error_rolls_back_without_implicit_replay():
    db = MysqlDB.__new__(MysqlDB)
    conn, cursor = Mock(), Mock()
    db.get_connection = Mock(return_value=(conn, cursor))
    events = []
    conn.begin.side_effect = lambda: events.append("begin")
    conn.rollback.side_effect = lambda: events.append("rollback")

    def reject(sql, rows):
        events.append("write")
        raise RuntimeError("bad row")

    cursor.executemany.side_effect = reject
    assert db.add_batch("INSERT INTO jobs VALUES (%s)", [[1], [2]]) is None
    assert events == ["begin", "write", "rollback"]
    conn.commit.assert_not_called()
    conn.close.assert_called_once()
