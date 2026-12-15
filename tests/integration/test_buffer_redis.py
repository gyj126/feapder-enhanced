import pytest

import feapder.setting as setting
from feapder.buffer.item_buffer import ItemBuffer
from feapder.buffer.request_buffer import RequestBuffer
from feapder.network.item import Item
from feapder.network.request import Request
from feapder.pipelines import BasePipeline

pytestmark = pytest.mark.integration


class FailingPipeline(BasePipeline):
    def save_items(self, table, items):
        return False


@pytest.fixture(autouse=True)
def buffer_settings(monkeypatch, redis_db):
    monkeypatch.setattr(setting, "REQUEST_FILTER_ENABLE", False)
    monkeypatch.setattr(setting, "ITEM_FILTER_ENABLE", False)
    monkeypatch.setattr(
        setting,
        "ITEM_PIPELINES",
        ["feapder.pipelines.console_pipeline.ConsolePipeline"],
    )
    monkeypatch.setattr(setting, "EXPORT_DATA_MAX_RETRY_TIMES", 0)
    monkeypatch.setattr(RequestBuffer, "dedup", None)
    monkeypatch.setattr(ItemBuffer, "dedup", None)
    monkeypatch.setattr(ItemBuffer, "_ItemBuffer__redis_db", None)


def test_request_buffer_flushes_to_sorted_set(redis_db):
    buffer = RequestBuffer("it")
    low = Request("http://localhost/low", priority=10)
    high = Request("http://localhost/high", priority=1)

    buffer.put_request(low)
    buffer.put_request(high)
    buffer.flush()

    assert redis_db.zget("it:z_requests", count=2, is_pop=False) == [
        str(high.to_dict),
        str(low.to_dict),
    ]
    assert redis_db.zget_count("it:z_requests") == 2


def test_request_buffer_deletes_done_requests(redis_db):
    buffer = RequestBuffer("it")
    request = Request("http://localhost/a")
    buffer.put_request(request)
    buffer.flush()

    buffer.put_del_request(str(request.to_dict))
    buffer.flush()

    assert redis_db.zget_count("it:z_requests") == 0


def test_request_buffer_put_failed_request(redis_db):
    buffer = RequestBuffer("it")

    buffer.put_failed_request(Request("http://localhost/a", priority=3))

    assert redis_db.zget_count("it:z_failed_requests") == 1


def test_item_buffer_success_removes_request(redis_db):
    redis_db.zadd("it:z_requests", "request-1", 0)
    buffer = ItemBuffer("it")
    item = Item(id=1)
    item.table_name = "goods"

    buffer.put_item(item)
    buffer.put_item("request-1")
    buffer.flush()

    assert redis_db.zget_count("it:z_requests") == 0


def test_item_buffer_records_failed_items(redis_db):
    redis_db.zadd("it:z_requests", "request-1", 0)
    buffer = ItemBuffer("it")
    buffer._pipelines = [FailingPipeline()]
    item = Item(id=1)
    item.table_name = "goods"

    buffer.put_item(item)
    buffer.put_item("request-1")
    buffer.flush()

    assert redis_db.zget_count("it:z_requests", 300, 300) == 1
    assert redis_db.sget("it:s_failed_items", is_pop=False) == []
    buffer.put_item(item)
    buffer.put_item("request-1")
    buffer.flush()

    assert redis_db.sget("it:s_failed_items", count=10, is_pop=False) == [
        str(
            {
                "add": [{"table": "goods", "datas": [{"id": 1}]}],
                "update": [],
                "requests": ["request-1"],
            }
        )
    ]
    assert redis_db.zget_count("it:z_requests") == 0


@pytest.mark.parametrize("failed", [True, False])
def test_expired_lease_cannot_remove_new_work(redis_db, failed, monkeypatch):
    from feapder.core.collector import Collector

    monkeypatch.setattr(setting, "EXPORT_DATA_MAX_RETRY_TIMES", 2)
    buffer = RequestBuffer("it")
    raw = str(Request("http://localhost/").to_dict)
    redis_db.zadd("it:z_requests", raw, 300)
    collector = Collector("it")
    collector._Collector__input_data()
    work = collector.get_request()
    redis_db.zadd("it:z_requests", raw, work["lease"] + 30)
    owner = buffer.delivery(raw, work["lease"])
    owner.complete(success=not failed)
    buffer.flush()
    assert (
        redis_db.zget_count("it:z_requests", work["lease"] + 30, work["lease"] + 30)
        == 1
    )
    assert redis_db.zget_count("it:z_requests") == 1


def test_export_retry_survives_new_worker(redis_db, monkeypatch):
    from feapder.core.collector import Collector

    monkeypatch.setattr(setting, "EXPORT_DATA_MAX_RETRY_TIMES", 1)
    raw = str(Request("http://localhost/").to_dict)
    redis_db.zadd("it:z_requests", raw, 300)
    for attempt in (1, 2):
        collector = Collector("it")
        collector._Collector__input_data()
        work = collector.get_request()
        buffer = RequestBuffer("it")
        assert work["request_obj"].to_dict == Request("http://localhost/").to_dict
        buffer.delivery(work["request_redis"], work["lease"]).complete(success=False)
        buffer.flush()
        assert redis_db.zget_count("it:z_requests") == 2 - attempt
    assert redis_db.zget("it:z_failed_requests") == [raw]


def _claim_then_exit(address):
    import os

    from feapder.core.collector import Collector

    setting.REDISDB_IP_PORTS = address
    setting.REDISDB_USER_PASS = None
    setting.REDISDB_DB = 0
    collector = Collector("it")
    collector._Collector__input_data()
    assert collector.get_request()
    os._exit(9)


def test_process_exit_then_reclaim(redis_db, monkeypatch):
    import multiprocessing

    from feapder.core import collector

    raw = str(Request("http://localhost/").to_dict)
    redis_db.zadd("it:z_requests", raw, 300)
    process = multiprocessing.get_context("spawn").Process(
        target=_claim_then_exit, args=(setting.REDISDB_IP_PORTS,)
    )
    process.start()
    process.join(timeout=20)
    if process.is_alive():
        process.terminate()
        process.join()
    assert process.exitcode == 9
    score = redis_db.get_redis_obj().zscore("it:z_requests", raw)
    assert score > 300
    monkeypatch.setattr(collector, "now", lambda: score + 1)
    worker = collector.Collector("it")
    worker._Collector__input_data()
    work = worker.get_request()
    assert work["request_redis"] == raw
    queue = RequestBuffer("it")
    queue.delivery(raw, work["lease"]).complete()
    queue.flush()
    assert not redis_db.zget_count("it:z_requests")


def test_redis_error_between_output_and_ack(redis_db, monkeypatch):
    from unittest.mock import Mock

    from redis.exceptions import ConnectionError as RedisConnectionError

    queue = RequestBuffer("it")
    parent = str(Request("http://localhost/parent").to_dict)
    redis_db.zadd("it:z_requests", parent, 999)
    child = Request("http://localhost/child")
    with queue.delivery(parent, 999).producing():
        queue.put_request(child)
    with monkeypatch.context() as patch:
        patch.setattr(
            queue._db, "zadd", Mock(side_effect=RedisConnectionError("offline"))
        )
        queue.flush()
        assert redis_db.zget("it:z_requests", is_pop=False) == [parent]
    queue.flush()
    assert redis_db.zget("it:z_requests", is_pop=False) == [str(child.to_dict)]


def test_interleaved_sync_children_and_two_pipelines(redis_db, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier
    from unittest.mock import Mock

    from feapder import BaseParser
    from feapder.core.parser_control import ParserControl

    barrier = Barrier(2)

    class Parser(BaseParser):
        def parse(self, request, response):
            yield Request(
                "http://localhost/child",
                auto_request=False,
                request_sync=True,
                callback=self.child,
                table=request.table,
            )
            barrier.wait(timeout=5)
            yield Item(title="common")

        def child(self, request, response):
            item = Item(title="child")
            item.table_name = request.table
            yield item

    monkeypatch.setattr(setting, "SPIDER_SLEEP_TIME", 0)
    monkeypatch.setattr(setting, "ITEM_UPLOAD_BATCH_MAX_SIZE", 1)
    parser = Parser()
    requests = RequestBuffer("it")
    items = ItemBuffer("it")
    first, second = Mock(), Mock()
    second.save_items.side_effect = lambda table, data: table != "failed"
    items._pipelines = [first, second]
    control = ParserControl(Mock(), "it", requests, items)
    control.add_parser(parser)

    def run(table):
        req = Request(
            "http://localhost/",
            parser_name=parser.name,
            auto_request=False,
            table=table,
        )
        raw = str(req.to_dict)
        redis_db.zadd("it:z_requests", raw, 998)
        control.deal_request({"request_obj": req, "request_redis": raw, "lease": 998})
        return raw

    with ThreadPoolExecutor(2) as pool:
        failed, success = pool.map(run, ["failed", "ok"])
    requests.flush()
    assert redis_db.zget_count("it:z_requests") == 2
    items.flush()
    requests.flush()
    assert first.save_items.call_count == second.save_items.call_count == 4
    assert not redis_db.zget_count("it:z_requests")
    assert redis_db.zget("it:z_failed_requests") == [failed]
    assert success != failed
