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
