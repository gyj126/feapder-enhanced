import pytest

from feapder.core.handle_failed_items import HandleFailedItems
from feapder.core.handle_failed_requests import HandleFailedRequests
from feapder.network.item import Item, UpdateItem
from feapder.network.request import Request

pytestmark = pytest.mark.integration


class FakeItemBuffer:
    """模拟 ItemBuffer：flush 时视为入库成功并执行回调。"""

    def __init__(self):
        self.items = []
        self.closed = False
        self._pending_callbacks = []

    def put_item(self, item):
        if callable(item):
            self._pending_callbacks.append(item)
        else:
            self.items.append(item)

    def flush(self):
        while self._pending_callbacks:
            self._pending_callbacks.pop(0)()

    def close(self):
        self.closed = True


def test_failed_requests_are_requeued_with_retry_reset(redis_db):
    failed = Request("https://example.com/failed", retry_times=5, priority=100)
    redis_db.zadd("core_failed:z_failed_requests", str(failed.to_dict), 100)

    handler = HandleFailedRequests("core_failed:z_failed_requests")
    handler.reput_failed_requests_to_requests()

    assert redis_db.zget_count("core_failed:z_failed_requests") == 0
    (request_str,) = redis_db.zget("core_failed:z_requests", is_pop=False)
    request = Request.from_dict(eval(request_str))
    assert request.url == "https://example.com/failed"
    assert request.retry_times == 0


def test_get_failed_requests_pops_dicts(redis_db):
    failed = Request("https://example.com/failed")
    redis_db.zadd("core_failed:z_failed_requests", str(failed.to_dict), 300)

    handler = HandleFailedRequests("core_failed")

    assert handler.get_failed_requests() == [failed.to_dict]
    assert handler.get_failed_requests() == []


def test_failed_items_are_reexported_and_removed(redis_db):
    table = "core_failed:s_failed_items"
    data = {
        "add": [{"table": "news", "datas": [{"title": "a"}, {"title": "b"}]}],
        "update": [
            {
                "table": "news",
                "datas": [{"id": 1, "title": "c"}],
                "update_keys": ("title",),
            }
        ],
    }
    redis_db.sadd(table, str(data))
    item_buffer = FakeItemBuffer()

    handler = HandleFailedItems("core_failed:s_failed_items", item_buffer=item_buffer)
    assert handler.get_failed_items() == [str(data)]
    handler.reput_failed_items_to_db()

    adds = [item for item in item_buffer.items if not isinstance(item, UpdateItem)]
    updates = [item for item in item_buffer.items if isinstance(item, UpdateItem)]
    assert all(isinstance(item, Item) for item in adds)
    assert [item.to_dict for item in adds] == [{"title": "a"}, {"title": "b"}]
    assert [item.table_name for item in item_buffer.items] == ["news"] * 3
    assert updates[0].to_dict == {"id": 1, "title": "c"}
    assert updates[0].update_key == ("title",)
    assert redis_db.sget_count(table) == 0

    handler.close()
    assert item_buffer.closed is True


def test_no_failed_items(redis_db):
    item_buffer = FakeItemBuffer()

    HandleFailedItems("core_failed", item_buffer=item_buffer).reput_failed_items_to_db()

    assert item_buffer.items == []
