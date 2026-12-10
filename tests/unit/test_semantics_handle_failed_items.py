import feapder.core.handle_failed_items as handle_failed_items
from feapder.core.handle_failed_items import HandleFailedItems


class FakeRedisDB:
    def __init__(self):
        self.removed = []

    def srem(self, table, values):
        self.removed.append((table, values))


class DeferredItemBuffer:
    """flush 时不执行回调，模拟入库线程稍后才回调。"""

    def __init__(self):
        self.callbacks = []

    def put_item(self, item):
        if callable(item):
            self.callbacks.append(item)

    def flush(self):
        pass


def test_deferred_delete_callbacks_remove_their_own_record(monkeypatch):
    redis_db = FakeRedisDB()
    monkeypatch.setattr(handle_failed_items, "RedisDB", lambda: redis_db)
    item_buffer = DeferredItemBuffer()
    handler = HandleFailedItems("spider", item_buffer=item_buffer)
    first = str({"add": [], "update": []})
    second = str({"add": [], "update": [], "n": 2})
    batches = [[first, second], []]
    monkeypatch.setattr(handler, "get_failed_items", lambda: batches.pop(0))

    handler.reput_failed_items_to_db()
    for callback in item_buffer.callbacks:
        callback()

    table = "spider:s_failed_items"
    assert redis_db.removed == [(table, first), (table, second)]
