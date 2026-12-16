"""FileSpider 在真实 Redis 上的进度记账、结果组装与收尾清理集成测试。"""

from __future__ import annotations

import pytest

from feapder.core.spiders.file_spider import FileSpider, FileTaskStats
from feapder.network.item import Item
from feapder.network.request import Request
from feapder.utils.perfect_dict import PerfectDict

pytestmark = pytest.mark.integration

REDIS_KEY = "file_flow_test"
PROGRESS_KEY = f"{REDIS_KEY}:h_file_progress:1"
RESULT_KEY = f"{REDIS_KEY}:h_file_result:1"
DUP_KEY = f"{REDIS_KEY}:h_file_dup:1"


class FakeBuffer:
    def __init__(self):
        self.requests = []
        self.items = []

    def put_request(self, request):
        self.requests.append(request)

    def put_item(self, item):
        self.items.append(item)

    def get_items_count(self):
        return len(self.items)

    def flush(self):
        return None


class FakeResponse:
    url = "https://cdn.example.com/x"

    def iter_content(self, chunk_size=None):
        return iter([b"data"])


class FlowSpider(FileSpider):
    def __init__(self, redis_db, produced):
        """跳过调度器初始化，只接入真实 Redis 与 Lua 脚本。"""
        self._redis_key = REDIS_KEY
        self._redisdb = redis_db
        self._save_dir = "/tmp/feapder"
        self._file_dedup = None
        self._dedup_key_overridden = False
        self._request_buffer = FakeBuffer()
        self._item_buffer = FakeBuffer()
        self._lua_record_and_check_sha = redis_db._redis.script_load(
            self._LUA_RECORD_AND_CHECK
        )
        self._produced = produced
        self.done_calls = []
        self.failed_calls = []

    def start_requests(self, task):
        yield from self._produced

    def process_file(self, request, response):
        return None

    def on_file_failed(self, request, error):
        self.failed_calls.append(request.index)

    def on_task_all_done(self, task, result, stats):
        self.done_calls.append((result, stats))
        yield Item(task_id=task.id)


def init_progress(redis_db, total, run_id="rid"):
    redis_db._redis.hset(
        PROGRESS_KEY,
        mapping={
            "total": total,
            "success": 0,
            "fail": 0,
            "skipped": 0,
            "dup": 0,
            "run_id": run_id,
        },
    )


def record(spider, field, index, value="", run_id="rid"):
    return spider.record_and_check_done(
        PROGRESS_KEY, RESULT_KEY, field, str(index), value, run_id
    )


def test_lua_counts_idempotently_and_reports_done_once(redis_db):
    spider = FlowSpider(redis_db, [])
    init_progress(redis_db, total=2)

    assert record(spider, "success", 0, "a") == (0, 2, 1, 0, 0, 0)
    assert record(spider, "success", 0, "b") == (0, 2, 1, 0, 0, 0)
    assert record(spider, "fail", 1) == (1, 2, 1, 1, 0, 0)
    assert record(spider, "fail", 1) == (0, 2, 1, 1, 0, 0)
    assert redis_db._redis.hgetall(RESULT_KEY) == {"0": "a", "1": ""}
    assert 0 < redis_db._redis.ttl(RESULT_KEY) <= 86400


@pytest.mark.parametrize(
    ("init", "run_id"),
    [(False, "rid"), (True, "other")],
)
def test_lua_rejects_stale_callbacks(redis_db, init, run_id):
    spider = FlowSpider(redis_db, [])
    if init:
        init_progress(redis_db, total=1)

    assert record(spider, "success", 0, "a", run_id=run_id) == (-1, 0, 0, 0, 0, 0)
    assert redis_db._redis.exists(RESULT_KEY) == 0


def test_record_reloads_script_after_flush(redis_db):
    spider = FlowSpider(redis_db, [])
    init_progress(redis_db, total=1)
    redis_db._redis.script_flush()

    assert record(spider, "success", 0, "a") == (1, 1, 1, 0, 0, 0)


def test_full_flow_assembles_results_with_dup_and_cleans_up(redis_db):
    task = PerfectDict(_dict={"id": 1})
    produced = [
        Request("https://cdn.example.com/a.pdf", is_file_download=True),
        Request("https://cdn.example.com/b.pdf", is_file_download=True),
        Request("https://cdn.example.com/a.pdf", is_file_download=True),
        Request(""),
    ]
    spider = FlowSpider(redis_db, produced)
    for request in produced:
        request.callback = spider.save_file

    spider._dispatch_one_task(spider, task)

    first, second = spider._request_buffer.requests
    assert (first.index, second.index) == (0, 1)
    assert redis_db._redis.hgetall(DUP_KEY) == {"2": "0"}
    assert redis_db._redis.hget(PROGRESS_KEY, "skipped") == "1"

    assert list(spider.save_file(first, FakeResponse())) == []
    produced_done = list(spider.failed_request(second, None, Exception("timeout")))

    assert spider.failed_calls == [1]
    result, stats = spider.done_calls[0]
    assert result == [first.file_path, None, first.file_path, None]
    assert stats == FileTaskStats(success=1, fail=1, skipped=1, dup=1, total=4)
    item, cleanup, original = produced_done
    assert isinstance(item, Item)
    assert original is second
    cleanup()
    assert redis_db._redis.exists(PROGRESS_KEY, RESULT_KEY, DUP_KEY) == 0


def test_all_skipped_task_finishes_at_dispatch(redis_db):
    task = PerfectDict(_dict={"id": 1})
    spider = FlowSpider(redis_db, [Request(" ")])

    spider._dispatch_one_task(spider, task)

    assert spider.done_calls == [([None], FileTaskStats(skipped=1, total=1))]
    assert spider._request_buffer.requests == []
    assert redis_db._redis.exists(PROGRESS_KEY) == 1
    spider._item_buffer.items[-1]()
    assert redis_db._redis.exists(PROGRESS_KEY, RESULT_KEY, DUP_KEY) == 0


def test_stale_cleanup_preserves_new_run(redis_db):
    spider = FlowSpider(redis_db, [])
    init_progress(redis_db, 1, run_id="current")
    redis_db._redis.hset(RESULT_KEY, "0", "complete")
    redis_db._redis.hset(DUP_KEY, "1", "0")
    spider._cleanup_task_redis(1, "previous")
    assert redis_db._redis.exists(PROGRESS_KEY, RESULT_KEY, DUP_KEY) == 3
    spider._cleanup_task_redis(1, "current")
    assert redis_db._redis.exists(PROGRESS_KEY, RESULT_KEY, DUP_KEY) == 0


def test_redispatch_during_stream_cannot_publish(redis_db, tmp_path):
    from feapder.core.spiders.file_spider import _SlotPlan

    spider = FlowSpider(redis_db, [])
    init_progress(redis_db, 1)
    path = tmp_path / "file"
    request = Request(task_id=1, index=0, run_id="rid", file_path=str(path))

    class Interrupted:
        def iter_content(self, chunk_size=None):
            yield b"before"
            spider._write_initial_state(1, _SlotPlan("next", 1))
            path.write_bytes(b"current")
            yield b"after"

    FileSpider.process_file(spider, request, Interrupted())
    assert path.read_bytes() == b"current"
    assert list(tmp_path.iterdir()) == [path]


def test_finalization_replays_after_pipeline_failure(redis_db, monkeypatch):
    from unittest.mock import Mock

    from feapder import setting
    from feapder.buffer.item_buffer import ItemBuffer
    from feapder.buffer.request_buffer import RequestBuffer
    from feapder.core.collector import Collector
    from feapder.core.parser_control import ParserControl
    from feapder.core.spiders.file_spider import _SlotPlan

    for key, value in {
        "ITEM_PIPELINES": [],
        "ITEM_FILTER_ENABLE": False,
        "REQUEST_FILTER_ENABLE": False,
        "SPIDER_SLEEP_TIME": 0,
        "EXPORT_DATA_MAX_RETRY_TIMES": 1,
        "ITEM_UPLOAD_BATCH_MAX_SIZE": 1,
    }.items():
        monkeypatch.setattr(setting, key, value)
    spider = FlowSpider(redis_db, [])
    spider._request_buffer = requests = RequestBuffer(REDIS_KEY)
    spider._item_buffer = items = ItemBuffer(REDIS_KEY)
    pipeline = Mock()
    pipeline.save_items.side_effect = [False, True]
    items._pipelines = [pipeline]
    collector = Collector(REDIS_KEY)
    control = ParserControl(collector, REDIS_KEY, requests, items)
    control.add_parser(spider)
    plan = _SlotPlan("current", 1, skipped_count=1, result_mapping={"0": ""})
    spider._write_initial_state(1, plan)
    spider._finish_without_download(PerfectDict(id=1), plan)
    requests.flush()
    for attempt in (1, 2):
        collector._Collector__input_data()
        work = collector.get_request()
        assert work["request_obj"].callback == "_finalize_files"
        control.deal_request(work)
        requests.flush()
        assert redis_db._redis.exists(PROGRESS_KEY)
        items.flush()
        requests.flush()
        assert redis_db._redis.exists(PROGRESS_KEY) == 2 - attempt
        assert redis_db.zget_count(REDIS_KEY + ":z_requests") == 2 - attempt
    assert len(spider.done_calls) == 2
    assert pipeline.save_items.call_count == 2


def test_lost_publish_token_cannot_replace_file(redis_db, tmp_path, monkeypatch):
    from redis.exceptions import LockNotOwnedError

    spider = FlowSpider(redis_db, [])
    init_progress(redis_db, 1)
    path = tmp_path / "file"
    path.write_bytes(b"current")
    request = Request(task_id=1, index=0, run_id="rid", file_path=str(path))
    client = redis_db.get_redis_obj()
    evaluate = client.eval

    def after_takeover(script, numkeys, *keys_and_args):
        if numkeys == 2 and keys_and_args[0] == PROGRESS_KEY + ":publish":
            client.set(keys_and_args[0], "next-owner", ex=60)
        return evaluate(script, numkeys, *keys_and_args)

    monkeypatch.setattr(client, "eval", after_takeover)
    with pytest.raises((LockNotOwnedError, RuntimeError)):
        FileSpider.process_file(spider, request, FakeResponse())
    assert client.get(PROGRESS_KEY + ":publish") == "next-owner"
    assert path.read_bytes() == b"current"
    assert list(tmp_path.iterdir()) == [path]
