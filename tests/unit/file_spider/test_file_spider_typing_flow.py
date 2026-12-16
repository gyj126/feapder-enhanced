"""FileSpider 进度记账、失败回调、统计与 DebugFileSpider 的单元测试。

不依赖 Redis/MySQL/网络，record_and_check_done 用桩替换；Lua 脚本的真实行为见
tests/integration/test_file_spider_flow.py。
"""

from __future__ import annotations

import hashlib
import os
from types import SimpleNamespace

import pytest

import feapder.core.spiders.file_spider as file_spider_module
import feapder.setting as setting
from feapder.core.spiders.file_spider import (
    DebugFileSpider,
    FileSpider,
    FileTaskStats,
)
from feapder.core.spiders.task_spider import TaskSpider
from feapder.dedup.file_dedup import FileDedup
from feapder.network.item import Item, UpdateItem
from feapder.network.request import Request
from feapder.utils.perfect_dict import PerfectDict


class FakeBuffer:
    def __init__(self):
        self.requests = []
        self.items = []
        self.flush_count = 0

    def put_request(self, request):
        self.requests.append(request)

    def put_item(self, item):
        self.items.append(item)

    def get_items_count(self):
        return len(self.items)

    def flush(self):
        self.flush_count += 1


class FakeResponse:
    def __init__(self, chunks=(b"data",)):
        self.url = "https://cdn.example.com/a.pdf"
        self._chunks = chunks

    def iter_content(self, chunk_size=None):
        return iter(self._chunks)


class RecordingDedup(FileDedup):
    def __init__(self, close_error=None):
        self.set_calls = []
        self.close_error = close_error
        self.closed = False

    def get(self, url):
        return None

    def set(self, url, result_url):
        self.set_calls.append((url, result_url))

    def close(self):
        self.closed = True
        if self.close_error:
            raise self.close_error


class RecordingSpider(FileSpider):
    def __init__(self):
        """绕过父类初始化，只装配被测代码依赖的属性。"""
        self._redis_key = "unit_flow"
        self._save_dir = "/tmp/feapder"
        self._file_dedup = None
        self._request_buffer = FakeBuffer()
        self._item_buffer = FakeBuffer()
        self.record_calls = []
        self.record_result = (0, 2, 1, 0, 0, 0)
        self.failed_calls = []
        self.downloaded_calls = []
        self.done_calls = []
        self.cleanup_calls = []
        self.processed = []
        self.process_result = None
        self.done_item = Item(done=1)

    def record_and_check_done(
        self, progress_key, result_key, field, file_index, result_value, run_id
    ):
        self.record_calls.append(
            (progress_key, result_key, field, file_index, result_value, run_id)
        )
        return self.record_result

    def process_file(self, request, response):
        self.processed.append(request.url)
        return self.process_result

    def on_file_downloaded(self, request):
        self.downloaded_calls.append(request.index)

    def on_file_failed(self, request, error):
        self.failed_calls.append((request.index, str(error)))

    def on_task_all_done(self, task, result, stats):
        self.done_calls.append((task, result, stats))
        yield self.done_item

    def _assemble_results(self, task_id, total):
        return [f"r{i}" for i in range(total)]

    def _cleanup_task_redis(self, task_id, run_id):
        self.cleanup_calls.append(task_id)


def make_download_request(spider, index=0, run_id="rid"):
    task = PerfectDict(_dict={"id": 7})
    request = spider.download_request(task, f"https://cdn.example.com/{index}.pdf")
    request.task_id = 7
    request.index = index
    request.run_id = run_id
    request.file_path = f"/tmp/feapder/7/{index}.pdf"
    request.dedup_key = request.url
    return request


def test_file_task_stats_defaults_and_unpacking():
    stats = FileTaskStats(success=2, fail=1, total=3)

    success, fail, skipped, dup, total = stats

    assert (success, fail, skipped, dup, total) == (2, 1, 0, 0, 3)
    assert FileTaskStats() == (0, 0, 0, 0, 0)


@pytest.mark.parametrize(
    ("url", "raw_name", "ext"),
    [
        ("https://cdn.example.com/dir/%E6%96%87%E4%BB%B6.pdf?x=1", "文件.pdf", ".pdf"),
        ("https://cdn.example.com/", "unknown", ""),
    ],
)
def test_default_file_path_uses_index_and_name_hash(url, raw_name, ext):
    spider = RecordingSpider()
    request = SimpleNamespace(url=url, index=3, task=SimpleNamespace(id=9))

    path = spider.file_path(request)

    name_hash = hashlib.md5(raw_name.encode()).hexdigest()
    assert path == os.path.join("/tmp/feapder", "9", f"3_{name_hash}{ext}")


def test_download_request_forces_save_file_callback_and_stream():
    spider = RecordingSpider()
    task = PerfectDict(_dict={"id": 1})

    request = spider.download_request(
        task, "https://cdn.example.com/a.pdf", dedup_key="a", callback=print
    )

    assert request.callback == spider.save_file
    assert request.stream is True
    assert request.is_file_download is True
    assert request.dedup_key == "a"


@pytest.mark.parametrize(
    ("status_code", "expected"),
    [(200, None), (302, None)],
)
def test_validate_accepts_success_status(status_code, expected):
    spider = RecordingSpider()
    response = SimpleNamespace(status_code=status_code)

    assert spider.validate(SimpleNamespace(url="u"), response) is expected


def test_validate_none_response_returns_none():
    assert RecordingSpider().validate(SimpleNamespace(url="u"), None) is None


def test_wrap_task_accepts_tuple_and_dict():
    spider = RecordingSpider()
    spider._task_keys = ["id", "url"]

    from_tuple = spider._wrap_task((1, "https://x"))
    from_dict = spider._wrap_task({"id": 2, "url": "https://y"})

    assert (from_tuple.id, from_tuple.url, from_tuple[1]) == (
        1,
        "https://x",
        "https://x",
    )
    assert (from_dict.id, from_dict.url) == (2, "https://y")


def test_match_parser_by_name_in_task():
    spider = RecordingSpider()
    first = SimpleNamespace(name="A")
    second = SimpleNamespace(name="B")
    spider._parsers = [first, second]

    assert spider._match_parser({"B": 1}) is second
    assert spider._match_parser({"parser_name": "A"}) is first
    assert spider._match_parser({"C": 1}) is None


def test_dispatch_non_download_routes_by_type(monkeypatch):
    monkeypatch.setattr(setting, "ITEM_MAX_CACHED_COUNT", 2)
    spider = RecordingSpider()
    request = Request("https://example.com")
    item = Item(a=1)

    spider._dispatch_non_download(request)
    spider._dispatch_non_download(item)
    spider._dispatch_non_download(lambda: None)

    assert spider._request_buffer.requests == [request]
    assert len(spider._item_buffer.items) == 2
    assert spider._item_buffer.flush_count == 1
    with pytest.raises(TypeError, match="start_requests yield result type error"):
        spider._dispatch_non_download(123)


def test_distribute_task_single_parser_wraps_and_flushes():
    spider = RecordingSpider()
    spider._task_keys = ["id"]
    spider._is_more_parsers = False
    spider._parsers = [spider]
    dispatched = []
    spider._dispatch_one_task = lambda parser, task: dispatched.append(task.id)

    spider.distribute_task([(1,), (2,)])

    assert dispatched == [1, 2]
    assert spider._request_buffer.flush_count == 1
    assert spider._item_buffer.flush_count == 1


def test_start_requests_exception_propagates_before_dispatch():
    spider = RecordingSpider()

    def broken(task):
        raise RuntimeError("boom")

    parser = SimpleNamespace(name="p", start_requests=broken)

    with pytest.raises(RuntimeError, match="boom"):
        spider._dispatch_one_task(parser, PerfectDict(_dict={"id": 1}))

    assert spider.done_calls == []
    assert spider._request_buffer.requests == []


def test_start_requests_non_iterable_raises():
    spider = RecordingSpider()
    parser = SimpleNamespace(name="p", start_requests=lambda task: 5)

    with pytest.raises(Exception, match="返回值必须可迭代"):
        spider._dispatch_one_task(parser, PerfectDict(_dict={"id": 1}))


def test_empty_task_dispatches_items_and_fires_done():
    spider = RecordingSpider()
    item = Item(a=1)
    parser = SimpleNamespace(name="p", start_requests=lambda task: [item])
    task = PerfectDict(_dict={"id": 1})

    spider._dispatch_one_task(parser, task)

    assert spider.done_calls == [(task, [], FileTaskStats())]
    assert spider._item_buffer.items == [item, spider.done_item]


def test_empty_task_done_exception_is_propagated():
    spider = RecordingSpider()

    def broken_done(task, result, stats):
        raise RuntimeError("boom")

    spider.on_task_all_done = broken_done

    with pytest.raises(RuntimeError, match="boom"):
        spider._fire_empty_task_done(PerfectDict(_dict={"id": 1}), [])


def test_save_file_success_records_and_writes_dedup():
    spider = RecordingSpider()
    spider._file_dedup = RecordingDedup()
    request = make_download_request(spider, index=1)

    produced = list(spider.save_file(request, FakeResponse()))

    assert produced == []
    assert spider.record_calls == [
        (
            "unit_flow:h_file_progress:7",
            "unit_flow:h_file_result:7",
            "success",
            "1",
            "/tmp/feapder/7/1.pdf",
            "rid",
        )
    ]
    assert spider._file_dedup.set_calls == [(request.url, "/tmp/feapder/7/1.pdf")]
    assert spider.downloaded_calls == [1]


def test_save_file_stale_callback_skips_dedup_and_hooks():
    spider = RecordingSpider()
    spider._file_dedup = RecordingDedup()
    spider.record_result = (-1, 0, 0, 0, 0, 0)
    request = make_download_request(spider)

    assert list(spider.save_file(request, FakeResponse())) == []
    assert spider._file_dedup.set_calls == []
    assert spider.downloaded_calls == []


def test_save_file_last_file_fires_done_and_cleanup():
    spider = RecordingSpider()
    spider.record_result = (1, 3, 1, 1, 0, 1)
    request = make_download_request(spider)

    produced = list(spider.save_file(request, FakeResponse()))

    assert produced[0] is spider.done_item
    assert callable(produced[1])
    task, result, stats = spider.done_calls[0]
    assert task is request.task
    assert result == ["r0", "r1", "r2"]
    assert stats == FileTaskStats(success=1, fail=1, skipped=0, dup=1, total=3)
    assert spider.cleanup_calls == []
    produced[1]()
    assert spider.cleanup_calls == [7]


def test_save_file_downloaded_hook_exception_is_swallowed():
    spider = RecordingSpider()

    def broken(request):
        raise RuntimeError("boom")

    spider.on_file_downloaded = broken

    assert list(spider.save_file(make_download_request(spider), FakeResponse())) == []


def test_process_file_false_records_failure_and_calls_on_file_failed():
    spider = RecordingSpider()
    spider._file_dedup = RecordingDedup()
    spider.process_result = False
    request = make_download_request(spider, index=2)

    assert list(spider.save_file(request, FakeResponse())) == []

    assert spider.record_calls[0][2:] == ("fail", "2", "", "rid")
    assert spider.failed_calls == [(2, "process_file返回False")]
    assert spider._file_dedup.set_calls == []
    assert spider.downloaded_calls == []


def test_process_file_exception_propagates():
    spider = RecordingSpider()

    def broken(request, response):
        raise OSError("disk full")

    spider.process_file = broken

    with pytest.raises(OSError, match="disk full"):
        list(spider.save_file(make_download_request(spider), FakeResponse()))
    assert spider.record_calls == []


def test_on_file_failed_exception_is_swallowed():
    spider = RecordingSpider()

    def broken(request, error):
        raise RuntimeError("boom")

    spider.on_file_failed = broken
    request = make_download_request(spider)

    assert list(spider._record_file_failure(request, Exception("x"), "r")) == []


def test_record_file_failure_stale_callback_skips_hook():
    spider = RecordingSpider()
    spider.record_result = (-1, 0, 0, 0, 0, 0)

    list(spider._record_file_failure(make_download_request(spider), Exception(), "r"))

    assert spider.failed_calls == []


def test_failed_request_without_slot_context_passes_through():
    spider = RecordingSpider()
    request = Request("https://example.com")

    assert list(spider.failed_request(request, None, Exception("x"))) == [request]
    assert spider.record_calls == []


def test_failed_request_counts_fail_then_yields_request():
    spider = RecordingSpider()
    spider.record_result = (1, 1, 0, 1, 0, 0)
    request = make_download_request(spider)

    produced = list(spider.failed_request(request, None, Exception("timeout")))

    assert produced[0] is spider.done_item
    assert callable(produced[1])
    assert produced[2] is request
    assert spider.failed_calls == [(0, "timeout")]
    assert spider.done_calls[0][2] == FileTaskStats(fail=1, total=1)


def test_fire_task_all_done_exception_preserves_progress():
    spider = RecordingSpider()

    def broken(task, result, stats):
        raise RuntimeError("boom")

    spider.on_task_all_done = broken

    with pytest.raises(RuntimeError, match="boom"):
        list(spider._fire_task_all_done(None, 7, 1, 1, 0, 0, 0, "rid"))
    assert spider.cleanup_calls == []


def test_all_slots_skipped_fires_done_immediately():
    spider = RecordingSpider()
    pipe_ops = []

    class FakePipe:
        def hset(self, key, *, mapping):
            pipe_ops.extend(("hset", key, k, v) for k, v in mapping.items())

        def __getattr__(self, name):
            return lambda *args: pipe_ops.append((name, *args))

    spider._redisdb = SimpleNamespace(
        _redis=SimpleNamespace(
            pipeline=FakePipe,
            lock=lambda *args, **kwargs: __import__("contextlib").nullcontext(),
        )
    )
    spider._dedup_key_overridden = False
    task = PerfectDict(_dict={"id": 5})
    parser = SimpleNamespace(name="p", start_requests=lambda task: [Request("  ")])

    spider._dispatch_one_task(parser, task)

    assert spider.done_calls == [
        (task, ["r0"], FileTaskStats(success=0, fail=0, skipped=1, dup=0, total=1))
    ]
    done_item, cleanup = spider._item_buffer.items
    assert done_item is spider.done_item
    assert spider.cleanup_calls == []
    cleanup()
    assert spider._request_buffer.requests == []
    assert spider.cleanup_calls == [5]
    assert ("hset", "unit_flow:h_file_result:5", "0", "") in pipe_ops


@pytest.mark.parametrize(
    "close_error",
    [None, RuntimeError("boom")],
)
def test_close_releases_dedup_and_swallows_errors(close_error):
    spider = RecordingSpider()
    spider._file_dedup = RecordingDedup(close_error=close_error)

    spider.close()

    assert spider._file_dedup.closed is True


def test_close_without_dedup():
    RecordingSpider().close()


class FakeLuaRedis:
    def script_load(self, script):
        return "sha"


@pytest.fixture
def init_spider(monkeypatch):
    """替换 TaskSpider.__init__，使 FileSpider.__init__ 不连接任何服务。"""

    def fake_task_init(self, redis_key, **kwargs):
        self._redis_key = redis_key
        self._redisdb = SimpleNamespace(_redis=FakeLuaRedis())

    created = []
    monkeypatch.setattr(TaskSpider, "__init__", fake_task_init)
    monkeypatch.setattr(
        file_spider_module,
        "RedisFileDedup",
        lambda table, expire: created.append(("redis", table, expire)) or "redis",
    )
    monkeypatch.setattr(
        file_spider_module,
        "MysqlFileDedup",
        lambda table: created.append(("mysql", table)) or "mysql",
    )

    def build(**kwargs):
        return FileSpider(
            redis_key=kwargs.pop("redis_key", "my:spider"),
            task_table="t",
            task_keys=["id"],
            **kwargs,
        )

    return build, created


def test_init_selects_dedup_backend(init_spider):
    build, created = init_spider

    assert build(file_dedup="redis", file_dedup_expire=60)._file_dedup == "redis"
    assert build(file_dedup="mysql")._file_dedup == "mysql"
    assert build(file_dedup="mysql", redis_key=":::")._file_dedup == "mysql"
    assert created == [
        ("redis", "my:spider:h_file_dedup", 60),
        ("mysql", "file_dedup_my_spider"),
        ("mysql", "file_dedup_default"),
    ]


def test_init_accepts_dedup_instance_and_defaults(init_spider, monkeypatch):
    build, _ = init_spider
    monkeypatch.setattr(setting, "FILE_SAVE_DIR", "/data")
    dedup = RecordingDedup()

    spider = build(file_dedup=dedup)
    plain = build(save_dir="/custom")

    assert spider._file_dedup is dedup
    assert spider._save_dir == "/data"
    assert spider._lua_record_and_check_sha == "sha"
    assert plain._file_dedup is None
    assert plain._save_dir == "/custom"
    assert plain._dedup_key_overridden is False


def test_init_rejects_invalid_dedup(init_spider):
    build, _ = init_spider

    with pytest.raises(ValueError, match="file_dedup参数无效"):
        build(file_dedup="memory")


def test_debug_file_spider_requires_task_or_task_id():
    with (
        pytest.warns(Warning, match="debug模式"),
        pytest.raises(Exception, match="task_id 与 task 不能同时为空"),
    ):
        DebugFileSpider(redis_key="x")


def make_debug_spider(update_task):
    spider = DebugFileSpider.__new__(DebugFileSpider)
    spider._update_task = update_task
    spider._task_state = "state"
    spider._task_table = "file_task"
    spider._task_keys = ["id", "url"]
    spider._task_id = 3
    return spider


def test_debug_update_task_batch_respects_update_task_flag():
    assert make_debug_spider(False).update_task_batch(1, 1) is None

    item = make_debug_spider(True).update_task_batch(1, -1, note="x")

    assert isinstance(item, UpdateItem)
    assert item.to_dict == {"note": "x", "id": 1, "state": -1}
    assert item.table_name == "file_task"


def test_debug_update_task_state_skipped_without_update_task():
    assert make_debug_spider(False).update_task_state(1, 1) is None


def test_debug_get_todo_task_from_mysql_builds_sql():
    spider = make_debug_spider(False)
    sqls = []
    spider._mysqldb = SimpleNamespace(find=lambda sql: sqls.append(sql) or [(3, "u")])

    assert spider.get_todo_task_from_mysql() == [(3, "u")]
    assert sqls == ["select `id`, `url` from file_task where id=3"]


def test_debug_start_monitor_task_uses_given_task():
    spider = make_debug_spider(False)
    spider._parsers = []
    spider._task = {"id": 1}
    distributed = []
    spider.distribute_task = distributed.append

    spider.start_monitor_task()

    assert spider._parsers == [spider]
    assert spider._is_more_parsers is False
    assert distributed == [[{"id": 1}]]


def test_debug_start_monitor_task_raises_when_task_missing():
    spider = make_debug_spider(False)
    spider._parsers = []
    spider._task = None
    spider._mysqldb = SimpleNamespace(find=lambda sql: [])

    with pytest.raises(Exception, match="未获取到任务"):
        spider.start_monitor_task()
