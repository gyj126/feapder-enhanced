"""增强版兼容性与可靠性探针，断言表示期望行为。"""

from __future__ import annotations

from unittest.mock import Mock

import pytest

from feapder import Request, Response, setting


def test_file_slot_survives_global_request_filter(monkeypatch, tmp_path):
    from feapder import FileSpider
    from feapder.buffer import request_buffer
    from feapder.utils.perfect_dict import PerfectDict

    class Demo(FileSpider):
        def start_requests(self, task):
            yield self.download_request(task, "http://localhost/shared.pdf")

    spider = Demo.__new__(Demo)
    spider._file_dedup = None
    spider._save_dir = str(tmp_path)
    spider._write_initial_state = Mock()
    seen = set()

    def first_seen(key):
        if key in seen:
            return False
        seen.add(key)
        return True

    monkeypatch.setattr(setting, "REQUEST_FILTER_ENABLE", True)
    monkeypatch.setattr(request_buffer, "RedisDB", Mock())
    monkeypatch.setattr(request_buffer.RequestBuffer, "dedup", Mock(add=first_seen))
    spider._request_buffer = request_buffer.RequestBuffer("demo")
    for index in (1, 2):
        spider._dispatch_one_task(spider, PerfectDict(id=index))
    assert spider._write_initial_state.call_count == 2
    spider._request_buffer.flush()
    submitted = spider._request_buffer._db.zadd.call_args.args[1]
    assert len(submitted) == 2


def test_stale_file_does_not_overwrite_current(tmp_path):
    from feapder import FileSpider

    spider = FileSpider.__new__(FileSpider)
    spider._redis_key = "demo"
    spider.record_and_check_done = Mock(return_value=(-1, 0, 0, 0, 0, 0))
    target = tmp_path / "report.pdf"
    target.write_bytes(b"new")
    request = Request(
        "http://localhost/report.pdf",
        task_id=1,
        index=0,
        run_id="old",
        file_path=str(target),
    )
    list(spider.save_file(request, Response.from_text("old")))
    assert target.read_bytes() == b"new"


def test_no_truncation_on_stream_error(tmp_path):
    from feapder import FileSpider

    spider = FileSpider.__new__(FileSpider)
    target = tmp_path / "report.pdf"
    target.write_bytes(b"original")
    response = Mock()
    response.iter_content.side_effect = OSError("interrupted")
    with pytest.raises(OSError, match="interrupted"):
        spider.process_file(Request(file_path=str(target)), response)
    assert target.read_bytes() == b"original"


@pytest.mark.parametrize("failure", ["empty", "replace", "short"])
def test_unpublished_download_is_cleaned(tmp_path, monkeypatch, failure):
    from feapder import FileSpider
    from feapder.core.spiders import file_spider

    spider = FileSpider.__new__(FileSpider)
    path = tmp_path / "file"
    path.write_bytes(b"complete")
    response = Mock(headers={"Content-Length": "2" if failure == "short" else "1"})
    response.iter_content.return_value = [] if failure == "empty" else [b"x"]
    if failure == "replace":
        monkeypatch.setattr(
            file_spider.os, "replace", Mock(side_effect=OSError("disk"))
        )
    with pytest.raises(Exception, match=r"文件内容为空|disk|文件长度"):
        spider.process_file(Request(file_path=str(path)), response)
    assert path.read_bytes() == b"complete"
    assert list(tmp_path.iterdir()) == [path]


def test_incomplete_slot_needs_no_second_redis_read():
    from feapder import FileSpider
    from feapder.buffer.delivery import Delivery

    spider = FileSpider.__new__(FileSpider)
    spider._redis_key = "demo"
    spider._redisdb = Mock()
    request = Request(task_id=1, task={}, index=2, run_id="active")
    with Delivery(Mock()).producing():
        assert not list(spider._finish_slot(request, (0, 3, 1, 0, 0, 0)))
        spider._redisdb._redis.hget.assert_not_called()
        spider._redisdb._redis.hget.return_value = "2"
        retry = list(spider._finish_slot(request, (0, 3, 2, 1, 0, 0)))
        assert len(retry) == 1
        assert retry[0].callback == "_finalize_files"


def test_progress_initialization_batches_hash_fields():
    from unittest.mock import MagicMock

    from feapder.core.spiders.file_spider import FileSpider, _SlotPlan

    spider = FileSpider.__new__(FileSpider)
    spider._redis_key = "demo"
    spider._redisdb = MagicMock()
    client = spider._redisdb._redis
    plan = _SlotPlan("current", 4, cached_count=2, dup_count=2)
    plan.result_mapping = {"0": "a", "1": "b"}
    plan.dup_to_source = {2: 0, 3: 1}
    spider._write_initial_state(1, plan)
    pipe = client.pipeline.return_value
    assert pipe.hset.call_count == 3
    assert pipe.hset.call_args_list[0].kwargs["mapping"]["run_id"] == "current"
    assert pipe.hset.call_args_list[1].kwargs["mapping"] == plan.result_mapping
    assert pipe.hset.call_args_list[2].kwargs["mapping"] == {"2": "0", "3": "1"}
    pipe.execute.assert_called_once()
