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
