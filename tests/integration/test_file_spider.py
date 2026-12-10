import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

import feapder

pytestmark = pytest.mark.integration


@pytest.fixture
def file_server():
    hits = []

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            hits.append(self.path)
            body = f"content of {self.path}".encode()
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{server.server_port}", hits
    server.shutdown()


class LocalFileSpider(feapder.FileSpider):
    def start_requests(self, task):
        for url in json.loads(task.file_urls):
            yield self.download_request(task, url)

    def on_task_all_done(self, task, result, stats):
        self.done = (task.id, result, stats)
        yield self.update_task_batch(task.id, 1 if stats.fail == 0 else -1)


@pytest.fixture
def task_table(mysql_db, file_server):
    base_url, _ = file_server
    mysql_db.execute("DROP TABLE IF EXISTS file_task")
    mysql_db.execute("DROP TABLE IF EXISTS file_dedup_file_spider_test_debug")
    mysql_db.execute(
        "CREATE TABLE file_task "
        "(id INT PRIMARY KEY, file_urls TEXT, state INT DEFAULT 0)"
    )
    for task_id, paths in [(1, ["/a.pdf", "/b.pdf"]), (2, ["/a.pdf"])]:
        urls = json.dumps([base_url + path for path in paths])
        mysql_db.execute(f"INSERT INTO file_task VALUES ({task_id}, '{urls}', 0)")
    return "file_task"


def run_task(task_id, task_table, save_dir):
    spider = LocalFileSpider.to_DebugFileSpider(
        task_id=task_id,
        save_to_db=True,
        update_task=True,
        redis_key="file_spider_test",
        task_table=task_table,
        task_keys=["id", "file_urls"],
        save_dir=str(save_dir),
        file_dedup="mysql",
    )
    spider.run()
    return spider.done


def test_download_then_dedup_across_tasks(task_table, file_server, mysql_db, tmp_path):
    _base_url, hits = file_server

    task_id, result, stats = run_task(1, task_table, tmp_path)
    first_result = result

    assert task_id == 1
    assert (stats.success, stats.fail, stats.total) == (2, 0, 2)
    assert sorted(hits) == ["/a.pdf", "/b.pdf"]
    # 默认文件名为 {序号}_{原文件名md5}{扩展名}
    assert [p.parent == tmp_path / "1" and p.suffix for p in map(Path, result)] == [
        ".pdf"
    ] * 2
    assert sorted(Path(p).read_bytes() for p in result) == [
        b"content of /a.pdf",
        b"content of /b.pdf",
    ]

    task_id, result, stats = run_task(2, task_table, tmp_path)

    # a.pdf 命中 MySQL 去重缓存，不再请求
    assert sorted(hits) == ["/a.pdf", "/b.pdf"]
    # 去重命中计入 success
    assert (stats.success, stats.fail, stats.total) == (1, 0, 1)
    assert result == first_result[:1]
    assert mysql_db.find("SELECT id, state FROM file_task ORDER BY id") == [
        (1, 1),
        (2, 1),
    ]
