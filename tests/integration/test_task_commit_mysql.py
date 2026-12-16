"""用真事务及领取分数验证批量任务的恢复路径。"""

from __future__ import annotations

import ast
import multiprocessing
import os
from unittest.mock import Mock

import pytest

from feapder import Item, UpdateItem, setting
from feapder.buffer.item_buffer import ItemBuffer
from feapder.buffer.request_buffer import RequestBuffer
from feapder.core.collector import Collector

pytestmark = pytest.mark.integration

QUEUE = "batch_commit:z_requests"
FAILED = "batch_commit:z_failed_requests"
TABLE = "batch_commit_tasks"
RESULT = "batch_commit_rows"


@pytest.fixture
def dbs(mysql_db, redis_db, monkeypatch):
    monkeypatch.setattr(
        setting, "ITEM_PIPELINES", ["feapder.pipelines.mysql_pipeline.MysqlPipeline"]
    )
    monkeypatch.setattr(setting, "ITEM_FILTER_ENABLE", False)
    monkeypatch.setattr(setting, "EXPORT_DATA_MAX_RETRY_TIMES", 1)
    mysql_db.execute(f"DROP TABLE IF EXISTS {TABLE},{RESULT}")
    mysql_db.execute(
        f"CREATE TABLE {TABLE}(id INT PRIMARY KEY,"
        "state INT CHECK(state >= 0)) ENGINE=InnoDB"
    )
    mysql_db.execute(f"CREATE TABLE {RESULT}(id INT PRIMARY KEY) ENGINE=InnoDB")
    mysql_db.execute(f"INSERT INTO {TABLE} VALUES (1,2),(2,2),(3,2)")
    for i in (1, 2, 3):
        redis_db.zadd(QUEUE, {"url": "http://localhost/", "index": i}, 300)
    yield mysql_db, redis_db.get_redis_obj()
    mysql_db.execute(f"DROP TABLE IF EXISTS {TABLE},{RESULT}")


def _stage(*, bad=False):
    queue = RequestBuffer("batch_commit")
    items = ItemBuffer("batch_commit", task_table=TABLE)
    collector = Collector("batch_commit")
    collector._Collector__input_data()
    leases = {}
    while not collector._todo_requests.empty():
        work = collector.get_request()
        i = work["request_obj"].index
        raw = work["request_redis"]
        leases[i] = (raw, work["lease"])
        with queue.delivery(raw, work["lease"]).producing():
            status = UpdateItem(id=i, state=-1 if i == 2 and bad else 1)
            status.table_name = TABLE
            items.put_item(status)
            row = Item(id=i)
            row.table_name = RESULT
            items.put_item(row)
    return queue, items, leases


def _complete(db):
    return db.find(
        f"SELECT id FROM {TABLE} JOIN {RESULT} USING(id) WHERE state=1 ORDER BY id"
    )


def test_bad_row_does_not_exhaust_neighbours(dbs):
    db, r = dbs
    queue, items, _ = _stage(bad=True)
    items.flush()
    queue.flush()
    assert not _complete(db)
    assert r.zcard(QUEUE) == 3
    assert all(
        ast.literal_eval(s)["__feapder_export_retry__"] == 1
        for s in r.zrange(QUEUE, 0, -1)
    )
    queue, items, _ = _stage(bad=True)
    items.flush()
    queue.flush()
    assert _complete(db) == [(1,), (3,)]
    assert not r.zcard(QUEUE)
    assert [ast.literal_eval(s)["index"] for s in r.zrange(FAILED, 0, -1)] == [2]


def test_commit_reply_lost_retains_every_member(dbs, monkeypatch):
    db, r = dbs
    queue, items, _ = _stage()
    writer = items._pipelines[0]
    update = writer.update_items

    def lost(table, rows, update_keys):
        assert len(rows) == 3
        conn, cursor = writer.to_db.get_connection()
        proxy = Mock(wraps=conn)

        def commit():
            conn.commit()
            raise OSError("reply lost")

        proxy.commit.side_effect = commit
        with monkeypatch.context() as patch:
            patch.setattr(writer.to_db, "get_connection", lambda: (proxy, cursor))
            return update(table, rows, update_keys)

    monkeypatch.setattr(writer, "update_items", lost)
    items.flush()
    queue.flush()
    assert len(_complete(db)) == 3
    assert r.zcard(QUEUE) == 3
    queue, items, _ = _stage()
    items.flush()
    queue.flush()
    assert len(_complete(db)) == 3
    assert not r.zcard(QUEUE)
    assert not r.zcard(FAILED)


def test_reassigned_before_write_and_before_ack(dbs):
    db, r = dbs
    queue, items, leases = _stage()
    raw, score = leases[1]
    r.zadd(QUEUE, {raw: score + 1})
    items.flush()
    assert _complete(db) == [(2,), (3,)]
    raw2, score2 = leases[2]
    r.zadd(QUEUE, {raw2: score2 + 1})
    queue.flush()
    assert dict(r.zrange(QUEUE, 0, -1, withscores=True)) == {
        raw: score + 1,
        raw2: score2 + 1,
    }


def _exit_after_commit(config):
    for name, value in config.items():
        setattr(setting, name, value)
    queue, items, _ = _stage()
    items.flush()
    if len(queue._acks) == 3:
        os._exit(9)
    raise RuntimeError("任务未进入确认队列")


def test_exit_before_ack_then_reclaim(dbs, monkeypatch):
    from feapder.core import collector

    db, r = dbs
    config = {
        key: getattr(setting, key)
        for key in (
            "ITEM_PIPELINES",
            "ITEM_FILTER_ENABLE",
            "MYSQL_IP",
            "MYSQL_PORT",
            "MYSQL_DB",
            "MYSQL_USER_NAME",
            "MYSQL_USER_PASS",
            "REDISDB_IP_PORTS",
            "REDISDB_DB",
            "REDISDB_USER_PASS",
        )
    }
    proc = multiprocessing.get_context("spawn").Process(
        target=_exit_after_commit, args=(config,)
    )
    proc.start()
    proc.join(timeout=30)
    if proc.is_alive():
        proc.terminate()
        proc.join()
    assert proc.exitcode == 9
    assert len(_complete(db)) == r.zcard(QUEUE) == 3
    deadline = r.zrange(QUEUE, -1, -1, withscores=True)[0][1]
    monkeypatch.setattr(collector, "now", lambda: deadline + 1)
    queue, items, _ = _stage()
    items.flush()
    queue.flush()
    assert _complete(db) == [(1,), (2,), (3,)]
    assert not r.zcard(QUEUE)
    assert not r.zcard(FAILED)
