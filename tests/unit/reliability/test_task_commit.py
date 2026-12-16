"""任务表批量提交必须保持逐请求成功条件。"""

from __future__ import annotations

from contextlib import nullcontext
from unittest.mock import Mock

import pytest
from redis.exceptions import ConnectionError as RedisConnectionError

from feapder import Item, UpdateItem, setting
from feapder.buffer import request_buffer
from feapder.buffer.item_buffer import ItemBuffer
from feapder.pipelines.mysql_pipeline import MysqlPipeline


def _writer(cls=MysqlPipeline):
    writer = cls()
    writer.save_items = Mock(return_value=True)
    writer.update_items = Mock(return_value=True)
    return writer


@pytest.fixture
def buffers(monkeypatch):
    monkeypatch.setattr(setting, "EXPORT_DATA_MAX_RETRY_TIMES", 2)
    monkeypatch.setattr(setting, "ITEM_UPLOAD_BATCH_MAX_SIZE", 1000)
    monkeypatch.setattr(request_buffer, "RedisDB", Mock())
    requests = request_buffer.RequestBuffer("tasks")
    client = requests._db.get_redis_obj.return_value
    client.zscore.return_value = 600.5
    client.eval.side_effect = lambda _lua, _num, _key, *args: [1] * (len(args) // 2)
    items = ItemBuffer("tasks", task_table="jobs")
    writer = _writer()
    items._pipelines = [writer]
    return requests, items, writer, client


def _queue(buffers, i, *, job=None, retry=False, **extra):
    req, items, _, _ = buffers
    data = {"index": i}
    if retry:
        data["__feapder_export_retry__"] = 1
    owner = req.delivery(str(data), 600.5)
    with owner.producing():
        items.put_item(Item(value=i))
        task = UpdateItem(id=i if job is None else job, state=1, **extra)
        task.table_name = "jobs"
        items.put_item(task)
    return owner, task


@pytest.mark.parametrize(
    ("size", "expected"), [(1, [1] * 5), (2, [2, 2, 1]), (1000, [5])]
)
def test_state_batches_follow_completed_group(buffers, monkeypatch, size, expected):
    req, items, writer, client = buffers
    monkeypatch.setattr(setting, "ITEM_UPLOAD_BATCH_MAX_SIZE", size)
    for i in range(5):
        _queue(buffers, i)
    writer.update_items.assert_not_called()
    items.flush()
    assert [len(c.args[1]) for c in writer.update_items.call_args_list] == expected
    assert len(req._acks) == 5
    if size == 1000:
        client.zscore.assert_not_called()
        client.eval.assert_called_once()


def test_state_batch_skips_expired_owners(buffers):
    req, items, writer, client = buffers
    for i in range(3):
        _queue(buffers, i)
    client.eval.side_effect = None
    client.eval.return_value = [1, 0, 1]
    items.flush()
    writer.update_items.assert_called_once_with(
        "jobs", [{"id": 0, "state": 1}, {"id": 2, "state": 1}], update_keys=()
    )
    assert list(req._acks) == [("{'index': 0}", 600.5), ("{'index': 2}", 600.5)]


def test_redis_read_failure_never_writes_status(buffers):
    req, items, writer, client = buffers
    client.eval.side_effect = RedisConnectionError("offline")
    for i in range(2):
        _queue(buffers, i)
    items.flush()
    writer.update_items.assert_not_called()
    assert not req._acks


def test_mixed_routes_and_callbacks_are_ordered(buffers):
    req, items, writer, _ = buffers
    seen = []
    other = _writer()
    for i in range(8):
        owner, task = _queue(buffers, i, **({"note": "ok"} if i in (2, 3) else {}))
        if i in (4, 5):
            task.pipelines = [other]
        if i == 6:
            owner.callbacks.append(lambda: seen.append(writer.update_items.call_count))
        if i == 7:
            owner.commit_scope = lambda: nullcontext(False)
    items.flush()
    assert seen == [3]
    assert [len(c.args[1]) for c in writer.update_items.call_args_list] == [2, 2, 1]
    assert [row["id"] for row in other.update_items.call_args.args[1]] == [4, 5]
    assert len(req._acks) == 8


@pytest.mark.parametrize(
    "reason", ["duplicate", "retry", "custom", "no_retry", "multiple"]
)
def test_unsafe_groups_commit_individually(buffers, reason, monkeypatch):
    class Custom(MysqlPipeline):
        pass

    _, items, writer, _ = buffers
    if reason == "custom":
        writer = _writer(Custom)
        items._pipelines = [writer]
    if reason == "no_retry":
        monkeypatch.setattr(setting, "EXPORT_DATA_MAX_RETRY_TIMES", 0)
    for i in range(3):
        owner, _ = _queue(
            buffers, i, job=1 if reason == "duplicate" else i, retry=reason == "retry"
        )
        if reason == "multiple":
            owner.commits.append(Mock(return_value=True))
    items.flush()
    assert [len(c.args[1]) for c in writer.update_items.call_args_list] == [1, 1, 1]


def test_only_last_dependency_can_settle(buffers):
    req, items, writer, _ = buffers
    owners = [_queue(buffers, i)[0] for i in range(3)]
    owners[0].register()
    items.flush()
    assert [row["id"] for row in writer.update_items.call_args.args[1]] == [1, 2]
    owners[0].complete(success=False)
    assert len(req._acks) == 2
    writer.update_items.assert_called_once()


def test_status_commit_follows_successful_business_writes(buffers):
    req, items, writer, _ = buffers
    writer.save_items.return_value = False
    for i in range(3):
        _queue(buffers, i)
    items.flush()
    writer.update_items.assert_not_called()
    assert not req._acks


def test_oversize_buffer_caps_status_writes(buffers, monkeypatch):
    req, items, writer, _ = buffers
    monkeypatch.setattr(setting, "ITEM_UPLOAD_BATCH_MAX_SIZE", 2000)
    for i in range(1002):
        _queue(buffers, i)
    items.flush()
    assert [len(c.args[1]) for c in writer.update_items.call_args_list] == [1000, 2]
    assert len(req._acks) == 1002


def test_status_only_does_not_wait_for_next_flush(buffers):
    req, items, writer, _ = buffers
    with req.delivery("{}", 600.5).producing():
        task = UpdateItem(id=1, state=1)
        task.table_name = "jobs"
        items.put_item(task)
    writer.update_items.assert_called_once()
    assert list(req._acks) == [("{}", 600.5)]


def test_changed_table_is_not_a_task_batch(buffers):
    _, items, writer, _ = buffers
    for i in range(2):
        _, task = _queue(buffers, i)
        task.table_name = "other"
    items.flush()
    assert [len(c.args[1]) for c in writer.update_items.call_args_list] == [1, 1]
