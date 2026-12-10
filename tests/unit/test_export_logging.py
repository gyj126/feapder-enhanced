from unittest.mock import Mock

import pytest

import feapder.setting as setting
from feapder.buffer.item_buffer import ItemBuffer
from feapder.network.item import Item
from feapder.pipelines.mysql_pipeline import MysqlPipeline

SECRET = "item-content-should-not-be-logged"


def rendered(call):
    msg, *args = call.args
    return msg % tuple(args) if args else msg


@pytest.fixture
def item_buffer(monkeypatch):
    monkeypatch.setattr(setting, "ITEM_FILTER_ENABLE", False)
    monkeypatch.setattr(setting, "EXPORT_DATA_MAX_FAILED_TIMES", 10)
    monkeypatch.setattr(setting, "EXPORT_DATA_MAX_RETRY_TIMES", 100)
    log = Mock()
    monkeypatch.setattr("feapder.buffer.item_buffer.log", log)
    buffer = ItemBuffer.__new__(ItemBuffer)
    buffer._redis_key = "spider:key"
    buffer.export_falied_times = 0
    buffer.export_retry_times = 0
    buffer._item_tables = {}
    buffer._item_pipelines = {}
    buffer._item_update_keys = {}
    buffer._pipelines = [Mock(save_items=Mock(return_value=False))]
    buffer._task_table = None
    return buffer, log


def test_export_failure_logs_do_not_dump_items(item_buffer):
    buffer, log = item_buffer
    item = Item(title=SECRET)
    item.table_name = "goods"

    buffer._ItemBuffer__add_item_to_db([item], [], [], [], [])

    errors = [rendered(c) for c in log.error.call_args_list]
    assert any("保存数据失败. table: goods" in e for e in errors)
    assert all(SECRET not in e for e in errors)
    # debug 日志保持单行
    assert all("\n" not in rendered(c) for c in log.debug.call_args_list)


@pytest.mark.parametrize("affected", [1, 2, 0])
def test_mysql_update_items_logs_batch_size(monkeypatch, affected):
    log = Mock()
    monkeypatch.setattr("feapder.pipelines.mysql_pipeline.log", log)
    pipeline = MysqlPipeline.__new__(MysqlPipeline)
    pipeline._to_db = Mock(add_batch=Mock(return_value=affected))

    assert pipeline.update_items("goods", [{"id": 1, "title": "a"}]) is True
    assert "共更新 1 条数据到 goods" in rendered(log.info.call_args)


def test_mysql_update_items_returns_false_on_error():
    pipeline = MysqlPipeline.__new__(MysqlPipeline)
    pipeline._to_db = Mock(add_batch=Mock(return_value=None))

    assert pipeline.update_items("goods", [{"id": 1}]) is False
