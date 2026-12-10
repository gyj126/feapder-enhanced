from unittest.mock import Mock

import pytest

from feapder.core.base_parser import BaseParser, BatchParser, TaskParser
from feapder.network.item import UpdateItem
from feapder.network.request import Request
from feapder.network.response import Response


class MyParser(BaseParser):
    pass


def test_base_parser_default_hooks_return_none():
    parser = MyParser()
    request = Request("https://example.com")
    response = Response.from_text("", url="https://example.com")
    error = ValueError("boom")

    assert parser.start_requests() is None
    assert parser.download_midware(request) is None
    assert parser.validate(request, response) is None
    assert parser.parse(request, response) is None
    assert parser.exception_request(request, response, error) is None
    assert parser.failed_request(request, response, error) is None
    assert parser.start_callback() is None
    assert parser.end_callback() is None
    assert parser.close() is None


def test_base_parser_name_is_class_name():
    assert MyParser().name == "MyParser"


@pytest.fixture
def task_parser():
    return TaskParser(task_table="task", task_state="state", mysqldb=Mock())


def test_update_task_state_builds_update_sql(task_parser):
    task_parser._mysqldb.update.return_value = 1

    task_parser.update_task_state(7, state=2, remark="ok")

    (sql,), _ = task_parser._mysqldb.update.call_args
    assert sql == "update `task` set `remark`='ok', `state`=2 where id = 7"


def test_update_task_is_alias_of_update_task_state():
    assert TaskParser.update_task is TaskParser.update_task_state


def test_update_task_batch_returns_update_item(task_parser):
    item = task_parser.update_task_batch(7, state=-1, remark="x")

    assert isinstance(item, UpdateItem)
    assert item.table_name == "task"
    assert item.to_dict == {"remark": "x", "id": 7, "state": -1}
    task_parser._mysqldb.update.assert_not_called()


def test_task_parser_start_requests_and_add_task_default_to_none(task_parser):
    assert task_parser.add_task() is None
    assert task_parser.start_requests({"id": 1}) is None


def test_batch_parser_batch_date_from_env(monkeypatch):
    monkeypatch.setenv("batch_date", "2026-12-10")
    parser = BatchParser(
        task_table="task",
        batch_record_table="batch_record",
        task_state="state",
        date_format="%Y-%m-%d",
        mysqldb=Mock(),
    )

    assert parser.batch_date == "2026-12-10"
    assert parser._task_table == "task"
    assert parser._batch_record_table == "batch_record"
