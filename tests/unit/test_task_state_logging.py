from unittest.mock import Mock

import pytest

from feapder.core.base_parser import TaskParser
from feapder.core.spiders.batch_spider import DebugBatchSpider
from feapder.core.spiders.task_spider import DebugTaskSpider
from feapder.db.mysqldb import MysqlDB

PARSER_CLASSES = [TaskParser, DebugTaskSpider, DebugBatchSpider]


@pytest.fixture
def log(monkeypatch):
    log = Mock()
    monkeypatch.setattr("feapder.core.base_parser.log", log)
    return log


def make_parser(parser_cls, affect_count, update_task=True):
    parser = parser_cls.__new__(parser_cls)
    parser._mysqldb = Mock(update=Mock(return_value=affect_count))
    parser._task_table = "task"
    parser._task_state = "state"
    parser._update_task = update_task
    return parser


@pytest.mark.parametrize("parser_cls", PARSER_CLASSES)
@pytest.mark.parametrize(
    ("affect_count", "level", "keyword"),
    [
        (1, "debug", "成功"),
        (0, "warning", "未发生变化"),
        (None, "error", "数据库执行异常"),
    ],
)
def test_update_task_state_log_level(log, parser_cls, affect_count, level, keyword):
    make_parser(parser_cls, affect_count).update_task_state(7, 1)

    for name in ("debug", "warning", "error"):
        assert getattr(log, name).called is (name == level)
    assert keyword in getattr(log, level).call_args.args[0]


@pytest.mark.parametrize("parser_cls", [DebugTaskSpider, DebugBatchSpider])
def test_debug_spider_skips_update_when_disabled(parser_cls):
    parser = make_parser(parser_cls, 1, update_task=False)

    parser.update_task_state(7, 1)

    parser._mysqldb.update.assert_not_called()


def test_mysqldb_update_returns_none_and_logs_traceback_on_error(monkeypatch):
    log = Mock()
    monkeypatch.setattr("feapder.db.mysqldb.log", log)
    db = MysqlDB.__new__(MysqlDB)
    cursor = Mock(execute=Mock(side_effect=RuntimeError("boom")))
    db.get_connection = Mock(return_value=(Mock(), cursor))
    db.close_connection = Mock()

    assert db.update("update task set state = 1") is None
    log.exception.assert_called_once()
