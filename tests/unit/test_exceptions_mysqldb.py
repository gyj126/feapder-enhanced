from unittest.mock import Mock

import pytest
from pymysql import err

from feapder.db import mysqldb
from feapder.db.mysqldb import MysqlDB


@pytest.fixture
def log(monkeypatch):
    log = Mock()
    monkeypatch.setattr(mysqldb, "log", log)
    return log


def test_connect_failure_logs_the_exception(monkeypatch, log):
    error = err.OperationalError(2003, "Can't connect to MySQL server")
    monkeypatch.setattr(mysqldb, "PooledDB", Mock(side_effect=error))

    db = MysqlDB(ip="localhost", port=3306, db="d", user_name="u", user_pass="xxx")

    assert not hasattr(db, "connect_pool")
    log.error.assert_called_once()
    sanitized = log.error.call_args.args[-1]
    assert type(sanitized) is type(error)
    assert sanitized.args[0] == error.args[0]
    assert "utf8mb4" not in log.error.call_args.args


def test_connect_with_invalid_argument_raises(monkeypatch, log):
    monkeypatch.setattr(
        mysqldb, "PooledDB", Mock(side_effect=TypeError("unexpected keyword"))
    )

    with pytest.raises(TypeError, match="unexpected keyword"):
        MysqlDB(ip="localhost", port=3306, db="d", user_name="u", user_pass="xxx")

    log.error.assert_not_called()


def make_db(rows):
    cursor = Mock(description=[("raw",), ("obj",)])
    cursor.fetchall.return_value = rows
    db = MysqlDB.__new__(MysqlDB)
    db.get_connection = Mock(return_value=(Mock(), cursor))
    return db


def test_find_to_json_keeps_invalid_json_text():
    db = make_db([("{not json", '{"a": 1}')])

    assert db.find("select", to_json=True) == [{"raw": "{not json", "obj": {"a": 1}}]


def test_find_to_json_does_not_swallow_unexpected_errors(monkeypatch):
    monkeypatch.setattr(mysqldb.json, "loads", Mock(side_effect=RuntimeError("boom")))
    db = make_db([("{x}", "y")])

    with pytest.raises(RuntimeError, match="boom"):
        db.find("select", to_json=True)
