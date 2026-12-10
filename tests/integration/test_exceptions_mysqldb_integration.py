from unittest.mock import Mock

import pytest
from pymysql import err

from feapder.db import mysqldb
from feapder.db.mysqldb import MysqlDB

pytestmark = pytest.mark.integration


def test_wrong_password_logs_access_denied(monkeypatch):
    log = Mock()
    monkeypatch.setattr(mysqldb, "log", log)

    db = MysqlDB(user_pass="xxx")

    assert not hasattr(db, "connect_pool")
    (error,) = [a for a in log.error.call_args.args if isinstance(a, Exception)]
    assert isinstance(error, err.OperationalError)
    assert error.args[0] == 1045


def test_find_to_json_keeps_invalid_json_text(mysql_db):
    rows = mysql_db.find(
        """select '{not json' as raw, '{"a": 1}' as obj""", to_json=True
    )

    assert rows == [{"raw": "{not json", "obj": {"a": 1}}]
