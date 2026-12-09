from unittest.mock import Mock

import pytest

from feapder.core.base_parser import TaskParser

pytestmark = pytest.mark.integration


@pytest.fixture
def log(monkeypatch):
    log = Mock()
    monkeypatch.setattr("feapder.core.base_parser.log", log)
    return log


@pytest.fixture
def parser(mysql_db):
    mysql_db.execute(
        "CREATE TABLE IF NOT EXISTS task_state_test (id INT PRIMARY KEY, state INT)"
    )
    mysql_db.execute("TRUNCATE TABLE task_state_test")
    mysql_db.execute("INSERT INTO task_state_test VALUES (1, 1)")
    return TaskParser("task_state_test", "state", mysql_db)


def test_changed_state_logs_debug(parser, mysql_db, log):
    parser.update_task_state(1, state=2)

    assert mysql_db.find("SELECT state FROM task_state_test WHERE id = 1") == [(2,)]
    log.debug.assert_called_once()


def test_unchanged_state_logs_warning_not_error(parser, log):
    parser.update_task_state(1, state=1)

    log.warning.assert_called_once()
    log.error.assert_not_called()
