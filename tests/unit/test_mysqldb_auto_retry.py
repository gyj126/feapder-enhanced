from unittest.mock import Mock

import pytest
from pymysql import err

from feapder.db.mysqldb import auto_retry


def test_returns_result_after_transient_failure():
    func = Mock(side_effect=[err.OperationalError(2013, "lost"), [(1,)]])

    assert auto_retry(func)(None, "select 1") == [(1,)]
    assert func.call_count == 2


def test_raises_last_error_after_three_failures():
    func = Mock(side_effect=err.InterfaceError(0, "closed"))

    with pytest.raises(err.InterfaceError, match="closed"):
        auto_retry(func)(None, sql="select 1")
    assert func.call_count == 3


def test_does_not_retry_other_errors():
    func = Mock(side_effect=err.ProgrammingError(1064, "syntax"))

    with pytest.raises(err.ProgrammingError):
        auto_retry(func)(None, "select")
    assert func.call_count == 1


def test_keeps_wrapped_function_metadata():
    def find(self, sql):
        """查询。"""

    wrapped = auto_retry(find)

    assert wrapped.__name__ == "find"
    assert wrapped.__doc__ == "查询。"
