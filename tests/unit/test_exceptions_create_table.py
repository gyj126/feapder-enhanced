from unittest.mock import Mock

import pytest

from feapder.commands.create import create_table
from feapder.commands.create.create_table import CreateTable


@pytest.fixture
def creator(monkeypatch):
    monkeypatch.setattr(create_table, "MysqlDB", Mock)
    return CreateTable()


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("2026-01-01", True),
        ("2026-01-01 10:00:00", True),
        ("2026-13-01", False),
        ("x:y", False),
        ("hello", False),
    ],
)
def test_is_valid_date(creator, value, expected):
    assert creator.is_valid_date(value) is expected


def test_unexpected_strptime_error_propagates(creator, monkeypatch):
    def boom(*_):
        raise RuntimeError("boom")

    monkeypatch.setattr(create_table.time, "strptime", boom)

    with pytest.raises(RuntimeError, match="boom"):
        creator.is_valid_date("2026-01-01")
