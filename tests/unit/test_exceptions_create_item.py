from unittest.mock import Mock

import pytest

from feapder.commands.create import create_item
from feapder.commands.create.create_item import CreateItem


@pytest.fixture
def creator(monkeypatch):
    monkeypatch.setattr(create_item, "MysqlDB", Mock)
    monkeypatch.setenv("FEAPDER_USER", "tester")
    return CreateItem()


def column(default):
    return ("c", "varchar(255)", "YES", default, "", "", "")


def build(creator, default):
    template = "${propertys}"
    return creator.create_item(template, [column(default)], "t", False)


@pytest.mark.parametrize(
    ("default", "expected"),
    [
        ("1", "# self.c = 1"),
        ("abc", "# self.c = abc"),
        ("2020-01-01", "# self.c = 2020-01-01"),
        ("a b", "# self.c = a b"),
    ],
)
def test_default_that_cannot_be_evaluated_is_kept_as_text(creator, default, expected):
    assert build(creator, default) == expected


def test_unexpected_eval_error_propagates(creator, monkeypatch):
    def boom(_):
        raise RuntimeError("boom")

    monkeypatch.setattr(create_item, "eval", boom, raising=False)

    with pytest.raises(RuntimeError, match="boom"):
        build(creator, "1")
