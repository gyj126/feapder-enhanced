import sys
from unittest.mock import Mock

import pytest

import feapder.setting as setting
from feapder.commands import create_builder

CREATORS = (
    "CreateCookies",
    "CreateInit",
    "CreateItem",
    "CreateJson",
    "CreateKafkaItem",
    "CreateParams",
    "CreateProject",
    "CreateSetting",
    "CreateSpider",
    "CreateTable",
)


@pytest.fixture
def creators(monkeypatch):
    mocks = {name: Mock() for name in CREATORS}
    for name, mock in mocks.items():
        monkeypatch.setattr(create_builder, name, mock)
    return mocks


def run(monkeypatch, *argv):
    monkeypatch.setattr(sys, "argv", ["feapder create", *argv])
    create_builder.main()


def fake_choice(monkeypatch, result):
    choice = Mock()
    choice.return_value.get_choice.return_value = result
    monkeypatch.setattr(create_builder, "Choice", choice)
    return choice


@pytest.mark.parametrize(
    ("argv", "creator", "args", "kwargs"),
    [
        (("-p", "demo"), "CreateProject", ("demo",), {}),
        (("-t", "table"), "CreateTable", ("table",), {}),
        (("-init",), "CreateInit", (), {}),
        (("-j",), "CreateJson", (), {}),
        (("-sj",), "CreateJson", (), {"sort_keys": True}),
        (("-c",), "CreateCookies", (), {}),
        (("--setting",), "CreateSetting", (), {}),
        (("--params",), "CreateParams", (), {}),
    ],
)
def test_dispatch(monkeypatch, creators, argv, creator, args, kwargs):
    run(monkeypatch, *argv)

    creators[creator].return_value.create.assert_called_once_with(*args, **kwargs)
    called = [name for name, mock in creators.items() if mock.called]
    assert called == [creator]


@pytest.mark.parametrize(
    ("index", "item_type", "support_dict"),
    [
        (0, "Item", False),
        (1, "Item", True),
        (2, "UpdateItem", False),
        (3, "UpdateItem", True),
    ],
)
def test_item_choice(monkeypatch, creators, index, item_type, support_dict):
    fake_choice(monkeypatch, (index, "ignored"))

    run(monkeypatch, "-i", "spider_data")

    creators["CreateItem"].return_value.create.assert_called_once_with(
        "spider_data", item_type, support_dict
    )


def test_kafka_item_choice(monkeypatch, creators):
    choice = fake_choice(monkeypatch, (4, "KafkaItem table_name为topic名称"))

    run(monkeypatch, "-i", "topic")

    creators["CreateKafkaItem"].return_value.create.assert_called_once_with("topic")
    assert not creators["CreateItem"].called
    assert choice.call_args.args[0] == "请选择Item类型"


def test_spider_choice(monkeypatch, creators):
    choice = fake_choice(monkeypatch, (3, "BatchSpider"))

    run(monkeypatch, "-s", "my_spider")

    creators["CreateSpider"].return_value.create.assert_called_once_with(
        "my_spider", "BatchSpider"
    )
    assert choice.call_args.args == (
        "请选择爬虫模板",
        ["AirSpider", "Spider", "TaskSpider", "BatchSpider", "FileSpider"],
    )


@pytest.mark.parametrize("argv", [("-i", "x"), ("-s", "x")])
def test_cancelled_choice_creates_nothing(monkeypatch, creators, argv):
    fake_choice(monkeypatch, None)

    run(monkeypatch, *argv)

    assert not any(mock.called for mock in creators.values())


def test_mysql_options_override_setting(monkeypatch, creators):
    for key in (
        "MYSQL_IP",
        "MYSQL_PORT",
        "MYSQL_USER_NAME",
        "MYSQL_USER_PASS",
        "MYSQL_DB",
    ):
        monkeypatch.setattr(setting, key, getattr(setting, key))

    run(
        monkeypatch,
        "--host",
        "localhost",
        "--port",
        "3307",
        "--username",
        "xxx",
        "--password",
        "xxx_pass",
        "--db",
        "xxx_db",
        "-init",
    )

    assert setting.MYSQL_IP == "localhost"
    assert setting.MYSQL_PORT == 3307
    assert setting.MYSQL_USER_NAME == "xxx"
    assert setting.MYSQL_USER_PASS == "xxx_pass"
    assert setting.MYSQL_DB == "xxx_db"


def test_no_args_prints_help(monkeypatch, creators, capsys):
    run(monkeypatch)

    assert "生成器" in capsys.readouterr().out
    assert not any(mock.called for mock in creators.values())
