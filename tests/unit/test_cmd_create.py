import io
import subprocess
import sys
from unittest.mock import Mock

import pytest

from feapder.commands.create import (
    CreateCookies,
    CreateInit,
    CreateItem,
    CreateJson,
    CreateKafkaItem,
    CreateParams,
    CreateProject,
    CreateSetting,
    CreateSpider,
    CreateTable,
    create_cookies,
    create_item,
    create_json,
    create_project,
    create_spider,
    create_table,
)


@pytest.fixture
def workdir(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("FEAPDER_USER", "tester")
    return tmp_path


def answer(monkeypatch, *replies):
    replies_iter = iter(replies)
    monkeypatch.setattr("builtins.input", lambda prompt="": next(replies_iter))


def clipboard(monkeypatch, module, text):
    monkeypatch.setattr(module.pyperclip, "paste", lambda: text)


@pytest.mark.parametrize(
    "deal_file_info",
    [
        create_item.deal_file_info,
        create_project.deal_file_info,
        create_spider.deal_file_info,
    ],
)
def test_deal_file_info_uses_env_user(monkeypatch, deal_file_info):
    monkeypatch.setenv("FEAPDER_USER", "tester")
    monkeypatch.setattr("feapder.utils.tools.get_current_date", lambda: "2026-01-01")

    assert deal_file_info("{DATE} {USER}") == "2026-01-01 tester"


def test_deal_file_info_falls_back_to_login_user(monkeypatch):
    monkeypatch.delenv("FEAPDER_USER", raising=False)
    monkeypatch.setattr(create_spider.getpass, "getuser", lambda: "login_user")

    assert create_spider.deal_file_info("{USER}") == "login_user"


@pytest.mark.parametrize(
    ("key", "expected"),
    [
        ("test_spider", "test_spider"),
        ("TestSpider", "test_spider"),
        ("testSpider", "test_spider"),
        ("ABCSpider", "abcs_pider"),  # 连续大写的现有行为
    ],
)
def test_cover_to_underline(key, expected):
    assert CreateSpider().cover_to_underline(key) == expected


@pytest.mark.parametrize(
    "spider_type", ["AirSpider", "Spider", "TaskSpider", "BatchSpider", "FileSpider"]
)
def test_create_spider_writes_file(workdir, capsys, spider_type):
    CreateSpider().create("TestSpider", spider_type)

    content = (workdir / "test_spider.py").read_text(encoding="utf-8")
    assert f"class TestSpider(feapder.{spider_type}):" in content
    assert "@author: tester" in content
    assert "{DATE}" not in content
    assert (
        capsys.readouterr().out == "TestSpider test_spider.py\n\nTestSpider 生成成功\n"
    )
    assert not (workdir / "__init__.py").exists()


def test_create_spider_in_spiders_dir_updates_init(workdir, monkeypatch):
    spiders = workdir / "spiders"
    spiders.mkdir()
    monkeypatch.chdir(spiders)

    CreateSpider().create("test_spider", "AirSpider")

    assert (spiders / "__init__.py").read_text(encoding="utf-8") == (
        '__all__ = [\n    "test_spider"\n]'
    )


def test_create_spider_rejects_invalid_name(workdir, capsys):
    CreateSpider().create("1spider", "AirSpider")

    assert capsys.readouterr().out == "爬虫命名不符合规范，请用蛇形或驼峰命名方式\n"
    assert list(workdir.iterdir()) == []


def test_create_spider_unknown_type():
    with pytest.raises(ValueError, match="spider type error"):
        CreateSpider().get_spider_template("XSpider")


def test_create_spider_keeps_existing_file_when_declined(workdir, monkeypatch, capsys):
    (workdir / "test_spider.py").write_text("old", encoding="utf-8")
    answer(monkeypatch, "n")

    CreateSpider().create("test_spider", "AirSpider")

    assert (workdir / "test_spider.py").read_text(encoding="utf-8") == "old"
    assert capsys.readouterr().out.endswith("取消覆盖  退出\n")


def test_create_spider_overwrites_when_confirmed(workdir, monkeypatch):
    (workdir / "test_spider.py").write_text("old", encoding="utf-8")
    answer(monkeypatch, "y")

    CreateSpider().create("test_spider", "Spider")

    assert "class TestSpider(feapder.Spider):" in (
        workdir / "test_spider.py"
    ).read_text(encoding="utf-8")


def test_create_project(workdir, capsys):
    CreateProject().create("demo")

    project = workdir / "demo"
    main = (project / "main.py").read_text(encoding="utf-8")
    assert "@author: tester" in main
    assert "{DATE}" not in main
    assert (project / "setting.py").exists()
    assert (project / "items" / "__init__.py").exists()
    assert (project / "spiders" / "__init__.py").exists()
    assert (project / "README.md").exists()
    assert capsys.readouterr().out == "\ndemo 项目生成成功\n"


def test_created_project_entry_runs(workdir):
    CreateProject().create("demo")
    project = workdir / "demo"

    demo_spider = (project / "spiders" / "demo_spider.py").read_text(encoding="utf-8")
    assert "@author: tester" in demo_spider
    result = subprocess.run(
        [sys.executable, "main.py", "--help"],
        cwd=project,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    assert "--crawl_demo" in result.stdout


def test_create_project_existing(workdir, capsys):
    (workdir / "demo").mkdir()

    CreateProject().create("demo")

    assert capsys.readouterr().out == "demo 项目已经存在\n"
    assert list((workdir / "demo").iterdir()) == []


def test_create_setting(workdir, capsys):
    CreateSetting().create()

    assert "MYSQL_IP" in (workdir / "setting.py").read_text(encoding="utf-8")
    assert capsys.readouterr().out == "配置文件生成成功\n"


def test_create_setting_declined(workdir, monkeypatch, capsys):
    (workdir / "setting.py").write_text("old", encoding="utf-8")
    answer(monkeypatch, "n")

    CreateSetting().create()

    assert (workdir / "setting.py").read_text(encoding="utf-8") == "old"
    assert capsys.readouterr().out == "取消覆盖  退出\n"


def test_create_init(workdir):
    for name in ("b_spider.py", "a_spider.py", "__init__.py", "notes.txt"):
        (workdir / name).write_text("", encoding="utf-8")

    CreateInit().create()

    text = (workdir / "__init__.py").read_text(encoding="utf-8")
    assert text.startswith("__all__ = [")
    assert '"a_spider"' in text
    assert '"b_spider"' in text
    assert "notes" not in text
    assert '"__init__"' not in text


def test_create_kafka_item(workdir, capsys):
    CreateKafkaItem().create("user_event")

    content = (workdir / "user_event_item.py").read_text(encoding="utf-8")
    assert "class UserEventItem(KafkaItem):" in content
    assert '__topic_name__ = "user_event"' in content
    assert "command: feapder create -i user_event" in content
    assert "@author: tester" in content
    assert capsys.readouterr().out == "\nuser_event_item.py 生成成功\n"


def test_create_kafka_item_in_items_dir_updates_init(workdir, monkeypatch):
    items = workdir / "items"
    items.mkdir()
    monkeypatch.chdir(items)

    CreateKafkaItem().create("user_event")

    assert '"user_event_item"' in (items / "__init__.py").read_text(encoding="utf-8")


@pytest.fixture
def item_creator(monkeypatch):
    monkeypatch.setattr(create_item, "MysqlDB", Mock)
    return CreateItem()


def test_convert_table_name_to_hump(item_creator):
    assert item_creator.convert_table_name_to_hump("spider_data_list") == (
        "SpiderDataList"
    )


COLUMNS = [
    ("id", "int", "NO", None, "auto_increment", "PRI", "主键"),
    ("title", "varchar(255)", "YES", None, "", "", "标题"),
    ("count", "int", "YES", "0", "", "", ""),
    ("crawl_time", "datetime", "YES", "CURRENT_TIMESTAMP", "", "", ""),
]


def test_create_item_properties(item_creator, monkeypatch):
    monkeypatch.setenv("FEAPDER_USER", "tester")
    template = item_creator.get_item_template("Item")

    result = item_creator.create_item(template, COLUMNS, "spider_data", False)

    assert "class SpiderDataItem(Item):" in result
    assert '__table_name__ = "spider_data"' in result
    assert "command: feapder create -i spider_data\n" in result
    assert (
        "        # self.id = None  # 主键\n"
        "        self.title = None  # 标题\n"
        "        # self.count = 0\n"
        "        # self.crawl_time = None\n"
    ) in result


def test_create_update_item_support_dict(item_creator, monkeypatch):
    monkeypatch.setenv("FEAPDER_USER", "tester")
    template = item_creator.get_item_template("UpdateItem")

    result = item_creator.create_item(template, COLUMNS, "spider_data", True)

    assert "class SpiderDataItem(UpdateItem):" in result
    assert "command: feapder create -i spider_data 1\n" in result
    assert "        self.title = kwargs.get('title')  # 标题\n" in result
    assert "        # self.count = kwargs.get('count')\n" in result


def test_create_item_missing_table(item_creator, capsys):
    item_creator._db.find = Mock(return_value=[])

    with pytest.raises(KeyError, match="mysql数据库中无 nope 表"):
        item_creator.create("nope", "Item", False)

    assert capsys.readouterr().out == "[]\n"


def test_create_item_writes_files(item_creator, workdir):
    item_creator._db.find = Mock(side_effect=[[("spider_data",)], COLUMNS])

    item_creator.create("spider_%", "Item", False)

    assert "class SpiderDataItem(Item):" in (workdir / "spider_data_item.py").read_text(
        encoding="utf-8"
    )


def test_create_json(monkeypatch, capsys):
    answer(monkeypatch, "")
    clipboard(
        monkeypatch,
        create_json,
        "Host: example.com\nAccept:\t*/*\nAccept: text/html\n\nignored: x",
    )

    CreateJson().create()

    out = capsys.readouterr().out
    assert out.endswith(
        '{\n    "Host": "example.com",\n    "Accept": "*/*&text/html"\n}\n'
    )


def test_create_sort_json(monkeypatch, capsys):
    answer(monkeypatch, "")
    clipboard(monkeypatch, create_json, "b: 2\na: 1")

    CreateJson().create(sort_keys=True)

    assert capsys.readouterr().out.endswith('{\n    "a": "1",\n    "b": "2"\n}\n')


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        (
            '[{"name": "a", "value": "1"}, {"name": "b", "value": "2"}]',
            "{'a': '1', 'b': '2'}",
        ),
        ("a=1; b=2", "{'a': '1', 'b': '2'}"),
    ],
)
def test_create_cookies(monkeypatch, capsys, text, expected):
    answer(monkeypatch, "")
    clipboard(monkeypatch, create_cookies, text)

    CreateCookies().create()

    assert capsys.readouterr().out == f"{text}\n\n{expected}\n"


def test_create_params(monkeypatch, capsys):
    monkeypatch.setattr(
        sys, "stdin", io.StringIO("https://example.com/s?a=1&\nb=x=y\n\n")
    )

    CreateParams().create()

    assert capsys.readouterr().out == (
        "请输入请求地址\n"
        'url = "https://example.com/s"\n'
        'params = {\n    "a": "1",\n    "b": "x=y"\n}\n'
    )


@pytest.fixture
def table_creator(monkeypatch):
    monkeypatch.setattr(create_table, "MysqlDB", Mock)
    return CreateTable()


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (1, "int"),
        (True, "int"),
        (1.5, "double"),
        ("2026-01-01", "date"),
        ("2026-01-01 10:00:00", "datetime"),
        ("x" * 51, "text"),
        ("x", "varchar(255)"),
        ({"a": 1}, "longtext"),
        ([1], "longtext"),
        (None, "varchar(255)"),
    ],
)
def test_get_key_type(table_creator, value, expected):
    assert table_creator.get_key_type(value) == expected


def test_create_table_rejects_non_dict(table_creator, monkeypatch):
    answer(monkeypatch, "")
    clipboard(monkeypatch, create_table, "[1, 2]")

    with pytest.raises(Exception, match="表数据格式不正确"):
        table_creator.create("t")


def test_create_table_sql(table_creator, monkeypatch, capsys):
    monkeypatch.setattr(create_table.setting, "MYSQL_DB", "db")
    answer(monkeypatch, "", "x", "y", "y", "", "y", "id，userName")
    clipboard(monkeypatch, create_table, '{"id": 1, "userName": "a"}')
    table_creator._db.execute = Mock(return_value=0)

    table_creator.create("t")

    sql = table_creator._db.execute.call_args.args[0]
    assert "CREATE TABLE `db`.`t` (" in sql
    assert "`data_id` int COMMENT '原始数据id'," in sql
    assert "`user_name` varchar(255) COMMENT ''," in sql
    assert "`batch_date` date COMMENT '批次时间'," in sql
    assert "UNIQUE `idx` USING BTREE (`id`,`userName`) comment ''," in sql
    out = capsys.readouterr().out
    assert out.endswith("\nt 创建成功\n注意手动检查下字段类型，确保无误！！！\n")


def test_create_table_failure_message(table_creator, monkeypatch, capsys):
    answer(monkeypatch, "", "n", "n")
    clipboard(monkeypatch, create_table, '{"a": 1}')
    table_creator._db.execute = Mock(return_value=None)

    table_creator.create("t")

    sql = table_creator._db.execute.call_args.args[0]
    assert "batch_date" not in sql
    assert "UNIQUE" not in sql
    assert capsys.readouterr().out.endswith("\nt 创建失败\n")
