import pytest

from feapder.commands.create import CreateItem, CreateTable, create_table

pytestmark = pytest.mark.integration

TABLE = "cmd_create_demo"


@pytest.fixture
def demo_table(mysql_db):
    mysql_db.execute(f"DROP TABLE IF EXISTS {TABLE}")
    yield TABLE
    mysql_db.execute(f"DROP TABLE IF EXISTS {TABLE}")


def test_create_table_then_item(demo_table, mysql_db, tmp_path, monkeypatch, capsys):
    replies = iter(["", "y", "y", "url"])
    monkeypatch.setattr("builtins.input", lambda prompt="": next(replies))
    monkeypatch.setattr(
        create_table.pyperclip,
        "paste",
        lambda: '{"id": 1, "title": "t", "url": "https://example.com/", "score": 1.5}',
    )

    CreateTable().create(demo_table)

    assert capsys.readouterr().out.endswith(
        f"\n{demo_table} 创建成功\n注意手动检查下字段类型，确保无误！！！\n"
    )
    columns = [row[0] for row in mysql_db.find(f"SHOW COLUMNS FROM {demo_table}")]
    assert columns == [
        "id",
        "data_id",
        "title",
        "url",
        "score",
        "batch_date",
        "crawl_time",
    ]

    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("FEAPDER_USER", "tester")

    CreateItem().create(demo_table, "Item", False)

    content = (tmp_path / f"{demo_table}_item.py").read_text(encoding="utf-8")
    assert "class CmdCreateDemoItem(Item):" in content
    assert f'__table_name__ = "{demo_table}"' in content
    assert "# self.id = None  # id主键" in content
    assert "self.data_id = None  # 原始数据id" in content
    assert "self.title = None" in content
    assert "self.score = None" in content
    assert "# self.crawl_time = None  # 采集时间" in content


def test_create_item_fuzzy_match(demo_table, mysql_db, tmp_path, monkeypatch):
    mysql_db.execute(f"CREATE TABLE {demo_table} (`name` varchar(20) DEFAULT 'x')")
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("FEAPDER_USER", "tester")

    CreateItem().create("cmd_create_dem%", "UpdateItem", True)

    content = (tmp_path / f"{demo_table}_item.py").read_text(encoding="utf-8")
    assert "class CmdCreateDemoItem(UpdateItem):" in content
    assert f"command: feapder create -i {demo_table} 1" in content
    assert "# self.name = kwargs.get('name')" in content
