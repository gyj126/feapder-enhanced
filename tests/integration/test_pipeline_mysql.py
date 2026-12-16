import pytest

from feapder.pipelines.mysql_pipeline import MysqlPipeline

pytestmark = pytest.mark.integration

TABLE = "pipeline_goods"


@pytest.fixture
def table(mysql_db):
    mysql_db.execute(
        f"CREATE TABLE IF NOT EXISTS {TABLE} "
        "(id INT PRIMARY KEY, title VARCHAR(32), price INT)"
    )
    mysql_db.execute(f"TRUNCATE TABLE {TABLE}")
    yield TABLE
    mysql_db.execute(f"DROP TABLE IF EXISTS {TABLE}")


def rows(mysql_db):
    return mysql_db.find(f"SELECT id, title, price FROM {TABLE} ORDER BY id")


def test_save_items_inserts_and_ignores_duplicates(mysql_db, table):
    pipeline = MysqlPipeline()

    assert pipeline.save_items(table, [{"id": 1, "title": "a", "price": 10}])
    assert pipeline.save_items(
        table,
        [{"id": 1, "title": "changed", "price": 99}, {"id": 2, "title": "b"}],
    )
    assert pipeline.save_items(table, [{"id": 2, "title": "dup"}])

    assert rows(mysql_db) == [(1, "a", 10), (2, "b", None)]


def test_save_items_returns_false_on_sql_error(table):
    assert MysqlPipeline().save_items(table, [{"missing_column": 1}]) is False


def test_update_items_with_update_keys(mysql_db, table):
    pipeline = MysqlPipeline()
    pipeline.save_items(table, [{"id": 1, "title": "a", "price": 10}])

    assert pipeline.update_items(
        table,
        [{"id": 1, "title": "new", "price": 20}, {"id": 2, "title": "b", "price": 5}],
        update_keys=("price",),
    )

    assert rows(mysql_db) == [(1, "a", 20), (2, "b", 5)]


def test_update_items_with_empty_update_keys_updates_all_columns(mysql_db, table):
    pipeline = MysqlPipeline()
    pipeline.save_items(table, [{"id": 1, "title": "a", "price": 10}])

    assert pipeline.update_items(
        table, [{"id": 1, "title": "new", "price": 20}], update_keys=()
    )

    assert rows(mysql_db) == [(1, "new", 20)]


def test_mixed_updates_preserve_unspecified_columns_and_order(mysql_db, table):
    pipeline = MysqlPipeline()
    assert pipeline.save_items(table, [{"id": 1, "title": "None", "price": 10}])
    assert pipeline.update_items(
        table,
        [
            {"id": 1, "title": "a"},
            {"id": 1, "title": "b", "price": 20},
            {"id": 1, "title": "c"},
        ],
    )
    assert rows(mysql_db) == [(1, "c", 20)]
