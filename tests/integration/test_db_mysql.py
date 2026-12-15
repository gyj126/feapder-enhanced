import datetime

import pytest

from feapder.db.mysqldb import MysqlDB

pytestmark = pytest.mark.integration

TABLE = "db_mysql_cases"


@pytest.fixture
def table(mysql_db):
    mysql_db.execute(f"DROP TABLE IF EXISTS {TABLE}")
    mysql_db.execute(
        f"CREATE TABLE {TABLE} ("
        "id INT PRIMARY KEY, name VARCHAR(32), extra VARCHAR(64), day DATE)"
    )
    yield TABLE
    mysql_db.execute(f"DROP TABLE IF EXISTS {TABLE}")


def test_from_url_connects():
    db = MysqlDB.from_url("mysql://root:feapder@127.0.0.1:13306/feapder_test")

    assert db.find("SELECT 1") == [(1,)]


def test_from_url_rejects_other_scheme():
    with pytest.raises(Exception, match="url error"):
        MysqlDB.from_url("redis://root:feapder@127.0.0.1:13306/feapder_test")


def test_add_and_find(mysql_db, table):
    assert mysql_db.add(f"INSERT INTO {table} (id, name) VALUES (1, 'a')") == 1
    assert mysql_db.add_smart(table, {"id": 2, "name": "b"}) == 1

    assert mysql_db.find(f"SELECT id, name FROM {table} ORDER BY id") == [
        (1, "a"),
        (2, "b"),
    ]
    assert mysql_db.find(f"SELECT id FROM {table} ORDER BY id", limit=1) == (1,)
    assert mysql_db.find(f"SELECT id FROM {table} ORDER BY id", limit=2) == [
        (1,),
        (2,),
    ]
    assert mysql_db.find(f"SELECT name FROM {table} WHERE id = %s", params=(2,)) == [
        ("b",)
    ]


def test_find_without_data(mysql_db, table):
    assert not mysql_db.find(f"SELECT * FROM {table}")
    assert not mysql_db.find(f"SELECT * FROM {table}", to_json=True)


def test_find_to_json_converts_columns(mysql_db, table):
    mysql_db.add_smart(
        table,
        {"id": 1, "name": "a", "extra": '{"k": 1}', "day": datetime.date(2024, 1, 2)},
    )
    mysql_db.add_smart(table, {"id": 2, "name": "[bad", "extra": "[1, 2]"})
    sql = f"SELECT id, name, extra, day FROM {table} ORDER BY id"

    assert mysql_db.find(sql, limit=1, to_json=True) == {
        "id": 1,
        "name": "a",
        "extra": {"k": 1},
        "day": "2024-01-02",
    }
    assert mysql_db.find(sql, to_json=True) == [
        {"id": 1, "name": "a", "extra": {"k": 1}, "day": "2024-01-02"},
        {"id": 2, "name": "[bad", "extra": [1, 2], "day": None},
    ]
    assert mysql_db.find(sql, limit=1, to_json=True, conver_col=False) == {
        "id": 1,
        "name": "a",
        "extra": '{"k": 1}',
        "day": datetime.date(2024, 1, 2),
    }


def test_add_smart_insert_ignore_and_auto_update(mysql_db, table):
    mysql_db.add_smart(table, {"id": 1, "name": "a"})

    assert mysql_db.add_smart(table, {"id": 1, "name": "b"}, insert_ignore=True) == 0
    mysql_db.add_smart(table, {"id": 1, "name": "c"}, update_columns=["name"])
    assert mysql_db.find(f"SELECT name FROM {table}") == [("c",)]


def test_add_failure_returns_none_and_calls_callback(mysql_db, table):
    errors = []
    mysql_db.add_smart(table, {"id": 1, "name": "a"})

    assert (
        mysql_db.add(
            f"INSERT INTO {table} (id, name) VALUES (1, 'a')",
            exception_callfunc=errors.append,
        )
        is None
    )
    assert len(errors) == 1
    assert "Duplicate entry" in str(errors[0])


def test_add_batch(mysql_db, table):
    sql = f"INSERT IGNORE INTO {table} (id, name) VALUES (%s, %s)"

    assert mysql_db.add_batch(sql, [[1, "a"], [2, "b"]]) == 2
    assert mysql_db.add_batch(sql, [[2, "b"], [3, "c"]]) == 1
    assert mysql_db.add_batch(f"INSERT INTO missing_{table} VALUES (%s)", [[1]]) is None


def test_add_batch_smart(mysql_db, table):
    assert mysql_db.add_batch_smart(table, [{"id": 1, "name": "a"}, {"id": 2}]) == 2
    assert mysql_db.find(f"SELECT id, name FROM {table} ORDER BY id") == [
        (1, "a"),
        (2, None),
    ]

    mysql_db.add_batch_smart(
        table, [{"id": 1, "name": "x"}, {"id": 3, "name": "y"}], update_columns=["name"]
    )
    assert mysql_db.find(f"SELECT id, name FROM {table} ORDER BY id") == [
        (1, "x"),
        (2, None),
        (3, "y"),
    ]


def test_update_and_update_smart(mysql_db, table):
    mysql_db.add_batch_smart(table, [{"id": 1, "name": "a"}, {"id": 2, "name": "b"}])

    assert mysql_db.update(f"UPDATE {table} SET name = 'z'") == 2
    assert mysql_db.update_smart(table, {"name": "y"}, "id = 1") == 1
    assert mysql_db.update_smart(table, {"name": "y"}, "id = 99") == 0
    assert mysql_db.update(f"UPDATE missing_{table} SET name = 'z'") is None
    assert mysql_db.find(f"SELECT name FROM {table} ORDER BY id") == [("y",), ("z",)]


def test_delete(mysql_db, table):
    mysql_db.add_batch_smart(table, [{"id": 1}, {"id": 2}])

    assert mysql_db.delete(f"DELETE FROM {table} WHERE id = 1") == 1
    assert mysql_db.delete(f"DELETE FROM missing_{table}") is None
    assert mysql_db.find(f"SELECT id FROM {table}") == [(2,)]


def test_execute(mysql_db, table):
    assert (
        mysql_db.execute(
            f"INSERT INTO {table} (id, name) VALUES (%s, %s)", params=(1, "a'b")
        )
        == 1
    )
    assert mysql_db.execute(f"SELECT * FROM missing_{table}") is None
    assert mysql_db.find(f"SELECT name FROM {table}") == [("a'b",)]


def test_connection_pool_helpers(mysql_db):
    conn, cursor = mysql_db.get_connection()
    cursor.execute("SELECT 1")
    assert cursor.fetchall() == [(1,)]
    mysql_db.close_connection(conn, cursor)

    assert mysql_db.size_of_connect_pool() >= 1
    assert mysql_db.size_of_connections() >= 0


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("a\\nb", "a\nb"),
        ("\\'q\\'", "'q'"),
        ('\\"q\\"', '"q"'),
        ("a\\\\b", "a\\b"),
        (1, 1),
    ],
)
def test_unescape_string(value, expected):
    assert MysqlDB.unescape_string(value) == expected


def test_commit_reply_lost_can_retry_idempotently(mysql_db, monkeypatch):
    from unittest.mock import Mock

    mysql_db.execute("DROP TABLE IF EXISTS commit_recovery")
    mysql_db.execute("CREATE TABLE commit_recovery (id INT PRIMARY KEY)")
    sql = "INSERT IGNORE INTO commit_recovery VALUES (1)"
    connection, cursor = mysql_db.get_connection()

    def lost_reply():
        connection.commit()
        raise OSError("reply lost")

    proxy = Mock(wraps=connection)
    proxy.commit.side_effect = lost_reply
    with monkeypatch.context() as patch:
        patch.setattr(mysql_db, "get_connection", lambda: (proxy, cursor))
        assert mysql_db.add(sql) is None
    assert mysql_db.add(sql) == 0
    assert mysql_db.find("SELECT COUNT(*) FROM commit_recovery")[0][0] == 1
    mysql_db.execute("DROP TABLE commit_recovery")
