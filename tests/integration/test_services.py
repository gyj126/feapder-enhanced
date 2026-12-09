import pytest

pytestmark = pytest.mark.integration


def test_redis_roundtrip(redis_db):
    redis_db.strset("feapder_test:key", "value")

    assert redis_db.strget("feapder_test:key") == "value"


def test_mysql_roundtrip(mysql_db):
    mysql_db.execute(
        "CREATE TABLE IF NOT EXISTS smoke (id INT PRIMARY KEY, name VARCHAR(32))"
    )
    mysql_db.execute("TRUNCATE TABLE smoke")
    mysql_db.add_smart("smoke", {"id": 1, "name": "feapder"})

    assert mysql_db.find("SELECT id, name FROM smoke") == [(1, "feapder")]
