import pytest

from feapder.dedup.file_dedup import MysqlFileDedup, RedisFileDedup

pytestmark = pytest.mark.integration

TABLE = "test_dedup_file_dedup"


@pytest.fixture
def mysql_table(mysql_db, monkeypatch):
    monkeypatch.setattr(MysqlFileDedup, "_table_ensured", set())
    mysql_db.execute(f"DROP TABLE IF EXISTS `{TABLE}`")
    yield TABLE
    mysql_db.execute(f"DROP TABLE IF EXISTS `{TABLE}`")


def test_mysql_file_dedup(mysql_db, mysql_table):
    dedup = MysqlFileDedup(table=mysql_table, mysqldb=mysql_db)
    url = "https://example.com/a.png?sign=xxx"

    assert dedup.get(url) is None
    dedup.set(url, "/data/a.png")
    assert dedup.get(url) == "/data/a.png"
    dedup.set(url, "/data/b.png")
    assert dedup.get(url) == "/data/b.png"
    assert mysql_db.find(f"SELECT count(*) FROM `{mysql_table}`") == [(1,)]


def test_redis_file_dedup(redis_db):
    dedup = RedisFileDedup("h_file_dedup", expire_time=60)

    assert dedup.get("url") is None
    dedup.set("url", "result")
    assert dedup.get("url") == "result"
    assert 0 < redis_db._redis.ttl("h_file_dedup") <= 60


def test_redis_file_dedup_without_expire(redis_db):
    dedup = RedisFileDedup("h_file_dedup")
    dedup.set("url", "result")
    assert redis_db._redis.ttl("h_file_dedup") == -1
