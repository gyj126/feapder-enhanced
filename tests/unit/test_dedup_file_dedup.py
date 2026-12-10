import hashlib

import pytest

from feapder.dedup import file_dedup
from feapder.dedup.file_dedup import FileDedup, MysqlFileDedup, RedisFileDedup


class FakeMysqlDB:
    def __init__(self, rows=None):
        self.rows = rows or {}
        self.executed = []

    def execute(self, sql, params=None):
        self.executed.append((sql, params))
        return 1

    def find(self, sql, limit=0, params=None):
        url_hash = params[0]
        return (self.rows[url_hash],) if url_hash in self.rows else ()


class FakeRedis:
    def __init__(self):
        self.expires = []

    def expire(self, name, time):
        self.expires.append((name, time))


class FakeRedisDB:
    def __init__(self):
        self.hashes = {}
        self._redis = FakeRedis()

    def hget(self, table, key):
        return self.hashes.get(table, {}).get(key)

    def hset(self, table, key, value):
        self.hashes.setdefault(table, {})[key] = value


@pytest.fixture(autouse=True)
def reset_ensured_tables(monkeypatch):
    monkeypatch.setattr(MysqlFileDedup, "_table_ensured", set())


@pytest.fixture
def fake_redisdb(monkeypatch):
    db = FakeRedisDB()
    monkeypatch.setattr(file_dedup, "RedisDB", lambda: db)
    return db


def test_base_file_dedup_is_noop():
    dedup = FileDedup()
    assert dedup.get("url") is None
    assert dedup.set("url", "result") is None
    assert dedup.close() is None


@pytest.mark.parametrize("url", ["https://example.com/a.png", "中文键", ""])
def test_hash_url_is_md5_hex(url):
    assert MysqlFileDedup.hash_url(url) == hashlib.md5(url.encode()).hexdigest()
    assert len(MysqlFileDedup.hash_url(url)) == 32


def test_mysql_file_dedup_creates_table_once():
    db = FakeMysqlDB()
    MysqlFileDedup(table="t_dedup", mysqldb=db)
    MysqlFileDedup(table="t_dedup", mysqldb=db)

    assert len(db.executed) == 1
    sql, params = db.executed[0]
    assert sql.startswith("CREATE TABLE IF NOT EXISTS `t_dedup`")
    assert params is None


def test_mysql_file_dedup_get_and_set():
    url = "https://example.com/a.png"
    db = FakeMysqlDB(rows={MysqlFileDedup.hash_url(url): "/data/a.png"})
    dedup = MysqlFileDedup(table="t_dedup", mysqldb=db)

    assert dedup.get(url) == "/data/a.png"
    assert dedup.get("https://example.com/other.png") is None

    dedup.set(url, "/data/b.png")
    sql, params = db.executed[-1]
    assert "ON DUPLICATE KEY UPDATE" in sql
    assert params == (url, MysqlFileDedup.hash_url(url), "/data/b.png")


def test_redis_file_dedup_get_and_set(fake_redisdb):
    dedup = RedisFileDedup("h_dedup")

    assert dedup.get("url") is None
    dedup.set("url", "result")
    assert dedup.get("url") == "result"
    assert fake_redisdb._redis.expires == []


def test_redis_file_dedup_decodes_bytes_and_empty(fake_redisdb):
    dedup = RedisFileDedup("h_dedup")
    fake_redisdb.hashes["h_dedup"] = {"a": b"result", "b": ""}

    assert dedup.get("a") == "result"
    assert dedup.get("b") is None


def test_redis_file_dedup_refreshes_expire(fake_redisdb):
    dedup = RedisFileDedup("h_dedup", expire_time=60)
    dedup.set("url", "result")
    assert fake_redisdb._redis.expires == [("h_dedup", 60)]
