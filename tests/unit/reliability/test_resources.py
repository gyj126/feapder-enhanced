"""验证生产日志和监控资源生命周期。"""

from __future__ import annotations

from unittest.mock import Mock

import pytest

from feapder.db import mysqldb, redisdb
from feapder.utils import metrics


def test_credentials_never_logged(monkeypatch):
    error = mysqldb.pymysql.err.OperationalError(1045, "mysql://test:xxx@localhost/db")
    log = Mock()
    monkeypatch.setattr(mysqldb, "PooledDB", Mock(side_effect=error))
    monkeypatch.setattr(mysqldb, "log", log)
    mysqldb.MysqlDB(
        ip="localhost", port=3306, user_name="test", user_pass="xxx", db="demo"
    )
    assert "xxx" not in repr(log.error.call_args)
    db = redisdb.RedisDB.__new__(redisdb.RedisDB)
    db._ip_ports = "localhost"
    db._db = 0
    db._user_pass = "xxx"
    for db._url in (None, "redis://user:xxx@localhost/0?password=xxx"):
        assert "xxx" not in repr(db)
    with pytest.raises(Exception, match="url error") as exc:
        mysqldb.MysqlDB.from_url("invalid://user:xxx@localhost/db")
    assert "xxx" not in str(exc.value)


def test_emitter_close_is_idempotent():
    client = Mock()
    emitter = metrics.MetricsEmitter(client)
    emitter.close()
    emitter.close()
    client.write_api.return_value.close.assert_called_once()
    client.close.assert_called_once()


def test_client_is_closed_if_init_fails(monkeypatch):
    client = Mock()
    client.write_api.side_effect = RuntimeError("startup")
    monkeypatch.setattr(metrics, "InfluxDBClient", Mock(return_value=client))
    monkeypatch.setattr(metrics, "_emitter", None)
    with pytest.raises(RuntimeError, match="startup"):
        metrics.init(
            influxdb_url="http://localhost",
            influxdb_token="xxx",
            influxdb_org="test",
            influxdb_bucket="test",
        )
    client.close.assert_called_once()
    assert metrics._emitter is None


def test_air_start_exception_closes_metrics(monkeypatch):
    from feapder import AirSpider

    spider = AirSpider()
    spider.start_callback = Mock(side_effect=RuntimeError("start"))
    monkeypatch.setattr(metrics, "close", Mock())
    with pytest.raises(RuntimeError, match="start"):
        spider.run()
    metrics.close.assert_called_once()


def test_failed_cursor_creation_releases_connection():
    db = mysqldb.MysqlDB.__new__(mysqldb.MysqlDB)
    db.connect_pool = Mock()
    connection = db.connect_pool.connection.return_value
    connection.cursor.side_effect = OSError("cursor")
    assert db.update("update jobs set state=0") is None
    connection.close.assert_called_once()
