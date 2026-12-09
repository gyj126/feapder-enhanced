import pytest

import feapder.setting as setting
from feapder.db.mysqldb import MysqlDB
from feapder.db.redisdb import RedisDB

# 与 tests/docker-compose.yml 及 .github/workflows/ci.yml 中的服务保持一致
SERVICE_SETTINGS = {
    "MYSQL_IP": "127.0.0.1",
    "MYSQL_PORT": 13306,
    "MYSQL_DB": "feapder_test",
    "MYSQL_USER_NAME": "root",
    "MYSQL_USER_PASS": "feapder",
    "REDISDB_IP_PORTS": "127.0.0.1:16379",
    "REDISDB_USER_PASS": None,
    "REDISDB_DB": 0,
    "KAFKA_BOOTSTRAP_SERVERS": "127.0.0.1:19092",
    "INFLUXDB_URL": "http://127.0.0.1:18086",
    "INFLUXDB_TOKEN": "feapder-test-token",
    "INFLUXDB_ORG": "feapder",
    "INFLUXDB_BUCKET": "crawler",
    "INFLUXDB_MEASUREMENT": "crawler",
}


@pytest.fixture(autouse=True)
def service_settings(monkeypatch):
    for key, value in SERVICE_SETTINGS.items():
        monkeypatch.setattr(setting, key, value)


@pytest.fixture
def redis_db():
    db = RedisDB()
    yield db
    db._redis.flushdb()


@pytest.fixture
def mysql_db():
    return MysqlDB()
