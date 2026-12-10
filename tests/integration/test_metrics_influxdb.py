import uuid

import pytest
from influxdb_client import InfluxDBClient

import feapder.setting as setting
from feapder.utils import metrics

pytestmark = pytest.mark.integration


@pytest.fixture
def influx():
    client = InfluxDBClient(
        url=setting.INFLUXDB_URL, token=setting.INFLUXDB_TOKEN, org=setting.INFLUXDB_ORG
    )
    yield client
    client.close()


@pytest.fixture
def bucket(influx):
    name = f"feapder_test_{uuid.uuid4().hex[:8]}"
    # 同进程内其他用例（如爬虫端到端测试）可能已初始化 metrics，init 会被忽略
    metrics.close()
    yield name
    metrics.close()
    found = influx.buckets_api().find_bucket_by_name(name)
    if found:
        influx.buckets_api().delete_bucket(found)


@pytest.mark.parametrize("project", ["demo", None])
def test_emit_counter_written_to_auto_created_bucket(influx, bucket, project):
    metrics.init(
        influxdb_bucket=bucket,
        bucket_retention_duration="1d",
        default_tags={"project": project, "spider": "MySpider"},
    )
    metrics.emit_counter("download_total", count=3, classify="document")
    metrics.emit_counter("download_total", count=2, classify="document")
    metrics.flush()

    created = influx.buckets_api().find_bucket_by_name(bucket)
    assert created.retention_rules[0].every_seconds == 86400

    # 打点时间戳为秒级补随机纳秒位，可能略晚于 now()，查询截止时间需放宽
    tables = influx.query_api().query(
        f'from(bucket: "{bucket}") |> range(start: -1h, stop: 1m) '
        '|> filter(fn: (r) => r._field == "_count")'
    )
    records = [record for table in tables for record in table.records]
    print(
        "DEBUG",
        [
            (
                r.values.get("_key"),
                r.values.get("_classify"),
                r.get_value(),
                r.values.get("spider"),
            )
            for r in records
        ],
        [
            (t.records[0].values.get("_field"), len(t.records))
            for t in influx.query_api().query(
                f'from(bucket: "{bucket}") |> range(start: -1h)'
            )
        ],
    )
    assert sum(record.get_value() for record in records) == 5
    assert {record.values["spider"] for record in records} == {"MySpider"}
    assert {record.values.get("project") for record in records} == {project}
