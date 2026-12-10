from __future__ import annotations

import datetime
import threading
from typing import ClassVar
from unittest.mock import Mock

import pytest

from feapder.core.parser_control import ParserControl
from feapder.utils import metrics


class FakeWriteApi:
    def __init__(self):
        self.written = []

    def write(self, *args, **kwargs):
        self.written.append(kwargs)

    def close(self):
        pass


class FakeBucketsApi:
    def __init__(self, existing):
        self.existing = set(existing)
        self.created = []

    def find_bucket_by_name(self, name):
        return name if name in self.existing else None

    def create_bucket(self, bucket_name=None, retention_rules=None, org=None):
        self.created.append((bucket_name, retention_rules))
        self.existing.add(bucket_name)


class FakeInfluxDBClient:
    existing_buckets: ClassVar[set[str]] = set()

    def __init__(self, *args, **kwargs):
        self._write_api = FakeWriteApi()
        self._buckets_api = FakeBucketsApi(self.existing_buckets)

    def write_api(self, *args, **kwargs):
        return self._write_api

    def buckets_api(self):
        return self._buckets_api

    def close(self):
        pass


@pytest.fixture
def clients(monkeypatch):
    monkeypatch.setattr(metrics, "_emitter", None)
    monkeypatch.setattr(metrics, "_inited_pid", None)
    monkeypatch.setattr(metrics, "_measurement", None)
    created = []

    def make_client(*args, **kwargs):
        client = FakeInfluxDBClient()
        created.append(client)
        return client

    monkeypatch.setattr(metrics, "InfluxDBClient", make_client)
    monkeypatch.setattr(FakeInfluxDBClient, "existing_buckets", set())
    yield created
    metrics.close()


def init(**kwargs):
    params = {
        "influxdb_url": "http://localhost:8086",
        "influxdb_token": "token",
        "influxdb_org": "org",
        "influxdb_bucket": "crawler",
        "influxdb_measurement": "crawler",
    }
    params.update(kwargs)
    metrics.init(**params)


def test_init_skipped_without_token(clients, monkeypatch):
    monkeypatch.setattr(metrics.setting, "INFLUXDB_TOKEN", None)

    init(influxdb_token=None)

    assert clients == []
    assert metrics._emitter is None


@pytest.mark.parametrize(
    ("existing", "retention", "created"),
    [
        ({"crawler"}, "180d", []),
        (set(), "0", [("crawler", None)]),
    ],
)
def test_init_creates_missing_bucket(clients, existing, retention, created):
    FakeInfluxDBClient.existing_buckets = existing

    init(bucket_retention_duration=retention)

    assert clients[0].buckets_api().created == created


def test_init_creates_bucket_with_retention_rule(clients):
    init(bucket_retention_duration="2d")

    ((name, rules),) = clients[0].buckets_api().created
    assert name == "crawler"
    assert rules.every_seconds == 2 * 86400


def test_reinit_with_different_args_is_ignored_with_warning(clients, caplog):
    init(default_tags={"spider": "one"})
    init(influxdb_measurement="another", default_tags={"spider": "two"})

    assert len(clients) == 1
    assert metrics._measurement == "crawler"
    assert "metrics already initialized in current process" in caplog.text


def test_emit_flush_writes_tagged_point(clients):
    init(default_tags={"project": "demo", "spider": "DemoSpider"})

    metrics.emit_counter(
        "download_total", count=2, classify="document", timestamp=1234567890
    )
    metrics.flush()

    (written,) = clients[0].write_api().written
    assert (written["bucket"], written["org"]) == ("crawler", "org")
    assert written["write_precision"] == metrics.WritePrecision.NS
    (point,) = written["record"]
    assert point["measurement"] == "crawler"
    assert point["fields"] == {"_count": 2}
    tags = point["tags"]
    assert (tags["project"], tags["spider"], tags["_classify"], tags["_key"]) == (
        "demo",
        "DemoSpider",
        "document",
        "download_total",
    )
    assert tags["hostname"]
    assert tags["pid"]


def test_explicit_process_tags_are_not_overridden():
    emitter = metrics.MetricsEmitter(FakeInfluxDBClient())

    point = emitter.get_counter_point(
        "crawler", key="k", tags={"hostname": "custom-host", "pid": "custom-pid"}
    )

    assert (point["tags"]["hostname"], point["tags"]["pid"]) == (
        "custom-host",
        "custom-pid",
    )


@pytest.mark.parametrize(
    ("duration", "seconds"),
    [("0", 0), ("", 0), ("30m", 1800), ("24h", 86400), ("2w", 1209600)],
)
def test_duration_to_seconds(duration, seconds):
    assert metrics._duration_to_seconds(duration) == seconds


def test_duration_to_seconds_rejects_unknown_unit():
    with pytest.raises(ValueError, match="invalid retention duration"):
        metrics._duration_to_seconds("10y")


class TestRecordResponseMetrics:
    @pytest.fixture
    def emitted(self, monkeypatch):
        emitted = Mock()
        monkeypatch.setattr(metrics, "emit_counter", emitted.counter)
        monkeypatch.setattr(metrics, "emit_timer", emitted.timer)
        return emitted

    def test_records_status_code_and_latency(self, emitted):
        response = Mock(status_code=404, elapsed=datetime.timedelta(seconds=1.5))

        ParserControl.record_response_metrics(None, response, "MySpider")

        emitted.counter.assert_called_once_with("404", 1, classify="http_status")
        emitted.timer.assert_called_once_with("MySpider", 1.5, classify="latency")

    def test_accepts_elapsed_in_seconds(self, emitted):
        ParserControl.record_response_metrics(
            None, Mock(status_code=200, elapsed=2), "S"
        )

        emitted.timer.assert_called_once_with("S", 2.0, classify="latency")

    def test_ignores_missing_response(self, emitted):
        ParserControl.record_response_metrics(None, None, "S")

        emitted.counter.assert_not_called()


def test_status_reporter_emits_heartbeat_and_memory(monkeypatch):
    memory_reported = threading.Event()

    def record(key, *args, **kwargs):
        if key == "memory":
            memory_reported.set()

    emit_store = Mock(side_effect=record)
    monkeypatch.setattr(metrics, "emit_store", emit_store)
    reporter = metrics.SpiderStatusReporter(interval=60)

    reporter.start()
    assert memory_reported.wait(timeout=5)
    reporter.stop()
    reporter.join(timeout=5)

    keys = [c.args[0] for c in emit_store.call_args_list]
    assert keys[:2] == ["heartbeat", "memory"]
    assert all(c.kwargs["classify"] == "runtime" for c in emit_store.call_args_list)


def test_status_reporter_rejects_non_positive_interval():
    with pytest.raises(ValueError, match="interval must be greater than 0"):
        metrics.SpiderStatusReporter(interval=0)
