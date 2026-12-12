import json
from unittest.mock import Mock

import pytest

from feapder import KafkaItem
from feapder.commands.create import CreateKafkaItem
from feapder.pipelines.kafka_pipeline import KafkaPipeline


class FakeProducer:
    """记录 produce 的消息。

    failed_keys 中的消息在回调里报错，remain 为 flush 后未投递数。
    """

    def __init__(self, failed_keys=(), remain=0):
        self.messages = []
        self.failed_keys = failed_keys
        self.remain = remain

    def produce(self, topic, value, key, callback):
        self.messages.append((topic, value, key))
        msg = Mock(topic=Mock(return_value=topic))
        callback("boom" if key in self.failed_keys else None, msg)

    def poll(self, timeout):
        pass

    def flush(self, timeout):
        return self.remain


def make_pipeline(producer):
    pipeline = KafkaPipeline()
    pipeline._producer = producer
    return pipeline


def test_kafka_item_defaults_value_and_key():
    item = KafkaItem()
    item.topic_name = "topic"

    assert item.to_dict == {"value": None, "key": None}


def test_kafka_item_declared_topic_name():
    class DeclaredItem(KafkaItem):
        __topic_name__ = "spider_data"

    item = DeclaredItem()

    assert item.topic_name == "spider_data"
    assert item.table_name == "spider_data"


def test_kafka_item_topic_name_derived_from_class_name():
    class SpiderDataTopicItem(KafkaItem):
        pass

    assert SpiderDataTopicItem().topic_name == "spider_data_topic"


def test_kafka_item_rejects_table_name():
    with pytest.raises(TypeError, match="__topic_name__"):

        class LegacyItem(KafkaItem):
            __table_name__ = "spider_data"


def test_save_items_encodes_value_and_key():
    producer = FakeProducer()
    pipeline = make_pipeline(producer)

    assert pipeline.save_items(
        "topic",
        [
            {"value": {"title": "标题"}, "key": "k1"},
            {"value": "text", "key": None},
            {"value": b"raw", "key": b"k3"},
        ],
    )

    assert producer.messages == [
        ("topic", json.dumps({"title": "标题"}, ensure_ascii=False).encode(), b"k1"),
        ("topic", b"text", None),
        ("topic", b"raw", b"k3"),
    ]


@pytest.mark.parametrize(
    "producer",
    [FakeProducer(failed_keys=(b"k1",)), FakeProducer(remain=1)],
    ids=["delivery_failed", "flush_timeout"],
)
def test_save_items_returns_false_when_not_all_delivered(producer):
    pipeline = make_pipeline(producer)

    assert pipeline.save_items("topic", [{"value": "a", "key": "k1"}]) is False


def test_save_items_returns_false_on_exception():
    producer = Mock(produce=Mock(side_effect=BufferError("queue full")))

    assert make_pipeline(producer).save_items("topic", [{"value": "a"}]) is False


def test_update_items_resends():
    producer = FakeProducer()

    assert make_pipeline(producer).update_items("topic", [{"value": "a"}])
    assert producer.messages == [("topic", b"a", None)]


def test_create_kafka_item_without_database(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)

    CreateKafkaItem().create("spider_data")

    code = (tmp_path / "spider_data_item.py").read_text(encoding="utf-8")
    assert "class SpiderDataItem(KafkaItem):" in code
    assert '__topic_name__ = "spider_data"' in code
