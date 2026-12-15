import json
import uuid

import pytest

import feapder.setting as setting
from feapder.pipelines.kafka_pipeline import KafkaPipeline

pytestmark = pytest.mark.integration


def consume(topic, count):
    from confluent_kafka import Consumer

    consumer = Consumer(
        {
            "bootstrap.servers": setting.KAFKA_BOOTSTRAP_SERVERS,
            "group.id": topic,
            "auto.offset.reset": "earliest",
        }
    )
    consumer.subscribe([topic])
    messages = []
    try:
        for _ in range(30):
            msg = consumer.poll(1)
            if msg is not None and not msg.error():
                messages.append((msg.key(), json.loads(msg.value())))
            if len(messages) == count:
                break
    finally:
        consumer.close()
    return messages


def test_save_items_then_consume():
    topic = f"feapder_test_{uuid.uuid4().hex}"
    pipeline = KafkaPipeline()

    assert pipeline.save_items(
        topic,
        [
            {"value": {"id": 1, "title": "标题"}, "key": "k1"},
            {"value": {"id": 2}, "key": None},
        ],
    )
    pipeline.close()

    assert consume(topic, 2) == [(b"k1", {"id": 1, "title": "标题"}), (None, {"id": 2})]


def test_case_sensitive_topics_with_lost_ack(redis_db, monkeypatch):
    from unittest.mock import Mock

    from feapder import KafkaItem, Request
    from feapder.buffer.item_buffer import ItemBuffer
    from feapder.buffer.request_buffer import RequestBuffer

    monkeypatch.setattr(setting, "ITEM_PIPELINES", [])
    monkeypatch.setattr(setting, "ITEM_FILTER_ENABLE", False)
    monkeypatch.setattr(setting, "EXPORT_DATA_MAX_RETRY_TIMES", 0)
    suffix = uuid.uuid4().hex
    topics = ["news" + suffix, "NEWS" + suffix]
    sender = KafkaPipeline()
    proxy = Mock(wraps=sender.producer)
    queue = RequestBuffer("it")
    buffer = ItemBuffer("it")
    pipeline = KafkaPipeline()
    pipeline._producer = proxy
    buffer._pipelines = [pipeline]

    def lost_reply(*args, **kwargs):
        assert sender.producer.flush(*args, **kwargs) == 0
        return 1

    proxy.flush.side_effect = lost_reply
    raw = str(Request("http://localhost/").to_dict)
    redis_db.zadd("it:z_requests", raw, 999)
    with queue.delivery(raw, 999).producing():
        for topic in topics:
            item = KafkaItem(value={"topic": topic}, key="stable")
            item.topic_name = topic
            buffer.put_item(item)
    buffer.flush()
    queue.flush()
    assert redis_db.zget("it:z_failed_requests", is_pop=False) == [raw]
    sender.close()
    for topic in topics:
        assert consume(topic, 1) == [(b"stable", {"topic": topic})]
