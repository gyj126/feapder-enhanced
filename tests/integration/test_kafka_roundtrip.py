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
            {"message": {"id": 1, "title": "标题"}, "key": "k1"},
            {"message": {"id": 2}, "key": None},
        ],
    )
    pipeline.close()

    assert consume(topic, 2) == [(b"k1", {"id": 1, "title": "标题"}), (None, {"id": 2})]
