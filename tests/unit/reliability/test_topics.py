"""增强版兼容性与可靠性探针，断言表示期望行为。"""

from __future__ import annotations

from unittest.mock import Mock

from feapder.buffer.item_buffer import ItemBuffer


def test_kafka_topics_are_distinct():
    from feapder import KafkaItem

    buffer = ItemBuffer("demo")
    pipeline = Mock()
    buffer._pipelines = [pipeline]
    for name in ("news", "NEWS", "a" * 249, "A" * 249):
        item = KafkaItem(value=name)
        item.topic_name = name
        buffer.put_item(item)
    buffer.flush()
    assert {call.args[0] for call in pipeline.save_items.call_args_list} == {
        "news",
        "NEWS",
        "a" * 249,
        "A" * 249,
    }


def test_legacy_kafka_payload_never_silently_becomes_null():
    from feapder import KafkaItem
    from feapder.pipelines.kafka_pipeline import KafkaPipeline

    try:
        item = KafkaItem(message={"title": "old"})
    except (ValueError, TypeError):
        # 已声明不兼容，新实现可明确拒绝旧参数。
        return
    pipeline = KafkaPipeline()
    pipeline._producer = Mock()
    pipeline._producer.flush.return_value = 0
    if pipeline.save_items(item.table_name, [item.to_dict]):
        assert pipeline._producer.produce.call_args.kwargs["value"] != b"null"


def test_kafka_topic_template_is_python(tmp_path, monkeypatch):
    import ast

    from feapder.commands.create.create_kafka_item import CreateKafkaItem

    monkeypatch.chdir(tmp_path)
    CreateKafkaItem().create("order-events.v1")
    (generated,) = tmp_path.glob("*_item.py")
    tree = ast.parse(generated.read_text(encoding="utf-8"))
    assert generated.stem.isidentifier()
    assert any(
        isinstance(n, ast.Constant) and n.value == "order-events.v1"
        for n in ast.walk(tree)
    )


def test_topic_template_imports(tmp_path, monkeypatch):
    import runpy

    from feapder import KafkaItem
    from feapder.commands.create.create_kafka_item import CreateKafkaItem

    monkeypatch.chdir(tmp_path)
    for topic in (
        "0-news",
        "class",
        "order-events.v1",
        "_9",
        "---",
        "news",
        "NEWS",
        "a" * 249,
        "A" * 249,
    ):
        before = set(tmp_path.glob("*_item.py"))
        CreateKafkaItem().create(topic)
        (generated,) = set(tmp_path.glob("*_item.py")) - before
        assert generated.stem.isidentifier()
        namespace = runpy.run_path(str(generated))
        assert any(
            isinstance(cls, type)
            and issubclass(cls, KafkaItem)
            and cls is not KafkaItem
            and cls().topic_name == topic
            for cls in namespace.values()
        )


def test_same_topic_uses_actual_pipeline_instance():
    from feapder import KafkaItem

    buffer = ItemBuffer("demo")
    first, second = Mock(), Mock()
    for value, pipeline in enumerate([first, second]):
        item = KafkaItem(value=value)
        item.topic_name = "news"
        item.pipelines = [pipeline]
        buffer.put_item(item)
    buffer.flush()
    for value, pipeline in enumerate([first, second]):
        assert pipeline.save_items.call_args.args[1][0]["value"] == value
