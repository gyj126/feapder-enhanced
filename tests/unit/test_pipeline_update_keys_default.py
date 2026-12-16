import inspect
from unittest.mock import Mock

import pytest

from feapder.pipelines import BasePipeline
from feapder.pipelines.console_pipeline import ConsolePipeline
from feapder.pipelines.csv_pipeline import CsvPipeline
from feapder.pipelines.kafka_pipeline import KafkaPipeline
from feapder.pipelines.mongo_pipeline import MongoPipeline
from feapder.pipelines.mysql_pipeline import MysqlPipeline


@pytest.mark.parametrize(
    "pipeline_cls",
    [
        BasePipeline,
        ConsolePipeline,
        CsvPipeline,
        KafkaPipeline,
        MongoPipeline,
        MysqlPipeline,
    ],
)
def test_update_keys_defaults_to_empty_tuple(pipeline_cls):
    default = (
        inspect.signature(pipeline_cls.update_items).parameters["update_keys"].default
    )

    assert default == ()


def test_mysql_update_without_keys_updates_all_columns():
    pipeline = MysqlPipeline.__new__(MysqlPipeline)
    pipeline._to_db = Mock(add_batch=Mock(return_value=1))

    assert pipeline.update_items("goods", [{"id": 1, "title": "a"}]) is True

    sql = pipeline._to_db.add_batch.call_args.args[0]
    assert "on duplicate key update `id`=values(`id`), `title`=values(`title`)" in sql


def test_mongo_update_without_keys_updates_all_columns():
    pipeline = MongoPipeline.__new__(MongoPipeline)
    db = Mock(add_batch=Mock(return_value=1))
    pipeline._to_db = db

    assert pipeline.update_items("goods", [{"id": 1, "title": "a"}]) is True

    assert db.add_batch.call_args.kwargs["update_columns"] == ["id", "title"]


@pytest.mark.parametrize(
    ("pipeline_cls", "is_mysql"), [(MysqlPipeline, True), (MongoPipeline, False)]
)
def test_default_columns_follow_adjacent_rows_in_input_order(pipeline_cls, is_mysql):
    pipeline = pipeline_cls()
    pipeline._to_db = Mock(add_batch=Mock(return_value=1))
    batch = [
        {"id": 1, "title": "before"},
        {"title": "other", "id": 2},
        {"id": 1, "note": "keep", "title": "during"},
        {"id": 1, "title": "after"},
    ]
    assert pipeline.update_items("goods", batch)
    calls = pipeline._to_db.add_batch.call_args_list
    assert len(calls) == 3
    for call, expected in zip(calls, [batch[:2], batch[2:3], batch[3:]]):
        if is_mysql:
            sql, rows = call.args
            assert len(rows) == len(expected)
            assert ("`note`=values(`note`)" in sql) == ("note" in expected[0])
        else:
            assert call.kwargs["datas"] == expected
            assert call.kwargs["update_columns"] == list(expected[0])
