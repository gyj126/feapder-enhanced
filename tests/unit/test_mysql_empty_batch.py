from unittest.mock import Mock

from feapder.db.mysqldb import MysqlDB
from feapder.pipelines.mysql_pipeline import MysqlPipeline


def make_db():
    db = MysqlDB.__new__(MysqlDB)
    db.add_batch = Mock()
    return db


def test_add_batch_smart_with_empty_datas_returns_zero():
    db = make_db()

    assert db.add_batch_smart("t", []) == 0
    db.add_batch.assert_not_called()


def make_pipeline():
    pipeline = MysqlPipeline.__new__(MysqlPipeline)
    pipeline._to_db = make_db()
    return pipeline


def test_pipeline_save_empty_items_is_noop():
    pipeline = make_pipeline()

    assert pipeline.save_items("t", []) is True
    pipeline._to_db.add_batch.assert_not_called()


def test_pipeline_update_empty_items_is_noop():
    pipeline = make_pipeline()

    assert pipeline.update_items("t", []) is True
    pipeline._to_db.add_batch.assert_not_called()
