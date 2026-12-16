from unittest.mock import Mock

import mongomock
import pytest
from pymongo.errors import BulkWriteError

import feapder.db.mongodb as mongodb_module
import feapder.setting as setting
from feapder.pipelines.mongo_pipeline import MongoPipeline


@pytest.fixture
def client(monkeypatch):
    client = mongomock.MongoClient()
    monkeypatch.setattr(mongodb_module, "MongoClient", lambda *a, **kw: client)
    monkeypatch.setattr(setting, "MONGO_URL", None)
    monkeypatch.setattr(setting, "MONGO_DB", "feapder_test")
    return client


def test_to_db_is_lazy_and_cached(client):
    pipeline = MongoPipeline()

    assert pipeline._to_db is None
    assert pipeline.to_db is pipeline.to_db
    assert pipeline.to_db.db.name == "feapder_test"


def test_save_items_stores_documents(client):
    pipeline = MongoPipeline()

    assert pipeline.save_items("goods", [{"_id": 1, "t": "a"}, {"_id": 2, "t": "b"}])

    assert list(client.feapder_test.goods.find()) == [
        {"_id": 1, "t": "a"},
        {"_id": 2, "t": "b"},
    ]


def test_save_items_ignores_duplicates(client):
    pipeline = MongoPipeline()
    pipeline.save_items("goods", [{"_id": 1, "t": "a"}])

    assert pipeline.save_items("goods", [{"_id": 1, "t": "b"}, {"_id": 2, "t": "c"}])

    assert list(client.feapder_test.goods.find()) == [
        {"_id": 1, "t": "a"},
        {"_id": 2, "t": "c"},
    ]


@pytest.mark.parametrize(
    ("method", "details"),
    [
        ("save_items", {"writeErrors": [{"code": 11000}, {"code": 121}]}),
        ("update_items", {"writeErrors": [{"code": 121}]}),
        ("save_items", {"writeConcernErrors": [{"code": 64}]}),
        ("save_items", {}),
    ],
)
def test_bulk_errors_do_not_confirm_failed_writes(client, monkeypatch, method, details):
    pipeline = MongoPipeline()
    collection = Mock()
    collection.insert_many.side_effect = BulkWriteError(details)
    monkeypatch.setattr(pipeline.to_db, "get_collection", lambda _: collection)
    assert not getattr(pipeline, method)("goods", [{"id": 1}, {"id": 2}])
    collection.update_one.assert_not_called()


def test_update_items_inserts_new_documents(client):
    pipeline = MongoPipeline()

    assert pipeline.update_items("goods", [{"_id": 1, "t": "a"}], update_keys=("t",))

    assert list(client.feapder_test.goods.find()) == [{"_id": 1, "t": "a"}]


@pytest.mark.parametrize("method", ["save_items", "update_items"])
def test_errors_return_false(monkeypatch, method):
    log = Mock()
    monkeypatch.setattr("feapder.pipelines.mongo_pipeline.log", log)
    pipeline = MongoPipeline()
    pipeline._to_db = Mock(add_batch=Mock(side_effect=RuntimeError("boom")))

    assert getattr(pipeline, method)("goods", [{"_id": 1}]) is False
    log.exception.assert_called_once()


def test_update_items_passes_update_keys(monkeypatch):
    log = Mock()
    monkeypatch.setattr("feapder.pipelines.mongo_pipeline.log", log)
    pipeline = MongoPipeline()
    pipeline._to_db = Mock(add_batch=Mock(return_value=1))

    assert pipeline.update_items("goods", [{"_id": 1}, {"_id": 2}], update_keys=["t"])

    pipeline._to_db.add_batch.assert_called_once_with(
        coll_name="goods", datas=[{"_id": 1}, {"_id": 2}], update_columns=["t"]
    )
    assert log.info.call_args.args[0] == (
        "共导出 2 条数据到 goods,  新增 1 条, 更新 1 条 更新字段为 ['t']"
    )


def test_update_items_empty_update_keys_uses_all_columns():
    pipeline = MongoPipeline()
    pipeline._to_db = Mock(add_batch=Mock(return_value=0))

    assert pipeline.update_items("goods", [{"_id": 1, "t": "a"}], update_keys=())

    assert pipeline._to_db.add_batch.call_args.kwargs["update_columns"] == ["_id", "t"]
