import mongomock
import pytest
from pymongo.errors import DuplicateKeyError

import feapder.db.mongodb as mongodb_module
import feapder.setting as setting
from feapder.db.mongodb import MongoDB


class FakeCommand:
    """mongomock 未实现 Database.command，这里模拟 find/getMore/count 指令。"""

    def __init__(self, db):
        self.db = db
        self.cursors = {}
        self.next_cursor_id = 1
        self.calls = []

    def __call__(self, command):
        self.calls.append(command)
        if "find" in command:
            return self._find(command)
        if "getMore" in command:
            return self._get_more(command)
        if "count" in command:
            query = command["query"] or {}
            n = self.db[command["count"]].count_documents(query)
            return {"n": min(n, command["limit"]) if command["limit"] else n}
        raise NotImplementedError(command)

    def _find(self, command):
        cursor = self.db[command["find"]].find(command["filter"])
        if command["limit"]:
            cursor = cursor.limit(command["limit"])
        docs = list(cursor)
        batch_size = command.get("batchSize", 101)
        return {
            "cursor": {
                "id": self._store(docs[batch_size:]),
                "firstBatch": docs[:batch_size],
            }
        }

    def _get_more(self, command):
        docs = self.cursors.pop(command["getMore"])
        batch_size = command["batchSize"]
        return {
            "cursor": {
                "id": self._store(docs[batch_size:]),
                "nextBatch": docs[:batch_size],
            }
        }

    def _store(self, rest):
        if not rest:
            return 0
        cursor_id = self.next_cursor_id
        self.next_cursor_id += 1
        self.cursors[cursor_id] = rest
        return cursor_id


@pytest.fixture
def mongo(monkeypatch):
    client_args = []

    def fake_client(*args, **kwargs):
        client_args.append((args, kwargs))
        return mongomock.MongoClient()

    monkeypatch.setattr(mongodb_module, "MongoClient", fake_client)
    monkeypatch.setattr(setting, "MONGO_URL", None)
    db = MongoDB(ip="localhost", port=27017, db="feapder_test")
    db.client_args = client_args
    db.fake_command = FakeCommand(db.db)
    monkeypatch.setattr(db.db, "command", db.fake_command)
    return db


def test_init_uses_host_params(mongo):
    assert mongo.client_args[0][1]["host"] == "localhost"
    assert mongo.client_args[0][1]["port"] == 27017
    assert mongo.db.name == "feapder_test"


def test_from_url(monkeypatch):
    calls = []
    monkeypatch.setattr(
        mongodb_module,
        "MongoClient",
        lambda *args, **kwargs: calls.append(args) or mongomock.MongoClient(),
    )

    MongoDB.from_url("mongodb://localhost:27017", db="feapder_test")

    assert calls == [("mongodb://localhost:27017",)]


def test_from_url_rejects_other_scheme():
    with pytest.raises(Exception, match="url error"):
        MongoDB.from_url("mysql://localhost:3306")


def test_get_database_and_collection(mongo):
    assert mongo.get_database("other").name == "other"
    assert mongo.get_collection("c").name == "c"


def test_find(mongo):
    mongo.add_batch("c", [{"_id": i, "v": i % 2} for i in range(5)])

    assert [d["_id"] for d in mongo.find("c")] == [0, 1, 2, 3, 4]
    assert [d["_id"] for d in mongo.find("c", {"v": 1})] == [1, 3]
    assert [d["_id"] for d in mongo.find("c", limit=2)] == [0, 1]
    assert mongo.find("missing") == []


def test_find_follows_get_more(mongo):
    mongo.add_batch("c", [{"_id": i} for i in range(5)])

    assert [d["_id"] for d in mongo.find("c", batchSize=2)] == [0, 1, 2, 3, 4]
    assert [c for c in mongo.fake_command.calls if "getMore" in c] == [
        {"getMore": 1, "collection": "c", "batchSize": 2},
        {"getMore": 2, "collection": "c", "batchSize": 2},
    ]


def test_count(mongo):
    mongo.add_batch("c", [{"_id": i, "v": i % 2} for i in range(5)])

    assert mongo.count("c", None) == 5
    assert mongo.count("c", {"v": 0}) == 3
    assert mongo.count("c", {}, limit=2) == 2


def test_add(mongo):
    assert mongo.add("c", {"_id": 1, "a": 1}) == 1
    assert mongo.add("c", {"_id": 1, "a": 2}, insert_ignore=True) == 1
    assert mongo.find("c") == [{"_id": 1, "a": 1}]

    with pytest.raises(DuplicateKeyError):
        mongo.add("c", {"_id": 1, "a": 3})


def test_add_batch(mongo):
    assert mongo.add_batch("c", []) == 0
    assert mongo.add_batch("c", [{"_id": 1, "a": 1}, {"_id": 2, "a": 2}]) == 2
    assert mongo.add_batch("c", [{"_id": 2, "a": 0}, {"_id": 3, "a": 3}]) == 1
    assert mongo.find("c") == [
        {"_id": 1, "a": 1},
        {"_id": 2, "a": 2},
        {"_id": 3, "a": 3},
    ]


def test_add_batch_replace_with_condition_fields(mongo):
    mongo.create_index("c", ["k"])
    mongo.add_batch("c", [{"_id": 1, "k": 1, "a": 1, "b": 1}])

    replaced = mongo.add_batch(
        "c", [{"_id": 1, "k": 1, "a": 2}], replace=True, condition_fields=["k"]
    )

    assert replaced == 0
    assert mongo.find("c") == [{"_id": 1, "k": 1, "a": 2}]


@pytest.mark.parametrize(
    ("update_columns", "update_columns_value", "expected"),
    [
        (["a"], (), {"k": 1, "a": 2, "b": 1}),
        ("a", (), {"k": 1, "a": 2, "b": 1}),
        (["a"], ["x"], {"k": 1, "a": "x", "b": 1}),
    ],
)
def test_add_batch_update_columns(
    mongo, update_columns, update_columns_value, expected
):
    mongo.create_index("c", ["k"])
    mongo.add_batch("c", [{"k": 1, "a": 1, "b": 1}])

    added = mongo.add_batch(
        "c",
        [{"k": 1, "a": 2, "b": 2}],
        update_columns=update_columns,
        update_columns_value=update_columns_value,
        condition_fields=["k"],
    )

    assert added == 0
    assert [{k: v for k, v in d.items() if k != "_id"} for d in mongo.find("c")] == [
        expected
    ]


def test_update_and_update_many(mongo):
    mongo.add_batch("c", [{"_id": 1, "s": 0}, {"_id": 2, "s": 0}])

    assert mongo.update("c", {"s": 1}, {"_id": 1})
    assert mongo.update("c", {"s": 5}, {"_id": 9}, upsert=True)
    assert mongo.update_many("c", {"s": 2}, {"_id": {"$in": [1, 2]}})
    assert mongo.find("c") == [
        {"_id": 1, "s": 2},
        {"_id": 2, "s": 2},
        {"_id": 9, "s": 5},
    ]


def test_update_failure_returns_false(mongo):
    assert mongo.update("c", {"s": 1}, {"$bad": 1}) is False
    assert mongo.update_many("c", {"s": 1}, {"$bad": 1}) is False


def test_update_batch(mongo):
    assert mongo.update_batch("c", [], "_id") == 0

    mongo.add_batch("c", [{"_id": 1, "s": 0}, {"_id": 2, "s": 0}])

    assert mongo.update_batch("c", [{"_id": 1, "s": 1}, {"_id": 3, "s": 3}], "_id") == 1
    assert (
        mongo.update_batch(
            "c", [{"_id": 2, "s": 2}, {"_id": 4, "s": 4}], "_id", upsert=True
        )
        == 2
    )
    assert mongo.find("c") == [
        {"_id": 1, "s": 1},
        {"_id": 2, "s": 2},
        {"_id": 4, "s": 4},
    ]


def test_delete(mongo):
    mongo.add_batch("c", [{"_id": 1, "v": 1}, {"_id": 2, "v": 1}])

    assert mongo.delete("c", {"v": 1}) is True
    assert mongo.count("c", {}) == 1
    assert mongo.delete("c", {"$bad": 1}) is False


def test_index_helpers(mongo):
    mongo.create_index("c", ["a", "b"])

    index = mongo.get_index("c")

    assert index["a_1_b_1"]["unique"] is True
    assert mongo.get_index_key("c", "a_1_b_1") == ["a", "b"]
    mongo.drop_collection("c")
    # 命中缓存，不会因集合已删除而报错
    assert mongo.get_index_key("c", "a_1_b_1") == ["a", "b"]

    with pytest.raises(Exception, match="not found index"):
        mongo.get_index_key("c", "x_1")


def test_get_update_condition_from_errmsg(mongo):
    mongo.create_index("c", ["a", "b"])
    errmsg = (
        "E11000 duplicate key error collection: feapder_test.c index: a_1_b_1 "
        'dup key: { : 1, : "你好" }'
    )

    condition = mongo._MongoDB__get_update_condition(
        "c", {"a": 1, "b": "你好", "c": "嘻嘻"}, errmsg
    )

    assert condition == {"a": 1, "b": "你好"}


def test_getattr_delegates_to_database(mongo):
    assert mongo.name == "feapder_test"
    assert mongo.list_collection_names() == []
