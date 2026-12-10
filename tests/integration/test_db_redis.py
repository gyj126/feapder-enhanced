import pytest

from feapder.db.redisdb import RedisDB

pytestmark = pytest.mark.integration


def test_repr_and_from_url(redis_db):
    assert repr(redis_db) == "<Redisdb ip_ports: 127.0.0.1:16379 db:0 user_pass:None>"

    db = RedisDB.from_url("redis://127.0.0.1:16379/0")

    assert repr(db) == "<Redisdb url:redis://127.0.0.1:16379/0>"
    assert db.strset("k", "v")
    assert redis_db.strget("k") == "v"


def test_getattr_delegates_to_redis(redis_db):
    redis_db.strset("k", "v")

    assert redis_db.get_redis_obj().get("k") == "v"
    assert redis_db.type("k") == "string"


def test_encoder_stores_containers_as_str(redis_db):
    redis_db.strset("list", [1, "a"])
    redis_db.strset("float", 1.5)

    assert redis_db.strget("list") == "[1, 'a']"
    assert redis_db.strget("float") == "1.5"


def test_set_helpers(redis_db):
    assert redis_db.sadd("s", "a") == 1
    assert redis_db.sadd("s", "a") == 0
    assert redis_db.sadd("s", ["b", "c", "d"]) is None
    assert redis_db.sget_count("s") == 4
    assert redis_db.sismember("s", "b")

    assert len(redis_db.sget("s", count=2, is_pop=False)) == 2
    assert redis_db.sget_count("s") == 4

    redis_db.srem("s", "a")
    redis_db.srem("s", ["b"])
    assert sorted(redis_db.sget("s", count=10)) == ["c", "d"]
    assert redis_db.sget("s") == []


def test_sget_single_pop(redis_db):
    redis_db.sadd("s", "a")

    assert redis_db.sget("s") == ["a"]
    assert redis_db.sget_count("s") == 0


def test_sdelete_removes_all_members(redis_db):
    redis_db.sadd("s", [str(i) for i in range(1200)])

    redis_db.sdelete("s")

    assert redis_db.sget_count("s") == 0


def test_zadd_and_zget(redis_db):
    assert redis_db.zadd("z", "a", 3) == 1
    assert redis_db.zadd("z", "a", 3) == 0
    assert redis_db.zadd("z", ["b", "c"], [1, 2]) == [1, 1]
    assert redis_db.zadd("z", ["d", "e"], 5) == [1, 1]
    assert redis_db.zget_count("z") == 5
    assert redis_db.zget_count("z", 1, 3) == 3

    assert redis_db.zget("z", count=2, is_pop=False) == ["b", "c"]
    assert redis_db.zget("z", count=2) == ["b", "c"]
    assert redis_db.zget("z", count=-1) == ["a", "d", "e"]
    assert redis_db.zget_count("z") == 0


def test_zadd_length_mismatch_raises(redis_db):
    with pytest.raises(AssertionError, match="一一对应"):
        redis_db.zadd("z", ["a", "b"], [1])


def test_zrangebyscore(redis_db):
    redis_db.zadd("z", ["a", "b", "c", "d"], [1, 2, 3, 4])

    assert redis_db.zrangebyscore("z", 1, 3, is_pop=False) == ["a", "b", "c"]
    assert redis_db.zrangebyscore("z", 1, 3, count=2) == ["a", "b"]
    assert redis_db.zrangebyscore("z", 1, 4) == ["c", "d"]
    assert redis_db.zget_count("z") == 0


def test_zremrangebyscore_and_zrem(redis_db):
    redis_db.zadd("z", ["a", "b", "c", "d"], [1, 2, 3, 4])

    assert redis_db.zremrangebyscore("z", 1, 2) == 2
    redis_db.zrem("z", "c")
    redis_db.zrem("z", ["d"])
    assert redis_db.zget_count("z") == 0


def test_zrangebyscore_increase_score(redis_db):
    redis_db.zadd("z", ["a", "b", "c"], [1, 2, 3])

    assert redis_db.zrangebyscore_increase_score("z", 1, 2, 10) == ["a", "b"]
    assert redis_db.zrangebyscore_increase_score("z", 3, 20, 1, count=1) == ["c"]
    assert redis_db.zscore("z", "a") == 11
    assert redis_db.zscore("z", "c") == 4


def test_zrangebyscore_set_score(redis_db):
    redis_db.zadd("z", ["a", "b", "c"], [1, 2, 3])

    assert redis_db.zrangebyscore_set_score("z", 1, 2, 100) == ["a", "b"]
    assert redis_db.zrangebyscore_set_score("z", 3, 3, 50, count=1) == ["c"]
    assert redis_db.zscore("z", "a") == 100
    assert redis_db.zscore("z", "c") == 50


def test_zincrby_and_zexists(redis_db):
    redis_db.zadd("z", "a", 1)

    assert redis_db.zincrby("z", 2, "a") == 3
    assert redis_db.zexists("z", "a") == 1
    assert redis_db.zexists("z", "x") == 0
    assert redis_db.zexists("z", ["a", "x"]) == [1, 0]


def test_list_helpers(redis_db):
    assert redis_db.lpush("l", "a") == 1
    assert redis_db.lpush("l", ["b", "c", "d"]) is None
    assert redis_db.lget_count("l") == 4
    assert redis_db.lrange("l") == ["d", "c", "b", "a"]
    assert redis_db.lrange("l", 0, 1) == ["d", "c"]

    assert redis_db.lpop("l") == "d"
    assert redis_db.lpop("l", count=2) == ["c", "b"]
    assert redis_db.lpop("l", count=5) == "a"
    assert redis_db.lpop("l") is None


def test_rpoplpush_and_lrem(redis_db):
    redis_db.lpush("l", ["a", "b", "a"])

    assert redis_db.rpoplpush("l") == "a"
    assert redis_db.rpoplpush("l", "other") == "b"
    assert redis_db.lrange("other") == ["b"]
    assert redis_db.lrem("l", "a") == 2
    assert redis_db.lget_count("l") == 0


def test_hash_helpers(redis_db):
    assert redis_db.hset("h", "a", 1) == 1
    assert redis_db.hset("h", "a", 2) == 0
    assert redis_db.hset_batch("h", [["b", "x"], ["c", "y"]]) == [1, 1]
    assert redis_db.hincrby("h", "a", 3) == 5
    assert redis_db.hget("h", "a") == "5"
    assert redis_db.hexists("h", "b")
    assert redis_db.hget_count("h") == 3
    assert sorted(redis_db.hkeys("h")) == ["a", "b", "c"]
    assert sorted(redis_db.hvals("h")) == ["5", "x", "y"]
    assert redis_db.hgetall("h") == {"a": "5", "b": "x", "c": "y"}

    assert redis_db.hget("h", "b", is_pop=True) == "x"
    assert not redis_db.hexists("h", "b")

    redis_db.hdel("h", "a", "c")
    assert redis_db.hgetall("h") == {}


def test_bitmap_helpers(redis_db):
    assert redis_db.setbit("b", 1, 1) == 0
    assert redis_db.setbit("b", 1, 1) == 1
    assert redis_db.setbit("b", [2, 3], 1) == [0, 0]
    assert redis_db.setbit("b", [3, 4], [0, 1]) == [1, 0]

    assert redis_db.getbit("b", 3) == 0
    assert redis_db.getbit("b", [1, 2, 3, 4, 5]) == [1, 1, 0, 1, 0]
    assert redis_db.bitcount("b") == 3


def test_setbit_length_mismatch_raises(redis_db):
    with pytest.raises(AssertionError, match="一一对应"):
        redis_db.setbit("b", [1, 2], [1])


def test_string_helpers(redis_db):
    assert redis_db.strset("k", "abc")
    assert redis_db.strset("k", "x", nx=True) is None
    assert redis_db.strget("k") == "abc"
    assert redis_db.strlen("k") == 3
    assert redis_db.str_incrby("n", 5) == 5
    assert redis_db.strget("missing") is None


def test_keys_expire_and_clear(redis_db):
    redis_db.strset("key:1", "a")
    redis_db.strset("key:2", "b")
    redis_db.strset("other", "c")

    assert sorted(redis_db.getkeys("key:*")) == ["key:1", "key:2"]
    assert redis_db.exists_key("key:1") == 1
    assert redis_db.get_expire("key:1") == -1

    redis_db.set_expire("key:1", 100)
    assert 0 < redis_db.get_expire("key:1") <= 100

    redis_db.clear("key:1")
    assert redis_db.exists_key("key:1") == 0
    assert redis_db.get_expire("key:1") == -2


def test_current_status_without_keys(redis_db):
    pytest.importorskip("prettytable")
    pytest.importorskip("tqdm")

    status = redis_db.current_status(show_key=False)

    assert "maxclients" in status
    assert "used_memory" in status
