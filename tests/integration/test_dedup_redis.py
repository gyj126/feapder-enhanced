import pytest

from feapder.dedup import Dedup
from feapder.dedup.bitarray import RedisBitArray
from feapder.dedup.bloomfilter import BloomFilter, ScalableBloomFilter
from feapder.dedup.expirefilter import ExpireFilter
from feapder.utils.redis_lock import RedisLock

pytestmark = pytest.mark.integration


@pytest.fixture(autouse=True)
def fresh_clients(redis_db, monkeypatch):
    monkeypatch.setattr(RedisBitArray, "redis_db", None)
    monkeypatch.setattr(ExpireFilter, "redis_db", None)
    monkeypatch.setattr(RedisLock, "redis_cli", None)
    return redis_db


def test_redis_bit_array(redis_db):
    bits = RedisBitArray("bits")
    assert repr(bits) == "RedisBitArray: bits"
    assert bits.set([1, 2], 1) == [0, 0]
    assert bits.set([2, 3], [0, 1]) == [1, 0]
    assert bits.get([1, 2, 3]) == [1, 0, 1]
    assert bits.count() == 2
    assert redis_db.strget("bits_count_cached") == "2"

    bits.set([4], 1)
    assert bits.count() == 2


def test_redis_bloom_filter(redis_db):
    bf = BloomFilter(1000, 0.001, BloomFilter.BASE_REDIS, name="bf")
    assert bf.add(["a", "b", "a"]) == [1, 1, 0]
    assert bf.add("a") == 0
    assert bf.get(["a", "c"]) == [1, 0]
    assert redis_db._redis.exists("bf")


def test_redis_scalable_bloom_filter(redis_db):
    sbf = ScalableBloomFilter(
        initial_capacity=1000, bitarray_type=ScalableBloomFilter.BASE_REDIS, name="sbf"
    )
    assert sbf.add(["a", "b", "a"]) == [1, 1, 0]
    assert sbf.get(["a", "b", "c", "c"]) == [1, 1, 0, 1]
    assert redis_db._redis.exists("sbf0")
    assert repr(sbf) == "<ScalableBloomFilter: RedisBitArray: sbf0>"


def test_redis_scalable_bloom_filter_expands_when_full(redis_db):
    sbf = ScalableBloomFilter(
        initial_capacity=1, bitarray_type=ScalableBloomFilter.BASE_REDIS, name="sbf"
    )
    sbf.add([str(i) for i in range(50)], skip_check=True)
    sbf._check_capacity_time = 0
    sbf.filters[-1]._check_capacity_time = 0
    redis_db._redis.delete("sbf0_count_cached")

    sbf.check_filter_capacity()

    assert len(sbf.filters) == 2
    assert sbf.filters[-1].bitarray.name == "sbf1"
    assert sbf.get("0") == 1


def test_dedup_bloom_filter_name(redis_db):
    dedup = Dedup(Dedup.BloomFilter, name="test", initial_capacity=1000)
    assert dedup.add(["a", "b"]) == [1, 1]
    assert dedup.get(["a", "b", "c"]) == [1, 1, 0]
    assert redis_db._redis.exists("dedup:bloomfilter:test0")


def test_dedup_bloom_filter_absolute_name(redis_db):
    dedup = Dedup(Dedup.BloomFilter, absolute_name="abs", initial_capacity=1000)
    dedup.add("a")
    assert redis_db._redis.exists("abs0")


def test_expire_filter(redis_db):
    ef = ExpireFilter("ef", expire_time=100, expire_time_record_key="ef_record")
    assert repr(ef) == "<ExpireSet: ef>"
    assert redis_db.hget("ef_record", "ef") == "100"
    assert ef.add(["a", "b", "a"]) == [1, 1, 0]
    assert ef.add("a") == 0
    assert ef.get("a") == 1
    assert ef.get("c") == 0
    assert ef.get(["a", "c", "c"]) == [1, 0, 1]


def test_expire_filter_removes_expired_keys(redis_db):
    ef = ExpireFilter("ef", expire_time=10)
    redis_db.zadd("ef", "old", ef.current_timestamp - 100)
    ef.del_expire_key_time = ef.current_timestamp - 100

    ef.add("new")

    assert ef.get(["old", "new"]) == [0, 1]


@pytest.mark.parametrize(
    ("name", "expire_time", "message"),
    [("", 10, "name"), ("ef", 0, "expire time")],
)
def test_expire_filter_invalid_args(name, expire_time, message):
    with pytest.raises(ValueError, match=message):
        ExpireFilter(name, expire_time)


def test_dedup_expire_filter(redis_db):
    dedup = Dedup(Dedup.ExpireFilter, expire_time=100)
    assert dedup.add(["a", "a"]) == [1, 0]
    assert dedup.get("a") == 1
    assert redis_db._redis.exists("dedup:expire_set:100")
    assert redis_db.hget("dedup:expire_set:expire_time", "dedup:expire_set:100") == (
        "100"
    )


def test_dedup_expire_filter_custom_name(redis_db):
    dedup = Dedup(Dedup.ExpireFilter, expire_time=100, name="x", to_md5=False)
    dedup.add("a")
    assert redis_db._redis.zscore("dedup:expire_set:x", "a") is not None
