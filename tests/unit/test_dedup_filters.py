import pytest

from feapder.dedup import Dedup
from feapder.dedup.bitarray import BitArray, MemoryBitArray
from feapder.dedup.bloomfilter import BloomFilter, ScalableBloomFilter, make_hashfuncs
from feapder.dedup.litefilter import LiteFilter
from feapder.utils.tools import get_md5


@pytest.fixture(params=[Dedup.MemoryFilter, Dedup.LiteFilter], ids=["memory", "lite"])
def dedup(request):
    return Dedup(request.param, initial_capacity=1000)


def test_add_single_returns_whether_added(dedup):
    assert dedup.add("a") == 1
    assert dedup.add("a") == 0
    assert dedup.get("a") == 1
    assert dedup.get("b") == 0


def test_add_list_marks_duplicates_in_same_batch(dedup):
    assert dedup.add(["a", "b", "a"]) == [1, 1, 0]
    assert dedup.add(["a", "c"]) == [0, 1]


def test_get_list_marks_duplicates_in_same_batch(dedup):
    dedup.add("a")
    assert dedup.get(["a", "b", "b", "c"]) == [1, 0, 1, 0]


def test_add_does_not_mutate_input_list(dedup):
    datas = ["a", "b"]
    dedup.add(datas)
    assert datas == ["a", "b"]


def test_add_skip_check(dedup):
    assert dedup.add(["x", "y"], skip_check=True) == [1, 1]
    assert dedup.get(["x", "y", "z"]) == [1, 1, 0]


def test_non_string_values_are_md5_by_default(dedup):
    assert dedup.add(1) == 1
    assert dedup.get("1") == 1


def test_lite_filter_without_md5_stores_raw_keys():
    dedup = Dedup(Dedup.LiteFilter, to_md5=False)
    dedup.add(["a", "b"])
    assert dedup.dedup.datas == {"a", "b"}


def test_lite_filter_with_md5_stores_md5_keys():
    dedup = Dedup(Dedup.LiteFilter)
    dedup.add("a")
    assert dedup.dedup.datas == {get_md5("a")}


def test_filter_exist_data_modifies_in_place(dedup):
    dedup.add("a")
    datas = ["a", "b", "c", "b"]
    exists = []

    result = dedup.filter_exist_data(datas, callback=exists.append)

    assert result is datas
    assert datas == ["b", "c"]
    assert exists == ["a", "b"]


def test_filter_exist_data_with_fingerprints(dedup):
    dedup.add("fa")
    datas = [{"id": 1}, {"id": 2}, {"id": 3}]
    fingerprints = ["fa", "fb", "fb"]

    result_datas, result_fingerprints = dedup.filter_exist_data(
        datas, datas_fingerprints=fingerprints
    )

    assert result_datas is datas
    assert result_fingerprints is fingerprints
    assert datas == [{"id": 2}]
    assert fingerprints == ["fb"]


def test_filter_exist_data_does_not_add(dedup):
    datas = ["a"]
    dedup.filter_exist_data(datas)
    assert datas == ["a"]
    assert dedup.get("a") == 0


def test_repr():
    assert repr(Dedup(Dedup.LiteFilter)).startswith("<feapder.dedup.litefilter.")
    assert repr(Dedup(Dedup.MemoryFilter, initial_capacity=10)).startswith(
        "<ScalableBloomFilter: MemoryBitArray: "
    )


def test_expire_filter_requires_expire_time():
    with pytest.raises(ValueError, match="expire_time"):
        Dedup(Dedup.ExpireFilter)


def test_unknown_filter_type():
    with pytest.raises(ValueError, match="filter_type 类型错误"):
        Dedup(99)


def test_lite_filter_direct():
    lite = LiteFilter()
    assert lite.add("a") == 1
    assert lite.add(["a", "b", "b"]) == [0, 1, 0]
    assert lite.get("b") == 1
    assert lite.get(["a", "c", "c"]) == [1, 0, 1]
    assert lite.datas == {"a", "b"}


def test_scalable_bloom_filter_memory_direct():
    sbf = ScalableBloomFilter(
        initial_capacity=100, bitarray_type=ScalableBloomFilter.BASE_MEMORY
    )
    assert sbf.add("a") == 1
    assert sbf.add("a") == 0
    assert sbf.get(["a", "b"]) == [1, 0]
    assert sbf.capacity == 100
    assert len(sbf.filters) == 1


def test_scalable_bloom_filter_mutates_list_argument():
    sbf = ScalableBloomFilter(
        initial_capacity=100, bitarray_type=ScalableBloomFilter.BASE_MEMORY
    )
    keys = ["a", "b"]
    assert sbf.add(keys) == [1, 1]
    assert keys == [1, 1]


def test_scalable_bloom_filter_expands_when_full():
    sbf = ScalableBloomFilter(
        initial_capacity=1, bitarray_type=ScalableBloomFilter.BASE_MEMORY
    )
    sbf.add([str(i) for i in range(50)])
    sbf._check_capacity_time = 0
    sbf.filters[-1]._check_capacity_time = 0

    sbf.check_filter_capacity()

    assert len(sbf.filters) == 2
    assert sbf.capacity == 2
    assert sbf.get("0") == 1
    assert sbf.create_filter().capacity == 1


@pytest.mark.parametrize("error_rate", [0, -0.1])
def test_scalable_bloom_filter_invalid_error_rate(error_rate):
    with pytest.raises(ValueError, match="Error_Rate"):
        ScalableBloomFilter(
            initial_capacity=10,
            error_rate=error_rate,
            bitarray_type=ScalableBloomFilter.BASE_MEMORY,
        )


@pytest.mark.parametrize(
    ("capacity", "error_rate", "message"),
    [
        (10, 0, "Error_Rate"),
        (10, 1, "Error_Rate"),
        (0, 0.1, "Capacity"),
    ],
)
def test_bloom_filter_invalid_args(capacity, error_rate, message):
    with pytest.raises(ValueError, match=message):
        BloomFilter(capacity, error_rate, BloomFilter.BASE_MEMORY)


def test_bloom_filter_invalid_bitarray_type():
    with pytest.raises(ValueError, match="not support"):
        BloomFilter(10, bitarray_type=99)


def test_bloom_filter_redis_requires_name():
    with pytest.raises(AssertionError, match="name"):
        BloomFilter(10, bitarray_type=BloomFilter.BASE_REDIS)


def test_bloom_filter_memory():
    bf = BloomFilter(100, 0.001, BloomFilter.BASE_MEMORY)
    assert bf.num_slices == 10
    assert bf.num_bits == bf.num_slices * bf.bits_per_slice
    assert bf.add(["a", "b", "a"]) == [1, 1, 0]
    assert bf.get("a") == 1
    assert bf.get("c") == 0
    assert bf.get("a", to_list=True) == [1]
    assert not bf.is_at_capacity
    assert repr(bf) == f"<BloomFilter: MemoryBitArray: {bf.num_bits}>"


def test_bloom_filter_is_at_capacity():
    bf = BloomFilter(1, 0.1, BloomFilter.BASE_MEMORY)
    bf.bitarray.setall(True)
    assert bf.is_at_capacity


@pytest.mark.parametrize(
    ("num_slices", "num_bits"),
    [(4, 100), (17, 1000), (30, 1 << 16), (5, 1 << 31)],
)
def test_make_hashfuncs(num_slices, num_bits):
    hashes = make_hashfuncs(num_slices, num_bits)

    values = list(hashes("key"))

    assert len(values) == num_slices
    assert all(0 <= value < num_bits for value in values)
    assert values == list(hashes("key"))
    assert values != list(hashes("other"))


def test_make_hashfuncs_stringifies_non_str_keys():
    hashes = make_hashfuncs(5, 1000)
    assert list(hashes(123)) == list(hashes("123"))


def test_memory_bit_array():
    bits = MemoryBitArray(16)
    assert repr(bits) == "MemoryBitArray: 16"
    assert bits.count() == 0
    assert bits.set([1, 2], 1) == [0, 0]
    assert bits.set([1, 3], [0, 1]) == [1, 0]
    assert bits.set(5, 1) == 0
    assert bits.get([1, 2, 3, 5]) == [0, 1, 1, 1]
    assert bits.get(2) == 1
    assert bits.count() == 3
    assert bits.count(False) == 13
    bits.setall(1)
    assert bits.count() == 16


def test_memory_bit_array_length_mismatch():
    with pytest.raises(AssertionError, match="一一对应"):
        MemoryBitArray(8).set([1, 2], [1])


@pytest.mark.parametrize(
    ("method", "args"),
    [("__repr__", ()), ("set", (1, 1)), ("get", (1,)), ("count", ())],
)
def test_base_bit_array_not_implemented(method, args):
    with pytest.raises(ImportError, match="implement"):
        getattr(BitArray(), method)(*args)


def test_base_bit_array_setall_is_noop():
    assert BitArray().setall(1) is None
