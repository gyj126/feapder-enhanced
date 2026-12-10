"""基于位数组的布隆过滤器及可自动扩容的布隆过滤器。

Created on 2018/12/13 4:11 PM
@author: Boris
@email: boris_liu@foxmail.com
"""

from __future__ import annotations

import hashlib
import math
import threading
import time
from collections.abc import Callable, Iterator
from struct import pack, unpack
from typing import Any

from feapder.dedup.basefilter import BaseFilter
from feapder.utils.redis_lock import RedisLock

from . import bitarray


def _hash_chunk_format(num_bits: int) -> tuple[str, int]:
    """按分片位数选择 struct 格式与块大小。"""
    if num_bits >= (1 << 31):
        return "Q", 8
    if num_bits >= (1 << 15):
        return "I", 4
    return "H", 2


def _hash_algorithm(total_hash_bits: int) -> Callable[..., Any]:
    """按所需哈希位数选择 hashlib 算法。"""
    if total_hash_bits > 384:
        return hashlib.sha512
    if total_hash_bits > 256:
        return hashlib.sha384
    if total_hash_bits > 160:
        return hashlib.sha256
    if total_hash_bits > 128:
        return hashlib.sha1
    return hashlib.md5


def make_hashfuncs(num_slices: int, num_bits: int) -> Callable[[object], Iterator[int]]:
    """生成计算 key 在各个分片内偏移量的哈希函数。

    Args:
        num_slices: 分片数，即每个 key 产生的哈希值个数。
        num_bits: 每个分片的位数，哈希值会对其取模。

    Returns:
        哈希函数，接收 key 并逐个产出 num_slices 个 [0, num_bits) 范围内的偏移量。
        非 str 的 key 会先转为 str。
    """
    fmt_code, chunk_size = _hash_chunk_format(num_bits)
    hashfn = _hash_algorithm(8 * num_slices * chunk_size)
    fmt = fmt_code * (hashfn().digest_size // chunk_size)
    num_salts, extra = divmod(num_slices, len(fmt))
    if extra:
        num_salts += 1
    salts = tuple(hashfn(hashfn(pack("I", i)).digest()) for i in range(num_salts))

    def _make_hashfuncs(key: object) -> Iterator[int]:
        key = key.encode("utf-8") if isinstance(key, str) else str(key).encode("utf-8")

        i = 0
        for salt in salts:
            h = salt.copy()
            h.update(key)
            for uint in unpack(fmt, h.digest()):
                yield uint % num_bits
                i += 1
                if i >= num_slices:
                    return

    return _make_hashfuncs


class BloomFilter:
    """固定容量的布隆过滤器，位数组可存放在内存或 Redis 中。"""

    BASE_MEMORY = 1
    BASE_REDIS = 2

    def __init__(
        self,
        capacity: int,
        error_rate: float = 0.00001,
        bitarray_type: int = BASE_REDIS,
        name: str | None = None,
        redis_url: str | None = None,
    ) -> None:
        """根据容量与误判率计算分片数和位数，并创建位数组。

        Args:
            capacity: 容量。
            error_rate: 误判率，需在 (0, 1) 之间。
            bitarray_type: 位数组类型，BASE_MEMORY 或 BASE_REDIS。
            name: 位数组的 Redis key，BASE_REDIS 时必填。
            redis_url: Redis 连接地址，为 None 时读取 setting 中的配置。

        Raises:
            ValueError: error_rate 或 capacity 不合法，或 bitarray_type 不支持。
            AssertionError: BASE_REDIS 时未传 name。
        """
        if not (0 < error_rate < 1):
            raise ValueError("Error_Rate must be between 0 and 1.")
        if not capacity > 0:
            raise ValueError("Capacity must be > 0")

        # given M = num_bits, k = num_slices, P = error_rate, n = capacity
        # k = log2(1/P)
        # solving for m = bits_per_slice
        # n ~= M * ((ln(2) ** 2) / abs(ln(P)))
        # n ~= (k * m) * ((ln(2) ** 2) / abs(ln(P)))
        # m ~= n * abs(ln(P)) / (k * (ln(2) ** 2))
        num_slices = math.ceil(math.log(1.0 / error_rate, 2))
        bits_per_slice = math.ceil(
            (capacity * abs(math.log(error_rate))) / (num_slices * (math.log(2) ** 2))
        )
        self._setup(error_rate, num_slices, bits_per_slice, capacity)

        if bitarray_type == BloomFilter.BASE_MEMORY:
            self.bitarray = bitarray.MemoryBitArray(self.num_bits)
            self.bitarray.setall(False)
        elif bitarray_type == BloomFilter.BASE_REDIS:
            assert name, "name can't be None "
            self.bitarray = bitarray.RedisBitArray(name, redis_url)
        else:
            raise ValueError("not support this bitarray type")

    def _setup(
        self, error_rate: float, num_slices: int, bits_per_slice: int, capacity: int
    ) -> None:
        self.error_rate = error_rate
        self.num_slices = num_slices
        self.bits_per_slice = bits_per_slice
        self.capacity = capacity
        self.num_bits = num_slices * bits_per_slice
        self.make_hashes = make_hashfuncs(self.num_slices, self.bits_per_slice)

        self._is_at_capacity = False
        self._check_capacity_time = 0

    def __repr__(self) -> str:
        """返回包含位数组描述的字符串。"""
        return f"<BloomFilter: {self.bitarray}>"

    def get(self, keys: list[str] | str, to_list: bool = False) -> Any:  # noqa: ANN401 返回列表还是单个值由 keys 与 to_list 共同决定
        """检查数据是否存在。

        Args:
            keys: 单个值或列表。
            to_list: 为 True 时无论 keys 是否为列表都返回列表。

        Returns:
            keys 为列表或 to_list 为 True 时返回列表，否则返回单个值；
            数据已存在为 1，否则为 0。
        """
        is_list = isinstance(keys, list)
        keys = keys if is_list else [keys]
        is_exists = []

        offsets = []
        for key in keys:
            hashes = self.make_hashes(key)
            offset = 0
            for k in hashes:
                offsets.append(offset + k)
                offset += self.bits_per_slice

        old_values = self.bitarray.get(offsets)
        for i in range(0, len(old_values), self.num_slices):
            is_exists.append(int(all(old_values[i : i + self.num_slices])))

        if to_list:
            return is_exists
        return is_exists if is_list else is_exists[0]

    @property
    def is_at_capacity(self) -> bool:
        """容量是否已满。

        位数组中 1 的个数超过一半时视为已满。统计比较耗时，半小时才重新检查一次，
        一旦判定已满便不再检查。
        """
        if self._is_at_capacity:
            return self._is_at_capacity

        if (
            not self._check_capacity_time
            or time.time() - self._check_capacity_time > 1800
        ):
            bit_count = self.bitarray.count()
            if bit_count and bit_count / self.num_bits > 0.5:
                self._is_at_capacity = True

            self._check_capacity_time = time.time()

        return self._is_at_capacity

    def add(self, keys: list[str] | str) -> list[int] | int:
        """添加数据。

        Args:
            keys: 单个值或列表。

        Returns:
            与 keys 形式一致的单个值或列表，数据已存在返回 0，否则返回 1。
        """
        # if self.is_at_capacity:
        #     raise IndexError("BloomFilter is at capacity")

        is_list = isinstance(keys, list)

        keys = keys if is_list else [keys]
        is_added = []

        offsets = []
        for key in keys:
            hashes = self.make_hashes(key)
            offset = 0
            for k in hashes:
                offsets.append(offset + k)
                offset += self.bits_per_slice

        old_values = self.bitarray.set(offsets, 1)
        for i in range(0, len(old_values), self.num_slices):
            is_added.append(1 ^ int(all(old_values[i : i + self.num_slices])))

        return is_added if is_list else is_added[0]


class ScalableBloomFilter(BaseFilter):
    """自动扩容的布隆过滤器，当前过滤器满一半时创建下一个。"""

    BASE_MEMORY = BloomFilter.BASE_MEMORY
    BASE_REDIS = BloomFilter.BASE_REDIS

    def __init__(
        self,
        initial_capacity: int = 100000000,
        error_rate: float = 0.00001,
        bitarray_type: int = BASE_REDIS,
        name: str | None = None,
        redis_url: str | None = None,
    ) -> None:
        """初始化并创建第一个布隆过滤器。

        Args:
            initial_capacity: 单个布隆过滤器的容量。
            error_rate: 误判率。
            bitarray_type: 位数组类型，BASE_MEMORY 或 BASE_REDIS。
            name: Redis key 前缀，各级过滤器的 key 为 name 加序号，BASE_REDIS 时必填。
            redis_url: Redis 连接地址，为 None 时读取 setting 中的配置。

        Raises:
            ValueError: error_rate 为 0 或负数。
        """
        if not error_rate or error_rate < 0:
            raise ValueError("Error_Rate must be a decimal less than 0.")

        self._setup(
            initial_capacity, error_rate, name, bitarray_type, redis_url=redis_url
        )

    def _setup(
        self,
        initial_capacity: int,
        error_rate: float,
        name: str | None,
        bitarray_type: int,
        redis_url: str | None,
    ) -> None:
        self.initial_capacity = initial_capacity
        self.error_rate = error_rate
        self.name = name
        self.bitarray_type = bitarray_type
        self.redis_url = redis_url

        self.filters: list[BloomFilter] = []

        self.filters.append(self.create_filter())
        self._thread_lock = threading.RLock()
        self._check_capacity_time = 0

    def __repr__(self) -> str:
        """返回包含当前过滤器位数组描述的字符串。"""
        return f"<ScalableBloomFilter: {self.filters[-1].bitarray}>"

    def create_filter(self) -> BloomFilter:
        """按当前过滤器数量创建下一级布隆过滤器。

        Returns:
            新的布隆过滤器，未加入 filters。
        """
        return BloomFilter(
            capacity=self.initial_capacity,
            error_rate=self.error_rate,
            bitarray_type=self.bitarray_type,
            name=self.name + str(len(self.filters)) if self.name else self.name,
            redis_url=self.redis_url,
        )

    def check_filter_capacity(self) -> None:
        """检测当前过滤器是否已满，已满则追加新的过滤器。

        半小时检查一次。Redis 模式下通过分布式锁保证同一时间只有一个进程检查，
        未抢到锁的进程本次跳过。
        """
        if (
            not self._check_capacity_time
            or time.time() - self._check_capacity_time > 1800
        ):
            if self.bitarray_type == ScalableBloomFilter.BASE_MEMORY:
                with self._thread_lock:
                    while True:
                        if self.filters[-1].is_at_capacity:
                            self.filters.append(self.create_filter())
                        else:
                            break

                    self._check_capacity_time = time.time()
            else:
                # 全局锁 同一时间只有一个进程在真正的创建新的filter，等这个进程创建完，
                # 其他进程只是把刚创建的filter append进来
                key = (
                    f"ScalableBloomFilter:{self.name}"
                    if self.name
                    else "ScalableBloomFilter"
                )
                with RedisLock(key=key, redis_url=self.redis_url) as lock:
                    if lock.locked:
                        while True:
                            if self.filters[-1].is_at_capacity:
                                self.filters.append(self.create_filter())
                            else:
                                break

                        self._check_capacity_time = time.time()

    def add(
        self,
        keys: Any,  # noqa: ANN401 为列表时会被原地改写为 0/1 结果列表
        skip_check: bool = False,
    ) -> list[int] | int:
        """添加数据。

        Args:
            keys: 单个值或列表。为列表时会被原地改写为结果列表。
            skip_check: 为 True 时直接写入当前过滤器，不检查之前的过滤器中是否存在。

        Returns:
            与 keys 形式一致的单个值或列表，数据已存在返回 0，否则返回 1。
            列表内重复的值只有第一个算作不存在。
        """
        self.check_filter_capacity()

        current_filter = self.filters[-1]

        if skip_check:
            return current_filter.add(keys)

        is_list = isinstance(keys, list)

        keys = keys if is_list else [keys]
        not_exist_keys = list(set(keys))

        # 检查之前的bloomfilter是否存在
        # 记录下每级filter存在的key，不存在的key继续向下检查
        for filter in reversed(self.filters):
            current_filter_is_exists = filter.get(
                not_exist_keys, to_list=True
            )  # 当前的filter是否存在

            not_exist_keys_temp = []

            for key, is_exist in zip(not_exist_keys, current_filter_is_exists):
                if not is_exist:  # 当前filter不存在的key 需要继续向下检查
                    not_exist_keys_temp.append(key)

            not_exist_keys = not_exist_keys_temp

            if not not_exist_keys:
                break

        # 仍有不存在的关键词，记录该关键词
        if not_exist_keys:
            current_filter.add(not_exist_keys)

        # 比较key是否已存在, 内部重复的key 若不存在啊则只留其一算为不存在，
        # 其他看作已存在
        for i, key in enumerate(keys):
            for j, not_exist_key in enumerate(not_exist_keys):
                if key == not_exist_key:
                    keys[i] = 1
                    not_exist_keys.pop(j)
                    break
            else:
                keys[i] = 0

        is_added = keys
        return is_added if is_list else is_added[0]

    def get(
        self,
        keys: Any,  # noqa: ANN401 为列表时会被原地改写为 0/1 结果列表
    ) -> list[int] | int:
        """检查数据是否存在于任意一级过滤器中。

        Args:
            keys: 单个值或列表。为列表时会被原地改写为结果列表。

        Returns:
            与 keys 形式一致的单个值或列表，数据已存在返回 1，否则返回 0。
            列表内重复的值只有第一个算作不存在。
        """
        self.check_filter_capacity()

        is_list = isinstance(keys, list)

        keys = (
            keys if is_list else [keys]
        )  # 最终会修改为 [0, 1, ...] 0表示不存在 1 已存在
        not_exist_keys = list(set(keys))

        # 检查之前的bloomfilter是否存在
        # 记录下每级filter存在的key，不存在的key继续向下检查
        for filter in reversed(self.filters):
            current_filter_is_exists = filter.get(
                not_exist_keys, to_list=True
            )  # 当前的filter是否存在

            not_exist_keys_temp = []

            for checked_key, is_exist in zip(not_exist_keys, current_filter_is_exists):
                if not is_exist:  # 当前filter不存在的key 需要继续向下检查
                    not_exist_keys_temp.append(checked_key)

            not_exist_keys = not_exist_keys_temp

            if not not_exist_keys:
                break

        # 比较key是否已存在, 内部重复的key 若不存在啊则只留其一算为不存在，
        # 其他看作已存在
        for i, key in enumerate(keys):
            for j, not_exist_key in enumerate(not_exist_keys):
                if key == not_exist_key:
                    keys[i] = 0
                    not_exist_keys.pop(j)
                    break
            else:
                keys[i] = 1

        is_exists = keys
        return is_exists if is_list else is_exists[0]

    @property
    def capacity(self) -> int:
        """所有过滤器的容量之和。"""
        return sum(f.capacity for f in self.filters)
