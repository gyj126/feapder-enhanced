"""布隆过滤器使用的位数组，提供内存与 Redis 两种实现。

Created on 2018/12/14 1:05 PM
@author: Boris
@email: boris_liu@foxmail.com
"""

from __future__ import annotations

from typing import Any

from feapder.db.redisdb import RedisDB


class BitArray:
    """位数组接口，子类需实现 set、get、count 与 __repr__。"""

    def setall(self, value: bool | int) -> None:
        """将所有位设为同一个值，默认不做任何操作。

        Args:
            value: 要设置的位值。
        """

    def __repr__(self) -> str:
        """返回位数组的描述。

        Raises:
            ImportError: 子类未实现该方法。
        """
        raise ImportError("this method mush be implement")

    def set(self, offsets: list[int], values: list[int] | int) -> list[int]:
        """设置多个位的值，并返回之前的值。

        Args:
            offsets: 位偏移量列表。
            values: 与 offsets 一一对应的值列表，或统一设置的单个值。

        Returns:
            设置前各位的值。

        Raises:
            ImportError: 子类未实现该方法。
        """
        raise ImportError("this method mush be implement")

    def get(self, offsets: list[int]) -> list[int]:
        """获取多个位的值。

        Args:
            offsets: 位偏移量列表。

        Returns:
            各位的值。

        Raises:
            ImportError: 子类未实现该方法。
        """
        raise ImportError("this method mush be implement")

    def count(self, value: bool = True) -> int:
        """统计值为 value 的位数。

        Args:
            value: 要统计的位值。

        Returns:
            值为 value 的位数。

        Raises:
            ImportError: 子类未实现该方法。
        """
        raise ImportError("this method mush be implement")


class MemoryBitArray(BitArray):
    """基于 bitarray 库的内存位数组。"""

    def __init__(self, num_bits: int) -> None:
        """创建全部置 0 的位数组。

        Args:
            num_bits: 位数。

        Raises:
            Exception: 未安装 bitarray 库。
        """
        try:
            import bitarray
        except ImportError as e:
            raise Exception(
                '需要安装feapder完整版\ncommand: pip install "feapder[all]"\n若安装出错，参考：https://feapder.com/#/question/%E5%AE%89%E8%A3%85%E9%97%AE%E9%A2%98'
            ) from e

        self.num_bits = num_bits
        self.bitarray = bitarray.bitarray(num_bits, endian="little")

        self.setall(0)

    def __repr__(self) -> str:
        """返回包含位数的描述。"""
        return f"MemoryBitArray: {self.num_bits}"

    def setall(self, value: bool | int) -> None:
        """将所有位设为同一个值。

        Args:
            value: 要设置的位值。
        """
        self.bitarray.setall(value)

    def set(
        self,
        offsets: list[int] | int,
        values: Any,  # noqa: ANN401 offsets 为单个值时只能传单个值，类型随 offsets 变化
    ) -> Any:  # noqa: ANN401 返回形式与 offsets 一致，可能是列表或单个值
        """设置一个或多个位的值，并返回之前的值。

        Args:
            offsets: 单个位偏移量或列表。
            values: offsets 为列表时，可传与其一一对应的列表或统一设置的单个值；
                offsets 为单个值时传单个值。

        Returns:
            设置前的值，形式与 offsets 一致。

        Raises:
            AssertionError: offsets 与 values 均为列表但长度不一致。
        """
        old_values = []

        if isinstance(offsets, list):
            if not isinstance(values, list):
                values = [values] * len(offsets)
            else:
                assert len(offsets) == len(values), "offsets值要与values值一一对应"

            for offset, value in zip(offsets, values):
                old_values.append(int(self.bitarray[offset]))
                self.bitarray[offset] = value

        else:
            old_values = int(self.bitarray[offsets])
            self.bitarray[offsets] = values

        return old_values

    def get(self, offsets: list[int] | int) -> Any:  # noqa: ANN401 返回形式与 offsets 一致，可能是列表或单个值
        """获取一个或多个位的值。

        Args:
            offsets: 单个位偏移量或列表。

        Returns:
            位的值，形式与 offsets 一致。
        """
        if isinstance(offsets, list):
            return [self.bitarray[offset] for offset in offsets]
        return self.bitarray[offsets]

    def count(self, value: bool = True) -> int:
        """统计值为 value 的位数。

        Args:
            value: 要统计的位值。

        Returns:
            值为 value 的位数。
        """
        return self.bitarray.count(value)


class RedisBitArray(BitArray):
    """仿 bitarray 的位数组，数据存储在 Redis 字符串中。"""

    redis_db: RedisDB | None = None

    def __init__(self, name: str, redis_url: str | None = None) -> None:
        """初始化位数组，首个实例会创建所有实例共享的 Redis 连接。

        Args:
            name: Redis key。
            redis_url: Redis 连接地址，为 None 时读取 setting 中的配置。
                仅在共享连接尚未创建时生效。
        """
        self.name = name
        self.count_cached_name = name + "_count_cached"

        if not self.__class__.redis_db:
            self.__class__.redis_db = RedisDB(url=redis_url)

    def _redis(self) -> RedisDB:
        """返回共享的 Redis 连接。

        Raises:
            RuntimeError: 连接尚未创建。
        """
        redis_db = self.__class__.redis_db
        if redis_db is None:
            raise RuntimeError("Redis 连接未初始化")
        return redis_db

    def __repr__(self) -> str:
        """返回包含 Redis key 的描述。"""
        return f"RedisBitArray: {self.name}"

    def set(self, offsets: list[int], values: list[int] | int) -> list[int]:
        """分批设置多个位的值，并返回之前的值。

        Args:
            offsets: 位偏移量列表。
            values: 与 offsets 一一对应的值列表，或统一设置的单个值。

        Returns:
            设置前各位的值。
        """
        # 对offsets进行分片，最大100000个
        results = []
        batch_size = 170000
        for i in range(0, len(offsets), batch_size):
            results.extend(
                self._redis().setbit(
                    self.name,
                    offsets[i : i + batch_size],
                    values[i : i + batch_size] if isinstance(values, list) else values,
                )
            )
        return results

    def get(self, offsets: list[int]) -> list[int]:
        """获取多个位的值。

        Args:
            offsets: 位偏移量列表。

        Returns:
            各位的值。
        """
        return self._redis().getbit(self.name, offsets)

    def count(self, value: bool = True) -> int:
        """统计值为 1 的位数，结果在 Redis 中缓存半小时。

        Args:
            value: 未使用，始终统计值为 1 的位。

        Returns:
            值为 1 的位数。
        """
        # 先查redis的缓存，若没有 在统计数量
        count = self._redis().strget(self.count_cached_name)
        if count:
            return int(count)
        count = self._redis().bitcount(self.name)  # 被设置为 1 的比特位的数量
        self._redis().strset(self.count_cached_name, count, ex=1800)  # 半小时过期
        return count
