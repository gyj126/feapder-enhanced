"""去重模块，提供统一的 Dedup 入口。

Created on 2018-12-13 21:08
@author: Boris
@email: boris_liu@foxmail.com
"""

from __future__ import annotations

import copy
from typing import Any, Callable, cast

from feapder.utils.tools import get_md5

from .bloomfilter import BloomFilter, ScalableBloomFilter
from .expirefilter import ExpireFilter
from .litefilter import LiteFilter


class Dedup:
    """去重过滤器，集成 BloomFilter、MemoryFilter、ExpireFilter、LiteFilter。

    Examples:
        >>> dedup = Dedup(Dedup.LiteFilter)
        >>> dedup.add(["a", "b", "a"])
        [1, 1, 0]
        >>> dedup.get("a")
        1
    """

    BloomFilter = 1
    MemoryFilter = 2
    ExpireFilter = 3
    LiteFilter = 4

    def __init__(
        self, filter_type: int = BloomFilter, to_md5: bool = True, **kwargs: Any
    ) -> None:
        """按类型创建去重过滤器。

        Args:
            filter_type: 过滤器类型，Dedup.BloomFilter、Dedup.MemoryFilter、
                Dedup.ExpireFilter 或 Dedup.LiteFilter。
            to_md5: 去重前是否将数据转为 MD5。
            **kwargs: 过滤器参数：

                - name: 过滤器名称，会以 dedup 作为前缀，即
                  dedup:expire_set:[name] / dedup:bloomfilter:[name]。
                  ExpireFilter 默认为过期时间，BloomFilter 默认为 bloomfilter。
                - absolute_name: 过滤器绝对名称，不加 dedup 前缀，不为空时 name 无效。
                - expire_time: ExpireFilter 的过期时间，单位秒，ExpireFilter 必填。
                - error_rate: BloomFilter / MemoryFilter 的误判率，默认 0.00001。
                - initial_capacity: 单个布隆过滤器的容量，默认 100000000，
                  容量满时会扩展下一个布隆过滤器。
                - redis_url: redis://[[username]:[password]]@localhost:6379/0，
                  BloomFilter 与 ExpireFilter 使用，默认读取 setting 中的 Redis 配置。

        Raises:
            ValueError: ExpireFilter 未传 expire_time，或 filter_type 不支持。
        """
        if filter_type == Dedup.ExpireFilter:
            try:
                expire_time = kwargs["expire_time"]
            except KeyError as e:
                raise ValueError("需传参数 expire_time") from e

            name = (
                kwargs.get("absolute_name")
                or f"dedup:expire_set:{kwargs.get('name', expire_time)}"
            )
            expire_time_record_key = "dedup:expire_set:expire_time"

            self.dedup = ExpireFilter(
                name=name,
                expire_time=expire_time,
                expire_time_record_key=expire_time_record_key,
                redis_url=kwargs.get("redis_url"),
            )

        elif filter_type == Dedup.LiteFilter:
            self.dedup = LiteFilter()

        else:
            initial_capacity = kwargs.get("initial_capacity", 100000000)
            error_rate = kwargs.get("error_rate", 0.00001)
            name = kwargs.get("absolute_name") or "dedup:bloomfilter:" + kwargs.get(
                "name", "bloomfilter"
            )
            if filter_type == Dedup.BloomFilter:
                self.dedup = ScalableBloomFilter(
                    name=name,
                    initial_capacity=initial_capacity,
                    error_rate=error_rate,
                    bitarray_type=ScalableBloomFilter.BASE_REDIS,
                    redis_url=kwargs.get("redis_url"),
                )
            elif filter_type == Dedup.MemoryFilter:
                self.dedup = ScalableBloomFilter(
                    name=name,
                    initial_capacity=initial_capacity,
                    error_rate=error_rate,
                    bitarray_type=ScalableBloomFilter.BASE_MEMORY,
                )
            else:
                raise ValueError(
                    "filter_type 类型错误，仅支持 Dedup.BloomFilter、"
                    "Dedup.MemoryFilter、Dedup.ExpireFilter"
                )

        self._to_md5 = to_md5

    def __repr__(self) -> str:
        """返回底层过滤器的描述。"""
        return str(self.dedup)

    def _deal_datas(
        self,
        datas: Any,  # noqa: ANN401 to_md5 为 True 时可为任意值，否则原样透传给过滤器
    ) -> Any:  # noqa: ANN401 to_md5 为 False 时返回 datas 的深拷贝，类型同 datas
        if self._to_md5:
            if isinstance(datas, list):
                keys = [get_md5(data) for data in datas]
            else:
                keys = get_md5(datas)
        else:
            keys = copy.deepcopy(datas)

        return keys

    def add(
        self,
        datas: list[Any] | Any,  # noqa: ANN401 to_md5 为 True 时可为任意值
        skip_check: bool = False,
    ) -> list[int] | int:
        """添加数据。

        Args:
            datas: 单个值或列表。
            skip_check: 是否直接添加，不检查是否存在。适用于 BloomFilter，
                可加快添加速度。

        Returns:
            与 datas 形式一致的单个值或列表，数据已存在返回 0，否则返回 1，
            可理解为是否添加成功。
        """
        keys = self._deal_datas(datas)
        return self.dedup.add(keys, skip_check)

    def get(
        self,
        datas: list[Any] | Any,  # noqa: ANN401 to_md5 为 True 时可为任意值
    ) -> list[int] | int:
        """检查数据是否存在。

        Args:
            datas: 单个值或列表。

        Returns:
            与 datas 形式一致的单个值或列表，数据已存在返回 1，否则返回 0。
        """
        keys = self._deal_datas(datas)
        return self.dedup.get(keys)

    def filter_exist_data(
        self,
        datas: list[Any],
        *,
        datas_fingerprints: list[Any] | None = None,
        callback: Callable[[Any], None] | None = None,
    ) -> tuple[list[Any], list[Any]] | list[Any]:
        """过滤掉已存在的数据，只检查不添加。

        直接修改传入的列表，调用后 datas、datas_fingerprints 中为去重后的数据。

        Args:
            datas: 数据列表。
            datas_fingerprints: 与 datas 一一对应的唯一指纹列表，
                非空时用指纹判断是否存在，否则直接用 datas 判断。
            callback: 数据已存在时的回调，参数为该条数据。

        Returns:
            datas_fingerprints 非空时返回 (datas, datas_fingerprints)，否则返回 datas，
            均为传入的原列表对象。
        """
        # 传入列表时 get 必定返回列表
        is_exists = cast(list[int], self.get(datas_fingerprints or datas))

        dedup_datas = []

        if datas_fingerprints:
            dedup_datas_fingerprints = []
            while is_exists:
                data = datas.pop(0)
                is_exist = is_exists.pop(0)
                data_fingerprint = datas_fingerprints.pop(0)

                if not is_exist:
                    dedup_datas.append(data)
                    dedup_datas_fingerprints.append(data_fingerprint)
                else:
                    if callback:
                        callback(data)

            datas_fingerprints.extend(dedup_datas_fingerprints)
            datas.extend(dedup_datas)
            return datas, datas_fingerprints

        while is_exists:
            data = datas.pop(0)
            is_exist = is_exists.pop(0)

            if not is_exist:
                dedup_datas.append(data)
            else:
                if callback:
                    callback(data)

        datas.extend(dedup_datas)
        return datas
