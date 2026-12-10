"""基于内存 set 的轻量去重过滤器。

Created on 2022/9/21 11:28 AM
@author: Boris
@email: boris_liu@foxmail.com
"""

from __future__ import annotations

from typing import Any

from feapder.dedup.basefilter import BaseFilter


class LiteFilter(BaseFilter):
    """基于内存 set 的去重过滤器，数据随进程退出而丢失。"""

    def __init__(self) -> None:
        """初始化空的去重集合。"""
        self.datas: set[str] = set()

    def add(self, keys: list[str] | str, *args: Any, **kwargs: Any) -> list[int] | int:
        """添加数据。

        Args:
            keys: 单个值或列表。
            *args: 未使用，与基类签名保持一致。
            **kwargs: 未使用，与基类签名保持一致。

        Returns:
            与 keys 形式一致的单个值或列表，数据已存在返回 0，否则返回 1，
            可理解为是否添加成功。
        """
        if isinstance(keys, list):
            is_add = []
            for key in keys:
                if key not in self.datas:
                    self.datas.add(key)
                    is_add.append(1)
                else:
                    is_add.append(0)
        else:
            if keys not in self.datas:
                is_add = 1
                self.datas.add(keys)
            else:
                is_add = 0
        return is_add

    def get(self, keys: list[str] | str) -> list[int] | int:
        """检查数据是否存在。

        Args:
            keys: 单个值或列表。列表中重复出现的值，除第一次外都视为已存在。

        Returns:
            与 keys 形式一致的单个值或列表，数据已存在返回 1，否则返回 0。
        """
        if isinstance(keys, list):
            temp_set = set()
            is_exist = []
            for key in keys:
                # 数据本身重复或者数据在去重库里
                if key in temp_set or key in self.datas:
                    is_exist.append(1)
                else:
                    is_exist.append(0)
                    temp_set.add(key)

            return is_exist
        return int(keys in self.datas)
