"""去重过滤器的抽象基类。

Created on 2022/9/21 11:17 AM
@author: Boris
@email: boris_liu@foxmail.com
"""

from __future__ import annotations

import abc
from typing import Any


class BaseFilter:
    """去重过滤器的抽象基类，子类需实现 add 与 get。"""

    @abc.abstractmethod
    def add(self, keys: list[str] | str, *args: Any, **kwargs: Any) -> list[int] | int:
        """添加数据。

        Args:
            keys: 单个值或列表。
            *args: 子类扩展参数。
            **kwargs: 子类扩展参数。

        Returns:
            与 keys 形式一致的单个值或列表，数据已存在返回 0，否则返回 1，
            可理解为是否添加成功。
        """

    @abc.abstractmethod
    def get(self, keys: list[str] | str) -> list[int] | int:
        """检查数据是否存在。

        Args:
            keys: 单个值或列表。

        Returns:
            与 keys 形式一致的单个值或列表，数据已存在返回 1，否则返回 0。
        """
