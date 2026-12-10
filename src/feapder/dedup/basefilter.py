"""Created on 2022/9/21 11:17 AM
---------
@summary:
---------
@author: Boris
@email: boris_liu@foxmail.com
"""

from __future__ import annotations

import abc


class BaseFilter:
    @abc.abstractmethod
    def add(self, keys: list[str] | str, *args, **kwargs) -> list[bool] | bool:
        """Args:
            keys: list / 单个值
            *args:
            **kwargs:

        Returns:
            list / 单个值 (如果数据已存在 返回 0 否则返回 1, 可以理解为是否添加成功)
        """

    @abc.abstractmethod
    def get(self, keys: list[str] | str) -> list[bool] | bool:
        """检查数据是否存在
        Args:
            keys: list / 单个值

        Returns:
            list / 单个值 (如果数据已存在 返回 1 否则返回 0)
        """
