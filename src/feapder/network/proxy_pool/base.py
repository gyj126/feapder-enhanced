"""代理池基类。

Created on 2023/7/25 10:03
@author: Boris
@email: boris_liu@foxmail.com
"""

from __future__ import annotations

import abc
from typing import Any

from feapder.utils.log import log


class BaseProxyPool:
    """代理池基类，自定义代理池需继承此类。"""

    @abc.abstractmethod
    def get_proxy(self) -> dict[str, str]:
        """获取代理。

        Returns:
            代理，格式如 ``{"http": "xxx", "https": "xxx"}``。

        Raises:
            NotImplementedError: 子类未实现。
        """
        raise NotImplementedError

    @abc.abstractmethod
    def del_proxy(self, proxy: str) -> None:
        """删除代理。

        Args:
            proxy: 代理，格式为 ``ip:port``。

        Raises:
            NotImplementedError: 子类未实现。
        """
        raise NotImplementedError

    def tag_proxy(self, **kwargs: Any) -> None:
        """标记代理，默认不支持，仅输出警告。

        Args:
            **kwargs: 标记参数，由子类定义。
        """
        log.warning("暂不支持标记代理")
