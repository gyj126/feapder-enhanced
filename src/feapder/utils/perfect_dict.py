"""支持属性访问、下标访问与解包的字典。

Created on 2021/4/8 11:32 上午
@author: Boris
@email: boris_liu@foxmail.com
"""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any


def ensure_value(value: Any) -> Any:
    """把值中嵌套的 dict 转为 PerfectDict。

    Args:
        value: 任意值，list 与 tuple 会递归处理并保持原类型。

    Returns:
        转换后的值。
    """
    if isinstance(value, (list, tuple)):
        _value = [ensure_value(v) for v in value]
        value = tuple(_value) if isinstance(value, tuple) else _value

    if isinstance(value, dict):
        return PerfectDict(value)
    return value


class PerfectDict(dict):
    """支持属性访问、下标访问与解包的字典。

    Examples:
        >>> data = PerfectDict({"id": 1, "url": "xxx"})
        >>> data
        {'id': 1, 'url': 'xxx'}
        >>> data = PerfectDict(id=1, url="xxx")
        >>> data.id
        1
        >>> data.get("id")
        1
        >>> data["id"]
        1
        >>> id, url = data
        >>> url
        'xxx'
        >>> data[1]
        'xxx'
        >>> data = PerfectDict({"a": 1, "b": {"b1": 2}, "c": [{"c1": [{"d": 1}]}]})
        >>> data.b.b1
        2
        >>> data.c[0].c1[0]
        {'d': 1}
    """

    def __init__(
        self, _dict: dict | None = None, _values: list | None = None, **kwargs: Any
    ) -> None:
        """初始化字典。

        Args:
            _dict: 初始数据，为空时使用 kwargs。
            _values: 按下标访问与解包时使用的值，默认为字典值的顺序。
            **kwargs: 初始数据。
        """
        self.__dict__ = _dict or kwargs or {}
        self.__dict__.pop("__values__", None)
        super().__init__(self.__dict__, **kwargs)
        self.__values__ = _values or list(self.__dict__.values())

    def __getitem__(self, key: int | str) -> Any:
        """整数按位置取值，其他按键取值。"""
        value = self.__values__[key] if isinstance(key, int) else self.__dict__[key]

        return ensure_value(value)

    def __iter__(self, *args: Any, **kwargs: Any) -> Iterator[Any]:
        """按位置迭代值，以支持解包。"""
        for value in self.__values__:
            yield ensure_value(value)

    def __getattribute__(self, item: str) -> Any:
        """属性访问时把嵌套的 dict 转为 PerfectDict。"""
        value = object.__getattribute__(self, item)
        if item == "__dict__" or item == "__values__":
            return value
        return ensure_value(value)

    def get(self, key: Any, default: Any = None) -> Any:
        """按键取值，不存在时返回默认值。

        Args:
            key: 键。
            default: 键不存在时的返回值。

        Returns:
            键对应的值。
        """
        if key in self.__dict__:
            value = self.__dict__[key]
            return ensure_value(value)

        return default
