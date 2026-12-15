"""定义入库数据的实体。

Created on 2018-07-26 22:28:10
---------
@author: Boris
@email:  boris_liu@foxmail.com
"""

from __future__ import annotations

import re
from collections.abc import Sequence
from typing import TYPE_CHECKING, Any

import feapder.utils.tools as tools

if TYPE_CHECKING:
    from feapder.pipelines import BasePipeline


class ItemMetaclass(type):
    """为 Item 子类补齐元信息类属性的元类。"""

    def __new__(
        cls, name: str, bases: tuple[type, ...], attrs: dict[str, Any]
    ) -> ItemMetaclass:
        """创建类，并为未声明的元信息属性设置默认值 None。

        Args:
            name: 类名。
            bases: 基类。
            attrs: 类属性字典。

        Returns:
            新建的类。
        """
        attrs.setdefault("__name__", None)
        attrs.setdefault("__table_name__", None)
        attrs.setdefault("__name_underline__", None)
        attrs.setdefault("__update_key__", None)
        attrs.setdefault("__unique_key__", None)
        attrs.setdefault("__pipelines__", None)

        return type.__new__(cls, name, bases, attrs)


class Item(metaclass=ItemMetaclass):
    """入库数据实体，字段以属性或下标方式读写。

    表名默认由类名去掉 ``Item`` 后缀并转为下划线形式得到。
    """

    __unique_key__: list[str] | tuple[str, ...] | None = ()
    __pipelines__: list[BasePipeline] | tuple[BasePipeline, ...] | None = None

    def __init__(self, **kwargs: Any) -> None:
        """以关键字参数初始化字段。

        Args:
            **kwargs: 字段名与字段值。
        """
        self.__dict__ = kwargs

    def __repr__(self) -> str:
        """返回包含 item 名与字段 JSON 的字符串。"""
        return f"<{self.item_name}: {tools.dumps_json(self.to_dict)}>"

    def __getitem__(self, key: str) -> Any:  # noqa: ANN401 字段值类型由使用方决定
        """按字段名取值。

        Args:
            key: 字段名。

        Returns:
            字段值。

        Raises:
            KeyError: 字段不存在。
        """
        return self.__dict__[key]

    def __setitem__(self, key: str, value: object) -> None:
        """按字段名设置值。

        Args:
            key: 字段名。
            value: 字段值。
        """
        self.__dict__[key] = value

    def update(self, *args: Any, **kwargs: Any) -> None:
        """更新字段，与字典使用方法一致。

        Args:
            *args: 同 ``dict.update`` 的位置参数。
            **kwargs: 同 ``dict.update`` 的关键字参数。
        """
        self.__dict__.update(*args, **kwargs)

    def update_strict(self, *args: Any, **kwargs: Any) -> None:
        """严格更新，只更新 item 中已有的字段。

        Args:
            *args: 同 ``dict`` 构造函数的位置参数。
            **kwargs: 同 ``dict`` 构造函数的关键字参数。
        """
        for key, value in dict(*args, **kwargs).items():
            if key in self.__dict__:
                self.__dict__[key] = value

    def pre_to_db(self) -> None:
        """入库前的处理。"""

    @property
    def to_dict(self) -> dict[str, Any]:
        """返回去掉元信息后的字段字典。

        私有属性名会去掉 ``_类名`` 前缀。
        """
        propertys = {}
        for key, value in self.__dict__.items():
            if key not in (
                "__name__",
                "__table_name__",
                "__topic_name__",
                "__name_underline__",
                "__update_key__",
                "__unique_key__",
                "__pipelines__",
            ):
                if key.startswith(f"_{self.__class__.__name__}"):
                    key = key.replace(f"_{self.__class__.__name__}", "")
                propertys[key] = value

        return propertys

    def to_sql(
        self, auto_update: bool = False, update_columns: str | Sequence[str] = ()
    ) -> str:
        """生成插入当前数据的 MySQL 语句。

        Args:
            auto_update: 主键或唯一索引冲突时是否更新已有数据。
            update_columns: 冲突时需要更新的列，为空时更新全部列。

        Returns:
            insert 语句。
        """
        return tools.make_insert_sql(
            self.table_name, self.to_dict, auto_update, update_columns
        )

    @property
    def item_name(self) -> str:
        """Item 名，默认为类名。"""
        return self.__name__ or self.__class__.__name__

    @item_name.setter
    def item_name(self, name: str) -> None:
        self.__name__ = name
        self.__table_name__ = re.sub("_item$", "", self.name_underline)

    @property
    def table_name(self) -> str:
        """表名，默认由 item 名转为下划线形式并去掉 ``_item`` 后缀。"""
        if not self.__table_name__:
            self.__table_name__ = re.sub("_item$", "", self.name_underline)
        return self.__table_name__

    @table_name.setter
    def table_name(self, name: str) -> None:
        self.__table_name__ = name
        self.__name__ = tools.key2hump(name) + "Item"

    @property
    def name_underline(self) -> str:
        """Item 名的下划线形式。"""
        if not self.__name_underline__:
            self.__name_underline__ = tools.key2underline(self.item_name)

        return self.__name_underline__

    @name_underline.setter
    def name_underline(self, name: str) -> None:
        self.__name_underline__ = name

    @property
    def unique_key(self) -> list[str] | tuple[str, ...] | None:
        """参与去重指纹计算的字段，为空时使用全部字段。"""
        return self.__unique_key__ or self.__class__.__unique_key__

    @unique_key.setter
    def unique_key(self, keys: str | list[str] | tuple[str, ...]) -> None:
        if isinstance(keys, (tuple, list)):
            self.__unique_key__ = keys
        else:
            self.__unique_key__ = (keys,)

    @property
    def pipelines(self) -> list[BasePipeline] | tuple[BasePipeline, ...] | None:
        """该 item 专用的 pipeline 实例，为空时使用全局配置的 ITEM_PIPELINES。"""
        return self.__pipelines__ or self.__class__.__pipelines__

    @pipelines.setter
    def pipelines(
        self,
        pipelines: BasePipeline | list[BasePipeline] | tuple[BasePipeline, ...],
    ) -> None:
        if isinstance(pipelines, (tuple, list)):
            self.__pipelines__ = pipelines
        else:
            self.__pipelines__ = (pipelines,)

    @property
    def fingerprint(self) -> str | None:
        """由非空字段计算的去重指纹，没有可用字段时为 None。"""
        args = []
        for key, value in self.to_dict.items():
            if value and (
                (self.unique_key and key in self.unique_key) or not self.unique_key
            ):
                args.append(key + str(value))

        if args:
            args = sorted(args)
            return tools.get_md5(*args)
        return None

    def to_UpdateItem(self) -> UpdateItem:
        """转换为字段与 item 名相同的 UpdateItem。

        Returns:
            新的 UpdateItem。
        """
        update_item = UpdateItem(**self.__dict__)
        update_item.item_name = self.item_name
        return update_item


class UpdateItem(Item):
    """入库时按 ``update_key`` 更新已有数据的 Item。"""

    __update_key__: list[str] | tuple[str, ...] | None = ()

    def __init__(self, **kwargs: Any) -> None:
        """以关键字参数初始化字段。

        Args:
            **kwargs: 字段名与字段值。
        """
        super().__init__(**kwargs)

    @property
    def update_key(self) -> list[str] | tuple[str, ...] | None:
        """数据冲突时需要更新的字段，为空时更新全部字段。"""
        return self.__update_key__ or self.__class__.__update_key__

    @update_key.setter
    def update_key(self, keys: str | list[str] | tuple[str, ...]) -> None:
        if isinstance(keys, (tuple, list)):
            self.__update_key__ = keys
        else:
            self.__update_key__ = (keys,)


class KafkaItem(Item):
    """Kafka 消息 Item，``__topic_name__`` 为 topic 名称。

    通过 value 字段设置消息内容，通过 key 字段设置消息 key。
    未声明 ``__topic_name__`` 时，topic 名由类名转为下划线形式并去掉
    ``_item`` 后缀得到。
    """

    __topic_name__: str | None = None

    def __init_subclass__(cls, **kwargs: Any) -> None:
        """拒绝使用数据库概念的 ``__table_name__`` 声明 topic。

        Raises:
            TypeError: 子类声明了 ``__table_name__``。
        """
        super().__init_subclass__(**kwargs)
        if cls.__dict__.get("__table_name__") is not None:
            raise TypeError(
                f"{cls.__name__}: KafkaItem 不支持 __table_name__，"
                "请改用 __topic_name__"
            )

    def __init__(self, **kwargs: Any) -> None:
        """以关键字参数初始化字段，并补齐 value 与 key 字段。

        Args:
            **kwargs: 字段名与字段值。
        """
        if "message" in kwargs and "value" not in kwargs:
            raise ValueError("KafkaItem 请将旧的 message 字段迁移为 value")
        super().__init__(**kwargs)
        self.__dict__.setdefault("value", None)
        self.__dict__.setdefault("key", None)

    @property
    def table_name(self) -> str:
        """Topic 名称，默认由 item 名转为下划线形式并去掉 ``_item`` 后缀。"""
        if not self.__topic_name__:
            self.__topic_name__ = re.sub("_item$", "", self.name_underline)
        return self.__topic_name__

    @table_name.setter
    def table_name(self, name: str) -> None:
        self.__topic_name__ = name
        self.__name__ = tools.key2hump(name) + "Item"

    topic_name = table_name
