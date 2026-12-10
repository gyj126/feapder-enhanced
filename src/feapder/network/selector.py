"""在 parsel 的基础上重新定义 Selector，增强正则提取。

Created on 2018-10-08 15:33:37
---------
@author: Boris
@email:  boris_liu@foxmail.com
"""

from __future__ import annotations

import re
from typing import TYPE_CHECKING, Any

import parsel
import six
from lxml import etree
from packaging import version
from parsel import Selector as ParselSelector
from parsel import SelectorList as ParselSelectorList
from parsel import selector
from w3lib.html import replace_entities as w3lib_replace_entities

if TYPE_CHECKING:
    from re import Pattern
    from typing import Union

    # 无分组或单个分组时为字符串；多个分组时为元组，替换实体后变为列表
    RegexMatch = Union[str, tuple[str, ...], list[str]]


def extract_regex(
    regex: str | Pattern[str],
    text: str,
    replace_entities: bool = True,
    flags: int = 0,
) -> list[RegexMatch]:
    """用正则从文本中提取字符串列表。

    规则如下：

    * 正则中含名为 ``extract`` 的命名分组时，只返回第一个匹配中该分组的值
    * 正则中含多个分组时，每个匹配返回各分组组成的元组（不铺平）
    * 正则中没有分组时，返回整个匹配

    Args:
        regex: 正则字符串或已编译的正则。
        text: 待匹配的文本。
        replace_entities: 是否替换字符实体（``&amp;`` 与 ``&lt;`` 除外）；
            替换后多分组的元组会变为列表。
        flags: ``regex`` 为字符串时编译使用的标志。

    Returns:
        匹配结果列表。
    """
    if isinstance(regex, six.string_types):
        regex = re.compile(regex, flags=flags)

    if "extract" in regex.groupindex:
        # named group
        try:
            extracted = regex.search(text).group("extract")  # ty: ignore[missing-union-attribute]  无匹配时由 except AttributeError 处理
        except AttributeError:
            strings = []
        else:
            strings = [extracted] if extracted is not None else []
    else:
        # full regex or numbered groups
        strings = regex.findall(text)

    # strings = flatten(strings) # 这东西会把多维列表铺平
    if not replace_entities:
        return strings

    values = []
    for value in strings:
        if isinstance(
            value, (list, tuple)
        ):  # w3lib_replace_entities 不能接收list tuple
            values.append(
                [w3lib_replace_entities(v, keep=["lt", "amp"]) for v in value]
            )
        else:
            values.append(w3lib_replace_entities(value, keep=["lt", "amp"]))

    return values


def create_root_node(
    text: str,
    parser_cls: type[etree.XMLParser] | type[etree.HTMLParser],
    base_url: str | None = None,
) -> etree._Element:
    """用给定的解析器类为文本创建根节点。

    Args:
        text: 待解析的文本。
        parser_cls: lxml 解析器类。
        base_url: 文档的基础地址。

    Returns:
        根节点；文本无法解析时为空的 ``<html/>`` 节点。
    """
    body = text.strip().replace("\x00", "").encode("utf8") or b"<html/>"
    parser = parser_cls(recover=True, encoding="utf8", huge_tree=True)
    # lxml 的 base_url 默认就是 None，存根只接受字符串，没有时不传
    url_kwargs = {"base_url": base_url} if base_url is not None else {}
    root = etree.fromstring(body, parser=parser, **url_kwargs)
    if root is None:
        root = etree.fromstring(b"<html/>", parser=parser, **url_kwargs)
    return root


if version.parse(parsel.__version__) < version.parse("1.7.0"):
    # parsel 1.7 之前 create_root_node 没有 huge_tree 等参数，这里替换为兼容实现
    selector.create_root_node = create_root_node  # ty: ignore[invalid-assignment]


class SelectorList(ParselSelectorList):
    """内置 ``list`` 的子类，额外提供正则提取方法。"""

    def re_first(  # ty: ignore[incompatible-method-override]  上游公开 API：额外支持 flags 参数，多分组时返回元组
        self,
        regex: str | Pattern[str],
        default: str | None = None,
        replace_entities: bool = True,
        flags: int = re.S,
    ) -> RegexMatch | list[RegexMatch] | None:
        """对列表中的元素调用 ``.re()`` 并返回第一个结果。

        列表为空或没有匹配时返回 ``default``。

        Args:
            regex: 正则字符串或已编译的正则。
            default: 没有匹配时的返回值。
            replace_entities: 是否替换字符实体（``&amp;`` 与 ``&lt;`` 除外）。
            flags: ``regex`` 为字符串时编译使用的标志。

        Returns:
            列表只有一个元素时为该元素的第一个匹配；有多个元素时为第一个元素的匹配列表；
            否则为 ``default``。
        """
        datas = self.re(regex, replace_entities=replace_entities, flags=flags)
        return datas[0] if datas else default

    def re(  # ty: ignore[incompatible-method-override]  上游公开 API：额外支持 flags 参数，多分组时返回元组
        self,
        regex: str | Pattern[str],
        replace_entities: bool = True,
        flags: int = re.S,
    ) -> list[RegexMatch] | list[list[RegexMatch]]:
        """对列表中的每个元素调用 ``.re()``。

        Args:
            regex: 正则字符串或已编译的正则。
            replace_entities: 是否替换字符实体（``&amp;`` 与 ``&lt;`` 除外）。
            flags: ``regex`` 为字符串时编译使用的标志。

        Returns:
            列表只有一个元素时为该元素的匹配列表，否则为每个元素的匹配列表组成的列表（不铺平）。
        """
        datas = [
            x.re(regex, replace_entities=replace_entities, flags=flags) for x in self
        ]
        return datas[0] if len(datas) == 1 else datas


class Selector(ParselSelector):
    """在 parsel Selector 的基础上处理 ``&nbsp;`` 并增强正则提取。"""

    selectorlist_cls = SelectorList

    def __str__(self) -> str:
        """返回包含 xpath 表达式与数据的字符串。"""
        data = repr(self.get())
        return f"<{type(self).__name__} xpath={self._expr!r} data={data}>"

    __repr__ = __str__

    def __init__(self, text: str | None = None, *args: Any, **kwargs: Any) -> None:
        """初始化选择器。

        Args:
            text: 待解析的文本，其中的 ``&nbsp;`` 会先替换为普通空格，
                避免被解析为不间断空格。
            *args: 透传给 parsel Selector 的位置参数。
            **kwargs: 透传给 parsel Selector 的关键字参数。
        """
        # 先将&nbsp; 转为空格，否则selector 会转为 \xa0
        if text:
            text = re.sub("&nbsp;", "\x20", text)
        super().__init__(text, *args, **kwargs)

    def re_first(  # ty: ignore[incompatible-method-override]  上游公开 API：额外支持 flags 参数，多分组时返回元组
        self,
        regex: str | Pattern[str],
        default: str | None = None,
        replace_entities: bool = True,
        flags: int = re.S,
    ) -> RegexMatch | None:
        """用正则匹配并返回第一个结果。

        Args:
            regex: 正则字符串或已编译的正则。
            default: 没有匹配时的返回值。
            replace_entities: 是否替换字符实体（``&amp;`` 与 ``&lt;`` 除外）。
            flags: ``regex`` 为字符串时编译使用的标志。

        Returns:
            第一个匹配结果，没有匹配时为 ``default``。
        """
        datas = self.re(regex, replace_entities=replace_entities, flags=flags)

        return datas[0] if datas else default

    def re(  # ty: ignore[incompatible-method-override]  上游公开 API：额外支持 flags 参数，多分组时返回元组
        self,
        regex: str | Pattern[str],
        replace_entities: bool = True,
        flags: int = re.S,
    ) -> list[RegexMatch]:
        """用正则匹配并返回结果列表。

        Args:
            regex: 正则字符串或已编译的正则。
            replace_entities: 是否替换字符实体（``&amp;`` 与 ``&lt;`` 除外）。
            flags: ``regex`` 为字符串时编译使用的标志。

        Returns:
            匹配结果列表，规则见 :func:`extract_regex`。
        """
        return extract_regex(
            regex, self.get(), replace_entities=replace_entities, flags=flags
        )
