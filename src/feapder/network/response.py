"""带选择器与编码识别功能的响应对象。

Created on 2018-07-26 11:40:28
---------
@author: Boris
@email:  boris_liu@foxmail.com
"""

from __future__ import annotations

import datetime
import os
import re
import tempfile
import webbrowser
from typing import TYPE_CHECKING, Any
from urllib.parse import urljoin, urlparse, urlunparse

from bs4 import BeautifulSoup, UnicodeDammit
from requests.cookies import RequestsCookieJar
from requests.models import Response as RequestsResponse
from w3lib.encoding import html_body_declared_encoding, http_content_type_encoding

from feapder import setting
from feapder.network.selector import Selector
from feapder.utils.log import log

if TYPE_CHECKING:
    from re import Match, Pattern

    from typing_extensions import Self

    from feapder.network.request import Request
    from feapder.network.selector import RegexMatch, SelectorList

FAIL_ENCODING = "ISO-8859-1"

# html 源码中的特殊字符，需要删掉，否则会影响etree的构建
SPECIAL_CHARACTERS = [
    # 移除控制字符，全部字符列表见
    # https://zh.wikipedia.org/wiki/%E6%8E%A7%E5%88%B6%E5%AD%97%E7%AC%A6
    "[\x00-\x08\x0b\x0c\x0e-\x1f\x7f-\x9f]"
]

SPECIAL_CHARACTER_PATTERNS = [
    re.compile(special_character) for special_character in SPECIAL_CHARACTERS
]


class Response(RequestsResponse):
    """在 requests Response 的基础上增加选择器、编码识别与链接补全的响应对象。"""

    def __init__(
        self, response: RequestsResponse, make_absolute_links: bool | None = None
    ) -> None:
        """用 requests 的响应初始化。

        Args:
            response: requests 请求返回的 response。
            make_absolute_links: 是否把页面中的链接补全为绝对链接；
                为 None 时使用 ``setting.MAKE_ABSOLUTE_LINKS``。
        """
        super().__init__()
        self.__dict__.update(response.__dict__)

        self.make_absolute_links = (
            make_absolute_links
            if make_absolute_links is not None
            else setting.MAKE_ABSOLUTE_LINKS
        )

        self._cached_selector = None
        self._cached_text = None
        self._cached_json = None

        self._encoding = None

        self.encoding_errors = "strict"  # strict / replace / ignore
        self.browser = self.driver = None

    @classmethod
    def from_text(
        cls,
        text: str,
        url: str = "",
        cookies: dict | None = None,
        headers: dict | None = None,
        encoding: str = "utf-8",
    ) -> Self:
        """由文本构造状态码为 200 的响应。

        Args:
            text: 响应正文。
            url: 响应地址。
            cookies: 响应 cookies。
            headers: 响应头。
            encoding: 把 ``text`` 编码为二进制内容时使用的编码。

        Returns:
            构造的响应。
        """
        response_dict = {
            "_content": text.encode(encoding=encoding),
            "cookies": cookies or {},
            "encoding": encoding,
            "headers": headers or {},
            "status_code": 200,
            "elapsed": 0,
            "url": url,
        }
        return cls.from_dict(response_dict)

    @classmethod
    def from_dict(cls, response_dict: dict[str, Any]) -> Self:
        """由 :attr:`to_dict` 生成的字典构造响应。

        Args:
            response_dict: 响应字典，会被原地修改。

        Returns:
            构造的响应。
        """
        cookie_jar = RequestsCookieJar()
        cookie_jar.update(other=response_dict["cookies"])
        response_dict["cookies"] = cookie_jar

        response_dict["elapsed"] = datetime.timedelta(
            0, 0, response_dict["elapsed"]
        )  # 耗时
        response_dict["connection"] = None
        response_dict["_content_consumed"] = True

        response = RequestsResponse()
        response.__dict__.update(response_dict)
        return cls(response)

    @property
    def to_dict(self) -> dict[str, Any]:
        """可序列化的响应字典，可用 :meth:`from_dict` 还原。"""
        return {
            "_content": self.content,
            "cookies": self.cookies.get_dict(),
            "encoding": self.encoding,
            "headers": self.headers,
            "status_code": self.status_code,
            "elapsed": self.elapsed.microseconds,  # 耗时
            "url": self.url,
        }

    def __clear_cache(self) -> None:
        self.__dict__["_cached_selector"] = None
        self.__dict__["_cached_text"] = None
        self.__dict__["_cached_json"] = None

    @property
    def encoding(self) -> str | None:
        """响应编码。

        优先级：自定义编码 > header 中的编码 > 页面声明的编码 > 根据内容猜测的编码。
        设置编码会清空文本、选择器与 JSON 的缓存。
        """
        self._encoding = (
            self._encoding
            or self._headers_encoding()
            or self._body_declared_encoding()
            or self.apparent_encoding
        )
        return self._encoding

    @encoding.setter
    def encoding(self, val: str | None) -> None:
        self.__clear_cache()
        self._encoding = val

    code = encoding

    def _headers_encoding(self) -> str | None:
        """从 headers 获取 charset 编码，仅对 JSON 响应生效，未声明时为 utf-8。"""
        content_type = self.headers.get("Content-Type") or self.headers.get(
            "content-type"
        )
        if content_type:
            return (
                http_content_type_encoding(content_type) or "utf-8"
                if "application/json" in content_type
                else None
            )
        return None

    def _body_declared_encoding(self) -> str | None:
        """从 html、xml 等内容中获取 ``<meta charset="编码">`` 声明的编码。"""
        return html_body_declared_encoding(self.content)

    def _get_unicode_html(self, html: bytes | str) -> str:
        """猜测编码并把二进制内容解码为文本，空内容返回空字符串。"""
        if not html:
            return ""
        if not isinstance(html, bytes):
            return html

        converted = UnicodeDammit(html, is_html=True)
        if not converted.unicode_markup:
            raise Exception(
                "Failed to detect encoding of article HTML, tried: "
                f"{', '.join(encoding for encoding, _ in converted.tried_encodings)}"
            )

        return converted.unicode_markup

    def _make_absolute(self, link: str) -> str:
        """把链接补全为基于响应地址的绝对链接，无法解析时原样返回。"""
        try:
            link = link.strip()

            # Parse the link with stdlib.
            parsed = urlparse(link)._asdict()

            # If link is relative, then join it with base_url.
            if not parsed["netloc"]:
                return urljoin(self.url, link)

            # Link is absolute; if it lacks a scheme, add one from base_url.
            if not parsed["scheme"]:
                parsed["scheme"] = urlparse(self.url).scheme

                # Reconstruct the URL to incorporate the new scheme.
                parsed = (v for v in parsed.values())
                return urlunparse(parsed)

        except Exception as e:
            log.error(
                "Invalid URL <%s> can't make absolute_link. exception: %s", link, e
            )

        # Link is absolute and complete with scheme; nothing to be done here.
        return link

    def _absolute_links(self, text: str) -> str:
        """把 a、img、link、script 标签中的链接补全为绝对链接。"""
        regexs = [
            r'(<a.*?href\s*?=\s*?["\'])(.+?)(["\'])',  # a
            r'(<img.*?src\s*?=\s*?["\'])(.+?)(["\'])',  # img
            r'(<link.*?href\s*?=\s*?["\'])(.+?)(["\'])',  # css
            r'(<script.*?src\s*?=\s*?["\'])(.+?)(["\'])',  # js
        ]

        for regex in regexs:

            def replace_href(text: Match[str]) -> str:
                # html = text.group(0)
                link = text.group(2)
                absolute_link = self._make_absolute(link)

                # 不用 re.sub 替换：absolute_link 中的个别字符会被当作替换模板解析
                return text.group(1) + absolute_link + text.group(3)

            text = re.sub(regex, replace_href, text, flags=re.S | re.I)

        return text

    def _del_special_character(self, text: str) -> str:
        """删除会影响 etree 构建的控制字符。"""
        for special_character_pattern in SPECIAL_CHARACTER_PATTERNS:
            text = special_character_pattern.sub("", text)

        return text

    @property
    def __text(self) -> str:
        """按 :attr:`encoding` 解码的响应正文。

        编码无效时按默认编码解码，解码出错时的处理方式由 ``encoding_errors`` 决定。
        """
        if not self.content:
            return ""

        # Decode unicode from given encoding.
        try:
            content = str(self.content, self.encoding, errors=self.encoding_errors)  # ty: ignore[invalid-argument-type]  encoding 为 None 时的 TypeError 由下方 except 处理
        except (LookupError, TypeError):
            # A LookupError is raised if the encoding was not found which could
            # indicate a misspelling or similar mistake.
            #
            # A TypeError can be raised if encoding is None
            #
            # So we try blindly encoding.
            content = str(self.content, errors=self.encoding_errors)

        return content

    @property
    def text(self) -> str:
        """响应正文。

        解码后会按需补全绝对链接并删除控制字符，结果会被缓存。设置时同样处理并刷新选择器。
        """
        if self._cached_text is None:
            if self.encoding and self.encoding.upper() != FAIL_ENCODING:
                try:
                    self._cached_text = self.__text
                except UnicodeDecodeError:
                    self._cached_text = self._get_unicode_html(self.content)
            else:
                self._cached_text = self._get_unicode_html(self.content)

            if self._cached_text:
                if self.make_absolute_links:
                    self._cached_text = self._absolute_links(self._cached_text)
                self._cached_text = self._del_special_character(self._cached_text)

        return self._cached_text

    @text.setter
    def text(self, html: str) -> None:
        self._cached_text = html
        if self.make_absolute_links:
            self._cached_text = self._absolute_links(self._cached_text)
        self._cached_text = self._del_special_character(self._cached_text)
        self._cached_selector = Selector(self.text)

    @property
    def json(self, **kwargs: Any) -> Any:  # noqa: ANN401 JSON 结构不定
        """解析后的 JSON 正文，结果会被缓存；编码为空时按 utf-8 解码。"""
        if self._cached_json is None:
            self.encoding = self.encoding or "utf-8"
            self._cached_json = super().json(**kwargs)

        return self._cached_json

    @property
    def content(self) -> bytes:
        """响应的二进制内容。"""
        return super().content

    @property
    def is_html(self) -> bool:
        """Content-Type 是否为 ``text/html``。"""
        content_type = self.headers.get("Content-Type", "")
        return "text/html" in content_type

    @property
    def selector(self) -> Selector:
        """基于正文构建的选择器，结果会被缓存。"""
        if self._cached_selector is None:
            self._cached_selector = Selector(self.text)
        return self._cached_selector

    def bs4(self, features: str = "html.parser") -> BeautifulSoup:
        """用 BeautifulSoup 解析正文。

        Args:
            features: BeautifulSoup 使用的解析器。

        Returns:
            解析结果。
        """
        return BeautifulSoup(self.text, features)

    def extract(self) -> str:
        """返回选择器序列化后的完整文档。"""
        return self.selector.get()

    def xpath(self, query: str, **kwargs: Any) -> SelectorList:
        """用 xpath 选择节点。

        Args:
            query: xpath 表达式。
            **kwargs: 传给 xpath 的变量。

        Returns:
            匹配到的节点列表。
        """
        return self.selector.xpath(query, **kwargs)  # ty: ignore[invalid-explicit-return]  parsel 按 selectorlist_cls 返回本项目的 SelectorList

    def css(self, query: str) -> SelectorList:
        """用 css 选择器选择节点。

        Args:
            query: css 表达式。

        Returns:
            匹配到的节点列表。
        """
        return self.selector.css(query)  # ty: ignore[invalid-explicit-return]  parsel 按 selectorlist_cls 返回本项目的 SelectorList

    def re(
        self, regex: str | Pattern[str], replace_entities: bool = False
    ) -> list[RegexMatch]:
        """用正则匹配正文。

        注意：网页源码 ``<a class='page-numbers'...`` 会被处理成
        ``<a class="page-numbers"``，写正则时要写 ``<a class="(.*?)"``，
        但不会改非 html 文本的引号格式。为了使用方便，
        字符串正则中的单双引号自动处理为不敏感。

        Args:
            regex: 正则字符串或已编译的正则。
            replace_entities: 为 True 时去掉 ``&nbsp;`` 等字符、把 ``&quot;``
                转义为 ``"`` 等，会使网页结构发生变化。如在网页源码中提取 json，
                建议设置成 False。

        Returns:
            匹配结果列表。
        """
        # 将单双引号设置为不敏感
        if isinstance(regex, str):
            regex = re.sub("['\"]", "['\"]", regex)

        return self.selector.re(regex, replace_entities)

    def re_first(
        self,
        regex: str | Pattern[str],
        default: str | None = None,
        replace_entities: bool = False,
    ) -> RegexMatch | None:
        """用正则匹配正文并返回第一个结果。

        引号处理规则同 :meth:`re`。

        Args:
            regex: 正则字符串或已编译的正则。
            default: 没有匹配时的返回值。
            replace_entities: 为 True 时去掉 ``&nbsp;`` 等字符、把 ``&quot;``
                转义为 ``"`` 等，会使网页结构发生变化。如在网页源码中提取 json，
                建议设置成 False。

        Returns:
            第一个匹配结果，没有匹配时为 ``default``。
        """
        # 将单双引号设置为不敏感
        if isinstance(regex, str):
            regex = re.sub("['\"]", "['\"]", regex)

        return self.selector.re_first(regex, default, replace_entities)

    def close_browser(self, request: Request) -> None:
        """关闭渲染该响应的浏览器。

        Args:
            request: 产生该响应的请求。
        """
        if self.browser:
            request._render_downloader.close(self.browser)

    def __del__(self) -> None:
        """对象销毁时关闭响应连接。"""
        self.close()

    def open(self) -> bool:
        """把正文写入临时 html 文件并用默认浏览器打开，便于调试。

        正文中没有 ``<base>`` 标签时会在 ``<head>`` 后插入，保证相对资源可加载。

        Returns:
            浏览器是否成功打开。
        """
        body = self.content
        if b"<base" not in body:
            # <head> 标签后插入一个<base href="url">标签
            repl = rf'\1<base href="{self.url}">'
            body = re.sub(rb"(<head(?:>|\s.*?>))", repl.encode("utf-8"), body)

        fd, fname = tempfile.mkstemp(".html")
        os.write(fd, body)
        os.close(fd)
        return webbrowser.open(f"file://{fname}")
