import re

import pytest

from feapder.network.selector import (
    Selector,
    SelectorList,
    create_root_node,
    extract_regex,
)


@pytest.mark.parametrize(
    ("regex", "text", "expected"),
    [
        (r"(?P<extract>\d+)-x", "12-x 34-x", ["12"]),
        (r"(?P<extract>\d+)-x", "none", []),
        (r"(\d)(\w)", "1a 2b", [["1", "a"], ["2", "b"]]),
        (r"\d+", "1 22", ["1", "22"]),
        (re.compile(r"\d"), "a1", ["1"]),
    ],
)
def test_extract_regex(regex, text, expected):
    assert extract_regex(regex, text) == expected


def test_extract_regex_replace_entities():
    text = "a&quot;b&amp;c"

    assert extract_regex(r"a.*", text) == ['a"b&amp;c']
    assert extract_regex(r"a.*", text, replace_entities=False) == [text]
    assert extract_regex(r"(a)(.*)", text) == [["a", '"b&amp;c']]


def test_extract_regex_flags():
    assert extract_regex(r"a.b", "a\nb", flags=re.S) == ["a\nb"]
    assert extract_regex(r"a.b", "a\nb") == []


def test_create_root_node_empty_text():
    from lxml import etree

    root = create_root_node("", etree.HTMLParser)

    assert root.tag == "html"


def test_selector_replaces_nbsp():
    selector = Selector("<p>a&nbsp;b</p>")

    assert selector.xpath("//p/text()").get() == "a b"


def test_selector_re_and_re_first():
    selector = Selector("<p>n1</p><p>n2</p>\n<p>n3</p>")

    assert selector.re(r"n(\d)") == ["1", "2", "3"]
    assert selector.re_first(r"n(\d)") == "1"
    assert selector.re_first(r"x(\d)", default="d") == "d"
    assert selector.re(r"<p>n2</p>.<p>") == ["<p>n2</p>\n<p>"]


def test_selector_list_type_and_re():
    selector = Selector("<p>a1</p><p>b2</p>")

    items = selector.xpath("//p")

    assert isinstance(items, SelectorList)
    assert items.re(r"\d") == [["1"], ["2"]]
    assert items.re_first(r"\d") == ["1"]
    assert selector.xpath("//p[1]").re(r"\d") == ["1"]
    assert selector.xpath("//p[1]").re_first(r"\d") == "1"
    assert selector.xpath("//span").re_first(r"\d", default="d") == "d"


def test_selector_repr():
    selector = Selector("<p>a</p>").xpath("//p")[0]

    assert repr(selector) == "<Selector xpath='//p' data='<p>a</p>'>"
    assert str(selector) == repr(selector)
