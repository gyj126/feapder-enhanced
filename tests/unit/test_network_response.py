import json

import pytest
from bs4 import BeautifulSoup

import feapder.setting as setting
from feapder.network import response as response_module
from feapder.network.response import Response
from feapder.network.selector import Selector

HTML = """<html><head><title>t</title></head><body>
<a class='link' href="/detail?id=1">one</a>
<a href="https://other.com/x">two</a>
<img src="//cdn.example.com/a.png">
<script src="js/app.js"></script>
<p>price: 12</p><p>price: 34</p>
</body></html>"""


@pytest.fixture(autouse=True)
def absolute_links_on(monkeypatch):
    monkeypatch.setattr(setting, "MAKE_ABSOLUTE_LINKS", True)


def test_from_text_basic_fields():
    response = Response.from_text(
        "<p>hi</p>",
        url="https://example.com/",
        cookies={"a": "1"},
        headers={"X": "y"},
    )

    assert response.status_code == 200
    assert response.url == "https://example.com/"
    assert response.content == b"<p>hi</p>"
    assert response.cookies.get_dict() == {"a": "1"}
    assert response.headers == {"X": "y"}
    assert response.elapsed.microseconds == 0


def test_to_dict_from_dict_round_trip():
    response = Response.from_text("<p>中文</p>", url="u", cookies={"a": "1"})

    response_dict = response.to_dict

    assert response_dict == {
        "_content": "<p>中文</p>".encode(),
        "cookies": {"a": "1"},
        "encoding": "utf-8",
        "headers": {},
        "status_code": 200,
        "elapsed": 0,
        "url": "u",
    }
    restored = Response.from_dict(dict(response_dict))
    assert restored.text == "<p>中文</p>"
    assert restored.cookies.get_dict() == {"a": "1"}


def test_from_text_custom_encoding():
    response = Response.from_text("<p>中文</p>", encoding="gbk")
    response.encoding = "gbk"

    assert response.content == "<p>中文</p>".encode("gbk")
    assert response.text == "<p>中文</p>"


def test_text_makes_links_absolute():
    response = Response.from_text(HTML, url="https://example.com/list/")

    text = response.text

    assert 'href="https://example.com/detail?id=1"' in text
    assert 'href="https://other.com/x"' in text
    assert 'src="https://cdn.example.com/a.png"' in text
    assert 'src="https://example.com/list/js/app.js"' in text


def test_text_keeps_relative_links_when_disabled(monkeypatch):
    monkeypatch.setattr(setting, "MAKE_ABSOLUTE_LINKS", False)
    response = Response.from_text(HTML, url="https://example.com/")

    assert 'href="/detail?id=1"' in response.text


def test_absolute_link_with_replacement_template_chars():
    response = Response.from_text('<a href="/a\\1b">x</a>', url="https://example.com/")

    assert 'href="https://example.com/a\\1b"' in response.text


def test_text_removes_control_characters():
    response = Response.from_text("<p>a\x00b\x1fc\x7fd</p>")
    response.encoding = "utf-8"

    assert response.text == "<p>abcd</p>"


def test_text_setter_refreshes_selector():
    response = Response.from_text("<p>old</p>", url="https://example.com/")
    assert response.xpath("//p/text()").get() == "old"

    response.text = '<p>new\x01</p><a href="/x">x</a>'

    assert response.text == '<p>new</p><a href="https://example.com/x">x</a>'
    assert response.xpath("//p/text()").get() == "new"


def test_encoding_setter_clears_cache():
    response = Response.from_text("<p>中文</p>")
    assert response.text == "<p>中文</p>"

    response.encoding = "latin-1"

    assert response.encoding == "latin-1"
    assert response.code == "latin-1"
    assert response.text != "<p>中文</p>"


# 部分 Python 版本会把 gbk 归一化为其超集 gb18030
GBK_FAMILY = {"gbk", "gb18030"}


def same_encoding(actual, expected):
    if expected in GBK_FAMILY:
        return actual in GBK_FAMILY
    return actual == expected


@pytest.mark.parametrize(
    ("headers", "expected"),
    [
        ({"Content-Type": "application/json"}, "utf-8"),
        ({"content-type": "application/json; charset=gbk"}, "gbk"),
        ({"Content-Type": "text/html; charset=gbk"}, None),
        ({}, None),
    ],
)
def test_headers_encoding(headers, expected):
    response = Response.from_text("x", headers=headers)

    assert same_encoding(response._headers_encoding(), expected)


def test_encoding_falls_back_to_body_declaration():
    body = '<html><head><meta charset="gbk"></head><body>中文</body></html>'
    response = Response.from_text(body, encoding="gbk")
    response._encoding = None

    assert same_encoding(response.encoding, "gbk")
    assert "中文" in response.text


def test_json():
    data = {"a": [1, 2], "b": "中"}
    response = Response.from_text(
        json.dumps(data), headers={"Content-Type": "application/json"}
    )

    assert response.json == data
    assert response.json is response.json


def test_selectors():
    response = Response.from_text(HTML, url="https://example.com/")

    assert isinstance(response.selector, Selector)
    assert response.xpath("//title/text()").get() == "t"
    assert response.css("a::text").getall() == ["one", "two"]
    assert response.re(r"price: (\d+)") == ["12", "34"]
    assert response.re_first(r"price: (\d+)") == "12"
    assert response.re_first(r"missing (\d+)", default="none") == "none"
    assert response.extract().startswith("<html>")


def test_re_is_quote_insensitive():
    response = Response.from_text("<a class='x'>1</a>")

    assert response.re("<a class='(.*?)'") == ["x"]
    assert response.re_first('<a class="(.*?)"') == "x"


def test_bs4():
    soup = Response.from_text("<p>hi</p>").bs4()

    assert isinstance(soup, BeautifulSoup)
    assert soup.p.text == "hi"


@pytest.mark.parametrize(
    ("headers", "expected"),
    [
        ({"Content-Type": "text/html; charset=utf-8"}, True),
        ({"Content-Type": "application/json"}, False),
        ({}, False),
    ],
)
def test_is_html(headers, expected):
    assert Response.from_text("x", headers=headers).is_html is expected


def test_empty_content_text():
    assert Response.from_text("").text == ""


def test_close_browser_without_browser_is_noop():
    Response.from_text("x").close_browser(request=None)


def test_open_writes_file_with_base_tag(monkeypatch, tmp_path):
    target = tmp_path / "page.html"

    def fake_mkstemp(suffix):
        import os

        return os.open(target, os.O_RDWR | os.O_CREAT), str(target)

    opened = []
    monkeypatch.setattr(response_module.tempfile, "mkstemp", fake_mkstemp)
    monkeypatch.setattr(
        response_module.webbrowser, "open", lambda url: opened.append(url) or True
    )
    response = Response.from_text(
        "<html><head><title>t</title></head></html>", url="https://example.com/"
    )

    assert response.open() is True
    assert opened == [f"file://{target}"]
    assert target.read_bytes() == (
        b'<html><head><base href="https://example.com/"><title>t</title></head></html>'
    )


def test_undetectable_encoding_lists_tried_encodings(monkeypatch):
    class FakeDammit:
        def __init__(self, markup, is_html):
            self.unicode_markup = None
            self.tried_encodings = [("utf-8", "strict"), ("gbk", "strict")]

    monkeypatch.setattr(response_module, "UnicodeDammit", FakeDammit)
    response = Response.from_text("", url="https://example.com")

    with pytest.raises(Exception, match=r"tried: utf-8, gbk$"):
        response._get_unicode_html(b"\xff\xfe")
