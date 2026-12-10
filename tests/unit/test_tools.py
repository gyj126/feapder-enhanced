import asyncio
import datetime
import hashlib
import time
import uuid

import pytest
import redis

from feapder.network.selector import Selector
from feapder.utils import tools

# ---------------------------------------------------------------- 装饰器


def test_singleton_returns_same_instance():
    @tools.Singleton
    class Foo:
        def __init__(self, value):
            self.value = value

    first = Foo(1)
    second = Foo(2)

    assert first is second
    assert second.value == 1


def test_lazy_property_computes_once():
    calls = []

    class Foo:
        @tools.LazyProperty
        def value(self):
            calls.append(1)
            return 42

    foo = Foo()

    assert foo.value == 42
    assert foo.value == 42
    assert calls == [1]
    assert isinstance(Foo.value, tools.LazyProperty)


def test_log_function_time_keeps_result_and_name():
    @tools.log_function_time
    def add(a, b):
        return a + b

    assert add(1, 2) == 3
    assert add.__name__ == "add"


def test_run_safe_model_swallows_exception():
    @tools.run_safe_model("test")
    def boom():
        raise ValueError("boom")

    @tools.run_safe_model("test")
    def ok():
        return 1

    assert boom() is None
    assert ok() == 1


def test_memoizemethod_noargs_caches_per_instance():
    calls = []

    class Foo:
        @tools.memoizemethod_noargs
        def value(self):
            calls.append(1)
            return len(calls)

    foo = Foo()

    assert foo.value() == 1
    assert foo.value() == 1
    assert Foo().value() == 2


def test_retry_retries_then_succeeds():
    attempts = []

    @tools.retry(retry_times=3)
    def flaky():
        attempts.append(1)
        if len(attempts) < 3:
            raise ValueError("fail")
        return "ok"

    assert flaky() == "ok"
    assert len(attempts) == 3


def test_retry_raises_after_last_attempt():
    @tools.retry(retry_times=2)
    def always_fail():
        raise ValueError("always")

    with pytest.raises(ValueError, match="always"):
        always_fail()


def test_retry_asyncio_retries_then_succeeds():
    attempts = []

    @tools.retry_asyncio(retry_times=2)
    async def flaky():
        attempts.append(1)
        if len(attempts) < 2:
            raise ValueError("fail")
        return "ok"

    assert asyncio.run(flaky()) == "ok"
    assert len(attempts) == 2


def test_retry_asyncio_raises_after_last_attempt():
    @tools.retry_asyncio(retry_times=1)
    async def always_fail():
        raise ValueError("always")

    with pytest.raises(ValueError, match="always"):
        asyncio.run(always_fail())


def test_aio_wrap_runs_sync_function_in_executor():
    @tools.aio_wrap()
    def add(a, b):
        return a + b

    async def main():
        return await add(1, b=2)

    assert asyncio.run(main()) == 3


# ---------------------------------------------------------------- cookie


def test_get_cookies_from_str():
    cookies = tools.get_cookies_from_str("key=value; key2=value2; key3=; key4=; ")

    assert cookies == {"key": "value", "key2": "value2", "key3": "", "key4": ""}


def test_get_cookies_from_str_keeps_equal_sign_in_value():
    assert tools.get_cookies_from_str("a=b=c") == {"a": "b=c"}


def test_get_cookies_jar():
    jar = tools.get_cookies_jar([{"name": "a", "value": "1"}])

    assert jar.get("a") == "1"


def test_get_cookies_from_selenium_cookie_skips_nameless():
    cookies = [{"name": "a", "value": "1"}, {"name": "", "value": "2"}, {}]

    assert tools.get_cookies_from_selenium_cookie(cookies) == {"a": "1"}


def test_cookies2str():
    assert tools.cookies2str({"a": "1", "b": "2"}) == "a=1; b=2; "


def test_cookiesjar2str():
    jar = tools.get_cookies_jar([{"name": "a", "value": "1"}])

    assert tools.cookiesjar2str(jar) == "a=1; "


def test_print_cookie2json(capsys):
    tools.print_cookie2json("a=1; b=2")

    assert '"a": "1"' in capsys.readouterr().out


def test_print_cookie2json_from_selenium(capsys):
    tools.print_cookie2json([{"name": "a", "value": "1"}])

    assert '"a": "1"' in capsys.readouterr().out


# ---------------------------------------------------------------- url


def test_get_urls_filters_stop_urls_and_dedups():
    html = (
        '<a href="http://a.com/1">1</a>'
        '<a href="http://a.com/1">dup</a>'
        '<a href="http://a.com/x.css">css</a>'
        "<a href='javascript:void(0)'>js</a>"
        '<a href="http://a.com/2">2</a>'
    )

    assert tools.get_urls(html) == ["http://a.com/1", "http://a.com/2"]


def test_get_urls_with_str_stop_url():
    html = '<a href="http://a.com/1">1</a><a href="http://b.com/2">2</a>'

    assert tools.get_urls(html, stop_urls="b.com") == ["http://a.com/1"]


@pytest.mark.parametrize(
    ("root_url", "sub_url", "expected"),
    [
        ("http://a.com/x/y.html", "z.html", "http://a.com/x/z.html"),
        ("http://a.com/x/y.html", "/z.html", "http://a.com/z.html"),
        ("http://a.com/x/", "http://b.com/", "http://b.com/"),
    ],
)
def test_get_full_url(root_url, sub_url, expected):
    assert tools.get_full_url(root_url, sub_url) == expected


@pytest.mark.parametrize(
    ("url", "params", "expected"),
    [
        ("http://a.com", {"a": 1}, "http://a.com?a=1"),
        ("http://a.com?x=1", {"a": "b c"}, "http://a.com?x=1&a=b+c"),
        ("http://a.com", {}, "http://a.com"),
        ("http://a.com", None, "http://a.com"),
    ],
)
def test_joint_url(url, params, expected):
    assert tools.joint_url(url, params) == expected


def test_canonicalize_url_sorts_params_and_drops_fragment():
    assert tools.canonicalize_url("http://a.com/?b=2&a=1#x") == "http://a.com/?a=1&b=2"


def test_get_url_md5_ignores_scheme_and_param_order():
    assert tools.get_url_md5("http://a.com/?b=2&a=1") == tools.get_url_md5(
        "https://a.com/?a=1&b=2"
    )
    assert tools.get_url_md5("https://a.com/") == tools.get_md5("https://a.com/")


def test_fit_url():
    urls = ["http://a.com/news/1", "http://a.com/img/1", "http://a.com/news/2"]

    assert sorted(tools.fit_url(urls, "news")) == [
        "http://a.com/news/1",
        "http://a.com/news/2",
    ]
    assert sorted(tools.fit_url(urls, ["img", "news/1"])) == [
        "http://a.com/img/1",
        "http://a.com/news/1",
    ]


@pytest.mark.parametrize(
    ("url", "key", "expected"),
    [
        ("http://a.com/?a=1&b=2", "b", "2"),
        ("http://a.com/?a=1&b=2", "a", "1"),
        ("http://a.com/?a=1", "c", None),
        ("http://a.com/?ab=1", "b", None),
        ("http://a.com/?a.b=1", "a.b", "1"),
    ],
)
def test_get_param(url, key, expected):
    assert tools.get_param(url, key) == expected


def test_get_all_params():
    assert tools.get_all_params("https://www.baidu.com/s?wd=feapder") == {
        "wd": "feapder"
    }
    assert tools.get_all_params("http://a.com/?a=%E4%BD%A0&b") == {"a": "你", "b": ""}


@pytest.mark.parametrize(
    ("url", "expected"),
    [
        (
            "https://www.baidu.com/s?wd=%E4%BD%A0%E5%A5%BD",
            ("https://www.baidu.com/s", {"wd": "你好"}),
        ),
        ("wd=%E4%BD%A0%E5%A5%BD", ("", {"wd": "你好"})),
        (
            "https://www.baidu.com/s?wd=%E4%BD%A0%E5%A5%BD&pn=10",
            ("https://www.baidu.com/s", {"wd": "你好", "pn": "10"}),
        ),
        ("wd=%E4%BD%A0%E5%A5%BD&pn=10", ("", {"wd": "你好", "pn": "10"})),
        ("https://www.baidu.com", ("https://www.baidu.com", {})),
        ("https://www.spidertools.cn/#/", ("https://www.spidertools.cn/#/", {})),
    ],
)
def test_parse_url_params(url, expected):
    assert tools.parse_url_params(url) == expected


@pytest.mark.parametrize(
    ("url", "kwargs", "expected"),
    [
        (
            "https://oss.example.com/img/a.jpg?Expires=1&Signature=x&OSSAccessKeyId=y",
            {},
            "https://oss.example.com/img/a.jpg",
        ),
        (
            "https://bucket.s3.amazonaws.com/a.jpg?page=2&biz=1&X-Amz-Signature=abc",
            {},
            "https://bucket.s3.amazonaws.com/a.jpg?biz=1&page=2",
        ),
        (
            "https://oss.example.com/img/a.jpg?biz=1&t=123",
            {"only_path": True},
            "https://oss.example.com/img/a.jpg",
        ),
        (
            "https://a.com/x?b=2&a=1#frag",
            {"strip_params": ["*"]},
            "https://a.com/x",
        ),
        (
            "https://a.com/x?Token=1&a=1",
            {"strip_params": ["token", None, "  "]},
            "https://a.com/x?a=1",
        ),
        ("https://a.com/x#frag", {}, "https://a.com/x"),
        ("", {}, ""),
        (None, {}, None),
    ],
)
def test_normalize_url(url, kwargs, expected):
    assert tools.normalize_url(url, **kwargs) == expected


def test_urlencode_and_urldecode():
    assert tools.urlencode({"a": 1, "b": "你"}) == "a=1&b=%E4%BD%A0"
    assert tools.urldecode("http://a.com/?a=1&b=%E4%BD%A0") == {"a": "1", "b": "你"}


def test_urldecode_raises_on_param_without_value():
    with pytest.raises(ValueError, match="not enough values"):
        tools.urldecode("http://a.com/?a")


def test_quote_and_unquote_url():
    assert tools.quote_url("http://a.com/你?a=1") == "http://a.com/%E4%BD%A0?a=1"
    assert tools.unquote_url("http://a.com/%E4%BD%A0") == "http://a.com/你"
    assert tools.unquote_url("%C4%E3", encoding="gbk") == "你"


def test_quote_chinese_word():
    assert tools.quote_chinese_word("a中文b") == "a%E4%B8%AD%E6%96%87b"


def test_escape_and_unescape():
    assert tools.excape("<a>&") == "&lt;a&gt;&amp;"
    assert tools.unescape("&lt;a&gt;&amp;") == "<a>&"


@pytest.mark.parametrize(
    ("url", "expected"),
    [
        ("http://a.com/x", "a.com"),
        ("https://a.com:8080/x?y=1", "a.com:8080"),
        ("a.com/x", ""),
    ],
)
def test_get_domain(url, expected):
    assert tools.get_domain(url) == expected


def test_get_index_url():
    assert tools.get_index_url("https://a.com/x/y?z=1") == "https://a.com"


def test_ip_to_num():
    assert tools.ip_to_num("1.2.3.4") == 16909060
    assert tools.ip_to_num("0.0.0.1") == 1


@pytest.mark.parametrize(
    ("url", "expected"),
    [
        ("http://a.com", True),
        ("https://a.com/x", True),
        ("ftp://a.com", True),
        ("a.com", False),
        ("http://", False),
    ],
)
def test_is_valid_url(url, expected):
    assert tools.is_valid_url(url) is expected


# ---------------------------------------------------------------- 正则 / html


def test_get_info_findall():
    assert tools.get_info("a1b22c1", r"\d+") == ["1", "22", "1"]


def test_get_info_without_repeat():
    assert tools.get_info("a1b22c1", r"\d+", allow_repeat=False) == ["1", "22"]


def test_get_info_split():
    assert tools.get_info("a1b22", r"\d+", split=",") == "1,22"


def test_get_info_fetch_one():
    assert tools.get_info("a1b22", r"(\d+)", fetch_one=True) == "1"
    assert tools.get_info("a1b22", r"a(\d)b(\d)", fetch_one=True) == ("1", "2")
    assert tools.get_info("abc", r"(\d+)", fetch_one=True) == ""


def test_get_info_uses_first_matching_regex():
    assert tools.get_info("abc123", ["", r"x(\d)", r"(\d)"]) == ["1", "2", "3"]


def test_get_info_no_match_returns_empty_list():
    assert tools.get_info("abc", r"\d") == []


def test_del_html_tag_default_keeps_line_breaks():
    html = (
        "<script>var a = 1;</script><style>p{}</style><!-- c -->"
        "<p>第一段&nbsp;</p>  <p>第二段 <b>粗体</b></p>"
    )

    assert tools.del_html_tag(html) == "第一段\n第二段 粗体"


def test_del_html_tag_without_line_breaks():
    assert tools.del_html_tag("<p>a</p>\n<p>b</p>", save_line_break=False) == "a b"


def test_del_html_tag_save_p_and_img():
    html = '<div><p>a</p><img src="x.png"><span>b</span></div>'

    assert tools.del_html_tag(html, save_p=True) == "<p>a</p>b"
    assert tools.del_html_tag(html, save_img=True) == 'a<img src="x.png">b'
    assert (
        tools.del_html_tag(html, save_p=True, save_img=True)
        == '<p>a</p><img src="x.png">b'
    )


@pytest.mark.parametrize("content", ["", None])
def test_del_html_tag_empty(content):
    assert tools.del_html_tag(content) == content


def test_del_html_js_css():
    html = "<script>x</script><STYLE>y</STYLE><!-- z --><p>a</p>"

    assert tools.del_html_js_css(html) == "<p>a</p>"


@pytest.mark.parametrize(
    ("content", "chinese", "english"),
    [
        ("abc", False, True),
        ("中文", True, False),
        ("中文abc", True, True),
        ("123", False, False),
    ],
)
def test_is_have_chinese_and_english(content, chinese, english):
    assert tools.is_have_chinese(content) is chinese
    assert tools.is_have_english(content) is english


def test_get_chinese_and_english_words():
    assert tools.get_chinese_word("a中b文") == ["中", "文"]
    assert tools.get_english_words("a中bc文") == ["a", "bc"]
    assert tools.get_english_words("中文") == ""


def test_get_text():
    class Soup:
        def get_text(self):
            return "text"

    assert tools.get_text(Soup()) == "text"
    assert tools.get_text(object()) == ""


def test_replace_str():
    assert tools.replace_str("a1b2", r"\d") == "ab"
    assert tools.replace_str("a1b2", r"\d", "-") == "a-b-"


def test_del_redundant_blank_character():
    assert tools.del_redundant_blank_character("a  \n\tb") == "a b"


def test_table_json():
    table = Selector(
        "<table><tr><td>名称</td><td> a  \n b </td><td>多余</td></tr>"
        "<tr><th>价格</th><td>1</td></tr><tr><td></td><td>x</td></tr></table>"
    )

    assert tools.table_json(table) == {"名称": "a b", "价格": "1"}
    assert tools.table_json(table, save_one_blank=False) == {"名称": "ab", "价格": "1"}


def test_get_table_row_data():
    table = Selector("<table><tr><th>a</th><th>b</th></tr><tr><td>1</td></tr></table>")

    assert tools.get_table_row_data(table) == [["a", "b"], ["1"]]


def test_get_form_data():
    form = Selector(
        '<form><input name="a" value="1"><input name="b"><input value="x"></form>'
    )

    assert tools.get_form_data(form) == {"a": "1", "b": None}


def test_rows2json():
    rows = [["a", "b"], [1, 2], [3, 4]]

    assert tools.rows2json(rows) == [{"a": 1, "b": 2}, {"a": 3, "b": 4}]
    assert tools.rows2json(rows[1:], keys=["x", "y"]) == [
        {"x": 1, "y": 2},
        {"x": 3, "y": 4},
    ]


# ---------------------------------------------------------------- json


@pytest.mark.parametrize(
    ("json_str", "expected"),
    [
        ('{"a": 1}', {"a": 1}),
        ("{'a': 'b'}", {"a": "b"}),
        ("{a: 1}", {"a": 1}),
        ("", {}),
        (None, {}),
        ("not json", {}),
        ("[1, 2]", [1, 2]),
    ],
)
def test_get_json(json_str, expected):
    assert tools.get_json(json_str) == expected


def test_jsonp2json():
    assert tools.jsonp2json('jQuery123_456({"a": 1})') == {"a": 1}


def test_jsonp2json_invalid():
    with pytest.raises(ValueError, match="Invalid Input"):
        tools.jsonp2json("callback()")


def test_dumps_json():
    assert tools.dumps_json({"a": "中"}) == '{\n    "a": "中"\n}'
    assert tools.dumps_json('{"b": 1, "a": 2}', indent=None, sort_keys=True) == (
        '{"a": 2, "b": 1}'
    )
    assert tools.dumps_json({"d": datetime.date(2020, 1, 2)}, indent=None) == (
        '{"d": "2020-01-02"}'
    )


def test_dumps_json_falls_back_to_pformat():
    assert tools.dumps_json({1: "a", (1, 2): "b"}, indent=None) == '{"1": "a"}'
    assert tools.dumps_json({"a": float("nan")}) == '{\n    "a": NaN\n}'


@pytest.mark.parametrize(
    ("data", "key", "expected"),
    [
        ({"a": {"b": 3}}, "a.b", 3),
        ({"a": {"b": 3}}, "a", {"b": 3}),
        ('{"a": {"b": [1]}}', "a.b", [1]),
        ({"a": 1}, "x", ""),
        ({"a": {"b": 3}}, "a.x", ""),
    ],
)
def test_get_json_value(data, key, expected):
    assert tools.get_json_value(data, key) == expected


def test_get_all_keys():
    data = {"a": {"b": {"c": 1}}, "d": [1]}

    assert tools.get_all_keys(data) == ["a", "b", "c", "d"]
    assert tools.get_all_keys(data, depth=2) == ["a", "b", "d"]
    assert tools.get_all_keys([{"a": 1}, {"b": 2}]) == ["a", "b"]
    assert tools.get_all_keys("x") == []


def test_to_chinese():
    assert tools.to_chinese("\\u4f60\\u597d") == "你好"


@pytest.mark.parametrize(
    ("key", "strict", "expected"),
    [
        ("HelloWord", True, "hello_word"),
        ("SHData", True, "s_h_data"),
        ("SHData", False, "sh_data"),
        ("SHDataHi", False, "sh_data_hi"),
        ("SHDataHi", True, "s_h_data_hi"),
        ("dataHi", True, "data_hi"),
        ("data", True, "data"),
    ],
)
def test_key2underline(key, strict, expected):
    assert tools.key2underline(key, strict=strict) == expected


def test_key2hump():
    assert tools.key2hump("hello_world") == "HelloWorld"


def test_format_json_key():
    assert tools.format_json_key({"HelloWord": 1, "a": 2}) == {
        "hello_word": 1,
        "a": 2,
    }


def test_quick_to_json():
    text = "Accept: */*\nContent-Length: 10\nHost: a.com"

    assert tools.quick_to_json(text) == {
        "Accept": "*/*",
        "Content-Length": 10,
        "Host": "a.com",
    }


def test_print_params2json(capsys):
    tools.print_params2json("http://a.com/?a=1&b=2")

    assert capsys.readouterr().out == '{\n    "a": "1",\n    "b": "2"\n}\n'


# ---------------------------------------------------------------- 文件


def test_get_conf_value(tmp_path):
    conf = tmp_path / "a.ini"
    conf.write_text("[s]\nk = 中文\n", encoding="utf-8")

    assert tools.get_conf_value(str(conf), "s", "k") == "中文"


def test_mkdir_and_is_exist(tmp_path):
    path = tmp_path / "a" / "b"

    tools.mkdir(str(path))
    tools.mkdir(str(path))

    assert tools.is_exist(str(path))
    assert not tools.is_exist(str(tmp_path / "x"))


def test_get_cache_path(tmp_path):
    path = tools.get_cache_path("sub/a.txt", root_dir=str(tmp_path))

    assert path == f"{tmp_path}/sub/a.txt"
    assert (tmp_path / "sub").is_dir()


def test_write_and_read_file(tmp_path):
    filename = str(tmp_path / "d" / "a.txt")

    tools.write_file(filename, "a\nb\n")
    tools.write_file(filename, "c\n", mode="a")

    assert tools.read_file(filename) == "a\nb\nc\n"
    assert tools.read_file(filename, readlines=True) == ["a\n", "b\n", "c\n"]
    assert tools.read_file(str(tmp_path / "missing.txt")) is None


def test_file_list_rename_and_delete(tmp_path):
    (tmp_path / "sub").mkdir()
    (tmp_path / "a.py").write_text("")
    (tmp_path / "b.txt").write_text("")
    (tmp_path / "sub" / "c.py").write_text("")
    (tmp_path / "ignored").mkdir()
    (tmp_path / "ignored" / "d.py").write_text("")

    files = tools.get_file_list(f"{tmp_path}*.py", ignore=["ignored"])
    assert sorted(files) == [str(tmp_path / "a.py"), str(tmp_path / "sub" / "c.py")]
    assert tools.get_file_list(str(tmp_path / "b.txt")) == [str(tmp_path / "b.txt")]

    tools.rename_file(str(tmp_path / "b.txt"), str(tmp_path / "e.txt"))
    assert (tmp_path / "e.txt").exists()

    tools.del_file(str(tmp_path / "sub"))
    assert not (tmp_path / "sub" / "c.py").exists()


def test_get_file_type_and_path():
    assert tools.get_file_type("/root/a.tar.gz") == ".gz"
    assert tools.get_file_type("/root/a") == ""
    assert tools.get_file_path("/root/a.py") == "/root"


def test_switch_workspace(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    (tmp_path / "x").mkdir()

    tools.switch_workspace("x")

    assert str(tmp_path / "x") == str(type(tmp_path).cwd())


# ---------------------------------------------------------------- 时间


def test_date_to_timestamp():
    expected = int(
        time.mktime(time.strptime("2020-01-02 03:04:05", "%Y-%m-%d %H:%M:%S"))
    )

    assert tools.date_to_timestamp("2020-01-02 03:04:05") == expected
    assert tools.date_to_timestamp("2020/01/02", "%Y/%m/%d") == int(
        time.mktime(time.strptime("2020/01/02", "%Y/%m/%d"))
    )


def test_timestamp_to_date():
    expected = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(1600000000))

    assert tools.timestamp_to_date(1600000000) == expected
    assert tools.timestamp_to_date(0, "%Y") == time.strftime("%Y", time.localtime(0))


def test_timestamp_to_date_none():
    with pytest.raises(ValueError, match="timestamp is null"):
        tools.timestamp_to_date(None)


def test_timestamp_date_roundtrip():
    date = "2021-06-01 12:00:00"

    assert tools.timestamp_to_date(tools.date_to_timestamp(date)) == date


def test_get_current_timestamp_and_date():
    before = int(time.time())
    timestamp = tools.get_current_timestamp()

    assert before <= timestamp <= int(time.time())
    assert tools.get_current_date("%Y") == str(datetime.datetime.now().year)


def test_get_date_number():
    assert tuple(tools.get_date_number(2010, 6, 16)) == (2010, 24, 3)
    assert tuple(tools.get_date_number()) == tuple(
        datetime.datetime.now().isocalendar()
    )


def test_get_date_number_partial_args():
    with pytest.raises(AssertionError, match="month 不能为空"):
        tools.get_date_number(year=2010)


def test_get_between_date():
    assert tools.get_between_date("2018-10-01", "2018-10-03") == [
        "2018-10-01",
        "2018-10-02",
        "2018-10-03",
    ]
    assert tools.get_between_date("2018-10-01", "2018-10-06", days=2) == [
        "2018-10-01",
        "2018-10-03",
        "2018-10-05",
        "2018-10-06",
    ]
    assert tools.get_between_date(
        "2018-10-01 00", "2018-10-01 02", date_format="%Y-%m-%d %H", hours=1
    ) == ["2018-10-01 00", "2018-10-01 01", "2018-10-01 02"]


def test_get_between_date_defaults_to_today():
    today = datetime.date.today()
    begin = str(today - datetime.timedelta(days=1))

    assert tools.get_between_date(begin) == [begin, str(today)]


def test_get_between_months():
    assert tools.get_between_months("2018-01-31", "2018-03-15") == [
        "2018-01",
        "2018-02",
    ]
    assert tools.get_between_months("2018-11-01", "2019-01-01") == [
        "2018-11",
        "2018-12",
        "2019-01",
    ]


def test_get_today_of_day():
    assert tools.get_today_of_day() == str(datetime.date.today())
    assert tools.get_today_of_day(-1) == str(
        datetime.date.today() - datetime.timedelta(days=1)
    )


@pytest.mark.parametrize(
    ("year", "month", "expected"),
    [(2020, 2, 29), (2021, 2, 28), (2021, 12, 31)],
)
def test_get_days_of_month(year, month, expected):
    assert tools.get_days_of_month(year, month) == expected


def test_get_first_and_last_day_of_month():
    assert tools.get_firstday_of_month("2020-3-15") == "2020-03-01"
    assert tools.get_firstday_of_month("2020-11-15") == "2020-11-01"
    assert tools.get_lastday_of_month("2020-2-10") == "2020-02-29"


def test_month_offset_helpers_follow_today():
    today = datetime.datetime.now()
    year, month, days = tools.get_year_month_and_days()

    assert (int(year), int(month)) == (today.year, today.month)
    assert int(days) == tools.get_days_of_month(today.year, today.month)
    assert tools.get_firstday_month() == f"{year}-{month}-01"
    assert tools.get_lastday_month() == f"{year}-{month}-{days}"
    assert tools.get_last_month() == f"{year}-{month}"
    assert tools.get_month() == today.strftime("%Y-%m-%d")


@pytest.mark.parametrize("month_offset", [-25, -13, -12, -1, 1, 11, 12, 13, 24])
def test_get_year_month_and_days_with_offset(month_offset):
    today = datetime.datetime.now()
    total = today.year * 12 + today.month - 1 + month_offset
    year, month = divmod(total, 12)
    month += 1

    result = tools.get_year_month_and_days(month_offset)

    assert (int(result[0]), int(result[1])) == (year, month)
    assert int(result[2]) == tools.get_days_of_month(year, month)


@pytest.mark.parametrize(("n", "expected"), [(1, "01"), ("9", "09"), (12, "12")])
def test_add_zero(n, expected):
    assert tools.add_zero(n) == expected


@pytest.mark.parametrize(
    ("date", "kwargs", "expected"),
    [
        ("2017年4月17日 3时27分12秒", {}, "2017-04-17 03:27:12"),
        ("2017-4-17", {"new_format": "%Y/%m/%d"}, "2017/04/17"),
        ("17-4-17", {"new_format": "%Y-%m-%d"}, "2017-04-17"),
        (
            "2017/04/17",
            {"old_format": "%Y/%m/%d", "new_format": "%Y-%m-%d"},
            "2017-04-17",
        ),
        (
            "2021-01-01T00:00:00Z",
            {"old_format": "%Y-%m-%dT%H:%M:%SZ"},
            "2021-01-01 08:00:00",
        ),
        ("", {}, ""),
        ("not a date", {"old_format": "%Y"}, "not a date"),
    ],
)
def test_format_date(date, kwargs, expected):
    assert tools.format_date(date, **kwargs) == expected


@pytest.mark.parametrize(
    ("data_str", "expected"),
    [
        ("abc", "abc"),
        ("三天前", "3天前"),
        ("十二", "12"),
        ("二十", "20"),
        ("二十三", "23"),
        ("十", "10"),
        ("一百零三", "1百03"),
    ],
)
def test_transform_lower_num(data_str, expected):
    assert tools.transform_lower_num(data_str) == expected


def test_format_time_absolute():
    assert tools.format_time("2020-01-01 10:00:00") == "2020-01-01 10:00:00"
    assert tools.format_time("2020/01/01 10:00:00", "%Y-%m-%d") == "2020-01-01"


@pytest.mark.parametrize(
    ("release_time", "delta"),
    [
        ("3天前", datetime.timedelta(days=3)),
        ("两小时前", datetime.timedelta(hours=2)),
        ("10分钟前", datetime.timedelta(minutes=10)),
        ("1周前", datetime.timedelta(days=7)),
        ("2个月前", datetime.timedelta(days=60)),
        ("1年前", datetime.timedelta(days=365)),
    ],
)
def test_format_time_relative(release_time, delta):
    expected = datetime.datetime.now() - delta

    result = datetime.datetime.strptime(
        tools.format_time(release_time), "%Y-%m-%d %H:%M:%S"
    )

    assert abs((result - expected).total_seconds()) < 5


def test_format_time_yesterday():
    yesterday = datetime.date.today() - datetime.timedelta(days=1)

    assert tools.format_time("昨天 10:00", "%Y-%m-%d %H:%M") == f"{yesterday} 10:00"


def test_to_date():
    assert tools.to_date("2020-01-02 03:04:05") == datetime.datetime(
        2020, 1, 2, 3, 4, 5
    )
    assert tools.to_date("2020-01-02", "%Y-%m-%d") == datetime.datetime(2020, 1, 2)


def test_get_before_date():
    assert tools.get_before_date("2020-03-01 00:00:00", -1) == "2020-02-29 00:00:00"
    assert (
        tools.get_before_date(
            "2020-03-01", 1, current_date_format="%Y-%m-%d", return_date_format="%m%d"
        )
        == "0302"
    )


def test_delay_time(monkeypatch):
    slept = []
    monkeypatch.setattr(tools.time, "sleep", slept.append)

    tools.delay_time(3)

    assert slept == [3]


@pytest.mark.parametrize(
    ("seconds", "expected"),
    [
        (0, ""),
        (59.6, "1分"),
        (61, "1分1秒"),
        (3661, "1小时1分1秒"),
        (90061, "1天1小时1分1秒"),
        (86400, "1天"),
    ],
)
def test_format_seconds(seconds, expected):
    assert tools.format_seconds(seconds) == expected


# ---------------------------------------------------------------- 加密 / 随机


def test_get_md5():
    assert tools.get_md5("a") == hashlib.md5(b"a").hexdigest()
    assert tools.get_md5("a", 1) == hashlib.md5(b"a1").hexdigest()
    assert tools.get_md5() == hashlib.md5(b"").hexdigest()


def test_get_sha1():
    assert tools.get_sha1("a", None) == hashlib.sha1(b"aNone").hexdigest()


def test_get_base64():
    assert tools.get_base64("abc") == "YWJj"
    assert tools.get_base64(123) == "MTIz"
    assert tools.get_base64(None) is None


def test_get_uuid():
    expected = str(uuid.UUID(bytes=hashlib.md5(b"ab").digest(), version=3))

    assert tools.get_uuid("a", "b") == expected
    assert uuid.UUID(tools.get_uuid()).version == 1


def test_get_hash():
    assert tools.get_hash("abc") == hash("abc")


@pytest.mark.parametrize(
    ("text", "length", "expected"),
    [
        ("abcdefg", 3, ["abc", "def", "g"]),
        ("abcdef", 3, ["abc", "def"]),
        ("a\nbc", 2, ["a\n", "bc"]),
        ("", 2, []),
    ],
)
def test_cut_string(text, length, expected):
    assert tools.cut_string(text, length) == expected


def test_get_random_string():
    value = tools.get_random_string(10)

    assert len(value) == 10
    assert value.isalnum()


def test_get_random_password():
    password = tools.get_random_password(12, special_characters="!@")

    assert len(password) == 12
    assert any(c.isupper() for c in password)
    assert any(c.islower() for c in password)
    assert any(c.isdigit() for c in password)
    assert set(password) & set("!@")


def test_get_random_email():
    email = tools.get_random_email(6, email_types=["x.com"])

    assert email.endswith("@x.com")
    assert len(email.split("@")[0]) == 6
    assert "@" in tools.get_random_email()


def test_dumps_and_loads_obj():
    obj = {"a": [1, 2]}

    assert tools.loads_obj(tools.dumps_obj(obj)) == obj


def test_get_method():
    assert tools.get_method("abc", "upper")() == "ABC"
    assert tools.get_method("abc", "missing") is None


# ---------------------------------------------------------------- sql


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (" a ", "a"),
        ([1, "中"], '[1, "中"]'),
        ({"a": 1}, '{"a": 1}'),
        (datetime.date(2020, 1, 2), "2020-01-02"),
        (datetime.datetime(2020, 1, 2, 3, 4, 5), "2020-01-02 03:04:05"),
        (datetime.time(3, 4, 5), "03:04:05"),
        (True, 1),
        (1.5, 1.5),
        (None, None),
    ],
)
def test_format_sql_value(value, expected):
    assert tools.format_sql_value(value) == expected


@pytest.mark.parametrize(
    ("datas", "expected"),
    [([1], "(1)"), ([1, 2], "(1, 2)"), (["a"], "('a')"), ([], "()")],
)
def test_list2str(datas, expected):
    assert tools.list2str(datas) == expected


@pytest.mark.parametrize(
    ("kwargs", "expected"),
    [
        ({}, "insert into `t` (`a`, `b`, `c`) values (1, 'x', null)"),
        (
            {"insert_ignore": True},
            "insert ignore into `t` (`a`, `b`, `c`) values (1, 'x', null)",
        ),
        (
            {"auto_update": True},
            "replace into `t` (`a`, `b`, `c`) values (1, 'x', null)",
        ),
        (
            {"update_columns": "a"},
            "insert into `t` (`a`, `b`, `c`) values (1, 'x', null) "
            "on duplicate key update a=values(a)",
        ),
        (
            {"update_columns": ("a", "b"), "auto_update": True, "insert_ignore": True},
            "insert ignore into `t` (`a`, `b`, `c`) values (1, 'x', null) "
            "on duplicate key update a=values(a), b=values(b)",
        ),
    ],
)
def test_make_insert_sql(kwargs, expected):
    data = {"a": 1, "b": "x", "c": None}

    assert tools.make_insert_sql("t", data, **kwargs) == expected


def test_make_insert_sql_single_column():
    assert tools.make_insert_sql("t", {"a": 1}) == "insert into `t` (`a`) values (1)"


def test_make_update_sql():
    sql = tools.make_update_sql("t", {"a": 1, "b": " x ", "c": None}, "id=1")

    assert sql == "update `t` set `a`=1, `b`='x', `c`=null where id=1"


def test_make_batch_sql_empty_raises():
    with pytest.raises(ValueError, match="datas 不能为空"):
        tools.make_batch_sql("t", [])


@pytest.mark.parametrize(
    ("kwargs", "expected_sql"),
    [
        ({}, "insert ignore into `t` (`a`) values (%s)"),
        ({"auto_update": True}, "replace into `t` (`a`) values (%s)"),
        (
            {"update_columns": "a"},
            "insert into `t` (`a`) values (%s) on duplicate key update `a`=values(`a`)",
        ),
        (
            {"update_columns": ["a"], "update_columns_value": ["'v'"]},
            "insert into `t` (`a`) values (%s) on duplicate key update `a`='v'",
        ),
    ],
)
def test_make_batch_sql(kwargs, expected_sql):
    sql, values = tools.make_batch_sql("t", [{"a": 1}, {"a": " x "}], **kwargs)

    assert sql == expected_sql
    assert values == [[1], ["x"]]


def test_make_batch_sql_fills_missing_keys_with_none():
    sql, values = tools.make_batch_sql("t", [{"a": 1}, {"b": 2}])

    keys = sql.split("(")[1].split(")")[0].replace("`", "").split(", ")
    assert sorted(keys) == ["a", "b"]
    rows = [dict(zip(keys, row)) for row in values]
    assert rows == [{"a": 1, "b": None}, {"a": None, "b": 2}]


# ---------------------------------------------------------------- 其它


def test_flatten_and_iflatten():
    data = [[[1, 2, 3], (42, None)], [4, 5], [6], 7, (8, 9, 10)]

    assert tools.flatten(data) == [1, 2, 3, 42, None, 4, 5, 6, 7, 8, 9, 10]
    assert tools.flatten(["foo", ["baz", 42], "bar"]) == ["foo", "baz", 42, "bar"]
    assert list(tools.iflatten([1, [2]])) == [1, 2]


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("foo", False),
        (5, False),
        (b"foo", False),
        ([b"foo"], True),
        ((b"foo",), True),
        ({}, True),
        (set(), True),
        ((x for x in range(3)), True),
        (range(5), True),
    ],
)
def test_is_listlike(value, expected):
    assert tools._is_listlike(value) is expected


def test_re_def_supper_class():
    class Base:
        def hello(self):
            return "base"

    class Other:
        pass

    class Child(Other):
        pass

    tools.re_def_supper_class(Child, Base)

    assert Child.__bases__ == (Base,)
    assert Child().hello() == "base"


def test_reach_freq_limit_zero_never_limits():
    assert tools.reach_freq_limit(0, "a") is False


def test_reach_freq_limit_falls_back_to_memory(monkeypatch):
    class BrokenRedis:
        def strget(self, key):
            raise redis.exceptions.ConnectionError("down")

    monkeypatch.setattr(tools, "get_redisdb", BrokenRedis)
    monkeypatch.setattr(tools, "freq_limit_record", {})

    assert tools.reach_freq_limit(60, "a", "b") is False
    assert tools.reach_freq_limit(60, "a", "b") is True
    assert tools.reach_freq_limit(60, "a", "c") is False


def test_make_item():
    class Item:
        pass

    item = tools.make_item(Item, {"a": 1, "b": 2})

    assert isinstance(item, Item)
    assert (item.a, item.b) == (1, 2)


@pytest.mark.parametrize(
    ("n", "expected"),
    [(None, 0), (False, 0), (12, 12), ("72", 72), ("", 0), ("1", 1), (1.9, 1)],
)
def test_ensure_int(n, expected):
    assert tools.ensure_int(n) == expected


@pytest.mark.parametrize(
    ("n", "expected"),
    [(None, 0.0), (False, 0.0), (12, 12.0), ("72", 72.0), ("1.5", 1.5)],
)
def test_ensure_float(n, expected):
    result = tools.ensure_float(n)

    assert result == expected
    assert isinstance(result, float)


def test_ensure_int_invalid():
    with pytest.raises(ValueError, match="invalid literal"):
        tools.ensure_int("abc")


def test_import_cls():
    assert (
        tools.import_cls("collections.OrderedDict")
        is __import__("collections").OrderedDict
    )
