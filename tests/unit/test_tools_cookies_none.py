from http.cookiejar import Cookie

from requests.cookies import RequestsCookieJar

from feapder.utils import tools


def make_cookie(name, value):
    return Cookie(
        0,
        name,
        value,
        None,
        False,
        "example.com",
        True,
        False,
        "/",
        True,
        False,
        None,
        False,
        None,
        None,
        {},
    )


def test_cookiesjar2str_keeps_cookie_without_value():
    jar = RequestsCookieJar()
    jar.set_cookie(make_cookie("session", "abc"))
    jar.set_cookie(make_cookie("flag", None))

    # cookie jar 的遍历顺序随 Python 版本不同
    parts = tools.cookiesjar2str(jar).split("; ")
    assert parts[-1] == ""
    assert sorted(parts[:-1]) == ["flag", "session=abc"]
