import sys
from unittest.mock import Mock

import pytest

from feapder.commands import shell


def test_parse_curl_headers_cookies_and_flags():
    result = shell.parse_curl(
        "curl 'https://example.com/a' -H 'Cookie: a=1; b=2' -H 'Accept: */*' "
        "-A 'UA' -e 'https://example.com/' -r '0-10' -X PUT --data-raw '$x=1' -k "
        "--compressed"
    )

    assert result == {
        "url": "https://example.com/a",
        "method": "put",
        "cookies": {"a": "1", "b": "2"},
        "headers": {
            "Accept": "*/*",
            "User-Agent": "UA",
            "Referer": "https://example.com/",
            "Range": "0-10",
        },
        "params": {},
        "data": "x=1",
        "insecure": True,
        "username": None,
        "password": None,
        "auth": None,
    }


def test_parse_curl_head():
    assert shell.parse_curl("curl -I https://example.com/")["method"] == "head"


@pytest.mark.parametrize(
    ("flags", "auth"),
    [("", "basic"), ("--digest", "digest"), ("--ntlm", "ntlm")],
)
def test_parse_curl_user_with_password(flags, auth):
    result = shell.parse_curl(f"curl https://example.com/ -u xxx:secret {flags}")

    assert (result["username"], result["password"], result["auth"]) == (
        "xxx",
        "secret",
        auth,
    )


def test_parse_curl_user_prompts_password(monkeypatch):
    prompts = []
    monkeypatch.setattr("builtins.input", lambda prompt: prompts.append(prompt) or "pw")

    result = shell.parse_curl("curl https://example.com/ -u xxx")

    assert prompts == ["请输入用户xxx的密码"]
    assert result["password"] == "pw"


def test_request_prints_response_and_embeds(monkeypatch, capsys):
    request_cls = Mock()
    request_cls.return_value.get_response.return_value = "<Response [200]>"
    embed = Mock()
    monkeypatch.setattr(shell, "Request", request_cls)
    monkeypatch.setattr(shell.IPython, "embed", embed)

    shell.request(url="https://example.com/")

    request_cls.assert_called_once_with(url="https://example.com/", proxies=None)
    embed.assert_called_once_with(header="now you can use response")
    assert capsys.readouterr().out == "<Response [200]>\n"


def test_fetch_curl(monkeypatch):
    request = Mock()
    monkeypatch.setattr(shell, "request", request)
    monkeypatch.setattr("builtins.input", lambda prompt: "")
    monkeypatch.setattr(
        shell.pyperclip, "paste", lambda: "curl https://example.com/?a=1"
    )

    shell.fetch_curl()

    kwargs = request.call_args.kwargs
    assert kwargs["url"] == "https://example.com/"
    assert kwargs["params"] == {"a": "1"}


def test_fetch_curl_empty_clipboard(monkeypatch):
    request = Mock()
    monkeypatch.setattr(shell, "request", request)
    monkeypatch.setattr("builtins.input", lambda prompt: "")
    monkeypatch.setattr(shell.pyperclip, "paste", lambda: "")

    shell.fetch_curl()

    assert not request.called


@pytest.mark.parametrize(
    ("argv", "target"),
    [(("-u", "https://example.com/"), "fetch_url"), (("-c",), "fetch_curl")],
)
def test_main_dispatch(monkeypatch, argv, target):
    mocks = {name: Mock() for name in ("fetch_url", "fetch_curl")}
    for name, mock in mocks.items():
        monkeypatch.setattr(shell, name, mock)
    monkeypatch.setattr(sys, "argv", ["feapder shell", *argv])

    shell.main()

    assert mocks[target].called
    assert [name for name, mock in mocks.items() if mock.called] == [target]


def test_main_without_args_prints_help(monkeypatch, capsys):
    monkeypatch.setattr(sys, "argv", ["feapder shell"])

    shell.main()

    assert "usage: feapder shell [options] [args]" in capsys.readouterr().out


def test_fetch_url(monkeypatch):
    request = Mock()
    monkeypatch.setattr(shell, "request", request)

    shell.fetch_url("https://example.com/")

    request.assert_called_once_with(url="https://example.com/")


def test_usage_exits(capsys):
    with pytest.raises(SystemExit):
        shell.usage()

    assert "-c, --curl    抓取curl格式的请求" in capsys.readouterr().out
