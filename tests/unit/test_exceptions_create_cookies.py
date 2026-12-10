import pytest

from feapder.commands.create import create_cookies
from feapder.commands.create.create_cookies import CreateCookies


@pytest.fixture
def parse_str(monkeypatch):
    calls = []

    def fake(text):
        calls.append(text)
        return {"from": "str"}

    monkeypatch.setattr(create_cookies, "get_cookies_from_str", fake)
    return calls


def run(monkeypatch, text):
    monkeypatch.setattr(CreateCookies, "get_data", lambda self: text)
    printed = []
    monkeypatch.setattr(create_cookies, "print_pretty", printed.append)
    CreateCookies().create()
    return printed[0]


def test_json_list_is_converted(monkeypatch, parse_str):
    text = '[{"name": "a", "value": "1"}]'

    assert run(monkeypatch, text) == {"a": "1"}
    assert parse_str == []


@pytest.mark.parametrize("text", ["a=1; b=2", "123", '{"a": "1"}', "[1, 2]"])
def test_non_cookie_list_falls_back_to_original_string(monkeypatch, parse_str, text):
    assert run(monkeypatch, text) == {"from": "str"}
    assert parse_str == [text]
