import json
import socket
import subprocess
import sys
from unittest.mock import Mock

import pytest

from feapder.utils import tools

IMPORT_TOOLS_WITH_EXECJS = """
import sys, types
{setup}
import feapder.utils.tools as tools
print(hasattr(tools, "execjs"))
"""


def import_tools(setup):
    return subprocess.run(
        [sys.executable, "-c", IMPORT_TOOLS_WITH_EXECJS.format(setup=setup)],
        capture_output=True,
        text=True,
        check=False,
    )


def test_missing_execjs_is_ignored():
    result = import_tools("sys.modules['execjs'] = None")

    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == "False"


def test_broken_execjs_import_is_not_swallowed():
    setup = (
        "class Finder:\n"
        "    def find_spec(self, name, path=None, target=None):\n"
        "        if name == 'execjs':\n"
        "            raise RuntimeError('broken execjs')\n"
        "sys.meta_path.insert(0, Finder())\n"
        "sys.modules.pop('execjs', None)"
    )

    result = import_tools(setup)

    assert result.returncode != 0
    assert "RuntimeError: broken execjs" in result.stderr


class FakeSocket:
    def __init__(self, error=None):
        self.error = error
        self.closed = False

    def connect(self, address):
        if self.error:
            raise self.error

    def getsockname(self):
        return ("192.0.2.1", 12345)

    def close(self):
        self.closed = True


@pytest.fixture
def fake_socket(monkeypatch):
    def install(error=None):
        sock = FakeSocket(error)
        monkeypatch.setattr(tools.socket, "socket", Mock(return_value=sock))
        return sock

    return install


def test_get_localhost_ip(fake_socket):
    sock = fake_socket()

    assert tools.get_localhost_ip() == "192.0.2.1"
    assert sock.closed is True


@pytest.mark.parametrize(
    "error", [OSError("network unreachable"), socket.gaierror("no dns")]
)
def test_get_localhost_ip_returns_empty_on_socket_error(fake_socket, error):
    sock = fake_socket(error)

    assert tools.get_localhost_ip() == ""
    assert sock.closed is True


def test_get_localhost_ip_does_not_swallow_unexpected_errors(fake_socket):
    sock = fake_socket(RuntimeError("boom"))

    with pytest.raises(RuntimeError, match="boom"):
        tools.get_localhost_ip()
    assert sock.closed is True


def test_jsonp2json():
    assert tools.jsonp2json('cb({"a": 1})') == {"a": 1}


def test_jsonp2json_without_object_raises_value_error():
    with pytest.raises(ValueError, match="Invalid Input"):
        tools.jsonp2json("cb()")


def test_jsonp2json_invalid_json_chains_decode_error():
    with pytest.raises(ValueError, match="Invalid Input") as exc_info:
        tools.jsonp2json("cb({not json})")

    assert isinstance(exc_info.value.__cause__, json.JSONDecodeError)


def test_jsonp2json_non_str_is_not_converted():
    with pytest.raises(TypeError):
        tools.jsonp2json(None)


def test_quick_to_json_keeps_text_that_cannot_be_evaluated():
    text = "Accept: text/html\nUser-Agent: Mozilla/5.0 (X11)\nContent-Length: 12"

    assert tools.quick_to_json(text) == {
        "Accept": "text/html",
        "User-Agent": "Mozilla/5.0 (X11)",
        "Content-Length": 12,
    }


def test_quick_to_json_does_not_swallow_unexpected_errors(monkeypatch):
    monkeypatch.setattr(
        tools, "eval", Mock(side_effect=RuntimeError("boom")), raising=False
    )

    with pytest.raises(RuntimeError, match="boom"):
        tools.quick_to_json("a: 1")
