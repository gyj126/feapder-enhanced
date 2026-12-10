from importlib.metadata import version
from unittest.mock import Mock

import pytest
import requests

from feapder.commands import cmdline


def test_version_comes_from_installed_distribution():
    assert version("feapder-enhanced") == cmdline.VERSION


@pytest.mark.parametrize(
    ("current", "latest", "has_tip"),
    [("1.9.3", "1.10.0", True), ("1.10.0", "1.9.3", False), ("1.9.3", "1.9.3", False)],
)
def test_check_new_version(monkeypatch, capsys, current, latest, has_tip):
    response = Mock()
    response.json.return_value = {"info": {"version": latest}}
    get = Mock(return_value=response)
    monkeypatch.setattr(cmdline.requests, "get", get)
    monkeypatch.setattr(cmdline, "VERSION", current)

    cmdline.check_new_version()

    assert get.call_args.args == ("https://pypi.org/pypi/feapder-enhanced/json",)
    output = capsys.readouterr().out
    assert ("uv lock --upgrade-package feapder-enhanced" in output) is has_tip
    assert ("uv tool upgrade feapder-enhanced" in output) is has_tip


@pytest.mark.parametrize(
    "error",
    [
        requests.ConnectionError("offline"),
        ValueError("invalid json"),
        KeyError("info"),
    ],
)
def test_check_new_version_skips_on_failure(monkeypatch, capsys, error):
    monkeypatch.setattr(cmdline.requests, "get", Mock(side_effect=error))

    cmdline.check_new_version()

    assert capsys.readouterr().out == ""


def test_check_new_version_propagates_unexpected_error(monkeypatch):
    monkeypatch.setattr(cmdline.requests, "get", Mock(side_effect=RuntimeError))

    with pytest.raises(RuntimeError):
        cmdline.check_new_version()
