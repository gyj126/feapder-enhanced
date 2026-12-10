from importlib.metadata import version
from unittest.mock import Mock

import pytest

from feapder.commands import cmdline


def test_version_comes_from_installed_distribution():
    assert version("feapder-enhanced") == cmdline.VERSION


@pytest.mark.parametrize(
    "current, latest, has_tip",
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
    assert ("pip install --upgrade feapder-enhanced" in output) is has_tip
