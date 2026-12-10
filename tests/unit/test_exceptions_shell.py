import argparse

import pytest

from feapder.commands.shell import parse_curl


def test_invalid_arguments_raise_value_error_with_cause():
    with pytest.raises(ValueError, match="Could not parse arguments") as exc_info:
        parse_curl("curl https://example.com -X")

    assert isinstance(exc_info.value.__cause__, SystemExit)


def test_keyboard_interrupt_is_not_converted(monkeypatch):
    def interrupt(*args, **kwargs):
        raise KeyboardInterrupt

    monkeypatch.setattr(argparse.ArgumentParser, "parse_known_args", interrupt)

    with pytest.raises(KeyboardInterrupt):
        parse_curl("curl https://example.com")
