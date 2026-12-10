from unittest.mock import Mock

import pytest

from feapder.utils.custom_argparse import ArgumentParser


def test_start_calls_function_with_single_value_unwrapped():
    func = Mock()
    parser = ArgumentParser()
    parser.add_argument("--number", type=int, nargs=1, function=func)

    parser.start(["--number", "2"])

    func.assert_called_once_with(2)


def test_start_calls_flag_function_without_arguments():
    func = Mock()
    parser = ArgumentParser()
    parser.add_argument("--flag", action="store_true", function=func)

    parser.start(["--flag"])

    func.assert_called_once_with()


def test_start_skips_unset_arguments_and_arguments_without_function():
    func = Mock()
    parser = ArgumentParser()
    parser.add_argument("--flag", action="store_true", function=func)
    parser.add_argument("--plain", type=int)

    parser.start(["--plain", "1"])

    func.assert_not_called()


def test_run_dispatches_by_destination_name():
    with_value, without_value = Mock(), Mock()
    parser = ArgumentParser()
    parser.add_argument("--a", function=with_value)
    parser.add_argument("--b", function=without_value)

    parser.run("a", "x")
    parser.run("b")

    with_value.assert_called_once_with("x")
    without_value.assert_called_once_with()


def test_run_unknown_name_raises():
    with pytest.raises(Exception, match="无此方法: missing"):
        ArgumentParser().run("missing")
