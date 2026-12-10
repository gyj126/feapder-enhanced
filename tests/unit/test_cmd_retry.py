import sys
from unittest.mock import Mock

import pytest

from feapder.commands import retry


@pytest.fixture
def handlers(monkeypatch):
    requests_handler = Mock()
    items_handler = Mock()
    monkeypatch.setattr(retry, "HandleFailedRequests", requests_handler)
    monkeypatch.setattr(retry, "HandleFailedItems", items_handler)
    return requests_handler, items_handler


def run(monkeypatch, *argv):
    monkeypatch.setattr(sys, "argv", ["feapder retry", *argv])
    retry.main()


def test_retry_requests(monkeypatch, handlers):
    requests_handler, items_handler = handlers

    run(monkeypatch, "-r", "spider:key")

    requests_handler.assert_called_once_with("spider:key")
    requests_handler.return_value.reput_failed_requests_to_requests.assert_called_once_with()
    assert not items_handler.called


def test_retry_items(monkeypatch, handlers):
    requests_handler, items_handler = handlers

    run(monkeypatch, "--item", "spider:key")

    items_handler.assert_called_once_with("spider:key")
    items_handler.return_value.reput_failed_items_to_db.assert_called_once_with()
    items_handler.return_value.close.assert_called_once_with()
    assert not requests_handler.called


def test_retry_both(monkeypatch, handlers):
    requests_handler, items_handler = handlers

    run(monkeypatch, "--request", "a", "-i", "b")

    requests_handler.assert_called_once_with("a")
    items_handler.assert_called_once_with("b")


def test_retry_without_args_does_nothing(monkeypatch, handlers):
    run(monkeypatch)

    assert not any(handler.called for handler in handlers)


def test_parse_args(monkeypatch):
    monkeypatch.setattr(sys, "argv", ["feapder retry", "-r", "x"])

    args = retry.parse_args()

    assert args.request == "x"
    assert args.item is None
