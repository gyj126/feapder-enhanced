import pytest

from feapder.network.request import Request


class BadUrl:
    def __str__(self):
        raise RuntimeError("boom")


def test_repr_without_url_falls_back_to_dict():
    request = Request("https://example.com")
    del request.__dict__["url"]

    assert repr(request).startswith("<Request {")


def test_repr_does_not_swallow_unexpected_errors():
    request = Request("https://example.com")
    request.__dict__["url"] = BadUrl()

    with pytest.raises(RuntimeError, match="boom"):
        repr(request)
