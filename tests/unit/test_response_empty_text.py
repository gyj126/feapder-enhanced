import requests

from feapder.network.response import Response


def make_response(content, encoding=None):
    raw = requests.Response()
    raw._content = content
    raw.encoding = encoding
    raw.url = "https://example.com"
    return Response(raw)


def test_empty_body_text_is_str():
    response = make_response(b"")

    assert response.text == ""


def test_non_empty_body_text_is_decoded():
    response = make_response("<p>你好</p>".encode())

    assert "你好" in response.text


def test_empty_body_with_fallback_encoding_text_is_str():
    response = make_response(b"")
    response.encoding = "ISO-8859-1"

    assert response.text == ""
