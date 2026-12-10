from feapder.commands.shell import parse_curl


def test_parse_curl_post_data():
    result = parse_curl("curl 'https://example.com/api' -H 'X-A: 1' -d 'a=1&b=2'")

    assert result["url"] == "https://example.com/api"
    assert result["method"] == "post"
    assert result["data"] == "a=1&b=2"
    assert result["headers"] == {"X-A": "1"}


def test_parse_curl_query_params():
    result = parse_curl("curl 'https://example.com/s?wd=%E4%BD%A0%E5%A5%BD'")

    assert result["url"] == "https://example.com/s"
    assert result["params"] == {"wd": "你好"}
    assert result["method"] == "get"


def test_parse_curl_get_flag_moves_data_into_params():
    result = parse_curl("curl 'https://example.com/s?x=0' -G -d 'a=1&b=%E4%BD%A0'")

    assert result["method"] == "get"
    assert result["params"] == {"x": "0", "a": "1", "b": "你"}
