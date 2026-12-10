import json
from unittest.mock import Mock

import pytest

import feapder.setting as setting
from feapder.utils import tools


@pytest.fixture
def post(monkeypatch):
    monkeypatch.setattr(setting, "FEISHU_WARNING_URL", "https://example.com/hook")
    monkeypatch.setattr(setting, "FEISHU_WARNING_USER", None)
    monkeypatch.setattr(setting, "FEISHU_WARNING_ALL", False)
    monkeypatch.setattr(tools, "reach_freq_limit", Mock(return_value=False))
    post = Mock(return_value=Mock(json=Mock(return_value={"code": 0})))
    monkeypatch.setattr(tools.requests, "post", post)
    return post


def sent_card(post):
    return json.loads(post.call_args.kwargs["data"])["card"]


def card_texts(card):
    return [e["text"]["content"] for e in card["elements"] if e["tag"] == "div"]


@pytest.mark.parametrize(
    ("level", "color"),
    [
        ("info", "green"),
        ("WARNING", "orange"),
        ("error", "red"),
        (None, "green"),
        ("debug", "green"),
    ],
)
def test_card_color_follows_level(post, level, color):
    assert tools.feishu_warning("msg", message_prefix="title", level=level) is True

    card = sent_card(post)
    assert card["header"]["template"] == color
    assert card["header"]["title"]["content"] == "title"
    assert card_texts(card)[0] == "msg"


@pytest.mark.parametrize(
    ("user", "at"),
    [
        ({"open_id": "ou_1", "name": "a"}, "<at id=ou_1></at>"),
        (
            [{"user_id": "u_1"}, {"open_id": "ou_2", "user_id": "u_2"}],
            "<at id=u_1></at> <at id=ou_2></at>",
        ),
    ],
)
def test_at_users_by_open_id_or_user_id(post, user, at):
    tools.feishu_warning("msg", user=user)

    assert card_texts(sent_card(post))[-1] == at


def test_at_all(post, monkeypatch):
    monkeypatch.setattr(setting, "FEISHU_WARNING_ALL", True)

    tools.feishu_warning("msg", user={"open_id": "ou_1"})

    assert card_texts(sent_card(post))[-1] == "<at id=all></at>"


def test_no_at_element_without_users(post):
    tools.feishu_warning("msg")

    assert not any("<at" in text for text in card_texts(sent_card(post)))


def test_failed_response_returns_false(post, monkeypatch):
    post.return_value.json.return_value = {"code": 19001, "msg": "param invalid"}
    log = Mock()
    monkeypatch.setattr(tools, "log", log)

    assert tools.feishu_warning("msg") is False
    msg, *args = log.error.call_args.args
    assert "param invalid" in msg % tuple(args)


def test_send_msg_passes_level_to_feishu(monkeypatch):
    for name in (
        "DINGDING_WARNING_URL",
        "WECHAT_WARNING_URL",
        "QMSG_WARNING_URL",
        "EMAIL_RECEIVER",
    ):
        monkeypatch.setattr(setting, name, "")
    monkeypatch.setattr(setting, "FEISHU_WARNING_URL", "https://example.com/hook")
    monkeypatch.setattr(setting, "WARNING_LEVEL", "INFO")
    feishu_warning = Mock()
    monkeypatch.setattr(tools, "feishu_warning", feishu_warning)

    tools.send_msg("msg", level="warning")

    assert feishu_warning.call_args.kwargs["level"] == "WARNING"
