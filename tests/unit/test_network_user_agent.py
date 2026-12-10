import pytest

from feapder.network import user_agent


@pytest.mark.parametrize("ua_type", list(user_agent.USER_AGENTS))
def test_get_returns_requested_family(ua_type):
    ua = user_agent.get(ua_type)

    assert isinstance(ua, str)
    assert ua in user_agent.USER_AGENTS[ua_type]


@pytest.mark.parametrize("ua_type", [None, ""])
def test_get_without_type_returns_any(ua_type):
    ua = user_agent.get(ua_type)

    assert any(ua in uas for uas in user_agent.USER_AGENTS.values())


def test_get_unknown_type_raises():
    with pytest.raises(ValueError, match="ua_type error"):
        user_agent.get("unknown")
