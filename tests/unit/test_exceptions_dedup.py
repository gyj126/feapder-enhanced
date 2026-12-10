import pytest

from feapder.dedup import Dedup


def test_expire_filter_without_expire_time_chains_key_error():
    with pytest.raises(ValueError, match="expire_time") as exc_info:
        Dedup(Dedup.ExpireFilter)

    assert isinstance(exc_info.value.__cause__, KeyError)
