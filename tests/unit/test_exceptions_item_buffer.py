from unittest.mock import Mock

import pytest

import feapder.setting as setting
from feapder.buffer.item_buffer import ItemBuffer
from feapder.pipelines import BasePipeline


class ClosablePipeline(BasePipeline):
    def __init__(self, error=None):
        self.error = error
        self.closed = False

    def save_items(self, table, items):
        return True

    def close(self):
        self.closed = True
        if self.error:
            raise self.error


@pytest.fixture
def buffer(monkeypatch):
    monkeypatch.setattr(
        setting,
        "ITEM_PIPELINES",
        ["feapder.pipelines.console_pipeline.ConsolePipeline"],
    )
    monkeypatch.setattr(setting, "ITEM_FILTER_ENABLE", False)
    monkeypatch.setattr(ItemBuffer, "dedup", None)
    monkeypatch.setattr(ItemBuffer, "_ItemBuffer__redis_db", Mock())
    return ItemBuffer("spider:key")


def test_close_logs_pipeline_error_and_closes_the_rest(buffer, monkeypatch):
    log = Mock()
    monkeypatch.setattr("feapder.buffer.item_buffer.log", log)
    bad = ClosablePipeline(RuntimeError("boom"))
    good = ClosablePipeline()
    buffer._pipelines = [bad, good]

    buffer.close()

    assert good.closed is True
    log.exception.assert_called_once()
    assert bad in log.exception.call_args.args


def test_close_does_not_swallow_keyboard_interrupt(buffer):
    good = ClosablePipeline()
    buffer._pipelines = [ClosablePipeline(KeyboardInterrupt()), good]

    with pytest.raises(KeyboardInterrupt):
        buffer.close()

    assert good.closed is False
