from unittest.mock import Mock

import pytest

from feapder.pipelines import BasePipeline
from feapder.pipelines.console_pipeline import ConsolePipeline


@pytest.mark.parametrize("method", ["save_items", "update_items"])
def test_console_pipeline_logs_count(monkeypatch, method):
    log = Mock()
    monkeypatch.setattr("feapder.pipelines.console_pipeline.log", log)

    assert getattr(ConsolePipeline(), method)("goods", [{"a": 1}, {"a": 2}]) is True

    log.info.assert_called_once_with("【调试输出】共导出 %s 条数据 到 %s", 2, "goods")


def test_base_pipeline_requires_save_items():
    with pytest.raises(TypeError, match="save_items"):
        BasePipeline()


def test_base_pipeline_defaults():
    class Pipeline(BasePipeline):
        def save_items(self, table, items):
            return super().save_items(table, items)

    pipeline = Pipeline()

    assert pipeline.save_items("t", [{}]) is True
    assert pipeline.update_items("t", [{}]) is True
    assert pipeline.close() is None
