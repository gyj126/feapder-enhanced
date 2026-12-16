"""检查批次内的线性去重与默认管道路由。"""

from __future__ import annotations

from unittest.mock import Mock

import pytest

from feapder import Item, setting
from feapder.buffer.item_buffer import ItemBuffer


def test_dedup_preserves_order_and_clears_inputs(monkeypatch):
    class NoShift(list):
        def pop(self, index=-1):
            assert index != 0
            return super().pop(index)

    items = NoShift(Item(id=i) for i in range(5))
    keys = NoShift(["a", "b", None, "d", "e"])
    dedup = Mock()
    dedup.get.return_value = NoShift([0, 1, 0, 1, 0])
    monkeypatch.setattr(ItemBuffer, "dedup", dedup)
    rows, fingerprints = ItemBuffer("demo")._ItemBuffer__dedup_items(items, keys)
    assert [x.id for x in rows] == [0, 2, 4]
    assert fingerprints == ["a", None, "e"]
    assert not items
    assert not keys


def test_short_dedup_response_never_confirms_missing_row(monkeypatch):
    dedup = Mock()
    dedup.get.return_value = [0]
    monkeypatch.setattr(ItemBuffer, "dedup", dedup)
    with pytest.raises(ValueError, match="去重"):
        ItemBuffer("demo")._ItemBuffer__dedup_items(
            [Item(id=0), Item(id=1)], ["x", "y"]
        )


def test_implicit_routes_cached_per_batch_only(monkeypatch):
    class CountingPipelines(list):
        visits = 0

        def __iter__(self):
            self.visits += 1
            return super().__iter__()

    monkeypatch.setattr(setting, "ITEM_UPLOAD_BATCH_MAX_SIZE", 4)
    items = ItemBuffer("demo")
    first, second, other = Mock(), Mock(), Mock()
    defaults = CountingPipelines([first])
    items._pipelines = defaults
    for i in range(8):
        item = Item(id=i)
        if i in (2, 6):
            item.pipelines = [other]
        items.put_item(item)
    items._flush_batch()
    defaults[0] = second
    items.flush()
    assert defaults.visits == 4
    for pipeline, expected in ((first, [0, 1, 3]), (second, [4, 5, 7])):
        assert [row["id"] for row in pipeline.save_items.call_args.args[1]] == expected
    assert [c.args[1][0]["id"] for c in other.save_items.call_args_list] == [2, 6]
