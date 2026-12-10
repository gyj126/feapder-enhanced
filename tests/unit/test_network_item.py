import pytest

from feapder.network.item import Item, UpdateItem
from feapder.utils import tools


class SpiderDataItem(Item):
    pass


class UniqueItem(Item):
    __unique_key__ = ("id",)
    __pipelines__ = ("mysql",)


class KeyedUpdateItem(UpdateItem):
    __update_key__ = ("title",)


class PrivateItem(Item):
    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self.__secret = "s"


def test_attribute_and_mapping_access():
    item = Item(title="t")
    item.url = "u"
    item["price"] = 1

    assert item.title == "t"
    assert item["url"] == "u"
    assert item.price == 1
    with pytest.raises(KeyError, match="missing"):
        item["missing"]


def test_update_and_update_strict():
    item = Item(a=1, b=2)
    item.update({"a": 10}, c=3)

    assert item.to_dict == {"a": 10, "b": 2, "c": 3}

    item.update_strict({"a": 100, "d": 4})

    assert item.to_dict == {"a": 100, "b": 2, "c": 3}


def test_to_dict_excludes_meta_and_strips_private_prefix():
    item = PrivateItem(a=1)
    item.table_name = "custom"
    item.unique_key = "a"
    item.pipelines = "console"

    assert item.to_dict == {"a": 1, "__secret": "s"}


def test_repr():
    assert (
        repr(SpiderDataItem(a=1)) == f"<SpiderDataItem: {tools.dumps_json({'a': 1})}>"
    )


def test_names_derived_from_class():
    item = SpiderDataItem()

    assert item.item_name == "SpiderDataItem"
    assert item.name_underline == "spider_data_item"
    assert item.table_name == "spider_data"


def test_item_name_setter():
    item = Item()
    item.item_name = "Foo"

    assert item.item_name == "Foo"
    assert item.table_name == "foo"


def test_table_name_setter():
    item = Item()
    item.table_name = "spider_data"

    assert item.table_name == "spider_data"
    assert item.item_name == "SpiderDataItem"


def test_name_underline_setter():
    item = Item()
    item.name_underline = "abc_item"

    assert item.name_underline == "abc_item"
    assert item.table_name == "abc"


@pytest.mark.parametrize(
    ("keys", "expected"), [("id", ("id",)), (["a", "b"], ["a", "b"]), (("a",), ("a",))]
)
def test_unique_key_setter(keys, expected):
    item = Item()
    item.unique_key = keys

    assert item.unique_key == expected


@pytest.mark.parametrize(
    ("pipelines", "expected"), [("mysql", ("mysql",)), (["a", "b"], ["a", "b"])]
)
def test_pipelines_setter(pipelines, expected):
    item = Item()
    item.pipelines = pipelines

    assert item.pipelines == expected


def test_class_level_unique_key_and_pipelines():
    item = UniqueItem(id=1)

    assert item.unique_key == ("id",)
    assert item.pipelines == ("mysql",)
    assert Item().unique_key == ()
    assert Item().pipelines is None
    assert SpiderDataItem().unique_key is None


def test_fingerprint_uses_all_truthy_fields_without_unique_key():
    first = Item(a=1, b=2, c=None)
    second = Item(b=2, a=1)

    assert first.fingerprint == second.fingerprint
    assert first.fingerprint == tools.get_md5("a1", "b2")


def test_fingerprint_uses_unique_key():
    first = UniqueItem(id=1, title="x")
    second = UniqueItem(id=1, title="y")

    assert first.fingerprint == second.fingerprint
    assert first.fingerprint == tools.get_md5("id1")


def test_fingerprint_none_when_empty():
    assert Item().fingerprint is None
    assert Item(a=None, b="").fingerprint is None


def test_to_update_item():
    item = SpiderDataItem(a=1)

    update_item = item.to_UpdateItem()

    assert isinstance(update_item, UpdateItem)
    assert update_item.to_dict == {"a": 1}
    assert update_item.item_name == "SpiderDataItem"
    assert update_item.table_name == "spider_data"


@pytest.mark.parametrize(
    ("keys", "expected"), [("title", ("title",)), (["a", "b"], ["a", "b"])]
)
def test_update_key_setter(keys, expected):
    item = UpdateItem()
    item.update_key = keys

    assert item.update_key == expected


def test_class_level_update_key():
    assert KeyedUpdateItem().update_key == ("title",)
    assert UpdateItem().update_key == ()


def test_to_sql(monkeypatch):
    calls = []
    monkeypatch.setattr(
        tools, "make_insert_sql", lambda *args: calls.append(args) or "sql"
    )
    item = SpiderDataItem(a=1)

    assert item.to_sql(auto_update=True, update_columns=("a",)) == "sql"
    assert calls == [("spider_data", {"a": 1}, True, ("a",))]


def test_pre_to_db_is_noop():
    assert Item(a=1).pre_to_db() is None
