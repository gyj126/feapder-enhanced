from feapder.utils.perfect_dict import PerfectDict, ensure_value


def test_access_by_key_attribute_and_index():
    data = PerfectDict({"id": 1, "url": "xxx"})

    assert data == {"id": 1, "url": "xxx"}
    assert data.id == 1
    assert data.get("id") == 1
    assert data["id"] == 1
    assert data[0] == 1
    assert data[1] == "xxx"


def test_keyword_construction_and_unpacking():
    data = PerfectDict(id=1, url="xxx")

    id_, url = data

    assert (id_, url) == (1, "xxx")


def test_nested_values_are_wrapped():
    data = PerfectDict({"a": 1, "b": {"b1": 2}, "c": [{"c1": [{"d": 1}]}]})

    assert data.b.b1 == 2
    assert data[1].b1 == 2
    assert data.get("b").b1 == 2
    assert data.c[0].c1 == [{"d": 1}]
    assert data.c[0].c1[0].d == 1


def test_get_returns_default_for_missing_key():
    assert PerfectDict({"a": 1}).get("b", "default") == "default"


def test_explicit_values_override_iteration_order():
    data = PerfectDict({"a": 1, "b": 2}, _values=[2, 1])

    assert list(data) == [2, 1]
    assert data[0] == 2


def test_ensure_value_keeps_sequence_type():
    assert ensure_value(({"a": 1},))[0].a == 1
    assert isinstance(ensure_value(({"a": 1},)), tuple)
    assert isinstance(ensure_value([{"a": 1}]), list)
    assert ensure_value("x") == "x"
