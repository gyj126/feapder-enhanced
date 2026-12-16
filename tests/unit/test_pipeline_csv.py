import csv
import threading

import pytest

import feapder.setting as setting
from feapder.pipelines.csv_pipeline import CsvPipeline


@pytest.fixture(autouse=True)
def reset_file_locks(monkeypatch):
    monkeypatch.setattr(CsvPipeline, "_file_locks", {})


@pytest.fixture
def pipeline(tmp_path):
    return CsvPipeline(csv_dir=str(tmp_path))


def read_rows(path):
    with open(path, encoding="utf-8", newline="") as f:
        return list(csv.reader(f))


def test_save_items_writes_header_and_rows(pipeline, tmp_path):
    items = [{"id": 1, "title": "a"}, {"id": 2, "title": "b"}]

    assert pipeline.save_items("goods", items) is True

    assert read_rows(tmp_path / "goods.csv") == [
        ["id", "title"],
        ["1", "a"],
        ["2", "b"],
    ]


def test_save_empty_items_is_noop(pipeline, tmp_path):
    assert pipeline.save_items("goods", []) is True
    assert not (tmp_path / "goods.csv").exists()


def test_header_written_once_and_field_order_preserved(pipeline, tmp_path):
    pipeline.save_items("goods", [{"id": 1, "title": "a"}])
    pipeline.save_items("goods", [{"title": "b", "id": 2}])

    assert read_rows(tmp_path / "goods.csv") == [
        ["id", "title"],
        ["1", "a"],
        ["2", "b"],
    ]


def test_special_characters_roundtrip(pipeline, tmp_path):
    item = {"text": 'a,b "quoted"\nnew line', "unicode": "中文 émoji 🎉"}

    assert pipeline.save_items("special", [item])

    with open(tmp_path / "special.csv", encoding="utf-8", newline="") as f:
        assert list(csv.DictReader(f)) == [item]


def test_numeric_and_none_values(pipeline, tmp_path):
    pipeline.save_items("nums", [{"i": 1, "f": 2.5, "n": None, "b": True}])

    assert read_rows(tmp_path / "nums.csv")[1] == ["1", "2.5", "", "True"]


def test_multiple_tables_use_separate_files(pipeline, tmp_path):
    pipeline.save_items("a", [{"x": 1}])
    pipeline.save_items("b", [{"y": 2}])

    assert read_rows(tmp_path / "a.csv") == [["x"], ["1"]]
    assert read_rows(tmp_path / "b.csv") == [["y"], ["2"]]


def test_append_across_instances(tmp_path):
    CsvPipeline(csv_dir=str(tmp_path)).save_items("goods", [{"id": 1}])
    CsvPipeline(csv_dir=str(tmp_path)).save_items("goods", [{"id": 2}])

    assert read_rows(tmp_path / "goods.csv") == [["id"], ["1"], ["2"]]


def test_resume_uses_existing_header_per_file(pipeline, tmp_path):
    other = CsvPipeline(str(tmp_path / "other"))
    assert other.save_items("goods", [{"title": "a", "id": 1}])
    path = tmp_path / "goods.csv"
    path.write_text("id,title\n", encoding="utf-8")

    assert pipeline.save_items("goods", [{"title": "b", "id": 2}])
    assert read_rows(path) == [["id", "title"], ["2", "b"]]


def test_resume_rejects_extra_fields_before_appending_any_rows(pipeline, tmp_path):
    path = tmp_path / "goods.csv"
    path.write_text("id,title\n", encoding="utf-8")
    assert not pipeline.save_items("goods", [{"id": 1}, {"id": 2, "extra": 3}])
    assert read_rows(path) == [["id", "title"]]


def test_unknown_field_in_later_batch_fails(pipeline):
    pipeline.save_items("goods", [{"id": 1}])

    assert pipeline.save_items("goods", [{"id": 2, "extra": 3}]) is False


def test_non_dict_items_fail(pipeline, tmp_path):
    assert pipeline.save_items("goods", [["not", "dict"]]) is False
    assert not (tmp_path / "goods.csv").exists()


def test_update_items_appends(pipeline, tmp_path):
    pipeline.save_items("goods", [{"id": 1}])

    assert pipeline.update_items("goods", [{"id": 1}], update_keys=("id",))

    assert read_rows(tmp_path / "goods.csv") == [["id"], ["1"], ["1"]]


def test_default_dir_from_setting_is_created(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(setting, "CSV_EXPORT_PATH", "out/csv")

    pipeline = CsvPipeline()

    assert pipeline.csv_dir == str(tmp_path.resolve() / "out" / "csv")
    assert (tmp_path / "out" / "csv").is_dir()


def test_concurrent_writes_keep_rows_intact(pipeline, tmp_path):
    def worker(n):
        for i in range(20):
            pipeline.save_items("goods", [{"worker": n, "seq": i, "pad": "x" * 50}])

    threads = [threading.Thread(target=worker, args=(n,)) for n in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    rows = read_rows(tmp_path / "goods.csv")
    assert rows[0] == ["worker", "seq", "pad"]
    assert sorted((r[0], r[1]) for r in rows[1:]) == sorted(
        (str(n), str(i)) for n in range(8) for i in range(20)
    )
    assert all(r[2] == "x" * 50 for r in rows[1:])


def test_close_is_noop(pipeline):
    assert pipeline.close() is None
