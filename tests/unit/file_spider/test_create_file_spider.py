import importlib.util

import feapder
from feapder.commands.create import CreateSpider


def test_create_file_spider_from_template(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)

    CreateSpider().create("my_file_spider", "FileSpider")

    path = tmp_path / "my_file_spider.py"
    spec = importlib.util.spec_from_file_location("my_file_spider", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    assert issubclass(module.MyFileSpider, feapder.FileSpider)
