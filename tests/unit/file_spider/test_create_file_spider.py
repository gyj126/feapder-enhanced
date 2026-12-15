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

    from unittest.mock import Mock

    import pytest

    spider = module.MyFileSpider.__new__(module.MyFileSpider)
    target = tmp_path / "report"
    target.write_bytes(b"original")
    response = Mock()
    response.iter_content.side_effect = OSError("network")
    with pytest.raises(OSError, match="network"):
        spider.process_file(feapder.Request(file_path=str(target)), response)
    assert target.read_bytes() == b"original"
