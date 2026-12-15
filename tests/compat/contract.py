"""从独立安装的 feapder 提取可复查的公开 API，并运行常用业务场景。"""

from __future__ import annotations

import ast
import json
import sys
import warnings
from pathlib import Path
from unittest.mock import Mock, patch

import feapder
from feapder import AirSpider, BaseParser, Item, Request, UpdateItem, setting
from feapder.core.parser_control import ParserControl
from feapder.utils import metrics, tools


def definitions(body, prefix):
    for node in body:
        if isinstance(node, ast.ClassDef) and not node.name.startswith("_"):
            yield prefix + node.name, "class"
            yield from definitions(node.body, prefix + node.name + ".")
        if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        if node.name.startswith("_") and node.name not in ("__call__", "__init__"):
            continue
        for arg in ast.walk(node.args):
            if isinstance(arg, ast.arg):
                arg.annotation = None
        modifiers = [
            ast.unparse(d)
            for d in node.decorator_list
            if ast.unparse(d) in ("classmethod", "staticmethod", "property")
        ]
        yield (
            prefix + node.name,
            " ".join([*modifiers, "(" + ast.unparse(node.args) + ")"]),
        )


def collect():
    root = Path(feapder.__file__).parent
    api = {f"export:{key}": getattr(feapder, key).__name__ for key in feapder.__all__}
    for path in sorted(root.rglob("*.py")):
        name = path.relative_to(root).as_posix()
        if "templates/" in name or (
            path.name.startswith("_") and path.name != "__init__.py"
        ):
            continue
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", SyntaxWarning)
            module = ast.parse(path.read_text(encoding="utf-8"))
        api[name] = "module"
        api.update(definitions(module.body, name + ":"))
    return api


def scenarios():
    request = Request("http://localhost/", 0, 300, None, None, False, False)
    assert not request.filter_repeat
    assert not request.auto_request
    assert Request.from_dict(request.to_dict).to_dict == request.to_dict
    item = Item(title="demo")
    update = UpdateItem(title="demo")
    update.update_key = "title"
    assert item.to_dict == update.to_dict == {"title": "demo"}
    assert update.update_key == ("title",)

    class Demo(AirSpider):
        pass

    setting.ITEM_PIPELINES = []
    with patch.object(metrics, "init"), patch.object(tools, "send_msg") as send:
        buffer = Demo()._item_buffer
        buffer._pipelines = [Mock(save_items=Mock(return_value=False))]
        buffer.export_falied_times = setting.EXPORT_DATA_MAX_FAILED_TIMES
        buffer.put_item(item)
        buffer.flush()
        send.assert_called_once()

    class DemoParser(BaseParser):
        def download_midware(self, request):
            request.headers = {"temporary": "xxx"}
            return request

    parser = DemoParser()
    queue = Mock()
    control = ParserControl(Mock(), "demo", queue, Mock())
    control.add_parser(parser)
    request = Request("http://localhost/", parser_name=parser.name)
    setting.SPIDER_SLEEP_TIME = 0
    with patch.object(Request, "get_response", side_effect=TimeoutError("simulated")):
        control.deal_request(
            {"request_obj": request, "request_redis": str(request.to_dict)}
        )
    retry = queue.put_request.call_args.args[0]
    assert retry.retry_times == 1
    assert retry.get_headers() == {}


def main():
    folder = Path(__file__).parent
    actual = collect()
    if len(sys.argv) > 1:
        Path(sys.argv[1]).write_text(
            json.dumps(actual, sort_keys=True, ensure_ascii=False, indent=2) + "\n",
            encoding="utf-8",
        )
    else:
        baseline = json.loads((folder / "official.json").read_text(encoding="utf-8"))
        changes = json.loads((folder / "differences.json").read_text(encoding="utf-8"))
        differences = {
            key: actual.get(key)
            for key, original in baseline.items()
            if actual.get(key) != original
        }
        assert differences == changes, {
            key: value
            for key, value in differences.items()
            if changes.get(key) != value or key not in changes
        }
        assert all(differences.values())
        print(
            len(baseline),
            "official entries,",
            len(differences),
            "documented differences",
        )
    scenarios()
    print(feapder.__file__, "scenarios OK")


if __name__ == "__main__":
    main()
