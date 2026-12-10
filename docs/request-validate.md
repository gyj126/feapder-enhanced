# 响应校验与失败请求

## validate 返回 False 的语义

parser 的 `validate(request, response)` 返回值含义：

| 返回值 | 行为 |
| --- | --- |
| `True` / `None` | 进入解析函数 |
| `False` | 丢弃请求，并回调 `failed_request`（`request.is_abandoned=True`） |
| 抛出异常 | 触发重试 |

与官方 feapder 不同：官方版本中返回 `False` 会静默丢弃请求；增强版会回调 `failed_request`，Spider 会把该请求写入 failed 表。

## failed_request

请求最终失败（超过最大重试次数，或 `validate` 返回 `False`）时回调：

```python
def failed_request(self, request, response, e):
    yield request
```

返回值支持：

- `Request`：继续调度该请求
- `Item`：进入入库流程
- `callback`：进入回调执行流程
- `None`：不追加处理

AirSpider 同样会处理 `failed_request` 的返回值；官方版本中 AirSpider 会丢弃这些返回值。

## 请求级 validate

同一个爬虫里，不同请求的响应可能完全不同，比如接口的 JSON 响应和文件的二进制流各有各的校验规则。这时不必在 parser 的 `validate` 里按 `request.callback_name` 分支判断，可以直接在请求上指定校验函数：

```python
def start_requests(self):
    yield feapder.Request(
        "https://api.example.com/list",
        callback=self.parse_api,
        validate=self.validate_api,
    )
    yield feapder.Request(
        "https://example.com/a.pdf",
        callback=self.parse_file,
        validate=self.validate_file,
    )


def validate_api(self, request, response):
    if response.json.get("code") != 0:
        return False


def validate_file(self, request, response):
    if not response.content.startswith(b"%PDF"):
        raise Exception("不是有效的 PDF")
```

`validate` 参数可以是函数，也可以是函数名。请求级校验函数的返回值语义与 parser 的 `validate` 完全一致；不传时使用 parser 的 `validate` 方法。
