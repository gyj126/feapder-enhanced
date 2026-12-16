# AGENTS.md

本文件是 feapder-enhanced 代码规范的唯一来源，人类贡献者和 AI 编码助手共用。贡献流程见 [CONTRIBUTING.md](CONTRIBUTING.md)。

规范以 Python 官方 PEP 为准，由工具在 CI 中强制执行：

- ruff：风格与 lint（规则见 `pyproject.toml`）
- ty：类型检查（配置见 `ty.toml`）
- pytest：测试

## 项目概况

- feapder-enhanced 是 [Boris-code/feapder](https://github.com/Boris-code/feapder) 的增强发行版。PyPI 包名为 `feapder-enhanced`，导入名和命令行仍为 `feapder`，不得修改。
- 支持 Python 3.9+，代码不得使用 3.10 及以上才有的运行时语法（如 `match`）。
- 目录结构：
  - `src/feapder/`：源码（uv_build 的 src 布局）
  - `tests/unit/`：单元测试，不依赖外部服务
  - `tests/integration/`：集成测试，依赖 `tests/docker-compose.yml` 中的服务，标记为 `integration`
  - `tests/` 下其余目录：上游遗留的手工示例脚本，不由 pytest 收集
  - `docs/`：记录增强版特有的功能和[架构决策](docs/adr/README.md)，通用用法以 [feapder.com](https://feapder.com) 为准
  - [CHANGELOG.md](CHANGELOG.md)：按版本记录用户可感知的变化，维护方式见[贡献指南](CONTRIBUTING.md#文档要求)

## 代码审核与修复决策

先明确本次改动的目标、支持的使用方式和必须保持的行为。允许得出“没有需要修复的问题”。按根因合并意见，区分本次引入的回归和无关的历史问题，不凑条数。

审核或修改涉及架构决策的代码前，先查阅[相关 ADR](docs/adr/README.md)。已明确接受的代价无需反复报为缺陷。只有出现新证据、原有假设失效或需求变化时，才重新评估这项取舍。实现违反决策约定时，按下列标准审核。改变决策时说明理由并保留新旧记录。

### 判断问题是否成立

- **依据**　指出违反了哪项需求、公开 API 约定、文档承诺或数据与安全要求。个人偏好、假想的新需求和“这里可能抛异常”本身不足以认定为缺陷。
- **触发条件**　从受支持的入口给出最小反例、失败测试或可核查的执行顺序。说明必要的配置、输入或并发条件，主动检查调用方、已有保护和可能推翻结论的证据。
- **实际后果**　沿调用链查到重试、回滚、超时重领或人工恢复之后，说明用户最终损失了什么。区分明确报错、延迟、重复处理和永久丢失，未验证的推断要标明。

例如，分布式队列承诺至少一次处理。请求未确认且仍可超时重领时，可能延迟或重复，不能据此断言数据丢失。写入失败却返回成功，导致唯一可重放的请求被确认删除，则应优先修复。

### 判断是否值得现在修

- **优先修复**　受支持路径上有证据的严重错误，例如静默写错数据、误报成功导致任务丢失、泄露凭据。后果严重且难以恢复时，即使触发概率低也应重视。
- **待验证或暂缓**　依赖未知部署条件、性能判断缺少代表性负载实测，或影响轻微且已有可靠恢复方式时，写清何时重新评估。只影响特定部署的风险，明确该部署上线前要验证什么。
- **不改**　符合既定语义、已有机制足以处理，或仅为覆盖假想场景而增加分支。需要扩展支持范围时，单独作为需求讨论。

### 修复与停止条件

- 建议阻断合并时，说明为什么本次改动不能按现状交付，并给出可验证的通过条件。无关的历史问题单列，不顺手扩大修复范围。项目已有的强制检查仍须通过。
- 独立评估补丁。即使问题属实，也要权衡修复收益与兼容性、执行顺序、性能、恢复能力和维护成本。
- 选择能解决根因的最小改动。先用回归测试证明原行为有误，再验证修复。不要为消除报错而吞异常、无限重试或提前删除恢复所需的原始记录。
- 复审聚焦已确认的问题和补丁引入的回归。阻断问题已验证修复或有明确可行的规避方案，其余风险有接受理由和重评条件，即可结束。没有新证据或需求变化，不反复提出已裁定的意见。

## 命令

所有操作都使用 uv，不使用 `pip`、`python setup.py`，也不直接调用 `.venv` 里的解释器。

```shell
uv sync --all-extras                 # 安装全部依赖
uv run pytest                        # 单元测试
uv run pytest -m integration         # 集成测试，需先 docker compose -f tests/docker-compose.yml up -d
uv run ruff check --fix              # lint
uv run ruff format                   # 格式化
uv run ty check                      # 类型检查
uv add <pkg>                         # 新增运行时依赖
uv add --optional <extra> <pkg>      # 新增可选依赖
uv add --dev <pkg>                   # 新增开发依赖
```

提交前必须全部通过：

```shell
uv run ruff check && uv run ruff format --check && uv run ty check && uv run pytest
```

`uv.lock` 只能通过 uv 命令更新，不手工编辑。

## 风格与命名（PEP 8）

- 格式完全交给 `ruff format`，不手工调整。
- 命名：
  - 模块、函数、方法、变量：`snake_case`
  - 类：`CapWords`
  - 常量：`UPPER_CASE`
  - 非公开成员：以单个下划线开头
- import 按标准库、第三方、本项目分组，由 ruff 排序。禁止 `import *`。
- 公开 API（类名、方法名、参数名）保持与上游兼容，不为满足命名规则而改名。

## 函数与返回值

### 显式返回（PEP 8）

一个函数要么所有 `return` 都返回表达式，要么都不返回。只要有一个分支返回值，其余分支必须显式 `return None`，末尾不能隐式落空。

```python
# 正确
def find_user(user_id: int) -> User | None:
    if user_id <= 0:
        return None
    return repository.get(user_id)


# 错误：末尾隐式返回 None
def find_user(user_id):
    if user_id > 0:
        return repository.get(user_id)
```

### 卫语句与提前返回

遵循 PEP 20 的 “Flat is better than nested”：先用 `if not ...: return`、`raise` 或 `continue` 处理边界与异常情况，主逻辑保持在最外层缩进。

- `return`、`raise`、`continue`、`break` 之后不写多余的 `else`。
- 嵌套一般不超过 3 层，超过时拆函数或改用卫语句。
- 圈复杂度上限为 10（ruff `C901`）。

```python
# 正确
def save_items(self, table: str, items: list[dict]) -> bool:
    if not items:
        return True
    if not self.is_connected():
        raise ConnectionError("数据库未连接")
    return self._bulk_insert(table, items)


# 错误：层层嵌套
def save_items(self, table, items):
    if items:
        if self.is_connected():
            return self._bulk_insert(table, items)
        else:
            raise ConnectionError("数据库未连接")
    else:
        return True
```

### 返回类型

- 返回类型保持单一、稳定，不按参数或分支返回不同类型；需要不同类型时拆成多个函数。
- 出错时抛出异常，不用 `None`、`False`、`-1` 等哨兵值表示失败。
- 只有“没有结果”属于正常情况时才返回 `T | None`，并在注解中写明。
- 返回集合时，没有结果就返回空容器，不返回 `None`。
- 谓词函数以 `is_`、`has_`、`can_` 开头，返回 `bool`。
- 原地修改参数的函数返回 `None`（与 `list.sort()` 一致）；需要返回新对象时不修改入参。
- 多个返回值超过两个或语义不直观时，使用 `NamedTuple` 或 `dataclass`，不返回裸元组。
- 大量数据优先用生成器逐个产出。

### 参数

- 不使用可变对象作为默认值，用 `None` 再在函数内创建。
- 布尔开关类参数使用仅限关键字参数：`def fetch(url: str, *, verify: bool = True) -> Response`。

## 类型注解（PEP 484 / 585 / 604）

- 新增和改动的公开函数、方法必须完整注解参数和返回值。
- 模块开头写 `from __future__ import annotations`，使用 `list[str]`、`dict[str, int]`、`X | None` 写法。
- 避免 `Any`；确有必要时在旁边注释原因。
- 注解之外会在运行时求值的类型表达式（如 `isinstance` 参数、类型别名赋值）不得使用 `X | Y` 写法，因为 3.9 不支持。

## docstring（PEP 257，Google 风格）

- 公开模块、类、函数、方法必须有 docstring，使用中文撰写。
- 首行是一句话摘要，以句号结尾；需要时空一行后写详细说明和 `Args:`、`Returns:`、`Raises:`、`Yields:` 小节。
- 类型写在注解里，docstring 中不重复类型。
- 不再新增上游的 `@summary` / `@param` / `@result` 风格。

```python
def download(url: str, *, timeout: float = 10) -> bytes:
    """下载文件并返回内容。

    Args:
        url: 文件地址。
        timeout: 超时时间，单位秒。

    Returns:
        文件的二进制内容。

    Raises:
        requests.HTTPError: 响应状态码不是 2xx。
    """
```

## 异常与日志

- 只捕获具体的异常类型；禁止裸 `except`，`except Exception` 只允许出现在线程或进程的最外层边界，并且必须记录日志。
- 转换异常时使用 `raise NewError(...) from e` 保留异常链（PEP 3134）。
- 不静默吞掉异常；确实需要忽略时，捕获最窄的异常类型并在 docstring 或注释中说明原因。
- 日志使用 logging 的惰性格式化：`log.info("下载完成 %s", url)`，不在日志调用中使用 f-string 或 `%` 预先拼接（ruff `G004`）。

## 其他约定

- 不新增可变的模块级全局状态；需要共享状态时使用类实例并显式传递。
- 不写只转发一行的 wrapper，不为“将来可能用到”保留抽象；封装必须承载复用的规则、隔离边界或提升可测试性。
- 注释解释“为什么”，不复述代码做了什么。
- 字符串格式化使用 f-string（日志调用除外）。
- 与周边代码保持一致。

## 规则例外

全部代码已经达标，ruff 与 ty 都没有豁免基线，任何违规都必须修复。

- 例外只用于确实无法修改的情况：与上游兼容的公开 API、第三方类型存根与运行时不符、有意的猴子补丁等。
- 整个文件的例外写在 `pyproject.toml` 的 `[tool.ruff.lint.per-file-ignores]`；单行例外用 `# noqa: 规则码` 或 `# ty: ignore[规则]`。两者都必须在旁边注明原因。
- 禁止为了通过检查而添加例外。

## 测试

- 修复 bug 必须附带能复现该 bug 的回归测试。
- 新功能必须有单元测试；依赖 MySQL、Redis、Kafka、InfluxDB 等外部服务的测试放在 `tests/integration/` 并标记 `@pytest.mark.integration`。
- 使用 pytest 风格：普通函数加 `assert`、fixture、`monkeypatch`，`parametrize` 的参数名用元组。
- 测试不得访问公网，网络请求一律 mock。

## 安全

- 代码、测试、文档中禁止出现真实的 webhook、token、密码、IP、用户 ID；使用 `localhost`、`xxx` 等占位符或环境变量。
- 不提交 `.env`、本地 `setting.py` 中的真实配置。

## 提交与 PR

- 分支、提交信息、PR 和发布流程见 [CONTRIBUTING.md](CONTRIBUTING.md)。
- AI 编码助手未经维护者明确许可，不得提交、推送或合并代码。
