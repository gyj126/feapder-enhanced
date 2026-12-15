# feapder-enhanced

![](https://img.shields.io/badge/python-3.9+-brightgreen)
[![CI](https://github.com/gyj126/feapder-enhanced/actions/workflows/ci.yml/badge.svg)](https://github.com/gyj126/feapder-enhanced/actions/workflows/ci.yml)
[![PyPI](https://img.shields.io/pypi/v/feapder-enhanced)](https://pypi.org/project/feapder-enhanced/)

feapder-enhanced 是 [Boris-code/feapder](https://github.com/Boris-code/feapder) 的增强发行版。版本号跟随上游，例如 `1.9.3.1` 基于上游 `1.9.3`。导入名和命令行仍为 `feapder`，因此不能与官方 `feapder` 包同时安装。

**使用文档请看官方文档 [feapder.com](https://feapder.com)**，用法与官方一致，下文列出的差异除外。

原项目版权归原作者所有，遵循 [MIT 协议](./LICENSE)。

## 安装

推荐使用 [uv](https://docs.astral.sh/uv/)。作为项目依赖安装：

```shell
uv add feapder-enhanced
```

按需选择可选依赖：

```shell
uv add "feapder-enhanced[render]"  # 浏览器渲染
uv add "feapder-enhanced[kafka]"   # Kafka 管道
uv add "feapder-enhanced[all]"     # 全部功能，含基于内存的去重和 MongoDB
```

只使用命令行工具创建项目时：

```shell
uv tool install feapder-enhanced
feapder create -p my_project

# 或者不安装，临时运行
uvx --from feapder-enhanced feapder create -p my_project
```

从官方 feapder 迁移时，先移除官方包：

```shell
uv remove feapder
uv add feapder-enhanced
```

备选：`pip install feapder-enhanced`。

## 与官方 feapder 的差异

### 新增功能

- **FileSpider 文件下载爬虫**：默认先写同目录临时文件，再核对任务轮次并替换目标文件。旧脚手架如直接写最终路径，请改用父类的 `process_file`。支持两步请求（先调接口换直链再下载）、本地落盘或上传云存储、Redis/MySQL 跨任务文件去重。详见 [docs/FileSpider.md](docs/FileSpider.md)。
- **Kafka 管道**：`KafkaItem` + `KafkaPipeline`。详见 [docs/kafka-pipeline.md](docs/kafka-pipeline.md)。
- **InfluxDB 2.x + Grafana 监控**：按项目、爬虫、主机维度打点，含 HTTP 状态码、请求耗时、心跳与内存，附带 [Grafana 看板](monitoring/grafana/README.md)。详见 [docs/monitoring.md](docs/monitoring.md)。
- **飞书卡片报警**：按报警级别着色，支持按 `user_id` @指定人。
- **请求级 validate**：`Request(validate=...)` 为单个请求指定响应校验函数。详见 [docs/request-validate.md](docs/request-validate.md)。
- **完整的类型注解**：全部公开接口带类型注解并附带 `py.typed`（PEP 561），可以直接用 mypy、pyright、ty 检查爬虫代码。
- **指定配置模块**：通过环境变量 `FEAPDER_SETTINGS_MODULE` 指定用户配置模块（如 `FEAPDER_SETTINGS_MODULE=conf.prod`），便于区分开发、生产等多套配置；未设置时仍读取项目根目录的 `setting.py`。

### 不兼容变更

| 变更 | 说明 |
| --- | --- |
| 旧增强版的位置调用 | 恢复官方顺序，第六个参数是 `filter_repeat`。校验函数改为仅限关键字的 `validate=` |
| 请求确认与重试 | 分布式请求按至少一次处理，关联数据成功写入后才确认。业务应使用唯一键和幂等更新，详见[失败回调](docs/request-validate.md) |
| 旧增强版的 Kafka 消息 | 仅提供 `message` 会报错，请改用 `value=`。显式 `value=None` 保留 JSON `null` 语义 |
| 监控配置 | 改用 InfluxDB 2.x：`INFLUXDB_URL` / `INFLUXDB_TOKEN` / `INFLUXDB_ORG` / `INFLUXDB_BUCKET`，移除 1.x 的 HOST/PORT/USER/PASSWORD/DATABASE 配置及 feaplat 相关内容；依赖由 `influxdb` 改为 `influxdb-client` |
| 报警等级 | 仅 `INFO / WARNING / ERROR` 三档，`WARNING_LEVEL` 为阈值（默认 `INFO`），旧配置 `DEBUG` 仍为全量发送 |
| 请求成功率报警 | 阈值由 0.5 调整为 `WARNING_SUCCESS_RATE = 0.8`，且样本数达到 `WARNING_SUCCESS_RATE_MIN_COUNT = 100` 才检查 |
| BatchSpider 任务重置 | 每批次开始时重置**全部**任务状态（含 -1），`-1` 表示本批次失败、下批次重抓；需要定制重置范围时重写 `init_task` |
| validate 返回 False | 会回调 `failed_request`（Spider 写入 failed 表），不再静默丢弃 |
| 默认参数 | TaskSpider/BatchSpider 的 `min_task_count`、`task_limit` 由 10000 调整为 1000；BatchSpider `check_task_interval` 由 5 秒调整为 10 秒 |
| 用户配置加载 | 项目中的 `setting.py` 存在语法错误、缺失依赖或运行时异常时直接报错，不再静默忽略并退回默认配置 |

### 问题修复

修复了上游 1.9.3 中的若干问题，包括：干净环境缺少 `six`/`packaging` 依赖导致无法导入、Python 3.12 非法转义告警、`Decimal` 写入 MySQL 报错、AirSpider 丢弃 `failed_request` 返回值、流式响应未释放连接、BatchSpider 批次超时误报与建表竞态、报警重复发送、Selenium 浏览器池从不关闭浏览器、AirSpider 未重写 `start_requests` 时崩溃、`mysqldb.auto_retry` 重试耗尽后吞掉异常、空响应体的 `text` 返回 bytes、昂贵账号池非阻塞取用户时死循环、多处裸 `except` 静默吞掉异常等。完整列表见[提交历史](https://github.com/gyj126/feapder-enhanced/commits/master)。

### 使用建议

TaskSpider、BatchSpider 的 MySQL 任务表建议为 `state` 字段加索引 `KEY idx_state (state)`：框架会反复查询 `where state=0` 取待做任务、`where state=2` 检查丢失任务。配合 `task_condition` 按业务字段筛选时，建立 `(state, 业务字段...)` 复合索引，并把 `state` 放在最左。

## 参与贡献

请先阅读[贡献指南](./CONTRIBUTING.md)。
