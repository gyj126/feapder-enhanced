# 增强版修复验收记录

对照起点为 `b5b1610`（1.9.3.3）。表中的编号对应 1.9.3.4 的修复计划。每组附有可单独执行的测试命令，实际变更见[发布记录](https://github.com/gyj126/feapder-enhanced/releases)。

## 五批回归

| 批次 | 重点代码 | 已验证的故障与行为 | 定向单测通过 |
| --- | --- | --- | ---: |
| PR-01～06 | [_scope](../src/feapder/_scope.py)、[MySQL](../src/feapder/db/mysqldb.py)、[Delivery](../src/feapder/buffer/delivery.py)、[两个缓冲](../src/feapder/buffer)、[重放](../src/feapder/core/handle_failed_requests.py) | 四种调试配置、五类写入提交失败、失败表写异常、批大小 1/2/1000、独立重试、并发读取与重放 | 80 |
| PR-07～13 | [Request](../src/feapder/network/request.py)、[解析器](../src/feapder/core/parser_control.py)、[AirSpider](../src/feapder/core/spiders/air_spider.py) | 位置调用、临时请求头、内存模式报警、同步失败终止、回调顺序、重放状态与资源释放 | 111 |
| PR-14～17 | [调度](../src/feapder/core/scheduler.py)、[爬虫](../src/feapder/core/spiders)、[GoldUserPool](../src/feapder/network/user_pool/gold_user_pool.py) | 配置前缀、首批初始化、零行重置、钩子返回值、记录失败、非阻塞取号 | 137 |
| PR-18～22 | [FileSpider](../src/feapder/core/spiders/file_spider.py)、[模板](../src/feapder/templates/file_spider_template.tmpl) | 中断、临时文件、过期轮次、相同 URL、直链和接口换链、去重与收尾 | 102 |
| PR-23～29 | [Kafka](../src/feapder/pipelines/kafka_pipeline.py)、[生成器](../src/feapder/commands/create/create_kafka_item.py)、[记录解析](../src/feapder/utils/records.py)、[监控](../src/feapder/utils/metrics.py) | 主题及实例隔离、旧消息、导入与最长主题、日志脱敏、监控重复关闭。类型和队列恢复另见下文 | 48 |

定向测试属于完整单测的子集。以下命令依次对应上表各行。

```shell
uv run --no-sync pytest -q tests/unit/reliability/test_storage.py tests/unit/test_buffer_item.py tests/unit/test_buffer_request.py tests/unit/test_semantics_debug_settings.py tests/unit/test_exceptions_mysqldb.py tests/unit/test_core_collector.py
uv run --no-sync pytest -q tests/unit/reliability/test_requests.py tests/unit/test_core_parser_control.py tests/unit/test_parser_control_failed.py tests/unit/test_network_request.py tests/unit/test_scheduler_warning.py tests/unit/test_request_validate.py tests/unit/test_core_air_spider.py
uv run --no-sync pytest -q tests/unit/reliability/test_tasks.py tests/unit/test_task_spider_logic.py tests/unit/test_batch_spider_logic.py tests/unit/test_batch_spider_monitor.py tests/unit/test_scheduler_redis_key.py
uv run --no-sync pytest -q tests/unit/reliability/test_files.py tests/unit/file_spider
uv run --no-sync pytest -q tests/unit/reliability/test_topics.py tests/unit/reliability/test_resources.py tests/unit/test_monitoring_metrics.py tests/unit/test_kafka_pipeline.py tests/unit/test_exceptions_redisdb.py
```

## 兼容基线

[contract.py](../tests/compat/contract.py) 在 Python 3.12 独立安装官方 1.9.3，提取 [903 项基线](../tests/compat/official.json)。同一脚本在增强版检查公开模块、顶层导出、类和函数参数，并执行位置调用、Request 往返、Item、UpdateItem、AirSpider 导出失败告警和中间件下载异常场景。两边场景均通过。AST 签名检查不覆盖动态属性、所有第三方扩展或所有运行时行为。

[22 项签名差异](../tests/compat/differences.json) 按以下范围逐条锁定，官方条目没有缺失。新增差异须补测试和迁移说明，禁止直接覆盖基线。

- Request 新增仅限关键字的 `validate`。ItemBuffer 和 get_failed_requests 分别增加仅限关键字的 `air_spider` 和 `is_pop`。
- TaskSpider、BatchSpider 的派发及检查默认值，Scheduler 和 tools 的 send_msg 默认报警级别，feishu_warning 的 level 参数，以及 InfluxDB 2.x 的 MetricsEmitter 与 init，见 [README](../README.md#不兼容变更)。
- MysqlDB.find 和 execute 增加可选 params。Base、Console、CSV、Mongo 和 MySQL Pipeline 的 update_items 默认更新键为空元组。
- ProxyItem.parse_proxies 和 GuestUser.from_dict 的类方法签名，RotatingFileHandler 的 delay 默认值，以及 get_html_by_requests、get_json_by_requests 的 proxies 默认值有调整。

使用 [CI](../.github/workflows/ci.yml) 中的独立安装命令重新提取官方快照。增强版在 Python 3.12 下运行 `uv run --no-sync python tests/compat/contract.py`。下游用 `uv run --no-sync ty check tests/compat/consumer.py` 验证绑定方法、普通函数、字符串方法名及关闭中间件。

## 本地验证范围

- 原审查文件 21 项通过，按模块移入 [reliability](../tests/unit/reliability) 并扩展到 56 项。原下游示例与仓库示例均通过 ty。Ruff 检查与格式检查、项目 ty 均通过。
- Python 3.9、3.10、3.11、3.12、3.13、3.14、3.15 各运行全量单测，每个版本 1420 项通过。服务集成在单独的本地环境运行，使用 [Compose](../tests/docker-compose.yml) 指定的 Redis 7、MySQL 8.0、Kafka 3.9.0 与 InfluxDB 2.7。请只针对隔离测试服务运行，测试会清空测试 Redis 数据库。
- `uv run --no-sync pytest -m integration` 共 176 项通过。包括进程退出及超时重派、多线程同步子请求、部分 Pipeline 失败、重放目标不可用、并发弹出、旧轮次回调、文件收尾失败恢复等。部分故障通过在真实服务调用边界注入异常模拟，未做物理断网、集群故障切换或断电演练。
- 在本地 Chrome 上单独执行 `uv run --no-sync pytest -m integration tests/compat/test_browsers.py`，Selenium、Playwright 共 2 项通过，只访问空白页。远程结果见 [GitHub Actions](https://github.com/gyj126/feapder-enhanced/actions/workflows/ci.yml)。
- 锁文件同步、源码包和 wheel 构建通过。在四个独立 Python 3.12 环境中，默认依赖、render、kafka 和 all 均能从本地 wheel 执行 CLI 并生成项目。

## 性能与数据对照

[benchmark.py](../tests/compat/benchmark.py) 用 Python 3.12 在同一台主机、同一独立 Redis 上对比原增强版与修复版本。分别将 `PYTHONPATH` 指向两版源码的 src，设置 `FEAPDER_TEST_REDIS_PORT` 后用 `uv run --no-sync python tests/compat/benchmark.py` 运行。每版预热 200 个请求，进行 5 轮，每轮 4000 个请求，每批 200 个，每请求一条记录，关闭去重，使用内存接收端，不依赖公网。

| 最终复测中位数 | 原增强版 | 修复后 |
| --- | ---: | ---: |
| 请求数每秒 | 31,406 | 28,537 |
| 每批末采样的进程 RSS 最大值（MiB） | 85.8 | 86.2 |
| 每轮 Redis 命令计数增量 | 8,161 | 201 |
| 重复主键数 | 0 | 0 |

首次开发测试吞吐下降约 13.4%，逐条确认产生了额外 Redis 操作。改用批量 ZADD、Lua 批量核对领取分数和删除后，两次五轮对照的中位数分别下降 7.0% 和 9.1%。命令数取自 Redis INFO，包含脚本内部操作和可能的后台请求，不能等同于网络往返数。每轮逐条核对主键和标题，两版各 12 个本地样本文件 SHA-256 均符合预期。

**生产放行仍需真实业务对照。** 合成测试不包含真实下载延迟、线上数据分布、外部对象存储或生产写入成本。请在隔离环境回放同一份脱敏任务，按业务主键和文件摘要核对结果、统计重复和失败记录、复测吞吐与内存。存在无法解释的缺失、过期覆盖或未解释的吞吐下降超过 10% 时暂停切换。
