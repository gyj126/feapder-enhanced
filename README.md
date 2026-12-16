# feapder-enhanced

[![PyPI](https://img.shields.io/pypi/v/feapder-enhanced)](https://pypi.org/project/feapder-enhanced/)
[![Python 3.9+](https://img.shields.io/badge/Python-3.9%2B-blue)](https://pypi.org/project/feapder-enhanced/)
[![CI](https://github.com/gyj126/feapder-enhanced/actions/workflows/ci.yml/badge.svg)](https://github.com/gyj126/feapder-enhanced/actions/workflows/ci.yml)
[![MIT](https://img.shields.io/badge/license-MIT-green)](https://github.com/gyj126/feapder-enhanced/blob/master/LICENSE)

**用熟悉的 `feapder` 写爬虫，按任务追踪文件下载，在写入失败后恢复采集。**

feapder-enhanced 基于 [Boris-code/feapder](https://github.com/Boris-code/feapder) 1.9.3。保留 `import feapder`、`feapder` 命令行和常用爬虫类，增加 FileSpider、请求级校验、Kafka 管道和 Grafana 看板。可以先在本地跑一个脚本，再按需要接入 Redis、MySQL 和消息队列。

[快速上手](#快速上手) · [选择爬虫](#选择爬虫) · [升级指南](https://github.com/gyj126/feapder-enhanced/blob/master/docs/migration-1.9.3.md) · [变更日志](https://github.com/gyj126/feapder-enhanced/blob/master/CHANGELOG.md) · [发布记录](https://github.com/gyj126/feapder-enhanced/releases) · [上游文档](https://feapder.com/)

## 快速上手

把下面的代码保存为 `books.py`。示例用下载中间件返回一小段 HTML，经过请求级校验，再用 CSS 选择器提取书名。运行时无需访问目标网站，也不用启动数据库。

```python
import feapder


class BookSpider(feapder.AirSpider):
    def start_requests(self):
        yield feapder.Request("http://localhost/books", validate=self.has_books)

    def download_midware(self, request):
        html = "<ul><li>三国演义</li><li>西游记</li></ul>"
        return request, feapder.Response.from_text(html, url=request.url)

    def has_books(self, request, response):
        return bool(response.css("li"))

    def parse(self, request, response):
        for title in response.css("li::text").getall():
            print(title)


if __name__ == "__main__":
    BookSpider(thread_count=1).start()
```

安装 [uv](https://docs.astral.sh/uv/) 后，在脚本所在目录运行一次即可体验。

```shell
uv run --no-project --with feapder-enhanced python books.py
```

除框架日志外，你会看到两行输出。

```text
三国演义
西游记
```

接入自己的页面时，删除示例中的 `download_midware`，把 URL 换成有权采集的页面地址，按页面结构修改 `has_books` 和 `parse`。同一个爬虫可以为列表页和详情页指定不同的 [`validate` 函数](https://github.com/gyj126/feapder-enhanced/blob/master/docs/request-validate.md)。

## 选择爬虫

| 你正在做什么 | 从哪个类开始 | 适用场景 |
| --- | --- | --- |
| 验证解析逻辑、定时跑小脚本 | `AirSpider` | 内存队列，无需 Redis。退出后内存任务不保留 |
| 多台机器一起采集 | `Spider` | 用 Redis 分发请求，超时后可重新领取 |
| 按已有记录逐条采集 | `TaskSpider` | 从 MySQL 任务表或 Redis 种子队列派发任务 |
| 反复抓取同一批商品或文章 | `BatchSpider` | 分批重置任务、记录进度、检查批次完成情况 |
| 一个任务有多份图片或附件 | [`FileSpider`](https://github.com/gyj126/feapder-enhanced/blob/master/docs/FileSpider.md) | 流式下载，支持先换取签名直链，按输入顺序汇总结果 |

**例如，给每篇公告下载一组附件。** 在 `start_requests` 里为每个附件产出一个请求。FileSpider 会记录成功、失败、跳过和重复数量。即使下载顺序不同，`on_task_all_done` 收到的结果仍对应原始附件顺序。可以在这个钩子中决定是否更新公告状态，或将失败的公告留待补采。

## 安装与创建项目

在已有的 uv 项目中选择一种安装方式。

```shell
uv add feapder-enhanced            # 基础爬虫
uv add "feapder-enhanced[render]"  # Selenium 和 Playwright
uv add "feapder-enhanced[kafka]"   # Kafka 生产者
uv add "feapder-enhanced[all]"     # 上述能力、内存去重与 MongoDB 等
```

浏览器渲染还需要相应的浏览器和驱动。用 Playwright 时可执行 `uv run playwright install chromium`。

```shell
uv run feapder create -p my_project
```

只想生成项目时，可以直接执行 `uvx --from feapder-enhanced feapder create -p my_project`。需要长期使用 CLI 时可执行 `uv tool install feapder-enhanced`。

**从官方版迁移时，请先在独立环境验证。** 两个发行包共用同一导入路径和命令行，不能在同一环境混装。已将官方版列为项目直接依赖时，可执行以下命令切换。

```shell
uv remove feapder
uv add feapder-enhanced
```

## 与官方 feapder 的差异

### 新增功能

| 能力 | 用法与边界 |
| --- | --- |
| [文件下载](https://github.com/gyj126/feapder-enhanced/blob/master/docs/FileSpider.md) | 支持任务内去重、Redis 或 MySQL 跨任务缓存。默认写同目录临时文件，核对轮次后原子替换。自定义云存储需自行控制对象版本与发布 |
| [请求级校验](https://github.com/gyj126/feapder-enhanced/blob/master/docs/request-validate.md) | `Request(url, validate=self.check_detail)` 只对当前请求生效。返回 `False` 进入失败处理，抛出异常按策略重试 |
| [Kafka](https://github.com/gyj126/feapder-enhanced/blob/master/docs/kafka-pipeline.md) | `KafkaItem` 配合 `KafkaPipeline`，按原始主题名称投递，可指定消息键。生成器支持带点号和连字符的主题 |
| [监控和报警](https://github.com/gyj126/feapder-enhanced/blob/master/docs/monitoring.md) | 用 InfluxDB 2.x 记录状态码、耗时、心跳和内存。导入 [Grafana 看板](https://github.com/gyj126/feapder-enhanced/blob/master/monitoring/grafana/README.md) 后按项目、爬虫或主机查看。支持飞书分级卡片与指定接收人 |
| 类型检查 | 随包分发 `py.typed`，可在编辑器中查看参数和回调类型。见[下游调用示例](https://github.com/gyj126/feapder-enhanced/blob/master/tests/compat/consumer.py) |
| 多环境配置 | 用 `FEAPDER_SETTINGS_MODULE=conf.prod` 选择配置模块，默认读取项目根目录下的 `setting.py` |
| 用户池日志 | 用户对象的字符串表示只显示类型和用户标识。登录名兼作标识时显示摘要。`to_dict()` 仍包含登录资料，请勿将它写入日志 |

### TaskSpider 批量提交任务状态

如果每个请求都要保存结果、更新任务状态，可以沿用 `yield self.update_task_batch(...)`。框架会先核对每个请求的写入结果，再合并同一批中可以一起提交的状态。BatchSpider 也能复用这条路径，无需改表或增加配置。

```python
# TaskSpider 子类中，start_requests 已将任务主键传给 request.task_id
def parse(self, request, response):
    row = feapder.Item(id=request.task_id, title=response.xpath("//title/text()").get())
    row.table_name = "articles"
    yield row
    yield self.update_task_batch(request.task_id, state=1)
```

在本机 400 个任务的六轮对照中，1.9.3.5 候选包将 MySQL 提交从 **403 次降至 5 次**。去掉网络下载时，中位吞吐从 528 提升到 10,387 个任务/秒。加入 50 ms 的本地 HTTP 延迟后，从 245 提升到 483 个任务/秒。普通 Spider 的 HTTP 与 MySQL 全链路吞吐基本持平。

自定义回调、特殊发布锁、重复主键和导出重试等场景保留逐条提交。请为业务结果设置唯一键，以便重试时安全写入。[查看四版本性能对照、适用条件和复测命令](https://github.com/gyj126/feapder-enhanced/blob/master/docs/performance-1.9.3.5.md)

### 任务领取和文件派发

- TaskSpider 和 BatchSpider 只领取仍在待做状态的 MySQL 任务。写入失败或领取数量不符时，停止派发本次查询结果，已转为处理中的行仍可由丢失任务回收流程重新取得。每张任务表建议使用一个派发进程。
- FileSpider 监控派发时会保留输入错误的任务，继续派发同批正常任务。整批均因输入或配置错误无法派发时，非常驻派发进程抛出 `ValueError`，常驻模式按检查间隔等待修正。修正后可重新启动派发，无需清空队列。

### 数据写入与续写

- MySQL 和 MongoDB 的 `UpdateItem` 未指定更新字段时，按每行实际提供的字段更新。相邻同列记录可一起提交，缺少的字段保留原值。
- MongoDB 批量写入只有明确的重复键冲突才走去重或更新逻辑。其他写入错误和写入确认失败会报告导出失败。
- CSV 续写沿用文件已有表头。出现额外字段时，整批在追加前返回失败。单条 MySQL 插入保留文本中的 `None`，只有 Python 空值写为 SQL `null`。

### 1.9.3.4 的故障恢复

当一个请求产出的数据分散在多个批次时，某一批成功并不意味着整个请求已完成。框架会跟踪关联数据、同步子请求和后续请求入队的结果，再确认原请求。超时重派后，旧线程不能用旧的领取凭据删除新任务。

- **写库失败**　MySQL 提交异常按失败处理。导出重试按请求计数，超过限制的请求转入失败表。重放时先写目标，再移除源记录。
- **文件中断**　默认本地下载在校验通过后发布文件。旧版脚手架如直接打开最终路径，请删除对 `process_file` 的覆盖或调用父类实现。
- **调试隔离**　四种调试爬虫使用独立配置，避免后续普通爬虫继承调试模式的清表策略和 Pipeline。

分布式队列采用**至少一次处理**。例如数据库已提交、客户端却没收到回执时，同一请求可能重跑。请为业务表设置唯一键，使用幂等更新，消息消费者按事件 ID 去重。历史队列可能包含 pickle 字段，只允许可信生产者写入 Redis。

[查看兼容性与故障测试](https://github.com/gyj126/feapder-enhanced/blob/master/docs/reliability-validation.md) · [查看失败重放和回滚步骤](https://github.com/gyj126/feapder-enhanced/blob/master/docs/migration-1.9.3.md)

### 不兼容变更

| 影响范围 | 升级时要检查什么 |
| --- | --- |
| 旧增强版的 `Request` 位置调用 | 第六个位置恢复为官方的 `filter_repeat`。校验函数改为仅限关键字的 `validate=`，检查使用 `*args` 的封装 |
| 旧增强版的 Kafka 消息 | 将 `KafkaItem(message=payload)` 改为 `KafkaItem(value=payload)`。仅传 `message` 会报错。显式 `value=None` 仍发送 JSON `null` |
| `validate` 返回 `False` | 增强版调用 `failed_request`。Spider 默认写入失败表。AirSpider 不会重复调度已经放弃的原请求，仍可返回新请求 |
| 批次任务 | 每批重置全部任务，含 `-1`。需排除永久失败任务时重写 `init_task`。自定义钩子返回 `False` 将阻止派发 |
| 调度默认值 | TaskSpider 和 BatchSpider 的 `min_task_count`、`task_limit` 从 10000 调整为 1000。BatchSpider 的 `check_task_interval` 从 5 秒调整为 10 秒 |
| 监控配置 | 改用 `influxdb-client`。配置 `INFLUXDB_URL`、`INFLUXDB_TOKEN`、`INFLUXDB_ORG`、`INFLUXDB_BUCKET`，移除 1.x 连接参数及 feaplat 集成 |
| 报警等级 | 使用 INFO、WARNING、ERROR。`WARNING_LEVEL` 默认 INFO，旧配置 DEBUG 仍全量发送 |
| 成功率报警 | `WARNING_SUCCESS_RATE` 从 0.5 调整为 0.8，样本数达到 `WARNING_SUCCESS_RATE_MIN_COUNT`（默认 100）才检查 |
| 配置加载 | 用户配置中的语法错误、依赖缺失或运行时异常会直接报错 |

### 使用建议

TaskSpider 和 BatchSpider 会反复查询待做与处理中任务。建议给 MySQL 任务表添加 `KEY idx_state (state)`。若还按业务字段筛选，可结合实际查询计划建立以 `state` 开头的复合索引。

`RedisLock` 只续期或释放自己取得的锁。锁过期后，旧持有者退出不会删除新锁。失去锁不会中断正在运行的业务代码，涉及外部写入时仍需保证幂等。

## 参与贡献

遇到问题时，欢迎[提交可复现的例子](https://github.com/gyj126/feapder-enhanced/issues/new/choose)，附上 Python 版本、框架版本、预期行为和已脱敏的错误信息。开发与测试流程见[贡献指南](https://github.com/gyj126/feapder-enhanced/blob/master/CONTRIBUTING.md)。任务确认、文件下载和批量写入等设计取舍见[架构决策记录](https://github.com/gyj126/feapder-enhanced/blob/master/docs/adr/README.md)。

感谢 [Boris-code/feapder](https://github.com/Boris-code/feapder) 及上游贡献者。原项目版权归原作者所有，本项目遵循 [MIT 协议](https://github.com/gyj126/feapder-enhanced/blob/master/LICENSE)。
