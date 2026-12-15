# 从官方 1.9.3 或旧增强版迁移

本文适用于从官方 1.9.3 或增强版 1.9.3.3 及更早版本升级到 **feapder-enhanced 1.9.3.4**。如果使用的是同一主机上的多个 Python 环境，请先在目标环境执行 `uv run python -c "from importlib.metadata import version; print(version('feapder-enhanced'))"` 核对安装版本。

## 代码与配置

两个发行包共用 `feapder` 导入名和 CLI。请单独建立环境验证，避免同一环境同时安装两个发行包。保留原环境与锁文件，生产切换前先做小规模对照。

- **请求参数**　官方 15 个位置参数顺序保持不变。旧增强版若在 `callback` 后传入校验函数，将其移到 `validate=`，后面的参数建议也改用关键字。第六个位置现在是 `filter_repeat`。排查封装的 `*args` 调用。历史按字段名保存的请求无需平移。
- **校验与重试**　`validate` 返回 `False` 触发 `failed_request`，抛异常会按重试配置处理。兼容旧的二参数异常钩子。AirSpider 的失败钩子可返回新请求，避免重复返回已放弃的原请求。中间件临时添加的请求头不会带入分布式下载重试。详见[校验语义](request-validate.md)。
- **Kafka**　将 `KafkaItem(message=payload)` 改为 `KafkaItem(value=payload, key=stable_key)`。仅有 `message` 会报错，显式 `value=None` 仍发送 JSON `null`。检查已有失败记录与自定义 Pipeline 的字段。主题按原始名称区分大小写，脚手架生成的文件名可能带摘要，见 [Kafka 指南](kafka-pipeline.md)。
- **调度**　TaskSpider、BatchSpider 的 `min_task_count` 和 `task_limit` 默认均为 1000，BatchSpider 的 `check_task_interval` 为 10 秒。每批重置含 -1 的任务。若需排除永久失败任务，重写 `init_task`。自定义钩子返回 `False` 阻止派发，没有返回值仍兼容。默认 SQL 影响 0 行算成功。批次记录未写成时先排查数据库，再恢复派发。
- **环境与调试**　配置模块自身的错误直接抛出。确认 `REDIS_KEY` 和任务表属于预期项目，调试前缀追加 `_debug`。调试运行的配置与框架工作线程隔离。普通爬虫仍可能共享进程级设置，不同租户建议分进程运行。
- **监控**　切换 InfluxDB 2.x 的 `INFLUXDB_URL`、`INFLUXDB_TOKEN`、`INFLUXDB_ORG`、`INFLUXDB_BUCKET`。报警使用 INFO、WARNING、ERROR，默认 INFO，旧 DEBUG 仍全量发送。成功率默认低于 0.8 且样本数达到 100 才报警。完整配置差异见 [README](../README.md#不兼容变更)。

```python
request = feapder.Request(
    url, callback=self.parse, filter_repeat=False, validate=self.check
)
```

## 任务确认和幂等

分布式队列按至少一次处理设计。领取后原始成员仍保留在 Redis。框架跟踪解析、同步子请求、异步子请求入队、各批 Item 和 UpdateItem 的结果，再提交关联任务状态和回调。异步子请求入队后独立处理。确认时比较领取分数，过期线程不能删除新一轮任务。不要在外部直接改动在途成员的分数或复用内部字段 `__feapder_export_retry__`。

- Pipeline 应在下游确认写入后才返回成功。提交响应丢失时，即便下游已经写入，框架仍可能重试整个请求。为业务主键建唯一索引并使用幂等更新。避免无条件自增。Kafka 使用稳定消息键，并在消费端按业务事件 ID 去重，消息键本身不保证只消费一次。
- 回调及自定义钩子也可能重复执行。长任务的回调要轻量，避免闭包保留大对象。数据库事务、Redis 和外部服务之间没有跨系统原子提交。开启请求或 Item 去重前确认去重键能区分不同业务记录。建议保留 `SAVE_FAILED_REQUEST=True`，覆盖失败钩子时确保失败可追踪。
- AirSpider 仍使用内存队列。导出失败记录日志，超阈值告警。进程退出后无法靠 Redis 恢复，需要持久恢复时使用分布式爬虫。

## 文件与外部存储

旧 FileSpider 脚手架若覆盖 `process_file` 并直接打开最终文件，请删除该覆盖或调用父类实现。默认实现写同目录临时文件，校验非空和可比较的长度，再按任务轮次发布。压缩流或没有可信长度时，业务仍需按内容摘要校验。不同任务不要指向可能互相覆盖的同一路径。

下载槽位由 FileSpider 管理去重。收尾可能生成 `auto_request=False` 的内部请求。不要手工删除对应进度或重复映射。自定义云存储应使用任务 ID、run_id、槽位构造临时对象，在发布时校验对象版本和当前轮次，采用条件更新，清理也要验证轮次。框架无法替自定义存储保证发布原子性。详见 [FileSpider](FileSpider.md)。

## 切换、恢复与回滚

1. 暂停派发，记录任务表各状态数量、Redis 队列与失败集合基数、消息偏移量和文件清单。备份任务表、Redis 数据及目标文件。使用独立的 Redis 前缀、表、主题和文件目录做新旧版本对照。核对业务主键、内容、文件摘要与重复率。
2. 停止旧 worker 再切换，避免新旧实现同时领取同一队列。禁用启动清理。保留原有队列名称及历史字典文本。Redis 需允许执行框架 Lua 脚本并具备与业务要求匹配的持久化和备份。仅允许可信生产者写入，字典外层用了受限字面量解析，历史二进制字段仍可能包含 pickle，不能接收不受信任的数据。
3. 发生中断时先恢复 Redis、数据库或消息服务，再启动 worker 等待超时重派。导出重试限制由 `EXPORT_DATA_MAX_RETRY_TIMES` 控制，耗尽后检查 `:z_failed_requests`。修复根因后，按需启用 `RETRY_FAILED_REQUESTS`、`RETRY_FAILED_ITEMS`，或调用 `HandleFailedRequests.reput_failed_requests_to_requests()` 和 `HandleFailedItems.reput_failed_items_to_db()`。重放会重置重试、放弃和请求去重状态。公开 `get_failed_requests()` 默认会弹出记录，只读排查请使用 `is_pop=False`。
4. 解析失败时先备份并隔离异常记录，在可信环境中核对字段与原始任务后重新入队。确认目标写入后再移除源记录。检查 `:s_failed_items` 的历史批次。文件进度过期时按任务表和已发布文件核对后重新派发，核查 `total == success + fail + skipped + dup`。
5. 回滚前停止新派发，保存增量任务和失败记录。优先用新版清空内部收尾请求和带重试标记的任务。无法排空时保留隔离副本，按主键从任务表重新生成未完成请求。恢复旧环境、配置及独立队列，核对已成功写入的数据再续跑。不要直接用旧快照覆盖升级后新增的业务数据。
