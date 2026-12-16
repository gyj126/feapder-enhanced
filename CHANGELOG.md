# feapder-enhanced 变更日志

按版本记录影响使用和升级的变化，发布日期采用北京时间。版本号链接到原始发布说明。从官方 feapder 或早期增强版切换时，请先看[迁移与回滚指南](docs/migration-1.9.3.md)。

## Unreleased

## [1.9.3.6](https://github.com/gyj126/feapder-enhanced/releases/tag/v1.9.3.6) - 2026-12-17

### 升级注意事项

- MySQL 任务的 `task_keys` 需包含 `id`。TaskSpider 和 BatchSpider 按字段名定位主键，只领取仍待做的任务。领取写入失败或行数不符时，停止派发本次查询结果。
- FileSpider 保留输入错误的任务，继续派发同批正常任务。整批均因输入或配置错误无法派发时，非常驻派发进程抛出 `ValueError`，常驻模式等待修正。
- CSV 续写按原表头对齐。出现表头以外的列时，整批追加失败。新增列前请先调整文件表头或换用新文件。

### 修复

- MySQL 和 MongoDB 的 `UpdateItem` 未指定更新字段时，只更新每行实际提供的列。单条 MySQL 插入保留文本中的 `None`。
- MongoDB 批量写入遇到非重复键错误或无法确认写入结果时，报告导出失败。
- `RedisLock` 在续期和释放时校验持有者，防止旧持有者修改新锁。Redis 客户端需要执行锁脚本的权限。
- 用户池日志中的用户对象仅显示类型和用户标识，登录名兼作标识时显示摘要。`to_dict()` 仍包含登录资料。

## [1.9.3.5](https://github.com/gyj126/feapder-enhanced/releases/tag/v1.9.3.5) - 2026-12-16

### 性能

- TaskSpider 和 BatchSpider 在关联数据写完、领取凭据有效后，合并相邻且兼容的 MySQL 任务状态更新。沿用 `yield self.update_task_batch(...)`。批量失败后按请求恢复，重试时逐条处理。
- FileSpider 减少进度写入和文件发布校验所需的 Redis 往返。ItemBuffer 减少批内重复计算。
- 小消息密集的 Kafka 场景在本机对照中出现吞吐下降，升级前建议按业务负载复测。见[性能实测与复测方法](https://github.com/gyj126/feapder-enhanced/blob/v1.9.3.5/docs/performance-1.9.3.5.md)。

## [1.9.3.4](https://github.com/gyj126/feapder-enhanced/releases/tag/v1.9.3.4) - 2026-12-15

### 不兼容变更

- `Request` 的第六个位置参数恢复为 `filter_repeat`。旧增强版按位置传入的校验函数请改用 `validate=`。
- `KafkaItem` 仅传旧字段 `message` 会报错。请传入 `value`，显式传入 `value=None` 仍发送 JSON `null`。

### 修复

- 分布式请求按各批次的关联写入结果确认，过期的领取凭据无法删除新一轮请求。失败重放先确认目标写入，再移除源记录。切换时避免新旧 worker 混跑。
- FileSpider 默认在目标目录暂存文件，校验后按任务轮次发布，收尾失败可以重试。旧模板若直接写最终路径，请移除 `process_file` 覆盖或调用父类实现。
- Kafka 按原始主题名和管道实例分组。修复调试配置影响普通爬虫、非阻塞取号反复等待等问题。

## [1.9.3.3](https://github.com/gyj126/feapder-enhanced/releases/tag/v1.9.3.3) - 2026-12-12

### 不兼容变更

- `KafkaItem` 用 `__topic_name__` 声明主题，未声明时由类名推导。声明 `__table_name__` 会抛出 `TypeError`。
- 消息正文从 `message` 迁移到 `value`。`feapder create -i` 同步更新 KafkaItem 模板。

## [1.9.3.2](https://github.com/gyj126/feapder-enhanced/releases/tag/v1.9.3.2) - 2026-12-11

### 不兼容变更

- 用户配置模块存在语法错误、缺失依赖或运行时异常时直接报错，避免静默退回默认配置。

### 新增

- 可通过 `FEAPDER_SETTINGS_MODULE` 选择配置模块。新项目模板包含可运行的示例爬虫。
- 随包分发公开接口的类型注解和 `py.typed`，支持下游项目做静态类型检查。

### 修复

- 修复 Selenium 驱动未关闭、非阻塞取号在无可用用户时死循环，以及 AirSpider 未重写 `start_requests` 时崩溃的问题。
- MySQL 自动重试耗尽后抛出原异常。空响应体的 `text` 返回空字符串。`curl -G` 的请求体按查询参数解析。

## [1.9.3.1](https://github.com/gyj126/feapder-enhanced/releases/tag/v1.9.3.1) - 2026-12-09

首个增强版基于官方 feapder 1.9.3，发行包名为 `feapder-enhanced`，导入名和命令行仍为 `feapder`。

### 新增

- 提供 FileSpider 批量下载和跨任务去重、请求级校验、Kafka 管道、Grafana 看板及飞书卡片告警。

### 从官方版迁移

- 监控迁移到 InfluxDB 2.x，移除 1.x 配置和 feaplat 集成。告警按 INFO、WARNING、ERROR 过滤，成功率阈值默认调整为 0.8，至少收集 100 个样本再检查。
- BatchSpider 每批默认重置全部任务，包括状态为 `-1` 的任务。TaskSpider 和 BatchSpider 的 `min_task_count`、`task_limit` 默认降至 1,000，BatchSpider 的检查间隔改为 10 秒。
- `validate` 返回 `False` 时调用 `failed_request`。修复流式响应未释放连接、MySQL 写入 `Decimal` 报错和批次超时误报等问题。

更多首版差异见[当时的 README](https://github.com/gyj126/feapder-enhanced/blob/v1.9.3.1/README.md)。
