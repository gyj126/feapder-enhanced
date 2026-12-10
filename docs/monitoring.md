# 监控与报警

增强版的监控改用 InfluxDB 2.x + Grafana，并调整了报警等级、成功率报警和飞书报警。钉钉、企业微信、邮件、Qmsg 等报警渠道的配置与官方一致，见[官方文档](https://feapder.com/#/source_code/报警及监控)。

## 监控打点

### 配置 InfluxDB

在 `setting.py` 或环境变量中配置连接：

```python
INFLUXDB_URL = "http://localhost:8086"
INFLUXDB_TOKEN = "my-token"
INFLUXDB_ORG = "my-org"
INFLUXDB_BUCKET = "crawler"
INFLUXDB_MEASUREMENT = "crawler"  # 可选，默认 crawler
# 可选，站点名，默认取 setting.py 所在目录名，用于看板按站点筛选
PROJECT_NAME = "taobao"
```

bucket（保留 180 天）会在爬虫首次运行时自动创建；如果 token 没有 bucket 管理权限，需要先在 InfluxDB 中手动建好。

### 数据模型

所有打点写入同一个 measurement，通过 tag 区分维度：

- `project`：站点名
- `spider`：爬虫名
- `hostname`：本机内网 IP，探测失败时为机器名
- `pid`：进程号，用于区分同一主机上的多个进程
- `_classify`：指标分组，`document` 为下载情况，`<表名>` 为入库情况，其余为自定义
- `_key`：序列名（折线名）
- `_type`：`counter` / `timer` / `store`

字段：`_count`（计数）、`_duration`（耗时，秒）、`_value`（快照值）。

### 内置指标

- 入库：`_classify` 为表名，记录每个字段是否有值以及数据总量（`total count`）。
- `document`：`download_total` / `download_success` / `download_exception` / `parser_exception`。
- `http_status`：HTTP 状态码分布，`_key` 为状态码。在收到响应时记录，早于 `validate`，所以被 `validate` 拒绝的 4xx/5xx 也会统计。
- `latency`：请求耗时，`_duration` 为秒数，看板展示 P95 曲线。
- `runtime`：后台线程按 `METRICS_RUNTIME_INTERVAL`（默认 10 秒）上报 `heartbeat`（Unix 秒级时间戳）和 `memory`（进程内存，MB，依赖 `psutil`）。

### 自定义打点

```python
from feapder.utils import metrics

metrics.emit_counter("success", count=1, classify="自定义的监控指标")
```

`key` 对应折线，`count` 对应点数，`classify` 对应看板分组。在 feapder 爬虫中直接调用即可，打点会自动带上 `project` 和 `spider` tag；在其他脚本中使用时，需要自行调用 `metrics.init()` 和 `metrics.close()`。

监控采用模块级单例，同一进程内只支持运行一个爬虫，多个爬虫请分进程运行。同一爬虫在同一进程内顺序重复运行不受影响。

### Grafana 看板

在 Grafana 中添加 InfluxDB 数据源（Query Language 选 Flux），导入 `monitoring/grafana/dashboards/feapder-crawler.json`，即可按“站点、爬虫、主机、时间”查看监控。详细步骤见 [monitoring/grafana/README.md](../monitoring/grafana/README.md)。

## 报警

### 报警等级

```python
WARNING_INTERVAL = 3600  # 相同报警的间隔，防止刷屏；0 表示不去重
WARNING_LEVEL = "INFO"  # 报警级别阈值：INFO / WARNING / ERROR
```

优先级大于等于 `WARNING_LEVEL` 的报警才会发送：

| 级别 | 含义 | 典型场景 |
| --- | --- | --- |
| INFO | 不影响运行的提示 | 爬虫开始/结束、批次完成、下一批次开始、批次可能超时 |
| WARNING | 需要人工介入 | 失败请求过多、成功率过低、获取代理失败、账号登录失败、批次超时及恢复、导出数据失败 |
| ERROR | 爬虫宕机或停滞 | 爬虫停滞、主线程异常退出 |

默认 `INFO`，即全部发送，生产环境建议至少设为 `WARNING`。无法识别的阈值按全量发送，因此旧配置 `WARNING_LEVEL = "DEBUG"` 仍为全量发送。

### 失败数、成功率与导出失败

```python
WARNING_FAILED_COUNT = 1000  # 失败请求数超过该值则报警
WARNING_SUCCESS_RATE = 0.8  # 请求成功率低于该值则报警
WARNING_SUCCESS_RATE_MIN_COUNT = 100  # 成功数与失败数之和达到该值才检查成功率
```

- 导出数据失败：pipeline 累计失败次数超过 `EXPORT_DATA_MAX_FAILED_TIMES`（默认 10）时报警，且只有失败次数相对上次报警有新增时才再次发送。
- Spider、TaskSpider、BatchSpider 的上述报警统一由 `Scheduler.check_task_status()` 每 60 秒检查一次；AirSpider 没有 Scheduler，导出失败报警由 `ItemBuffer` 直接发送。

### 飞书卡片报警

```python
FEISHU_WARNING_URL = ""  # 飞书机器人 webhook
# 报警人：{"open_id": "ou_xxx"} 或 {"user_id": "xxx"}，支持列表，name 为可选备注
FEISHU_WARNING_USER = None
FEISHU_WARNING_ALL = False  # 是否 @所有人
```

报警以卡片消息发送，头部颜色随级别变化（INFO 绿色、WARNING 橙色、ERROR 红色）。`open_id` 与 `user_id` 同时存在时优先使用 `open_id`。
