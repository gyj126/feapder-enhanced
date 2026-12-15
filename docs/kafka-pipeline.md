# Kafka 管道

`KafkaPipeline` 基于 `confluent-kafka`，把爬虫数据发送到 Kafka topic。它需要配合 `KafkaItem` 使用：`value` 字段是消息内容，`key` 字段是消息 key。

Pipeline 的通用用法（内置管道、自定义管道）见[官方文档](https://feapder.com/#/source_code/pipeline)。

## 安装

```bash
uv add "feapder-enhanced[kafka]"
```

## 配置

在 `setting.py` 中配置并启用：

```python
# broker 地址，支持环境变量 KAFKA_BOOTSTRAP_SERVERS
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
# confluent-kafka Producer 额外配置，如 {"acks": "all", "retries": 3}
KAFKA_PRODUCER_CONFIG = {}
# flush 超时时间（秒），支持环境变量 KAFKA_FLUSH_TIMEOUT
KAFKA_FLUSH_TIMEOUT = 10

ITEM_PIPELINES = [
    "feapder.pipelines.kafka_pipeline.KafkaPipeline",
]
```

## 创建 KafkaItem

`feapder create -i` 创建 KafkaItem 时不需要数据库连接，选择“KafkaItem”并传入 topic 名称即可：

```bash
uv run feapder create -i spider_data_topic
```

生成器保留 `__topic_name__` 的原始拼写。含点号、连字符、大写字母、数字开头、关键字或超长的名称会转换为合法模块名，并附加摘要。请以实际文件名为准。投递时区分大小写，例如 `news` 和 `NEWS` 会分别发送。

旧代码中的 `KafkaItem(message=payload)` 请改用 `KafkaItem(value=payload)`。只给 `message` 将报错，显式传入 `value=None` 仍会序列化为 JSON 的 `null`。

生成的 `spider_data_topic_item.py`：

```python
from feapder import KafkaItem


class SpiderDataTopicItem(KafkaItem):
    __topic_name__ = "spider_data_topic"

    def __init__(self, *args, **kwargs):
        super().__init__(**kwargs)
```

## 使用 KafkaItem

```python
from items.spider_data_topic_item import SpiderDataTopicItem


def parse(self, request, response):
    item = SpiderDataTopicItem()
    item.value = {
        "url": response.url,
        "title": response.xpath("//title/text()").extract_first(),
    }
    item.key = "custom_key"  # 可选，用于 Kafka 分区路由
    yield item
```

- `value`：消息内容，支持 dict（自动 JSON 序列化）、str、bytes。
- `key`：消息 key，可选，用于分区路由。
- `__topic_name__`：对应的 Kafka topic 名称，不声明时由类名推导（`SpiderDataTopicItem` 对应 `spider_data_topic`）。也可以在实例上设置 `item.topic_name = "xxx"`。KafkaItem 不支持数据库概念的 `__table_name__`，声明时会抛出 `TypeError`。
