"""Kafka 数据导出 pipeline。

Created on 2026-04-10
"""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any

from feapder import _scope
from feapder.pipelines import BasePipeline
from feapder.utils.log import log

if TYPE_CHECKING:
    from confluent_kafka import KafkaError, Message, Producer


class KafkaPipeline(BasePipeline):
    """基于 confluent-kafka 的数据导出 pipeline。

    将爬虫数据发送到 KafkaItem 的 ``__topic_name__`` 对应的 topic。参数名 ``table``
    沿用 BasePipeline 的签名，传入的值即 topic 名称。
    """

    def __init__(self) -> None:
        """初始化，Producer 在首次使用时创建。"""
        self._producer: Producer | None = None
        self._failed_count = 0

    @property
    def producer(self) -> Producer:
        """懒加载的 Kafka Producer，配置读取 setting。"""
        if not self._producer:
            from confluent_kafka import Producer

            config = {
                "bootstrap.servers": _scope.current().KAFKA_BOOTSTRAP_SERVERS,
                **_scope.current().KAFKA_PRODUCER_CONFIG,
            }
            self._producer = Producer(config)

        return self._producer

    def delivery_callback(self, err: KafkaError | None, msg: Message) -> None:
        """消息投递结果回调，投递失败时计数并记录日志。

        Args:
            err: 投递错误，成功时为 None。
            msg: 投递的消息。
        """
        if err is not None:
            self._failed_count += 1
            log.error("Kafka消息投递失败, topic: %s, error: %s", msg.topic(), err)

    def save_items(self, table: str, items: list[dict[str, Any]]) -> bool:
        """保存数据到 Kafka。

        Args:
            table: topic 名称。
            items: KafkaItem 序列化后的数据，[{"value": ..., "key": ...}, ...]。

        Returns:
            是否保存成功。若为 False，不会将本批数据入到去重库，以便再次入库。
        """
        if not items:
            return True
        if any("message" in item and "value" not in item for item in items):
            raise ValueError("旧 Kafka 消息必须将 message 迁移为 value")

        self._failed_count = 0

        try:
            for item in items:
                value = item["value"]
                key = item.get("key")

                if isinstance(value, str):
                    value = value.encode("utf-8")
                elif not isinstance(value, bytes):
                    value = json.dumps(value, ensure_ascii=False).encode("utf-8")

                key = key.encode("utf-8") if isinstance(key, str) else key

                self.producer.produce(
                    topic=table, value=value, key=key, callback=self.delivery_callback
                )
                self.producer.poll(0)

            remain_count = self.producer.flush(
                timeout=_scope.current().KAFKA_FLUSH_TIMEOUT
            )

            datas_size = len(items)
            failed_count = self._failed_count + remain_count

            if failed_count == 0:
                log.info("共导出 %s 条数据 到 Kafka topic: %s", datas_size, table)
            else:
                success_count = max(datas_size - failed_count, 0)
                log.error(
                    (
                        "导出 %s 条数据到 Kafka topic: %s, 成功 %s 条, 失败 %s "
                        "条(回调失败 %s 条, flush后剩余 %s 条未投递)"
                    ),
                    datas_size,
                    table,
                    success_count,
                    failed_count,
                    self._failed_count,
                    remain_count,
                )

            return failed_count == 0

        except Exception as e:
            log.exception(e)
            return False

    def update_items(
        self,
        table: str,
        items: list[dict[str, Any]],
        update_keys: list[str] | tuple[str, ...] | None = (),
    ) -> bool:
        """更新数据。

        Kafka 无更新语义，复用 save_items 逻辑，将数据重新发送到对应 topic。

        Args:
            table: topic 名称。
            items: 数据，[{},{},...]。
            update_keys: 更新的字段，Kafka 场景下未使用。

        Returns:
            是否保存成功。若为 False，不会将本批数据入到去重库，以便再次入库。
        """
        return self.save_items(table, items)

    def close(self) -> None:
        """刷新未投递的消息并释放 Producer。"""
        if self._producer:
            self._producer.flush(timeout=_scope.current().KAFKA_FLUSH_TIMEOUT)
            self._producer = None
            log.info("Kafka Producer已关闭")
