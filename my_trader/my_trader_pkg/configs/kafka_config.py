"""Kafka / Redpanda 配置访问器 (Phase 2 S2.1, 2026-05-15).

承载 ``KafkaEventTap`` 与 ``audit_kafka_forwarder`` 共享的配置:
- ``kafka.enabled``        总开关 (默认关)
- ``kafka.brokers``        bootstrap 地址 (例: ``127.0.0.1:19092``)
- ``kafka.topic_prefix``   多租户/灰度环境前缀
- ``kafka.dlq_dir``        broker 不可达时的本地兜底目录
- ``kafka.tap_queue_size`` tap 内部 asyncio.Queue 容量
- ``kafka.send_timeout_ms`` producer send 超时
- ``kafka.linger_ms``      producer 攒批延迟

Schema 定义见 ``configs/schema.py``.
"""

from __future__ import annotations

from ._accessor import current_config as _get_config


class KafkaConfig:
    """Kafka/Redpanda 配置 (类型化便捷访问器)."""

    @staticmethod
    def enabled() -> bool:
        return _get_config().get_bool("kafka.enabled", False)

    @staticmethod
    def brokers() -> str:
        return _get_config().get_str("kafka.brokers", "127.0.0.1:19092")

    @staticmethod
    def topic_prefix() -> str:
        return _get_config().get_str("kafka.topic_prefix", "")

    @staticmethod
    def dlq_dir() -> str:
        return _get_config().get_str("kafka.dlq_dir", "logs/kafka_dlq")

    @staticmethod
    def tap_queue_size() -> int:
        return max(64, _get_config().get_int("kafka.tap_queue_size", 8192))

    @staticmethod
    def send_timeout_ms() -> int:
        return max(100, _get_config().get_int("kafka.send_timeout_ms", 2000))

    @staticmethod
    def linger_ms() -> int:
        return max(0, _get_config().get_int("kafka.linger_ms", 20))


kafka_config = KafkaConfig()
