"""配置管理领域访问器 —— 市场行情配置 (D-06 收敛, 2026-05-07)

从 ``ConfigManager`` God Object 中提取行情相关配置的便捷类型化访问接口.
所有方法委托 ``config_manager.get_config()`` (单例), 不做额外缓存,
以保证热配置即时生效.
"""

from __future__ import annotations

from ._accessor import current_config as _get_config


class MarketDataConfig:
    """行情数据订阅配置 (类型化便捷访问器)."""

    @staticmethod
    def subscription_incremental() -> int:
        return _get_config().get_int("market_data.subscription_incremental", 50)

    @staticmethod
    def reconnect_batch_size() -> int:
        return _get_config().get_int("market_data.reconnect_batch_size", 100)

    @staticmethod
    def hours_ahead_check() -> int:
        return _get_config().get_int("market_data.hours_ahead_check", 2)

    @staticmethod
    def dual_md_mode() -> bool:
        return _get_config().get_bool("market_data.dual_md_mode", False)

    @staticmethod
    def max_instruments() -> int:
        return _get_config().get_int("market_data.max_instruments", 500)

    @staticmethod
    def subscribe_batch_size() -> int:
        return _get_config().get_int("market_data.subscribe_batch_size", 50)

    @staticmethod
    def reconnect_max_attempts() -> int:
        return _get_config().get_int("market_data.reconnect_max_attempts", 0)

    @staticmethod
    def reconnect_base_delay() -> float:
        return _get_config().get_float("market_data.reconnect_base_delay", 3.0)

    @staticmethod
    def reconnect_max_delay() -> float:
        return _get_config().get_float("market_data.reconnect_max_delay", 60.0)

    @staticmethod
    def reconnect_jitter() -> float:
        return _get_config().get_float("market_data.reconnect_jitter", 2.0)

    @staticmethod
    def subscribe_timeout() -> float:
        return _get_config().get_float("market_data.subscribe_timeout", 5.0)

    @staticmethod
    def heartbeat_interval() -> float:
        return _get_config().get_float("market_data.heartbeat_interval", 10.0)

    @staticmethod
    def data_stream_check_interval() -> float:
        return _get_config().get_float("market_data.data_stream_monitor_interval", 10.0)

    @staticmethod
    def data_stream_stall_seconds() -> float:
        return _get_config().get_float("market_data.data_stream_timeout", 30.0)

    @staticmethod
    def degrade_trigger_errors() -> int:
        return _get_config().get_int("market_data.degrade_trigger_errors", 5)

    @staticmethod
    def degrade_recovery_seconds() -> float:
        return _get_config().get_float("market_data.degrade_recovery_seconds", 60.0)

    @staticmethod
    def degrade_downsample_factor() -> int:
        return _get_config().get_int("market_data.degrade_downsample_factor", 10)

    @staticmethod
    def quote_cache_max_age_seconds() -> float:
        return _get_config().get_float("market_data.quote_cache.max_age_seconds", 300.0)

    @staticmethod
    def quote_cache_max_size() -> int:
        return _get_config().get_int("market_data.quote_cache.max_size", 5000)

    @staticmethod
    def timestamp_check_enabled() -> bool:
        return _get_config().get_bool("market_data.timestamp_check.enabled", True)

    @staticmethod
    def timestamp_warn_ns() -> int:
        return _get_config().get_int("market_data.timestamp_check.warn_ns", -1_000_000_000)

    @staticmethod
    def timestamp_reject_ns() -> int:
        return _get_config().get_int("market_data.timestamp_check.reject_ns", -5_000_000_000)

    @staticmethod
    def quote_fallback_front() -> str:
        return _get_config().get_str("market_data.quote_fallback_front", "")


market_data_config = MarketDataConfig()
