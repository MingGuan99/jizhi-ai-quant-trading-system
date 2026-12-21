"""配置管理统一入口.

提供两层访问：
  1. 领域配置访问器 — 语义化分组（RiskConfig, MarketDataConfig 等）
  2. 全局配置单例 — get_config() / get_hot_watcher()

以及底层 schema / manager / hot_watcher 的符号重导出.

"""

from __future__ import annotations

import threading
from typing import Any

from my_trader_pkg.common.runtime_paths import hot_config_dir
from my_trader_pkg.configs.audit_config import AuditConfig, audit_config
from my_trader_pkg.configs.execution_config import ExecutionConfig, execution_config
from my_trader_pkg.configs.hot_watcher import HotConfigWatcher
from my_trader_pkg.configs.iceberg_config import IcebergConfig, iceberg_config
from my_trader_pkg.configs.ipc_config import IPCConfig, ipc_config

# Phase 2 S2.1/S2.2: kafka_config / iceberg_config 此前漏加进包级 re-export ——
# 消费方 `from configs import kafka_config` 会绑到**同名子模块**(无 .brokers()/
# .name() 访问器), 调用即 AttributeError(kafka_tap 无兜底直接崩; lakehouse/
# engine_server/audit_kafka_forwarder 被 try/except 静默吞掉→配置路径沦为死代码,
# 整个 Kafka 流总线因 enabled() 必抛而永不启动)。补齐 re-export 收口 D-06 约定。
from my_trader_pkg.configs.kafka_config import KafkaConfig, kafka_config
from my_trader_pkg.configs.manager import ConfigManager, scan_env_prefix

# ── 领域配置访问器 ──
from my_trader_pkg.configs.market_data_config import MarketDataConfig, market_data_config
from my_trader_pkg.configs.risk_config import RiskConfig, risk_config

# ── 底层模块符号 ──
from my_trader_pkg.configs.schema import ConfigSchema, _FieldType

# ── 全局单例 ──
_config_singleton: ConfigManager | None = None
_hot_watcher_singleton: HotConfigWatcher | None = None
_init_lock = threading.Lock()
_hot_init_lock = threading.Lock()


def get_config() -> ConfigManager:
    global _config_singleton
    if _config_singleton is not None:
        return _config_singleton
    with _init_lock:
        if _config_singleton is None:
            _config_singleton = ConfigManager()
            _config_singleton.load_all()
    return _config_singleton


def get_hot_watcher() -> HotConfigWatcher:
    global _hot_watcher_singleton
    if _hot_watcher_singleton is not None:
        return _hot_watcher_singleton
    with _hot_init_lock:
        if _hot_watcher_singleton is None:
            # 读写必须同源（R11-A-6 收敛）: 读侧默认目录与写侧
            # ConfigManager._persist_to_hot 同取 runtime_paths.hot_config_dir()
            # （env MT_HOT_CONFIG_DIR → 缺省 <state_root>/configs/hot）。
            # 历史坑（audit/opus48-20260615, C11/P3）: 两端曾各自内联解析、默认目录不同，
            # set_persist 落盘的 runtime_overrides.yaml 永不被本 watcher 读到；
            # 旧写侧默认还锚在只读代码根（发行态 Program Files）⇒ 写必失败。
            _hot_dir = str(hot_config_dir())
            _hot_watcher_singleton = HotConfigWatcher(hot_dir=_hot_dir)
    return _hot_watcher_singleton


def reset_config() -> None:
    global _config_singleton
    with _init_lock:
        _config_singleton = None


def reset_hot_watcher() -> None:
    global _hot_watcher_singleton
    with _hot_init_lock:
        old = _hot_watcher_singleton
        _hot_watcher_singleton = None
    if old is not None:
        old.stop()


def __getattr__(name: str) -> Any:
    """华鑫行情配置惰性导出。

    单通道发行包会剔除 ``configs/huaxin_md_config.py``；``get_config()`` 等
    共享入口不得在 import 期硬依赖它。``from configs import huaxin_md_config``
    在文件仍在时行为与原来一致。
    """
    if name in {"HuaxinMdConfig", "HuaxinMdPreset", "huaxin_md_config"}:
        import importlib

        hx_mod = importlib.import_module("my_trader_pkg.configs.huaxin_md_config")
        return getattr(hx_mod, name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


__all__ = [
    "AuditConfig",
    "ConfigManager",
    "ConfigSchema",
    "ExecutionConfig",
    "HotConfigWatcher",
    "HuaxinMdConfig",
    "HuaxinMdPreset",
    "IPCConfig",
    "IcebergConfig",
    "KafkaConfig",
    "MarketDataConfig",
    "RiskConfig",
    "_FieldType",
    "audit_config",
    "execution_config",
    "get_config",
    "get_hot_watcher",
    "huaxin_md_config",
    "iceberg_config",
    "ipc_config",
    "kafka_config",
    "market_data_config",
    "reset_config",
    "reset_hot_watcher",
    "risk_config",
    "scan_env_prefix",
]
