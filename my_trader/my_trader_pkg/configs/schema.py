"""统一配置 Schema —— 所有系统配置键的权威定义.

从原 ``config_manager.py`` 中提取,职责单一: 定义配置键名、类型、
默认值、环境变量名、YAML 路径.

"""

from __future__ import annotations

import math
from collections.abc import Mapping
from typing import Any

# ENG-008（2026-08-16）：xtquant 默认账户 id 单源收敛 —— 与 node_builder /
# run_hft_engine 同源（env_utils.DEFAULT_XTQUANT_ACCOUNT_ID），schema 快照
# 默认值不再写死字面量（任一侧改动即静默漂移）。env_utils 对 configs 仅
# 延迟导入，无循环依赖。
from my_trader_pkg.env_utils import DEFAULT_XTQUANT_ACCOUNT_ID

from .commission import (
    DEFAULT_COMMISSION_RATE,
    DEFAULT_MIN_COMMISSION,
)


class _FieldType:
    INT = "int"
    FLOAT = "float"
    DECIMAL = "decimal"
    BOOL = "bool"
    STR = "str"


class ConfigSchema:
    """配置键定义：键名 → (类型, 默认值, 环境变量名, YAML路径, YAML文件名)"""

    FIELDS: dict[str, tuple[str, Any, str, str | None, str | None]] = {
        "execution.max_self_trade_pending": (
            _FieldType.INT,
            3,
            "MT_EXECUTION_MAX_SELF_TRADE_PENDING",
            "execution.max_self_trade_pending",
            "engine.yaml",
        ),
        "execution.max_cross_self_trade_pending": (
            _FieldType.INT,
            5,
            "MT_EXECUTION_MAX_CROSS_SELF_TRADE_PENDING",
            "execution.max_cross_self_trade_pending",
            "engine.yaml",
        ),
        "execution.pending_cleanup_interval": (
            _FieldType.FLOAT,
            30.0,
            "MT_EXECUTION_PENDING_CLEANUP_INTERVAL",
            "execution.pending_cleanup_interval",
            "engine.yaml",
        ),
        "execution.metadata_clean_interval": (
            _FieldType.INT,
            200,
            "MT_EXECUTION_METADATA_CLEAN_INTERVAL",
            None,
            None,
        ),
        "execution.cached_stale_timeout": (
            _FieldType.INT,
            300,
            "MT_EXECUTION_CACHED_STALE_TIMEOUT",
            None,
            None,
        ),
        "execution.max_order_ref": (
            _FieldType.INT,
            2_000_000_000,
            "MT_EXECUTION_MAX_ORDER_REF",
            None,
            None,
        ),
        # 审计修复(audit/opus48-20260615, C12/P3): 以下 5 个键被 ExecutionConfig 访问器读取, 但
        # 漏注册进 ConfigSchema → ConfigManager 对未注册键直接 return None、不读 env/yaml, 致其
        # env/yaml 配置被静默忽略、永远回退访问器内硬编码默认。补齐注册收口 D-06"配置走 ConfigManager
        # 单源"。默认值与访问器内硬编码一致。
        "execution.cancel_wait_timeout": (
            _FieldType.FLOAT,
            10.0,
            "MT_EXECUTION_CANCEL_WAIT_TIMEOUT",
            None,
            None,
        ),
        "execution.qry_order_timeout": (
            _FieldType.FLOAT,
            30.0,
            "MT_EXECUTION_QRY_ORDER_TIMEOUT",
            None,
            None,
        ),
        "execution.cancel_replace.enabled": (
            _FieldType.BOOL,
            True,
            "MT_EXECUTION_CANCEL_REPLACE_ENABLED",
            None,
            None,
        ),
        "execution.cancel_replace.timeout": (
            _FieldType.FLOAT,
            15.0,
            "MT_EXECUTION_CANCEL_REPLACE_TIMEOUT",
            None,
            None,
        ),
        "execution.auto_resubmit.enabled": (
            _FieldType.BOOL,
            True,
            "MT_EXECUTION_AUTO_RESUBMIT_ENABLED",
            None,
            None,
        ),
        "execution.commission.rate": (
            _FieldType.FLOAT,
            DEFAULT_COMMISSION_RATE,
            "MT_EXECUTION_COMMISSION_RATE",
            None,
            None,
        ),
        "execution.commission.min": (
            _FieldType.FLOAT,
            DEFAULT_MIN_COMMISSION,
            "MT_EXECUTION_MIN_COMMISSION",
            None,
            None,
        ),
        "market_data.stale_timeout": (
            _FieldType.FLOAT,
            10.0,
            "MT_MARKET_DATA_STALE_TIMEOUT",
            "market_data.stale_timeout",
            "engine.yaml",
        ),
        "market_data.reconnect_base_delay": (
            _FieldType.FLOAT,
            1.0,
            "MT_MARKET_DATA_RECONNECT_BASE_DELAY",
            "market_data.reconnect_base_delay",
            "engine.yaml",
        ),
        "market_data.reconnect_max_delay": (
            _FieldType.FLOAT,
            30.0,
            "MT_MARKET_DATA_RECONNECT_MAX_DELAY",
            "market_data.reconnect_max_delay",
            "engine.yaml",
        ),
        "market_data.reconnect_backoff": (
            _FieldType.FLOAT,
            2.0,
            "MT_MARKET_DATA_RECONNECT_BACKOFF",
            "market_data.reconnect_backoff",
            "engine.yaml",
        ),
        "market_data.reconnect_max_attempts": (
            _FieldType.INT,
            0,
            "MT_MARKET_DATA_RECONNECT_MAX_ATTEMPTS",
            "market_data.reconnect_max_attempts",
            "engine.yaml",
        ),
        "market_data.heartbeat_interval": (
            _FieldType.FLOAT,
            10.0,
            "MT_MARKET_DATA_HEARTBEAT_INTERVAL",
            "market_data.heartbeat_interval",
            "engine.yaml",
        ),
        "market_data.heartbeat_timeout": (
            _FieldType.FLOAT,
            30.0,
            "MT_MARKET_DATA_HEARTBEAT_TIMEOUT",
            "market_data.heartbeat_timeout",
            "engine.yaml",
        ),
        "market_data.data_stream_timeout": (
            _FieldType.FLOAT,
            30.0,
            "MT_MARKET_DATA_STREAM_TIMEOUT",
            "market_data.data_stream_timeout",
            "engine.yaml",
        ),
        "market_data.data_stream_monitor_interval": (
            _FieldType.FLOAT,
            10.0,
            "MT_MARKET_DATA_STREAM_MONITOR_INTERVAL",
            "market_data.data_stream_monitor_interval",
            "engine.yaml",
        ),
        "market_data.dll_health_check_interval": (
            _FieldType.FLOAT,
            5.0,
            "MT_MARKET_DATA_DLL_HEALTH_INTERVAL",
            "market_data.dll_health_check_interval",
            "engine.yaml",
        ),
        "market_data.trading_calendar_check_interval": (
            _FieldType.FLOAT,
            60.0,
            "MT_MARKET_DATA_CALENDAR_CHECK_INTERVAL",
            "market_data.trading_calendar_check_interval",
            "engine.yaml",
        ),
        "market_data.l2_aggregation_group_size": (
            _FieldType.INT,
            2,
            "MT_MARKET_DATA_L2_AGGREGATION_GROUP_SIZE",
            "market_data.l2_aggregation_group_size",
            "engine.yaml",
        ),
        "market_data.quote_cache.max_age_seconds": (
            _FieldType.FLOAT,
            300.0,
            "MT_MARKET_DATA_QUOTE_CACHE_MAX_AGE_SECONDS",
            None,
            None,
        ),
        "market_data.quote_cache.max_quote_age": (
            _FieldType.FLOAT,
            5.0,
            "MT_MARKET_DATA_PRICE_PROTECTION_MAX_QUOTE_AGE",
            None,
            None,
        ),
        "market_data.quote_cache.max_size": (
            _FieldType.INT,
            5000,
            "MT_MARKET_DATA_QUOTE_CACHE_MAX_SIZE",
            None,
            None,
        ),
        "market_data.quote_cache.clean_interval": (
            _FieldType.INT,
            20,
            "MT_MARKET_DATA_QUOTE_CACHE_CLEAN_INTERVAL",
            None,
            None,
        ),
        "market_data.dual_md_mode": (_FieldType.BOOL, False, "HX_DUAL_MD_MODE", None, None),
        "market_data.timestamp_check.enabled": (
            _FieldType.BOOL,
            True,
            "MT_MARKET_DATA_TS_CHECK",
            None,
            None,
        ),
        "market_data.timestamp_check.warn_ns": (
            _FieldType.INT,
            -1_000_000_000,
            "MT_MARKET_DATA_TS_WARN_NS",
            None,
            None,
        ),
        "market_data.timestamp_check.reject_ns": (
            _FieldType.INT,
            -5_000_000_000,
            "MT_MARKET_DATA_TS_REJECT_NS",
            None,
            None,
        ),
        "market_data.quote_fallback_front": (
            _FieldType.STR,
            "",
            "MT_MARKET_DATA_QUOTE_FALLBACK_FRONT",
            None,
            None,
        ),
        "market_data.subscription_incremental": (
            _FieldType.INT,
            50,
            "MT_MARKET_DATA_SUB_INCR",
            "market_data.subscription_incremental",
            "engine.yaml",
        ),
        "market_data.reconnect_batch_size": (
            _FieldType.INT,
            100,
            "MT_MARKET_DATA_RECONNECT_BATCH",
            "market_data.reconnect_batch_size",
            "engine.yaml",
        ),
        "market_data.hours_ahead_check": (
            _FieldType.INT,
            2,
            "MT_MARKET_DATA_HOURS_AHEAD",
            "market_data.hours_ahead_check",
            "engine.yaml",
        ),
        "market_data.max_instruments": (
            _FieldType.INT,
            500,
            "MT_MARKET_DATA_MAX_INSTRUMENTS",
            "market_data.max_instruments",
            "engine.yaml",
        ),
        "market_data.subscribe_batch_size": (
            _FieldType.INT,
            50,
            "MT_MARKET_DATA_SUBSCRIBE_BATCH",
            "market_data.subscribe_batch_size",
            "engine.yaml",
        ),
        "market_data.reconnect_jitter": (
            _FieldType.FLOAT,
            2.0,
            "MT_MARKET_DATA_RECONNECT_JITTER",
            "market_data.reconnect_jitter",
            "engine.yaml",
        ),
        "market_data.subscribe_timeout": (
            _FieldType.FLOAT,
            5.0,
            "MT_MARKET_DATA_SUBSCRIBE_TIMEOUT",
            "market_data.subscribe_timeout",
            "engine.yaml",
        ),
        "market_data.degrade_trigger_errors": (
            _FieldType.INT,
            5,
            "MT_MARKET_DATA_DEGRADE_TRIGGER",
            "market_data.degrade_trigger_errors",
            "engine.yaml",
        ),
        "market_data.degrade_recovery_seconds": (
            _FieldType.FLOAT,
            60.0,
            "MT_MARKET_DATA_DEGRADE_RECOVERY",
            "market_data.degrade_recovery_seconds",
            "engine.yaml",
        ),
        "market_data.degrade_downsample_factor": (
            _FieldType.INT,
            10,
            "MT_MARKET_DATA_DEGRADE_DOWNSAMPLE",
            "market_data.degrade_downsample_factor",
            "engine.yaml",
        ),
        "risk.bypass": (_FieldType.BOOL, False, "MT_RISK_BYPASS", None, None),
        "risk.max_order_submit_rate": (
            _FieldType.STR,
            "10/00:00:01",
            "MT_RISK_MAX_ORDER_SUBMIT_RATE",
            None,
            None,
        ),
        "risk.max_order_modify_rate": (
            _FieldType.STR,
            "5/00:00:01",
            "MT_RISK_MAX_ORDER_MODIFY_RATE",
            None,
            None,
        ),
        # A-10 收敛 (2026-05-09): schema 默认值与 configs/risk.yaml 对齐.
        # 旧默认 100000 (10w) 与 yaml 1000w 相差 100 倍, yaml 缺失时大单会被误拒;
        # max_price_deviation 同理 (yaml=5%, 旧 schema=10%, 偏差 2 倍).
        # 单源 = yaml; schema 默认仅在 yaml/env 都缺失时兜底, 与生产意图一致.
        "risk.max_notional_per_order": (
            _FieldType.FLOAT,
            10_000_000.0,
            "MT_RISK_MAX_NOTIONAL_PER_ORDER",
            "order.max_order_value",
            "risk.yaml",
        ),
        "risk.min_order_value": (
            _FieldType.FLOAT,
            100.0,
            "MT_RISK_MIN_ORDER_VALUE",
            "order.min_order_value",
            "risk.yaml",
        ),
        "risk.price_protection.enabled": (
            _FieldType.BOOL,
            True,
            "MT_RISK_PRICE_PROTECTION_ENABLED",
            None,
            None,
        ),
        "risk.price_protection.max_deviation_pct": (
            _FieldType.FLOAT,
            5.0,
            "MT_RISK_PRICE_MAX_DEVIATION_PCT",
            "order.max_price_deviation_pct",
            "risk.yaml",
        ),
        "risk.price_protection.market_order_limit_threshold": (
            _FieldType.BOOL,
            True,
            "MT_RISK_MARKET_ORDER_LIMIT_ENABLED",
            "order.market_order_limit_threshold",
            "risk.yaml",
        ),
        "risk.position_limits.enabled": (
            _FieldType.BOOL,
            True,
            "MT_RISK_POSITION_LIMITS_ENABLED",
            None,
            None,
        ),
        "risk.position_limits.max_position_qty": (
            _FieldType.INT,
            10000,
            "MT_RISK_MAX_POSITION",
            "per_instrument.max_position_quantity",
            "risk.yaml",
        ),
        "risk.position_limits.max_position_value": (
            _FieldType.DECIMAL,
            "500000",
            "MT_RISK_MAX_NOTIONAL_PER_INST",
            "per_instrument.max_position_value",
            "risk.yaml",
        ),
        "risk.position_limits.max_total_notional": (
            _FieldType.DECIMAL,
            "20000000",
            "MT_RISK_MAX_TOTAL_NOTIONAL",
            None,
            None,
        ),
        "risk.position_limits.max_open_orders_per_inst": (
            _FieldType.INT,
            3,
            "MT_RISK_MAX_OPEN_ORDERS_PER_INST",
            None,
            None,
        ),
        "risk.position_limits.max_daily_trades": (
            _FieldType.INT,
            200,
            "MT_RISK_MAX_DAILY_TRADES",
            "per_instrument.max_daily_trades",
            "risk.yaml",
        ),
        "risk.daily_loss.enabled": (
            _FieldType.BOOL,
            True,
            "MT_RISK_DAILY_LOSS_ENABLED",
            None,
            None,
        ),
        "risk.daily_loss.max_daily_loss": (
            _FieldType.DECIMAL,
            "50000",
            "MT_RISK_MAX_DAILY_LOSS",
            "daily_loss.max_daily_loss",
            "risk.yaml",
        ),
        "risk.daily_loss.max_daily_loss_pct": (
            _FieldType.FLOAT,
            5.0,
            "MT_RISK_MAX_DAILY_LOSS_PCT",
            None,
            None,
        ),
        # R8-C-2（2026-09-21）: 按账户覆盖日内最大亏损。JSON 字符串
        # {"a247": 3000.0}; 未列出的账户回落 risk.daily_loss.max_daily_loss。
        # 消费方 engine_assembly.wire_multi_account_guards（每户一份 DailyLossGuard）。
        # 解析失败语义 = 告警 + 回落全局（hx_risk_engine_config._load_json_config 同族），
        # 故本字段只做 STR 透传，结构化/值域校验在消费方完成。
        "risk.daily_loss.max_daily_loss_by_account": (
            _FieldType.STR,
            "",
            "MT_RISK_MAX_DAILY_LOSS_BY_ACCOUNT",
            None,
            None,
        ),
        "risk.daily_loss.auto_stop": (
            _FieldType.BOOL,
            True,
            "MT_RISK_DAILY_LOSS_AUTO_STOP",
            "daily_loss.auto_stop",
            "risk.yaml",
        ),
        "risk.daily_loss.alert_pct": (
            _FieldType.FLOAT,
            80.0,
            "MT_RISK_DAILY_LOSS_ALERT_PCT",
            None,
            None,
        ),
        "risk.circuit_breaker.enabled": (
            _FieldType.BOOL,
            True,
            "MT_RISK_CIRCUIT_BREAKER_ENABLED",
            None,
            None,
        ),
        "risk.circuit_breaker.failure_window_seconds": (
            _FieldType.FLOAT,
            60.0,
            "MT_RISK_CB_FAILURE_WINDOW_SEC",
            "circuit_breaker.failure_window",
            "risk.yaml",
        ),
        "risk.circuit_breaker.failure_threshold": (
            _FieldType.INT,
            5,
            "MT_RISK_CB_FAILURE_THRESHOLD",
            "circuit_breaker.failure_threshold",
            "risk.yaml",
        ),
        "risk.circuit_breaker.min_samples": (
            _FieldType.INT,
            5,
            "MT_RISK_CB_MIN_SAMPLES",
            "circuit_breaker.min_sample_size",
            "risk.yaml",
        ),
        "risk.circuit_breaker.failure_rate_threshold": (
            _FieldType.FLOAT,
            0.50,
            "MT_RISK_CB_FAILURE_RATE_THRESHOLD",
            "circuit_breaker.failure_rate_threshold",
            "risk.yaml",
        ),
        "risk.circuit_breaker.open_duration_seconds": (
            _FieldType.FLOAT,
            10.0,
            "MT_RISK_CB_OPEN_DURATION_SEC",
            "circuit_breaker.recovery_timeout",
            "risk.yaml",
        ),
        "risk.circuit_breaker.half_open_max_probes": (
            _FieldType.INT,
            3,
            "MT_RISK_CB_HALF_OPEN_MAX_PROBES",
            "circuit_breaker.half_open_max_attempts",
            "risk.yaml",
        ),
        "risk.circuit_breaker.clean_interval": (
            _FieldType.FLOAT,
            10.0,
            "MT_RISK_CB_CLEAN_INTERVAL",
            None,
            None,
        ),
        "risk.circuit_breaker.half_open_success_threshold": (
            _FieldType.INT,
            3,
            "MT_RISK_CB_HALF_OPEN_SUCCESS_THRESHOLD",
            "circuit_breaker.half_open_success_threshold",
            "risk.yaml",
        ),
        "risk.circuit_breaker.require_per_account": (
            _FieldType.BOOL,
            False,
            "MT_RISK_REQUIRE_PER_ACCOUNT_CB",
            None,
            None,
        ),
        "risk.fat_finger.enabled": (
            _FieldType.BOOL,
            True,
            "MT_RISK_FAT_FINGER_ENABLED",
            None,
            None,
        ),
        "risk.fat_finger.multiplier": (
            _FieldType.FLOAT,
            10.0,
            "MT_RISK_FAT_FINGER_MULTIPLIER",
            None,
            None,
        ),
        "risk.fat_finger.min_samples": (
            _FieldType.INT,
            5,
            "MT_RISK_FAT_FINGER_MIN_SAMPLES",
            None,
            None,
        ),
        "risk.fat_finger.window_size": (
            _FieldType.INT,
            20,
            "MT_RISK_FAT_FINGER_WINDOW",
            None,
            None,
        ),
        "risk.fat_finger.abs_max_qty": (
            _FieldType.FLOAT,
            1000000.0,
            "MT_RISK_FAT_FINGER_ABS_MAX_QTY",
            None,
            None,
        ),
        "risk.fat_finger.max_notional": (
            _FieldType.FLOAT,
            50000.0,
            "MT_RISK_FAT_FINGER_MAX_NOTIONAL",
            None,
            None,
        ),
        "risk.fat_finger.max_nav_ratio": (
            _FieldType.FLOAT,
            0.10,
            "MT_RISK_FAT_FINGER_MAX_NAV_RATIO",
            None,
            None,
        ),
        "risk.fat_finger.strict_on_insufficient": (
            _FieldType.BOOL,
            True,
            "MT_RISK_FAT_FINGER_STRICT_ON_INSUFFICIENT",
            None,
            None,
        ),
        "risk.engine_position.enabled": (
            _FieldType.BOOL,
            True,
            "MT_RISK_ENGINE_POSITION_ENABLED",
            None,
            None,
        ),
        "risk.engine_position.max_position": (
            _FieldType.INT,
            0,
            "MT_RISK_ENGINE_MAX_POSITION",
            None,
            None,
        ),
        "risk.engine_position.max_pct": (
            _FieldType.FLOAT,
            0.30,
            "MT_RISK_ENGINE_POSITION_MAX_PCT",
            None,
            None,
        ),
        "risk.engine_position.t_plus_1_enabled": (
            _FieldType.BOOL,
            True,
            "MT_RISK_T_PLUS_1_ENABLED",
            None,
            None,
        ),
        "risk.net_exposure.enabled": (
            _FieldType.BOOL,
            True,
            "MT_RISK_NET_EXPOSURE_ENABLED",
            None,
            None,
        ),
        "risk.net_exposure.max": (
            _FieldType.DECIMAL,
            "5000000",
            "MT_RISK_MAX_NET_EXPOSURE",
            None,
            None,
        ),
        "risk.net_exposure.max_pct": (
            _FieldType.FLOAT,
            0.95,
            "MT_RISK_NET_EXPOSURE_MAX_PCT",
            None,
            None,
        ),
        "risk.net_exposure.max_gross": (
            _FieldType.DECIMAL,
            "10000000",
            "MT_RISK_MAX_GROSS_EXPOSURE",
            None,
            None,
        ),
        "risk.net_exposure.max_drawdown_pct": (
            _FieldType.FLOAT,
            10.0,
            "MT_RISK_MAX_DRAWDOWN_PCT",
            None,
            None,
        ),
        "risk.net_exposure.max_drawdown_abs": (
            _FieldType.DECIMAL,
            "0",
            "MT_RISK_MAX_DRAWDOWN_ABS",
            None,
            None,
        ),
        "risk.net_exposure.max_sector_pct": (
            _FieldType.FLOAT,
            30.0,
            "MT_RISK_MAX_SECTOR_EXPOSURE",
            None,
            None,
        ),
        "risk.rule_engine.enabled": (
            _FieldType.BOOL,
            True,
            "MT_RISK_RULE_ENGINE_ENABLED",
            "risk_rule_engine.enabled",
            "risk.yaml",
        ),
        "risk.rule_engine.rules_path": (
            _FieldType.STR,
            "",
            "MT_RISK_RULES_PATH",
            "risk_rule_engine.rules_path",
            "risk.yaml",
        ),
        "risk.global.enabled": (_FieldType.BOOL, True, "MT_RISK_CHECK_ENABLED", None, None),
        "risk.global.self_trade_prevention": (
            _FieldType.BOOL,
            True,
            "MT_RISK_SELF_TRADE_PREVENTION_ENABLED",
            None,
            None,
        ),
        "risk.global.kill_switch": (
            _FieldType.BOOL,
            True,
            "MT_RISK_KILL_SWITCH_ENABLED",
            None,
            None,
        ),
        "risk.global.emergency_stop_timeout": (
            _FieldType.FLOAT,
            1.0,
            "MT_RISK_EMERGENCY_STOP_TIMEOUT_SEC",
            None,
            None,
        ),
        "risk.global.emergency_stop_strategy_timeout": (
            _FieldType.FLOAT,
            0.5,
            "MT_RISK_EMERGENCY_STOP_STRATEGY_TIMEOUT_SEC",
            None,
            None,
        ),
        "risk.global.emergency_cancel_strategy_timeout": (
            _FieldType.FLOAT,
            0.5,
            "MT_RISK_EMERGENCY_CANCEL_STRATEGY_TIMEOUT_SEC",
            None,
            None,
        ),
        "risk.global.emergency_cancel_all_timeout": (
            _FieldType.FLOAT,
            0.5,
            "MT_RISK_EMERGENCY_CANCEL_ALL_TIMEOUT_SEC",
            None,
            None,
        ),
        # enabled 开启时，to_nt_live_risk_config() 将每秒提交/撤单值映射为
        # NT max_order_submit_rate / max_order_modify_rate；这三个键已有执行点。
        # burst_size 仍无消费者，不是 NT LiveRiskEngineConfig 字段；
        # 仅该键保留在 configs/dead_config_registry.toml，由 dead_config_probe.py 告警。
        "risk.order_rate.enabled": (
            _FieldType.BOOL,
            False,
            "MT_RISK_ORDER_RATE_LIMITS_ENABLED",
            None,
            None,
        ),
        "risk.order_rate.max_orders_per_second": (
            _FieldType.INT,
            10,
            "MT_RISK_MAX_ORDERS_PER_SEC",
            None,
            None,
        ),
        "risk.order_rate.max_cancels_per_second": (
            _FieldType.INT,
            20,
            "MT_RISK_MAX_CANCELS_PER_SEC",
            None,
            None,
        ),
        "risk.order_rate.burst_size": (
            _FieldType.INT,
            3,
            "MT_RISK_ORDER_RATE_BURST_SIZE",
            None,
            None,
        ),
        "risk.compliance.enabled": (
            _FieldType.BOOL,
            True,
            "MT_RISK_COMPLIANCE_ENABLED",
            None,
            None,
        ),
        "risk.investment_restrictions.enabled": (
            _FieldType.BOOL,
            True,
            "MT_RISK_INVESTMENT_RESTRICTIONS_ENABLED",
            "investment_restrictions.enabled",
            "risk.yaml",
        ),
        "risk.compliance.max_single_concentration": (
            _FieldType.FLOAT,
            10.0,
            "MT_RISK_MAX_SINGLE_CONCENTRATION",
            "compliance_limits.max_single_concentration",
            "risk.yaml",
        ),
        "risk.compliance.max_industry_concentration": (
            _FieldType.FLOAT,
            30.0,
            "MT_RISK_MAX_INDUSTRY_CONCENTRATION",
            "compliance_limits.max_industry_concentration",
            "risk.yaml",
        ),
        "risk.compliance.max_issuer_concentration": (
            _FieldType.FLOAT,
            15.0,
            "MT_RISK_MAX_ISSUER_CONCENTRATION",
            "compliance_limits.max_issuer_concentration",
            "risk.yaml",
        ),
        "risk.compliance.max_illiquid_ratio": (
            _FieldType.FLOAT,
            20.0,
            "MT_RISK_MAX_ILLIQUID_RATIO",
            "compliance_limits.max_illiquid_ratio",
            "risk.yaml",
        ),
        "risk.compliance.warning_threshold": (
            _FieldType.FLOAT,
            80.0,
            "MT_RISK_COMPLIANCE_WARNING_THRESHOLD",
            "compliance_limits.warning_threshold",
            "risk.yaml",
        ),
        "risk.guard_enabled": (_FieldType.BOOL, True, "MT_RISK_GUARD_ENABLED", None, None),
        "risk.sector.default_max_pct": (
            _FieldType.FLOAT,
            0.30,
            "MT_RISK_SECTOR_DEFAULT_MAX",
            None,
            None,
        ),
        "risk.liquidity.enabled": (
            # audit 2026-08-15（D 组预审 D-1）：流动性 guard 门控。默认 False ——
            # LiquidityRiskMonitor 无生产喂数方（update_quote/update_trade 仅 paper
            # 仿真路径调用），无条件注册会导致实盘每笔订单被 fail-closed 全拒。
            # 启用前必须先完成喂数接线（tick_diff_suppressor.set_liquidity_monitor
            # 钩子已预留），否则启用即全拒。
            _FieldType.BOOL,
            False,
            "MT_LIQUIDITY_ENABLED",
            None,
            None,
        ),
        "risk.liquidity.min_daily_volume": (
            _FieldType.FLOAT,
            100_000.0,
            "MT_RISK_LIQUIDITY_MIN_VOLUME",
            "liquidity_risk.min_daily_volume",
            "risk.yaml",
        ),
        "risk.liquidity.max_spread_bps": (
            _FieldType.FLOAT,
            200.0,
            "MT_RISK_LIQUIDITY_MAX_SPREAD_BPS",
            "liquidity_risk.max_spread_bps",
            "risk.yaml",
        ),
        "risk.liquidity.max_amihud": (
            _FieldType.FLOAT,
            0.01,
            "MT_RISK_LIQUIDITY_MAX_AMIHUD",
            "liquidity_risk.max_amihud",
            "risk.yaml",
        ),
        "risk.liquidity.max_impact_bps": (
            _FieldType.FLOAT,
            50.0,
            "MT_RISK_LIQUIDITY_MAX_IMPACT_BPS",
            "liquidity_risk.max_impact_bps",
            "risk.yaml",
        ),
        "risk.liquidity.lcr_min": (
            _FieldType.FLOAT,
            1.0,
            "MT_RISK_LIQUIDITY_LCR_MIN",
            "liquidity_risk.lcr_min",
            "risk.yaml",
        ),
        "risk.liquidity.window": (
            _FieldType.INT,
            20,
            "MT_RISK_LIQUIDITY_WINDOW",
            "liquidity_risk.window",
            "risk.yaml",
        ),
        "risk.liquidity.max_staleness_sec": (
            # 第八轮 G2 设计缺失补齐 (2026-09-06): 流动性数据陈旧闸 ——
            # check_can_open 对距最近真实喂数超此秒数的标的按无数据 fail-closed 拒单。
            _FieldType.FLOAT,
            300.0,
            "MT_LIQUIDITY_MAX_STALENESS_SEC",
            None,
            None,
        ),
        "risk.analytics.mc_simulations": (
            _FieldType.INT,
            10_000,
            "MT_RISK_MC_SIMULATIONS",
            None,
            None,
        ),
        "degradation.enabled": (
            _FieldType.BOOL,
            True,
            "MT_DEGRADATION_ENABLED",
            "degradation.enabled",
            "engine.yaml",
        ),
        "degradation.threshold_level1": (
            _FieldType.FLOAT,
            0.70,
            "MT_DEGRADATION_THRESHOLD_L1",
            "degradation.level1",
            "engine.yaml",
        ),
        "degradation.threshold_level2": (
            _FieldType.FLOAT,
            0.85,
            "MT_DEGRADATION_THRESHOLD_L2",
            "degradation.level2",
            "engine.yaml",
        ),
        "degradation.threshold_level3": (
            _FieldType.FLOAT,
            0.95,
            "MT_DEGRADATION_THRESHOLD_L3",
            "degradation.level3",
            "engine.yaml",
        ),
        "degradation.recovery_threshold": (
            _FieldType.FLOAT,
            0.50,
            "MT_DEGRADATION_RECOVERY_THRESHOLD",
            "degradation.recovery_threshold",
            "engine.yaml",
        ),
        "degradation.check_interval": (
            _FieldType.FLOAT,
            0.5,
            "MT_DEGRADATION_CHECK_INTERVAL",
            "degradation.check_interval",
            "engine.yaml",
        ),
        "nautilus_bridge.instances": (
            _FieldType.INT,
            1,
            "MT_NAUTILUS_BRIDGE_INSTANCES",
            "ipc.nautilus_bridge_instances",
            "engine.yaml",
        ),
        "ipc.events_port": (_FieldType.INT, 19876, "MT_IPC_EVENTS_PORT", None, None),
        "ipc.cmds_port": (_FieldType.INT, 19877, "MT_IPC_CMDS_PORT", None, None),
        "ipc.per_client_queue": (
            _FieldType.INT,
            512,
            "MT_IPC_PER_CLIENT_QUEUE",
            "ipc.per_client_queue",
            "engine.yaml",
        ),
        "ipc.cmd_rate_limit": (
            _FieldType.INT,
            100,
            "MT_IPC_CMD_RATE_LIMIT",
            "ipc.cmd_rate_limit",
            "engine.yaml",
        ),
        "ipc.cmd_rate_window": (
            _FieldType.FLOAT,
            60.0,
            "MT_IPC_CMD_RATE_WINDOW",
            "ipc.cmd_rate_window",
            "engine.yaml",
        ),
        "ipc.handshake_timeout": (
            _FieldType.FLOAT,
            5.0,
            "MT_IPC_HANDSHAKE_TIMEOUT",
            "ipc.handshake_timeout",
            "engine.yaml",
        ),
        "ipc.idempotency_ttl": (
            _FieldType.INT,
            300,
            "MT_IPC_IDEMPOTENCY_TTL",
            "ipc.idempotency_ttl",
            "engine.yaml",
        ),
        "ipc.event_buffer_size": (_FieldType.INT, 50000, "MT_IPC_EVENT_BUFFER_SIZE", None, None),
        "ipc.ack_timeout": (_FieldType.FLOAT, 30.0, "MT_IPC_ACK_TIMEOUT", None, None),
        "ipc.journal_dir": (_FieldType.STR, "", "MT_IPC_JOURNAL_DIR", None, None),
        "ipc.journal_max_size_mb": (_FieldType.INT, 256, "MT_IPC_JOURNAL_MAX_SIZE_MB", None, None),
        "ipc.journal_max_segments": (_FieldType.INT, 10, "MT_IPC_JOURNAL_MAX_SEGMENTS", None, None),
        # D-4 (行情热路径设计集 §4): journal 独立写线程 (默认开; false 回退
        # loop 线程内联同步写 —— 回滚开关)
        "ipc.journal_async": (_FieldType.BOOL, True, "MT_IPC_JOURNAL_ASYNC", None, None),
        "ipc.serialization": (
            _FieldType.STR,
            "msgpack",
            "MT_IPC_SERIALIZATION",
            "ipc.serialization",
            "engine.yaml",
        ),
        "ipc.secret": (_FieldType.STR, "", "MT_IPC_SECRET", None, None),
        "ipc.launch_token": (_FieldType.STR, "", "MT_IPC_LAUNCH_TOKEN", None, None),
        # ipc.strategy_port / ipc.strategy_socket 见下方 line ~350 的 D-16 收敛批
        # （此处旧定义已删除：strategy_port 默认 0 是错的，调用方 socket_utils.py
        # 期望默认 19880）
        # 审计对齐 (2026-08-08): 默认值 512 → 2048。schema 键此前无任何读取方
        # (休眠), 线上实际生效值是 strategy_server.py 模块常量的 2048; 调用方
        # 收敛到 ConfigManager 单源时 schema 默认值必须与现网行为对齐, 否则
        # 未设 env 的部署队列容量被静默缩到 1/4, 行情洪峰下丢帧风险上升。
        "ipc.strategy_per_worker_queue": (
            _FieldType.INT,
            2048,
            "MT_IPC_STRATEGY_PER_WORKER_QUEUE",
            None,
            None,
        ),
        # ── 建议3 续审收敛 (2026-08-08): Strategy 通道心跳参数注册 schema ──
        #    env 映射与默认值保持 strategy_server/strategy_client 原模块常量不变。
        "ipc.strategy_ping_interval": (
            _FieldType.FLOAT,
            10.0,
            "MT_IPC_STRATEGY_PING_INTERVAL",
            None,
            None,
        ),
        "ipc.strategy_idle_timeout": (
            _FieldType.FLOAT,
            45.0,
            "MT_IPC_STRATEGY_IDLE_TIMEOUT",
            None,
            None,
        ),
        "ipc.strategy_heartbeat_timeout": (
            _FieldType.FLOAT,
            45.0,
            "MT_IPC_STRATEGY_HEARTBEAT_TIMEOUT",
            None,
            None,
        ),
        "ipc.worker_count": (
            _FieldType.INT,
            1,
            "MT_IPC_WORKER_COUNT",
            "ipc.worker_count",
            "engine.yaml",
        ),
        # ── C-01 修复 (2026-06-11): 幽灵键注册 ──
        "ipc.engine_ready_timeout": (
            _FieldType.FLOAT,
            15.0,
            "MT_IPC_ENGINE_READY_TIMEOUT",
            "ipc.engine_ready_timeout",
            "engine.yaml",
        ),
        "ipc.worker_ready_timeout": (
            _FieldType.FLOAT,
            10.0,
            "MT_IPC_WORKER_READY_TIMEOUT",
            "ipc.worker_ready_timeout",
            "engine.yaml",
        ),
        "ipc.heartbeat_interval": (
            _FieldType.FLOAT,
            5.0,
            "MT_IPC_HEARTBEAT_INTERVAL",
            "ipc.heartbeat_interval",
            "engine.yaml",
        ),
        "ipc.max_strategies": (
            _FieldType.INT,
            32,
            "MT_IPC_MAX_STRATEGIES",
            "ipc.max_strategies",
            "engine.yaml",
        ),
        "ipc.events_ring_size": (
            _FieldType.INT,
            4096,
            "MT_IPC_EVENTS_RING_SIZE",
            "ipc.events_ring_size",
            "engine.yaml",
        ),
        # ── Phase 2 S2.1: Redpanda/Kafka 流总线 (KafkaEventTap) ──
        # 默认关闭. 启用前请确保 `infra/redpanda/本机测试栈.yml` 已跑通,
        # 5 个 topic 已创建 (`docker exec hx-redpanda rpk topic list`).
        "kafka.enabled": (
            _FieldType.BOOL,
            False,
            "MT_KAFKA_ENABLED",
            "kafka.enabled",
            "engine.yaml",
        ),
        "kafka.brokers": (
            _FieldType.STR,
            "127.0.0.1:19092",
            "MT_KAFKA_BROKERS",
            "kafka.brokers",
            "engine.yaml",
        ),
        # topic 前缀, 默认空; 例如设 "dev." 会变成 "dev.md.quote.snap.v1"
        # 实战中给多租户/灰度环境用. 空字符串 = 用 topics.yaml 里的原名.
        "kafka.topic_prefix": (
            _FieldType.STR,
            "",
            "MT_KAFKA_TOPIC_PREFIX",
            "kafka.topic_prefix",
            "engine.yaml",
        ),
        # DLQ 落盘目录. broker 不可达 / 缓冲区满时, 帧落到本目录的 ndjson.gz
        # 文件, 不阻塞 publish_event. 后续可由 audit_kafka_forwarder 回灌.
        "kafka.dlq_dir": (
            _FieldType.STR,
            "logs/kafka_dlq",
            "MT_KAFKA_DLQ_DIR",
            "kafka.dlq_dir",
            "engine.yaml",
        ),
        # tap 内部 queue 容量. tap() 同步入队这个 queue, 后台 task 异步出队
        # 走 aiokafka. 满则 DLQ 兜底. 不要设太大以免 GC 抖动 HFT 进程.
        "kafka.tap_queue_size": (
            _FieldType.INT,
            8192,
            "MT_KAFKA_TAP_QUEUE_SIZE",
            "kafka.tap_queue_size",
            "engine.yaml",
        ),
        # aiokafka producer send 超时 (毫秒). 超过 → 视为发送失败, 落 DLQ.
        # 不要太大, 否则后台 task 会卡; 不要太小, 否则误报.
        "kafka.send_timeout_ms": (
            _FieldType.INT,
            2000,
            "MT_KAFKA_SEND_TIMEOUT_MS",
            "kafka.send_timeout_ms",
            "engine.yaml",
        ),
        # aiokafka producer linger_ms: 攒批延迟. 中低频侧 20ms 平衡吞吐与延迟.
        "kafka.linger_ms": (
            _FieldType.INT,
            20,
            "MT_KAFKA_LINGER_MS",
            "kafka.linger_ms",
            "engine.yaml",
        ),
        # ── Phase 2 S2.2: Iceberg + DuckDB 历史数据底座 ──
        # 启用前 uv pip install ".[iceberg]"; 默认 enabled=False, 与 S2.1 之前
        # 的行为完全一致。
        "lakehouse.enabled": (
            _FieldType.BOOL,
            False,
            "MT_LAKEHOUSE_ENABLED",
            "lakehouse.enabled",
            "engine.yaml",
        ),
        # Catalog name (Iceberg 概念, 类似 namespace/database 的上一层)
        "lakehouse.catalog_name": (
            _FieldType.STR,
            "hx",
            "MT_LAKEHOUSE_CATALOG_NAME",
            "lakehouse.catalog_name",
            "engine.yaml",
        ),
        # Catalog 类型: sql (推荐 dev/test, SQLite 元数据) / rest (生产 REST)
        "lakehouse.catalog_type": (
            _FieldType.STR,
            "sql",
            "MT_LAKEHOUSE_CATALOG_TYPE",
            "lakehouse.catalog_type",
            "engine.yaml",
        ),
        # Catalog 元数据 URI; 空 → 默认 sqlite:///<repo>/data/lakehouse/catalog.db
        "lakehouse.catalog_uri": (
            _FieldType.STR,
            "",
            "MT_LAKEHOUSE_CATALOG_URI",
            "lakehouse.catalog_uri",
            "engine.yaml",
        ),
        # 数据仓库根路径; 空 → 默认 file://<repo>/data/lakehouse/warehouse
        "lakehouse.warehouse": (
            _FieldType.STR,
            "",
            "MT_LAKEHOUSE_WAREHOUSE",
            "lakehouse.warehouse",
            "engine.yaml",
        ),
        # Iceberg namespace (类似 database 概念)
        "lakehouse.namespace": (
            _FieldType.STR,
            "hx",
            "MT_LAKEHOUSE_NAMESPACE",
            "lakehouse.namespace",
            "engine.yaml",
        ),
        # web_monitor /api/lakehouse/query 的 DuckDB 连接内存上限 (audit BUG-05,
        # 2026-06-12): range()/generate_series() 等表函数不走 external access、
        # 也不在 SQL 黑名单, 无上限时大查询可在 max_rows 截断前耗尽 web_monitor
        # 进程内存。形如 '512MB' / '1GB'; 必须在 lock_configuration=true 之前 SET
        # (锁生效后 SET 被拒), 见 web_monitor/routers/lakehouse.py:_get_reader。
        "lakehouse.query_memory_limit": (
            _FieldType.STR,
            "512MB",
            "MT_LAKEHOUSE_QUERY_MEMORY_LIMIT",
            "lakehouse.query_memory_limit",
            "engine.yaml",
        ),
        # 湖仓重设计 A3（D-6 登记）: retention/治理三键。此前
        # MT_LAKEHOUSE_QUOTES_KEEP_DAYS / MT_LAKEHOUSE_RETENTION_DAYS 由
        # data_retention 自读但未登记 schema（配置面不可见）。
        "lakehouse.quotes_keep_days": (
            _FieldType.INT,
            0,
            "MT_LAKEHOUSE_QUOTES_KEEP_DAYS",
            "lakehouse.quotes_keep_days",
            "engine.yaml",
        ),
        "lakehouse.retention_days": (
            _FieldType.INT,
            0,
            "MT_LAKEHOUSE_RETENTION_DAYS",
            "lakehouse.retention_days",
            "engine.yaml",
        ),
        # 快照过期保留窗口（SPEC §2.4: 7 天 / 50 快照, 只承诺读一致性不承诺长期归档）
        "lakehouse.snapshot_retention_days": (
            _FieldType.FLOAT,
            7.0,
            "MT_LAKEHOUSE_SNAPSHOT_RETENTION_DAYS",
            "lakehouse.snapshot_retention_days",
            "engine.yaml",
        ),
        "lakehouse.snapshot_retain_last": (
            _FieldType.INT,
            50,
            "MT_LAKEHOUSE_SNAPSHOT_RETAIN_LAST",
            "lakehouse.snapshot_retain_last",
            "engine.yaml",
        ),
        "web.host": (_FieldType.STR, "127.0.0.1", "MT_WEB_HOST", "server.host", "web_monitor.yaml"),
        "web.port": (_FieldType.INT, 8000, "MT_WEB_PORT", "server.port", "web_monitor.yaml"),
        "web.cors_origins": (
            _FieldType.STR,
            "",
            "MT_WEB_CORS_ORIGINS",
            "server.cors_origins",
            "web_monitor.yaml",
        ),
        # Dev 自带兜底 regex(localhost/127.0.0.1 任意端口 + tauri origin); prod
        # 默认 None, 必须显式 MT_WEB_CORS_ORIGIN_REGEX. 不注册到 schema 会让此 env
        # 永远读不到, 走不到 prod 显式覆盖分支.
        "web.cors_origin_regex": (
            _FieldType.STR,
            "",
            "MT_WEB_CORS_ORIGIN_REGEX",
            "server.cors_origin_regex",
            "web_monitor.yaml",
        ),
        "web.cors_allow_credentials": (
            # 声明以运行期为权威（2026-10-19 P1-22-2 D-2 裁决 A）：默认 True，
            # 与 web_monitor/config.py 的具名白名单 origin 行为一致；通配 "*" 时
            # 运行期自动关闭（_parse_cors_origins）。本键当前仅供声明/环境变量
            # 登记，运行期不读它 —— 改默认值零行为变化。
            _FieldType.BOOL,
            True,
            "MT_WEB_CORS_CREDENTIALS",
            "server.cors_allow_credentials",
            "web_monitor.yaml",
        ),
        "web.auth.enabled": (
            _FieldType.BOOL,
            True,
            "MT_WEB_REQUIRE_AUTH",
            "auth.enabled",
            "web_monitor.yaml",
        ),
        "web.auth.api_key": (
            _FieldType.STR,
            "",
            "MT_WEB_API_KEY",
            "auth.api_key",
            "web_monitor.yaml",
        ),
        "web.auth.jwt_secret": (
            _FieldType.STR,
            "",
            "MT_WEB_JWT_SECRET",
            "auth.jwt_secret",
            "web_monitor.yaml",
        ),
        "web.auth.jwt_expire_minutes": (
            _FieldType.INT,
            # 默认 60 分钟与 ServerConfig._env_int 调用方一致。
            # 480 是 max_val 上限而非默认值, 写到 schema default 会让
            # _load_key 直接回 480, 绕过 ServerConfig 传入的 default=60,
            # 引发顺序敏感的 test 回归 (test_default_expiry_is_60_minutes).
            60,
            "MT_JWT_EXPIRE_MINUTES",
            "auth.jwt_expire_minutes",
            "web_monitor.yaml",
        ),
        "web.auth.max_unauthenticated_ws": (
            _FieldType.INT,
            30,
            "MT_WEB_MAX_UNAUTH_WS",
            "auth.max_unauthenticated_ws",
            "web_monitor.yaml",
        ),
        "web.auth.unauth_timeout_seconds": (
            _FieldType.INT,
            30,
            "MT_WEB_UNAUTH_TIMEOUT",
            "auth.unauth_timeout_seconds",
            "web_monitor.yaml",
        ),
        "web.heartbeat_interval": (_FieldType.INT, 30, "MT_WEB_HEARTBEAT_INTERVAL", None, None),
        "web.cleanup_interval": (_FieldType.INT, 60, "MT_WEB_CLEANUP_INTERVAL", None, None),
        "web.max_connections": (_FieldType.INT, 100, "MT_WEB_MAX_CONNECTIONS", None, None),
        "web.rate_limit_per_minute": (
            _FieldType.INT,
            120,
            "MT_WEB_RATE_LIMIT_PER_MINUTE",
            None,
            None,
        ),
        "web.ws_max_message_size": (
            _FieldType.INT,
            65536,
            "MT_WEB_WS_MAX_MESSAGE_SIZE",
            None,
            None,
        ),
        "web.max_token_length": (_FieldType.INT, 4096, "MT_WEB_MAX_TOKEN_LENGTH", None, None),
        "web.allow_no_auth_in_prod": (
            _FieldType.BOOL,
            False,
            "MT_WEB_ALLOW_NO_AUTH_IN_PROD",
            None,
            None,
        ),
        "web.ticker_interval_ms": (
            _FieldType.INT,
            1000,
            "MT_WEB_TICKER_INTERVAL_MS",
            "simulation.ticker_interval",
            "web_monitor.yaml",
        ),
        "web.news_rss_feeds": (_FieldType.STR, "", "MT_WEB_NEWS_RSS_FEEDS", None, None),
        "web.news_max_items": (_FieldType.INT, 100, "MT_WEB_NEWS_MAX_ITEMS", None, None),
        "web.news_fetch_timeout": (_FieldType.INT, 5, "MT_WEB_NEWS_FETCH_TIMEOUT", None, None),
        "web.log_level": (_FieldType.STR, "INFO", "MT_WEB_LOG_LEVEL", None, None),
        "web.api_key_role": (_FieldType.STR, "viewer", "MT_WEB_API_KEY_ROLE", None, None),
        "env.name": (_FieldType.STR, "", "MT_ENV", None, None),
        # audit/#275 M-03 (engine_assembly) + M-4 (configs): 此 BOOL 注册仅供
        # ConfigManager.export() / Web UI 审计快照展示用 (advisory). 真正的运行
        # 时门控走 env_utils.env_truthy_strict_one("MT_LIVE_TRADING_ALLOW") 严格
        # 比较 "1" (HuaxinMdConfig.allow_live_trading), 与
        # XTQUANT_ALLOW_LIVE_TRADING (xttrader_client._is_live_trading_allowed)
        # 统一口径 —— 用户写 "true" / "yes" / "on" 一律视为 False, 防止字符串
        # 误读引发的不可逆资金风险.
        "env.allow_live_trading": (_FieldType.BOOL, False, "MT_LIVE_TRADING_ALLOW", None, None),
        "huaxin.sim_md_front": (_FieldType.STR, "", "HUAXIN_SIM_MD_FRONT", None, None),
        "huaxin.sim_trade_front": (_FieldType.STR, "", "HUAXIN_SIM_TRADE_FRONT", None, None),
        "huaxin.24a_md_front": (_FieldType.STR, "", "HUAXIN_24A_MD_FRONT", None, None),
        "huaxin.24a_trade_front": (_FieldType.STR, "", "HUAXIN_24A_TRADE_FRONT", None, None),
        "huaxin.24b_md_front": (_FieldType.STR, "", "HUAXIN_24B_MD_FRONT", None, None),
        "huaxin.24b_trade_front": (_FieldType.STR, "", "HUAXIN_24B_TRADE_FRONT", None, None),
        "huaxin.prod_md_front": (_FieldType.STR, "", "HUAXIN_PROD_MD_FRONT", None, None),
        "huaxin.prod_trade_front": (_FieldType.STR, "", "HUAXIN_PROD_TRADE_FRONT", None, None),
        "huaxin.sh_l2_front": (_FieldType.STR, "", "HUAXIN_SHANGHAI_L2_FRONT", None, None),
        "huaxin.sz_l2_front": (_FieldType.STR, "", "HUAXIN_SHENZHEN_L2_FRONT", None, None),
        "huaxin.sh_front": (_FieldType.STR, "", "HUAXIN_SHANGHAI_FRONT", None, None),
        "huaxin.sz_front": (_FieldType.STR, "", "HUAXIN_SHENZHEN_FRONT", None, None),
        "huaxin.md_front": (_FieldType.STR, "", "HUAXIN_MD_FRONT", None, None),
        "huaxin.l1_md_front": (_FieldType.STR, "", "HUAXIN_L1_MD_FRONT", None, None),
        "huaxin.trade_front": (_FieldType.STR, "", "HUAXIN_TRADER_FRONT", None, None),
        "huaxin.front_address": (_FieldType.STR, "", "HUAXIN_FRONT_ADDRESS", None, None),
        "huaxin.fens_addr": (_FieldType.STR, "", "HX_FENS_ADDR", None, None),
        "huaxin.account": (_FieldType.STR, "", "HUAXIN_ACCOUNT", None, None),
        "huaxin.password": (_FieldType.STR, "", "HUAXIN_PASSWORD", None, None),
        "huaxin.trader_account": (_FieldType.STR, "", "HUAXIN_TRADER_ACCOUNT", None, None),
        "huaxin.trader_password": (_FieldType.STR, "", "HUAXIN_TRADER_PASSWORD", None, None),
        "huaxin.prod_account": (_FieldType.STR, "", "HUAXIN_PROD_ACCOUNT", None, None),
        "huaxin.prod_password": (_FieldType.STR, "", "HUAXIN_PROD_PASSWORD", None, None),
        "huaxin.sh_shareholder": (_FieldType.STR, "", "HUAXIN_SHANGHAI_SHAREHOLDER", None, None),
        "huaxin.sz_shareholder": (_FieldType.STR, "", "HUAXIN_SHENZHEN_SHAREHOLDER", None, None),
        "huaxin.account_name": (_FieldType.STR, "", "HUAXIN_ACCOUNT_NAME", None, None),
        "huaxin.allow_l1_front": (_FieldType.BOOL, False, "HUAXIN_ALLOW_L1_FRONT", None, None),
        "huaxin.l1_stale_timeout": (_FieldType.FLOAT, 60.0, "HUAXIN_L1_STALE_TIMEOUT", None, None),
        "huaxin.l1_stale_check_interval": (
            _FieldType.FLOAT,
            10.0,
            "HUAXIN_L1_STALE_CHECK_INTERVAL",
            None,
            None,
        ),
        "huaxin.l2_probe_interval": (
            _FieldType.FLOAT,
            30.0,
            "HUAXIN_L2_PROBE_INTERVAL",
            None,
            None,
        ),
        "huaxin.l2_probe_connect_timeout": (
            _FieldType.FLOAT,
            8.0,
            "HUAXIN_L2_PROBE_CONNECT_TIMEOUT",
            None,
            None,
        ),
        "huaxin.l2_health_check_timeout": (
            _FieldType.FLOAT,
            10.0,
            "HUAXIN_L2_HEALTH_CHECK_TIMEOUT",
            None,
            None,
        ),
        "huaxin.l2_failback_connect_timeout": (
            _FieldType.FLOAT,
            15.0,
            "HUAXIN_L2_FAILBACK_CONNECT_TIMEOUT",
            None,
            None,
        ),
        "huaxin.l2_failback_first_tick_timeout": (
            _FieldType.FLOAT,
            5.0,
            "HUAXIN_L2_FAILBACK_FIRST_TICK_TIMEOUT",
            None,
            None,
        ),
        "huaxin.l2_probe_ok_threshold": (
            _FieldType.INT,
            3,
            "HUAXIN_L2_PROBE_OK_THRESHOLD",
            None,
            None,
        ),
        "huaxin.l2_probe_handshake_timeout": (
            _FieldType.FLOAT,
            0.0,
            "HUAXIN_L2_PROBE_HANDSHAKE_TIMEOUT",
            None,
            None,
        ),
        "huaxin.l1_login_timeout": (_FieldType.FLOAT, 10.0, "HUAXIN_L1_LOGIN_TIMEOUT", None, None),
        # A-16 收敛 (2026-05-09): 柜台 RPC 超时统一 ConfigManager 单源, 替代散落 timeout=10.0.
        "huaxin.query_position_timeout": (
            _FieldType.FLOAT,
            10.0,
            "HUAXIN_QUERY_POSITION_TIMEOUT",
            None,
            None,
        ),
        "huaxin.query_account_timeout": (
            _FieldType.FLOAT,
            10.0,
            "HUAXIN_QUERY_ACCOUNT_TIMEOUT",
            None,
            None,
        ),
        "huaxin.query_shareholders_timeout": (
            _FieldType.FLOAT,
            10.0,
            "HUAXIN_QUERY_SHAREHOLDERS_TIMEOUT",
            None,
            None,
        ),
        "huaxin.submit_order_timeout": (
            _FieldType.FLOAT,
            10.0,
            "HUAXIN_SUBMIT_ORDER_TIMEOUT",
            None,
            None,
        ),
        "huaxin.cancel_order_timeout": (
            _FieldType.FLOAT,
            10.0,
            "HUAXIN_CANCEL_ORDER_TIMEOUT",
            None,
            None,
        ),
        # cfg-1 修复 (audit/opus48-20260615, P3): ExecutionConfig.max_concurrent_orders()
        # 读 huaxin.max_concurrent_orders, 但此键此前未注册进 FIELDS → ConfigManager.get/set
        # 对未注册键静默走兜底 default、拒写 → yaml/Web 配置通道失效(仅 env 直读分支有效)。
        # 补注册后恢复 D-06 配置单源。元组末两位是 (yaml_file, yaml_key)=None(不从 yaml 读),
        # 数值上下界(1~64)由访问器 max(1, min(int(raw), 64)) 钳制,schema 不做 bounds。
        "huaxin.max_concurrent_orders": (
            _FieldType.INT,
            1,
            "HUAXIN_MAX_CONCURRENT_ORDERS",
            None,
            None,
        ),
        "huaxin.reconnect_attempt_timeout": (
            _FieldType.FLOAT,
            10.0,
            "HUAXIN_RECONNECT_ATTEMPT_TIMEOUT",
            None,
            None,
        ),
        "market.failover_min_stay": (
            _FieldType.FLOAT,
            300.0,
            "MT_MARKET_FAILOVER_MIN_STAY",
            None,
            None,
        ),
        "market.login_timeout": (_FieldType.FLOAT, 30.0, "MT_MARKET_LOGIN_TIMEOUT", None, None),
        "market.fatal_auto_reset_after_seconds": (
            _FieldType.FLOAT,
            1800.0,
            "MT_MARKET_FATAL_AUTO_RESET_AFTER_SECONDS",
            None,
            None,
        ),
        # 历史 K 线数据目录覆盖（drift D-7, 2026-09-17 裁决补登记）。键名 hist.dir 与
        # env_utils._resolve_key("MT_HIST_DIR") 启发式产出对齐（"hist" 前缀不在
        # _prefix_map, 亦无 _RESOLVE_KEY_OVERRIDES 条目）。登记缺省必须为 ""（与
        # market/historical.py::_root_dir 与 market/kline_aggregator.py::_resolve_root
        # 的字面回退一致）—— 非空缺省会经 CM 第二优先级静默改掉仓库根锚定的
        # data/quotes 回落目录（CWD 相对 vs 仓库根, 行为面变更）。
        "hist.dir": (_FieldType.STR, "", "MT_HIST_DIR", None, None),
        "market_data.drain_burst_max_passes": (
            _FieldType.INT,
            5,
            "HX_DRAIN_BURST_MAX_PASSES",
            None,
            None,
        ),
        "market_data.drain_adaptive_min_batch": (
            _FieldType.INT,
            200,
            "HX_DRAIN_ADAPTIVE_MIN_BATCH",
            None,
            None,
        ),
        "market_data.drain_adaptive_max_batch": (
            _FieldType.INT,
            2000,
            "HX_DRAIN_ADAPTIVE_MAX_BATCH",
            None,
            None,
        ),
        # execution.trade_ooo_threshold_ms 见下方 line ~411 的 A-12 收敛批
        "trader.connection.max_attempts": (_FieldType.INT, 5, "MT_TRADER_MAX_ATTEMPTS", None, None),
        "trader.connection.base_delay": (_FieldType.FLOAT, 1.0, "MT_TRADER_BASE_DELAY", None, None),
        "trader.connection.max_delay": (_FieldType.FLOAT, 30.0, "MT_TRADER_MAX_DELAY", None, None),
        "trader.connection.conn_timeout": (
            _FieldType.FLOAT,
            30.0,
            "MT_TRADER_CONN_TIMEOUT",
            None,
            None,
        ),
        "trader.connection.flow_path": (_FieldType.STR, "", "MT_TRADER_FLOW_PATH", None, None),
        "trader.connection.encrypt": (_FieldType.BOOL, False, "MT_TRADER_ENCRYPT", None, None),
        "trader.fens.addr": (_FieldType.STR, "", "MT_TRADER_FENS_ADDR", None, None),
        "trader.fens.env_id": (_FieldType.STR, "stock", "MT_TRADER_FENS_ENV_ID", None, None),
        "trader.fens.node_id": (_FieldType.STR, "", "MT_TRADER_FENS_NODE_ID", None, None),
        "trader.reconnect.max": (_FieldType.INT, 10, "MT_TRADER_RECONNECT_MAX", None, None),
        "trader.reconnect.base": (_FieldType.FLOAT, 1.0, "MT_TRADER_RECONNECT_BASE", None, None),
        "trader.reconnect.max_delay": (
            _FieldType.FLOAT,
            60.0,
            "MT_TRADER_RECONNECT_MAX_DELAY",
            None,
            None,
        ),
        "trader.shareholders.sh": (_FieldType.STR, "", "HUAXIN_TRADER_SH_SHAREHOLDER", None, None),
        "trader.shareholders.sz": (_FieldType.STR, "", "HUAXIN_TRADER_SZ_SHAREHOLDER", None, None),
        "trader.shareholders.bj": (_FieldType.STR, "", "HUAXIN_TRADER_BJ_SHAREHOLDER", None, None),
        "trader.order_metadata_max": (
            _FieldType.INT,
            50000,
            "MT_TRADER_ORDER_METADATA_MAX",
            None,
            None,
        ),
        # C-02: execution.py 撤单频率 / 对账 / 滑点保护参数
        "execution.cancel_rate_limit": (
            _FieldType.INT,
            50,
            "MT_EXECUTION_CANCEL_RATE_LIMIT",
            None,
            None,
        ),
        "execution.cancel_rate_window": (
            _FieldType.FLOAT,
            1.0,
            "MT_EXECUTION_CANCEL_RATE_WINDOW",
            None,
            None,
        ),
        "execution.cancel_min_interval": (
            _FieldType.FLOAT,
            0.1,
            "MT_EXECUTION_CANCEL_MIN_INTERVAL",
            None,
            None,
        ),
        "execution.daily_cancel_limit": (
            _FieldType.INT,
            15000,
            "MT_EXECUTION_DAILY_CANCEL_LIMIT",
            None,
            None,
        ),
        "execution.periodic_reconcile_interval": (
            _FieldType.FLOAT,
            30.0,
            "MT_EXECUTION_PERIODIC_RECONCILE_INTERVAL",
            None,
            None,
        ),
        "execution.periodic_pos_check_interval": (
            _FieldType.FLOAT,
            60.0,
            "MT_EXECUTION_POS_FUND_CHECK_INTERVAL",
            None,
            None,
        ),
        # S-005 (2026-05-24): 三层一致性周期校验开关; e2e/灰度可关, 默认 True
        "execution.three_layer_verify_enabled": (
            _FieldType.BOOL,
            True,
            "MT_EXECUTION_THREE_LAYER_VERIFY_ENABLED",
            None,
            None,
        ),
        "execution.max_slippage_bps": (
            _FieldType.FLOAT,
            50.0,
            "MT_EXECUTION_MAX_SLIPPAGE_BPS",
            None,
            None,
        ),
        "execution.max_spread_bps": (
            _FieldType.FLOAT,
            200.0,
            "MT_EXECUTION_MAX_SPREAD_BPS",
            None,
            None,
        ),
        # C-02: IPC 安全与客户端参数
        "ipc.strict_auth": (_FieldType.BOOL, True, "MT_IPC_STRICT_AUTH", None, None),
        "ipc.allowed_peer_exe": (_FieldType.STR, "", "MT_IPC_ALLOWED_PEER_EXE", None, None),
        "ipc.allowed_peer_exe_checksums": (
            _FieldType.STR,
            "",
            "MT_IPC_ALLOWED_PEER_EXE_CHECKSUMS",
            None,
            None,
        ),
        "ipc.heartbeat_timeout": (_FieldType.FLOAT, 15.0, "MT_IPC_HEARTBEAT_TIMEOUT", None, None),
        "ipc.ack_interval": (_FieldType.FLOAT, 1.0, "MT_IPC_ACK_INTERVAL", None, None),
        "ipc.ack_keepalive_interval": (
            _FieldType.FLOAT,
            5.0,
            "MT_IPC_ACK_KEEPALIVE_INTERVAL",
            None,
            None,
        ),
        "ipc.cmd_health_interval": (
            _FieldType.FLOAT,
            30.0,
            "MT_IPC_CMD_HEALTH_INTERVAL",
            None,
            None,
        ),
        "ipc.cmd_retry": (_FieldType.INT, 3, "MT_IPC_CMD_RETRY", None, None),
        "ipc.cmd_retry_backoff": (_FieldType.FLOAT, 0.5, "MT_IPC_CMD_RETRY_BACKOFF", None, None),
        # A-16 收敛 (2026-05-09): IPC 帧读写/握手超时统一走 ConfigManager 单源.
        "ipc.frame_read_timeout": (_FieldType.FLOAT, 10.0, "MT_IPC_FRAME_READ_TIMEOUT", None, None),
        "ipc.send_drain_timeout": (_FieldType.FLOAT, 10.0, "MT_IPC_SEND_DRAIN_TIMEOUT", None, None),
        "ipc.ws_auth_timeout": (_FieldType.FLOAT, 10.0, "MT_IPC_WS_AUTH_TIMEOUT", None, None),
        "conditional.max_retries": (_FieldType.INT, 3, "MT_CONDITIONAL_MAX_RETRIES", None, None),
        "conditional.retry_delay": (
            _FieldType.FLOAT,
            1.0,
            "MT_CONDITIONAL_RETRY_DELAY",
            None,
            None,
        ),
        "conditional.clean_interval": (
            _FieldType.INT,
            60,
            "MT_CONDITIONAL_CLEAN_INTERVAL",
            None,
            None,
        ),
        "conditional.audit_log_max": (
            _FieldType.INT,
            10000,
            "MT_CONDITIONAL_AUDIT_LOG_MAX",
            None,
            None,
        ),
        "conditional.event_dedup_window": (
            _FieldType.FLOAT,
            5.0,
            "MT_CONDITIONAL_EVENT_DEDUP_WINDOW",
            None,
            None,
        ),
        "conditional.both_filled_retention_sec": (
            _FieldType.INT,
            604800,
            "MT_CONDITIONAL_BOTH_FILLED_RETENTION_SEC",
            None,
            None,
        ),
        # D-16 收敛 (2026-05-09): 默认值与 crash_recovery.py 的 A-08 修复对齐 (600s 不是 120s);
        # 类型从 INT 改 FLOAT 与 env_float 实际使用一致.
        "recovery.submitting_expiry_sec": (
            _FieldType.FLOAT,
            600.0,
            "MT_RECOVERY_SUBMITTING_EXPIRY_SEC",
            None,
            None,
        ),
        "recovery.query_timeout": (_FieldType.FLOAT, 30.0, "MT_RECOVERY_QUERY_TIMEOUT", None, None),
        "audit.max_bytes": (_FieldType.INT, 104_857_600, "MT_AUDIT_MAX_BYTES", None, None),
        "audit.backup_count": (_FieldType.INT, 30, "MT_AUDIT_BACKUP_COUNT", None, None),
        "audit.check_every": (_FieldType.INT, 100, "MT_AUDIT_CHECK_EVERY", None, None),
        "audit.hmac_key": (_FieldType.STR, "", "MT_AUDIT_HMAC_KEY", None, None),
        # audit/#275 H-2 修复: 注册 eod.* 让 MT_EOD_REPORT_DIR / MT_EOD_OPENING_BASELINE_DIR /
        # MT_EOD_JOURNAL_DB_DIR 这些 deploy 脚本里 export 的 env 真正生效.
        "eod.report_dir": (_FieldType.STR, "logs", "MT_EOD_REPORT_DIR", None, None),
        "eod.baseline_dir": (_FieldType.STR, "logs", "MT_EOD_OPENING_BASELINE_DIR", None, None),
        "eod.journal_db_dir": (_FieldType.STR, "logs", "MT_EOD_JOURNAL_DB_DIR", None, None),
        "metrics.bind": (_FieldType.STR, "127.0.0.1", "MT_METRICS_BIND", None, None),
        "metrics.port": (_FieldType.INT, 9100, "MT_METRICS_PORT", None, None),
        "metrics.token": (_FieldType.STR, "", "MT_METRICS_TOKEN", None, None),
        # ADR-20260823-auth-env-research_worker 方案 A：MT_RESEARCH_* 进 schema。
        # [risk-reviewed: 研究 worker 仅租约/超时/归档，不进真钱下单路径]
        "research.lease_seconds": (
            _FieldType.INT,
            3600,
            "MT_RESEARCH_LEASE_SECONDS",
            None,
            None,
        ),
        "research.job_timeout_sec": (
            _FieldType.INT,
            1800,
            "MT_RESEARCH_JOB_TIMEOUT_SEC",
            None,
            None,
        ),
        "research.archive_ttl_days": (
            _FieldType.INT,
            7,
            "MT_RESEARCH_ARCHIVE_TTL_DAYS",
            None,
            None,
        ),
        "research.cancel_poll_sec": (
            _FieldType.FLOAT,
            0.5,
            "MT_RESEARCH_CANCEL_POLL_SEC",
            None,
            None,
        ),
        "research.heartbeat_sec": (
            _FieldType.FLOAT,
            30.0,
            "MT_RESEARCH_HEARTBEAT_SEC",
            None,
            None,
        ),
        "research.reclaim_interval_s": (
            _FieldType.FLOAT,
            60.0,
            "MT_RESEARCH_RECLAIM_INTERVAL_S",
            None,
            None,
        ),
        "research.signal_root": (
            _FieldType.STR,
            "data/alpha_research",
            "MT_RESEARCH_SIGNAL_ROOT",
            None,
            None,
        ),
        "research.test_months": (
            _FieldType.INT,
            12,
            "MT_RESEARCH_TEST_MONTHS",
            None,
            None,
        ),
        "research.poll_sec": (
            _FieldType.FLOAT,
            30.0,
            "MT_RESEARCH_POLL_SEC",
            None,
            None,
        ),
        "alert.dingtalk_webhook": (_FieldType.STR, "", "MT_ALERT_DINGTALK_WEBHOOK", None, None),
        "alert.wechat_webhook": (_FieldType.STR, "", "MT_ALERT_WECHAT_WEBHOOK", None, None),
        "alert.feishu_webhook": (_FieldType.STR, "", "MT_ALERT_FEISHU_WEBHOOK", None, None),
        "alert.telegram_token": (_FieldType.STR, "", "MT_ALERT_TELEGRAM_TOKEN", None, None),
        "alert.telegram_chat_id": (_FieldType.STR, "", "MT_ALERT_TELEGRAM_CHAT_ID", None, None),
        "alert.slack_webhook": (_FieldType.STR, "", "MT_ALERT_SLACK_WEBHOOK", None, None),
        "alert.email_smtp": (_FieldType.STR, "", "MT_ALERT_EMAIL_SMTP", None, None),
        "error_reporting.dsn": (_FieldType.STR, "", "GLITCHTIP_DSN", None, None),
        "error_reporting.release": (_FieldType.STR, "", "MT_ERROR_REPORTING_RELEASE", None, None),
        "web.auth.trader_password": (_FieldType.STR, "", "MT_WEB_TRADER_PASSWORD", None, None),
        "web.auth.operator_password": (_FieldType.STR, "", "MT_WEB_OPERATOR_PASSWORD", None, None),
        "web.auth.viewer_password": (_FieldType.STR, "", "MT_WEB_VIEWER_PASSWORD", None, None),
        "web.auth.users_json": (_FieldType.STR, "", "MT_WEB_USERS_JSON", None, None),
        "web.log_dir": (_FieldType.STR, "", "MT_WEB_LOG_DIR", None, None),
        "web.trusted_proxies": (_FieldType.STR, "", "MT_WEB_TRUSTED_PROXIES", None, None),
        "web.quote_data_dir": (_FieldType.STR, "data/quotes", "MT_WEB_QUOTE_DATA_DIR", None, None),
        "hot_config.poll_interval": (
            _FieldType.FLOAT,
            2.0,
            "MT_HOT_CONFIG_POLL_INTERVAL",
            None,
            None,
        ),
        # B2 (2026-09-15 执行域审计): SORRouter 零生产接线 (get_sor_router 全仓无调用方),
        # 默认 True 是误导性默认 —— 收紧为 False, 出现真实接线时须显式开启。
        "sor.enabled": (_FieldType.BOOL, False, "MT_SOR_ENABLED", None, None),
        "sor.strategy": (_FieldType.STR, "best_price", "MT_SOR_STRATEGY", None, None),
        "cpu_executor.max_workers": (_FieldType.INT, 0, "MT_CPU_EXECUTOR_WORKERS", None, None),
        "ipc.strategy_port": (_FieldType.INT, 19880, "MT_IPC_STRATEGY_PORT", None, None),
        "ipc.strategy_socket": (_FieldType.STR, "", "MT_IPC_STRATEGY_SOCKET", None, None),
        # G-002 (#3426) 裁决值 12.0 = 引擎 _CMD_EXEC_TIMEOUT 10s + 2s 余量。drift 审计
        # CD-1 (20260915) 对齐说明：本键旧值 3.0 是包根迁移前的陈旧口径，与 G-002 在
        # ipc_bridge 的字面 12.0 漂移。注意 env_float("MT_IPC_CMD_TIMEOUT") 的 ConfigManager
        # 回落对本键**不生效**（_resolve_key 启发式产出未注册的 cmd.timeout 即折返字面
        # 缺省），web 有效缺省 = ipc_bridge 字面 12.0（env 可覆盖）；本表是 schema 元数据
        # 单源（直读/快照/导出/文档面），值须与 G-002 裁决一致，防止未来接线/文档误导。
        "ipc.cmd_timeout": (_FieldType.FLOAT, 12.0, "MT_IPC_CMD_TIMEOUT", None, None),
        "ipc.reconnect_backoff": (_FieldType.STR, "", "MT_IPC_RECONNECT_BACKOFF", None, None),
        "audit.worm_s3_retry_max_attempts": (
            _FieldType.INT,
            10,
            "MT_AUDIT_WORM_S3_RETRY_MAX_ATTEMPTS",
            None,
            None,
        ),
        "audit.worm_chain_file": (
            _FieldType.STR,
            "logs/audit_hash_chain.jsonl",
            "MT_AUDIT_WORM_CHAIN_FILE",
            None,
            None,
        ),
        "audit.azure_connection_string": (
            _FieldType.STR,
            "",
            "AZURE_STORAGE_CONNECTION_STRING",
            None,
            None,
        ),
        "env.accounts": (_FieldType.STR, "", "MT_ACCOUNTS", None, None),
        "env.state_db": (_FieldType.STR, "", "MT_STATE_DB", None, None),
        "env.worker_pid_file": (_FieldType.STR, "", "MT_WORKER_PID_FILE", None, None),
        # D-16 收敛 (2026-05-09): clock_skew_warn_ns 从 env_utils 直读迁到 schema,
        # 让 ConfigManager 走 hot reload + 类型校验; clock_skew.py 改用 get_int.
        "monitoring.clock_skew_warn_ns": (
            _FieldType.INT,
            2_000_000_000,
            "MT_MONITORING_CLOCK_SKEW_WARN_NS",
            None,
            None,
        ),
        "monitoring.clock_skew_max_age_seconds": (
            _FieldType.FLOAT,
            120.0,
            "MT_MONITORING_CLOCK_SKEW_MAX_AGE_SECONDS",
            "monitoring.clock_skew_max_age_seconds",
            None,
        ),
        # D-16 第二批 (2026-05-09): 价格保护 + 启动 flag + 风控 strict mode 的 env_utils 调用方迁移.
        "risk.price_protection.limit_tolerance_abs": (
            _FieldType.FLOAT,
            0.005,
            "MT_RISK_LIMIT_TOLERANCE_ABS",
            None,
            None,
        ),
        "risk.price_protection.limit_tolerance_rel": (
            _FieldType.FLOAT,
            0.001,
            "MT_RISK_LIMIT_TOLERANCE_REL",
            None,
            None,
        ),
        # S-006 修复 (2026-05-21): PriceLimitTracker 封板状态最大有效期 (秒).
        # 某标的行情通道断流时, tracker 会一直保留旧封板状态; 超过本阈值
        # 未更新即视为陈旧, is_at_limit_*/should_skip_* 返回"未封板", 避免
        # 用过期状态误拒合法订单 (尤其止损 SELL). <=0 禁用陈旧度检查.
        "risk.price_protection.limit_staleness_seconds": (
            _FieldType.FLOAT,
            30.0,
            "MT_RISK_LIMIT_STALENESS_SECONDS",
            None,
            None,
        ),
        "risk.guard_strict_mode": (_FieldType.BOOL, True, "MT_RISK_GUARD_STRICT_MODE", None, None),
        "risk.pipeline_strict_mode": (_FieldType.BOOL, True, "MT_RISK_PIPELINE_STRICT", None, None),
        # P3-02 (2026-05-12): 价格风控 quote 缺失 fail-close. 默认 ON —— 缺
        # quote/bid/ask/mid 时市价单滑点 + 涨跌停封板检查改为拒单; 限价单
        # upper/lower=None 时仍 fail-open 但打 WARNING (B2 分级). 关 (0)
        # 时全部退化为旧的 silent fail-open, 仅供 dry-run/dev 用.
        "risk.price_guard_strict_mode": (
            _FieldType.BOOL,
            True,
            "MT_RISK_PRICE_GUARD_STRICT_MODE",
            None,
            None,
        ),
        "engine.fake_quotes": (_FieldType.BOOL, False, "MT_ENGINE_FAKE_QUOTES", None, None),
        # ENVNS-ALL-20261003 (SPEC §4.B): HFT Engine 策略选择器升级为 schema 登记键。
        # 启动期选择器，不承诺热重载 —— 修改后必须重启进程才生效。
        "engine.hft_strategies": (_FieldType.STR, "", "MT_HFT_STRATEGIES", None, None),
        "engine.paper_trading": (_FieldType.BOOL, False, "MT_ENGINE_PAPER_TRADING", None, None),
        # paper-real (退潮分歧日子系统, 2026-08-21): 真实行情 + PAPER 纸面撮合,
        # 永不装配真实 exec client (P0-1 资金安全语义延伸)。
        "engine.paper_real_quotes": (
            _FieldType.BOOL,
            False,
            "MT_ENGINE_PAPER_REAL_QUOTES",
            None,
            None,
        ),
        # A-16 收敛 (2026-05-09): 引擎关停 / sqlite busy_timeout 超时统一 ConfigManager 单源.
        "engine.shutdown_node_timeout": (
            _FieldType.FLOAT,
            10.0,
            "MT_ENGINE_NODE_SHUTDOWN_TIMEOUT",
            None,
            None,
        ),
        # T-05 (2026-09-24, P0 七件套): 默认 10.0 → 60.0, 理由见
        # execution_config.persistence_sqlite_busy_timeout docstring ——
        # 多进程并发抢锁 10s 不足以自愈, 上层误判为持久错误 fail-fast。
        "persistence.sqlite_busy_timeout": (
            _FieldType.FLOAT,
            60.0,
            "MT_PERSISTENCE_SQLITE_BUSY_TIMEOUT",
            None,
            None,
        ),
        # D-16 第三批 (2026-05-09): NAV 配置 + IPC frame 大小迁 schema.
        "nav.update_interval": (_FieldType.FLOAT, 2.0, "MT_NAV_UPDATE_INTERVAL", None, None),
        "nav.publish_interval": (_FieldType.FLOAT, 2.0, "MT_NAV_PUBLISH_INTERVAL", None, None),
        "nav.total_units": (_FieldType.FLOAT, 1_000_000.0, "MT_NAV_TOTAL_UNITS", None, None),
        "nav.enabled": (_FieldType.BOOL, True, "MT_NAV_ENABLED", None, None),
        "nav.history_size": (_FieldType.INT, 8640, "MT_NAV_HISTORY_SIZE", None, None),
        "ipc.max_frame_size": (_FieldType.INT, 8388608, "MT_IPC_MAX_FRAME_SIZE", None, None),
        "vpn.reconnect_initial_s": (
            _FieldType.FLOAT,
            1.0,
            "MT_VPN_RECONNECT_INITIAL_S",
            None,
            None,
        ),
        "vpn.reconnect_max_s": (_FieldType.FLOAT, 60.0, "MT_VPN_RECONNECT_MAX_S", None, None),
        "vpn.reconnect_max_attempts": (
            _FieldType.INT,
            100,
            "MT_VPN_RECONNECT_MAX_ATTEMPTS",
            None,
            None,
        ),
        # 离线缓存开关 (D-16 收敛遗漏补登): docstring 承诺 MT_VPN_OFFLINE_CACHE_ENABLED 可关,
        # 但 D-16 只迁了 reconnect.* 三键、漏登本键 → 旋钮静默失效 (默认 True 即恒开)。
        "vpn.offline_cache_enabled": (
            _FieldType.BOOL,
            True,
            "MT_VPN_OFFLINE_CACHE_ENABLED",
            None,
            None,
        ),
        # D-16 第五批 (2026-05-09): trader_login 凭证 / 密码轮换路径迁 schema.
        "huaxin.trader_sh_shareholder": (
            _FieldType.STR,
            "",
            "HUAXIN_TRADER_SH_SHAREHOLDER",
            None,
            None,
        ),
        "huaxin.trader_sz_shareholder": (
            _FieldType.STR,
            "",
            "HUAXIN_TRADER_SZ_SHAREHOLDER",
            None,
            None,
        ),
        "huaxin.trader_bj_shareholder": (
            _FieldType.STR,
            "",
            "HUAXIN_TRADER_BJ_SHAREHOLDER",
            None,
            None,
        ),
        "security.password_rotation_days": (
            _FieldType.INT,
            90,
            "MT_SECURITY_PASSWORD_ROTATION_DAYS",
            None,
            None,
        ),
        # 注: password_ts_path 默认依赖 __file__ 所在目录, schema 默认填空字符串,
        # 调用方在拿到空字符串时再拼绝对默认路径 (无法在 schema 静态注册).
        "security.password_ts_path": (
            _FieldType.STR,
            "",
            "MT_SECURITY_PASSWORD_TS_PATH",
            None,
            None,
        ),
        # A-12 收敛 (2026-05-09): 核心交易路径直读 os.environ 迁 schema.
        "execution.trade_dedup_ttl_seconds": (
            _FieldType.INT,
            1800,
            "MT_EXECUTION_TRADE_DEDUP_TTL_SECONDS",
            None,
            None,
        ),
        "execution.trade_ooo_threshold_ms": (
            _FieldType.FLOAT,
            500.0,
            "MT_EXECUTION_TRADE_OOO_THRESHOLD_MS",
            None,
            None,
        ),
        # audit/#275 H-3: MT_EXECUTION_FUND_QUERY_ENABLED 的唯一权威 schema key. 曾误把裸
        # "fund_query.enabled" (默认 False) 与本 key (默认 True) 双注册到同一 env,
        # 默认值矛盾且裸 key 无任何生产消费者 (生产只读本 key, 见 fund_query.py), 已删.
        "execution.fund_query_enabled": (
            _FieldType.BOOL,
            True,
            "MT_EXECUTION_FUND_QUERY_ENABLED",
            None,
            None,
        ),
        # A-01 收敛 (2026-05-09): execution.py 中剩余 env_int 调用迁 schema,
        # 让 YAML/env 双源生效, 移除散落 env_int(strict=True) 强校验.
        "execution.uncertain_orders_ttl_seconds": (
            _FieldType.INT,
            3600,
            "MT_EXECUTION_UNCERTAIN_TTL_SECONDS",
            None,
            None,
        ),
        # A-27 收敛 (2026-05-09): execution_algo._SLIPPAGE_BUFFER 硬编码迁 schema.
        "execution.slippage_buffer": (
            _FieldType.FLOAT,
            0.001,
            "MT_EXECUTION_SLIPPAGE_BUFFER",
            None,
            None,
        ),
        # MED-3 收敛 (2026-05-28): XTQUANT_* feature flag + 凭证 + 行情/交易开关入 schema.
        # 原 audit_miniqmt M-07/21: 核心 env 一直裸 os.environ 读取, 无类型校验/
        # 无 yaml 映射/无审计写入. XTQUANT_ALLOW_LIVE_TRADING 是不可逆资金风险开关,
        # 必须在 schema 登记.
        #
        # ⚠️ 语义双轨 (code-review #293 round 2 强化说明):
        # xttrader_client.py 真单门控直读 env_truthy_strict_one("XTQUANT_ALLOW_LIVE_TRADING")
        # (严格 ==\"1\", true/yes/on 一律 False, 比 env_bool 更严).
        # env_utils._resolve_key 对 XTQUANT_* 前缀返回 None (只识别 HX_*),
        # env_bool 不查 ConfigManager → ConfigManager.set("xtquant.*", X) 不影响
        # xttrader 真单门控. schema 注册仅服务: (1) 启动期审计快照 (2) 字段类型记录
        # (3) 防止 schema-undefined 警告.
        # ❗ Web admin UI / monitor 不应展示 xtquant.allow_live_trading 为
        # "可点击切换的开关" — 切换不生效, 会让操作者误以为风控已动作.
        "xtquant.data_enabled": (
            _FieldType.BOOL,
            False,
            "XTQUANT_DATA_ENABLED",
            None,
            None,
        ),
        "xtquant.trader_enabled": (
            _FieldType.BOOL,
            False,
            "XTQUANT_TRADER_ENABLED",
            None,
            None,
        ),
        # XTQUANT_EXEC_ENABLED 是 XTQUANT_TRADER_ENABLED 的别名 (code-review #293
        # round 2: 之前是"注册但代码不读"的死 env, 现 node_builder.
        # _build_xtquant_exec_config 已 OR fallback 两者任一为真就启用 exec adapter).
        "xtquant.exec_enabled": (
            _FieldType.BOOL,
            False,
            "XTQUANT_EXEC_ENABLED",
            None,
            None,
        ),
        # 资金安全开关; 默认 False; 真单门控严格语义见上方注释.
        "xtquant.allow_live_trading": (
            _FieldType.BOOL,
            False,
            "XTQUANT_ALLOW_LIVE_TRADING",
            None,
            None,
        ),
        # CTP 期货柜台实盘门控 (M0): 与 HX / XTQUANT 同口径的不可逆资金风险开关.
        # 此 BOOL 注册仅供 ConfigManager.export() / Web 审计快照展示 (advisory);
        # 真正运行时门控走 env_utils.env_truthy_strict_one("CTP_ALLOW_LIVE_TRADING")
        # 严格比较 "1" (adapters/ctp/live_trading_guard.is_live_trading_allowed),
        # 独立于 MT_LIVE_TRADING_ALLOW / XTQUANT_ALLOW_LIVE_TRADING.
        # CTP_* 前缀同样不走 ConfigManager 回退 (env_utils._resolve_key 只识别 HX_*),
        # 故 Web 切换不影响真单门控 — 不应展示为可点击切换的开关 (同 xtquant 双轨语义).
        "ctp.allow_live_trading": (
            _FieldType.BOOL,
            False,
            "CTP_ALLOW_LIVE_TRADING",
            None,
            None,
        ),
        # CTP 通道启用门控 (M1b #19): feature flag, loose env_bool (≠ 资金门控 strict_one).
        # 决定 node_builder 是否构造/注册 CTP data/exec client; 真单门控仍是上面的
        # ctp.allow_live_trading. 默认 False = 未配置即不启用 CTP, 对纯 A 股节点零影响.
        "ctp.data_enabled": (_FieldType.BOOL, False, "CTP_DATA_ENABLED", None, None),
        "ctp.trader_enabled": (_FieldType.BOOL, False, "CTP_TRADER_ENABLED", None, None),
        # 前置地址 / 经纪商 / 用户号 (地址类, STR 空默认; node_builder 经 env_str 读填 config).
        "ctp.trader_front": (_FieldType.STR, "", "CTP_TRADER_FRONT", None, None),
        "ctp.md_front": (_FieldType.STR, "", "CTP_MD_FRONT", None, None),
        "ctp.broker_id": (_FieldType.STR, "", "CTP_BROKER_ID", None, None),
        "ctp.user_id": (_FieldType.STR, "", "CTP_USER_ID", None, None),
        # 投资者号: M1b connection 用 user_id 兼任 InvestorID, 本 key 预留分账户场景
        # (node_builder 经 env_str 读填 config.investor_id, create 暂未透传).
        "ctp.investor_id": (_FieldType.STR, "", "CTP_INVESTOR_ID", None, None),
        # 私有/公有流订阅续传模式 (1=CTP_TERT_RESUME 续传避免漏回报 / 0=RESTART / 2=QUICK).
        # 私有流=订单/成交回报(交易通道), node_builder._build_ctp_exec_config 经 env_int 读
        # 透传给 CtpTraderConnection.connect 的 SubscribePrivateTopic/SubscribePublicTopic.
        "ctp.subscribe_resume_mode": (_FieldType.INT, 1, "CTP_SUBSCRIBE_RESUME_MODE", None, None),
        # 凭证 (yaml 两位必须 None — 禁明文落盘, 只走 env; 对齐 huaxin.password).
        "ctp.password": (_FieldType.STR, "", "CTP_PASSWORD", None, None),
        "ctp.auth_code": (_FieldType.STR, "", "CTP_AUTH_CODE", None, None),
        # 穿透式监管终端认证 AppID (非凭证, 真实柜台必填 / TTS 仿真可空).
        "ctp.app_id": (_FieldType.STR, "", "CTP_APP_ID", None, None),
        # .con 流文件目录 (空 → connection 内部按 user_id 生成默认目录).
        "ctp.flow_path": (_FieldType.STR, "", "CTP_FLOW_PATH", None, None),
        # 审计 INT-5(G1/G2 配置可观测):下单限流 + 重连降级三键经 node_builder env_* 直读即
        # 生效(非 ConfigManager.get),此注册补齐 advisory 快照,与其余 CTP 键口径一致(便于
        # 配置 dump / Web 配置面板核对)。默认全 0=关闭,零行为变更。
        "ctp.order_throttle_per_sec": (
            _FieldType.FLOAT,
            0.0,
            "CTP_ORDER_THROTTLE_PER_SEC",
            None,
            None,
        ),
        "ctp.order_throttle_burst": (_FieldType.INT, 0, "CTP_ORDER_THROTTLE_BURST", None, None),
        "ctp.reconnect_degraded_after_sec": (
            _FieldType.FLOAT,
            0.0,
            "CTP_RECONNECT_DEGRADED_AFTER_SEC",
            None,
            None,
        ),
        # 后端选择 (tts=openctp_tts 仿真 / ctp=openctp_ctp 真实柜台). 双轨: 真正生效是
        # adapters/ctp/_api.py import 期 os.environ 直读, 此注册仅 advisory 快照; 默认须
        # 与 _api.py os.environ.get(BACKEND_ENV,"ctp") 默认严格对齐 (写 "ctp" 不写 "tts").
        "ctp.api_backend": (_FieldType.STR, "ctp", "CTP_API_BACKEND", None, None),
        # ── 期货保证金风控 (§11 A 第一刀 CtpMarginGuard) ──────────────────
        # 开仓保证金硬门槛默认费率: required_margin = notional_value × rate, 放行需 ≤ 可用资金.
        # #417 的 FuturesContract margin_init=0 (CTP InstrumentField 不带保证金率, 留
        # ReqQryInstrumentMarginRate / 静态配置), 故 MarginGuard 从本配置取保守默认率.
        # DECIMAL 默认 "0.15" (15%, 高于多数交易所实际率, 保守 fail-safe; 后续可按品种细化).
        "ctp.margin_rate_default": (
            _FieldType.DECIMAL,
            "0.15",
            "CTP_MARGIN_RATE_DEFAULT",
            None,
            None,
        ),
        # 保证金 guard 启用开关. 默认 True: CTP 通道一旦启用即做开仓保证金校验; 对纯 A 股
        # 节点零影响 (guard 仅在 CtpExecutionClient 注入时实例化, 不进 A 股风控流水线).
        "ctp.margin_guard.enabled": (
            _FieldType.BOOL,
            True,
            "CTP_MARGIN_GUARD_ENABLED",
            None,
            None,
        ),
        # ── 期货手续费 (§11 审计 P2-4 接 CommissionManager) ──────────────────
        # CTP OnRtnTrade 不带手续费 → 旧码 commission 恒 0、DailyLoss 日内亏损系统性漏算
        # (熔断偏松)。据本配置"按交易所最低费用"(元/手)估算填进 NT fill + 喂 DailyLoss。
        # JSON: {交易所(大写): 元每手};未列交易所退 "DEFAULT"。仅保守最低费用口径,精确按
        # 品种/平今费率留真机校准。坏 JSON / 非法值降级退 DEFAULT, 不阻断成交。env 可覆盖。
        "ctp.commission.min_by_exchange": (
            _FieldType.STR,
            '{"DEFAULT": 5.0, "SHFE": 5.0, "INE": 5.0, "DCE": 3.0, "CZCE": 3.0, "CFFEX": 5.0, "GFEX": 3.0}',
            "CTP_COMMISSION_MIN_BY_EXCHANGE",
            None,
            None,
        ),
        # ── 期货手续费·品种级精确费率 (§11 P2-4 真机校准) ─────────────────
        # 覆盖六大交易所全部主力品种,按品种代码(product code)配置交易所最低费率。
        #
        # JSON 格式: {品种代码(小写): rule}, rule 支持两种：
        #   - 比例费率: {"rate": 开仓/平昨费率, "close_today_rate": 平今|null, "multiplier": 合约乘数}
        #   - 固定费率: {"fixed_per_lot": 开仓/平昨元/手, "close_today_fixed": 平今|null, "multiplier": 合约乘数}
        # rate 均为成交金额比率(如 0.0001=万分之一);close_today_* 为 null 时沿用开仓费率;
        # 未配置品种退 min_by_exchange 的交易所级固定值(旧行为)。
        # env 覆盖: CTP_COMMISSION_PRODUCT_RULES。
        # 数据源: 各交易所官网收费一览表(2025年)。
        "ctp.commission.product_rules": (
            _FieldType.STR,
            # ── SHFE 上期所(18) ────────────────────────────────────────────
            (
                '{"cu":{"rate":5e-05,"close_today_rate":0.0001,"multiplier":5},'
                '"al":{"fixed_per_lot":3.0,"multiplier":5},'
                '"zn":{"fixed_per_lot":3.0,"multiplier":5},'
                '"pb":{"rate":4e-05,"multiplier":5},'
                '"ni":{"fixed_per_lot":3.0,"multiplier":1},'
                '"sn":{"fixed_per_lot":3.0,"multiplier":1},'
                '"rb":{"rate":0.0001,"multiplier":10},'
                '"wr":{"rate":4e-05,"multiplier":10},'
                '"hc":{"rate":0.0001,"multiplier":10},'
                '"ss":{"fixed_per_lot":2.0,"multiplier":5},'
                '"au":{"fixed_per_lot":10.0,"multiplier":1000},'
                '"ag":{"rate":5e-05,"multiplier":15},'
                '"fu":{"rate":5e-05,"multiplier":10},'
                '"bu":{"rate":5e-05,"multiplier":10},'
                '"ru":{"fixed_per_lot":3.0,"multiplier":10},'
                '"sp":{"rate":5e-05,"multiplier":10},'
                '"ao":{"rate":0.0001,"multiplier":20},'
                '"br":{"rate":2e-05,"multiplier":5},'
                # ── INE 能源中心(5) ────────────────────────────────────────────
                '"sc":{"fixed_per_lot":20.0,"multiplier":1000},'
                '"lu":{"rate":0.0001,"multiplier":10},'
                '"nr":{"fixed_per_lot":3.0,"multiplier":10},'
                '"bc":{"rate":0.0001,"multiplier":5},'
                '"ec":{"rate":0.0006,"close_today_rate":0.0012,"multiplier":50},'
                # ── DCE 大商所(20) ──────────────────────────────────────────────
                '"a":{"fixed_per_lot":2.0,"multiplier":10},'
                '"b":{"fixed_per_lot":1.0,"multiplier":10},'
                '"m":{"fixed_per_lot":1.5,"multiplier":10},'
                '"y":{"fixed_per_lot":2.5,"multiplier":10},'
                '"p":{"fixed_per_lot":2.5,"multiplier":10},'
                '"c":{"fixed_per_lot":1.2,"multiplier":10},'
                '"cs":{"fixed_per_lot":1.5,"multiplier":10},'
                '"l":{"fixed_per_lot":1.0,"multiplier":5},'
                '"v":{"fixed_per_lot":1.0,"multiplier":5},'
                '"pp":{"fixed_per_lot":1.0,"multiplier":5},'
                '"j":{"rate":0.0001,"close_today_rate":0.00014,"multiplier":100},'
                '"jm":{"rate":0.0001,"multiplier":60},'
                '"i":{"rate":0.0001,"multiplier":100},'
                '"eg":{"fixed_per_lot":3.0,"multiplier":10},'
                '"eb":{"fixed_per_lot":3.0,"multiplier":5},'
                '"pg":{"fixed_per_lot":6.0,"multiplier":20},'
                '"lh":{"rate":0.0001,"close_today_rate":0.0002,"multiplier":16},'
                '"rr":{"fixed_per_lot":1.0,"multiplier":10},'
                '"fb":{"rate":0.0001,"multiplier":10},'
                '"bb":{"rate":0.0001,"multiplier":500},'
                # ── CZCE 郑商所(19) ──────────────────────────────────────────────
                '"CF":{"fixed_per_lot":4.3,"multiplier":5},'
                '"SR":{"fixed_per_lot":3.0,"multiplier":10},'
                '"TA":{"fixed_per_lot":3.0,"multiplier":5},'
                '"MA":{"rate":0.0001,"multiplier":10},'
                '"FG":{"fixed_per_lot":6.0,"multiplier":20},'
                '"OI":{"fixed_per_lot":2.0,"multiplier":10},'
                '"RM":{"fixed_per_lot":1.5,"multiplier":10},'
                '"SA":{"rate":0.0002,"multiplier":20},'
                '"CY":{"fixed_per_lot":4.0,"multiplier":5},'
                '"CJ":{"fixed_per_lot":3.0,"multiplier":5},'
                '"AP":{"fixed_per_lot":5.0,"multiplier":10},'
                '"PK":{"fixed_per_lot":4.0,"multiplier":5},'
                '"PF":{"fixed_per_lot":3.0,"multiplier":5},'
                '"UR":{"rate":0.0001,"multiplier":20},'
                '"SM":{"fixed_per_lot":3.0,"multiplier":5},'
                '"SF":{"fixed_per_lot":3.0,"multiplier":5},'
                '"SH":{"rate":0.0001,"multiplier":30},'
                '"PR":{"rate":0.0001,"multiplier":5},'
                '"PX":{"rate":0.0001,"multiplier":5},'
                # ── CFFEX 中金所(8) ──────────────────────────────────────────────
                '"IF":{"rate":2.3e-05,"close_today_rate":0.00023,"multiplier":300},'
                '"IC":{"rate":2.3e-05,"close_today_rate":0.00023,"multiplier":200},'
                '"IH":{"rate":2.3e-05,"close_today_rate":0.00023,"multiplier":300},'
                '"IM":{"rate":2.3e-05,"close_today_rate":0.00023,"multiplier":200},'
                '"T":{"fixed_per_lot":3.0,"multiplier":10000},'
                '"TF":{"fixed_per_lot":3.0,"multiplier":10000},'
                '"TS":{"fixed_per_lot":3.0,"multiplier":20000},'
                '"TL":{"fixed_per_lot":3.0,"multiplier":10000},'
                # ── GFEX 广期所(3) ───────────────────────────────────────────────
                '"si":{"rate":0.0001,"multiplier":5},'
                '"lc":{"rate":8e-05,"multiplier":1}}'
            ),
            "CTP_COMMISSION_PRODUCT_RULES",
            None,
            None,
        ),
        "xtquant.only": (
            _FieldType.BOOL,
            False,
            "XTQUANT_ONLY",
            None,
            None,
        ),
        # 默认 False: 全推默认关闭, 下游按需订阅; node_builder.py:52 现状一致.
        "xtquant.whole_market": (
            _FieldType.BOOL,
            False,
            "XTQUANT_WHOLE_MARKET",
            None,
            None,
        ),
        # M-22: start_web.py 历史 setdefault "SH,SZ,BJ" vs node_builder env_str
        # 默认 "SH,SZ" 双入口分裂; schema 统一为含 BJ. 用户不要北交所行情可
        # 显式 XTQUANT_WHOLE_MARKETS=SH,SZ.
        "xtquant.whole_markets": (
            _FieldType.STR,
            "SH,SZ,BJ",
            "XTQUANT_WHOLE_MARKETS",
            None,
            None,
        ),
        # D-12c (行情热路径设计集 §12.3c): 全推按池码表订阅 (MC 五户整机降本;
        # 主引擎不设保持全市场). 码表 = 订阅集 ∪ 引擎注册标的, 连接时一次订阅.
        "xtquant.whole_pool_only": (_FieldType.BOOL, False, "XTQUANT_WHOLE_POOL_ONLY", None, None),
        "xtquant.conn_mode": (
            _FieldType.STR,
            "local",
            "XTQUANT_CONN_MODE",
            None,
            None,
        ),
        "xtquant.data_port": (
            _FieldType.INT,
            0,
            "XTQUANT_DATA_PORT",
            None,
            None,
        ),
        "xtquant.subscribe_mode": (
            _FieldType.STR,
            "callback",
            "XTQUANT_SUBSCRIBE_MODE",
            None,
            None,
        ),
        # D-2′ (2026-09-05) 深度模式接口预留: L2/AUTO 运行时告警回落 L1
        # (L2 权限需中金财富开户未开); 当前 L1 = 五档旁路缓存不构建十档。
        "xtquant.depth_mode": (
            _FieldType.STR,
            "L1",
            "XTQUANT_DEPTH_MODE",
            None,
            None,
        ),
        "xtquant.userdata_dir": (
            _FieldType.STR,
            "",
            "XTQUANT_USERDATA_DIR",
            None,
            None,
        ),
        # 默认值与运行时读取默认严格对齐 (node_builder.py:111 / run_hft_engine.py:1015
        # env_str("XTQUANT_ACCOUNT_ID", "XTQUANT-DEFAULT")) —— 该键无 ConfigManager
        # 消费方, schema 默认只进审计快照; 若留 "" 快照会与运行时真实值脱节 (误导审计).
        # ENG-008: 默认值引用 env_utils 单源常量, 不再写死字面量。
        "xtquant.account_id": (
            _FieldType.STR,
            DEFAULT_XTQUANT_ACCOUNT_ID,
            "XTQUANT_ACCOUNT_ID",
            None,
            None,
        ),
        # audit I-1 (2026-08-15 仿真链路预审): XTQUANT_SIM_ACCOUNT_IDS —— 账号级
        # 模拟白名单 (CSV)。此 STR 注册仅供 ConfigManager.export() / Web UI 审计
        # 快照展示用 (advisory)；运行时门控走 xttrader_client.
        # xtquant_live_trading_verdict → env_utils.env_str_set 直接读 os.environ
        # (空集=未配置→纯 flag 旧语义；非空→仅清单内账号放行真单)，与
        # env.allow_live_trading 的「注册仅供快照、运行时严格直读」口径一致。
        "xtquant.sim_account_ids": (
            _FieldType.STR,
            "",
            "XTQUANT_SIM_ACCOUNT_IDS",
            None,
            None,
        ),
        # code-review #293 round 2 反馈: XTQUANT_PASSWORD schema entry 已删除.
        # 原因: factories.XtQuantLiveExecClientFactory.create 不把 password
        # 字段传给 XtQuantLiveExecClient, xttrader_client 也无 env 读取入口;
        # 注册 env 会让 audit/admin UI 误以为它生效, 同 M-14 删除 oms_type/
        # account_type 死字段精神. 未来若把 password 接通到 xttrader 登录,
        # 再恢复此 entry + 同步改 factories.create 和 xttrader_client._connect.
        # cloud 模式必需 token; xtdata_client.py:508-510 _do_cloud_connect RuntimeError 校验.
        "xtquant.token": (
            _FieldType.STR,
            "",
            "XTQUANT_TOKEN",
            None,
            None,
        ),
        # M-23: factories.XtQuantDataClientConfig.connect_timeout_sec /
        # snapshot_interval_s 原为 dataclass 硬编码默认, node_builder 没读 env;
        # 现入 schema, node_builder._build_xtquant_data_config 显式传透.
        "xtquant.connect_timeout_sec": (
            _FieldType.FLOAT,
            30.0,
            "XTQUANT_CONNECT_TIMEOUT_SEC",
            None,
            None,
        ),
        "xtquant.snapshot_interval_s": (
            _FieldType.FLOAT,
            3.0,
            "XTQUANT_SNAPSHOT_INTERVAL_S",
            None,
            None,
        ),
        # A-22 收敛 (2026-05-09): xtquant 适配器连接 / 心跳 / 重连参数从硬编码迁 schema,
        # 与 huaxin 适配器同等成熟度 (feature flag XTQUANT_TRADER_ENABLED 控制启用).
        "xtquant.heartbeat_interval_sec": (
            _FieldType.FLOAT,
            5.0,
            "XTQUANT_HEARTBEAT_INTERVAL_SEC",
            None,
            None,
        ),
        "xtquant.heartbeat_timeout_sec": (
            _FieldType.FLOAT,
            15.0,
            "XTQUANT_HEARTBEAT_TIMEOUT_SEC",
            None,
            None,
        ),
        "xtquant.reconnect_max_attempts": (
            _FieldType.INT,
            10,
            "XTQUANT_RECONNECT_MAX_ATTEMPTS",
            None,
            None,
        ),
        "xtquant.reconnect_base_delay": (
            _FieldType.FLOAT,
            1.0,
            "XTQUANT_RECONNECT_BASE_DELAY",
            None,
            None,
        ),
        "xtquant.reconnect_max_delay": (
            _FieldType.FLOAT,
            30.0,
            "XTQUANT_RECONNECT_MAX_DELAY",
            None,
            None,
        ),
        # P1-2 修复 (静态审查 2026-07-26): SDK 同步 RPC (common_op_sync_with_seq
        # 裸 future.result() 无 timeout) 断连时永久挂起 —— 下单/撤单 wait_for 上限
        # (秒), 超时按「结果未知」处理 (见 xttrader_client._submit_order 注释).
        "xtquant.order_rpc_timeout_sec": (
            _FieldType.FLOAT,
            10.0,
            "XTQUANT_ORDER_RPC_TIMEOUT_SEC",
            None,
            None,
        ),
        # P1-2: 重连恢复查询 (query_stock_orders/query_stock_trades) wait_for 上限
        # (秒), 超时视为本次重连失败进入下一 attempt, 防 _reconnect_trader 卡死
        # 心跳循环 (通道静默全瘫, 绕过 R3-3 告警).
        "xtquant.stop_timeout_sec": (
            # OR-15 (2026-09-06): trader.stop() 有界等待从硬编码 10.0 配置化
            # (_disconnect 与 _reconnect_trader 两处同口径)。
            _FieldType.FLOAT,
            10.0,
            "XTQUANT_STOP_TIMEOUT_SEC",
            None,
            None,
        ),
        "xtquant.recovery_rpc_timeout_sec": (
            _FieldType.FLOAT,
            8.0,
            "XTQUANT_RECOVERY_RPC_TIMEOUT_SEC",
            None,
            None,
        ),
        # P0-B B6 (2026-08-09): xtquant 崩溃恢复 + 不确定单登记簿的 TTL 与开关.
        # uncertain_orders_ttl_seconds: 不确定订单登记簿 TTL(秒), 对齐华鑫
        # execution.uncertain_orders_ttl_seconds 默认 3600.
        "xtquant.uncertain_orders_ttl_seconds": (
            _FieldType.INT,
            3600,
            "XTQUANT_UNCERTAIN_TTL_SECONDS",
            None,
            None,
        ),
        # crash_recovery_enabled: 崩溃恢复开关, 默认 True(fail-close 时需显式关,
        # 默认开启是最安全侧).
        "xtquant.crash_recovery_enabled": (
            _FieldType.BOOL,
            True,
            "XTQUANT_CRASH_RECOVERY_ENABLED",
            None,
            None,
        ),
        # P0-3 (2026-08-11): xtquant 撤单频率/日限额（对齐华鑫 execution.cancel_*）.
        "xtquant.cancel_rate_limit": (
            _FieldType.INT,
            50,
            "XTQUANT_CANCEL_RATE_LIMIT",
            None,
            None,
        ),
        "xtquant.cancel_rate_window": (
            _FieldType.FLOAT,
            1.0,
            "XTQUANT_CANCEL_RATE_WINDOW",
            None,
            None,
        ),
        "xtquant.cancel_min_interval": (
            _FieldType.FLOAT,
            0.1,
            "XTQUANT_CANCEL_MIN_INTERVAL",
            None,
            None,
        ),
        "xtquant.daily_cancel_limit": (
            _FieldType.INT,
            15000,
            "XTQUANT_DAILY_CANCEL_LIMIT",
            None,
            None,
        ),
        # P1 移植 (2026-08-11): 定时对账间隔 + 下单并发上限（对齐华鑫 execution.*）.
        "xtquant.periodic_reconcile_interval_sec": (
            _FieldType.FLOAT,
            30.0,
            "XTQUANT_PERIODIC_RECONCILE_INTERVAL_SEC",
            None,
            None,
        ),
        "xtquant.max_concurrent_orders": (
            _FieldType.INT,
            1,
            "XTQUANT_MAX_CONCURRENT_ORDERS",
            None,
            None,
        ),
        # BigQMT RPC 后端（2026-11-01）：canonical 配置只在 ConfigManager
        # 中解析；适配器不得为这些字段再读一份 ``os.environ``。``direct``
        # 保留为历史 MiniQMT profile 的安全默认，发行 profile 必须显式把
        # ``xtquant.backend`` 设为 ``bigqmt_rpc``，并通过
        # ``validate_backend_config(..., require_fields=True)`` 进行 fail-closed
        # 校验。
        "xtquant.backend": (
            _FieldType.STR,
            "direct",
            "XTQUANT_BACKEND",
            None,
            None,
        ),
        # 双域运行时 profile：execution_profile 选择执行端，data_profile
        # 独立选择行情端；BigQMT 执行不能隐式推出 BigQMT 行情。
        "xtquant.data_profile": (
            _FieldType.STR,
            "",
            "XTQUANT_DATA_PROFILE",
            None,
            None,
        ),
        "xtquant.execution_profile": (
            _FieldType.STR,
            "",
            "XTQUANT_EXECUTION_PROFILE",
            None,
            None,
        ),
        "xtquant.bigqmt.bridge_id": (
            _FieldType.STR,
            "",
            "XTQUANT_BIGQMT_BRIDGE_ID",
            None,
            None,
        ),
        "xtquant.bigqmt.account_id": (
            _FieldType.STR,
            "",
            "XTQUANT_BIGQMT_ACCOUNT_ID",
            None,
            None,
        ),
        "xtquant.bigqmt.client_id": (
            _FieldType.STR,
            "",
            "XTQUANT_BIGQMT_CLIENT_ID",
            None,
            None,
        ),
        "xtquant.bigqmt.redis_host": (
            _FieldType.STR,
            "127.0.0.1",
            "XTQUANT_BIGQMT_REDIS_HOST",
            None,
            None,
        ),
        "xtquant.bigqmt.redis_port": (
            _FieldType.INT,
            6379,
            "XTQUANT_BIGQMT_REDIS_PORT",
            None,
            None,
        ),
        "xtquant.bigqmt.redis_db": (
            _FieldType.INT,
            0,
            "XTQUANT_BIGQMT_REDIS_DB",
            None,
            None,
        ),
        "xtquant.bigqmt.redis_namespace": (
            _FieldType.STR,
            "bigqmt",
            "XTQUANT_BIGQMT_REDIS_NAMESPACE",
            None,
            None,
        ),
        # 仅保存协议/密码引用；secret 本身不得进入 schema、命令行或日志。
        "xtquant.bigqmt.redis_password_ref": (
            _FieldType.STR,
            "",
            "XTQUANT_BIGQMT_REDIS_PASSWORD_REF",
            None,
            None,
        ),
        "xtquant.bigqmt.schema_version": (
            _FieldType.STR,
            "1.0",
            "XTQUANT_BIGQMT_SCHEMA_VERSION",
            None,
            None,
        ),
        "xtquant.bigqmt.history_mode": (
            _FieldType.STR,
            "disabled",
            "XTQUANT_BIGQMT_HISTORY_MODE",
            None,
            None,
        ),
        "xtquant.bigqmt.data_heartbeat_sec": (
            _FieldType.FLOAT,
            1.0,
            "XTQUANT_BIGQMT_DATA_HEARTBEAT_SEC",
            None,
            None,
        ),
        "xtquant.bigqmt.data_stale_sec": (
            _FieldType.FLOAT,
            3.0,
            "XTQUANT_BIGQMT_DATA_STALE_SEC",
            None,
            None,
        ),
        "xtquant.bigqmt.execution_heartbeat_sec": (
            _FieldType.FLOAT,
            1.0,
            "XTQUANT_BIGQMT_EXECUTION_HEARTBEAT_SEC",
            None,
            None,
        ),
        "xtquant.bigqmt.execution_rpc_timeout_sec": (
            _FieldType.FLOAT,
            3.0,
            "XTQUANT_BIGQMT_EXECUTION_RPC_TIMEOUT_SEC",
            None,
            None,
        ),
        "xtquant.bigqmt.recovery_timeout_sec": (
            _FieldType.FLOAT,
            15.0,
            "XTQUANT_BIGQMT_RECOVERY_TIMEOUT_SEC",
            None,
            None,
        ),
        "xtquant.bigqmt.reconnect_backoff_sec": (
            _FieldType.STR,
            "0.5,1,2,5,10,30",
            "XTQUANT_BIGQMT_RECONNECT_BACKOFF_SEC",
            None,
            None,
        ),
        "xtquant.bigqmt.required_capabilities": (
            _FieldType.STR,
            "execution.account,execution.asset,execution.positions,execution.orders,execution.trades,execution.submit,execution.cancel",
            "XTQUANT_BIGQMT_REQUIRED_CAPABILITIES",
            None,
            None,
        ),
        "xtquant.bigqmt.cursor_dir": (
            _FieldType.STR,
            "state/bigqmt-only/cursors",
            "XTQUANT_BIGQMT_CURSOR_DIR",
            None,
            None,
        ),
        # A-14 收敛 (2026-05-09): CircuitBreaker CPU/内存高负载阈值硬编码迁 schema.
        "risk.circuit_breaker.cpu_high_threshold": (
            _FieldType.FLOAT,
            90.0,
            "MT_RISK_CB_CPU_HIGH_THRESHOLD",
            None,
            None,
        ),
        "risk.circuit_breaker.memory_high_threshold": (
            _FieldType.FLOAT,
            85.0,
            "MT_RISK_CB_MEMORY_HIGH_THRESHOLD",
            None,
            None,
        ),
        # R-11 收敛 (2026-05-09): common/audit.py / persistence.py / portfolio_access.py /
        # dr_orchestrator.py 散落 os.environ 迁 schema, 让 ConfigManager 单源.
        "audit.retention_days": (_FieldType.INT, 200, "MT_AUDIT_RETENTION_DAYS", None, None),
        "audit.risk_audit_persist": (
            _FieldType.BOOL,
            False,
            "MT_AUDIT_RISK_AUDIT_PERSIST",
            None,
            None,
        ),
        "persistence.backup_dir": (_FieldType.STR, "", "MT_PERSISTENCE_BACKUP_DIR", None, None),
        "persistence.backup_max_count": (
            _FieldType.INT,
            7,
            "MT_PERSISTENCE_BACKUP_MAX_COUNT",
            None,
            None,
        ),
        # audit v10 P1-1: 与代码 DEFAULT_KEEP_DAYS=7 对齐(SQLite 保留 7 天热数据,Parquet 归档更长)
        "persistence.db_keep_days": (_FieldType.INT, 7, "MT_PERSISTENCE_DB_KEEP_DAYS", None, None),
        "portfolio.fund_balance_cache_ttl": (
            _FieldType.FLOAT,
            1.0,
            "MT_PORTFOLIO_FUND_BALANCE_CACHE_TTL",
            None,
            None,
        ),
        "dr.alertmanager_url": (
            _FieldType.STR,
            "http://localhost:9093",
            "MT_DR_ALERTMANAGER_URL",
            None,
            None,
        ),
        "dr.prometheus_url": (
            _FieldType.STR,
            "http://localhost:9090",
            "MT_DR_PROMETHEUS_URL",
            None,
            None,
        ),
        "dr.disk_target_pct": (_FieldType.FLOAT, 90.0, "MT_DR_DISK_TARGET_PCT", None, None),
        "dr.disk_safety_pct": (_FieldType.FLOAT, 95.0, "MT_DR_DISK_SAFETY_PCT", None, None),
        "dr.mem_alloc_mb": (_FieldType.INT, 64, "MT_DR_MEM_ALLOC_MB", None, None),
        "dr.mem_limit_mb": (_FieldType.INT, 2048, "MT_DR_MEM_LIMIT_MB", None, None),
        "dr.engine_config_path": (
            _FieldType.STR,
            "configs/engine.yaml",
            "MT_DR_ENGINE_CONFIG",
            None,
            None,
        ),
        # V4-C-09 收敛 (2026-05-10): DR 演练硬编码 URL 收敛 (V3 报 6 处, V4 实测 13 处恶化).
        # 容器化 / 多端口部署 / 反向代理后整个 DR 演练失效, 必须走配置.
        "dr.engine_healthz_url": (
            _FieldType.STR,
            "http://localhost:9100/healthz",
            "MT_DR_HEALTHZ_URL",
            None,
            None,
        ),
        "dr.engine_metrics_url": (
            _FieldType.STR,
            "http://localhost:9090/metrics",
            "MT_DR_ENGINE_METRICS_URL",
            None,
            None,
        ),
        "dr.web_api_base_url": (
            _FieldType.STR,
            "http://localhost:8000",
            "MT_DR_WEB_API_BASE_URL",
            None,
            None,
        ),
        # A-03 收敛 (2026-05-09): DR 演练测试订单参数走 ConfigManager,
        # 替代 _place_test_order 内 os.environ 直读 (MT_DR_TEST_*).
        "dr.test_symbol": (_FieldType.STR, "600000.SH", "MT_DR_TEST_SYMBOL", None, None),
        "dr.test_quantity": (_FieldType.INT, 100, "MT_DR_TEST_QTY", None, None),
        "dr.test_price": (_FieldType.FLOAT, 0.01, "MT_DR_TEST_PRICE", None, None),
        # B-05 收敛 (2026-05-09): 风控/FSM 关键参数走 ConfigManager 单源,
        # 替代 engine_position_guard / order_state_machine 内 os.environ 直读.
        "risk.strict_mode": (_FieldType.BOOL, False, "MT_RISK_STRICT_RISK_MODE", None, None),
        "trader.fsm_initial_strict": (_FieldType.BOOL, True, "HX_FSM_INITIAL_STRICT", None, None),
        # C1-03 收敛 (2026-05-09): 风险阈值常量从 scenario_stress / risk_analytics
        # 模块级类常量上提到 ConfigSchema. 让监管/合规可热更新, 不需 deploy 代码.
        "risk.stress.breach_threshold": (
            _FieldType.FLOAT,
            -0.10,
            "MT_RISK_STRESS_BREACH_THRESHOLD",
            None,
            None,
        ),
        "risk.stress.liquidity_drag_per_multiplier": (
            _FieldType.FLOAT,
            0.0005,
            "MT_RISK_STRESS_LIQUIDITY_DRAG_PER_MULTIPLIER",
            None,
            None,
        ),
        "risk.stress.max_downside": (
            _FieldType.FLOAT,
            -0.99,
            "MT_RISK_STRESS_MAX_DOWNSIDE",
            None,
            None,
        ),
        "risk.var.mc_default_simulations": (
            _FieldType.INT,
            10_000,
            "MT_RISK_VAR_MC_DEFAULT_SIMULATIONS",
            None,
            None,
        ),
        "risk.var.mc_default_time_horizon_days": (
            _FieldType.INT,
            1,
            "MT_RISK_VAR_MC_DEFAULT_TIME_HORIZON_DAYS",
            None,
            None,
        ),
        # MED-4 收敛 (audit_miniqmt_findings.md M-16): venue_router.load_edition_config 直读
        # ``os.environ.get("MT_CONFIG_DIR", "configs")`` 绕过 ConfigManager, 单源原则破裂.
        # 改走 ConfigSchema, 让运维同样可用 ``MT_CONFIG_DIR`` 环境变量 + yaml hot reload.
        "system.config_dir": (_FieldType.STR, "configs", "MT_CONFIG_DIR", None, None),
        # MED-4 收敛 (audit_miniqmt_findings.md M-18): universes_xt 模块级 _CACHE_TTL_SEC
        # 硬编码, 无法热更新. 板块成分变动属于低频但偶尔需手动刷新, 改走 ConfigSchema.
        # R3-D9 (audit round4 2026-07-25): 死键 xtquant.universe_connect_port 已删除 ——
        # 全仓无读取方（端口唯一权威源 adapters/xtquant/port.py resolve_xtdata_port）,
        # 留着只会让运维在 yaml/env 改了静默无效.
        "xtquant.universe_cache_ttl_sec": (
            _FieldType.FLOAT,
            3600.0,
            "XTQUANT_UNIVERSE_CACHE_TTL_SEC",
            None,
            None,
        ),
        # ── 架构收敛审计 B4 批次 (2026-07-14): 7 处 env 直读收敛到 ConfigManager ──
        # E-2: persistence._warn_plaintext_state_db 内 MT_SECURITY_STATE_DB_KEY 直读 → schema.
        # sqlcipher 加密密钥 (空 = 明文 DB); 由 MT_LIVE_TRADING_ALLOW 门控的告警路径读取.
        "security.state_db_key": (_FieldType.STR, "", "MT_SECURITY_STATE_DB_KEY", None, None),
        # E-3a: instrument_provider 行业映射进程内 TTL (秒), 默认 1800=30min.
        "instrument.industry_map_ttl_sec": (
            _FieldType.INT,
            1800,
            "MT_INSTRUMENT_INDUSTRY_MAP_TTL",
            None,
            None,
        ),
        # E-3b: instrument_provider 合约列表缓存 TTL (秒), 默认 86400=24h
        # (与 instrument_provider.DEFAULT_CACHE_TTL 对齐).
        "instrument.cache_ttl": (
            _FieldType.INT,
            86400,
            "MT_INSTRUMENT_CACHE_TTL",
            None,
            None,
        ),
        # E-4: order_handler R-16 Web submit pipeline routed 强制开关, 默认 True (fail-closed).
        # 原 env 匹配集 ("1","true","True") 较窄, 收敛后走 ConfigManager.get_bool 统一解析
        # (更宽: "TRUE"/"YES"/"ON" 也识别为 True), 是改进.
        "ipc.enforce_web_submit_pipeline_routed": (
            _FieldType.BOOL,
            True,
            "MT_IPC_ENFORCE_WEB_SUBMIT_PIPELINE_ROUTED",
            None,
            None,
        ),
        # E-5: huaxin/types 交易阶段 "4"(连续竞价)兼容模式开关, 默认 False
        # (False="4" 视为 TRADABLE / True="4" 视为 HALTED 旧行为).
        # 模块级求值时机问题: types.py 在 import 早期加载, 改为延迟求值 (_resolve_trading_phase).
        "huaxin.phase4_halted": (
            _FieldType.BOOL,
            False,
            "HUAXIN_PHASE4_HALTED",
            None,
            None,
        ),
        # E-6: huaxin/execution DLQ SQLite 持久化禁用开关.
        # 注意语义反转: env HUAXIN_EVENT_DLQ_DB 值 "off/0/false/no/disabled" → 禁用=True.
        # ⚠️ 不能用 BOOL 类型: ConfigManager._coerce(BOOL) 会把 "off/0/false/no" 解析为
        # False (在 _FALSE_SET), 与"禁用=True"语义相反, 直接 get_bool 会反转生产行为
        # (A 档下单链路 DLQ 资金路径风险). 故用 STR 保留原始 env 字符串, 调用方手动判断
        # 是否在禁用集合内, 保持原 env 语义.
        "huaxin.event_dlq_db_disabled": (
            _FieldType.STR,
            "",
            "HUAXIN_EVENT_DLQ_DB",
            None,
            None,
        ),
        # E-7 三键 (market_data.drain_*) 已在上方注册, 此处不重复.
        # ── C-M01 审计修复: backtest.* 配置分支 ──────────────────────────────
        # 回测相关配置此前散落在 backtest_runner / _backtest_helpers / extras.py
        # 的硬编码默认里, ConfigManager 看不到 → env/yaml 覆盖静默失效. 补齐注册,
        # 默认值与现有硬编码默认对齐 (NETTING / CASH / CNY / L1_MBP / bar /
        # 1_000_000 / logs/backtest_results).
        "backtest.starting_balance": (
            _FieldType.FLOAT,
            1_000_000.0,
            "MT_BACKTEST_STARTING_BALANCE",
            None,
            None,
        ),
        "backtest.book_type": (
            _FieldType.STR,
            "L1_MBP",
            "MT_BACKTEST_BOOK_TYPE",
            None,
            None,
        ),
        "backtest.oms_type": (
            _FieldType.STR,
            "NETTING",
            "MT_BACKTEST_OMS_TYPE",
            None,
            None,
        ),
        "backtest.account_type": (
            _FieldType.STR,
            "CASH",
            "MT_BACKTEST_ACCOUNT_TYPE",
            None,
            None,
        ),
        "backtest.currency": (
            _FieldType.STR,
            "CNY",
            "MT_BACKTEST_CURRENCY",
            None,
            None,
        ),
        "backtest.data_type": (
            _FieldType.STR,
            "bar",
            "MT_BACKTEST_DATA_TYPE",
            None,
            None,
        ),
        "backtest.fill_model": (
            _FieldType.STR,
            "",
            "MT_BACKTEST_FILL_MODEL",
            None,
            None,
        ),
        "backtest.latency_model": (
            _FieldType.STR,
            "",
            "MT_BACKTEST_LATENCY_MODEL",
            None,
            None,
        ),
        # D1 修复 (2026-08-05): 业务守卫唯一权威默认值 = True (默认开启).
        # 此前 schema 默认 False 而 runner 字面量 default=True / worker 字面量
        # default=False 三处口径漂移; env_bool 优先级为 os.environ > ConfigManager
        # (schema) > default 参数, schema 值恒压 default 参数 → 实际生效恒为 False,
        # 涨跌停/T+1 守卫在所有路径都不生效. 现统一为 schema 权威默认 True,
        # runner/worker/backtest_api 的 default=True 仅作 ConfigManager 不可用时兜底;
        # 需关闭时设 MT_BACKTEST_BUSINESS_GUARD=0 或 yaml 覆盖.
        "backtest.business_guard": (
            _FieldType.BOOL,
            True,
            "MT_BACKTEST_BUSINESS_GUARD",
            None,
            None,
        ),
        # DQ-BT-101 收敛 (2026-08-19 用户裁决: 注册面收敛, 保留三层设计不合并):
        # 三套回测超时 env 属有意分层 (backtest_runner.py:1315-1321 三层契约,
        # 取严较小值为唯一 deadline, error_code 按触发层归因区分), 三键映射表:
        #   | env                     | 层                | 默认   | error_code       |
        #   | MT_BACKTEST_JOB_TIMEOUT | 任务#1 per-job 层 | 3600.0 | TIMEOUT          |
        #   | MT_BACKTEST_TIMEOUT_SEC | 2.1 全局层        | 3600   | BACKTEST_TIMEOUT |
        #   | MT_BACKTEST_TIMEOUT_S   | D4 watchdog 层    | 1800   | TIMEOUT (<=0 关) |
        # 任务#1 层: job["timeout_sec"] 正数可覆盖 env; 直读走
        # env_positive_float (非法 <=0/NaN/inf 拒绝回落默认). 注册后
        # yaml/runtime_override 经 env_utils 权威源生效, runner 直读零改动.
        "backtest.job_timeout": (
            _FieldType.FLOAT,
            3600.0,
            "MT_BACKTEST_JOB_TIMEOUT",
            None,
            None,
        ),
        # 2.1 全局层: 模块常量 _BACKTEST_TIMEOUT_SEC = env_int(..., 3600),
        # 与任务#1 层取严 (min) 作为唯一 deadline; 默认与 runner 直读严格一致.
        "backtest.timeout_sec": (
            _FieldType.INT,
            3600,
            "MT_BACKTEST_TIMEOUT_SEC",
            None,
            None,
        ),
        # D4 修复 (2026-08-05): 单次回测子进程总超时 (秒), <=0 表示不设超时.
        # 注册进 schema 使 env_int(MT_BACKTEST_TIMEOUT_S) 走 ConfigManager 权威源
        # (yaml/runtime 覆盖可见), 与 backtest.python_exe 同一收敛模式.
        "backtest.timeout_s": (
            _FieldType.INT,
            1800,
            "MT_BACKTEST_TIMEOUT_S",
            None,
            None,
        ),
        "backtest.results_dir": (
            _FieldType.STR,
            "logs/backtest_results",
            "MT_BACKTEST_RESULTS_DIR",
            None,
            None,
        ),
        # AC-20260725-03: 回测 worker 子进程解释器覆盖 (部署级旋钮).
        # 空串 = 用 sys.executable. 注册后 ConfigManager 可见, yaml/runtime 覆盖不再静默失效.
        "backtest.python_exe": (
            _FieldType.STR,
            "",
            "MT_BACKTEST_PYTHON_EXE",
            None,
            None,
        ),
    }

    # ── C-P1-4: 值域校验器 ──────────────────────────────────────────────────
    # 关键风控参数不允许 0 / 负值，防止配置错误导致风控失效。
    # validate() 在 ConfigManager.load_all() 中自动调用。
    #
    # 2026-06-12 决策(C-P1-4 遗留收口): min=1 是有意取缔 "0 = 禁用/不限制"
    # 旧语义,不开 0 白名单 —— 逐键核对过消费方,0 对它们从来不是"禁用":
    #   - max_daily_loss: DailyLossGuard 构造期 <=0 直接 raise(强制守卫无开关);
    #   - max_position_qty / max_position_value: 无下单路径执行点(仅聚合展示);
    #   - 其余键: 消费方直接比较,0 = 拒所有单(fail-closed)。
    # 注意: risk.engine_position.max_position(MT_RISK_ENGINE_MAX_POSITION,默认 0,
    # A股 0=不限/期货 0=拒增仓 PR#463)**必须保持不在本表**,契约测试见
    # tests/test_configs_validators_zero_semantics.py。
    VALIDATORS: dict[str, tuple[str, Any, Any]] = {
        # key → (description, min_value, max_value)
        "risk.net_exposure.max": ("净敞口上限", 1, None),
        "risk.net_exposure.max_gross": ("毛敞口上限", 1, None),
        "risk.daily_loss.max_daily_loss": ("日最大亏损", 1, None),
        "risk.max_notional_per_order": ("单笔最大名义金额", 1, None),
        "risk.position_limits.max_position_qty": ("最大持仓量", 1, None),
        "risk.position_limits.max_position_value": ("最大持仓市值", 1, None),
        "risk.position_limits.max_total_notional": ("总名义金额上限", 1, None),
        "risk.compliance.max_single_concentration": ("单标的集中度上限%", 0.01, 100.0),
        "risk.compliance.max_industry_concentration": ("行业集中度上限%", 0.01, 100.0),
        "risk.fat_finger.multiplier": ("胖手指倍数", 1.0, None),
        "risk.circuit_breaker.failure_threshold": ("熔断失败阈值", 1, None),
        "risk.circuit_breaker.open_duration_seconds": ("熔断开启时长", 0.1, None),
    }

    _BACKENDS = frozenset({"direct", "bigqmt_rpc"})
    _BIGQMT_REQUIRED_FIELDS = (
        "xtquant.bigqmt.bridge_id",
        "xtquant.bigqmt.account_id",
        "xtquant.bigqmt.client_id",
        "xtquant.bigqmt.redis_host",
        "xtquant.bigqmt.redis_namespace",
        "xtquant.bigqmt.schema_version",
        "xtquant.bigqmt.cursor_dir",
    )
    _BIGQMT_DIRECT_FIELDS = (
        "xtquant.conn_mode",
        "xtquant.data_port",
        "xtquant.token",
        "xtquant.userdata_dir",
        "xtquant.data_enabled",
        "xtquant.trader_enabled",
        "xtquant.exec_enabled",
        "xtquant.only",
    )
    # 双域部署（2026-12-03 现场 P1）：行情走 MiniQMT 直连（miniquote_xtdata）、
    # 执行走 BigQMT RPC 是合法组合。下列字段只属于**数据域**，声明了 MiniQMT
    # data_profile 时与 bigqmt_rpc 共存不冲突；其余 direct 字段仍属执行域，
    # 与 bigqmt_rpc 真互斥（fail-closed 不放松，见 run_bigqmt_launcher 的
    # ``_DIRECT_EXECUTION_KEYS`` 同口径）。
    _BIGQMT_DATA_DOMAIN_DIRECT_FIELDS = frozenset(
        {
            "xtquant.conn_mode",
            "xtquant.data_port",
            "xtquant.token",
            "xtquant.userdata_dir",
            "xtquant.data_enabled",
            "xtquant.only",
        }
    )
    _BIGQMT_MINIQMT_DATA_PROFILES = frozenset(
        {"miniquote_xtdata", "miniquote_xtdata_realtime", "miniqmt_xtdata"}
    )

    @classmethod
    def validate_backend_config(
        cls,
        values: Mapping[str, Any],
        *,
        require_fields: bool = False,
    ) -> list[str]:
        """校验 xtquant backend 互斥关系，返回稳定顺序的违规描述。

        ``direct`` 是历史 MiniQMT profile 的兼容默认；BigQMT 发行 profile
        必须显式选择 ``bigqmt_rpc``，并由调用方传 ``require_fields=True``
        开启身份/Redis/schema 的完整性校验。该分层允许配置管理器在读取
        逐项 runtime override 时保留可构造性，同时让启动/preflight 入口
        对不完整 BigQMT 配置 fail-closed。

        双域部署（2026-12-03）：``xtquant.data_profile`` 显式声明
        ``miniquote_xtdata``（含别名）时，行情域直连字段（userdata_dir /
        data_enabled / only / conn_mode / data_port / token）是合法数据面，
        不判冲突；执行域直连字段（trader_enabled / exec_enabled）仍与
        ``bigqmt_rpc`` 互斥并 fail-closed。未声明 MiniQMT 行情 profile 时
        保持全量互斥判据。
        """
        backend = str(values.get("xtquant.backend", "")).strip().lower()
        if backend not in cls._BACKENDS:
            return [
                f"xtquant.backend 必须为 direct 或 bigqmt_rpc（当前 {backend!r}）；禁止隐式 fallback"
            ]
        if backend == "direct":
            # BigQMT 身份一旦出现，不能被 direct profile 静默吞掉。
            for key in (
                "xtquant.bigqmt.bridge_id",
                "xtquant.bigqmt.account_id",
                "xtquant.bigqmt.client_id",
            ):
                if str(values.get(key, "")).strip():
                    return [f"{key} 与 direct 冲突，禁止同时配置 BigQMT 字段"]
            return []

        violations: list[str] = []
        if require_fields:
            for key in cls._BIGQMT_REQUIRED_FIELDS:
                if not str(values.get(key, "")).strip():
                    violations.append(f"{key} 必须显式配置")
            port = values.get("xtquant.bigqmt.redis_port", 6379)
            try:
                if int(port) <= 0 or int(port) > 65535:
                    violations.append("xtquant.bigqmt.redis_port 必须在 1..65535")
            except (TypeError, ValueError):
                violations.append("xtquant.bigqmt.redis_port 必须为整数")

        history_mode = str(values.get("xtquant.bigqmt.history_mode", "")).strip().lower()
        if history_mode and history_mode not in {"disabled", "offline_readonly"}:
            violations.append("xtquant.bigqmt.history_mode 仅允许 disabled/offline_readonly")

        # 显式声明 MiniQMT 行情 profile ⇒ 数据域直连字段合法（双域部署）。
        # 未声明时保持原全量互斥判据，避免把「未证明是数据域」的字段静默放行。
        data_profile = str(values.get("xtquant.data_profile", "")).strip().lower()
        miniqmt_data_domain = data_profile in cls._BIGQMT_MINIQMT_DATA_PROFILES
        for key in cls._BIGQMT_DIRECT_FIELDS:
            if miniqmt_data_domain and key in cls._BIGQMT_DATA_DOMAIN_DIRECT_FIELDS:
                continue
            value = values.get(key)
            safe = value in (None, "", 0, False, "local")
            if not safe:
                violations.append(f"{key} 与 bigqmt_rpc 冲突，禁止 direct/MiniQMT 字段")
        return violations

    @classmethod
    def keys(cls) -> list[str]:
        return list(cls.FIELDS.keys())

    @classmethod
    def field_info(cls, key: str) -> tuple[str, Any, str, str | None, str | None] | None:
        return cls.FIELDS.get(key)

    @classmethod
    def validate(cls, key: str, value: Any) -> list[str]:
        """校验配置值是否在合法值域内，返回违规描述列表（空=合法）."""
        violations: list[str] = []
        spec = cls.VALIDATORS.get(key)
        if spec is None:
            return violations
        desc, min_val, max_val = spec
        # DECIMAL 类型默认值是字符串，转 float 比较
        cmp_val = float(value) if isinstance(value, (str, int)) else value
        # 非有限值(NaN / +Inf)对任何带数值域(min/max)的风控键都非法:
        # ``float('inf') < min`` 与 ``float('nan') < min`` 均恒为 False → 会静默穿过下界
        # 校验 → load_all 不 fail-fast → 风控被静默禁用(如 MT_RISK_MAX_DAILY_LOSS=Infinity
        # 绕过日内亏损硬限制)。这里在唯一权威闸口对全部风控数值键一次性拦截。
        # (-Inf 本会被下方 < min 拦下,但统一在此 fail-fast 更清晰;NaN 还能避免
        #  下方 ``cmp_val < min_val`` 对 Decimal('NaN') 抛 InvalidOperation。)
        try:
            _fval = float(cmp_val)
        except (TypeError, ValueError):
            _fval = None
        if _fval is not None and not math.isfinite(_fval):
            violations.append(f"{desc}({key})={value} 为非有限值(NaN/Inf)，风控可能失效")
            return violations
        if min_val is not None and cmp_val < min_val:
            violations.append(f"{desc}({key})={value} 小于最小值 {min_val}，风控可能失效")
        if max_val is not None and cmp_val > max_val:
            violations.append(f"{desc}({key})={value} 大于最大值 {max_val}，配置可能有误")
        return violations


__all__ = ["ConfigSchema", "_FieldType"]
