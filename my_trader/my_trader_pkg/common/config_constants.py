"""统一配置常量 — 集中管理所有业务参数.

P05 收敛 (2026-05-07):
  - 将配置键名统一管理
  - 优先复用 nautilus_trader 原生配置能力

R-18 评估 (2026-05-09) → R-29 收敛 (2026-05-10)
===================================================
``@dataclass`` 快照 (``RiskConfigSnapshot`` / ``WormConfig`` / ...) ;
``_build_config(cls, field_specs)`` 泛型工厂消除 getter boilerplate.

R-32 死代码清理 (2026-05-10)
===================================================
删除 8 个零外部引用的 dataclass (EodConfig / MarketConfig / IpcConfig /
MetricsConfig / EngineConfig / VpnConfig / SecurityConfig / DrConfig)
及配套的 8 个 getter、8 个 _FIELDS tuple、_ENV_MAPPING、
migrate_env_to_config（全仓库零调用）。

A-5 死配置清理 (2026-09-23，冗余消除专项裁决；RD-411)
===================================================
删除 ``ComplianceConfig`` 及其唯一取数入口 ``get_compliance_config``（生产零调用；
``compliance.*`` 六键在 schema 侧保留，等待 RD-412 键链统一处置）,
并删除 ``RiskConfigSnapshot`` 七个零读取字段（详见该类 docstring）。
``get_conditional_config`` **保留** —— 证据包原判「零生产调用」在本树已被证伪：
``conditional/conditional_orders.py:220`` 为其真实消费方。

A-5 第二步·默认值单源化 (2026-09-23，裁决 A-5)
=============================================
风控默认值此前**四处分叉**（schema / 本模块 fallback / dataclass 字段默认 /
builder 内联 default），是 ``max_notional_per_order`` 100× 漂移（2026-09-15）的
结构根因。本轮把「本模块 + dataclass + builder + RiskConfig 方法」这四处**字面量**
收敛到本文件唯一字典 ``RISK_DEFAULTS``：

  - ``RiskConfigSnapshot`` 字段默认 ← ``RISK_DEFAULTS``
  - ``_RISK_FIELDS`` 的 fallback（第 4 元）← ``RISK_DEFAULTS``
  - ``HxRiskEngineConfig`` 字段默认 ← ``RISK_DEFAULTS``（跨模块 import）
  - ``build_risk_engine_config`` 的 ``_override`` default ← ``RISK_DEFAULTS``
  - ``RiskConfig.emergency_*`` 三个方法的 inline default ← ``RISK_DEFAULTS``

**schema 仍为运行期权威**（ConfigManager 走 env > yaml > schema），``RISK_DEFAULTS``
只消灭「同一值被写 N 遍」的漂移温床；``risk.engine.debug`` /
``risk.engine.graceful_shutdown`` / ``risk.engine.qsize`` 三键**不在 schema**，
``RISK_DEFAULTS`` 是它们唯一的声明处（见 PR「需人工复核」清单）。
逐字段 diff 表与「默认值零变化」钉子见
``tests/test_risk_config_defaults_single_source_s1.py``。

使用方式
--------
>>> from my_trader_pkg.common.config_constants import get_risk_config, get_conditional_config
>>> risk_cfg = get_risk_config()

配置键命名规范
--------------
- 风控参数: risk.xxx (如 risk.max_daily_loss)
- 条件单参数: conditional.xxx (如 conditional.max_total)
- 华鑫凭证: huaxin.xxx (如 huaxin.account)
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from decimal import Decimal
from typing import Any

from my_trader_pkg.env_utils import env_str_raw

logger = logging.getLogger(__name__)


# ─────────────────────────────────────────────────────────────────────────────
# 风控默认值单源表（A-5 第二步，2026-09-23）
# -----------------------------------------------------------------------------
# 本字典是「风控默认值」在本仓库侧的**唯一字面量声明处**：快照 dataclass 字段默认、
# _RISK_FIELDS 的 fallback、HxRiskEngineConfig 字段默认、build_risk_engine_config
# 的 _override default、RiskConfig.emergency_* 方法 inline default 全部由此派生。
# 改默认值请改这里；改完 tests/test_risk_config_defaults_single_source_s1.py 会强制你
# 同步逐字段 diff 表（该钉硬编码了基线值）。
# ─────────────────────────────────────────────────────────────────────────────

RISK_DEFAULTS: dict[str, Any] = {
    # ── Fat Finger 簇（消费方 risk/fat_finger_guard.py）─────────────────────
    "fat_finger_multiplier": 10.0,
    "fat_finger_min_samples": 5,
    "fat_finger_window_size": 20,
    "fat_finger_abs_max_qty": 1000000.0,
    "fat_finger_max_notional": 50000.0,
    "fat_finger_max_nav_ratio": 0.10,
    "fat_finger_strict_on_insufficient": True,
    # ── HxRiskEngineConfig：NT RiskEngine 参数簇 ────────────────────────────
    "bypass": False,
    "max_order_submit_rate": "10/00:00:01",
    "max_order_modify_rate": "5/00:00:01",
    # 2026-09-15 清偿：旧默认 100000.0 是 A-10 收敛前残留，与 schema 差 100×。
    "max_notional_per_order": 10_000_000.0,
    "debug": False,
    "graceful_shutdown_on_exception": True,
    "qsize": 1024,
    # ── HxRiskEngineConfig：开关回显簇（执行点在各自守卫内）────────────────
    "circuit_breaker_enabled": True,
    "fat_finger_enabled": True,
    # ── HxRiskEngineConfig：日内亏损簇 ──────────────────────────────────────
    "max_daily_loss": Decimal(50000),
    "daily_loss_auto_stop": True,
    # ── HxRiskEngineConfig：Engine 级仓位硬限制簇 ──────────────────────────
    "engine_position_guard_enabled": True,
    "engine_max_position": 0,
    # ── HxRiskEngineConfig：订单速率簇 ──────────────────────────────────────
    "order_rate_limits_enabled": False,
    "max_orders_per_second": 10,
    "max_cancels_per_second": 20,
    "burst_size": 3,
    # ── RiskConfig：紧急停止/撤单超时（消费方 ipc_handlers/risk_handler.py）──
    "emergency_stop_strategy_timeout": 0.5,
    "emergency_cancel_strategy_timeout": 0.5,
    "emergency_cancel_all_timeout": 0.5,
}

# ─────────────────────────────────────────────────────────────────────────────
# 配置数据类（仅保留有外部引用的）
# ─────────────────────────────────────────────────────────────────────────────


@dataclass
class RiskConfigSnapshot:
    """风控配置数据快照（D-08 收敛 2026-05-08）.

    A-5 清偿（2026-09-23，冗余消除专项裁决；RD-411）：原 14 字段中 7 个**零读取**
    字段（``max_daily_loss`` / ``max_net_exposure`` / ``max_gross_exposure`` /
    ``max_drawdown_pct`` / ``max_drawdown_abs`` / ``sector_default_max`` /
    ``engine_max_position``）已删除 —— 唯一消费者 ``risk/fat_finger_guard.py``
    只读 ``fat_finger_*`` 七字段（各守卫的其余风控值一律直读 ``ConfigManager``）。
    保留字段 = 有认证读取方的 ``fat_finger_*`` 七字段。

    A-5 第二步：字段默认不再内联字面量，统一取 ``RISK_DEFAULTS``。
    """

    fat_finger_multiplier: float = RISK_DEFAULTS["fat_finger_multiplier"]
    fat_finger_min_samples: int = RISK_DEFAULTS["fat_finger_min_samples"]
    fat_finger_window_size: int = RISK_DEFAULTS["fat_finger_window_size"]
    fat_finger_abs_max_qty: float = RISK_DEFAULTS["fat_finger_abs_max_qty"]
    fat_finger_max_notional: float = RISK_DEFAULTS["fat_finger_max_notional"]
    fat_finger_max_nav_ratio: float = RISK_DEFAULTS["fat_finger_max_nav_ratio"]
    fat_finger_strict_on_insufficient: bool = RISK_DEFAULTS["fat_finger_strict_on_insufficient"]


@dataclass
class WormConfig:
    """C-18 收敛：WORM 审计配置."""

    backend: str = "local"
    s3_bucket: str = ""
    azure_container: str = ""
    local_dir: str = "logs/audit_worm_archive"
    chain_file: str = "logs/audit_hash_chain.jsonl"
    object_prefix: str = "audit/huaxin/"
    retention_days: int = 2555
    cron_hour_utc8: str = "00:30"
    s3_retry_max_attempts: int = 10
    verifier_alert_webhook: str = ""
    verifier_interval_min: int = 60


@dataclass
class AlertConfig:
    """C-18 收敛：告警配置."""

    telegram_chat_id: str = ""
    telegram_token: str = ""
    dingtalk_webhook: str = ""
    wechat_webhook: str = ""
    feishu_webhook: str = ""
    slack_webhook: str = ""
    email_smtp: str = ""


@dataclass
class ConditionalConfig:
    """C-18 收敛：条件单配置."""

    allowed_strategies: str = ""
    max_per_instrument: int = 50
    max_total: int = 500
    max_retries: int = 3
    retry_delay: float = 1.0
    clean_interval: float = 60.0
    failed_retention_sec: int = 86400
    event_dedup_window: float = 5.0
    both_filled_retention_sec: int = 604800


@dataclass
class HuaxinCredentialConfig:
    """C-18 收敛：华鑫凭证配置."""

    account: str = ""
    password: str = ""
    account_name: str = ""
    front_address: str = ""
    sim_md_front: str = ""
    sim_trade_front: str = ""
    l1_md_front: str = ""
    fens_addr: str = ""
    shanghai_shareholder: str = ""
    shenzhen_shareholder: str = ""


# ─────────────────────────────────────────────────────────────────────────────
# 配置获取 — 统一泛型工厂 (R-29 收敛 2026-05-10)
# ─────────────────────────────────────────────────────────────────────────────


def _build_config(cls: Any, field_specs: list[tuple[str, str, str, Any]]) -> Any:
    """通用配置快照构建器。

    field_specs: [(field_name, config_key, getter_name, default), ...]
    getter_name 对应 ConfigManager 的方法: "get" | "get_int" | "get_float" | "get_decimal" | "get_bool"
    """
    from my_trader_pkg.configs import get_config

    cfg = get_config()
    kwargs = {}
    for field_name, config_key, getter_name, default in field_specs:
        getter = getattr(cfg, getter_name)
        kwargs[field_name] = getter(config_key, default)
    return cls(**kwargs)


# A-5 第二步（2026-09-23）：fallback 不再内联字面量 —— 与快照 dataclass 字段默认
# 同源，均取 ``RISK_DEFAULTS``，消除「同值两处声明」的漂移温床。
# （ConfigManager 走 schema 时本 fallback 为死代码，保留仅为契约与变异覆盖。）
_RISK_FIELDS = [
    (
        "fat_finger_multiplier",
        "risk.fat_finger.multiplier",
        "get_float",
        RISK_DEFAULTS["fat_finger_multiplier"],
    ),
    (
        "fat_finger_min_samples",
        "risk.fat_finger.min_samples",
        "get_int",
        RISK_DEFAULTS["fat_finger_min_samples"],
    ),
    (
        "fat_finger_window_size",
        "risk.fat_finger.window_size",
        "get_int",
        RISK_DEFAULTS["fat_finger_window_size"],
    ),
    (
        "fat_finger_abs_max_qty",
        "risk.fat_finger.abs_max_qty",
        "get_float",
        RISK_DEFAULTS["fat_finger_abs_max_qty"],
    ),
    (
        "fat_finger_max_notional",
        "risk.fat_finger.max_notional",
        "get_float",
        RISK_DEFAULTS["fat_finger_max_notional"],
    ),
    (
        "fat_finger_max_nav_ratio",
        "risk.fat_finger.max_nav_ratio",
        "get_float",
        RISK_DEFAULTS["fat_finger_max_nav_ratio"],
    ),
    (
        "fat_finger_strict_on_insufficient",
        "risk.fat_finger.strict_on_insufficient",
        "get_bool",
        RISK_DEFAULTS["fat_finger_strict_on_insufficient"],
    ),
]

_WORM_FIELDS = [
    ("backend", "worm.backend", "get", "local"),
    ("s3_bucket", "worm.s3_bucket", "get", ""),
    ("azure_container", "worm.azure_container", "get", ""),
    ("local_dir", "worm.local_dir", "get", "logs/audit_worm_archive"),
    ("chain_file", "worm.chain_file", "get", "logs/audit_hash_chain.jsonl"),
    ("object_prefix", "worm.object_prefix", "get", "audit/huaxin/"),
    ("retention_days", "worm.retention_days", "get_int", 2555),
    ("cron_hour_utc8", "worm.cron_hour_utc8", "get", "00:30"),
    ("s3_retry_max_attempts", "worm.s3_retry_max_attempts", "get_int", 10),
    ("verifier_alert_webhook", "worm.verifier_alert_webhook", "get", ""),
    ("verifier_interval_min", "worm.verifier_interval_min", "get_int", 60),
]

_ALERT_FIELDS = [
    ("telegram_chat_id", "alert.telegram_chat_id", "get", ""),
    ("telegram_token", "alert.telegram_token", "get", ""),
    ("dingtalk_webhook", "alert.dingtalk_webhook", "get", ""),
    ("wechat_webhook", "alert.wechat_webhook", "get", ""),
    ("feishu_webhook", "alert.feishu_webhook", "get", ""),
    ("slack_webhook", "alert.slack_webhook", "get", ""),
    ("email_smtp", "alert.email_smtp", "get", ""),
]

_CONDITIONAL_FIELDS = [
    ("allowed_strategies", "conditional.allowed_strategies", "get", ""),
    ("max_per_instrument", "conditional.max_per_instrument", "get_int", 50),
    ("max_total", "conditional.max_total", "get_int", 500),
    ("max_retries", "conditional.max_retries", "get_int", 3),
    ("retry_delay", "conditional.retry_delay", "get_float", 1.0),
    ("clean_interval", "conditional.clean_interval", "get_float", 60.0),
    ("failed_retention_sec", "conditional.failed_retention_sec", "get_int", 86400),
    ("event_dedup_window", "conditional.event_dedup_window", "get_float", 5.0),
    ("both_filled_retention_sec", "conditional.both_filled_retention_sec", "get_int", 604800),
]

_HUAXIN_CREDENTIAL_FIELDS = [
    ("account", "huaxin.account", "get", ""),
    ("password", "huaxin.password", "get", ""),
    ("account_name", "huaxin.account_name", "get", ""),
    ("front_address", "huaxin.front_address", "get", ""),
    ("sim_md_front", "huaxin.sim_md_front", "get", ""),
    ("sim_trade_front", "huaxin.sim_trade_front", "get", ""),
    ("l1_md_front", "huaxin.l1_md_front", "get", ""),
    ("fens_addr", "huaxin.fens_addr", "get", ""),
    ("shanghai_shareholder", "huaxin.shanghai_shareholder", "get", ""),
    ("shenzhen_shareholder", "huaxin.shenzhen_shareholder", "get", ""),
]


def get_risk_config() -> RiskConfigSnapshot:
    return _build_config(RiskConfigSnapshot, _RISK_FIELDS)


def get_worm_config() -> WormConfig:
    return _build_config(WormConfig, _WORM_FIELDS)


def get_alert_config() -> AlertConfig:
    """告警通道配置快照 —— env-only 键**实时**读进程环境，不吃配置单例快照.

    2026-09-18 缺陷修复（引擎侧告警静默盲区根因）: ``alert.*`` 七个键在
    ``ConfigSchema`` 里全是 env-only（``yaml_path is None``），但 ``get_config()``
    单例在**首次**构建时把 ``os.environ`` 快照进 ``_values`` 且此后不再重算。
    长驻进程（``run_hft_engine``）的 **import 期**就会触发 ``get_config()``，
    早于 ``main()`` 里的 ``load_env_file()``（``run_hft_engine.py:2590``）⇒
    ``alert.feishu_webhook`` 被永久冻结为空串；``AlertNotifier`` 因此判定
    「零渠道可达」，引擎侧**全部** critical 告警（xtquant 账号状态异常 / 进程
    完整性心跳丢失 / 崩溃恢复未完成 / 盘中持仓对账停摆）只落
    ``logs/alert_notifier_fallback.jsonl``，用户一条都收不到。2026-09-18 实证该
    文件累计 663 条、时间跨度 09-17 09:33 → 09-18 12:09，其中 540 条来自引擎侧。

    修法：对 schema 标为 env-only 的键绕过快照、实时读环境变量。env-only 键
    的 yaml 来源本就不存在，快照纯属缓存，实时读是语义正解；YAML 字段（
    ``yaml_path is not None``）仍走 ``cfg.get``，行为不变。
    刻意**保留** ``getattr(cfg, getter_name)(config_key, default)`` 调用本身
    （即便随后被 env 覆盖），以维持 ``_build_config`` 既有契约与
    ``test_common_config_constants_killers_s1.py`` 的 getter/键名精确断言不漏。

    注：本函数**不**自行加载 ``.env``（那会让测试进程意外吃到仓库真实渠道
    配置）；加载仍由各进程入口负责，本处只保证「入口加载过的 env 一定生效」。
    """
    from my_trader_pkg.configs import get_config
    from my_trader_pkg.configs.schema import ConfigSchema

    cfg = get_config()
    kwargs: dict[str, Any] = {}
    for field_name, config_key, getter_name, default in _ALERT_FIELDS:
        # 先取快照值（保持既有 getter 契约/变异覆盖），再按 env-only 语义实时覆盖
        value = getattr(cfg, getter_name)(config_key, default)
        info = ConfigSchema.field_info(config_key)
        if info is not None and info[3] is None:  # yaml_path is None ⇒ env-only
            env_var = info[2]
            if env_var:
                # env 名由 schema 动态给出 ⇒ 走 env_utils 权威读取入口的**直读形态**
                # （env_str_raw = 只读进程环境、内部 strip、不经 ConfigManager）。
                # 不得用 env_str：它的 ConfigManager 第二优先级会回声快照旧值,
                # 正是本函数要绕开的冻结源（authority_sources.md「环境变量访问
                # 权威入口」）。
                # 必须**无条件**覆盖：仅在 live 非空时覆盖会让「变量被清空/删除」
                # 后继续返回首次构建时的旧值（2026-11 实测：宿主 .env 的
                # feishu webhook 被冻进快照，测试清空该变量后仍判为「有渠道」）。
                value = env_str_raw(env_var)
        kwargs[field_name] = value
    return AlertConfig(**kwargs)


def get_conditional_config() -> ConditionalConfig:
    return _build_config(ConditionalConfig, _CONDITIONAL_FIELDS)


def get_huaxin_credential_config() -> HuaxinCredentialConfig:
    return _build_config(HuaxinCredentialConfig, _HUAXIN_CREDENTIAL_FIELDS)


__all__ = [
    "AlertConfig",
    "ConditionalConfig",
    "HuaxinCredentialConfig",
    "RISK_DEFAULTS",
    "RiskConfigSnapshot",
    "WormConfig",
    "get_alert_config",
    "get_conditional_config",
    "get_huaxin_credential_config",
    "get_risk_config",
    "get_worm_config",
]
