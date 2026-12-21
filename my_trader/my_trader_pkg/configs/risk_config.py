"""配置管理领域访问器 —— 风控配置 (D-06/D-02 收敛, 2026-05-07)

从 ``ConfigManager`` God Object 中提取风控相关配置的便捷类型化访问接口。
所有方法委托 ``config_manager.get_config()`` (单例)。

D-02 收敛（2026-05-07）:
  键名与 ``ConfigManager.ConfigSchema.FIELDS`` 全对齐.
  新增缺失键 ``risk.net_exposure.max_pct`` (0.95) 和 ``risk.engine_position.max_pct`` (0.30).

A-5 清偿（2026-09-23，冗余消除专项裁决；RD-409）:
  原 23 个静态访问器中 **20 个零生产调用**（各守卫改直读 ``ConfigManager`` 后的
  中间层残留，见 `docs/audit-archive/batch-20260930/冗余消除专项_第1-2波_证据包_20260922.md` RD-409），已删除；
  连带其默认值一并清偿（不再有第二处声明）。
  仅保留 3 个 ``emergency_*`` 方法 —— 唯一消费方 ``ipc_handlers/risk_handler.py``
  （紧急停止/撤单超时，钱侧链路）。

A-5 第二步（2026-09-23）:
  三个方法的 inline default 收敛到 ``common/config_constants.py::RISK_DEFAULTS``
  （与 schema 权威默认逐字段相等，零语义变化）。
"""

from __future__ import annotations

from my_trader_pkg.common.config_constants import RISK_DEFAULTS

from ._accessor import current_config as _get_config


class RiskConfig:
    """风控守卫配置 (类型化便捷访问器)."""

    @staticmethod
    def emergency_stop_strategy_timeout() -> float:
        return _get_config().get_float(
            "risk.global.emergency_stop_strategy_timeout",
            RISK_DEFAULTS["emergency_stop_strategy_timeout"],
        )

    @staticmethod
    def emergency_cancel_strategy_timeout() -> float:
        return _get_config().get_float(
            "risk.global.emergency_cancel_strategy_timeout",
            RISK_DEFAULTS["emergency_cancel_strategy_timeout"],
        )

    @staticmethod
    def emergency_cancel_all_timeout() -> float:
        return _get_config().get_float(
            "risk.global.emergency_cancel_all_timeout",
            RISK_DEFAULTS["emergency_cancel_all_timeout"],
        )


risk_config = RiskConfig()
