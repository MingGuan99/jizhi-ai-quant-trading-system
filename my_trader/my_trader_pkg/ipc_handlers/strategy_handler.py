"""策略生命周期管理处理器 (C-06 收敛拆分).

从 ipc_dispatcher.py 抽出（C-06 God Object CommandDispatcher 收敛，第 1 步拆分）.

包含：
  - _on_strategy_start: 启动策略
  - _on_strategy_stop: 停止策略
  - _on_strategy_pause: 暂停策略
  - _on_strategy_resume: 恢复策略
  - _on_update_params: 更新策略参数
"""

from __future__ import annotations

import asyncio
import logging
import math
from typing import Any

from my_trader_pkg.ipc_handlers.base import CommandHandler

logger = logging.getLogger(__name__)


class StrategyHandler(CommandHandler):
    """策略生命周期管理处理器."""

    _ALLOWED_PARAM_KEYS = frozenset(
        {
            "trade_size",
            "imbalance_threshold",
            "rsi_period",
            "ema_fast",
            "ema_slow",
            "fast_ema_period",
            "slow_ema_period",
            "fast_period",
            "slow_period",
            "signal_period",
            "max_position",
            "stop_loss_pct",
            "take_profit_pct",
            "order_type",
            "time_in_force",
            "spread_threshold",
            "overbought",
            "oversold",
            "bollinger_period",
            "bollinger_std_multiplier",
            "atr_period",
            "atr_stop_multiplier",
            "sma_period",
            "std_multiplier",
            "order_quantity_precision",
            "close_retry_max",
            "close_positions_on_stop",
        }
    )

    _INDICATOR_PERIOD_KEYS = frozenset(
        {
            "rsi_period",
            "fast_ema_period",
            "slow_ema_period",
            "fast_period",
            "slow_period",
            "signal_period",
            "bollinger_period",
            "atr_period",
            "sma_period",
        }
    )

    def _publish_status(self, strategy_id: str, status: str) -> None:
        """向 Web 实时推送策略状态变更 (P2-20260527-01 第2部分).

        Best-effort: bridge 未注入 (dry-run / 单测) 或 publish 抛错均不影响
        handler 成功返回. 与 snapshot_provider 同口径: RUNNING/STOPPED/PAUSED.
        """
        bridge = self.event_bridge
        if bridge is None:
            return
        try:
            bridge.publish_strategy_status({"strategy_id": strategy_id, "status": status})
        except Exception:
            logger.warning(
                "publish_strategy_status 失败 (strategy=%s, status=%s)",
                strategy_id,
                status,
                exc_info=True,
            )

    async def on_strategy_start(self, payload: dict[str, Any]) -> dict[str, Any]:
        name = str(payload.get("strategy_name", ""))
        if not name:
            err = "strategy_start requires strategy_name"
            self.audit("strategy_start", payload, False, err)
            return {"success": False, "error": err}

        strat = self.strategies.get(name)
        if strat is None:
            err = f"strategy {name!r} not registered"
            self.audit("strategy_start", payload, False, err)
            return {"success": False, "error": err}

        try:
            start_fn = getattr(strat, "start", None)
            if not callable(start_fn):
                err = f"strategy {name!r} has no start() method"
                self.audit("strategy_start", payload, False, err)
                return {"success": False, "error": err}
            result = start_fn()
            if asyncio.iscoroutine(result):
                await result
            self.audit("strategy_start", payload, True, None)
            self._publish_status(name, "RUNNING")
            return {"success": True, "strategy": name}
        except Exception as e:
            logger.exception("strategy_start 执行异常")
            self.audit("strategy_start", payload, False, str(e))
            return {"success": False, "error": str(e)}

    async def on_strategy_stop(self, payload: dict[str, Any]) -> dict[str, Any]:
        name = str(payload.get("strategy_name", ""))
        if not name:
            err = "strategy_stop requires strategy_name"
            self.audit("strategy_stop", payload, False, err)
            return {"success": False, "error": err}

        strat = self.strategies.get(name)
        if strat is None:
            err = f"strategy {name!r} not registered"
            self.audit("strategy_stop", payload, False, err)
            return {"success": False, "error": err}

        try:
            stop_fn = getattr(strat, "stop", None)
            if not callable(stop_fn):
                err = f"strategy {name!r} has no stop() method"
                self.audit("strategy_stop", payload, False, err)
                return {"success": False, "error": err}
            result = stop_fn()
            if asyncio.iscoroutine(result):
                await result
            self.audit("strategy_stop", payload, True, None)
            self._publish_status(name, "STOPPED")
            return {"success": True, "strategy": name}
        except Exception as e:
            logger.exception("strategy_stop 执行异常")
            self.audit("strategy_stop", payload, False, str(e))
            return {"success": False, "error": str(e)}

    async def on_strategy_pause(self, payload: dict[str, Any]) -> dict[str, Any]:
        name = str(payload.get("strategy_name", ""))
        if not name:
            err = "strategy_pause requires strategy_name"
            self.audit("strategy_pause", payload, False, err)
            return {"success": False, "error": err}

        strat = self.strategies.get(name)
        if strat is None:
            err = f"strategy {name!r} not registered"
            self.audit("strategy_pause", payload, False, err)
            return {"success": False, "error": err}

        try:
            pause_fn = getattr(strat, "pause", None)
            if not callable(pause_fn):
                err = f"strategy {name!r} has no pause() method"
                self.audit("strategy_pause", payload, False, err)
                return {"success": False, "error": err}
            result = pause_fn()
            if asyncio.iscoroutine(result):
                await result
            self.audit("strategy_pause", payload, True, None)
            self._publish_status(name, "PAUSED")
            return {"success": True, "strategy": name}
        except Exception as e:
            logger.exception("strategy_pause 执行异常")
            self.audit("strategy_pause", payload, False, str(e))
            return {"success": False, "error": str(e)}

    async def on_strategy_resume(self, payload: dict[str, Any]) -> dict[str, Any]:
        name = str(payload.get("strategy_name", ""))
        if not name:
            err = "strategy_resume requires strategy_name"
            self.audit("strategy_resume", payload, False, err)
            return {"success": False, "error": err}

        strat = self.strategies.get(name)
        if strat is None:
            err = f"strategy {name!r} not registered"
            self.audit("strategy_resume", payload, False, err)
            return {"success": False, "error": err}

        try:
            resume_fn = getattr(strat, "resume", None)
            if not callable(resume_fn):
                err = f"strategy {name!r} has no resume() method"
                self.audit("strategy_resume", payload, False, err)
                return {"success": False, "error": err}
            result = resume_fn()
            if asyncio.iscoroutine(result):
                await result
            self.audit("strategy_resume", payload, True, None)
            self._publish_status(name, "RUNNING")
            return {"success": True, "strategy": name}
        except Exception as e:
            logger.exception("strategy_resume 执行异常")
            self.audit("strategy_resume", payload, False, str(e))
            return {"success": False, "error": str(e)}

    async def on_update_params(self, payload: dict[str, Any]) -> dict[str, Any]:
        name = str(payload.get("strategy_name", ""))
        params = payload.get("parameters")
        if not name:
            err = "update_params requires strategy_name"
            self.audit("update_params", payload, False, err)
            return {"success": False, "error": err}
        if not isinstance(params, dict) or not params:
            err = "update_params requires non-empty parameters dict"
            self.audit("update_params", payload, False, err)
            return {"success": False, "error": err}

        disallowed = set(params.keys()) - self._ALLOWED_PARAM_KEYS
        if disallowed:
            err = f"参数白名单校验失败，不允许的键: {disallowed}"
            self.audit("update_params", payload, False, err)
            return {"success": False, "error": err}

        # I-P1-5: 数值参数校验 —— 拒绝 NaN/Inf/负数
        # 二次审计修正: 删除未使用的 _POSITIVE_KEYS 死代码; 扩展负数检查覆盖
        # multiplier/threshold/retry 等键 (ema_fast/ema_slow/std_multiplier 等应为非负)
        _NEGATIVE_FORBIDDEN_KEYWORDS = (
            "size",
            "qty",
            "quantity",
            "position",
            "period",
            "multiplier",
            "threshold",
            "retry",
            "count",
            "ema",
        )
        for k, v in params.items():
            if isinstance(v, bool):
                continue  # bool 是合法的开关参数
            if isinstance(v, (int, float)):
                if math.isnan(v) or math.isinf(v):
                    err = f"参数 {k}={v} 包含 NaN/Inf, 拒绝更新"
                    self.audit("update_params", payload, False, err)
                    return {"success": False, "error": err}
                if v < 0 and any(kw in k.lower() for kw in _NEGATIVE_FORBIDDEN_KEYWORDS):
                    err = f"参数 {k}={v} 为负数, 拒绝更新"
                    self.audit("update_params", payload, False, err)
                    return {"success": False, "error": err}

        strat = self.strategies.get(name)
        if strat is None:
            err = f"strategy {name!r} not registered"
            self.audit("update_params", payload, False, err)
            return {"success": False, "error": err}

        try:
            updates: dict[str, Any] = {}
            unknown_keys: list[str] = []
            update_fn = getattr(strat, "update_params", None)
            if callable(update_fn):
                result = update_fn(params)
                if asyncio.iscoroutine(result):
                    result = await result
                # 债-14 (2026-09-14): 必须解析策略返回值的 error —— 旧实现
                # 丢弃返回值、无条件 updates=dict(params) 并 audit(True),
                # 策略内部失败(如 msgspec replace TypeError)被吞成成功,
                # 运维看到 success 而实盘参数实际未变。
                if isinstance(result, dict) and result.get("error"):
                    err = f"策略 update_params 失败: {result['error']}"
                    self.audit("update_params", payload, False, err)
                    return {"success": False, "error": err}
                updates = dict(params)
            else:
                config = getattr(strat, "config", None)
                if config is None:
                    err = f"strategy {name!r} has no update_params() method and no config attribute"
                    self.audit("update_params", payload, False, err)
                    return {"success": False, "error": err}
                try:
                    from my_trader_pkg.common.config_replace import (
                        apply_strategy_config,
                        replace_config,
                    )

                    updates = {k: v for k, v in params.items() if hasattr(config, k)}
                    unknown_keys = [k for k in params if not hasattr(config, k)]
                    if unknown_keys:
                        logger.warning(
                            f"update_params: strategy {name!r} config has no attributes {unknown_keys}, skipped"
                        )
                    new_config = replace_config(config, **updates)
                    apply_strategy_config(strat, new_config)
                except Exception as replace_err:
                    err = f"策略参数更新失败(frozen config): {replace_err}"
                    self.audit("update_params", payload, False, err)
                    return {"success": False, "error": err}
            self.audit("update_params", payload, True, None)
            warnings: list[str] = []
            changed_indicators = set(updates.keys()) & self._INDICATOR_PERIOD_KEYS
            if changed_indicators:
                warnings.append(
                    f"指标周期参数 {changed_indicators} 已更新，"
                    f"指标需要历史数据回放重新预热才能完全生效."
                )
            return {
                "success": True,
                "strategy": name,
                "updated_params": list(updates.keys()),
                "unknown_params": unknown_keys,
                "warnings": warnings if warnings else None,
            }
        except Exception as e:
            logger.exception("update_params 执行异常")
            self.audit("update_params", payload, False, str(e))
            return {"success": False, "error": str(e)}
