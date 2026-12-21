"""紧急停止/风控/合规/基础设施健康处理器 (C-06 收敛拆分).

从 ipc_dispatcher.py 抽出（C-06 God Object CommandDispatcher 收敛，第 1 步拆分）.

包含：
  - _on_emergency_stop: 紧急停止
  - schedule_emergency_stop: 从非 async 上下文安全调度紧急停止
  - _on_risk_guards_status: 风控守卫状态聚合
  - _on_infra_health: 基础设施健康状态
"""

from __future__ import annotations

import asyncio
import logging
import math
from datetime import UTC, datetime
from typing import Any

from my_trader_pkg.configs.risk_config import risk_config
from my_trader_pkg.common.clock import clock

from my_trader_pkg.ipc_handlers.base import CommandHandler

logger = logging.getLogger(__name__)


class RiskHandler(CommandHandler):
    """紧急停止/风控/合规/基础设施健康处理器."""

    # R2-01（2026-09-17，U7 裁决）：v2 → **v3**。
    #
    # 契约变更（可验证契约，A 档）：``daily_loss`` 段新增
    # ``returns_history_status``（``OK`` / ``INSUFFICIENT_HISTORY`` / ``UNAVAILABLE``），
    # 并真正开始回传 ``returns_history``（此前因全库无任何类定义
    # ``get_returns_history``，``hasattr`` 恒 False → 该键恒缺失 →
    # Web ``/api/risk/report`` 的 ``returns`` 恒空）。
    #
    # 运营影响：**旧 ``schema_version="risk_guards.v2"`` 请求返回
    # ``SCHEMA_INCOMPATIBLE``**（兼容拒绝逻辑见 :meth:`on_risk_guards_status`，
    # 随本常量一起升到 v3）。消费方（``web_monitor/routers/extras.py``
    # ``/api/risk/report``）已同步改发 v3，并以 ``or "UNAVAILABLE"`` 兜底，
    # 故意**不回退隐式兼容**——本仓规则倾向可验证契约而非静默兼容。
    _RISK_STATUS_SCHEMA = "risk_guards.v3"

    @classmethod
    def _value_positions(
        cls,
        epg: Any,
        positions: dict[str, Any],
        *,
        pool_id: str | None = None,
    ) -> dict[str, Any]:
        """在 Engine 进程内把 EPG 数量接到唯一行情源，生成估值快照。

        Web 进程不能自行查行情，也不能把 ``market_value=0`` 当作真实市值。
        缺行情、无时间戳或过期行情都保留为 ``None``，并以结构化状态返回，
        让调用方按 ``DATA_UNAVAILABLE``/``STALE_DATA`` fail-closed。
        """
        account_id = str(getattr(epg, "account_id", "default"))
        resolved_pool = pool_id if pool_id is not None else getattr(epg, "pool_id", None)
        resolved_pool = str(resolved_pool) if resolved_pool is not None else None
        items: list[dict[str, Any]] = []
        missing: list[str] = []
        stale: list[str] = []
        try:
            from my_trader_pkg.configs.market_data_config import MarketDataConfig
            from my_trader_pkg.market.market_data_view import get_market_data_view

            view = get_market_data_view()
            max_age_sec = float(MarketDataConfig.quote_cache_max_age_seconds())
        except Exception as exc:
            logger.warning("风险估值行情权威源不可用: %s", exc)
            view = None
            max_age_sec = 0.0

        now_ns = clock.wall_ns()
        for instrument_id, raw_qty in (positions or {}).items():
            iid = str(instrument_id)
            try:
                quantity = float(raw_qty)
            except (TypeError, ValueError, OverflowError):
                quantity = float("nan")
            side = "LONG" if math.isfinite(quantity) and quantity >= 0 else "SHORT"
            item: dict[str, Any] = {
                "account_id": account_id,
                "pool_id": resolved_pool,
                "instrument_id": iid,
                "side": side,
                "quantity": abs(quantity) if math.isfinite(quantity) else None,
                "mark_price": None,
                "market_value": None,
                "as_of": None,
                "price_source": "MarketDataView",
                "price_age": None,
                "currency": "CNY",
                "status": "DATA_UNAVAILABLE",
            }
            if view is None or not math.isfinite(quantity):
                missing.append(iid)
                items.append(item)
                continue
            try:
                price_obj = view.get_price(iid)
                price = float(price_obj) if price_obj is not None else float("nan")
                age_ns = view.quote_age_ns(iid, now_ns=now_ns)
                age_sec = float(age_ns) / 1_000_000_000.0 if age_ns is not None else None
            except Exception as exc:
                logger.debug("风险估值取价失败 %s: %s", iid, exc)
                price = float("nan")
                age_sec = None
            # 未来时间戳表示时钟漂移/损坏数据，不能按 age=0 当作新鲜行情。
            if not math.isfinite(price) or price <= 0 or age_sec is None or age_sec < 0:
                missing.append(iid)
                items.append(item)
                continue
            item["price_age"] = age_sec
            item["as_of"] = datetime.fromtimestamp(
                max(0.0, now_ns / 1_000_000_000.0 - age_sec), tz=UTC
            ).isoformat()
            if max_age_sec <= 0 or age_sec >= max_age_sec:
                stale.append(iid)
                item["status"] = "STALE_DATA"
                items.append(item)
                continue
            item["mark_price"] = price
            item["market_value"] = quantity * price
            item["status"] = "OK"
            items.append(item)

        if stale:
            status = "STALE_DATA"
        elif missing:
            status = "DATA_UNAVAILABLE"
        else:
            status = "OK"
        return {
            "status": status,
            "account_id": account_id,
            "pool_id": resolved_pool,
            "as_of": datetime.fromtimestamp(now_ns / 1_000_000_000.0, tz=UTC).isoformat(),
            "currency": "CNY",
            "items": items,
            "missing_instruments": sorted(set(missing)),
            "stale_instruments": sorted(set(stale)),
            "max_price_age_seconds": max_age_sec,
        }

    async def on_resume_trading(self, payload: dict[str, Any]) -> dict[str, Any]:
        """BS-F03（业务状态专项 20260928 终局轮，用户裁决「建设」）：急停在线恢复.

        权限门槛（双闸，与急停同族的运维高危动作）：
        ① ``confirm_halt_reason`` 必须与当前急停原因**逐字一致** —— 操作员必须先
           读到急停原因（经 CMD_RISK_GUARDS_STATUS 的 trading_halt_reason）才能
           解除，防「不明真相的恢复」把人工急停静默翻掉（现行契约急停本就设计为
           「人工确认根因后重启」，本通道把「重启」换成更细粒度的在线解除）。
        ② ``reason`` 必填（解除理由，审计留痕）。

        幂等：未急停时返回 success=True + was_halted=False（诚实告知，不报错）；
        双闸不匹配返回 success=False 且**不动急停态**。成功与**拒答**均落审计
        （``resume_trading`` / ``resume_trading_denied``）；未急停的幂等分支为
        无动作，不重复留痕。

        **恢复边界（复核轮 20260929 如实标注）**：本通道只解除**急停闩**。
        ``on_emergency_stop`` 另会 ``stop()`` 全部在册策略，本命令**不做**隐式
        策略恢复动作，故回执带 ``strategies_restarted=False``：急停时被停止的
        策略需显式恢复/重启引擎后方能继续产生信号（是否应随解除自动重启策略
        属产品/风险裁决，不在本命令静默决定）。

        **判定归一（复核轮 20260929）**：``confirm_halt_reason`` 两侧均按
        ``strip()`` 归一后比较 —— 急停原因可来自 CLI ``--reason`` 自由文本
        （``scripts/emergency_close_all.py``），首尾空白若只归一 confirm 一侧，
        该急停将**永久无法在线解除**（只能重启引擎）。

        **原子性（复核轮 20260929）**：校验通过后的清除走
        ``trading_halt.resume_trading_if_reason``（锁内比较 + 清除）；本函数
        「读取 → 校验 → 清除」不再是两个独立写者可见的步骤，校验后落地的新急停
        不会被静默清掉（SPEC BS-I10「旧恢复任务不得覆盖其开始后产生的新急停」）。
        """
        from my_trader_pkg.risk.trading_halt import is_trading_halted, resume_trading_if_reason

        halted, halt_reason = is_trading_halted()
        reason = str(payload.get("reason") or "").strip()
        confirm = str(payload.get("confirm_halt_reason") or "").strip()
        operator = str(payload.get("operator") or "")

        if not halted:
            return {
                "success": True,
                "was_halted": False,
                "halted": False,
                "message": "当前未处于急停态（幂等，无动作）",
            }

        if not reason:
            self.audit(
                "resume_trading_denied",
                {"operator": operator, "denial": "missing_reason", "halt_reason": halt_reason},
                False,
                "恢复必须提供 reason（解除理由，审计留痕）",
            )
            return {
                "success": False,
                "was_halted": True,
                "halted": True,
                "error": "恢复必须提供 reason（解除理由，审计留痕）",
            }
        if confirm != halt_reason.strip():
            self.audit(
                "resume_trading_denied",
                {
                    "operator": operator,
                    "denial": "confirm_mismatch",
                    "halt_reason": halt_reason,
                    # 取证用「被拒的尝试值」，截断防超长输入灌审计
                    "confirm_attempt": confirm[:200],
                },
                False,
                "confirm_halt_reason 与当前急停原因不一致",
            )
            return {
                "success": False,
                "was_halted": True,
                "halted": True,
                "halt_reason": halt_reason,
                "error": (
                    "confirm_halt_reason 与当前急停原因不一致 —— 请先经风控状态读取"
                    " trading_halt_reason，确认根因已解决后再解除（防不明真相恢复）"
                ),
            }

        if not resume_trading_if_reason(halt_reason):
            # BS-I10（复核轮 20260929）: 校验通过后、清除前急停被改写（新急停）或已被
            # 其它路径解除 —— 保持急停态不动，如实回「状态已变」，不静默清掉新急停。
            halted_now, reason_now = is_trading_halted()
            self.audit(
                "resume_trading_denied",
                {
                    "operator": operator,
                    "denial": "state_changed",
                    "halt_reason": reason_now,
                },
                False,
                "急停状态在解除过程中发生变化，未执行清除",
            )
            return {
                "success": False,
                "was_halted": bool(halted_now),
                "halted": bool(halted_now),
                "halt_reason": reason_now,
                "error": (
                    "急停状态在解除过程中发生变化 —— 本次未清除（防覆盖其开始后产生的"
                    "新急停，SPEC BS-I10）；请重新读取 trading_halt_reason 后重试"
                ),
            }

        self.audit(
            "resume_trading",
            {
                "operator": operator,
                "reason": reason,
                "released_halt_reason": halt_reason,
            },
            True,
            None,
        )
        return {
            "success": True,
            "was_halted": True,
            "halted": False,
            "released_halt_reason": halt_reason,
            "strategies_restarted": False,
            "message": (
                f"急停闩已解除（原急停原因: {halt_reason!r}）；本通道不重启策略 —— "
                "急停时被 stop() 的策略需显式恢复/重启引擎后方能继续产生信号"
            ),
        }

    async def on_emergency_stop(self, payload: dict[str, Any]) -> dict[str, Any]:
        """紧急停止：撤销所有未决订单并停止所有策略.

        项目规则 10.3 要求紧急停止在 1 秒内完成.
        HIGH FIX: 并行化策略操作以满足 SLO，每个策略操作设置合理超时.
        超时设置：
        - 策略停止: 0.5s（给策略足够时间清理资源）
        - 策略撤单: 0.5s
        - 全局撤单: 0.5s
        峰值负载审计 PL-1 (2026-09-28) 修正预算口径：
        - 三段安全动作（停策略 / 全局撤单 / 条件单撤单）互不依赖，并行执行，
          墙钟 = max(段) —— 旧实现串行 await 最坏 1.0+0.5+0.5=2.0s，超过
          engine_server 对急停的 wait_for 1.0s 预算，撤单链会在中途被取消。
        - 策略段内部 stop→cancel 仍按序执行（先停信号源再撤单），单策略段
          最坏 0.5+0.5=1.0s，即整体最坏 ≈1.0s；配合 engine 侧 shield
          （超时只作用于 ack），超尾时撤单链仍会跑完。
        - 置闩（拦新单的真正线性化点）在 handler 第一步同步完成，不受后续
          任何预算影响。
        """
        # B-3 (2026-06-19): 置位进程级急停标志 — 撤单/停策略之外的常驻拦截,
        # 之后下单热路径(execution._submit_order_impl)一律 fail-closed 拒绝新单,
        # 防止未停策略 / 恢复流程 / 带外脚本在急停后仍提交真单.
        try:
            from my_trader_pkg.risk.trading_halt import halt_trading

            halt_trading(str(payload.get("reason", "emergency_stop")))
        except Exception as e:  # 置位失败不阻断后续撤单/停策略
            logger.warning("[B-3] 置位急停标志失败(不阻断急停): %s", e)

        errors = []
        stopped_strategies = []
        strategies_canceled = 0

        STOP_TIMEOUT = risk_config.emergency_stop_strategy_timeout()
        CANCEL_TIMEOUT = risk_config.emergency_cancel_strategy_timeout()
        GLOBAL_CANCEL_TIMEOUT = risk_config.emergency_cancel_all_timeout()

        async def _stop_one(name: str, strat: Any) -> tuple[str, str | None, bool]:
            err: str | None = None
            canceled = False
            try:
                stop_fn = getattr(strat, "stop", None)
                if callable(stop_fn):
                    result = stop_fn()
                    if asyncio.iscoroutine(result):
                        await asyncio.wait_for(result, timeout=STOP_TIMEOUT)
            except TimeoutError:
                err = "timeout"
            except Exception as e:
                err = str(e)

            try:
                cancel_fn = getattr(strat, "cancel_all_orders", None)
                if callable(cancel_fn):
                    result = cancel_fn()
                    if asyncio.iscoroutine(result):
                        await asyncio.wait_for(result, timeout=CANCEL_TIMEOUT)
                    canceled = True
            except TimeoutError:
                err = "cancel_timeout" if err is None else f"{err};cancel_timeout"
            except Exception as e:
                err = str(e) if err is None else f"{err};{e}"

            return name, err, canceled

        # BUG-008 修复:在 _exec_lock 保护下读取 strategies 快照,
        # 防止 register_strategy 并发修改导致 RuntimeError。
        with self._d._exec_lock:
            strategies_snapshot = dict(self.strategies)

        async def _stop_strategies() -> None:
            nonlocal strategies_canceled
            results = await asyncio.gather(
                *[_stop_one(n, s) for n, s in strategies_snapshot.items()],
                return_exceptions=True,
            )
            for result in results:
                if isinstance(result, Exception):
                    logger.warning(f"紧急停止: 策略停止异常: {result}")
                    continue
                name, err, canceled = result  # type: ignore[misc]
                if err is None:
                    stopped_strategies.append(name)
                    if canceled:
                        strategies_canceled += 1
                else:
                    logger.warning(f"紧急停止: 策略 {name!r} 失败: {err}")
                    errors.append(f"{name}: {err}")
                    if canceled:
                        strategies_canceled += 1

        async def _cancel_all_orders() -> None:
            cb = self.get_exec_callback("cancel_all_orders", payload.get("account_id"))
            if cb is None:
                logger.warning(
                    "紧急停止: cancel_all_orders 回调未注册，无法撤销未决订单."
                    "请通过 set_execution_callbacks() 注入交易客户端回调."
                )
                errors.append("cancel_all: callback not registered")
                return
            try:
                result = cb()
                if asyncio.iscoroutine(result):
                    result = await asyncio.wait_for(result, timeout=GLOBAL_CANCEL_TIMEOUT)
                outcome: Any = result
                if isinstance(outcome, dict):
                    nonlocal strategies_canceled
                    strategies_canceled += outcome.get("canceled_count", 0)
                    # B-01 (2026-09-14): 回调内 errors 并入急停结果，防部分撤单失败被误报 success
                    _cb_errors = outcome.get("errors") or []
                    if isinstance(_cb_errors, (list, tuple)):
                        for _e in _cb_errors:
                            errors.append(f"cancel_all: {_e}")
            except TimeoutError:
                logger.warning("紧急停止: cancel_all_orders 超时")
                errors.append("cancel_all: timeout")
            except Exception as e:
                logger.exception("emergency_stop: cancel_all_orders 执行异常")
                errors.append(f"cancel_all: {e}")

        async def _cancel_conditional_orders() -> None:
            # ESCALATION-20260614-09 修复：紧急停止时撤销所有活跃条件单。
            # 旧实现不撤销条件单，紧急停止后 trailing stop 等条件单仍可被行情触发自动下单。
            cond_mgr = getattr(self._d, "_cond_order_manager", None)
            if cond_mgr is None or not hasattr(cond_mgr, "cancel_all"):
                return
            try:
                cond_cancel_result = cond_mgr.cancel_all()
                if asyncio.iscoroutine(cond_cancel_result):
                    cond_cancel_result = await asyncio.wait_for(
                        cond_cancel_result, timeout=GLOBAL_CANCEL_TIMEOUT
                    )
                if isinstance(cond_cancel_result, dict):
                    nonlocal strategies_canceled
                    strategies_canceled += cond_cancel_result.get("canceled_count", 0)
                    # B-01 (2026-09-14): 条件单撤单 errors 并入急停结果，同族漏报一并闭环
                    _cond_errors = cond_cancel_result.get("errors") or []
                    if isinstance(_cond_errors, (list, tuple)):
                        for _e in _cond_errors:
                            errors.append(f"cond_cancel: {_e}")
                logger.info("紧急停止: 已撤销所有活跃条件单")
            except TimeoutError:
                logger.warning("紧急停止: 条件单撤销超时")
                errors.append("cond_cancel: timeout")
            except Exception as e:
                logger.exception("紧急停止: 条件单撤销异常")
                errors.append(f"cond_cancel: {e}")

        # PL-1 (2026-09-28): 三段并行 —— 三者都是独立的降险动作，无相互依赖；
        # 共享可变状态（errors/stopped_strategies/strategies_canceled）仅在
        # 单事件循环的同步段内追加，gather 交错不产生竞态。
        await asyncio.gather(
            _stop_strategies(),
            _cancel_all_orders(),
            _cancel_conditional_orders(),
        )

        success = len(errors) == 0
        self.audit("emergency_stop", payload, success, "; ".join(errors) if errors else None)
        return {
            "success": success,
            "stopped_strategies": stopped_strategies,
            "strategies_canceled": strategies_canceled,
            "errors": errors,
        }

    def schedule_emergency_stop(self, reason: str, pnl: str) -> None:
        """从非 async 上下文（如回调线程）安全调度紧急停止.

        将 ``on_emergency_stop`` 回调通过 ``call_soon_threadsafe`` 投递到
        事件循环线程执行，避免在非事件循环线程中直接调用协程.

        Parameters
        ----------
        reason : str
            触发原因标识（如 ``"daily_loss_limit"``）.
        pnl : str
            触发时的 PnL 值字符串.
        """
        try:
            loop = self._d._get_loop()
            payload = {"reason": reason, "pnl": pnl}

            loop.call_soon_threadsafe(
                lambda p=payload: asyncio.ensure_future(self.on_emergency_stop(p))
            )
        except Exception as e:
            logger.critical(
                "Emergency stop triggered outside event loop — "
                "cannot execute emergency stop! "
                f"reason={reason} pnl={pnl} error={e}"
            )

    async def on_risk_guards_status(self, payload: dict[str, Any]) -> dict[str, Any]:
        """聚合 daily_loss / sector_exposure / engine_position 等守卫状态.

        Web 进程的 /api/risk/guards 已聚合 fat_finger / net_exposure / restricted_list /
        price_limit_tracker（这些是模块级单例 web 也能 import）；剩下实例由
        Engine 持有，必须经此命令透传.

        当 payload 包含 ``account_id`` 时返回指定账户的状态；
        否则返回默认 guard 或所有账户的聚合状态.
        """
        requested_schema = payload.get("schema_version")
        if requested_schema not in (None, self._RISK_STATUS_SCHEMA):
            return {
                "schema_version": self._RISK_STATUS_SCHEMA,
                "status": "SCHEMA_INCOMPATIBLE",
                "error": f"unsupported schema_version={requested_schema!r}",
            }

        result: dict[str, Any] = {"schema_version": self._RISK_STATUS_SCHEMA}
        # BS-F03（业务状态专项 20260928 追补，小改面）：急停态进风控状态载荷——
        # 旧实现在此不回传 trading_halted，Web 面对急停完全盲（可见性三来源
        # 不一致之首）。在线恢复入口（resume_trading 的 Web 通道）仍为裁决项，
        # 本字段只读不引入恢复动作。
        try:
            from my_trader_pkg.risk.trading_halt import is_trading_halted

            _halted, _halt_reason = is_trading_halted()
            result["trading_halted"] = bool(_halted)
            result["trading_halt_reason"] = str(_halt_reason or "")
        except Exception as _e:  # 状态面 fail-soft：急停态读取异常不得炸整包状态
            result["trading_halted"] = False
            result["trading_halt_reason"] = f"unavailable: {_e}"
        request_account_id = payload.get("account_id")
        request_pool_id = payload.get("pool_id")

        dlg = None
        if request_account_id and self._d._daily_loss_guards:
            dlg = self._d._daily_loss_guards.get(str(request_account_id))
        if dlg is None:
            dlg = self._d._daily_loss_guard

        if dlg is not None:
            try:
                realized = float(dlg.realized_pnl) if dlg.realized_pnl is not None else 0.0
                unrealized = float(dlg.unrealized_pnl) if dlg.unrealized_pnl is not None else 0.0
                total = float(dlg.total_pnl) if dlg.total_pnl is not None else 0.0
                max_loss = float(dlg.max_daily_loss) if dlg.max_daily_loss is not None else 0.0
                loss_pct = (-total / max_loss * 100) if max_loss > 0 else 0.0
                result["daily_loss"] = {
                    "max_daily_loss": max_loss,
                    "realized_pnl": realized,
                    "unrealized_pnl": unrealized,
                    "total_pnl": total,
                    "loss_pct": loss_pct,
                    "breached": bool(dlg.breached),
                    "breach_time": float(dlg.breach_time) if dlg.breach_time is not None else 0.0,
                    "auto_stop": bool(getattr(dlg, "_auto_stop", False)),
                    "account_id": getattr(dlg, "account_id", "default"),
                }
                # R2-01（2026-09-17）：收益序列供给端。
                # 旧实现只有 ``hasattr(dlg, "get_returns_history")` 守卫，而全库
                # 无任何类定义该方法 → 恒 False → 键恒缺失 → Web
                # ``/api/risk/report`` 的 ``returns`` 恒空（VaR/Sharpe/相关性全不可用）。
                # 现在 ``DailyLossGuard.get_returns_history`` 委托
                # ``PositionStore.get_returns_series``（唯一权威），此处按结构化
                # 状态回传；**缺数据不静默**：三态 ``OK`` / ``INSUFFICIENT_HISTORY``
                # / ``UNAVAILABLE``，且**禁止用 0 冒充**真实收益。
                ret_hist: list[float] | None = None
                get_returns = getattr(dlg, "get_returns_history", None)
                if callable(get_returns):
                    try:
                        raw_hist = get_returns()
                        ret_hist = [float(x) for x in (raw_hist or [])]
                    except Exception as e:
                        logger.warning(
                            "daily_loss returns_history 读取失败 (account_id=%s): %s",
                            getattr(dlg, "account_id", "default"),
                            e,
                        )
                if ret_hist is not None:
                    result["daily_loss"]["returns_history"] = ret_hist
                    result["daily_loss"]["returns_history_status"] = (
                        "OK" if ret_hist else "INSUFFICIENT_HISTORY"
                    )
                else:
                    # guard 未提供该方法（兜底单例 / 类型漂移）——如实标不可用，
                    # 下游按 UNAVAILABLE fail-closed，不从空列表推断可用。
                    result["daily_loss"]["returns_history_status"] = "UNAVAILABLE"
            except Exception as e:
                logger.warning(f"daily_loss_guard 状态读取失败: {e}")
                result["daily_loss"] = {"error": str(e)}

        if (
            self._d._engine_position_guards
            and request_account_id
            and str(request_account_id) in self._d._engine_position_guards
        ):
            epg = self._d._engine_position_guards[str(request_account_id)]
            try:
                # 债-15 (2026-09-14): 指定账户必须用 per-account 持仓视图 ——
                # get_all_positions() 是跨账户聚合, 紧急全平逐户平仓时会把
                # 同一份聚合仓在每个账户各平一次(超额卖出/反向开仓)。
                positions = epg.get_all_positions_for_account()
                result["engine_position"] = {
                    "account_id": getattr(epg, "account_id", "default"),
                    "positions": positions,
                    "position_count": len(positions),
                    "limits": {iid: epg.get_max_position(iid) for iid in positions},
                }
                result["engine_position"]["valuation"] = self._value_positions(
                    epg, positions, pool_id=request_pool_id
                )
            except Exception as e:
                logger.warning(f"engine_position_guard 状态读取失败: {e}")
                result["engine_position"] = {"error": str(e)}
        elif self._d._engine_position_guards:
            # BUG-DG-301/SED-DG-102（D 组三轮审计，2026-08-18 IPC 透传批）：
            # 无 account_id 时也返回默认（首个注册账户）的 per-account EPG——
            # Web /risk/dashboard 无账户维度，此前恒空触发不了这段。
            epg = next(iter(self._d._engine_position_guards.values()))
            try:
                positions = epg.get_all_positions()
                result["engine_position"] = {
                    "account_id": getattr(epg, "account_id", "default"),
                    "positions": positions,
                    "position_count": len(positions),
                    "limits": {iid: epg.get_max_position(iid) for iid in positions},
                }
                result["engine_position"]["valuation"] = self._value_positions(
                    epg, positions, pool_id=request_pool_id
                )
            except Exception as e:
                logger.warning(f"engine_position_guard 状态读取失败: {e}")
                result["engine_position"] = {"error": str(e)}

        if not request_account_id and self._d._daily_loss_guards:
            # 显式注解: 正常分支值为 float/bool, 异常分支为 str("error"),
            # 不注解 mypy 会按首次赋值推断成 dict[str, float] 而红.
            accounts_summary: dict[str, dict[str, Any]] = {}
            for aid, guard in self._d._daily_loss_guards.items():
                try:
                    total = float(guard.total_pnl) if guard.total_pnl is not None else 0.0
                    max_loss = (
                        float(guard.max_daily_loss) if guard.max_daily_loss is not None else 0.0
                    )
                    loss_pct = (-total / max_loss * 100) if max_loss > 0 else 0.0
                    accounts_summary[aid] = {
                        "total_pnl": total,
                        "max_daily_loss": max_loss,
                        "loss_pct": loss_pct,
                        "breached": bool(guard.breached),
                    }
                except Exception:
                    logger.warning("[P1-FIX] failed to read guard for account %s, skipping", aid)
                    accounts_summary[aid] = {"error": "failed to read guard state"}
            if accounts_summary:
                result["all_accounts"] = accounts_summary

        seg = self._d._sector_exposure_guard
        if seg is not None:
            try:
                snap = seg.snapshot()
                result["sector_exposure"] = {
                    "snapshot_at": snap.snapshot_at,
                    "total_market_value": snap.total_market_value,
                    "sector_count": snap.sector_count,
                    "sectors": snap.sectors,
                    "violations": snap.violations,
                }
            except Exception as e:
                logger.warning(f"sector_exposure_guard 状态读取失败: {e}")
                result["sector_exposure"] = {"error": str(e)}

        # ── BUG-DG-301/SED-DG-102（D 组三轮审计，2026-08-18 IPC 透传批）──
        # FFG / NEG / RL / PLT 四个进程内单例此前被 Web 直读（四进程架构下
        # Web import 构造的是 Web 进程自己的空实例，恒空数据）——改由 Engine
        # 进程侧组装真实单例状态经本命令透传。
        try:
            from my_trader_pkg.risk.fat_finger_guard import get_fat_finger_guard

            ffg = get_fat_finger_guard()
            # 反射读取内部状态以汇总（仅限计数/阈值，不泄漏单标历史）——
            # 与 Web /risk/guards 原直读形态逐字段对齐（前端兼容）。
            with ffg._lock:
                ffg_tracked = len(ffg._history)
                ffg_config = {
                    "multiplier": float(ffg._multiplier),
                    "min_samples": int(ffg._min_samples),
                    "window_size": int(ffg._window),
                    "abs_max_qty": float(ffg._abs_max_qty),
                }
            result["fat_finger"] = {
                "available": True,
                "config": ffg_config,
                "tracked_instruments": ffg_tracked,
            }
        except Exception as e:
            logger.warning(f"fat_finger_guard 状态读取失败: {e}")
            result["fat_finger"] = {"available": False, "error": str(e)}

        try:
            from my_trader_pkg.risk.net_exposure_guard import get_net_exposure_guard

            neg = get_net_exposure_guard()
            stats = neg.get_stats() if hasattr(neg, "get_stats") else None
            result["net_exposure"] = {"available": True, **(stats or {})}
        except Exception as e:
            logger.warning(f"net_exposure_guard 状态读取失败: {e}")
            result["net_exposure"] = {"available": False, "error": str(e)}

        try:
            from my_trader_pkg.risk.restricted_list import get_restricted_list_manager

            rl = get_restricted_list_manager()
            snap = rl.snapshot()
            result["restricted_list"] = {
                "available": True,
                "snapshot_at": getattr(snap, "snapshot_at", None),
                "total_entries": getattr(snap, "total_entries", 0),
                "buy_ban_count": getattr(snap, "buy_ban_count", 0),
                "sell_ban_count": getattr(snap, "sell_ban_count", 0),
                "trade_ban_count": getattr(snap, "trade_ban_count", 0),
                "watch_count": getattr(snap, "watch_count", 0),
                # 只返前 50 条避免 payload 膨胀（与 Web 原直读形态一致）。
                "entries": list(getattr(snap, "entries", []) or [])[:50],
            }
        except Exception as e:
            logger.warning(f"restricted_list 状态读取失败: {e}")
            result["restricted_list"] = {"available": False, "error": str(e)}

        try:
            from my_trader_pkg.risk.price_limit_tracker import get_price_limit_tracker

            plt = get_price_limit_tracker()
            limit_up: list[str] = []
            limit_down: list[str] = []
            with plt._lock:
                tracked = list(plt._last_price.keys())
                tolerance_abs = float(plt._tolerance_abs)
                tolerance_rel = float(plt._tolerance_rel)
            # 封板判定走 PLT 公开 API（含陈旧度守护 S-006），不复制容差逻辑。
            for inst in tracked:
                if plt.is_at_limit_up(inst):
                    limit_up.append(inst)
                if plt.is_at_limit_down(inst):
                    limit_down.append(inst)
            result["price_limit_tracker"] = {
                "available": True,
                "tracked_instruments": len(tracked),
                "limit_up_count": len(limit_up),
                "limit_down_count": len(limit_down),
                "limit_up_instruments": sorted(limit_up)[:30],
                "limit_down_instruments": sorted(limit_down)[:30],
                "tolerance_abs": tolerance_abs,
                "tolerance_rel": tolerance_rel,
            }
        except Exception as e:
            logger.warning(f"price_limit_tracker 状态读取失败: {e}")
            result["price_limit_tracker"] = {"available": False, "error": str(e)}

        return result

    def on_risk_rules(self, payload: dict[str, Any]) -> dict[str, Any]:
        """风控规则定义只读查询（Web ``GET /api/risk/rules`` 经此透传）.

        规则权威态在 Engine 的 ``RiskRuleEngine`` 单例
        （``get_risk_rule_engine()`` 优先取 ``engine_context.risk_rule_engine``）；
        web 进程直读 ``configs/risk_rules.json`` 会与「已加载 + enabled 开关」的
        真实态漂移（本任务口径：风控守卫域禁 web 直读），故一律经本命令查询。

        fail-soft：读取异常返回 ``available=False`` + ``error``，**不返假空 rules**
        （空缺与「读不到」必须可区分）。payload 为只读查询，任何写字段一律忽略。
        """
        try:
            from my_trader_pkg.risk.risk_rule_engine import get_risk_rule_engine

            rules = get_risk_rule_engine().get_rules()
        except Exception as e:
            logger.warning(f"risk_rule_engine 规则读取失败: {e}")
            return {"available": False, "error": str(e)}
        return {"available": True, "count": len(rules), "rules": rules}

    async def on_liquidity_query(self, payload: dict[str, Any]) -> dict[str, Any]:
        """LRM 流动性查询透传（BUG-DG-301，2026-08-18 IPC 透传批）.

        Web 三端点（/api/liquidity/metrics|check|stress_test）此前直读 Web 进程
        本地 LRM 空单例（恒假数据、前端 InstrumentInfoPanel 在消费）——改经本
        命令查询 Engine 进程持有的真实 LRM 单例。

        payload["action"]: "metrics" | "check" | "stress_test"，其余键为各 action
        参数（instrument_id / market_value / total_value / position_value /
        max_days）。enabled 未开启时返回 available=False 的真实状态（不装作有数据）。
        """
        action = str(payload.get("action") or "")

        # 与 risk_pipeline._liquidity_enabled 同源口径（get_bool_live 支持
        # runtime override），但不跨模块 import 私有函数。
        from my_trader_pkg.configs import get_config

        if not get_config().get_bool_live("risk.liquidity.enabled", False):
            return {
                "available": False,
                "success": False,
                "reason": "risk.liquidity.enabled=False（Engine 侧未启用，无喂数）",
            }

        try:
            from my_trader_pkg.risk.liquidity_risk_monitor import get_liquidity_risk_monitor

            monitor = get_liquidity_risk_monitor()
        except Exception as e:
            return {"available": False, "success": False, "reason": f"LRM 不可用: {e}"}

        instrument_id = str(payload.get("instrument_id") or "")
        if action == "metrics":
            try:
                m = monitor.get_metrics(instrument_id)
                return {
                    "available": True,
                    "success": True,
                    "instrument_id": m.instrument_id,
                    "amihud_ratio": m.amihud_ratio,
                    "avg_daily_volume": m.avg_daily_volume,
                    "avg_daily_turnover": m.avg_daily_turnover,
                    "spread_bps": m.spread_bps,
                    "bid_ask_spread": m.bid_ask_spread,
                    "mid_price": m.mid_price,
                    "last_volume": m.last_volume,
                    "sample_count": m.sample_count,
                    "updated_at": m.updated_at,
                    "metrics": {
                        "amihud_ratio": m.amihud_ratio,
                        "spread_bps": m.spread_bps,
                        "avg_daily_volume": m.avg_daily_volume,
                    },
                }
            except Exception as e:
                return {"available": True, "success": False, "reason": str(e)}
        if action == "check":
            try:
                r = monitor.check_can_open(
                    instrument_id,
                    float(payload.get("market_value") or 0.0),
                    total_value=float(payload.get("total_value") or 0.0) or None,
                )
                return {
                    "available": True,
                    "success": True,
                    "allowed": r.allowed,
                    "violations": r.violations,
                    "warnings": r.warnings,
                    "estimated_impact_bps": r.estimated_impact_bps,
                    "metrics": (
                        None
                        if r.metrics is None
                        else {
                            "amihud_ratio": r.metrics.amihud_ratio,
                            "spread_bps": r.metrics.spread_bps,
                            "avg_daily_volume": r.metrics.avg_daily_volume,
                        }
                    ),
                }
            except Exception as e:
                return {"available": True, "success": False, "reason": str(e)}
        if action == "stress_test":
            try:
                stress = monitor.liquidation_stress_test(
                    instrument_id,
                    float(payload.get("position_value") or 0.0),
                    max_days=int(payload.get("max_days") or 5),
                )
                return {
                    "available": True,
                    "success": True,
                    "instrument_id": stress.instrument_id,
                    "position_value": stress.position_value,
                    "days_to_liquidate": stress.days_to_liquidate,
                    "estimated_impact_bps": stress.estimated_impact_bps,
                    "estimated_cost": stress.estimated_cost,
                    "feasible": stress.feasible,
                }
            except Exception as e:
                return {"available": True, "success": False, "reason": str(e)}
        return {"available": False, "success": False, "reason": f"unknown action: {action!r}"}

    async def on_infra_health(self, payload: dict[str, Any]) -> dict[str, Any]:
        """聚合 Engine 持有的基础设施健康状态：行情降级 / VPN 重连 / CTP 连接 / xtquant 行情通道.

        各段均为可选：provider 未注入时该键**不出现**（router 端保持 available=False），
        provider 抛异常则写 ``{"error": ...}``，不影响其余段（逐段独立隔离）。
        """
        result: dict[str, Any] = {}

        # 必须在 Engine 进程采集；Web 的同名单例没有行情采样。
        try:
            from my_trader_pkg.common.clock_skew import tracker

            result["clock_skew"] = {**tracker.snapshot(), "available": True, "source": "engine"}
        except Exception as exc:
            logger.warning("Engine 时钟快照采集失败: %s", exc)
            result["clock_skew"] = {
                "available": False,
                "source": "engine",
                "status": "unknown",
                "reason": "clock_snapshot_failed",
            }

        # R2-06: 统一依赖健康快照（发行版 4 个真实探针，唯一权威 =
        # common/dependency_health.dependency_health_snapshot）。逐段独立隔离，
        # 失败只写本段 error，不拖垮其余段。profile 固定 "release"（Engine 即
        # 发行版终端），**不**从 payload 读 profile（外部输入不得影响探针选择）。
        try:
            from my_trader_pkg.common.dependency_health import dependency_health_snapshot

            # R6 修复（2026-09-18 审查）: 该探针会 spawn 子进程（tasklist，
            # 必要时回退 powershell.exe，各 3s 超时）并在未配置
            # XTQUANT_USERDATA_DIR 时枚举 D:/ C:/ 根目录一级条目；而
            # ``collect_dependency_health`` 的 ``deadline_seconds`` 只做事后判定、
            # **不中断**探针（其 docstring 明写不建后台线程）。本方法在事件循环
            # 线程上同步调用会阻塞 Engine 整个 IPC 处理（量级 1~6s），
            # 故整段挪线程池 —— 与 web_monitor/ipc_bridge 的 LV-B3-04 同款处置。
            snapshot = await asyncio.to_thread(dependency_health_snapshot, profile="release")
            result["dependencies"] = {**snapshot, "available": True, "source": "engine"}
        except Exception as exc:
            logger.warning("Engine 依赖健康快照采集失败: %s", exc)
            result["dependencies"] = {
                "available": False,
                "source": "engine",
                "status": "unknown",
                "reason": "dependency_snapshot_failed",
            }

        qd_provider = self._d._quote_degradation_provider
        if qd_provider is not None:
            try:
                status = qd_provider() if callable(qd_provider) else qd_provider.get_status()
                if isinstance(status, dict):
                    result["quote_degradation"] = status
            except Exception as e:
                logger.warning(f"quote_degradation provider 调用失败: {e}")
                result["quote_degradation"] = {"error": str(e)}

        vpn_provider = self._d._vpn_reconnect_provider
        if vpn_provider is not None:
            try:
                status = vpn_provider() if callable(vpn_provider) else None
                if isinstance(status, dict):
                    result["vpn"] = status
            except Exception as e:
                logger.warning(f"vpn_reconnect provider 调用失败: {e}")
                result["vpn"] = {"error": str(e)}

        # 审计 INT-9:CTP 交易连接健康(G2 ConnectionHealthMonitor.snapshot:connected/degraded/
        # disconnect_count/断开时长)。原 snapshot 实现完整但无人上报 = 孤儿可观测;经本段 web
        # 才看得到 CTP 断线/降级状态(降级拒新单兜底本就工作,这里补可见性)。
        ctp_provider = self._d._ctp_connection_health_provider
        if ctp_provider is not None:
            try:
                status = ctp_provider() if callable(ctp_provider) else None
                if isinstance(status, dict):
                    result["ctp_connection"] = status
            except Exception as e:
                logger.warning(f"ctp_connection_health provider 调用失败: {e}")
                result["ctp_connection"] = {"error": str(e)}

        # O-2 (audit 2026-09-17):xtquant 行情通道健康(订阅丢失/全推失败/连接 hub/
        # 重连计数/tick 年龄/depth_mode)。xtquant 无 tier 分级降级语义(结构性事实),
        # 故独立成段;这些 API 此前均已实现且有测试但零生产消费方(孤儿可观测)。
        # hasattr + 直读（非 getattr(..., default)）：测试替身/旧版 dispatcher 可能无该
        # 槽位 —— 缺位即跳过本段（纯可观测，不得因缺属性抛 AttributeError 打垮整条
        # on_infra_health）；同时避免计入棘轮 code_debt_private_getattr（盲审 M2）。
        xtd_provider = (
            self._d._xtdata_channel_health_provider
            if hasattr(self._d, "_xtdata_channel_health_provider")
            else None
        )
        if xtd_provider is not None:
            try:
                status = xtd_provider() if callable(xtd_provider) else None
                if isinstance(status, dict):
                    result["xtdata_channel"] = status
            except Exception as e:
                logger.warning(f"xtdata_channel provider 调用失败: {e}")
                result["xtdata_channel"] = {"error": str(e)}

        # E-3（冗余消除第三批 RD-304 改判）：G5「T+1 检查不可用 → fail-closed 拒单」的
        # 累计计数此前**零消费方** —— ``risk_pipeline.get_t1_check_unavailable_count()``
        # 有真实自增点、在 ``__all__``、被 ``scripts/fund_invariant_ledger.py`` 记账，
        # 却没有任何读者。该分支在 xtquant 便捷 SELL 通道上等价「全天无法卖出」，
        # 日志会被海量行情淹没，只有计数才能进监控阈值告警。
        # 与 clock_skew / dependencies 同款：函数级 import + 逐段独立隔离，
        # 失败只写本段 error，不拖垮其余段（纯可观测，不改任何拒单语义）。
        try:
            from my_trader_pkg.adapters.common.risk_pipeline import (
                get_t1_check_unavailable_count,
            )

            result["risk_pipeline"] = {
                "t1_check_unavailable": get_t1_check_unavailable_count(),
                "available": True,
                "source": "engine",
            }
        except Exception as exc:
            logger.warning("Engine 风控管线计数采集失败: %s", exc)
            result["risk_pipeline"] = {
                "available": False,
                "source": "engine",
                "reason": "risk_pipeline_counter_unavailable",
            }

        return result
