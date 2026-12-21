"""FOF/逆回购/IPO/隔夜/盘后/资金处理器 (C-06 收敛拆分).

从 ipc_dispatcher.py 抽出（C-06 God Object CommandDispatcher 收敛，第 1 步拆分）.

包含：
  - FOF/MOM 管理：rebalance / snapshot / risk / report / strategies / performance / capital_flow
  - 国债逆回购：auto / best_rate
  - 新股申购：subscribe / subscribe_all / list
  - 隔夜预埋单：place / cancel / list
  - 盘后固定价格交易：place / batch
  - 资金调拨：transfer / balance / history
"""

from __future__ import annotations

import logging
import math
from typing import Any

from my_trader_pkg.ipc_handlers.base import CommandHandler, _not_wired_reason

logger = logging.getLogger(__name__)

# I-P1-1/2 修复: 统一订单数量校验上限
_MAX_ORDER_QUANTITY = 10**7


def _validate_quantity(quantity: Any) -> int | None:
    """I-P1-1/2: 校验订单数量 —— 正整数、有上限、拒绝 bool/NaN/Inf/非整数浮点。

    第八轮 A 线 G1 修复：原实现 ``int(quantity)`` 对 ``float('inf')`` 抛未捕获的
    OverflowError（逃逸 handler、零审计），对 100.9 静默截断为 100（与 docstring
    「正整数」语义不符）。现对 float 预检 isfinite/is_integer，fail-closed。
    """
    if isinstance(quantity, bool):
        return None
    if quantity is None:
        return None
    if isinstance(quantity, float):
        if not math.isfinite(quantity) or not quantity.is_integer():
            return None
        quantity = int(quantity)
    try:
        qty = int(quantity)
    except (TypeError, ValueError, OverflowError):
        return None
    if qty <= 0 or qty > _MAX_ORDER_QUANTITY:
        return None
    return qty


def _validate_amount(amount: Any) -> float | None:
    """I-P1-3: 校验金额 —— 正数、有限、拒绝 bool/NaN/Inf (不含业务上限, 由权威层承担)。"""
    if isinstance(amount, bool):
        return None
    if amount is None:
        return None
    try:
        amt = float(amount)
    except (TypeError, ValueError, OverflowError):
        return None
    if not math.isfinite(amt) or amt <= 0:
        return None
    return amt


def _validate_price(price: Any) -> float | None:
    """I-P1-4: 校验委托价 —— 可选(None=收盘价)、正数、有限、拒绝 bool/NaN/Inf。

    Engine 侧二次校验兜底: IPC 通道可被其他客户端绕过 Web 层直连, 裸 float(price)
    对 NaN/Inf 静默放行(比较恒 False 逃过 submit_order 的 >/< 校验), bool→1.0 逃逸。
    返回 None 表示「未提供或非法」, 调用方需结合 ``price is not None`` 区分。
    """
    if price is None:
        return None
    if isinstance(price, bool):
        return None
    try:
        p = float(price)
    except (TypeError, ValueError, OverflowError):
        return None
    if not math.isfinite(p) or p <= 0:
        return None
    return p


def _mask_account_tail4(value: Any) -> str:
    """R11-B-2: 银行账号类字段脱敏 —— 仅保留末 4 位（与 funds_transfer._mask_tail4 同口径）."""
    s = str(value or "")
    return s if len(s) <= 4 else "****" + s[-4:]


# 审计脱敏名单：密码类字段一律不得明文写入审计日志。
# I-P0-03: password（资金密码）；R11-B-1 (2026-09-22): bank_pwd（银行资金密码）——
# 银证转账银行参数打通后新增的下传字段，与 password 同属凭据，同口径脱敏。
_AUDIT_REDACT_KEYS: tuple[str, ...] = ("password", "bank_pwd")
_REDACTED_PLACEHOLDER = "***REDACTED***"


def _sanitize_payload(payload: dict[str, Any]) -> dict[str, Any]:
    """I-P0-03 修复:审计前脱敏,移除 password / bank_pwd 字段避免明文写入审计日志。

    无脱敏命中时**原样返回同一对象**（不复制），保持调用方引用语义不变。
    """
    hits = [k for k in _AUDIT_REDACT_KEYS if k in payload]
    if not hits:
        return payload
    clean = dict(payload)
    for k in hits:
        clean[k] = _REDACTED_PLACEHOLDER
    return clean


class SpecialHandler(CommandHandler):
    """FOF/逆回购/IPO/隔夜/盘后/资金处理器."""

    # ---- FOF/MOM 管理 ----

    async def on_fof_rebalance(self, payload: dict[str, Any]) -> dict[str, Any]:
        """检查/执行 FOF 再平衡."""
        mgr = self._d._fof_manager
        if mgr is None:
            err = _not_wired_reason("FOF再平衡", "trader")
            self.audit("fof_rebalance", payload, False, err)
            return {"success": False, "error": err}
        try:
            force = payload.get("force", False)
            execute = payload.get("execute", False)
            decision = mgr.check_rebalance(force=force)
            if execute and decision.should_rebalance:
                mgr.execute_rebalance(decision)
            result: dict[str, Any] = {
                "success": True,
                "should_rebalance": decision.should_rebalance,
                "trigger_reason": decision.trigger_reason,
                "fof_nav": decision.fof_nav,
                "instructions": [
                    {
                        "strategy_id": i.strategy_id,
                        "action": i.action,
                        "current_weight": i.current_weight,
                        "target_weight": i.target_weight,
                        "amount": i.amount,
                        "note": i.note,
                    }
                    for i in decision.instructions
                ],
                "timestamp": decision.timestamp,
            }
            self.audit("fof_rebalance", payload, True, None)
            return result
        except Exception as e:
            logger.exception("fof_rebalance 执行异常")
            self.audit("fof_rebalance", payload, False, str(e))
            return {"success": False, "error": str(e)}

    async def on_fof_snapshot(self, payload: dict[str, Any]) -> dict[str, Any]:
        """获取 FOF 当日快照 / 历史快照列表."""
        mgr = self._d._fof_manager
        if mgr is None:
            err = _not_wired_reason("FOF快照", "trader")
            self.audit("fof_snapshot", payload, False, err)
            return {"success": False, "error": err}
        try:
            take = payload.get("take", False)
            if take:
                snap = mgr.take_snapshot()
                result = {
                    "success": True,
                    "snapshot": {
                        "fof_id": snap.fof_id,
                        "date": snap.date,
                        "total_nav": snap.total_nav,
                        "total_capital": snap.total_capital,
                        "daily_pnl": snap.daily_pnl,
                        "cumulative_pnl": snap.cumulative_pnl,
                        "daily_return": snap.daily_return,
                        "cumulative_return": snap.cumulative_return,
                    },
                }
            else:
                limit = payload.get("limit", 60)
                snapshots = mgr.get_snapshots(limit=limit)
                result = {
                    "success": True,
                    "snapshots": [
                        {
                            "fof_id": s.fof_id,
                            "date": s.date,
                            "total_nav": s.total_nav,
                            "daily_pnl": s.daily_pnl,
                            "cumulative_return": s.cumulative_return,
                        }
                        for s in snapshots
                    ],
                }
            self.audit("fof_snapshot", payload, True, None)
            return result
        except Exception as e:
            logger.exception("fof_snapshot 执行异常")
            self.audit("fof_snapshot", payload, False, str(e))
            return {"success": False, "error": str(e)}

    async def on_fof_risk(self, payload: dict[str, Any]) -> dict[str, Any]:
        """查询 FOF 风险限额状态."""
        mgr = self._d._fof_manager
        if mgr is None:
            err = _not_wired_reason("FOF风险查询", "trader")
            self.audit("fof_risk", payload, False, err)
            return {"success": False, "error": err}
        try:
            risk = mgr.check_risk_limits()
            budget = mgr.get_risk_budget_usage()
            risk["risk_budget_usage"] = budget
            risk["success"] = True
            self.audit("fof_risk", payload, True, None)
            return risk
        except Exception as e:
            logger.exception("fof_risk 执行异常")
            self.audit("fof_risk", payload, False, str(e))
            return {"success": False, "error": str(e)}

    async def on_fof_report(self, payload: dict[str, Any]) -> dict[str, Any]:
        """生成 FOF 聚合报表."""
        mgr = self._d._fof_manager
        if mgr is None:
            err = _not_wired_reason("FOF报表", "trader")
            self.audit("fof_report", payload, False, err)
            return {"success": False, "error": err}
        try:
            report = mgr.to_dict()
            report["success"] = True
            self.audit("fof_report", payload, True, None)
            return report
        except Exception as e:
            logger.exception("fof_report 执行异常")
            self.audit("fof_report", payload, False, str(e))
            return {"success": False, "error": str(e)}

    async def on_fof_strategies(self, payload: dict[str, Any]) -> dict[str, Any]:
        """查询 FOF 子策略列表及配置."""
        mgr = self._d._fof_manager
        if mgr is None:
            err = _not_wired_reason("FOF策略列表", "trader")
            self.audit("fof_strategies", payload, False, err)
            return {"success": False, "error": err}
        try:
            strategies = mgr.list_strategies()
            result = {
                "success": True,
                "strategies": [
                    {
                        "strategy_id": s.strategy_id,
                        "name": s.name,
                        "target_weight": s.target_weight,
                        "min_weight": s.min_weight,
                        "max_weight": s.max_weight,
                        "max_daily_loss": s.max_daily_loss,
                        "max_drawdown_pct": s.max_drawdown_pct,
                        "enabled": s.enabled,
                    }
                    for s in strategies
                ],
            }
            self.audit("fof_strategies", payload, True, None)
            return result
        except Exception as e:
            logger.exception("fof_strategies 执行异常")
            self.audit("fof_strategies", payload, False, str(e))
            return {"success": False, "error": str(e)}

    async def on_fof_performance(self, payload: dict[str, Any]) -> dict[str, Any]:
        """查询 FOF 子策略绩效数据."""
        mgr = self._d._fof_manager
        if mgr is None:
            err = _not_wired_reason("FOF绩效查询", "trader")
            self.audit("fof_performance", payload, False, err)
            return {"success": False, "error": err}
        try:
            strategy_id = payload.get("strategy_id")
            if strategy_id:
                perf = mgr.get_performance(strategy_id)
                if perf is None:
                    return {"success": False, "error": f"策略 {strategy_id} 不存在"}
                result = {
                    "success": True,
                    "strategy_id": strategy_id,
                    "nav": perf.nav,
                    "daily_pnl": perf.daily_pnl,
                    "cumulative_pnl": perf.cumulative_pnl,
                    "cumulative_return": perf.cumulative_return,
                    "annualized_return": perf.annualized_return,
                    "sharpe_ratio": perf.sharpe_ratio,
                    "max_drawdown": perf.max_drawdown,
                    "calmar_ratio": perf.calmar_ratio,
                    "win_rate": perf.win_rate,
                    "trading_days": perf.trading_days,
                }
            else:
                all_perf = mgr.get_all_performance()
                result = {
                    "success": True,
                    "strategies": {
                        sid: {
                            "nav": p.nav,
                            "daily_pnl": p.daily_pnl,
                            "cumulative_pnl": p.cumulative_pnl,
                            "cumulative_return": p.cumulative_return,
                            "sharpe_ratio": p.sharpe_ratio,
                            "max_drawdown": p.max_drawdown,
                        }
                        for sid, p in all_perf.items()
                    },
                }
            self.audit("fof_performance", payload, True, None)
            return result
        except Exception as e:
            logger.exception("fof_performance 执行异常")
            self.audit("fof_performance", payload, False, str(e))
            return {"success": False, "error": str(e)}

    async def on_fof_capital_flow(self, payload: dict[str, Any]) -> dict[str, Any]:
        """记录/查询 FOF 资本流动（申购/赎回）."""
        mgr = self._d._fof_manager
        if mgr is None:
            err = _not_wired_reason("FOF资本流动", "trader")
            self.audit("fof_capital_flow", payload, False, err)
            return {"success": False, "error": err}
        try:
            action = payload.get("action", "query")
            if action == "record":
                # 第八轮 A 线 G1 修复：权威层契约（FofManager.record_capital_flow）
                # 明示 amount<0=赎回；原 _validate_amount 只认正数，把赎回永久堵死
                # 在 IPC 层（total_capital 经 IPC 只增不减，资金口径系统性偏高）。
                # 此处独立校验：非零有限数值（正=申购、负=赎回），拒 0/NaN/Inf/bool。
                amount_raw = payload.get("amount")
                if isinstance(amount_raw, bool) or amount_raw is None:
                    amount = None
                else:
                    try:
                        amount = float(amount_raw)
                    except (TypeError, ValueError, OverflowError):
                        amount = None
                    else:
                        if not math.isfinite(amount) or amount == 0:
                            amount = None
                if amount is None:
                    err = "amount 必须为非零有限数值"
                    self.audit("fof_capital_flow", payload, False, err)
                    return {"success": False, "error": err}
                flow_type = str(payload.get("flow_type", "subscription"))
                strategy_id = str(payload.get("strategy_id", ""))
                note = str(payload.get("note", ""))
                flow = mgr.record_capital_flow(
                    amount=amount,
                    flow_type=flow_type,
                    strategy_id=strategy_id,
                    note=note,
                )
                result = {
                    "success": True,
                    "flow": {
                        "flow_id": flow.flow_id,
                        "flow_type": flow.flow_type,
                        "amount": flow.amount,
                        "timestamp": flow.timestamp,
                        "strategy_id": flow.strategy_id,
                        "note": flow.note,
                    },
                    "total_capital": mgr.total_capital,
                }
            else:
                limit = int(payload.get("limit", 50))
                flows = mgr.get_capital_flows(limit=limit)
                result = {
                    "success": True,
                    "flows": [
                        {
                            "flow_id": f.flow_id,
                            "flow_type": f.flow_type,
                            "amount": f.amount,
                            "timestamp": f.timestamp,
                            "strategy_id": f.strategy_id,
                            "note": f.note,
                        }
                        for f in flows
                    ],
                }
            self.audit("fof_capital_flow", payload, True, None)
            return result
        except Exception as e:
            logger.exception("fof_capital_flow 执行异常")
            self.audit("fof_capital_flow", payload, False, str(e))
            return {"success": False, "error": str(e)}

    # ---- 国债逆回购 ----

    async def on_reverse_repo_auto(self, payload: dict[str, Any]) -> dict[str, Any]:
        mgr = self._d._reverse_repo_manager
        if mgr is None:
            err = _not_wired_reason("国债逆回购", "trader")
            self.audit("reverse_repo_auto", payload, False, err)
            return {"success": False, "error": err}
        try:
            reserve = payload.get("reserve_amount")
            if reserve is None:
                reserve_amt = None
            else:
                # 第八轮 A 线 G1 修复：reserve 语义为「预留资金」，负数会使
                # invest_amount = available - reserve 超过可用资金；bool/NaN/Inf/
                # 非数字一律 fail-closed 拒绝（原裸 float() 全放行且无审计）。
                if isinstance(reserve, bool):
                    err = "reserve_amount必须是有效数字"
                    self.audit("reverse_repo_auto", payload, False, err)
                    return {"success": False, "error": err}
                try:
                    reserve_amt = float(reserve)
                except (ValueError, TypeError, OverflowError):
                    err = "reserve_amount必须是有效数字"
                    self.audit("reverse_repo_auto", payload, False, err)
                    return {"success": False, "error": err}
                if not math.isfinite(reserve_amt) or reserve_amt < 0:
                    err = "reserve_amount必须为非负有限数值"
                    self.audit("reverse_repo_auto", payload, False, err)
                    return {"success": False, "error": err}
            result = await mgr.auto_invest(reserve_amount=reserve_amt)
            self.audit(
                "reverse_repo_auto", payload, result.get("success", False), result.get("error")
            )
            return result
        except Exception as e:
            logger.exception("reverse_repo_auto 执行异常")
            self.audit("reverse_repo_auto", payload, False, str(e))
            return {"success": False, "error": str(e)}

    async def on_reverse_repo_best_rate(self, payload: dict[str, Any]) -> dict[str, Any]:
        mgr = self._d._reverse_repo_manager
        if mgr is None:
            err = _not_wired_reason("国债逆回购", "trader")
            self.audit("reverse_repo_best_rate", payload, False, err)
            return {"success": False, "error": err}
        try:
            term = payload.get("term")
            instrument_id, rate, term_days = await mgr.get_best_rate(
                term=int(term) if term is not None else None,
            )
            self.audit("reverse_repo_best_rate", payload, True, None)
            return {
                "success": True,
                "instrument_id": instrument_id,
                "rate": rate,
                "term_days": term_days,
            }
        except Exception as e:
            logger.exception("reverse_repo_best_rate 执行异常")
            self.audit("reverse_repo_best_rate", payload, False, str(e))
            return {"success": False, "error": str(e)}

    # ---- 新股申购 ----

    async def on_ipo_subscribe(self, payload: dict[str, Any]) -> dict[str, Any]:
        mgr = self._d._ipo_manager
        if mgr is None:
            err = _not_wired_reason("新股申购", "trader")
            self.audit("ipo_subscribe", payload, False, err)
            return {"success": False, "error": err}
        instrument_id = str(payload.get("instrument_id") or "").strip()
        if not instrument_id:
            self.audit("ipo_subscribe", payload, False, "instrument_id required")
            return {"success": False, "error": "instrument_id required"}
        try:
            quantity = payload.get("quantity")
            if quantity is not None:
                qty_validated = _validate_quantity(quantity)
                if qty_validated is None:
                    err = "quantity 必须为正整数且不超限"
                    self.audit("ipo_subscribe", payload, False, err)
                    return {"success": False, "error": err}
                quantity = qty_validated
            result = await mgr.subscribe(
                instrument_id=instrument_id,
                quantity=quantity,
            )
            self.audit("ipo_subscribe", payload, result.get("success", False), result.get("error"))
            return result
        except Exception as e:
            logger.exception("ipo_subscribe 执行异常")
            self.audit("ipo_subscribe", payload, False, str(e))
            return {"success": False, "error": str(e)}

    async def on_ipo_subscribe_all(self, payload: dict[str, Any]) -> dict[str, Any]:
        mgr = self._d._ipo_manager
        if mgr is None:
            err = _not_wired_reason("新股申购", "trader")
            self.audit("ipo_subscribe_all", payload, False, err)
            return {"success": False, "error": err}
        try:
            results = await mgr.subscribe_all()
            success_count = sum(1 for r in results if r.get("success"))
            # 部分成功是业务常态（申购配额不足等），顶层 success 只在整批全败时
            # 为 False（修复旧实现全败仍 success=True 的假成功）；失败计数进审计。
            batch_success = success_count > 0
            failed = len(results) - success_count
            self.audit(
                "ipo_subscribe_all",
                payload,
                batch_success,
                None if failed == 0 else f"{failed}/{len(results)} 单失败",
            )
            return {"success": batch_success, "results": results, "success_count": success_count}
        except Exception as e:
            logger.exception("ipo_subscribe_all 执行异常")
            self.audit("ipo_subscribe_all", payload, False, str(e))
            return {"success": False, "error": str(e)}

    async def on_ipo_list(self, payload: dict[str, Any]) -> dict[str, Any]:
        mgr = self._d._ipo_manager
        if mgr is None:
            # 第八轮 G1 修复: 未接线 fail-closed（与同文件其它命令口径对齐），
            # 避免「trader 未登录」被前端呈现为「今日无新股可申购」。
            err = _not_wired_reason("新股申购列表", "trader")
            self.audit("ipo_list", payload, False, err)
            return {"success": False, "error": err}
        try:
            ipos = await mgr.get_available_ipos()
            self.audit("ipo_list", payload, True, None)
            return {"success": True, "ipos": [i.to_dict() for i in ipos]}
        except Exception as e:
            self.audit("ipo_list", payload, False, str(e))
            return {"success": False, "error": str(e)}

    # ---- 隔夜预埋单 ----

    async def on_overnight_place(self, payload: dict[str, Any]) -> dict[str, Any]:
        mgr = self._d._overnight_manager
        if mgr is None:
            err = _not_wired_reason("隔夜预埋单", "trader")
            self.audit("overnight_place", payload, False, err)
            return {"success": False, "error": err}
        instrument_id = str(payload.get("instrument_id") or "").strip()
        side = str(payload.get("side") or "").upper()
        quantity = payload.get("quantity")
        price = payload.get("price")
        order_type = str(payload.get("order_type") or "LIMIT")
        if not instrument_id or side not in ("BUY", "SELL") or not quantity:
            err = "instrument_id, side(BUY/SELL), quantity required"
            self.audit("overnight_place", payload, False, err)
            return {"success": False, "error": err}
        try:
            qty_validated = _validate_quantity(quantity)
            if qty_validated is None:
                err = "quantity 必须为正整数且不超限"
                self.audit("overnight_place", payload, False, err)
                return {"success": False, "error": err}
            # I-P1-4: Engine 侧二次校验委托价 —— 裸 float() 对 NaN/Inf/bool 静默放行。
            price_validated = _validate_price(price)
            if price is not None and price_validated is None:
                err = "price 必须为正有限数值"
                self.audit("overnight_place", payload, False, err)
                return {"success": False, "error": err}
            order = await mgr.place_order(
                instrument_id=instrument_id,
                side=side,
                quantity=qty_validated,
                price=price_validated,
                order_type=order_type,
            )
            self.audit("overnight_place", payload, True, None)
            return {"success": True, "order_id": order.order_id, "data": order.to_dict()}
        except ValueError as e:
            self.audit("overnight_place", payload, False, str(e))
            return {"success": False, "error": str(e)}
        except Exception as e:
            logger.exception("overnight_place 执行异常")
            self.audit("overnight_place", payload, False, str(e))
            return {"success": False, "error": str(e)}

    async def on_overnight_cancel(self, payload: dict[str, Any]) -> dict[str, Any]:
        mgr = self._d._overnight_manager
        if mgr is None:
            err = _not_wired_reason("隔夜预埋单撤销", "trader")
            self.audit("overnight_cancel", payload, False, err)
            return {"success": False, "error": err}
        order_id = str(payload.get("order_id") or "").strip()
        if not order_id:
            self.audit("overnight_cancel", payload, False, "order_id required")
            return {"success": False, "error": "order_id required"}
        try:
            ok = await mgr.cancel_order(order_id)
            self.audit("overnight_cancel", payload, ok, None if ok else "cancel failed")
            return {"success": ok}
        except Exception as e:
            logger.exception("overnight_cancel 执行异常")
            self.audit("overnight_cancel", payload, False, str(e))
            return {"success": False, "error": str(e)}

    async def on_overnight_list(self, payload: dict[str, Any]) -> dict[str, Any]:
        mgr = self._d._overnight_manager
        if mgr is None:
            # 第八轮 G1 修复: 同 on_ipo_list，未接线 fail-closed。
            err = _not_wired_reason("隔夜预埋单列表", "trader")
            self.audit("overnight_list", payload, False, err)
            return {"success": False, "error": err}
        try:
            status = payload.get("status")
            trade_date = payload.get("trade_date")
            orders = mgr.list_orders(
                status=status if status else None,
                trade_date=trade_date if trade_date else None,
            )
            self.audit("overnight_list", payload, True, None)
            return {"success": True, "orders": [o.to_dict() for o in orders]}
        except Exception as e:
            self.audit("overnight_list", payload, False, str(e))
            return {"success": False, "error": str(e)}

    # ---- 盘后固定价格交易 ----

    async def on_after_hours_place(self, payload: dict[str, Any]) -> dict[str, Any]:
        _account_id = str(payload.get("account_id") or "").strip() or None
        mgr = self._d.get_after_hours_manager(_account_id)
        if mgr is None:
            _suffix = f" (account_id={_account_id})" if _account_id else ""
            err = _not_wired_reason("盘后固定价格", "trader") + _suffix
            self.audit("after_hours_place", payload, False, err)
            return {"success": False, "error": err}
        instrument_id = str(payload.get("instrument_id") or "").strip()
        side = str(payload.get("side") or "").upper()
        quantity = payload.get("quantity")
        price = payload.get("price")
        if not instrument_id or side not in ("BUY", "SELL") or not quantity:
            err = "instrument_id, side(BUY/SELL), quantity required"
            self.audit("after_hours_place", payload, False, err)
            return {"success": False, "error": err}
        try:
            # I-P1-1: 校验盘后单数量 —— 拒绝负数/超限/bool
            qty_validated = _validate_quantity(quantity)
            if qty_validated is None:
                err = "quantity 必须为正整数且不超限"
                self.audit("after_hours_place", payload, False, err)
                return {"success": False, "error": err}
            # I-P1-4: Engine 侧二次校验委托价 —— NaN/Inf 会逃过 submit_order 的 >/< 校验。
            price_validated = _validate_price(price)
            if price is not None and price_validated is None:
                err = "price 必须为正有限数值"
                self.audit("after_hours_place", payload, False, err)
                return {"success": False, "error": err}
            result = await mgr.submit_order(
                instrument_id=instrument_id,
                side=side,
                quantity=qty_validated,
                price=price_validated,
            )
            self.audit(
                "after_hours_place", payload, result.get("success", False), result.get("error")
            )
            return result
        except Exception as e:
            logger.exception("after_hours_place 执行异常")
            self.audit("after_hours_place", payload, False, str(e))
            return {"success": False, "error": str(e)}

    async def on_after_hours_batch(self, payload: dict[str, Any]) -> dict[str, Any]:
        _account_id = str(payload.get("account_id") or "").strip() or None
        mgr = self._d.get_after_hours_manager(_account_id)
        if mgr is None:
            _suffix = f" (account_id={_account_id})" if _account_id else ""
            err = _not_wired_reason("盘后固定价格", "trader") + _suffix
            self.audit("after_hours_batch", payload, False, err)
            return {"success": False, "error": err}
        orders = payload.get("orders")
        if not isinstance(orders, list) or not orders:
            err = "orders (non-empty list) required"
            self.audit("after_hours_batch", payload, False, err)
            return {"success": False, "error": err}
        # I-P1-1: 批量盘后单逐项校验数量 —— 与单笔 on_after_hours_place 对齐，拒绝
        # 负数/超限(_MAX_ORDER_QUANTITY)/bool。此前 fat-finger 上限仅单笔路径覆盖，
        # 批量路径原样透传 submit_batch（下游 submit_order 仅查 <=0 与 %100、无上限），
        # 一笔 10 亿股委托可绕过单笔保护直达建单。任一项非法即 fail-closed 拒整批。
        for idx, item in enumerate(orders):
            if not isinstance(item, dict):
                err = f"orders[{idx}] 必须为对象"
                self.audit("after_hours_batch", payload, False, err)
                return {"success": False, "error": err}
            # 第八轮 A 线 G1 修复：单笔 on_after_hours_place 强制 side/instrument_id，
            # 批量路径此前放行缺 side 的批项，被 submit_batch 静默默认成 BUY——
            # 本意卖出的批项变买入（方向错误）。逐项 fail-closed。
            _instrument_id = str(item.get("instrument_id") or "").strip()
            _side = str(item.get("side") or "").upper()
            if not _instrument_id or _side not in ("BUY", "SELL"):
                err = f"orders[{idx}] 必须含 instrument_id 与 side(BUY/SELL)"
                self.audit("after_hours_batch", payload, False, err)
                return {"success": False, "error": err}
            if _validate_quantity(item.get("quantity")) is None:
                err = f"orders[{idx}].quantity 必须为正整数且不超限"
                self.audit("after_hours_batch", payload, False, err)
                return {"success": False, "error": err}
            # I-P1-4: 批量路径同样在 Engine 侧二次校验委托价 —— NaN/Inf 逃过 >/< 校验。
            item_price = item.get("price")
            if item_price is not None and _validate_price(item_price) is None:
                err = f"orders[{idx}].price 必须为正有限数值"
                self.audit("after_hours_batch", payload, False, err)
                return {"success": False, "error": err}
        try:
            results = await mgr.submit_batch(orders)
            success_count = sum(1 for r in results if r.get("success"))
            # 同 on_ipo_subscribe_all：部分成功是业务常态，顶层 success 只在整批
            # 全败时为 False（修复全败仍 success=True 的假成功）；失败计数进审计。
            batch_success = success_count > 0
            failed = len(results) - success_count
            self.audit(
                "after_hours_batch",
                payload,
                batch_success,
                None if failed == 0 else f"{failed}/{len(results)} 单失败",
            )
            return {"success": batch_success, "results": results, "success_count": success_count}
        except Exception as e:
            logger.exception("after_hours_batch 执行异常")
            self.audit("after_hours_batch", payload, False, str(e))
            return {"success": False, "error": str(e)}

    # ---- 资金调拨 ----

    async def on_funds_transfer(self, payload: dict[str, Any]) -> dict[str, Any]:
        """执行资金调拨（入金/出金）."""
        mgr = self._d._funds_manager
        if mgr is None:
            err = _not_wired_reason("资金调拨", "trader")
            # I-P0-03 修复:审计前脱敏 password 字段,避免密码明文写入审计日志
            self.audit("funds_transfer", _sanitize_payload(payload), False, err)
            return {"success": False, "error": err}
        try:
            amount = payload.get("amount")
            direction = str(payload.get("direction", "")).strip()
            password = str(payload.get("password", "") or "")
            # R11-B-1 (2026-09-22) 银证转账银行参数打通：银行编号 / 银行账号 / 银行
            # 资金密码在此跳原样透传给 Manager（此前到此被丢，界面上填了也无效）。
            # 空串 / 缺失一律归一为 None，交由适配器缺省读 XT_BANK_NO /
            # XT_BANK_ACCOUNT（env 权威源唯一，本层不重复解析、不预判 fail-closed）。
            bank_no = str(payload.get("bank_no", "") or "").strip() or None
            bank_account = str(payload.get("bank_account", "") or "").strip() or None
            bank_pwd = str(payload.get("bank_pwd", "") or "")
            if direction not in ("in", "out"):
                err = "direction must be 'in' or 'out'"
                self.audit("funds_transfer", _sanitize_payload(payload), False, err)
                return {"success": False, "error": err}
            amount_f = _validate_amount(amount)
            if amount_f is None:
                err = "amount 必须为正有限数值"
                self.audit("funds_transfer", _sanitize_payload(payload), False, err)
                return {"success": False, "error": err}
            # 审计修复(audit/pr935-followup, I-P0-1 复审): 删除 handler 层硬编码 1000 万上限。
            # 权威源唯一: 单笔金额上限统一由 FundsTransferManager.transfer 承担
            # (默认 1e8, 经 MT_MAX_TRANSFER_AMOUNT 配置, 且已 isfinite 拦 NaN/inf)。
            # handler 层再立硬编码常量会静默覆盖权威层配置、误拒合法的大额调拨。
            result = await mgr.transfer(
                amount=amount_f,
                direction=direction,
                password=password,
                bank_no=bank_no,
                bank_account=bank_account,
                bank_pwd=bank_pwd,
            )
            self.audit(
                "funds_transfer",
                _sanitize_payload(payload),
                result.get("success", False),
                result.get("error"),
            )
            return result
        except Exception as e:
            logger.exception("funds_transfer 执行异常")
            self.audit("funds_transfer", _sanitize_payload(payload), False, str(e))
            return {"success": False, "error": str(e)}

    async def on_funds_balance(self, payload: dict[str, Any]) -> dict[str, Any]:
        """查询账户资金余额."""
        mgr = self._d._funds_manager
        if mgr is None:
            err = _not_wired_reason("资金余额查询", "trader")
            self.audit("funds_balance", payload, False, err)
            return {"success": False, "error": err}
        try:
            result = await mgr.get_balance()
            self.audit("funds_balance", payload, result.get("success", False), result.get("error"))
            return result
        except Exception as e:
            logger.exception("funds_balance 执行异常")
            self.audit("funds_balance", payload, False, str(e))
            return {"success": False, "error": str(e)}

    async def on_funds_history(self, payload: dict[str, Any]) -> dict[str, Any]:
        """查询资金调拨历史记录."""
        mgr = self._d._funds_manager
        if mgr is None:
            err = _not_wired_reason("资金调拨历史查询", "trader")
            self.audit("funds_history", payload, False, err)
            return {"success": False, "error": err}
        try:
            limit = int(payload.get("limit", 50)) if payload.get("limit") is not None else 50
            direction = payload.get("direction")
            if direction is not None:
                direction = str(direction).strip()
            records = mgr.get_history(limit=limit, direction=direction)
            self.audit("funds_history", payload, True, None)
            return {"success": True, "records": records}
        except Exception as e:
            logger.exception("funds_history 执行异常")
            self.audit("funds_history", payload, False, str(e))
            return {"success": False, "error": str(e)}

    async def on_funds_bank_stream(self, payload: dict[str, Any]) -> dict[str, Any]:
        """查询**柜台侧**银证转账流水（R11-B-2，只读）.

        本地台账（``funds_history``）只含本终端发起的动作；柜台流水是权威账，
        覆盖换机 / 重装 / 网银或柜台侧发起的转账。审计里银行账号一律脱敏
        （只记末 4 位），与 ``on_funds_transfer`` 的留痕口径一致。
        """
        mgr = self._d._funds_manager
        if mgr is None:
            err = _not_wired_reason("柜台转账流水查询", "trader")
            self.audit("funds_bank_stream", payload, False, err)
            return {"success": False, "records": [], "error": err}
        try:
            start_date = str(payload.get("start_date", "") or "")
            end_date = str(payload.get("end_date", "") or "")
            bank_no = str(payload.get("bank_no", "") or "").strip() or None
            bank_account = str(payload.get("bank_account", "") or "").strip() or None
            audit_payload = {
                "start_date": start_date,
                "end_date": end_date,
                "bank_no": bank_no,
                "bank_account_masked": _mask_account_tail4(bank_account) if bank_account else None,
            }
            result = await mgr.get_bank_stream(
                start_date=start_date,
                end_date=end_date,
                bank_no=bank_no,
                bank_account=bank_account,
            )
            self.audit(
                "funds_bank_stream",
                audit_payload,
                result.get("success", False),
                result.get("error"),
            )
            return result
        except Exception as e:
            logger.exception("funds_bank_stream 执行异常")
            self.audit(
                "funds_bank_stream",
                {"start_date": payload.get("start_date"), "end_date": payload.get("end_date")},
                False,
                str(e),
            )
            return {"success": False, "records": [], "error": str(e)}

    async def on_funds_settlement_export(self, payload: dict[str, Any]) -> dict[str, Any]:
        """导出交割单 / 对账单（R11-B-3，官方 ``export_data`` 封装）.

        导出物落在用户可写状态根 ``<state_root>/exports/settlement/``（适配器固定，
        见 ``xttrader_convenience.export_settlement_data``），审计只记文件名 —— 绝对
        路径属本机内部信息，不进审计面。
        """
        mgr = self._d._funds_manager
        if mgr is None:
            err = _not_wired_reason("交割单导出", "trader")
            self.audit("funds_settlement_export", payload, False, err)
            return {"success": False, "files": [], "error": err}
        try:
            data_type = str(payload.get("data_type", "") or "deal").strip() or "deal"
            start_date = payload.get("start_date")
            end_date = payload.get("end_date")
            start_date = str(start_date).strip() if start_date else None
            end_date = str(end_date).strip() if end_date else None
            result = await mgr.export_settlement(
                data_type=data_type,
                start_date=start_date,
                end_date=end_date,
            )
            self.audit(
                "funds_settlement_export",
                {
                    "data_type": data_type,
                    "start_date": start_date,
                    "end_date": end_date,
                    "file_name": result.get("file_name"),
                },
                result.get("success", False),
                result.get("error"),
            )
            return result
        except Exception as e:
            logger.exception("funds_settlement_export 执行异常")
            self.audit("funds_settlement_export", payload, False, str(e))
            return {"success": False, "files": [], "error": str(e)}
