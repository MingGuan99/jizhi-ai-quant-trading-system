"""订单/算法/回测/改单处理器 (C-06 收敛拆分).

从 ipc_dispatcher.py 抽出（C-06 God Object CommandDispatcher 收敛，第 1 步拆分）.

包含：
  - _on_close_position: 平仓
  - _on_reverse_position: 反手
  - _on_cancel_order: 撤单
  - _on_submit_order: 提交手动订单（含多层事前风控拦截）
  - _on_modify_order: 改单
  - _on_algo_start / _on_algo_pause / _on_algo_resume / _on_algo_stop: 算法单
  - _on_backtest_run / _on_backtest_cancel: 回测
"""

from __future__ import annotations

import logging
import math
import secrets
import threading
import time
from typing import Any

from my_trader_pkg.common.unknown import Unknown, is_unknown
from my_trader_pkg.ipc_handlers.base import CommandHandler, _not_wired_reason, _wrap_callback_result

logger = logging.getLogger(__name__)


# ── 24H-001 (2026-08-17): 胖手指二次确认一次性令牌库 ─────────────────────────
# 引擎下发的确认令牌与 (账户, 标的, 数量) 绑定, 一次性使用且带 TTL;
# 封死「客户端自报 fat_finger_confirmed 即可绕过风控闸」的路径
# (该布尔是客户端自报字段, 服务端不得裸信任 —— triad_closed_loop.md 红线).
class _FatFingerConfirmTokenStore:
    """一次性确认令牌库 (有界 + TTL + 上下文绑定)."""

    TTL_SECONDS: float = 300.0
    MAX_ENTRIES: int = 1024

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._tokens: dict[str, tuple[tuple[str, str, float], float]] = {}
        self.clock_fn = time.monotonic

    def issue(self, account_id: str, instrument_id: str, quantity: float) -> str:
        now = self.clock_fn()
        with self._lock:
            self._drop_expired(now)
            if len(self._tokens) >= self.MAX_ENTRIES:
                self._tokens.pop(next(iter(self._tokens)))  # FIFO 兜底, 防无界
            token = secrets.token_urlsafe(16)
            self._tokens[token] = (
                (account_id, instrument_id, quantity),
                now + self.TTL_SECONDS,
            )
            return token

    def consume(self, token: str, account_id: str, instrument_id: str, quantity: float) -> bool:
        """一次性校验: 无论校验结果如何令牌都被消费 (防重放)."""
        now = self.clock_fn()
        with self._lock:
            entry = self._tokens.pop(token, None)
            if entry is None:
                return False
            ctx, expires = entry
            return now < expires and ctx == (account_id, instrument_id, quantity)

    def reset(self) -> None:
        """清空令牌库 (测试/引擎重启用)."""
        with self._lock:
            self._tokens.clear()

    def _drop_expired(self, now: float) -> None:
        expired = [t for t, (_, exp) in self._tokens.items() if exp < now]
        for t in expired:
            self._tokens.pop(t, None)


_FAT_FINGER_CONFIRM_TOKENS = _FatFingerConfirmTokenStore()


def _safe_float(value: Any, field_name: str) -> float:
    """安全地将 payload 值转为 float, 拒绝非数字类型.

    - 拒绝 bool (``isinstance(True, (int, float))`` 为 True, 会静默转为 1.0)
    - 拒绝 None / list / dict 等非数字类型
    - 拒绝不可转换的字符串

    Returns
    -------
    float
        成功转换的浮点数.

    Raises
    ------
    ValueError
        若 value 不是可安全转换为 float 的类型.
    """
    if isinstance(value, bool):
        raise ValueError(f"{field_name} 必须为数字类型, 不能为布尔值")
    if not isinstance(value, (int, float, str)):
        raise ValueError(f"{field_name} 必须为数字类型, 收到了 {type(value).__name__}")
    try:
        return float(value)
    except (ValueError, TypeError, OverflowError) as e:
        raise ValueError(f"{field_name} 不是有效的数字: {value!r}") from e


class OrderHandler(CommandHandler):
    """订单/算法/回测/改单处理器."""

    async def on_close_position(self, payload: dict[str, Any]) -> dict[str, Any]:
        symbol = str(payload.get("symbol", ""))
        side = str(payload.get("side", "")).upper()
        quantity = payload.get("quantity")
        if quantity is not None:
            try:
                quantity = _safe_float(quantity, "quantity")
            except ValueError as e:
                self.audit("close_position", payload, False, str(e))
                return {"success": False, "error": str(e)}
            if not math.isfinite(quantity):
                self.audit("close_position", payload, False, "quantity not finite")
                return {"success": False, "error": "数量必须为有限数值"}
        if not symbol or side not in ("LONG", "SHORT"):
            err = f"invalid close_position args: symbol={symbol!r} side={side!r} (must be LONG or SHORT)"
            self.audit("close_position", payload, False, err)
            return {"success": False, "error": err}

        cb = self.get_exec_callback("close_position", payload.get("account_id"))
        if cb is None:
            self.audit("close_position", payload, False, "DRY-RUN: no callback")
            return {"success": False, "error": "execution not wired (dry-run mode)"}

        # BS-S10（业务状态专项 20260928）: 应急平仓编排标记透传（豁免急停闸，
        # 平仓=风险缩减）。仅显式 True 时追加参数，防其他通道回调签名漂移。
        _emergency = bool(payload.get("emergency"))
        try:
            if _emergency:
                result = cb(symbol=symbol, side=side, quantity=quantity, emergency=True)
            else:
                result = cb(symbol=symbol, side=side, quantity=quantity)
            result = await self._await_result(result)
            ack = _wrap_callback_result(result)
            self.audit(
                "close_position",
                payload,
                bool(ack.get("success")),
                None if ack.get("success") else str(ack.get("error") or ""),
            )
            return ack
        except Exception as e:
            logger.exception("close_position 执行异常")
            self.audit("close_position", payload, False, str(e))
            return {"success": False, "error": str(e)}

    async def on_reverse_position(self, payload: dict[str, Any]) -> dict[str, Any]:
        symbol = str(payload.get("symbol", ""))
        current_side = str(payload.get("current_side", "")).upper()
        if not symbol or not current_side:
            err = "reverse_position requires symbol + current_side"
            self.audit("reverse_position", payload, False, err)
            return {"success": False, "error": err}

        cb = self.get_exec_callback("reverse_position", payload.get("account_id"))
        if cb is None:
            self.audit("reverse_position", payload, False, "DRY-RUN: no callback")
            return {"success": False, "error": "execution not wired (dry-run mode)"}

        try:
            result = cb(symbol=symbol, current_side=current_side)
            result = await self._await_result(result)
            ack = _wrap_callback_result(result)
            self.audit(
                "reverse_position",
                payload,
                bool(ack.get("success")),
                None if ack.get("success") else str(ack.get("error") or ""),
            )
            return ack
        except Exception as e:
            logger.exception("reverse_position 执行异常")
            self.audit("reverse_position", payload, False, str(e))
            return {"success": False, "error": str(e)}

    async def on_cancel_order(self, payload: dict[str, Any]) -> dict[str, Any]:
        order_id = str(payload.get("order_id", ""))
        if not order_id:
            err = "cancel_order requires order_id"
            self.audit("cancel_order", payload, False, err)
            return {"success": False, "error": err}

        cb = self.get_exec_callback("cancel_order", payload.get("account_id"))
        if cb is None:
            self.audit("cancel_order", payload, False, "DRY-RUN: no callback")
            return {"success": False, "error": "execution not wired (dry-run mode)"}

        try:
            result = cb(order_id=order_id)
            result = await self._await_result(result)
            ack = _wrap_callback_result(result)
            self.audit(
                "cancel_order",
                payload,
                bool(ack.get("success")),
                None if ack.get("success") else str(ack.get("error") or ""),
            )
            return ack
        except Exception as e:
            logger.exception("cancel_order 执行异常")
            self.audit("cancel_order", payload, False, str(e))
            return {"success": False, "error": str(e)}

    def _resolve_market_effective_price(self, instrument_id: str) -> float | Unknown:
        """市价单名义金额参考价（IPC4-#3，2026-09-15）.

        市价单 ``price=0`` 时，IRV 合规校验的 ``order_value`` 需按行情参考价折算，
        否则按 0 元空转放行（对齐 HX-RISK-01 市价折算口径；该折算此前只覆盖
        ``risk_pipeline``，未覆盖本处 IRV 直连调用）。

        **三态返回**（``common/unknown.py`` 权威，与 ``risk_pipeline.
        _resolve_effective_price`` 的 ``float | None`` 同语义）：
        可解析 → ``float``；行情视图异常 / 无该标的行情 / 值不可解析 →
        ``Unknown(原因)`` —— 把「参考价不可知」与「参考价确定值」分开，
        消费方必须显式分派（棘轮 ``code_debt_fail_open_returns`` 的
        清偿方向：禁止在 except 里 ``return 0.0`` 把读炸折叠成确定空值）。

        调用方契约（``on_submit_order``）：``Unknown`` → 金额维度保持旧
        ``0.0`` 口径跳过并告警，**绝不因金额维度误拒** —— 对齐 HX-RISK-01
        裁决约束（市价平仓单不得因金额维度被误拒；strict 模式下 Price guard
        已对市价单缺行情 fail-close，此处残余仅非 strict dev 面）。
        """
        try:
            from my_trader_pkg.market.market_data_view import (
                get_market_data_view as _get_mdv,
            )

            ref = _get_mdv().get_price_or_none(instrument_id)
        except Exception as e:
            logger.warning(
                "市价单合规校验取参考价异常 %s: %s (参考价不可知, 由调用方按 0 元跳过)",
                instrument_id,
                e,
            )
            return Unknown(f"market data view unavailable for {instrument_id}: {e}")
        if ref is None:
            logger.warning(
                "市价单合规校验: %s 无行情参考价 (参考价不可知, 由调用方按 0 元跳过)",
                instrument_id,
            )
            return Unknown(f"no reference price for {instrument_id}")
        try:
            return float(ref)
        except (TypeError, ValueError) as e:
            logger.warning(
                "市价单合规校验: %s 行情参考价不可解析 %r: %s (由调用方按 0 元跳过)",
                instrument_id,
                ref,
                e,
            )
            return Unknown(f"unparseable reference price {ref!r} for {instrument_id}: {e}")

    async def on_submit_order(self, payload: dict[str, Any]) -> dict[str, Any]:
        """提交手动订单（Web UI），含多层事前风控拦截.

        流程：
        1. 限制名单检查：若标的在 BUY_BAN/SELL_BAN/TRADE_BAN 中则直接拒绝
        2. Fat-finger 检查：若订单量 > 10x 正常水平，需要 ``fat_finger_confirmed: true``
        3. 投资限制合规校验（基金合同限额）
        4. 在校验通过后转发到执行回调
        """
        instrument_id = str(payload.get("instrument_id", ""))
        try:
            quantity = _safe_float(payload.get("quantity", 0), "quantity")
        except ValueError as e:
            self.audit("cmd_submit_order", payload, False, str(e))
            return {"success": False, "error": str(e)}
        try:
            price = _safe_float(payload.get("price", 0.0), "price")
        except ValueError as e:
            self.audit("cmd_submit_order", payload, False, str(e))
            return {"success": False, "error": str(e)}

        if not instrument_id:
            self.audit("cmd_submit_order", payload, False, "missing instrument_id")
            return {"success": False, "error": "缺少 instrument_id"}

        # audit v6 B-04: 校验非有限浮点数 (inf/nan)
        if not math.isfinite(quantity):
            self.audit("cmd_submit_order", payload, False, "quantity not finite")
            return {"success": False, "error": "数量必须为有限数值"}
        if not math.isfinite(price):
            self.audit("cmd_submit_order", payload, False, "price not finite")
            return {"success": False, "error": "价格必须为有限数值"}

        if quantity <= 0:
            self.audit("cmd_submit_order", payload, False, "quantity must be positive")
            return {"success": False, "error": "数量必须大于0"}

        order_type = str(payload.get("order_type", "LIMIT")).upper()
        if order_type == "LIMIT" and price <= 0:
            self.audit("cmd_submit_order", payload, False, "limit price must be positive")
            return {"success": False, "error": "限价单价格必须大于0"}

        rlm = self._d._restricted_list_manager
        if rlm is not None:
            side = str(payload.get("side", "BUY")).upper()
            if not rlm.check_can_trade(instrument_id, side=side):
                restrictions = rlm.get_restrictions(instrument_id)
                # B-1 前向修补全（24h 审计 2026-10-01 独立复审）：加载失败是
                # fail-closed 拒单而非「确有限制条目」——get_restrictions 对
                # _load_failed 盲（返回空列表），若照旧拼条目文案会得到
                # 「在限制名单中: 」空详情，误导运维去找一条不存在的限制。
                if rlm.load_failed:
                    reason = rlm.get_restriction_reason(instrument_id)
                    error_msg = f"限制名单加载失败, fail-closed 拒单 ({instrument_id}): {reason}"
                else:
                    reasons = "; ".join(
                        f"{e.restriction_type.value}: {e.reason}" for e in restrictions
                    )
                    error_msg = f"标的 {instrument_id} 在限制名单中: {reasons}"
                self.audit(
                    "cmd_submit_order",
                    payload,
                    False,
                    f"restricted_list blocked: {error_msg}",
                )
                return {
                    "success": False,
                    "error": error_msg,
                    "restricted_list_blocked": True,
                    "restrictions": [
                        {
                            "type": e.restriction_type.value,
                            "reason": e.reason,
                            "expires": e.expires,
                        }
                        for e in restrictions
                    ],
                }

        result = self._d._fat_finger_guard.check(instrument_id, quantity)
        if not result.allowed:
            # 24H-001 (2026-08-17): fat_finger_confirmed 是客户端自报布尔,
            # 裸信任它等于任何人首次提交即可绕过 10x 量级保护。改为服务端
            # 一次性确认令牌: 拒绝时下发与 (账户, 标的, 数量) 绑定的令牌,
            # 重提必须携带且上下文一致, 用后即焚 (fail-closed)。
            _ff_account = str(payload.get("account_id") or "")
            _ff_confirmed = bool(payload.get("fat_finger_confirmed", False))
            _ff_token = str(payload.get("fat_finger_confirm_token") or "")
            _ff_valid = bool(_ff_token) and _FAT_FINGER_CONFIRM_TOKENS.consume(
                _ff_token, _ff_account, instrument_id, quantity
            )
            if not (_ff_confirmed and _ff_valid):
                self.audit(
                    "cmd_submit_order", payload, False, f"fat-finger blocked: {result.reason}"
                )
                return {
                    "success": False,
                    "error": f"Fat-finger 保护触发: {result.reason}",
                    "fat_finger_triggered": True,
                    "fat_finger_reason": result.reason,
                    "fat_finger_requires_confirmation": True,
                    "fat_finger_confirm_token": _FAT_FINGER_CONFIRM_TOKENS.issue(
                        _ff_account, instrument_id, quantity
                    ),
                }

        irv = self._d._investment_restriction_validator
        if irv is not None:
            try:
                # IPC4-#3 (2026-09-15): 市价单 price=0 时名义金额用行情参考价折算,
                # 防 IRV 金额维度按 0 元空转放行(对齐 HX-RISK-01 市价折算口径;
                # 该折算此前只覆盖 risk_pipeline, 未覆盖本处 IRV 直连调用)。
                effective_price = price
                if order_type != "LIMIT" and price <= 0:
                    resolved_price = self._resolve_market_effective_price(instrument_id)
                    # 参考价不可知 → 金额维度保持旧 0 元口径跳过, **绝不 deny**
                    # (HX-RISK-01 裁决: 市价平仓单不得因金额维度被误拒; strict
                    #  模式下 Price guard 已对市价单缺行情 fail-close, 此处残余
                    #  仅非 strict dev 面)。显式分派替代原 except 内 return 0.0,
                    #  使「读炸」不再伪装成确定 0 参考价。
                    effective_price = 0.0 if is_unknown(resolved_price) else resolved_price
                order_value = quantity * effective_price
                compliance_result = irv.check_can_order(
                    instrument_id=instrument_id,
                    order_value=order_value,
                    side=str(payload.get("side", "BUY")).upper(),
                    asset_type=str(payload.get("asset_type", "equity")),
                )
                if not compliance_result.allowed:
                    self.audit(
                        "cmd_submit_order",
                        payload,
                        False,
                        f"投资限制拦截: {compliance_result.block_reason}",
                    )
                    return {
                        "success": False,
                        "error": f"投资限制合规拦截: {compliance_result.block_reason}",
                        "compliance_blocked": True,
                        "compliance_violations": [v.detail for v in compliance_result.violations],
                        "compliance_warnings": [w.detail for w in compliance_result.warnings],
                    }
                if compliance_result.warnings:
                    logger.warning(
                        "投资限制预警(未拦截): %s",
                        [w.detail for w in compliance_result.warnings],
                    )
            except Exception as e:
                logger.error(f"投资限制合规校验异常: {e}")
                self.audit(
                    "cmd_submit_order",
                    payload,
                    False,
                    f"投资限制系统异常，拒绝订单: {e}",
                )
                return {
                    "success": False,
                    "error": f"投资限制系统异常，拒绝订单: {e}",
                    "compliance_blocked": True,
                }

        cb = self.get_exec_callback("submit_order", payload.get("account_id"))
        if cb is None:
            err = _not_wired_reason("Web 手动提交订单", "web_submit")
            self.audit("cmd_submit_order", payload, False, err)
            return {"success": False, "error": err}

        # R-16 加固（2026-05-08 review）：Web cmd_submit_order 路径上方仅做了
        # restricted_list / fat_finger / investment_restrictions 三层 inline 检查，
        # 与 RiskPipeline 仅"部分重复"——缺 trading_session / price / market_slippage /
        # limit_board / self_trade / engine_position / daily_loss / net_exposure /
        # liquidity / risk_rules 等 10+ 项。callback 必须自身路由到
        # ``client._submit_order``（NT 框架）或 ``client._pre_trade_risk_check``
        # 才能补齐。本运行时硬约束要求 callback 携带 ``__risk_pipeline_routed__ = True``
        # marker（注入方在 set_execution_callbacks 前显式标记），缺失即拒绝执行
        # （fail-closed），防止未来某个外部脚本误把 ``client._send_order_to_huaxin``
        # 直发裸函数注册为 callback 绕过完整风控。
        # B4 收敛 (2026-07-14): MT_IPC_ENFORCE_WEB_SUBMIT_PIPELINE_ROUTED 直读迁 ConfigManager
        # schema 单源 (key=ipc.enforce_web_submit_pipeline_routed). 原 env 匹配集
        # ("1","true","True") 较窄, 收敛后走 get_bool_live 统一解析且可读取运行期
        # env/yaml 变化 (更宽: "TRUE"/"YES"/"ON" 也识别为 True), 是改进.
        # 默认 True (fail-closed).
        try:
            from my_trader_pkg.configs import get_config

            _enforce = get_config().get_bool_live("ipc.enforce_web_submit_pipeline_routed", True)
        except Exception:
            _enforce = True
        _routed = bool(getattr(cb, "__risk_pipeline_routed__", False))
        if _enforce and not _routed:
            err = (
                "Web cmd_submit_order callback 缺少 __risk_pipeline_routed__ 标记 (R-16)；"
                "callback 实现必须经 client._submit_order 或 client._pre_trade_risk_check 完整 pipeline，"
                "并在注入前置 cb.__risk_pipeline_routed__ = True；fail-closed 拒绝。"
                "灰度临时关闭：export MT_IPC_ENFORCE_WEB_SUBMIT_PIPELINE_ROUTED=0"
            )
            self.audit("cmd_submit_order", payload, False, err)
            return {"success": False, "error": err}

        try:
            side = str(payload.get("side", "BUY")).upper()
            order_type = str(payload.get("order_type", "LIMIT")).upper()
            strategy_id = str(payload.get("strategy_id", "web-ui"))

            # FIX 11: Web UI 路径增加 risk_pipeline 事前风控检查
            try:
                from my_trader_pkg.adapters.common.risk_pipeline import (
                    pre_trade_risk_check as _pipeline_risk_check,
                )
                from my_trader_pkg.common import uuid_hex

                client_order_id = uuid_hex()[:16]
                _pipeline_client = (
                    getattr(self._d._cond_order_manager, "_exec_client", None)
                    if self._d._cond_order_manager is not None
                    else None
                )
                ok, reason = _pipeline_risk_check(
                    client=_pipeline_client,
                    instrument_id_str=instrument_id,
                    side=side,
                    qty_int=int(quantity),
                    limit_price=price if order_type == "LIMIT" else 0.0,
                    order_type_str=order_type,
                    client_order_id=client_order_id,
                    strategy_id=strategy_id,
                )
                if not ok:
                    self.audit("cmd_submit_order", payload, False, f"风控拒绝: {reason}")
                    return {"success": False, "error": f"风控拒绝: {reason}"}
            except ImportError:
                logger.error("cmd_submit_order: risk_pipeline 不可用，拒绝执行")
                self.audit("cmd_submit_order", payload, False, "risk_pipeline 不可用")
                return {"success": False, "error": "风控流水线不可用，拒绝执行"}
            except Exception as e:
                logger.error("cmd_submit_order: 风控检查异常: %s", e)
                self.audit("cmd_submit_order", payload, False, f"风控检查异常: {e}")
                return {"success": False, "error": f"风控检查异常: {e}"}

            result = cb(
                instrument_id=instrument_id,
                side=side,
                order_type=order_type,
                quantity=quantity,
                price=price,
                extra=payload.get("extra", {}),
            )
            result = await self._await_result(result)
            ok_result = (
                bool(result) if not isinstance(result, dict) else bool(result.get("success", True))
            )
            if ok_result:
                self._d._fat_finger_guard.record(instrument_id, quantity)
            self.audit("cmd_submit_order", payload, ok_result, None if ok_result else "rejected")
            if isinstance(result, dict):
                return result
            return {"success": ok_result}
        except Exception as e:
            self.audit("cmd_submit_order", payload, False, str(e))
            return {"success": False, "error": str(e)}

    async def on_modify_order(self, payload: dict[str, Any]) -> dict[str, Any]:
        cb = self.get_exec_callback("modify_order", payload.get("account_id"))
        if cb is None:
            err = _not_wired_reason("改单", "trader")
            self.audit("cmd_modify_order", payload, False, err)
            return {"success": False, "error": err}

        # S-007-followup-2（2026-06-15）：改单经 ExecutionClient.modify_order_by_id
        # → _modify_order（完整前置：实盘门控/uncertain/熔断/cancel_session/auction/
        # 改单限频/venue 定位/连接）→ modify_via_cancel_replace 先撤后下（重提走完整
        # 下单风控 pipeline）。改单风控唯一权威在执行端，IPC 层不再另搓 guard。
        # （ESCALATION-20260614-03 第二轮手搓的 FatFinger/EPG/NEG 块违反
        # authority_sources「禁止同语义双实现」，且对 side 缺省/qty 当增量/huaxin
        # FatFinger 单例兜底均有误判 —— 经 2026-06-15 审计确认为不可达死代码，已整体移除。）
        # P2-10 修复 (2026-06-17): on_modify_order 补 _safe_float + math.isfinite 校验,
        # 与 on_submit_order/on_close_position 对齐, 防 bool/None/list 等非数字类型
        # 注入下游 (bool=True 会被 float() 静默转 1.0 绕过风控).
        import math

        new_price_raw = payload.get("new_price")
        new_quantity_raw = payload.get("new_quantity")
        try:
            if new_price_raw is not None:
                new_price = _safe_float(new_price_raw, "new_price")
                if not math.isfinite(new_price):
                    raise ValueError(f"new_price 必须为有限数, 收到 {new_price}")
            else:
                new_price = None
            if new_quantity_raw is not None:
                new_quantity = _safe_float(new_quantity_raw, "new_quantity")
                if not math.isfinite(new_quantity):
                    raise ValueError(f"new_quantity 必须为有限数, 收到 {new_quantity}")
            else:
                new_quantity = None
        except ValueError as e:
            self.audit("cmd_modify_order", payload, False, str(e))
            return {"success": False, "error": str(e)}

        try:
            safe_payload = {
                "order_id": payload.get("order_id"),
                "new_price": new_price,
                "new_quantity": new_quantity,
            }
            result = cb(**safe_payload)
            result = await self._await_result(result)
            ok = bool(result) if not isinstance(result, dict) else bool(result.get("success", True))
            self.audit("cmd_modify_order", payload, ok, None if ok else "callback returned False")
            if isinstance(result, dict):
                return result
            return {"success": ok}
        except Exception as e:
            self.audit("cmd_modify_order", payload, False, str(e))
            return {"success": False, "error": str(e)}

    # ---- 算法订单 ----

    async def on_algo_start(self, payload: dict[str, Any]) -> dict[str, Any]:
        if self._d._algo_executor is None:
            err = _not_wired_reason("算法单", "structural")
            self.audit("cmd_algo_start", payload, False, err)
            return {"success": False, "error": err}
        try:
            ack = await self._d._algo_executor.start(payload)
        except Exception as e:
            self.audit("cmd_algo_start", payload, False, str(e))
            return {"success": False, "error": str(e)}
        self.audit("cmd_algo_start", payload, bool(ack.get("success")), ack.get("error"))
        return ack

    async def _algo_action(self, action: str, payload: dict[str, Any]) -> dict[str, Any]:
        if self._d._algo_executor is None:
            return {"success": False, "error": _not_wired_reason("算法单", "structural")}
        algo_id = str(payload.get("id") or "").strip()
        if not algo_id:
            return {"success": False, "error": "id required"}
        try:
            ack = await self._d._algo_executor.control(action, algo_id)
        except Exception as e:
            self.audit(f"cmd_algo_{action}", payload, False, str(e))
            return {"success": False, "error": str(e)}
        self.audit(f"cmd_algo_{action}", payload, bool(ack.get("success")), ack.get("error"))
        return ack

    async def on_algo_pause(self, payload: dict[str, Any]) -> dict[str, Any]:
        return await self._algo_action("pause", payload)

    async def on_algo_resume(self, payload: dict[str, Any]) -> dict[str, Any]:
        return await self._algo_action("resume", payload)

    async def on_algo_stop(self, payload: dict[str, Any]) -> dict[str, Any]:
        return await self._algo_action("stop", payload)

    # ---- 回测 ----

    async def on_backtest_run(self, payload: dict[str, Any]) -> dict[str, Any]:
        cb = self.get_exec_callback("backtest_run", payload.get("account_id"))
        if cb is None:
            err = _not_wired_reason("回测", "structural")
            self.audit("cmd_backtest_run", payload, False, err)
            return {"success": False, "error": err}
        try:
            # HIGH-01 修复 (2026-07-16): 透传完整 payload 给 backtest_run callback.
            # 此前 safe_payload 仅提取 5 字段且误用 strategy_name (Web 层实际传 strategy_id),
            # 导致 job_id/strategy_id/symbol/venue_config/fill_model/latency_model 等关键字段
            # 全部丢失, cb(**safe_payload) 必因缺必填参数抛 TypeError. payload 已在 Web 层
            # 经 _validate_backtest_run_payload wire schema 校验, 此处直接透传安全.
            # 仅剔除 account_id (IPC 路由用, 不属于 run_backtest 签名).
            safe_payload = {k: v for k, v in payload.items() if k != "account_id"}
            result = cb(**safe_payload)
            result = await self._await_result(result)
            self.audit("cmd_backtest_run", payload, True, None)
            return result if isinstance(result, dict) else {"success": True}
        except Exception as e:
            self.audit("cmd_backtest_run", payload, False, str(e))
            return {"success": False, "error": str(e)}

    async def on_backtest_cancel(self, payload: dict[str, Any]) -> dict[str, Any]:
        cb = self.get_exec_callback("backtest_cancel", payload.get("account_id"))
        if cb is None:
            return {"success": False, "error": _not_wired_reason("回测", "structural")}
        try:
            safe_payload = {
                "job_id": payload.get("job_id"),
            }
            result = cb(**safe_payload)
            result = await self._await_result(result)
            return result if isinstance(result, dict) else {"success": True}
        except Exception as e:
            return {"success": False, "error": str(e)}
