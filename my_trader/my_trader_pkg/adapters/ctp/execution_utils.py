"""CTP execution 的纯工具函数。

本模块只承载无状态 helper，便于逐步拆薄 ``execution.py``，不触碰下单/回报主链行为。
"""

from __future__ import annotations

import logging
import math
import re
from decimal import Decimal, InvalidOperation
from typing import Any

_logger = logging.getLogger(__name__)

# ── 常量 ──────────────────────────────────────────────────────────
# NT Money 的合法上界;手续费估算出口据此夹紧,保证 NT fill / DailyLoss 两路消费者
# 拿到同一在 Money 合法区间内的有限值。直接复用 NT 导出的权威常量(authority_sources:
# 禁止硬编码同语义魔数),随 NT 版本演进自动对齐;无 nautilus 的 M0 纯测环境兜底当前实测值
# (该环境不构造 Money,夹紧无实际作用)。
# rc7 缺口（#12c-C2 登记）：rc7 无 MONEY_MAX 公共常量；按项目口径固定 NT Money 合法上界实测值
_COMMISSION_MAX_CNY = 9_223_372_036.0


# ── 基础 helper ───────────────────────────────────────────────────
def is_nan(x: float) -> bool:
    return x != x


def cny() -> Any:
    from nautilus_trader.model import Currency

    return Currency.from_str("CNY")


def split_symbol_venue(symbol: str) -> tuple[str, str]:
    """全 NT id(``rb2410.SHFE``)→ ``(裸合约码, 交易所)``;无 ``.`` 后缀返回 ``(symbol, "")``。

    ledger / get_rich_quote 以柜台**裸合约码**为键;plan_offsets 的开平今昨分流按**交易所**
    (SHFE/INE 显式平今昨)。故 Web 传入的全 id 须在此拆出两者。
    """
    s = (symbol or "").strip()
    if "." in s:
        bare, venue = s.rsplit(".", 1)
        return bare, venue
    return s, ""


def sanitize_web_order_id(prefix: str, bare_symbol: str, timestamp_ns: int) -> str:
    """合成 Web 管控单的 client_order_id(ASCII ≤ 36)。

    这些单 Web 带外直发、不经 NT 建单;但成交反查到本 cid 时 ``nt_events._lookup_order``
    会构造 ``ClientOrderId(cid)`` —— 非 ASCII 触发 NT identifier 进程 abort、> 36 字符抛错
    (见华鑫踩坑)。故 sanitize 成合法 NT 标识(对齐 huaxin ``close-`` / ``reverse-`` 前缀 + 截断)。
    """
    raw = f"{prefix}-{bare_symbol}-{timestamp_ns}"
    safe = re.sub(r"[^a-zA-Z0-9_-]", "", raw)[:36]
    return safe or f"{prefix}-{timestamp_ns}"[:36]


# ── 手续费估算 ────────────────────────────────────────────────────
def estimate_ctp_commission(_self: Any, report: Any) -> float:
    """据 ``CommissionManager``(费率唯一权威源)估本笔期货手续费(CNY)。

    §11 审计 P2-4:CTP ``OnRtnTrade`` 不带手续费;本估算填进 NT fill + 喂 DailyLoss。
    优先品种级比例费率(按成交金额×费率)→退交易所级固定值(旧行为)。
    失败 **fail-safe 返 0.0**(绝不阻断成交→NT 事件主链;退化为旧 commission=0 行为)。
    """
    try:
        from my_trader_pkg.configs.commission import get_commission_manager

        est = float(
            get_commission_manager().estimate_futures_commission(
                getattr(report, "volume", 0),
                getattr(report, "exchange_id", ""),
                instrument_id=getattr(report, "instrument_id", ""),
                price=getattr(report, "price", 0.0),
                offset_flag=getattr(report, "offset_flag", ""),
            )
        )
    except Exception as exc:
        _logger.warning("CTP 期货手续费估算失败,退 0(成交不受影响): %s", exc)
        return 0.0
    # 出口统一夹紧(自愈舰队审计):本值同时喂两路消费者 —— NT fill 的 Money 构造
    # (nt_events.emit_trade_report)与 DailyLoss(compute_futures_net_realized)。
    # 极端 garbage 行情(有限但巨大的成交价 → qty×price×mult×rate)可使本值有限但
    # 超出 NT Money 合法区间(±MONEY_MAX≈9.2e9)。若不在此夹紧:NT fill 侧 Money 构造
    # 抛错被 fail-safe 退 0,而 DailyLoss 侧哨兵只挡 NaN/Inf → 两路口径漂移(NT 记 0 费、
    # DailyLoss 扣天量"亏损"即时评估 → 误判 breach/误触急停)。在唯一源头夹到合法区间,
    # 保证两路拿到同一干净值。退 0 与本函数既有"估费失败退 0"哲学一致。
    if not math.isfinite(est) or abs(est) > _COMMISSION_MAX_CNY:
        _logger.warning("CTP 期货手续费估值非法/超界 est=%s,退 0(成交不受影响)", est)
        return 0.0
    return est


# ── 已实现盈亏计算 ────────────────────────────────────────────────
def compute_futures_net_realized(
    *,
    realized: Any,
    instrument_id: str,
    exchange_id: str,
    commission_cny: float,
    cache: Any = None,
    get_multiplier_fn: Any = None,
) -> Decimal:
    """计算期货已实现盈亏净额 = 已实现盈亏(× 乘数)− 手续费。

    §11 D2 决策 4 + 审计 P2-4: 平仓笔原始价差 × G0 乘数 − 本笔手续费;开仓笔
    realized=0 仍扣手续费。乘数缺失 fail-closed → 不计 realized 部分但**仍扣手续费**。
    """
    if get_multiplier_fn is None:
        from my_trader_pkg.adapters.common.futures_helpers import get_multiplier as _get_multiplier

        get_multiplier_fn = _get_multiplier

    realized_mult = Decimal(0)
    realized_failed = False
    if realized is not None:
        try:
            realized_dec = realized if isinstance(realized, Decimal) else Decimal(str(realized))
        except (InvalidOperation, TypeError, ValueError):
            realized_dec = Decimal(0)
        if realized_dec != 0:
            try:
                full_id = f"{instrument_id}.{exchange_id}"
                mult = get_multiplier_fn(full_id, cache=cache)
                realized_mult = realized_dec * Decimal(str(mult))
            except Exception as exc:
                _logger.warning(
                    "CTP 期货已实现盈亏乘数取不到,本笔仅扣手续费不计 realized inst=%s: %s",
                    instrument_id,
                    exc,
                )
                realized_failed = True
    # 手续费(不依赖乘数,开/平腿都扣)。
    try:
        commission_dec = Decimal(str(commission_cny)) if commission_cny else Decimal(0)
        if commission_dec.is_nan() or commission_dec.is_infinite():
            commission_dec = Decimal(0)
    except (InvalidOperation, TypeError, ValueError):
        commission_dec = Decimal(0)
    return -commission_dec if realized_failed else realized_mult - commission_dec
