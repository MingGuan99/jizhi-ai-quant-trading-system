"""CTP 撤单前置检查 — Gate 0(M0,纯函数).

草案 §9 明确:xtquant 的撤单路径**缺失**实盘门控 Gate 0(已知缺陷),CTP
**必须补全** —— 否则 dry-run 启动后柜台若有残留挂单,撤单会被真发到柜台。

本模块提供撤单发送前的纯函数前置检查,对齐 ``adapters/huaxin/cancel_phases.py``
的 ``cancel_pre_checks``:返回 ``(allowed, reason)``,调用方(``execution`` 的
``_cancel_order``)拿到 ``allowed=False`` 后自行 emit cancel-reject 事件 + audit,
**不调用** ``ReqOrderAction``。
"""

from __future__ import annotations

import logging

from my_trader_pkg.adapters.ctp.live_trading_guard import is_live_trading_allowed

logger = logging.getLogger(__name__)


def cancel_pre_checks(*, front_address: str = "") -> tuple[bool, str]:
    """撤单 Gate 0:实盘门控(与下单同一把闸,fail-closed)。

    Returns
    -------
    tuple[bool, str]
        ``(True, "")`` 允许撤单;``(False, reason)`` 拒绝(调用方据此 emit reject)。
    """
    allowed, reason = is_live_trading_allowed(front_address=front_address)
    if not allowed:
        logger.warning("[ctp_cancel_pre_checks] 撤单被实盘门控拦截: %s", reason)
        return False, reason
    return True, ""


__all__ = ["cancel_pre_checks"]
