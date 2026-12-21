"""CTP 每日结算单确认 ready 闸门(M0,纯函数状态机).

草案 §5:CTP 比华鑫多一道**期货特有**硬前置 —— 每日登录后必须
``ReqSettlementInfoConfirm`` 成功,否则柜台拒绝报单。本模块是纯状态持有者:
- 实际 ``ReqSettlementInfoConfirm`` 由 ``execution`` 在登录成功后发起;
- 其 ``OnRspSettlementInfoConfirm`` 成功回调里调 :meth:`mark_confirmed`;
- ``_submit_order`` 在 :meth:`require_confirmed` 返回 False 时 fail-closed 拒单。

结算确认是**按交易日**的:跨日(``trading_day`` 变化)需重新确认。
"""

from __future__ import annotations

import logging

logger = logging.getLogger(__name__)


class SettlementConfirmState:
    """按交易日记录结算单是否已确认。"""

    def __init__(self) -> None:
        self._confirmed_day: str | None = None

    def mark_confirmed(self, trading_day: str) -> None:
        """标记某交易日结算单已确认(``OnRspSettlementInfoConfirm`` 成功后调)。"""
        if not trading_day:
            logger.warning("SettlementConfirmState.mark_confirmed 收到空 trading_day,忽略")
            return
        self._confirmed_day = trading_day
        logger.info("CTP 结算单已确认 trading_day=%s", trading_day)

    def is_confirmed(self, trading_day: str) -> bool:
        """该交易日是否已确认(空 trading_day 一律 False,fail-closed)。"""
        return bool(trading_day) and self._confirmed_day == trading_day

    def reset(self) -> None:
        """断线重连/跨日重置(下次须重新确认)。"""
        self._confirmed_day = None

    def require_confirmed(self, trading_day: str) -> tuple[bool, str]:
        """下单 ready 闸门:未确认则返回 ``(False, reason)``,调用方据此拒单。"""
        if self.is_confirmed(trading_day):
            return True, ""
        return False, (
            f"结算单未确认(trading_day={trading_day!r},已确认日={self._confirmed_day!r}),"
            f"CTP 每日须 ReqSettlementInfoConfirm 成功后方可报单"
        )


__all__ = ["SettlementConfirmState"]
