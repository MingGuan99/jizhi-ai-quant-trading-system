"""CTP 下单 / 撤单 / 改单运行时实盘门控(M0,纯函数,fail-closed).

对齐 ``adapters/huaxin/live_trading_guard.py`` 的"最后一道防线"定位,但**更严格**:

- 华鑫的门控为兼容老部署有「默认放行」(Rule 4),CTP **没有历史部署**,
  因此采用**默认拒绝 + 显式 opt-in**:必须 ``CTP_ALLOW_LIVE_TRADING=1``
  (严格 ``"1"`` 语义)才放行真实柜台 I/O;
- 严格语义复用 ``env_utils.env_truthy_strict_one`` —— 与 ``origin/master`` 已
  收紧的 ``MT_LIVE_TRADING_ALLOW`` / ``XTQUANT_ALLOW_LIVE_TRADING`` 口径一致
  (audit/#275:``true`` / ``yes`` / ``on`` 一律视为 False,防字符串误读);
- ``CTP_ALLOW_LIVE_TRADING`` 是**独立**开关,与 HX / XTQUANT 互不影响
  (独立门控防运维误操作)。

本门控只在订单/撤单/改单 *发送* 路径生效,不影响行情订阅/持仓查询/dry-run 模拟。
"""

from __future__ import annotations

import logging
from typing import Final

from my_trader_pkg.env_utils import env_truthy_strict_one

logger = logging.getLogger(__name__)

CTP_LIVE_TRADING_ENV: Final = "CTP_ALLOW_LIVE_TRADING"
# dry-run 占位前置地址:下单/撤单/改单门控据此拒真实交易(见 is_live_trading_allowed Rule 2),
# 且 ``CtpExecutionClient._connect`` 据此短路跳过真连(§11 审计 P2-7 已修,对齐华鑫 _connect):
# 占位地址下 connect 不真连柜台、门控亦拒真单,二者同口径完全不碰柜台 —— 见 is_placeholder_front。
_DRY_RUN_PLACEHOLDERS: Final[frozenset[str]] = frozenset(
    {"", "tcp://127.0.0.1:0", "tcp://0.0.0.0:0"}
)


def is_placeholder_front(front_address: str | None) -> bool:
    """``front_address`` 是否为 dry-run 占位地址(空 / 本地占位)。

    **唯一权威判定**:下单/撤单/改单门控(:func:`is_live_trading_allowed` Rule 2)与
    ``CtpExecutionClient._connect`` 的 dry-run 短路共用本谓词,保证「connect 是否真连」
    与「门控是否放行真实交易」同口径 —— 占位地址下二者一致地完全不碰柜台。
    """
    return (front_address or "").strip() in _DRY_RUN_PLACEHOLDERS


def is_live_trading_allowed(*, front_address: str = "") -> tuple[bool, str]:
    """检查当前环境是否允许向真实 CTP 柜台发送下单/撤单/改单。

    Returns
    -------
    tuple[bool, str]
        ``(True, "")`` 允许;``(False, reason)`` 拒绝(人类可读原因)。

    规则(任一不满足即拒绝,fail-closed):
    1. ``CTP_ALLOW_LIVE_TRADING`` 必须严格 == ``"1"``(显式 opt-in);
    2. ``front_address`` 必须是真实地址(非空、非占位)。
    """
    # Rule 1: 必须显式 opt-in(默认拒绝)
    if not env_truthy_strict_one(CTP_LIVE_TRADING_ENV):
        return False, (
            f"{CTP_LIVE_TRADING_ENV}!=1,真实交易已禁用(默认 fail-closed,需显式设为 1 才放行)"
        )

    # Rule 2: front_address 必须是真实地址(防开关已开但仍指向 dry-run/占位)
    if is_placeholder_front(front_address):
        front = (front_address or "").strip()
        return False, (
            f"front_address 缺失或为占位地址 ({front or '(empty)'!r}),dry-run 模式拒绝真实交易"
        )

    return True, ""


def assert_live_trading_allowed_or_log(*, front_address: str = "", purpose: str = "trade") -> bool:
    """简化包装:不通过时记 warning,返回 ``False``(适用于 inline 决策场景)。

    ``purpose`` 用于日志语义标签(``"submit"`` / ``"cancel"`` / ``"modify"`` / ...)。
    """
    allowed, reason = is_live_trading_allowed(front_address=front_address)
    if not allowed:
        logger.warning("[ctp_live_trading_guard:%s] 拒绝: %s", purpose, reason)
    return allowed


__all__ = [
    "CTP_LIVE_TRADING_ENV",
    "assert_live_trading_allowed_or_log",
    "is_live_trading_allowed",
    "is_placeholder_front",
]
