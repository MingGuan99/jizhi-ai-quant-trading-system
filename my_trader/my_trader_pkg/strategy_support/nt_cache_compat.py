"""NautilusTrader Cache 账户读取的 rc7 兼容层。

背景（W4 消费者迁移）：
- 1.231 的 ``Cache.accounts()`` 返回全量账户列表；rc7 已移除该枚举 API，仅保留
  ``Cache.account(account_id)`` / ``Cache.account_for_venue(venue)`` /
  ``Cache.account_id(venue)``。
- 因此需要枚举账户的生产代码，改为按 **已知 venue 列表** 逐个取账户；不存在的
  venue（``account_for_venue`` 返回 None）跳过，保持 1.231 的"无账户即空结果"语义。

语义边界：
- 本函数只做"按 venue 取账户对象"，不合并账户、不推断 venue；
- venue 列表由调用方给出（回测取 ``engine.list_venues()``，A 股实盘/paper 取
  SH/SZ/BJ 三个已知交易所）；
- 不改变账户内余额/权益口径（余额仍由调用方按 Account API 读取）。
"""

from __future__ import annotations

import logging
from typing import Any

from nautilus_trader.model import Venue

__all__ = ["accounts_for_venues"]

logger = logging.getLogger(__name__)


def accounts_for_venues(cache: Any, venues: Any, *, strict: bool = False) -> list[Any]:
    """按 venue 列表返回 cache 中真实存在的账户对象（rc7 无 accounts() 枚举）。

    Parameters
    ----------
    cache : nautilus_trader.common.Cache
        rc7 Cache 实例。
    venues : Iterable[str | nautilus_trader.model.Venue]
        已知 venue 集合；字符串会转为 ``Venue``。
    strict : bool
        L1业务资金控制读取时启用：声明所缺户或读取失败即抛错，不返回部分集合。
        缺省仍为逐L2账户事实视图，缺户跳过。

    Returns
    -------
    list[Account]
        按输入 venue 顺序返回存在的账户；不存在的 venue 跳过。
    """
    accounts: list[Any] = []
    for raw_venue in venues:
        venue = raw_venue if isinstance(raw_venue, Venue) else Venue(str(raw_venue))
        try:
            account = cache.account_for_venue(venue)
        except (AttributeError, KeyError, RuntimeError, TypeError) as exc:
            if strict:
                raise RuntimeError(f"声明的Sandbox账户读取失败: {venue}") from exc
            # 单个 venue 读取失败不中断全量枚举（保持 1.231「无账户=空结果」语义），
            # 但必须留痕：venue + 异常类型，避免静默吞错。
            logger.warning("Cache.account_for_venue(%s) 读取失败，跳过该 venue: %r", venue, exc)
            continue
        if account is not None:
            accounts.append(account)
        elif strict:
            raise RuntimeError(f"声明的Sandbox账户尚未就绪: {venue}")
    return accounts
