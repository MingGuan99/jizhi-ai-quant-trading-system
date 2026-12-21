"""CTP 账户「持仓账本已就绪」注册表 —— 标记哪些账户的 web 持仓由账本驱动发布。

**为什么需要**:CTP 期货的 web 持仓改由**账本驱动**路径统一发布
(``CtpExecutionClient._publish_ledger_position`` —— 逐 side + 今/昨仓 + 覆盖 Web 手动
平/反手带外单 + 隔夜仓 + 对冲多空双行),而 **NT 原生 ``PositionEvent`` 路径**
(``adapters.nautilus_to_wire.nt_position_event_to_wire``)必须对这些账户**抑制**,
否则两源会对同一 ``(instrument, side, account)`` 行竞写 —— NT net 把对冲 long+short
折叠、且漏 Web 带外直发单 / 隔夜仓 → 与账本 / 柜台真值背离。

本模块即「哪些账户已由账本驱动」的进程级注册表:CTP exec client 连接成功后
:func:`register_ledger` 注册自己的账本;``nt_position_event_to_wire`` 转 wire 时调
:func:`is_ledger_account` 判断,命中即返回 ``None`` 抑制。A 股 / 其它 venue 账户
**从不注册** → ``False`` → NT 路径照常发布(**A 股零影响**)。

**历史**:本模块原是「给 NT 持仓 wire 补今/昨字段」的 provider(``get_today_yd``);
账本驱动发布落地后,今/昨直接由发布路径读 ``conn.ledger`` 产出,``get_today_yd``
随其唯一调用方(NT 路径补字段块)一并移除,本模块收敛为纯「抑制判定注册表」。

**单源**:今/昨唯一来自 ``CtpPositionLedger``(草案 §11 期货持仓地基),符合
``authority_sources.md``。与 ``set_router`` / ``get_position_store`` 等全局 provider
同属进程级单例惯例。

**线程安全**:注册表读写加锁;``is_ledger_account`` 只读一次集合成员(锁内),
最坏读到旧一帧注册态(展示用,可接受最终一致)。
"""

from __future__ import annotations

import logging
import threading
from typing import Any

_logger = logging.getLogger(__name__)

_lock = threading.Lock()
# account_id(如 "CTP-<user_id>") -> CtpPositionLedger
_ledgers: dict[str, Any] = {}


def register_ledger(account_id: str, ledger: Any) -> None:
    """注册某 CTP 账户的持仓账本(连接成功后调一次,幂等)。"""
    if not account_id or ledger is None:
        # J3-B5 B5-02（2026-09-28）：无效注册必须留痕 —— 此失败形态的真实后果
        # 是 is_ledger_account 返回 False → NT 原生 PositionEvent 不被抑制 →
        # CTP 账户 web 持仓双源竞写（正是本模块存在的唯一目的）；调用方的
        # try/except 捕不到静默 return，此前零可见性。
        _logger.warning(
            "register_ledger 无效注册被忽略: account_id=%r ledger=%r —— 该账户 NT "
            "PositionEvent 将不被抑制（web 持仓双源竞写风险）",
            account_id,
            ledger,
        )
        return
    with _lock:
        _ledgers[account_id] = ledger


def unregister_ledger(account_id: str) -> None:
    """注销账本(断开连接时调,幂等)。"""
    with _lock:
        _ledgers.pop(account_id, None)


def is_ledger_account(account_id: str) -> bool:
    """该 account_id 是否已注册 CTP 持仓账本(= 由账本驱动 web 持仓发布)。

    供 ``nt_position_event_to_wire`` 判断:CTP 账户的 web 持仓由账本驱动路径
    (``CtpExecutionClient._publish_ledger_position``,逐 side + 含今昨 + Web 手动单)
    统一发布,**NT 原生 PositionEvent 路径须对其返回 None 抑制**,杜绝两源对同一
    ``(instrument, side, account)`` 行竞写(NT net 折叠对冲、且漏 Web 手动单/隔夜仓,
    与账本背离)。A 股 / 其它 venue 账户从不注册 → ``False`` → NT 路径照常发布(零影响)。
    """
    if not account_id:
        return False
    with _lock:
        return account_id in _ledgers


def reset() -> None:
    """清空注册表(仅测试用)。"""
    with _lock:
        _ledgers.clear()


__all__ = [
    "is_ledger_account",
    "register_ledger",
    "reset",
    "unregister_ledger",
]
