"""xtquant 交易侧 SDK 类型单源入口（R8 C1 卫生批 OR-06/C-07 收敛, 2026-09-06）.

此前 ``StockAccount`` 的无 SDK fallback 桩在 7 个模块各复制一份（OR-06 五份
别名式 + C-07 两份内联式），同语义多实现漂移面大。本模块是**唯一权威**：
有真 SDK 时 re-export 真类型；无 SDK 时提供可构造桩——置 None 会让
``StockAccount(...)`` 抛 TypeError 被 ``except Exception: return`` 吞掉，
重连/订单恢复/撤单链整段静默失效（WSL mutmut 坐实 30+ 用例 baseline 红，
见 tests/audit_regression/test_audit_20260802_xtquant_stockaccount_stub.py）。

各消费模块一律 ``from .xttrader_types import StockAccount``，
禁止再在模块内自建同构桩。
"""

from __future__ import annotations

from typing import Any

from . import bigqmt_backend_selected


class _StockAccountStub:
    """无官方 SDK 时使用的可构造账户桩。"""

    def __init__(self, account_id: str, account_type: str = "STOCK") -> None:
        self.account_id = account_id
        self.account_type = account_type


StockAccount: Any = _StockAccountStub
if not bigqmt_backend_selected():
    try:
        from xtquant.xttype import StockAccount as _SdkStockAccount
    except ImportError:  # pragma: no cover
        StockAccount = _StockAccountStub
    else:
        StockAccount = _SdkStockAccount

__all__ = ["StockAccount"]
