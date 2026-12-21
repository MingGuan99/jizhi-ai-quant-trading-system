"""xttrader 回调公开面（A-5）.

实现类 ``_XtQuantCallback`` 定义于 ``xttrader_callback``；本模块对实现类
**直接**自 ``xttrader_callback`` 懒 re-export（OR-05 最小步, 2026-09-06 ——
原先经 ``xttrader_client`` 中转的两跳链已拆）。快照 dataclass
（``_RichQuoteSnapshot`` / ``_XtFundSnapshot``）定义于 ``xttrader_client``，
仍自其懒 re-export。本模块提供：

1. ``XtQuantCallbackPort`` —— 生产应依赖的公开 Protocol
2. 对 ``_XtQuantCallback`` / 快照 dataclass 的稳定 re-export

新代码请：``from my_trader_pkg.adapters.xtquant.xttrader_callbacks import XtQuantCallbackPort``
并只调用 ``apply_*``。
"""

from __future__ import annotations

from typing import Any, Protocol, runtime_checkable


@runtime_checkable
class XtQuantCallbackPort(Protocol):
    """A-6/A-5 公开契约：生命周期与 SDK 回报统一入口."""

    def apply_order(self, order: Any) -> None: ...

    def apply_trade(self, trade: Any) -> None: ...

    def apply_asset(self, asset: Any) -> None: ...

    def apply_position(self, position: Any) -> None: ...


def __getattr__(name: str) -> Any:
    # 延迟 re-export，避免 import 期环依赖。
    # OR-05 (2026-09-06): _XtQuantCallback 直连 xttrader_callback(权威),
    # 不再经 xttrader_client 中转; 快照 dataclass 定义地在 client。
    if name == "_XtQuantCallback":
        from my_trader_pkg.adapters.xtquant.xttrader_callback import _XtQuantCallback as _CB

        return _CB
    if name in {"_RichQuoteSnapshot", "_XtFundSnapshot"}:
        from my_trader_pkg.adapters.xtquant import xttrader_client as _m

        return getattr(_m, name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


__all__ = [
    "XtQuantCallbackPort",
]
