"""A-15 收敛 (2026-05-09): 项目级公共 ExchangeResolver 入口.

策略层 / 通用业务层禁止直接 import adapters 内部模块.
本 shim 把共享层内的 ExchangeResolver / ExchangeIdentity 重新导出到
``common`` 命名空间, 让策略层可以用 ``from common.exchange_resolver import ...``.

底层实现 2026-08-18 起在 adapters.common.exchange_resolver（共享层迁移后），
但外部访问入口固定在 common.* —— 未来若适配器迁移或新增交易所, 只需更新本 shim.
"""

from __future__ import annotations

from my_trader_pkg.adapters.common.exchange_resolver import (
    ExchangeIdentity,
    ExchangeResolver,
)

__all__ = ["ExchangeIdentity", "ExchangeResolver"]
