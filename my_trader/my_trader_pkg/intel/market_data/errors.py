"""统一行情数据端口的契约错误。"""

from __future__ import annotations


class MarketDataContractError(ValueError):
    """请求、结果或输入包违反了统一行情数据契约。"""


class MarketInputError(MarketDataContractError):
    """MarketInputPack 缺失字段、摘要不符或版本不受支持。"""


class UnsupportedProviderError(MarketDataContractError):
    """尝试注册当前策略禁止的 provider。"""
