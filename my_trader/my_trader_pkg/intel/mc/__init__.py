"""mc 日线/实时批次的统一行情输入边界。

预留边界：当前无生产调用方（2026-11-24 审计 BC-15 核实），接线状态见 ``market_input``。
"""

from .market_input import (
    McMarketInputError,
    resolve_mc_market_input,
    validate_mc_market_input_pack,
)
from .caller import McInputReceipt, McMarketDataPort, resolve_and_guard

__all__ = [
    "McMarketInputError",
    "resolve_mc_market_input",
    "validate_mc_market_input_pack",
    "McInputReceipt",
    "McMarketDataPort",
    "resolve_and_guard",
]
