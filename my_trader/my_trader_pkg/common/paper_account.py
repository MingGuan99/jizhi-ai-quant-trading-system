"""仿真交易账户资金口径 — 唯一权威常量 (2026-08-22 / 2026-08-24 用户裁决).

所有 paper / ``--paper-real`` / 动能确认 / ebb 盘中仿真账户默认初始资金
一律 **1000 万** (``PAPER_SIM_INITIAL_CASH``). 环境变量
``MT_PAPER_INITIAL_CASH`` 仍可覆盖 (单账户调试用), 缺省必须读本常量.

单笔名义上限 **200 万** (``PAPER_SIM_MAX_NOTIONAL_PER_ORDER``): 覆盖动能确认
单标约 100 万仓位, 并覆盖宿主 ``.env`` / risk.yaml 残留的 3 万 fat-finger
限额 (2026-08-24 实证: 未覆盖则 NT RiskEngine 按 ¥30,000 拒单).

paper-real 撮合簿量 (``PAPER_SIM_BOOK_SIZE`` / ``PAPER_SIM_LOT_SIZE``):
NT Sandbox ``L1_MBP`` 按 QuoteTick 一档量成交. 真实行情一档常只有几十股
且非整手 (2026-08-24: 报 45300 只成交 25). ``MT_ENGINE_PAPER_REAL_QUOTES=1`` 时
把 L1 买卖量改写成整手深池, 按报单量吃满; ``MT_PAPER_SIM_FILL_FULL=0`` 可关.

不在本口径: 研究回测 ``starting_balance`` (C-M02 另有默认, 与实盘仿真账户
不是同一语义).
"""

from __future__ import annotations

PAPER_SIM_INITIAL_CASH: float = 10_000_000.0
PAPER_SIM_MAX_NOTIONAL_PER_ORDER: float = 2_000_000.0
PAPER_SIM_LOT_SIZE: int = 100  # A 股主板一手
# 10 万手@100 股: 覆盖 200 万名义在约 1 元价, 且必为 100/200 整手
PAPER_SIM_BOOK_SIZE: int = 10_000_000


def paper_sim_inflate_l1_book() -> bool:
    """paper-real 是否把 L1 簿量改成整手深池 (只影响 Sandbox 撮合, 不影响 extras)."""
    from my_trader_pkg.env_utils import env_bool

    # 与 env_bool 同口径（0/false/no/off，大小写不敏感）；旧实现只认
    # {"0","false","False"}，``FALSE`` 会静默当开启。
    if not env_bool("MT_PAPER_SIM_FILL_FULL", True):
        return False
    return env_bool("MT_ENGINE_PAPER_REAL_QUOTES", False)


def paper_sim_book_qty(lot_size: int | None = None) -> int:
    """整手对齐后的 paper 撮合簿量 (股)."""
    try:
        lot = int(lot_size) if lot_size is not None else PAPER_SIM_LOT_SIZE
    except (TypeError, ValueError, OverflowError):
        lot = PAPER_SIM_LOT_SIZE
    if lot <= 0:
        lot = PAPER_SIM_LOT_SIZE
    return max(lot, (int(PAPER_SIM_BOOK_SIZE) // lot) * lot)


__all__ = [
    "PAPER_SIM_BOOK_SIZE",
    "PAPER_SIM_INITIAL_CASH",
    "PAPER_SIM_LOT_SIZE",
    "PAPER_SIM_MAX_NOTIONAL_PER_ORDER",
    "paper_sim_book_qty",
    "paper_sim_inflate_l1_book",
]
