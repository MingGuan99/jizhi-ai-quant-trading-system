"""退潮（ebb）池的 UI 产物路径（自 ``pools_ui_members`` 拆出，2026-12-17）。

``pools_ui_members`` 已达大文件阈值；早盘分时点初级池接入时把路径解析整体移到这里，
成员页与目录页仍经 ``pools_ui_members._ebb_path`` re-export 消费，语义不变。
"""

from __future__ import annotations

from datetime import date
from pathlib import Path

from my_trader_pkg.intel.config import IntelConfig
from my_trader_pkg.intel.ebb.early_slots import early_pool_path, slot_of_pool_id
from my_trader_pkg.intel.pools_ui_registry import PoolUiError


def _ebb_path(cfg: IntelConfig, pool_id: str, d: date) -> Path:
    ds = d.strftime("%Y%m%d")
    if pool_id == "ebb.primary":
        # 债-05: ebb 自产初级池 = ebb_primary_pool_* (与 intel 主链投影
        # data/intel/primary_pool/primary_pool_* 及 mc primary_* 消歧).
        return cfg.ebb_dir / f"ebb_primary_pool_{ds}.json"
    if pool_id == "ebb.mid":
        return cfg.ebb_dir / f"mid_pool_{ds}.json"
    slot = slot_of_pool_id(pool_id)
    if slot is not None:
        # 早盘分时点初级池: 路径单源 early_slots (与逐分钟回放 _HHMM 产物消歧)。
        return early_pool_path(cfg.ebb_dir, d, slot)
    raise PoolUiError(f"非 EBB 池: {pool_id}")
