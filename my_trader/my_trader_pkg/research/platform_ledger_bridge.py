"""platform_experiment 的 CoreLedger writer adapter。

研究编排只依赖 ``ExperimentLedgerFactory`` 合同；本模块是唯一把该合同绑定到
CoreLedger 的适配层，便于测试注入替身并避免研究合同层反向依赖 writer。
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

from my_trader_pkg.intel.core_contract import CoreLedger, CoreMigrationSpec


def core_ledger_factory(directory: Path, source_revision: str, run_id: str) -> Any:
    """构造实验隔离账本上下文；调用方负责传入实验目录和身份。"""

    spec = CoreMigrationSpec(source_revision, "experiment-schema-1", run_id)
    return CoreLedger.open(directory, spec)


__all__ = ["CoreLedger", "core_ledger_factory"]
