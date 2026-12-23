"""intel 层共享家：走 run_batch 入口的契约泳道清单（泳道标识 ↔ 批名前缀，单源）。

背景（股票池顶层架构收敛审计 S-01，2026-12-19）：看门狗终态前缀原先在
``scripts/intel_batch_watchdog.py`` 里写死五条泳道，新增泳道（例如打板泳道）的批
失败或降级时不在终态告警范围内，且无任何机械守卫提示。本模块把「哪些契约泳道
的批走 run_batch 入口、批名前缀是什么」收成一张表，看门狗的终态前缀从这里派生。

- 范围：``pool_contract.md`` §0 六泳道中**批走 ``run_batch`` 入口**的五条。
  mc（动能确认）不在本表：其批走 ``intel/mc/caller.py`` 独立入口，且 ``mc_`` 前缀与
  基础设施批 ``mc_watchdog`` 共用，按前缀派生会把非泳道批卷进来。
- 顺序即看门狗终态前缀的历史顺序，派生结果须与原写死值逐字相同。
- 覆盖钉子：``tests/test_batch_registry_lane_coverage_20261219.py``（run_batch 批面
  对终态范围、产出登记表、快照槽三处的闭合核对）。

纪律：本模块只含常量与纯函数，禁止 import my_trader_pkg 下任何模块。
"""

from __future__ import annotations

#: 走 run_batch 入口的契约泳道：(泳道标识, 批名前缀)。新增泳道在此登记一行。
RUN_BATCH_POOL_LANES: tuple[tuple[str, str], ...] = (
    ("lt", "lt_"),
    ("mt", "mt_"),
    ("st", "st_"),
    ("ms", "ms_"),
    ("bc", "bc_"),
    ("lu", "lu_"),
)


def run_batch_lane_prefixes() -> tuple[str, ...]:
    """按登记顺序返回各泳道的批名前缀（看门狗终态前缀的唯一来源）。"""
    return tuple(prefix for _lane, prefix in RUN_BATCH_POOL_LANES)


def lane_of_batch(batch: str) -> str | None:
    """批名所属契约泳道；不属任何登记泳道时返回 None。"""
    for lane, prefix in RUN_BATCH_POOL_LANES:
        if batch.startswith(prefix):
            return lane
    return None


__all__ = [
    "RUN_BATCH_POOL_LANES",
    "lane_of_batch",
    "run_batch_lane_prefixes",
]
