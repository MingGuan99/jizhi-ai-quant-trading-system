"""bc 历史回补沙箱入口（实现已下沉 ``intel.common.historical_sandbox``，2026-11-19）。

沙箱路径隔离与独占 run 目录与泳道无关；原实现放在 bc 包内，``st`` 的显式历史回补
反向 import 它形成 ``st → bc → st`` 泳道回边（``tests/test_intel_lane_dependency_scc.py``）。
实现迁到 ``intel.common.historical_sandbox`` 后，本模块只保留 re-export：既有调用面
（``bc.historical_backfill`` 的 ``_sandbox_config`` / 测试的 ``BC_CACHES``）与错误类型
身份都不变。
"""

from __future__ import annotations

from my_trader_pkg.intel.common.historical_sandbox import (
    HISTORICAL_SANDBOX_CACHE_FILES,
    SandboxIsolationError,
    assert_isolated_sandbox,
    build_sandbox_config,
    is_link_like,
    is_same_or_descendant,
    norm_path,
    sandbox_run_dir,
)

#: 沙箱需带出的只读缓存（bc 批的 PIT 缓存；缺失只降级不伪造）
BC_CACHES = HISTORICAL_SANDBOX_CACHE_FILES

__all__ = [
    "BC_CACHES",
    "SandboxIsolationError",
    "assert_isolated_sandbox",
    "build_sandbox_config",
    "is_link_like",
    "is_same_or_descendant",
    "norm_path",
    "sandbox_run_dir",
]
