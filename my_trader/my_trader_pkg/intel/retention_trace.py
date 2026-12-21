"""保留清理留痕形状收敛 helper —— ``intel`` 侧兼容入口 (2026-10-06).

**定义已下沉共享层** :mod:`my_trader_pkg.common.retention_trace` (常量与格式化函数的
唯一家)。本模块**只做再导出**, 以保持既有 import 路径
``my_trader_pkg.intel.retention_trace`` 与 ``retention_trace.sweep_summary`` 兼容 ——
``intel.raw_archive`` / ``intel.retention`` 的调用点因此零改动。

下沉原因 (解耦): ``market.data_retention`` (``data/quotes`` 整日分区同属 2026-10-06
「采集历史数据不得删除」裁决) 需要同一关停常量与同一留痕形状; 若仍由 intel 定义,
market 侧就得 import intel ⇒ **market → intel 跨域依赖**, 且该文件与 intel 改动不同批
合入即 ImportError。下沉 common 后 market 侧不再触达 intel。

字段清单/语义/文案以 :mod:`my_trader_pkg.common.retention_trace` 为准, 本文件不复制正文。
"""

from __future__ import annotations

from my_trader_pkg.common.retention_trace import (
    HISTORY_DELETE_DISABLED_REASON,
    SAMPLE_LIMIT,
    sweep_summary,
)

__all__ = ["HISTORY_DELETE_DISABLED_REASON", "SAMPLE_LIMIT", "sweep_summary"]
