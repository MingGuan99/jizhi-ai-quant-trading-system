"""L1 实体词典全市场简称基线 (信息源扩容 SPEC §9.2).

历史: 本模块原承载「东财概念成分周同步」(SPEC §9.3 C2.1) —— 2026-09-15
退役, 见 docs/QMT板块成分日更_建设方案_SPEC_20260915.md。退役证据: 接线后
6 个交易日 × ~10 次尝试零成功 (EM push2 502/断连), concept_members 表由
09-08 一次性补员快照冻结, 且旧 `concept_members_latest_date` 的 provider='em'
过滤令守卫恒放行、消费侧恒空。继任 = QMT 板块成分日更批 (market_data_sync)。
文件名保留 concept_sync 不迁移 (run_batch 与既有测试的 import 面不churn)。
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from my_trader_pkg.intel.store import IntelStore

from my_trader_pkg.intel.chain_map import norm_code

logger = logging.getLogger("intel.concept_sync")


def sync_entity_baseline(st: IntelStore) -> dict[str, Any]:
    """L1 词典全市场简称基线 (SPEC §9.2): akshare 全市场 {code: 现简称}
    → entity_alias name 类 (幂等). 词典覆盖从此不再是 14 条手工种子.

    失败返回 ok=False (调用方记 warning 不炸批); 基线是增强层.
    """
    import akshare as ak

    from my_trader_pkg.intel.entity_dict import EntityDict

    try:
        df = ak.stock_info_a_code_name()
    except Exception as e:
        logger.warning("全市场股票列表获取失败 (词典基线跳过): %s", e)
        return {"ok": False, "reason": "stock_list_failed"}
    if df is None or df.empty:
        return {"ok": False, "reason": "stock_list_empty"}
    codes: dict[str, str] = {}
    for _, row in df.iterrows():
        code = norm_code(str(row.get("code") or ""))
        name = str(row.get("name") or "").strip()
        if code and name:
            codes[code] = name
    added = EntityDict(st).ensure_baseline(codes)
    logger.info("词典基线: %d 只 → 新增别名 %d 条", len(codes), added)
    return {"ok": True, "stocks": len(codes), "added": added}


__all__ = ["sync_entity_baseline"]
