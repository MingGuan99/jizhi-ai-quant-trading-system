"""位置筹码面输入装配 (2026-09-14 Position 维解冻接线).

为什么单独成模块: ``lt/pools.py`` 已贴质量棘轮 1000 行上限 (本批装配逻辑 +17 行即越线),
故把「取三面事实 → 逐码装配 pos 输入」落在本模块 (纯装配, 一次 store 读), 调用方只留
一行调用 —— 与 ``lt/factors.py`` 承载评分口径同构: **口径与装配分离**, 两处都不重复实现。

口径 (与长线 SPEC §14-4 更新、``lt/scoring.score_position`` docstring 同源):
- 机构持仓 ``institution_ratio`` / 研报关注 ``report_count`` / 解禁 ``unlock_recent``;
- 第四面**北向个股持股永久不可得** (上游 2024-08-16 停披), 不在输入面。
"""

from __future__ import annotations

import logging
from datetime import date
from typing import Any

from my_trader_pkg.common.tz_utils import now_cn

logger = logging.getLogger("intel.lt.position")


def position_inputs(
    st: Any,
    cfg: Any,
    codes: list[str],
    as_of: date | None = None,
) -> dict[str, dict[str, Any]]:
    """逐码位置筹码输入: ``{code: {institution_ratio, report_count, unlock_recent}}``.

    三面事实一次查询 (``store.position_facts``; PIT 只认 ``publish_date <= as_of`` 的文档,
    前视拦截在 store 侧唯一实现, 本模块不重算)。解禁扣分取 config 标定域绝对值落到
    ``unlock_penalty``; 三面无数据的码得**空字典** ⇒ 评分侧按可用子因子归一或诚实 None
    (禁编造中性分)。
    """
    if as_of is None:
        # 生产唯一入口 run_lt_scan 恒传 biz_date; 缺省兜底会让「漏传」静默变成「用今天」
        # (回填变前视), 故留痕告警 (2026-09-14 审计 P3-6)。
        logger.warning("position_inputs 未传 as_of, 回落机器业务日 —— 回填/重算路径不应走到这里")
    facts = st.position_facts(
        codes,
        as_of or now_cn().date(),
        report_lookback_days=int(cfg.lt_position_report_lookback_days),
        unlock_lookback_days=int(cfg.lt_position_unlock_lookback_days),
    )
    out: dict[str, dict[str, Any]] = {}
    for code in codes:
        pos = dict(facts.get(code) or {})
        if pos.get("unlock_recent"):
            pos["unlock_penalty"] = float(cfg.lt_position_unlock_penalty)
        out[code] = pos
    return out


__all__ = ["position_inputs"]
