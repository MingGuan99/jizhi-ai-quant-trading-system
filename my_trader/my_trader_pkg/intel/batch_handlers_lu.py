"""打板泳道 ``lu_scan`` 批入口（自 ``batch_registry`` 拆出以守 1000 行硬阈值，2026-12-20）。

属编排层：监管闸在这里组装后注入，泳道包 ``intel/lu`` 不导入 st、mt（泳道间导入登记制，
``pool_contract.md`` §0）。口径按 SPEC §5.1「只认上市公司公告，同 mt 收窄后的监管闸」：取数走
``st.regulatory.regulatory_documents``（只认公告、补扫晚入库），分档走 mt 的
``regulatory_severity``，只有判 ``exit`` 的才剔除（复核档不拦）。依赖 ``batch_registry`` 的符号一律
函数内导入，避环；业务全部委托 ``lu.scan.run_lu_scan``，无下单路径。
"""

from __future__ import annotations

import datetime as _dt
from typing import Any


def lu_regulatory_exits(st: Any, biz_date: _dt.date, codes: set[str]) -> list[dict[str, Any]]:
    """候选码中按 mt 监管闸分档为 ``exit`` 的公告行（``code`` 必填）。

    入库水位取信号日零点：周末发布、当日盘后才入库的立案告知书同样补扫（mt 独审 B1 先例）。
    """
    from my_trader_pkg.intel.mt.daily_exit import regulatory_severity
    from my_trader_pkg.intel.st.regulatory import regulatory_documents

    return [
        hit
        for hit in regulatory_documents(st, biz_date, codes, ingested_after=biz_date.isoformat())
        if regulatory_severity(str(hit.get("title") or ""), str(hit.get("snippet") or "")) == "exit"
    ]


def _h_lu_scan(ctx: Any) -> Any:
    """打板泳道初筛日批 (SPEC 20261218 §8, P1)：结算 + 板位表 + 三族初筛池。"""
    from my_trader_pkg.intel.batch_registry import _day, _result
    from my_trader_pkg.intel.lu.scan import run_lu_scan

    r = run_lu_scan(
        ctx.cfg,
        today=_day(ctx),
        market_input_pack=ctx.market_input_pack,
        regulatory=lu_regulatory_exits,
    )
    return _result("lu_scan", r)


__all__ = ["_h_lu_scan", "lu_regulatory_exits"]
