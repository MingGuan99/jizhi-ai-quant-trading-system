"""lt_core 库内写入 (core 层成员同步 + 准入台账), 供同一事务边界提交.

由 :mod:`my_trader_pkg.intel.lt.pools` 下沉 (该文件贴 1000 行棘轮); 语义逐项
沿用原 ``run_lt_core`` 写库段, 只把各写入口改为 ``_commit=False``, 由
``intel.pool_core_commit.commit_with_snapshot`` 与快照文件同一事务提交
(股票池审计 20261124 LM-06)。准入台账的「同票最后状态」读取也在事务内,
读-比-写不被并发批交错。
"""

from __future__ import annotations

import datetime as _dt
import json
from typing import Any, Callable


def lt_core_db_writes(
    st: Any,
    biz_date: _dt.date,
    *,
    ranked: list[dict[str, Any]],
    rebal: dict[str, Any],
    gate_rejects: dict[str, str],
    prev_core: set[str],
    retained: set[str],
    seasonal_reason: str,
    skip: bool = False,
) -> Callable[[], None]:
    """返回在调用方事务内执行的写库闭包 (不自行提交).

    ``skip=True`` (历史回补) 时返回空操作闭包, 不调用任何 ``st.*`` 写入口;
    历史回补只出建议产物, 不改写当前核心段。
    """

    def _skip_writes() -> None:
        return None

    if skip:
        return _skip_writes

    def _writes() -> None:
        day = biz_date.isoformat()
        # 库内 core 层条目同步 (upsert 新进 / seasonal_review 移除)
        for r in ranked:
            if r["code"] in rebal["entered"]:
                st.lt_pool_upsert(
                    r["code"],
                    "core",
                    hypothesis_id=r.get("hypothesis_id"),
                    entered_at=day,
                    next_review=(biz_date + _dt.timedelta(days=90)).isoformat(),
                    payload={
                        "upside": r["upside"],
                        "sector_id": r["sector_id"],
                        "pe_cap": r.get("pe_cap"),
                        "score_date": r.get("score_date"),
                    },
                    _commit=False,
                )
        for code in rebal["exited"]:
            st.lt_pool_exit(code, "core", seasonal_reason, exited_at=day, _commit=False)
        # 核心建议也进入公共cohort台账；只比较同票最后状态，既不重复记录无变化
        # 重跑，也保留同日 admitted→rejected→admitted 的真实变化。
        previous_decisions = {
            str(row["code"]): (row["decision"], row["reason"], row["payload"])
            for row in st.admission_rows(biz_date, "lt_core")
        }
        ranked_by_code = {r["code"]: r for r in ranked}
        admission = []
        for code in sorted(set(ranked_by_code) | set(gate_rejects) | prev_core):
            if code in retained:
                continue
            admitted = code in rebal["admitted"]
            decision = "admitted" if admitted else "rejected"
            reason = (
                ""
                if admitted
                else gate_rejects.get(code, seasonal_reason if code in prev_core else "buffer_band")
            )
            payload = json.dumps(
                {"suggest_only": True, "score": ranked_by_code.get(code, {}).get("total_score")},
                ensure_ascii=False,
                allow_nan=False,
                sort_keys=True,
            )
            if previous_decisions.get(code) != (decision, reason, payload):
                admission.append((day, "lt_core", code, decision, reason, payload))
        if admission:
            st.log_admissions(admission, _commit=False)

    return _writes


__all__ = ["lt_core_db_writes"]
