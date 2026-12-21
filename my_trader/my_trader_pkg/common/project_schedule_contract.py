"""项目排程清单的合同检查（SCH-04，2026-11-24 股票池深度审计）。

``project_schedule.slot_window`` 是补跑窗口语义的唯一权威；这里只做清单静态检查，
防止配置声明调度器不会兑现的窗口。合同门禁见 ``tests/test_pool_deadline_sch08_20261124.py``。
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import date, datetime, time, timedelta
from typing import Any

#: 跨业务日（业务日 D 的槽在 D+1 09:15 前）可经带原槽认领批复补录的任务白名单。
#: 2026-12-09 用户裁决：只收股票池链、且跨日重跑语义已核的可重跑批；其余任务跨日拒绝。
#: 独立审计 M-1：market_data_sync 的清单观测合同仍是「same-day bounded only」，跨日重跑
#: 语义未逐一核验（且 1m 全市场下载可达 26–39 分钟，08:00 窗口内容易越过 09:15），
#: 故暂不入跨日白名单；仍保留在当日全量补跑白名单内。
CROSS_DAY_TASKS = frozenset(
    {
        "mynautilustrader_intel_afterclose",
        "mynautilustrader_intel_thermometer",
        "mynautilustrader_intel_ms_scan",
        "mynautilustrader_intel_st_scan",
        "mynautilustrader_intel_bc_scan",
        "mynautilustrader_intel_market_state",
        "mynautilustrader_intel_pool_series",
    }
)


def catchup_deadline_policy_violations(tasks: Mapping[str, Mapping[str, Any]]) -> list[str]:
    """SCH-04：声明了调度器不会兑现的补跑截止的任务名（升序）。

    ``slot_window`` 只在 ``catchup="bounded"`` 分支读取 ``catchup_deadline``；其余策略的
    启动截止恒为槽位 + 1 分钟。非 bounded 任务若声明更晚的截止，配置与观测合同里写的
    补跑窗口就是假的（2026-11-24 审计 SCH-04）。判据：非 bounded 任务的
    ``catchup_deadline`` 不得晚于 ``at`` + 1 分钟；无 ``at`` 的分钟/一次性任务只允许占位
    ``00:00``。合同门禁见 ``tests/test_pool_deadline_sch08_20261124.py``。
    """
    violations = []
    for name, spec in tasks.items():
        runtime = spec.get("runtime") if isinstance(spec, Mapping) else None
        if not isinstance(runtime, Mapping) or not runtime.get("catchup_deadline"):
            continue
        if runtime.get("catchup", "never") == "bounded":
            continue
        declared = time.fromisoformat(str(runtime["catchup_deadline"]))
        at = spec.get("at")
        if not at:
            if declared != time.min:
                violations.append(name)
            continue
        effective = datetime.combine(date.min, time.fromisoformat(str(at))) + timedelta(minutes=1)
        if datetime.combine(date.min, declared) > effective:
            violations.append(name)
    return sorted(violations)
