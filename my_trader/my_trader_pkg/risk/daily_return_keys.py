"""日收益口径键与样本保留上限 (自 daily_return_writer 抽出)。

抽取背景 (2026-09-29): daily_return_writer.py 越过 1000 行棘轮上限, 把「组合口径键 +
样本保留上限」这一簇逐字搬迁到此, 语义零改动; daily_return_writer 侧保留
同名再导出 (from my_trader_pkg.risk.daily_return_writer import ... 入口不变)。
"""

from __future__ import annotations


# 组合级聚合口径前缀（U2 裁决）。**仅组合级展示，禁作 query_correlation 标的匹配。**
PORTFOLIO_INSTRUMENT_PREFIX = "__portfolio__."

# 单标的日收益样本保留上限（与 ``PositionStore.record_daily_return`` 默认一致）。
DEFAULT_MAX_LEN = 260

# 「确定性数据缺口」类日结不可用原因（2026-12-07 审计；自 daily_return_writer 抽出，
# 守住 python_large_files 行数预算）：补算已绑定但输入确实缺失/丢失，重试不会改变结果
# ⇒ 调用方（DailyLossGuard 热路径）可对这类失败做退避节流；其余原因（日历不可确认、
# 权威源不可用、快照写失败、异常）保持每次重试语义。
UNAVAILABLE_NAV_BINDING_MISSING = "已接受日结任务没有对应的可信绑定NAV输入"
UNAVAILABLE_NAV_LOST = "已接受日结任务绑定NAV已丢失或发生变化"
UNAVAILABLE_RECORD_SKIPPED = "已接受日结任务未提交收益或首日基线"
DATA_GAP_UNAVAILABLE_REASONS: frozenset[str] = frozenset(
    {
        UNAVAILABLE_NAV_BINDING_MISSING,
        UNAVAILABLE_NAV_LOST,
        UNAVAILABLE_RECORD_SKIPPED,
    }
)


def portfolio_instrument_id(account_id: str) -> str:
    """组合口径键：``__portfolio__.{account_id}``。

    U2 裁决：这是**内部组合聚合口径，仅供 IPC / 风控报告的组合级展示**；
    **禁止**把它作为 ``query_correlation`` 的标的匹配来源——相关性查询必须
    按真实持仓 code 逐标的取序列（``PositionStore`` 已按 ``instrument_id`` 隔离）。
    """
    return f"{PORTFOLIO_INSTRUMENT_PREFIX}{account_id}"
