"""ms 周批 (trend/review/validate) 入口: 运行期前置 + 委托业务批 (AUD-20261211 D-01).

从 ``batch_registry`` 拆出以守 1000 行硬阈值; 依赖 ``batch_registry`` 的符号一律函数内导入, 避环。
"""

from __future__ import annotations

import logging
from typing import Any

logger = logging.getLogger(__name__)


def ms_scan_unpublished(ctx: Any, batch: str) -> Any:
    """周五 ms_trend/ms_review/ms_validate 对当日 ms_scan 的运行期前置 (toml 只声明依赖)。

    业务日 D 无 ms_scan active generation → ``ok=False`` + ``preserve_previous``, 不写库。
    只约束自动路径 (无 ``--date``): 显式 ``--date`` 是历史回放/补跑, 视为人工确认
    (与 ``run_ms_trend`` 对显式 ``today`` 的豁免同口径)。库缺失/不可读按未发布处理。
    已发布返回 ``None``。
    """
    if getattr(ctx.args, "date", None):
        return None
    from my_trader_pkg.common.tz_utils import now_cn
    from my_trader_pkg.intel.batch_registry import BatchResult
    from my_trader_pkg.intel.source_registry import business_day
    from my_trader_pkg.intel.store import IntelStore

    from my_trader_pkg.intel.trading_day_gate import is_trading_day_for_gate

    day = business_day(None, now=now_cn())
    # 交易日闸把三批登记为「非交易日照跑」; 休市日本无 ms_scan generation, 前置放行。
    if not is_trading_day_for_gate(day):
        return None
    published = False
    try:
        st = IntelStore.open_read_only(ctx.cfg.db_path)
        try:
            published = st.ms_active_generation(day) is not None
        finally:
            st.close()
    except Exception as exc:
        logger.warning("%s 前置检查读库失败, 按 ms_scan 未发布处理: %r", batch, exc)
    if published:
        return None
    return BatchResult(
        batch,
        ok=False,
        degraded=False,
        message=f"{batch} 跳过: 当日 ms_scan 未发布 (业务日 {day.isoformat()} 无 active generation)",
        stats={
            "business_day": day.isoformat(),
            "blocked": "ms_scan_unpublished",
            "preserve_previous": True,
            "executable_set": [],
        },
    )


def _weekly(ctx: Any, batch: str, runner: Any) -> Any:
    from my_trader_pkg.intel import batch_registry as br

    if (blocked := ms_scan_unpublished(ctx, batch)) is not None:
        return blocked
    return br._result(batch, runner(ctx.cfg, today=br._day(ctx)))


def _h_ms_trend(ctx: Any) -> Any:
    """中短线池引擎 B 趋势加速周批 (SPEC 20260909 §7.3, P2)。"""
    from my_trader_pkg.intel.ms.trend_engine import run_ms_trend

    return _weekly(ctx, "ms_trend", run_ms_trend)


def _h_ms_review(ctx: Any) -> Any:
    """中短线池 DSH 五维快评周批 (SPEC 20260909 §7.3, P3); 批后 AI 入核心池签署 (2026-12-18)。"""
    from my_trader_pkg.intel.ms.ai_core_sign import with_core_sign
    from my_trader_pkg.intel.ms.review import run_ms_review

    return _weekly(ctx, "ms_review", with_core_sign(run_ms_review))


def _h_ms_validate(ctx: Any) -> Any:
    """中短线池验证周批 (SPEC 20260909 §10.1, P4)。"""
    from my_trader_pkg.intel.ms.validate import run_ms_validate

    return _weekly(ctx, "ms_validate", run_ms_validate)
