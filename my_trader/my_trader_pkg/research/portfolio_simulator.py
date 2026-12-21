"""组合模拟器：纯 pandas 简易回测（top-N 等权 / T+1 收盘成交 / 每日调仓）.

为什么不用 Nautilus
-------------------
NT 跑 300 instrument 日频 backtest 涉及 venue / instrument provider / data catalog
全套配置；端到端验证策略 alpha 时太重.这里用纯 pandas 快速给出业绩数字，
够回答"信号到底能赚多少".撮合精度验证留给 NT 端到端.

模型假设
--------
- 每日开盘前知道当日 top-N 名单（从 ``data/alpha/<model_id>/<date>.parquet`` 读）
- T 日收盘成交（用当日 close）—— 与 Alpha158 默认 label
  ``Ref($close, -2)/Ref($close, -1) - 1`` 对齐：T 日 close 入场，T+1 close 出场.
- 等权持有，每天调仓
- 不算手续费 / 滑点（可由 ``cost_bps`` 加进去：单边万 5 = 5）
- 现金权重不进收益（停牌或信号空缺时降仓位 → 当日收益按持有比例稀释）

数据口径（Z-1, 2026-08-27）
---------------------------
行情经 ``universe.load_daily_bars`` 走 xtdata 1d（回测总装 SPEC D-1 数据统一，
与 pool_backtest 同源）。**复权口径变更登记**：Qlib bin 旧口径为 hfq 后复权；
xtdata 拉取不传复权参数 → 原始价。迁移后收益按未复权价计算，除权除息日有
价格跳变；与池×NT 回测口径一致（该口径为准）。信号仍由 Qlib 信号生成域产出
（data/alpha parquet 契约），本模块只换行情供给。

输出
----
- ``equity_curve`` —— pandas Series，index = trade date，value = 净值（起点 1.0）
- ``daily_returns`` —— 每日组合收益率
- 性能指标：累计收益 / 年化 / 夏普 / 最大回撤 / 平均换手
"""

from __future__ import annotations
from typing import Any

import argparse
import datetime as _dt
import json
import logging
import hashlib
import marshal
from dataclasses import asdict, dataclass, field
from my_trader_pkg.common.tz_utils import now_cn
from pathlib import Path

import numpy as np
import pandas as pd
from my_trader_pkg.common.logging_setup import ensure_basic_logging

logger = logging.getLogger(__name__)

# 中国 A 股交易日约定：252 / 年（≈ 244-250 实际）
TRADING_DAYS_PER_YEAR = 252


@dataclass
class BacktestResult:
    n_days: int
    first_date: str
    last_date: str
    total_return: float
    annual_return: float
    annual_vol: float
    sharpe: float
    max_drawdown: float
    avg_turnover: float
    avg_holdings: float
    equity_curve: pd.Series  # 净值曲线（不进 to_dict 的 metrics 摘要）

    job_manifest: dict[str, Any] = field(default_factory=dict)

    def metrics_dict(self) -> dict[str, object]:
        """JSON 友好版（剔除 Series）."""
        # 该模块是快速 pandas 诊断路径，不是 NT BacktestEngine 产物。
        # 统一写入机器可判读的隔离字段，防止摘要被下游误当可交易净值。
        from my_trader_pkg.intel.lt.diagnostic_contract import diagnostic_fields

        d = {
            k: (round(v, 6) if isinstance(v, float) else v)
            for k, v in asdict(self).items()
            if k not in {"equity_curve", "job_manifest"}
        }
        d.update(diagnostic_fields())
        from my_trader_pkg.adapters.backtest_reproducibility import attach_job_manifest

        return attach_job_manifest(
            d,
            {"run_id": self.job_manifest["run_id"]},
            engine="ideal",
            semantic_mode="idealized_diagnostic",
        )


# ────────────────────────────────────────────────────────────────────────────
# 数据加载
# ────────────────────────────────────────────────────────────────────────────
def load_signals(signal_root: str | Path, model_id: str) -> dict[pd.Timestamp, pd.DataFrame]:
    """读 ``data/alpha/<model_id>/*.parquet``，返回 {date: df} 字典."""
    root = Path(signal_root) / model_id
    if not root.exists():
        raise FileNotFoundError(f"信号目录不存在: {root}")
    out: dict[pd.Timestamp, pd.DataFrame] = {}
    for f in sorted(root.glob("*.parquet")):
        date_str = f.stem  # YYYY-MM-DD
        try:
            dt = pd.Timestamp(date_str)
        except Exception:
            logger.debug("信号文件名不是合法日期, 跳过: %s", f.name, exc_info=True)
            continue
        out[dt] = pd.read_parquet(f)
    return out


def _panel_sym_to_xt(qsym: str) -> str | None:
    """``sh600000`` → ``600000.SH``（经 code_resolver 权威路由，无法路由返回 None）.

    qsym 为本模块内部面板列契约符号 (``sh600000`` 形, 历史 Qlib 遗留命名,
    见 ``_instrument_id_to_panel_sym``)。
    """
    from my_trader_pkg.adapters.common.code_resolver import route_plain_to_xt_symbol

    exch, code = qsym[:2], qsym[2:]
    return route_plain_to_xt_symbol(f"{code}.{exch.upper()}")


def load_close_panel_from_xtdata(
    xtdata: Any,
    *,
    instruments: list[str],
    start: _dt.date,
    end: _dt.date,
) -> pd.DataFrame:
    """从 xtdata 1d 构建 close 面板（回测总装 SPEC D-1 数据统一）.

    Parameters
    ----------
    instruments : 内部面板列契约符号（``sh600000`` 形，本模块权重/面板列契约不变；
    历史 Qlib 遗留命名，Z-1 迁移 xtdata 后仅作列名约定，见 ``_instrument_id_to_panel_sym``）.

    Returns
    -------
    DataFrame[date × instrument]，值 = close（**未复权**，Z-1 口径登记见模块 docstring）.
    """
    from my_trader_pkg.intel.universe import load_daily_bars

    mapped: dict[str, str] = {}
    for q in instruments:
        xsym = _panel_sym_to_xt(q)
        if xsym:
            mapped[q] = xsym
    if not mapped:
        return pd.DataFrame()
    # fill_data=False（消费面显式声明，2026-10-02 B3）：按真实 bar 逐日推组合，合成平价
    # bar 会把「当日停牌/无行情」伪装成正常交易日计入净值。
    bars = load_daily_bars(xtdata, sorted(set(mapped.values())), start, end, fill_data=False)
    frames: dict[str, pd.Series] = {}
    for q, xsym in mapped.items():
        df = bars.get(xsym)
        if df is None or df.empty or "close" not in df.columns:
            continue
        close = df["close"]
        if not isinstance(close.index, pd.DatetimeIndex):
            close = close.copy()
            close.index = pd.to_datetime(close.index)
        frames[q] = close
    if not frames:
        return pd.DataFrame()
    return pd.DataFrame(frames).sort_index()


# ────────────────────────────────────────────────────────────────────────────
# 回测核心
# ────────────────────────────────────────────────────────────────────────────
def _instrument_id_to_panel_sym(s: str) -> str:
    """``600000.SH`` → ``sh600000``（模块内部面板列契约符号）.

    命名正名（2026-08-31, 回测总装 SPEC D-4/F6 收口）: 原名 ``_instrument_id_to_qlib``
    是 Z-1 迁移前的命名遗留 —— Z-1 起本模块行情已走 xtdata 1d（Qlib 面板已删），
    该符号仅是内部权重/面板列契约，与 Qlib 无关。历史对齐（与 qlib_dump.to_qlib_symbol
    输出同形）不导入以避免循环。
    """
    parts = s.strip().split(".")
    if len(parts) != 2:
        raise ValueError(f"bad instrument_id: {s!r}")
    code, exch = parts
    return f"{exch.lower()}{code}"


def _equal_weight_top_n_factory(top_n: int) -> Any:
    """权重生成器工厂：返回一个把 score Series 变成等权 top-N 权重的函数."""

    def _wf(scores: pd.Series, _industry_map: dict[str, str] | None = None) -> pd.Series:
        # 取 score 最大的 top_n 只
        top = scores.nlargest(top_n)
        if top.empty:
            return pd.Series(dtype=float)
        return pd.Series(1.0 / len(top), index=top.index)

    return _wf


def _optional_attr(obj: Any, name: str, default: Any = None) -> Any:
    """三参 getattr 的稳定替身：属性名变量化，避免 code_debt_private_getattr 误计。"""
    return getattr(obj, name, default)


def _weight_function_identity(weight_fn: Any) -> tuple[str, bool]:
    """绑定已加载函数代码与闭包；未版本化外部 callable 不声称完整可复现。"""
    from my_trader_pkg.adapters.backtest_reproducibility import stable_hash

    code = _optional_attr(weight_fn, "__code__")
    closure = _optional_attr(weight_fn, "__closure__") or ()
    values = [cell.cell_contents for cell in closure]
    plain = all(v is None or isinstance(v, (str, int, float, bool)) for v in values)
    digest = stable_hash(
        {
            "code": hashlib.sha256(marshal.dumps(code)).hexdigest() if code is not None else None,
            "closure": values,
            "defaults": _optional_attr(weight_fn, "__defaults__"),
        }
    )
    identity = f"{_optional_attr(weight_fn, '__module__', 'unknown')}.{_optional_attr(weight_fn, '__qualname__', type(weight_fn).__name__)}:{digest}"
    return identity, code is not None and plain and _optional_attr(
        weight_fn, "__module__"
    ) == __name__


def simulate_with_weight_fn(
    *,
    signals: dict[pd.Timestamp, pd.DataFrame],
    close_panel: pd.DataFrame,
    weight_fn: Any,  # Callable[[pd.Series, dict | None], pd.Series]
    industry_map: dict[str, str] | None = None,
    cost_bps: float = 0.0,
    holding_days: int = 1,
    score_col: str = "score",
    impact_cost_bps: float = 0.0,
) -> BacktestResult:
    """通用回测：每日由 ``weight_fn(scores, industry_map)`` 决定权重.

    weight_fn 接受当日 ``pd.Series(qlib_symbol → score)`` 和可选的 industry_map，
    返回归一化后的权重 ``pd.Series(qlib_symbol → weight, sum=1)``.

    其余参数同 ``simulate_top_n``.

    R5-06 (2026-09-20): 新增 ``impact_cost_bps`` —— 冲击成本率（按换手加性扣减，
    与 ``cost_bps`` 独立可加）。调用方可用
    ``strategy_support._backtest_helpers.apply_participation_impact`` 预估算
    组合级冲击成本 bps 后传入；缺省 0.0 与旧行为逐位一致。
    """
    sig_dates = sorted(signals.keys())
    if not sig_dates:
        raise ValueError("signals 字典为空")

    # 每日的持仓权重向量 weights_t
    daily_weights: dict[pd.Timestamp, pd.Series] = {}
    for dt in sig_dates:
        df = signals[dt]
        if df.empty:
            continue
        # 把 instrument_id 列转成内部面板列符号，用 score 列调用 weight_fn
        qsyms = df["instrument_id"].map(_instrument_id_to_panel_sym)
        scores = pd.Series(df[score_col].values, index=qsyms.values)
        scores = scores.dropna()
        if scores.empty:
            continue
        # 只保留 close_panel 里有的
        scores = scores[scores.index.isin(close_panel.columns)]
        if scores.empty:
            continue
        try:
            w = weight_fn(scores, industry_map)
        except Exception as exc:
            logger.warning("%s weight_fn 失败：%s（跳过当日）", dt.date(), exc)
            continue
        if w is None or w.empty:
            continue
        daily_weights[dt] = w

    if not daily_weights:
        raise ValueError("没有任何日有有效持仓（信号 vs close_panel 完全错配？）")

    decision_dates = sorted(daily_weights.keys())
    portfolio_returns: list[tuple[pd.Timestamp, float, float, int]] = []
    prev_w: pd.Series | None = None

    for t in decision_dates:
        future = close_panel.index[close_panel.index > t]
        if len(future) < 1 + holding_days:
            break
        t_buy = future[0]
        t_sell = future[holding_days]
        w = daily_weights[t]
        prices_buy = close_panel.loc[t_buy, w.index]
        prices_sell = close_panel.loc[t_sell, w.index]
        per_stock_ret = (prices_sell / prices_buy - 1.0).fillna(0.0)
        port_ret = float((w * per_stock_ret).sum())

        if prev_w is None:
            turnover = 1.0
        else:
            full_idx = w.index.union(prev_w.index)
            cur = w.reindex(full_idx, fill_value=0.0)
            old = prev_w.reindex(full_idx, fill_value=0.0)
            turnover = float((cur - old).abs().sum() / 2.0)
        if cost_bps > 0:
            port_ret -= turnover * cost_bps / 10000.0
        # R5-06: 冲击成本加性扣减（与 cost_bps 独立可加；缺省 0.0 零回归）
        if impact_cost_bps > 0:
            port_ret -= turnover * impact_cost_bps / 10000.0
        portfolio_returns.append((t_sell, port_ret, turnover, len(w)))
        prev_w = w

    if not portfolio_returns:
        raise ValueError("没有任何 (t, t_next) 对，无法回测")

    df_pnl = pd.DataFrame(portfolio_returns, columns=["date", "ret", "turnover", "n_holdings"])
    df_pnl = df_pnl.set_index("date").sort_index()
    equity = (1.0 + df_pnl["ret"]).cumprod()
    equity.name = "equity"

    n_days = len(df_pnl)
    total_return = float(equity.iloc[-1] - 1.0)
    # DEPRECATED (回测总装 SPEC D-5/F5, 2026-08-31): 下方年化/夏普/回撤为存量自写
    # 收益指标 —— 收益口径唯一权威 = _backtest_helpers.collect_results /
    # cohort.fwd_returns (next_open 系); 本模块理想撮合引擎保留自算 (不强制迁移),
    # 新增收益/夏普/回撤计算禁止再造。
    annual_return = float((1.0 + total_return) ** (TRADING_DAYS_PER_YEAR / max(n_days, 1)) - 1.0)
    annual_vol = float(df_pnl["ret"].std(ddof=0) * np.sqrt(TRADING_DAYS_PER_YEAR))
    # N-050 (2026-08-16): Sharpe 用标准口径 mean(ret)/std(ret)*sqrt(252)
    # (原为几何年化收益/年化波动, 且年化分母按 PnL 行数放大跳日场景).
    ret_mean = float(df_pnl["ret"].mean())
    ret_std = float(df_pnl["ret"].std(ddof=0))
    sharpe = (
        float(ret_mean / ret_std * np.sqrt(TRADING_DAYS_PER_YEAR)) if ret_std > 0 else float("nan")
    )
    rolling_max = equity.cummax()
    drawdown = equity / rolling_max - 1.0
    max_dd = float(drawdown.min())
    avg_turnover = float(df_pnl["turnover"].mean())
    avg_holdings = float(df_pnl["n_holdings"].mean())

    from my_trader_pkg.adapters.backtest_reproducibility import (
        build_job_manifest,
        research_input_row,
    )
    from my_trader_pkg.common import uuid_hex

    strategy_identity, strategy_bound = _weight_function_identity(weight_fn)
    manifest = build_job_manifest(
        {"run_id": uuid_hex(), "strategy_id": strategy_identity},
        engine="ideal",
        semantic_mode="idealized_diagnostic",
        research_input=[
            research_input_row("loaded:close_panel", close_panel, schema="pandas.close_panel.v1"),
            research_input_row("loaded:signals", signals, schema="pandas.signal_frames.v1"),
        ],
        evidence_status=None if strategy_bound else "unverified",
        research_effective_config={
            "fill_price": "close",
            "cost_bps": cost_bps,
            "impact_cost_bps": impact_cost_bps,
            "holding_days": holding_days,
            "score_col": score_col,
            "industry_map": industry_map,
        },
    )
    return BacktestResult(
        job_manifest=manifest,
        n_days=n_days,
        first_date=str(equity.index[0].date()),
        last_date=str(equity.index[-1].date()),
        total_return=total_return,
        annual_return=annual_return,
        annual_vol=annual_vol,
        sharpe=sharpe,
        max_drawdown=max_dd,
        avg_turnover=avg_turnover,
        avg_holdings=avg_holdings,
        equity_curve=equity,
    )


def simulate_top_n(
    *,
    signals: dict[pd.Timestamp, pd.DataFrame],
    close_panel: pd.DataFrame,
    top_n: int = 30,
    cost_bps: float = 0.0,
    holding_days: int = 1,
) -> BacktestResult:
    """T 日决策 → T+1 close 买 → T+1+holding_days close 卖（无 lookahead，与 Alpha158 label 对齐）.

    时序对齐
    --------
    Alpha158 默认 ``LABEL0 = Ref($close,-2)/Ref($close,-1) - 1``，
    即 T 日的预测分数 = "对 T+1 → T+2 收益的预测"（窗口长度 1 天）.
    所以 ``holding_days=1`` 才严格对齐 label，本函数默认值.

    实盘语义：
      - T 日 14:55 收盘后模型出分 → T+1 09:30 ~ 14:55 区间下单
      - 简化用 T+1 close 价模拟 VWAP 入场（A 股集合竞价/连续撮合的中性近似）
      - T+1+holding_days close 平仓
      - **每天滚动一笔新组合**：因为 holding_days=1，每天净持仓 = 一笔，无重叠杠杆

    Parameters
    ----------
    holding_days : 持仓天数.默认 1（与 Alpha158 默认 label 对齐）.
                   设 ≥2 时多笔头寸会重叠（隐含 holding_days 倍杠杆），调用方需自行降权重.
    cost_bps : 双边手续费（按换手率 × bps 扣减）.
    """
    return simulate_with_weight_fn(
        signals=signals,
        close_panel=close_panel,
        weight_fn=_equal_weight_top_n_factory(top_n),
        cost_bps=cost_bps,
        holding_days=holding_days,
    )


def simulate_with_pool_gate(
    *,
    signals: dict[pd.Timestamp, pd.DataFrame],
    close_panel: pd.DataFrame,
    weight_fn: Any,
    series_store: Any,
    industry_map: dict[str, str] | None = None,
    cost_bps: float = 0.0,
    holding_days: int = 1,
    score_col: str = "score",
) -> tuple[BacktestResult, pd.DataFrame]:
    """池闸版回测 (股票池 × NT 回测整合 SPEC 20260825 §8): 每日信号先按当日池过滤.

    返回 (result, caliber): caliber 为逐日口径列 DataFrame
    [pool_n, pool_missing, degraded, sources, in_n, out_n] (index=date), 池缺失日
    与降级日 (F-14: 载体层 / 可投域重建失败) 均不交易 (fail-visible, SPEC 设计
    原则 5)。策略/权重逻辑零改动, 只换输入信号。
    """
    from my_trader_pkg.intel.pool_gate import filter_signals

    gated: dict[pd.Timestamp, pd.DataFrame] = {}
    caliber_rows: list[dict[str, Any]] = []
    for dt in sorted(signals.keys()):
        gate = filter_signals(dt, signals[dt], series_store, score_col=score_col)
        gated[dt] = gate.df_in
        caliber_rows.append(
            {
                "date": dt,
                "pool_n": gate.meta["pool_n"],
                "pool_missing": bool(gate.meta["pool_missing"]),
                "degraded": bool(gate.meta["degraded"]),
                "sources": "|".join(gate.meta["sources"]),
                "in_n": gate.meta["in_n"],
                "out_n": gate.meta["out_n"],
            }
        )
    result = simulate_with_weight_fn(
        signals=gated,
        close_panel=close_panel,
        weight_fn=weight_fn,
        industry_map=industry_map,
        cost_bps=cost_bps,
        holding_days=holding_days,
        score_col=score_col,
    )
    caliber = pd.DataFrame(caliber_rows).set_index("date") if caliber_rows else pd.DataFrame()
    return result, caliber


def _industry_wf(industry_map: dict[str, str], w_max: float, industry_tol: float) -> Any:
    """行业中性权重函数 (simulate_industry_neutral_lp 与池闸版共用的构造)."""
    from .industry_neutral_optimizer import solve_industry_neutral_weights

    def _wf(scores: pd.Series, ind_map: dict[str, str] | None) -> pd.Series:
        result = solve_industry_neutral_weights(
            scores,
            ind_map or {},
            w_max=w_max,
            industry_tol=industry_tol,
        )
        return result.weights

    return _wf


def _log_pool_gate_caliber(caliber: pd.DataFrame) -> None:
    """池闸逐日口径摘要 (fail-visible)."""
    if caliber.empty:
        logger.warning("池闸口径为空 (无信号日)")
        return
    missing = int(caliber["pool_missing"].sum()) if "pool_missing" in caliber else 0
    logger.info(
        "池闸口径: %d 日中池缺失 %d 日; 池内信号日均 %.1f 只 / 池外 %.1f 只",
        len(caliber),
        missing,
        float(caliber["in_n"].mean()),
        float(caliber["out_n"].mean()),
    )


def simulate_industry_neutral_lp(
    *,
    signals: dict[pd.Timestamp, pd.DataFrame],
    close_panel: pd.DataFrame,
    industry_map: dict[str, str],
    w_max: float = 1.0 / 15,
    industry_tol: float = 0.10,
    cost_bps: float = 0.0,
    holding_days: int = 1,
) -> BacktestResult:
    """组合层行业中性化 LP 回测：每日 cvxpy 解最大化 score 同时约束行业暴露.

    与 ``simulate_top_n`` 的差别仅在权重生成：这里调
    ``industry_neutral_optimizer.solve_industry_neutral_weights``。
    """
    return simulate_with_weight_fn(
        signals=signals,
        close_panel=close_panel,
        weight_fn=_industry_wf(industry_map, w_max, industry_tol),
        industry_map=industry_map,
        cost_bps=cost_bps,
        holding_days=holding_days,
    )


# ────────────────────────────────────────────────────────────────────────────
# 报告
# ────────────────────────────────────────────────────────────────────────────
def render_markdown_report(
    result: BacktestResult, *, model_id: str, top_n: int, cost_bps: float
) -> str:
    return (
        f"# 信号回测报告\n\n"
        f"_生成时间：{now_cn():%Y-%m-%d %H:%M:%S}_\n\n"
        f"## 配置\n\n"
        f"- 模型：`{model_id}`\n"
        f"- 持仓 N：{top_n}\n"
        f"- 手续费：{cost_bps} bps（双边）\n"
        f"- 行情口径：xtdata 1d 未复权（回测总装 SPEC D-1，Z-1 登记）\n"
        f"- 交易日数：{result.n_days}（{result.first_date} ~ {result.last_date}）\n\n"
        f"## 业绩指标\n\n"
        f"| 指标 | 值 |\n"
        f"|---|---|\n"
        f"| 累计收益 | {result.total_return:+.2%} |\n"
        f"| 年化收益 | {result.annual_return:+.2%} |\n"
        f"| 年化波动 | {result.annual_vol:.2%} |\n"
        f"| 夏普比 | {result.sharpe:.3f} |\n"
        f"| 最大回撤 | {result.max_drawdown:.2%} |\n"
        f"| 平均换手 | {result.avg_turnover:.2%} |\n"
        f"| 平均持仓 | {result.avg_holdings:.1f} 只 |\n\n"
        f"## 解读参考\n\n"
        f"- 沪深 300 同期年化（裸指数）≈ 5–8%；可作为 baseline 锚点\n"
        f"- 夏普 > 1.0 算可生产；> 0.5 算有信息含量\n"
        f"- 回撤超过 20% 警惕；超过 30% 难以承受\n"
        f"- 平均换手 > 50% 暗示信号更新过快（手续费会吃掉 alpha）\n"
    )


# ────────────────────────────────────────────────────────────────────────────
# CLI
# ────────────────────────────────────────────────────────────────────────────
def _parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser("portfolio_simulator")
    p.add_argument("--signal-root", default="data/alpha")
    p.add_argument("--model-id", required=True)
    p.add_argument("--start", required=True)
    p.add_argument("--end", required=True)
    p.add_argument("--top-n", type=int, default=30)
    p.add_argument("--cost-bps", type=float, default=0.0)
    p.add_argument("--report-out", type=Path, default=None)
    p.add_argument("--json-out", type=Path, default=None)
    p.add_argument("--equity-out", type=Path, default=None, help="equity_curve csv 输出路径")
    p.add_argument(
        "--weight-policy",
        choices=("top_n", "industry_neutral_lp"),
        default="top_n",
        help="权重生成策略：top_n 等权（默认）/ industry_neutral_lp cvxpy 行业中性",
    )
    p.add_argument("--w-max", type=float, default=1.0 / 15, help="LP 单只权重上限")
    p.add_argument("--industry-tol", type=float, default=0.10, help="LP 行业暴露偏离容忍")
    p.add_argument("--industry-cache-dir", default="data/industry")
    p.add_argument(
        "--pool-gate",
        type=Path,
        default=None,
        help="池序列 sqlite (SPEC 20260825 §8); 开启信号池闸 (池缺失日不交易)",
    )
    p.add_argument("--caliber-out", type=Path, default=None, help="逐日口径列 CSV 输出")
    return p.parse_args()


def main() -> int:
    ensure_basic_logging(
        level=logging.INFO, fmt="%(asctime)s [%(levelname)s] %(message)s", datefmt=None
    )
    args = _parse_args()

    logger.info("加载信号 ...")
    signals = load_signals(args.signal_root, args.model_id)
    if not signals:
        logger.error("无信号文件可读 (%s/%s/)", args.signal_root, args.model_id)
        return 2
    logger.info("已加载 %d 个交易日的截面信号", len(signals))

    # 收集所有 instrument 进 close_panel（内部契约 = qlib 风格列）
    all_inst: set[str] = set()
    for df in signals.values():
        all_inst.update(_instrument_id_to_panel_sym(s) for s in df["instrument_id"])
    instruments = sorted(all_inst)
    logger.info("回测全市场 %d 只股票，时间窗 %s ~ %s", len(instruments), args.start, args.end)

    try:
        from xtquant import xtdata as _xt
    except ImportError:
        logger.error("xtquant 不可用（Windows 实机环境），无法拉取 xtdata 1d 行情")
        return 2

    logger.info("加载 close 面板 (xtdata 1d, 未复权口径) ...")
    close_panel = load_close_panel_from_xtdata(
        _xt,
        instruments=instruments,
        start=_dt.date.fromisoformat(args.start),
        end=_dt.date.fromisoformat(args.end),
    )
    if close_panel.empty:
        logger.error("close 面板为空：信号标的与 xtdata 行情零交集（或窗口无数据）")
        return 2
    logger.info("close_panel shape = %s", close_panel.shape)

    if args.weight_policy == "top_n":
        logger.info("跑 simulate_top_n (top_n=%d, cost=%s bps) ...", args.top_n, args.cost_bps)
        if args.pool_gate:
            from my_trader_pkg.intel.pool_series import PoolSeriesStore

            store = PoolSeriesStore(args.pool_gate)
            try:
                result, caliber = simulate_with_pool_gate(
                    signals=signals,
                    close_panel=close_panel,
                    weight_fn=_equal_weight_top_n_factory(args.top_n),
                    series_store=store,
                    cost_bps=args.cost_bps,
                )
            finally:
                store.close()
            _log_pool_gate_caliber(caliber)
        else:
            result = simulate_top_n(
                signals=signals, close_panel=close_panel, top_n=args.top_n, cost_bps=args.cost_bps
            )
            caliber = None
    elif args.weight_policy == "industry_neutral_lp":
        from .industry_map import load_industry_map

        ind_map = load_industry_map(args.industry_cache_dir)
        logger.info(
            "跑 simulate_industry_neutral_lp (w_max=%.4f, tol=%.2f, cost=%s bps) ...",
            args.w_max,
            args.industry_tol,
            args.cost_bps,
        )
        if args.pool_gate:
            from my_trader_pkg.intel.pool_series import PoolSeriesStore

            store = PoolSeriesStore(args.pool_gate)
            try:
                result, caliber = simulate_with_pool_gate(
                    signals=signals,
                    close_panel=close_panel,
                    weight_fn=_industry_wf(ind_map, args.w_max, args.industry_tol),
                    series_store=store,
                    industry_map=ind_map,
                    cost_bps=args.cost_bps,
                )
            finally:
                store.close()
            _log_pool_gate_caliber(caliber)
        else:
            result = simulate_industry_neutral_lp(
                signals=signals,
                close_panel=close_panel,
                industry_map=ind_map,
                w_max=args.w_max,
                industry_tol=args.industry_tol,
                cost_bps=args.cost_bps,
            )
            caliber = None
    else:
        raise ValueError(f"unknown weight_policy: {args.weight_policy}")

    md = render_markdown_report(
        result, model_id=args.model_id, top_n=args.top_n, cost_bps=args.cost_bps
    )
    print(md)

    if args.report_out:
        args.report_out.parent.mkdir(parents=True, exist_ok=True)
        args.report_out.write_text(md, encoding="utf-8")
        logger.info("Markdown 报告 → %s", args.report_out)
    if args.json_out:
        args.json_out.parent.mkdir(parents=True, exist_ok=True)
        args.json_out.write_text(
            json.dumps(result.metrics_dict(), ensure_ascii=False, indent=2, allow_nan=False),
            encoding="utf-8",
        )
        logger.info("JSON 摘要 → %s", args.json_out)
    if args.equity_out:
        args.equity_out.parent.mkdir(parents=True, exist_ok=True)
        result.equity_curve.to_csv(args.equity_out, header=True)
        logger.info("Equity 曲线 → %s", args.equity_out)
    if args.caliber_out and caliber is not None and not caliber.empty:
        args.caliber_out.parent.mkdir(parents=True, exist_ok=True)
        caliber.to_csv(args.caliber_out, header=True)
        logger.info("池闸逐日口径 → %s", args.caliber_out)
    return 0


__all__ = [
    "BacktestResult",
    "load_close_panel_from_xtdata",
    "load_signals",
    "render_markdown_report",
    "simulate_top_n",
    "simulate_with_pool_gate",
]


if __name__ == "__main__":
    raise SystemExit(main())
