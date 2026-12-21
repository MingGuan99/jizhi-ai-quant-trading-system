"""模型在线性能监控 —— 预测 vs 实现 · 衰减检测 · 冠军/挑战者判据

定位
----
在 Qlib 深度集成中，本模块补全了"信号发出后到底赚不赚钱"的反馈回路：

::

    信号生产 (daily_alpha)
        → publish → MultiFactorStrategy 下单
        → 次日收盘 → ModelMonitor (本模块) 算已实现 IC
        → 写入 ModelRegistry.signal_quality
        → 衰减检测 → 触发冠军/挑战者评估

两大评估维度
------------

**截面 IC 评估**（学术标准）
    对某日发出的信号截面，算 ``corr(score, next_day_return)``.
    多日取均值 → 已实现 IC（realized IC）.

**PnL 评估**（交易视角）
    按 top-N 信号等权构建虚拟组合，算每日 PnL（bps）.
    累积 PnL 曲线 → Sharpe、最大回撤.

衰减检测
--------
当模型出现以下任一信号时，触发衰减告警：
- 滚动 20 日已实现 IC < 0.01 且持续 > 5 日
- 累积 PnL 从高点回撤 > 30%
- 滚动 20 日 Hit Rate < 0.48

此时应启动冠军/挑战者对比试验.

CLI
::

    # 计算某日（或一段日期）的在线评估
    python -m research.model_monitor eval \\
        --model-id alpha158_lgbm_v1 \\
        --date 2025-06-15 \\
        --provider-uri data/qlib_cn_day

    # 衰减扫描（全量模型）
    python -m research.model_monitor decay-scan \\
        --db data/model_registry.db \\
        --provider-uri data/qlib_cn_day

    # 生成监控报告
    python -m research.model_monitor report \\
        --model-id alpha158_lgbm_v1 \\
        --db data/model_registry.db \\
        --days 60
"""

from __future__ import annotations

import argparse
import json
import logging
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
from my_trader_pkg.common.portfolio_stats import calc_sharpe_ratio
from my_trader_pkg.common.logging_setup import ensure_basic_logging

logger = logging.getLogger(__name__)


# ═══════════════════════════════════════════════════════════════════════════
# 数据模型
# ═══════════════════════════════════════════════════════════════════════════


@dataclass
class DailyEvaluation:
    """单日信号质量评估."""

    trade_date: str
    model_id: str
    n_signals: int
    top_n: int
    realized_ic: float
    realized_rank_ic: float
    hit_rate: float
    long_hit_rate: float
    short_hit_rate: float
    avg_return_bps: float
    pnl_bps: float
    notes: str = ""


@dataclass
class DecayAlert:
    """模型衰减告警."""

    model_id: str
    version_id: str
    alert_type: str
    metric: str
    current_value: float
    threshold: float
    window_days: int
    detected_at: str
    recommendation: str


@dataclass
class MonitorReport:
    """监控报告."""

    model_id: str
    version_id: str
    period_start: str
    period_end: str
    n_days: int
    avg_realized_ic: float
    avg_realized_rank_ic: float
    avg_hit_rate: float
    cumulative_pnl_bps: float
    annualized_sharpe: float
    # UC-AUDIT-08: 存储为小数 [0,1]（如 0.30 表示 30%），字段名 _pct 系历史命名；
    # 渲染处用 :.1% 格式化为百分数，消费方勿按 0-100 百分数解读。
    max_drawdown_pct: float
    rolling_20d_ic_trend: str
    is_decaying: bool
    decay_alerts: list[DecayAlert] = field(default_factory=list)
    generated_at: str = ""
    environment: str = "production"


# ═══════════════════════════════════════════════════════════════════════════
# 核心：单日评估
# ═══════════════════════════════════════════════════════════════════════════


def _load_signal_for_date(
    model_id: str,
    trade_date: str,
    signal_root: str = "data/alpha",
) -> pd.DataFrame:
    """加载某日信号截面."""
    from .signal_publisher import load_signal

    return load_signal(model_id, trade_date, out_root=signal_root)


def _load_next_day_returns(
    instruments: list[str],
    trade_date: str,
    provider_uri: str,
) -> pd.Series:
    """从 Qlib 加载下一日收益率（截面），返回 Series(index=instrument_id, value=return）.

    下一日收益 = close(T+1) / close(T) - 1。日期身份取项目交易日历，
    provider 的稀疏价格行不能证明交易日邻接；缺任一日或下一日未收盘均返回空。
    """
    try:
        from .qlib_dump import to_qlib_symbol
    except ImportError:
        logger.warning("qlib_dump 不可用，无法转符号")
        return pd.Series(dtype=float)

    import qlib
    from qlib.data import D

    qlib.init(provider_uri=str(Path(provider_uri).resolve()), region="cn")

    qlib_symbols = []
    for ins in instruments:
        try:
            qlib_symbols.append(to_qlib_symbol(ins))
        except ValueError:
            logger.debug("标的无法转 qlib 代码跳过: %r", ins, exc_info=True)
            continue

    if not qlib_symbols:
        return pd.Series(dtype=float)

    dt = pd.Timestamp(trade_date)
    from datetime import time

    from my_trader_pkg.common.tz_utils import now_cn
    from my_trader_pkg.market.trading_session import is_trading_day_strict, next_trading_day

    if pd.isna(dt) or dt.tzinfo is not None or dt != dt.normalize():
        logger.warning("信号日期不是无时区日标签: %s，跳过收益评估", trade_date)
        return pd.Series(dtype=float)
    next_date = next_trading_day(dt.date())
    if not is_trading_day_strict(dt.date()) or not is_trading_day_strict(next_date):
        logger.warning("交易日历无法确认 %s 及其下一交易日 %s，跳过收益评估", trade_date, next_date)
        return pd.Series(dtype=float)
    now = now_cn()
    if next_date > now.date() or (next_date == now.date() and now.time() < time(15)):
        logger.info("%s 的下一交易日 %s 尚未收盘，跳过收益评估", trade_date, next_date)
        return pd.Series(dtype=float)
    next_dt = pd.Timestamp(next_date)
    start = dt.strftime("%Y-%m-%d")
    # RSHB-07: T+1 收益窗口 +5 自然日跨春节/国庆 (>=8 个自然日无交易) 时窗口内
    # 只剩 1 个交易日 → len(panel)<2 → 该日评估静默丢弃; 扩到 +15 自然日.
    end = (dt + pd.Timedelta(days=15)).strftime("%Y-%m-%d")

    try:
        close_data = D.features(
            qlib_symbols,
            ["$close"],
            start_time=start,
            end_time=end,
            freq="day",
        )
    except Exception as exc:
        logger.warning("Qlib D.features 失败: %s", exc)
        return pd.Series(dtype=float)

    if close_data.empty:
        return pd.Series(dtype=float)

    try:
        panel = close_data["$close"].unstack(level="instrument")
        dates = pd.DatetimeIndex(pd.to_datetime(panel.index))
        if (
            dates.hasnans
            or dates.tz is not None
            or not dates.is_unique
            or not dates.equals(dates.normalize())
        ):
            logger.warning("Qlib 价格日期标签有歧义，跳过 %s 收益评估", trade_date)
            return pd.Series(dtype=float)
        panel.index = dates
    except (KeyError, TypeError, ValueError) as exc:
        logger.warning("Qlib 价格面板无法唯一对齐日期和股票: %s", exc)
        return pd.Series(dtype=float)

    if dt not in panel.index or next_dt not in panel.index:
        logger.info("Qlib 缺少 %s 或下一交易日 %s 的价格，跳过收益评估", trade_date, next_date)
        return pd.Series(dtype=float)
    columns = panel.columns.intersection(qlib_symbols)
    close_t = pd.to_numeric(panel.loc[dt, columns], errors="coerce")
    close_t1 = pd.to_numeric(panel.loc[next_dt, columns], errors="coerce")
    valid = np.isfinite(close_t) & np.isfinite(close_t1) & (close_t > 0) & (close_t1 > 0)
    if not valid.all():
        logger.info("%s: 剔除 %d 只缺少有限正收盘价的股票", trade_date, int((~valid).sum()))
    with np.errstate(over="ignore", divide="ignore", invalid="ignore"):
        returns = close_t1[valid] / close_t[valid] - 1.0
    returns = returns[np.isfinite(returns)]

    result = pd.Series(dtype=float)
    for qsym, ret in returns.items():
        try:
            from .qlib_dump import from_qlib_symbol

            ext_id = from_qlib_symbol(qsym)
            result[ext_id] = ret
        except ValueError:
            logger.debug("qlib 代码无法还原 ext_id 跳过: %r", qsym, exc_info=True)
            continue

    return result.dropna()


def evaluate_single_day(
    *,
    model_id: str,
    trade_date: str,
    provider_uri: str,
    signal_root: str = "data/alpha",
    top_n: int = 30,
    cost_bps: float = 5.0,
) -> DailyEvaluation | None:
    """评估单日信号质量.

    Returns
    -------
    DailyEvaluation 或 None（信号缺失/数据不足时）.
    """
    df = _load_signal_for_date(model_id, trade_date, signal_root)
    if df.empty:
        logger.info("[%s] %s: 信号为空，跳过评估", model_id, trade_date)
        return None

    instruments = df["instrument_id"].tolist()
    returns = _load_next_day_returns(instruments, trade_date, provider_uri)

    df = df.set_index("instrument_id")
    common = df.index.intersection(returns.index)
    if len(common) < 5:
        logger.info("[%s] %s: 重合股票数 %d < 5，跳过", model_id, trade_date, len(common))
        return None

    scores = df.loc[common, "score"]
    rets = returns.loc[common]

    realized_ic = float(scores.corr(rets)) if len(common) >= 3 else float("nan")
    realized_rank_ic = float(scores.rank().corr(rets.rank())) if len(common) >= 3 else float("nan")

    positive_returns = rets > 0
    # N-013 修复 (2026-08-16): rank 型/全正 score 下 sign(score) 恒 +1,
    # hit_rate 退化为 P(ret>0) = 市场涨跌概率, 与模型质量无关且会误导衰减检测.
    # 此类 score 的 hit_rate/long_hit/short_hit 一律记 None (skip 指标) 而非伪值.
    signed_scores = float(scores.min()) < 0
    if signed_scores:
        hit_rate = float((np.sign(scores) == np.sign(rets)).mean())
        long_hit = (
            float(positive_returns[scores > 0].mean()) if (scores > 0).any() else float("nan")
        )
        short_hit = (
            float((~positive_returns)[scores < 0].mean()) if (scores < 0).any() else float("nan")
        )
    else:
        hit_rate = float("nan")
        long_hit = float("nan")
        short_hit = float("nan")

    avg_return_bps = float(rets.mean() * 10000)

    top_n_actual = min(top_n, len(common))
    top_scores = scores.nlargest(top_n_actual).index
    top_rets = rets.loc[top_scores.intersection(rets.index)]
    pnl_bps = float(top_rets.mean() * 10000) - cost_bps if len(top_rets) > 0 else float("nan")

    return DailyEvaluation(
        trade_date=trade_date,
        model_id=model_id,
        n_signals=len(df),
        top_n=top_n,
        realized_ic=realized_ic,
        realized_rank_ic=realized_rank_ic,
        hit_rate=hit_rate,
        long_hit_rate=long_hit,
        short_hit_rate=short_hit,
        avg_return_bps=avg_return_bps,
        pnl_bps=pnl_bps,
    )


def evaluate_date_range(
    *,
    model_id: str,
    start_date: str,
    end_date: str,
    provider_uri: str,
    signal_root: str = "data/alpha",
    top_n: int = 30,
    save_to_registry: bool = True,
    model_registry_db: str = "data/model_registry.db",
    version_id: str | None = None,
    environment: str = "production",
) -> list[DailyEvaluation]:
    """对一段日期逐日评估并可选写入 ModelRegistry."""
    signal_dir = Path(signal_root) / model_id
    if not signal_dir.exists():
        logger.warning("[%s] 信号目录不存在: %s", model_id, signal_dir)
        return []

    all_dates = sorted(
        p.name.replace(".parquet", "")
        for p in signal_dir.glob("*.parquet")
        if start_date <= p.name.replace(".parquet", "") <= end_date
    )

    if not all_dates:
        logger.warning("[%s] %s ~ %s: 无信号文件", model_id, start_date, end_date)
        return []

    results: list[DailyEvaluation] = []
    for dt in all_dates:
        ev = evaluate_single_day(
            model_id=model_id,
            trade_date=dt,
            provider_uri=provider_uri,
            signal_root=signal_root,
            top_n=top_n,
        )
        if ev is not None:
            results.append(ev)

    if save_to_registry and results:
        _save_to_registry(results, model_registry_db, version_id, environment=environment)

    return results


def _save_to_registry(
    evaluations: list[DailyEvaluation],
    registry_db: str,
    version_id: str | None = None,
    *,
    environment: str = "production",
) -> None:
    """写入请求环境冠军；显式版本保留来源版本，不重新解析冠军。"""
    if not evaluations:
        return
    if len({ev.model_id for ev in evaluations}) != 1:
        logger.warning("评估包含多个模型，无法确定唯一归因，跳过写入 ModelRegistry")
        return
    try:
        from .model_registry import ModelRegistry

        reg = ModelRegistry(registry_db)

        if version_id is None:
            # N-012 修复 (2026-08-16): 线上信号的质量数据必须归因到线上运行的
            # champion 版本; 原回退"最新版本号"会把线上 v3 champion 的信号质量
            # 记到重训新建的 v5 头上, 污染冠军/挑战者裁决数据源.
            model = reg.get_model_by_name(evaluations[0].model_id)
            if model is not None:
                champ = reg.get_champion_version(model["id"], environment=environment)
                version_id = champ["id"] if champ else None

        if version_id is None:
            logger.warning(
                "environment=%s 无法确定 version_id，跳过写入 ModelRegistry", environment
            )
            return

        cumulative = 0.0
        for ev in evaluations:
            if not np.isnan(ev.pnl_bps):
                cumulative += ev.pnl_bps
            reg.record_signal_quality(
                model_version_id=version_id,
                trade_date=ev.trade_date,
                n_signals=ev.n_signals,
                top_n=ev.top_n,
                realized_ic=ev.realized_ic if not np.isnan(ev.realized_ic) else None,
                realized_rank_ic=ev.realized_rank_ic if not np.isnan(ev.realized_rank_ic) else None,
                hit_rate=ev.hit_rate if not np.isnan(ev.hit_rate) else None,
                long_hit_rate=ev.long_hit_rate if not np.isnan(ev.long_hit_rate) else None,
                short_hit_rate=ev.short_hit_rate if not np.isnan(ev.short_hit_rate) else None,
                avg_return_bps=ev.avg_return_bps if not np.isnan(ev.avg_return_bps) else None,
                pnl_bps=ev.pnl_bps if not np.isnan(ev.pnl_bps) else None,
                cumulative_pnl_bps=cumulative,
            )
        logger.info("已写入 %d 条信号质量记录到 ModelRegistry", len(evaluations))
    except Exception as exc:
        logger.warning("写入 ModelRegistry 失败: %s", exc)


# ═══════════════════════════════════════════════════════════════════════════
# 衰减检测
# ═══════════════════════════════════════════════════════════════════════════


def detect_decay(
    *,
    model_id: str,
    version_id: str,
    provider_uri: str,
    signal_root: str = "data/alpha",
    model_registry_db: str = "data/model_registry.db",
    lookback_days: int = 60,
    rolling_window: int = 20,
    ic_threshold: float = 0.01,
    pnl_drawdown_threshold: float = 0.30,
    hit_rate_threshold: float = 0.48,
    min_days_below: int = 5,
) -> list[DecayAlert]:
    """扫描模型衰减信号.

    从 ModelRegistry 拉 signal_quality 数据（已有则用），否则现场计算.
    """
    alerts: list[DecayAlert] = []

    try:
        from .model_registry import ModelRegistry

        reg = ModelRegistry(model_registry_db)

        # 先尝试从 registry 获取已有数据
        existing = reg.get_signal_quality(version_id, limit=lookback_days)
        if existing and len(existing) >= rolling_window:
            # N-009 修复 (2026-08-16): get_signal_quality 按 trade_date DESC,
            # 直接做 rolling/"最近 N 日"切片会在反时间方向计算 (趋势符号反转、
            # 最旧数据冒充最近). 此处翻转成时间升序再进指标.
            asc = list(reversed(existing))
            rics = [r["realized_ic"] for r in asc if r["realized_ic"] is not None]
            pnls = [r["pnl_bps"] for r in asc if r["pnl_bps"] is not None]
            hrs = [r["hit_rate"] for r in asc if r["hit_rate"] is not None]
            dates = [r["trade_date"] for r in asc]
        else:
            # 现场计算
            end_date = datetime.now(UTC).strftime("%Y-%m-%d")
            start_date = (datetime.now(UTC) - pd.Timedelta(days=lookback_days * 2)).strftime(
                "%Y-%m-%d"
            )
            evals = evaluate_date_range(
                model_id=model_id,
                start_date=start_date,
                end_date=end_date,
                provider_uri=provider_uri,
                signal_root=signal_root,
                save_to_registry=False,
            )
            rics = [e.realized_ic for e in evals if not np.isnan(e.realized_ic)]
            pnls = [e.pnl_bps for e in evals if not np.isnan(e.pnl_bps)]
            hrs = [e.hit_rate for e in evals if not np.isnan(e.hit_rate)]
            dates = [e.trade_date for e in evals]

        if not rics or len(rics) < rolling_window:
            return alerts

        rics_arr = np.array(rics)
        rolling_ic = (
            pd.Series(rics_arr).rolling(rolling_window, min_periods=rolling_window // 2).mean()
        )

        # IC 衰减
        if len(rolling_ic.dropna()) >= min_days_below:
            recent = rolling_ic.dropna().iloc[-min_days_below:]
            if (abs(recent) < ic_threshold).all():
                alerts.append(
                    DecayAlert(
                        model_id=model_id,
                        version_id=version_id,
                        alert_type="ic_decay",
                        metric="rolling_20d_IC",
                        current_value=float(recent.iloc[-1]),
                        threshold=ic_threshold,
                        window_days=rolling_window,
                        detected_at=dates[-1] if dates else "",
                        recommendation="启动冠军/挑战者评估，准备替代版本",
                    )
                )

        # PnL 回撤
        if pnls:
            cum_pnl: np.ndarray = np.cumsum([p for p in pnls if not np.isnan(p)])
            if len(cum_pnl) > 0:
                peak = np.maximum.accumulate(cum_pnl)
                # RSHB-08: peak<=0 (模型从未正过) 时除以 1, bps 差值与小数阈值
                # 量纲混用; 该段改以名义本金 1 万 bps 为基数 (peak>0 行为不变).
                denom = np.where(peak > 0, peak, 10_000.0)
                drawdown = (peak - cum_pnl) / denom
                current_dd = float(drawdown[-1]) if len(drawdown) > 0 else 0.0
                if current_dd > pnl_drawdown_threshold:
                    alerts.append(
                        DecayAlert(
                            model_id=model_id,
                            version_id=version_id,
                            alert_type="pnl_drawdown",
                            metric="cumulative_pnl_drawdown",
                            current_value=current_dd,
                            threshold=pnl_drawdown_threshold,
                            window_days=lookback_days,
                            detected_at=dates[-1] if dates else "",
                            recommendation="PnL 回撤超阈值，检查是否需要人工干预",
                        )
                    )

        # Hit Rate 衰减
        if hrs and len(hrs) >= rolling_window:
            hrs_arr = np.array(hrs)
            rolling_hr = (
                pd.Series(hrs_arr).rolling(rolling_window, min_periods=rolling_window // 2).mean()
            )
            if len(rolling_hr.dropna()) >= min_days_below:
                recent_hr = rolling_hr.dropna().iloc[-min_days_below:]
                if (recent_hr < hit_rate_threshold).all():
                    alerts.append(
                        DecayAlert(
                            model_id=model_id,
                            version_id=version_id,
                            alert_type="hit_rate_decay",
                            metric="rolling_20d_hit_rate",
                            current_value=float(recent_hr.iloc[-1]),
                            threshold=hit_rate_threshold,
                            window_days=rolling_window,
                            detected_at=dates[-1] if dates else "",
                            recommendation="Hit Rate 偏低，可能需重新评估特征/模型",
                        )
                    )

    except Exception as exc:
        logger.warning("衰减检测异常: %s", exc)

    return alerts


# ═══════════════════════════════════════════════════════════════════════════
# 生成监控报告
# ═══════════════════════════════════════════════════════════════════════════


def generate_report(
    *,
    model_id: str,
    db_path: str = "data/model_registry.db",
    provider_uri: str = "data/qlib_cn_day",
    signal_root: str = "data/alpha",
    days: int = 60,
    environment: str = "production",
) -> MonitorReport | None:
    """生成模型监控报告."""
    try:
        from .model_registry import ModelRegistry

        reg = ModelRegistry(db_path)

        model = reg.get_model_by_name(model_id)
        if model is None:
            # RSHB-04 (anchor-wave3): 原回退 get_champion_deployment() 是全局查询
            # (无 model 过滤) → 把传入模型的信号质量写进另一模型的版本,
            # 绕过 N-012 质量归因修复. 改 fail-closed: 未注册即退出.
            logger.warning("未找到模型 (不再回退全局冠军, 防跨模型归因污染): %s", model_id)
            return None
        champion = reg.get_champion_version(model["id"], environment=environment)
        version_id = champion["id"] if champion else None

        if version_id is None:
            logger.warning("未找到冠军版本: model=%s environment=%s", model_id, environment)
            return None

        end_date = datetime.now(UTC).strftime("%Y-%m-%d")
        start_date = (datetime.now(UTC) - pd.Timedelta(days=days)).strftime("%Y-%m-%d")

        existing = reg.get_signal_quality(version_id, start_date=start_date, end_date=end_date)
        if not existing or len(existing) < 5:
            evals = evaluate_date_range(
                model_id=model_id,
                start_date=start_date,
                end_date=end_date,
                provider_uri=provider_uri,
                signal_root=signal_root,
                save_to_registry=True,
                model_registry_db=db_path,
                version_id=version_id,
                environment=environment,
            )
            if not evals:
                return None
            ics = [e.realized_ic for e in evals if not np.isnan(e.realized_ic)]
            pnls = [e.pnl_bps for e in evals if not np.isnan(e.pnl_bps)]
            hrs = [e.hit_rate for e in evals if not np.isnan(e.hit_rate)]
            n_days = len(evals)
            first_date = evals[0].trade_date
            last_date = evals[-1].trade_date
        else:
            # N-009 修复: existing 为 DESC, 翻转成升序再做 rolling/趋势/回撤.
            asc_existing = list(reversed(existing))
            ics = [r["realized_ic"] for r in asc_existing if r["realized_ic"] is not None]
            pnls = [r["pnl_bps"] for r in asc_existing if r["pnl_bps"] is not None]
            hrs = [r["hit_rate"] for r in asc_existing if r["hit_rate"] is not None]
            n_days = len(asc_existing)
            first_date = asc_existing[0]["trade_date"]
            last_date = asc_existing[-1]["trade_date"]

        avg_ic = float(np.mean(ics)) if ics else float("nan")
        avg_rank_ic = float("nan")
        avg_hr = float(np.mean(hrs)) if hrs else float("nan")

        cum_pnl = float(np.sum([p for p in pnls if not np.isnan(p)])) if pnls else float("nan")

        annual_sharpe = float("nan")
        if pnls and len(pnls) >= 10:
            pnl_arr = np.array([p for p in pnls if not np.isnan(p)])
            if pnl_arr.std() > 0:
                # M6 收敛 (B5, 2026-07-14): Sharpe 委托 common.portfolio_stats.calc_sharpe_ratio
                # (NT 权威源, ddof=1). 原手写用 numpy ddof=0, 委托后 ddof 收敛到 1
                # (与 portfolio_stats 权威源一致), 数值有 sqrt(n/(n-1)) 量级变化.
                # 原无 rf 扣减, 传 risk_free_rate=0.0 保持等价; len>=10 / std>0
                # 边界在调用方保留 (与原语义一致, std==0 时保持 nan).
                annual_sharpe = calc_sharpe_ratio(pnl_arr.tolist(), risk_free_rate=0.0)

        max_dd = 0.0
        if pnls:
            cum: np.ndarray = np.cumsum([p for p in pnls if not np.isnan(p)])
            if len(cum) > 0:
                peak = np.maximum.accumulate(cum)
                # RSHB-08: 同 detect_decay —— peak<=0 段以名义本金 1 万 bps 为
                # 基数, 不再 bps 差值直比 0.30 小数阈值.
                denom = np.where(peak > 0, peak, 10_000.0)
                dd = (peak - cum) / denom
                max_dd = float(dd.max()) if len(dd) > 0 else 0.0

        rolling_20d = pd.Series(ics).rolling(20, min_periods=10).mean()
        trend = "stable"
        if len(rolling_20d.dropna()) >= 10:
            slope = (rolling_20d.dropna().iloc[-1] - rolling_20d.dropna().iloc[-10]) / 10
            if slope > 0.002:
                trend = "improving"
            elif slope < -0.002:
                trend = "declining"

        is_decaying = trend == "declining" or (not np.isnan(max_dd) and max_dd > 0.30)

        decay_alerts = detect_decay(
            model_id=model_id,
            version_id=version_id,
            provider_uri=provider_uri,
            signal_root=signal_root,
            model_registry_db=db_path,
            lookback_days=days,
        )

        # R6-09（2026-09-21 第六轮缺口）：衰减告警 → 冠军自动回滚触发。
        # 接通此前孤儿的 model_registry.rollback_champion（检测→处置断链）。
        # 默认关（MT_MODEL_AUTO_ROLLBACK=1 才生效），fail-safe：异常不掀翻监控。
        if decay_alerts:
            try:
                from my_trader_pkg.research.model_registry import ModelRegistry
                from my_trader_pkg.research.model_rollback_trigger import maybe_auto_rollback

                maybe_auto_rollback(
                    model_id=model_id,
                    decay_alerts=decay_alerts,
                    registry=ModelRegistry(db_path),
                    current_version_id=version_id,
                    environment=environment,
                )
            except Exception:  # 自动回滚失败不得掀翻监控报告
                logger.warning("R6-09 模型衰减自动回滚触发异常 (non-fatal)", exc_info=True)

        return MonitorReport(
            model_id=model_id,
            version_id=version_id,
            period_start=first_date,
            environment=environment,
            period_end=last_date,
            n_days=n_days,
            avg_realized_ic=avg_ic,
            avg_realized_rank_ic=avg_rank_ic,
            avg_hit_rate=avg_hr,
            cumulative_pnl_bps=cum_pnl,
            annualized_sharpe=annual_sharpe,
            max_drawdown_pct=max_dd,
            rolling_20d_ic_trend=trend,
            is_decaying=is_decaying,
            decay_alerts=decay_alerts,
            generated_at=datetime.now(UTC).isoformat(timespec="seconds"),
        )

    except Exception as exc:
        logger.error("生成报告异常: %s", exc, exc_info=True)
        return None


def render_report_markdown(report: MonitorReport) -> str:
    """将 MonitorReport 渲染为 Markdown."""
    status = "🔴 衰减中" if report.is_decaying else "🟢 正常"
    return (
        f"# 模型监控报告: {report.model_id}\n\n"
        f"_生成时间: {report.generated_at}_\n\n"
        f"## 总览\n\n"
        f"| 指标 | 值 |\n"
        f"|---|---|\n"
        f"| 状态 | {status} |\n"
        f"| 版本 | {report.version_id} |\n"
        f"| 部署环境 | {report.environment} |\n"
        f"| 评估区间 | {report.period_start} ~ {report.period_end} |\n"
        f"| 有效天数 | {report.n_days} |\n"
        f"| 平均已实现 IC | {report.avg_realized_ic:+.4f} |\n"
        f"| 平均 Hit Rate | {report.avg_hit_rate:.1%} |\n"
        f"| 累积 PnL (bps) | {report.cumulative_pnl_bps:+.1f} |\n"
        f"| 年化 Sharpe | {report.annualized_sharpe:+.2f} |\n"
        f"| 最大回撤 | {report.max_drawdown_pct:.1%} |\n"
        f"| 滚动 20 日 IC 趋势 | {report.rolling_20d_ic_trend} |\n\n"
        f"## 衰减告警 ({len(report.decay_alerts)} 条)\n\n"
        + (
            "| 类型 | 指标 | 当前值 | 阈值 | 建议 |\n"
            "|---|---|---|---|---|\n"
            + "\n".join(
                f"| {a.alert_type} | {a.metric} | {a.current_value:.4f} | {a.threshold} | {a.recommendation} |"
                for a in report.decay_alerts
            )
            if report.decay_alerts
            else "无告警\n"
        )
    )


# ═══════════════════════════════════════════════════════════════════════════
# CLI
# ═══════════════════════════════════════════════════════════════════════════


def _parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser("model_monitor")
    sub = p.add_subparsers(dest="cmd")

    sub_eval = sub.add_parser("eval", help="单日/区间评估")
    sub_eval.add_argument("--model-id", required=True)
    sub_eval.add_argument("--date", default=None, help="单日 YYYY-MM-DD")
    sub_eval.add_argument("--start", default=None, help="区间起始")
    sub_eval.add_argument("--end", default=None, help="区间结束（默认今天）")
    sub_eval.add_argument("--provider-uri", required=True)
    sub_eval.add_argument("--signal-root", default="data/alpha")
    sub_eval.add_argument("--top-n", type=int, default=30)
    sub_eval.add_argument("--save", action=argparse.BooleanOptionalAction, default=True)
    sub_eval.add_argument("--db", default="data/model_registry.db")
    sub_eval.add_argument("--environment", default="production", help="部署环境，默认 production")

    sub_decay = sub.add_parser("decay-scan", help="衰减扫描")
    sub_decay.add_argument("--db", default="data/model_registry.db")
    sub_decay.add_argument("--provider-uri", required=True)
    sub_decay.add_argument("--signal-root", default="data/alpha")
    sub_decay.add_argument("--lookback-days", type=int, default=60)
    sub_decay.add_argument("--environment", default="production", help="部署环境，默认 production")

    sub_report = sub.add_parser("report", help="生成监控报告")
    sub_report.add_argument("--model-id", required=True)
    sub_report.add_argument("--db", default="data/model_registry.db")
    sub_report.add_argument("--provider-uri", default="data/qlib_cn_day")
    sub_report.add_argument("--signal-root", default="data/alpha")
    sub_report.add_argument("--days", type=int, default=60)
    sub_report.add_argument("--environment", default="production", help="部署环境，默认 production")
    sub_report.add_argument("--output", type=Path, default=None)

    return p.parse_args()


def main() -> int:
    ensure_basic_logging(
        level=logging.INFO, fmt="%(asctime)s [%(levelname)s] %(message)s", datefmt=None
    )
    args = _parse_args()

    if args.cmd == "eval":
        if args.date:
            ev = evaluate_single_day(
                model_id=args.model_id,
                trade_date=args.date,
                provider_uri=args.provider_uri,
                signal_root=args.signal_root,
                top_n=args.top_n,
            )
            if ev is None:
                print(f"{args.date}: 无有效数据")
                return 1
            print(
                json.dumps(
                    {
                        "trade_date": ev.trade_date,
                        "n_signals": ev.n_signals,
                        "realized_ic": ev.realized_ic,
                        "realized_rank_ic": ev.realized_rank_ic,
                        "hit_rate": ev.hit_rate,
                        "pnl_bps": ev.pnl_bps,
                    },
                    ensure_ascii=False,
                    indent=2,
                    allow_nan=False,
                )
            )
        else:
            start = args.start or (datetime.now(UTC) - pd.Timedelta(days=30)).strftime("%Y-%m-%d")
            end = args.end or datetime.now(UTC).strftime("%Y-%m-%d")
            evals = evaluate_date_range(
                model_id=args.model_id,
                start_date=start,
                end_date=end,
                provider_uri=args.provider_uri,
                signal_root=args.signal_root,
                top_n=args.top_n,
                save_to_registry=args.save,
                model_registry_db=args.db,
                environment=args.environment,
            )
            summary = [
                {
                    "trade_date": e.trade_date,
                    "realized_ic": e.realized_ic,
                    "pnl_bps": e.pnl_bps,
                }
                for e in evals
            ]
            print(json.dumps(summary, ensure_ascii=False, indent=2, allow_nan=False))
        return 0

    if args.cmd == "decay-scan":
        from .model_registry import ModelRegistry

        reg = ModelRegistry(args.db)
        deployments = reg.get_active_deployments(environment=args.environment)
        all_alerts: list[dict[str, Any]] = []
        for dep in deployments:
            model_name = dep["name"]
            version_id = dep["model_version_id"]
            alerts = detect_decay(
                model_id=model_name,
                version_id=version_id,
                provider_uri=args.provider_uri,
                signal_root=args.signal_root,
                model_registry_db=args.db,
                lookback_days=args.lookback_days,
            )
            for a in alerts:
                all_alerts.append(
                    {
                        "model_id": a.model_id,
                        "version_id": a.version_id,
                        "type": a.alert_type,
                        "metric": a.metric,
                        "value": a.current_value,
                        "recommendation": a.recommendation,
                    }
                )

        if all_alerts:
            print(json.dumps(all_alerts, ensure_ascii=False, indent=2, allow_nan=False))
            return 1
        print("未检测到模型衰减")
        return 0

    if args.cmd == "report":
        report = generate_report(
            model_id=args.model_id,
            db_path=args.db,
            provider_uri=args.provider_uri,
            signal_root=args.signal_root,
            days=args.days,
            environment=args.environment,
        )
        if report is None:
            print(f"无法生成报告: {args.model_id}")
            return 1

        md = render_report_markdown(report)
        print(md)

        if args.output:
            args.output.parent.mkdir(parents=True, exist_ok=True)
            args.output.write_text(md, encoding="utf-8")
            logger.info("报告已保存: %s", args.output)
        return 0

    return 0


__all__ = [
    "DailyEvaluation",
    "DecayAlert",
    "MonitorReport",
    "detect_decay",
    "evaluate_date_range",
    "evaluate_single_day",
    "generate_report",
    "render_report_markdown",
]

if __name__ == "__main__":
    raise SystemExit(main())
