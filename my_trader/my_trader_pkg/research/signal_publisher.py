"""Qlib 模型预测 → 信号 Parquet（实盘策略消费契约）

文件契约
--------
::

    data/alpha/<model_id>/<YYYY-MM-DD>.parquet

每行一个 (instrument_id, score) 二元组（score 越大越看多）：

| 列              | 类型           | 说明                                 |
|----------------|----------------|--------------------------------------|
| instrument_id  | string         | ``600000.SH`` 风格（外部命名）        |
| score          | float64        | 最终用于排序的分数（中性化后；未中性化时同 ``score_raw``）|
| score_raw      | float64        | 模型原始打分（未做任何 normalize）    |
| rank           | int32          | 当日截面 rank（1 = 最强，按 ``score`` 排）|
| score_norm     | float64        | 当日截面 z-score（基于 ``score``）    |
| industry       | str / null     | 申万一级行业名（中性化时填，否则 null）|

读取端（实盘策略）
::

    df = pd.read_parquet(f"data/alpha/{model_id}/{trade_date}.parquet")
    top_n = df.nsmallest(N, "rank")["instrument_id"].tolist()

写入是**原子的**：先写 ``.tmp`` 再 rename，避免读端读到半截文件.
"""

from __future__ import annotations

import logging
import os
from pathlib import Path
from my_trader_pkg.common.atomic_io import atomic_write_parquet

import numpy as np
import pandas as pd

from .qlib_dump import from_qlib_symbol

logger = logging.getLogger(__name__)


def _validate_score_values(values: pd.Series, *, stage: str) -> None:
    """预测与落盘数值的共同边界；调用前须完成显式缺失清洗。"""
    if (
        not pd.api.types.is_numeric_dtype(values.dtype)
        or pd.api.types.is_complex_dtype(values.dtype)
        or pd.api.types.is_bool_dtype(values.dtype)
    ):
        raise ValueError(f"{stage}: 分数必须为实数数值")
    numbers = values.to_numpy(dtype=np.float64, na_value=np.nan)
    if not np.isfinite(numbers).all():
        raise ValueError(f"{stage}: 含非有限数值，拒绝发布或消费")


def validate_signal_values(df: pd.DataFrame) -> None:
    """校验信号中已有的数值列，供发布和读取复用；不将坏行删除或补零。

    score/score_raw/score_norm 须为有限实数；rank 须为有限正整数。
    列存在性及合法空信号政策仍由各入口的原合同负责。
    """
    for column in ("score", "score_raw", "rank", "score_norm"):
        if column not in df.columns or df.empty:
            continue
        values = df[column]
        _validate_score_values(values, stage=f"信号 {column}")
        if column == "rank" and ((values < 1) | (values != np.floor(values))).any():
            raise ValueError("信号 rank: 必须为有限正整数")


def _require_effective_cross(cross: pd.Series, *, stage: str) -> None:
    if cross.empty:
        raise ValueError(f"{stage}: 无有效预测截面（为空）")
    _validate_score_values(cross, stage=stage)


def neutralize_by_industry(
    cross: pd.Series, industry_map: dict[str, str]
) -> tuple[pd.Series, pd.Series]:
    """按行业 demean —— 每只股票的 score 减去其所属行业的均值.

    Parameters
    ----------
    cross : index = qlib_symbol，value = score
    industry_map : ``{qlib_symbol: industry_name}``

    Returns
    -------
    (中性化后的 score, 行业归属 Series) —— **均只含匹配到行业的股票**.
    RSHC-02 (anchor-wave3): 未匹配行业的股票从中性化截面**剔除** —— 行业
    归属缺失是数据缺失, 冒充合法中性零分 (旧「自成一组=0」语义) 会留在
    截面参与 rank/score_norm 的 mu/sigma, 极端弱日挤占 top-N 名额.
    """
    ind_series = pd.Series(
        [industry_map.get(s) for s in cross.index], index=cross.index, name="industry"
    )
    matched = ind_series.notna()
    cross_m = cross[matched]
    df = pd.DataFrame({"score": cross_m, "industry": ind_series[matched]})
    industry_means = df.groupby("industry")["score"].transform("mean")
    return cross_m - industry_means, ind_series[matched]


def publish_predictions(
    pred: pd.Series | pd.DataFrame,
    *,
    model_id: str,
    trade_date: str | pd.Timestamp,
    out_root: str | Path = "data/alpha",
    industry_map: dict[str, str] | None = None,
) -> Path:
    """把模型预测落到 ``data/alpha/<model_id>/<date>.parquet``.

    Parameters
    ----------
    pred : Qlib 风格的 Series/DataFrame，index = MultiIndex(instrument, datetime) 或单层.
    model_id : 模型标识；落盘子目录名
    trade_date : 交易日（YYYY-MM-DD）
    out_root : 信号根目录（默认 ``data/alpha``）
    industry_map : ``{qlib_symbol: industry_name}``.传入即触发"行业中性化"：
                   ``score = raw_score - industry_mean(raw_score)``.
                   ``score_raw`` 列保留原始分数，``industry`` 列填申万一级行业.

    Returns
    -------
    实际落盘的文件 Path.

    NaN 沿既有缺失政策剔除；正负无穷直接拒绝。清洗及中性化后须有
    有效截面，统计量和所有输出数值须有限；异常抛 ValueError，写入前失败。
    """
    trade_date = pd.Timestamp(trade_date).normalize()

    # 截出当日 cross-section
    if isinstance(pred, pd.DataFrame):
        pred = pred.iloc[:, 0]
    if isinstance(pred.index, pd.MultiIndex):
        dt_level = None
        for name in pred.index.names:
            if name in ("datetime", "date"):
                dt_level = name
                break
        if dt_level is None:
            raise ValueError(f"MultiIndex 缺少 datetime/date 层: names={pred.index.names}")
        try:
            cross = pred.xs(trade_date, level=dt_level)
        except KeyError as e:
            raise ValueError(f"{trade_date.date()} 当日预测不在 pred 中") from e
    else:
        cross = pred

    if cross.empty:
        raise ValueError(f"{trade_date.date()} 当日 cross-section 为空")

    cross = cross.dropna()
    _require_effective_cross(cross, stage="缺失清洗后")
    raw_scores = cross.copy()

    # 行业中性化（可选）
    industry_series: pd.Series | None = None
    if industry_map is not None:
        cross, industry_series = neutralize_by_industry(cross, industry_map)
        # RSHC-02: 未匹配行业的股票已剔除出中性化截面, raw_scores 同步对齐
        raw_scores = raw_scores.loc[cross.index]

    _require_effective_cross(cross, stage="中性化后" if industry_map is not None else "排名前")
    df = pd.DataFrame(
        {
            "qlib_symbol": cross.index.astype(str),
            "score": cross.values,
            "score_raw": raw_scores.values,
        }
    )
    if industry_series is not None:
        # 把 _unknown 还原为 None（parquet 友好）
        ind_vals = [None if v == "_unknown" else v for v in industry_series.values]
        df["industry"] = ind_vals
    else:
        df["industry"] = None

    df["instrument_id"] = df["qlib_symbol"].map(from_qlib_symbol)
    df = df.drop(columns=["qlib_symbol"])

    df["rank"] = df["score"].rank(ascending=False, method="first").astype(np.int32)
    mu = df["score"].mean()
    sigma = df["score"].std(ddof=0)
    if not np.isfinite(mu) or not np.isfinite(sigma) or sigma < 0:
        raise ValueError("预测统计异常: 均值或标准差非有限，拒绝发布")
    if sigma == 0:
        sigma = 1.0
    df["score_norm"] = (df["score"] - mu) / sigma
    validate_signal_values(df)
    df = (
        df[["instrument_id", "score", "score_raw", "rank", "score_norm", "industry"]]
        .sort_values("rank")
        .reset_index(drop=True)
    )

    out_dir = Path(out_root) / model_id
    out_dir.mkdir(parents=True, exist_ok=True)
    target = out_dir / f"{trade_date:%Y-%m-%d}.parquet"
    # A3: 原子写收敛到 common/atomic_io 权威（tmp+replace 只此一家）
    atomic_write_parquet(target, df, writer=lambda t, p: t.to_parquet(p, index=False))
    logger.info("publish_predictions → %s (%d rows)", target, len(df))
    return target


def load_signal(
    model_id: str,
    trade_date: str | pd.Timestamp,
    *,
    out_root: str | Path = "data/alpha",
) -> pd.DataFrame:
    """实盘策略侧读取：返回 DataFrame[instrument_id, score, rank, score_norm].

    若文件不存在，返回空 DataFrame（schema 同上）；调用方据此降级到不下单.
    """
    trade_date = pd.Timestamp(trade_date).normalize()
    target = Path(out_root) / model_id / f"{trade_date:%Y-%m-%d}.parquet"
    if not target.exists():
        logger.warning("signal not found: %s", target)
        return pd.DataFrame(
            columns=["instrument_id", "score", "score_raw", "rank", "score_norm", "industry"]
        )
    df = pd.read_parquet(target)
    validate_signal_values(df)
    return df


def top_n(
    model_id: str,
    trade_date: str | pd.Timestamp,
    n: int,
    *,
    out_root: str | Path = "data/alpha",
) -> list[str]:
    """便捷：返回当日 top-N 的 instrument_id 列表（按 rank 升序）."""
    df = load_signal(model_id, trade_date, out_root=out_root)
    return df.nsmallest(n, "rank")["instrument_id"].tolist()


__all__ = [
    "load_signal",
    "neutralize_by_industry",
    "publish_predictions",
    "top_n",
    "validate_signal_values",
]
