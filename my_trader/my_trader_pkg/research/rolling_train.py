"""Rolling 重训：每 N 月用过去 K 月数据重训，预测下 N 月.

为什么需要
----------
当前一次 train 横跨 4 年，IC 在 valid 段 ≈ -0.02 揭示市场结构切换 LightGBM 跟不上.
Rolling 把训练窗口"贴近"测试段，每段 retrain 一次，理论上：
- 每段 train_window 内的市场结构相对稳定
- 信号对市场结构变化适应更快
- 代价：训练次数 N×，但 prepare_dataset 可复用大部分数据

时序设计
--------
::

    历史数据：[2020-01 .... 2025-12]  全量
    test 段：[2024-01 .... 2025-12]   想要的预测段，N=24 个月

    每 step 月（默认 3）滚动：
      step 1: train 段 = (test_start - train_window) ~ test_start - valid_window
              valid 段 = test_start - valid_window ~ test_start
              predict 段 = test_start ~ test_start + step
      step 2: 滚动 step 个月再来一遍
      ...

    所有 predict 段拼接 → 完整的 test_start ~ test_end 的"rolling 预测"

关键技巧
--------
- 每个 segment 复用 ``prepare_dataset``（Qlib 加载 + Alpha158 抽特征只跑一次）
  —— 所以加载 +40s 只算一次；后续每个 segment 只是切片 + 重训 ~5s
"""

from __future__ import annotations

import argparse
import json
import logging
from collections.abc import Callable
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import lightgbm as lgb
import pandas as pd
from dateutil.relativedelta import relativedelta

from ._utils import ResearchJobCancelled
from .qlib_baseline import (
    _xy,
    build_artifact_metadata,
    compute_shap_summary,
    prepare_dataset,
    summarize_lgbm_observability,
)
from .signal_publisher import publish_predictions
from my_trader_pkg.common.logging_setup import ensure_basic_logging

logger = logging.getLogger(__name__)


@dataclass
class RollingSegment:
    train: tuple[str, str]
    valid: tuple[str, str]
    predict: tuple[str, str]
    n_predictions: int


def _ymd(dt: Any) -> str:
    return pd.Timestamp(dt).strftime("%Y-%m-%d")


def build_segments(
    *,
    test_start: str,
    test_end: str,
    train_window_months: int = 36,
    valid_window_months: int = 6,
    step_months: int = 3,
    embargo_days: int = 5,
) -> list[RollingSegment]:
    """枚举所有 rolling 段.

    embargo_days (N-003, 2026-08-16): label horizon = 2 个交易日
    (``Ref($close,-2)/Ref($close,-1)-1``), valid 段尾样本的 label 会引用
    valid_end 之后 2 个交易日的收盘价. 修复前 embargo=0 (valid_end = predict_start - 1 天),
    early stopping 依 valid loss 选迭代数时消费 predict 段头 2 日的未来信息.
    现在 train/valid 的结束日均提前 embargo_days 个自然日 (默认 5 = 2 交易日 + 周末缓冲;
    长假导致的更大缺口需交易日历级 embargo, 见 LONG_TERM_GAP_EXECUTION_BACKLOG).
    """
    test_start_dt = pd.Timestamp(test_start)
    test_end_dt = pd.Timestamp(test_end)
    segments: list[RollingSegment] = []
    cur = test_start_dt
    while cur < test_end_dt:
        seg_pred_end = min(
            cur + relativedelta(months=step_months) - relativedelta(days=1), test_end_dt
        )
        valid_end = cur - relativedelta(days=1 + embargo_days)
        valid_start = (
            cur - relativedelta(days=embargo_days) - relativedelta(months=valid_window_months)
        )
        train_end = valid_start - relativedelta(days=1 + embargo_days)
        train_start = (
            valid_start
            - relativedelta(days=embargo_days)
            - relativedelta(months=train_window_months)
        )
        segments.append(
            RollingSegment(
                train=(_ymd(train_start), _ymd(train_end)),
                valid=(_ymd(valid_start), _ymd(valid_end)),
                predict=(_ymd(cur), _ymd(seg_pred_end)),
                n_predictions=0,
            )
        )
        cur = seg_pred_end + relativedelta(days=1)
    return segments


def rolling_predict_and_publish(
    *,
    provider_uri: str | Path,
    full_start: str,
    test_start: str,
    test_end: str,
    train_window_months: int = 36,
    valid_window_months: int = 6,
    step_months: int = 3,
    market: str = "all",
    region: str = "cn",
    model_id: str,
    signal_root: str | Path = "data/alpha",
    industry_map: dict[str, str] | None = None,
    lgbm_params: dict[str, Any] | None = None,
    model_artifact_dir: str | Path | None = "data/model_artifacts",
    model_artifact_path: str | Path | None = None,
    embargo_days: int = 5,
    should_cancel: Callable[[], bool] | None = None,
) -> dict[str, object]:
    """端到端 rolling：构造段 → 加载全量数据一次 → 每段切片重训 → publish.

    Parameters
    ----------
    full_start : 全量数据开始日（要 ≤ 第 1 段 train_start）.
    test_start, test_end : 想覆盖的预测期间.
    train_window_months / valid_window_months / step_months : 滚动配置.
    model_artifact_dir : 模型 artifact 落盘根目录；**最后一段**（最贴近未来的训练窗）
        的模型存为原生 txt，路径回填进 summary 供 ModelRegistry 注册.传 None 关闭落盘.
    model_artifact_path : 显式独占 artifact 路径；已占用时不覆盖，报告空 artifact.
    """
    segments = build_segments(
        test_start=test_start,
        test_end=test_end,
        train_window_months=train_window_months,
        valid_window_months=valid_window_months,
        step_months=step_months,
        embargo_days=embargo_days,
    )
    logger.info("规划 %d 个 rolling 段", len(segments))
    for s in segments:
        logger.info(
            "  train=%s..%s  valid=%s..%s  predict=%s..%s",
            s.train[0],
            s.train[1],
            s.valid[0],
            s.valid[1],
            s.predict[0],
            s.predict[1],
        )

    # RSHB-06: 空区间 (test_start>=test_end / 笔误) 生成零段, 直接 min() 抛
    # `ValueError: min() iterable argument is empty` 无上下文 —— 显式报错.
    if not segments:
        raise ValueError(
            f"build_segments 未生成任何 rolling 段: 检查 test_start={test_start} "
            f"/ test_end={test_end} 顺序与跨度"
        )

    # 全量 prepare_dataset 一次（要覆盖所有段最早的 train_start）
    earliest_train_start = min(s.train[0] for s in segments)
    overall_start = min(full_start, earliest_train_start)
    overall_end = test_end

    logger.info("一次性准备数据 %s ~ %s ...", overall_start, overall_end)
    # N-003 收口(2026-09-15): 归一化 fit 段内窗 —— train/valid/test 三段虽撑到
    # 全历史(段内按 datetime 切片复用同一面板), Alpha158 的 ZScoreNorm 统计量
    # 窗必须独立约束: fit_end = 最早段 train 末, 对任何段 k 恒有
    # fit_end <= 段 k predict 起点 → 统计量不含任何被评估段未来数据(旧实现
    # 缺省 fit=train=(overall_start, overall_end) 全历史含全部 OOS 段, embargo
    # 被归一化层绕过)。fit 起点保持 overall_start(数年窗, 统计量稳定 —— 勿回退
    # 单日 placeholder, 1 天统计量会致截面特征尺度错误)。
    fit_end = min(s.train[1] for s in segments)
    df_train_full, _df_valid_full, df_test_full = prepare_dataset(
        provider_uri=provider_uri,
        train=(overall_start, overall_end),
        valid=(overall_start, overall_end),
        test=(overall_start, overall_end),
        market=market,
        region=region,
        fit=(overall_start, fit_end),
    )
    # 段内仍按下述 datetime 切片复用同一面板.
    df_full = df_test_full if df_test_full is not None and len(df_test_full) else df_train_full
    logger.info("全量样本：%d 行", len(df_full))
    # feature 列顺序对所有段恒定, 取一次用于 feature_importances_ 命名对齐.
    # 防御: 退化/空 df 无 "feature" 嵌套列时退回 [], 可观测量是零成本旁路,
    # 绝不能因取列名失败拖垮信号生产主流程.
    try:
        feature_cols = df_full["feature"].columns.tolist()
    except (KeyError, AttributeError):
        feature_cols = []

    n_published = 0
    # 记录最后一个成功训练段(最贴近生产/最新)的模型可观测量.
    last_observability: dict[str, object] = {}
    # SHAP 归因用：复用上面的 feature_cols 命名，捕获最后一段模型 + 训练特征，循环后算一次.
    last_model: object | None = None
    last_X_for_shap: object | None = None
    # 持久化用：最后一段（最贴近未来）模型的训练上下文，循环后落盘 + 算数据指纹.
    last_train_bounds: tuple[str, str] | None = None
    last_n_train: int = 0
    # Qlib MultiIndex 顺序 = (datetime, instrument)，所以 datetime 在第 0 层
    for i, seg in enumerate(segments):
        # N-006 协作取消检查点: research_worker 注入 should_cancel, 段间检查.
        # 取消抛 ResearchJobCancelled 由 worker 按 cancelled (而非 failed) 收尾.
        if should_cancel is not None:
            try:
                cancelled = bool(should_cancel())
            except Exception:
                cancelled = False  # 检查点自身故障不得阻断训练主流程
            if cancelled:
                logger.warning("rolling 段循环收到取消信号, 停止于 %d/%d 段", i + 1, len(segments))
                raise ResearchJobCancelled("rolling job cancelled (should_cancel checkpoint)")

        ts_train = (pd.Timestamp(seg.train[0]), pd.Timestamp(seg.train[1]))
        ts_valid = (pd.Timestamp(seg.valid[0]), pd.Timestamp(seg.valid[1]))
        ts_pred = (pd.Timestamp(seg.predict[0]), pd.Timestamp(seg.predict[1]))

        # 用 query 风格按 datetime 层切片
        dt_index = df_full.index.get_level_values("datetime")
        df_seg_train = df_full[(dt_index >= ts_train[0]) & (dt_index <= ts_train[1])]
        df_seg_valid = df_full[(dt_index >= ts_valid[0]) & (dt_index <= ts_valid[1])]
        df_seg_pred = df_full[(dt_index >= ts_pred[0]) & (dt_index <= ts_pred[1])]

        if df_seg_train.empty or df_seg_valid.empty or df_seg_pred.empty:
            logger.warning(
                "seg %d 切片有空段（train=%d valid=%d pred=%d），跳过",
                i,
                len(df_seg_train),
                len(df_seg_valid),
                len(df_seg_pred),
            )
            continue

        X_train, y_train, _ = _xy(df_seg_train)
        X_valid, y_valid, _ = _xy(df_seg_valid)
        # RSHB-02: 预测切片不过滤 label (段尾 label 未实现日也要出信号).
        X_pred, _, idx_pred = _xy(df_seg_pred, require_label=False)

        full_params = {
            "n_estimators": 200,
            "learning_rate": 0.05,
            "max_depth": 4,
            "num_leaves": 31,
            "reg_alpha": 0.1,
            "reg_lambda": 0.1,
            "random_state": 42,
            "verbose": -1,
            **(lgbm_params or {}),
        }
        model = lgb.LGBMRegressor(**full_params)
        model.fit(
            X_train,
            y_train,
            eval_set=[(X_valid, y_valid)],
            callbacks=[lgb.early_stopping(20, verbose=False)],
        )

        # LightGBM 现成可观测量(best_iteration_ / feature_importances_), 按因子名对齐.
        last_observability = summarize_lgbm_observability(model, feature_cols)
        last_model = model
        last_X_for_shap = X_train
        last_train_bounds = seg.train
        last_n_train = len(X_train)

        pred = pd.Series(model.predict(X_pred), index=idx_pred, name="pred")
        # 按日期 publish
        unique_dates = sorted(pred.index.get_level_values("datetime").unique())
        for dt in unique_dates:
            publish_predictions(
                pred,
                model_id=model_id,
                trade_date=dt,
                out_root=signal_root,
                industry_map=industry_map,
            )
        seg.n_predictions = len(pred)
        n_published += len(pred)
        logger.info(
            "[%d/%d] 段 predict %s..%s — 训练 %d 行 → 预测 %d 行（%d 天）",
            i + 1,
            len(segments),
            seg.predict[0],
            seg.predict[1],
            len(X_train),
            len(pred),
            len(unique_dates),
        )

    # SHAP 归因（best-effort）：失败不得阻断信号生产，退化为空 dict.
    shap_summary: dict[str, object] = {}
    if last_model is not None and last_X_for_shap is not None:
        try:
            shap_summary = compute_shap_summary(
                last_model,
                last_X_for_shap,
                feature_columns=feature_cols,
                top_n=20,
                max_samples=4096,
            )
        except Exception as exc:
            logger.warning("SHAP 归因计算失败（不影响信号生产）: %s", exc)
            shap_summary = {}

    # 模型本体持久化（best-effort）：把最后一段模型存原生 txt + 算数据指纹，供注册.
    artifact_meta: dict[str, object] = {
        "model_artifact_path": "",
        "feature_set": feature_cols,
        "training_dataset_hash": "",
    }
    if last_model is not None and last_train_bounds is not None and model_artifact_dir is not None:
        artifact_meta = build_artifact_metadata(
            last_model,
            model_id=model_id,
            feature_columns=feature_cols,
            train_bounds=last_train_bounds,
            n_rows=last_n_train,
            artifact_dir=model_artifact_dir,
            artifact_path=model_artifact_path,
            x_sample=last_X_for_shap,  # N-044: 特征矩阵数值指纹进 dataset hash
        )

    return {
        "model_id": model_id,
        "n_segments": len(segments),
        "n_predictions_total": n_published,
        "segments": [asdict(s) for s in segments],
        "out_root": str(Path(signal_root).resolve()),
        "generated_at": datetime.now(UTC).isoformat(timespec="seconds"),  # N-051: UTC aware
        # 最后一段模型的可观测量, 供 daily_alpha 注册进 ModelRegistry.
        "observability": last_observability,
        # 最后一段模型的 SHAP 归因摘要, 供 daily_alpha 写进 ModelCard.card_metadata.
        "shap_summary": shap_summary,
        # 最后一段模型本体落盘路径 + 特征集 + 数据指纹, 供 daily_alpha 写进 model_versions.
        "model_artifact_path": artifact_meta["model_artifact_path"],
        "feature_set": artifact_meta["feature_set"],
        "training_dataset_hash": artifact_meta["training_dataset_hash"],
    }


# ────────────────────────────────────────────────────────────────────────────
# CLI
# ────────────────────────────────────────────────────────────────────────────
def _parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser("rolling_train")
    p.add_argument("--provider-uri", required=True)
    p.add_argument(
        "--full-start", default="2020-01-01", help="数据起点（要 ≤ 第 1 段 train_start）"
    )
    p.add_argument("--test-start", required=True)
    p.add_argument("--test-end", required=True)
    p.add_argument("--train-window-months", type=int, default=36)
    p.add_argument("--valid-window-months", type=int, default=6)
    p.add_argument("--step-months", type=int, default=3)
    p.add_argument("--market", default="all")
    p.add_argument("--model-id", required=True)
    p.add_argument("--signal-root", default="data/alpha")
    p.add_argument("--neutralize", choices=("none", "industry"), default="none")
    p.add_argument("--industry-cache-dir", default="data/industry")
    p.add_argument("--summary-out", type=Path, default=None)
    return p.parse_args()


def main() -> int:
    ensure_basic_logging(
        level=logging.INFO, fmt="%(asctime)s [%(levelname)s] %(message)s", datefmt=None
    )
    args = _parse_args()

    industry_map = None
    if args.neutralize == "industry":
        from .industry_map import load_industry_map

        industry_map = load_industry_map(args.industry_cache_dir)

    summary = rolling_predict_and_publish(
        provider_uri=args.provider_uri,
        full_start=args.full_start,
        test_start=args.test_start,
        test_end=args.test_end,
        train_window_months=args.train_window_months,
        valid_window_months=args.valid_window_months,
        step_months=args.step_months,
        market=args.market,
        model_id=args.model_id,
        signal_root=args.signal_root,
        industry_map=industry_map,
    )
    print(json.dumps(summary, ensure_ascii=False, indent=2, default=str, allow_nan=False))
    if args.summary_out:
        args.summary_out.parent.mkdir(parents=True, exist_ok=True)
        args.summary_out.write_text(
            json.dumps(summary, ensure_ascii=False, indent=2, default=str, allow_nan=False),
            encoding="utf-8",
        )
    return 0


__all__ = ["RollingSegment", "build_segments", "rolling_predict_and_publish"]


if __name__ == "__main__":
    raise SystemExit(main())
