"""信号生产器：训模型 + 对 test 段逐日 publish 截面预测.

工作流
------
1. 复用 ``qlib_baseline.prepare_dataset`` + ``train_lightgbm``（不重复造轮子）
2. ``predict_test_segment`` 一次性算出 test 段 MultiIndex(instrument, datetime) 的预测
3. 按 datetime groupby，逐日 ``signal_publisher.publish_predictions`` 落 parquet

CLI
::

    python -m python.research.predict_signals \\
        --provider-uri data/qlib_cn_day \\
        --train 2020-01-01 2023-06-30 \\
        --valid 2023-07-01 2023-12-31 \\
        --test  2024-01-01 2025-12-31 \\
        --model-id alpha158_lgbm_v1 \\
        --signal-root data/alpha

落盘契约（``signal_publisher`` 已定义）
::

    data/alpha/<model_id>/<YYYY-MM-DD>.parquet
    columns: instrument_id, score, rank, score_norm

设计
----
- **不重训**：复用 baseline 训练逻辑；如果你已经跑过 baseline，效果一样
  （结果可能略有差异：early_stopping 的 valid 触发点对随机数敏感；用同 seed=42 已稳定）
- **逐日原子写**：内部走 ``publish_predictions`` 的 ``.tmp → rename`` 路径
- **空截面跳过**：某天 test 段所有股票都停牌的极端情况（不会发生但兜底）
"""

from __future__ import annotations

import argparse
import json
import logging
from dataclasses import dataclass, field
from my_trader_pkg.common.tz_utils import now_cn
from pathlib import Path
from typing import Any

import pandas as pd

from .qlib_baseline import (
    _xy,
    build_artifact_metadata,
    compute_shap_summary,
    predict_test_segment,
    prepare_dataset,
    summarize_lgbm_observability,
    train_lightgbm,
)
from .signal_publisher import publish_predictions
from my_trader_pkg.common.logging_setup import ensure_basic_logging

logger = logging.getLogger(__name__)


@dataclass
class PublishSummary:
    model_id: str
    n_dates: int
    first_date: str
    last_date: str
    n_predictions_total: int  # 跨所有日期的预测行数
    out_root: str
    # LightGBM 训练后现成可观测量(best_iteration / feature_importance_top / n_features),
    # 供 daily_alpha 注册进 ModelRegistry; 见 qlib_baseline.summarize_lgbm_observability.
    observability: dict[str, Any] = field(default_factory=dict)
    # SHAP 归因摘要(best-effort；计算失败时为空 dict). 结构见 compute_shap_summary.
    shap_summary: dict[str, Any] = field(default_factory=dict)
    # ── 模型本体持久化（"训完就丢"缺口修复）──供 daily_alpha 写进 model_versions.
    model_artifact_path: str = ""
    feature_set: list[str] = field(default_factory=list)
    training_dataset_hash: str = ""


def predict_and_publish(
    *,
    provider_uri: str | Path,
    train: tuple[str, str],
    valid: tuple[str, str],
    test: tuple[str, str],
    model_id: str,
    signal_root: str | Path = "data/alpha",
    market: str = "all",
    region: str = "cn",
    lgbm_params: dict[str, Any] | None = None,
    industry_map: dict[str, str] | None = None,
    model_artifact_dir: str | Path | None = "data/model_artifacts",
    model_artifact_path: str | Path | None = None,
) -> PublishSummary:
    """端到端：准备数据 → 训模型 → predict test 段 → 逐日 publish.

    Parameters
    ----------
    lgbm_params : 自定义 LightGBM 超参（覆盖 ``train_lightgbm`` 默认值）.
                  None 时用默认（baseline）.来自 ``sweep_lgbm`` 的赢家可以直接传进来.
    model_artifact_dir : 模型 artifact 落盘根目录；训练完的模型存原生 txt，路径 +
                  feature_set + 数据指纹回填进 ``PublishSummary`` 供注册.传 None 关闭落盘.
    model_artifact_path : 显式独占 artifact 路径；已占用时不覆盖，报告空 artifact.
    """
    logger.info(
        "准备数据 (provider=%s, train=%s, valid=%s, test=%s)", provider_uri, train, valid, test
    )
    df_train, df_valid, df_test = prepare_dataset(
        provider_uri=provider_uri,
        train=train,
        valid=valid,
        test=test,
        market=market,
        region=region,
    )
    logger.info("Alpha158 抽出 %d 个特征列", df_train["feature"].shape[1])

    # 与训练相同的 label 有效行及特征列序；数据指纹不依赖 SHAP 是否成功。
    X_train, y_train, idx_train = _xy(df_train)
    if lgbm_params:
        # 通过 sweep_lgbm._train_eval_one 同款路径，支持任意 LGBMRegressor kwargs
        # (_xy 已在模块级导入，这里不再局部导入以免遮蔽成函数局部变量)
        import lightgbm as lgb

        from .qlib_baseline import TrainedModel

        X_valid, y_valid, idx_valid = _xy(df_valid)
        # RSHB-02: idx_test 与 predict 切片同口径 (不过滤 label).
        _, _, idx_test = _xy(df_test, require_label=False)
        full = {"random_state": 42, "verbose": -1, **lgbm_params}
        logger.info("训练 LightGBM (custom params): %s", full)
        model = lgb.LGBMRegressor(**full)
        model.fit(
            X_train,
            y_train,
            eval_set=[(X_valid, y_valid)],
            callbacks=[lgb.early_stopping(20, verbose=False)],
        )
        trained = TrainedModel(
            model=model,
            idx_train=idx_train,
            idx_valid=idx_valid,
            idx_test=idx_test,
            feature_columns=df_train["feature"].columns.tolist(),
        )
    else:
        logger.info("训练 LightGBM (default params)")
        trained = train_lightgbm(df_train, df_valid, df_test)

    # LightGBM 现成可观测量(best_iteration_ / feature_importances_), 按因子名对齐.
    observability = summarize_lgbm_observability(trained.model, trained.feature_columns)

    # SHAP 归因（best-effort）：用训练集特征算每特征贡献度，失败不阻断信号生产.
    shap_summary: dict[str, Any] = {}
    try:
        shap_summary = compute_shap_summary(
            trained.model,
            X_train,
            feature_columns=trained.feature_columns,
            top_n=20,
            max_samples=4096,
        )
    except Exception as exc:
        logger.warning("SHAP 归因计算失败（不影响信号生产）: %s", exc)
        shap_summary = {}

    # 模型本体持久化（best-effort）：存原生 txt + 算数据指纹，供注册.
    artifact_meta: dict[str, Any] = {
        "model_artifact_path": "",
        "feature_set": list(trained.feature_columns),
        "training_dataset_hash": "",
    }
    if model_artifact_dir is not None:
        artifact_meta = build_artifact_metadata(
            trained.model,
            model_id=model_id,
            feature_columns=trained.feature_columns,
            train_bounds=train,
            n_rows=len(trained.idx_train),
            artifact_dir=model_artifact_dir,
            artifact_path=model_artifact_path,
            x_sample=X_train,
        )

    logger.info("predict test 段 (%d rows after dropna)", len(trained.idx_test))
    pred = predict_test_segment(trained, df_test)

    # 按日期 groupby 逐日 publish
    out_root_path = Path(signal_root)
    dates = sorted(pred.index.get_level_values("datetime").unique())
    logger.info(
        "publish 截面 → %s/%s/<date>.parquet (共 %d 个交易日)", out_root_path, model_id, len(dates)
    )

    for i, dt in enumerate(dates):
        publish_predictions(
            pred,
            model_id=model_id,
            trade_date=dt,
            out_root=out_root_path,
            industry_map=industry_map,
        )
        if (i + 1) % 50 == 0 or (i + 1) == len(dates):
            logger.info("[%d/%d] published %s", i + 1, len(dates), pd.Timestamp(dt).date())

    return PublishSummary(
        model_id=model_id,
        n_dates=len(dates),
        first_date=str(pd.Timestamp(dates[0]).date()),
        last_date=str(pd.Timestamp(dates[-1]).date()),
        n_predictions_total=len(pred),
        out_root=str(out_root_path.resolve()),
        observability=observability,
        shap_summary=shap_summary,
        model_artifact_path=str(artifact_meta["model_artifact_path"]),
        feature_set=list(artifact_meta["feature_set"]),
        training_dataset_hash=str(artifact_meta["training_dataset_hash"]),
    )


# ────────────────────────────────────────────────────────────────────────────
# CLI
# ────────────────────────────────────────────────────────────────────────────
def _parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser("predict_signals")
    p.add_argument("--provider-uri", required=True)
    p.add_argument("--train", nargs=2, metavar=("START", "END"), required=True)
    p.add_argument("--valid", nargs=2, metavar=("START", "END"), required=True)
    p.add_argument("--test", nargs=2, metavar=("START", "END"), required=True)
    p.add_argument("--model-id", required=True)
    p.add_argument("--signal-root", default="data/alpha")
    p.add_argument("--market", default="all")
    p.add_argument("--summary-out", type=Path, default=None)
    p.add_argument(
        "--lgbm-params-json",
        type=str,
        default=None,
        help="自定义 LightGBM 超参（JSON 字符串）；不传则用 baseline 默认",
    )
    p.add_argument(
        "--neutralize",
        choices=("none", "industry"),
        default="none",
        help="信号中性化方式；industry 用 data/industry/sw_l1.parquet",
    )
    p.add_argument(
        "--industry-cache-dir",
        default="data/industry",
        help="industry_map.fetch_industry_map 的缓存目录",
    )
    return p.parse_args()


def main() -> int:
    ensure_basic_logging(
        level=logging.INFO, fmt="%(asctime)s [%(levelname)s] %(message)s", datefmt=None
    )
    args = _parse_args()
    custom_params = json.loads(args.lgbm_params_json) if args.lgbm_params_json else None

    industry_map = None
    if args.neutralize == "industry":
        from .industry_map import load_industry_map

        industry_map = load_industry_map(args.industry_cache_dir)
        logger.info("行业中性化启用：%d 只股票有行业归属", len(industry_map))

    summary = predict_and_publish(
        provider_uri=args.provider_uri,
        train=tuple(args.train),
        valid=tuple(args.valid),
        test=tuple(args.test),
        model_id=args.model_id,
        signal_root=args.signal_root,
        market=args.market,
        lgbm_params=custom_params,
        industry_map=industry_map,
    )
    logger.info("=== DONE ===")
    body = {
        "model_id": summary.model_id,
        "n_dates": summary.n_dates,
        "first_date": summary.first_date,
        "last_date": summary.last_date,
        "n_predictions_total": summary.n_predictions_total,
        "out_root": summary.out_root,
        "observability": summary.observability,
        "shap_summary": summary.shap_summary,
        "generated_at": now_cn().isoformat(timespec="seconds"),
    }
    print(json.dumps(body, ensure_ascii=False, indent=2, allow_nan=False))
    if args.summary_out:
        args.summary_out.parent.mkdir(parents=True, exist_ok=True)
        args.summary_out.write_text(
            json.dumps(body, ensure_ascii=False, indent=2, allow_nan=False), encoding="utf-8"
        )
    return 0


__all__ = ["PublishSummary", "predict_and_publish"]


if __name__ == "__main__":
    raise SystemExit(main())
