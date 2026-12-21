"""LightGBM 参数扫描器 —— 一次加载数据，循环对比多组超参.

为什么独立写
------------
``run_baseline`` 每跑一次都要 ``prepare_dataset`` ≈ 40s（Qlib 加载 + Alpha158 抽特征 +
CSZScoreNorm）.扫 5 组就是 5 × 40 = 200s 浪费.这里只加载一次，循环训练.

CLI
::

    python -m python.research.sweep_lgbm \\
        --provider-uri data/qlib_cn_day \\
        --train 2020-01-01 2023-06-30 \\
        --valid 2023-07-01 2023-12-31 \\
        --test  2024-01-01 2025-12-31 \\
        --report-out reports/qlib_sweep.md \\
        --json-out reports/qlib_sweep.json

预设 5 组配置（按"降过拟合"递进）
------------------------------------
- ``v1_baseline``  : max_depth=6, num_leaves=63（当前 baseline）
- ``v2_shallow``   : 缩到 max_depth=4, num_leaves=31
- ``v3_regularized``: 在 v2 基础上加 L1/L2 正则
- ``v4_subsampled`` : 在 v3 基础上加 feature/bagging fraction
- ``v5_min_child``  : 在 v4 基础上加 min_child_samples 提高分裂阈值

关注列
------
- ``train_ic`` / ``valid_ic`` / ``test_ic`` —— 主指标
- ``overfit_ratio`` = |train_ic| / max(|test_ic|, 1e-12) —— ratio>1 过拟合, test≈0 退化为 inf（N-058 绝对值口径）
"""

from __future__ import annotations

import argparse
import json
import logging
from dataclasses import asdict, dataclass
from numbers import Real
from my_trader_pkg.common.tz_utils import now_cn
from pathlib import Path
from typing import Any

import pandas as pd
from my_trader_pkg.common.clock import clock

from .qlib_baseline import (
    BaselineResult,
    evaluate_predictions,
    prepare_dataset,
)
from my_trader_pkg.common.logging_setup import ensure_basic_logging

logger = logging.getLogger(__name__)


@dataclass
class SweepRun:
    name: str
    params: dict[str, object]
    result: BaselineResult
    elapsed_s: float

    def overfit_ratio(self) -> float:
        # N-058 (2026-08-16): 原 train_ic/test_ic 在 test_ic<0 时比值为负,
        # "越接近 1 越好"的解读被语义反转误导. 改绝对值口径:
        # ratio>1 = 过拟合; test 接近 0 退化为 inf.
        if self.result.test_ic == 0:
            return float("inf")
        return abs(self.result.train_ic) / max(abs(self.result.test_ic), 1e-12)

    def to_row(self) -> dict[str, object]:
        # 缺失/不可用的验证指标仅展示为空，选优读取 result 原值。
        validation: dict[str, object] = {}
        for key in ("valid_ic", "valid_rank_ic"):
            raw = getattr(self.result, key, None)
            validation[key] = (
                round(raw, 4) if not isinstance(raw, bool) and isinstance(raw, Real) else None
            )
        return {
            **self.params,
            "name": self.name,
            "train_ic": round(self.result.train_ic, 4),
            **validation,
            "test_ic": round(self.result.test_ic, 4),
            "test_rank_ic": round(self.result.test_rank_ic, 4),
            "overfit": round(self.overfit_ratio(), 1),
            "elapsed_s": round(self.elapsed_s, 1),
        }


# ────────────────────────────────────────────────────────────────────────────
# 预设配置
# ────────────────────────────────────────────────────────────────────────────
DEFAULT_PRESETS: list[tuple[str, dict[str, object]]] = [
    # name, params
    (
        "v1_baseline",
        {
            "n_estimators": 200,
            "learning_rate": 0.05,
            "max_depth": 6,
            "num_leaves": 63,
        },
    ),
    (
        "v2_shallow",
        {
            "n_estimators": 200,
            "learning_rate": 0.05,
            "max_depth": 4,
            "num_leaves": 31,
        },
    ),
    (
        "v3_regularized",
        {
            "n_estimators": 200,
            "learning_rate": 0.05,
            "max_depth": 4,
            "num_leaves": 31,
            "reg_alpha": 0.1,
            "reg_lambda": 0.1,
        },
    ),
    (
        "v4_subsampled",
        {
            "n_estimators": 300,
            "learning_rate": 0.03,
            "max_depth": 4,
            "num_leaves": 31,
            "reg_alpha": 0.1,
            "reg_lambda": 0.1,
            "colsample_bytree": 0.8,
            "subsample": 0.8,
            "subsample_freq": 5,
        },
    ),
    (
        "v5_min_child",
        {
            "n_estimators": 300,
            "learning_rate": 0.03,
            "max_depth": 4,
            "num_leaves": 31,
            "reg_alpha": 0.1,
            "reg_lambda": 0.1,
            "colsample_bytree": 0.8,
            "subsample": 0.8,
            "subsample_freq": 5,
            "min_child_samples": 200,
        },
    ),
]


# ────────────────────────────────────────────────────────────────────────────
# 核心：一次加载多次训练
# ────────────────────────────────────────────────────────────────────────────
def sweep(
    *,
    provider_uri: str | Path,
    train: tuple[str, str],
    valid: tuple[str, str],
    test: tuple[str, str],
    market: str = "all",
    region: str = "cn",
    presets: list[tuple[str, dict[str, object]]] | None = None,
) -> list[SweepRun]:
    """跑参数扫描.返回每组配置的训练结果."""
    if presets is None:
        presets = DEFAULT_PRESETS

    logger.info("准备数据 ...")
    df_train, df_valid, df_test = prepare_dataset(
        provider_uri=provider_uri,
        train=train,
        valid=valid,
        test=test,
        market=market,
        region=region,
    )
    logger.info(
        "Alpha158 抽出 %d 列；样本量 train=%d valid=%d test=%d",
        df_train["feature"].shape[1],
        len(df_train),
        len(df_valid),
        len(df_test),
    )

    runs: list[SweepRun] = []
    for name, params in presets:
        t0 = clock.wall_sec()
        logger.info("[sweep] 训练 %s — %s", name, params)
        # train_lightgbm 接受关键字参数；用 **params 透传
        # 但 train_lightgbm 当前签名是固定枚举关键字，需要注入额外 kwargs（colsample/subsample 等）.
        # 这里直接用底层 lgb.LGBMRegressor 跑，避免改 train_lightgbm 签名.
        result = _train_eval_one(df_train, df_valid, df_test, params)
        elapsed = clock.wall_sec() - t0
        runs.append(SweepRun(name=name, params=params, result=result, elapsed_s=elapsed))
        logger.info(
            "  → train_ic=%+.4f  valid_ic=%+.4f  test_ic=%+.4f  rank_ic=%+.4f  (%.1fs)",
            result.train_ic,
            result.valid_ic,
            result.test_ic,
            result.test_rank_ic,
            elapsed,
        )
    return runs


def _train_eval_one(
    df_train: pd.DataFrame,
    df_valid: pd.DataFrame,
    df_test: pd.DataFrame,
    params: dict[str, Any],
) -> BaselineResult:
    """直接用 LGBMRegressor 跑一组参数（绕过 train_lightgbm 的固定枚举签名）."""
    import lightgbm as lgb

    from .qlib_baseline import TrainedModel, _xy

    X_train, y_train, idx_train = _xy(df_train)
    X_valid, y_valid, idx_valid = _xy(df_valid)
    _, _, idx_test = _xy(df_test)

    full_params = {"random_state": 42, "verbose": -1, **params}
    model = lgb.LGBMRegressor(**full_params)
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
    return evaluate_predictions(trained, df_train, df_valid, df_test)


# ────────────────────────────────────────────────────────────────────────────
# 报告
# ────────────────────────────────────────────────────────────────────────────
def render_markdown_table(runs: list[SweepRun]) -> str:
    rows = [run.to_row() for run in runs]
    keys_first = ["name", "train_ic", "valid_ic", "test_ic", "test_rank_ic", "overfit", "elapsed_s"]
    lines = [
        "# LightGBM 超参扫描对比",
        "",
        f"_生成时间：{now_cn():%Y-%m-%d %H:%M:%S}_",
        "",
        "## IC / 过拟合对比",
        "",
        "| " + " | ".join(keys_first) + " |",
        "|" + "|".join(["---"] * len(keys_first)) + "|",
    ]
    for r in rows:
        lines.append("| " + " | ".join(str(r[k]) for k in keys_first) + " |")
    # 找赢家：valid_ic 最高
    winner = max(runs, key=lambda x: x.result.valid_ic)
    lines += [
        "",
        f"## 赢家（按 valid_ic 选）：**`{winner.name}`**",
        "",
        "```json",
        json.dumps(winner.params, ensure_ascii=False, indent=2, allow_nan=False),
        "```",
        "",
        (
            f"valid_ic={winner.result.valid_ic:+.4f}, test_ic={winner.result.test_ic:+.4f}, "
            f"test_rank_ic={winner.result.test_rank_ic:+.4f}, overfit={winner.overfit_ratio():.1f}"
        ),
        "",
        "## 解读",
        "",
        "- 看 ``valid_ic`` 选模型（test 不能参与选模决策）",
        "- ``overfit`` = |train_ic| / |test_ic|（N-058 绝对值口径）ratio>1 过拟合",
        "- ``test_rank_ic`` 比 ``test_ic`` 鲁棒，关心截面排序时优先看它",
    ]
    return "\n".join(lines)


# ────────────────────────────────────────────────────────────────────────────
# CLI
# ────────────────────────────────────────────────────────────────────────────
def _parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser("sweep_lgbm")
    p.add_argument("--provider-uri", required=True)
    p.add_argument("--train", nargs=2, metavar=("START", "END"), required=True)
    p.add_argument("--valid", nargs=2, metavar=("START", "END"), required=True)
    p.add_argument("--test", nargs=2, metavar=("START", "END"), required=True)
    p.add_argument("--market", default="all")
    p.add_argument("--report-out", type=Path, default=None)
    p.add_argument("--json-out", type=Path, default=None)
    return p.parse_args()


def main() -> int:
    ensure_basic_logging(
        level=logging.INFO, fmt="%(asctime)s [%(levelname)s] %(message)s", datefmt=None
    )
    args = _parse_args()
    runs = sweep(
        provider_uri=args.provider_uri,
        train=tuple(args.train),
        valid=tuple(args.valid),
        test=tuple(args.test),
        market=args.market,
    )
    md = render_markdown_table(runs)
    print(md)
    if args.report_out:
        args.report_out.parent.mkdir(parents=True, exist_ok=True)
        args.report_out.write_text(md, encoding="utf-8")
        logger.info("Markdown 报告 → %s", args.report_out)
    if args.json_out:
        args.json_out.parent.mkdir(parents=True, exist_ok=True)
        body = [
            {
                "name": r.name,
                "params": r.params,
                "result": asdict(r.result),
                "elapsed_s": r.elapsed_s,
                "overfit_ratio": r.overfit_ratio(),
            }
            for r in runs
        ]
        args.json_out.write_text(
            json.dumps(body, ensure_ascii=False, indent=2, allow_nan=False), encoding="utf-8"
        )
        logger.info("JSON 报告 → %s", args.json_out)
    return 0


__all__ = ["DEFAULT_PRESETS", "SweepRun", "render_markdown_table", "sweep"]


if __name__ == "__main__":
    raise SystemExit(main())
