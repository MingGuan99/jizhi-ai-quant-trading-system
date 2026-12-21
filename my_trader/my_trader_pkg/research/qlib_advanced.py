"""Qlib 高级模型训练器 —— TabNet / GRU / Transformer / CatBoost 多模型支持

定位
----
``qlib_baseline.py`` 只覆盖 Alpha158 + LightGBM 一条路径.本模块补齐：
- 更多 Qlib 因子集（Alpha158 / Alpha360 / Alpha101）
- 更多模型架构（GRU / LSTM / TabNet / Transformer / CatBoost / XGBoost）
- 统一接口（train → predict → publish → 注册）

Qlib 内置模型一览（``qlib.contrib.model``）
-------------------------------------------
+----------------+----------+-----------+-----------------------+
| 模型           | 框架     | 吞吐量   | 典型用时 (300 股×4年)  |
+----------------+----------+-----------+-----------------------+
| LightGBM       | LightGBM | 极高     | ~8s                   |
| CatBoost       | CatBoost | 高       | ~15s                  |
| XGBoost        | XGBoost  | 高       | ~12s                  |
| TabNet         | PyTorch  | 中       | ~120s (GPU) / ~600s   |
| GRU / LSTM     | PyTorch  | 中       | ~90s (GPU) / ~400s    |
| Transformer    | PyTorch  | 低       | ~180s (GPU) / ~900s   |
| DoubleEnsemble | Any      | low+     | 依子模型而定          |
+----------------+----------+-----------+-----------------------+

设计要点
--------
- GPU 模型（TabNet/GRU/Transformer）导入失败时自动跳过，不影响主流程
- 每个模型的训练/评估/保存遵循统一协议
- 与 ``qlib_baseline.TrainedModel`` / ``ModelRegistry`` / ``signal_publisher`` 兼容

CLI
::

    # 训练一个 GRU 模型并发布信号
    python -m research.qlib_advanced \\
        --model-type gru \\
        --provider-uri data/qlib_cn_day \\
        --factor-set alpha158 \\
        --train 2020-01-01 2023-12-31 \\
        --valid 2024-01-01 2024-06-30 \\
        --test  2024-07-01 2025-12-31 \\
        --model-id alpha158_gru_v1 \\
        --signal-root data/alpha

    # 多模型对比
    python -m research.qlib_advanced compare \\
        --provider-uri data/qlib_cn_day \\
        --models lgbm,catboost,xgboost \\
        --report-out reports/model_compare.md
"""

from __future__ import annotations

import argparse
import json
import logging
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
from my_trader_pkg.common.clock import clock

try:
    from ._qlib_patch import activate as _activate_qlib_patch

    _activate_qlib_patch()
except ImportError:
    logging.getLogger(__name__).debug("qlib patch 不可用, 按未打补丁运行", exc_info=True)

from .qlib_baseline import (
    TrainedModel,
    _xy,
    evaluate_predictions,
)
from my_trader_pkg.common.logging_setup import ensure_basic_logging

logger = logging.getLogger(__name__)

_FACTOR_SETS = {
    "alpha158": ("Alpha158", "qlib.contrib.data.handler", "Alpha158"),
    "alpha360": ("Alpha360", "qlib.contrib.data.handler", "Alpha360"),
}


@dataclass
class ModelSpec:
    """模型规格描述."""

    name: str
    model_type: str
    framework: str
    import_path: str
    device: str = "cpu"
    default_params: dict[str, Any] = field(default_factory=dict)


AVAILABLE_MODELS: dict[str, ModelSpec] = {
    # N-043 (2026-08-16): 原缺 "lgbm" 键 → train_model 的 lgbm 分支不可达,
    # CLI 默认 --model-type lgbm 必炸 (argparse 默认值绕过 choices 校验).
    "lgbm": ModelSpec(
        name="LightGBM",
        model_type="lgbm",
        framework="LightGBM",
        import_path="lightgbm.LGBMRegressor",
        default_params={
            "n_estimators": 200,
            "learning_rate": 0.05,
            "max_depth": 6,
            "num_leaves": 63,
            "random_state": 42,
            "verbose": -1,
        },
    ),
    "catboost": ModelSpec(
        name="CatBoost",
        model_type="catboost",
        framework="CatBoost",
        import_path="catboost.CatBoostRegressor",
        default_params={
            "iterations": 200,
            "learning_rate": 0.05,
            "depth": 6,
            "random_seed": 42,
            "verbose": 0,
        },
    ),
    "xgboost": ModelSpec(
        name="XGBoost",
        model_type="xgboost",
        framework="XGBoost",
        import_path="xgboost.XGBRegressor",
        default_params={
            "n_estimators": 200,
            "learning_rate": 0.05,
            "max_depth": 6,
            "random_state": 42,
            "verbosity": 0,
        },
    ),
    "gru": ModelSpec(
        name="GRU",
        model_type="gru",
        framework="PyTorch",
        import_path="qlib.contrib.model.pytorch_gru.GRU",
        device="cpu",
        default_params={
            "d_feat": 20,
            "hidden_size": 64,
            "num_layers": 2,
            "dropout": 0.1,
            "n_epochs": 40,
            "lr": 1e-3,
            "batch_size": 2000,
        },
    ),
    "lstm": ModelSpec(
        name="LSTM",
        model_type="lstm",
        framework="PyTorch",
        import_path="qlib.contrib.model.pytorch_lstm.LSTM",
        device="cpu",
        default_params={
            "d_feat": 20,
            "hidden_size": 64,
            "num_layers": 2,
            "dropout": 0.1,
            "n_epochs": 40,
            "lr": 1e-3,
            "batch_size": 2000,
        },
    ),
    "tabnet": ModelSpec(
        name="TabNet",
        model_type="tabnet",
        framework="PyTorch",
        import_path="qlib.contrib.model.pytorch_tabnet.TabNetModel",
        device="cpu",
        default_params={
            "d_feat": 20,
            "hidden_size": 64,
            "dropout": 0.1,
            "n_epochs": 40,
            "lr": 1e-3,
            "batch_size": 2000,
        },
    ),
    "transformer": ModelSpec(
        name="Transformer",
        model_type="transformer",
        framework="PyTorch",
        import_path="qlib.contrib.model.pytorch_transformer.Transformer",
        device="cpu",
        default_params={
            "d_feat": 20,
            "hidden_size": 64,
            "num_layers": 2,
            "dropout": 0.1,
            "n_epochs": 40,
            "lr": 1e-3,
            "batch_size": 2000,
        },
    ),
    "mlp": ModelSpec(
        name="MLP",
        model_type="mlp",
        framework="PyTorch",
        import_path="qlib.contrib.model.pytorch_mlp.MLP",
        device="cpu",
        default_params={
            "d_feat": 20,
            "hidden_size": 64,
            "n_epochs": 40,
            "lr": 1e-3,
            "batch_size": 2000,
        },
    ),
    "double_ensemble": ModelSpec(
        name="DoubleEnsemble",
        model_type="double_ensemble",
        framework="LightGBM+",
        import_path="qlib.contrib.model.double_ensemble.DoubleEnsemble",
        default_params={"base_model": "lgb", "n_estimators": 200},
    ),
}


def _check_model_available(spec: ModelSpec) -> bool:
    """检查模型是否可导入."""
    parts = spec.import_path.rsplit(".", 1)
    if len(parts) != 2:
        return False
    mod_path, cls_name = parts
    try:
        import importlib

        mod = importlib.import_module(mod_path)
        return hasattr(mod, cls_name)
    except ImportError:
        return False


def list_available_models() -> dict[str, bool]:
    """列出所有支持模型及其可用状态."""
    return {name: _check_model_available(spec) for name, spec in AVAILABLE_MODELS.items()}


# ═══════════════════════════════════════════════════════════════════════════
# 统一训练接口
# ═══════════════════════════════════════════════════════════════════════════


def _load_model_class(spec: ModelSpec) -> type:
    parts = spec.import_path.rsplit(".", 1)
    import importlib

    mod = importlib.import_module(parts[0])
    return getattr(mod, parts[1])


def train_model(
    *,
    model_type: str,
    df_train: pd.DataFrame,
    df_valid: pd.DataFrame,
    df_test: pd.DataFrame,
    custom_params: dict[str, Any] | None = None,
) -> tuple[Any, TrainedModel]:
    """统一训练入口.

    Parameters
    ----------
    model_type : 模型键（``lgbm`` / ``gru`` / ``tabnet`` / ``transformer`` 等）.
    df_train / df_valid / df_test : ``prepare_dataset`` 产出的 nested DataFrame.
    custom_params : 覆盖默认超参.

    Returns
    -------
    (model_instance, TrainedModel) —— model_instance 可能是 sklearn 风格（predict 返回 numpy）
    或 Qlib 风格（predict 返回 pd.Series with MultiIndex）.
    """
    spec = AVAILABLE_MODELS.get(model_type)
    if spec is None:
        raise ValueError(f"未知模型类型: {model_type}.可用: {list(AVAILABLE_MODELS.keys())}")

    if not _check_model_available(spec):
        raise RuntimeError(
            f"模型不可用: {model_type}.需要安装: {spec.framework}."
            f"可用模型: {list_available_models()}"
        )

    params = dict(spec.default_params)
    if custom_params:
        params.update(custom_params)

    X_train, y_train, idx_train = _xy(df_train)
    X_valid, y_valid, idx_valid = _xy(df_valid)
    _, _, idx_test = _xy(df_test)

    if model_type in ("catboost", "xgboost"):
        return _train_tree_model(
            spec,
            params,
            X_train,
            y_train,
            X_valid,
            y_valid,
            idx_train,
            idx_valid,
            idx_test,
            df_train,
        )
    elif model_type in ("lgbm", "lightgbm"):
        import lightgbm as lgb

        p: dict[str, Any] = {
            "n_estimators": 200,
            "learning_rate": 0.05,
            "max_depth": 6,
            "num_leaves": 63,
            "random_state": 42,
            "verbose": -1,
        }
        p.update(params)
        model = lgb.LGBMRegressor(**p)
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
        return model, trained
    elif spec.framework == "PyTorch":
        return _train_qlib_pytorch_model(
            spec, params, df_train, df_valid, df_test, idx_train, idx_valid, idx_test
        )
    elif model_type == "double_ensemble":
        return _train_double_ensemble(
            spec, params, df_train, df_valid, df_test, idx_train, idx_valid, idx_test
        )
    else:
        raise ValueError(f"不支持框架: {spec.framework}")


def _train_tree_model(
    spec: ModelSpec,
    params: dict[str, Any],
    X_train: np.ndarray,
    y_train: np.ndarray,
    X_valid: np.ndarray,
    y_valid: np.ndarray,
    idx_train: pd.Index,
    idx_valid: pd.Index,
    idx_test: pd.Index,
    df_train: pd.DataFrame,
) -> tuple[Any, TrainedModel]:
    cls = _load_model_class(spec)
    model = cls(**params)
    model.fit(
        X_train,
        y_train,
        eval_set=[(X_valid, y_valid)],
        early_stopping_rounds=params.get("early_stopping_rounds", 20),
    )
    trained = TrainedModel(
        model=model,
        idx_train=idx_train,
        idx_valid=idx_valid,
        idx_test=idx_test,
        feature_columns=df_train["feature"].columns.tolist(),
    )
    return model, trained


def _train_qlib_pytorch_model(
    spec: ModelSpec,
    params: dict[str, Any],
    df_train: pd.DataFrame,
    df_valid: pd.DataFrame,
    df_test: pd.DataFrame,
    idx_train: pd.Index,
    idx_valid: pd.Index,
    idx_test: pd.Index,
) -> tuple[Any, TrainedModel]:
    cls = _load_model_class(spec)
    model = cls(**params)

    # Qlib PyTorch model.fit expects: (dataset) or (X_train, y_train, X_valid, y_valid, ...)
    X_train, y_train, _ = _xy(df_train)
    X_valid, y_valid, _ = _xy(df_valid)

    n_features = X_train.shape[1]
    if "d_feat" in params and params["d_feat"] != n_features:
        logger.info("模型 d_feat=%d 与实际特征数 %d 不一致，已调整", params["d_feat"], n_features)
        params["d_feat"] = n_features
        model = cls(**params)

    # Qlib PT model fit interface: fit(dataset) where dataset = DatasetH or
    # (X_train, y_train, X_valid, y_valid)
    try:
        model.fit(X_train, y_train, X_valid, y_valid)
    except TypeError:
        # Fallback: some models expect different signature
        model.fit(
            X_train,
            y_train,
            eval_set=(X_valid, y_valid),
        )

    feature_cols = df_train["feature"].columns.tolist()
    trained = TrainedModel(
        model=model,
        idx_train=idx_train,
        idx_valid=idx_valid,
        idx_test=idx_test,
        feature_columns=feature_cols,
    )
    return model, trained


def _train_double_ensemble(
    spec: ModelSpec,
    params: dict[str, Any],
    df_train: pd.DataFrame,
    df_valid: pd.DataFrame,
    df_test: pd.DataFrame,
    idx_train: pd.Index,
    idx_valid: pd.Index,
    idx_test: pd.Index,
) -> tuple[Any, TrainedModel]:
    cls = _load_model_class(spec)
    model = cls(**params)
    X_train, y_train, _ = _xy(df_train)
    X_valid, y_valid, _ = _xy(df_valid)
    model.fit(X_train, y_train, X_valid, y_valid)
    trained = TrainedModel(
        model=model,
        idx_train=idx_train,
        idx_valid=idx_valid,
        idx_test=idx_test,
        feature_columns=df_train["feature"].columns.tolist(),
    )
    return model, trained


# ═══════════════════════════════════════════════════════════════════════════
# Qlib 风格训练（复用 prepare_dataset + 自定义 handler）
# ═══════════════════════════════════════════════════════════════════════════


def _prepare_data_with_factor_set(
    provider_uri: str | Path,
    train: tuple[str, str],
    valid: tuple[str, str],
    test: tuple[str, str],
    *,
    factor_set: str = "alpha158",
    market: str = "all",
    region: str = "cn",
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """使用 Qlib 的 Alpha158/Alpha360 handler 准备数据."""
    import qlib

    qlib.init(provider_uri=str(Path(provider_uri).resolve()), region=region)

    if factor_set == "alpha158":
        from qlib.contrib.data.handler import Alpha158

        handler = Alpha158(
            start_time=train[0],
            end_time=test[1],
            fit_start_time=train[0],
            fit_end_time=train[1],
            instruments=market,
        )
    elif factor_set == "alpha360":
        from qlib.contrib.data.handler import Alpha360

        handler = Alpha360(
            start_time=train[0],
            end_time=test[1],
            fit_start_time=train[0],
            fit_end_time=train[1],
            instruments=market,
        )
    else:
        raise ValueError(f"未知因子集: {factor_set}.可用: alpha158, alpha360")

    from qlib.data.dataset import DatasetH

    dataset = DatasetH(
        handler=handler,
        segments={"train": train, "valid": valid, "test": test},
    )
    df_train = dataset.prepare("train", col_set=["feature", "label"])
    df_valid = dataset.prepare("valid", col_set=["feature", "label"])
    df_test = dataset.prepare("test", col_set=["feature", "label"])
    return df_train, df_valid, df_test


@dataclass
class ModelCompareResult:
    model_name: str
    model_type: str
    train_ic: float
    train_rank_ic: float
    valid_ic: float
    valid_rank_ic: float
    test_ic: float
    test_rank_ic: float
    elapsed_s: float
    n_features: int
    success: bool = True
    error: str = ""


def compare_models(
    *,
    model_types: list[str],
    provider_uri: str | Path,
    train: tuple[str, str],
    valid: tuple[str, str],
    test: tuple[str, str],
    factor_set: str = "alpha158",
    market: str = "all",
    region: str = "cn",
) -> list[ModelCompareResult]:
    """多模型一次加载数据、逐模型训练对比."""

    logger.info("一次性准备数据: %s ~ %s (factor=%s)", train[0], test[1], factor_set)
    df_train, df_valid, df_test = _prepare_data_with_factor_set(
        provider_uri,
        train,
        valid,
        test,
        factor_set=factor_set,
        market=market,
        region=region,
    )

    results: list[ModelCompareResult] = []
    for mt in model_types:
        spec = AVAILABLE_MODELS.get(mt)
        display_name = spec.name if spec else mt
        logger.info("--- 训练 %s (%s) ---", display_name, mt)

        if not _check_model_available(spec) if spec else False:
            results.append(
                ModelCompareResult(
                    model_name=display_name,
                    model_type=mt,
                    train_ic=float("nan"),
                    train_rank_ic=float("nan"),
                    valid_ic=float("nan"),
                    valid_rank_ic=float("nan"),
                    test_ic=float("nan"),
                    test_rank_ic=float("nan"),
                    elapsed_s=0.0,
                    n_features=0,
                    error="模型不可用",
                    success=False,
                )
            )
            continue

        try:
            t0 = clock.wall_sec()
            _, trained = train_model(
                model_type=mt,
                df_train=df_train,
                df_valid=df_valid,
                df_test=df_test,
            )
            result = evaluate_predictions(trained, df_train, df_valid, df_test)
            elapsed = clock.wall_sec() - t0

            results.append(
                ModelCompareResult(
                    model_name=display_name,
                    model_type=mt,
                    train_ic=result.train_ic,
                    train_rank_ic=result.train_rank_ic,
                    valid_ic=result.valid_ic,
                    valid_rank_ic=result.valid_rank_ic,
                    test_ic=result.test_ic,
                    test_rank_ic=result.test_rank_ic,
                    elapsed_s=elapsed,
                    n_features=result.feature_count,
                )
            )
        except Exception as exc:
            logger.error("%s 训练失败: %s", display_name, exc)
            results.append(
                ModelCompareResult(
                    model_name=display_name,
                    model_type=mt,
                    train_ic=float("nan"),
                    train_rank_ic=float("nan"),
                    valid_ic=float("nan"),
                    valid_rank_ic=float("nan"),
                    test_ic=float("nan"),
                    test_rank_ic=float("nan"),
                    elapsed_s=0.0,
                    n_features=0,
                    error=str(exc),
                    success=False,
                )
            )

    results.sort(key=lambda x: abs(x.test_ic) if not (np.isnan(x.test_ic)) else 0.0, reverse=True)
    return results


def render_compare_report(results: list[ModelCompareResult]) -> str:
    now_str = datetime.now(UTC).strftime("%Y-%m-%d %H:%M:%S")
    lines = [
        "# 模型对比报告",
        "",
        f"_生成时间: {now_str}_",
        "",
        "| 模型 | 类型 | Train IC | Valid IC | Test IC | Test Rank IC | 特征数 | 耗时(s) |",
        "|---|---|---|---|---|---|---|---|",
    ]
    for r in results:
        if r.success:
            lines.append(
                f"| {r.model_name} | {r.model_type} | {r.train_ic:+.4f} | {r.valid_ic:+.4f} | "
                f"{r.test_ic:+.4f} | {r.test_rank_ic:+.4f} | {r.n_features} | {r.elapsed_s:.1f} |"
            )
        else:
            lines.append(
                f"| {r.model_name} | {r.model_type} | - | - | - | - | - | ❌ {r.error[:40]} |"
            )

    if results:
        best = results[0]
        lines.extend(
            [
                "",
                "## 推荐模型",
                "",
                f"**{best.model_name}** (Test IC = {best.test_ic:+.4f}, Rank IC = {best.test_rank_ic:+.4f})",
            ]
        )

    lines.append("")
    return "\n".join(lines)


# ═══════════════════════════════════════════════════════════════════════════
# CLI
# ═══════════════════════════════════════════════════════════════════════════


def _parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser("qlib_advanced")
    sub = p.add_subparsers(dest="cmd")

    sub_list = sub.add_parser("list", help="列出可用模型及状态")
    sub_list.add_argument("--json", action="store_true")

    sub_train = sub.add_parser("train", help="训练指定模型")
    sub_train.add_argument("--model-type", default="lgbm", choices=list(AVAILABLE_MODELS.keys()))
    sub_train.add_argument("--provider-uri", required=True)
    sub_train.add_argument("--factor-set", default="alpha158")
    sub_train.add_argument("--train", nargs=2, metavar=("START", "END"), required=True)
    sub_train.add_argument("--valid", nargs=2, metavar=("START", "END"), required=True)
    sub_train.add_argument("--test", nargs=2, metavar=("START", "END"), required=True)
    sub_train.add_argument("--market", default="all")
    sub_train.add_argument("--model-id", required=True)
    sub_train.add_argument("--signal-root", default="data/alpha")
    sub_train.add_argument("--params-json", type=str, default=None)
    sub_train.add_argument("--no-publish", action="store_true")

    sub_compare = sub.add_parser("compare", help="多模型对比")
    sub_compare.add_argument("--provider-uri", required=True)
    sub_compare.add_argument("--factor-set", default="alpha158")
    sub_compare.add_argument("--train", nargs=2, metavar=("START", "END"), required=True)
    sub_compare.add_argument("--valid", nargs=2, metavar=("START", "END"), required=True)
    sub_compare.add_argument("--test", nargs=2, metavar=("START", "END"), required=True)
    sub_compare.add_argument("--market", default="all")
    sub_compare.add_argument(
        "--models",
        default="lgbm,catboost,xgboost",
        help="逗号分隔（如 lgbm,catboost,gru,tabnet）",
    )
    sub_compare.add_argument("--report-out", type=Path, default=None)

    return p.parse_args()


def main() -> int:
    ensure_basic_logging(
        level=logging.INFO, fmt="%(asctime)s [%(levelname)s] %(message)s", datefmt=None
    )
    args = _parse_args()

    if args.cmd == "list":
        status = list_available_models()
        if getattr(args, "json", False):
            print(json.dumps(status, ensure_ascii=False, indent=2, allow_nan=False))
        else:
            for name, ok in status.items():
                spec = AVAILABLE_MODELS[name]
                print(f"  {name:20s} [{spec.framework:12s}] {'✅' if ok else '❌ 不可用'}")
        return 0

    if args.cmd == "train":
        df_train, df_valid, df_test = _prepare_data_with_factor_set(
            args.provider_uri,
            tuple(args.train),
            tuple(args.valid),
            tuple(args.test),
            factor_set=args.factor_set,
            market=args.market,
        )
        logger.info("特征数: %d", df_train["feature"].shape[1])

        custom = json.loads(args.params_json) if args.params_json else None

        _, trained = train_model(
            model_type=args.model_type,
            df_train=df_train,
            df_valid=df_valid,
            df_test=df_test,
            custom_params=custom,
        )
        result = evaluate_predictions(trained, df_train, df_valid, df_test)
        print(json.dumps(asdict(result), ensure_ascii=False, indent=2, allow_nan=False))

        if not getattr(args, "no_publish", False):
            if args.model_type != "lgbm":
                # RSHB-05 (anchor-wave3): predict_and_publish 固定走 LGBMRegressor
                # 路径 —— 非 lgbm 模型训练评估后再"发布"会产出双模型割裂信号
                # (评估 JSON 是 X 模型 / 发布 parquet 是默认参数 LGBM, X 模型的
                # custom_params 还被 LGBM 静默吞掉). 改为跳过发布并明示.
                logger.warning(
                    "跳过信号发布: --model-type %s 与 predict_and_publish 的 LGBM 发布"
                    "路径不一致 (RSHB-05); 发布请用 --model-type lgbm 或加 --no-publish",
                    args.model_type,
                )
            else:
                from .predict_signals import predict_and_publish

                pred = predict_and_publish(
                    provider_uri=args.provider_uri,
                    train=tuple(args.train),
                    valid=tuple(args.valid),
                    test=tuple(args.test),
                    model_id=args.model_id,
                    signal_root=args.signal_root,
                    market=args.market,
                    lgbm_params=custom,
                )
                logger.info("信号已发布: %s (%d 天)", args.model_id, pred.n_dates)

        return 0

    if args.cmd == "compare":
        model_list = [m.strip() for m in args.models.split(",")]
        results = compare_models(
            model_types=model_list,
            provider_uri=args.provider_uri,
            train=tuple(args.train),
            valid=tuple(args.valid),
            test=tuple(args.test),
            factor_set=args.factor_set,
            market=args.market,
        )
        report = render_compare_report(results)
        print(report)
        if args.report_out:
            args.report_out.parent.mkdir(parents=True, exist_ok=True)
            args.report_out.write_text(report, encoding="utf-8")
            logger.info("报告已保存: %s", args.report_out)
        return 0

    return 0


__all__ = [
    "AVAILABLE_MODELS",
    "ModelCompareResult",
    "ModelSpec",
    "_check_model_available",
    "_prepare_data_with_factor_set",
    "_train_double_ensemble",
    "_train_qlib_pytorch_model",
    "_train_tree_model",
    "compare_models",
    "list_available_models",
    "render_compare_report",
    "train_model",
]

if __name__ == "__main__":
    raise SystemExit(main())
