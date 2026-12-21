"""Alpha158 + LightGBM Baseline —— 跑 IC / Rank IC，输出 Markdown 报告

工作流
------
1. 调 ``qlib.init(provider_uri=...)`` 接入 ``qlib_dump`` 产出的 bin 目录
2. 用 Alpha158 handler（158 个量价因子的标准集）抽特征
3. 训：sklearn API 的 LightGBM 回归器；目标 = 未来 N 日收益（默认 ``Ref($close, -2)/Ref($close, -1) - 1``）
4. 评：IC / Rank IC（按日截面，Pearson / Spearman）
5. 写 markdown 报告 + 通过 MLflow 记录参数 / 指标 / artifact

CLI 用法（开发阶段）
::

    python -m python.research.qlib_baseline \\
        --provider-uri data/qlib_cn_day \\
        --train 2020-01-01 2023-12-31 \\
        --valid 2024-01-01 2024-06-30 \\
        --test  2024-07-01 2025-12-31 \\
        --report-out reports/qlib_baseline.md

设计要点
--------
- **离线**，与实盘进程零耦合
- 不引入 GPU 依赖；LightGBM CPU 默认参数即可
- mlflow run 名 = ``alpha158_lgbm_<YYYYMMDD_HHMMSS>``，落到 ``mlruns/``
- ``prepare_dataset`` / ``train_lightgbm`` / ``evaluate_predictions`` 三块独立可复用
  （``predict_signals.py`` 复用前两块产出每日截面预测）
"""

from __future__ import annotations

import argparse
import json
import logging
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from my_trader_pkg.common.tz_utils import now_cn
from pathlib import Path
from typing import Any
from uuid import uuid4

import numpy as np
import pandas as pd
from my_trader_pkg.common.atomic_io import atomic_write_file
from my_trader_pkg.common.logging_setup import ensure_basic_logging

try:
    from ._qlib_patch import activate as _activate_qlib_patch

    _activate_qlib_patch()
except ImportError:
    logging.getLogger(__name__).debug("qlib patch 不可用, 按未打补丁运行", exc_info=True)

logger = logging.getLogger(__name__)


@dataclass
class BaselineResult:
    train_ic: float
    train_rank_ic: float
    valid_ic: float
    valid_rank_ic: float
    test_ic: float
    test_rank_ic: float
    n_train: int
    n_valid: int
    n_test: int
    feature_count: int
    model: str = "LightGBM"


@dataclass
class TrainedModel:
    """训练产物.下游（predict_signals）只关心 model + idx_test/test 段索引."""

    model: object  # lgb.LGBMRegressor
    idx_train: pd.Index
    idx_valid: pd.Index
    idx_test: pd.Index
    feature_columns: list[str] = field(default_factory=list)


# ────────────────────────────────────────────────────────────────────────────
# 1. 数据准备
# ────────────────────────────────────────────────────────────────────────────
def prepare_dataset(
    *,
    provider_uri: str | Path,
    train: tuple[str, str],
    valid: tuple[str, str],
    test: tuple[str, str],
    market: str = "all",
    region: str = "cn",
    fit: tuple[str, str] | None = None,
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """初始化 Qlib + 抽 Alpha158 + 切分三段.

    返回 ``(df_train, df_valid, df_test)``，每个都是 MultiIndex(instrument, datetime) 的
    嵌套列 DataFrame：``df["feature"]`` (158 列) + ``df["label"]`` (1 列).

    Parameters
    ----------
    fit:
        归一化(ZScoreNorm)统计量的 fit 窗 ``(start, end)``。缺省 ``None`` = 跟随
        ``train`` 段（既有行为，单次切分调用方语义不变）。**多段复用同一面板的
        rolling 调用方必须显式传**：train 段被撑到全历史时，缺省会令 fit 窗含
        全部 OOS 段 —— ZScoreNorm 统计量含被评估段未来数据（N-003 embargo 被
        归一化层绕过，2026-09-15 收口）。fit 上界应取「最早段 train 末」，
        对任何段 k 都满足 fit_end <= 段 k predict 起点，零泄漏。
    """
    import qlib
    from qlib.contrib.data.handler import Alpha158
    from qlib.data.dataset import DatasetH

    qlib.init(provider_uri=str(Path(provider_uri).resolve()), region=region)

    fit_start, fit_end = fit if fit is not None else train
    handler = Alpha158(
        start_time=train[0],
        end_time=test[1],
        fit_start_time=fit_start,
        fit_end_time=fit_end,
        instruments=market,
    )
    dataset = DatasetH(
        handler=handler,
        segments={"train": train, "valid": valid, "test": test},
    )
    df_train = dataset.prepare("train", col_set=["feature", "label"])
    df_valid = dataset.prepare("valid", col_set=["feature", "label"])
    df_test = dataset.prepare("test", col_set=["feature", "label"])
    return df_train, df_valid, df_test


def _xy(df: pd.DataFrame, *, require_label: bool = True) -> tuple[np.ndarray, np.ndarray, pd.Index]:
    """从 (feature, label) 嵌套 DataFrame 抽 X/y 并 dropna 对齐 index.

    RSHB-02 (anchor-wave3): 预测路径只需 feature —— Alpha158 label 是 horizon=2
    前向收益, OOS 段尾 2 个交易日的未来收益未实现恒 NaN, 按 label.notna()
    过滤会把「最新需发布信号的日期」整日丢弃 (与 daily_alpha._needs_retrain
    benchmark=今天组合成每日全量重训死循环). require_label=False 时不过滤
    label, 供 predict 使用 (训练/评估路径保持原口径不变).
    """
    y = df["label"].iloc[:, 0]
    X = df["feature"]
    mask = y.notna() if require_label else X.notna().any(axis=1)
    return X[mask].values, y[mask].values, df.index[mask]


# ────────────────────────────────────────────────────────────────────────────
# 2. 训练
# ────────────────────────────────────────────────────────────────────────────
def train_lightgbm(
    df_train: pd.DataFrame,
    df_valid: pd.DataFrame,
    df_test: pd.DataFrame,
    *,
    n_estimators: int = 200,
    learning_rate: float = 0.05,
    max_depth: int = 6,
    num_leaves: int = 63,
    early_stopping_rounds: int = 20,
    random_state: int = 42,
) -> TrainedModel:
    """训 LightGBM 回归器.test 段的 idx 同时返回，方便下游做 predict + publish."""
    import lightgbm as lgb

    X_train, y_train, idx_train = _xy(df_train)
    X_valid, y_valid, idx_valid = _xy(df_valid)
    _, _, idx_test = _xy(df_test)

    model = lgb.LGBMRegressor(
        n_estimators=n_estimators,
        learning_rate=learning_rate,
        max_depth=max_depth,
        num_leaves=num_leaves,
        random_state=random_state,
        verbose=-1,
    )
    model.fit(
        X_train,
        y_train,
        eval_set=[(X_valid, y_valid)],
        callbacks=[lgb.early_stopping(early_stopping_rounds, verbose=False)],
    )
    return TrainedModel(
        model=model,
        idx_train=idx_train,
        idx_valid=idx_valid,
        idx_test=idx_test,
        feature_columns=df_train["feature"].columns.tolist(),
    )


def summarize_lgbm_observability(
    model: Any,
    feature_columns: list[str],
    *,
    top_n: int = 20,
) -> dict[str, Any]:
    """抽取 LightGBM 训练后**现成**的两个可观测量, 并按 ``feature_columns`` 对齐命名.

    动机
    ----
    sklearn API 的 ``LGBMRegressor`` 训完即带 ``best_iteration_`` (early_stopping 选出的
    最优迭代数) 与 ``feature_importances_`` (gain/split 重要度 ndarray), 但本仓训练链
    (``train_lightgbm`` / ``predict_signals`` / ``rolling_train``) 全程只 ``model.predict``,
    这两个零成本的量白白丢弃. 本函数把它们捞回来交给 ``ModelRegistry`` 落库.

    命名对齐(⚠️关键)
    ----------------
    ``feature_importances_`` 是按**训练时列顺序**的匿名 ndarray —— 因为 ``_xy`` 把
    DataFrame ``.values`` 转 numpy 时丢了列名. 必须用训练时存好的 ``feature_columns``
    (158 个 Alpha158 因子名, 见 ``TrainedModel.feature_columns``) 一一对齐, 否则只剩
    匿名下标无从解读. 长度不符时宁可省略也不瞎对齐.

    Returns
    -------
    dict, 任一量缺失/无意义则对应键省略:
    - ``best_iteration``         : int, early_stopping 选出的最优迭代数 (>0 才记;
                                   无 early_stopping 时 ``best_iteration_==0``, 视为无意义)
    - ``feature_importance_top`` : list[{"feature","importance"}], 按重要度降序取 top_n
    - ``n_features``             : int, 特征总数
    """
    out: dict[str, Any] = {}

    best_iter = getattr(model, "best_iteration_", None)
    if isinstance(best_iter, (int, np.integer)) and int(best_iter) > 0:
        out["best_iteration"] = int(best_iter)

    importances = getattr(model, "feature_importances_", None)
    if importances is not None and feature_columns and len(importances) == len(feature_columns):
        paired = sorted(
            zip(feature_columns, importances, strict=False),
            key=lambda kv: float(kv[1]),
            reverse=True,
        )
        out["feature_importance_top"] = [
            {"feature": str(name), "importance": int(imp)} for name, imp in paired[:top_n]
        ]
        out["n_features"] = len(feature_columns)

    return out


def predict_test_segment(trained: TrainedModel, df_test: pd.DataFrame) -> pd.Series:
    """对 test 段做 predict，返回 MultiIndex(instrument, datetime) 的预测分数 Series.

    RSHB-02: 预测切片不过滤 label (段尾 label 未实现日也要出信号).
    """
    X_test, _, idx_test = _xy(df_test, require_label=False)
    pred = trained.model.predict(X_test)  # type: ignore[attr-defined]
    return pd.Series(pred, index=idx_test, name="pred")


def compute_shap_summary(
    model: object,
    X: np.ndarray | pd.DataFrame,
    *,
    feature_columns: list[str],
    top_n: int = 20,
    max_samples: int | None = None,
) -> dict[str, object]:
    """用 LightGBM 原生 ``pred_contrib`` 算每特征 SHAP 贡献，聚合成可读 top-N 摘要.

    关键设计（务必照此, 否则要么报错要么得到无意义匿名下标）
    --------------------------------------------------------
    - **走 Booster, 不走 sklearn wrapper**：``pred_contrib`` 是底层 ``Booster.predict``
      的 kwarg；sklearn ``LGBMRegressor.predict`` 不接受它（``TypeError``）。传入若是
      ``LGBMRegressor`` 则取其 ``.booster_``，若已是 ``Booster`` 则直接用。
    - **最后一列是 base/expected value**：``Booster.predict(X, pred_contrib=True)`` 返回
      ``(n_samples, n_features + 1)``，最后一列对所有样本相同（模型期望输出），其余列是
      各特征对该样本预测的贡献。
    - **贡献值必须命名**：``_xy`` 把特征 ``.values`` 转 numpy 丢了列名，所以这里要求显式
      传入训练时存好的 ``feature_columns``（``TrainedModel.feature_columns``）对齐 Alpha158
      因子名；列名个数与特征数对不上时退化为 ``f{i}`` 匿名下标（不崩）。

    Parameters
    ----------
    model : ``lgb.LGBMRegressor``（取 ``.booster_``）或 ``lgb.Booster``。
    X : 与训练同列序的特征矩阵（``_xy`` 产出的 numpy 即可）。
    feature_columns : 与 X 列一一对应的特征名（一般是 ``TrainedModel.feature_columns``）。
    top_n : 取 |贡献| 均值最大的前 N 个特征。
    max_samples : 仅用前 N 行样本算（None=全量）；生产可设上限控开销。

    Returns
    -------
    ``{"top_features": [{"feature", "mean_abs_contrib", "mean_contrib", "direction"}...],
       "base_value": float, "n_samples": int, "n_features": int}``
    ``top_features`` 按 ``mean_abs_contrib`` 降序，``direction`` 取 ``mean_contrib`` 符号。
    """
    booster = model.booster_ if hasattr(model, "booster_") else model

    arr = X.to_numpy() if hasattr(X, "to_numpy") else np.asarray(X)
    arr = np.atleast_2d(np.asarray(arr, dtype=float))
    if max_samples is not None and arr.shape[0] > max_samples:
        arr = arr[:max_samples]
    n_samples = int(arr.shape[0])
    if n_samples == 0:
        return {
            "top_features": [],
            "base_value": 0.0,
            "n_samples": 0,
            "n_features": int(arr.shape[1]) if arr.ndim == 2 else 0,
        }

    # 关键：走 Booster 的 pred_contrib —— 形如 (n_samples, n_features + 1)
    contribs = np.asarray(booster.predict(arr, pred_contrib=True))  # type: ignore[union-attr]
    base_value = float(contribs[:, -1].mean())
    feat_contrib = contribs[:, :-1]
    n_features = int(feat_contrib.shape[1])

    # 命名对齐：长度一致用真实列名，否则退化匿名下标
    if len(feature_columns) == n_features:
        names = list(feature_columns)
    else:
        names = [f"f{i}" for i in range(n_features)]

    mean_abs = np.abs(feat_contrib).mean(axis=0)
    mean_signed = feat_contrib.mean(axis=0)
    keep = max(0, min(int(top_n), n_features))
    order = np.argsort(mean_abs)[::-1][:keep]

    top_features: list[dict[str, object]] = []
    for idx in order:
        signed = float(mean_signed[idx])
        direction = "+" if signed > 1e-12 else "-" if signed < -1e-12 else "0"
        top_features.append(
            {
                "feature": names[idx],
                "mean_abs_contrib": float(mean_abs[idx]),
                "mean_contrib": signed,
                "direction": direction,
            }
        )

    return {
        "top_features": top_features,
        "base_value": base_value,
        "n_samples": n_samples,
        "n_features": n_features,
    }


# ────────────────────────────────────────────────────────────────────────────
# 2.5 模型 artifact 持久化 / 加载 / 数据指纹（"训完就丢"缺口的修复）
#
# 与 summarize_lgbm_observability(#709) / compute_shap_summary(#711) 正交：那两个
# 抽"训完即丢的现成量"写进 registry 元数据，本节解决更底层的"模型权重本体根本不
# 落盘"——训出的 LGBMRegressor 出完信号即随进程退出，registry 的 model_artifact_path
# 永远空串，致 inference_gateway 多版本路由 / champion 切换回滚无真模型可加载。
# ────────────────────────────────────────────────────────────────────────────
def save_lgbm_artifact(model: object, path: str | Path) -> str:
    """用 LightGBM 原生 ``save_model`` 把模型存成 txt（跨版本最稳，非 pickle）.

    - 接受 sklearn ``LGBMRegressor``（内部取 ``.booster_``）或裸 ``Booster``.
    - early_stopping 时按 ``best_iteration`` 截断保存，保证 ``Booster(model_file=path)``
      的 ``predict`` 与原 regressor 一致（裸 Booster 默认用全部树会偏离）.

    每次只创建缺失目标，已有路径一律拒绝（含相同内容的重复调用）。
    序列化先写自身独占临时文件，完整写成后原子占用目标名；失败不改旧文件。
    返回落盘的绝对路径字符串；自动建父目录。
    """
    booster = model.booster_ if hasattr(model, "booster_") else model
    if not hasattr(booster, "save_model"):
        raise TypeError(
            f"save_lgbm_artifact 需要 LGBMRegressor/Booster; got {type(model).__name__}"
        )
    best_iter = getattr(model, "best_iteration_", None)
    if best_iter is None:
        best_iter = getattr(booster, "best_iteration", None)
    num_iteration = best_iter if (isinstance(best_iter, int) and best_iter > 0) else None
    target = Path(path)
    # 只规范父目录；末级若是悬空链接也属已占用，不能跟随它新建权重。
    out = target.parent.resolve() / target.name

    def write_model(tmp: Path) -> None:
        booster.save_model(str(tmp), num_iteration=num_iteration)
        if tmp.stat().st_size == 0:
            raise ValueError("模型序列化未生成有效内容")

    atomic_write_file(out, write_model, durable=True, overwrite=False)
    return str(out)


def load_lgbm_booster(path: str | Path) -> Any:
    """从原生 txt 反序列化 ``lgb.Booster``；与 :func:`save_lgbm_artifact` 配对."""
    import lightgbm as lgb

    return lgb.Booster(model_file=str(path))


def compute_training_dataset_hash(
    *,
    feature_columns: list[str],
    train_bounds: tuple[str, str],
    n_rows: int,
    x_sample: object | None = None,
) -> str:
    """对训练数据指纹做确定性哈希（特征空间 + 训练区间 + 样本量 + 数值指纹）.

    N-044 (2026-08-16): 原只哈希"形状"(列名+区间+行数), 同形状不同数值的数据
    指纹相同 → 数据损坏后重训同区间同规模无法暴露. 现在 x_sample (训练特征
    矩阵, 最多取前 1M 个 float) 的字节级哈希纳入 payload. 写进
    ``model_versions.training_dataset_hash`` 供血缘 / 复现核对. 取 sha256
    前 16 hex；特征列排序后参与，与列序无关.
    """
    import hashlib

    payload_parts = [
        ",".join(sorted(feature_columns)),
        str(train_bounds[0]),
        str(train_bounds[1]),
        str(int(n_rows)),
    ]
    if x_sample is not None:
        arr = np.asarray(x_sample, dtype=np.float64).reshape(-1)
        if arr.size:
            payload_parts.append(hashlib.sha256(arr[:1_000_000].tobytes()).hexdigest()[:16])
    payload = "|".join(payload_parts)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:16]


def build_artifact_metadata(
    model: object,
    *,
    model_id: str,
    feature_columns: list[str],
    train_bounds: tuple[str, str],
    n_rows: int,
    artifact_dir: str | Path | None = "data/model_artifacts",
    artifact_path: str | Path | None = None,
    timestamp: str | None = None,
    x_sample: object | None = None,
) -> dict[str, Any]:
    """训练入口统一收口：落盘模型本体 + 算数据指纹，打包成可直接喂
    ``ModelRegistry.create_version`` 的元数据 dict（``model_artifact_path`` /
    ``feature_set`` / ``training_dataset_hash``）.

    全程 **best-effort**：落盘失败只 warning，**绝不**阻断信号生产（信号是关键产出，
    模型 artifact 是治理增量）.失败时 ``model_artifact_path`` 退化为空串.

    SHAP 不在此处算 —— 由 :func:`compute_shap_summary`(#711) 独立负责、经训练入口
    单独透传，本节只管模型权重本体的落盘.

    artifact 落盘约定：``<artifact_dir>/<model_id>/<model_id>__<时间戳>__<UUID>.txt``（与信号
    ``data/alpha/<model_id>/<date>.parquet`` 同构的按 model_id 分目录）.显式传
    ``artifact_path`` 指定独占目标；已有路径一律拒绝并返回空 artifact，不复用旧权重。
    时间戳只供观察；每次保存分配独立身份，最终独占落位仍防 UUID 碰撞或同名竞争。
    """
    meta: dict[str, Any] = {
        "model_artifact_path": "",
        "feature_set": list(feature_columns),
        "training_dataset_hash": "",
    }
    try:
        meta["training_dataset_hash"] = compute_training_dataset_hash(
            feature_columns=feature_columns,
            train_bounds=train_bounds,
            n_rows=n_rows,
            x_sample=x_sample,
        )
    except Exception as exc:
        logger.warning("[%s] training_dataset_hash 计算失败: %s", model_id, exc)
    try:
        path = artifact_path
        if path is None:
            stamp = timestamp or datetime.now(UTC).strftime("%Y%m%d_%H%M%S")  # N-051: 统一 UTC
            base = Path(artifact_dir or "data/model_artifacts") / model_id
            path = base / f"{model_id}__{stamp}__{uuid4().hex}.txt"
        meta["model_artifact_path"] = save_lgbm_artifact(model, path)
    except Exception as exc:
        logger.warning("[%s] 模型 artifact 落盘失败（不影响信号生产）: %s", model_id, exc)
        meta["model_artifact_path"] = ""
    return meta


# ────────────────────────────────────────────────────────────────────────────
# 3. 评估
# ────────────────────────────────────────────────────────────────────────────
def _calc_ic(pred: pd.Series, label: pd.Series) -> tuple[float, float]:
    """按日截面算 IC / Rank IC，再对所有日取均值."""
    df = pd.concat([pred.rename("pred"), label.rename("label")], axis=1).dropna()
    if df.empty:
        return float("nan"), float("nan")
    by_date = df.groupby(level="datetime")
    ic = by_date.apply(lambda g: g["pred"].corr(g["label"])).mean()
    rank_ic = by_date.apply(lambda g: g["pred"].corr(g["label"], method="spearman")).mean()
    return float(ic), float(rank_ic)


def evaluate_predictions(
    trained: TrainedModel,
    df_train: pd.DataFrame,
    df_valid: pd.DataFrame,
    df_test: pd.DataFrame,
) -> BaselineResult:
    """三段都跑 predict + 算 IC/Rank IC，打包成 BaselineResult."""
    X_train, _, idx_train = _xy(df_train)
    X_valid, _, idx_valid = _xy(df_valid)
    X_test, _, idx_test = _xy(df_test)

    pred_train = pd.Series(trained.model.predict(X_train), index=idx_train)  # type: ignore[attr-defined]
    pred_valid = pd.Series(trained.model.predict(X_valid), index=idx_valid)  # type: ignore[attr-defined]
    pred_test = pd.Series(trained.model.predict(X_test), index=idx_test)  # type: ignore[attr-defined]

    label_train = df_train["label"].iloc[:, 0].dropna()
    label_valid = df_valid["label"].iloc[:, 0].dropna()
    label_test = df_test["label"].iloc[:, 0].dropna()

    train_ic, train_rank = _calc_ic(pred_train, label_train)
    valid_ic, valid_rank = _calc_ic(pred_valid, label_valid)
    test_ic, test_rank = _calc_ic(pred_test, label_test)

    return BaselineResult(
        train_ic=train_ic,
        train_rank_ic=train_rank,
        valid_ic=valid_ic,
        valid_rank_ic=valid_rank,
        test_ic=test_ic,
        test_rank_ic=test_rank,
        n_train=len(idx_train),
        n_valid=len(idx_valid),
        n_test=len(idx_test),
        feature_count=len(trained.feature_columns),
    )


# ────────────────────────────────────────────────────────────────────────────
# 4. 串联：run_baseline = prepare + train + evaluate + mlflow
# ────────────────────────────────────────────────────────────────────────────
def run_baseline(
    *,
    provider_uri: str | Path,
    train: tuple[str, str],
    valid: tuple[str, str],
    test: tuple[str, str],
    market: str = "all",
    region: str = "cn",
    label_horizon: int = 2,
    mlflow_experiment: str = "alpha158_lgbm",
    mlflow_dir: str | Path | None = None,
) -> BaselineResult:
    """跑一次完整 Alpha158 + LightGBM baseline."""
    df_train, df_valid, df_test = prepare_dataset(
        provider_uri=provider_uri,
        train=train,
        valid=valid,
        test=test,
        market=market,
        region=region,
    )
    logger.info("Alpha158 抽出 %d 个特征列", df_train["feature"].shape[1])

    trained = train_lightgbm(df_train, df_valid, df_test)
    result = evaluate_predictions(trained, df_train, df_valid, df_test)

    try:
        import mlflow

        if mlflow_dir is not None:
            mlflow.set_tracking_uri(f"file:{Path(mlflow_dir).resolve().as_posix()}")
        mlflow.set_experiment(mlflow_experiment)
        with mlflow.start_run(run_name=f"alpha158_lgbm_{now_cn():%Y%m%d_%H%M%S}"):
            mlflow.log_params(
                {
                    "market": market,
                    "label_horizon": label_horizon,
                    "train_start": train[0],
                    "train_end": train[1],
                    "valid_start": valid[0],
                    "valid_end": valid[1],
                    "test_start": test[0],
                    "test_end": test[1],
                    "feature_count": result.feature_count,
                }
            )
            metrics = {k: v for k, v in asdict(result).items() if isinstance(v, (int, float))}
            mlflow.log_metrics(metrics)
    except Exception as exc:
        logger.warning("MLflow 登记失败（不影响主流程）: %s", exc)

    return result


def render_markdown_report(result: BaselineResult, *, title: str = "Alpha158 Baseline 报告") -> str:
    return (
        f"# {title}\n\n"
        f"_生成时间：{now_cn():%Y-%m-%d %H:%M:%S}_\n\n"
        f"## 数据集规模\n\n"
        f"| 段 | 样本数 |\n"
        f"|---|---|\n"
        f"| Train | {result.n_train:,} |\n"
        f"| Valid | {result.n_valid:,} |\n"
        f"| Test  | {result.n_test:,} |\n\n"
        f"## 特征 / 模型\n\n"
        f"- 因子集：Alpha158（{result.feature_count} 个量价因子）\n"
        f"- 模型：{result.model}\n\n"
        f"## IC / Rank IC（按日截面平均）\n\n"
        f"| 段 | IC | Rank IC |\n"
        f"|---|---|---|\n"
        f"| Train | {result.train_ic:+.4f} | {result.train_rank_ic:+.4f} |\n"
        f"| Valid | {result.valid_ic:+.4f} | {result.valid_rank_ic:+.4f} |\n"
        f"| Test  | {result.test_ic:+.4f} | {result.test_rank_ic:+.4f} |\n\n"
        f"## 解读参考\n\n"
        f"- IC > 0.03：弱有效；IC > 0.05：可生产；Rank IC 通常更鲁棒\n"
        f"- Train 远高于 Test 即过拟合，应缩 max_depth / 加正则 / 缩特征\n"
    )


# ────────────────────────────────────────────────────────────────────────────
# CLI
# ────────────────────────────────────────────────────────────────────────────
def _parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser("alpha158_baseline")
    p.add_argument("--provider-uri", required=True, help="Qlib bin 数据根目录")
    p.add_argument("--train", nargs=2, metavar=("START", "END"), required=True)
    p.add_argument("--valid", nargs=2, metavar=("START", "END"), required=True)
    p.add_argument("--test", nargs=2, metavar=("START", "END"), required=True)
    p.add_argument("--market", default="all")
    p.add_argument("--report-out", type=Path, default=None)
    p.add_argument("--mlflow-dir", type=Path, default=Path("mlruns"))
    p.add_argument("--json-out", type=Path, default=None)
    return p.parse_args()


def main() -> int:
    ensure_basic_logging(
        level=logging.INFO, fmt="%(asctime)s [%(levelname)s] %(message)s", datefmt=None
    )
    args = _parse_args()
    result = run_baseline(
        provider_uri=args.provider_uri,
        train=tuple(args.train),
        valid=tuple(args.valid),
        test=tuple(args.test),
        market=args.market,
        mlflow_dir=args.mlflow_dir,
    )
    md = render_markdown_report(result)
    print(md)
    if args.report_out:
        args.report_out.parent.mkdir(parents=True, exist_ok=True)
        args.report_out.write_text(md, encoding="utf-8")
        logger.info("Markdown 报告 → %s", args.report_out)
    if args.json_out:
        args.json_out.parent.mkdir(parents=True, exist_ok=True)
        args.json_out.write_text(
            json.dumps(asdict(result), ensure_ascii=False, indent=2, allow_nan=False)
        )
        logger.info("JSON 报告 → %s", args.json_out)
    return 0


__all__ = [
    "BaselineResult",
    "TrainedModel",
    "build_artifact_metadata",
    "compute_shap_summary",
    "compute_training_dataset_hash",
    "evaluate_predictions",
    "load_lgbm_booster",
    "predict_test_segment",
    "prepare_dataset",
    "render_markdown_report",
    "run_baseline",
    "save_lgbm_artifact",
    "summarize_lgbm_observability",
    "train_lightgbm",
]


if __name__ == "__main__":
    raise SystemExit(main())
