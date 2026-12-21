"""每日 Alpha 生产调度 —— 定时训练 + 发布信号 + 注册跟踪

定位
----
在 Qlib 研究子系统中，本模块是**连接离线研究与在线交易**的调度中枢：

::

    数据更新 (qlib_dump) → DailyAlpha (本模块) → signal_publisher → MultiFactorStrategy

每日收盘后运行一次：更新 Qlib 数据 → 训练/重训模型 → 生成下一日信号 → 注册到 ModelRegistry.

两种模式
--------

**滚动窗口模式**（默认）
    每 ``step_months`` 个月重训一次（``rolling_train``）.适合：
    - 市场结构缓慢变化
    - 模型不需要每天更新

**每日增量模式**（--daily-retrain）
    每个交易日都全量重训（``predict_signals``）.适合：
    - 模型容量小（训练快）
    - 市场变化剧烈

调度集成
--------
- **cron / 本机进程 timer**：``python -m research.daily_alpha run --config configs/daily_alpha.toml``
- **手动**：``python -m research.daily_alpha run --once``
- **前置脚本**：``python -m research.daily_alpha pre-run``（只更新数据 + 检查）

信号交付契约
------------
信号写入 ``data/alpha/<model_id>/<YYYY-MM-DD>.parquet``，与 ``signal_publisher`` 一致.
实盘策略（``MultiFactorStrategy``）在下一个交易日开盘后读取.

设计要点
--------
- 所有操作写日志到 ``logs/daily_alpha/``
- 训练记录自动写入 ``ModelRegistry``
- 支持多模型并行调度（一个 config 可定义多个模型）
- 失败不阻断其他模型（独立容错）
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import traceback
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

from pyarrow import ArrowInvalid

from my_trader_pkg.common.logging_setup import BeijingFormatter
from my_trader_pkg.common.clock import clock

logger = logging.getLogger(__name__)


@dataclass
class ModelTask:
    """单个模型的调度配置."""

    model_id: str = "alpha158_lgbm_v1"
    model_name: str = "alpha158_lgbm"
    model_type: str = "lightgbm"
    category: str = "alpha"

    provider_uri: str = "data/qlib_cn_day"
    market: str = "all"
    region: str = "cn"

    train_start: str = "2020-01-01"
    train_end: str = "2024-12-31"
    valid_start: str = "2025-01-01"
    valid_end: str = "2025-06-30"
    test_start: str = ""
    test_end: str = ""

    rolling: bool = True
    train_window_months: int = 36
    valid_window_months: int = 6
    step_months: int = 3

    signal_root: str = "data/alpha"
    model_artifact_root: str = "data/model_artifacts"
    neutralize: str = "none"
    industry_cache_dir: str = "data/industry"

    lgbm_params: dict[str, Any] | None = None

    register_to_model_registry: bool = True
    model_registry_db: str = "data/model_registry.db"

    enabled: bool = True

    def to_dict(self) -> dict[str, Any]:
        return dict(self.__dict__)


@dataclass
class DailyAlphaConfig:
    """每日 Alpha 总配置."""

    models: list[ModelTask] = field(default_factory=list)
    log_dir: str = "logs/daily_alpha"
    log_level: str = "INFO"
    data_update_script: str = ""
    pre_run_scripts: list[str] = field(default_factory=list)

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> DailyAlphaConfig:
        models = [ModelTask(**m) for m in d.get("models", [])]
        return cls(
            models=models,
            log_dir=d.get("log_dir", "logs/daily_alpha"),
            log_level=d.get("log_level", "INFO"),
            data_update_script=d.get("data_update_script", ""),
            pre_run_scripts=d.get("pre_run_scripts", []),
        )

    @classmethod
    def from_json(cls, path: str | Path) -> DailyAlphaConfig:
        raw = json.loads(Path(path).read_text(encoding="utf-8"))
        return cls.from_dict(raw)


# ═══════════════════════════════════════════════════════════════════════════
# 核心调度逻辑
# ═══════════════════════════════════════════════════════════════════════════


def _setup_logging(log_dir: str, level: str = "INFO") -> Path:
    log_path = Path(log_dir)
    log_path.mkdir(parents=True, exist_ok=True)
    today = datetime.now(UTC).strftime("%Y%m%d")
    log_file = log_path / f"daily_alpha_{today}.log"

    root = logging.getLogger()
    root.setLevel(getattr(logging, level.upper(), logging.INFO))
    fmt = BeijingFormatter("%(asctime)s [%(levelname)s] %(name)s: %(message)s")

    fh = logging.FileHandler(log_file, encoding="utf-8")
    fh.setFormatter(fmt)
    fh.setLevel(logging.DEBUG)
    root.addHandler(fh)

    ch = logging.StreamHandler(sys.stdout)
    ch.setFormatter(fmt)
    ch.setLevel(logging.INFO)
    root.addHandler(ch)

    logger.info("日志输出: %s", log_file)
    return log_path


def _run_script(script: str) -> bool:
    """运行外部脚本（如数据更新）.返回是否成功."""
    import shlex
    import subprocess

    logger.info("执行脚本: %s", script)
    try:
        # script 来自 DailyAlphaConfig.pre_run_scripts / data_update_script(项目内
        # 可信配置, 不来自用户/网络输入), 需要 shell 解释复合命令(./update.sh --date
        # today); 使用 shlex.split() 拆分为命令+参数列表防止注入,
        # 并加白名单字符校验作为纵深防御。
        # P1-13 (audit/Claude-Opus-4.5): 移除 shell=True 防止命令注入,
        # 用 shlex.split() 解析脚本字符串为参数列表传给 subprocess.run。
        import re as _re
        import shlex

        # RSHA-06: Windows 反斜杠路径经 posix 模式 shlex.split 被吃成
        # 'C:datax.bat' → 前置脚本永远 FileNotFoundError. Windows 下改
        # posix=False (保留反斜杠), 再剥外层引号; 白名单仍拦截不安全字符.
        _token_list = shlex.split(script, posix=os.name != "nt")
        if os.name == "nt":
            _token_list = [t.strip('"') for t in _token_list]
        # 白名单字符校验: 仅允许字母数字、路径分隔符、连字符等安全字符
        _safe_pattern = _re.compile(r"^[a-zA-Z0-9_./\\\s=\-:]+$")
        for _tok in _token_list:
            if not _safe_pattern.match(_tok):
                logger.error("脚本路径含不安全字符, 拒绝执行: %r", _tok)
                return False
        result = subprocess.run(
            _token_list,
            capture_output=True,
            check=False,
            text=True,
            # 显式编码 + replace: 外部脚本输出不受本项目 UTF-8 契约约束, 缺省
            # 严格 utf-8 下非 UTF-8 字节会在 reader 线程抛 UnicodeDecodeError,
            # 异常被线程吞掉 → result.stdout/stderr 静默变 None → 下方
            # result.stdout[-500:] 直接 TypeError 炸掉日更流程。
            encoding="utf-8",
            errors="replace",
            timeout=600,
        )
        if result.returncode != 0:
            logger.error(
                "脚本失败 (rc=%d):\nSTDOUT: %s\nSTDERR: %s",
                result.returncode,
                result.stdout[-500:],
                result.stderr[-500:],
            )
            return False
        logger.info("脚本成功: %s", result.stdout[-200:].strip())
        return True
    except subprocess.TimeoutExpired:
        logger.error("脚本超时: %s", script)
        return False
    except Exception as exc:
        logger.error("脚本异常: %s: %s", script, exc)
        return False


def _needs_retrain(
    model_id: str, signal_root: str, test_end: str, *, check: dict[str, Any] | None = None
) -> bool:
    """只以请求日的可消费信号证明完成；缺失/可读无效重算，读取故障上抛。

    空表不含本次成功空结论的凭据，不能证明完成。读取仍委托原 load_signal，
    此处仅核验其发布合同，不扫描历史、借用未来文件或回退旧信号。
    """
    import numpy as np
    import pandas as pd

    from .qlib_dump import from_qlib_symbol, to_qlib_symbol
    from .signal_publisher import load_signal

    benchmark = test_end or _today_str()
    if date.fromisoformat(benchmark).isoformat() != benchmark:
        raise ValueError(f"信号需求日期须为 YYYY-MM-DD: {benchmark!r}")
    target = Path(signal_root) / model_id / f"{benchmark}.parquet"
    if check is None:
        check = {}
    check.update(date=benchmark, path=str(target), state="checking")
    try:
        target.stat()
    except FileNotFoundError:
        check.update(state="missing", reason="请求日信号缺失，需要生成")
        logger.info("[%s] %s: %s", model_id, check["reason"], target)
        return True
    except OSError as exc:
        check.update(state="unreadable", reason=str(exc))
        raise

    try:
        df = load_signal(model_id, benchmark, out_root=signal_root)
    except ValueError as exc:
        if isinstance(exc, ArrowInvalid):
            # 截断/损坏的 parquet（ArrowInvalid 是 ValueError 子类）：IO/存储层问题，
            # 不属于「值质量」——维持不可读上抛，不触发重算兜底（防坏文件被重算
            # 静默覆盖后丢失现场）。
            check.update(state="unreadable", reason=f"{type(exc).__name__}: {exc}")
            raise
        # #8014 起 load_signal 内部 validate 即对非有限值抛 ValueError（消费侧闭合
        # 故障传播）。对**重算判定**而言「值无效」是可恢复态：重算覆盖后消费端读到
        # 的是恢复产物，不消费坏文件——归 invalid 触发重算，不随 OSError 类「不可
        # 读」上抛（2026-10-18 L3 清红：#8014 未同步本分类致恢复链 3 例红）。
        check.update(state="invalid", reason=f"ValueError: {exc}")
        logger.warning("[%s] 请求日信号无效，将重算: %s: %s", model_id, target, exc)
        return True
    except Exception as exc:
        check.update(state="unreadable", reason=f"{type(exc).__name__}: {exc}")
        raise

    try:
        required = {"instrument_id", "score", "score_raw", "rank", "score_norm"}
        if not df.columns.is_unique or not required.issubset(df.columns):
            raise ValueError("信号列缺失或重复")
        if df.empty:
            raise ValueError("空信号不能证明本次任务完成")
        ids = df["instrument_id"]
        if ids.duplicated().any() or any(
            not isinstance(value, str) or from_qlib_symbol(to_qlib_symbol(value)) != value
            for value in ids
        ):
            raise ValueError("信号 instrument_id 非法或重复")
        for column in ("score", "score_raw", "rank", "score_norm"):
            values = df[column]
            if (
                not pd.api.types.is_numeric_dtype(values)
                or pd.api.types.is_bool_dtype(values)
                or pd.api.types.is_complex_dtype(values)
                or not np.isfinite(values.to_numpy(dtype=float)).all()
            ):
                raise ValueError(f"信号 {column} 必须为有限数值")
        if sorted(df["rank"].tolist()) != list(range(1, len(df) + 1)):
            raise ValueError("信号 rank 必须为从 1 开始的连续排名")
        if not df.sort_values("rank")["score"].is_monotonic_decreasing:
            raise ValueError("信号 rank 与 score 顺序不符")
    except (ValueError, TypeError) as exc:
        check.update(state="invalid", reason=str(exc))
        logger.warning("[%s] 请求日信号无效，将重算: %s: %s", model_id, target, exc)
        return True

    check.update(state="complete", reason="请求日信号通过发布合同核验")
    logger.info("[%s] 请求日信号可用，跳过训练: %s", model_id, target)
    return False


def run_model_task(task: ModelTask) -> dict[str, Any]:
    """执行单个模型任务.返回结果摘要."""
    t0 = clock.wall_sec()
    result: dict[str, Any] = {
        "model_id": task.model_id,
        "status": "pending",
        "elapsed_s": 0.0,
        "error": None,
        "training_run_id": None,
        "version_id": None,
        "signal_check": {},
    }

    try:
        if not _needs_retrain(
            task.model_id, task.signal_root, task.test_end or "", check=result["signal_check"]
        ):
            result["status"] = "skipped"
            result["elapsed_s"] = clock.wall_sec() - t0
            return result

        industry_map = None
        if task.neutralize == "industry":
            try:
                from .industry_map import load_industry_map

                industry_map = load_industry_map(task.industry_cache_dir)
                logger.info("[%s] 行业中性化启用: %d 只股票", task.model_id, len(industry_map))
            except Exception as exc:
                logger.warning("[%s] 行业映射加载失败，跳过中性化: %s", task.model_id, exc)

        if task.rolling:
            from .rolling_train import rolling_predict_and_publish

            train_summary = rolling_predict_and_publish(
                provider_uri=task.provider_uri,
                full_start=task.train_start,
                test_start=task.test_start or task.valid_end or task.train_end,
                test_end=task.test_end or _today_str(),
                train_window_months=task.train_window_months,
                valid_window_months=task.valid_window_months,
                step_months=task.step_months,
                market=task.market,
                region=task.region,
                model_id=task.model_id,
                signal_root=task.signal_root,
                industry_map=industry_map,
                lgbm_params=task.lgbm_params,
                model_artifact_dir=task.model_artifact_root,
            )
            result["rolling_summary"] = train_summary
            logger.info(
                "[%s] Rolling 训练完成: %d 段, %d 预测",
                task.model_id,
                train_summary.get("n_segments", 0),
                train_summary.get("n_predictions_total", 0),
            )
        else:
            from .predict_signals import predict_and_publish

            summary = predict_and_publish(
                provider_uri=task.provider_uri,
                train=(task.train_start, task.train_end),
                valid=(task.valid_start, task.valid_end),
                test=(task.test_start, task.test_end),
                model_id=task.model_id,
                signal_root=task.signal_root,
                market=task.market,
                region=task.region,
                lgbm_params=task.lgbm_params,
                industry_map=industry_map,
                model_artifact_dir=task.model_artifact_root,
            )
            result["predict_summary"] = {
                "n_dates": summary.n_dates,
                "n_predictions_total": summary.n_predictions_total,
                "first_date": summary.first_date,
                "last_date": summary.last_date,
                "observability": summary.observability,
                "shap_summary": summary.shap_summary,
                "model_artifact_path": summary.model_artifact_path,
                "feature_set": summary.feature_set,
                "training_dataset_hash": summary.training_dataset_hash,
            }
            logger.info(
                "[%s] 单次训练完成: %d 交易日, %d 预测",
                task.model_id,
                summary.n_dates,
                summary.n_predictions_total,
            )

        if task.register_to_model_registry:
            _register_to_registry(task, result)

        result["status"] = "success"
    except Exception as exc:
        result["status"] = "failed"
        result["error"] = f"{type(exc).__name__}: {exc}"
        logger.error("[%s] 任务失败:\n%s", task.model_id, traceback.format_exc())

    result["elapsed_s"] = clock.wall_sec() - t0
    return result


def _register_to_registry(task: ModelTask, result: dict[str, Any]) -> None:
    """将训练结果注册到 ModelRegistry."""
    try:
        from .model_registry import ModelRegistry

        reg = ModelRegistry(task.model_registry_db)

        model = reg.get_model_by_name(task.model_name)
        if model is None:
            model_id = reg.register_model(
                name=task.model_name,
                model_type=task.model_type,
                category=task.category,
                description="Auto-registered by daily_alpha",
            )
        else:
            model_id = model["id"]

        config = {
            "model_type": task.model_type,
            "rolling": task.rolling,
            "lgbm_params": task.lgbm_params,
            "train_start": task.train_start,
            "train_end": task.train_end,
            "valid_start": task.valid_start,
            "valid_end": task.valid_end,
            "test_start": task.test_start,
            "test_end": task.test_end,
        }

        # 模型本体落盘元数据(model_artifact_path / feature_set / training_dataset_hash),
        # 由训练入口经 rolling_summary / predict_summary 透传上来; 见
        # qlib_baseline.build_artifact_metadata.填进 model_versions 让下游 inference_gateway /
        # champion 回滚能加载真模型(此前永远空串→整套在线推理设施空转).
        model_artifact_path = ""
        feature_set: list[str] = []
        training_dataset_hash = ""
        for key in ("rolling_summary", "predict_summary"):
            section = result.get(key)
            if isinstance(section, dict) and section.get("model_artifact_path"):
                model_artifact_path = section.get("model_artifact_path") or ""
                feature_set = list(section.get("feature_set") or [])
                training_dataset_hash = section.get("training_dataset_hash") or ""
                break

        version_id = reg.create_version(
            model_id=model_id,
            config=config,
            feature_set=feature_set or None,
            training_dataset_hash=training_dataset_hash,
            model_artifact_path=model_artifact_path,
            description=f"daily_alpha run at {_now_iso()}",
        )
        result["version_id"] = version_id

        # LightGBM 训练后现成可观测量(best_iteration / feature_importance_top / n_features),
        # 由训练入口经 rolling_summary / predict_summary 透传上来; 见
        # qlib_baseline.summarize_lgbm_observability.
        obs: dict[str, Any] = {}
        for key in ("rolling_summary", "predict_summary"):
            section = result.get(key)
            if isinstance(section, dict) and section.get("observability"):
                obs = section["observability"]
                break

        extra_metrics: dict[str, Any] = {}
        if "best_iteration" in obs:
            # best_iteration → training_runs.extra_metrics (early_stopping 选出的最优迭代数)
            extra_metrics["best_iteration"] = obs["best_iteration"]

        run_id = reg.record_training_run(
            model_version_id=version_id,
            train_start=task.train_start,
            train_end=task.train_end,
            valid_start=task.valid_start,
            valid_end=task.valid_end,
            test_start=task.test_start,
            test_end=task.test_end,
            n_features=int(obs.get("n_features", 0) or 0),
            extra_metrics=extra_metrics or None,
            artifacts_path=model_artifact_path,
            elapsed_s=result.get("elapsed_s", 0.0),
        )
        result["training_run_id"] = run_id

        # SHAP 归因摘要(pred_contrib), 同样由训练入口经 rolling/predict_summary 透传上来;
        # 见 qlib_baseline.compute_shap_summary.
        shap_summary: dict[str, Any] = {}
        for key in ("rolling_summary", "predict_summary"):
            section = result.get(key)
            if isinstance(section, dict) and section.get("shap_summary"):
                shap_summary = section["shap_summary"]
                break

        # feature importance top-N + SHAP 归因 → 同一份 ModelCard.card_metadata, 一次 upsert
        # (upsert 的 card_metadata 是整体替换, 必须合并写, 否则后写覆盖前写). 有才建卡, 不写空卡.
        card_metadata: dict[str, Any] = {}
        if obs.get("feature_importance_top"):
            card_metadata["feature_importance_top"] = obs["feature_importance_top"]
            card_metadata["n_features"] = obs.get("n_features")
            card_metadata["best_iteration"] = obs.get("best_iteration")
        if shap_summary:
            card_metadata["shap_summary"] = shap_summary
        if card_metadata:
            card_metadata["source"] = "daily_alpha"
            reg.upsert_model_card(version_id, card_metadata=card_metadata)

        # 可选自动晋升 champion (默认关; 无门控乱推会污染生产推理)
        auto_deploy = False
        try:
            from my_trader_pkg.env_utils import env_bool

            auto_deploy = env_bool("MT_DAILY_ALPHA_AUTO_DEPLOY_CHAMPION", False)
        except Exception:
            auto_deploy = os.environ.get("MT_DAILY_ALPHA_AUTO_DEPLOY_CHAMPION", "0").strip() in (
                "1",
                "true",
                "True",
            )
        if auto_deploy and model_artifact_path:
            min_ic = float(
                os.environ.get("MT_DAILY_ALPHA_AUTO_DEPLOY_MIN_VALID_IC", "0.02") or 0.02
            )
            valid_ic = None
            for key in ("rolling_summary", "predict_summary"):
                section = result.get(key)
                if isinstance(section, dict) and section.get("valid_ic") is not None:
                    try:
                        valid_ic = float(section["valid_ic"])
                    except (TypeError, ValueError):
                        valid_ic = None
                    break
            # N-011 修复 (2026-08-16): 原实现只有"明确低于阈值"才拦截,
            # valid_ic 缺失 (rolling 模式大概率) 时照样部署 —— 无质量证据即晋级.
            # 改为 fail-closed: 指标缺失或低于阈值一律不部署.
            if valid_ic is None:
                logger.warning(
                    "[%s] 跳过 auto-deploy champion: 无 valid_ic 质量证据 (fail-closed)",
                    task.model_id,
                )
            elif valid_ic < min_ic:
                logger.warning(
                    "[%s] 跳过 auto-deploy champion: valid_ic=%.4f < %.4f",
                    task.model_id,
                    valid_ic,
                    min_ic,
                )
            else:
                deploy_id = reg.deploy_version(
                    model_version_id=version_id,
                    environment="production",
                    is_champion=True,
                    deploy_notes=f"daily_alpha auto-deploy valid_ic={valid_ic}",
                )
                result["deploy_id"] = deploy_id
                logger.info(
                    "[%s] 已 auto-deploy champion: version=%s deploy=%s",
                    task.model_id,
                    version_id,
                    deploy_id,
                )

        logger.info("[%s] 已注册到 ModelRegistry: version=%s", task.model_id, version_id)

    except Exception as exc:
        logger.warning("[%s] ModelRegistry 注册失败（不影响信号生产）: %s", task.model_id, exc)


def _today_str() -> str:
    """RSHA-03 (anchor-wave3): 委托 ``research._utils.today_str`` (北京日期).

    原本地实现按 UTC 取日期 —— 债-39/N-051 只迁了 factor_store 侧, 本处漏迁,
    北京 00:00-07:59 跑 run 时 benchmark 记 UTC 昨日 → 当日信号被误判已生成.
    """
    from my_trader_pkg.research._utils import today_str as _today_str_impl

    return _today_str_impl()


def _now_iso() -> str:
    """D-12 收敛：委托到 ``research._utils.now_iso``（旧本地实现已抽取）."""
    from my_trader_pkg.research._utils import now_iso as _now_iso_impl

    return _now_iso_impl()


def run_all_tasks(config: DailyAlphaConfig) -> dict[str, Any]:
    """按序执行所有已启用的模型任务."""
    overall: dict[str, Any] = {
        "started_at": _now_iso(),
        "n_models": len(config.models),
        "n_enabled": sum(1 for m in config.models if m.enabled),
        "results": [],
        "overall_status": "pending",
    }

    t0 = clock.wall_sec()
    for i, task in enumerate(config.models):
        if not task.enabled:
            logger.info("[%d/%d] 跳过已禁用: %s", i + 1, len(config.models), task.model_id)
            overall["results"].append({"model_id": task.model_id, "status": "disabled"})
            continue

        logger.info("=" * 60)
        logger.info(
            "[%d/%d] 开始: %s (%s, %s)",
            i + 1,
            len(config.models),
            task.model_id,
            "rolling" if task.rolling else "single",
            "retrain_daily" if task.rolling else "one-shot",
        )
        task_result = run_model_task(task)
        overall["results"].append(task_result)

    overall["total_elapsed_s"] = clock.wall_sec() - t0
    success_count = sum(1 for r in overall["results"] if r.get("status") == "success")
    failed_count = sum(1 for r in overall["results"] if r.get("status") == "failed")
    overall["overall_status"] = "success" if failed_count == 0 else "partial_failure"
    overall["success_count"] = success_count
    overall["failed_count"] = failed_count
    overall["finished_at"] = _now_iso()

    logger.info("=" * 60)
    logger.info(
        "DailyAlpha 完成: %d 成功 / %d 失败, 总耗时 %.1fs",
        success_count,
        failed_count,
        overall["total_elapsed_s"],
    )

    return overall


# ═══════════════════════════════════════════════════════════════════════════
# 预跑（pre-run）：只更新数据 + 检查环境
# ═══════════════════════════════════════════════════════════════════════════


def pre_run(config: DailyAlphaConfig) -> dict[str, Any]:
    """交易日前置检查：更新数据、验证环境."""
    results: dict[str, Any] = {
        "started_at": _now_iso(),
        "scripts_ok": True,
        "environment_ok": True,
        "details": [],
    }

    for script in config.pre_run_scripts:
        ok = _run_script(script)
        results["details"].append({"script": script, "ok": ok})
        if not ok:
            results["scripts_ok"] = False

    if config.data_update_script:
        ok = _run_script(config.data_update_script)
        results["details"].append(
            {"script": config.data_update_script, "ok": ok, "type": "data_update"}
        )
        if not ok:
            results["scripts_ok"] = False

    for task in config.models:
        if not task.enabled:
            continue
        provider_path = Path(task.provider_uri)
        if not provider_path.exists():
            results["environment_ok"] = False
            results["details"].append(
                {
                    "model_id": task.model_id,
                    "issue": f"provider_uri 不存在: {task.provider_uri}",
                }
            )

    results["finished_at"] = _now_iso()
    return results


# ═══════════════════════════════════════════════════════════════════════════
# CLI
# ═══════════════════════════════════════════════════════════════════════════


def _parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser("daily_alpha")
    sub = p.add_subparsers(dest="cmd")

    sub_run = sub.add_parser("run", help="运行每日调度")
    sub_run.add_argument("--config", default="configs/daily_alpha.json")
    sub_run.add_argument("--log-dir", default="logs/daily_alpha")
    sub_run.add_argument("--log-level", default="INFO")
    sub_run.add_argument("--model-id", default=None, help="只跑指定模型")

    sub_pre = sub.add_parser("pre-run", help="前置检查（更新数据+环境验证）")
    sub_pre.add_argument("--config", default="configs/daily_alpha.json")
    sub_pre.add_argument("--log-dir", default="logs/daily_alpha")

    sub_init = sub.add_parser("init-config", help="生成默认配置文件")
    sub_init.add_argument("--out", default="configs/daily_alpha.json")
    sub_init.add_argument("--provider-uri", default="data/qlib_cn_day")

    return p.parse_args()


def _generate_default_config(provider_uri: str) -> dict[str, Any]:
    return {
        "log_dir": "logs/daily_alpha",
        "log_level": "INFO",
        "data_update_script": "",
        "pre_run_scripts": [],
        "models": [
            {
                "model_id": "alpha158_lgbm_v1",
                "model_name": "alpha158_lgbm",
                "model_type": "lightgbm",
                "category": "alpha",
                "provider_uri": provider_uri,
                "market": "all",
                "region": "cn",
                "train_start": "2020-01-01",
                "train_end": "2024-12-31",
                "valid_start": "2025-01-01",
                "valid_end": "2025-06-30",
                "test_start": "2025-07-01",
                "test_end": "",
                "rolling": True,
                "train_window_months": 36,
                "valid_window_months": 6,
                "step_months": 3,
                "signal_root": "data/alpha",
                "model_artifact_root": "data/model_artifacts",
                "neutralize": "industry",
                "industry_cache_dir": "data/industry",
                "lgbm_params": None,
                "register_to_model_registry": True,
                "model_registry_db": "data/model_registry.db",
                "enabled": True,
            }
        ],
    }


def main() -> int:
    args = _parse_args()

    if args.cmd == "init-config":
        config_dict = _generate_default_config(args.provider_uri)
        out_path = Path(args.out)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(
            json.dumps(config_dict, ensure_ascii=False, indent=2, allow_nan=False), encoding="utf-8"
        )
        print(f"默认配置已生成: {out_path}")
        return 0

    if args.cmd == "pre-run":
        _setup_logging(args.log_dir)
        config = DailyAlphaConfig.from_json(args.config)
        result = pre_run(config)
        print(json.dumps(result, ensure_ascii=False, indent=2, default=str, allow_nan=False))
        return 0 if result["environment_ok"] else 1

    if args.cmd == "run":
        _setup_logging(args.log_dir, getattr(args, "log_level", "INFO"))
        config = DailyAlphaConfig.from_json(args.config)

        if getattr(args, "model_id", None):
            config.models = [m for m in config.models if m.model_id == args.model_id]
            if not config.models:
                logger.error("未找到模型: %s", args.model_id)
                return 1

        overall = run_all_tasks(config)
        summary_path = Path(args.log_dir) / f"summary_{datetime.now(UTC):%Y%m%d_%H%M%S}.json"
        summary_path.write_text(
            json.dumps(overall, ensure_ascii=False, indent=2, default=str, allow_nan=False),
            encoding="utf-8",
        )
        logger.info("调度摘要: %s", summary_path)
        print(json.dumps(overall, ensure_ascii=False, indent=2, default=str, allow_nan=False))
        return 0 if overall["overall_status"] == "success" else 1

    return 0


__all__ = [
    "DailyAlphaConfig",
    "ModelTask",
    "_setup_logging",
    "pre_run",
    "run_all_tasks",
    "run_model_task",
]

if __name__ == "__main__":
    raise SystemExit(main())
