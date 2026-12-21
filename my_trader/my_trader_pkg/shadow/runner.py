"""ShadowRunner — 冠军 + N×影子 并行推理编排器 (Phase 4 S4.1, 2026-05-15).

调用方式
========
::

    from shadow import ShadowRunner, ShadowJournal
    from ml.inference_gateway import InferenceGateway

    gw = InferenceGateway(model_registry=registry)
    gw.register("alpha_lgbm__v3", predictor_v3)
    gw.register("alpha_lgbm__v4", predictor_v4)
    gw.register("alpha_xgb__v1", predictor_xgb)

    runner = ShadowRunner(
        gateway=gw,
        journal=ShadowJournal(),
        max_shadow_latency_ms=80.0,  # 影子等待硬截止 (predict 等全部影子 resolve/超时)
    )

    # predict 需等全部影子 resolve/超时才返回，结果一并落 shadow_predictions.jsonl
    out = runner.predict(
        model_id="alpha_lgbm",
        champion_version_id="alpha_lgbm__v3",
        shadow_version_ids=["alpha_lgbm__v4", "alpha_xgb__v1"],
        X=features_df,
    )
    print(out.champion_pred)                 # 喂给 Trader / 下单
    print(out.record.shadows)                # 影子对照, 仅观测

并发模型
========
影子推理走 ``concurrent.futures.ThreadPoolExecutor`` (默认 ``max_workers=4``).
线程模型理由:
1. 影子 predictor 多为 CPU 限 (LightGBM/ONNX), 但底层多数会释放 GIL
2. 不引入 asyncio, 调用方仍可在同步代码里直接 ``runner.predict(...)``
3. ProcessPoolExecutor 序列化成本高且共享 ``InferenceGateway`` 困难

延迟预算 (C8-6, 2026-09-22 勘误: 以实现为准; 2026-09-23 二次勘误: 等待窗口径)
========
- 冠军推理: 同步, 用 ``InferenceGateway.predict`` 原路先跑先记录 (路线图 §3.4).
- 影子推理: 提交 ``ThreadPoolExecutor`` **并行**跑；等待侧逐个 ``_await_one``,
  每个影子各自硬截止 ``max_shadow_latency_ms``，超时记 ``timed_out=True`` 并将
  影子结果置空。
- ``_await_one`` 内 ``fut.result(timeout=...)`` **每次重新起算** —— 即每个影子
  各占一个等待窗, 而非 N 个影子共享单一等待窗。故 N 个影子全部不返回时, 等待段
  最坏为 ``N_shadow × max_shadow_latency_ms``（实测三影子各 50ms 截止 ≈ 178ms,
  与 N×T 相符, 非 1×T）。
- ``predict()`` 同步等待全部影子 resolve/超时后才返回, 故调用方延迟上界 ≈ 冠军
  延迟 + ``N_shadow × max_shadow_latency_ms``, 而非冠军自身延迟 —— 冠军 p99 SLO
  口径只对「冠军推理段」成立, 不含影子等待段。早期版本的两处宣称（冠军一定先于
  影子返回 / 影子共享单一等待窗、上界按 1×T 记）均与实现不符, 已勘误; 若要把上界
  收紧成共享窗（冠军 + 1×T）或让冠军先于影子返回, 均属未裁决的代码变更, 见
  docs/audit-archive/c8-money-c-prescreen_20260922.md C8-6.

红线
====
- 影子任何路径异常都被 ``try/except`` 包住, ``ShadowRecord.shadows[].error``
  填入 traceback 摘要
- 冠军推理异常仍走原 ``InferenceGateway`` 异常语义, ShadowRunner 不吞
- 全局开关 (Sprint 1-C, 2026-05-19): 三态优先级
  ``ShadowRunner(enable_override=...)`` > ``set_runtime_override(...)`` >
  环境变量 ``MT_SHADOW_ENABLED`` > 默认 ``True``.
  R1 红线仍然成立 — Shadow 只在 AI Service 进程内并行, 不进 HFT 进程.
  关停三选一: env ``MT_SHADOW_ENABLED=0`` / Python ``set_runtime_override(False)``
  / REST ``POST /api/shadow/toggle {enabled: false}``.
"""

from __future__ import annotations

import contextlib
import logging
import threading
import time
from collections.abc import Iterable, Sequence
from concurrent.futures import Future, ThreadPoolExecutor
from concurrent.futures import TimeoutError as FuturesTimeout
from dataclasses import dataclass
from typing import Any

from my_trader_pkg.env_utils import env_bool_tristate

from .journal import (
    ShadowJournal,
    ShadowRecord,
    ShadowVersionRecord,
    new_record,
    pred_to_list_ex,
)

logger = logging.getLogger("hx.shadow.runner")


# ──────────────────────────────────────────────────────────────────────────────
# Result wrapper
# ──────────────────────────────────────────────────────────────────────────────


@dataclass(slots=True)
class ShadowResult:
    """``ShadowRunner.predict`` 的返回值."""

    champion_pred: Any
    """冠军预测的原始返回值 (numpy/pandas/list, 不被影子流程改写)."""

    record: ShadowRecord
    """完整的对照记录, 已写入 journal."""

    skipped: bool = False
    """``True`` 表示 ``MT_SHADOW_ENABLED=0``, 影子路径未执行."""


# ──────────────────────────────────────────────────────────────────────────────
# Agreement metrics
# ──────────────────────────────────────────────────────────────────────────────


def _compute_agreement(champion: Sequence[Any], shadow: Sequence[Any]) -> float | None:
    """计算冠军 vs 影子的一致率, [0.0, 1.0].

    规则 (与 :class:`ShadowReportBuilder` 一致):
    - 长度不一致 → ``None`` (无法对齐)
    - 全部为数值 → 符号一致率 (回归任务的简化代理)
    - 否则 → 严格相等率 (分类任务)
    """
    if not champion or not shadow:
        return None
    if len(champion) != len(shadow):
        return None
    n = len(champion)
    try:
        # 数值路径
        c_floats = [float(v) for v in champion]
        s_floats = [float(v) for v in shadow]
    except (TypeError, ValueError):
        # 分类路径
        match = sum(1 for c, s in zip(champion, shadow, strict=False) if c == s)
        return match / n
    # 符号一致率: 零值视作 0 一致
    match = 0
    for c, s in zip(c_floats, s_floats, strict=False):
        if (c > 0 and s > 0) or (c < 0 and s < 0) or (c == 0 and s == 0):
            match += 1
    return match / n


# ──────────────────────────────────────────────────────────────────────────────
# Env helpers + Sprint 1-C 三态运行时开关 (runtime_override / env / default)
# ──────────────────────────────────────────────────────────────────────────────

# 模块级 runtime override (Sprint 1-C, 2026-05-19)
# - None    → 不覆盖, 落到 env / default
# - True/False → 进程内运行时强制开 / 关
# 修改入口: set_runtime_override(); REST `/api/shadow/toggle` 也走这条路径.
_runtime_override: bool | None = None
_runtime_override_lock = threading.Lock()

# Sprint 1-C 默认翻面: 历史 (S4.1) 默认 False; 现在默认 True, 用 R1 隔离保护.
_DEFAULT_SHADOW_ENABLED = True


def _shadow_enabled_from_env() -> bool | None:
    """读 ``MT_SHADOW_ENABLED`` 的三态值（ED-C14 收敛, 2026-10-20）.

    解析统一委托 ``env_utils.env_bool_tristate``（与 ``env_bool`` 同一
    TRUE/FALSE 集合、同一 strip+小写归一），不再在本模块手工维护第二份集合。

    Returns
    -------
    bool | None
        ``None`` 表示**未显式设置**（未设 / 空串 / 空白 / 非法值）—— 调用方
        据此落默认 ``_DEFAULT_SHADOW_ENABLED``（``True``），source 记为 ``default``；
        ``True/False`` 表示已显式设值。

    Notes
    -----
    非法非空值（如 ``maybe``）按 ``env_bool`` 的 P0-06 口径输出 WARNING 后仍返回
    ``None``，即行为上与改造前一致（落默认 True），仅多一条告警日志。
    """
    return env_bool_tristate("MT_SHADOW_ENABLED")


def _shadow_enabled() -> bool:
    """两态: env 显式 > 默认 ``True``. (不含 runtime_override / instance_override.)

    供 :pyattr:`ShadowRunner.enabled` 在 instance_override / runtime_override 都缺
    省时兜底. 直接调用方很少, 一般走 :func:`shadow_enabled_source`.
    """
    env = _shadow_enabled_from_env()
    if env is not None:
        return env
    return _DEFAULT_SHADOW_ENABLED


def set_runtime_override(value: bool | None) -> None:
    """设置进程级运行时开关 (Sprint 1-C, 2026-05-19).

    Parameters
    ----------
    value : bool | None
        - ``True``  → 强制启用影子推理 (覆盖 env / default)
        - ``False`` → 强制关闭影子推理 (覆盖 env / default)
        - ``None``  → 清除 runtime override, 回退到 env / default

    线程安全; 立即对**所有**未持 ``enable_override=...`` 的 ``ShadowRunner``
    实例生效 — 包括 AI Service 进程已在跑的 runner.
    """
    global _runtime_override
    with _runtime_override_lock:
        _runtime_override = value


def get_runtime_override() -> bool | None:
    """读取当前 runtime override (供 REST `/status` 端点)."""
    with _runtime_override_lock:
        return _runtime_override


def shadow_enabled_source() -> tuple[bool, str]:
    """返回 ``(enabled, source)``.

    ``source`` 取值:
    - ``"runtime_override"`` — 通过 :func:`set_runtime_override` 强制
    - ``"env"``               — 环境变量 ``MT_SHADOW_ENABLED`` 显式设
    - ``"default"``           — 都没设, 走 :data:`_DEFAULT_SHADOW_ENABLED`
      (Sprint 1-C 起为 ``True``)

    instance_override 不在这里反映; 它属于具体 ``ShadowRunner`` 实例, 不是
    进程级状态 — 走 :pyattr:`ShadowRunner.enabled_source` 才能看到.
    """
    rt = get_runtime_override()
    if rt is not None:
        return rt, "runtime_override"
    env = _shadow_enabled_from_env()
    if env is not None:
        return env, "env"
    return _DEFAULT_SHADOW_ENABLED, "default"


# ──────────────────────────────────────────────────────────────────────────────
# Runner
# ──────────────────────────────────────────────────────────────────────────────


class ShadowRunner:
    """冠军 + 影子的并行推理编排器.

    Parameters
    ----------
    gateway : InferenceGateway
        共享的推理网关; ``predict_with_shadow`` 直接复用其 ``predict`` 路径.
    journal : ShadowJournal
        对照记录写入器. ``None`` → 创建非持久化的内存 journal (测试用).
    max_shadow_latency_ms : float
        单个影子推理的硬超时. 默认 100ms. 设为 ``0`` 表示无超时 (不推荐生产).
    max_workers : int
        影子并行线程池上限. 默认 4. 太大会与 NT 主线程竞争, 太小会让影子串行.
    enable_override : bool | None
        ``None`` (默认) 时读环境变量 ``MT_SHADOW_ENABLED``; 显式 ``True/False``
        覆盖环境变量 (单元测试 / 临时灰度场景).
    """

    def __init__(
        self,
        *,
        gateway: Any,
        journal: ShadowJournal | None = None,
        max_shadow_latency_ms: float = 100.0,
        max_workers: int = 4,
        enable_override: bool | None = None,
    ) -> None:
        if gateway is None:
            raise ValueError("ShadowRunner: gateway 必填")
        self._gateway = gateway
        self._journal = journal if journal is not None else ShadowJournal(persistent=False)
        self._timeout_s = max(0.0, float(max_shadow_latency_ms)) / 1000.0 or None
        self._max_workers = max(1, int(max_workers))
        self._enable_override = enable_override
        self._executor: ThreadPoolExecutor | None = None
        self._executor_lock = threading.Lock()

    # ────────────────────────────────────────────────────────────
    # 公共属性
    # ────────────────────────────────────────────────────────────

    @property
    def journal(self) -> ShadowJournal:
        return self._journal

    @property
    def enabled(self) -> bool:
        """``True`` 表示当前会运行影子路径.

        三态优先级 (Sprint 1-C):
        instance_override (本实例 ``enable_override``) > runtime_override >
        env (``MT_SHADOW_ENABLED``) > default (``True``).
        """
        if self._enable_override is not None:
            return self._enable_override
        enabled, _src = shadow_enabled_source()
        return enabled

    @property
    def enabled_source(self) -> tuple[bool, str]:
        """``(enabled, source)``; source ∈ {instance_override, runtime_override, env, default}."""
        if self._enable_override is not None:
            return self._enable_override, "instance_override"
        return shadow_enabled_source()

    # ────────────────────────────────────────────────────────────
    # 主入口
    # ────────────────────────────────────────────────────────────

    def predict(
        self,
        *,
        model_id: str,
        champion_version_id: str,
        shadow_version_ids: Iterable[str] = (),
        X: Any,
        tag: str = "",
        request_id: str | None = None,
    ) -> ShadowResult:
        """同步推理 + 异步影子对照.

        ``champion_pred`` 保留 ``InferenceGateway.predict`` 原始返回值 (不被
        摊平), ``record.champion_pred`` 是摊平为 list 后的副本.

        Raises
        ------
        InferenceError
            **仅** 当冠军推理本身失败时抛 — 影子异常被全捕获并记入 record.
        """
        # SHD-N6 (2026-09-30): 影子版本列表去重 (保持首现顺序) —— 重复版本会在
        # 对照记录里对同一 version 双计 pairs, 污染 agreement 样本与报告统计。
        shadows = list(
            dict.fromkeys(vid for vid in shadow_version_ids if vid and vid != champion_version_id)
        )
        run_shadows = self.enabled and bool(shadows)

        # ───── 1. 冠军同步推理 (永远先跑, 失败原样抛) ─────
        t0 = time.perf_counter_ns()
        champion_pred = self._gateway.predict(champion_version_id, X)
        champion_latency_us = (time.perf_counter_ns() - t0) // 1_000

        record = new_record(
            model_id=model_id,
            champion_version_id=champion_version_id,
            champion_pred=champion_pred,
            champion_latency_us=int(champion_latency_us),
            request_id=request_id,
            feature_meta=self._feature_meta(X),
            tag=tag,
        )

        if not run_shadows:
            # 退化为纯 champion 路径, 仍写一条 record (有 model 健康观测价值)
            self._journal.append(record)
            return ShadowResult(
                champion_pred=champion_pred,
                record=record,
                skipped=not self.enabled,
            )

        # ───── 2. 影子并行推理, 严格超时 ─────
        executor = self._ensure_executor()
        futures: list[tuple[str, Future]] = []
        for vid in shadows:
            futures.append((vid, executor.submit(self._safe_predict, vid, X)))

        for vid, fut in futures:
            shadow_rec = self._await_one(vid, fut, record.champion_pred)
            record.shadows.append(shadow_rec)

        self._journal.append(record)
        return ShadowResult(champion_pred=champion_pred, record=record, skipped=False)

    # ────────────────────────────────────────────────────────────
    # 工具方法
    # ────────────────────────────────────────────────────────────

    def _ensure_executor(self) -> ThreadPoolExecutor:
        if self._executor is not None:
            return self._executor
        with self._executor_lock:
            if self._executor is None:
                self._executor = ThreadPoolExecutor(
                    max_workers=self._max_workers,
                    thread_name_prefix="shadow",
                )
        return self._executor

    def shutdown(self, *, wait: bool = True) -> None:
        """关闭内部线程池. 进程退出 / 测试隔离时调用."""
        with self._executor_lock:
            ex = self._executor
            self._executor = None
        if ex is not None:
            ex.shutdown(wait=wait, cancel_futures=not wait)

    def _safe_predict(self, version_id: str, X: Any) -> tuple[Any, int]:
        """工作线程入口: 调网关 predict, 抛错由 ``_await_one`` 捕."""
        t0 = time.perf_counter_ns()
        pred = self._gateway.predict(version_id, X)
        return pred, (time.perf_counter_ns() - t0) // 1_000

    def _await_one(
        self,
        version_id: str,
        fut: Future,
        champion_pred_list: Sequence[Any],
    ) -> ShadowVersionRecord:
        rec = ShadowVersionRecord(version_id=version_id)
        try:
            pred, latency_us = fut.result(timeout=self._timeout_s)
        except FuturesTimeout:
            rec.timed_out = True
            rec.error = f"shadow timeout > {self._timeout_s}s"
            # 注意: 这里不 cancel — fut 还在跑, ThreadPoolExecutor 不支持强 kill;
            # 线程会自然完成后被丢弃 (predictor 本身得自带超时才能真停).
            return rec
        except Exception as e:
            rec.error = f"{type(e).__name__}: {e}"
            logger.exception("shadow predict 失败 version_id=%s (吞掉, 不影响冠军)", version_id)
            return rec
        rec.pred, truncated = pred_to_list_ex(pred)
        rec.truncated = truncated
        if truncated:
            # C4-F7 (2026-09-30): 影子预测截断留痕 —— agreement 仍按截断后序列
            # 计算 (深修已登记), 此处只打标志 + warning 让下游可识别。
            logger.warning(
                "shadow runner: 影子预测超 4096 项被 pred_to_list 截断 "
                "(version_id=%s) —— 该对照记录已标记 truncated=True",
                version_id,
            )
        rec.latency_us = int(latency_us)
        rec.agreement = _compute_agreement(champion_pred_list, rec.pred)
        return rec

    @staticmethod
    def _feature_meta(X: Any) -> dict[str, Any]:
        meta: dict[str, Any] = {}
        if hasattr(X, "shape"):
            try:
                shape = tuple(X.shape)
                meta["row_count"] = int(shape[0]) if len(shape) > 0 else None
                meta["feature_count"] = int(shape[1]) if len(shape) > 1 else None
            except Exception:
                logger.debug("shadow: shape 解析失败, 行列数按未知: %r", type(X), exc_info=True)
        else:
            with contextlib.suppress(TypeError):
                meta["row_count"] = len(X)
        if hasattr(X, "columns"):
            try:
                cols = list(X.columns)[:32]
                meta["columns_preview"] = [str(c) for c in cols]
            except Exception:
                logger.debug("shadow: columns 预览失败, 留空: %r", type(X), exc_info=True)
        return meta


# ──────────────────────────────────────────────────────────────────────
# 进程级默认 ShadowRunner (AI Service 长跑单例, 2026-07-13)
# ──────────────────────────────────────────────────────────────────────

_default_runner: ShadowRunner | None = None
_default_runner_lock = threading.Lock()


def get_default_runner() -> ShadowRunner | None:
    """返回 AI Service 装配的进程级 ShadowRunner; 未装配则 None."""
    with _default_runner_lock:
        return _default_runner


def set_default_runner(runner: ShadowRunner | None) -> None:
    """注入/清空进程级 ShadowRunner (run_ai_service.start 调用)."""
    global _default_runner
    with _default_runner_lock:
        _default_runner = runner


def reset_default_runner(*, shutdown: bool = True) -> None:
    """清空默认 runner (单测 / stop). ``shutdown=True`` 时顺带关线程池."""
    global _default_runner
    with _default_runner_lock:
        old = _default_runner
        _default_runner = None
    if shutdown and old is not None:
        with contextlib.suppress(Exception):
            old.shutdown(wait=False)


__all__ = [
    "ShadowResult",
    "ShadowRunner",
    "get_default_runner",
    "get_runtime_override",
    "reset_default_runner",
    "set_default_runner",
    "set_runtime_override",
    "shadow_enabled_source",
]
