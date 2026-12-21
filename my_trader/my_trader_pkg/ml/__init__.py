"""ML 推理与模型治理 (Phase 2 S2.4+, 2026-05-15).

定位
====
``python/ml/`` 是 AI 原生平台 §2.3 L3 "模型 & 推理层" 的代码归属点.
与 ``python/research/`` (训练 / 因子工程 / 回测) 的边界:

- ``research/``: **离线** —— 训练模型、跑回测、产出 artifact
- ``ml/``: **运行时** —— 加载 artifact、做推理、暴露统一网关

模块组织
========
- ``inference_gateway`` (S2.5): 统一推理入口, 三种模式 (online/batch/streaming),
  多框架适配器 (LightGBM / Callable / ONNX optional).

DSH 迁移说明 (2026-08-17)
========================
- ``llm_gateway`` (S2.6) 已随自研 AI 层退役 —— LLM 调用统一走 dsh
  (研究侧) / 独立预算 key, 平台不再内联 LLM 网关.

红线
====
- ``ml/`` 永不在 HFT 进程 (``run_hft_engine.py``) 的 import 链路中
  (R1 守护, 见 AI_NATIVE_PLATFORM_ARCHITECTURE.md §附录 B)
- AI 工具调用推理走 IPC → AI Service → ``ml.inference_gateway``,
  HFT 内的策略只读 mmap 信号快照 (与 AI 异步解耦)
"""

from __future__ import annotations

from my_trader_pkg.ml.inference_gateway import (
    CallableAdapter,
    InferenceError,
    InferenceGateway,
    InferenceStats,
    LightGBMAdapter,
    ModelNotRegisteredError,
    ONNXAdapter,
    Predictor,
    get_default_gateway,
    load_lgbm_booster_artifact,
    reset_default_gateway,
    set_default_gateway,
)

__all__ = [
    "CallableAdapter",
    "InferenceError",
    "InferenceGateway",
    "InferenceStats",
    "LightGBMAdapter",
    "ModelNotRegisteredError",
    "ONNXAdapter",
    "Predictor",
    "get_default_gateway",
    "load_lgbm_booster_artifact",
    "reset_default_gateway",
    "set_default_gateway",
]
