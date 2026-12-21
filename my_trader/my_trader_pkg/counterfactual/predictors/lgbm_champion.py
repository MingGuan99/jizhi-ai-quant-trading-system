"""LGBMChampionPredictor — 走 InferenceGateway 取 LGBM 冠军做反事实预测.

(Sprint 3-C, 2026-05-19, 对齐 NEXT_STEPS_AI_NATIVE_PLUG_IN.md §5.3 步骤 1)

用法
====
::

    from counterfactual import CFSimulator
    from counterfactual.predictors import build_lgbm_champion_predictor

    predictor = build_lgbm_champion_predictor(model_id="alpha158_lgbm")
    sim = CFSimulator()
    sim.register_predictor("lgbm_champion", predictor)

    result = sim.run(
        scenario_id="...",
        mutations=[{"type": "price_shift", "params": {"delta_pct": 0.03}}],
        predictor_id="lgbm_champion",
    )

state → outcome 协议
====================
- 输入 state 必含 ``feature_vec: list[float]``; 也可附 ``baseline_price`` /
  ``position`` 用于 PnL 估算.
- 输出 outcome::

      {
          "score": <模型分数>,
          "pnl":   <估算 PnL = score × position × baseline_price>,
          "model_version_id": <用的 champion vid>,
      }

  ``pnl`` 是一个简化估计 — 真实 PnL 取决于撮合 / 滑点 / 持仓时间, 但 CF 报告
  关心的是 ``delta_pnl`` (mutation 前后差), 简化 PnL 仍能反映"如果价格 / 仓位
  / 模型 / 风控 / 延迟变了, 信号方向和强度会差多少", 这就是 trader 一拍即合
  的问题. 真要算精确 PnL 走 Sprint 4 的 ``cf.*`` 工具补全那条线.

红线
====
- 没冠军时 (registry 空 / 当前 model_id 无活跃 champion) → 预测器抛
  ``RuntimeError("no_lgbm_champion")``; ``CFSimulator.run`` 自己捕获,
  最终落 ``CFRunResult.error="RuntimeError: no_lgbm_champion"``.
- predictor 不持有 model 引用, 全靠 ``InferenceGateway`` 解 ``champion:<model_id>``
  + champion_cache (默认 5s TTL) — 冠军切换后自然生效.
- 不在 HFT 进程 import 链路 (R1) — 模块路径在 ``python/counterfactual/predictors/``,
  仅 AI Service 进程会 load.
"""

from __future__ import annotations

import contextlib
import logging
import math
import os
from collections.abc import Callable
from typing import Any

logger = logging.getLogger("hx.counterfactual.predictors.lgbm_champion")


def _resolve_shadow_versions(explicit: list[str] | None) -> list[str]:
    """决定影子对照版本: 显式传入优先, 否则读 MT_CF_SHADOW_VERSIONS (逗号分隔).

    返回空列表 = 不做影子对照 (默认行为, 零开销零行为变化).
    """
    if explicit is not None:
        return [v.strip() for v in explicit if v and v.strip()]
    raw = os.environ.get("MT_CF_SHADOW_VERSIONS", "").strip()
    if not raw:
        return []
    return [v.strip() for v in raw.split(",") if v.strip()]


# ──────────────────────────────────────────────────────────────────────────────
# Predictor 实现
# ──────────────────────────────────────────────────────────────────────────────


class LGBMChampionPredictor:
    """以 ``InferenceGateway`` 当前 LGBM champion 为后端的反事实预测器.

    Parameters
    ----------
    model_id : str
        ``ModelRegistry`` 里注册的 LGBM 模型家族 id (e.g. ``"alpha158_lgbm"``).
    gateway :
        ``ml.inference_gateway.InferenceGateway`` 实例; ``None`` → 走默认单例
        ``get_default_gateway()``.
    feature_key : str
        从 state 取特征向量的 key. 默认 ``"feature_vec"``.
    position_key : str
        从 state 取持仓的 key (用于 PnL 估算). 默认 ``"position"``.
    price_key : str
        从 state 取 baseline price 的 key. 默认 ``"price"``.
    """

    # O-006: 本 predictor 只消费这两类 mutation; 其余 (model_swap / risk_threshold /
    # latency_inject) 对结果无影响, 由 CFSimulator 显式报错, 不产假 Δ=0 结论.
    supported_mutation_types = frozenset({"price_shift", "position_scale"})

    def __init__(
        self,
        *,
        model_id: str,
        gateway: Any | None = None,
        feature_key: str = "feature_vec",
        position_key: str = "position",
        price_key: str = "price",
        shadow_version_ids: list[str] | None = None,
    ) -> None:
        if not model_id or not isinstance(model_id, str):
            raise ValueError("model_id 必填")
        self._model_id = model_id
        self._gateway = gateway  # lazy resolve at __call__ 时再取默认 gateway
        self._feature_key = feature_key
        self._position_key = position_key
        self._price_key = price_key
        # 影子对照版本 (断裂C: 接通 predict_with_shadow). 空 = 不影子 (默认).
        self._shadow_version_ids = _resolve_shadow_versions(shadow_version_ids)

    @property
    def model_id(self) -> str:
        return self._model_id

    def _resolve_gateway(self) -> Any:
        if self._gateway is not None:
            return self._gateway
        from my_trader_pkg.ml.inference_gateway import get_default_gateway

        return get_default_gateway()

    def __call__(self, state: dict[str, Any]) -> dict[str, Any]:
        """跑一次预测; 失败抛异常给 CFSimulator 捕获 (写到 result.error)."""
        gateway = self._resolve_gateway()
        version_alias = f"champion:{self._model_id}"

        # 取 feature_vec, 容忍 list / tuple / ndarray
        raw_features = state.get(self._feature_key)
        if raw_features is None:
            raise RuntimeError(f"state 缺少 {self._feature_key!r} 字段, 无法预测")
        features = list(raw_features)
        if not features:
            raise RuntimeError(f"state[{self._feature_key!r}] 为空, 无法预测")

        # InferenceGateway 期望 2D batch, 用 [features] 包一层.
        # 断裂C: 配了影子版本 (MT_CF_SHADOW_VERSIONS 或构造参数) 时走
        # predict_with_shadow — 冠军同步推理 (结果与 plain predict 完全一致),
        # 影子并行只观测不影响返回值, 一致率落 shadow journal. 影子在 AI Service
        # 进程内 ThreadPool 并行 + 硬超时, 不进 HFT 热路径 (R1 安全).
        # 未配影子 → 退回 plain predict, 零开销零行为变化.
        try:
            if self._shadow_version_ids:
                result = gateway.predict_with_shadow(
                    champion_version_id=version_alias,
                    shadow_version_ids=self._shadow_version_ids,
                    X=[features],
                    model_id=self._model_id,
                    tag="counterfactual",
                )
                preds = result.champion_pred
            else:
                preds = gateway.predict(version_alias, [features])
        except Exception as exc:
            logger.exception(
                "LGBMChampionPredictor: gateway.predict 失败 model_id=%s", self._model_id
            )
            # 包一层带模型 id 的错, 便于 CF report 排查
            raise RuntimeError(f"lgbm_champion_predict_failed: {exc}") from exc

        score = _first_scalar(preds)

        # PnL = score × position × price (简化估算, delta 仍有信息)
        try:
            position = float(state.get(self._position_key, 0.0) or 0.0)
        except (TypeError, ValueError):
            position = 0.0
        try:
            price = float(state.get(self._price_key, 0.0) or 0.0)
        except (TypeError, ValueError):
            price = 0.0
        # O-004: 非有限输入/输出显式报错, 防 NaN/Inf 打挂响应序列化与下游聚合
        if not math.isfinite(score):
            raise RuntimeError(f"non_finite_prediction: score={score!r}")
        if not (math.isfinite(position) and math.isfinite(price)):
            raise RuntimeError(f"non_finite_pnl_input: position={position!r} price={price!r}")
        pnl = float(score) * position * price
        # OF-001: 各输入有限但乘积可溢出为 inf (如 1e308×1e10) —— inf 落
        # counterfactual_outcome 会让 run 响应与 /runs 持续 500, 且落盘
        # Infinity 字面量毒化 tail 兜底, 必须在源头拦截
        if not math.isfinite(pnl):
            raise RuntimeError(
                f"non_finite_pnl_output: pnl={pnl!r} (score={score!r} "
                f"position={position!r} price={price!r})"
            )

        # 顺手把 champion 当前解析到的 version_id 回填, 让 CF report 能看到
        # "这条反事实跑的具体哪一版".
        # C8-19 (2026-09-30): 收窄吞异常范围 —— 只吞「解析失败」语义异常
        # (InferenceError 族, 含 ModelNotRegisteredError) 与 AttributeError
        # (gateway stub 无 _resolve 方法); 其余意外异常显式外泄由 simulator
        # 承接进 result.error, 不再被 suppress(Exception) 静默伪装成"未解析".
        # 解析失败时 model_version_id 保持别名, 并显式标记
        # model_version_resolved=False —— report 侧据此区分「真 id」与「别名」.
        resolved_vid = version_alias
        model_version_resolved = True
        try:
            from my_trader_pkg.ml.inference_gateway import InferenceError

            resolved_vid = gateway._resolve(version_alias)
        except (InferenceError, AttributeError) as exc:
            model_version_resolved = False
            logger.warning(
                "LGBMChampionPredictor: champion 版本解析失败, 回退别名 %r: %s",
                version_alias,
                exc,
            )

        return {
            "score": float(score),
            "pnl": pnl,
            "model_version_id": resolved_vid,
            "model_version_resolved": model_version_resolved,
            # O-005: pnl 为简化估算 (score×position×price), 标注后前端/报告不得
            # 当真实金额口径展示
            "pnl_is_estimate": True,
        }


def _first_scalar(value: Any) -> float:
    """把 gateway.predict 的返回(批量预测)取头一个标量.

    支持: ndarray / list / pandas.Series / 单 float.
    """
    # numpy ndarray / pandas Series: 走索引 [0]; 嵌套时再剥一层
    if hasattr(value, "tolist"):
        with contextlib.suppress(Exception):
            value = value.tolist()
    if isinstance(value, (list, tuple)):
        if not value:
            raise RuntimeError("predictor 返回空 batch")
        head = value[0]
        if isinstance(head, (list, tuple)):
            if not head:
                raise RuntimeError("predictor 返回空 inner batch")
            return float(head[0])
        return float(head)
    return float(value)


# ──────────────────────────────────────────────────────────────────────────────
# Factory
# ──────────────────────────────────────────────────────────────────────────────


def build_lgbm_champion_predictor(
    *,
    model_id: str,
    gateway: Any | None = None,
    feature_key: str = "feature_vec",
    position_key: str = "position",
    price_key: str = "price",
    shadow_version_ids: list[str] | None = None,
) -> Callable[[dict[str, Any]], dict[str, Any]]:
    """工厂函数 — 返回直接可注入 ``CFSimulator.register_predictor`` 的 callable."""
    return LGBMChampionPredictor(
        model_id=model_id,
        gateway=gateway,
        feature_key=feature_key,
        position_key=position_key,
        price_key=price_key,
        shadow_version_ids=shadow_version_ids,
    )


__all__ = ["LGBMChampionPredictor", "build_lgbm_champion_predictor"]
