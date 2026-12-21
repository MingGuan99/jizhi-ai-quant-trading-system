"""Counterfactual predictors —— 真实 / mock 预测器入口 (Sprint 3-C).

设计
====
- ``LGBMChampionPredictor`` —— 走 ``ml.inference_gateway`` + ``ModelRegistry``
  取当前 LGBM champion, predict 出 outcome dict; 是 CF 默认开启后唯一的
  生产 predictor.
- 预测器只是一个 ``Callable[[dict], dict]``, 由调用方
  ``CFSimulator.register_predictor(predictor_id, predictor)`` 注入.

红线
====
- predictor 内部任何异常都被 ``CFSimulator`` 在 finalize 处捕获, 不反噬调用方 (R1).
- 不在 HFT 进程 import 链路上 (走 AI Service 进程 + inference_gateway).
"""

from __future__ import annotations

from .lgbm_champion import LGBMChampionPredictor, build_lgbm_champion_predictor

__all__ = ["LGBMChampionPredictor", "build_lgbm_champion_predictor"]
