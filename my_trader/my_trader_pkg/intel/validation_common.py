"""验证批次共用的随机抽样、分维分期限 IC 统计与可选行情 SDK 分态。"""

from __future__ import annotations

import datetime as _dt
import logging
import math
import random
from typing import Any, Callable

from my_trader_pkg.common.stats import spearman

logger = logging.getLogger("intel.validation_common")

#: 可选行情 SDK（xtquant）不可用的统一状态名。包缺失与导入损坏同属「SDK 不可用」，
#: 必须与「样本不足」（insufficient_sample，长线/中线样本积累慢属正常设计）分开，
#: 两者不得互相冒充（LM-V2-P3-02）。
SDK_UNAVAILABLE = "xtquant_unavailable"


def optional_market_sdk() -> tuple[Any | None, str | None]:
    """解析可选行情 SDK（xtdata）：可用返回 ``(module, None)``，否则 ``(None, 原因)``。

    SDK 是可选运行时依赖（离线安装、研究回放环境可以没有），导入失败不得炸批；但也
    不得把「没取到行情」静默写成「样本不足」。只捕获导入期异常：``ImportError``
    （缺包/模块损坏）与 ``OSError``（DLL 加载失败等安装损坏）。导入期之外的程序错误
    照常抛出，不在这里吞。
    """
    try:
        from xtquant import xtdata as _xt
    except (ImportError, OSError) as exc:
        logger.warning("可选行情 SDK 不可用（按未取数降级）: %r", exc)
        return None, SDK_UNAVAILABLE
    if _xt is None:
        logger.warning("可选行情 SDK 不可用（xtdata 为 None）: 按未取数降级")
        return None, SDK_UNAVAILABLE
    return _xt, None


def validation_state(*, sdk_state: str | None, degraded: bool) -> str:
    """验证批三态互斥：``sdk_unavailable`` / ``insufficient_sample`` / ``ok``。"""
    if sdk_state:
        return "sdk_unavailable"
    return "insufficient_sample" if degraded else "ok"


def sdk_heartbeat_health(sdk_state: str) -> list[dict[str, Any]]:
    """把 SDK 不可用转成共用批心跳的 ``source_health`` 行（结构化留痕）。

    形态与 ``source_health`` 聚合行对齐（``source_id``/``run_kind``/``ok``/``note``）；
    ``run_batch._write_heartbeat`` 原样透传 ``result.stats["source_health"]``，故该行
    会随批心跳落盘，监控不必再从日志猜「这批是缺数据还是没 SDK」。
    """
    return [
        {
            "source_id": "xtquant",
            "run_kind": "validate",
            "ok": 0,
            "degraded": True,
            "note": f"sdk_unavailable:{sdk_state}",
        }
    ]


def dimension_ic(
    samples: list[tuple[str, _dt.date, dict[str, float | None]]],
    returns_fn: Callable[[str, _dt.date], dict[str, Any]],
    *,
    dims: tuple[str, ...],
    horizons: tuple[str, ...],
    min_pairs: int,
) -> dict[str, Any]:
    """每个维度与期限独立配对；所有要求单元均有定义时才汇总为 ok。"""
    scores = {(code, day): values for code, day, values in samples}
    returns = {key: returns_fn(*key) or {} for key in scores}
    forward = {
        horizon: {
            key: float(row[horizon]) for key, row in returns.items() if row.get(horizon) is not None
        }
        for horizon in horizons
    }
    n_evaluable = {
        horizon: sum(math.isfinite(value) for value in values.values())
        for horizon, values in forward.items()
    }
    n_pairs: dict[str, dict[str, int]] = {}
    coefficients: dict[str, dict[str, float | None]] = {}
    nan_dropped = 0
    unavailable: list[str] = []
    threshold = max(2, min_pairs)
    for dim in dims:
        n_pairs[dim] = {}
        coefficients[dim] = {}
        for horizon, values in forward.items():
            xs: list[float] = []
            ys: list[float] = []
            for key, value in values.items():
                score = scores[key].get(dim)
                if score is None:
                    continue
                score = float(score)
                if not (math.isfinite(score) and math.isfinite(value)):
                    nan_dropped += 1
                    continue
                xs.append(score)
                ys.append(value)
            n_pairs[dim][horizon] = len(xs)
            ic = spearman(xs, ys, min_pairs=threshold)
            coefficients[dim][f"ic_{horizon}"] = ic
            if ic is None:
                detail = f"{len(xs)} < {threshold}" if len(xs) < threshold else "秩相关无定义"
                unavailable.append(f"{dim} {horizon} {detail}")

    out: dict[str, Any] = {
        "n": len(scores),
        "n_evaluable": n_evaluable,
        "n_pairs": n_pairs,
        "nan_dropped": nan_dropped,
        "conclusion": "insufficient_sample" if unavailable else "ok",
    }
    if unavailable:
        out["reason"] = "；".join(unavailable)
    if any(ic is not None for row in coefficients.values() for ic in row.values()):
        out["dims"] = coefficients
    return out


def random_baseline(
    events: list[tuple[_dt.date, str]],
    universe_fn: Callable[[_dt.date], list[str]],
    returns_fn: Callable[[str, _dt.date], dict[str, Any]],
    *,
    keys: tuple[str, ...],
    seed: int,
    aggregate: Callable[[list[float]], float | None],
) -> dict[str, Any]:
    """逐事件同日有放回抽一只；排序、重复事件和缺失计数保持原验证契约。"""
    rng = random.Random(seed)
    per_h: dict[str, list[float]] = {k: [] for k in keys}
    missing_universe = 0
    for d, _code in sorted(events):
        pool = universe_fn(d)
        if not pool:
            missing_universe += 1
            continue
        pick = rng.choice(pool)
        for k, v in returns_fn(pick, d).items():
            bucket = per_h.get(k)
            if bucket is not None and v is not None:
                bucket.append(float(v))
    return {
        "n": len(events),
        "universe_missing": missing_universe,
        "seed": seed,
        **{k: aggregate(per_h[k]) for k in keys},
    }
