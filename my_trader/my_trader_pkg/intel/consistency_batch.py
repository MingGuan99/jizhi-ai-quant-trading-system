"""一致性度量周批引擎 (Agent SPEC §13 L2/§13.5, A3).

快审域的一致性度量 = 同输入多跑样本的 Jaccard/CV (theme_validate.
consistency_metric 已有实现)。生产每日单份池文件, 多跑样本来源:
- archive_sample: 人工/研究触发重跑时把当日池产物归档为「同输入多跑样本」
  (data/intel/agent/consistency_samples/<layer>/ 带时间戳版本);
- run_consistency_batch: 按层分组 (同日同 layer) → 组内 ≥2 份调
  consistency_metric → 落 reports/consistency_<date>.json;
- 样本不足诚实 insufficient (不编造, 原则 4)。

题材域一致性已随 weekly_validate 批 (run_theme_validate) 落地, 本引擎
只补快审域 (mid/high/horizon) 与编排归集。
"""

from __future__ import annotations

import datetime as _dt
import logging
import shutil
from pathlib import Path
from typing import Any

from my_trader_pkg.intel.config import IntelConfig

logger = logging.getLogger("hx.intel.consistency_batch")

_LAYERS = ("mid_pool", "high_pool", "horizon_short", "horizon_mid", "horizon_long")


def samples_dir(cfg: IntelConfig) -> Path:
    d = cfg.data_dir / "agent" / "consistency_samples"
    d.mkdir(parents=True, exist_ok=True)
    return d


def _layer_source(cfg: IntelConfig, layer: str, biz_date: _dt.date) -> Path | None:
    day = biz_date.strftime("%Y%m%d")
    if layer == "mid_pool":
        p = cfg.mid_pool_dir / f"mid_pool_{day}.json"
    elif layer == "high_pool":
        p = cfg.data_dir / "high_pool" / f"high_pool_{day}.json"
    elif layer.startswith("horizon_"):
        h = layer.split("_", 1)[1]
        p = cfg.horizon_pools_dir / f"{h}_pool_{day}.json"
    else:
        return None
    return p if p.exists() else None


def archive_sample(
    cfg: IntelConfig, biz_date: _dt.date, layers: tuple[str, ...] = _LAYERS
) -> dict[str, Any]:
    """把当日各层池产物归档进样本目录 (带时间戳版本, 供多跑样本积累)."""
    from my_trader_pkg.common.tz_utils import now_cn

    # 只保留 时:分:秒+微秒（15 字符）：样本落点 deeper 于 intel/agent/consistency_samples/<layer>/，
    # 旧 22 字符戳在门禁深 run 目录下会把整路径顶过 Windows MAX_PATH(260)（2026-10-22 实测 263）。
    # 同秒/同微秒冲突仍由下方 dst.exists() 计数兜底。
    stamp = now_cn().strftime("%H%M%S%f")
    out: dict[str, Any] = {}
    base = samples_dir(cfg)
    for layer in layers:
        src = _layer_source(cfg, layer, biz_date)
        if src is None:
            out[layer] = {"archived": False, "note": "当日无产物"}
            continue
        dst = base / layer / f"{biz_date.strftime('%Y%m%d')}_{stamp}.json"
        counter = 0
        while dst.exists():  # 测试钩子冻结时钟 (MT_TEST_NOW_CN) 时同戳兜底
            counter += 1
            dst = base / layer / f"{biz_date.strftime('%Y%m%d')}_{stamp}_{counter}.json"
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(src, dst)
        out[layer] = {"archived": True, "path": str(dst)}
    return {"date": biz_date.isoformat(), "layers": out}


def run_consistency_batch(cfg: IntelConfig, biz_date: _dt.date) -> dict[str, Any]:
    """快审域一致性周批: 样本按 (layer, 业务日) 分组 → 组内 ≥2 份算 Jaccard/CV."""
    from my_trader_pkg.intel.theme_validate import consistency_metric

    base = samples_dir(cfg)
    results: dict[str, Any] = {}
    total_ready = 0
    for layer in _LAYERS:
        layer_dir = base / layer
        if not layer_dir.exists():
            results[layer] = {"files": 0, "conclusion_ready": False, "note": "无样本"}
            continue
        groups: dict[str, list[Path]] = {}
        for p in sorted(layer_dir.glob("*.json")):
            day = p.name.split("_", 1)[0]  # YYYYMMDD_stamp.json → 业务日
            groups.setdefault(day, []).append(p)
        per_day: dict[str, Any] = {}
        for day, files in groups.items():
            metric = consistency_metric([str(f) for f in files])
            per_day[day] = metric
            if metric.get("conclusion_ready"):
                total_ready += 1
        results[layer] = {"groups": per_day}
    payload = {
        "date": biz_date.isoformat(),
        "layers": results,
        "ready_groups": total_ready,
        "note": (
            "存在结论就绪的样本组"
            if total_ready
            else "多跑样本不足 (<2 份/组), 诚实 insufficient —— 样本随重跑归档逐周积累"
        ),
    }
    out_dir = cfg.data_dir / "reports"
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / f"consistency_{biz_date.strftime('%Y%m%d')}.json"
    from my_trader_pkg.common.atomic_io import atomic_write_json

    atomic_write_json(out_path, payload)
    return {**payload, "path": str(out_path)}


__all__ = ["archive_sample", "run_consistency_batch", "samples_dir"]
