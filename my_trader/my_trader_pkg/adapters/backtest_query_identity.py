"""NT 回测查询口径身份。

查询指纹独立于内容快照和结果收据，所有提交入口通过
``backtest_reproducibility.compute_query_snapshot_hash`` 重导出使用本实现。
"""

from __future__ import annotations

from typing import Any, Mapping


def compute_query_snapshot_hash(job: Mapping[str, Any]) -> str:
    """计算 NT 回测运行时显式携带的查询口径指纹。"""
    # 延迟导入避免复现清单模块与身份模块形成初始化环；运行时复用同一
    # canonical_json/stable_hash 规范，不复制序列化实现。
    from .backtest_reproducibility import stable_hash

    fields = {
        "symbol": str(job.get("symbol", "")),
        "start_date": str(job.get("start_date", "")),
        "end_date": str(job.get("end_date", "")),
        "data_type": str(job.get("data_type", "") or ""),
        "data_source": str(job.get("data_source", "") or ""),
        "parameters": job.get("parameters", {}),
        "data_period": str(job.get("data_period", "") or ""),
        "adjust_mode": str(job.get("adjust_mode", "none") or "none"),
        "fill_price_mode": str(job.get("fill_price_mode", "close") or "close"),
        "universe": job.get("universe"),
        "venue_config": job.get("venue_config", {}),
        "fill_model": job.get("fill_model"),
        "latency_model": job.get("latency_model"),
        "per_venue_configs": job.get("per_venue_configs", {}),
        "exec_algorithms": job.get("exec_algorithms", []),
        "conditional_orders": job.get("conditional_orders"),
        "sizing_method": job.get("sizing_method"),
        "sizing_params": job.get("sizing_params", {}),
        "extra_venues": job.get("extra_venues", []),
    }
    return stable_hash(fields)[:16]
