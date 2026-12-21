"""题材强度批（intensity）的执行证明与题材质量库定位。

自 ``project_dispatch_evidence`` 按职责拆出（冰川池第二波调度域合集，大文件阈值回填）：
只读终态心跳、冻结题材输入收据与情报库实际写入，不派发、不写库、无下单资金语义。
``project_dispatch_evidence`` 以原私有名再导出，调用方与既有测试不变。
"""

from __future__ import annotations

from datetime import date
from pathlib import Path
from typing import Any, Mapping

from my_trader_pkg.common.project_schedule import ExecutionProof
from my_trader_pkg.env_utils import env_str_raw
from my_trader_pkg.intel.config import IntelConfig
from my_trader_pkg.intel.project_pool_scan_proof import _proof_instant
from my_trader_pkg.intel.store import IntelStore
from my_trader_pkg.market.data_quality import QualityRunStore


def theme_quality_store() -> QualityRunStore:
    """题材质量运行库：固定在日更状态根的 market-input-quality（就绪判定与执行证明共用）。"""
    state = env_str_raw("MT_LAKEHOUSE_DAILY_STATE_DIR").strip()
    if not state or not Path(state).is_absolute():
        raise ValueError("MT_LAKEHOUSE_DAILY_STATE_DIR 必须显式配置绝对路径")
    return QualityRunStore(Path(state).resolve() / "market-input-quality")


def intensity_execution_proof(
    cfg: IntelConfig,
    day: date,
    record: Mapping[str, Any],
    heartbeat: Mapping[str, Any],
    invocation_id: str,
) -> ExecutionProof:
    """题材强度批同调用执行证明：核对冻结输入收据、同日实际写入与终态心跳时序（含 rc=1 降级完成）。"""
    from my_trader_pkg.intel.theme_input_contract import (
        read_fixed_theme_receipt,
        theme_intensity_output,
        validate_frozen_theme_input,
    )

    degraded = record["returncode"] == 1
    # Runner 的 failed 是原始非零退出记录；题材 rc=1 按原业务政策可以降级完成。
    if (
        record.get("completion_status") != ("failed" if degraded else "completed")
        or record.get("not_started")
        or record.get("execution_error")
        or heartbeat.get("degraded") is not degraded
        or heartbeat.get("blocked")
    ):
        raise ValueError("题材终态心跳、退出事实或质量状态不一致")
    started = _proof_instant(record.get("started_at"), "调用启动时刻")
    finished = _proof_instant(record.get("finished_at"), "调用退出时刻")
    if record.get("business_cutoff") and finished > _proof_instant(
        record["business_cutoff"], "业务输出截止"
    ):
        return ExecutionProof("failed", "业务输出截止后才完成")
    heartbeat_at = _proof_instant(heartbeat.get("ts"), "终态心跳时刻")
    output = heartbeat.get("theme_intensity_output")
    input_ref = heartbeat.get("theme_input")
    if not isinstance(output, dict) or not isinstance(input_ref, dict):
        raise ValueError("本次调用未留下题材输入和同日写入见证")
    input_receipt = read_fixed_theme_receipt(Path(input_ref["path"]), input_ref["sha256"])
    validate_frozen_theme_input(
        input_receipt,
        business_day=day,
        quality_store=theme_quality_store(),
        now=heartbeat_at,
        expected_invocation_id=invocation_id,
    )
    published = _proof_instant(input_receipt.get("as_of"), "输入收据时刻")
    first = _proof_instant(output.get("first_snapshot_at"), "首行写入时刻")
    last = _proof_instant(output.get("last_snapshot_at"), "末行写入时刻")
    # 表行时刻以秒落盘，收据和 runner 时刻保留更细精度。
    if not started <= published <= heartbeat_at <= finished or not (
        published.replace(microsecond=0) <= first <= last <= heartbeat_at
    ):
        raise ValueError("题材输入、写入或终态时间不属于本次调用")
    store = IntelStore.open_read_only(cfg.db_path)
    try:
        actual = theme_intensity_output(store, day, output["theme_ids"])
    finally:
        store.close()
    if output != actual:
        raise ValueError("题材当日实际写入与本次输出见证不一致")
    return ExecutionProof(
        "succeeded",
        "同调用降级完成，已核对题材实际输入和输出"
        if degraded
        else "同调用题材实际输入和输出已核对",
        {
            "invocation_id": invocation_id,
            "returncode": record["returncode"],
            "degraded": degraded,
            "theme_input": input_ref,
            **actual,
        },
    )


__all__ = ["intensity_execution_proof", "theme_quality_store"]
