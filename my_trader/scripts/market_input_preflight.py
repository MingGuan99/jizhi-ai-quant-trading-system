"""统一行情包只读预检与显式发布收据分派。"""

from __future__ import annotations
import argparse
import json
import os
import sys
from pathlib import Path
from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.common.project_schedule import REGISTRATION_RECEIPT, validate_invocation_start
from my_trader_pkg.common.runtime_paths import runtime_data_dirs
from my_trader_pkg.env_utils import env_str_raw
from my_trader_pkg.intel.market_data.caller import (
    PACK_BATCHES,
    SCHEDULED_INPUT_BATCHES,
    SCHEDULED_PACK_BATCHES,
    resolve_scheduled_input,
    scheduled_input_now,
    scheduled_invocation_identity,
)
import datetime as dt
from typing import Any

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))


def _validate_scheduled_receipt_path(receipt: Path, state_dir: str, batch: str) -> None:
    """预检审计回执只能写日志，不能覆盖任何输入包、注册或槽证据。"""
    if ".." in receipt.parts or receipt.resolve() != receipt:
        raise ValueError("预检回执路径穿越或经过重定向")
    root = Path(env_str_raw("MT_TASK_STATE_ROOT", ""))
    if any(scheduled_invocation_identity()):
        expected = runtime_data_dirs(root)["logs"] / "market-input-preflight" / f"{batch}.json"
        if not root.is_absolute() or receipt != expected:
            raise ValueError("受控调度预检回执必须写入本任务日志路径")
    lakehouses = (Path(state_dir), Path(env_str_raw("MT_LAKEHOUSE_DAILY_STATE_DIR", "")))
    if any(path.is_absolute() and receipt.is_relative_to(path.resolve()) for path in lakehouses):
        raise ValueError("预检回执不能写入行情状态目录")
    if root.is_absolute() and (
        receipt.is_relative_to((root / "data").resolve())
        or receipt == (root / REGISTRATION_RECEIPT).resolve()
    ):
        raise ValueError("预检回执不能写入调度或业务证据")


def _dispatch_terminal(rc: int) -> dict[str, Any]:
    """下游批退出码 → 回执终态 (审计 MS-04, 2026-11-24).

    run_batch 退出码合同: 0 = 完成 / 1 = 降级完成 (已发布降级结论) / 其余 = 失败保留旧结论。
    rc=1 已写出新 (降级) 结论, 旧实现写 ``BLOCKED`` 且 ``preserve_previous`` 仍为 True,
    与事实相反; 只有失败才保留上一结论。
    """
    if rc == 0:
        return {"status": "PASS", "preserve_previous": False}
    if rc == 1:
        return {"status": "DEGRADED_COMPLETED", "preserve_previous": False}
    return {"status": "BLOCKED", "preserve_previous": True}


def _scheduled_main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--batch", required=True, choices=sorted(SCHEDULED_INPUT_BATCHES))
    parser.add_argument("--state-dir", default=os.environ.get("MT_LAKEHOUSE_DAILY_STATE_DIR", ""))
    parser.add_argument(
        "--business-day", default="today-cn", help="today-cn 或诊断业务日 YYYY-MM-DD"
    )
    parser.add_argument("--cutoff-id", default="afterclose")
    parser.add_argument(
        "--receipt", required=True, help="预检收据绝对路径（只写审计，不改行情/池）"
    )
    parser.add_argument("--execute", action="store_true")
    args = parser.parse_args(argv)
    receipt = Path(args.receipt)
    if not receipt.is_absolute():
        parser.error("--receipt 必须是绝对路径")
    result = {
        "status": "BLOCKED",
        "rc": 2,
        "batch": args.batch,
        "preserve_previous": True,
        "executable_set": [],
        "dispatched": False,
    }
    receipt_allowed = False
    try:
        _validate_scheduled_receipt_path(receipt, args.state_dir, args.batch)
        receipt_allowed = True
        if args.execute and args.business_day not in (
            "today-cn",
            scheduled_input_now(args.batch).date().isoformat(),
        ):
            raise ValueError("历史业务日只允许诊断，不能用于计划任务执行")
        result.update(
            resolve_scheduled_input(
                args.batch,
                state_dir=args.state_dir,
                business_day=args.business_day,
                cutoff_id=args.cutoff_id,
                bind_invocation=True,
            )
        )
        # 先落预检证据；落盘失败时禁止触发下游。
        atomic_write_json(receipt, result, durable=True)
        if args.execute:
            from my_trader_pkg.intel.run_batch import main as run_batch_main

            result.update(status="RUNNING")
            atomic_write_json(receipt, result, durable=True)
            current = scheduled_input_now(args.batch)
            if current.date().isoformat() != result["business_day"]:
                raise ValueError("分派前跨越中国日界，拒绝触发下游")
            invocation, task, slot = scheduled_invocation_identity()
            if args.batch in SCHEDULED_PACK_BATCHES and invocation:
                validate_invocation_start(task, slot, current, invocation_id=invocation)
                if current >= dt.datetime.fromisoformat(result["pack_expires_at"]):
                    raise ValueError("分派前行情输入包已过期")
            result["dispatched"] = True
            rc = run_batch_main(result["run_batch_argv"])
            result.update(rc=rc, dispatched=True, **_dispatch_terminal(rc))
            if rc not in (0, 1):
                result["executable_set"] = []
            atomic_write_json(receipt, result, durable=True)
    except (Exception, SystemExit) as exc:
        result.update(status="BLOCKED", rc=2, executable_set=[], error=str(exc))
        if receipt_allowed:
            try:
                atomic_write_json(receipt, result, durable=True)
            except OSError as write_exc:
                result["receipt_error"] = str(write_exc)
    if sys.stdout is not None:
        print(json.dumps(result, ensure_ascii=False))
    return int(result["rc"])


SCHEMA_VERSION = "market-input-preflight.v1"


BLOCKED_RC = 2


_LANE_BATCHES = frozenset({"universe", "st_scan", "thermometer"})


# 股票池 pack 批次只认 caller 唯一权威（含 BC-12 的 bc_validate），不在脚本里再抄一份。
_PACK_BATCHES = PACK_BATCHES


def _argv(batch: str, path: str, sha256: str) -> list[str]:
    option = "--market-input" if batch in _LANE_BATCHES else "--market-input-pack"
    return [
        "-m",
        "my_trader_pkg.intel.run_batch",
        "--batch",
        batch,
        option,
        path,
        "--market-input-sha256",
        sha256,
    ]


def _receipt(
    *,
    batch: str,
    path: str,
    sha256: str,
    status: str,
    error: str | None = None,
    evidence: dict[str, Any] | None = None,
    argv: list[str] | None = None,
) -> dict[str, Any]:
    evidence = evidence or {}
    inputs = evidence.get("inputs")
    if not isinstance(inputs, dict):
        inputs = {}
    quality_values = {
        str(item.get("quality_status") or "").upper()
        for item in inputs.values()
        if isinstance(item, dict) and item.get("quality_status")
    }
    lineage = evidence.get("lineage")
    if not isinstance(lineage, dict):
        lineage = {}
    return {
        "schema_version": SCHEMA_VERSION,
        "status": status,
        "ok": status == "PASS",
        "rc": 0 if status == "PASS" else BLOCKED_RC,
        "preserve_previous": status != "PASS",
        "batch": batch,
        "producer": {
            "status": "VERIFIED" if status == "PASS" else "BLOCKED",
            "pack_id": evidence.get("pack_id"),
            "producer_ids": lineage.get("producer_ids", []),
            "producer_run_ids": lineage.get("producer_run_ids", []),
        },
        "pack": {"path": path or None, "sha256": sha256 or None},
        "manifest": {
            "status": "VERIFIED" if status == "PASS" else "BLOCKED",
            "cutoff_id": evidence.get("cutoff_id"),
            "purpose": evidence.get("purpose"),
            "manifest_hashes": lineage.get("manifest_hashes", []),
        },
        "quality": {
            "status": "VERIFIED" if status == "PASS" else "BLOCKED",
            "statuses": sorted(quality_values),
            "receipt_ids": lineage.get("quality_receipt_ids", []),
        },
        "business_day": evidence.get("business_day"),
        "as_of": evidence.get("as_of"),
        "cutoff": evidence.get("cutoff_id"),
        "argv": argv or _argv(batch, path, sha256),
        "error": error,
    }


def _call_caller(
    pack_path: str,
    batch: str,
    pack_sha256: str,
    business_day: str | None = None,
) -> Any:
    from my_trader_pkg.intel.market_data.caller import preflight_market_input as caller_preflight

    expected_day = None
    if business_day:
        try:
            expected_day = dt.date.fromisoformat(business_day)
        except ValueError as exc:
            raise ValueError("business_day 必须是 YYYY-MM-DD") from exc
    return caller_preflight(
        pack_path,
        batch,
        expected_sha256=pack_sha256,
        business_day=expected_day,
    )


def _validate_lineage(invocation: Any) -> None:
    """预检 PASS 必须有真实 producer/quality/manifest/receipt 证据。"""

    evidence = getattr(invocation, "evidence", None)
    if not isinstance(evidence, dict):
        raise ValueError("caller 未返回 evidence")
    required_evidence = ("pack_id", "business_day", "as_of", "cutoff_id", "purpose", "inputs")
    if any(not evidence.get(name) for name in required_evidence):
        raise ValueError("caller evidence 缺少 pack/业务日/as_of/cutoff/purpose/inputs")
    if evidence.get("purpose") != "production":
        raise ValueError("生产调度只接受 purpose=production 的行情包")
    lineage = evidence.get("lineage")
    if not isinstance(lineage, dict):
        raise ValueError("caller evidence 缺少 lineage")
    for key in ("producer_ids", "producer_run_ids", "quality_receipt_ids", "manifest_hashes"):
        values = lineage.get(key)
        if (
            not isinstance(values, list)
            or not values
            or any(not str(value).strip() for value in values)
        ):
            raise ValueError(f"caller lineage 缺少 {key}")
    resolution = getattr(invocation, "resolution", None)
    required_names = tuple(getattr(resolution, "required", ())) or tuple(evidence["inputs"])
    for name in required_names:
        item = evidence["inputs"].get(name)
        if not isinstance(item, dict):
            raise ValueError(f"输入 {name} lineage 不是对象")
        for key in (
            "producer_id",
            "producer_run_id",
            "quality_evidence",
            "manifest",
            "collection_receipt",
        ):
            if not item.get(key):
                raise ValueError(f"输入 {name} 缺少 {key}")


def preflight_market_input(
    *, batch: str, pack_path: str, pack_sha256: str, business_day: str | None = None
) -> dict[str, Any]:
    """执行只读预检并返回固定 schema 收据。"""

    if batch not in _LANE_BATCHES | _PACK_BATCHES:
        return _receipt(
            batch=batch,
            path=pack_path,
            sha256=pack_sha256,
            status="BLOCKED",
            error=f"批次未登记行情输入: {batch}",
        )
    if not pack_path or not pack_sha256:
        return _receipt(
            batch=batch,
            path=pack_path,
            sha256=pack_sha256,
            status="BLOCKED",
            error="producer pack 路径和 SHA256 必须同时提供",
        )
    try:
        invocation = _call_caller(pack_path, batch, pack_sha256, business_day)
        _validate_lineage(invocation)
    except Exception as exc:  # noqa: BLE001 - 预检边界统一转 BLOCKED 收据
        return _receipt(
            batch=batch,
            path=pack_path,
            sha256=pack_sha256,
            status="BLOCKED",
            error=f"MarketInputPack 预检失败: {exc}",
        )
    evidence = dict(invocation.evidence)
    return _receipt(
        batch=batch,
        path=str(invocation.pack_path),
        sha256=invocation.pack_sha256,
        status="PASS",
        evidence=evidence,
        argv=list(invocation.argv),
    )


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="MarketInputPack 调度前只读预检")
    parser.add_argument("--batch", required=True)
    parser.add_argument("--path", default="")
    parser.add_argument("--sha256", default="")
    parser.add_argument("--path-env", default="")
    parser.add_argument("--sha256-env", default="")
    parser.add_argument("--business-day", default="", help="目标业务日 YYYY-MM-DD")
    parser.add_argument("--business-day-env", default="")
    parser.add_argument("--output", default="", help="可选 JSON 收据路径；不填则仅 stdout")
    return parser.parse_args(argv)


def _direct_main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    path = args.path or (os.environ.get(args.path_env, "") if args.path_env else "")
    sha256 = args.sha256 or (os.environ.get(args.sha256_env, "") if args.sha256_env else "")
    business_day = args.business_day or (
        os.environ.get(args.business_day_env, "") if args.business_day_env else ""
    )
    receipt = preflight_market_input(
        batch=args.batch,
        pack_path=path,
        pack_sha256=sha256,
        business_day=business_day or None,
    )
    rendered = json.dumps(receipt, ensure_ascii=False, sort_keys=True)
    print(rendered)
    if args.output:
        Path(args.output).write_text(rendered + "\n", encoding="utf-8")
    return int(receipt["rc"])


def main(argv: list[str] | None = None) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    if any(
        arg == "--execute" or arg == "--state-dir" or arg.startswith("--state-dir=") for arg in args
    ):
        return _scheduled_main(args)
    return _direct_main(args)


if __name__ == "__main__":
    raise SystemExit(main())
