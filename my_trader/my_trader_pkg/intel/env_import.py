"""历史回补 env（``st_env`` / ``ms_env`` / ``bc_env``）导入生产面的**显式受控入口**
（2026-11-20）。

为什么要有：``st.historical_backfill`` / ``ms.historical_backfill`` / ``bc.historical_backfill``
把 env 写在独占沙箱（``data/intel_replay/<lane>_historical_sandbox/.../intel``），生产库不落行；
而 ``bc`` 的环境层只读生产 ``st_env``（``bc/pools.py`` §6.4 零复制），bc 自己的 ``bc_env``
也只在生产批里落，于是历史日的 bc/ms 永久停在「前序 env 缺失」。本模块是那条**唯一的显式
补入口**：把沙箱里**已经算过**的 env 读数按 PIT 键搬回生产面，不重算、不自造档位、不改任何
C1 快照。

bc 车道的来源身份（与 st/ms 同构，差异只在所在面）：
``bc.historical_backfill`` 把 ``bc_env`` 行写进 ``bc_historical_sandbox/intel/intel.sqlite``，
收据落 ``bc_historical/<run_id>/receipt.json``（含 ``business_day`` / ``SEALED_HISTORICAL`` /
``evidence.sandbox``），当日 pool 产物为 ``bc_pools/bc_primary_YYYYMMDD.json``。bc 收据按
**日**一跑（非一批多日），故逐日定位收据；``bc_env`` 的 ``degraded`` / 原因与 ``scan_id``
本来就在源载荷内，原样保留。

PIT 语义边界（缺一不可）：

- **身份恒为回补**：``purpose=backfill`` / ``run_kind=backfill`` / ``promotion_eligible=false``
  / ``execution_blocked=true``，写进 env 载荷本体与收据；``--purpose`` 只接受 ``backfill``；
- **不冒充当日**：目标日必须是严格交易日且严格早于北京今日（当日 env 只由生产批写）；
- **不改 C1 快照**：``st_primary_D.json`` / ``ms_primary_D.json`` / ``.historical.json``
  一律不读写；本入口只写「日频环境读数」这一派生面；
- **生产行不可覆盖**：目标日已有非 ``backfill`` 身份的行/文件（含无 purpose 字段的存量
  生产行）⇒ 整批拒写，且全部目标日先过前置（all-or-nothing），任一不合格即零写入；
- **幂等**：同日重跑只覆盖**同 purpose** 旧行，覆盖前把完整旧行归档到
  ``<run_dir>/replaced/``，旧身份写进收据 ``results[].replaced``；行数不增；
- **只接受 backfill 沙箱产物**：源 run 目录 + 同 run 历史回补收据（身份自证）+ 该日
  ``SEALED_HISTORICAL`` + 源 pool 文件 ``payload_hash`` 复算与 ``scan_id`` 一致，
  任一不符 fail-closed；
- **降级/冰点 env 允许导入**（2026-11-20 裁决）：保留 ``degraded=true`` 与缺失原因，
  让下游「看得见并按自身规则拒绝」（``bc/pools.py`` 已对 degraded 硬拒），而不是
  「根本看不到」；导入不洗掉 degraded，也不替下游下结论；
- **零 schema 变更 / 零消费者改动**：env 身份与血缘全部落在既有 ``payload``（st/bc）与
  ``ms_env_*.json`` 顶层（ms）；写入口复用既有唯一写方（``IntelStore.st_env_upsert`` /
  ``IntelStore.bc_env_upsert`` / ``atomic_write_json(ms.pools._env_file_path(...))``），
  不另写第二份写路径；
- **不注册调度**：只经本模块 CLI，计划任务不得引用（同 ``st/ms/bc.historical_backfill``）。

收据落 ``<data_dir 的父目录>/intel_replay/<lane>_env_import/<run_id>/receipt.json``，
与既有历史回补收据同一层级约定；``--dry-run`` 只读演练，不建目录、不写库、不写收据。

CLI::

    python -m my_trader_pkg.intel.env_import --lane st \\
        --date 20261113 [--date 20261116 ...] \\
        --state-root <状态根> [--data-dir <生产或隔离 data/intel>] \\
        --source-run <沙箱 run_id 或目录> --operator <署名> --reason <原因> [--dry-run]

    # bc：--source-run 可直接给 bc 历史沙箱根（<state_root>/data/intel_replay/bc_historical_sandbox）
    python -m my_trader_pkg.intel.env_import --lane bc --date 20261113 ...
"""

from __future__ import annotations

import argparse
import dataclasses
import datetime as _dt
import json
import shutil
import sys
import uuid
from pathlib import Path
from typing import Any, Callable

from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.common.tz_utils import now_cn
from my_trader_pkg.intel.env_import_common import (
    ENV_KIND,
    ERROR_DATE,
    ERROR_LANE,
    ERROR_NOT_TRADING_DAY,
    ERROR_OPERATOR,
    ERROR_PRODUCTION_ROW,
    ERROR_PURPOSE,
    ERROR_SOURCE_ENV_MISSING,
    ERROR_SOURCE_NOT_BACKFILL,
    ERROR_TARGET_MISSING,
    ERROR_TARGET_UNREADABLE,
    EnvImportError,
    IMPORT_SUBDIR,
    LANE_BC,
    LANE_MS,
    LANE_ST,
    LANES,
    PURPOSE,
    RUN_KIND,
    _assert_bc_receipt_product,
    _assert_source_is_not_target,
    _canonical_product_present,
    _env_identity,
    _file_sha256,
    _is_backfill_identity,
    _parse_day,
    _payload_of,
    _payload_sha256,
    _public_plan,
    _read_source_env,
    _read_source_pool,
    _replaced_identity,
    _resolve_source_receipts,
    _resolve_source_sandbox,
    _sealed_day_result,
    _target_env,
    _validate_days,
)


# ------------------------------------------------------------------ 主流程


def import_historical_env(
    *,
    lane: str,
    state_root: Path,
    production_cfg: Any,
    source_run: str | Path,
    days: list[_dt.date],
    operator: str,
    reason: str,
    purpose: str = PURPOSE,
    dry_run: bool = False,
    progress: Callable[[str], None] | None = None,
) -> dict[str, Any]:
    """把历史回补沙箱的 env 读数按 PIT 键导入 ``production_cfg`` 指向的数据面。

    返回收据 dict；任一前置不符抛 ``EnvImportError``（目标侧零写入）。
    """
    from my_trader_pkg.intel.store import IntelStore

    log = progress or (lambda message: None)
    if lane not in LANES:
        raise EnvImportError(ERROR_LANE, f"--lane 只接受 {LANES}: {lane!r}")
    if str(purpose) != PURPOSE:
        raise EnvImportError(
            ERROR_PURPOSE,
            f"--purpose 只接受 {PURPOSE!r}（导入绝不写 production 语义）: {purpose!r}",
        )
    operator = str(operator or "").strip()
    reason = str(reason or "").strip()
    if not operator or not reason:
        raise EnvImportError(ERROR_OPERATOR, "导入必须留痕 --operator 与 --reason")

    started = now_cn()
    ordered = _validate_days(list(days), started.date())
    sandbox_dir = _resolve_source_sandbox(Path(state_root), lane, source_run)
    sandbox_cfg = dataclasses.replace(production_cfg, data_dir=sandbox_dir / "intel")
    _assert_source_is_not_target(sandbox_dir, production_cfg)
    receipts = _resolve_source_receipts(Path(state_root), lane, sandbox_dir, ordered)
    receipt_paths = sorted({path for path, _, _ in receipts.values()})
    receipt_run_ids = sorted({item[2] for item in receipts.values()})
    source_run_id = receipt_run_ids[0] if len(receipt_run_ids) == 1 else ",".join(receipt_run_ids)
    source_receipt_meta: dict[str, Any] = (
        {"path": str(receipt_paths[0]), "sha256": _file_sha256(receipt_paths[0])}
        if len(receipt_paths) == 1
        else {
            "paths": [{"path": str(path), "sha256": _file_sha256(path)} for path in receipt_paths]
        }
    )
    log(f"{lane} 回补源: {sandbox_dir}（收据 {', '.join(str(p) for p in receipt_paths)}）")

    import_run_id = (
        f"{lane}-env-import-{ordered[0]:%Y%m%d}-{started:%Y%m%d-%H%M%S}-{uuid.uuid4().hex[:12]}"
    )
    target_data_dir = Path(production_cfg.data_dir)
    run_dir = target_data_dir.parent / "intel_replay" / IMPORT_SUBDIR[lane] / import_run_id

    # ① 全批前置（只读）：源 env / 源 pool / 目标身份 —— 任一不合格即整体拒写。
    plans: list[dict[str, Any]] = []
    for day in ordered:
        receipt_path, source_receipt, day_run_id = receipts[day]
        receipt_sha = _file_sha256(receipt_path)
        sealed = _sealed_day_result(source_receipt, day, lane)
        env = _read_source_env(lane, sandbox_cfg, day)
        if not env["tier"]:
            raise EnvImportError(
                ERROR_SOURCE_ENV_MISSING,
                f"源沙箱 {day.isoformat()} 的 env 缺档位（stage/env_stage 空），拒绝导入空壳",
            )
        pool = _read_source_pool(lane, sandbox_cfg, day, env["payload"], env_tier=env["tier"])
        if lane == LANE_BC:
            _assert_bc_receipt_product(source_receipt, pool)
        existing, target = _target_env(lane, production_cfg, day)
        replaced: dict[str, Any] | None = None
        action = "created"
        if existing is not None:
            existing_payload = _payload_of(existing)
            if not _is_backfill_identity(existing_payload):
                purpose_text, run_kind_text = _env_identity(existing_payload)
                raise EnvImportError(
                    ERROR_PRODUCTION_ROW,
                    f"{day.isoformat()} 已存在生产 env（purpose={purpose_text!r} "
                    f"run_kind={run_kind_text!r}），导入绝不覆盖生产行；"
                    "如需替换请人工先归档并说明原因",
                )
            action = "replaced"
            replaced = _replaced_identity(existing, lane, target)
        plans.append(
            {
                "business_day": day.isoformat(),
                "action": action,
                "target": target,
                "target_kind": ENV_KIND[lane],
                "source": {
                    "sandbox_run_id": day_run_id,
                    "sandbox_dir": str(sandbox_dir),
                    "env_source": env["source"],
                    "env_payload_sha256": env["sha256"],
                    "pool_path": pool["path"],
                    "pool_sha256": pool["sha256"],
                    "pool_payload_hash": pool["payload_hash"],
                    "scan_id": pool["scan_id"],
                    "tier": env["tier"],
                    "degraded": env["degraded"],
                    "degraded_reasons": env["degraded_reasons"],
                    "historical_receipt": {"path": str(receipt_path), "sha256": receipt_sha},
                    "historical_status": sealed.get("status"),
                },
                "env": env,
                "existing": existing,
                "canonical_product_present": _canonical_product_present(lane, production_cfg, day),
                "replaced": replaced,
            }
        )

    base = {
        "run_id": import_run_id,
        "lane": lane,
        "purpose": PURPOSE,
        "run_kind": RUN_KIND,
        "operator": operator,
        "reason": reason,
        "started_at": started.isoformat(),
        "target_data_dir": str(target_data_dir),
        "target_db": str(production_cfg.db_path),
        "source_run_id": source_run_id,
        "source_sandbox_dir": str(sandbox_dir),
        "source_receipt": source_receipt_meta,
        "days": [day.isoformat() for day in ordered],
    }
    if dry_run:
        return {
            **base,
            "ok": True,
            "dry_run": True,
            "execution_blocked": True,
            "promotion_eligible": False,
            "results": [_public_plan(plan) for plan in plans],
        }

    # ② 落盘：先归档被替换身份，再写 env；同 purpose 重跑幂等（行数不增）。
    run_dir.mkdir(parents=True, exist_ok=False)
    replaced_dir = run_dir / "replaced"
    results: list[dict[str, Any]] = []
    store = IntelStore(production_cfg.db_path) if lane in (LANE_ST, LANE_BC) else None
    try:
        for plan in plans:
            day = _dt.date.fromisoformat(plan["business_day"])
            replaced = plan["replaced"]
            archive: str | None = None
            if replaced is not None:
                replaced_dir.mkdir(parents=True, exist_ok=True)
                name = "st_env" if lane == LANE_ST else "bc_env" if lane == LANE_BC else "ms_env"
                archive_path = replaced_dir / f"{name}_{day:%Y%m%d}.json"
                if lane == LANE_MS:
                    shutil.copy2(Path(plan["target"]), archive_path)
                else:
                    atomic_write_json(archive_path, plan["existing"] or {})
                archive = str(archive_path)
            env = plan["env"]
            lineage = {
                "run_id": import_run_id,
                "lane": lane,
                "operator": operator,
                "reason": reason,
                "imported_at": now_cn().isoformat(),
                "source_run_id": plan["source"]["sandbox_run_id"],
                "source_sandbox_dir": str(sandbox_dir),
                "source_env_file": env["source"],
                "source_env_sha256": env["sha256"],
                "source_pool_path": plan["source"]["pool_path"],
                "source_pool_sha256": plan["source"]["pool_sha256"],
                "source_pool_payload_hash": plan["source"]["pool_payload_hash"],
                "historical_receipt": plan["source"]["historical_receipt"],
                "env": {
                    "tier": env["tier"],
                    "degraded": env["degraded"],
                    "degraded_reasons": env["degraded_reasons"],
                    "scan_id": plan["source"]["scan_id"],
                },
                "replaced": None
                if replaced is None
                else {
                    "import_run_id": replaced["import_run_id"],
                    "payload_sha256": replaced["payload_sha256"],
                    "stage": replaced["stage"],
                },
            }
            merged = {
                **env["payload"],
                "purpose": PURPOSE,
                "run_kind": RUN_KIND,
                "promotion_eligible": False,
                "execution_blocked": True,
                "env_import": lineage,
            }
            if lane == LANE_ST:
                assert store is not None
                columns = env["columns"]
                store.st_env_upsert(
                    day,
                    stage=str(columns.get("stage") or ""),
                    stage_score=columns.get("stage_score"),
                    thermo_stage=str(columns.get("thermo_stage") or ""),
                    thermo_score=columns.get("thermo_score"),
                    limit_up_cnt=columns.get("limit_up_cnt"),
                    limit_down_cnt=columns.get("limit_down_cnt"),
                    max_board=columns.get("max_board"),
                    promote_rate=columns.get("promote_rate"),
                    one_to_two=columns.get("one_to_two"),
                    two_to_three=columns.get("two_to_three"),
                    break_rate=columns.get("break_rate"),
                    yest_board_prem=columns.get("yest_board_prem"),
                    mainline_conc=columns.get("mainline_conc"),
                    env_coeff=float(columns.get("env_coeff") or 0.0),
                    payload=merged,
                )
            elif lane == LANE_BC:
                assert store is not None
                columns = env["columns"]
                store.bc_env_upsert(
                    day,
                    stage=str(columns.get("stage") or ""),
                    env_coeff=float(columns.get("env_coeff") or 0.0),
                    weekday_adjust=columns.get("weekday_adjust"),
                    ice_streak=columns.get("ice_streak"),
                    bottom_signal_score=columns.get("bottom_signal_score"),
                    overload_index=columns.get("overload_index"),
                    fusing_state=str(columns.get("fusing_state") or "normal"),
                    thermo_stage=str(columns.get("thermo_stage") or ""),
                    payload=merged,
                )
            else:
                atomic_write_json(Path(plan["target"]), merged)
            results.append(
                {
                    **_public_plan(plan),
                    "identity": {
                        "purpose": PURPOSE,
                        "run_kind": RUN_KIND,
                        "promotion_eligible": False,
                        "execution_blocked": True,
                        "payload_sha256": _payload_sha256(merged),
                    },
                    "replaced_archive": archive,
                }
            )
            log(f"{day.isoformat()} {plan['action']}（{ENV_KIND[lane]}）")
    finally:
        if store is not None:
            store.close()
        receipt = {
            **base,
            "ok": bool(results) and all(item.get("identity") for item in results),
            "finished_at": now_cn().isoformat(),
            "execution_blocked": True,
            "promotion_eligible": False,
            "replaced_archive_dir": str(replaced_dir) if replaced_dir.is_dir() else None,
            "results": results,
        }
        atomic_write_json(run_dir / "receipt.json", receipt)
    receipt["receipt_path"] = str(run_dir / "receipt.json")
    return receipt


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description=(
            "历史回补 st_env/ms_env/bc_env 导入生产面（显式受控入口；不写 C1 快照、不覆盖生产行）"
        )
    )
    parser.add_argument("--lane", required=True, choices=list(LANES))
    parser.add_argument(
        "--date",
        "--biz-date",
        dest="date",
        required=True,
        action="append",
        help="目标业务日 YYYYMMDD，可重复（连续多日）",
    )
    parser.add_argument("--state-root", required=True, type=Path)
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=None,
        help="目标 data/intel（缺省 = <state-root>/data/intel）",
    )
    parser.add_argument(
        "--source-run",
        required=True,
        help=(
            "沙箱 run_id（相对 <state-root>/data/intel_replay/<lane>_historical_sandbox）"
            "或目录；bc 可直接给 bc_historical_sandbox 根目录"
        ),
    )
    parser.add_argument(
        "--purpose",
        default=PURPOSE,
        help=f"导入用途，只接受 {PURPOSE}（导入绝不写 production 语义）",
    )
    parser.add_argument("--operator", required=True, help="操作者署名（留痕）")
    parser.add_argument("--reason", required=True, help="导入原因（留痕）")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)
    if str(args.purpose) != PURPOSE:
        print(
            json.dumps(
                {
                    "ok": False,
                    "error_code": ERROR_PURPOSE,
                    "error": f"--purpose 只接受 {PURPOSE!r}: {args.purpose!r}",
                },
                ensure_ascii=False,
                allow_nan=False,
            )
        )
        return 2
    try:
        days = [_parse_day(text) for text in args.date]
    except ValueError:
        print(
            json.dumps(
                {"ok": False, "error_code": ERROR_DATE, "error": "--date 必须为 YYYYMMDD"},
                ensure_ascii=False,
                allow_nan=False,
            )
        )
        return 2
    from my_trader_pkg.intel.config import IntelConfig

    state_root = Path(args.state_root).resolve()
    data_dir = (args.data_dir or (state_root / "data" / "intel")).resolve()
    production_cfg = IntelConfig(data_dir=data_dir)
    try:
        result = import_historical_env(
            lane=args.lane,
            state_root=state_root,
            production_cfg=production_cfg,
            source_run=args.source_run,
            days=days,
            operator=args.operator,
            reason=args.reason,
            purpose=args.purpose,
            dry_run=args.dry_run,
            progress=lambda message: print(message, flush=True),
        )
    except EnvImportError as exc:
        print(
            json.dumps(
                {"ok": False, "error_code": exc.code, "error": str(exc)},
                ensure_ascii=False,
                allow_nan=False,
            )
        )
        return 2
    print(json.dumps(result, ensure_ascii=False, allow_nan=False, default=str))
    return 0 if result.get("ok") else 2


__all__ = [
    "ENV_KIND",
    "ERROR_PRODUCTION_ROW",
    "ERROR_SOURCE_NOT_BACKFILL",
    "EnvImportError",
    "LANES",
    "PURPOSE",
    "RUN_KIND",
    "import_historical_env",
    "main",
]


if __name__ == "__main__":
    sys.exit(main())
