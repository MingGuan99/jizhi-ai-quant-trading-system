"""短线池 st.scan **显式历史回补**入口（``pool_contract.md`` C1-a 受控例外；2026-11-18）。

为什么要有：计划任务预检只允许 ``today-cn``、行情包发布拒绝跨北京日补录（审计报告
20261117 M-2，合同正确），于是「北京 24:00 前没跑完」的业务日在 st 序列里永久缺失。
C1-a 允许**为缺失的历史业务日新建快照**，本模块就是 st 泳道的这条显式路径。

硬边界（合同依据 C1 / C1-a / §6 / §7）：

- **显式入口**：只经本模块 CLI，必须给 ``--date``、``--operator``、``--reason``；
  不注册任何计划任务，不接 ``run_batch``（测试钉住调度配置零引用）；
- **只补缺日**：规范当日文件 ``st_primary_D.json`` 是有效结论 → 拒绝（C1 不可变）；
  只允许「缺席」或「生产失败标记（retract_guard=market_unavailable）」两态；历史回补
  产物已存在 → 拒绝（覆盖即违规，重补须先人工归档旧产物，C1-a 第 3 条）；
- **不冒充当日**：目标日必须是严格交易日且早于北京今日；行情只读
  ``universe-backfill`` 索引里 ``purpose=backfill`` 的 SEALED_BACKFILL 封存包
  （复用泳道中立的 ``intel.common.historical_pack.load_sealed_backfill`` 逐层核验，
  与 bc 同一实现，不另写第二套）；
  生产 ``market-input-pack-switch`` / 日线水位 / 当日 active 指针一概不读不写；
- **零生产库写入**：生产 ``intel.sqlite`` 只读备份进独占沙箱（复用泳道中立的
  ``intel.common.historical_sandbox``），``run_st_scan`` 的 st_env / st_scores / st_signals /
  ``pool_admission_log`` / 退出扫描写入全部落沙箱 ⇒ 回补行**机械地**不进 C11/C14 晋级
  统计与日常派发证据（C1-a 第 4 条）；生产侧只新增 ``st_primary_D.historical.json``
  与 ``data/intel_replay/st_historical/<run_id>/`` 收据；
- **按业务日顺序可重放**：多日一次性按升序在**同一沙箱**里逐日跑，前一日 st_env 对
  后一日可见；首日的前一交易日 st_env 必须已在生产库（否则 ``st_env_latest(≤D-1)``
  会静默取到更早一日，主线集中度修正读错日）——缺失即拒绝，除非显式
  ``--allow-predecessor-gap`` 且产物与收据记 ``predecessor_gap=true``；任一日无结论即停，
  后续日标 ``not_run``（不让后一日在前一日空洞上继续算）。

产物身份：``historical_backfill=true`` / ``historical_available_at`` /
``execution_blocked=true`` / ``promotion_eligible=false`` / ``run_kind=backfill`` /
``run_id`` / ``backfill{operator,reason,computed_at,...}`` / ``source_pack``，
UI 由 ``st.historical_artifacts`` 校验后以 ``st_historical_backfill`` 标注只读展示。

CLI::

    python -m my_trader_pkg.intel.st.historical_backfill \\
        --state-root D:\\mynautilustrader-state \\
        --data-dir D:\\mynautilustrader-state\\data\\intel \\
        --date 20261117 [--date 20261118 ...] --operator <署名> --reason <原因> \\
        [--sandbox <dir>] [--allow-predecessor-gap] [--dry-run]
"""

from __future__ import annotations

import argparse
import datetime as _dt
import json
import logging
import shutil
import sys
import uuid
from pathlib import Path
from typing import Any, Callable

from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.common.tz_utils import CN_TZ, now_cn
from my_trader_pkg.intel.common.historical_pack import (
    HistoricalBackfillError,
    HistoricalPackSource,
    load_sealed_backfill,
)
from my_trader_pkg.intel.common.historical_sandbox import (
    SandboxIsolationError,
    build_sandbox_config,
    sandbox_run_dir,
)
from my_trader_pkg.intel.st.historical_artifacts import (
    ST_HISTORICAL_PURPOSE,
    canonical_state,
    is_failure_marker,
    st_historical_pool_file_path,
)
from my_trader_pkg.intel.st.pool_artifacts import payload_hash, st_pool_file_path

logger = logging.getLogger("intel.st.historical_backfill")

#: 上证指数候选（与 ``st.market_loader.load_market`` 的探测顺序一致；仅供历史复原）
_INDEX_CANDIDATES = ("1.000001", "000001.SH")
#: 回补产物的已知 PIT 近似（如实标注，不宣称还原当时生产池；research_data_readiness §6）
_PIT_NOTES = (
    "沙箱为生产库在线备份副本：universe/zt_pool/st_env 按业务日键读取（st_env 取 ≤D-1），"
    "题材成员按 as-of 读取；证券名称/流通股本等终端当期字段为近似",
    "退出扫描只作用于沙箱副本，不改生产持仓/活跃条目",
)

LoaderFactory = Callable[[Any], Callable[..., dict[str, Any]]]


class StHistoricalBackfillError(RuntimeError):
    """回补前置/输入/产物不满足合同（显式失败，不写生产侧任何文件）。"""


def _parse_day(text: str) -> _dt.date:
    return _dt.datetime.strptime(text, "%Y%m%d").replace(tzinfo=CN_TZ).date()


def _default_loader_factory(source: Any) -> Callable[..., dict[str, Any]]:
    """历史 pack 视图 → st 行情装载器（口径全走 ``st.market_loader.load_market``）。"""
    from my_trader_pkg.intel.st.market_loader import load_market

    def loader(cfg: Any, codes: list[str], biz_date: _dt.date) -> dict[str, Any]:
        return load_market(cfg, codes, biz_date, xtdata=source)

    return loader


def _preflight(
    production_cfg: Any,
    days: list[_dt.date],
    *,
    today: _dt.date,
    allow_predecessor_gap: bool,
) -> dict[str, Any]:
    """全部目标日先过前置（全有或全无）：任一日不合格即整体拒绝，生产侧零写入。"""
    from my_trader_pkg.intel.store import IntelStore
    from my_trader_pkg.market.trading_session import (
        is_trading_day_strict,
        next_trading_day,
        previous_trading_day,
    )

    if not days:
        raise StHistoricalBackfillError("缺少目标业务日（--date YYYYMMDD，可重复）")
    if len(set(days)) != len(days):
        raise StHistoricalBackfillError("目标业务日重复")
    ordered = sorted(days)
    states: dict[str, str] = {}
    for day in ordered:
        if not is_trading_day_strict(_dt.datetime.combine(day, _dt.time(10))):
            raise StHistoricalBackfillError(f"{day.isoformat()} 不是交易日，无盘后状态可回补")
        if day >= today:
            raise StHistoricalBackfillError(
                f"{day.isoformat()} 不早于北京今日 {today.isoformat()}：当日产物只走生产批，"
                "回补不得冒充当日"
            )
        state = canonical_state(production_cfg, day)
        if state == "present":
            raise StHistoricalBackfillError(
                f"规范当日文件已是有效快照，C1 不可变，拒绝回补: "
                f"{st_pool_file_path(production_cfg, 'st.scan', day)}"
            )
        historical = st_historical_pool_file_path(production_cfg, day)
        if historical.exists():
            raise StHistoricalBackfillError(
                f"历史回补产物已存在，拒绝覆盖（重补须先人工归档旧产物）: {historical}"
            )
        states[day.isoformat()] = state
    # 连续段：相邻目标日之间不得夹着「生产库也没有 st_env」的交易日（否则后一日的
    # 前序 st_env 读到更早一日）。首日前一交易日同理。
    db_path = Path(production_cfg.db_path)
    if not db_path.is_file():
        raise StHistoricalBackfillError(f"生产 intel 库不存在: {db_path}")
    gaps: list[str] = []
    universe_missing: list[str] = []
    selected = {day.isoformat() for day in ordered}
    with IntelStore.open_read_only(db_path) as store:
        for day in ordered:
            prev = previous_trading_day(day)
            if prev.isoformat() not in selected and not store.st_env_by_date(prev.isoformat()):
                gaps.append(f"{day.isoformat()}←{prev.isoformat()}")
            if not store.universe_rows(day):
                universe_missing.append(day.isoformat())
        downstream = {
            day.isoformat(): bool(store.st_env_by_date(next_trading_day(day).isoformat()))
            for day in ordered
        }
    if universe_missing:
        raise StHistoricalBackfillError(
            "目标日缺可投域快照，按 §6 复核顺序先补行情包 → 补可投域 → 再补池: "
            + ",".join(universe_missing)
        )
    if gaps and not allow_predecessor_gap:
        raise StHistoricalBackfillError(
            "前一交易日 st_env 在生产库缺失且不在本次目标内（乱序/跳日会让前序因子读错日）；"
            "请把缺口日一并按序回补，或显式 --allow-predecessor-gap 并接受产物标注: "
            + ",".join(gaps)
        )
    return {
        "days": ordered,
        "canonical_state": states,
        "predecessor_gaps": gaps,
        "next_day_production_env_present": downstream,
    }


def _copy_thermo(production_cfg: Any, sandbox_cfg: Any, day: _dt.date) -> bool:
    name = f"thermo_{day:%Y%m%d}.json"
    origin = Path(production_cfg.thermo_dir) / name
    if not origin.is_file():
        return False
    Path(sandbox_cfg.thermo_dir).mkdir(parents=True, exist_ok=True)
    shutil.copy2(origin, Path(sandbox_cfg.thermo_dir) / name)
    return True


def _historical_product(
    payload: dict[str, Any],
    *,
    identity: dict[str, Any],
    day: _dt.date,
    run_id: str,
    backfill: dict[str, Any],
) -> dict[str, Any]:
    """沙箱 st.scan 产物 → 显式历史回补产物（entries/env 原样，只加历史身份）。"""
    product = dict(payload)
    product["date"] = day.isoformat()
    product["original_snapshot_id"] = payload.get("snapshot_id")
    product["snapshot_id"] = f"backfill:{run_id}"
    product["historical_backfill"] = True
    product["historical_available_at"] = backfill["computed_at"]
    product["execution_blocked"] = True
    product["promotion_eligible"] = False
    product["run_kind"] = "backfill"
    product["run_id"] = run_id
    product["backfill"] = backfill
    product["source_pack"] = {
        "pack_id": identity["pack_id"],
        "path": str(identity["pack_path"]),
        "sha256": identity["pack_sha256"],
        "file_sha256": identity["pack_file_sha256"],
        "business_day": day.isoformat(),
        "stock_daily_sha256": identity["stock_daily_sha256"],
        "calendar_sha256": identity["calendar_sha256"],
        "security_master_sha256": identity["security_master_sha256"],
        "snapshot_id": identity["snapshot_id"],
        "source_observed_at": identity["source_observed_at"],
        "pack_historical_available_at": identity["historical_available_at"],
    }
    raw_meta = payload.get("meta")
    product["meta"] = {
        **(raw_meta if isinstance(raw_meta, dict) else {}),
        "purpose": ST_HISTORICAL_PURPOSE,
        "snapshot_phase": "historical_backfill",
        "formal_sample": False,
    }
    return product


def run_st_historical_backfill(
    *,
    production_cfg: Any,
    home: Path,
    days: list[_dt.date],
    sandbox_root: Path,
    operator: str,
    reason: str,
    live_xtdata: Any = None,
    pack_path: Path | None = None,
    allow_predecessor_gap: bool = False,
    dry_run: bool = False,
    loader_factory: LoaderFactory | None = None,
    progress: Callable[[str], None] | None = None,
) -> dict[str, Any]:
    """执行一次显式历史回补；返回收据 dict。前置不过抛 ``StHistoricalBackfillError``。

    ``pack_path`` = 该日显式 ``purpose=backfill`` 封存包（历史日全市场包，单日）；
    缺省仍按 ``universe-backfill`` 索引取封存包。核验层与索引路径同一实现。
    """
    from my_trader_pkg.intel.st.pools import run_st_scan
    from my_trader_pkg.intel.store import IntelStore

    log = progress or (lambda message: None)
    operator = str(operator or "").strip()
    reason = str(reason or "").strip()
    if not operator or not reason:
        raise StHistoricalBackfillError("显式回补必须留痕 --operator 与 --reason")
    if pack_path is not None and len(days) != 1:
        raise StHistoricalBackfillError("--market-input 只接受单日回补（pack 绑定单一业务日）")
    started = now_cn()
    plan = _preflight(
        production_cfg,
        days,
        today=started.date(),
        allow_predecessor_gap=allow_predecessor_gap,
    )
    ordered: list[_dt.date] = plan["days"]
    run_id = f"st-hist-{ordered[0]:%Y%m%d}-{started:%Y%m%d-%H%M%S}-{uuid.uuid4().hex[:12]}"
    try:
        identities = {day: load_sealed_backfill(home, day, pack_path=pack_path) for day in ordered}
    except HistoricalBackfillError as exc:
        raise StHistoricalBackfillError(str(exc)) from exc
    base = {
        "run_id": run_id,
        "run_kind": "backfill",
        "operator": operator,
        "reason": reason,
        "started_at": started.isoformat(),
        "days": [day.isoformat() for day in ordered],
        "canonical_state": plan["canonical_state"],
        "predecessor_gaps": plan["predecessor_gaps"],
        "next_day_production_env_present": plan["next_day_production_env_present"],
        "source_packs": {
            day.isoformat(): {"path": str(item["pack_path"]), "sha256": item["pack_sha256"]}
            for day, item in identities.items()
        },
    }
    if dry_run:
        return {"ok": True, "dry_run": True, **base}

    factory = loader_factory or _default_loader_factory
    try:
        cfg = build_sandbox_config(production_cfg, sandbox_run_dir(sandbox_root, run_id))
    except SandboxIsolationError as exc:
        raise StHistoricalBackfillError(str(exc)) from exc
    run_dir = Path(production_cfg.data_dir).parent / "intel_replay" / "st_historical" / run_id
    run_dir.mkdir(parents=True, exist_ok=False)
    results: list[dict[str, Any]] = [
        {"business_day": day.isoformat(), "status": "NOT_RUN"} for day in ordered
    ]
    active_row: dict[str, Any] | None = None
    store: IntelStore | None = None
    try:
        store = IntelStore(cfg.db_path)
        for day, row in zip(ordered, results, strict=True):
            active_row = row
            row["status"] = "ERROR"
            identity = identities[day]
            log(f"{day.isoformat()} 历史 pack: {identity['pack_path']}")
            source = HistoricalPackSource(
                identity, live_xtdata=live_xtdata, index_candidates=list(_INDEX_CANDIDATES)
            )
            thermo_copied = _copy_thermo(production_cfg, cfg, day)
            scan = run_st_scan(cfg, today=day, store=store, market_loader=factory(source))
            sandbox_pool = st_pool_file_path(cfg, "st.scan", day)
            row.update(
                scan_ok=bool(scan.get("ok")),
                scan_degraded=bool(scan.get("degraded")),
                scan_message=scan.get("message"),
                thermometer_copied=thermo_copied,
            )
            payload: Any = None
            if sandbox_pool.is_file():
                payload = json.loads(sandbox_pool.read_text(encoding="utf-8"))
            if not isinstance(payload, dict) or is_failure_marker(payload):
                # 无结论（数据源不可用/撤回守卫）：不发布、停止后续日（后一日依赖本日 st_env）。
                row["status"] = "NO_CONCLUSION"
                break
            entries = payload.get("entries")
            if not isinstance(entries, list) or payload.get("payload_hash") != payload_hash(
                entries
            ):
                raise StHistoricalBackfillError("沙箱产物 payload_hash 与 entries 不一致")
            if any(
                not isinstance(entry, dict)
                or (entry.get("final") is not None and not isinstance(entry["final"], dict))
                for entry in entries
            ):
                raise StHistoricalBackfillError("沙箱产物 entries 的准入记录格式无效")
            pool_env = payload.get("env")
            if pool_env is not None and not isinstance(pool_env, dict):
                raise StHistoricalBackfillError("沙箱产物 env 格式无效")
            env = store.st_env_by_date(day.isoformat()) or {}
            raw_env_payload = env.get("payload")
            env_payload = raw_env_payload if isinstance(raw_env_payload, dict) else {}
            if env_payload.get("scan_id") != payload.get("scan_id"):
                raise StHistoricalBackfillError("沙箱 st_env 与产物 scan_id 不一致")
            computed_at = now_cn().isoformat()
            backfill = {
                "operator": operator,
                "reason": reason,
                "computed_at": computed_at,
                "requested_days": base["days"],
                "canonical_state": plan["canonical_state"][day.isoformat()],
                "predecessor_gap": any(
                    gap.startswith(day.isoformat()) for gap in base["predecessor_gaps"]
                ),
                "next_day_production_env_present": plan["next_day_production_env_present"][
                    day.isoformat()
                ],
                "downstream_not_replayed": (
                    "已存在的后续生产快照按 C1 不重算；其前序因子若曾读到更早一日，本回补不改写"
                ),
                "pit_notes": list(_PIT_NOTES),
                "sandbox_run_dir": str(cfg.data_dir.parent),
            }
            product = _historical_product(
                payload, identity=identity, day=day, run_id=run_id, backfill=backfill
            )
            target = st_historical_pool_file_path(production_cfg, day)
            # 封存后不得再解释沙箱字段，否则异常会留下无法修正重跑的归档。
            sealed = {
                "status": "SEALED_HISTORICAL",
                "product_path": str(target),
                "product_payload_hash": product["payload_hash"],
                "entries_n": len(entries),
                "admitted_n": sum(
                    1 for entry in entries if (entry.get("final") or {}).get("admitted") is True
                ),
                "degraded": bool(product.get("degraded")),
                "stage": (pool_env or {}).get("stage"),
            }
            atomic_write_json(run_dir / f"st_primary_{day:%Y%m%d}.sandbox.json", payload)
            try:
                # 不覆盖：并发或抢先写入的同名产物原样保留（C1-a 第 3 条）。
                atomic_write_json(target, product, overwrite=False)
            except FileExistsError as exc:
                raise StHistoricalBackfillError(f"历史回补产物已存在，拒绝覆盖: {target}") from exc
            row.update(sealed)
    except Exception as exc:
        if active_row is not None:
            active_row["error"] = str(exc)
        raise
    finally:
        if store is not None:
            store.close()
        receipt = {
            **base,
            "ok": bool(results) and all(r.get("status") == "SEALED_HISTORICAL" for r in results),
            "finished_at": now_cn().isoformat(),
            "execution_blocked": True,
            "promotion_eligible": False,
            "production_db_readonly": str(production_cfg.db_path),
            "sandbox_run_dir": str(cfg.data_dir.parent),
            "results": results,
        }
        atomic_write_json(run_dir / "receipt.json", receipt)
    receipt["receipt_path"] = str(run_dir / "receipt.json")
    return receipt


def main(argv: list[str] | None = None) -> int:
    from my_trader_pkg.intel.xtquant_entry import prepare_xtquant_entry

    prepare_xtquant_entry()  # 首次触达 xtquant 前修补连接配置（审计 20261120 H3）
    parser = argparse.ArgumentParser(
        description="短线池 st.scan 显式历史回补（C1-a；不写规范当日文件、不改生产库）"
    )
    parser.add_argument("--state-root", required=True, type=Path)
    parser.add_argument("--data-dir", required=True, type=Path, help="生产 data/intel")
    parser.add_argument(
        "--date",
        "--biz-date",  # 与 recover_universe_day 的显式业务日参数同名口径
        dest="date",
        required=True,
        action="append",
        help="目标业务日 YYYYMMDD，可重复",
    )
    parser.add_argument("--operator", required=True, help="操作者署名（留痕）")
    parser.add_argument("--reason", required=True, help="回补原因（留痕）")
    parser.add_argument("--sandbox", type=Path, default=None)
    parser.add_argument(
        "--market-input",
        type=Path,
        default=None,
        help="显式 purpose=backfill 封存包（历史日全市场包，单日）",
    )
    parser.add_argument("--allow-predecessor-gap", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)
    try:
        days = [_parse_day(text) for text in args.date]
    except ValueError:
        parser.error("--date 必须为 YYYYMMDD")
    from my_trader_pkg.intel.config import IntelConfig

    production_cfg = IntelConfig(data_dir=args.data_dir.resolve())
    state_root = Path(args.state_root).resolve()
    sandbox = args.sandbox or (state_root / "data" / "intel_replay" / "st_historical_sandbox")
    try:
        result = run_st_historical_backfill(
            production_cfg=production_cfg,
            home=state_root / "data" / "lakehouse",
            days=days,
            sandbox_root=sandbox,
            operator=args.operator,
            reason=args.reason,
            live_xtdata=None if args.dry_run else _load_live_xtdata(),
            pack_path=args.market_input,
            allow_predecessor_gap=args.allow_predecessor_gap,
            dry_run=args.dry_run,
            progress=lambda message: print(message, flush=True),
        )
    except StHistoricalBackfillError as exc:
        print(json.dumps({"ok": False, "error": str(exc)}, ensure_ascii=False, allow_nan=False))
        return 2
    print(json.dumps(result, ensure_ascii=False, allow_nan=False, default=str))
    return 0 if result.get("ok") else 2


def _load_live_xtdata() -> Any:
    from xtquant import xtdata

    return xtdata


__all__ = [
    "StHistoricalBackfillError",
    "main",
    "run_st_historical_backfill",
]


if __name__ == "__main__":
    sys.exit(main())
