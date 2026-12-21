"""中短线池 ``ms.scan`` **显式历史回补**入口（``pool_contract.md`` C1-a 受控例外）。

为什么要有：2026-11-19 用户裁决「所有股票池、所有泳道一律允许历史重建，理由是
不能重建就无法回测」，取代此前「MS 历史语义未裁决，不提供回补入口」的现状。
本模块是 ms 泳道与 ``st``/``bc`` **同构**的那条显式路径（同一封存 pack 合同、
同一沙箱隔离、同一收据口径）。

硬边界（合同依据 C1 / C1-a / §6 / §7）：

- **显式入口**：只经本模块 CLI；必须给 ``--date``、``--purpose backfill``、
  ``--operator``、``--reason``。不注册调度、不改 ``run_batch`` 的既有历史闸；
- **绝不写 production**：``--purpose`` 只接受 ``backfill``，任何其他取值在读取输入前
  rc=2 拒绝（``MS_HIST_PURPOSE_REJECTED``）；产物身份恒为
  ``purpose=ms_historical_backfill`` / ``execution_blocked=true`` / ``promotion_eligible=false``；
- **只补缺日**：规范当日文件 ``ms_primary_D.json`` 是有效结论 → 拒绝（C1）；历史回补
  产物已存在时**先归档再写**（C1-a 第 3 条），收据记 ``archived_path``，不静默覆盖；
- **不冒充当日**：目标日必须是严格交易日且严格早于北京今日；行情只读
  ``universe-backfill`` 索引里 ``purpose=backfill`` 的 SEALED_BACKFILL 封存包；
  生产 ``market-input-pack-switch`` / 日线水位 / 当日 active 指针一概不读不写；
- **零生产库写入**：生产 ``intel.sqlite`` 只读备份进独占沙箱（复用泳道中立的
  ``intel.common.historical_sandbox``）；``run_ms_scan`` 的 ms_env / ms_scores /
  ``pool_admission_log`` / 退出扫描全部落沙箱 ⇒ 回补行**机械地**不进 C11/C14 统计；
- **按业务日顺序可重放**：多日升序在同一沙箱逐日跑；首日前一交易日 ``ms_env`` 在
  生产库缺失即拒绝，除非显式 ``--allow-predecessor-gap`` 并在产物与收据标注。

失败一律 fail-closed 并给可诊断**错误码**（``MS_HIST_*``），不写空包空池。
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
from my_trader_pkg.intel.ms.pools import ms_pool_file_path, payload_hash

logger = logging.getLogger("intel.ms.historical_backfill")

#: 产物身份（绝不与生产 ``purpose`` 混用）
MS_HISTORICAL_SUFFIX = ".historical.json"
MS_HISTORICAL_PURPOSE = "ms_historical_backfill"
#: CLI 唯一接受的 purpose
BACKFILL_PURPOSE = "backfill"

#: 错误码（fail-closed 可诊断；收据/返回值均带 ``error_code``）
ERROR_PURPOSE = "MS_HIST_PURPOSE_REJECTED"
ERROR_DATE = "MS_HIST_DATE_INVALID"
ERROR_NOT_TRADING_DAY = "MS_HIST_NOT_TRADING_DAY"
ERROR_NOT_HISTORICAL = "MS_HIST_DATE_NOT_HISTORICAL"
ERROR_CANONICAL_PRESENT = "MS_HIST_CANONICAL_PRESENT"
ERROR_DUPLICATE_DAY = "MS_HIST_DUPLICATE_DAY"
ERROR_UNIVERSE_MISSING = "MS_HIST_UNIVERSE_MISSING"
ERROR_PREDECESSOR_GAP = "MS_HIST_PREDECESSOR_GAP"
ERROR_PACK_MISSING = "MS_HIST_PACK_MISSING"
ERROR_PACK_DATASET_MISSING = "MS_HIST_PACK_DATASET_MISSING"
ERROR_PACK_INVALID = "MS_HIST_PACK_INVALID"
ERROR_SANDBOX = "MS_HIST_SANDBOX_FAILED"
ERROR_OPERATOR = "MS_HIST_OPERATOR_MISSING"
ERROR_NO_CONCLUSION = "MS_HIST_NO_CONCLUSION"
ERROR_PAYLOAD_MISMATCH = "MS_HIST_PAYLOAD_MISMATCH"
ERROR_ENV_MISMATCH = "MS_HIST_ENV_MISMATCH"
ERROR_EMPTY_POOL = "MS_HIST_EMPTY_POOL"


class MsHistoricalBackfillError(RuntimeError):
    """回补前置/输入/产物不满足合同（显式失败，不写生产侧任何文件）。"""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code


#: 上证指数候选（与 ``ms.market_loader`` 探测顺序一致；仅供历史复原）
_INDEX_CANDIDATES = ("1.000001", "000001.SH")
#: 历史日包必须自带的 ms 价量财务数据集（缺任一即 fail-closed，不回退 live）
MS_PACK_REQUIRED_DATASETS = (
    "stock_daily",
    "index_daily",
    "financial",
    "sector_members",
)
#: 回补产物的已知 PIT 近似（如实标注，不宣称还原当时生产池）
_PIT_NOTES = (
    "沙箱为生产库在线备份副本：universe/ms_env/zt_pool 按业务日键读取（ms_env 取 ≤D-1），"
    "题材成员按 as-of 读取；证券名称/流通股本等终端当期字段为近似",
    "退出扫描只作用于沙箱副本，不改生产持仓/活跃条目",
)

LoaderFactory = Callable[[Any], Callable[..., Any]]


def _parse_day(text: str) -> _dt.date:
    return _dt.datetime.strptime(text, "%Y%m%d").replace(tzinfo=CN_TZ).date()


def ms_historical_pool_file_path(cfg: Any, day: _dt.date) -> Path:
    """历史回补产物路径：与规范 ms.scan 日文件同目录、``.historical.json`` 后缀。"""
    canonical = ms_pool_file_path(cfg, "ms.scan", day)
    return canonical.with_name(canonical.name.replace(".json", MS_HISTORICAL_SUFFIX))


def _default_loader_factory(source: Any) -> Callable[..., Any]:
    """历史 pack 视图 → ms 涨停序列装载器（口径全走 ``ms.market_loader``）。"""
    from my_trader_pkg.intel.ms.market_loader import _default_board_loader

    def loader(cfg: Any, codes: list[str], biz_date: _dt.date) -> Any:
        return _default_board_loader(cfg, codes, biz_date, xtdata=source)

    return loader


def _load_market_pack(identity: dict[str, Any], day: _dt.date, *, live_available: bool) -> Any:
    """历史日包 → ``MarketInputPack``；窄口径包无完整价量财务时按策略返回 ``None``。

    ``pack_kind=historical_day`` 的包必须自带 ms 的价量财务原件（stock_daily /
    index_daily / financial / sector_members）；缺任一即 ``MS_HIST_PACK_DATASET_MISSING``，
    不静默退回 live。窄口径 ``universe-backfill`` 包（3 份原件）只在调用方**显式提供
    live** 时保留既有 board_loader+live 覆盖路径；无 live 即同样 fail-closed。
    """

    from my_trader_pkg.intel.market_data import MarketInputPack

    if identity.get("pack_kind") != "historical_day":
        if live_available:
            return None
        raise MsHistoricalBackfillError(
            ERROR_PACK_DATASET_MISSING,
            f"{day.isoformat()} 回补包 pack_kind={identity.get('pack_kind')!r}，"
            f"缺 ms 价量财务数据集 {MS_PACK_REQUIRED_DATASETS}；"
            "请用 historical_day 包重封存，或显式提供 live 覆盖",
        )
    missing = [name for name in MS_PACK_REQUIRED_DATASETS if name not in identity["datasets"]]
    if missing:
        raise MsHistoricalBackfillError(
            ERROR_PACK_DATASET_MISSING,
            f"{day.isoformat()} 历史日包缺 ms 必需数据集: {', '.join(missing)}"
            "（价量财务输入必须来自封存包，缺一即拒）",
        )
    try:
        pack = MarketInputPack.read(identity["pack_path"])
        # 显式历史日必须传 historical_date：回补合同按它核 purpose/日期/禁止执行。
        pack.validate_for_batch("ms_scan", expected_business_day=day, historical_date=day)
    except (OSError, TypeError, ValueError) as exc:
        raise MsHistoricalBackfillError(
            ERROR_PACK_INVALID, f"{day.isoformat()} 历史日包不可消费: {exc}"
        ) from exc
    return pack


def _copy_thermo(production_cfg: Any, sandbox_cfg: Any, day: _dt.date) -> bool:
    name = f"thermo_{day:%Y%m%d}.json"
    origin = Path(production_cfg.thermo_dir) / name
    if not origin.is_file():
        return False
    Path(sandbox_cfg.thermo_dir).mkdir(parents=True, exist_ok=True)
    shutil.copy2(origin, Path(sandbox_cfg.thermo_dir) / name)
    return True


def _copy_prev_envs(production_cfg: Any, sandbox_cfg: Any, day: _dt.date) -> int:
    """把 D 之前的既有 ms_env 拷进沙箱，令 ``prev_promotion_rate`` 有真实前序。

    只拷 ``ms_env_YYYYMMDD.json`` 且日期严格早于目标日；缺失不伪造（诚实降级）。
    """
    src_dir = Path(production_cfg.ms_dir)
    dst_dir = Path(sandbox_cfg.ms_dir)
    if not src_dir.is_dir():
        return 0
    dst_dir.mkdir(parents=True, exist_ok=True)
    copied = 0
    skipped: list[str] = []
    for path in sorted(src_dir.glob("ms_env_*.json")):
        stem = path.stem[len("ms_env_") :]
        try:
            env_day = _parse_day(stem)
        except ValueError:
            skipped.append(path.name)
            continue
        if env_day < day:
            shutil.copy2(path, dst_dir / path.name)
            copied += 1
    if skipped:
        logger.warning("ms_env 文件名日期非法，未拷入沙箱: %s", ",".join(skipped[:5]))
    return copied


def _historical_product(
    payload: dict[str, Any],
    *,
    identity: dict[str, Any],
    day: _dt.date,
    run_id: str,
    backfill: dict[str, Any],
) -> dict[str, Any]:
    """沙箱 ms.scan 产物 → 显式历史回补产物（entries 原样，只加历史身份）。"""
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
        "purpose": MS_HISTORICAL_PURPOSE,
        "snapshot_phase": "historical_backfill",
        "formal_sample": False,
    }
    return product


def _ms_env_path(cfg: Any, day: _dt.date) -> Path:
    return Path(cfg.ms_dir) / f"ms_env_{day:%Y%m%d}.json"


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
        raise MsHistoricalBackfillError(ERROR_DATE, "缺少目标业务日（--date YYYYMMDD，可重复）")
    if len(set(days)) != len(days):
        raise MsHistoricalBackfillError(ERROR_DUPLICATE_DAY, "目标业务日重复")
    ordered = sorted(days)
    states: dict[str, str] = {}
    for day in ordered:
        if not is_trading_day_strict(_dt.datetime.combine(day, _dt.time(10))):
            raise MsHistoricalBackfillError(
                ERROR_NOT_TRADING_DAY, f"{day.isoformat()} 不是交易日，无盘后状态可回补"
            )
        if day >= today:
            raise MsHistoricalBackfillError(
                ERROR_NOT_HISTORICAL,
                f"{day.isoformat()} 不早于北京今日 {today.isoformat()}：当日产物只走生产批，"
                "回补不得冒充当日",
            )
        canonical = ms_pool_file_path(production_cfg, "ms.scan", day)
        if canonical.exists():
            raise MsHistoricalBackfillError(
                ERROR_CANONICAL_PRESENT,
                f"规范当日文件已存在，C1 不可变，拒绝回补: {canonical}",
            )
        states[day.isoformat()] = "absent"
    db_path = Path(production_cfg.db_path)
    if not db_path.is_file():
        raise MsHistoricalBackfillError(ERROR_PACK_INVALID, f"生产 intel 库不存在: {db_path}")
    gaps: list[str] = []
    universe_missing: list[str] = []
    selected = {day.isoformat() for day in ordered}
    with IntelStore.open_read_only(db_path) as store:
        for day in ordered:
            prev = previous_trading_day(day)
            if (
                prev.isoformat() not in selected
                and not _ms_env_path(production_cfg, prev).is_file()
            ):
                gaps.append(f"{day.isoformat()}←{prev.isoformat()}")
            if not store.universe_rows(day):
                universe_missing.append(day.isoformat())
    downstream = {
        day.isoformat(): _ms_env_path(production_cfg, next_trading_day(day)).is_file()
        for day in ordered
    }
    if universe_missing:
        raise MsHistoricalBackfillError(
            ERROR_UNIVERSE_MISSING,
            "目标日缺可投域快照，按 §6 复核顺序先补行情包 → 补可投域 → 再补池: "
            + ",".join(universe_missing),
        )
    if gaps and not allow_predecessor_gap:
        raise MsHistoricalBackfillError(
            ERROR_PREDECESSOR_GAP,
            "前一交易日 ms_env 在生产库缺失且不在本次目标内（乱序/跳日会让前序因子读错日）；"
            "请把缺口日一并按序回补，或显式 --allow-predecessor-gap 并接受产物标注: "
            + ",".join(gaps),
        )
    return {
        "days": ordered,
        "canonical_state": states,
        "predecessor_gaps": gaps,
        "next_day_production_env_present": downstream,
    }


def run_ms_historical_backfill(
    *,
    production_cfg: Any,
    home: Path,
    days: list[_dt.date],
    sandbox_root: Path,
    operator: str,
    reason: str,
    purpose: str = BACKFILL_PURPOSE,
    live_xtdata: Any = None,
    allow_predecessor_gap: bool = False,
    dry_run: bool = False,
    loader_factory: LoaderFactory | None = None,
    pack_path: Path | None = None,
    progress: Callable[[str], None] | None = None,
) -> dict[str, Any]:
    """执行一次显式历史回补；返回收据 dict。前置不过抛 ``MsHistoricalBackfillError``。"""
    from my_trader_pkg.intel.ms.pools import run_ms_scan
    from my_trader_pkg.intel.store import IntelStore

    if purpose != BACKFILL_PURPOSE:
        raise MsHistoricalBackfillError(
            ERROR_PURPOSE,
            f"--purpose 只接受 {BACKFILL_PURPOSE!r}（历史重建绝不写 production 语义）: {purpose!r}",
        )
    log = progress or (lambda message: None)
    operator = str(operator or "").strip()
    reason = str(reason or "").strip()
    if not operator or not reason:
        raise MsHistoricalBackfillError(ERROR_OPERATOR, "显式回补必须留痕 --operator 与 --reason")
    started = now_cn()
    plan = _preflight(
        production_cfg,
        days,
        today=started.date(),
        allow_predecessor_gap=allow_predecessor_gap,
    )
    ordered: list[_dt.date] = plan["days"]
    if pack_path is not None and len(ordered) != 1:
        raise MsHistoricalBackfillError(
            ERROR_PACK_INVALID, "显式 --market-input 只支持单日回补（多日请各自给出当日封存包）"
        )
    run_id = f"ms-hist-{ordered[0]:%Y%m%d}-{started:%Y%m%d-%H%M%S}-{uuid.uuid4().hex[:12]}"
    try:
        identities = {day: load_sealed_backfill(home, day, pack_path=pack_path) for day in ordered}
    except HistoricalBackfillError as exc:
        raise MsHistoricalBackfillError(ERROR_PACK_MISSING, str(exc)) from exc
    # 价量财务输入优先来自封存包（historical_day）；窄口径包仅在显式 live 覆盖下沿用
    # 旧 board_loader+live 路径，否则缺失数据集 fail-closed。
    market_packs = {
        day: _load_market_pack(identities[day], day, live_available=live_xtdata is not None)
        for day in ordered
    }
    base = {
        "run_id": run_id,
        "run_kind": "backfill",
        "purpose": MS_HISTORICAL_PURPOSE,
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
        "data_source": {
            day.isoformat(): (
                "sealed_pack" if market_packs[day] is not None else "legacy_pack_live"
            )
            for day in ordered
        },
        "pack_required_datasets": list(MS_PACK_REQUIRED_DATASETS),
    }
    if dry_run:
        return {"ok": True, "dry_run": True, **base}

    factory = loader_factory or _default_loader_factory
    try:
        cfg = build_sandbox_config(production_cfg, sandbox_run_dir(sandbox_root, run_id))
    except SandboxIsolationError as exc:
        raise MsHistoricalBackfillError(ERROR_SANDBOX, str(exc)) from exc
    Path(cfg.ms_dir).mkdir(parents=True, exist_ok=True)
    Path(production_cfg.ms_dir).mkdir(parents=True, exist_ok=True)
    run_dir = Path(production_cfg.data_dir).parent / "intel_replay" / "ms_historical" / run_id
    run_dir.mkdir(parents=True, exist_ok=False)
    results: list[dict[str, Any]] = []
    halted = False
    store = IntelStore(cfg.db_path)
    try:
        for day in ordered:
            if halted:
                results.append({"business_day": day.isoformat(), "status": "NOT_RUN"})
                continue
            identity = identities[day]
            market_pack = market_packs[day]
            data_source = base["data_source"][day.isoformat()]
            log(f"{day.isoformat()} 历史 pack: {identity['pack_path']} data_source={data_source}")
            thermo_copied = _copy_thermo(production_cfg, cfg, day)
            prev_envs = _copy_prev_envs(production_cfg, cfg, day)
            if market_pack is not None:
                # 价量财务/板块/涨停池全部来自封存包（PoolFileInputs），不再触达 live。
                # A1-02: 历史重建链路显式豁免快照血缘闸（回补快照 run_kind=backfill
                # 本就是本链路要消费的截面），日常批不传该参数、由 run_ms_scan 拒绝。
                scan = run_ms_scan(
                    cfg,
                    today=day,
                    store=store,
                    market_input_pack=market_pack,
                    allow_backfill_snapshot=True,
                )
            else:
                source = HistoricalPackSource(
                    identity, live_xtdata=live_xtdata, index_candidates=list(_INDEX_CANDIDATES)
                )
                scan = run_ms_scan(
                    cfg,
                    today=day,
                    store=store,
                    board_loader=factory(source),
                    allow_backfill_snapshot=True,
                )
            sandbox_pool = ms_pool_file_path(cfg, "ms.scan", day)
            row: dict[str, Any] = {
                "business_day": day.isoformat(),
                "scan_ok": bool(scan.get("ok")),
                "scan_degraded": bool(scan.get("degraded")),
                "scan_message": scan.get("message"),
                "data_source": data_source,
                "thermometer_copied": thermo_copied,
                "prev_env_files": prev_envs,
            }
            payload: Any = None
            if sandbox_pool.is_file():
                payload = json.loads(sandbox_pool.read_text(encoding="utf-8"))
            entries = payload.get("entries") if isinstance(payload, dict) else None
            if not isinstance(entries, list) or not entries:
                # 无结论（数据源不可用/输入不足/空池）：不发布、停止后续日。
                # 硬约束「不写空包空池」：0 条 entries 一律不当有效结论落历史产物。
                row["status"] = "NO_CONCLUSION"
                row["error_code"] = (
                    ERROR_EMPTY_POOL if isinstance(entries, list) else ERROR_NO_CONCLUSION
                )
                if "行情文件输入失败" in str(scan.get("message") or ""):
                    row["error_code"] = ERROR_PACK_INVALID
                results.append(row)
                halted = True
                continue
            if payload.get("payload_hash") != payload_hash(entries):
                raise MsHistoricalBackfillError(
                    ERROR_PAYLOAD_MISMATCH, "沙箱产物 payload_hash 与 entries 不一致"
                )
            sandbox_env = _ms_env_path(cfg, day)
            if not sandbox_env.is_file():
                raise MsHistoricalBackfillError(
                    ERROR_ENV_MISMATCH,
                    f"沙箱缺 ms_env 产物（产物与 env 必须同批落盘）: {sandbox_env}",
                )
            computed_at = now_cn().isoformat()
            backfill = {
                "operator": operator,
                "reason": reason,
                "computed_at": computed_at,
                "requested_days": base["days"],
                "data_source": data_source,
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
            atomic_write_json(run_dir / f"ms_primary_{day:%Y%m%d}.sandbox.json", payload)
            target = ms_historical_pool_file_path(production_cfg, day)
            target.parent.mkdir(parents=True, exist_ok=True)
            archived: str | None = None
            if target.exists():
                # C1-a 第 3 条：覆盖前必须归档旧产物，禁止静默覆盖。
                archive_dir = run_dir / "archived"
                archive_dir.mkdir(parents=True, exist_ok=True)
                archived_path = archive_dir / target.name
                shutil.move(str(target), str(archived_path))
                archived = str(archived_path)
            atomic_write_json(target, product, overwrite=False)
            row.update(
                status="SEALED_HISTORICAL",
                product_path=str(target),
                product_payload_hash=product.get("payload_hash"),
                entries_n=len(entries),
                admitted_n=sum(
                    1 for entry in entries if (entry.get("final") or {}).get("admitted") is True
                ),
                degraded=bool(product.get("degraded")),
                archived_path=archived,
            )
            results.append(row)
    finally:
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
        description="中短线池 ms.scan 显式历史回补（C1-a；不写规范当日文件、不改生产库）"
    )
    parser.add_argument("--state-root", required=True, type=Path)
    parser.add_argument("--data-dir", required=True, type=Path, help="生产 data/intel")
    parser.add_argument(
        "--date",
        "--biz-date",
        dest="date",
        required=True,
        action="append",
        help="目标业务日 YYYYMMDD，可重复",
    )
    parser.add_argument(
        "--purpose",
        default=BACKFILL_PURPOSE,
        help=f"产物用途，只接受 {BACKFILL_PURPOSE}（历史重建绝不写 production）",
    )
    parser.add_argument("--operator", required=True, help="操作者署名（留痕）")
    parser.add_argument("--reason", required=True, help="回补原因（留痕）")
    parser.add_argument("--sandbox", type=Path, default=None)
    parser.add_argument(
        "--market-input",
        type=Path,
        default=None,
        help=(
            "显式 purpose=backfill 的 historical_day 封存包 pack.json；"
            "缺省按 historical-day-pack 索引取该日封存包（只支持单日）"
        ),
    )
    parser.add_argument("--allow-predecessor-gap", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)
    if str(args.purpose) != BACKFILL_PURPOSE:
        print(
            json.dumps(
                {
                    "ok": False,
                    "error_code": ERROR_PURPOSE,
                    "error": f"--purpose 只接受 {BACKFILL_PURPOSE!r}: {args.purpose!r}",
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

    production_cfg = IntelConfig(data_dir=args.data_dir.resolve())
    state_root = Path(args.state_root).resolve()
    sandbox = args.sandbox or (state_root / "data" / "intel_replay" / "ms_historical_sandbox")
    live_xtdata = None if args.dry_run or args.market_input is not None else _load_live_xtdata()
    try:
        result = run_ms_historical_backfill(
            production_cfg=production_cfg,
            home=state_root / "data" / "lakehouse",
            days=days,
            sandbox_root=sandbox,
            operator=args.operator,
            reason=args.reason,
            purpose=args.purpose,
            live_xtdata=live_xtdata,
            allow_predecessor_gap=args.allow_predecessor_gap,
            dry_run=args.dry_run,
            pack_path=args.market_input,
            progress=lambda message: print(message, flush=True),
        )
    except MsHistoricalBackfillError as exc:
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


def _load_live_xtdata() -> Any:
    from xtquant import xtdata

    return xtdata


__all__ = [
    "BACKFILL_PURPOSE",
    "MS_HISTORICAL_PURPOSE",
    "MsHistoricalBackfillError",
    "main",
    "ms_historical_pool_file_path",
    "run_ms_historical_backfill",
]


if __name__ == "__main__":
    sys.exit(main())
