"""bc 泳道**显式历史回补**入口（独立产物，不承接当日 ``bc_scan`` 语义）。

**为什么需要独立入口**：``bc_scan`` 是当日盘后批，业务日 = 运行日；某历史日缺
``st_env`` 档位（bc 环境层唯一权威，§6.4）时它按 ``pool_write_retract_guard``
判 ``market_unavailable`` 并**拒绝出池**——这是正确行为，不得为了补历史日而放宽
当日语义。本模块只做「把已封存的历史输入，按现产链路重算一次」，产物显式标注：

- 文件名 ``bc_primary_YYYYMMDD.historical.json``（**永不写**规范当日文件
  ``bc_primary_YYYYMMDD.json``）；
- 载荷 ``historical_backfill=true`` / ``historical_available_at`` /
  ``execution_blocked=true`` / ``promotion_eligible=false`` / ``run_kind=backfill``；
- 携带 ``source_pack``（封存 pack 身份 + sha256）与 ``run_id``，收据落
  ``data/intel_replay/bc_historical/<run_id>/``。

**零双实现**：本模块只做「取数适配 + 沙箱 + 落盘标注」，全部判定仍走权威实现：
- 行情形状 ``bc.market_loader._default_market_loader``（涨跌停/连板经
  ``board_series_common``，涨停价经 ``momentum_entry``）；
- 环境档位 ``st.pools.run_st_scan``（st 五档唯一权威）→ ``st_env`` 行；
- 池装配 ``bc.pools.run_bc_scan``（撤回守卫、评分、两轨、日文件原样复用）。

**PIT/时区纪律（2026-11-16 实机核验）**：历史 pack 的 ``stock_daily.date`` 已按
``time`` 毫秒在 ``CN_TZ`` 复原为真实业务日，取数一律用它，**不读 xtdata 的 1d
索引标签**（本机 OS 时区 America/Chicago 时，CN 交易日标签整体前移一天：
2026-11-13 的真实柱被标成 ``20261112``）。指数同样按 ``time`` 毫秒复原。

**沙箱**：生产库与 ``data/intel`` 只读；用 SQLite 在线备份 API 复制整库到沙箱
（不复制 -wal/-shm 半成品），``dataclasses.replace(cfg, data_dir=sandbox)`` 让
``st_scan``/``bc_scan`` 的写入全部落在沙箱；只把成品以 ``.historical.json``
落回生产 ``bc_pools``（显式历史身份，非当日结论）。

收据写入中断后，通过同一业务日及 --resume-run-id <run_id> 核验已封存原件并补收据。

CLI::

    python -m my_trader_pkg.intel.bc.historical_backfill \\
        --state-root D:\\mynautilustrader-state --data-dir D:\\mynautilustrader-state\\data\\intel \\
        --date 20261113 [--sandbox <dir>] [--dry-run]

**共享实现位置（2026-11-19）**：封存 pack 逐层核验与只读日线视图在
``intel.common.historical_pack``；沙箱路径隔离与独占 run 目录在
``intel.common.historical_sandbox``。两处实现与泳道无关，由 ``bc`` 与 ``st`` 共用
（禁止同语义双实现），本模块保留 re-export 以稳定既有导入面与错误类型身份。
"""

from __future__ import annotations

import argparse
import datetime as _dt
import hashlib
import json
import logging
import re
import shutil
import sys
import uuid
from pathlib import Path
from typing import Any

from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.common.evidence_contract import load_evidence_json
from my_trader_pkg.common.tz_utils import CN_TZ, now_cn
from my_trader_pkg.intel.bc import pools as bc_pools
from my_trader_pkg.intel.bc.fetch import INDEX_CANDIDATES
from my_trader_pkg.intel.bc.market_input import HistoricalLimitPool
from my_trader_pkg.intel.common.historical_pack import (
    HistoricalBackfillError,
    HistoricalPackSource,
    load_sealed_backfill,
    sha256_file,
)
from my_trader_pkg.intel.common.historical_sandbox import (
    SandboxIsolationError,
    build_sandbox_config,
    sandbox_run_dir,
)
from my_trader_pkg.intel.market_data import canonical_json_bytes
from my_trader_pkg.intel.market_data.errors import MarketInputError

logger = logging.getLogger("intel.bc.historical_backfill")

BC_HISTORICAL_SUFFIX = ".historical.json"
BC_HISTORICAL_NOTE = "bc_historical_backfill"
_RECEIPT_INTENT = "receipt-intent.json"
_FINANCIAL_DEGRADE_LABELS = {
    "all_failed": "全部分片读取失败",
    "partial_failure": "部分读取失败",
    "timeout": "读取超时",
    "error": "读取异常",
    "invalid_response": "返回内容异常",
}


def _aware(value: Any, *, label: str) -> _dt.datetime:
    if not isinstance(value, str) or not value.strip():
        raise HistoricalBackfillError(f"历史 pack 缺少 {label}")
    parsed = _dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise HistoricalBackfillError(f"历史 pack {label} 必须带时区")
    return parsed


# 向后兼容的模块内别名（测试与既有调用方沿用私有名）；实现见 common 层。
_sha256_file = sha256_file
_sandbox_run_dir = sandbox_run_dir


def _sandbox_config(production: Any, sandbox_root: Path) -> Any:
    """复制生产库到独占新沙箱并返回指向沙箱的 cfg（生产 data_dir 只读）。"""
    try:
        return build_sandbox_config(production, sandbox_root)
    except SandboxIsolationError as exc:
        raise HistoricalBackfillError(str(exc)) from exc


def _thermo_for(production: Any, sandbox: Any, day: _dt.date) -> bool:
    name = f"thermo_{day:%Y%m%d}.json"
    origin = Path(production.thermo_dir) / name
    if not origin.is_file():
        return False
    shutil.copy2(origin, Path(sandbox.thermo_dir) / name)
    return True


def _rebuild_st_env(
    cfg: Any, store: Any, source: HistoricalPackSource, day: _dt.date
) -> dict[str, Any]:
    """用 11-13 universe + 历史日线重算当日 ``st_env``（st 五档唯一权威）。"""
    from my_trader_pkg.intel.st.market_loader import load_market
    from my_trader_pkg.intel.st.pools import run_st_scan

    def loader(_cfg: Any, codes: list[str], biz_date: _dt.date) -> dict[str, Any]:
        return load_market(_cfg, codes, biz_date, xtdata=source)

    return run_st_scan(cfg, today=day, store=store, market_loader=loader)


def _bounded_jgjj(
    source: HistoricalPackSource,
    syms: list[str],
    biz_date: _dt.date,
    *,
    timeout_s: float,
    status: dict[str, Any],
) -> dict[str, float]:
    """每股公积金加分腿：SDK 并发拥堵时**限时降级为空**（加分项缺读数，不伪造）。

    财务腿只影响送转预期加分（不是准入判据），因此超时按缺读数处理并在证据里
    记 ``timeout``；不把「取不到」写成 0 分或估算值。
    """
    import threading

    from my_trader_pkg.intel.bc.market_loader import _fetch_jgjj

    box: dict[str, Any] = {}
    status.clear()

    def work() -> None:
        read_evidence: dict[str, Any] = {}
        try:
            rows = _fetch_jgjj(source.live, syms, biz_date, read_evidence=read_evidence)
        except Exception as exc:  # 留痕非静默
            box["error"] = repr(exc)
        else:
            box.update(rows=rows, read_evidence=read_evidence)

    started = now_cn()
    worker = threading.Thread(target=work, name="bc-hist-jgjj", daemon=True)
    worker.start()
    worker.join(timeout_s)
    elapsed = round((now_cn() - started).total_seconds(), 2)
    if worker.is_alive():
        status.update(state="timeout", elapsed_s=elapsed, symbols_n=len(syms))
        return {}
    if "rows" not in box:
        status.update(
            state="error",
            elapsed_s=elapsed,
            symbols_n=len(syms),
            error=box.get("error", "财务取数线程未交付结果"),
        )
        return {}
    status.update(box["read_evidence"], elapsed_s=elapsed)
    return box["rows"]


def _run_bc(
    cfg: Any,
    store: Any,
    source: HistoricalPackSource,
    day: _dt.date,
    *,
    financial_status: dict[str, Any],
    limit_pool: HistoricalLimitPool,
) -> dict[str, Any]:
    """在沙箱跑权威 ``run_bc_scan``（撤回守卫/评分/两轨原样）。"""
    from my_trader_pkg.intel.bc.market_loader import _default_market_loader

    financial_status.setdefault("state", "not_requested")

    def loader(_cfg: Any, codes: list[str], biz_date: _dt.date) -> dict[str, Any]:
        def jgjj(syms: list[str]) -> dict[str, float]:
            return _bounded_jgjj(source, syms, biz_date, timeout_s=240.0, status=financial_status)

        return _default_market_loader(cfg, codes, biz_date, xtdata=source, jgjj_loader=jgjj)

    try:
        return bc_pools.run_bc_scan(
            cfg, today=day, store=store, market_loader=loader, historical_limit_pool=limit_pool
        )
    except MarketInputError as exc:
        raise HistoricalBackfillError(str(exc)) from exc


def _financial_degrade_reason(day: _dt.date, label: str, financial: dict[str, Any]) -> str:
    successful = financial.get("successful_calls")
    failed = financial.get("failed_calls")
    symbols = financial.get("symbols_n")
    covered = financial.get("covered_n")
    invalid = financial.get("invalid_symbols_n")
    batches = "可用分片数未确认"
    if isinstance(successful, int) and isinstance(failed, int):
        batches = f"成功响应分片 {successful}/{successful + failed}"
    coverage = "有效股票覆盖未确认"
    if isinstance(symbols, int):
        coverage = (
            f"有效股票覆盖 {covered}/{symbols} 只"
            if isinstance(covered, int)
            else f"请求 {symbols} 只股票，有效覆盖未确认"
        )
    detail = f"，异常读数 {invalid} 只" if isinstance(invalid, int) and invalid > 0 else ""
    return f"{day.isoformat()} 送转加分财务数据{label}（{batches}，{coverage}{detail}）"


def _historical_product(
    payload: dict[str, Any],
    *,
    identity: dict[str, Any],
    day: _dt.date,
    run_id: str,
    evidence: dict[str, Any],
) -> dict[str, Any]:
    """保留沙箱成员与分数，添加显式历史身份和财务取证质量。"""
    product = dict(payload)
    financial = evidence.get("financial_jgjj") or {}
    financial_state = financial.get("state")
    label = (
        _FINANCIAL_DEGRADE_LABELS.get(financial_state) if isinstance(financial_state, str) else None
    )
    if label is not None:
        degrade_reasons = list(payload.get("degrade_reasons") or [])
        reason = _financial_degrade_reason(day, label, financial)
        if reason not in degrade_reasons:
            degrade_reasons.append(reason)
        product.update(degraded=True, degrade_reasons=degrade_reasons)
        evidence = {
            **evidence,
            "degraded": True,
            "degrade_reasons": degrade_reasons,
            "financial_jgjj": {**financial, "degrade_code": f"financial_jgjj_{financial_state}"},
        }
    product["date"] = day.isoformat()
    product["historical_backfill"] = True
    product["historical_available_at"] = identity["historical_available_at"]
    product["execution_blocked"] = True
    product["promotion_eligible"] = False
    product["run_kind"] = "backfill"
    product["run_id"] = run_id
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
        "historical_available_at": identity["historical_available_at"],
    }
    raw_meta = payload.get("meta")
    product["meta"] = {
        **(raw_meta if isinstance(raw_meta, dict) else {}),
        "purpose": "bc_historical_backfill",
        "note": BC_HISTORICAL_NOTE,
    }
    product["evidence"] = evidence
    return product


def _evidence_dir(production_cfg: Any, run_id: str) -> Path:
    return (
        Path(production_cfg.data_dir).parent.absolute() / "intel_replay" / "bc_historical" / run_id
    )


def _read_seal_object(path: Path) -> dict[str, Any]:
    try:
        return load_evidence_json(path.read_bytes())
    except (OSError, ValueError) as exc:
        raise HistoricalBackfillError(f"历史封存证据无法读取: {path}: {exc}") from exc


def _require_matching_receipt(path: Path, expected: bytes) -> None:
    try:
        actual = canonical_json_bytes(_read_seal_object(path))
    except ValueError as exc:
        raise HistoricalBackfillError(f"历史收据无法规范化: {path}: {exc}") from exc
    if actual != expected:
        raise HistoricalBackfillError(f"已有历史收据与本批证据不一致: {path}")


def _finish_historical_receipts(
    target: Path, run_dir: Path, day: _dt.date, run_id: str, intent: dict[str, Any]
) -> dict[str, Any]:
    day_key = day.isoformat()
    if (intent.get("run_id"), intent.get("business_day"), intent.get("product_path")) != (
        run_id,
        day_key,
        str(target),
    ):
        raise HistoricalBackfillError(f"历史封存意图身份不一致: {run_dir}")
    try:
        raw = target.read_bytes()
        product = load_evidence_json(raw)
    except (OSError, ValueError) as exc:
        raise HistoricalBackfillError(f"历史封存原件无法读取: {target}: {exc}") from exc
    if (product.get("run_id"), product.get("date")) != (run_id, day_key):
        raise HistoricalBackfillError(f"历史封存原件身份不一致: {target}")
    product_sha256 = hashlib.sha256(raw).hexdigest()
    if product_sha256 != intent.get("product_sha256"):
        raise HistoricalBackfillError(f"历史封存原件字节摘要不一致: {target}")

    evidence = product["evidence"]
    receipt = {
        "ok": True,
        "status": "SEALED_HISTORICAL",
        "run_id": run_id,
        "business_day": day_key,
        "historical_backfill": True,
        "historical_available_at": product["historical_available_at"],
        "execution_blocked": True,
        "promotion_eligible": False,
        "run_kind": "backfill",
        "degraded": evidence["degraded"],
        "degrade_reasons": evidence["degrade_reasons"],
        "entries_n": evidence["entries_n"],
        "admitted_n": evidence["admitted_n"],
        "product_path": str(target),
        "product_sha256": product_sha256,
        "product_payload_hash": product.get("payload_hash"),
        "sandbox_run_dir": evidence["sandbox_run_dir"],
        "receipt_dir": str(run_dir),
        "source_pack": product["source_pack"],
        "st_env_rebuild": evidence["st_env_rebuild"],
        "policy": evidence["policy"],
        "evidence": evidence,
    }
    expected = canonical_json_bytes(receipt)
    missing = []
    for path in (run_dir / "receipt.json", target.with_name(f"{run_id}.receipt.json")):
        if not path.exists():
            missing.append(path)
        else:
            _require_matching_receipt(path, expected)
    for path in missing:
        try:
            atomic_write_json(path, receipt, durable=True, overwrite=False)
        except FileExistsError:
            _require_matching_receipt(path, expected)
    return receipt


def run_historical_backfill(
    *,
    production_cfg: Any,
    home: Path,
    day: _dt.date,
    sandbox_root: Path,
    live_xtdata: Any = None,
    pack_path: Path | None = None,
    dry_run: bool = False,
    resume_run_id: str | None = None,
    progress: Any = None,
) -> dict[str, Any]:
    """执行一次显式历史回补；返回收据 dict（含产物路径与验证证据）。

    ``pack_path`` = 显式指定的 ``purpose=backfill`` 封存包（历史日全市场包）；
    缺省仍按 ``universe-backfill`` 索引取该日封存包。两条路径都走同一套逐层
    核验（``load_sealed_backfill``），不放宽 ``purpose``/业务日/历史合同。
    """
    bc_dir = Path(production_cfg.bc_dir).absolute()
    canonical = bc_dir / f"bc_primary_{day:%Y%m%d}.json"
    target = bc_dir / f"bc_primary_{day:%Y%m%d}{BC_HISTORICAL_SUFFIX}"
    if resume_run_id is not None:
        if dry_run or pack_path is not None:
            raise HistoricalBackfillError("续补收据与试运行、指定封存包互斥")
        pattern = rf"bc-hist-{day:%Y%m%d}-[0-9]{{8}}-[0-9]{{6}}-[0-9a-f]{{12}}"
        if re.fullmatch(pattern, resume_run_id) is None:
            raise HistoricalBackfillError("续补收据的 run_id 格式或业务日不符")
        run_dir = _evidence_dir(production_cfg, resume_run_id)
        intent = _read_seal_object(run_dir / _RECEIPT_INTENT)
        return _finish_historical_receipts(target, run_dir, day, resume_run_id, intent)

    log = progress or (lambda message: None)
    from my_trader_pkg.intel.store import IntelStore
    from my_trader_pkg.market.trading_session import is_trading_day_strict

    started = now_cn()
    run_id = f"bc-hist-{day:%Y%m%d}-{started:%Y%m%d-%H%M%S}-{uuid.uuid4().hex[:12]}"
    if not is_trading_day_strict(_dt.datetime.combine(day, _dt.time(10))):
        raise HistoricalBackfillError(f"{day.isoformat()} 不是交易日，历史回补无盘后状态")
    if day >= started.date():
        raise HistoricalBackfillError("历史回补只接受已收盘的历史交易日")
    if canonical.exists():
        # 规范当日文件存在 = 当日语义已定稿；历史回补不得与之同名/覆盖。
        raise HistoricalBackfillError(f"规范当日文件已存在，拒绝覆盖: {canonical}")
    identity = load_sealed_backfill(home, day, pack_path=pack_path)
    log(f"历史 pack: {identity['pack_path']} sha256={identity['pack_sha256'][:12]}")
    try:
        limit_pool = HistoricalLimitPool.read(identity, day, checked_at=started)
    except MarketInputError as exc:
        raise HistoricalBackfillError(str(exc)) from exc
    source = HistoricalPackSource(
        identity,
        live_xtdata=live_xtdata,
        index_candidates=list(INDEX_CANDIDATES),
    )
    if dry_run:
        return {
            "ok": True,
            "dry_run": True,
            "run_id": run_id,
            "business_day": day.isoformat(),
            "source_pack": str(identity["pack_path"]),
            "source_pack_sha256": identity["pack_sha256"],
            "coverage": source.coverage_evidence(),
            "limit_pool_provenance": limit_pool.provenance,
            "canonical_path": str(canonical),
            "target_path": str(target),
        }
    sandbox_run = _sandbox_run_dir(sandbox_root, run_id)
    cfg = _sandbox_config(production_cfg, sandbox_run)
    thermo_copied = _thermo_for(production_cfg, cfg, day)
    store = IntelStore(cfg.db_path)
    evidence: dict[str, Any] = {
        "run_id": run_id,
        "business_day": day.isoformat(),
        "generated_at": started.isoformat(),
        "sandbox": str(cfg.data_dir),
        "sandbox_root": str(Path(sandbox_root).resolve()),
        "sandbox_run_dir": str(sandbox_run),
        "sandbox_db": str(cfg.db_path),
        "sandbox_db_sha256": sha256_file(Path(cfg.db_path)),
        "production_db_readonly": str(production_cfg.db_path),
        "production_db_sha256": sha256_file(Path(production_cfg.db_path)),
        "source_pack": str(identity["pack_path"]),
        "source_pack_sha256": identity["pack_sha256"],
        "source_pack_file_sha256": identity["pack_file_sha256"],
        "stock_daily_sha256": identity["stock_daily_sha256"],
        "pack_historical_available_at": identity["historical_available_at"],
        "thermometer_copied": thermo_copied,
        "coverage": source.coverage_evidence(),
        "financial_jgjj": {},
        "policy": {
            "stock_daily": "sealed_backfill_pack.date(time_ms->CN_TZ)优先+段外xtdata长窗(time_ms)",
            "index_daily": "xtdata_1d.time_ms->CN_TZ(不读索引标签)",
            "instrument_detail": "pack_snapshot_identity+live_FloatVolume/Name",
            "financial": "live_get_financial_data_announcement_pit",
            "limit_pool": "同日实采文档优先，已核验的封存日线补涨停名单",
        },
    }
    try:
        st_result = _rebuild_st_env(cfg, store, source, day)
        st_env = store.st_env_by_date(day.isoformat()) or {}
        raw_st_payload = st_env.get("payload")
        st_payload = raw_st_payload if isinstance(raw_st_payload, dict) else {}
        evidence["st_env_rebuild"] = {
            "ok": bool(st_result.get("ok")),
            "degraded": bool(st_result.get("degraded")),
            "message": st_result.get("message"),
            "stats": st_result.get("stats"),
            "row": {
                "stage": st_env.get("stage"),
                "env_coeff": st_env.get("env_coeff"),
                "limit_up_cnt": st_env.get("limit_up_cnt"),
                "break_rate": st_env.get("break_rate"),
                "promote_rate": st_env.get("promote_rate"),
                "degraded": bool(st_payload.get("degraded")),
                "notes": st_payload.get("notes"),
                "zt_source": st_payload.get("zt_source"),
                "zt_prev_source": st_payload.get("zt_prev_source"),
            },
        }
        if not st_env.get("stage"):
            raise HistoricalBackfillError(
                "11-13 st_env 重建失败（stage 空缺）：历史日线/涨停池输入不足，停止且不产池"
            )
        if st_payload.get("degraded"):
            raise HistoricalBackfillError(
                "11-13 st_env 重建被判降级，bc 环境层无权威输入；停止且不产池: "
                + "；".join(str(item) for item in (st_payload.get("notes") or []))
            )
        bc_result = _run_bc(
            cfg,
            store,
            source,
            day,
            financial_status=evidence["financial_jgjj"],
            limit_pool=limit_pool,
        )
        evidence["bc_scan"] = {
            "ok": bool(bc_result.get("ok")),
            "degraded": bool(bc_result.get("degraded")),
            "message": bc_result.get("message"),
            "stats": bc_result.get("stats"),
        }
        sandbox_pool = cfg.bc_dir / f"bc_primary_{day:%Y%m%d}.json"
        if not sandbox_pool.is_file():
            raise HistoricalBackfillError(
                "bc_scan 未落产物（撤回守卫拒绝出池）: "
                + str(bc_result.get("message") or "原因未留痕")
            )
        payload = json.loads(sandbox_pool.read_text(encoding="utf-8"))
        entries = payload.get("entries") if isinstance(payload.get("entries"), list) else []
        if payload.get("payload_hash") != bc_pools.payload_hash(entries):
            raise HistoricalBackfillError("沙箱产物 payload_hash 与 entries 不一致")
        evidence["entries_n"] = len(entries)
        evidence["admitted_n"] = sum(
            1 for entry in entries if entry.get("final", {}).get("admitted")
        )
        evidence["degraded"] = bool(payload.get("degraded"))
        evidence["degrade_reasons"] = list(payload.get("degrade_reasons") or [])
        evidence["env"] = {
            "stage": (payload.get("env") or {}).get("stage"),
            "env_coeff": (payload.get("env") or {}).get("env_coeff"),
        }
        product = _historical_product(
            payload, identity=identity, day=day, run_id=run_id, evidence=evidence
        )
        run_dir = _evidence_dir(production_cfg, run_id)
        try:
            run_dir.mkdir(parents=True, exist_ok=False)
        except FileExistsError as exc:
            raise HistoricalBackfillError(f"历史批次证据目录已存在: {run_dir}") from exc
        atomic_write_json(run_dir / f"bc_primary_{day:%Y%m%d}.sandbox.json", payload)
        atomic_write_json(
            run_dir / f"st_env_{day:%Y%m%d}.json",
            {"st_env": st_env, "st_scan": st_result.get("message")},
        )
        # 由与正式落位相同的写入器取得完整字节摘要，先持久化续补依据。
        expected = run_dir / "product-staged.json"
        atomic_write_json(expected, product, overwrite=False)
        intent = {
            "run_id": run_id,
            "business_day": day.isoformat(),
            "product_path": str(target),
            "product_sha256": sha256_file(expected),
        }
        atomic_write_json(run_dir / _RECEIPT_INTENT, intent, durable=True, overwrite=False)
        expected.unlink()
        try:
            atomic_write_json(target, product, durable=True, overwrite=False)
        except FileExistsError as exc:
            raise HistoricalBackfillError(f"历史产物已存在，拒绝覆盖: {target}") from exc
        log(f"历史产物已封存: run_id={run_id}，可按该批次续补收据")
        return _finish_historical_receipts(target, run_dir, day, run_id, intent)
    finally:
        store.close()


def verify_historical_product(cfg: Any, day: _dt.date) -> dict[str, Any]:
    """只读复核入口；实现见 ``historical_backfill_verify``（保持公开 API 稳定）。"""
    from my_trader_pkg.intel.bc.historical_backfill_verify import (
        verify_historical_product as _verify,
    )

    return _verify(cfg, day)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="bc 泳道显式历史回补（不写当日规范文件）")
    parser.add_argument("--state-root", required=True, type=Path)
    parser.add_argument("--data-dir", required=True, type=Path, help="生产 data/intel")
    parser.add_argument("--date", required=True, help="YYYYMMDD")
    parser.add_argument("--sandbox", type=Path, default=None)
    parser.add_argument(
        "--market-input",
        type=Path,
        default=None,
        help="显式 purpose=backfill 封存包（历史日全市场包）；缺省按索引取该日封存包",
    )
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--dry-run", action="store_true")
    mode.add_argument(
        "--verify",
        action="store_true",
        help="只读复核已落地产物（不运行回补、不写生产）",
    )
    mode.add_argument("--resume-run-id", help="核对本批已封存原件并补写收据")
    args = parser.parse_args(argv)
    try:
        day = _dt.datetime.strptime(args.date, "%Y%m%d").replace(tzinfo=CN_TZ).date()
    except ValueError:
        parser.error("--date 必须为 YYYYMMDD")
    from my_trader_pkg.intel.config import IntelConfig

    production_cfg = IntelConfig(data_dir=args.data_dir.resolve())
    if args.verify:
        check = verify_historical_product(production_cfg, day)
        print(json.dumps(check, ensure_ascii=False, allow_nan=False))
        return 0 if check["ok"] else 2
    live_xtdata = None
    if not args.dry_run and args.resume_run_id is None:
        from my_trader_pkg.intel.xtquant_entry import prepare_xtquant_entry

        prepare_xtquant_entry()  # 首次触达 xtquant 前修补连接配置（审计 20261120 H3）
        live_xtdata = _load_live_xtdata()
    sandbox = args.sandbox or (
        Path(args.state_root).resolve() / "data" / "intel_replay" / "bc_historical_sandbox"
    )
    try:
        result = run_historical_backfill(
            production_cfg=production_cfg,
            home=Path(args.state_root).resolve() / "data" / "lakehouse",
            day=day,
            sandbox_root=sandbox,
            live_xtdata=live_xtdata,
            pack_path=args.market_input,
            dry_run=args.dry_run,
            resume_run_id=args.resume_run_id,
            progress=lambda message: print(message, flush=True),
        )
    except (HistoricalBackfillError, OSError) as exc:
        print(json.dumps({"ok": False, "error": str(exc)}, ensure_ascii=False, allow_nan=False))
        return 2
    print(
        json.dumps(
            {
                key: result.get(key)
                for key in (
                    "ok",
                    "status",
                    "run_id",
                    "entries_n",
                    "admitted_n",
                    "degraded",
                    "degrade_reasons",
                    "product_path",
                    "product_sha256",
                    "sandbox_run_dir",
                )
            },
            ensure_ascii=False,
            allow_nan=False,
        )
    )
    return 0 if result.get("ok") else 2


def _load_live_xtdata() -> Any:
    from xtquant import xtdata

    return xtdata


__all__ = [
    "BC_HISTORICAL_NOTE",
    "BC_HISTORICAL_SUFFIX",
    "HistoricalBackfillError",
    "HistoricalPackSource",
    "load_sealed_backfill",
    "run_historical_backfill",
    "verify_historical_product",
]


if __name__ == "__main__":
    sys.exit(main())
