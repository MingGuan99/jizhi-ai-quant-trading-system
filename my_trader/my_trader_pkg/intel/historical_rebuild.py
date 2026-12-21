"""**通用历史业务日重建编排**（六泳道 + 三支撑面，一条命令）。

为什么要有：``run_batch --date`` 只放行少数批，st/bc 各有专用入口，ms 此前无入口，
lt/mt 只有「当日行情包」路径 —— 「任意历史业务日 → 全部池可重建」没有单一入口。
本模块把这些入口按**依赖顺序**编排成一条显式命令，并输出逐池终态表与收据。

设计边界（与既有权威不冲突）：

- **不解除** ``run_batch._HISTORICAL_DATE_REJECTED_BATCHES`` 的任何语义闸；只调用各批的
  **显式历史入口**，绝不拿 ``run_batch --date`` 跑生产语义批；
- **purpose 恒为 backfill**：``--purpose`` 只接受 ``backfill``，其他取值在读取输入前 rc=2
  拒绝（``HIST_PURPOSE_REJECTED``）；产物身份由各泳道入口自行标注；
- **隔离优先**：``--data-dir`` 指向隔离根时不碰生产；各泳道入口内部仍建独占沙箱；
- **fail-closed**：任一步失败即停（默认 ``--fail-fast``），后续池标 ``SKIPPED`` 并带
  ``dependency_failed``；``--continue-on-failure`` 仅供诊断取全表；
- **幂等**：同日重跑命中既有历史产物 → ``ALREADY_PRESENT``，不重写；生产规范产物
  从不被本编排覆盖（各入口 C1 前置拒绝）；
- **输入可得性**：文档流按 ``historical_support.DOCUMENT_SOURCES`` 逐源回放；L2 超窗
  记 ``beyond_lookback``（不是「源缺」），L1 按日寻址照跑。

CLI::

    python -m my_trader_pkg.intel.historical_rebuild --state-root <状态根> \
        --data-dir <data/intel> --date 20261117 --pools all --operator <署名> --reason <原因>
"""

from __future__ import annotations

import argparse
import contextlib
import datetime as _dt
import io
import json
import logging
import sys
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Iterable, Sequence

from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.common.tz_utils import CN_TZ, now_cn
from my_trader_pkg.intel.historical_pool_artifacts import (
    historical_identity_error,
    historical_pool_path,
    seal_historical as _seal_historical,
)
from my_trader_pkg.intel.historical_support import (
    BATCH_BY_ID,
    L1_SOURCES,
    L2_SOURCES,
    POOL_ORDER,
    SOURCE_BY_ID,
    SUPPORT_GATED,
    document_availability,
)
from my_trader_pkg.intel.market_data import universe_backfill as _backfill_contract

logger = logging.getLogger("intel.historical_rebuild")

BACKFILL_PURPOSE = "backfill"

#: 支持面池（无泳道池产物，只有支撑面产物）
SUPPORT_POOLS: tuple[str, ...] = ("universe", "thermometer", "intensity")
#: 泳道池
LANE_POOLS: tuple[str, ...] = ("lt", "mt", "ms", "st", "bc")

# 终态
STATUS_BUILT = "BUILT"
STATUS_ALREADY = "ALREADY_PRESENT"
STATUS_REJECTED = "REJECTED"
STATUS_FAILED = "FAILED"
STATUS_SKIPPED = "SKIPPED"
STATUS_PLANNED = "PLANNED"
STATUS_OK_STATES = frozenset({STATUS_BUILT, STATUS_ALREADY})

# 原因码
R_PURPOSE = "HIST_PURPOSE_REJECTED"
R_BAD_DAY = "HIST_DATE_INVALID"
R_NOT_TRADING = "HIST_NOT_TRADING_DAY"
R_NOT_HISTORICAL = "HIST_DATE_NOT_HISTORICAL"
R_POOL_UNKNOWN = "HIST_POOL_UNKNOWN"
R_PACK_MISSING = "HIST_PACK_MISSING"
R_PACK_INVALID = "HIST_PACK_INVALID"
R_SANDBOX = "HIST_SANDBOX_FAILED"
R_MI_PACK_REQUIRED = "HIST_MI_PACK_REQUIRED"
R_MI_PACK_PURPOSE = "HIST_MI_PACK_PURPOSE"
#: ``payload`` 缺 ``purpose`` 键或值不是非空字符串时的独立诊断码；与「值不是
#: backfill」（``R_MI_PACK_PURPOSE``）分开，避免把输入身份损坏记成用途不符。
R_MI_PACK_PURPOSE_INVALID = "HIST_MI_PACK_PURPOSE_INVALID"
R_DEPENDENCY = "HIST_DEPENDENCY_FAILED"
R_DRY_RUN = "HIST_DRY_RUN"
R_STEP_FAILED = "HIST_STEP_FAILED"
R_STEP_EXCEPTION = "HIST_STEP_EXCEPTION"
R_ALREADY = "HIST_ARTIFACT_PRESENT"
R_ARTIFACT_INVALID = "HIST_ARTIFACT_INVALID"
R_OPERATOR = "HIST_OPERATOR_MISSING"
R_BEYOND_LOOKBACK = "HIST_SOURCE_BEYOND_LOOKBACK"
R_BELOW_FLOOR = "HIST_SOURCE_BELOW_FLOOR"
#: 入口层无参拒绝：``-m`` 无参曾静默 rc=0 空跑（1.0.37 实证），必须显式非零。
R_NO_ARGS = "HIST_ARGS_MISSING"


@dataclass
class StepOutcome:
    """单池单步终态。"""

    pool: str
    step: str
    status: str
    reason_code: str
    artifact: str = ""
    detail: str = ""
    stats: dict[str, Any] = field(default_factory=dict)

    def as_row(self) -> dict[str, Any]:
        return {
            "pool": self.pool,
            "step": self.step,
            "status": self.status,
            "reason_code": self.reason_code,
            "artifact": self.artifact,
            "detail": self.detail,
            "stats": self.stats,
        }


def _parse_day(text: str) -> _dt.date:
    return _dt.datetime.strptime(text, "%Y%m%d").replace(tzinfo=CN_TZ).date()


def _resolve_pools(text: str) -> tuple[str, ...]:
    raw = [item.strip() for item in str(text or "").split(",") if item.strip()]
    if not raw or raw == ["all"] or "all" in raw:
        return POOL_ORDER
    unknown = [item for item in raw if item not in POOL_ORDER]
    if unknown:
        raise ValueError(f"未知池: {','.join(unknown)}（可选 {','.join(POOL_ORDER)} 或 all）")
    ordered = [pool for pool in POOL_ORDER if pool in raw]
    if len(ordered) != len(raw):
        # 去重后仍保留依赖顺序
        pass
    return tuple(ordered)


# ===== 输入：封存 pack / 文档回放 =====


def _sealed_pack(state_root: Path, day: _dt.date) -> dict[str, Any]:
    from my_trader_pkg.intel.common.historical_pack import (
        HistoricalBackfillError,
        load_sealed_backfill,
    )

    try:
        return load_sealed_backfill(Path(state_root) / "data" / "lakehouse", day)
    except HistoricalBackfillError as exc:
        raise _StepRejected(R_PACK_MISSING, f"该业务日无 purpose=backfill 封存包: {exc}") from exc


class _StepRejected(RuntimeError):
    """可诊断的步骤拒绝（进终态表，不抛栈）。"""

    def __init__(self, code: str, message: str, *, stats: dict[str, Any] | None = None) -> None:
        super().__init__(message)
        self.code = code
        self.stats = dict(stats or {})


def _replay_documents(
    cfg: Any,
    day: _dt.date,
    today: _dt.date,
    *,
    sources: Sequence[str],
    dry_run: bool,
) -> list[StepOutcome]:
    """逐源回放历史文档（L1 全跑；L2 超窗记 beyond_lookback）。"""
    from my_trader_pkg.intel.backfill import run_backfill

    rows: list[StepOutcome] = []
    for source in sources:
        spec = SOURCE_BY_ID.get(source)
        if spec is None:
            rows.append(
                StepOutcome(
                    "documents", source, STATUS_REJECTED, "HIST_SOURCE_UNKNOWN", detail="未登记源"
                )
            )
            continue
        if spec.below_floor(day):
            rows.append(
                StepOutcome(
                    "documents",
                    source,
                    STATUS_REJECTED,
                    R_BELOW_FLOOR,
                    detail=f"{spec.tier} 下限 {spec.floor}，{day.isoformat()} 取不到",
                )
            )
            continue
        if spec.beyond_lookback(day, today):
            rows.append(
                StepOutcome(
                    "documents",
                    source,
                    STATUS_REJECTED,
                    R_BEYOND_LOOKBACK,
                    detail=f"{spec.tier} 回溯窗口 {spec.lookback_days} 天，已超窗（不是源缺）",
                )
            )
            continue
        if dry_run:
            rows.append(
                StepOutcome(
                    "documents", source, STATUS_PLANNED, R_DRY_RUN, detail=f"{spec.tier} 待回放"
                )
            )
            continue
        result = run_backfill(cfg, source, day, day)
        stats = dict(getattr(result, "stats", {}) or {})
        rows.append(
            StepOutcome(
                "documents",
                source,
                STATUS_BUILT if result.ok else STATUS_FAILED,
                "HIST_SOURCE_REPLAYED" if result.ok else "HIST_SOURCE_REPLAY_FAILED",
                detail=str(getattr(result, "message", ""))[:300],
                stats={
                    "tier": spec.tier,
                    "fetched": stats.get("fetched"),
                    "inserted": stats.get("inserted"),
                    "duplicates": stats.get("duplicates"),
                    "row_errors": stats.get("row_errors"),
                },
            )
        )
    return rows


# ===== 各池步骤 =====


def _step_universe(
    cfg: Any, state_root: Path, day: _dt.date, *, quality_root: Path | None, dry_run: bool
) -> StepOutcome:
    # 幂等：目标业务日已有可投域快照 ⇒ 已是有效结论，不重算、不覆盖（C1）。幂等键必须是
    # **落库键** next_trading_day(截止日)，不是截止日本身：按 day 检查会让「截止日 D 已有
    # 快照」永远 ALREADY_PRESENT、一行不写 ⇒ ``--date D`` 补不了 D+1（2026-11-19 1.0.37
    # 实测：--date 20261118 命中 cutoff 的 5224 行，而实际落库键是 11-19）。
    from my_trader_pkg.intel.store import IntelStore
    from my_trader_pkg.intel.universe_label import afterclose_universe_label

    target = afterclose_universe_label(day)
    dates = {"cutoff_day": day.isoformat(), "target_biz_date": target.isoformat()}
    if Path(cfg.db_path).is_file():
        with IntelStore.open_read_only(Path(cfg.db_path)) as store:
            existing = store.universe_rows(target)
        if existing:
            return StepOutcome(
                "universe",
                "universe",
                STATUS_ALREADY,
                R_ALREADY,
                detail=f"目标业务日 {target} 已有可投域快照 {len(existing)} 行（C1 不覆盖）",
                stats={"rows": len(existing), **dates},
            )
    identity = _sealed_pack(state_root, day)
    args = argparse.Namespace(
        batch="universe",
        date=f"{day:%Y%m%d}",
        live=False,
        market_input=str(identity["pack_path"]),
        # 与 ``lane_resolver.resolve_lane_input`` 同口径：期望的是 pack **规范载荷**
        # 摘要（``pack.pack_sha256``），不是文件字节摘要。
        market_input_sha256=identity["pack_sha256"],
        quality_root=quality_root,
    )
    if dry_run:
        return StepOutcome(
            "universe",
            "universe",
            STATUS_PLANNED,
            R_DRY_RUN,
            detail=f"封存包 {identity['pack_path']}",
            stats={"pack_sha256": identity["pack_sha256"], **dates},
        )
    from my_trader_pkg.intel.market_data.universe_backfill import consume_universe_backfill

    buffer = io.StringIO()
    with contextlib.redirect_stdout(buffer):
        rc = consume_universe_backfill(cfg, args)
    payload: dict[str, Any] = {}
    for line in reversed(buffer.getvalue().splitlines()):
        if line.startswith("{"):
            with contextlib.suppress(ValueError):
                payload = json.loads(line)
            break
    if rc == 0 and payload.get("ok"):
        return StepOutcome(
            "universe",
            "universe",
            STATUS_BUILT,
            "HIST_UNIVERSE_REBUILT",
            artifact=str(payload.get("receipt") or ""),
            detail=str(payload.get("message") or "")[:300],
            stats={"quality_source": (payload.get("quality_window") or {}).get("source"), **dates},
        )
    error_text = str(payload.get("error") or payload.get("message") or "")
    code = str(payload.get("error_code") or "")
    if not code:
        # 语义拒绝若自带错误码（如 QUALITY_RUN_EXPIRED_OR_FUTURE），原样透传到原因码，
        # 便于审计按码归因，不折叠成一个笼统失败。
        for token in error_text.replace(":", " ").replace("：", " ").split():
            if token.isupper() and "_" in token and len(token) >= 6:
                code = f"HIST_UNIVERSE_{token}"
                break
    return StepOutcome(
        "universe",
        "universe",
        STATUS_REJECTED,
        code or R_STEP_FAILED,
        artifact=str(payload.get("receipt") or ""),
        detail=error_text[:300],
        stats={**(payload.get("stats") or {}), **dates},
    )


def _load_market_input_pack(path: Path, sha256: str) -> Any:
    from my_trader_pkg.intel.market_data import MarketInputPack

    try:
        pack = MarketInputPack.read(path, expected_sha256=sha256 or None, verify_references=True)
    except (OSError, TypeError, ValueError, KeyError) as exc:
        raise _StepRejected(R_PACK_INVALID, f"行情包读取/校验失败: {exc}") from exc
    # ``MarketInputPack`` 是只含 ``payload`` 的 frozen dataclass，没有 ``purpose``
    # 属性；全仓消费端一律读 ``pack.payload["purpose"]``。2026-11-19 实测：
    # ``getattr(pack, "purpose", "")`` 恒为 ``""``，任何包都被判 purpose=''
    # ⇒ 五个业务日 × thermometer/lt/mt 全部 ``HIST_MI_PACK_PURPOSE``、0 格产出。
    payload = pack.payload
    if "purpose" not in payload:
        raise _StepRejected(
            R_MI_PACK_PURPOSE_INVALID,
            "行情包 payload 缺 purpose 键，历史重建只接受 purpose=backfill",
        )
    purpose = payload["purpose"]
    if not isinstance(purpose, str) or not purpose:
        raise _StepRejected(
            R_MI_PACK_PURPOSE_INVALID,
            f"行情包 payload.purpose 必须是非空字符串（实际 {purpose!r}），历史重建只接受 backfill",
        )
    if purpose != BACKFILL_PURPOSE:
        raise _StepRejected(
            R_MI_PACK_PURPOSE, f"行情包 purpose={purpose!r}，历史重建只接受 backfill"
        )
    return pack


def _require_market_input_pack(market_input_pack: Path | None, market_input_sha256: str) -> Any:
    if market_input_pack is None:
        raise _StepRejected(
            R_MI_PACK_REQUIRED,
            "该批需要 purpose=backfill 的全市场行情包（--market-input-pack）；"
            "该包由历史日全市场包入口产出，缺失即 fail-closed",
        )
    path = Path(market_input_pack)
    if not path.is_file():
        raise _StepRejected(R_MI_PACK_REQUIRED, f"行情包不存在: {path}")
    return _load_market_input_pack(path, market_input_sha256)


def _step_thermometer(
    cfg: Any,
    day: _dt.date,
    *,
    market_input_pack: Path | None,
    market_input_sha256: str,
    dry_run: bool,
) -> StepOutcome:
    from my_trader_pkg.intel.thermometer import is_backfill_date, run_thermometer

    artifact = Path(cfg.thermo_dir) / f"thermo_{day:%Y%m%d}.json"
    if artifact.is_file():
        return StepOutcome(
            "thermometer", "thermometer", STATUS_ALREADY, R_ALREADY, artifact=str(artifact)
        )
    pack = _require_market_input_pack(market_input_pack, market_input_sha256)
    if dry_run:
        return StepOutcome(
            "thermometer", "thermometer", STATUS_PLANNED, R_DRY_RUN, artifact=str(artifact)
        )
    from my_trader_pkg.intel.thermometer_pack_adapter import build_thermometer_pack_adapter

    try:
        result = run_thermometer(
            cfg,
            today=day,
            xtdata=None,
            market_loader=(
                lambda pack, _day: build_thermometer_pack_adapter(pack, historical_date=day)
            ),
            market_input_pack=pack,
            require_market_input_pack=True,
            backfill=is_backfill_date(day),
            historical_date=day,
        )
    except (OSError, TypeError, ValueError) as exc:
        return StepOutcome(
            "thermometer", "thermometer", STATUS_FAILED, R_STEP_EXCEPTION, detail=str(exc)[:300]
        )
    ok = bool(result.get("ok"))
    return StepOutcome(
        "thermometer",
        "thermometer",
        STATUS_BUILT if ok else STATUS_FAILED,
        "HIST_THERMOMETER_REBUILT" if ok else R_STEP_FAILED,
        artifact=str(artifact) if artifact.is_file() else "",
        detail=str(result.get("message") or "")[:300],
        stats={"score": result.get("score"), "stage": result.get("stage")},
    )


#: 强度步收据必须透出的字段。``rows`` 是 PIT 读回 (严格早于目标日的最后快照),
#: 不等于本步写入行数 —— 2026-11-19 事故中 43 日 4300 行被重算覆盖, 收据却只显示
#: ``rows:0``。``dates`` / ``dates_n`` / ``rows_written`` 让写入面无法再被掩盖。
_INTENSITY_RECEIPT_STATS = frozenset(
    {"dates", "dates_n", "rows_written", "rows", "skipped", "snapshots"}
)


def _step_intensity(
    cfg: Any, day: _dt.date, *, sandbox_root: Path, run_id: str, dry_run: bool
) -> StepOutcome:
    from my_trader_pkg.intel.common.historical_sandbox import (
        SandboxIsolationError,
        build_sandbox_config,
        sandbox_run_dir,
    )
    from my_trader_pkg.intel.theme_intensity import run_intensity_batch
    from my_trader_pkg.intel.theme_intensity_lineage import rebuild_lineage

    if dry_run:
        return StepOutcome("intensity", "intensity", STATUS_PLANNED, R_DRY_RUN)
    try:
        sandbox_cfg = build_sandbox_config(
            cfg, sandbox_run_dir(sandbox_root, f"{run_id}-intensity")
        )
    except SandboxIsolationError as exc:
        raise _StepRejected(R_SANDBOX, str(exc)) from exc
    try:
        # 单日语义 (2026-11-19 生产事故次修): 日重建只重建目标日。此前
        # ``backfill=True, today=day`` 依赖 intensity 内部截断, 而旧实现丢弃目标日
        # 返回全库业务日 —— 2025-06-10 的重建顺带重算了 43 个 2026 年截面。
        # 历史日不触发当日 THS 就绪闸; WO-33: 重建写生产库, 显式标 rebuild + 执行阻断。
        # 隔离优先 (2026-11-23): 不再用 production_cfg 写生产 theme_intensity ——
        # 改为在独占沙箱副本上重建, 生产 theme_intensity 一行不改。
        stats = run_intensity_batch(
            sandbox_cfg,
            backfill=False,
            today=day,
            force_rebuild=False,
            lineage=rebuild_lineage(day),
        )
    except (OSError, TypeError, ValueError) as exc:
        return StepOutcome(
            "intensity", "intensity", STATUS_FAILED, R_STEP_EXCEPTION, detail=str(exc)[:300]
        )
    ok = bool(stats.get("ok", True)) if isinstance(stats, dict) else True
    return StepOutcome(
        "intensity",
        "intensity",
        STATUS_BUILT if ok else STATUS_FAILED,
        "HIST_INTENSITY_REBUILT" if ok else R_STEP_FAILED,
        detail=str((stats or {}).get("message") or "")[:300],
        stats={k: v for k, v in (stats or {}).items() if k in _INTENSITY_RECEIPT_STATS},
    )


def _step_market_input_lane(
    production_cfg: Any,
    state_root: Path,
    day: _dt.date,
    pool: str,
    *,
    market_input_pack: Path | None,
    market_input_sha256: str,
    sandbox_root: Path,
    run_id: str,
    dry_run: bool,
) -> StepOutcome:
    """lt/mt：经 ``purpose=backfill`` 行情包在沙箱内重建，再发布历史产物。

    历史日必须显式下传（``today=day`` 与 ``historical_date=day`` 同日）：只有
    ``pack_kind=historical_day`` 的 backfill 包能进入已登记车道。收据记录实际消费
    包的 path/file_sha256/pack_sha256/run_id/as_of 与日期锚点。
    """
    from my_trader_pkg.intel.common.historical_sandbox import (
        SandboxIsolationError,
        build_sandbox_config,
        sandbox_run_dir,
    )

    artifact = _lane_artifact(production_cfg, pool, day)
    if artifact.exists():
        return _existing_historical_outcome(artifact, pool, day)

    # 状态根当日须有封存包索引；显式 --market-input-pack 可为该日任一已封存版本。
    sealed_index_pack_id = str(_sealed_pack(state_root, day).get("pack_id") or "")
    pack = _require_market_input_pack(market_input_pack, market_input_sha256)
    if market_input_pack is None:  # 防御：_require_* 已拒绝，此处仅收敛类型
        raise _StepRejected(R_MI_PACK_REQUIRED, "缺少 --market-input-pack")
    pack_path = Path(market_input_pack)
    receipt = _backfill_contract.consumed_backfill_pack_receipt(
        pack, pack_path, day=day, batch=f"{pool}_scan", sealed_index_pack_id=sealed_index_pack_id
    )
    if dry_run:
        return StepOutcome(pool, f"{pool}_scan", STATUS_PLANNED, R_DRY_RUN, detail=str(pack_path))

    try:
        cfg = build_sandbox_config(
            production_cfg, sandbox_run_dir(sandbox_root, f"{run_id}-{pool}")
        )
    except SandboxIsolationError as exc:
        raise _StepRejected(R_SANDBOX, str(exc)) from exc
    Path(cfg.lt_dir).mkdir(parents=True, exist_ok=True)
    Path(cfg.mt_dir).mkdir(parents=True, exist_ok=True)
    Path(production_cfg.data_dir).mkdir(parents=True, exist_ok=True)
    if pool == "lt":
        from my_trader_pkg.intel.lt.pools import lt_pool_file_path, run_lt_scan

        result = run_lt_scan(
            cfg,
            today=day,
            market_input_pack=pack,
            require_market_input_pack=True,
            historical_date=day,
        )
        src = lt_pool_file_path(cfg, "primary", day)
    else:
        from my_trader_pkg.intel.mt.pools import mt_pool_file_path, run_mt_scan

        result = run_mt_scan(
            cfg,
            today=day,
            market_input_pack=pack,
            market_input_sha256=market_input_sha256,
            require_market_input_pack=True,
            historical_date=day,
        )
        src = mt_pool_file_path(cfg, "primary", day)
    message = str(result.get("message") or "")
    if not bool(result.get("ok")) or not src.is_file():
        return StepOutcome(
            pool,
            f"{pool}_scan",
            STATUS_FAILED,
            _backfill_contract.backfill_reason_code(message, R_STEP_FAILED),
            detail=(message or "沙箱未产出池文件")[:300],
            stats={"market_input_pack": receipt, "sandbox_pool": str(src)},
        )
    entries_n = _entries_count(src)
    if entries_n == 0:
        # 不写空池：沙箱产物 0 条时不发布历史产物，直接拒绝并保留沙箱证据。
        return StepOutcome(
            pool,
            f"{pool}_scan",
            STATUS_REJECTED,
            R_EMPTY_POOL,
            detail="沙箱产物 0 条 entries（输入不足以生成候选），不发布空历史池",
            stats={"entries_n": 0, "sandbox_pool": str(src), "market_input_pack": receipt},
        )
    target = _seal_historical(
        production_cfg,
        cfg,
        src=src,
        day=day,
        run_id=run_id,
        purpose=f"{pool}_historical_backfill",
        identity=receipt,
        extra={
            "operator": "",
            "reason": "",
            "computed_at": now_cn().isoformat(),
            "market_input_pack": receipt["path"],
            "market_input_pack_identity": receipt,
            "sandbox_run_dir": str(cfg.data_dir.parent),
        },
    )
    return StepOutcome(
        pool,
        f"{pool}_scan",
        STATUS_BUILT,
        f"HIST_{pool.upper()}_REBUILT",
        artifact=str(target),
        detail=message[:300],
        stats={"entries_n": entries_n, "market_input_pack": receipt},
    )


def _lane_artifact(production_cfg: Any, pool: str, day: _dt.date) -> Path:
    from my_trader_pkg.intel.ms.historical_backfill import ms_historical_pool_file_path
    from my_trader_pkg.intel.st.historical_artifacts import st_historical_pool_file_path

    if pool == "st":
        return st_historical_pool_file_path(production_cfg, day)
    if pool == "bc":
        from my_trader_pkg.intel.bc.pools import bc_pool_file_path

        return historical_pool_path(bc_pool_file_path(production_cfg, "bc.scan", day))
    if pool == "ms":
        return ms_historical_pool_file_path(production_cfg, day)
    if pool == "lt":
        from my_trader_pkg.intel.lt.pools import lt_pool_file_path

        return historical_pool_path(lt_pool_file_path(production_cfg, "primary", day))
    if pool == "mt":
        from my_trader_pkg.intel.mt.pools import mt_pool_file_path

        return historical_pool_path(mt_pool_file_path(production_cfg, "primary", day))
    raise ValueError(f"未知池: {pool}")


def _existing_historical_outcome(artifact: Path, pool: str, day: _dt.date) -> StepOutcome:
    """区分有效空池、已有结论和坏件，原样保留现有文件。"""
    error: str | None
    try:
        payload = json.loads(artifact.read_bytes().decode("utf-8"))
    except (OSError, ValueError, RecursionError) as exc:
        error = f"{type(exc).__name__}: {exc}"
    else:
        error = historical_identity_error(pool, day, payload)
        if error is None:
            return StepOutcome(
                pool,
                f"{pool}_scan",
                STATUS_ALREADY,
                R_ALREADY,
                artifact=str(artifact),
                stats={"entries_n": len(payload["entries"]), "run_id": payload["run_id"]},
            )
    return StepOutcome(
        pool,
        f"{pool}_scan",
        STATUS_FAILED,
        R_ARTIFACT_INVALID,
        artifact=str(artifact),
        detail=error[:300],
    )


def _step_dedicated_lane(
    production_cfg: Any,
    state_root: Path,
    day: _dt.date,
    pool: str,
    *,
    operator: str,
    reason: str,
    sandbox_root: Path,
    allow_predecessor_gap: bool,
    dry_run: bool,
    market_input_pack: Path | None = None,
) -> StepOutcome:
    """st/bc/ms：直调 ``run_*_historical_backfill``，须补齐各入口 main 的运行时装配。

    直调函数绕过 ``main`` 的 ``live_xtdata`` / ``pack_path`` 注入：缺 ``live_xtdata`` 时
    ``HistoricalPackSource`` 拿不到逐票明细/指数 1d/长窗回看，覆盖必然 0%（结构性假冰点）。
    """
    artifact = _lane_artifact(production_cfg, pool, day)
    if artifact.exists():
        return _existing_historical_outcome(artifact, pool, day)
    sandbox = sandbox_run_dir_for(sandbox_root, pool)
    if pool == "st":
        from my_trader_pkg.intel.st.historical_backfill import (
            StHistoricalBackfillError,
            _load_live_xtdata,
            run_st_historical_backfill,
        )

        error_type: type[Exception] = StHistoricalBackfillError
        runner: Callable[..., dict[str, Any]] = run_st_historical_backfill
    elif pool == "bc":
        from my_trader_pkg.intel.bc.historical_backfill import (
            HistoricalBackfillError as BcHistoricalBackfillError,
        )
        from my_trader_pkg.intel.bc.historical_backfill import (
            _load_live_xtdata,
            run_historical_backfill as run_bc_historical_backfill,
        )

        error_type = BcHistoricalBackfillError
        runner = run_bc_historical_backfill
    elif pool == "ms":
        from my_trader_pkg.intel.ms.historical_backfill import (
            MsHistoricalBackfillError,
            _load_live_xtdata,
            run_ms_historical_backfill,
        )

        error_type = MsHistoricalBackfillError
        runner = run_ms_historical_backfill
    else:  # pragma: no cover - 由调用方保证
        raise ValueError(pool)
    rel_home = Path(state_root) / "data" / "lakehouse"
    if dry_run:
        return StepOutcome(pool, f"{pool}_scan", STATUS_PLANNED, R_DRY_RUN, artifact=str(artifact))
    # prepare 已由 main 先做，此处 import 拿到已修补配置。
    live_xtdata = _load_live_xtdata()
    if live_xtdata is None:  # 装配缺失时拒绝继续，防止静默降级
        raise _StepRejected(R_LANE_ASSEMBLY, f"{pool} 装配缺失: xtdata 装载器为 None")
    kwargs: dict[str, Any] = {
        "production_cfg": production_cfg,
        "home": rel_home,
        "sandbox_root": sandbox,
        "live_xtdata": live_xtdata,
    }
    if pool == "bc":
        kwargs.update(day=day, pack_path=market_input_pack)
    else:
        kwargs.update(
            days=[day],
            operator=operator,
            reason=reason,
            allow_predecessor_gap=allow_predecessor_gap,
        )
        if pool == "ms":  # ms runner 无 pack_path 形参（入口亦无 --market-input）
            kwargs["purpose"] = BACKFILL_PURPOSE
        else:
            kwargs["pack_path"] = market_input_pack
    try:
        receipt = runner(**kwargs)
    except error_type as exc:
        code = getattr(exc, "code", None) or f"HIST_{pool.upper()}_REJECTED"
        return StepOutcome(pool, f"{pool}_scan", STATUS_REJECTED, str(code), detail=str(exc)[:300])
    except (OSError, TypeError, ValueError, KeyError, ImportError) as exc:
        return StepOutcome(
            pool, f"{pool}_scan", STATUS_FAILED, R_STEP_EXCEPTION, detail=str(exc)[:300]
        )
    ok = bool(receipt.get("ok"))
    rows = receipt.get("results") or [receipt]
    entries_n = _entries_count(artifact) if artifact.is_file() else None
    if ok and entries_n == 0:
        # 硬约束「不写空包空池」：入口封 0 条产物时不记产出，隔离并显式拒绝。
        quarantined = _quarantine_empty_pool(artifact, run_id=str(receipt.get("run_id") or "rerun"))
        return StepOutcome(
            pool,
            f"{pool}_scan",
            STATUS_REJECTED,
            R_EMPTY_POOL,
            artifact=str(quarantined),
            detail="该日重建结果 0 条 entries（输入不足以生成候选），按不写空池隔离，不记产出",
            stats={"entries_n": 0, "quarantined": str(quarantined)},
        )
    return StepOutcome(
        pool,
        f"{pool}_scan",
        STATUS_BUILT if ok else STATUS_FAILED,
        f"HIST_{pool.upper()}_REBUILT" if ok else R_STEP_FAILED,
        artifact=str(artifact) if artifact.is_file() else str(receipt.get("receipt_path") or ""),
        detail=str(rows[0].get("status") if rows else "")[:120],
        stats={"entries_n": (rows[0].get("entries_n") if rows else None)},
    )


R_EMPTY_POOL = "HIST_EMPTY_POOL_REJECTED"
#: 泳道 runner 的 ``live_xtdata`` 装配失败：显式拒绝，不许静默降级产出假冰点。
R_LANE_ASSEMBLY = "HIST_LANE_ASSEMBLY_MISSING"


def _entries_count(path: Path) -> int | None:
    """读池产物 entries 条数（无 ``entries`` 字段返回 ``None``）；解析失败不吞，由调用方记 FAILED。"""
    payload = json.loads(Path(path).read_text(encoding="utf-8"))
    if not isinstance(payload, dict) or "entries" not in payload:
        return None
    entries = payload.get("entries")
    return len(entries) if isinstance(entries, list) else 0


def _quarantine_empty_pool(path: Path, run_id: str) -> Path:
    """空池隔离：改名保留（可审计、不静默删除），避免被当「有效空结论」消费。"""
    target = path.with_name(f"{path.stem}.rejected-{run_id}{path.suffix}")
    path.replace(target)
    return target


def sandbox_run_dir_for(sandbox_root: Path, pool: str) -> Path:
    return Path(sandbox_root).resolve() / "lanes" / pool


# ===== 编排 =====


def run_day_rebuild(
    *,
    state_root: Path,
    data_dir: Path,
    day: _dt.date,
    pools: Sequence[str] = POOL_ORDER,
    operator: str = "",
    reason: str = "",
    purpose: str = BACKFILL_PURPOSE,
    sandbox_root: Path | None = None,
    dry_run: bool = False,
    allow_predecessor_gap: bool = False,
    continue_on_failure: bool = False,
    market_input_pack: Path | None = None,
    market_input_sha256: str = "",
    quality_root: Path | None = None,
    document_sources: Sequence[str] | None = None,
    replay_documents: bool = True,
    progress: Callable[[str], None] | None = None,
) -> dict[str, Any]:
    """按依赖顺序重建业务日 ``day`` 的池；返回收据（含逐池终态表）。"""
    from my_trader_pkg.intel.config import IntelConfig
    from my_trader_pkg.intel.universe_label import afterclose_universe_label
    from my_trader_pkg.market.trading_session import is_trading_day_strict

    log = progress or (lambda message: None)
    if purpose != BACKFILL_PURPOSE:
        raise ValueError(f"{R_PURPOSE}: --purpose 只接受 {BACKFILL_PURPOSE!r}: {purpose!r}")
    ordered_pools = tuple(pools)
    unknown = [item for item in ordered_pools if item not in POOL_ORDER]
    if unknown:
        raise ValueError(f"{R_POOL_UNKNOWN}: {','.join(unknown)}")
    if not is_trading_day_strict(_dt.datetime.combine(day, _dt.time(10))):
        raise ValueError(f"{R_NOT_TRADING}: {day.isoformat()} 不是交易日")
    started = now_cn()
    if day >= started.date():
        raise ValueError(
            f"{R_NOT_HISTORICAL}: {day.isoformat()} 不早于北京今日 {started.date().isoformat()}"
        )
    operator = str(operator or "").strip()
    reason = str(reason or "").strip()
    if not operator or not reason:
        raise ValueError(f"{R_OPERATOR}: 编排必须留痕 --operator 与 --reason")

    production_cfg = IntelConfig(data_dir=Path(data_dir).resolve())
    production_cfg.ensure_dirs()
    state_root = Path(state_root).resolve()
    sandbox_base = Path(sandbox_root or (state_root / "data" / "intel_replay" / "day_rebuild"))
    run_id = f"day-{day:%Y%m%d}-{started:%Y%m%d-%H%M%S}-{uuid.uuid4().hex[:8]}"
    rows: list[StepOutcome] = []

    # 0. 文档回放（L1 全跑 / L2 超窗标注）；不是池，但属历史重建输入
    doc_rows: list[StepOutcome] = []
    if replay_documents:
        today = started.date()
        sources = tuple(document_sources or (L1_SOURCES + L2_SOURCES))
        log(f"文档回放: {len(sources)} 源")
        doc_rows = _replay_documents(production_cfg, day, today, sources=sources, dry_run=dry_run)
        rows.extend(doc_rows)
    availability = document_availability(day, started.date())

    failed_pool = ""
    for pool in ordered_pools:
        if failed_pool:
            rows.append(
                StepOutcome(
                    pool,
                    pool,
                    STATUS_SKIPPED,
                    R_DEPENDENCY,
                    detail=f"上游 {failed_pool} 失败（fail-closed，未继续）",
                )
            )
            continue
        log(f"重建 {pool} ...")
        try:
            if pool == "universe":
                outcome = _step_universe(
                    production_cfg, state_root, day, quality_root=quality_root, dry_run=dry_run
                )
            elif pool == "thermometer":
                outcome = _step_thermometer(
                    production_cfg,
                    day,
                    market_input_pack=market_input_pack,
                    market_input_sha256=market_input_sha256,
                    dry_run=dry_run,
                )
            elif pool == "intensity":
                outcome = _step_intensity(
                    production_cfg,
                    day,
                    sandbox_root=sandbox_base,
                    run_id=run_id,
                    dry_run=dry_run,
                )
            elif pool in ("lt", "mt"):
                outcome = _step_market_input_lane(
                    production_cfg,
                    state_root,
                    day,
                    pool,
                    market_input_pack=market_input_pack,
                    market_input_sha256=market_input_sha256,
                    sandbox_root=sandbox_base,
                    run_id=run_id,
                    dry_run=dry_run,
                )
            else:
                outcome = _step_dedicated_lane(
                    production_cfg,
                    state_root,
                    day,
                    pool,
                    operator=operator,
                    reason=reason,
                    sandbox_root=sandbox_base,
                    allow_predecessor_gap=allow_predecessor_gap,
                    dry_run=dry_run,
                    market_input_pack=market_input_pack,
                )
        except _StepRejected as exc:
            outcome = StepOutcome(
                pool, pool, STATUS_REJECTED, exc.code, detail=str(exc)[:300], stats=exc.stats
            )
        except (OSError, TypeError, ValueError, KeyError, RuntimeError, AttributeError) as exc:
            logger.exception("池 %s 重建异常", pool)
            outcome = StepOutcome(
                pool,
                pool,
                STATUS_FAILED,
                R_STEP_EXCEPTION,
                detail=f"{type(exc).__name__}: {exc}"[:300],
            )
        rows.append(outcome)
        planned_ok = dry_run and outcome.status == STATUS_PLANNED
        if outcome.status not in STATUS_OK_STATES and not planned_ok and not continue_on_failure:
            failed_pool = pool

    table = [row.as_row() for row in rows]
    pool_rows = [row for row in rows if row.pool in LANE_POOLS + SUPPORT_POOLS]
    ok = not failed_pool and (
        dry_run
        or all(
            row.status in STATUS_OK_STATES or (dry_run and row.status == STATUS_PLANNED)
            for row in pool_rows
        )
    )
    receipt: dict[str, Any] = {
        "run_id": run_id,
        "run_kind": "backfill",
        "purpose": purpose,
        "business_day": day.isoformat(),
        "cutoff_day": day.isoformat(),
        "target_biz_date": afterclose_universe_label(day).isoformat(),  # universe 落库键
        "requested_pools": list(ordered_pools),
        "operator": operator,
        "reason": reason,
        "started_at": started.isoformat(),
        "finished_at": now_cn().isoformat(),
        "ok": bool(ok),
        "execution_blocked": True,
        "promotion_eligible": False,
        "production_data_dir": str(production_cfg.data_dir),
        "state_root": str(state_root),
        "quality_root": str(quality_root) if quality_root is not None else "",
        "dry_run": bool(dry_run),
        "fail_fast": not continue_on_failure,
        "summary": {
            "built": sum(1 for row in rows if row.status == STATUS_BUILT),
            "already_present": sum(1 for row in rows if row.status == STATUS_ALREADY),
            "rejected": sum(1 for row in rows if row.status == STATUS_REJECTED),
            "failed": sum(1 for row in rows if row.status == STATUS_FAILED),
            "skipped": sum(1 for row in rows if row.status == STATUS_SKIPPED),
            "planned": sum(1 for row in rows if row.status == STATUS_PLANNED),
        },
        "document_availability": availability,
        "table": table,
    }
    if not dry_run:
        run_dir = Path(production_cfg.data_dir).parent / "intel_replay" / "day_rebuild" / run_id
        run_dir.mkdir(parents=True, exist_ok=False)
        atomic_write_json(run_dir / "receipt.json", receipt)
        receipt["receipt_path"] = str(run_dir / "receipt.json")
    return receipt


if __name__ == "__main__":  # pragma: no cover - 入口薄壳
    from my_trader_pkg.intel.historical_rebuild_cli import main

    sys.exit(main())

__all__ = [
    "BACKFILL_PURPOSE",
    "LANE_POOLS",
    "POOL_ORDER",
    "STATUS_ALREADY",
    "STATUS_BUILT",
    "STATUS_FAILED",
    "STATUS_PLANNED",
    "STATUS_REJECTED",
    "STATUS_SKIPPED",
    "StepOutcome",
    "main",
    "run_day_rebuild",
]
