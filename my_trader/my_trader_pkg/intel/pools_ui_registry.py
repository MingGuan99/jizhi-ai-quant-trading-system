"""股票池 UI 基础层 —— 池身份注册表 / 代码归一 / 内容哈希 / 只读 JSON 载入.

自 ``pools_ui.py`` 第一刀拆出（P2-17 大文件拆分试点, 2026-10-23）; 唯一消费入口仍是
``my_trader_pkg.intel.pools_ui`` 薄壳的 re-export, 外部禁止直连本模块.
设计权威: ``docs/股票池前端可视化_SPEC_20260823.md``.
路径只走 ``IntelConfig`` / ``McConfig``; 日期一律 ``now_cn().date()``. 禁止改写 ``high_pool``.
"""

from __future__ import annotations

import hashlib
import json
import logging
import re
import sqlite3
from collections.abc import Callable
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

from my_trader_pkg.errors import MyTraderError
from my_trader_pkg.intel.historical_pool_artifacts import historical_pool_path
from my_trader_pkg.intel.pool_read_contract import PoolReadStatus
from my_trader_pkg.intel.pool_universe_provider import code_to_instrument, load_universe
from my_trader_pkg.intel.pools_ui_bc_watch import bc_deadline_hhmm
from my_trader_pkg.intel.ms.ui_quality import _project_ms_primary_quality

logger = logging.getLogger(__name__)


if TYPE_CHECKING:
    from my_trader_pkg.intel.config import IntelConfig


_DATE_RE = re.compile(r"^\d{8}$")
_VENUE_RE = re.compile(r"^(\d{6})\.(SH|SZ|BJ)$", re.I)
_BARE_RE = re.compile(r"^(\d{6})$")


LANES = ("live_candidate", "sim", "research", "lt", "mt", "ms", "st", "bc")


class PoolUiError(MyTraderError):
    """可映射为 HTTP 状态的业务错误."""

    def __init__(self, message: str, status: int = 400) -> None:
        super().__init__(message)
        self.message = message
        self.status = status


class HashConflict(PoolUiError):
    def __init__(self, message: str = "expected_hash 不匹配, 池已被他人更新") -> None:
        super().__init__(message, status=409)


@dataclass(frozen=True)
class PoolSpec:
    pool_id: str
    lane: str
    family: str
    layer: str
    label: str
    sla_hhmm: str | None
    upstream: tuple[str, ...]
    consumers: tuple[str, ...]
    deployable: bool
    source_kind: str


def _spec(
    pool_id: str,
    lane: str,
    family: str,
    layer: str,
    label: str,
    sla: str | None,
    upstream: tuple[str, ...] = (),
    consumers: tuple[str, ...] = (),
    deployable: bool = False,
    source_kind: str = "json",
) -> PoolSpec:
    return PoolSpec(
        pool_id=pool_id,
        lane=lane,
        family=family,
        layer=layer,
        label=label,
        sla_hhmm=sla,
        upstream=upstream,
        consumers=consumers,
        deployable=deployable,
        source_kind=source_kind,
    )


POOL_REGISTRY: tuple[PoolSpec, ...] = (
    _spec(
        "chain.primary",
        "live_candidate",
        "chain",
        "primary",
        "主链初级池",
        "07:30",
        consumers=("chain.mid",),
        source_kind="sqlite",
    ),
    _spec(
        "chain.mid",
        "live_candidate",
        "chain",
        "mid",
        "主链中级池",
        "09:25",
        upstream=("chain.primary",),
        consumers=("chain.high",),
    ),
    _spec(
        "chain.high",
        "live_candidate",
        "chain",
        "high",
        "主链高级池",
        "09:28",
        upstream=("chain.mid",),
        consumers=("chain.horizon.short", "paper.universe", "d1"),
    ),
    _spec(
        "chain.horizon.short",
        "live_candidate",
        "chain",
        "horizon.short",
        "Horizon 短线池",
        "09:29",
        upstream=("chain.high",),
        consumers=("d1",),
    ),
    _spec(
        "chain.horizon.mid",
        "live_candidate",
        "chain",
        "horizon.mid",
        "Horizon 中线池",
        "09:29",
        upstream=("chain.high",),
        consumers=("worker",),
    ),
    _spec(
        "chain.horizon.long",
        "live_candidate",
        "chain",
        "horizon.long",
        "Horizon 长线池",
        "09:29",
        upstream=("chain.high",),
        consumers=("worker",),
    ),
    _spec(
        "chain.deployed",
        "live_candidate",
        "chain",
        "deployed",
        "人工部署池",
        None,
        consumers=("d1",),
        source_kind="deployed",
    ),
    _spec(
        "watchlist",
        "live_candidate",
        "watchlist",
        "local",
        "看盘自选",
        None,
        source_kind="frontend",
    ),
    _spec(
        "paper.universe",
        "sim",
        "paper",
        "universe",
        "Paper 选股池",
        "09:30",
        upstream=("chain.high",),
        consumers=("paper.runner",),
        deployable=True,
        source_kind="derived",
    ),
    _spec(
        "mc.primary",
        "sim",
        "mc",
        "primary",
        "动能确认·初级池",
        "09:20",
        consumers=("mc.intermediate",),
        source_kind="mc",
    ),
    _spec(
        "mc.intermediate",
        "sim",
        "mc",
        "intermediate",
        "动能确认·中级池",
        "09:20",
        upstream=("mc.primary",),
        consumers=("mc.advanced",),
        source_kind="mc",
    ),
    _spec(
        "mc.advanced",
        "sim",
        "mc",
        "advanced",
        "动能确认·高级池",
        "09:20",
        upstream=("mc.intermediate",),
        consumers=("mc.series.1",),
        deployable=True,
        source_kind="mc",
    ),
    *tuple(
        _spec(
            f"mc.series.{k}",
            "sim",
            "mc",
            f"series.{k}",
            f"动能确认·系列{k}",
            f"09:{30 + k:02d}",
            upstream=("mc.advanced",),
            deployable=True,
            source_kind="mc",
        )
        for k in (1, 2, 3, 4, 5)
    ),
    _spec(
        "ebb.primary",
        "sim",
        "ebb",
        "primary",
        "退潮·初级池",
        None,
        consumers=("ebb.mid",),
        source_kind="ebb",
    ),
    _spec(
        "ebb.mid",
        "sim",
        "ebb",
        "mid",
        "退潮·中级池",
        None,
        upstream=("ebb.primary",),
        deployable=True,
        source_kind="ebb",
    ),
    _spec(
        "research.universes",
        "research",
        "research",
        "universes",
        "回测 Universe",
        None,
        source_kind="universes",
    ),
    _spec(
        "research.obs",
        "research",
        "research",
        "obs",
        "观察池草案",
        None,
        source_kind="obs",
    ),
    # 长线股票池 (SPEC 20260908): lt 泳道独立基本面 alpha, 研究域先行;
    # 与主链 chain.horizon.long 并存 (2026-09-08 用户裁决 §14-1)
    _spec(
        "lt.primary",
        "lt",
        "lt",
        "primary",
        "长线量化初筛池",
        None,
        consumers=("lt.watch",),
        source_kind="lt",
    ),
    _spec(
        "lt.watch",
        "lt",
        "lt",
        "watch",
        "长线深度研究观察池",
        None,
        upstream=("lt.primary",),
        consumers=("lt.core",),
        source_kind="lt",
    ),
    _spec(
        "lt.core",
        "lt",
        "lt",
        "core",
        "长线核心配置池",
        None,
        upstream=("lt.watch",),
        consumers=("paper.runner",),
        source_kind="lt",
    ),
    # 中线股票池 (SPEC 20260908): mt 泳道趋势动量×业绩加速×事件催化三击
    # alpha, 研究域先行 (deployable=False, §5.1); 与 chain.horizon.mid
    # (09:29 快审产物) 语义并存 (§14-1 裁决)
    _spec(
        "mt.scan",
        "mt",
        "mt",
        "primary",
        "中线动量初筛池",
        None,
        upstream=("universe_snapshots",),
        consumers=("mt.watch",),
        source_kind="mt",
    ),
    _spec(
        "mt.watch",
        "mt",
        "mt",
        "watch",
        "中线深度研究观察池",
        None,
        upstream=("mt.scan",),
        consumers=("mt.core",),
        source_kind="mt",
    ),
    _spec(
        "mt.core",
        "mt",
        "mt",
        "core",
        "中线核心配置池",
        None,
        upstream=("mt.watch",),
        consumers=("paper.runner",),
        source_kind="mt",
    ),
    _spec(
        "mt.catalyst",
        "mt",
        "mt",
        "catalyst",
        "中线催化剂日历 (支撑数据, 非池)",
        None,
        consumers=("mt.scan", "mt.watch"),
        source_kind="mt",
    ),
    # 中短线股票池 (SPEC 20260909): ms 泳道连板情绪×趋势加速双路径翻倍
    # alpha, 研究域先行 (deployable=False, §5.1); 连板梯队/涨停质量以数据表
    # ms_board_series 承载, 永不注册 pool_id (§5.1)。
    # 日板与周五趋势合并，周批沿用有效交易周，越过期望锚点时带来源日期降级。
    _spec(
        "ms.scan",
        "ms",
        "ms",
        "primary",
        "中短线连板初筛池",
        None,
        upstream=("universe_snapshots",),
        consumers=("ms.watch",),
        source_kind="ms",
    ),
    _spec(
        "ms.watch",
        "ms",
        "ms",
        "watch",
        "中短线深度观察池",
        None,
        upstream=("ms.scan",),
        consumers=("ms.core",),
        source_kind="ms",
    ),
    _spec(
        "ms.core",
        "ms",
        "ms",
        "core",
        "中短线核心配置池",
        None,
        upstream=("ms.watch",),
        consumers=("paper.runner",),
        source_kind="ms",
    ),
    # 短线股票池 (SPEC 20260909 v1.1 §5.1): 全部 deployable=False (研究域只读)
    _spec(
        "st.scan",
        "st",
        "st",
        "primary",
        "短线涨停基因初筛池",
        None,
        upstream=("universe_snapshots",),
        consumers=("st.watch",),
        source_kind="st",
    ),
    _spec(
        "st.watch",
        "st",
        "st",
        "watch",
        "短线深度研究观察池",
        None,
        upstream=("st.scan",),
        consumers=("st.core",),
        source_kind="st",
    ),
    _spec(
        "st.core",
        "st",
        "st",
        "core",
        "短线作战清单 (盘前建议, 非执行)",
        None,
        upstream=("st.watch",),
        source_kind="st",
    ),
    # 爱在冰川特色池 (SPEC 20260912 §5.5 / §7.1): 研究域只读; 时限与 bc 池截止同源 (E-08)
    _spec(
        "bc.scan",
        "bc",
        "bc",
        "primary",
        "冰川特色池初筛 (研究)",
        bc_deadline_hhmm(),
        upstream=("universe_snapshots",),
        consumers=("bc.watch",),
        source_kind="bc",
    ),
    _spec(
        "bc.watch",
        "bc",
        "bc",
        "watch",
        "冰川深度研究观察池 (研究)",
        None,
        upstream=("bc.scan",),
        source_kind="bc_watch",
    ),
    # bc.watch (SPEC 20261130 §11.1) 与 bc.review (E-09) 研究域只读; review 读 bc_review_<日>.json
    _spec(
        "bc.review", "bc", "bc", "review", "冰川盘前作战清单 (研究)", None, source_kind="bc_review"
    ),
)

#: 部署白名单唯一来源 = 注册表 deployable 标记；禁止另写第二份字面清单。
#: RD-N09：原先的硬编码 frozenset 与 spec.deployable 属两处声明，漂移时无机械闸。
DEPLOYABLE = frozenset(spec.pool_id for spec in POOL_REGISTRY if spec.deployable)

_BY_ID: dict[str, PoolSpec] = {s.pool_id: s for s in POOL_REGISTRY}


def get_spec(pool_id: str) -> PoolSpec:
    spec = _BY_ID.get(pool_id)
    if spec is None:
        raise PoolUiError(f"未知 pool_id: {pool_id}", status=404)
    return spec


_NATIVE_POOL_SOURCES = {
    "chain.high": "high_pool",
    "chain.horizon.short": "horizon_short",
    "chain.horizon.mid": "horizon_mid",
    "chain.horizon.long": "horizon_long",
    "paper.universe": "high_pool",
}


def _read_native_pool(
    pool_id: str,
    d: date,
    data_dir: Path,
    *,
    as_of: datetime,
    validity_days: int | None = None,
) -> tuple[tuple[dict[str, Any], ...], dict[str, Any]]:
    """按请求时点取证，供目录与成员页消费同一份经过校验的发布结果。"""
    result = load_universe(
        "lt_core" if pool_id == "lt.core" else _NATIVE_POOL_SOURCES[pool_id],
        d,
        as_of=as_of,
        selection="as_of" if validity_days is None else "latest_not_after_as_of",
        validity_days=validity_days,
        data_dir=data_dir,
    )
    status = result.status
    source_exists = status != PoolReadStatus.MISSING
    read_failed = source_exists and not result.usable
    verified = result.usable or status in {PoolReadStatus.STALE, PoolReadStatus.DEGRADED}
    provenance = result.provenance if verified else {}
    latest = result.latest_publication.get("provenance", {})
    payload = result.payload if verified else {}
    entries = result.entries if result.usable else ()
    if pool_id == "paper.universe":
        # 人工部署资格只取 provider 可用的准入记录，保留同版本的展示字段。
        instruments = {record.code: record.instrument for record in result.records}
        entries = tuple(
            {**entry, "code": instrument}
            for entry in entries
            if entry["final"]["admitted"] is True
            and (instrument := instruments.get(entry["code"].split(".", 1)[0])) is not None
        )
    generated_at = payload.get("generated_at")
    return entries, {
        "exists": source_exists,
        "empty": result.usable and not entries,
        "degraded": read_failed,
        "load_error": result.note if read_failed else None,
        "generated_at": generated_at if isinstance(generated_at, str) else None,
        "source_path": str(result.path) if result.path is not None else "",
        "payload": payload,
        "read_status": status.value,
        "read_as_of": as_of.isoformat(),
        "native_admitted_n": result.selected_count if result.usable else 0,
        "source_id": provenance.get("source_id"),
        "source_biz_date": provenance.get("biz_date"),
        "snapshot_id": provenance.get("snapshot_id"),
        "snapshot_as_of": provenance.get("as_of"),
        "snapshot_payload_hash": provenance.get("payload_hash"),
        "latest_snapshot_id": latest.get("snapshot_id"),
        "conclusion_valid": result.conclusion_valid if verified else None,
        **({"valid_until": result.valid_until} if validity_days is not None else {}),
    }


def _published_time(raw: Any) -> datetime | None:
    if not isinstance(raw, str):
        return None
    value: datetime | None
    try:
        value = datetime.fromisoformat(raw)
    except ValueError:
        value = None
    return value if value is not None and value.utcoffset() is not None else None


def _matches_dated_digest(
    entries: list[Any], expected: Any, digest_of: Callable[[list[Any]], str]
) -> bool:
    actual: str | None
    try:
        actual = digest_of(entries)
    except ValueError:
        actual = None
    return actual is not None and actual == expected


def _verify_dated_projection(
    meta: dict[str, Any],
    day: date,
    as_of: datetime | None,
    digest_of: Callable[[list[Any]], str] | None = None,
    *,
    require_digest: bool = False,
) -> bool:
    """旧格式盘后文件按同次已读载荷及发布时间验收。"""
    payload = meta.get("payload") or {}
    entries = payload.get("entries")
    generated_at = _published_time(payload.get("generated_at"))
    if not meta.get("exists"):
        status = PoolReadStatus.MISSING
    elif (
        meta.get("load_error")
        or payload.get("historical_backfill") is True
        or payload.get("run_kind") == "backfill"
        or not isinstance(entries, list)
        or generated_at is None
    ):
        status = PoolReadStatus.INVALID
    elif (as_of is not None and generated_at > as_of) or payload.get("date") not in (
        day.isoformat(),
        day.strftime("%Y%m%d"),
    ):
        status = PoolReadStatus.STALE
    elif any(
        not isinstance(entry, dict) or not normalize_code(entry.get("code"))[0] for entry in entries
    ) or (
        digest_of is not None
        and (require_digest or "payload_hash" in payload)
        and not _matches_dated_digest(entries, payload.get("payload_hash"), digest_of)
    ):
        # 完整性失配优先于降级标记：entry 与自述 payload_hash 对不上属「不可验证的
        # 载荷」，不能因为上游另打了 degraded 就被折叠成降级可读。
        status = PoolReadStatus.INVALID
    elif meta.get("degraded") or payload.get("conclusion_valid") is False:
        status = PoolReadStatus.DEGRADED
    else:
        status = PoolReadStatus.VALID_NONEMPTY if entries else PoolReadStatus.VALID_EMPTY

    verified = status.value in {"VALID_EMPTY", "VALID_NONEMPTY", "DEGRADED"}
    unavailable = not verified and status != PoolReadStatus.MISSING
    meta.update(
        read_status=status.value,
        read_as_of=as_of.isoformat() if as_of is not None else None,
        expected_source_biz_date=day.isoformat(),
        source_biz_date=day.isoformat() if verified else None,
        source_sha256=meta.get("raw_sha256") if verified else None,
        empty=status == PoolReadStatus.VALID_EMPTY,
        degraded=status == PoolReadStatus.DEGRADED or unavailable,
    )
    if status == PoolReadStatus.DEGRADED:  # 合法降级保留身份，只封执行，不报加载失败
        meta.update(execution_blocked=True, note=meta.get("note") or "degraded_publication")
    elif unavailable and not meta.get("load_error"):
        meta["load_error"] = "盘前来源快照不可用：" + status.value
    return verified


def _load_mt_primary(cfg: IntelConfig, d: date) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """普通日期读面跟随同业务日 active 发布；旧文件只供未采用发布协议的数据读取。"""
    from my_trader_pkg.intel.mt import publication
    from my_trader_pkg.intel.pools_ui_members import _load_json_members, _project_json_members
    from my_trader_pkg.intel.mt.pools import mt_pool_file_path
    from my_trader_pkg.intel.store import IntelStore

    meta: dict[str, Any] = {
        "exists": True,
        "empty": True,
        "degraded": True,
        "source_path": str(cfg.db_path),
    }
    if cfg.db_path.is_file():
        try:
            with IntelStore.open_read_only(cfg.db_path) as store:
                store._conn.execute("BEGIN")
                published = publication.read_active(store, pool=publication.POOL_MT, biz_date=d)
                pending = (
                    publication.publication_state(store, pool=publication.POOL_MT, biz_date=d)[
                        "pending"
                    ]
                    if published is None
                    else None
                )
            if published is not None:
                payload = published.artifact
                rows = _project_json_members(payload["entries"], payload)
                meta.update(
                    payload=payload,
                    empty=not rows,
                    degraded=bool(payload.get("degraded")),
                    source_path=str(published.artifact_path),
                    raw_sha256=published.artifact_sha256,
                    source_sha256=published.artifact_sha256,
                    generated_at=payload.get("generated_at"),
                    snapshot_id=published.run_id,
                    source_generation=published.generation,
                )
                return rows, meta
            if pending is not None:
                meta.update(
                    note="mt_publication_pending", load_error="中线池预期业务日仍有未发布版本"
                )
                return [], meta
        except (publication.PublicationError, sqlite3.Error, OSError) as exc:
            meta.update(note="mt_publication_invalid", load_error=f"中线池发布不可验证：{exc}")
            return [], meta
    return _load_json_members(mt_pool_file_path(cfg, "mt.scan", d), d)


def _read_mt_preopen(
    cfg: IntelConfig, scan_day: date, use_day: date, as_of: datetime
) -> tuple[list[Any], dict[str, Any]]:
    """读取本周声明的 MT 发布键，同一只读事务核对指针与不可变产物。"""
    from my_trader_pkg.intel.mt import publication
    from my_trader_pkg.intel.store import IntelStore
    from my_trader_pkg.market.trading_session import is_trading_day_strict, next_trading_day

    pool_day = next_trading_day(scan_day)
    meta: dict[str, Any] = {
        "exists": False,
        "empty": False,
        "source_path": str(cfg.db_path),
        "read_status": PoolReadStatus.MISSING.value,
        "read_as_of": as_of.isoformat(),
        "expected_source_biz_date": pool_day.isoformat(),
        "market_source_biz_date": scan_day.isoformat(),
    }
    if not (scan_day < pool_day <= use_day):
        return [], meta
    if not is_trading_day_strict(scan_day) or not is_trading_day_strict(pool_day):
        return [], meta
    published: Any = None
    try:
        with IntelStore.open_read_only(cfg.db_path) as store:
            store._conn.execute("BEGIN")
            published = publication.read_active(store, pool=publication.POOL_MT, biz_date=pool_day)
            if published is None:
                state = publication.publication_state(
                    store, pool=publication.POOL_MT, biz_date=pool_day
                )
                if state["pending"] is not None:
                    meta.update(
                        exists=True,
                        degraded=True,
                        read_status=PoolReadStatus.DEGRADED.value,
                        load_error="中线池预期业务日仍有未发布版本",
                    )
                    return [], meta
                # 既有正式写入曾按扫描日登记；只接收同一排程槽的已发布记录。
                published = publication.read_active(
                    store, pool=publication.POOL_MT, biz_date=scan_day
                )
    except FileNotFoundError as exc:
        # 未发布是常态：留痕但不降级（degraded 只给真正的读失败）。
        logger.debug("中线池发布文件不存在，按未发布读取: %s", exc)
    except (publication.PublicationError, sqlite3.Error, OSError) as exc:
        meta.update(
            exists=True,
            degraded=True,
            read_status=PoolReadStatus.INVALID.value,
            load_error=f"中线池发布不可验证：{exc}",
        )
    if published is None:
        return [], meta

    meta.update(
        exists=True,
        payload=published.artifact,
        source_path=str(published.artifact_path),
        raw_sha256=published.artifact_sha256,
        generated_at=published.artifact.get("generated_at"),
    )
    published_at = _published_time(published.published_at)
    if published_at is None or published_at > as_of:
        meta.update(
            degraded=True,
            load_error="中线池生效发布时间超出读取截止时点或不可验证",
            read_status=(
                PoolReadStatus.INVALID if published_at is None else PoolReadStatus.STALE
            ).value,
        )
        return [], meta
    if not _verify_dated_projection(meta, date.fromisoformat(published.biz_date), as_of):
        return [], meta
    meta.update(
        expected_source_biz_date=pool_day.isoformat(),
        snapshot_id=published.run_id,
        snapshot_as_of=published_at.isoformat(),
        source_generation=published.generation,
    )
    return published.artifact["entries"], meta


def _load_ms_scan(
    cfg: IntelConfig,
    d: date,
    *,
    as_of: datetime | None = None,
    trend_day: date | None = None,
    include_historical: bool = True,
    current_at: datetime | None = None,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    from my_trader_pkg.intel.ms.pools import ms_pool_file_path, payload_hash
    from my_trader_pkg.intel.pools_ui_historical import (
        _latest_trading_weekly_upstream_day,
        _load_historical_members,
        _ms_trend_after_input_failure,
    )
    from my_trader_pkg.intel.pools_ui_members import _load_json_members, _load_ms_trend_members

    primary_path = ms_pool_file_path(cfg, "ms.scan", d)
    trend_path = ms_pool_file_path(cfg, "trend", trend_day or d)
    # 有 active generation 时，generation envelope 是 canonical 的同代读面。
    # 不能再从固定文件名读取旧代：文件写入与 SQLite 指针之间存在崩溃窗口，
    # 直接读 canonical 会把新 DB/旧 JSON（或反之）拼成混代结果。
    rows: list[dict[str, Any]]
    meta: dict[str, Any]
    active_loaded = False
    try:
        from my_trader_pkg.intel.store import IntelStore

        with IntelStore.open_read_only(cfg.db_path) as store:
            active = store.ms_active_generation(d)
            if active is not None:
                active_loaded = True
                envelope_path = Path(str(active.get("envelope_relpath") or ""))
                if not envelope_path.is_absolute():
                    # A5-09: 新写入存相对 data 根路径; 旧绝对路径仍原样可用。
                    envelope_path = cfg.data_dir / envelope_path
                rows, meta = _load_json_members(envelope_path, d)
                meta["source_generation"] = int(active.get("generation_id") or 0)
                meta["published_at"] = active.get("activated_at")
                meta["source_path"] = str(envelope_path)
                if not meta["exists"]:
                    meta.update(
                        exists=True, degraded=True, load_error="ms active generation envelope 缺失"
                    )
                if meta.get("load_error") is None:
                    payload = meta.get("payload") or {}
                    metadata = payload.get("metadata") if isinstance(payload, dict) else None
                    try:
                        metadata_generation = (
                            int(metadata.get("generation_id", -1))
                            if isinstance(metadata, dict)
                            else -1
                        )
                    except (TypeError, ValueError):
                        metadata_generation = -1
                    if not isinstance(metadata, dict) or (
                        metadata.get("lane") != "ms"
                        or metadata.get("engine") != "board"
                        or metadata.get("biz_date") != d.isoformat()
                        or metadata_generation != int(active.get("generation_id") or -2)
                        or str(active.get("manifest_hash") or "")
                        != hashlib.sha256(
                            json.dumps(
                                payload,
                                ensure_ascii=False,
                                sort_keys=True,
                                separators=(",", ":"),
                                allow_nan=False,
                            ).encode("utf-8")
                        ).hexdigest()
                    ):
                        rows = []
                        meta.update(
                            degraded=True,
                            load_error="active generation envelope 身份或摘要不匹配",
                        )
    except FileNotFoundError:
        active_loaded = False
    except (OSError, sqlite3.Error, TypeError, ValueError, OverflowError) as exc:
        # 生效版本不可验证时保留降级状态，避免旧文件被当成当前发布。
        active_loaded = True
        rows = []
        meta = {
            "exists": True,
            "empty": True,
            "degraded": True,
            "load_error": f"ms active generation 不可读取: {exc}",
            "source_path": str(cfg.db_path),
        }
    if not active_loaded:
        rows, meta = _load_json_members(primary_path, d)
    if as_of is None and include_historical and not active_loaded and not meta.get("exists"):
        historical = historical_pool_path(primary_path)
        if historical.exists():
            rows, meta = _load_historical_members(historical, d, "ms", cutoff=current_at)
    _project_ms_primary_quality(meta)
    if as_of is None:
        from my_trader_pkg.common.tz_utils import as_cn

        if not meta.get("historical_backfill"):
            _verify_dated_projection(
                meta, d, as_cn(current_at) if current_at else None, payload_hash
            )
            if meta["read_status"] not in {"VALID_EMPTY", "VALID_NONEMPTY", "DEGRADED"}:
                rows = []
        trend_rows, trend_meta = _load_ms_trend_members(cfg, d, current_at=current_at)
    else:
        if not _verify_dated_projection(meta, d, as_of, payload_hash):
            rows = []
        if trend_day is None:
            trend_rows, trend_meta = (
                [],
                {
                    "exists": False,
                    "degraded": False,
                    "read_status": PoolReadStatus.MISSING.value,
                },
            )
        else:
            trend_rows, trend_meta = _load_json_members(trend_path, trend_day)
            if not _verify_dated_projection(trend_meta, trend_day, as_of, payload_hash):
                trend_rows = []
        meta["trend_read_status"] = trend_meta["read_status"]
    from my_trader_pkg.common.tz_utils import as_cn

    cutoff = as_of or current_at
    cutoff = as_cn(cutoff) if cutoff is not None else None
    published = _published_time(meta.get("published_at"))
    # 原件损坏或摘要失败是已观测事实，不能被缺失/未来可得时刻降成 STALE，
    # 也不能以时刻文案覆盖最初的读错；只有产物尚未被判非法时再核发布时点。
    if (
        active_loaded
        and meta.get("read_status") not in {"INVALID", "UNREADABLE"}
        and (published is None or cutoff is not None and published > cutoff)
    ):
        rows = []
        meta.update(
            read_status="INVALID" if published is None else "STALE",
            degraded=True,
            empty=False,
            load_error="MS 生效发布的可得时刻不可验证或超出读取截止",
        )
    from my_trader_pkg.intel.pools_ui_composite import compose_ms, ms_daily_required

    expected_week = _latest_trading_weekly_upstream_day(d)
    trend_rows, trend_meta = _ms_trend_after_input_failure(
        cfg, trend_day or expected_week, cutoff, trend_rows, trend_meta
    )
    source_day = trend_meta.get("source_biz_date")
    selected_trend = date.fromisoformat(source_day) if source_day else trend_day
    if not source_day and trend_meta.get("trend_week_status") == "input_failed":
        selected_trend = None
    return compose_ms(
        rows,
        meta,
        trend_rows,
        trend_meta,
        d,
        trend_day=selected_trend,
        daily_required=ms_daily_required(d, current_at, meta),
        weekly_required=expected_week is not None,
    )


def _horizon_path(cfg: IntelConfig, pool_id: str, d: date) -> Path:
    horizon = pool_id.rsplit(".", 1)[-1]
    return cfg.horizon_pools_dir / f"{horizon}_pool_{d.strftime('%Y%m%d')}.json"


def normalize_code(raw: Any) -> tuple[str, str | None, bool]:
    """返回 (6 位裸码, instrument_id|None, unresolved)."""
    s = str(raw or "").strip().upper()
    if not s:
        return "", None, True
    m = _VENUE_RE.match(s)
    if m:
        return m.group(1), f"{m.group(1)}.{m.group(2)}", False
    bare = s.split(".")[0]
    if not _BARE_RE.fullmatch(bare):
        return "", None, True
    inst = code_to_instrument(bare)
    return bare, inst, inst is None


def content_hash(codes: list[str]) -> str:
    blob = ",".join(sorted({c for c in codes if c}))
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()[:12]


def _mtime_iso(path: Path) -> str | None:
    if not path.exists():
        return None
    from my_trader_pkg.common.tz_utils import CN_TZ

    return datetime.fromtimestamp(path.stat().st_mtime, tz=CN_TZ).isoformat()


def _read_json(path: Path) -> tuple[dict[str, Any] | None, str | None]:
    payload, error, _sha = _read_json_document(path)
    return payload, error


def _read_json_document(path: Path) -> tuple[dict[str, Any] | None, str | None, str | None]:
    """解析与摘要来自同一次字节读取，证明核验不得对路径二读补摘要。"""
    if not path.exists():
        return None, None, None
    try:
        raw = path.read_bytes()
    except OSError as exc:
        return None, str(exc), None
    raw_sha256 = hashlib.sha256(raw).hexdigest()
    try:
        data = json.loads(raw.decode("utf-8"))
    except ValueError as exc:
        return None, str(exc), raw_sha256
    if not isinstance(data, dict):
        return None, "JSON 根必须是对象", raw_sha256
    return data, None, raw_sha256


__all__ = [
    "DEPLOYABLE",
    "HashConflict",
    "POOL_REGISTRY",
    "PoolSpec",
    "PoolUiError",
    "content_hash",
    "get_spec",
    "normalize_code",
]
