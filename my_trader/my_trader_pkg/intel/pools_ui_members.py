"""股票池 UI 成员加载 —— loaders / load_members 分派 / bc 泳道 / st·bc 投影核验.

自 ``pools_ui.py`` 第三刀拆出（P2-17 大文件拆分, 2026-10-24）; 唯一消费入口仍是
``my_trader_pkg.intel.pools_ui`` 薄壳的 re-export, 外部禁止直连本模块.

缝约定: 测试面大量经 ``pools_ui.<name>`` 做 monkeypatch（``now_cn`` /
``load_members`` / ``_st_preopen_result_proof`` 等）。凡属壳内符号, 本模块内调用点
一律写成函数级 ``from my_trader_pkg.intel.pools_ui import <缝>`` —— 调用时取壳属性
现值, 补丁可见; 禁止裸名调用（补丁不可见）, 禁止模块级导入壳（回环）.
"""

from __future__ import annotations

import json
import logging
import os
import subprocess
from datetime import date, datetime
from pathlib import Path
from typing import Any

from my_trader_pkg.common.unknown import is_unknown, strict_bool_or_none
from my_trader_pkg.intel.config import IntelConfig
from my_trader_pkg.intel.historical_pool_artifacts import (
    historical_available_time,
    historical_identity_error,
    historical_pool_path,
)
from my_trader_pkg.intel.pools_ui_cutoff import _NATIVE_POOL_SOURCES, AS_OF_POOLS, read_lt_core
from my_trader_pkg.intel.pools_ui_deploy import _deployed_path, is_d1_consumed
from my_trader_pkg.intel.pools_ui_core_rows import project_core_rows
from my_trader_pkg.intel.pools_ui_historical import (
    _latest_trading_weekly_upstream_day,
    _load_weekly_primary,
    _ms_expected_trend_anchor,
)
from my_trader_pkg.intel.pools_ui_mc import _load_mc_advanced_members, _load_mc_json_members
from my_trader_pkg.intel.pools_ui_mc import _mc_path as _mc_path
from my_trader_pkg.intel.pools_ui_presentation import resident_fields as _resident_fields
from my_trader_pkg.intel.pools_ui_reason import resident_reason_fields
from my_trader_pkg.intel.pools_ui_registry import (
    PoolUiError,
    _DATE_RE as _DATE_RE,
    _horizon_path as _horizon_path,
    _load_ms_scan,
    _matches_dated_digest,
    _mtime_iso,
    _read_json_document,
    _read_native_pool,
    _verify_dated_projection,
    get_spec,
)
from my_trader_pkg.intel.st.ui_projection import load_st_historical_layer
from my_trader_pkg.intel.source_registry import _latest_weekly_upstream_day, business_day

logger = logging.getLogger("intel.pools_ui")


def _observe_only_fields(raw: Any) -> dict[str, Any]:
    """``observe_only`` 只认严格布尔；缺失或类型不符保留未知（None）。

    RD-12：旧实现缺省 False、``"false"`` 强转 True。未知一律按只读研究处理
    （``research_only=True``），不得被读成可执行。
    """
    observe_only = strict_bool_or_none(raw)
    return {"observe_only": observe_only, "research_only": observe_only is not False}


def _open_store_read_only(cfg: IntelConfig) -> Any:
    """GET 读面唯一入库口：只读打开，不建库、不迁移、不切 WAL（RD-02，2026-11-24）。
    库文件缺失抛 ``FileNotFoundError``，调用方须报 MISSING，不得落成「合法空池」。
    """
    from my_trader_pkg.intel.store import IntelStore

    return IntelStore.open_read_only(cfg.db_path)


def _mark_db_missing(meta: dict[str, Any], cfg: IntelConfig) -> None:
    meta.update(
        exists=False,
        empty=False,
        degraded=False,
        read_status="MISSING",
        note="intel_db_missing",
        source_path=str(cfg.db_path),
    )


def _project_json_members(
    entries: list[Any] | tuple[dict[str, Any], ...], payload: dict[str, Any]
) -> list[dict[str, Any]]:
    from my_trader_pkg.intel.pools_ui import _admitted_of, _member_base, review_fields

    rows: list[dict[str, Any]] = []
    for entry in entries:
        if not isinstance(entry, dict):
            continue
        raw_final = entry.get("final")
        final: dict[str, Any] = raw_final if isinstance(raw_final, dict) else {}
        freshness = entry.get("freshness")
        extra = {
            "name": entry.get("name") or "",
            "grade": final.get("grade")
            if final
            else entry.get("event_grade") or entry.get("grade"),
            "admitted": _admitted_of(entry),
            "needs_review": final.get("needs_review") if final else entry.get("needs_review"),
            "veto": final.get("veto") if final else entry.get("veto"),
            "position_cap": final.get("position_cap") if final else entry.get("position_cap"),
            "theme_id": entry.get("theme_id"),
            "primary_grade": entry.get("primary_grade"),
            "rank": entry.get("rank"),
            "pct": entry.get("pct"),
            "entered_at": entry.get("entered_at") or entry.get("generated_at"),
            "exited_at": entry.get("exited_at") or entry.get("exit_at"),
            "freshness": freshness if freshness is not None else final.get("freshness"),
        }
        extra.update(review_fields(entry, payload))
        if not extra.get("source_url") and final.get("source_url"):
            extra["source_url"] = final.get("source_url")
        rows.append(_member_base(entry.get("code"), extra))
    return rows


def _load_json_members(
    path: Path,
    d: date,
    *,
    require_date: bool = True,
    document: tuple[dict[str, Any] | None, str | None, str | None] | None = None,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    from my_trader_pkg.intel.pools_ui import _json_entries

    payload, err, raw_sha256 = document if document is not None else _read_json_document(path)
    # 债-10 (2026-08-29): generated_at 缺失以文件 mtime 兜底时显式标注来源
    generated_in_payload = payload.get("generated_at") if payload else None
    meta: dict[str, Any] = {
        "exists": path.exists(),
        "empty": True,
        "generated_at": generated_in_payload or _mtime_iso(path),
        "generated_at_source": "payload" if generated_in_payload else "mtime_fallback",
        "load_error": err,
        "degraded": bool(payload and payload.get("degraded")),
        "source_path": str(path),
        "payload": payload,
        "raw_sha256": raw_sha256,
        "scan_id": payload.get("scan_id") if payload else None,
    }
    if err:
        meta["degraded"] = True
        return [], meta
    if payload is None:
        return [], meta
    if require_date and payload.get("date") not in (d.isoformat(), d.strftime("%Y%m%d")):
        meta["degraded"] = True
        meta["note"] = "stale"
        return [], meta
    if not meta["generated_at"]:
        meta["generated_at"] = (
            payload.get("generated_at") or payload.get("scan_at") or _mtime_iso(path)
        )
    rows = _project_json_members(_json_entries(payload), payload)
    meta["empty"] = len(rows) == 0
    return rows, meta


_MS_TREND_PREFIX = "ms_trend_"


def _load_ms_trend_members(
    cfg: IntelConfig, d: date, *, current_at: datetime | None = None
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """按最近可用周批展示；错过期望周批的旧成员带来源日期和降级标记。"""
    from my_trader_pkg.common.tz_utils import as_cn
    from my_trader_pkg.intel.ms.pools import payload_hash

    current_at = as_cn(current_at) if current_at is not None else None
    empty_meta: dict[str, Any] = {
        "exists": False,
        "empty": True,
        "generated_at": None,
        "load_error": None,
        "degraded": False,
        "source_path": "",
        "note": "no_trend_snapshot_yet",
    }
    if not cfg.ms_dir.exists():
        return [], empty_meta
    cands: list[tuple[date, Path]] = []
    for p in cfg.ms_dir.glob(f"{_MS_TREND_PREFIX}*.json"):
        ds = p.stem[len(_MS_TREND_PREFIX) :]
        if not _DATE_RE.fullmatch(ds):
            continue
        try:
            # 文件名 8 位数字 → 纯日历日 (PIT 比较为日历语义, 无时区/瞬时含义)
            file_date = date(int(ds[:4]), int(ds[4:6]), int(ds[6:8]))
        except ValueError:
            logger.debug("ms_trend 文件名日期非法, 跳过 %s", p.name)
            continue
        if file_date <= d and file_date == _latest_weekly_upstream_day(file_date):
            cands.append((file_date, p))
    if not cands:
        return [], empty_meta
    cands.sort(key=lambda it: it[0], reverse=True)
    calendar_anchor = _latest_trading_weekly_upstream_day(d)
    scheduled_anchor = _ms_expected_trend_anchor(calendar_anchor, current_at)
    if is_unknown(scheduled_anchor):
        expected = None
        empty_meta.update(degraded=True, trend_schedule_error=scheduled_anchor.reason)
    else:
        expected = scheduled_anchor
    unreadable = 0
    failures: list[dict[str, Any]] = []
    for file_date, path in cands:
        if calendar_anchor is not None and file_date > calendar_anchor:
            unreadable += 1
            continue
        rows, meta = _load_json_members(path, file_date)
        if current_at is not None and file_date == d and expected != file_date:
            available = historical_available_time((meta.get("payload") or {}).get("generated_at"))
            if not is_unknown(available) and available > current_at:
                # 本槽尚未应有且尚不可得的周件不属于本次候选集。
                continue
        _verify_dated_projection(meta, file_date, current_at, payload_hash)
        if meta["read_status"] not in {"VALID_EMPTY", "VALID_NONEMPTY", "DEGRADED"}:
            logger.warning(
                "ms_trend 快照不可用, 继续往前找: %s (%s)",
                path.name,
                meta.get("load_error") or "stale",
            )
            unreadable += 1
            failures.append(
                {
                    "source_date": file_date.isoformat(),
                    "sha256": meta.get("raw_sha256"),
                    "status": meta["read_status"],
                    "reason": meta.get("load_error") or meta.get("note"),
                }
            )
            continue
        if current_at is not None and file_date == d:
            published = historical_available_time((meta.get("payload") or {}).get("generated_at"))
            if is_unknown(published):
                logger.warning("ms_trend 快照 %s 的%s", path.name, published.reason)
                unreadable += 1
                continue
            if published > current_at:
                continue
            expected = file_date
        status = "unknown" if expected is None else "current" if file_date == expected else "stale"
        meta.update(
            source_biz_date=file_date.isoformat(),
            expected_trend_source_date=expected.isoformat() if expected is not None else None,
            trend_week_status=status,
        )
        if "trend_schedule_error" in empty_meta:
            meta["trend_schedule_error"] = empty_meta["trend_schedule_error"]
        if unreadable:
            meta.update(
                degraded=True,
                read_status="DEGRADED",
                note="trend_snapshot_fallback",
                trend_failures=failures,
            )
        elif status != "current":
            meta.update(
                degraded=True,
                read_status="STALE" if status == "stale" else "DEGRADED",
                note=f"trend_snapshot_{status}",
            )
        return rows, meta
    if not unreadable:
        return [], empty_meta
    empty_meta["exists"] = True
    empty_meta["degraded"] = True
    empty_meta.update(
        note="trend_snapshot_unreadable",
        expected_trend_source_date=expected.isoformat() if expected is not None else None,
        trend_week_status="unreadable",
        read_status="STALE"
        if failures and all(item["status"] == "STALE" for item in failures)
        else "INVALID",
        trend_failures=failures,
    )
    return [], empty_meta


def _load_primary(cfg: IntelConfig, d: date) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    from my_trader_pkg.intel.pools_ui import _member_base, now_cn

    path = cfg.db_path
    meta: dict[str, Any] = {
        "exists": path.exists(),
        "empty": True,
        "generated_at": None,
        "load_error": None,
        "degraded": False,
        "source_path": str(path),
    }
    if not path.is_file():
        _mark_db_missing(meta, cfg)
        return [], meta
    try:
        with _open_store_read_only(cfg) as store:
            today = business_day(now=now_cn())
            if d == today:
                entries = store.load_active_pool()
                rows = [
                    _member_base(
                        e.code,
                        {
                            "name": e.name,
                            "grade": e.event_grade,
                            "theme_id": e.theme_id,
                            "needs_review": e.needs_review,
                            "freshness": e.freshness,
                            "reason_summary": e.reason_summary,
                            "source_url": e.source_url,
                            "entered_at": e.entered_at,
                            "four_q": e.four_q,
                            "composite": e.composite,
                        },
                    )
                    for e in entries
                ]
            else:
                payloads = store.snapshot_payloads(d)
                meta["exists"] = bool(payloads)
                rows = [
                    _member_base(
                        p.get("code"),
                        {
                            "name": p.get("name") or "",
                            "grade": p.get("event_grade"),
                            "theme_id": p.get("theme_id"),
                            "needs_review": p.get("needs_review"),
                            "freshness": p.get("freshness"),
                            "reason_summary": p.get("reason_summary"),
                            "source_url": p.get("source_url"),
                            "entered_at": p.get("entered_at"),
                            "four_q": p.get("four_q") or p.get("four_q_json") or {},
                            "composite": p.get("composite"),
                        },
                    )
                    for p in payloads
                    if p.get("code")
                ]
    except Exception as exc:
        logger.warning("primary 加载失败: %s", exc)
        meta["load_error"] = str(exc)
        meta["degraded"] = True
        return [], meta
    meta["empty"] = len(rows) == 0
    # R2-B5 (B5b-F4): SLA 时刻优先取当日池快照 as_of —— sqlite 源用整库 mtime
    # 会被 09:15 watch 快照/15:45 池快照/live_scan 等任意后写翻成「迟到」;
    # 无快照日回退 mtime 并标注近似口径
    try:
        from my_trader_pkg.intel.store import read_only_rows as _ror

        _snap = _ror(
            path,
            "SELECT MAX(as_of) m FROM snapshot_seals WHERE kind='pool' AND biz_date=? "
            "AND state='sealed' AND provenance='sealed'",
            (d.isoformat(),),
        )
        if _snap and _snap[0]["m"]:
            meta["generated_at"] = f"{d.isoformat()}T{_snap[0]['m']}:00"
            meta["generated_at_source"] = "pool_snapshots"
        else:
            meta["generated_at"] = _mtime_iso(path)
            meta["generated_at_source"] = "db_mtime_approx"
    except Exception:
        meta["generated_at"] = _mtime_iso(path)
        meta["generated_at_source"] = "db_mtime_approx"
    return rows, meta


def _ebb_path(cfg: IntelConfig, pool_id: str, d: date) -> Path:
    ds = d.strftime("%Y%m%d")
    if pool_id == "ebb.primary":
        # 债-05: ebb 自产初级池 = ebb_primary_pool_* (与 intel 主链投影
        # data/intel/primary_pool/primary_pool_* 及 mc primary_* 消歧).
        return cfg.ebb_dir / f"ebb_primary_pool_{ds}.json"
    if pool_id == "ebb.mid":
        return cfg.ebb_dir / f"mid_pool_{ds}.json"
    raise PoolUiError(f"非 EBB 池: {pool_id}")


def load_members(
    pool_id: str,
    d: date,
    *,
    cfg: IntelConfig | None = None,
    as_of: datetime | None = None,
    include_historical: bool = True,
    current_at: datetime | None = None,
) -> dict[str, Any]:
    """带日期的研究视图可展示验证后的补件，当前视图显式关闭补件回退。"""
    from my_trader_pkg.intel.pools_ui import (
        _decorate_deployed_meta,
        _identity,
        _member_base,
        _read_json,
        now_cn,
    )

    spec = get_spec(pool_id)
    if as_of is not None and pool_id not in AS_OF_POOLS:
        raise PoolUiError("该股票池不支持按时点读取")
    cfg = cfg or IntelConfig.from_env()
    rows: list[dict[str, Any]] = []
    meta: dict[str, Any] = {
        "exists": False,
        "empty": True,
        "generated_at": None,
        "load_error": None,
        "degraded": False,
        "source_path": "",
        "note": None,
    }
    if (
        spec.source_kind in {"lt", "mt"}
        and spec.layer in {"watch", "core"}
        and d != now_cn().date()
    ):
        # 常驻表仅保留当前状态，不能按请求日冒充历史 PIT 快照。
        # bc.watch 不在此列: 条目自带 entered_at/exited_at, 由加载器按 PIT 口径
        # 重建历史日视图 (pools_ui_bc_watch.load_bc_watch_members), 池子开始前
        # 仍诚实报 historical_snapshot_unavailable。
        meta.update(
            degraded=True,
            load_error="historical_snapshot_unavailable",
            note="该池仅支持当前快照，所选日期的历史快照不可用",
        )
        return {
            "spec": spec,
            "members": [],
            "node": _identity(spec, d, rows=[], meta=meta, codes=[]),
            "meta": meta,
        }
    if spec.source_kind == "sqlite":
        rows, meta = _load_primary(cfg, d)
    elif spec.source_kind == "frontend":
        meta.update(
            {
                "exists": True,
                "empty": True,
                "source_path": "localStorage:hx-watchlist-order-v1",
                "note": "watchlist_is_local",
                "engine_watched_note": "引擎订阅为运行期缓存，不在此展示",
            }
        )
    elif pool_id in _NATIVE_POOL_SOURCES:
        entries, meta = _read_native_pool(pool_id, d, cfg.data_dir, as_of=as_of or now_cn())
        rows = _project_json_members(entries, meta["payload"])
        if pool_id == "paper.universe":
            for row in rows:
                row["source"] = meta["source_id"]
    elif spec.source_kind == "deployed":
        path = _deployed_path(cfg, d)
        payload, err = _read_json(path)
        meta.update(
            {
                "exists": path.exists(),
                "load_error": err,
                "source_path": str(path),
                # 债-10: write_deployed 恒写 deployed_at, 唯一写入口即本文件 ——
                # 缺字段只可能是历史遗留文件, mtime 不是部署时刻, 兜底会撒谎;
                # 诚实缺失处理 (None) 代替 mtime 兜底.
                "generated_at": (payload or {}).get("deployed_at"),
                "degraded": bool(err),
                "payload": payload,
            }
        )
        if payload and not err:
            raw_codes = payload.get("codes")
            codes_list: list[Any] = raw_codes if isinstance(raw_codes, list) else []
            rows = [
                _member_base(
                    c,
                    {
                        "source_pool_id": payload.get("source_pool_id"),
                        "version": payload.get("version"),
                    },
                )
                for c in codes_list
            ]
            meta["empty"] = len(rows) == 0
            meta["version"] = payload.get("version")
            meta["source_family"] = payload.get("source_family")
            meta["source_pool_id"] = payload.get("source_pool_id")
            meta["d1_consumed"] = bool(payload.get("d1_consumed")) or is_d1_consumed(d, cfg=cfg)
            meta["status"] = payload.get("status") or "active"
            meta["operator"] = payload.get("operator")
            meta["reviewed_by"] = payload.get("reviewed_by")
        _decorate_deployed_meta(meta, d, cfg)
    elif pool_id == "mc.advanced":
        rows, meta = _load_mc_advanced_members(d)
    elif spec.source_kind == "mc":
        rows, meta = _load_mc_json_members(pool_id, d, now_cn())
    elif spec.source_kind == "ebb":
        rows, meta = _load_json_members(_ebb_path(cfg, pool_id, d), d)
    elif pool_id == "chain.mid":
        rows, meta = _load_json_members(
            cfg.mid_pool_dir / f"mid_pool_{d.strftime('%Y%m%d')}.json", d
        )
    elif spec.source_kind == "obs":
        # 观察池 = themes.status='observed' (SPEC G1 SQLite 权威); 数据目录
        # 缺失/库损坏与旧 JSON 分支同语义: 空列表 + degraded 留痕, 不炸目录页
        themes = []
        load_error = ""
        db_readable = False
        db_missing = not cfg.db_path.is_file()
        if not db_missing:
            try:
                with _open_store_read_only(cfg) as st:
                    themes = st.observed_themes()
                db_readable = True
            except Exception as e:  # 库损坏: 降级空 (目录页可看其余池)
                load_error = str(e)[:120]
        meta.update(
            {
                # exists 按库可读判定：合法空观察池是有效空结论，不是“缺失”；
                # 坏库由 load_error 说明不可读，SLA 先判 load_error 再判 exists。
                "exists": db_readable,
                "load_error": load_error,
                "source_path": str(cfg.db_path),
                "generated_at": "",
                "degraded": bool(load_error),
            }
        )
        for raw_theme in themes:
            theme: Any = raw_theme
            if not isinstance(theme, dict):
                continue
            for node in theme.get("nodes") or []:
                if not isinstance(node, dict):
                    continue
                rows.append(
                    _member_base(
                        node.get("code") or node.get("instrument_id"),
                        {
                            "name": node.get("name") or "",
                            "theme_id": theme.get("theme_id"),
                            "theme_name": theme.get("name"),
                        },
                    )
                )
        meta["empty"] = len(rows) == 0
        if db_missing:
            _mark_db_missing(meta, cfg)
    elif spec.source_kind == "universes":
        try:
            from my_trader_pkg.market.universes import list_predefined_universes

            items = list_predefined_universes()
        except Exception as exc:
            meta["load_error"] = str(exc)
            meta["degraded"] = True
            items = []
        meta["exists"] = True
        meta["source_path"] = "universes.list_predefined_universes"
        for raw_item in items:
            item: Any = raw_item
            if not isinstance(item, dict):
                continue
            rows.append(
                {
                    "code": "",
                    "instrument_id": None,
                    "unresolved": False,
                    "name": item.get("id") or item.get("name") or "",
                    "universe_id": item.get("id"),
                    "is_mock": item.get("is_mock"),
                    "tradability": {"state": "unknown", "label": "未知", "reasons": ["研究工具"]},
                }
            )
        meta["empty"] = len(rows) == 0
    elif spec.pool_id == "lt.core":
        # RD-10：lt.core 权威固定为发布快照（与 paper 消费同源）。默认视图、显式日期
        # 与目录三条入口同读，不再随入口或时钟切到会被常驻表覆盖的另一份事实。
        entries, meta = read_lt_core(cfg, d, as_of or now_cn())
        rows = _project_json_members(entries, meta["payload"])
    elif spec.source_kind == "lt":
        # 长线池 (SPEC 20260908): primary 日文件 / watch 常驻条目
        if spec.layer == "primary":
            rows, meta = _load_weekly_primary(
                cfg, d, "lt", include_historical=include_historical, cutoff=as_of
            )
        else:
            meta = {
                "exists": True,
                "empty": True,
                "generated_at": "",
                "degraded": False,
                "source_path": str(cfg.db_path),
            }
            try:
                with _open_store_read_only(cfg) as st:
                    for entry in st.lt_pool_entries(layer=spec.layer, active_only=True):
                        rows.append(
                            _member_base(
                                entry["code"],
                                {
                                    "entered_at": entry.get("entered_at"),
                                    **_resident_fields(entry, "lt"),
                                },
                            )
                        )
            except FileNotFoundError:
                _mark_db_missing(meta, cfg)
            except Exception as exc:
                meta["load_error"] = str(exc)[:120]
                meta["degraded"] = True
            meta["empty"] = meta["exists"] is not False and not rows
    elif spec.source_kind == "mt":
        # 中线池 (SPEC 20260908): primary (mt.scan) 日文件 / watch+core
        # SQLite 常驻条目; catalyst 为支撑数据非池 (P3 接线催化剂日历)
        if spec.layer == "primary":
            rows, meta = _load_weekly_primary(
                cfg, d, "mt", include_historical=include_historical, cutoff=as_of
            )
        elif spec.layer in ("watch", "core"):
            meta = {
                "exists": True,
                "empty": True,
                "generated_at": "",
                "degraded": False,
                "source_path": str(cfg.db_path),
            }
            try:
                with _open_store_read_only(cfg) as st:
                    # 循环变量命名避开 mypy 的 except 变量删除域 (e 为上方 except 绑定名)
                    for entry in st.mt_pool_entries(layer=spec.layer, active_only=True):
                        rows.append(
                            _member_base(
                                entry["code"],
                                {
                                    "entry_price": entry.get("entry_price"),
                                    "entered_at": entry.get("entered_at"),
                                    **_resident_fields(entry, "mt"),
                                },
                            )
                        )
            except FileNotFoundError:
                _mark_db_missing(meta, cfg)
            except Exception as exc:
                meta["load_error"] = str(exc)[:120]
                meta["degraded"] = True
            meta["empty"] = meta["exists"] is not False and not rows
            if spec.layer == "core" and d == now_cn().date():
                rows, meta = project_core_rows(
                    "mt_core", d, cfg, now_cn(), rows, meta, _member_base, _observe_only_fields
                )
        else:
            # mt.catalyst: 支撑数据非池 (催化剂日历, P3 接线), 诚实空
            meta.update(
                {
                    "exists": True,
                    "empty": True,
                    "source_path": str(cfg.db_path),
                    "note": "catalyst_support_data_not_pool",
                }
            )
    elif spec.source_kind == "ms":
        # 中短线池 (SPEC 20260909): primary (ms.scan) 日文件 / watch+core
        # SQLite 常驻条目 (P2+ 消费, P1 骨架诚实空)
        if spec.layer == "primary":
            rows, meta = _load_ms_scan(
                cfg, d, include_historical=include_historical, current_at=current_at
            )
        elif d != now_cn().date():
            # 常驻表不保存历史成员版本，禁止把今天的成员伪装为指定日期快照。
            meta = {
                "exists": False,
                "empty": True,
                "degraded": True,
                "source_path": str(cfg.db_path),
                "note": "historical_snapshot_unavailable",
            }
        else:
            meta = {
                "exists": True,
                "empty": True,
                "generated_at": "",
                "degraded": False,
                "source_path": str(cfg.db_path),
            }
            try:
                with _open_store_read_only(cfg) as st:
                    for entry in st.ms_pool_entries(layer=spec.layer, active_only=True):
                        rows.append(
                            _member_base(
                                entry["code"],
                                {
                                    "entry_price": entry.get("entry_price"),
                                    "entered_at": entry.get("entered_at"),
                                    "position_cap": (entry.get("payload") or {}).get(
                                        "position_cap"
                                    ),
                                    **_resident_fields(entry, "ms"),
                                },
                            )
                        )
            except FileNotFoundError:
                _mark_db_missing(meta, cfg)
            except Exception as exc:
                meta["load_error"] = str(exc)[:120]
                meta["degraded"] = True
            meta["empty"] = meta["exists"] is not False and not rows
    elif spec.source_kind == "st":
        # 短线池：扫描日文件与 watch/core 常驻条目。
        from my_trader_pkg.intel.st import historical_artifacts as st_hist

        if spec.layer == "primary":
            # 规范文件优先；缺日/失败标记才回退显式历史回补产物（C1-a，2026-11-18）
            from my_trader_pkg.intel.st.pool_artifacts import st_pool_file_path

            path = st_pool_file_path(cfg, "st.scan", d)
            rows, meta = _load_json_members(path, d)
            if include_historical and (
                not meta["exists"] or st_hist.is_failure_marker(meta.get("payload"))
            ):
                historical = st_hist.st_historical_pool_file_path(cfg, d)
                if historical.exists():
                    rows, meta = _load_json_members(historical, d)
            if not _st_projection_matches(cfg, d, meta, cutoff=as_of):
                rows = []
        elif spec.layer in ("watch", "core"):
            if d != (cutoff := now_cn()).date():
                # 常驻表无历史版本：按日文件读（生产优先，缺席才读事后补评），都无则 unavailable。
                rows, meta = load_st_historical_layer(
                    cfg,
                    d,
                    spec.layer,
                    include_posthoc=include_historical,
                    load_json_members=_load_json_members,
                    project_members=_project_json_members,
                    as_of=cutoff,
                )
            else:
                meta = {
                    "exists": True,
                    "empty": True,
                    "generated_at": "",
                    "degraded": False,
                    "source_path": str(cfg.db_path),
                }
                try:
                    with _open_store_read_only(cfg) as st:
                        for entry in st.st_pool_entries(layer=spec.layer, active_only=True):
                            # B06 审计 A-B06-1: 行必须带准入与仓位语义 —— 旧映射只透传
                            # hypothesis_id/next_review/entry_ref, ① admitted_n 回退成
                            # 人数把零仓建议 (cap_pct=0) 计为「已准入」, 与产出文件
                            # final.admitted=cap_pct>0 (portfolio) / watch 的
                            # review_fit is True (review) 权威口径分叉; ② 入池日
                            # (T+1 时钟锚) / 分型 / 第一签在 UI 全缺 (对照 ms 分支
                            # 已映射 observe_only/entered_at/position_cap)。
                            payload = entry.get("payload") or {}
                            cap_pct = payload.get("cap_pct")
                            extra: dict[str, Any] = {
                                "hypothesis_id": entry.get("hypothesis_id"),
                                "next_review": entry.get("next_review"),
                                "entry_ref": entry.get("entry_ref"),
                                "entered_at": entry.get("entered_at"),
                                "entered_ts": entry.get("entered_ts"),
                                "exited_at": entry.get("exited_at"),
                                "exit_reason": entry.get("exit_reason"),
                                "play_type": payload.get("play_type"),
                                "review_fit": payload.get("review_fit"),
                                "total_score": payload.get("total_score"),
                                **_observe_only_fields(payload.get("observe_only")),
                                "reviewed_at": payload.get("reviewed_at"),
                                "needs_review": True,
                            }
                            if spec.layer == "core":
                                extra["cap_pct"] = cap_pct
                                extra["position_cap"] = (
                                    f"{float(cap_pct):.1f}%"
                                    if isinstance(cap_pct, (int, float))
                                    else None
                                )
                                extra["env_stage"] = payload.get("env_stage")
                                extra["admitted"] = (
                                    isinstance(cap_pct, (int, float)) and float(cap_pct) > 0
                                )
                            else:
                                extra["admitted"] = payload.get("review_fit") is True
                            extra.update(resident_reason_fields("st", entry))
                            rows.append(_member_base(entry["code"], extra))
                except FileNotFoundError:
                    _mark_db_missing(meta, cfg)
                except Exception as exc:
                    meta["load_error"] = str(exc)[:120]
                    meta["degraded"] = True
                meta["empty"] = meta["exists"] is not False and not rows
                if spec.layer == "core":
                    # RD-N04：发布快照是核心成员权威，常驻表缺发布证据只作旁证。
                    rows, meta = project_core_rows(
                        "st_core", d, cfg, cutoff, rows, meta, _member_base, _observe_only_fields
                    )
    elif spec.source_kind == "bc":
        # 爱在冰川特色池 (SPEC 20260912 §7.1): 与 st 同构, 仅泳道目录不同 ——
        # bc_primary 日文件与 st_primary 同一份 JSON / entries / final.admitted
        # 形状, 读取一律复用 _load_json_members (不另造第三份实现); P1 只有
        # primary 层 (watch/core P4 才建), 故无 watch/core 分支.
        rows, meta = _load_bc_primary(cfg, d, include_historical=include_historical)
        # 投影版本核验（镜像 st 同款，2026-09-13 深检补能力对称）：日文件须对应库中
        # 同一次扫描（bc_env.payload.scan_id），失配 fail-closed 拒读旧准入
        if not _bc_projection_matches(cfg, d, meta):
            rows = []
    elif spec.source_kind in {"bc_watch", "bc_review"}:
        # bc 深度研究观察池 (SPEC 20261130 §11.2): 当日 = active 条目; 历史日按
        # entered_at/exited_at 重建 PIT 视图 (池子开始前仍诚实不可用); 无库/空表
        # 一律诚实空集 (加载器内处理).
        from my_trader_pkg.intel.pools_ui_bc_watch import load_bc_watch_members

        rows, meta = load_bc_watch_members(cfg, d, spec.layer)  # layer=review 转清单读取
    else:
        raise PoolUiError(f"未实现的 source_kind: {spec.source_kind}")
    # 展示层补全（分级 / 准入）：只填空值，不参与准入判定、不写盘、不改部署默认
    # 名单；既有字母评级与显式 admitted 原值优先（2026-12-08 三列完整性要求）。
    from my_trader_pkg.intel.pools_ui_presentation import project_member_fields

    project_member_fields(rows, spec, d, cfg=cfg)

    codes = [str(r.get("code") or "") for r in rows if r.get("code")]
    node = _identity(spec, d, rows=rows, meta=meta, codes=codes)
    return {"spec": spec, "members": rows, "node": node, "meta": meta}


_BC_FUSING_NORMAL = "normal"
# 熔断角标标记 (node.note): 前端按此常量字符串出「熔断」角标 ——
# 与既有的 ``st_snapshot_mismatch`` 同套路 (note 承载机器可判标记, 前端按值分支)
BC_FUSING_NOTE = "bc_fusing_degraded"
BC_HISTORICAL_NOTE = "bc_historical_backfill"  # 历史回补只读标记（规范文件永不被冒名）


def bc_historical_pool_file_path(cfg: IntelConfig, d: date) -> Path:
    """历史回补产物路径：与规范文件同目录不同名，UI 仅在规范文件缺席时只读回退。"""
    canonical = bc_pool_file_path(cfg, d)
    return historical_pool_path(canonical)


def _bc_historical_usable(d: date, meta: dict[str, Any]) -> bool:
    return historical_identity_error("bc", d, meta.get("payload")) is None


def bc_pool_file_path(cfg: IntelConfig, d: date) -> Path:
    """bc 泳道初筛日文件路径 —— 转交泳道模块唯一权威 (禁散落拼路径).

    路径定义权在 ``intel/bc/pools.py::bc_pool_file_path`` (生产者落盘与 UI 读取
    必须同源); 本函数只是给 UI/测试的稳定入口, 不自行拼路径.
    """
    from my_trader_pkg.intel.bc.pools import bc_pool_file_path as _producer_path

    return _producer_path(cfg, "bc.scan", d)


def _decorate_bc_env(meta: dict[str, Any]) -> None:
    """把 bc_primary 载荷内的 ``env`` 块透出到 node (SPEC §7.1: 环境条 + 熔断角标).

    落点选择 (不新增 node 字段, 复用既有 note 类字段 —— 与前端
    ``st_snapshot_mismatch`` 按 note 值分支的既有先例同构):
    - 熔断态 ``fusing_state != normal`` → ``note`` 标记 ``bc_fusing_degraded``,
      前端据此出「熔断」角标;
    - 环境档位/系数/冰点连击 → ``engine_watched_note`` 承载一行环境文本,
      前端在泳道横幅条上追加显示 (环境条).

    载荷缺 ``env`` 块 / 字段类型异常一律静默不标注 (宁缺勿编造); 既有 note
    (``stale`` / ``historical_snapshot_unavailable`` 等) 不被覆盖.
    """
    payload = meta.get("payload")
    env = payload.get("env") if isinstance(payload, dict) else None
    if not isinstance(env, dict):
        return
    fusing = str(env.get("fusing_state") or "").strip()
    bits: list[str] = []
    stage = str(env.get("stage") or "").strip()
    if stage:
        bits.append(f"环境 {stage}")
    coeff = env.get("env_coeff")
    if isinstance(coeff, (int, float)) and not isinstance(coeff, bool):
        bits.append(f"系数 {float(coeff):g}")
    ice_streak = env.get("ice_streak")
    if isinstance(ice_streak, (int, float)) and not isinstance(ice_streak, bool) and ice_streak > 0:
        bits.append(f"冰点连击 {int(ice_streak)}")
    if fusing and fusing != _BC_FUSING_NORMAL:
        bits.append(f"熔断 {fusing}")
        if not meta.get("note"):
            meta["note"] = BC_FUSING_NOTE
    if bits and not meta.get("engine_watched_note"):
        meta["engine_watched_note"] = " · ".join(bits)


def _load_bc_primary(
    cfg: IntelConfig, d: date, *, include_historical: bool = True
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """读取 bc 泳道初筛日文件 (与 st 同构, 仅泳道目录不同).

    成员行与目录计数共用本函数 (成员页 ``load_members`` 与目录 ``_extract_codes``),
    载荷解析复用共享的 ``_load_json_members``; 额外把 bc_env 透出到 meta (见 ``_decorate_bc_env``).
    **历史回补只读回退**：规范当日文件存在时**永不**读历史文件；缺席时才读
    ``bc_primary_YYYYMMDD.historical.json``，并通过 ``_bc_historical_usable``
    身份校验，不通过 → ``bc_historical_unverified`` + 不展示任何行（fail-closed）。
    """
    rows, meta = _load_json_members(bc_pool_file_path(cfg, d), d)
    payload = meta.get("payload") or {}
    reasons: Any = payload.get("degrade_reasons")
    has_reasons = isinstance(reasons, list) and bool(reasons)
    has_reasons = has_reasons and all(isinstance(r, str) and r.strip() for r in reasons)
    if payload.get("degraded") is True and has_reasons:
        meta["degrade_reasons"] = reasons  # 当日产出与历史回补共用同一原因投影
    if include_historical and not meta.get("exists"):
        historical_path = bc_historical_pool_file_path(cfg, d)
        hrows, hmeta = _load_json_members(historical_path, d)
        if hmeta.get("exists"):
            if not hmeta.get("load_error") and _bc_historical_usable(d, hmeta):
                payload = hmeta.get("payload") or {}
                hmeta.update(
                    historical_backfill=True,
                    execution_blocked=bool(payload.get("execution_blocked")),
                    promotion_eligible=payload.get("promotion_eligible"),
                    run_id=payload.get("run_id"),
                    source_pack=payload.get("source_pack"),
                    historical_available_at=payload.get("historical_available_at"),
                    note=BC_HISTORICAL_NOTE,
                )
                reasons = payload.get("degrade_reasons")
                if (
                    payload.get("degraded") is True
                    and isinstance(reasons, list)
                    and all(isinstance(reason, str) and reason.strip() for reason in reasons)
                ):
                    hmeta["degrade_reasons"] = reasons
                rows, meta = hrows, hmeta
            else:
                rows, meta = [], hmeta
                meta.update(note="bc_historical_unverified", degraded=True, empty=True)
    _decorate_bc_env(meta)
    return rows, meta


def _st_projection_matches(
    cfg: IntelConfig, d: date, meta: dict[str, Any], *, cutoff: datetime | None = None
) -> bool:
    from my_trader_pkg.intel.pools_ui_st import st_projection_matches

    return st_projection_matches(cfg, d, meta, cutoff=cutoff)


def _st_preopen_result_proof(meta: dict[str, Any]) -> dict[str, Any] | None:
    """ST 预开证明由已退役的控制面生成，当前单机模式不提供。"""
    del meta
    return None


def _bc_projection_matches(cfg: IntelConfig, d: date, meta: dict[str, Any]) -> bool:
    """bc 日文件必须对应库中同一次扫描（镜像 ``_st_projection_matches``，2026-09-13 深检补）。

    库内锚点 = ``bc_env.payload.scan_id``（写侧与日文件同源，见 ``bc/pools.py``）；
    失配 = fail-closed 拒读（``note=bc_snapshot_mismatch`` + degraded），避免把
    「上一次扫描的旧准入」当成当日结论展示。
    """
    if not meta.get("exists"):
        return True
    if meta.get("historical_backfill") is True:
        if _bc_historical_usable(d, meta):
            return True
        meta.update(note="bc_historical_unverified", degraded=True, empty=True)
        return False
    from my_trader_pkg.intel.bc.pools import payload_hash
    from my_trader_pkg.intel.store import IntelStore

    raw_payload = meta.get("payload")
    payload = raw_payload if isinstance(raw_payload, dict) else {}
    entries = payload.get("entries")
    if not isinstance(entries, list) or not _matches_dated_digest(
        entries, payload.get("payload_hash"), payload_hash
    ):
        meta.update(note="bc_payload_hash_mismatch", degraded=True, empty=True)
        return False
    try:
        if cfg.db_path.is_file():
            with IntelStore.open_read_only(cfg.db_path) as store:
                env = store.bc_env_by_date(d)
            if (
                env
                and isinstance(env.get("payload"), dict)
                and meta.get("scan_id")
                and env["payload"].get("scan_id") == meta["scan_id"]
            ):
                return True
    except Exception as exc:
        logger.warning("bc 池投影版本核验失败: %r", exc)
    if not meta.get("load_error"):
        meta["note"] = "bc_snapshot_mismatch"
    meta.update(degraded=True, empty=True)
    return False
