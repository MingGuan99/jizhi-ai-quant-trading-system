"""股票池 UI 目录身份与读取净化基础 —— catalog 节点 / SLA / 评审字段投影.

自 ``pools_ui.py`` 第四刀拆出（P2-17 大文件拆分终态, 2026-10-24）; 唯一消费入口仍是
``my_trader_pkg.intel.pools_ui`` 薄壳的 re-export, 外部禁止直连本模块.

缝约定: 测试面大量经 ``pools_ui.<name>`` 做 monkeypatch（``now_cn`` /
``load_members`` 等）。凡属壳内符号, 本模块内调用点一律写成函数级
``from my_trader_pkg.intel.pools_ui import <缝>`` —— 调用时取壳属性现值, 补丁可见;
禁止裸名调用（补丁不可见）, 禁止模块级导入壳（回环）.
"""

from __future__ import annotations

import logging
from datetime import date, datetime, time
from pathlib import Path
from typing import Any

from my_trader_pkg.common.unknown import strict_bool_or_none
from my_trader_pkg.intel.config import IntelConfig
from my_trader_pkg.intel.ms.ui_quality import MS_META_KEYS
from my_trader_pkg.intel.pools_ui_cutoff import AS_OF_POOLS, cutoff_for
from my_trader_pkg.intel.pools_ui_deploy import (
    _deployed_path,
    is_d1_consumed,
    list_deployed_archives,
)
from my_trader_pkg.intel.pools_ui_historical import (
    _latest_trading_weekly_upstream_day,
    _load_weekly_primary,
)
from my_trader_pkg.intel.pools_ui_mc import (
    _load_mc_advanced_members,
    _mc_path,
    _mc_series_document,
)
from my_trader_pkg.intel.pools_ui_members import (
    _bc_projection_matches,
    _ebb_path,
    _load_bc_primary,
    _load_ms_scan,
    _load_primary,
    _project_json_members,
    _st_projection_matches,
)
from my_trader_pkg.intel.pools_ui_bc_watch import BC_NODE_META_KEYS, annotate_bc_scan_carry
from my_trader_pkg.intel import pools_ui_presentation as presentation
from my_trader_pkg.intel.pools_ui_financial import financial_display
from my_trader_pkg.intel.pools_ui_registry import (
    LANES,
    POOL_REGISTRY,
    PoolSpec,
    PoolUiError,
    _DATE_RE,
    _NATIVE_POOL_SOURCES,
    _mtime_iso,
    _read_mt_preopen,
    _read_native_pool,
    _read_json,
    _read_json_document,
    _verify_dated_projection,
    content_hash,
    get_spec,
    normalize_code,
)
from my_trader_pkg.intel.pools_ui_reason import scan_reason
from my_trader_pkg.intel.source_registry import _latest_weekly_upstream_day, business_day

logger = logging.getLogger("intel.pools_ui")


def parse_biz_date(raw: str | None) -> date:
    from my_trader_pkg.intel.pools_ui import now_cn

    text = (raw or "").strip()
    if not text:
        return business_day(now=now_cn())
    if not _DATE_RE.fullmatch(text):
        raise PoolUiError("date 必须是 YYYYMMDD")
    try:
        return date(int(text[:4]), int(text[4:6]), int(text[6:8]))
    except ValueError as exc:
        raise PoolUiError("date 非法") from exc


def _version_label(version: Any, generated_at: Any) -> str | None:
    if version is None:
        return None
    hhmm = ""
    if generated_at:
        try:
            gat = datetime.fromisoformat(str(generated_at))
            hhmm = gat.strftime("%H:%M")
        except ValueError:
            hhmm = ""
    return f"v{version} · {hhmm}" if hhmm else f"v{version}"


#: 生成时间来源为修改时间兜底/近似的标记：SLA 不可据此判定（RD-07）。
_GENERATED_AT_APPROX_SOURCES = frozenset({"mtime_fallback", "db_mtime_approx"})

#: 产物在盘但读取合同判不可用（非法/不可读/过期/读盘错误）——不能投影成准时。
_SLA_UNUSABLE_STATUSES = frozenset({"INVALID", "UNREADABLE", "STALE"})


def _sla_state(
    spec: PoolSpec,
    d: date | None = None,
    *,
    exists: bool,
    generated_at: str | None,
    generated_at_source: str | None = None,
    read_status: str | None = None,
    degraded: bool = False,
    load_error: str | None = None,
) -> str:
    """SLA 只在产物可用时判时效；时刻换算北京时间并与业务日截止时刻整体比较。

    RD-03（2026-11-24 审计）：旧实现无 ``generated_at`` / 解析失败即「准时」、
    INVALID 或降级也「准时」、只比钟面不比日期、UTC 时刻按钟面直比 —— 全部假绿。
    """
    from my_trader_pkg.common.tz_utils import CN_TZ, as_cn

    if load_error:
        return "不可用"
    if not exists or read_status == "MISSING":
        return "缺失"
    if read_status in _SLA_UNUSABLE_STATUSES:
        return "不可用"
    if degraded or read_status == "DEGRADED":
        return "降级"
    if spec.sla_hhmm is None:
        return "准时"
    if d is None or not generated_at or generated_at_source in _GENERATED_AT_APPROX_SOURCES:
        # RD-07：文件/库修改时间只是兜底近似，不是产物生成时间，不得拿来判准时或迟到。
        return "不可判定"
    try:
        generated = as_cn(datetime.fromisoformat(str(generated_at)))
    except ValueError:
        return "不可判定"
    deadline = datetime.combine(d, time.fromisoformat(spec.sla_hhmm), tzinfo=CN_TZ)
    return "准时" if generated <= deadline else "迟到"


def _member_base(raw_code: Any, extra: dict[str, Any] | None = None) -> dict[str, Any]:
    code, instrument_id, unresolved = normalize_code(raw_code)
    row: dict[str, Any] = {
        "code": code,
        "instrument_id": instrument_id,
        "unresolved": unresolved,
        "tradability": None,
    }
    if extra:
        row.update(extra)
    return row


def _json_entries(payload: dict[str, Any]) -> list[Any]:
    entries = payload.get("entries")
    return entries if isinstance(entries, list) else []


def _admitted_of(entry: dict[str, Any]) -> bool | None:
    final = entry.get("final")
    if isinstance(final, dict) and "admitted" in final:
        value = final.get("admitted")
        return value if isinstance(value, bool) else None
    if "admitted" in entry:
        value = entry.get("admitted")
        return value if isinstance(value, bool) else None
    return None


_TEXT_MAX = 240
_LIST_MAX = 8
_FOUR_Q_KEYS = ("novelty", "fermentation", "breadth", "risk")
_DEBATE_KEYS = ("bull", "bear", "verdict")
_FINAL_KEYS_BOOL = ("admitted", "needs_review", "fire", "continuation")
_FINAL_KEYS_TEXT = ("grade", "position_cap", "notes", "filter", "reason")


def _clip_text(value: Any, limit: int = _TEXT_MAX) -> str:
    return str(value).strip()[:limit]


def _as_int(value: Any) -> int | None:
    # 解析失败 = 该字段不可知（None），不是确定值 0；异常处理器内只置哨兵，
    # 出 handler 后统一返回，避免把「读炸」折叠成「确定空值」的 fail-open 形态。
    parsed: int | None
    try:
        parsed = int(value)
    except (TypeError, ValueError):
        parsed = None
    return parsed


def _as_float(value: Any) -> float | None:
    parsed_f: float | None
    try:
        parsed_f = float(value)
    except (TypeError, ValueError):
        parsed_f = None
    return parsed_f


def _clip_list(value: Any) -> list[str]:
    if not isinstance(value, list):
        return []
    out: list[str] = []
    for item in value[:_LIST_MAX]:
        if item is None:
            continue
        text = _clip_text(item)
        if text:
            out.append(text)
    return out


def _sanitize_dim(dim: Any) -> dict[str, Any] | None:
    if not isinstance(dim, dict):
        return None
    out: dict[str, Any] = {}
    # RD-12：只认严格布尔，字符串 "false"、数字等一律未知（None），不强转。
    for flag in ("pass", "failed", "fit"):
        if flag in dim:
            out[flag] = strict_bool_or_none(dim.get(flag))
    if "score" in dim:
        out["score"] = _as_float(dim.get("score"))
    if dim.get("sector_rank") is not None:
        rank = _as_int(dim.get("sector_rank"))
        if rank is not None:
            out["sector_rank"] = rank
    for key in ("notes", "stage", "reason"):
        if dim.get(key) not in (None, ""):
            out[key] = _clip_text(dim.get(key))
    evidence = _clip_list(dim.get("evidence"))
    if evidence:
        out["evidence"] = evidence
    flags = _clip_list(dim.get("flags"))
    if flags:
        out["flags"] = flags
    return out or None


def _sanitize_reviews(raw: Any) -> dict[str, Any] | None:
    if not isinstance(raw, dict):
        return None
    out: dict[str, Any] = {}
    for key, dim in raw.items():
        cleaned = _sanitize_dim(dim)
        if cleaned:
            out[str(key)[:32]] = cleaned
    return out or None


def _sanitize_debate(raw: Any) -> dict[str, Any] | None:
    if not isinstance(raw, dict):
        return None
    out = {k: _clip_text(raw.get(k), 400) for k in _DEBATE_KEYS if raw.get(k) not in (None, "")}
    return out or None


def _sanitize_final(raw: Any) -> dict[str, Any] | None:
    if not isinstance(raw, dict):
        return None
    out: dict[str, Any] = {}
    for key in _FINAL_KEYS_BOOL:
        if key in raw:
            out[key] = strict_bool_or_none(raw.get(key))
    if "veto" in raw:
        veto = raw.get("veto")
        out["veto"] = veto if isinstance(veto, str) and veto.strip() else strict_bool_or_none(veto)
    for key in _FINAL_KEYS_TEXT:
        if raw.get(key) not in (None, ""):
            out[key] = _clip_text(raw.get(key), 160)
    return out or None


def _synthesize_mc_reviews(entry: dict[str, Any]) -> dict[str, Any] | None:
    """动能确认双 agent 落盘是扁平字段, 合成与主链同形的 reviews."""
    if (
        entry.get("agent_reason") in (None, "")
        and entry.get("agent_score") is None
        and entry.get("veto_reason") in (None, "")
    ):
        return None
    theme = _sanitize_dim(
        {
            "score": entry.get("agent_score"),
            "notes": entry.get("agent_reason") or "",
            "pass": entry.get("admitted"),
        }
    )
    veto_reason = entry.get("veto_reason") or ""
    veto = strict_bool_or_none(entry.get("veto"))
    risk = _sanitize_dim(
        {
            "pass": None if veto is None else not veto,
            "notes": veto_reason,
            "flags": [veto_reason] if veto is True and veto_reason else [],
        }
    )
    out: dict[str, Any] = {}
    if theme:
        out["theme"] = theme
    if risk:
        out["risk"] = risk
    return out or None


def review_fields(entry: dict[str, Any], payload: dict[str, Any] | None = None) -> dict[str, Any]:
    """把落盘评审投影成 API 字段. 不回传 raw / context / llm_meta."""
    reviews = _sanitize_reviews(entry.get("reviews")) or _synthesize_mc_reviews(entry)
    debate = _sanitize_debate(entry.get("debate"))
    maybe_final = entry.get("final")
    final_raw: dict[str, Any] = maybe_final if isinstance(maybe_final, dict) else {}
    final = _sanitize_final(final_raw)
    filter_mode = (
        entry.get("filter_mode")
        or final_raw.get("filter")
        or (payload or {}).get("filter_mode")
        or (payload or {}).get("mode")
    )
    four_src = entry.get("four_q") or entry.get("four_q_json")
    four_q: dict[str, float] | None = None
    if isinstance(four_src, dict):
        four_q = {}
        for key in _FOUR_Q_KEYS:
            if key not in four_src:
                continue
            num = _as_float(four_src[key])
            if num is not None:
                four_q[key] = num
        four_q = four_q or None
    out: dict[str, Any] = {}
    if reviews:
        out["reviews"] = reviews
    if debate:
        out["debate"] = debate
    if final:
        out["final"] = final
    if filter_mode not in (None, ""):
        out["filter_mode"] = _clip_text(filter_mode, 40)
    if four_q:
        out["four_q"] = four_q
    summary = entry.get("reason_summary") or entry.get("agent_reason")
    if summary not in (None, ""):
        out["reason_summary"] = _clip_text(summary)
    if entry.get("source_url"):
        out["source_url"] = _clip_text(entry.get("source_url"), 300)
    if entry.get("veto_reason"):
        out["veto_reason"] = _clip_text(entry.get("veto_reason"), 160)
    if entry.get("agent_score") is not None:
        score = _as_float(entry.get("agent_score"))
        if score is not None:
            out["agent_score"] = score
    # 入池理由（2026-12-08 用户裁决）：条目未自带文本理由时，从它自己的评审证据
    # 合成简要理由；详细依据始终随行返回，供右栏「入池理由」展开。缺证据则留空，
    # 由前端保留既有兜底文案，不臆造结论。
    derived = scan_reason(entry, payload)
    if not out.get("reason_summary") and derived["summary"]:
        out["reason_summary"] = _clip_text(derived["summary"])
    if derived["detail"]:
        out["reason_detail"] = derived["detail"]
    return out


def _identity(
    spec: PoolSpec,
    d: date,
    *,
    rows: list[dict[str, Any]],
    meta: dict[str, Any],
    codes: list[str],
) -> dict[str, Any]:
    exists = bool(meta.get("exists"))
    generated_at = meta.get("generated_at")
    admitted_n = sum(1 for r in rows if r.get("admitted") is True)
    # 有 admitted 语义的池：无 True 不得回退成人数，否则 catalog
    # (_extract_json_codes) 与 load_members 分叉（中级池曾漏网）。
    _admitted_strict = {
        "ms.scan",
        "st.scan",
        # 冰川池 (SPEC 20260912 §7.1 / 20261130 §11.2): 行带真准入语义, 全 False 不得回退成人数
        "bc.scan",
        "bc.watch",
        "bc.review",
        "mt.scan",
        "lt.primary",
        # B06 审计 A-B06-1: st.watch/st.core 行已带真 admitted 语义
        # (watch=review_fit is True / core=cap_pct>0), 全 False 时不得回退成人数
        # (否则「全零仓/全 unfit」被计成全员准入)。
        "st.watch",
        "st.core",
        "chain.high",
        "chain.mid",
        "ebb.mid",
        "chain.horizon.short",
        "chain.horizon.mid",
        "chain.horizon.long",
    }
    if (
        spec.pool_id not in _admitted_strict
        and rows
        and not any(r.get("admitted") is True for r in rows)
        and not (spec.pool_id == "lt.primary" and any(r.get("admitted") is False for r in rows))
    ):
        admitted_n = len(rows)
    # 质量标记只认同日原产物的显式布尔值；缺失不能替代为健康的 False。
    st_quality: dict[str, bool | None] = {}
    st_snapshot: dict[str, str | None] = {}
    if spec.pool_id == "st.scan":
        payload = meta.get("payload")
        payload = (
            payload
            if isinstance(payload, dict)
            and payload.get("date")
            in (d.isoformat(), meta.get("source_biz_date"), meta.get("expected_source_biz_date"))
            else {}
        )
        payload_meta = payload.get("meta")
        env = payload.get("env")
        payload_meta = payload_meta if isinstance(payload_meta, dict) else {}
        env = env if isinstance(env, dict) else {}
        for key in ("shadow", "daily_observation", "stage_uncertain", "stage_score_is_lower_bound"):
            value = payload_meta.get(key) if key == "shadow" else env.get(key)
            st_quality[key] = value if isinstance(value, bool) else None
        from my_trader_pkg.intel.pools_ui_st import st_snapshot_fields

        st_snapshot.update(st_snapshot_fields(payload, payload_meta, meta.get("source_biz_date")))
        for key in ("purpose", "actual_phase"):
            value = payload_meta.get(key)
            st_snapshot[key] = value if isinstance(value, str) and value.strip() else None
        for key in ("late_generated", "suggest_only"):
            value = payload_meta.get(key)
            st_quality[key] = value if isinstance(value, bool) else None
        evidence = payload_meta.get("daily_market_input")
        evidence = evidence if isinstance(evidence, dict) else {}
        for key in (
            "metadata_captured_at",
            "source_observed_at",
            "source_cutoff",
            "quality_status",
            "historical_available_at",
        ):
            value = evidence.get(key)
            st_snapshot[key] = value if isinstance(value, str) and value.strip() else None
    return {
        **st_quality,
        **st_snapshot,
        **{
            key: meta[key]
            for key in (
                "read_status",
                "read_rejection_reason",
                "read_as_of",
                "source_id",
                "source_biz_date",
                "snapshot_id",
                "snapshot_as_of",
                "snapshot_payload_hash",
                "latest_snapshot_id",
                "conclusion_valid",
                "use_biz_date",
                "expected_source_biz_date",
                "market_source_biz_date",
                "source_sha256",
                "source_generation",
                "trend_read_status",
                "valid_until",
                "historical_backfill",
                "degrade_reasons",
                "historical_available_at",
                "execution_blocked",
                "review_unavailable",
                "review_failure_reason",
                "retained_core_source_date",
                "retained_core_snapshot_id",
                "carried_forward",
                "carry_reason",
                "carry_source_date",
                "carried_trading_days",
                "carry_limit_trading_days",
                "carry_stale_source_date",
                *BC_NODE_META_KEYS,
                "env_stage",
                "promotion_eligible",
                "run_kind",
                "run_id",
                "posthoc_review",
                "provenance",
                "posthoc_label",
                "posthoc_as_of",
                "real_production",
                "source_pack",
                *MS_META_KEYS,
                "primary_source_path",
                "trend_source_path",
                "expected_trend_source_date",
                "trend_week_status",
                "trend_schedule_error",
                "composite_sources",
                "composite_sha256",
                "composite_hash_contract",
                "source_sha256_role",
                "source_errors",
                "read_only",
            )
            if key in meta
        },
        "pool_id": spec.pool_id,
        "lane": spec.lane,
        "family": spec.family,
        "layer": spec.layer,
        "label": spec.label,
        "biz_date": d.strftime("%Y%m%d"),
        "exists": exists,
        "empty": bool(meta.get("empty")),
        "count": len(rows) if exists and not meta.get("load_error") else 0,
        "admitted_n": meta.get("native_admitted_n", admitted_n) if exists else 0,
        **(
            {
                "rejected_n": sum(row.get("admitted") is False for row in rows),
                "admission_unknown_n": sum(
                    row.get("admitted") is not True and row.get("admitted") is not False
                    for row in rows
                ),
            }
            if spec.pool_id in {"mt.scan", "lt.primary"}
            else {}
        ),
        "generated_at": generated_at,
        "generated_at_source": meta.get("generated_at_source"),
        "sla_deadline": spec.sla_hhmm,
        "sla_state": meta.get("sla_state")
        or _sla_state(
            spec,
            d,
            exists=exists,
            generated_at=generated_at,
            generated_at_source=meta.get("generated_at_source"),
            read_status=meta.get("read_status"),
            degraded=bool(meta.get("degraded")),
            load_error=meta.get("load_error"),
        ),
        "primary_source_date": meta.get("primary_source_date"),
        "trend_source_date": meta.get("trend_source_date"),
        "content_hash": content_hash(codes) if exists and not meta.get("load_error") else "",
        "source_path": meta.get("source_path") or "",
        "upstream": list(spec.upstream),
        "consumers": list(spec.consumers),
        "degraded": bool(meta.get("degraded")),
        "load_error": meta.get("load_error"),
        "deployable": spec.deployable,
        "note": meta.get("note"),
        "version": meta.get("version"),
        "version_label": _version_label(meta.get("version"), generated_at),
        "source_family": meta.get("source_family"),
        "source_pool_id": meta.get("source_pool_id"),
        "d1_consumed": meta.get("d1_consumed"),
        "deploy_status": meta.get("status"),
        "operator": meta.get("operator"),
        "reviewed_by": meta.get("reviewed_by"),
        "review_pending": (spec.pool_id == "st.core" and meta.get("review_pending") is True)
        or (
            spec.pool_id == "chain.deployed"
            and exists
            and str(meta.get("status") or "active") == "pending"
        ),
        "d1_pending": spec.pool_id == "chain.deployed"
        and exists
        and not meta.get("d1_consumed")
        and str(meta.get("status") or "active") != "pending",
        "engine_watched_note": meta.get("engine_watched_note"),
        "retain_days": meta.get("retain_days"),
        "has_previous": bool(meta.get("has_previous")),
        "financial": financial_display(meta),
    }


_PREOPEN_SOURCE_POOLS = frozenset(
    {"st.scan", "bc.scan", "ms.scan", "lt.primary", "lt.core", "mt.scan"}
)


def _source_previous(use_day: date) -> date | None:
    """使用日 T 的上一交易日 D（A 股交易日历）；与读取时刻所处交易时段无关。

    RD-01（2026-11-24 审计）：旧实现只在 09:15 前给出 D，09:15 后到 T 日扫描
    发布前改读 T 日文件显示「缺失」，违反 ``pool_contract.md`` §7。是否改用 T 日
    产物改由 :func:`_current_scan_published` 按发布事实判定。
    """
    from my_trader_pkg.market.trading_session import is_trading_day_strict, previous_trading_day

    if not is_trading_day_strict(use_day):
        return None
    day = previous_trading_day(use_day)
    return day if day < use_day and is_trading_day_strict(day) else None


def _ms_generation_recorded(cfg: IntelConfig, day: date) -> bool:
    from my_trader_pkg.intel.store import IntelStore

    if not cfg.db_path.is_file():
        return False
    try:
        with IntelStore.open_read_only(cfg.db_path) as store:
            return store.ms_active_generation(day) is not None
    except Exception as exc:
        logger.warning("中短线池 generation 读取失败，按已发布处理以暴露读错: %r", exc)
        return True


def _current_scan_published(pool_id: str, use_day: date, cfg: IntelConfig) -> bool:
    """T 日本池扫描是否已发布（含失败标记、降级或非法件——在盘即算已发布）。

    已发布 ⇒ 读 T 日产物，坏件照实报坏；未发布 ⇒ 沿用 D 盘后产物服务 T（§7）。
    只看 T 日规范产物，不把显式历史回补件当成 T 日扫描。
    """
    from my_trader_pkg.intel.bc.pools import bc_pool_file_path
    from my_trader_pkg.intel.lt.pools import lt_pool_file_path
    from my_trader_pkg.intel.ms.pools import ms_pool_file_path
    from my_trader_pkg.intel.st.pool_artifacts import st_pool_file_path

    if pool_id == "st.scan":
        return st_pool_file_path(cfg, "st.scan", use_day).exists()
    if pool_id == "bc.scan":
        return bc_pool_file_path(cfg, "bc.scan", use_day).exists()
    if pool_id == "ms.scan":
        return ms_pool_file_path(cfg, "ms.scan", use_day).exists() or _ms_generation_recorded(
            cfg, use_day
        )
    if pool_id == "lt.primary":
        return lt_pool_file_path(cfg, "primary", use_day).exists()
    # lt.core：provider 以 latest_not_after_as_of 选版本，T 日发布后自然选中 T，
    # 切到常驻库读面反会绕过刚发布的 T 日文件（与 paper 消费同源）。
    # mt.scan：发布键 = 扫描日的下一交易日，T 键发布本身就是 D 盘后产物，T 日扫描
    # 服务下一交易日；D 映射按发布键读 T 所属周的生效池。二者恒走 D 映射读面。
    return pool_id not in {"lt.core", "mt.scan"}


def _current_members(
    pool_id: str,
    use_day: date,
    previous: date | None,
    cfg: IntelConfig,
    as_of: datetime,
) -> dict[str, Any]:
    from my_trader_pkg.intel.pools_ui import load_members

    if (
        previous is None
        or pool_id not in _PREOPEN_SOURCE_POOLS
        or _current_scan_published(pool_id, use_day, cfg)
    ):
        cutoff = cutoff_for(pool_id, as_of)
        if pool_id == "ms.scan":
            loaded = load_members(
                pool_id, use_day, cfg=cfg, include_historical=False, current_at=as_of
            )
        elif pool_id in _PREOPEN_SOURCE_POOLS:
            loaded = load_members(pool_id, use_day, cfg=cfg, as_of=cutoff, include_historical=False)
        else:
            loaded = load_members(pool_id, use_day, cfg=cfg, as_of=cutoff)
        loaded["node"]["use_biz_date"] = use_day.strftime("%Y%m%d")
        return loaded
    spec = get_spec(pool_id)
    # 周五休市时与指定日期视图同锚：取实际开市的最新周批；日历不可用才退回自然周五。
    # mt 的发布键（下一交易日）由 _read_mt_preopen 自扫描日推导，lt 以此日为扫描来源日。
    weekly_day = _latest_trading_weekly_upstream_day(previous) or _latest_weekly_upstream_day(
        previous
    )
    if pool_id == "lt.core":
        entries, meta = _read_native_pool(
            pool_id, use_day, cfg.data_dir, as_of=as_of, validity_days=cfg.lt_core_validity_days
        )
        rows = _project_json_members(entries, meta["payload"])
    elif pool_id == "mt.scan":
        mt_entries, meta = _read_mt_preopen(cfg, weekly_day, use_day, as_of)
        rows = _project_json_members(mt_entries, meta.get("payload", {}))
    elif pool_id == "ms.scan":
        rows, meta = _load_ms_scan(
            cfg, previous, as_of=as_of, trend_day=_latest_trading_weekly_upstream_day(previous)
        )
    else:
        source_day = weekly_day if pool_id == "lt.primary" else previous
        loaded = load_members(pool_id, source_day, cfg=cfg, include_historical=False)
        meta = loaded["meta"]
        if pool_id == "st.scan":
            from my_trader_pkg.intel.st.pool_artifacts import payload_hash as digest_of
        elif pool_id == "bc.scan":
            from my_trader_pkg.intel.bc.pools import payload_hash as digest_of
        else:
            from my_trader_pkg.intel.lt.pools import payload_hash as digest_of
        already_rejected = pool_id == "st.scan" and meta.get("read_status") not in {
            "VALID_EMPTY",
            "VALID_NONEMPTY",
            "DEGRADED",
        }
        rows = (
            loaded["members"]
            if not already_rejected and _verify_dated_projection(meta, source_day, as_of, digest_of)
            else []
        )
    # 盘前分支绕过 load_members 尾部投影：不补则 ms.scan/mt.scan/lt.core 盘前分级空白（幂等）。
    presentation.project_member_fields(rows, spec, use_day, cfg=cfg)
    meta["use_biz_date"] = use_day.strftime("%Y%m%d")
    if pool_id == "bc.scan":
        annotate_bc_scan_carry(meta, as_of, use_day, previous)
    codes = [str(row["code"]) for row in rows if row.get("code")]
    return {
        "spec": spec,
        "members": rows,
        "node": _identity(spec, use_day, rows=rows, meta=meta, codes=codes),
        "meta": meta,
    }


def load_current_members(pool_id: str, *, cfg: IntelConfig | None = None) -> dict[str, Any]:
    """省略日期的 UI 请求以同一次时钟确定使用日与来源日。"""
    from my_trader_pkg.intel.pools_ui import now_cn

    as_of = now_cn()
    use_day = business_day(now=as_of)
    return _current_members(
        pool_id, use_day, _source_previous(use_day), cfg or IntelConfig.from_env(), as_of
    )


def catalog(
    d: date | None, *, lane: str | None = None, cfg: IntelConfig | None = None
) -> dict[str, Any]:
    """只算计数 + 哈希 + SLA；默认盘前节点与成员共用来源选择。"""
    from my_trader_pkg.intel.pools_ui import now_cn

    cfg = cfg or IntelConfig.from_env()
    if lane and lane not in LANES:
        raise PoolUiError(f"lane 必须是 {' / '.join(LANES)}")
    as_of = now_cn()
    use_day = d if d is not None else business_day(now=as_of)
    previous = _source_previous(use_day) if d is None else None
    use_stamp = use_day.strftime("%Y%m%d")
    nodes: list[dict[str, Any]] = []
    for spec in POOL_REGISTRY:
        if lane and spec.lane != lane:
            continue
        if (previous is not None and spec.pool_id in _PREOPEN_SOURCE_POOLS) or (
            d is None and spec.pool_id == "ms.scan"
        ):
            node = _current_members(spec.pool_id, use_day, previous, cfg, as_of)["node"]
        else:
            cutoff = cutoff_for(spec.pool_id, as_of)
            node = load_catalog_node(
                spec.pool_id, use_day, cfg=cfg, as_of=cutoff, include_historical=d is not None
            )
            if d is None:
                node["use_biz_date"] = use_stamp
        nodes.append(node)
    return {"date": use_stamp, "as_of": as_of.isoformat(), "lane": lane, "nodes": nodes}


def _decorate_deployed_meta(meta: dict[str, Any], d: date, cfg: IntelConfig) -> None:
    """给 deployed 节点补保留天数与是否有上一版 (SPEC §8.2/§8.3)."""
    meta["retain_days"] = cfg.deployed_retention_days
    archives = list_deployed_archives(d, cfg=cfg)
    meta["has_previous"] = any(not item.get("revoked") for item in archives)


def load_catalog_node(
    pool_id: str,
    d: date,
    *,
    cfg: IntelConfig | None = None,
    as_of: datetime | None = None,
    include_historical: bool = True,
) -> dict[str, Any]:
    """目录节点沿用成员视图的历史补件选择。"""
    spec = get_spec(pool_id)
    if as_of is not None and pool_id not in AS_OF_POOLS:
        raise PoolUiError("该股票池不支持按时点读取")
    cfg = cfg or IntelConfig.from_env()
    if pool_id in {"st.scan", "ms.scan", "mt.scan", "lt.primary"}:
        from my_trader_pkg.intel.pools_ui import load_members

        return load_members(pool_id, d, cfg=cfg, include_historical=include_historical)["node"]
    codes, meta, admitted_n = _extract_codes(
        spec, d, cfg, as_of=as_of, include_historical=include_historical
    )
    if spec.pool_id in presentation.ADMITTED_BY_CONSTRUCTION and codes:
        admitted_n = len(codes)
    if spec.pool_id == "chain.deployed":
        _decorate_deployed_meta(meta, d, cfg)
    rows = [{"code": c, "admitted": True} for c in codes]
    node = _identity(spec, d, rows=rows, meta=meta, codes=codes)
    if spec.source_kind == "universes" and admitted_n is not None:
        node["count"] = admitted_n if meta.get("exists") else 0
        node["empty"] = node["count"] == 0
        node["admitted_n"] = node["count"]
    elif admitted_n is not None:
        node["admitted_n"] = admitted_n if meta.get("exists") else 0
    return node


def _extract_json_codes(
    path: Path,
    d: date,
    *,
    require_date: bool = True,
    admitted_only: bool = False,
    document: tuple[dict[str, Any] | None, str | None, str | None] | None = None,
) -> tuple[list[str], dict[str, Any], int]:
    payload, err, raw_sha256 = document if document is not None else _read_json_document(path)
    generated_in_payload = payload.get("generated_at") if payload else None
    meta: dict[str, Any] = {
        "exists": path.exists(),
        "empty": True,
        "generated_at": generated_in_payload or _mtime_iso(path),
        # RD-07：兜底的文件修改时间不是生成时间，来源标记随响应带出。
        "generated_at_source": "payload" if generated_in_payload else "mtime_fallback",
        "scan_id": payload.get("scan_id") if payload else None,
        "load_error": err,
        "degraded": bool(payload and payload.get("degraded")),
        "source_path": str(path),
        "payload": payload,
        "raw_sha256": raw_sha256,
    }
    if err:
        meta["degraded"] = True
        return [], meta, 0
    if payload is None:
        return [], meta, 0
    if require_date and payload.get("date") not in (d.isoformat(), d.strftime("%Y%m%d")):
        meta["degraded"] = True
        meta["note"] = "stale"
        return [], meta, 0
    if not meta["generated_at"]:
        meta["generated_at"] = (
            payload.get("generated_at") or payload.get("scan_at") or _mtime_iso(path)
        )
    codes: list[str] = []
    admitted_n = 0
    for entry in _json_entries(payload):
        if not isinstance(entry, dict):
            continue
        code, _inst, _unresolved = normalize_code(entry.get("code"))
        if not code:
            continue
        admitted = _admitted_of(entry)
        if admitted is True:
            admitted_n += 1
        if admitted_only and admitted is False:
            continue
        codes.append(code)
    meta["empty"] = len(codes) == 0
    return codes, meta, admitted_n


def _extract_codes(
    spec: PoolSpec,
    d: date,
    cfg: IntelConfig,
    *,
    as_of: datetime | None = None,
    include_historical: bool = True,
) -> tuple[list[str], dict[str, Any], int | None]:
    """返回 (codes, meta, admitted_n|None). None 表示沿用 _identity 默认口径."""
    from my_trader_pkg.intel.pools_ui import load_members, now_cn

    empty_meta: dict[str, Any] = {
        "exists": False,
        "empty": True,
        "generated_at": None,
        "load_error": None,
        "degraded": False,
        "source_path": "",
        "note": None,
    }
    if spec.source_kind == "frontend":
        empty_meta.update(
            {
                "exists": True,
                "empty": True,
                "source_path": "localStorage:hx-watchlist-order-v1",
                "note": "watchlist_is_local",
                "engine_watched_note": "引擎订阅为运行期缓存，不在此展示",
            }
        )
        return [], empty_meta, 0
    if spec.source_kind == "sqlite":
        rows, meta = _load_primary(cfg, d)
        codes = [str(r.get("code") or "") for r in rows if r.get("code")]
        return codes, meta, len(codes) if meta.get("exists") else 0
    if spec.pool_id in _NATIVE_POOL_SOURCES:
        entries, meta = _read_native_pool(spec.pool_id, d, cfg.data_dir, as_of=as_of or now_cn())
        return [normalize_code(entry["code"])[0] for entry in entries], meta, None
    if spec.source_kind == "deployed":
        path = _deployed_path(cfg, d)
        payload, err = _read_json(path)
        meta = {
            "exists": path.exists(),
            "empty": True,
            # 债-10: deployed_at 恒由 write_deployed 写入; 缺字段即历史遗留,
            # 诚实 None (mtime 兜底撒谎已删, 同 load_members deployed 分支).
            "generated_at": (payload or {}).get("deployed_at"),
            "load_error": err,
            "degraded": bool(err),
            "source_path": str(path),
            "version": (payload or {}).get("version"),
            "source_family": (payload or {}).get("source_family"),
            "source_pool_id": (payload or {}).get("source_pool_id"),
            "d1_consumed": bool((payload or {}).get("d1_consumed")) or is_d1_consumed(d, cfg=cfg),
            "status": (payload or {}).get("status") or "active",
            "operator": (payload or {}).get("operator"),
            "reviewed_by": (payload or {}).get("reviewed_by"),
        }
        _decorate_deployed_meta(meta, d, cfg)
        if err or payload is None:
            return [], meta, 0
        raw_codes = payload.get("codes")
        codes = [
            normalize_code(c)[0]
            for c in (raw_codes if isinstance(raw_codes, list) else [])
            if normalize_code(c)[0]
        ]
        meta["empty"] = len(codes) == 0
        return codes, meta, len(codes)
    if spec.pool_id == "mc.advanced":
        rows, meta = _load_mc_advanced_members(d)
        codes = [r["code"] for r in rows if r.get("code")]
        return codes, meta, sum(r.get("admitted") is True for r in rows)
    if spec.pool_id.startswith("mc.series."):
        path, document, read_meta = _mc_series_document(spec.pool_id, d, now_cn())
        codes, meta, admitted_n = _extract_json_codes(path, d, document=document)
        meta.update(read_meta)
        return codes, meta, admitted_n
    if spec.source_kind == "mc":
        return _extract_json_codes(_mc_path(spec.pool_id, d), d)
    if spec.source_kind == "ebb":
        return _extract_json_codes(_ebb_path(cfg, spec.pool_id, d), d)
    if spec.pool_id == "chain.mid":
        return _extract_json_codes(cfg.mid_pool_dir / f"mid_pool_{d.strftime('%Y%m%d')}.json", d)
    if spec.source_kind == "obs":
        loaded = load_members(spec.pool_id, d, cfg=cfg)
        codes = [str(r.get("code") or "") for r in loaded["members"] if r.get("code")]
        return codes, loaded["meta"], len(codes)
    if spec.source_kind == "universes":
        loaded = load_members(spec.pool_id, d, cfg=cfg)
        return [], loaded["meta"], loaded["node"].get("count", 0)
    if spec.source_kind == "lt":
        if spec.layer == "primary":
            loaded = load_members(spec.pool_id, d, cfg=cfg, include_historical=include_historical)
            codes = [str(row["code"]) for row in loaded["members"] if row.get("code")]
            return codes, loaded["meta"], loaded["node"]["admitted_n"]
        loaded = load_members(spec.pool_id, d, cfg=cfg, as_of=cutoff_for(spec.pool_id, as_of))
        codes = [str(r.get("code") or "") for r in loaded["members"] if r.get("code")]
        return codes, loaded["meta"], len(codes)
    if spec.source_kind == "mt":
        if spec.layer == "primary":
            rows, meta = _load_weekly_primary(
                cfg, d, "mt", include_historical=include_historical, cutoff=as_of
            )
            codes = [str(row["code"]) for row in rows if row.get("code")]
            return codes, meta, sum(row.get("admitted") is True for row in rows)
        loaded = load_members(spec.pool_id, d, cfg=cfg)
        codes = [str(r.get("code") or "") for r in loaded["members"] if r.get("code")]
        return codes, loaded["meta"], len(codes)
    if spec.source_kind == "ms":
        # 目录计数、重叠分析与成员页共用双引擎合并结果和准入口径。
        loaded = load_members(spec.pool_id, d, cfg=cfg, include_historical=include_historical)
        codes = [str(r.get("code") or "") for r in loaded["members"] if r.get("code")]
        return codes, loaded["meta"], loaded["node"]["admitted_n"]
    if spec.source_kind == "st":
        if spec.layer == "primary":
            loaded = load_members(spec.pool_id, d, cfg=cfg, include_historical=include_historical)
            return (
                [str(row["code"]) for row in loaded["members"]],
                loaded["meta"],
                loaded["node"]["admitted_n"],
            )
        loaded = load_members(spec.pool_id, d, cfg=cfg)
        codes = [str(r.get("code") or "") for r in loaded["members"] if r.get("code")]
        # B06 审计 A-B06-1 (catalog 侧): 必须用 node 真 admitted_n —— 旧实现返人数
        # 会把「全零仓 (cap_pct=0) / 全未过第一签」的 watch/core 目录节点计成全员准入,
        # 与成员页 (load_members, 已按 review_fit is True / cap_pct>0 判定) 同屏分叉。
        return codes, loaded["meta"], int(loaded["node"].get("admitted_n") or 0)
    if spec.source_kind == "bc":
        # 与 st 同构, 仅泳道目录不同: 目录计数与成员页共用 _load_bc_primary,
        # 准入按 final.admitted (与 _extract_json_codes 同一 _admitted_of 口径,
        # 全 False 时由 _identity 的 _admitted_strict 拒回退成人数).
        rows, meta = _load_bc_primary(cfg, d, include_historical=include_historical)
        if not _bc_projection_matches(cfg, d, meta):
            rows = []
        codes = [str(r.get("code") or "") for r in rows if r.get("code")]
        return codes, meta, sum(1 for r in rows if r.get("admitted") is True)
    if spec.source_kind in {"bc_watch", "bc_review"}:
        # 与成员页同源: watch = active 条目 + 两签准入口径; review = 清单文件行.
        loaded = load_members(spec.pool_id, d, cfg=cfg, include_historical=include_historical)
        codes = [str(r.get("code") or "") for r in loaded["members"] if r.get("code")]
        return codes, loaded["meta"], int(loaded["node"].get("admitted_n") or 0)
    raise PoolUiError(f"未实现的 source_kind: {spec.source_kind}")
