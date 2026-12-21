"""长线池池管理 (SPEC 20260908 §5/§8): lt_scan 初筛批 / lt.watch 种子 /
lt_core 季度重组批 / 退出枚举与冷却.
- lt.primary: 周度全市场机械初筛 (可投域 → 因子 → 五维评分) 落 lt_scores +
  lt_primary_YYYYMMDD.json; 纯机械无 LLM, 幂等可重跑.
- lt.watch: 首批候选种子 (§11.2, 用户裁决仅观察不部署) + 月度深度研究批
  (lt.review) 维护; 条目落 lt_pool_entries (SQLite 权威).
- lt.core: 季度重组建议 (三乘数门槛 + 组合约束 + 缓冲带), 落
  lt_core_YYYYMMDD.json; 永远只出建议, 实盘走人工部署通道.
"""

from __future__ import annotations
import datetime as _dt
import hashlib
import json
import logging
import math
import re
from pathlib import Path
from typing import Any, Callable

from my_trader_pkg.common.atomic_io import atomic_write_file, atomic_write_json
from my_trader_pkg.common.audit import exclusive_file_lock
from my_trader_pkg.common.tz_utils import as_cn as _project_as_cn
from my_trader_pkg.common.unknown import is_unknown
from my_trader_pkg.intel.lt.fin_provenance import fin_provenance  # 大文件清偿再导出 (入口不变)
from my_trader_pkg.intel.lt.market_input import (
    MarketInputPackError,
    pack_factor_loader,
    validate_lt_market_input_pack as _validate_lt_pack,
)
from my_trader_pkg.intel.lt.position import position_inputs
from my_trader_pkg.intel.lt.scan_coverage import (
    emit_coverage_warnings,
    scan_coverage_diagnostics,
    score_coverage_min,
)
from my_trader_pkg.intel.lt.scoring import (
    PATH_MANUAL_ONLY,
    capped_pe_target,
    core_gate,
    core_rebalance,
    five_dim_score,
    peer_pe_median,
    three_multiplier,
    type_path_from_signals,
)

# 赛道归属/环节加成已归位 lt.sectors（本文件贴 1000 行棘轮）；私有别名再导出保归档脚本兼容。
from my_trader_pkg.intel.lt import sectors as _sectors
from my_trader_pkg.intel.lt.sectors import sector_of as _sector_of
from my_trader_pkg.intel.market_data.financial_lag import FinancialLagExceeded
from my_trader_pkg.intel.market_data.pack import canonical_sha256
from my_trader_pkg.intel.market_data_sync import feed_freshness
from my_trader_pkg.intel.source_registry import business_day

logger = logging.getLogger("intel.lt.pools")


def _degraded(message: str, **stats: Any) -> dict[str, Any]:
    return {"ok": False, "degraded": True, "message": message, "stats": stats}


_CHAIN_BONUS = _sectors.CHAIN_BONUS

# 退出理由受控枚举 (SPEC §8.3; 新增值走 schema 评审)
EXIT_LOGIC_BROKEN = "logic_broken"
EXIT_TARGET_REACHED = "target_reached"
EXIT_EARNINGS_MISS = "earnings_miss"
EXIT_CYCLE_PEAK = "cycle_peak"
EXIT_CROWDING_REVERSE = "crowding_reverse"
EXIT_REGULATORY = "regulatory"
EXIT_SEASONAL_REVIEW = "seasonal_review"
# 触发再入冷却的退出族 (§8.2: 冷却 60 交易日, 走 pool_reentry_log)
_EXIT_WITH_COOLDOWN = frozenset(
    {
        EXIT_LOGIC_BROKEN,
        EXIT_EARNINGS_MISS,
        EXIT_CYCLE_PEAK,
        EXIT_CROWDING_REVERSE,
        EXIT_REGULATORY,
    }
)

# 退出理由受控枚举全集 (SPEC §8.3; store schema 注释同口径) —— lt cli exit 的 --reason 必须落在本集内: 自由文本拼错会静默跳过冷却登记。
EXIT_REASONS = frozenset(
    {
        EXIT_LOGIC_BROKEN,
        EXIT_TARGET_REACHED,
        EXIT_EARNINGS_MISS,
        EXIT_CYCLE_PEAK,
        EXIT_CROWDING_REVERSE,
        EXIT_REGULATORY,
        EXIT_SEASONAL_REVIEW,
    }
)


# 再入冷却标识 (pool_reentry_log.theme_id) 登记与校验共用；写 lt 而查 lt_core 会失效。
REENTRY_THEME = "lt"


def _default_factor_loader(
    cfg: Any,
    st: Any,
    codes: list[str],
    sector_scores: dict[str, float],
    *,
    as_of: _dt.date | None = None,
    data_source: Any = None,
) -> dict[str, Any]:
    from my_trader_pkg.intel.lt.factors import (
        compute_dims,
        compute_valuation_extra,
        financial_factors,
        load_financial_history,
        load_price_series_meta,
        price_factors,
    )

    if data_source is not None:
        load_price_series_meta = data_source.load_price_series_meta
        load_financial_history = data_source.load_financial_history
    closes = {}
    hist = {}
    from my_trader_pkg.adapters.common.code_resolver import route_plain_to_xt_symbol

    sym_by_code: dict[str, str] = {}
    for c in codes:
        try:
            sym = route_plain_to_xt_symbol(c)
        except Exception:
            sym = ""
        if sym:
            sym_by_code[c] = sym
    # P-03/F-09 (2026-09-13)：复用同批末根真实日期，交 feed_freshness 单一判据。
    feed_day_counts: dict[str, int] = {}
    if sym_by_code:
        # 取数用交易所后缀、返回裸码；as_of 统一行情/财务业务日 (SPEC §7.1)。
        syms = list(sym_by_code.values())
        _meta = load_price_series_meta(syms, as_of=as_of)
        closes = {c: (v.get("closes") or []) for c, v in _meta.items()}
        for _v in _meta.values():
            _d = str(_v.get("last_date") or "")
            if _d:
                feed_day_counts[_d] = feed_day_counts.get(_d, 0) + 1
        hist = load_financial_history(syms, as_of=as_of)
    theme_members_cache: dict[str, set[tuple[str, str]]] = {}
    as_of_hist = _sectors.seed_theme_members_asof(st, theme_members_cache, as_of)
    pos_by_code = position_inputs(st, cfg, codes, as_of)
    out: dict[str, Any] = {}
    for code in codes:
        fin_raw = financial_factors(hist.get(code) or [])
        pf = price_factors(closes.get(code) or [])
        fin_raw.update(
            compute_valuation_extra(
                pf.get("price"),
                fin_raw.get("eps"),
                fin_raw.get("bps"),
                fin_raw.get("rev_3y_cagr"),
            )
        )
        sectors, chain_bonus, policy_bonus, sector_composite = _sector_of(
            st, code, sector_scores, theme_members_cache, as_of=as_of_hist
        )
        path = type_path_from_signals(
            sector_path_hint=sectors[0][1] if sectors else "",
            roe=fin_raw.get("roe"),
            roe_prev=fin_raw.get("roe_prev"),
        )
        pos = pos_by_code.get(code) or {}
        dims = compute_dims(
            cfg,
            fin=fin_raw,
            pf=pf,
            sector_composite=sector_composite,
            chain_bonus=chain_bonus,
            policy_bonus=policy_bonus,
            pos=pos,
        )
        out[code] = {
            "dims": dims,
            "path_type": path,
            "factors": {"fin": fin_raw, "pf": pf, "pos": pos},
            "sector_ids": [s[0] for s in sectors],
            "chain_bonus": chain_bonus,
            # F-2: 当批财务原始读取指纹 (测试替身装载器无此键 → None, 不判)
            "fin_provenance": fin_provenance(hist.get(code)),
        }
    # 新鲜度材料随装载器同批产出 (保留键, 码键为 6 位数字不可能撞名)
    out["__feed_day_counts__"] = feed_day_counts
    return out


def run_lt_scan(
    cfg: Any,
    today: _dt.date | None = None,
    *,
    store: Any = None,
    factor_loader: Callable[..., dict[str, Any]] | None = None,
    market_input_pack: Any = None,
    require_market_input_pack: bool = False,
    historical_date: _dt.date | None = None,
    lane: str = "lt_scan",
    batch_writer: Any = None,
    control_change_codes: set[str] | None = None,
) -> dict[str, Any]:
    """可投域 × 因子 → LT 评分批次/lt_primary；``historical_date`` 仅历史回补入口显式传入。"""
    from my_trader_pkg.intel.lt.sectors import latest_sector_scores
    from my_trader_pkg.intel.store import IntelStore

    # 业务日走**唯一生成者**（SPEC §8.1 `batch_key_source`；本议题 R1）。
    biz_date = business_day(today)
    own = store is None
    st = store or IntelStore(cfg.db_path)
    try:
        pack_stats: dict[str, Any] = {}
        pack_loader: Callable[..., dict[str, Any]] | None = None
        if require_market_input_pack:
            try:
                pack_stats = _validate_lt_pack(market_input_pack, biz_date, historical_date)
            except MarketInputPackError as exc:
                return {
                    "ok": False,
                    "degraded": True,
                    "message": f"{exc}，lt_scan 拒写（保留当日旧结论不撤回）",
                    "stats": {"market_input_pack": "blocked", "error": str(exc)},
                }
        if market_input_pack is not None:
            candidate_loader = pack_factor_loader(market_input_pack, historical_date)
            if callable(candidate_loader):
                pack_loader = candidate_loader
        if require_market_input_pack and factor_loader is None and pack_loader is None:
            return {
                "ok": False,
                "degraded": True,
                "message": "lt_scan 要求 MarketInputPack 专用因子装载器，当前未接线，拒写",
                "stats": {"market_input_pack": "blocked", "error": "factor_loader_missing"},
            }
        rows = st.universe_rows(biz_date)
        if not rows:
            return {
                "ok": False,
                "degraded": True,
                "message": f"无可投域快照 ({biz_date.isoformat()}), lt_scan 拒绝空跑",
                "stats": {},
            }
        investable = [r for r in rows if r.get("in_investable")]
        codes = [str(r["code"]) for r in investable]
        if not codes:
            return _degraded(
                f"可投域为空 ({biz_date.isoformat()}), lt_scan 拒绝空发布",
                investable_n=0,
                preserve_previous=True,
            )
        adv_map = {str(r["code"]): r.get("adv_20d") for r in investable}
        sector_scores = latest_sector_scores(st, as_of=biz_date)
        loader = factor_loader or pack_loader or _default_factor_loader
        try:
            packed = loader(cfg, st, codes, sector_scores, as_of=biz_date)
        except FinancialLagExceeded as exc:
            return _degraded(
                f"lt_scan 财务输入受阻，保留旧结论：{exc}",
                preserve_previous=True,
                **exc.diagnostic_stats(),
            )
        except (OSError, TypeError, ValueError, KeyError) as exc:
            return _degraded(
                f"行情文件输入失败，保留旧结论: {exc}",
                market_input_pack_error=str(exc),
                preserve_previous=True,
            )
        # 控制权变更覆盖与 loader 无关（盘后批走 pack_loader，不能只在默认 loader 生效）。
        control_change_n = apply_control_change_paths(packed, control_change_codes)
        feed_counts, fin_ev = packed.get("__feed_day_counts__"), packed.get("__financial__") or {}
        feed_stats: dict[str, Any] = {}
        if feed_counts is not None:
            fresh = feed_freshness(
                feed_counts, biz_date.strftime("%Y%m%d"), expected_n=len(set(codes))
            )
            feed_stats = {
                "feed_day": fresh["feed_day"],
                "fresh_n": fresh["fresh_n"],
                "coverage_n": fresh["sample_n"],
                "coverage_ratio": fresh["coverage"],
            }
            if not fresh["ok"]:
                return {
                    "ok": False,
                    "degraded": True,
                    "message": (
                        f"行情数据面未就绪 ({fresh['message']}), lt_scan 拒写"
                        "（保留当日旧结论不撤回）"
                    ),
                    "stats": feed_stats,
                }
        scored: list[dict[str, Any]] = []
        admission: list[tuple[str, str, str, str, str, str]] = []
        for code in codes:
            pack = packed.get(code)
            if pack is None:
                admission.append(
                    (biz_date.isoformat(), "lt_primary", code, "rejected", "no_factor_pack", "{}")
                )
                continue
            dims = pack.get("dims") or {}
            path = str(pack.get("path_type") or "")
            scored_dims, total, missing = five_dim_score(cfg, dims, path)
            payload = {
                "dims": dims,
                "missing": missing,
                "sector_ids": pack.get("sector_ids") or [],
                "chain_bonus": pack.get("chain_bonus") or 0.0,
                "adv_20d": adv_map.get(code),
                "price": (pack.get("factors") or {}).get("pf", {}).get("price"),
                "manual_only": path in PATH_MANUAL_ONLY,
                "fin_provenance": pack.get("fin_provenance"),
            }
            if total is None:
                reason = "insufficient_factors"
                admission.append(
                    (biz_date.isoformat(), "lt_primary", code, "rejected", reason, "{}")
                )
                continue
            scored.append(
                {
                    "code": code,
                    "total_score": total,
                    "path_type": path,
                    "missing": missing,
                    "sector_ids": payload["sector_ids"],
                    "payload": payload,
                }
            )
        scored.sort(key=lambda r: (-r["total_score"], r["code"]))
        top = scored[: cfg.lt_primary_hard_cap]
        entries: list[dict[str, Any]] = []
        for i, r in enumerate(top):
            admitted = i < cfg.lt_primary_soft_cap
            needs_review = bool(r["missing"])
            entries.append(
                {
                    "code": r["code"],
                    "reviews": {
                        "lt_scan": {
                            "score": r["total_score"],
                            "dims": r["payload"]["dims"],
                            "path_type": r["path_type"],
                            "missing": r["missing"],
                            "sector_ids": r["sector_ids"],
                        }
                    },
                    "final": {
                        "admitted": admitted,
                        "needs_review": needs_review,
                        "notes": "初筛入围 (软上限外观察)" if not admitted else "",
                    },
                }
            )
            admission.append(
                (
                    biz_date.isoformat(),
                    "lt_primary",
                    r["code"],
                    "admitted" if admitted else "rejected",
                    "cap_overflow" if not admitted else "",
                    json.dumps({"score": r["total_score"]}, ensure_ascii=False, allow_nan=False),
                )
            )
        covered = len(scored)
        score_min = score_coverage_min(cfg)
        diag = scan_coverage_diagnostics(
            codes, packed, scored_codes={r["code"] for r in scored}, threshold=score_min
        )
        coverage_ratio = float(diag["stats"]["coverage_ratio"])
        coverage_threshold = float(diag["stats"]["coverage_threshold"])
        finance_alarm = str(fin_ev.get("note") or "")  # C2：财务滞后/缺失显式进消息与 meta
        emit_coverage_warnings(diag["warnings"])
        if diag["insufficient"]:
            return {
                "ok": False,
                "degraded": True,
                "message": (
                    f"lt_scan 评分覆盖率不足 ({coverage_ratio:.0%} < "
                    f"{coverage_threshold:.0%}), 拒写（保留当日旧结论不撤回）"
                )
                + (f"; {finance_alarm}" if finance_alarm else ""),
                "stats": {
                    "financial": fin_ev or None,
                    **diag["stats"],
                    "feed": feed_stats,
                    "market_input_pack": pack_stats,
                },
            }
        batch_rows = [
            {
                "code": r["code"],
                "dims": r["payload"]["dims"],
                "total_score": r["total_score"],
                "path_type": r["path_type"],
                "upside": {"neutral": None, "bull": None, "bear": None},
                "payload": r["payload"],
            }
            for r in scored
        ]
        cfg.lt_dir.mkdir(parents=True, exist_ok=True)
        path = cfg.lt_dir / f"lt_primary_{biz_date.strftime('%Y%m%d')}.json"
        artifact = {
            "date": biz_date.isoformat(),
            "snapshot_id": "close",  # pool_contract C1: S4 收盘快照
            "generated_at": _project_as_cn(_dt.datetime.now(tz=_dt.UTC)).isoformat(),
            "meta": {"engine": "lt.factors", "llm_enabled": False, "financial": fin_ev or None},
            "coverage": diag["stats"],
            "entries": entries,
        }
        writer = batch_writer or st.lt_score_batch_replace
        if not callable(writer):
            writer = getattr(writer, "replace", None)
        if not callable(writer):
            raise TypeError("batch_writer 必须是可调用对象或提供 replace 方法的 writer")
        rerun_retracted: list[str] = []
        with exclusive_file_lock(path.with_suffix(".json.lock")):
            try:
                old_canonical = path.read_bytes()
            except FileNotFoundError:
                old_canonical = None
            except OSError as exc:
                return _degraded(
                    f"lt_scan canonical 不可读取，拒绝发布: {exc}", preserve_previous=True
                )
            file_replaced = False
            try:
                with st._immediate_tx():
                    st.log_admissions(admission, _commit=False)
                    # BL-5（2026-12-01）：同日有效重跑在同一发布事务内撤回本轮
                    # admitted 集合外的当日 lt_primary 旧准入 —— 自然键含 decision，
                    # 排名落到软上限外的码旧 admitted 行会残留，被
                    # ``lt.promotion.collect_primary_candidates`` 台账兜底当入选补回。
                    # 数据故障拒写分支在事务前早退，不触发撤回（故障 ≠ 空结论）。
                    rerun_retracted = st.retract_rerun_admissions(
                        biz_date,
                        "lt_primary",
                        {str(row[2]) for row in admission if str(row[3]) == "admitted"},
                        reason="rerun_not_reproduced",
                        trace={"retracted_at": _dt.datetime.now(tz=_dt.UTC).isoformat()},
                        _commit=False,
                    )
                    generation = writer(lane, biz_date, batch_rows)
                    atomic_write_json(path, artifact)
                    file_replaced = True
            except Exception as exc:
                if file_replaced:
                    try:
                        if old_canonical is None:
                            path.unlink(missing_ok=True)
                        else:
                            atomic_write_file(path, lambda tmp: tmp.write_bytes(old_canonical))
                    except OSError as restore_error:
                        return _degraded(
                            f"lt_scan 恢复旧文件失败: {restore_error}",
                            preserve_previous=False,
                            publish_error=str(exc),
                        )
                logger.warning("lt_scan 发布失败，已保留旧结论: %s", str(exc)[:160])
                return _degraded(
                    f"lt_scan 发布失败，保留旧结论: {exc}",
                    preserve_previous=True,
                    publish_error=str(exc),
                )
        n_admitted = sum(1 for e in entries if e["final"]["admitted"])
        if rerun_retracted:
            logger.info(
                "lt_scan 同日重跑撤回上一轮旧准入 %d 只: %s",
                len(rerun_retracted),
                rerun_retracted,
            )
        message = (
            f"lt_scan 完成: 可投域 {len(codes)} 只, 评分成功 {covered} 只, "
            f"初筛入围 {n_admitted} 只 → {path}" + (f"; {finance_alarm}" if finance_alarm else "")
        )
        # LM-10：覆盖不足已提前拒写，此处记录财务输入降级。
        return {
            "ok": True,
            "degraded": bool(fin_ev.get("degraded")),
            "message": message,
            "stats": {
                **diag["stats"],
                "admitted_n": n_admitted,
                "rerun_retracted": rerun_retracted,
                "finance_alarm": finance_alarm,
                "lane": lane,
                "generation": generation,
                "feed": feed_stats,
                "market_input_pack": pack_stats,
                "pool_scan_output": {"content_sha256": canonical_sha256(artifact)},
                "path": str(path),
            },
        }
    finally:
        if own:
            st.close()


from my_trader_pkg.intel.lt.core_context import (  # 壳再导出
    _lt_paper_nav_series,
    _lt_position_peaks,
    _pe_context,
    apply_control_change_paths,
    core_admission_price,
    fill_missing_sector_ids,
    lt_core_data_gaps,
)
from my_trader_pkg.intel.lt.pe_context import _drawdown_positions
from my_trader_pkg.intel.lt.seed import seed_watch  # 壳再导出（导入面不变）


def run_lt_core(
    cfg: Any,
    today: _dt.date | None = None,
    *,
    store: Any = None,
    market_input_pack: Any = None,
    require_market_input_pack: bool = True,
    historical_date: _dt.date | None = None,
) -> dict[str, Any]:
    """lt_core 季度重组批: 观察池 × 逻辑假设 → 三乘数门槛 → 组合约束 → 缓冲带。

    只出文件/库内建议，不自动下单；EPS 情景缺失标 insufficient_hypothesis 不晋级。
    盘后批默认 ``require_market_input_pack=True``：价与财务只读包内深窗，SDK 零调用；包缺失/
    校验失败/深度不足显式降级并保留旧结论；历史回补只出产物、不写当前核心段。
    """
    from my_trader_pkg.intel.store import IntelStore

    # 业务日走**唯一生成者**（SPEC §8.1 `batch_key_source`；本议题 R1）。
    biz_date = business_day(today)
    pack_stats: dict[str, Any] = {}
    if market_input_pack is not None or require_market_input_pack:
        try:
            pack_stats = _validate_lt_pack(
                market_input_pack, biz_date, historical_date, batch="lt_core"
            )
        except MarketInputPackError as exc:
            logger.warning("lt_core 行情 pack 拒绝，保留旧结论: %s", str(exc)[:160])
            return _degraded(
                f"lt_core 行情 pack 拒绝: {exc} (保留旧结论不撤回)",
                preserve_previous=True,
                market_input_pack="blocked",
                market_input_pack_error=str(exc),
            )
    else:
        logger.warning("lt_core 未提供行情输入包，按既有实时腿口径直连行情（仅限非盘后批调用）")
    own = store is None
    st = store or IntelStore(cfg.db_path)
    try:
        try:
            watch = st.lt_pool_entries(layer="watch", active_only=True, as_of=biz_date)
            previous_core_rows = st.lt_pool_entries(layer="core", active_only=True, as_of=biz_date)
        except Exception as exc:
            logger.warning("lt_core 输入池读取失败，保留旧结论: %s", str(exc)[:160])
            return _degraded(
                f"lt_core 输入失败，保留旧结论: {exc}",
                preserve_previous=True,
                input_error=str(exc),
            )
        if not isinstance(watch, list) or not isinstance(previous_core_rows, list):
            return _degraded(
                "lt_core 输入池形态无效，保留旧结论",
                preserve_previous=True,
                input_error="invalid_pool_rows",
            )
        prev_core = {
            str(e["code"]) for e in previous_core_rows if isinstance(e, dict) and e.get("code")
        }
        watch_codes = [str(e["code"]) for e in watch]
        pe_diagnostics: dict[str, Any] = {}
        if market_input_pack is None:
            pe_ctx = _pe_context(cfg, watch_codes, biz_date)
        else:
            pe_ctx = _pe_context(
                cfg,
                watch_codes,
                biz_date,
                market_input_pack=market_input_pack,
                diagnostics=pe_diagnostics,
            )
        if is_unknown(pe_ctx):
            reason = str(getattr(pe_ctx, "reason", "") or "")[:200]
            return _degraded(
                f"lt_core PE 上下文输入失败，保留旧结论: {reason}",
                preserve_previous=True,
                input_error="pe_context_failed",
                input_error_detail=reason,
            )
        sector_of = {
            str(e["code"]): str((e.get("payload") or {}).get("sector_id") or "") for e in watch
        }
        # 晋级条目 payload 无 sector_id：用评分行 sector_ids 兜底（同 as-of 口径），
        # 否则该成员与同赛道成员的行业 PE 上限/赛道帽都按未知赛道处理（B-03）。
        fill_missing_sector_ids(sector_of, watch, st, biz_date)
        premium = float(getattr(cfg, "lt_pe_growth_premium", 1.0))
        peer_min = int(getattr(cfg, "lt_pe_peer_min", 3))
        ranked: list[dict[str, Any]] = []
        gate_rejects: dict[str, str] = {}
        pe_caps: dict[str, dict[str, Any]] = {}
        price_by_code: dict[str, float | None] = {}
        missing_price_codes: list[str] = []
        stale_codes: list[str] = []
        score_dates: dict[str, str] = {}
        from my_trader_pkg.intel.lt.promotion import manual_only_gap, second_signature_gap
        from my_trader_pkg.intel.pool_core_commit import (
            STALE_SCORE,
            retained_core_entry,
            score_is_stale,
        )

        for e in watch:
            if not isinstance(e, dict) or not e.get("code"):
                return _degraded(
                    "lt_core 观察池条目缺少 code，保留旧结论",
                    preserve_previous=True,
                    input_error="missing_code",
                )
            code = str(e["code"])
            if (e.get("payload") or {}).get("review_fit") is False:
                gate_rejects[code] = "review_rejected"
                continue
            if st.reentry_blocked(code, REENTRY_THEME, biz_date.isoformat(), as_of=biz_date):
                gate_rejects[code] = "cooldown"
                continue
            hyp = (
                st.lt_hypothesis_get(e["hypothesis_id"], as_of=biz_date)
                if e.get("hypothesis_id")
                else None
            )
            if hyp is not None and hyp.get("status") != "active":
                gate_rejects[code] = "inactive_hypothesis"
                continue
            try:
                score = st.lt_latest_score(
                    code, before=biz_date, written_by=biz_date + _dt.timedelta(days=1)
                )
            except Exception as exc:
                logger.warning(
                    "lt_core 评分输入读取失败 (%s)，保留旧结论: %s", code, str(exc)[:120]
                )
                return _degraded(
                    f"lt_core 评分输入失败 ({code})，保留旧结论: {exc}",
                    preserve_previous=True,
                    input_error="score_read_failed",
                    code=code,
                )
            if score is not None and score_is_stale(
                score, biz_date, cfg.lt_core_score_max_age_days
            ):  # LM-04: 旧评分与其价格不得支撑本季准入
                stale_codes.append(code)
                gate_rejects[code] = STALE_SCORE
                continue
            score_dates[code] = str((score or {}).get("biz_date") or "")[:10]
            price, price_reject = core_admission_price(score, biz_date, pe_ctx.get(code))
            if (
                not isinstance(price, (int, float))
                or isinstance(price, bool)
                or not math.isfinite(float(price))
                or float(price) <= 0
            ):
                # R1: 单只缺价只拒该成员；被拒成员照常进 gate_rejects 与准入台账， 全池无可定价候选时仍按批级失败。
                missing_price_codes.append(code)
                gate_rejects[code] = price_reject
                continue
            price_by_code[code] = float(price)
            if hyp is None:
                gate_rejects[code] = "no_hypothesis"
                continue
            manual_gap = manual_only_gap(e.get("payload"), score)
            if manual_gap:
                gate_rejects[code] = manual_gap
                continue
            sid = sector_of.get(code, "")
            peer_pes: list[float] = []
            for c, self_pe in pe_ctx.items():
                peer_v = self_pe.get("pe")
                if c != code and sid and peer_v is not None and sector_of.get(c) == sid:
                    peer_pes.append(float(peer_v))
            cap = capped_pe_target(
                pe_target=hyp.get("pe_target"),
                pe_bear=hyp.get("pe_bear"),
                industry_peer_pe=peer_pe_median(peer_pes, min_peers=peer_min),
                own_pe_p80=(pe_ctx.get(code) or {}).get("own_pe_p80"),
                own_pe_p10=(pe_ctx.get(code) or {}).get("own_pe_p10"),
                growth_premium=premium,
            )
            pe_caps[code] = cap
            upside = three_multiplier(
                eps_bull=hyp.get("eps_bull"),
                eps_neutral=hyp.get("eps_neutral"),
                eps_bear=hyp.get("eps_bear"),
                pe_target=cap.get("pe_target"),
                pe_bear=cap.get("pe_bear"),
                price=price,
            )
            passed, reason = core_gate(cfg, upside.get("neutral"), upside.get("bear"))
            if not passed:
                gate_rejects[code] = reason
                continue
            sign_gap = second_signature_gap(st, code, hyp, as_of=biz_date)
            if sign_gap:
                gate_rejects[code] = sign_gap
                continue
            ranked.append(
                {
                    "code": code,
                    "total_score": (score or {}).get("total_score") or 0.0,
                    "upside": upside,
                    "pe_cap": cap,
                    "sector_id": sid,
                    "hypothesis_id": e.get("hypothesis_id"),
                    "score_date": score_dates.get(code),
                }
            )
        retained = prev_core.intersection(set(missing_price_codes) | set(stale_codes))
        confirmed_exits = prev_core.intersection(gate_rejects) - retained
        data_gaps = lt_core_data_gaps(missing_price_codes, stale_codes)
        rebal = core_rebalance(cfg, prev_active=prev_core, ranked=ranked, retained=retained)
        if (
            (missing_price_codes or stale_codes)
            and not price_by_code
            and (not confirmed_exits and not rebal["exited"])
        ):
            return _degraded(
                "lt_core 观察池无可定价候选且无收缩结论可发布，保留旧结论",
                preserve_previous=True,
                input_error="missing_price" if missing_price_codes else STALE_SCORE,
                data_gaps=data_gaps,
            )
        # 单赛道占比护栏 (§9.1): 按数量代理占比, 超 30% 提示不截断 (只出建议)
        sector_counts: dict[str, int] = {}
        for code in retained:
            sector = sector_of.get(code, "")
            sector_counts[sector] = sector_counts.get(sector, 0) + 1
        for r in ranked:
            if r["code"] in rebal["admitted"]:
                sector_counts[r["sector_id"]] = sector_counts.get(r["sector_id"], 0) + 1
        warnings = [
            f"{sid}: {n}/{len(rebal['admitted'])}"
            for sid, n in sector_counts.items()
            if rebal["admitted"] and n / len(rebal["admitted"]) > cfg.lt_sector_cap_pct / 100.0
        ]
        # 组合约束引擎 (§9.1/REQ-L-035): 单票/单赛道/规模/风格/权益仓位带/ADV 容量
        # —— 只出建议结果 (violations/unknown 逐项留痕), 不改池成员也不下单。
        from my_trader_pkg.intel.lt import portfolio as lt_portfolio

        adv_map = {
            str(r["code"]): r.get("adv_20d")
            for r in st.universe_rows(biz_date)
            if r.get("in_investable")
        }
        admitted_members = [
            {
                "code": r["code"],
                "sector_id": r["sector_id"],
                "score": r["total_score"],
            }
            for r in ranked
            if r["code"] in rebal["admitted"]
        ]
        portfolio_view = lt_portfolio.build_lt_portfolio(
            cfg,
            admitted_members,
            adv_map=adv_map,
            sector_map={m["code"]: m["sector_id"] for m in admitted_members},
        )
        # 退出建议 (§8.3/REQ-L-036): 七类 exit_reason 数据驱动触发, 只出建议;
        # 兑现率场景由深度研究注入 (缺数据记 unknown, 不假装无事件)
        # as-of 读取（20261003 泳道审计 PS-06-F001，对齐本函数准入闸 F-1② 形态）：
        # 历史重放的退出建议不得吸入 biz_date 之后修订的假设版本（pe_target 改动
        # 可凭空造出/消掉 target_reached 建议）。当前 review_exits 调用不传
        # prices/scores，行为面暂不可触发 —— 本行为防御性对齐，随退出建议接线
        # 行情事实时一并生效；生产前向与不传 as_of 逐字节等价。
        hypo_map = {
            r["code"]: (
                st.lt_hypothesis_get(r["hypothesis_id"], as_of=biz_date)
                if r.get("hypothesis_id")
                else None
            )
            for r in ranked
        }
        exit_view = lt_portfolio.review_exits(
            cfg,
            [{"code": c, "target_price": None} for c in sorted(rebal["admitted"])],
            hypo={c: h for c, h in hypo_map.items() if h is not None},
            today=biz_date,
        )
        # 分批建仓计划 (§9.3/REQ-L-037): 新进成员按组合引擎最终权重产出建仓
        # 台阶 (观察仓 ≤2% → 逻辑验证 → 左侧每跌 15-20% 加批 → 右侧确认),
        # 只出建议不自动执行; 权重缺失 (violations/unknown 已留痕) 不编造计划。
        weights = portfolio_view.get("weights") or {}
        staged_by_code: dict[str, dict[str, Any]] = {}
        for code in sorted(rebal["entered"]):
            w = weights.get(code)
            if w is None:
                continue
            staged_by_code[code] = lt_portfolio.staged_entry_plan(
                cfg, float(w), price=price_by_code.get(code)
            )
        # 回撤复核 (§9.2/REQ-L-037): 组合净值取 lt paper 日报序列, 个股回撤取
        # 价格序列窗口峰值 vs 现价; 数据缺失诚实 unknown, 恒无机械止损。
        admitted_codes = sorted(rebal["admitted"])
        drawdown_diagnostics: dict[str, Any] = {}
        if market_input_pack is None:
            peaks = _lt_position_peaks(admitted_codes, biz_date)
        else:
            peaks = _lt_position_peaks(
                admitted_codes,
                biz_date,
                market_input_pack=market_input_pack,
                diagnostics=drawdown_diagnostics,
            )
        nav_series = _lt_paper_nav_series(cfg, biz_date)
        drawdown_view = lt_portfolio.drawdown_review(
            cfg,
            nav_series,
            _drawdown_positions(admitted_codes, price_by_code, peaks),
        )
        entries = [retained_core_entry(c, "lt_core", gate_rejects[c]) for c in sorted(retained)]
        for r in ranked:
            admitted = r["code"] in rebal["admitted"]
            # 单票仓帽 = 组合约束引擎最终权重 (§9.1/REQ-L-035, B3 验收线
            # "paper 消费该结果"): 权重缺失 (violations 已留痕) 才回退统一单票帽
            w = weights.get(r["code"]) if admitted else None
            position_cap = f"{float(w):g}%" if w is not None else f"{cfg.lt_single_cap_pct:g}%"
            entries.append(
                {
                    "code": r["code"],
                    "reviews": {
                        "lt_core": {
                            "score": r["total_score"],
                            "upside": r["upside"],
                            "sector_id": r["sector_id"],
                            "hypothesis_id": r.get("hypothesis_id"),
                            "score_date": r.get("score_date"),
                        }
                    },
                    "final": {
                        "admitted": admitted,
                        "needs_review": False,
                        "position_cap": position_cap,
                        "notes": "",
                    },
                }
            )
        cfg.lt_dir.mkdir(parents=True, exist_ok=True)
        path = cfg.lt_dir / f"lt_core_{biz_date.strftime('%Y%m%d')}.json"
        from my_trader_pkg.intel.lt.core_commit import lt_core_db_writes
        from my_trader_pkg.intel.pool_core_commit import SnapshotCompensationError as _Comp
        from my_trader_pkg.intel.pool_core_commit import commit_with_snapshot

        artifact = {
            "date": biz_date.isoformat(),
            "generated_at": _project_as_cn(_dt.datetime.now(tz=_dt.UTC)).isoformat(),
            "meta": {"engine": "lt.core-gate", "llm_enabled": False, "suggest_only": True},
            **({"market_input_pack": pack_stats} if pack_stats else {}),
            "gate_rejects": gate_rejects,
            "sector_warnings": warnings,
            "pe_caps": pe_caps,
            "pe_series_proxy": "历史收盘 ÷ 最新已披露全年口径 EPS (一致预期未接入, §14-4)",
            "score_max_age_days": cfg.lt_core_score_max_age_days,
            **({"data_gaps": data_gaps} if data_gaps else {}),
            "portfolio": portfolio_view,
            "exit_suggestions": exit_view,
            "staged_entries": staged_by_code,
            "drawdown_review": drawdown_view,
            "entries": entries,
        }
        if historical_date is not None:
            artifact.update(historical_backfill="db_writes_skipped", db_writes="skipped_historical")
        writes = lt_core_db_writes(
            st,
            biz_date,
            ranked=ranked,
            rebal=rebal,
            gate_rejects=gate_rejects,
            prev_core=prev_core,
            retained=retained,
            seasonal_reason=EXIT_SEASONAL_REVIEW,
            skip=historical_date is not None,
        )
        try:  # LM-06: 库写与快照同一事务边界, 任一失败库零改动
            path, _ = commit_with_snapshot(
                st, path, artifact, source="lt_core", conclusion_valid=True, db_writes=writes
            )
        except Exception as exc:
            logger.warning("lt_core 发布失败，保留旧结论: %s", str(exc)[:160])
            return _degraded(
                f"lt_core 发布失败，库未改动: {exc}",
                preserve_previous=not isinstance(exc, _Comp),
                publish_error=str(exc),
            )
        return {
            "ok": True,
            "degraded": False,
            "message": (
                f"lt_core 季度重组建议: 候选 {len(ranked)} 只, 通过门槛 准入 "
                f"{len(rebal['entered'])} 进 / {len(rebal['exited'])} 出, "
                f"在池 {len(rebal['admitted'])} 只; 门槛拒 {len(gate_rejects)} 只; "
                f"赛道护栏提示 {len(warnings)} 项; 组合约束 "
                f"越界 {len(portfolio_view.get('violations') or [])} / "
                f"存疑 {len(portfolio_view.get('unknown') or [])}; 退出建议 "
                f"{len(exit_view.get('suggestions') or [])} 条; 分批建仓计划 "
                f"{len(staged_by_code)} 条; 回撤复核触发 "
                f"{len(drawdown_view.get('review_list') or [])} 条 "
                f"(组合级 status={drawdown_view['portfolio']['status']}) "
                f"→ {path} (仅建议不部署)"
                + ("；部分候选缺价，按保留/退出规则发布" if data_gaps else "")
                + (
                    "；历史回补：只出建议产物，未改当前核心段"
                    if historical_date is not None
                    else ""
                )
            ),
            "stats": {
                "entered": len(rebal["entered"]),
                "exited": len(rebal["exited"]),
                "admitted": len(rebal["admitted"]),
                "gate_rejects": gate_rejects,
                "sector_warnings": warnings,
                "pe_capped_n": sum(1 for c in pe_caps.values() if c.get("capped")),
                "pe_fallback_n": sum(1 for c in pe_caps.values() if c.get("fallback")),
                "portfolio_checks": portfolio_view.get("checks"),
                "portfolio_violations_n": len(portfolio_view.get("violations") or []),
                "portfolio_unknown_n": len(portfolio_view.get("unknown") or []),
                "exit_suggestions_n": len(exit_view.get("suggestions") or []),
                "exit_unknown_n": len(exit_view.get("unknown") or []),
                "staged_plans_n": len(staged_by_code),
                "drawdown_portfolio_triggered": bool(drawdown_view["portfolio"]["triggered"]),
                "drawdown_portfolio_status": drawdown_view["portfolio"]["status"],
                "drawdown_review_n": len(drawdown_view["review_list"]),
                "path": str(path),
                **({"market_input_pack": pack_stats} if pack_stats else {}),
                **({"pe_context_diagnostics": pe_diagnostics} if pe_diagnostics else {}),
                **(
                    {"drawdown_peak_diagnostics": drawdown_diagnostics}
                    if drawdown_diagnostics
                    else {}
                ),
            },
        }
    finally:
        if own:
            st.close()


def run_lt_core_batch(cfg: Any, today: _dt.date | None, market_input_pack: Any) -> dict[str, Any]:
    """ARC-04 ``BatchContext`` 适配：盘后硬闸与历史日解析集中在实现侧。"""
    from my_trader_pkg.intel.run_batch import _backfill_historical_date

    return run_lt_core(
        cfg,
        today=today,
        market_input_pack=market_input_pack,
        require_market_input_pack=True,
        historical_date=_backfill_historical_date(market_input_pack, today),
    )


def lt_pool_file_path(cfg: Any, layer: str, biz_date: _dt.date) -> Path:
    """layer ∈ {primary, core} 落盘路径 (UI/paper provider 共用, 禁散落拼路径)."""
    if layer not in ("primary", "core"):
        raise ValueError(f"lt 文件层非法: {layer!r}")
    return cfg.lt_dir / f"lt_{layer}_{biz_date.strftime('%Y%m%d')}.json"


def payload_hash(entries: list[Any]) -> str:
    """池/验证产物载荷哈希 (幂等重跑一致): 仅对业务载荷计算, 不含
    generated_at 等运行期时间戳. 同输入重算同哈希 (sort_keys 归一双关).
    条目类型 Any: 调用方载荷形态不一 (dict / list / 汇总段混排), 与
    json.dumps 的混合容器口径一致 (各泳道自持一份是既定惯例, 勿跨泳道 import;
    自持豁免登记见 股票池跨泳道口径对照表_20260913.md 口径 9 —— C-06 登档).
    """
    canonical = json.dumps(entries, ensure_ascii=False, sort_keys=True, allow_nan=False)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


__all__ = [
    "EXIT_CROWDING_REVERSE",
    "EXIT_CYCLE_PEAK",
    "EXIT_EARNINGS_MISS",
    "EXIT_LOGIC_BROKEN",
    "EXIT_REGULATORY",
    "EXIT_SEASONAL_REVIEW",
    "EXIT_TARGET_REACHED",
    "EXIT_REASONS",
    "REENTRY_THEME",
    "lt_pool_file_path",
    "payload_hash",
    "run_lt_core",
    "run_lt_scan",
    "seed_watch",
]
