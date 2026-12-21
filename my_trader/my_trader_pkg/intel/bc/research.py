"""bc.watch 研究批编排（SPEC 20261130 §8 / §9）。

D 日盘后：读 ``bc_primary_D`` → 复盘 active watch 机械退出 → 短名单 → 证据包 →
第一签（DSH/注入）→ 逐条机械闸/冷却/容量 → 两签 → 报告 + ``bc.watch`` 落库。

纪律（§8.7）：
- ``research_failed ≠ watch_reject``：LLM 失败/非法只写 ``degraded``，不写 rejected；
- 失败矩阵逐行显式分支，不把旧报告冒充当日报告；
- 报告先写（事实），池 + 准入台账同事务（``IntelStore.bc_watch_batch``），任一步异常整批回滚，报告保留、库可重跑修复。

本模块**不做**短名单/闸判定本身（复用 ``bc.watch`` 纯函数），也不写报告 schema（复用 ``bc.research_report``）；
唯一 IO 是读 primary、调 LLM、写报告与两表；证据装配/输入读取/两签外壳在 ``bc.research_pack``（同包，签名不变）。
"""

from __future__ import annotations

import datetime as _dt
import json
import logging
import time
from pathlib import Path
from typing import Any, Mapping, Sequence

from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.common.unknown import Unknown, is_unknown
from my_trader_pkg.intel.bc import analog
from my_trader_pkg.intel.bc import bars as bcbars
from my_trader_pkg.intel.bc import exits as bcexits
from my_trader_pkg.intel.bc import hypotheses as bch
from my_trader_pkg.intel.bc import params as bcparams
from my_trader_pkg.intel.bc import research_guard as guard
from my_trader_pkg.intel.bc import research_pack as pack
from my_trader_pkg.intel.bc import research_replay as replay
from my_trader_pkg.intel.bc import research_report as rr
from my_trader_pkg.intel.bc import theme_strength as bctheme
from my_trader_pkg.intel.bc import watch as bcwatch
from my_trader_pkg.intel.bc import watch_exits
from my_trader_pkg.intel.bc.market_loader import _default_market_loader
from my_trader_pkg.intel.bc.pools import bc_pool_file_path
from my_trader_pkg.intel.bc.research_replay import apply_pool_op as _apply_pool_op
from my_trader_pkg.intel.bc.research_replay import entry_of as _entry_of
from my_trader_pkg.intel.bc.research_pack import (
    FIRST_PRESET,
    ResearchUnavailable,
    STORE_FAILURES,
    LlmFn,
)
from my_trader_pkg.intel.source_registry import business_day
from my_trader_pkg.market.trading_session import (
    is_trading_day,
    next_trading_day,
    previous_trading_day,
)

logger = logging.getLogger("intel.bc.research")


# 统计口径唯一实现在 research_report（人工二签同口径重算，禁止双写）。
_stats = rr.base_stats


def _result(
    *,
    ok: bool,
    degraded: bool,
    reason: str,
    stats: dict[str, Any],
    report_path: str | None = None,
) -> dict[str, Any]:
    # A-05：结局（含报告身份与研究哈希，审计 F4）进心跳供执行证明
    outcome = {"reason": reason, "report_path": report_path, **rr.outcome_identity(report_path)}
    return {
        "ok": ok,
        "degraded": degraded,
        "stats": {**stats, "reason": reason, "research_outcome": outcome},
        "reason": reason,
        "report_path": report_path,
    }


def _write_failure(cfg: Any, biz_date: _dt.date, reason: str, detail: Any) -> Path:
    """失败收据（不把失败写成空报告，§8.5/§10.2）。"""
    from my_trader_pkg.common.tz_utils import now_cn

    path = rr.failure_path(cfg, biz_date)
    atomic_write_json(
        path,
        {
            "schema_version": "bc_research_failure.v1",
            "biz_date": biz_date.isoformat(),
            "reason": reason,
            "detail": detail,
            "written_at": now_cn().isoformat(),
        },
    )
    return path


def _apply_exits(store: Any, exits: Sequence[Mapping[str, Any]], biz_date: _dt.date) -> int:
    """退出先落库（§8.2 步骤 2）：池状态 + admission ``exited`` 同事务。"""
    applied = 0
    if not exits:
        return 0
    day = biz_date.isoformat()
    with store.bc_watch_batch():
        for item in exits:
            code = str(item.get("code") or "")
            reason = str(item.get("exit_reason") or "")
            if not code or not reason:
                continue
            done = store.bc_pool_exit(
                code,
                "watch",
                exited_at=day,
                exit_reason=reason,
                _commit=False,
            )
            if not done:
                continue
            applied += 1
            store.log_admissions(
                [
                    (
                        day,
                        "bc_watch",
                        code,
                        "exited",
                        reason,
                        json.dumps(
                            {"detail": item.get("detail") or {}},
                            ensure_ascii=False,
                            allow_nan=False,
                        ),
                    )
                ],
                _commit=False,
            )
    return applied


def _exit_readouts(
    cfg: Any, store: Any, biz_date: _dt.date, rs: Sequence[Mapping[str, Any]], p: bcparams.BcParams
) -> tuple[
    Mapping[str, Any] | None,
    dict[str, Any],
    dict[str, float],
    dict[str, float],
    float | None,
    float | None,
    dict[str, Any],
]:
    """退出读数：环境行/全市场 bars/分档作顶表/逐票作顶额/接不住指数/接不住阈值/隔日校验。

    装配失败时调用方整体降级为「价格类退出闸本轮不判定」。
    """
    env_row = store.bc_env_by_date(biz_date)
    raw = env_row.get("overload_index") if isinstance(env_row, Mapping) else None
    overload = float(raw) if isinstance(raw, (int, float)) and not isinstance(raw, bool) else None
    if not rs:
        return env_row, {}, {}, {}, overload, None, {}
    # 接不住阈值与作顶分档表同文件、同 PIT 闸（C-04 残留：观察池退出此前只传指数不传阈值，
    # evaluate_exits 恒记 overload_threshold_missing ⇒「接不住」退出从未判定）。
    from my_trader_pkg.intel.bc.scan_helpers import top_turnover_table_pit_gated

    top_table, top_note = top_turnover_table_pit_gated(cfg, biz_date)
    if top_note:
        logger.info("bc.watch 退出读数：%s", top_note)
    overload_threshold = (
        bcexits.overload_threshold_from_table(top_table, biz_date) if top_table else None
    )
    universe = {str(r["code"]) for r in store.universe_rows(biz_date) or [] if r["in_investable"]}
    codes = sorted((universe | {str(row.get("code") or "") for row in rs}) - {""})
    market = _default_market_loader(cfg, codes, biz_date, jgjj_loader=lambda _syms: {}) or {}
    bars = dict(market.get("bars_by_code") or {})
    shares = market.get("float_shares_by_code") or {}
    as_of, days, cursor = biz_date.isoformat(), [], biz_date
    for _ in range(int(p.top_rolling_days)):
        days.append(cursor.isoformat())
        cursor = previous_trading_day(cursor)
    days.sort()
    table: dict[str, float] = {}
    if bars and shares:
        records = bcexits.top_turnover_records(bars, shares, p, trading_days=days, as_of=as_of)
        cells = bcexits.calibrate_top_turnover(records, p, trading_days=days, as_of=as_of)["table"]
        for name, cell in cells.items():
            amount = pack.finite_or_none(cell.get("amount"))
            if amount is not None and amount > 0:
                table[str(name)] = amount
    top_by_code: dict[str, float] = {}
    checks: dict[str, Any] = {}
    for row in rs:
        code = str(row.get("code") or "")
        by_day = {str(bar.biz_date): bar for bar in bcbars.as_bars(bars.get(code) or [])}
        shares_n = shares.get(code)
        usable = [bar for bar in by_day.values() if str(bar.biz_date) <= as_of]
        if usable and isinstance(shares_n, (int, float)) and not isinstance(shares_n, bool):
            value = table.get(p.bucket_of(usable[-1].close * float(shares_n)))
            if value is not None:
                top_by_code[code] = value
        # 隔日溢价（D-11，2026-12-03 用户裁决 R11 选 B；SPEC §9.4）：T+1=入池日 entered_at 开盘对
        # 昨收=研究日 D 收盘，入池日当晚即判（旧口径误比 T+2 开盘与 T+1 收盘）。
        # 单行 entered_at 脏值只降级该行的隔日读数，不得清空整批价格退出证据。
        try:
            day = _dt.date.fromisoformat(str(row.get("entered_at") or ""))
        except ValueError:
            logger.warning(
                "bc.watch 退出读数跳过脏 entered_at: code=%s value=%r", code, row.get("entered_at")
            )
            continue
        prev = previous_trading_day(day)
        if day <= biz_date and day.isoformat() in by_day and prev.isoformat() in by_day:
            checks[code] = (by_day[day.isoformat()].open, by_day[prev.isoformat()].close)
    return env_row, bars, table, top_by_code, overload, overload_threshold, checks


def _reuse_stats(report: Mapping[str, Any]) -> dict[str, Any]:
    raw = report.get("stats")
    raw = raw if isinstance(raw, Mapping) else {}
    return _stats(
        candidates_n=int(raw.get("candidates_n") or 0),
        researched_n=int(raw.get("researched_n") or 0),
        admitted_n=int(raw.get("admitted_n") or 0),
        rejected_n=int(raw.get("rejected_n") or 0),
        pending_n=int(raw.get("pending_n") or 0),
        invalid_n=int(raw.get("invalid_n") or 0),
        deferred_n=int(raw.get("deferred_n") or 0),
        exits_n=int(raw.get("exits_n") or 0),
        llm_status="reused",
        reason="reused_report",
    )


# ---------------------------------------------------------------------------
# 批入口
# ---------------------------------------------------------------------------


def _analog_hint(
    *,
    code: str,
    candidate: Mapping[str, Any],
    factors_row: Mapping[str, Any] | None,
    env_row: Mapping[str, Any] | None,
    cases: Sequence[Mapping[str, Any]],
    params: bcparams.BcParams,
) -> dict[str, Any]:
    """逐候选机械对标提示：合并 ``bc_scan`` 特征后只读案例库，不编造。"""
    reviews = candidate.get("reviews")
    review = reviews.get("bc_scan") if isinstance(reviews, Mapping) else {}
    review = review if isinstance(review, Mapping) else {}
    feature_row = dict(factors_row or {})
    for key in ("board_count", "industry", "recog_score", "pattern_hits"):
        if feature_row.get(key) is None and review.get(key) is not None:
            feature_row[key] = review[key]
    features = analog.candidate_features(
        code=code,
        factors_row=feature_row,
        env_row=env_row,
        industry=feature_row.get("industry"),
        bars=None,
        params=params,
    )
    return analog.analog_payload(candidate=features, cases=cases)


def run_bc_research(
    cfg: Any,
    today: _dt.date | None = None,
    *,
    store: Any = None,
    params: bcparams.BcParams | None = None,
    llm: LlmFn | None = None,
    second_llm: LlmFn | None = None,
    force: bool = False,
) -> dict[str, Any]:
    """D 日盘后研究批：复盘退出 → 短名单 → 研究 → 机械闸 → 双签 → bc.watch 落库。"""
    from my_trader_pkg.common.tz_utils import now_cn
    from my_trader_pkg.intel.store import IntelStore

    started = time.perf_counter()
    p = params or bcparams.load_bc_params()
    own = store is None
    st = store or IntelStore(cfg.db_path)

    def _elapsed() -> float:
        return round(time.perf_counter() - started, 3)

    try:
        now = now_cn()
        biz_date = business_day(today, now=None if today is not None else now)
        if not is_trading_day(_dt.datetime.combine(biz_date, _dt.time(10))):
            return _result(
                ok=True,
                degraded=False,
                reason="non_trading_day",
                stats=_stats(llm_status="skipped", elapsed_s=_elapsed()),
            )
        use_date = next_trading_day(biz_date)
        report_file = rr.report_path(cfg, biz_date)

        # ---- 输入读取（失败矩阵第 1 行：失败收据，不写 watch） ----
        primary_path = bc_pool_file_path(cfg, "bc.scan", biz_date)
        primary, scan_reason = pack.load_primary(primary_path, st, biz_date)
        if primary is None:
            _write_failure(cfg, biz_date, scan_reason, {"path": str(primary_path)})
            return _result(
                ok=False,
                degraded=False,
                reason=scan_reason,
                stats=_stats(llm_status="skipped", elapsed_s=_elapsed()),
                report_path=None,
            )
        scan_id = str(primary.get("scan_id") or "")
        source_hash = primary.get("payload_hash")
        if not isinstance(source_hash, str):
            source_hash = ""

        # ---- 同日复用（§8.6）：只对「有效结论 + 同日同 scan_id/payload_hash」复用；
        # 降级空报告（unavailable/invalid/source_degraded）不是研究结论，19:10 重试槽
        # 不得据其空转（§8.8），一律 rev+1 归档后重研；人工签不得被覆盖（D-03，见 research_guard） ----
        existing: dict[str, Any] | None = None
        human: set[str] = set()
        try:
            if report_file.exists():
                existing = rr.load_report(cfg, biz_date)
            rev = rr.next_rev(cfg, biz_date, existing)  # 含归档：当前报告缺失也不倒退（N2）
            reuse = guard.reuse_reason(
                cfg, biz_date, existing, scan_id=scan_id, payload_hash=source_hash, force=force
            )
        except rr.ReportError as exc:
            _write_failure(cfg, biz_date, "report_unreadable", {"error": str(exc)})
            return _result(
                ok=False,
                degraded=False,
                reason="report_unreadable",
                stats=_stats(llm_status="skipped", elapsed_s=_elapsed()),
                report_path=None,
            )
        if existing is not None:
            if reuse:
                # 复用前核池已按该报告落库（池写失败后的重试槽）；缺口只重放池写，不调 LLM。
                stats = _reuse_stats(existing)
                if reuse == guard.REUSED_REPORT:
                    failure, replayed = replay.reuse_pool_outcome(
                        cfg,
                        st,
                        existing,
                        primary=primary,
                        biz_date=biz_date,
                        use_date=use_date,
                        params=p,
                    )
                    if replayed:
                        stats["pool_replayed"] = True
                    if failure:
                        return _result(
                            ok=False,
                            degraded=True,
                            reason=failure,
                            stats=stats,
                            report_path=str(report_file),
                        )
                return _result(
                    ok=True,
                    degraded=bool(existing.get("degraded")),
                    reason=reuse,
                    stats=stats,
                    report_path=str(report_file),
                )
            human = guard.human_signed_codes(existing)
            if human and force:
                blocked = {"blocked": "manual_sign_present", "preserve_previous": True}
                return {
                    **_result(
                        ok=False,
                        degraded=False,
                        reason="manual_sign_present",
                        stats=_stats(llm_status="skipped", elapsed_s=_elapsed(), **blocked),
                    ),
                    **blocked,
                }
            logger.info("bc_research 既有报告不复用，按 rev=%d 重研", rev)

        # ---- 复盘 active watch（退出先落库再研究） ----
        active_rows = [
            entry
            for entry in st.bc_pool_entries(layer="watch", active_only=True) or []
            if isinstance(entry, Mapping)
        ]
        # ---- 价格类退出读数装配（行情/存储失败只降级读数，不中断批） ----
        try:
            (
                env_row,
                bars,
                table,
                top_by_code,
                overload,
                overload_threshold,
                checks,
            ) = _exit_readouts(cfg, st, biz_date, active_rows, p)
        except STORE_FAILURES + (RuntimeError, OSError, KeyError, ValueError) as exc:
            logger.warning("bc.watch 退出读数装配失败（价格类退出闸本轮不判定）: %r", exc)
            env_row, bars, table, top_by_code, overload, overload_threshold, checks = (
                None,
                {},
                {},
                {},
                None,
                None,
                {},
            )
        logger.info("退出读数 b/tab/n=%d/%d/%d", len(bars), len(table), len(checks))
        try:
            exits = watch_exits.plan_exits(
                active_rows,
                store=st,
                biz_date=biz_date,
                params=p,
                bars=bars,
                top_turnover_by_code=top_by_code,
                overload_index=overload,
                overload_threshold=overload_threshold,
                next_day_checks=checks,
            )
        except STORE_FAILURES as exc:
            logger.warning("bc.watch 退出判定异常（本轮跳过退出，不误退出）: %r", exc)
            exits = []
        try:
            exits_n = _apply_exits(st, exits, biz_date)
        except STORE_FAILURES as exc:
            logger.error("bc.watch 退出落库失败，整批回滚: %r", exc)
            return _result(
                ok=False,
                degraded=True,
                reason="exit_write_failed",
                stats=_stats(llm_status="skipped", elapsed_s=_elapsed()),
                report_path=None,
            )
        exited_codes = {str(item.get("code") or "") for item in exits} | guard.rerun_codes(
            active_rows, biz_date, human, rerun=existing is not None
        )  # D-04：同日上一版入池码本版重研，不按「已在池」挤出短名单/容量
        active_codes = [
            str(entry.get("code") or "")
            for entry in active_rows
            if str(entry.get("code") or "") not in exited_codes
        ]

        def _write_empty(research_status: str, degraded: bool, reason: str) -> dict[str, Any]:
            # 人工签条目带入后必须按最终 entries 重算统计（不能沿用空列表口径）。
            entries = guard.keep_human_entries([], existing, human, rev=rev)
            stats = rr.final_stats(
                {
                    "entries": entries,
                    "stats": {
                        "exits_n": exits_n,
                        "elapsed_s": _elapsed(),
                        "llm_status": "skipped",
                        "reason": reason,
                    },
                },
                exits_n=exits_n,
                llm_status="skipped",
            )
            report = rr.build_report(
                day=biz_date,
                use_date=use_date,
                scan_id=scan_id,
                source_payload_hash=source_hash,
                source_path=primary_path,
                entries=entries,
                stats=stats,
                rev=rev,
                degraded=degraded,
                research_status=research_status,
                reason=reason,
            )
            path, failed = guard.write_or_fail(cfg, report, existing)
            return _result(
                ok=not failed,
                degraded=degraded or bool(failed),
                reason=failed or reason,
                stats=stats,
                report_path=path,
            )

        # ---- 扫描降级（失败矩阵第 2 行）：写报告、不写新 watch ----
        if bool(primary.get("degraded")):
            return _write_empty("source_degraded", True, "source_degraded")
        # ---- 短名单 / 环境闸 / 无候选（失败矩阵第 3-4 行） ----
        admissions = pack.load_admissions(st, biz_date)
        admissions_map: Mapping[str, str] = {}
        if is_unknown(admissions):
            # 台账不可读 ≠ 当日零否决：不据此排除，显式留痕后按空台账继续。
            logger.warning(
                "bc_scan 准入台账不可读：短名单不据此排除，按空台账继续（原因见上条日志）"
            )
        else:
            admissions_map = admissions
        shortlist, select_reason = bcwatch.select_shortlist(
            primary, admissions_map, active_codes, p
        )
        if select_reason in {"env_gate_closed", "no_candidate", "scan_degraded"}:
            done = _write_empty("ok", False, select_reason)
            # 审计 Y1：同日重跑「无候选」是有效空结论，仍按版撤回（pool_write_retract_guard
            # §3）；环境闸关闭不撤回：SPEC §9.4 环境闸只暂停新研究/新开仓，不是 watch 退出理由。
            # 写报告失败（基线变/版本冲突/归档失败）不是空结论：不撤回上一版，原样回失败码。
            if select_reason != "no_candidate" or existing is None or not done["ok"]:
                return done
            try:
                with st.bc_watch_batch():
                    guard.supersede_previous(
                        st, [], human, report=rr.load_report(cfg, biz_date), biz_date=biz_date
                    )
            except STORE_FAILURES + (rr.ReportError,) as exc:
                logger.error("bc.watch 无候选撤回上一版失败（整批回滚，报告保留）: %r", exc)
                return _result(
                    ok=False,
                    degraded=True,
                    reason="pool_write_failed",
                    stats=done["stats"],
                    report_path=done["report_path"],
                )
            return done
        codes = [str(candidate.get("code") or "") for candidate in shortlist]
        theme_by_code, bars_by_code = bctheme.pack_readings(biz_date, shortlist)
        # ---- 证据包 + 第一签 ----
        factors = pack.load_factors(st, biz_date)
        factors_map: Mapping[str, Mapping[str, Any]] = {}
        if is_unknown(factors):
            logger.warning(
                "bc_factors_daily 不可读：证据包记 missing，按缺行继续（原因见上条日志）"
            )
        else:
            factors_map = factors
        hypotheses = pack.load_hypotheses(st)
        hypotheses_map: Mapping[str, Mapping[str, Any]] = {}
        if is_unknown(hypotheses):
            logger.warning("bc_hypotheses 不可读：证据包记 missing，按缺行继续（原因见上条日志）")
        else:
            hypotheses_map = hypotheses
        try:
            st_env_row = st.st_env_by_date(biz_date.isoformat())
        except STORE_FAILURES as exc:
            logger.warning("st_env 读取失败（证据包记 missing）: %r", exc)
            st_env_row = None
        try:
            # 2026-12-09 用户裁决：非冰点日的冰点次日广度记 not_applicable 而非 missing。
            # 适用性按前一交易日档位判定；读不到按缺失处理（不猜）。
            prev_env_row = st.bc_env_by_date(previous_trading_day(biz_date))
        except STORE_FAILURES as exc:
            logger.warning("前一交易日 bc_env 读取失败（广度代理按缺失处理）: %r", exc)
            prev_env_row = None
        # ---- 历史对标案例库：整批只读一次（读失败不阻断，逐条记 analog_error） ----
        cases_unreadable = False
        try:
            case_pack = analog.load_cases(cfg)
        except STORE_FAILURES as exc:  # 文件读取失败按无库处理并留痕
            logger.warning("analog 案例库读取失败（对标记 unavailable）: %r", exc)
            case_pack = {"cases": []}
            cases_unreadable = True
        analog_cases: Sequence[Mapping[str, Any]] = case_pack.get("cases") or []
        evidence_by_code: dict[str, dict[str, Any]] = {}
        evidence_list: list[dict[str, Any]] = []
        for candidate in shortlist:
            code = str(candidate.get("code") or "")
            hint: dict[str, Any]
            if cases_unreadable:
                hint = {"status": "unavailable", "unavailable_reason": "analog_error"}
            else:
                try:
                    hint = _analog_hint(
                        code=code,
                        candidate=candidate,
                        factors_row=factors_map.get(code),
                        env_row=env_row,
                        cases=analog_cases,
                        params=p,
                    )
                except STORE_FAILURES as exc:  # 已含 ValueError：异常类型见 research_pack
                    # 单条对标异常只降级本条（不阻断整批、不编造对标）。
                    logger.warning("analog 对标计算异常（%s 记 analog_error）: %r", code, exc)
                    hint = {"status": "unavailable", "unavailable_reason": "analog_error"}
            evidence = pack.assemble_evidence(
                code=code,
                candidate=candidate,
                primary=primary,
                primary_path=primary_path,
                factors_row=factors_map.get(code),
                env_row=env_row,
                prev_env_row=prev_env_row,
                st_env_row=st_env_row,
                analog_hint=hint,
                theme_strength=theme_by_code.get(code),
                bars_summary=bars_by_code.get(code),
                params=p,
                hypothesis=hypotheses_map.get(bch.make_hypothesis_id(biz_date, code)),
                use_date=use_date,
            )
            evidence_by_code[code] = evidence
            evidence_list.append(evidence)
        payload = pack.build_first_payload(
            biz_date=biz_date,
            use_date=use_date,
            codes=codes,
            evidence_list=evidence_list,
            params=p,
        )
        llm_fn = llm or pack.default_first_llm
        try:
            response, split_retry = pack.call_first_sign_with_split(llm_fn, payload)
        except ResearchUnavailable as exc:
            # §8.7「LLM 调用/超时/凭证失败/拆批后仍不可用」：degraded，不写 rejected。
            logger.warning("第一签不可用（§8.7 degraded）: %s", exc)
            return _write_empty("unavailable", True, "research_unavailable")
        llm_status = "ok_split_retry" if split_retry else "ok"
        # ---- 报告校验（整批非法 → invalid；逐条隔离 → research_invalid） ----
        analog_hints = {e["code"]: e["analog_hint"] for e in evidence_by_code.values()}
        try:
            valid, invalid = bcwatch.validate_verdicts_isolated(
                response, codes, p, use_date=use_date, analog_hints=analog_hints
            )
        except bcwatch.WatchError as exc:
            logger.warning("第一签整体非法: %s", exc)
            return _write_empty("invalid", True, "research_invalid")
        if not valid:
            llm_status = "invalid"
            invalid_entries = [
                pack.invalid_entry(
                    code=code,
                    detail=invalid[code],
                    hypothesis_id=bch.make_hypothesis_id(biz_date, code),
                )
                for code in codes
            ]
            invalid_entries.sort(key=lambda item: item["code"])
            stats = _stats(
                candidates_n=len(codes),
                researched_n=0,
                rejected_n=0,
                pending_n=0,
                invalid_n=len(invalid_entries),
                exits_n=exits_n,
                llm_status=llm_status,
                elapsed_s=_elapsed(),
            )
            report = rr.build_report(
                day=biz_date,
                use_date=use_date,
                scan_id=scan_id,
                source_payload_hash=source_hash,
                source_path=primary_path,
                entries=guard.keep_human_entries(invalid_entries, existing, human, rev=rev),
                stats=stats,
                rev=rev,
                degraded=True,
                research_status="invalid",
                reason="research_invalid",
            )
            path, failed = guard.write_or_fail(cfg, report, existing)
            return _result(
                ok=not failed,
                degraded=True,
                reason=failed or "research_invalid",
                stats=stats,
                report_path=path,
            )
        if invalid:
            llm_status = "partial_invalid"
        # ---- 机械闸 / 冷却 / 容量（§9.2；命中即停，不进入两签） ----
        outcome: dict[str, dict[str, Any]] = {}
        slots = len(active_codes)
        for candidate in shortlist:
            code = str(candidate.get("code") or "")
            if code in invalid:
                outcome[code] = {"kind": "invalid"}
                continue
            if code in human:  # 审计 Y4：人工签码不占容量、不调第二签，结论只进 sign_history
                outcome[code] = {"kind": "pending", "reason": "human_signed"}
                continue
            verdict = valid[code]
            model_decision = str(verdict.get("decision") or "")
            if model_decision in {"watch_pending", "watch_reject"}:
                veto = bcwatch.dim_veto_reason(verdict) if model_decision == "watch_pending" else ""
                if model_decision == "watch_reject" or veto:
                    outcome[code] = {"kind": "rejected", "reason": veto or "research_reject"}
                else:
                    outcome[code] = {"kind": "pending", "reason": "model_pending"}
                continue
            # 机械闸第 4 条 (§9.2-4/C12)：假设须存在且 open；Unknown 不误拒，缺失/非 open 受控 rejected。
            hyp_id = bch.make_hypothesis_id(biz_date, code)
            binding_ok, binding_reason = bcwatch.check_hypothesis_binding(hypotheses, hyp_id)
            if not binding_ok:
                outcome[code] = {"kind": "rejected", "reason": binding_reason}
                continue
            entry_ref = pack.finite_or_none(
                ((evidence_by_code.get(code) or {}).get("derived") or {}).get("entry_ref")
            )
            gate_ok, gate_reason = bcwatch.watch_gate(
                verdict, p, use_date=use_date, entry_ref=entry_ref
            )
            if not gate_ok:
                outcome[code] = {"kind": "rejected", "reason": gate_reason}
                continue
            cooldown = _in_cooldown(st, code, biz_date, p)
            if is_unknown(cooldown):
                logger.warning(
                    "bc_pool_entry 冷却状态不可判：按不在冷却继续（不误拒，原因见上条日志）"
                )
            if cooldown is True:
                outcome[code] = {"kind": "rejected", "reason": "in_cooldown"}
                continue
            if slots >= int(p.watch_max_active):
                outcome[code] = {"kind": "deferred", "reason": "capacity_full"}
                continue
            slots += 1
            outcome[code] = {"kind": "admit", "gate": {"ok": True, "reason": gate_reason}}

        # ---- 组装报告条目（研究字段此刻定稿，两签不改 research_sha256） ----
        entries: list[dict[str, Any]] = []
        for candidate in shortlist:
            code = str(candidate.get("code") or "")
            hyp_id = bch.make_hypothesis_id(biz_date, code)
            item = outcome[code]
            if item["kind"] == "invalid":
                entries.append(
                    pack.invalid_entry(code=code, detail=invalid[code], hypothesis_id=hyp_id)
                )
            elif item["kind"] == "pending":
                entries.append(
                    pack.base_entry(
                        code=code,
                        verdict=valid[code],
                        hypothesis_id=hyp_id,
                        status="watch_pending",
                        admission_state="pending",
                        admission_reason=item["reason"],
                    )
                )
            elif item["kind"] == "rejected":
                rejected_entry = pack.base_entry(
                    code=code,
                    verdict=valid[code],
                    hypothesis_id=hyp_id,
                    status="watch_rejected",
                    admission_state="rejected",
                    admission_reason=item["reason"],
                    model_decision=str(valid[code].get("decision") or ""),
                )
                rejected_entry["decision"] = "watch_reject"
                entries.append(rejected_entry)
            elif item["kind"] == "deferred":
                deferred_entry = pack.base_entry(
                    code=code,
                    verdict=valid[code],
                    hypothesis_id=hyp_id,
                    status="deferred_capacity",
                    admission_state="deferred",
                    admission_reason=item["reason"],
                )
                entries.append(deferred_entry)
            else:
                entries.append(
                    pack.base_entry(
                        code=code,
                        verdict=valid[code],
                        hypothesis_id=hyp_id,
                        status="watch_pending",
                        admission_state="pending",
                        admission_reason="pending_second_sign",
                    )
                )
        # 人工签条目须在建报告前并入（审计 Y3）：哈希一次定稿，两签绑定终版 research_sha256。
        entries = guard.keep_human_entries(entries, existing, human, rev=rev)
        stats = _stats(
            candidates_n=len(codes),
            researched_n=len(valid),
            exits_n=exits_n,
            llm_status=llm_status,
            elapsed_s=_elapsed(),
        )
        report = rr.build_report(
            day=biz_date,
            use_date=use_date,
            scan_id=scan_id,
            source_payload_hash=source_hash,
            source_path=primary_path,
            entries=entries,
            stats=stats,
            rev=rev,
            degraded=False,
            research_status="ok",
            reason="ok",
        )

        # ---- 两签（准入成功路径）：第一签模型签 + 第二签 ----
        pool_ops: list[dict[str, Any]] = []
        # 本版对该码是失败形态（条目无效 / 第二签不可用）：不据此撤回上一版准入（审计 Y2）
        held = {code for code, item in outcome.items() if item["kind"] == "invalid"}
        second_fn = second_llm or pack.default_second_llm
        for candidate in shortlist:
            code = str(candidate.get("code") or "")
            item = outcome[code]
            if item["kind"] != "admit":
                continue
            verdict = valid[code]
            evidence = evidence_by_code[code]
            # 条目存在性由 rr.apply_first_sign 内部 _require_entry fail-closed 保证（同源）。
            report = rr.apply_first_sign(
                report,
                code=code,
                source="model",
                signer=p.research_model,
                decision=str(verdict.get("decision") or "watch_admit"),
                input_sha256=str(evidence.get("evidence_sha256") or ""),
            )
            decision = "pending"
            reason = "await_human_sign"
            supplemental: list[Any] = []
            if p.second_sign_mode == "human_then_model":
                try:
                    second_response = pack.call_second_sign(
                        second_fn,
                        pack.second_sign_payload(
                            code=code,
                            verdict=verdict,
                            evidence=evidence,
                            gate=item["gate"],
                            params=p,
                        ),
                    )
                    decision, reason, supplemental = pack.second_verdict(second_response, code)
                except ResearchUnavailable as exc:
                    logger.warning("第二签不可用（%s 落 pending）: %s", code, exc)
                    decision, reason, supplemental = "pending", "second_sign_unavailable", []
                if reason in guard.SECOND_SIGN_FAILURES:  # 复审 N1：非法响应不抛异常，同属失败形态
                    held.add(code)
            report = rr.apply_second_sign(
                report,
                code=code,
                decision=decision,
                source="model",
                signer=p.research_model,
                reason=reason,
                supplemental_evidence=supplemental,
            )
            entry = _require_entry(report, code)
            if decision == "approve":
                entry["admission_state"] = "active"
                entry["admission_reason"] = "watch_admit"
                pool_ops.append(
                    {
                        "code": code,
                        "decision": "admitted",
                        "reason": "watch_admit",
                        "verdict": verdict,
                        "entry_ref": evidence["derived"]["entry_ref"],
                    }
                )
            elif decision == "reject":
                entry["admission_state"] = "rejected"
                entry["admission_reason"] = "second_sign_reject"
                pool_ops.append(
                    {
                        "code": code,
                        "decision": "rejected",
                        "reason": "second_sign_reject",
                    }
                )
            else:
                entry["admission_state"] = "pending"
                entry["admission_reason"] = "second_sign_pending"

        # rejected（模型否决/机械闸不过）也要写 admission `rejected`
        for candidate in shortlist:
            code = str(candidate.get("code") or "")
            item = outcome[code]
            if item["kind"] == "rejected":
                pool_ops.append(
                    {
                        "code": code,
                        "decision": "rejected",
                        "reason": str(item["reason"]),
                    }
                )

        report["stats"] = rr.final_stats(report, exits_n=exits_n, llm_status=llm_status)
        report = rr.seal(report)
        report_path, failed = guard.write_or_fail(cfg, report, existing)
        if failed:
            return _result(
                ok=False,
                degraded=True,
                reason=failed,
                stats=rr.final_stats(report, exits_n=exits_n, llm_status=llm_status),
                report_path=None,
            )

        # ---- 池 + 准入台账同事务（失败整批回滚；报告保留） ----
        try:
            with st.bc_watch_batch():
                guard.supersede_previous(
                    st, pool_ops, human, report=report, biz_date=biz_date, held=held
                )
                for op in [op for op in pool_ops if op["code"] not in human]:  # 不改人工决定
                    _apply_pool_op(
                        st,
                        op,
                        report=report,
                        primary=primary,
                        evidence_by_code=evidence_by_code,
                        biz_date=biz_date,
                        use_date=use_date,
                        params=p,
                    )
        except STORE_FAILURES as exc:
            logger.error("bc.watch 落库失败，整批回滚（报告保留）: %r", exc)
            return _result(
                ok=False,
                degraded=True,
                reason="pool_write_failed",
                stats=rr.final_stats(report, exits_n=exits_n, llm_status=llm_status),
                report_path=str(report_path),
            )
        final_stats = rr.final_stats(report, exits_n=exits_n, llm_status=llm_status)
        if invalid:
            return _result(
                ok=True,
                degraded=False,
                reason="research_partial_invalid",
                stats=final_stats,
                report_path=str(report_path),
            )
        return _result(
            ok=True,
            degraded=False,
            reason="ok",
            stats=final_stats,
            report_path=str(report_path),
        )
    finally:
        if own:
            st.close()


# ---------------------------------------------------------------------------
# 落库辅助
# ---------------------------------------------------------------------------


def _require_entry(report: Mapping[str, Any], code: str) -> dict[str, Any]:
    """两签硬不变量：报告缺条目即 fail-closed（与 ``rr`` 同语义，抽出以便单测直接覆盖）。"""
    entry = _entry_of(report, code)
    if entry is None:
        raise rr.ReportError(f"报告缺少代码: {code}")
    return entry


def _in_cooldown(
    store: Any, code: str, biz_date: _dt.date, params: bcparams.BcParams
) -> bool | Unknown:
    """再入冷却（§9.4）：已退出且 ``exited_at`` 距业务日 < 冷却交易日数；不可判 → ``Unknown``。"""
    if int(params.watch_reentry_cooldown_days) <= 0:
        return False
    try:
        row = store.bc_pool_entry(code, "watch")
    except STORE_FAILURES as exc:
        logger.warning("bc_pool_entry 不可读（冷却状态未知）: %r", exc)
        return Unknown(f"bc_pool_entry unreadable: {exc}")
    if not isinstance(row, Mapping) or row.get("exit_reason") == watch_exits.EXIT_SUPERSEDED:
        return False
    if not row.get("exited_at"):
        return False
    exited = str(row.get("exited_at"))
    try:
        exited_day = _dt.date.fromisoformat(exited)
    except ValueError:
        return Unknown(f"exited_at 非 ISO 日期: {exited!r}")
    cursor = biz_date
    elapsed = 0
    while cursor > exited_day:
        cursor = previous_trading_day(cursor)
        elapsed += 1
        # 脏 exited_at（远古日期）不得无界回溯：超过 60 交易日按 Unknown 交回调用方。
        if elapsed > 60:
            return Unknown(f"冷却回溯超过 60 个交易日: exited_at={exited}")
    return elapsed < int(params.watch_reentry_cooldown_days)


__all__ = [
    "FIRST_PRESET",
    "ResearchUnavailable",
    "run_bc_research",
]
