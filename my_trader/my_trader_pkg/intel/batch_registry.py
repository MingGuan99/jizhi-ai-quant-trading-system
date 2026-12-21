"""intel 批注册表与统一分发器（ARC-04）。

``run_batch._run_main_with_cfg`` 原先用 if/elif 长链分发 48 个注册批，异常在各分支裸冒
（thermometer 抛错与正常空结果在外层没有一致的业务日失败收据）。本模块把「注册名 →
可执行注册项」收成 :data:`BATCH_REGISTRY`，由 :func:`dispatch` 统一执行，并为每个注册名
提供同一异常边界：未处理异常 → ``ok=False`` 的致命批结果，由 ``run_batch`` 公共尾落同一
份业务日心跳（``rc=2`` / ``ok=False`` / ``business_day``），不新增第二套心跳文件。

约束：各分支参数、退出码与既有特例逐字保留；忙锁不覆盖主心跳、提前返回只落一次仍由公共尾承担；
``run_batch`` 受 ``python_large_files`` 棘轮（只减不增），分发面整体迁出本模块（≤1000 行）；既有测试经 ``setattr(run_batch, ...)`` patch 壳内符号，本模块一律经 :func:`_rb` **调用时**解析壳，不缓存函数对象。
"""

from __future__ import annotations

import datetime as _dt
import logging
from dataclasses import dataclass, field
from datetime import date
from typing import Any, Callable

from my_trader_pkg.common.tz_utils import CN_TZ
from my_trader_pkg.intel.preopen_pool_refresh import mt_pool_biz_date, run_preopen_pool_refresh
from my_trader_pkg.intel.store import IntelStore

logger = logging.getLogger("intel.run_batch")


@dataclass
class BatchResult:
    batch: str
    ok: bool = True
    degraded: bool = False
    message: str = ""
    stats: dict[str, Any] = field(default_factory=dict)


@dataclass(slots=True)
class BatchContext:
    """一次批执行的共享上下文（启动段已完成的解析结果）。"""

    batch: str
    cfg: Any
    args: Any
    heartbeat_today: date
    market_input_pack: Any = None
    market_input_evidence: dict[str, Any] = field(default_factory=dict)
    daily_market: Any = None
    daily_market_evidence: dict[str, Any] = field(default_factory=dict)
    market_schedule: dict[str, Any] = field(default_factory=dict)


Handler = Callable[[BatchContext], "BatchResult | int"]


def _rb() -> Any:
    """调用时解析 ``run_batch`` 壳。

    既有测试与运维面用 ``monkeypatch.setattr(run_batch, ...)`` 打桩壳命名空间里的函数
    （``_now_ts`` / ``_cn_today`` / ``_publish_theme_source_completion`` / ``run_preopen`` …），
    故这里每次调用都取壳的**现值**，不在导入期缓存函数对象。
    """

    from my_trader_pkg.intel import run_batch

    return run_batch


def _day(ctx: BatchContext) -> date | None:
    """``--date`` → 业务日；未给出时返回 ``None``（各批沿用自身缺省口径）。"""

    return (
        _dt.datetime.strptime(ctx.args.date, "%Y%m%d").replace(tzinfo=CN_TZ).date()
        if ctx.args.date
        else None
    )


def _result(batch: str, r: Any) -> BatchResult:
    """批内 ``dict`` 结果 → 统一 ``BatchResult``（ok/degraded/message/stats 口径不变）。"""
    return BatchResult(
        batch,
        ok=bool(r["ok"]),
        degraded=bool(r.get("degraded")),
        message=r.get("message") or f"{batch}: {r.get('reason') or ''}",
        stats=r.get("stats") or {},
    )


# ── 可投域 / 状态面 ────────────────────────────────────────────────────────────


def _h_universe(ctx: BatchContext) -> int:
    """可投域快照批 (SPEC §7.1): 盘后生成次日可投域; 行情拉取失败=致命。"""

    from functools import partial

    from my_trader_pkg.intel.universe import market_snapshot_loader_from_pack, run_universe

    rb = _rb()
    args, cfg = ctx.args, ctx.cfg
    universe_inputs: dict[str, Any] = {}
    if ctx.daily_market is not None:
        universe_inputs = {"xtdata": ctx.daily_market}
    if args.batch in rb._MARKET_INPUT_LANE_BATCHES:
        universe_inputs = {
            "market_input_pack": ctx.market_input_pack,
            "market_snapshot_loader": partial(
                market_snapshot_loader_from_pack,
                listing_days_min=cfg.universe_listing_days_min,
                adv_min=cfg.universe_adv_20d_min,
                suspension_max=cfg.universe_suspension_days_max,
            ),
            "require_market_input_pack": True,
        }
    started_at = rb._now_ts()
    if not args.date and started_at.date() != ctx.heartbeat_today:
        return rb._blocked_market_input_result(
            cfg,
            args.batch,
            today=ctx.heartbeat_today,
            message=f"已进入次日，拒绝启动 {ctx.heartbeat_today.isoformat()} 的可投域批次",
            stats={"business_day": ctx.heartbeat_today.isoformat()},
        )
    generated_rows: dict[str, Any] = {}
    # 计算和来源证明共用输入包已校验的业务日。
    r = run_universe(
        cfg,
        today=ctx.heartbeat_today,
        generated_rows=generated_rows,
        expected_start_day=started_at.date(),
        **universe_inputs,
    )
    universe_stats = r.setdefault("stats", {})
    # D 缺档仍判全批失败。本轮已提交并核验的 T 行可独立封存题材来源。
    if (
        generated_rows
        and ctx.market_input_evidence.get("purpose") == "production"
        and not r.get("degraded")
        and (r.get("ok") or universe_stats.get("daily_snapshot_missing") is True)
    ):
        try:
            target_day = generated_rows["business_day"]
            rows = generated_rows["rows"]
            upstream_quality = ctx.market_input_evidence["inputs"]["stock_daily"][
                "quality_evidence"
            ]
            source_store = IntelStore.open_read_only(cfg.db_path)
            try:
                universe_stats["theme_source"] = rb._publish_theme_source_completion(
                    cfg,
                    source_store,
                    "universe",
                    target_day,
                    started_at,
                    {"universe_adv": [(row["code"], row.get("adv_20d")) for row in rows]},
                    upstream_quality=upstream_quality,
                    source_cutoff_day=ctx.heartbeat_today,
                )
            finally:
                source_store.close()
        except Exception as exc:
            universe_stats["theme_source"] = {"status": "BLOCKED", "reason": str(exc)}
    if ctx.daily_market is not None:
        r.setdefault("stats", {})["daily_market_input"] = ctx.daily_market.evidence
    result = BatchResult(
        "universe",
        ok=r["ok"],
        degraded=bool(r.get("degraded")),
        message=r["message"],
        stats=r.get("stats") or {},
    )
    rb._attach_market_input_stats(result, ctx.market_input_evidence)
    rb._write_heartbeat(cfg, args.batch, result, today=ctx.heartbeat_today)
    rb.logger.info("%s", result.message)
    if not result.ok:
        return 2
    return 1 if result.degraded else 0


def _h_cohort(ctx: BatchContext) -> BatchResult:
    """淘汰 cohort 周批 (SPEC §9.2): 样本不足诚实标记, 不报错。"""

    from my_trader_pkg.intel.cohort import run_cohort

    r = run_cohort(ctx.cfg, today=_day(ctx))
    return BatchResult("cohort", ok=True, message=r["message"], stats=r.get("stats") or {})


def _h_layer_validate(ctx: BatchContext) -> BatchResult:
    """分层阶段指标周报 (SPEC §11.1): 聚合既有产物, 不新建算法。"""

    from my_trader_pkg.intel.cohort import run_layer_validate

    r = run_layer_validate(ctx.cfg, today=_day(ctx))
    return BatchResult("layer_validate", ok=True, message=r["message"], stats=r.get("stats") or {})


def _h_lt_scan(ctx: BatchContext) -> BatchResult:
    """长线池初筛批 (SPEC 20260908 §7.3): 可投域 × 因子 → 五维评分。"""

    from my_trader_pkg.intel.lt.pools import run_lt_scan

    today = _day(ctx)
    r = run_lt_scan(
        ctx.cfg,
        today=today,
        market_input_pack=ctx.market_input_pack,
        require_market_input_pack=True,
        historical_date=_rb()._backfill_historical_date(ctx.market_input_pack, today),
    )
    return _result("lt_scan", r)


def _h_lt_sector(ctx: BatchContext) -> BatchResult:
    """长线池赛道评级批 (SPEC 20260908 §7.3): 季度种子 + 补链题材保障。"""

    from my_trader_pkg.intel.lt.sectors import run_lt_sector

    r = run_lt_sector(ctx.cfg, today=_day(ctx))
    return _result("lt_sector", r)


def _h_lt_review(ctx: BatchContext) -> BatchResult:
    """长线池月度深度研究批 (SPEC 20260908 §5.3): 六维快审, LLM 不可用诚实降级。"""

    from my_trader_pkg.intel.lt.review import run_lt_review

    r = run_lt_review(ctx.cfg, today=_day(ctx))
    return _result("lt_review", r)


def _h_monthly_review(ctx: BatchContext) -> BatchResult:
    """泳道月度晋级评审批 (pool_contract C14): 只出证据不晋级。"""

    from my_trader_pkg.intel.monthly_review import run_monthly_review

    r = run_monthly_review(ctx.cfg, ctx.batch, today=_day(ctx))
    return _result(ctx.batch, r)


def _h_lt_core(ctx: BatchContext) -> BatchResult:
    """长线池核心池季度重组批 (SPEC 20260908 §8): 只出建议不部署。"""

    from my_trader_pkg.intel.lt.pools import run_lt_core_batch

    return _result("lt_core", run_lt_core_batch(ctx.cfg, _day(ctx), ctx.market_input_pack))


def _h_lt_validate(ctx: BatchContext) -> BatchResult:
    """长线池验证周批 (SPEC 20260908 §10.1, REQ-L-038)。"""

    from my_trader_pkg.intel.lt.validate import run_lt_validate

    r = run_lt_validate(ctx.cfg, today=_day(ctx))
    return _result("lt_validate", r)


def _h_lt_promote(ctx: BatchContext) -> BatchResult:
    """长线池月度晋级批 (SPEC 20260908 §8.1 REQ-L-012)。"""

    from my_trader_pkg.intel.lt.promotion import MONTHLY_LOOKBACK_DAYS, promote_primary_candidates

    r = promote_primary_candidates(ctx.cfg, today=_day(ctx), lookback_days=MONTHLY_LOOKBACK_DAYS)
    return _result("lt_promote", r)


def _h_mt_scan(ctx: BatchContext) -> BatchResult:
    """中线池初筛批 (SPEC 20260908 §7.3): 可投域 × 动量 × 财务 × 龙虎榜。"""

    from my_trader_pkg.intel.mt.pools import run_mt_scan
    from my_trader_pkg.intel.pool_file_inputs import file_loader

    today = _day(ctx)
    historical_date = _rb()._backfill_historical_date(ctx.market_input_pack, today)
    r = run_mt_scan(
        ctx.cfg,
        today=today,
        market_input_pack=ctx.market_input_pack,
        market_input_sha256=ctx.args.market_input_sha256,
        factor_loader=file_loader(
            ctx.market_input_pack,
            "mt_scan",
            historical_date=historical_date,
        ),
        require_market_input_pack=True,
        historical_date=historical_date,
        pool_biz_date=mt_pool_biz_date(getattr(ctx.args, "pool_biz_date", None)),
    )
    return _result("mt_scan", r)


def _h_mt_catalyst(ctx: BatchContext) -> BatchResult:
    """中线池启动信号日批 (SPEC 20260908 §7.3, P3)。"""

    from my_trader_pkg.intel.mt.catalyst import run_mt_catalyst

    r = run_mt_catalyst(ctx.cfg, today=_day(ctx))
    return _result("mt_catalyst", r)


def _h_mt_review(ctx: BatchContext) -> BatchResult:
    """中线池月度深度研究批 (SPEC 20260908 §5.3, P4)。"""

    from my_trader_pkg.intel.mt.review import run_mt_review

    r = run_mt_review(ctx.cfg, today=_day(ctx))
    return _result("mt_review", r)


def _h_mt_core(ctx: BatchContext) -> BatchResult:
    """中线池月度重评批 (SPEC 20260908 §8/§9, P5)。"""

    from my_trader_pkg.intel.mt.portfolio import run_mt_core

    r = run_mt_core(ctx.cfg, today=_day(ctx))
    return _result("mt_core", r)


def _h_mt_validate(ctx: BatchContext) -> BatchResult:
    """中线池验证周批 (SPEC 20260908 §10.1, P5)。"""

    from my_trader_pkg.intel.mt.validate import run_mt_validate

    r = run_mt_validate(ctx.cfg, today=_day(ctx))
    return _result("mt_validate", r)


def _h_ms_scan(ctx: BatchContext) -> BatchResult:
    """中短线池初筛日批 (SPEC 20260909 §7.3, P1 骨架)。"""

    from my_trader_pkg.intel.ms.pools import run_ms_scan

    r = run_ms_scan(
        ctx.cfg,
        today=_day(ctx),
        market_input_pack=ctx.market_input_pack,
        require_market_input_pack=True,
    )
    return _result("ms_scan", r)


def _h_ms_trend(ctx: BatchContext) -> BatchResult:
    """中短线池引擎 B 趋势加速周批 (SPEC 20260909 §7.3, P2)。"""

    from my_trader_pkg.intel.ms.trend_engine import run_ms_trend

    r = run_ms_trend(ctx.cfg, today=_day(ctx))
    return _result("ms_trend", r)


def _h_ms_review(ctx: BatchContext) -> BatchResult:
    """中短线池 DSH 五维快评周批 (SPEC 20260909 §7.3, P3)。"""

    from my_trader_pkg.intel.ms.review import run_ms_review

    r = run_ms_review(ctx.cfg, today=_day(ctx))
    return _result("ms_review", r)


def _h_ms_validate(ctx: BatchContext) -> BatchResult:
    """中短线池验证周批 (SPEC 20260909 §10.1, P4)。"""

    from my_trader_pkg.intel.ms.validate import run_ms_validate

    r = run_ms_validate(ctx.cfg, today=_day(ctx))
    return _result("ms_validate", r)


def _h_st_scan(ctx: BatchContext) -> BatchResult:
    """短线池初筛日批 (SPEC 20260909 v1.1 §7.3, P1 数据面)。"""

    from functools import partial

    from my_trader_pkg.intel.st.market_loader import load_market
    from my_trader_pkg.intel.st.pools import run_st_scan

    rb = _rb()
    market_input_pack = ctx.market_input_pack
    try:
        r = run_st_scan(
            ctx.cfg,
            today=_day(ctx),
            market_loader=(
                None
                if market_input_pack is not None
                else partial(load_market, xtdata=ctx.daily_market)
            ),
            daily_market_input=(
                None if market_input_pack is not None else ctx.daily_market_evidence
            ),
            market_input_pack=market_input_pack,
            require_market_input_pack=market_input_pack is not None,
        )
    except Exception as exc:
        r = rb._batch_exception_payload("st_scan", exc)
    r.setdefault("stats", {})["daily_market_input"] = ctx.daily_market_evidence
    return _result("st_scan", r)


def _h_st_backfill(ctx: BatchContext) -> BatchResult:
    """短线池周期档历史回放 (SPEC 20260909 v1.1 §12 P3 验收)。"""

    from my_trader_pkg.intel.st.backfill import run_st_backfill

    today = _day(ctx)
    r = run_st_backfill(ctx.cfg, [today] if today else [])
    return BatchResult(
        "st_backfill",
        ok=bool(r.get("ok", True)),
        degraded=bool(r.get("degraded")),
        message=str(r.get("message") or "st_backfill 回放完成"),
        stats=r.get("stats") or {},
    )


def _h_market_state(ctx: BatchContext) -> BatchResult:
    """市场状态自适应系统日频批 (MSAS SPEC 20260910 §12 M1)。"""

    from my_trader_pkg.intel.market_state.run import run_market_state

    r = run_market_state(ctx.cfg, biz_date=_day(ctx))
    return _result("market_state", r)


def _h_market_data_sync(ctx: BatchContext) -> BatchResult:
    """盘后行情增量同步 (C-B01-1): 1d/1m 增量下载 + 覆盖率校验。"""

    from my_trader_pkg.intel.market_data_sync import run_market_data_sync

    try:
        r = run_market_data_sync(ctx.cfg, biz_date=_day(ctx), **ctx.market_schedule)
    except Exception as exc:
        # CLI 边界统一把 SDK/行情同步异常收口为致命批结果；不能让 pythonw
        # 裸冒 traceback 而不写心跳，更不能让 watchdog 误判上一成功仍有效。
        return BatchResult(
            "market_data_sync",
            ok=False,
            degraded=False,
            message=f"行情同步异常: {exc!r}",
            stats={
                "error": repr(exc)[:500],
                "preserve_previous": True,
                "executable_set": [],
            },
        )
    return _result("market_data_sync", r)


def _h_st_review(ctx: BatchContext) -> BatchResult:
    """短线池深度研究批 (SPEC 20260909 v1.1 §5.3/§8.1, P4)。"""

    from my_trader_pkg.intel.st.review import run_st_review

    r = run_st_review(ctx.cfg, today=_day(ctx))
    return _result("st_review", r)


def _h_st_core(ctx: BatchContext) -> BatchResult:
    """短线池盘前作战清单批 (SPEC 20260909 v1.1 §7.3/§9, P5)。"""

    from my_trader_pkg.intel.st.portfolio import run_st_core

    r = run_st_core(ctx.cfg, today=_day(ctx))
    # 第二签默认编排仅在真实批入口触发；算法owner保持无网络。
    if r.get("ok") and not r.get("degraded"):
        from my_trader_pkg.intel.st.second_sign import sign_published_core

        signature = sign_published_core(ctx.cfg, r["stats"]["path"])
        r["stats"]["second_signature"] = signature
        r["degraded"] = bool(signature.get("pending"))
        r["message"] += "; 二签=" + str(signature.get("decisions", signature.get("reason")))
    return _result("st_core", r)


def _h_st_validate(ctx: BatchContext) -> BatchResult:
    """短线池验证周批 (SPEC 20260909 v1.1 §10.1, P5)。"""

    from my_trader_pkg.intel.st.validate import run_st_validate

    r = run_st_validate(ctx.cfg, today=_day(ctx))
    return _result("st_validate", r)


def _h_bc_scan(ctx: BatchContext) -> BatchResult:
    """爱在冰川池初筛日批 (SPEC 20260912 §7, P1)。"""

    from my_trader_pkg.intel.bc.pools import run_bc_scan

    r = run_bc_scan(
        ctx.cfg,
        today=_day(ctx),
        market_input_pack=ctx.market_input_pack,
        require_market_input_pack=True,
    )
    return _result("bc_scan", r)


def _h_bc_validate(ctx: BatchContext) -> BatchResult:
    """爱在冰川池验证周批 (SPEC 20260912 §7, P2)。"""

    from my_trader_pkg.intel.bc.validate import run_bc_validate

    r = run_bc_validate(ctx.cfg, today=_day(ctx), market_input_pack=ctx.market_input_pack)
    return _result("bc_validate", r)


def _h_bc_review(ctx: BatchContext) -> BatchResult:
    """爱在冰川池盘前作战清单 (SPEC 20260912 §7, P4)。"""

    from my_trader_pkg.intel.bc.review import run_bc_review

    r = run_bc_review(ctx.cfg, today=_day(ctx))
    return _result("bc_review", r)


def _h_bc_research(ctx: BatchContext) -> BatchResult:
    """爱在冰川深度研究观察批 (SPEC 20261130 §8): 六维研究 + 双签 → watch 落库。"""
    from my_trader_pkg.intel.bc.research import run_bc_research

    force = bool(getattr(ctx.args, "force", False))
    if force:
        logger.info("bc_research 强制重研: %s", _day(ctx))
    return _result("bc_research", run_bc_research(ctx.cfg, today=_day(ctx), force=force))


# ── 专题 / 维护批 ──────────────────────────────────────────────────────────────


def _h_gate0910(ctx: BatchContext) -> BatchResult:
    return _rb().run_gate0910(ctx.cfg)


def _h_validate(ctx: BatchContext) -> BatchResult:
    """P2 池增益验证 (周末维护批或手工触发; 样本不足只提示不报错)。"""

    from my_trader_pkg.intel.validate import run_validate, write_report

    v = run_validate(ctx.cfg)
    path = write_report(ctx.cfg, v)
    return BatchResult(
        "validate", ok=True, message=f"P2 验证: {v.get('verdict')} → {path}", stats=v
    )


def _h_calibrate(ctx: BatchContext) -> BatchResult:
    """P2 四问权重/阈值标定 (与 validate 同纪律: 样本<5 天只提示不报错)。"""

    from my_trader_pkg.intel.calibrate import run_calibrate
    from my_trader_pkg.intel.calibrate import write_report as write_calibrate

    c = run_calibrate(ctx.cfg)
    path = write_calibrate(ctx.cfg, c)
    return BatchResult(
        "calibrate", ok=True, message=f"P2 标定: {c.get('verdict')} → {path}", stats=c
    )


def _h_thermometer(ctx: BatchContext) -> BatchResult:
    """温度计日频读数批（异常与正常空结果共用同一业务日失败收据）。"""

    from my_trader_pkg.intel.thermometer import is_backfill_date, run_thermometer
    from my_trader_pkg.intel.thermometer_pack_adapter import build_thermometer_pack_adapter

    rb = _rb()
    market_input_pack = ctx.market_input_pack
    today = _day(ctx)
    # 只有回补包带历史业务日，当日补跑继续用当日模式。
    pack_payload = getattr(market_input_pack, "payload", None)
    historical_date = (
        today
        if isinstance(pack_payload, dict) and pack_payload.get("purpose") == "backfill"
        else None
    )
    try:
        r = run_thermometer(
            ctx.cfg,
            today=today,
            xtdata=(None if market_input_pack is not None else ctx.daily_market),
            market_loader=(
                (
                    lambda pack, _day: build_thermometer_pack_adapter(
                        pack, historical_date=historical_date
                    )
                )
                if market_input_pack is not None
                else None
            ),
            market_input_pack=market_input_pack,
            require_market_input_pack=market_input_pack is not None,
            backfill=is_backfill_date(today),
            historical_date=historical_date,
        )
    except Exception as exc:
        r = rb._batch_exception_payload("thermometer", exc)
        r["stats"]["business_day"] = ctx.heartbeat_today.isoformat()
    return BatchResult(
        "thermometer",
        ok=bool(r.get("ok")),
        degraded=not r.get("ok", False),
        message=r.get("message", ""),
        stats={
            **(r.get("stats") or {}),
            "score": r.get("score"),
            "stage": r.get("stage"),
            "daily_market_input": ctx.daily_market_evidence,
        },
    )


def _h_intensity(ctx: BatchContext) -> BatchResult | int:
    """题材日频强度快照 (SPEC G2)。"""

    from my_trader_pkg.intel.theme_intensity import run_intensity_batch

    rb = _rb()
    args, cfg = ctx.args, ctx.cfg
    explicit_day = _day(ctx)
    # 题材成员名册日更 (#11085): concept_members 当日快照 → theme_members 派生/对账，
    # 放在强度计算之前使当日 chain_map 切片落刷新后的名册；历史 --date 与 --backfill
    # 不执行（研究回补不得改写历史名册），失败只降级不阻强度批。
    roster_stats: dict[str, Any] = {}
    roster_failed = False
    chain_blocked = False
    today_cn = rb._cn_today()
    try:
        theme_inputs = rb._theme_input_arguments(args)
        if args.backfill:
            roster_stats = {"ok": True, "skipped": "research_backfill"}
        elif explicit_day is not None and explicit_day != today_cn:
            roster_stats = {"ok": True, "skipped": "non_current_date"}
        else:
            try:
                roster_stats, chain_blocked = rb._sync_theme_roster_with_recovery(
                    cfg, explicit_day or today_cn, today=today_cn
                )
            except Exception as e:  # 名册派生不得反噬强度批
                logger.warning("题材成员名册派生异常 (不阻强度批): %s", e, exc_info=True)
                roster_stats = {
                    "ok": False,
                    "skipped": "stage_error",
                    "reason": f"{type(e).__name__}: {e}",
                }
            roster_failed = roster_stats.get("ok") is False
        if chain_blocked and rb._theme_chain_blocked_result(
            cfg, roster_stats, explicit_day or today_cn, today_cn, ctx.heartbeat_today
        ):
            return 2
        stats = run_intensity_batch(
            cfg,
            backfill=args.backfill,
            today=explicit_day,
            force_rebuild=args.rebuild,
            **theme_inputs,
        )
    except (OSError, TypeError, ValueError) as e:
        # 未来日守卫拒绝 (theme_intensity 入口): 入口级收口, 不裸冒 ——
        # 裸冒会让 pythonw 无 stderr 落 traceback、退出码缺省 1 (哨兵误判
        # 「源降级」)、心跳缺失 (哨兵看「未运行」) (2026-09-07 午间审计 R12)
        result = BatchResult("intensity", ok=False, message=f"intensity 参数拒绝: {e}")
        rb._write_heartbeat(cfg, "intensity", result, today=ctx.heartbeat_today)
        logger.error("%s", result.message)
        return 2
    # chain_map 完整切片落库 (回测总装 SPEC §6 T4a): 非 backfill 才落 (回补重放不写生产切片)。
    snapshot_stats: dict[str, Any] = {}
    liquidity_stats: dict[str, Any] = {}
    # 上游就绪闸拦下当日强度截面时当日 chain_map 切片同样不落 (2026-09-29 盲审 B1-1)：
    # 否则「切片版本日」与「强度截面日」不同源 (下游把 chain_map 日数当点火闸并写下
    # asof_intensity_version ⇒ PIT 混态)。判据取本批显式 blocked/skipped 标记，不按日期猜。
    slice_allowed = not stats.get("blocked") and not stats.get("skipped") and not roster_failed
    if not args.backfill and stats.get("blocked") not in (
        "theme_input_contract_missing",
        "theme_input_contract_rejected",
    ):
        from my_trader_pkg.intel.theme_db import snapshot_chain_map
        from my_trader_pkg.intel.theme_liquidity import enrich_theme_members

        st = IntelStore(cfg.db_path)
        try:
            # 债-15 (九大域 SPEC §9): liquidity 回填 + weight 重算挂批尾、切片前落；
            # 失败降级不阻断强度批 (enrich 内部留痕)。
            liquidity_stats = enrich_theme_members(st)
            # 历史日补算不覆盖既有切片 (PIT 保护)：补算读的是当前成员全量,
            # REPLACE 会污染历史真实切片; 当日/正常批维持 REPLACE 幂等。
            if slice_allowed:
                snapshot_stats = snapshot_chain_map(
                    st,
                    (explicit_day or rb._cn_today()).isoformat(),
                    allow_overwrite=explicit_day is None or explicit_day >= rb._cn_today(),
                )
        finally:
            st.close()
    _liquidity_note = rb._liquidity_note_of(liquidity_stats)
    _roster_note = rb._roster_note_of(roster_stats)
    # 切片留痕段: 落盘 / 因未评估而不落 (显式「未落」标记 + 原因, 供心跳判读)
    if snapshot_stats:
        _slice_note = " + chain_map 切片"
    elif stats.get("skipped"):
        _slice_note = f" · chain_map 切片未落(跳过: {stats['skipped']})"
    elif roster_failed:
        _slice_note = " · chain_map 切片未落(名册失败)"
    elif not slice_allowed:
        _slice_note = " · chain_map 切片未落(当日截面未评估)"
    else:
        _slice_note = ""
    board_matched = stats.get("board_matched", 0)
    board_total = stats.get("board_total", 0)
    degradation_note = ""
    if board_total > 0 and board_matched == 0:
        degradation_note += " · 板块整日缺席(降级)"
    if stats.get("calendar_unavailable"):
        degradation_note += " · 交易日历不可用(降级)"
    manual_sources = stats.get("degraded_sources")
    if manual_sources:
        degradation_note += f" · 人工补跑来源(降级): {', '.join(manual_sources)}"
    return BatchResult(
        "intensity",
        # 上游就绪闸 fail-closed 时 run_intensity_batch 返回 ok=False；原先硬编码
        # ok=True 会把失败抹平（心跳恒 ok=true，终态检查与退出码双通道同时失明）。
        ok=bool(stats.get("ok", True)),
        # 强度计算或名册降级经退出码 1 通知值守，心跳附上各自的原因。
        degraded=bool(stats.get("degraded")) or roster_failed,
        message=(
            f"题材强度批: {len(stats.get('dates', []))} 日 × {stats.get('themes_n', 0)} 题材"
            f" · 板块命中 {board_matched}/{board_total}{degradation_note}"
            # 上游就绪闸 fail-closed 时把稳定标记带上心跳, 否则 message 只剩
            # 「0 日 × N 题材」而看不出是「上游未就绪」还是「真无数据」
            f"{' · 阻塞: ' + str(stats['blocked']) if stats.get('blocked') else ''}"
            f"{_slice_note}{_liquidity_note}{_roster_note}"
        ),
        stats={
            **stats,
            "chain_map_snapshot": snapshot_stats,
            "theme_liquidity": liquidity_stats,
            "theme_members_sync": roster_stats,
        },
    )


def _h_weekly_validate(ctx: BatchContext) -> BatchResult:
    """周度验证闭环 (SPEC G4): validate + calibrate + 题材衰减/消融/一致性。"""

    from my_trader_pkg.intel.calibrate import run_calibrate
    from my_trader_pkg.intel.calibrate import write_report as write_calibrate
    from my_trader_pkg.intel.theme_cli import write_dormant_report
    from my_trader_pkg.intel.theme_validate import run_theme_validate
    from my_trader_pkg.intel.theme_validate import write_report as write_tv
    from my_trader_pkg.intel.validate import run_validate, write_report

    cfg = ctx.cfg
    v = run_validate(cfg)
    pv = write_report(cfg, v)
    c = run_calibrate(cfg)
    pc = write_calibrate(cfg, c)
    tv = run_theme_validate(cfg)
    ptv = write_tv(cfg, tv)
    # SPEC §8.2 休眠需人工终审: 周报只列候选、applied 恒 0, 不落状态转移。
    dormant: dict[str, Any] = {}
    dormant_ok = True
    try:
        st_dormant = IntelStore(cfg.db_path)
        try:
            dormant = write_dormant_report(st_dormant, cfg)
        finally:
            st_dormant.close()
    except Exception as e:  # 周报失败只降级, 不吞掉既有周度验证结果
        logger.warning("休眠候选周报失败 (不阻周度验证): %s", e, exc_info=True)
        dormant = {"ok": False, "reason": f"{type(e).__name__}: {e}"}
        dormant_ok = False
    return BatchResult(
        "weekly_validate",
        ok=True,
        degraded=not dormant_ok,
        message=(
            f"周度验证: validate={v.get('verdict')} calibrate={c.get('verdict')} "
            f"theme_validate 衰减 ready={tv['decay']['conclusion_ready']} · "
            + (
                f"休眠候选 {dormant.get('candidate_count', 0)} 个 (只列不转移)"
                if dormant_ok
                else f"休眠候选周报失败: {str(dormant.get('reason') or '')[:80]}"
            )
        ),
        stats={
            "validate": str(pv),
            "calibrate": str(pc),
            "theme_validate": str(ptv),
            "theme_dormant_report": dormant,
        },
    )


def _h_reconcile(ctx: BatchContext) -> BatchResult:
    from my_trader_pkg.intel.reconcile import run_reconcile

    raw = run_reconcile(ctx.cfg)
    return BatchResult(
        raw["batch"],
        ok=raw["ok"],
        degraded=raw["degraded"],
        message=raw["message"],
        stats=raw["stats"],
    )


def _h_attribution_reconcile(ctx: BatchContext) -> BatchResult:
    """归因对账 + 空窗缺口探测 + 事件研究标定 (信息源扩容 SPEC §8.3/§9.5)。"""

    from my_trader_pkg.common.tz_utils import now_cn
    from my_trader_pkg.intel.event_impact import run_attribution_reconcile, run_event_study
    from my_trader_pkg.intel.gap_probe import probe_gaps

    rb = _rb()
    cfg = ctx.cfg
    st = IntelStore(cfg.db_path)
    try:
        biz = rb._cn_today()
        gaps = probe_gaps(st, cfg, now_cn())  # R2-B2: 机器钟 → CN 权威
        rec = run_attribution_reconcile(st, cfg, biz)
        study = run_event_study(st, cfg, biz)
    finally:
        st.close()
    return BatchResult(
        "attribution_reconcile",
        ok=True,
        message=(
            f"归因对账覆盖 {rec['coverage']:.1%} / 标定 {study['produced']} 对"
            f" / 空窗 {sum(len(g) for g in gaps.values())} 洞"
        ),
        stats={**rec, **study},
    )


def _h_gov_watch(ctx: BatchContext) -> BatchResult:
    """政务官网巡检独立批 (2026-09-12 拆自 live 轮内)。"""

    from my_trader_pkg.knowledge.ingestion.fetchers import live_mode_enabled

    return _rb().run_gov_watch(ctx.cfg, live=ctx.args.live or live_mode_enabled())


def _h_afterclose(ctx: BatchContext) -> BatchResult:
    from my_trader_pkg.knowledge.ingestion.fetchers import live_mode_enabled

    return _rb().run_afterclose_with_maintenance(
        ctx.cfg,
        live=ctx.args.live or live_mode_enabled(),
        skip_maintenance=ctx.args.skip_maintenance,
    )


def _h_preopen(ctx: BatchContext) -> BatchResult:
    from my_trader_pkg.knowledge.ingestion.fetchers import live_mode_enabled

    return _rb().run_preopen(ctx.cfg, live=ctx.args.live or live_mode_enabled())


def _h_preauction(ctx: BatchContext) -> BatchResult:
    from my_trader_pkg.knowledge.ingestion.fetchers import live_mode_enabled

    return _rb().run_preauction(ctx.cfg, live=ctx.args.live or live_mode_enabled())


def _h_pool_series(ctx: BatchContext) -> BatchResult:
    """池序列重建批 (回测总装 SPEC Z-6, 盘后 16:35)。"""

    rb = _rb()
    day = _day(ctx) or rb._cn_today()
    return rb.run_pool_series_rebuild(ctx.cfg, day)


def _h_promotion_feed(ctx: BatchContext) -> BatchResult:
    """晋级喂数评估批 (回测总装 SPEC Z-4, 周五盘后)。"""

    from my_trader_pkg.intel.promotion_feed import run_promotion_feed

    rb = _rb()
    strategies = [s.strip() for s in ctx.args.strategy.split(",") if s.strip()]
    if not strategies:
        strategies = rb._default_promotion_candidates()
    if not strategies:
        return BatchResult(
            "promotion_feed",
            ok=True,
            message="无候选策略 (registry 无 pool-driven 条目)",
            stats={},
        )
    payloads = [run_promotion_feed(ctx.cfg, s) for s in strategies]
    n_passed = sum(1 for p in payloads if p["passed"])
    n_degraded = sum(1 for p in payloads if p["data_grade"] != "ok")
    return BatchResult(
        "promotion_feed",
        ok=True,
        message=(
            f"晋级喂数评估 {len(payloads)} 策略: passed={n_passed}, "
            f"降级={n_degraded} (只评估不晋级, 人工四步不受影响)"
        ),
        stats={"strategies": len(payloads), "passed": n_passed, "degraded": n_degraded},
    )


def _h_census(ctx: BatchContext) -> BatchResult:
    """现役策略普查周批 (只读, 不改 registry 状态)。"""

    return _rb()._run_census_batch(ctx.cfg)


def _h_irm_full(ctx: BatchContext) -> BatchResult:
    from my_trader_pkg.knowledge.ingestion.fetchers import live_mode_enabled

    return _rb().run_irm_full(ctx.cfg, live=ctx.args.live or live_mode_enabled())


def _h_overnight(ctx: BatchContext) -> int:
    """Phase 2 桩，正常路径在启动段已提前返回（保留注册项覆盖全部批名）。"""
    rb = _rb()
    logger.info("批次 %s 为 Phase 2 桩, 本次跳过", ctx.batch)
    rb._write_heartbeat(ctx.cfg, ctx.batch, BatchResult(ctx.batch, message="Phase 2 stub"))
    return 0


BATCH_REGISTRY: dict[str, Handler] = {
    "afterclose": _h_afterclose,
    "overnight": _h_overnight,
    "preopen": _h_preopen,
    "gate0910": _h_gate0910,
    "preauction": _h_preauction,
    "reconcile": _h_reconcile,
    "attribution_reconcile": _h_attribution_reconcile,
    "validate": _h_validate,
    "calibrate": _h_calibrate,
    "intensity": _h_intensity,
    "weekly_validate": _h_weekly_validate,
    "irm_full": _h_irm_full,
    "universe": _h_universe,
    "thermometer": _h_thermometer,
    "cohort": _h_cohort,
    "layer_validate": _h_layer_validate,
    "pool_series": _h_pool_series,
    "promotion_feed": _h_promotion_feed,
    "census": _h_census,
    "lt_scan": _h_lt_scan,
    "lt_sector": _h_lt_sector,
    "lt_review": _h_lt_review,
    "lt_core": _h_lt_core,
    "lt_validate": _h_lt_validate,
    "lt_promote": _h_lt_promote,
    "mt_scan": _h_mt_scan,
    "mt_catalyst": _h_mt_catalyst,
    "mt_review": _h_mt_review,
    "mt_core": _h_mt_core,
    "mt_validate": _h_mt_validate,
    "st_monthly_review": _h_monthly_review,
    "ms_monthly_review": _h_monthly_review,
    "bc_monthly_review": _h_monthly_review,
    "ms_scan": _h_ms_scan,
    "ms_trend": _h_ms_trend,
    "ms_review": _h_ms_review,
    "ms_validate": _h_ms_validate,
    "st_scan": _h_st_scan,
    "st_review": _h_st_review,
    "st_core": _h_st_core,
    "st_validate": _h_st_validate,
    "st_backfill": _h_st_backfill,
    "bc_scan": _h_bc_scan,
    "bc_validate": _h_bc_validate,
    "bc_review": _h_bc_review,
    "bc_research": _h_bc_research,
    "market_state": _h_market_state,
    "market_data_sync": _h_market_data_sync,
    "gov_watch": _h_gov_watch,
    "preopen_pool_refresh": run_preopen_pool_refresh,
}


def dispatch(ctx: BatchContext) -> BatchResult | int:
    """按注册表分发；未注册名与未处理异常共用同一致命收据边界。"""

    handler = BATCH_REGISTRY.get(ctx.batch)
    try:
        if handler is None:
            raise KeyError(f"未注册的批次: {ctx.batch}")
        return handler(ctx)
    except Exception as exc:
        logger.exception("%s 未处理异常", ctx.batch)
        result = BatchResult(
            ctx.batch,
            ok=False,
            degraded=False,
            message=f"{ctx.batch} 未处理异常 (保留旧结论不撤回): {exc!r}",
            stats={
                "error": repr(exc)[:500],
                "exception": type(exc).__name__,
                "preserve_previous": True,
                "executable_set": [],
            },
        )
        result.stats["business_day"] = ctx.heartbeat_today.isoformat()
        return result


__all__ = ["BATCH_REGISTRY", "BatchContext", "BatchResult", "dispatch"]
