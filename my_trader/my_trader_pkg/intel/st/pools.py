"""短线池池管理 (SPEC 20260909 v1.1 §5.1/§7.3): run_st_scan 日批 (P1 骨架).

- st.scan (primary): 盘后可投域 → zt_pool 文档 + 1d 自算复检 → 涨停生态七指标
  + st 情绪周期五档 (st_env 内嵌, 不单独成批) → st_env/st_signals 落库 +
  st_primary_YYYYMMDD.json (payload_hash 幂等重跑哈希一致); 纯机械无 LLM.
  五维评分/五型分型/三段标注 P2 落地, P1 仅涨停候选落盘 (诚实不编造评分).
- st.watch / st.core: P4/P5 专属 (DSH 六维/双签/盘前作战清单), 本模块仅提供文件路径 helper.
- 池治理留痕: 入池/淘汰全量写 pool_admission_log (pool_layer=st_scan), 留痕率 ≥80% (父 SPEC §8.3).

权威口径收敛 (禁另写同语义双实现):
- 涨停价/分档复用 ``momentum_entry`` (st.board_series 内部已单一接明);
- 七指标 / 五档自算为 st.indicators / st.env 纯函数权威, 本模块只做 IO 装配
  (读库/读文件/落盘), 不改口径;
- 温度计 v2 四档仅作交叉验证落 st_env.thermo_stage, 不参与五档判定 (v1.1).
"""

from __future__ import annotations

import datetime as _dt
import json
import logging
import math
import time as _time
import uuid
from contextlib import ExitStack
from functools import partial
from typing import Any, Callable

from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.common.tz_utils import as_cn as _project_as_cn
from my_trader_pkg.common.tz_utils import now_cn as _tz_now_cn
from my_trader_pkg.intel import market_breadth
from my_trader_pkg.intel import pool_snapshot_immutability as psi
from my_trader_pkg.intel.source_registry import business_day
from my_trader_pkg.intel.st import (
    close_scan_recovery as stcsr,
    env as stenv,
    indicators as sti,
    pool_artifacts as sta,
)
from my_trader_pkg.market.trading_session import is_trading_day, previous_trading_day

logger = logging.getLogger("intel.st.pools")

# 连板型候选门槛 (P1 骨架): board_count >= 2 才标 admitted; 首板仅供 P2 评分观察, 不标 admitted.
_BOARD_CANDIDATE_MIN = 2

# 大文件棘轮拆分 (2026-09-15): 产物路径/载荷哈希/复检文案搬至 st.pool_artifacts,
# 宿主保留同名再导出 (调用面与 patch 目标不变, 同 st.market_loader 先例). F401 已全局豁免。
from my_trader_pkg.intel.market_data import MarketInputError, resolve_lane_input
from my_trader_pkg.intel.st.market_loader import _default_market_loader
from my_trader_pkg.intel.st.pool_artifacts import (
    _cross_msg,
    payload_hash,
    st_pool_file_path,
    st_scan_publication_lock,
    valid_close_publication,
)

# 大文件棘轮拆分 (2026-11-07): 行情输入 pack 适配搬至 st.pool_market_loader,
# 宿主保留同名再导出 (调用面与 patch 目标不变, 同 st.pool_artifacts 先例).
from my_trader_pkg.intel.st.pool_market_loader import _pack_market_loader


@psi.close_scan_archive_guard  # 归档失败 → 显式失败结果 (stats.reason, RD-11(b))
def run_st_scan(
    cfg: Any,
    today: _dt.date | None = None,
    *,
    store: Any = None,
    market_loader: Callable[..., dict[str, Any]] | None = None,
    preopen_context: Any = None,
    daily_market_input: dict[str, Any] | None = None,
    market_input_pack: Any = None,
    market_input_sha256: str = "",
    require_market_input_pack: bool = False,
) -> dict[str, Any]:
    """st_scan 批 (SPEC v1.1 §7.3): 可投域 → zt_pool 文档 × 1d 复算 → 七指标
    + 五档 → 五维评分 + 五型分型 + 三段标注 (P2) → st_env/st_signals/
    st_scores 落库 + st_primary 文件.

    today=None 取中国当日，必须有同日可投域快照；market_loader(cfg, codes,
    biz_date) → 行情 dict (测试注入点; 默认走 st.board_series + xtdata).
    P2 评分模型 (§6): 五维 25/25/20/20/10 权重机械可重算, 分型器五型判定,
    三段标注影子期未标定诚实全 None; 低吸族候选 (断板回调) 以 observe 口径
    入 entries (P3 标定后放行).

    数据源不可用 (无可投域快照 / 行情读取失败 / 当日行情缺失或日期不匹配) →
    已收盘交易日只落 env 行即返回 ``ok=False, degraded=True``: 评分/信号/日文件保留
    当日旧数据不撤回 (规则 ``pool_write_retract_guard.md`` §0/§3)。业务日非交易日
    或尚未收盘时该日没有盘后状态 → env 行与降级标记文件一并跳过, 早退形状不变
    (2026-09-12 修复: 收盘前/非交易日的假冰点行会被下一交易日 st_core 的 PIT 读取
    命中, 顶替真实档位并误触发冰点一票否决; 盘内还会污染 MSAS B 面新鲜度判定)。
    """
    from my_trader_pkg.common.tz_utils import now_cn
    from my_trader_pkg.intel.store import IntelStore
    from my_trader_pkg.intel.thermometer import read_thermo

    preopen = preopen_context is not None
    if preopen:
        verify_consumer = getattr(preopen_context, "verify_consumer", None)
        if not callable(verify_consumer):
            raise ValueError("ST预开只接受已验证的 context")
        verify_consumer(cfg=cfg, today=business_day(today, now=now_cn()))
    own = store is None
    st = store or IntelStore(cfg.db_path)
    started = _time.perf_counter()
    with ExitStack() as publication:
        if own:
            publication.callback(st.close)
        # 数据日钉定 = 当日收盘交易日 D (now_cn), 与 mt_scan 同款最近快照日
        # 口径 (universe_D 当日 16:10 已落, thermo_D 16:15 已落, zt_pool_D afterclose 15:45 主批已采集)
        now = now_cn()
        # 业务日走**唯一生成者**（SPEC §8.1 `batch_key_source`；本议题 R1）：日历日口径。
        # 交易日语义只在下面的写闸（is_trading_day），**不得**混进 key —— 若 key 换成
        # 「解析后的上一交易日」，假日跑的写闸会由假变真，覆写上一交易日已定稿的行。
        biz_date = business_day(today, now=now)
        closed = biz_date < now.date() or (
            biz_date == now.date() and now.time().replace(tzinfo=None) >= _dt.time(15)
        )
        # 非交易日日期闸 (2026-09-12 缺陷修复): st_env 行 = 「该业务日盘后市场状态」
        # 产物, 非交易日 (周末/法定节假日) 根本没有状态可读 —— 落一行 fail-closed 冰点
        # 会被 st_core 的 PIT 读取 (``st_env_latest(≤D-1)``) 在下一交易日命中, 而该行
        # **永不被当日真跑覆盖** (非交易日没有 16:30 批) → 环境档被假冰点顶替 + 冰点/
        # 退潮一票否决 (新开仓关闭) 误触发 (2026-09-12 周六 00:04/00:14 生产实证:
        # st_env(2026-09-12) 行 + st_primary_20260912.json 标记双双落盘)。
        # 须走交易日历, 禁 weekday 近似 (调休补交易周六仍须落行); 日历不可用时
        # ``is_trading_day`` fail-open=True = 保持现状, 不新增 fail-closed 面。
        # 与广度切片同向 (market_breadth: feed_day≠业务日 → 不落盘不撤回)。
        trading_day = is_trading_day(_dt.datetime.combine(biz_date, _dt.time(10)))
        # 「该日盘后状态」可落盘条件 = 交易日 **且已收盘**: st_env 与日文件都是盘后
        # 产物, 收盘前落行等于生成盘后信号 (父 SPEC §0 / P1 审计注记), 且当日盘内
        # MSAS B 面 (faces.py ``biz_date<=D`` 取最新行) 会读到全空幻影行 → 误判
        # missing 而非 stale。夜间 catch-up 对「当日」的重跑因此不再落行; 对已收盘的 历史交易日 (补跑/回放) 仍照落。
        env_writable = trading_day and closed and not preopen
        # key与可投域仍为执行日；只在明确功能context内分离已收盘行情源日。
        market_date = preopen_context.market_asof if preopen else biz_date
        market_input_evidence: dict[str, Any] = {}
        env_pack_sha256 = None
        if require_market_input_pack:
            try:
                if market_input_pack is None:
                    raise MarketInputError("st_scan 缺少 MarketInputPack")
                resolution = resolve_lane_input(
                    market_input_pack,
                    "st_scan",
                    expected_sha256=market_input_sha256 or None,
                    verify_references=True,
                )
                market_input_evidence = dict(resolution.evidence)
            except (MarketInputError, OSError, ValueError) as exc:
                return {
                    "ok": False,
                    "degraded": True,
                    "blocked": True,
                    "preserve_previous": True,
                    "executable_set": [],
                    "message": f"st_scan 行情 pack 拒绝: {exc} (保留旧结论不撤回)",
                    "stats": {
                        "market_input_pack": "blocked",
                        "blocked": True,
                        "executable_set": [],
                        "preserve_previous": True,
                        "market_input_pack_error": str(exc),
                        "elapsed_s": round(_time.perf_counter() - started, 3),
                    },
                }
            if market_loader is None:
                market_loader = lambda _cfg, codes, day: _pack_market_loader(resolution, codes, day)
                env_pack_sha256 = stenv.close_environment_pack_sha256(
                    market_input_evidence, biz_date
                )
        source_closed = preopen or closed
        rows = st.universe_rows(biz_date)
        # 批次降级 = 硬失败 (universe/行情/涨停池不可用), 不含「覆盖缺口」类软 note。
        # B02 审计 A-B02-1: 停牌码当日无 bar 是市场事实而非数据故障, 若软 note 也驱动
        # 降级 → 每个交易日都 degraded=true (watchdog 每轮 ERROR 告警) 且把有效读数
        # 置空 → 情绪档常驻冰点 (2026-09-11 健康日实测覆盖 4189/4195 即触发)。
        data_notes: list[str] = []
        hard_notes: list[str] = []

        def _note(msg: str, *, hard: bool = False) -> None:
            data_notes.append(msg)
            if hard:
                hard_notes.append(msg)

        zt_today = st.zt_pool_rows(market_date)
        prev_date = previous_trading_day(market_date)
        zt_prev = st.zt_pool_rows(prev_date)
        # 环境指标覆盖同一市场样本；候选准入仍只允许可投域。
        market_codes = sorted({str(r["code"]) for r in rows + zt_today + zt_prev})
        loader = market_loader or _default_market_loader
        try:
            market = (
                (loader(cfg, market_codes, market_date) or {}) if rows and source_closed else {}
            )
        except Exception as e:
            logger.warning("st_scan 行情读取失败，发布降级快照: %r", e)
            market = {}
            _note("行情读取失败", hard=True)
        inputs = sti.scan_input_readiness(
            cfg, market_date, rows, zt_today, zt_prev, market, closed=source_closed
        )
        data_notes.extend(inputs["data_notes"])
        hard_notes.extend(inputs["hard_notes"])
        codes = inputs["codes"]
        investable_codes = inputs["investable_codes"]
        last_bar_day = inputs["last_bar_day"]
        feed_day = inputs["feed_day"]
        market_fresh = inputs["market_fresh"]
        closes_today = inputs["closes_today"]
        closes_prev = inputs["closes_prev"]
        limit_closes = inputs["limit_closes"]
        d1_limit_codes = inputs["d1_limit_codes"]
        n_cov = inputs["n_cov"]
        cov_pct = inputs["cov_pct"]
        cov_hard_fail = inputs["cov_hard_fail"]
        zt_today = inputs["zt_today"]
        zt_prev = inputs["zt_prev"]
        zt_source = inputs["zt_source"]
        zt_prev_source = inputs["zt_prev_source"]
        daily_today = inputs["daily_today"]
        daily_prev = inputs["daily_prev"]
        d1_codes = inputs["d1_codes"]
        d1_covered_n = inputs["d1_covered_n"]
        cross = inputs["cross"]
        cross_mismatch = inputs["cross_mismatch"]
        unavailable = not market_fresh or not closes_today or cov_hard_fail
        pool_path = st_pool_file_path(cfg, "st.scan", biz_date)
        close_publication = None
        if not preopen:
            publication.enter_context(st_scan_publication_lock(cfg))
            if env_writable:
                stcsr.recover_before_scan(pool_path, st, biz_date)
        # RD-11(b) 旧版归档暂存推迟到「本轮结论有效性已判明」之后、任何写库动作
        # 之前 (P1-3, 2026-12-03): 硬降级保留旧结论时不得触碰旧版归档槽。
        # 全市场广度事实顺带落盘 (MSAS 行业层「行业量能比 / 行业内 20 日新高新低差」
        # 数据面, SPEC docs/市场状态自适应系统_SPEC_20260910.md §6.3 缺口接线):
        # 复用本批已装载的全市场 1d 明细 (零新增采集), 中枢只读切片 —— 禁 MSAS 自读 5200 码行情 (250 日回放同理)。软降级: 不落盘/写库失败只留痕不炸本批。
        # 落盘时点后移到 ``hard_degraded_guard`` 与归档 begin 之后 (P1-3 / ST-07 同进退):
        # 数据源不可用早退、硬降级保留旧结论、旧版归档暂存失败三种情形均不得改写广度事实。
        breadth: dict[str, Any] = {
            "status": "preopen_not_written" if preopen else "deferred_until_admitted",
            "note": (
                "预开只发布功能池，不覆写收盘广度"
                if preopen
                else "本轮结论未获发布资格，广度事实不落盘不撤回"
            ),
        }
        if not preopen:
            # 陈旧行情的广度状态在早退路径也要如实上报；无明细探针必定不写库。
            probe = market_breadth.capture_daily_breadth(st, None, biz_date, feed_day)
            if probe["status"] == "skipped_stale":
                breadth = probe
                _note(str(breadth.get("note") or f"广度落盘 {breadth['status']}"))
        ind = sti.board_ecology(
            zt_today=zt_today,
            zt_prev=zt_prev,
            closes_today=limit_closes,
            closes_prev=closes_prev,
            limit_down_codes=set(market.get("limit_down_codes") or set()) & closes_today.keys(),
            min_samples=int(cfg.st_min_samples),
            min_prev_cov=float(cfg.st_prev_cov_floor) / 100.0,
            break_rate_detail=inputs["limit_pool_rows"],
            thermo_scale=inputs["thermo_scale"],
        )
        daily_observation = bool(
            cfg.st_shadow and daily_today is not None and daily_prev is not None
        )
        ind["daily_unsealed_rate"] = (
            daily_today["unsealed_count"] / daily_today["touched_count"]
            if daily_today is not None
            and daily_today["touched_count"] > 0
            and daily_today["high_known_n"] == daily_today["classified_n"]
            else None
        )
        if ind["promotion_rate"] is None or (ind["break_rate"] is None and not daily_observation):
            _note("关键指标样本不足或缺失", hard=True)
        # D-1 涨停池收盘覆盖率闸 (2026-09-12 裁决, §1.6): 可算样本 / D-1 涨停池
        # 总数 < st_prev_cov_floor → 溢价/晋级率类指标已诚实置 None (indicators
        # 内部判), 此处落显式硬 note 留痕 (09-11 实测 4/35=11.4% 缺口不受影响)。
        if ind.get("d1_insufficient"):
            _note(
                f"D-1 涨停池收盘覆盖 {ind['d1_cov'] * 100.0:.1f}% "
                f"< {cfg.st_prev_cov_floor:g}% (可算 {ind['samples']}/{ind['d1_total']}), "
                "溢价/晋级率指标样本不足 fail-closed 冰点",
                hard=True,
            )
        degraded = bool(hard_notes)
        if not market_fresh or not closes_today:
            ind["limit_down_cnt"] = None
            ind["thermo_score"], ind["thermo_inputs"] = None, []

        # 情绪环境闸同源输入: 七指标自算五档 (st 域权威); thermometer v2 四档 仅交叉验证落库 (v1.1 修正)。
        # B02 审计 A-B02-1: 置空条件由「任意 note」收窄为「硬失败」—— 覆盖缺口类软
        # note (停牌码当日无 bar) 曾把读数齐全的健康日压成冰点 + stage_score=0 并落
        # 伪故障注记。硬失败日保持保守姿态 (不产档位 → 冰点), 下游 st_core 空集闸
        # 只看 stage 不看 degraded, 故不得放开。中间带覆盖缺口 (50%~95%) 只落
        # 显式软 note 与 stats, 既不降级也不置空读数 (2026-09-12 裁决 §1.5 修正版,
        # 情绪档照算; 池层不复制数据层 market_data_sync 的 95% 就绪线)。
        thermo_stage: str = ""
        t = read_thermo(cfg, market_date)
        if t:
            thermo_stage = str(t.get("stage") or "")
        # §6.4 第三条强制修正输入 (2026-09-12 裁决): 前日主线集中度取自前一日
        # st_env (PIT: 严格早于当日); 指数日收益由 loader 产出, 缺失时修正不判定。
        prev_env = st.st_env_latest(before=prev_date)
        prev_mainline_conc = prev_env.get("mainline_conc") if prev_env else None
        index_ret = market.get("index_ret")
        if index_ret is None:
            _note("指数 1d 读数缺失, §6.4 第三条修正不判定")
        stage, coeff, score, notes = stenv.classify_stage(
            limit_up_cnt=None if bool(hard_notes) else ind["limit_up_cnt"],
            limit_down_cnt=ind["limit_down_cnt"],
            promote_rate=ind["promotion_rate"],
            break_rate=ind["break_rate"],
            yest_board_prem=ind["yest_board_prem"],
            board_prem=ind["board_prem"],
            ice_cnt=float(cfg.st_zt_cnt_ice),
            dt_cnt=float(cfg.st_dt_cnt_recede),
            hot_cnt=float(cfg.st_zt_cnt_hot),
            break_recede=float(cfg.st_break_rate_recede),
            promo_floor=float(cfg.st_promo_floor),
            prem_strong=float(cfg.st_prem_strong),
            coeffs=stenv.coeffs_from_cfg(cfg),
            index_ret=index_ret,
            mainline_conc=ind["mainline_conc"],
            prev_mainline_conc=prev_mainline_conc,
            intraday_optional=daily_observation,
            index_protect_pct=float(cfg.st_index_protect_pct),
            mainline_drop_abs=float(cfg.st_mainline_drop_abs),
            # 炸板率不可测的日线兜底（独立阈值）+ S2 高潮不可确认即降档（仅本调用点）
            break_rate_fallback=ind["daily_unsealed_rate"],
            fallback_recede=float(cfg.st_daily_unsealed_recede),
            climax_requires_break_rate=True,
        )
        notes.extend(data_notes)
        # 2026-12-09 裁决: 过热读数来源留痕；两种读数都缺才判「不可确认高潮」。
        overheat = stenv.overheat_fields(
            break_rate=ind["break_rate"],
            daily_unsealed_rate=ind["daily_unsealed_rate"],
            daily_observation=daily_observation,
            limit_up_cnt=ind["limit_up_cnt"],
            yest_board_prem=ind["yest_board_prem"],
            hot_cnt=float(cfg.st_zt_cnt_hot),
            prem_strong=float(cfg.st_prem_strong),
        )
        # 池文件 env 段: 正常落盘与降级标记共用同一装配口径 (禁同语义双实现)
        env_payload: dict[str, Any] = {
            "date": market_date.isoformat(),
            "stage": stage,
            "stage_score": score,
            "env_coeff": coeff,
            "thermo_stage": thermo_stage,
            "notes": notes,
            "indicators": {k: v for k, v in ind.items() if k not in ("mainline_industry",)},
            "mainline_industry": ind["mainline_industry"],
            "cross": cross,
            "zt_source": zt_source,
            "zt_prev_source": zt_prev_source,
            "index_ret": index_ret,  # §6.4 第三条修正输入 (2026-09-12 裁决)
            "prev_mainline_conc": prev_mainline_conc,
            "daily_observation": daily_observation,
            "stage_uncertain": bool(daily_observation and ind["break_rate"] is None),
            "stage_score_is_lower_bound": bool(daily_observation and ind["break_rate"] is None),
            **overheat,  # climax_unconfirmed / overheat_source / overheat_rate
            "limit_identity_unknown": market.get("limit_identity_unknown") or [],
        }
        scan_id = uuid.uuid4().hex

        # ST-02: 环境只在本批全部纯计算成功后发布 (失败不留新 scan_id 半发布)。
        # 即使硬失败，st_core 仍需冰点档阻断新开仓 (B02 A-B02-1)；仅已收盘交易日写环境。
        def _publish_env() -> None:
            if env_writable:
                st.st_env_upsert(
                    biz_date,
                    stage=stage,
                    stage_score=score,
                    thermo_stage=thermo_stage,
                    thermo_score=ind["thermo_score"],
                    limit_up_cnt=ind["limit_up_cnt"],
                    limit_down_cnt=ind["limit_down_cnt"],
                    max_board=ind["max_board"],
                    promote_rate=ind["promotion_rate"],
                    one_to_two=ind["one_to_two"],
                    two_to_three=ind["two_to_three"],
                    break_rate=ind["break_rate"],
                    yest_board_prem=ind["yest_board_prem"],
                    mainline_conc=ind["mainline_conc"],
                    env_coeff=coeff,
                    payload={
                        "notes": notes,
                        "mainline_industry": ind["mainline_industry"],
                        "cross": cross,
                        "board_prem": ind["board_prem"],
                        "degraded": degraded,
                        "scan_id": scan_id,
                        "zt_source": zt_source,
                        "zt_prev_source": zt_prev_source,
                        # 生态指标的可算样本，用于区分样本不足与数据缺失（B03 A-B03-5）。
                        "samples": ind["samples"],
                        "thermo_inputs": ind["thermo_inputs"],
                        "break_rate_source": ind["break_rate_source"],
                        # 按 §1.6 记录 D-1 覆盖率、样本总数及拒写闸判定，供库内复盘。
                        "d1_cov": ind.get("d1_cov"),
                        "d1_total": ind.get("d1_total"),
                        "d1_insufficient": bool(ind.get("d1_insufficient")),
                        "daily_observation": daily_observation,
                        "stage_uncertain": bool(daily_observation and ind["break_rate"] is None),
                        "stage_score_is_lower_bound": bool(
                            daily_observation and ind["break_rate"] is None
                        ),
                        **overheat,  # 同池文件 env 段（含 climax_unconfirmed）
                        # 保留原固定日线身份，供库内追溯（审计 S3-3）。
                        "daily_market_input": daily_market_input,
                        **({"close_env_pack_sha256": env_pack_sha256} if env_pack_sha256 else {}),
                    },
                )

        # ---- 撤回守卫 (规则 .trae/rules/pool_write_retract_guard.md §0/§3) ----
        # 数据源不可用 ≠ 当日无候选: 三个写入口均「先删后报」, 故障日不得清空旧结论
        # (ms/pools.py 同型修复)。早退: 已有有效收盘发布 → 原样保留 (ST-N01), 否则
        # 落冰点环境行供 st_core 档位门控; 非交易日/收盘前跳过环境与标记文件。
        def _degraded_base_stats() -> dict[str, Any]:
            """降级/不可用早退的公共心跳字段 (两分支共用, 防同语义双装配)。"""
            return {
                "investable_n": len(codes),
                "bar_coverage_n": n_cov,
                "bar_coverage_pct": round(cov_pct, 2),
                "feed_day": feed_day,
                "last_bar_day": last_bar_day,
                "breadth_status": breadth["status"],
                "breadth_n": int(breadth.get("n") or 0),
                "breadth_base_n": int(breadth.get("n_base") or 0),
                "stage": stage,
                "env_coeff": coeff,
                "stage_score": score,
                "admitted_n": 0,
                "zt_source": zt_source,
                "zt_prev_source": zt_prev_source,
                "path": str(pool_path),
                "market_input_pack": market_input_evidence,
                "elapsed_s": round(_time.perf_counter() - started, 3),
            }

        if unavailable:
            kept = valid_close_publication(st, cfg, biz_date) if env_writable else None
            failure_receipt = sta.record_failed_close_scan(
                cfg,
                biz_date,
                scan_id=scan_id,
                reasons=list(dict.fromkeys(hard_notes)),
                unavailable=True,
                preserved_scan_id=(kept or {}).get("scan_id"),
                enabled=not preopen,
            )
            if kept is None:
                _publish_env()
            unavailable_why = "；".join(hard_notes) or "原因未留痕"
            # 日文件: 已有 = 旧结论, 原地保留; 仅当日尚无文件时落降级标记 (UI 只读本文件,
            # 缺标记会让 st.scan 呈现 exists=False/degraded=False); 收盘前/非交易日跳过。
            if env_writable and not pool_path.exists():
                sta.write_market_unavailable_marker(
                    cfg, pool_path, biz_date, scan_id=scan_id, env_payload=env_payload
                )
            return stcsr.degraded_close_scan_result(
                ok=False,
                message=(
                    f"st_scan 数据源不可用 (可投域 {len(codes)} 只, 当日 1d 覆盖 "
                    f"{n_cov} 只, 有效数据日 {feed_day or '无'} ← {last_bar_day or '无'}; "
                    f"{unavailable_why}), 保留当日旧数据不撤回 (评分/信号/日文件均未"
                    "重写, 数据源恢复后重跑即原子替换)"
                ),
                base_stats=_degraded_base_stats(),
                extra_stats={
                    "retract_guard": "market_unavailable",
                    "preserved_scan_id": kept["scan_id"] if kept else None,
                    "failure_receipt": str(failure_receipt) if failure_receipt else None,
                },
            )

        # ---- 硬降级保留旧有效结论 (P1-3, 2026-12-03 审计) ----
        # 「可发布降级观测」与「可替换有效结论」分离: 数据源/质量硬降级且当日已有可核验
        # 有效收盘结论时, 整轮不写 (不替换评分/信号/准入/日文件/env 证明), 只写故障收据
        # (规则 pool_write_retract_guard.md §0「数据源失败不得撤回旧数据」)。
        kept_publication, failure_receipt, close_publication = stcsr.hard_degraded_guard(
            st,
            cfg,
            biz_date,
            pool_path=pool_path,
            degraded=degraded,
            env_writable=env_writable,
            preopen=preopen,
            scan_id=scan_id,
            reasons=list(dict.fromkeys(hard_notes)),
        )

        if not preopen and kept_publication is None and breadth["status"] != "skipped_stale":
            breadth = market_breadth.capture_daily_breadth(
                st, market.get("rows_by_code"), biz_date, feed_day
            )
            if breadth["status"] != "ok":
                breadth_note = str(breadth.get("note") or f"广度落盘 {breadth['status']}")
                _note(breadth_note)
                # env_payload["notes"] 在广度落盘前已定稿 (notes.extend(data_notes)),
                # 后移后须同步追加, 注记才会进 st_env.payload.notes 与日文件 env.notes。
                notes.append(breadth_note)

        # P5 四闸退出扫描 (§8.3) 只依赖行情与在册条目, 先于评分执行 (ST-04):
        # 评分/因子失败不再连带跳过退出, T+1/T+2 时钟不随评分故障漂移。
        from my_trader_pkg.intel.st.exits import run_close_exit_scan

        bars = market.get("rows_by_code") or {}
        exit_report = run_close_exit_scan(
            cfg, st, biz_date, bars, skip=preopen, load_missing=partial(loader, cfg)
        )
        exit_error = str(exit_report.get("error") or "")
        stale_exit_n = int(exit_report["stats"]["stale_skipped_n"])

        if kept_publication is not None:
            # 旧评分/信号/日文件/env 行与完成证明原样保留 (本轮未产生可替换结论);
            # 退出扫描照常执行 (ST-04), 但不再写新结论。
            return stcsr.degraded_close_scan_result(
                ok=bool(rows) and source_closed and not exit_error,
                message=(
                    f"st_scan 数据源/质量硬降级 "
                    f"({'；'.join(dict.fromkeys(hard_notes)) or '原因未留痕'}), "
                    f"保留当日旧有效结论不撤回 (scan_id={kept_publication['scan_id']}; "
                    "评分/信号/准入/日文件/env 证明均未重写), "
                    f"故障收据 {failure_receipt}; 数据源恢复后重跑即原子替换"
                ),
                base_stats=_degraded_base_stats(),
                extra_stats={
                    "retract_guard": "hard_degraded_preserved",
                    "preserve_previous": True,
                    "preserved_scan_id": kept_publication["scan_id"],
                    "failure_receipt": str(failure_receipt) if failure_receipt else None,
                    "degraded_reasons": list(dict.fromkeys(hard_notes)),
                    "exits_n": len(exit_report["exits"]),
                    "pending_exits_n": len(exit_report["pending"]),
                    "exit_stale_skipped_n": stale_exit_n,
                    "exit_scan_error": exit_error,
                },
            )

        # ---- P2 评分模型 (§6): 因子装配 → 五维评分 → 五型分型 → 三段标注 ----
        from my_trader_pkg.intel.st import factors as stf
        from my_trader_pkg.intel.st import scoring as sts

        packs = stf.build_factor_packs(
            cfg,
            st,
            biz_date=market_date,
            zt_today=zt_today,
            zt_prev=zt_prev,
            rows_by_code=market.get("rows_by_code") or {},
            closes_today=limit_closes,
        )
        leader = packs["leader"]
        capital = packs["capital"]
        theme = packs["theme"]
        position = packs["position"]
        max_board = ind["max_board"]
        prev_codes = {str(r["code"]) for r in zt_prev}

        def _dim_emotion() -> float:
            return sts.score_emotion(
                stage=stage,
                stage_score=score,
                promote_rate=ind["promotion_rate"],
                break_rate=ind["break_rate"],
            )

        def _dim_theme(code: str) -> float | None:  # 血缘不合格截面 → None (题材维记缺失)
            return sts.score_theme_item(theme.get(code) or {})

        def _dim_position(code: str) -> float:
            p = position.get(code) or {}
            return sts.score_position(
                pos_low_pct=p.get("pos_low_pct"),
                dist_high_pct=p.get("dist_high_pct"),
                cap_ok=bool(p.get("cap_ok")),
                overdraft=bool(p.get("overdraft")),
            )

        # 低吸族候选 (§6.2 断板回调): 评分按昨日连板位次/中性封板因子装配
        scored_low_pull: list[dict[str, Any]] = []
        for lp in packs["low_pull"]:
            code = str(lp["code"])
            history = [
                row
                for row in (market.get("rows_by_code") or {}).get(code, [])
                if row.biz_date <= market_date.isoformat()
            ]
            recognition = sum(1 for x in history[-20:] if x.is_limit_up)
            dims_lp: dict[str, float | None] = {
                "emotion": _dim_emotion(),
                "theme": _dim_theme(code),
                "leader": sts.score_leader(
                    board_ratio=round(int(lp.get("prev_board_count") or 0) / max_board, 4)
                    if max_board
                    else 0.0,
                    theme_top=False,
                    recognition=recognition,
                ),
                "capital": sts.score_capital(
                    seal_ratio=None,
                    turnover=lp.get("turnover"),
                    break_times=None,
                    first_seal="",
                    volume_shrink=False,
                    lhb_inst_net=(capital.get(code) or {}).get("lhb_inst_net"),
                    board_count=int(lp.get("prev_board_count") or 0),
                ),
                "position": _dim_position(code),
            }
            sdims, total, missing = sts.five_dim_score(cfg, dims_lp, sts.PLAY_LOW_PULL)
            scored_low_pull.append(
                {
                    "row": lp,
                    "dims": sdims,
                    "total": total,
                    "missing": missing,
                    "play_type": sts.PLAY_LOW_PULL,
                }
            )

        # 涨停候选评分 + 分型 (机械判定, §6.2)
        scored_board: list[dict[str, Any]] = []
        for r in zt_today:
            code = str(r["code"])
            bc = int(r.get("board_count") or 0)
            f_leader = leader.get(code) or {}
            f_capital = capital.get(code) or {}
            play_type = sts.classify_play_type(
                board_count=bc,
                prev_limit_up=code in prev_codes,
                max_board=max_board,
                theme_top=bool(f_leader.get("theme_top")),
                low_pull=False,
            )
            dims: dict[str, float | None] = {
                "emotion": _dim_emotion(),
                "theme": _dim_theme(code),
                "leader": sts.score_leader(
                    board_ratio=float(f_leader.get("board_ratio") or 0.0),
                    theme_top=bool(f_leader.get("theme_top")),
                    recognition=int(f_leader.get("recognition") or 0),
                ),
                "capital": sts.score_capital(
                    seal_ratio=f_capital.get("seal_ratio"),
                    turnover=f_capital.get("turnover"),
                    break_times=f_capital.get("break_times"),
                    first_seal=str(f_capital.get("first_seal") or ""),
                    volume_shrink=bool(f_capital.get("volume_shrink")),
                    lhb_inst_net=f_capital.get("lhb_inst_net"),
                    board_count=bc,
                ),
                "position": _dim_position(code),
            }
            if code not in d1_limit_codes:
                dims = dict.fromkeys(dims)
                play_type = ""
            sdims, total, missing = sts.five_dim_score(cfg, dims, play_type)
            scored_board.append(
                {
                    "row": r,
                    "dims": sdims,
                    "total": total,
                    "missing": missing,
                    "play_type": play_type,
                }
            )

        # st_scores 落库 (全部可评候选, PIT 可审计; 重跑覆盖幂等)
        score_rows: list[dict[str, Any]] = []
        for item in scored_board + scored_low_pull:
            code = str(item["row"]["code"])
            if item["total"] is None or code not in investable_codes:
                continue
            score_rows.append(
                dict(
                    code=code,
                    dims=item["dims"],
                    total_score=item["total"],
                    play_type=item["play_type"],
                    targets=sts.three_targets(item["play_type"]),
                    payload={
                        "dims": item["dims"],
                        "missing": item["missing"],
                        "play_type": item["play_type"],
                        "targets": sts.three_targets(item["play_type"]),
                        "notes": f"P2 评分 v1 ({item['play_type']})",
                        **stf.theme_provenance(theme.get(code) or {}),  # ST-06 截面陈旧留痕
                    },
                )
            )

        # 信号 (P1 板结构三型 + P2 分型新增 revive/leader_new_high)
        prev_board = {str(r["code"]): int(r.get("board_count") or 0) for r in zt_prev}
        signal_rows: list[tuple[str, str, str, int, float, str]] = []
        for item in scored_board:
            r = item["row"]
            code = str(r["code"])
            bc = int(r.get("board_count") or 0)
            if code not in d1_limit_codes or bc < 1:
                continue
            if bc <= 1:
                signal_rows.append(
                    (
                        biz_date.isoformat(),
                        code,
                        "first_board",
                        1,
                        1.0,
                        json.dumps({"board_count": bc}, ensure_ascii=False, allow_nan=False),
                    )
                )
            else:
                signal_rows.append(
                    (
                        biz_date.isoformat(),
                        code,
                        "promote",
                        bc,
                        round(min(bc / 3.0, 1.0), 4),
                        json.dumps({"board_count": bc}, ensure_ascii=False, allow_nan=False),
                    )
                )
            if item["play_type"] == sts.PLAY_RIDE and bc == max_board:
                signal_rows.append(
                    (
                        biz_date.isoformat(),
                        code,
                        "leader_new_high",
                        bc,
                        1.0,
                        json.dumps({"board_count": bc}, ensure_ascii=False, allow_nan=False),
                    )
                )
        # 断板信号: 复检不可信 (两侧涨停集交集 0) 时「不在 1d 涨停集」不再能证明
        # 「今日未涨停」→ 一律不产并计数留痕 (只做诚实抑制; **不放宽涨停判定口径**
        # —— R7 红线: 禁为凑非零改口径)。
        break_board_suppressed_n = 0
        for code, bc in prev_board.items():
            if bc < 2 or code in d1_limit_codes or not zt_today:
                continue
            if code in limit_closes:
                # 今日涨停身份已判定且非涨停 → 断板 (可算口径; 停牌无收盘不置位)
                if cross_mismatch:
                    break_board_suppressed_n += 1
                    continue
                signal_rows.append(
                    (
                        biz_date.isoformat(),
                        code,
                        "break_board",
                        bc,
                        1.0,
                        json.dumps({"prev_board_count": bc}, ensure_ascii=False, allow_nan=False),
                    )
                )
        for item in scored_low_pull:
            signal_rows.append(
                (
                    biz_date.isoformat(),
                    str(item["row"]["code"]),
                    "revive",
                    int(item["row"].get("prev_board_count") or 0),
                    1.0,
                    json.dumps(
                        {"prev_board_count": item["row"].get("prev_board_count")},
                        ensure_ascii=False,
                        allow_nan=False,
                    ),
                )
            )
        # P3 监管/减持解禁信号 (§7.2 regulatory 受控枚举): rules.py 事件分类
        # 单一权威 (立案处罚/减持/质押 利空族); 停牌核查由 P4 DSH 排雷维覆盖
        from my_trader_pkg.intel.st.regulatory import regulatory_hits

        reg_codes = (
            {
                str(r["code"])
                for r in list(zt_today) + list(zt_prev) + [x["row"] for x in scored_low_pull]
            }
            if rows and closed
            else set()
        )
        for hit in regulatory_hits(st, market_date, reg_codes):
            signal_rows.append(
                (
                    biz_date.isoformat(),
                    hit["code"],
                    "regulatory",
                    0,
                    1.0,
                    json.dumps(
                        {
                            "kind": hit["kind"],
                            "title": hit["title"],
                            "publish_date": hit["publish_date"],
                        },
                        ensure_ascii=False,
                        allow_nan=False,
                    ),
                )
            )

        # st.scan 候选 (P2): 条目装配与准入留痕行由 pool_artifacts 承接 (纯计算搬运)。
        entries, admission = sta.build_scan_candidates(
            scored_board,
            scored_low_pull,
            investable_codes=investable_codes,
            d1_limit_codes=d1_limit_codes,
            biz_date=biz_date,
            position=position,
            theme=theme,
            board_candidate_min=_BOARD_CANDIDATE_MIN,
        )
        if preopen:
            preopen_context.verify_consumer(cfg=cfg, today=biz_date)
            if preopen_context.late_generated:
                for entry in entries:
                    entry["final"].update(late_generated=True, suggest_only=True, needs_review=True)
                    entry["final"]["notes"] = "迟生成日线观察，仅建议；" + entry["final"]["notes"]
        cfg.st_dir.mkdir(parents=True, exist_ok=True)
        generated_at = _project_as_cn(_tz_now_cn()).isoformat()
        scan_document: dict[str, Any] = {
            "date": biz_date.isoformat(),
            "snapshot_id": scan_id if preopen else "close",  # 预开物理身份与相位分列
            "degraded": degraded,
            "scan_id": scan_id,
            "generated_at": generated_at,
            "meta": {
                **(
                    {
                        "purpose": preopen_context.purpose,
                        "run_id": preopen_context.run_id,
                        "execution_date": biz_date.isoformat(),
                        "market_asof": market_date.isoformat(),
                        "target_universe_date": preopen_context.target_universe_date.isoformat(),
                        "source_date": market_date.isoformat(),
                        "snapshot_phase": preopen_context.snapshot_phase,
                        "actual_phase": preopen_context.actual_phase,
                        "late_generated": preopen_context.late_generated,
                        "suggest_only": preopen_context.suggest_only,
                        "formal_sample": False,
                        "generated_at": generated_at,
                        "daily_market_input": dict(preopen_context.daily_market.evidence),
                    }
                    if preopen
                    else {
                        # 盘后快照的适用快照字段（UI 此前对盘后件恒显示「未知」）：
                        # 盘后无独立执行/行情口径，三者即业务日；目标可投域日、晚生成、
                        # 仅建议、输入证据是盘前观察概念，盘后不写，读侧按「不适用」展示。
                        "execution_date": biz_date.isoformat(),
                        "market_asof": market_date.isoformat(),
                        "source_date": market_date.isoformat(),
                        "snapshot_phase": "close",
                    }
                ),
                # 输入身份透传（真实单池观察闭环 2026-10-15）：close 分支此前不落
                # daily_market_input（审计 S3-4）。preopen 分支走上方
                # preopen_context.daily_market.evidence；close 分支落传入的
                # daily_market_input（None 时不落，避免污染）。
                **(
                    {"daily_market_input": daily_market_input}
                    if not preopen and daily_market_input is not None
                    else {}
                ),
                "engine": "st.scoring",
                **stf.theme_batch_fields(theme),
                **stf.scan_static_meta(cfg),
            },
            "env": env_payload,
            "payload_hash": payload_hash(entries),
            "entries": entries,
        }
        pending = stcsr.stage_pending(pool_path, scan_document) if close_publication else None
        # 纯计算完成后才进入写阶段 (ST-07): 环境/评分/信号/留痕同一事务同进退, 提交后
        # 再发环境证明与日文件; 任一步异常整体回滚, 不留半发布。
        with st.publication_transaction():
            _publish_env()
            if not preopen:
                st.st_scores_replace(biz_date, score_rows)
                st.st_signals_upsert(signal_rows, biz_date=biz_date, include_regulatory=True)
                sta.log_scan_admissions(st, admission, scan_id, degraded, close_publication)
        if env_writable and env_pack_sha256 and not degraded:
            stenv.publish_close_environment_proof(cfg.st_dir, biz_date, st, scan_id)
        # 预开只建缺失目标; 收盘同日替换先认领旧版归档槽再替换 (RD-11(b), C1 可追溯)
        publish = (
            partial(atomic_write_json, overwrite=False)
            if close_publication is None
            else partial(close_publication.replace, write=atomic_write_json)
        )
        stcsr.publish_scan_artifact(publish, pool_path, scan_document, pending=pending)
        if not preopen and not degraded:
            # 有效结论已原子替换: 清理同日故障收据, 恢复读侧「最新有效」语义
            # (清理失败只留痕, 读侧继续按降级 fail-safe)。
            sta.clear_scan_failure_receipt(cfg, biz_date)

        n_admitted = sum(1 for e in entries if e["final"]["admitted"])
        n_scored = sum(1 for item in scored_board + scored_low_pull if item["total"] is not None)
        # S-9 (2026-12-03 审计): 旧 `scored_n` 统计全部有总分候选, 而 st_scores 落库
        # 只收可投域码 (pools.py 落库过滤) —— 两值口径不同, 补机械可读拆分字段,
        # 避免 86/76 被误读为「数据丢失」。
        n_scored_investable = sum(
            1
            for item in scored_board + scored_low_pull
            if item["total"] is not None and str(item["row"]["code"]) in investable_codes
        )
        n_filtered_noninvestable = n_scored - n_scored_investable
        n_low_pull = len(scored_low_pull)
        # 退出扫描「待评估」数 (B03 P2 / ST-N10): 缺当日 bar 的在册码价格类判定不成立。
        stale_exit_n = int(exit_report["stats"]["stale_skipped_n"])
        return {
            "ok": bool(rows) and source_closed and not exit_error,
            **({"pool_path": str(pool_path.resolve())} if preopen else {}),
            "degraded": degraded,
            "message": (
                f"st_scan 完成: 可投域 {len(codes)} 只 (当日 1d 覆盖 {n_cov} 只, "
                f"有效数据日 {feed_day or '无'} ← {last_bar_day or '无'}), "
                f"涨停 {len(zt_today)} 只 "
                f"({_cross_msg(cross)}), 评分 {n_scored} 只 (可投域落库 "
                f"{n_scored_investable} 只, 非可投域过滤 {n_filtered_noninvestable} 只; "
                f"低吸候选 {n_low_pull} 只), 连板候选 {n_admitted} 只, "
                f"情绪档 {stage} (系数 {coeff}) → {pool_path} (P2 影子期, 仅落盘不部署)"
                + (f"; 无当日行情待评估退出 {stale_exit_n} 只" if stale_exit_n else "")
                + (f"; 四闸退出扫描失败 (评分照常发布): {exit_error}" if exit_error else "")
                + stf.theme_block_note(theme)
                + (
                    f"; 涨停复检交集 0, 断板信号抑制 {break_board_suppressed_n} 只"
                    if break_board_suppressed_n
                    else ""
                )
            ),
            "stats": {
                "investable_n": len(codes),
                "bar_coverage_n": n_cov,
                "bar_coverage_pct": round(cov_pct, 2),
                "d1_cov": ind.get("d1_cov"),
                # D-1 覆盖闸状态的**机械可消费**布尔 (§1.6 裁决面, 2026-09-12):
                # 库内已有 payload.indicators.d1_insufficient, 心跳侧原先只有
                # `d1_cov` 浮点 (消费者须自行持有 st_prev_cov_floor 才能判读) ——
                # 与 §6.4 第三条的 `index_ret_missing` 对齐为同粒度布尔。
                "d1_insufficient": bool(ind.get("d1_insufficient")),
                "index_ret": index_ret,
                # 指数读数缺失的**机械可消费**标记 (§6.4 第三条数据面, 2026-09-12 A+C):
                # 仅落在 payload.notes 文本里时无机械消费方 (watchdog 不解析 notes),
                # 「修正恒不判定」不可见; 布尔落 stats 后心跳/告警/复盘可直接判读。
                # 语义 = 陷阱检测输入缺失 → **不判定** (非安全闸, 不 fail-closed)。
                "index_ret_missing": index_ret is None,
                "feed_day": feed_day,
                "breadth_status": breadth["status"],
                "breadth_n": int(breadth.get("n") or 0),
                "breadth_base_n": int(breadth.get("n_base") or 0),
                "limit_n": len(zt_today),
                "admitted_n": n_admitted,
                # 旧键兼容 (`scored_n` = 全部有总分候选; 心跳/存量消费者沿用)。
                "scored_n": n_scored,
                # S-9 (2026-12-03): 评分口径机械可读拆分 —— 可投域落库数 / 非可投域
                # 过滤数; 关系 scored_n == scored_investable_n + filtered_noninvestable_n。
                "scored_investable_n": n_scored_investable,
                "filtered_noninvestable_n": n_filtered_noninvestable,
                "low_pull_n": n_low_pull,
                "match_rate": cross["match_rate"],
                "cross_mismatch": cross_mismatch,
                "break_board_suppressed_n": break_board_suppressed_n,
                "d1_coverage_n": d1_covered_n,
                "d1_coverage_total": len(d1_codes),
                "stage": stage,
                "env_coeff": coeff,
                "stage_score": score,
                "promotion_rate": ind["promotion_rate"],
                "break_rate": ind["break_rate"],
                "daily_unsealed_rate": ind["daily_unsealed_rate"],
                "daily_observation": daily_observation,
                "stage_uncertain": bool(daily_observation and ind["break_rate"] is None),
                "stage_score_is_lower_bound": bool(daily_observation and ind["break_rate"] is None),
                "yest_board_prem": ind["yest_board_prem"],
                "last_bar_day": last_bar_day,
                "zt_source": zt_source,
                "zt_prev_source": zt_prev_source,
                "exits_n": len(exit_report["exits"]),
                "pending_exits_n": len(exit_report["pending"]),
                "exit_stale_skipped_n": stale_exit_n,
                "exit_scan_error": exit_error,
                **stf.theme_stats(theme),
                "elapsed_s": round(_time.perf_counter() - started, 3),
                "path": str(pool_path),
                "market_input_pack": market_input_evidence,
            },
        }


__all__ = ["payload_hash", "run_st_scan", "st_pool_file_path"]
