"""中线池月度重评与组合建议批 (SPEC 20260908 §8/§9, P5).

run_mt_core 月度重评 (§7.3): watch 层 fit=True 候选 (双签第一签) ×
mt_latest_score × mt_hypotheses → 三闸扫描 → 组合约束引擎 → 缓冲带 →
建议名单 mt_core_YYYYMMDD.json. **只出建议不部署** (§9.4): 产物 meta 带
shadow/suggest_only, 绝不写任何部署/仿真通道, 实盘走人工四眼通道; 库内
core 层条目为建议态 (suggest_only=True) 供 UI/验证批消费.

- 三闸扫描 (§8.3): price_stop (收盘 ≤ 成本 −8%) / trend_break (浮盈且收盘
  跌破 50 日线) / time_stop (入池超 3 个月且无正收益) / profit_surge
  (浮盈 >100% 后回撤 20%); 触发者写 mt_pool_exit (受控枚举) + 准入留痕.
  无 entry_price 的观察态跳过价格/时间闸 (诚实). logic_broken (杀逻辑) 由
  快审复核承载: fit=False 的在池成员移出核心建议并记录「逻辑复核建议」,
  **不自动清仓** (§8.3 逻辑闸人工承载).
- 组合约束 (§9.1): 核心池 8-15 只 (规模不足不硬凑, 宁缺毋滥) / 单票 8%
  重点 15% / 单行业 30% (超限截断) / 事件主线 (重组/军工) 合计 20% 帽 /
  单笔风险 ≤1.25% 账户 (cap × 8% 止损) 校验.
- 缓冲带 (§8.2): 新进须高于末位 10%, 在池者跌出末位 ×0.9 才移除.
- 兑现率对照 (§6.3): 历史 upside 与当前对比, EPS 情景缺位记 needs_review
  (不做假数据); 连续 2 月 <70% 的逻辑复核属人工审计, 本批只标注.
- 反身性监测 (§8.4): 融资余额不接入 (§14-4 裁决); 以 lhb 活跃度 (近 5 个
  交易日上榜) + 12-1 动量分位环比下降 ≥20 分位作为快环衰竭代理, 触发减仓
  建议 (notes 标注, **不自动执行**).
- 大盘方向闸 (§9.3): mt.market_gate 记录标定 (FTD/派发日)。**弱市档已接线
  (§8.3)**: state=defensive 时价格闸收紧至 `mt_price_stop_weak_pct` (-5%),
  实际执行档随产物 meta.price_stop_regime 留痕 (weak/normal, 供误杀率标定);
  闸不可得/未确立 (none/uptrend/insufficient_data) → normal 档 -8% (不因闸
  缺失而收紧)。**总仓位控制 (×0.5/停开新仓) 仍不接线** —— 只出建议不部署
  (§9.4), 仓位类闸门在人工部署通道承载。
"""

from __future__ import annotations

import datetime as _dt
import json
import logging
import math
from typing import Any, Callable

from my_trader_pkg.common.tz_utils import as_cn as _project_as_cn
from my_trader_pkg.intel.mt.review import (
    hypothesis_core_block,
    linked_hypothesis,
    resolve_hypothesis,
    review_fit,
)
from my_trader_pkg.intel.mt.scoring import core_gate, three_multiplier
from my_trader_pkg.intel.pool_core_commit import (
    STALE_SCORE,
    SnapshotCompensationError,
    commit_with_snapshot,
    retained_core_entry,
    score_is_stale,
)
from my_trader_pkg.intel.source_registry import business_day

logger = logging.getLogger("intel.mt.portfolio")

# 退出理由受控枚举 (SPEC §8.3; 新增值走 schema 评审)
EXIT_PRICE_STOP = "price_stop"
EXIT_TREND_BREAK = "trend_break"
EXIT_PROFIT_SURGE = "profit_surge"
EXIT_TIME_STOP = "time_stop"
EXIT_LOGIC_BROKEN = "logic_broken"
EXIT_TARGET_REACHED = "target_reached"
EXIT_EARNINGS_MISS = "earnings_miss"
EXIT_CYCLE_PEAK = "cycle_peak"
EXIT_CROWDING_REVERSE = "crowding_reverse"
EXIT_REGULATORY = "regulatory"
EXIT_SEASONAL_REVIEW = "seasonal_review"
EXIT_REASONS = (
    EXIT_PRICE_STOP,
    EXIT_TREND_BREAK,
    EXIT_PROFIT_SURGE,
    EXIT_TIME_STOP,
    EXIT_LOGIC_BROKEN,
    EXIT_TARGET_REACHED,
    EXIT_EARNINGS_MISS,
    EXIT_CYCLE_PEAK,
    EXIT_CROWDING_REVERSE,
    EXIT_REGULATORY,
    EXIT_SEASONAL_REVIEW,
)

# §8.2 证伪退出冷却，沿用长线的证伪退出族；价格/容量退出不擅自延长禁入。
REENTRY_THEME = "mt"
_EXIT_WITH_COOLDOWN = frozenset(
    {EXIT_LOGIC_BROKEN, EXIT_EARNINGS_MISS, EXIT_CYCLE_PEAK, EXIT_CROWDING_REVERSE, EXIT_REGULATORY}
)


def _exit_cooldown_until(cfg: Any, exited_at: str) -> str:
    from my_trader_pkg.market.trading_session import add_trading_days

    exited = _dt.date.fromisoformat(exited_at[:10])
    return add_trading_days(exited, cfg.mt_cooldown_trading_days).isoformat()


def _record_exit_cooldown(cfg: Any, st: Any, code: str, reason: str, exited_at: str) -> None:
    if reason in _EXIT_WITH_COOLDOWN:
        st.record_reentry(
            code,
            REENTRY_THEME,
            reason,
            exited_at,
            _exit_cooldown_until(cfg, exited_at),
            _commit=False,
        )


# 纯事件主线主题 (§9.1: 重组/军工等纯事件主线合计 ≤20%; v1 初值标定域 §10.3)
EVENT_THEMES = frozenset({"并购重组", "军工新域新质"})

# 重点票判定 (v1 初值标定域): 首批种子第一梯队 (§11.1) 标记为重点票候选,
# 人工可改 payload.focus 覆盖
_FOCUS_TIER = "第一"

# 反身性快环衰竭代理阈值 (§8.4): 12-1 动量分位环比下降 ≥20 分位 + lhb 活跃
_MOM_DECAY_PCTILE = 20.0


def scores_adjacent_weeks(previous: _dt.date, current: _dt.date) -> bool:
    """两个评分日是否落在相邻的 ISO 周（中线评分按周批，键为次一交易日）。

    环比只在「上一周期 → 本周期」成立；相隔更久（整周无评分、长假后重启）不是环比，
    不得拿来触发减仓建议。ISO 年周跨年也正确（2026-12-28 与 2027-01-04 相邻）。
    """
    prev_year, prev_week, _ = previous.isocalendar()
    cur_year, cur_week, _ = current.isocalendar()
    prev_monday = _dt.date.fromisocalendar(prev_year, prev_week, 1)
    cur_monday = _dt.date.fromisocalendar(cur_year, cur_week, 1)
    return (cur_monday - prev_monday).days == 7


# 单笔风险上限 (§9.1 米勒维尼口径): 仓位 × 8% 止损 ≤ 1.25% 账户
_RISK_PER_TRADE_MAX_PCT = 1.25


def _surge_window(
    closes: list[float],
    *,
    entry_price: float,
    entered_at: str | None,
    biz_date: _dt.date,
) -> list[float]:
    """profit_surge 高点窗口 (§3.5): 尽量截到入场之后, 防入场前历史高点误触发.

    closes 无 bar 日期 → 用 entered_at 到 biz_date 的交易日估计 (×5/7, 假期近似)
    从序列末尾截窗; 估计值超出序列长度或 entered_at 缺失 → 退化为近 250 根
    (中线窗口). 估计偏差只影响窗口边界几根, 对 20% 回撤触发不敏感.
    """
    # 入场后截窗 (防入场前历史高点误触 profit_surge, docstring §3.5): 无论序列长短,
    # 有 entered_at 就按交易日估计截到入场后; 无法估计才退化 (短序列全序列/长序列近 250)。
    # 修复 (#4922 独立审计 R-surge): 原 len<=250 直接返回全序列, 把入场前高点纳入窗口,
    # 次新股 60 天~1 年天然 ≤250 根 → 仅小幅浮盈也被判「翻倍后回撤」误触止损。
    try:
        entered = _dt.date.fromisoformat(str(entered_at or "")[:10])
    except ValueError:
        entered = None
    if entered is not None:
        bars_est = round((biz_date - entered).days * 5 / 7)
        if 0 < bars_est < len(closes):
            return closes[-bars_est:]
    return closes if len(closes) <= 250 else closes[-250:]


def scan_exit_gates(
    cfg: Any,
    *,
    closes: list[float],
    entry_price: float | None,
    entered_at: str | None,
    biz_date: _dt.date,
    market_gate_defensive: bool = False,
) -> str | None:
    """三闸扫描 (SPEC §8.3): 返回首个触发的 exit_reason, 未触发 None.

    - price_stop: 收盘 ≤ 成本 ×(1 − 8%) (v1.1 定稿 §14-2); **弱市档** ——
      大盘方向闸 (§9.3) 状态 = defensive 时按 `mt_price_stop_weak_pct`
      (-5%, §8.3「弱市档收紧 3-5%」欧奈尔口径) 收紧, 由调用方传入
      `market_gate_defensive`; 大盘闸不可得/未确立 (none/insufficient_data)
      一律按 normal 档 -8% (诚实: 不因闸缺失而收紧, 与 §9.3 降级方向一致);
    - profit_surge: 浮盈 >100% (高点 > 成本×2) 后自高点回撤 20% (§3.5);
      高点代理 = 近 250 交易日窗口最高收盘 (入场前历史高点不入窗, 防误触发;
      无 bar 日期对齐的已知近似);
    - trend_break: 浮盈状态下收盘跌破 50 日线 (欧奈尔+米勒维尼移动止盈);
    - time_stop: 入池超 3 个月且无正收益 (利弗莫尔「赔钱股不超 3 个月」).
    无 entry_price (观察态) 或行情缺失 → None (诚实跳过, 不编造).
    """
    if not closes or entry_price is None or entry_price <= 0:
        return None
    stop_pct = cfg.mt_price_stop_weak_pct if market_gate_defensive else cfg.mt_price_stop_pct
    close = closes[-1]
    if close <= entry_price * (1.0 + stop_pct / 100.0):
        return EXIT_PRICE_STOP
    surge_window = _surge_window(
        closes, entry_price=entry_price, entered_at=entered_at, biz_date=biz_date
    )
    high = max(surge_window)
    if high > entry_price * 2.0 and close < high * (1.0 - cfg.mt_profit_surge_dd_pct / 100.0):
        return EXIT_PROFIT_SURGE
    if close > entry_price and len(closes) >= 50:
        ma50 = sum(closes[-50:]) / 50.0
        if close < ma50:
            return EXIT_TREND_BREAK
    try:
        entered = _dt.date.fromisoformat(str(entered_at or "")[:10])
    except ValueError:
        entered = None
    if entered is not None:
        # 完整月数 (day-aware). 修复 (#4922 独立审计 F6): 原「年月差」丢弃日, 入池
        # 61~63 天即判满 3 个月, 最多提前约 1 个月误触时间闸 (§8.3「入池超 3 个月」).
        months = (biz_date.year - entered.year) * 12 + (biz_date.month - entered.month)
        if biz_date.day < entered.day:
            months -= 1
        if months >= cfg.mt_time_stop_months and close <= entry_price:
            return EXIT_TIME_STOP
    return None


def core_select(
    cfg: Any,
    *,
    prev_active: set[str],
    ranked: list[dict[str, Any]],
    group_of: Callable[[str], str],
    event_of: Callable[[str], bool],
    retained: set[str] | None = None,
    admissions_paused: bool = False,
) -> dict[str, Any]:
    """月度调样缓冲带 + 组合约束引擎 (SPEC §8.2/§9.1, 确定性贪心):

    - 按总分降序; 候选数 > core_max 时末位 = 第 core_max 名分数, 否则末位=0
      (缓冲带不生效, 但约束帽仍生效);
    - 在池者: 分数 ≥ 末位×0.9 保留; 新进: 分数 ≥ 末位×1.1 且逐帽校验;
    - 单行业 ≤30% / 事件主线 ≤20%: 触发即截断 (跳过低分触发者, 记 cap 原因);
    - 规模不足 core_min 不硬凑 (宁缺毋滥, 父 SPEC「禁止凑池」同纪律).
    返回 {kept, entered, exited, admitted, capped_out: {code: reason}, warnings}.
    """
    ordered = sorted(ranked, key=lambda r: (-(r.get("total_score") or -1.0), r["code"]))
    kept = sorted(retained or ())
    if not ordered and not kept:
        return {
            "kept": [],
            "entered": [],
            "exited": sorted(prev_active),
            "admitted": [],
            "capped_out": {},
            "warnings": [],
        }
    available = cfg.mt_core_max - len(kept)
    cutoff = (
        ordered[available - 1].get("total_score") or 0.0 if 0 < available < len(ordered) else 0.0
    )
    keep_bar = cutoff * cfg.mt_buffer_out_factor
    enter_bar = cutoff * (1.0 + cfg.mt_buffer_in_pct / 100.0)
    sector_cap = cfg.mt_sector_cap_pct / 100.0
    event_cap = cfg.mt_event_theme_cap_pct / 100.0

    entered: list[str] = []
    capped_out: dict[str, str] = {}
    counts: dict[str, int] = {}
    for code in kept:
        group = group_of(code) or "未知"
        counts[group] = counts.get(group, 0) + 1
    event_n = sum(bool(event_of(code)) for code in kept)
    total_candidates = len(ordered) + len(kept)

    def _group_limit(cap: float) -> int:
        # 帽语义 (§9.1): 组内数量 ≤ cap×目标组合规模 N (N=min(core_max, 候选数)),
        # 向下取整; 微型组合下限 1 只, 防止首只候选被 30% 帽误杀 (空组合死锁).
        # 按目标规模静态折算而非当前进度, 避免贪心逐只校验在单组组合上死锁.
        return max(1, int(cap * min(cfg.mt_core_max, total_candidates)))

    sector_limit = _group_limit(sector_cap)
    event_limit = _group_limit(event_cap)
    # 先给缓冲带内的旧成员分配容量，再用新候选补位；全部成员共用同一硬帽。
    selection_order = [r for r in ordered if r["code"] in prev_active] + [
        r for r in ordered if r["code"] not in prev_active
    ]
    for r in selection_order:
        code = r["code"]
        if admissions_paused and code not in prev_active:
            capped_out[code] = "hypothesis_review_pending"
            continue
        group = group_of(code) or "未知"
        is_event = bool(event_of(code))
        score = r.get("total_score") or 0.0
        threshold = keep_bar if code in prev_active else enter_bar
        if len(kept) + len(entered) >= cfg.mt_core_max:
            capped_out[code] = "core_max"
            continue
        if score < threshold:
            capped_out[code] = "buffer_band"
            continue
        if counts.get(group, 0) + 1 > sector_limit:
            capped_out[code] = "sector_cap"
            continue
        if is_event and event_n + 1 > event_limit:
            capped_out[code] = "event_theme_cap"
            continue
        (kept if code in prev_active else entered).append(code)
        counts[group] = counts.get(group, 0) + 1
        if is_event:
            event_n += 1
    admitted = kept + entered
    exited = [c for c in prev_active if c not in kept]
    warnings = [
        f"{g}: {n}/{len(admitted)}"
        for g, n in sorted(counts.items())
        if admitted and n / len(admitted) > sector_cap
    ]
    # 低水位留痕 (C-16, 2026-09-13): 下界为目标值非闸 —— 规模不足不硬凑
    # (宁缺毋滥), 但「低于目标下界」必须诚实可见 (随产物 sector_warnings 行)
    if len(admitted) < cfg.mt_core_min:
        warnings.append(
            f"核心池 {len(admitted)} 只 < 目标下界 {cfg.mt_core_min} 只 (规模不足不硬凑, 仅留痕)"
        )
    return {
        "kept": kept,
        "entered": entered,
        "exited": exited,
        "admitted": admitted,
        "capped_out": capped_out,
        "warnings": warnings,
    }


def _default_price_loader(
    cfg: Any, codes: list[str], *, as_of: _dt.date | None = None
) -> dict[str, list[float]]:
    """三闸扫描行情默认装载 (复用 lt.factors.load_price_series 权威实现)."""
    from my_trader_pkg.adapters.common.code_resolver import route_plain_to_xt_symbol
    from my_trader_pkg.intel.lt.factors import load_price_series

    syms: list[str] = []
    for c in codes:
        try:
            sym = route_plain_to_xt_symbol(c)
        except Exception:
            sym = ""
        if sym:
            syms.append(sym)
    return load_price_series(syms, as_of=as_of)


def _thesis_of(hyp: dict[str, Any] | None, payload: dict[str, Any]) -> str:
    """投资逻辑摘要: 有假设用 thesis, 无假设以种子验证要点作 thesis 摘要
    (§5.3 假设登记制 — 首批观察候选深度研究前无假设属预期形态)."""
    if hyp is not None and hyp.get("thesis"):
        return str(hyp["thesis"])
    points = payload.get("verify_points") or []
    return "验证要点: " + "; ".join(str(p) for p in points[:4]) if points else ""


def hypothesis_state(
    store: Any,
    entry: dict[str, Any],
    *,
    core_entry: dict[str, Any] | None,
    as_of: _dt.date,
) -> tuple[dict[str, Any] | None, bool | None, bool]:
    hypothesis = resolve_hypothesis(store, entry, as_of=as_of, core_entry=core_entry)
    core_hypothesis = linked_hypothesis(store, core_entry, as_of=as_of)
    falsified = any(
        item is not None and item.get("status") == "falsified"
        for item in (hypothesis, core_hypothesis)
    )
    return hypothesis, review_fit(store, entry, hypothesis, as_of=as_of), falsified


def verify_hypothesis_inputs(
    store: Any,
    *,
    watch: dict[str, dict[str, Any]],
    core: dict[str, dict[str, Any]],
    states: dict[str, tuple[dict[str, Any] | None, bool | None, bool]],
    entering: set[str],
    as_of: _dt.date,
) -> None:
    """发布事务内重核所有既有核心和本次拟纳新的输入版本。"""
    current_watch = {entry["code"]: entry for entry in store.mt_pool_entries(layer="watch")}
    current_core = {entry["code"]: entry for entry in store.mt_pool_entries(layer="core")}
    if current_core != core:
        raise RuntimeError("核心成员在批内变更，须按当前证据重评")
    for code in core.keys() | entering:
        current = current_watch.get(code) or current_core.get(code)
        if (
            current is None
            or current_watch.get(code) != watch.get(code)
            or hypothesis_state(store, current, core_entry=current_core.get(code), as_of=as_of)
            != states[code]
        ):
            raise RuntimeError(f"{code} 假设或复核在批内变更，须按当前证据重评")


def run_mt_core(
    cfg: Any,
    today: _dt.date | None = None,
    *,
    store: Any = None,
    price_loader: Callable[..., dict[str, list[float]]] | None = None,
) -> dict[str, Any]:
    """mt_core 月度重评批 (SPEC §7.3): 三闸扫描 → 组合约束 → 建议名单.

    只出建议不部署 (§9.4); 库内 core 层条目为建议态 (suggest_only=True,
    approval=pending_manual); 双签第二签 (人工审批) 生效前不进入任何部署/
    仿真通道. 返回 {ok, degraded, message, stats} 与既有批同形态.
    """
    from my_trader_pkg.intel.mt.catalyst import lhb_recent_rows
    from my_trader_pkg.intel.mt.market_gate import load_market_gate_state
    from my_trader_pkg.intel.mt.pools import mt_pool_file_path, payload_hash
    from my_trader_pkg.intel.store import IntelStore

    biz_date = business_day(today)
    day = biz_date.isoformat()
    own = store is None
    st = store or IntelStore(cfg.db_path)
    try:
        all_watch = st.mt_pool_entries(layer="watch", active_only=False)
        all_core = st.mt_pool_entries(layer="core", active_only=False)
        watch = [e for e in all_watch if not e.get("exited_at")]
        core = [e for e in all_core if not e.get("exited_at")]
        prev_active = {e["code"] for e in core}
        watch_by_code = {e["code"]: e for e in watch}
        core_by_code = {e["code"]: e for e in core}
        hypothesis_states = {
            code: hypothesis_state(
                st,
                watch_by_code.get(code) or core_by_code[code],
                core_entry=core_by_code.get(code),
                as_of=biz_date,
            )
            for code in watch_by_code.keys() | prev_active
        }
        cand_codes = sorted(
            {code for code in watch_by_code if hypothesis_states[code][1] is True} | prev_active
        )

        closes_map: dict[str, list[float]] = {}
        if cand_codes:
            closes_map = (
                price_loader(cfg, cand_codes)
                if price_loader is not None
                else _default_price_loader(cfg, cand_codes, as_of=biz_date)
            )
        # degraded: 行情覆盖率 < 50% (镜像 run_mt_scan 口径)。修复 (#4922 独立审计
        # R-degraded): 原硬编 False, 行情面全缺时三闸静默跳过却报 ok, 掩盖「闸没跑」。
        _covered = sum(1 for c in cand_codes if closes_map.get(c))
        degraded = bool(cand_codes) and _covered < len(cand_codes) * 0.5
        # LM-07: 降级 (行情覆盖 <50%) 时本批零写库 —— 三闸退出、核心 upsert、冷却与
        # 准入留痕全部只进产物 (归档槽, conclusion_valid=False), 不改库内池状态。
        manual_cooldowns: list[tuple[str, str, str, str]] = []
        manual_blocked: set[str] = set()
        if not degraded:
            # 人工退出即影响本批准入，冷却台账随快照提交，重跑由公共台账幂等合并。
            for entry in all_watch + all_core:
                exited_at = str(entry.get("exited_at") or "")
                manual_reason = str(entry.get("exit_reason") or "")
                if exited_at and exited_at[:10] <= day and manual_reason in _EXIT_WITH_COOLDOWN:
                    code = entry["code"]
                    until = _exit_cooldown_until(cfg, exited_at)
                    manual_cooldowns.append((code, manual_reason, exited_at, until))
                    if until > day:
                        manual_blocked.add(code)

        # 大盘方向闸 (§9.3) 前置加载: 弱市档 (defensive) 收紧价格闸 (§8.3) 须在
        # 三闸扫描前就位; none/uptrend/insufficient_data/取数失败 → normal 档
        # (诚实: 不因闸不可得而收紧, 与 §9.3 降级方向一致)。状态同时供产物 meta。
        market_gate = load_market_gate_state(cfg, as_of=biz_date)
        weak_regime = bool(market_gate.get("defensive"))
        price_stop_regime = "weak" if weak_regime else "normal"

        # ---- 三闸扫描 (§8.3): 触发 → mt_pool_exit + 留痕, 出池者不进建议 ----
        exits: list[dict[str, Any]] = []
        for code in cand_codes:
            # 止损成本基准取 core 行 (真实建仓成本); 观察态 watch 行 entry_price=None,
            # 三闸诚实跳过 (§8.3). 修复 (#4922 独立审计 F4): 原 watch-first 顺序使已晋升
            # core 的标的仍取到 entry_price=None 的活跃 watch 行 → 三闸止损对核心池成员
            # 永不触发 (被 seasonal_review 掩盖或永驻池, 止损留痕缺失).
            core_row = core_by_code.get(code)
            entry = core_row or watch_by_code.get(code) or {}
            # 已登记证伪优先于价格闸与快审拒绝，保留逻辑退出及20交易日冷却事实。
            reason = (
                EXIT_LOGIC_BROKEN
                if hypothesis_states[code][2]
                else scan_exit_gates(
                    cfg,
                    closes=closes_map.get(code) or [],
                    entry_price=entry.get("entry_price"),
                    entered_at=entry.get("entered_at"),
                    biz_date=biz_date,
                    market_gate_defensive=weak_regime,
                )
            )
            if reason is None:
                continue
            layer = entry.get("layer") or ("core" if code in prev_active else "watch")
            # 退池写库延到发布事务内 (LM-06), 与核心 upsert/留痕/产物同一边界
            exits.append({"code": code, "layer": layer, "exit_reason": reason})
        exited_codes = {x["code"] for x in exits}

        # ---- 逻辑闸 (§8.3): fit=False 移出核心建议, 真实持仓仍由人工复核 ----
        logic_advice: list[dict[str, Any]] = []
        for code in sorted(prev_active):
            we = watch_by_code.get(code)
            if we is not None and hypothesis_states[code][1] is False:
                logic_advice.append(
                    {
                        "code": code,
                        "advice": "logic_broken_review",
                        "note": "快审未通过 (fit=False): 移出核心建议, 真实持仓待人工复核 (§8.3)",
                    }
                )

        # ---- 候选排名 (评分 + 假设 + 兑现率对照 + 反身性代理) ----
        # 评分日上界取本批业务日 (AUD-20261207-mt-pool-audit/MT-06 裁决 A): 同函数内
        # mt_latest_score(before=) 与 mt_validate 早已按此截断, 唯独这里没有 → --date 回放
        # 会把 T 之后的评分日当「上周」, 用未来分位算假衰减; 非交易日跑时的配对也会与
        # 「最新分」错位。上界同时排除 mt_scan 预生成的次日业务键 (D+1)。
        score_dates = st.mt_score_dates(limit=2, before=biz_date)
        prev_scores: dict[str, Any] = {}
        score_gap = False
        if len(score_dates) >= 2:
            if scores_adjacent_weeks(score_dates[0], score_dates[1]):
                prev_scores = {str(r["code"]): r for r in st.mt_scores_rows(score_dates[0])}
            else:
                # 评分间隔跨过周期：不是环比，保留原建议门控但标 unknown。
                score_gap = True

        ranked: list[dict[str, Any]] = []
        gate_rejects: dict[str, str] = {}
        stale_codes: set[str] = set()
        no_current_price: set[str] = set()
        pending_hypothesis: set[str] = set()
        reflexivity: dict[str, Any] = {}
        for code in sorted(set(cand_codes) - exited_codes):
            entry = watch_by_code.get(code) or core_by_code[code]
            hyp, fit, _ = hypothesis_states[code]
            block = hypothesis_core_block(hyp, fit)
            if code in prev_active and block in {"no_hypothesis", "hypothesis_review_pending"}:
                pending_hypothesis.add(code)
                gate_rejects[code] = block
                continue
            # as-of（20261003 泳道审计 PS-06-F002，pit-repro F-1④ 同型）：只认
            # biz_date 当时已发生的退池冷却 —— biz_date 之后才退池的行不得为更早
            # 的历史重放凭空造出 cooldown 拒绝。生产前向（exited_at<=当日）恒真，
            # 行为零变化（store docstring 保证与不传 as_of 逐字节一致）。
            if code in manual_blocked or st.reentry_blocked(
                code, REENTRY_THEME, day, as_of=biz_date
            ):
                gate_rejects[code] = "cooldown"
                continue
            payload = entry.get("payload") or {}
            if block:
                gate_rejects[code] = block
                continue
            score = st.mt_latest_score(code, before=biz_date)
            if score is None or score.get("total_score") is None:
                gate_rejects[code] = "no_score"
                continue
            if score_is_stale(score, biz_date, cfg.mt_core_score_max_age_days):
                # LM-04: 旧评分 (及其价格) 不得支撑本月准入
                gate_rejects[code] = STALE_SCORE
                stale_codes.add(code)
                continue
            thesis = _thesis_of(hyp, payload)
            notes: list[str] = []
            needs_review = False
            # 兑现率对照 (§6.3): EPS 情景缺位 → 诚实 needs_review, 不做假数据
            # 评分价与业务日同代时即当日封存价；旧评分价只留审计，改取当前
            # as-of 收盘末值重算 upside，缺当日价拒新入选（LM-N04）。
            score_day = str(score.get("biz_date") or "")[:10]
            price_payload = (score.get("payload") or {}).get("price")
            closes_s = closes_map.get(code)
            price: float | None = (
                (price_payload if price_payload else (closes_s[-1] if closes_s else None))
                if score_day == day
                else (closes_s[-1] if closes_s else None)
            )
            if (
                not isinstance(price, (int, float))
                or isinstance(price, bool)
                or not math.isfinite(float(price))
                or float(price) <= 0
            ):
                gate_rejects[code] = "no_current_price" if score_day != day else "missing_price"
                no_current_price.add(code)
                continue
            upside = three_multiplier(
                eps_bull=(hyp or {}).get("eps_bull"),
                eps_neutral=(hyp or {}).get("eps_neutral"),
                eps_bear=(hyp or {}).get("eps_bear"),
                pe_target=(hyp or {}).get("pe_target"),
                pe_bear=(hyp or {}).get("pe_bear"),
                price=price,
            )
            passed, reason = core_gate(cfg, upside.get("neutral"), upside.get("bear"))
            if not passed:
                gate_rejects[code] = reason
                continue
            prev_up = score.get("upside_neutral")
            if hyp is None or hyp.get("eps_neutral") is None or prev_up is None:
                notes.append("EPS 情景缺位, 兑现率对照证据不足 (§6.3), 不做假数据")
                needs_review = True
            elif prev_up > 0 and (upside.get("neutral") or 0) / prev_up < 0.7:
                notes.append("兑现率 <70%: 连续 2 月触发逻辑复核 (§6.3), 本批只标注")
                needs_review = True
            # 单笔风险闸 (§9.1): cap × 8% 止损 ≤ 1.25% 账户 (米勒维尼口径)
            cap_pct = (
                cfg.mt_focus_cap_pct
                if payload.get("focus") or str(payload.get("tier") or "") == _FOCUS_TIER
                else cfg.mt_single_cap_pct
            )
            risk_pct = cap_pct * abs(cfg.mt_price_stop_pct) / 100.0
            if risk_pct > _RISK_PER_TRADE_MAX_PCT:
                notes.append(
                    f"单笔风险 {risk_pct:.2f}% > {_RISK_PER_TRADE_MAX_PCT}% 上限 (§9.1), 需人工复核仓位"
                )
                needs_review = True
            # 反身性快环衰竭代理 (§8.4): 动量分位环比降 ≥20 且 lhb 近期活跃
            mom_now = (score.get("payload") or {}).get("mom_pctile")
            mom_prev = (prev_scores.get(code, {}).get("payload") or {}).get("mom_pctile")
            lhb_rows = lhb_recent_rows(st, code, biz_date, days=5)
            lhb_active = bool(lhb_rows) if lhb_rows is not None else None
            # 具名变量 + 显式 None 守卫 (布尔中间量 decay 不携带静态收窄)
            if (
                mom_now is not None
                and mom_prev is not None
                and mom_prev - mom_now >= _MOM_DECAY_PCTILE
                and lhb_active
            ):
                notes.append(
                    "反身性快环衰竭代理触发 (§8.4): 动量衰减 + lhb 活跃, "
                    "减仓 ≥50% 建议 (不自动执行)"
                )
                needs_review = True
                reflexivity[code] = {
                    "decay": round(mom_prev - mom_now, 4),
                    "lhb_active": lhb_active,
                    "advice": "reduce_half_suggest",
                }
            elif lhb_active is None:
                reflexivity[code] = {"note": "lhb 席位数据面缺失, 快环衰竭代理不可用 (§8.4 诚实)"}
            elif score_gap and mom_now is not None:
                reflexivity[code] = {
                    "comparison": "unknown_gap",
                    "note": "评分间隔跨过周期, 动量环比不可用 (不触发减仓建议)",
                    "previous_score_date": score_dates[0].isoformat(),
                }
            ranked.append(
                {
                    "code": code,
                    "total_score": float(score.get("total_score") or 0.0),
                    "path_type": score.get("path_type") or "",
                    "theme": str(payload.get("theme") or ""),
                    "thesis": thesis,
                    "upside": upside,
                    "cap_pct": cap_pct,
                    "needs_review": needs_review,
                    "notes": notes,
                    "in_core": code in prev_active,
                    "hypothesis_id": hyp["hypothesis_id"] if hyp else None,
                    "score_date": str(score.get("biz_date") or "")[:10],
                }
            )

        retained = (stale_codes | pending_hypothesis | no_current_price) & (
            prev_active - exited_codes
        )
        admissions_paused = bool(pending_hypothesis)
        themes = {
            e["code"]: str(
                (e.get("payload") or {}).get("theme")
                or (watch_by_code.get(e["code"], {}).get("payload") or {}).get("theme")
                or ""
            )
            for e in core
            if e["code"] in retained
        }
        themes.update({r["code"]: r["theme"] for r in ranked})

        rebal = core_select(
            cfg,
            prev_active=prev_active - exited_codes,
            ranked=ranked,
            group_of=lambda code: themes.get(code, ""),
            event_of=lambda code: themes.get(code, "") in EVENT_THEMES,
            retained=retained,
            admissions_paused=admissions_paused,
        )

        def _db_writes() -> None:
            # ---- 库内同步 (建议态, 镜像 lt_core; 不写部署通道): 全部 _commit=False ----
            verify_hypothesis_inputs(
                st,
                watch=watch_by_code,
                core=core_by_code,
                states=hypothesis_states,
                entering=set(rebal["entered"]),
                as_of=biz_date,
            )
            for code, reason, exited_at, until in manual_cooldowns:
                st.record_reentry(code, REENTRY_THEME, reason, exited_at, until, _commit=False)
            for x in exits:
                st.mt_pool_exit(
                    x["code"], x["layer"], x["exit_reason"], exited_at=day, _commit=False
                )
                _record_exit_cooldown(cfg, st, x["code"], x["exit_reason"], day)
                layer_payload = json.dumps(
                    {"layer": x["layer"]}, ensure_ascii=False, allow_nan=False
                )
                rows = [(day, "mt_core", x["code"], "rejected", x["exit_reason"], layer_payload)]
                st.log_admissions(rows, _commit=False)
            for r in ranked:
                if r["code"] in rebal["entered"]:
                    # entry_price 兜底链拆局部变量 (收盘序列末值, 无序列 → None)
                    closes_s = closes_map.get(r["code"])
                    st.mt_pool_upsert(
                        r["code"],
                        "core",
                        hypothesis_id=r["hypothesis_id"],
                        entered_at=day,
                        entry_price=(closes_s[-1] if closes_s else None),
                        next_review=(biz_date + _dt.timedelta(days=30)).isoformat(),
                        payload={
                            "suggest_only": True,
                            "approval": "pending_manual",
                            "position_cap_pct": r["cap_pct"],
                            "upside": r["upside"],
                            "theme": r["theme"],
                            "score_date": r["score_date"],
                        },
                        _commit=False,
                    )
            for code in rebal["exited"]:
                if code not in exited_codes:
                    exit_reason = EXIT_SEASONAL_REVIEW
                    st.mt_pool_exit(code, "core", exit_reason, exited_at=day, _commit=False)
                    _record_exit_cooldown(cfg, st, code, exit_reason, day)
            for code, reason in sorted(gate_rejects.items()):
                if code in retained:
                    continue
                rows = [(day, "mt_core", code, "rejected", reason, '{"suggest_only":true}')]
                st.log_admissions(rows, _commit=False)
            for r in ranked:
                admitted = r["code"] in rebal["admitted"]
                score_payload = json.dumps(
                    {"suggest_only": True, "score": r["total_score"]},
                    ensure_ascii=False,
                    allow_nan=False,
                )
                reason = "" if admitted else rebal["capped_out"].get(r["code"], "buffer_band")
                decision = "admitted" if admitted else "rejected"
                rows = [(day, "mt_core", r["code"], decision, reason, score_payload)]
                st.log_admissions(rows, _commit=False)

        # ---- 建议名单产物 (只出建议, meta.shadow=True) ----
        entries = [retained_core_entry(c, "mt_core", gate_rejects[c]) for c in sorted(retained)]
        for entry in entries:
            if entry["code"] in pending_hypothesis:
                entry["final"]["notes"] = "保留既有核心成员，等待研究假设签认与复核"
        for r in ranked:
            admitted = r["code"] in rebal["admitted"]
            entries.append(
                {
                    "code": r["code"],
                    "reviews": {
                        "mt_core": {
                            "score": r["total_score"],
                            "path_type": r["path_type"],
                            "thesis": r["thesis"],
                            "upside": r["upside"],
                            "hypothesis_id": r["hypothesis_id"],
                            "score_date": r["score_date"],
                        }
                    },
                    "final": {
                        "admitted": admitted,
                        "needs_review": admissions_paused or r["needs_review"] or not admitted,
                        "position_cap": "0%" if admissions_paused else f"{r['cap_pct']:g}%",
                        "notes": "; ".join(r["notes"]),
                    },
                }
            )
        for x in exits:
            entries.append(
                {
                    "code": x["code"],
                    "reviews": {"mt_core": {"exit": x["exit_reason"]}},
                    "final": {
                        "admitted": False,
                        "needs_review": True,
                        "position_cap": "",
                        "notes": f"三闸退出: {x['exit_reason']} (§8.3)",
                    },
                }
            )
        entries.sort(key=lambda e: e["code"])
        path = mt_pool_file_path(cfg, "core", biz_date)
        artifact = {
            "date": biz_date.isoformat(),
            "generated_at": _project_as_cn(_dt.datetime.now(tz=_dt.UTC)).isoformat(),
            "meta": {
                "engine": "mt.core-gate",
                "llm_enabled": False,
                "suggest_only": True,
                "shadow": True,  # §9.4/§14-7: 只出建议, 影子期不部署
                "dual_sign": "second_sign_pending_manual_approval",
                "admissions_paused": admissions_paused,
                "hypothesis_review_pending": sorted(pending_hypothesis),
                "market_gate": market_gate,  # §9.3: 只记录标定, 不控仓
                # §8.3 弱市档: 本次三闸扫描实际执行档 (weak=-5% / normal=-8%),
                # 由大盘闸 defensive 决定, 供审计与后续误杀率标定
                "price_stop_regime": price_stop_regime,
                "score_max_age_days": cfg.mt_core_score_max_age_days,
                "db_written": not degraded,  # LM-07: 降级批不改库
            },
            "gate_rejects": gate_rejects,
            "exits": exits,
            "logic_advice": logic_advice,
            "reflexivity": reflexivity,
            "sector_warnings": rebal["warnings"],
            "event_theme_capped": [
                c for c, why in rebal["capped_out"].items() if why == "event_theme_cap"
            ],
            "payload_hash": payload_hash(entries),
            "entries": entries,
        }
        try:  # LM-06: 库写与快照同一事务边界; LM-07: 降级时零写库, 产物落归档槽
            path, _ = commit_with_snapshot(
                st,
                path,
                artifact,
                source="mt_core",
                conclusion_valid=not degraded,
                db_writes=(lambda: None) if degraded else _db_writes,
            )
        except Exception as exc:
            logger.warning("mt_core 发布失败，保留旧结论: %s", str(exc)[:160])
            return {
                "ok": False,
                "degraded": True,
                "message": f"mt_core 发布失败，库未改动: {exc}",
                "stats": {
                    "publish_error": str(exc),
                    "preserve_previous": not isinstance(exc, SnapshotCompensationError),
                },
            }
        return {
            "ok": True,
            "degraded": degraded,
            "message": (
                f"mt_core 月度重评建议: 候选 {len(ranked)} 只, 三闸退出 {len(exits)} 只, "
                f"建议名单 {len(rebal['admitted'])} 只 (新进 {len(rebal['entered'])} / "
                f"在池 {len(rebal['kept'])} / 移出 {len(rebal['exited'])}), "
                f"门槛拒 {len(gate_rejects)} 只, 逻辑闸复核建议 {len(logic_advice)} 条 "
                f"[价格闸 {price_stop_regime} 档] → {path} "
                f"(仅建议不部署, 第二签待人工审批)"
            ),
            "stats": {
                "candidates_n": len(ranked),
                "exits": exits,
                "entered": len(rebal["entered"]),
                "kept": len(rebal["kept"]),
                "exited": len(rebal["exited"]),
                "admitted": len(rebal["admitted"]),
                "gate_rejects": gate_rejects,
                "sector_warnings": rebal["warnings"],
                "logic_advice": logic_advice,
                "price_stop_regime": price_stop_regime,
                "market_gate_state": market_gate.get("state"),
                "db_written": not degraded,
                "stale_score_n": len(stale_codes),
                # 参与环比的两个评分日 (留痕: 回放核对与审计都能看出用了哪两天)
                "score_dates": [d.isoformat() for d in score_dates],
                "hypothesis_review_pending": sorted(pending_hypothesis),
                "path": str(path),
            },
        }
    finally:
        if own:
            st.close()


__all__ = [
    "EVENT_THEMES",
    "EXIT_REASONS",
    "core_select",
    "run_mt_core",
    "scan_exit_gates",
]
