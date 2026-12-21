"""st 四闸退出扫描 + 冷却再入 (SPEC 20260909 v1.1 §8.3/§8.2/§9.2, P5).

受控枚举 = SPEC §8.3 表九项 (镜像 mt/portfolio.py 已合 ``scan_exit_gates`` 结构):

- 本模块机械判定的闸 (四 + 一):
  regulatory (逻辑闸, 最高优先) → next_day_flat (隔日闸) → break_support
  (破位闸) → profit_surge (回撤铁律, 骑乘族); seasonal_review 由 st_core 日频
  重评承接 (头部容量外移除, portfolio.run_st_core);
- env_retreat: 动作 = 「新开仓关闭 + 持仓降仓」(非退出) —— 由 st_core 环境闸
  (退潮/冰点 → 空集) 承接, 不写 exited_at (诚实注释, 不编造退出);
- 诚实边界 (不机械产): logic_broken 需 DSH 题材证伪人工确认 (P4 人设维度);
  target_reached 依赖三段标注 (影子期全 None, §6.3); crowding_reverse 需席位
  集中/热度/巨量数据 (P5 未接线) —— 三项留人工/后续期, 不伪造触发.

T+1 语义 (§6.2/§9.2/§15 验收「T+1 买入日信号只记录不执行」): 入池日/次日
信号只记录 (payload.pending_exit), 最早 T+2 开盘执行 (写 exited_at); 档位按
交易日历权威 ``add_trading_days`` 判定。

冷却再入 (§8.2): 断板/破位/回撤退出 → ``pool_reentry_log`` 记 5 交易日冷却
(st_cooldown_trading_days); 监管/逻辑闸走黑名单通道, 不入冷却 (SPEC §8.2 原文
「监管退出不适用冷却」).
"""

from __future__ import annotations

import datetime as _dt
import json
import logging
from typing import Any, Callable

logger = logging.getLogger("intel.st.exits")

# exit_reason 受控枚举 (SPEC §8.3 表九项)
EXIT_ENV_RETREAT = "env_retreat"
EXIT_NEXT_DAY_FLAT = "next_day_flat"
EXIT_BREAK_SUPPORT = "break_support"
EXIT_PROFIT_SURGE = "profit_surge"
EXIT_LOGIC_BROKEN = "logic_broken"
EXIT_REGULATORY = "regulatory"
EXIT_TARGET_REACHED = "target_reached"
EXIT_CROWDING_REVERSE = "crowding_reverse"
EXIT_SEASONAL_REVIEW = "seasonal_review"

EXIT_REASONS = (
    EXIT_ENV_RETREAT,
    EXIT_NEXT_DAY_FLAT,
    EXIT_BREAK_SUPPORT,
    EXIT_PROFIT_SURGE,
    EXIT_LOGIC_BROKEN,
    EXIT_REGULATORY,
    EXIT_TARGET_REACHED,
    EXIT_CROWDING_REVERSE,
    EXIT_SEASONAL_REVIEW,
)

# 冷却族 (§8.2): 断板/破位/回撤退出后再入须过冷却; 监管/逻辑闸走黑名单不适用
_COOLDOWN_REASONS = frozenset(
    {EXIT_NEXT_DAY_FLAT, EXIT_BREAK_SUPPORT, EXIT_PROFIT_SURGE, EXIT_CROWDING_REVERSE}
)

# 隔日闸适用分型 (§6.2/§8.3): 首板族/启动族/接力族 —— T+1 收盘未封板 (= 未晋级
# 成功) → T+2 开盘离场 (三者在日线可观测面上同形: T+1 bar 非涨停)。
# 2026-09-12 裁决 (§1.7): 补齐接力族 (SPEC §8.3「晋级失败日收盘未回封」);
# 低吸族「买入起 3 日不反弹」为不同触发 (3 日窗口), 影子期低吸族 observe 不直接
# fit → 登记待 P3 标定放行时实现, 本批不伪造。
_FLAT_GATE_PLAYS = frozenset({"首板族", "启动族", "接力族"})

REENTRY_THEME = "st"

# 退出视图「待评估」原因 (ST-N10): 价格类闸缺当前真实 bar 时只登记不造退出。
UNEVALUABLE_STALE_BAR = "stale_bar"
UNEVALUABLE_NO_BAR = "no_current_bar"
UNEVALUABLE_LOAD_FAILED = "bar_load_failed"


def exit_clock_day(entered_at: Any, payload: dict[str, Any] | None) -> str:
    """退出时钟锚日 (ST-N11): 优先 ``payload.signal_day``, 缺失/不可解析回落 ``entered_at``.

    SPEC §6.2: 信号日 D 收盘评分 → D+1 开盘买 → 最早 D+2 开盘卖。core 在 D+1 盘前入池,
    其 ``entered_at`` (= 生效日 D+1) 若直接当时钟锚, 最早退出日比 watch 晚一个交易日;
    core 新入行显式记 ``signal_day`` (= 信号日) 作为时钟锚, ``entered_at`` 仍是生效日。
    历史已在册行无 ``signal_day`` → 沿用原 ``entered_at`` 时钟, 不回改。
    """
    raw = (payload or {}).get("signal_day")
    if raw:
        try:
            return _dt.date.fromisoformat(str(raw)[:10]).isoformat()
        except ValueError:
            logger.debug("signal_day 不可解析, 回落 entered_at 原时钟: %r", raw)
    return str(entered_at or "")[:10]


def t1_state(entered_at: str, biz_date: _dt.date) -> str:
    """T+1 档位: 'pre' (入池当日) / 't1' (T+1 买入日) / 't2+' (可执行退出).

    日期不可解析 → 'pre' (信号只记录, 保守不执行, 不编造交易日上下文).
    """
    from my_trader_pkg.market.trading_session import add_trading_days

    try:
        entered = _dt.date.fromisoformat(str(entered_at or "")[:10])
    except ValueError:
        return "pre"
    t1 = add_trading_days(entered, 1)
    if biz_date < t1:
        return "pre"
    if biz_date == t1:
        return "t1"
    return "t2+"


def _entry_basis(rows: list[Any], entered_at: str, entry_ref: float | None) -> float | None:
    """退出判定基准价: entry_ref 优先; 缺失回填入池日 (或其后首个) bar 收盘.

    观察态条目 entry_ref 为 None (review/core upsert 口径), 以入池日收盘作
    参考成本 —— 诚实近似 (docstring 标注), 不编造成交价.
    """
    if isinstance(entry_ref, (int, float)) and float(entry_ref) > 0:
        return float(entry_ref)
    for r in rows:
        if str(getattr(r, "biz_date", "")) >= entered_at and float(getattr(r, "close", 0.0)) > 0:
            return float(r.close)
    return None


def _t1_bar(rows: list[Any], entered_at: str) -> Any | None:
    """入池日 **T+1 当日** bar (隔日闸判定锚); 该日无 bar → None (缺则不判).

    B03 审计 A-B03-2: 旧实现取「入池日之后**首个** bar」—— T+1 停牌/缺 bar 时会
    锚到 T+2 或更晚的行, 把「T+1 收盘未封板」判在错误的日子上 (T+1 无 bar 时
    不得用更晚的 bar 顶替)。锚点日期按交易日历权威 ``add_trading_days`` 推出。
    """
    from my_trader_pkg.market.trading_session import add_trading_days

    try:
        entered = _dt.date.fromisoformat(str(entered_at or "")[:10])
    except ValueError:
        return None
    target = add_trading_days(entered, 1).isoformat()
    for r in rows:
        if str(getattr(r, "biz_date", "")) == target:
            return r
    return None


def _surge_window(rows: list[Any], entered_at: str) -> list[float]:
    """profit_surge 高点窗口: 截到入池之后 (防入池前历史高点误触发, mt 同口径)."""
    out = [
        float(r.close)
        for r in rows
        if str(getattr(r, "biz_date", "")) >= entered_at and float(getattr(r, "close", 0.0)) > 0
    ]
    return out


def _price_gates_stale(rows: list[Any], biz_date: _dt.date | None) -> bool:
    """行情末根日期是否未到业务日 (1d 未更新到当日 → 价格类判定不可信).

    停牌与「数据源未交付」一视同仁 (两种形态在末根日期上同形)。
    ``biz_date=None`` 或空序列 → False (无业务日上下文时不加闸, 与既有语义一致)。
    """
    if biz_date is None or not rows:
        return False
    return str(getattr(rows[-1], "biz_date", "")) != biz_date.isoformat()


def scan_exit_gates(
    cfg: Any,
    *,
    play_type: str,
    rows: list[Any],
    entry_ref: float | None,
    entered_at: str,
    reg_hit: bool,
    biz_date: _dt.date | None = None,
) -> str | None:
    """四闸扫描 (SPEC §8.3): 返回首个触发 exit_reason, 未触发/不可判 None.

    判定序 (逻辑闸最高优先): regulatory → next_day_flat → break_support →
    profit_surge (骑乘族专属). 行情缺失/无基准价 → None (诚实跳过, 不编造).

    ``biz_date`` 提供时另加业务日闸: 末根 bar 日期 ≠ 业务日 → 价格类闸一律不判
    (返回 None) —— 陈旧收盘价不得触发破位/回撤 (2026-09-11 B03 审计: 1d 大面积
    陈旧实测 5219 码中 4633 码末根止于 09-04; 同链 ``factors.build_factor_packs``
    已要求 ``rows[-1].biz_date == 业务日``, 此处为漏网补齐)。逻辑闸不依赖行情,
    仍最高优先 (与「完全无行情」时 reg_hit 仍触发的现状同口径)。隔日闸按同一
    纪律锚定业务日: 只认 ``add_trading_days(entered_at, 1)`` 当日 bar (``_t1_bar``),
    该日无 bar 则不可判 (不得用更晚的 bar 顶替)。
    """
    if reg_hit:
        return EXIT_REGULATORY
    if not rows:
        return None
    if _price_gates_stale(rows, biz_date):
        return None
    basis = _entry_basis(rows, entered_at, entry_ref)
    if basis is None or basis <= 0:
        return None
    close = float(getattr(rows[-1], "close", 0.0) or 0.0)
    if close <= 0:
        return None
    # 隔日闸 (§6.2): 首板/启动族 T+1 收盘未封板 → T+2 开盘离场
    if play_type in _FLAT_GATE_PLAYS:
        first = _t1_bar(rows, entered_at)
        if first is not None and not bool(getattr(first, "is_limit_up", False)):
            return EXIT_NEXT_DAY_FLAT
    # 破位闸 (§9.1 档位缩放): 收盘破基准 × (1 − 档位阈值%)
    from my_trader_pkg.intel.st.portfolio import break_pct_for

    limit_pct = float(getattr(rows[-1], "limit_pct", 0.10) or 0.10)
    bp = break_pct_for(limit_pct)
    if close <= basis * (1.0 - bp / 100.0):
        return EXIT_BREAK_SUPPORT
    # 回撤铁律 (§8.3): 骑乘族浮盈 >30% 后自高点回撤 15%
    if play_type == "骑乘族":
        window = _surge_window(rows, entered_at)
        if window:
            high = max(window)
            gain = float(cfg.st_profit_surge_gain_pct) / 100.0
            dd = float(cfg.st_profit_surge_dd_pct) / 100.0
            if high > basis * (1.0 + gain) and close < high * (1.0 - dd):
                return EXIT_PROFIT_SURGE
    return None


def _shadow_top_flags(payload: dict[str, Any], rows: list[Any]) -> int:
    """S6 顶部信号计数（exits 侧口径，缺数据记 0 不编造）:
    pos60≥0.95 / pre5≥25% / 量比≥2 / 3 板+。只用于影子信号, 不进退出判定。
    """
    flags = 0
    if int(payload.get("board_count") or 0) >= 3:
        flags += 1
    closes = [float(getattr(r, "close", 0.0) or 0.0) for r in rows]
    closes = [c for c in closes if c > 0]
    if len(closes) >= 6 and closes[-6] > 0 and (closes[-1] / closes[-6] - 1.0) >= 0.25:
        flags += 1
    volumes = [
        float(getattr(r, "volume", 0.0) or 0.0)
        for r in rows
        if float(getattr(r, "volume", 0.0) or 0.0) > 0
    ]
    if len(volumes) >= 6:
        avg5 = sum(volumes[-6:-1]) / 5.0
        if avg5 > 0 and volumes[-1] / avg5 >= 2.0:
            flags += 1
    window60 = closes[-60:]
    if len(window60) >= 10:
        lo, hi = min(window60), max(window60)
        if hi > lo and (closes[-1] - lo) / (hi - lo) >= 0.95:
            flags += 1
    return flags


def scan_shadow_signals(
    cfg: Any,
    *,
    play_type: str,
    rows: list[Any],
    entry_ref: float | None,
    entered_at: str,
    payload: dict[str, Any],
    biz_date: _dt.date | None = None,
) -> list[dict[str, Any]]:
    """S7/S8 影子离场信号（SPEC §10.4）: 只落盘, **不触发退出/冷却/台账**.

    - ``time_stop`` (S8): 持满 5 个交易日且窗口内最高收盘 < 基准 ×1.03
      （MFE5<3% 的收盘代理; 实测该组见顶率 89%、r5 −9.6%）;
    - ``crowding_reverse`` (S7): top_flags≥3 且 T+1 冲高回落
      （high > open×1.05 且 close < high; S10 三价口径的日线版）。
    行情缺失/窗口未走满 → 空列表（诚实跳过, 不编造触发）。
    """
    signals: list[dict[str, Any]] = []
    if not rows or biz_date is None:
        return signals
    from my_trader_pkg.market.trading_session import add_trading_days

    basis = _entry_basis(rows, entered_at, entry_ref)
    if basis is None or basis <= 0:
        return signals
    try:
        entered = _dt.date.fromisoformat(str(entered_at or "")[:10])
    except ValueError:
        return signals
    day5 = add_trading_days(entered, 5)
    if biz_date >= day5:
        post = [
            (str(getattr(r, "biz_date", "")), float(getattr(r, "close", 0.0) or 0.0))
            for r in rows
            if str(getattr(r, "biz_date", "")) >= entered_at
        ]
        post = [(d, c) for d, c in post if c > 0]
        if len(post) >= 5 and post[-1][0] == biz_date.isoformat():
            closes5 = [c for _, c in post[:5]]
            if max(closes5) < basis * 1.03:
                signals.append(
                    {"reason": "time_stop", "mfe5_proxy": round(max(closes5) / basis - 1.0, 6)}
                )
    if _shadow_top_flags(payload, rows) >= 3:
        t1 = _t1_bar(rows, entered_at)
        if t1 is not None:
            op = float(getattr(t1, "open", 0.0) or 0.0)
            hi = float(getattr(t1, "high", 0.0) or 0.0)
            cl = float(getattr(t1, "close", 0.0) or 0.0)
            if op > 0 and hi > op * 1.05 and cl < hi:
                signals.append(
                    {"reason": "crowding_reverse", "top_flags": _shadow_top_flags(payload, rows)}
                )
    return signals


def _cooldown_until(cfg: Any, reason: str, exited_at: str) -> str | None:
    """冷却族 → 可再入日 ISO; 非冷却族 → None (§8.2: 监管/逻辑闸走黑名单不入冷却).

    抽独立函数供单事务写入口 ``st_pool_exit_and_log`` 与 ``record_exit_cooldown``
    共用 (禁同语义双实现)。
    """
    if reason not in _COOLDOWN_REASONS:
        return None
    from my_trader_pkg.market.trading_session import add_trading_days

    exited = _dt.date.fromisoformat(exited_at[:10])
    return add_trading_days(exited, cfg.st_cooldown_trading_days).isoformat()


def record_exit_cooldown(cfg: Any, st: Any, code: str, reason: str, exited_at: str) -> None:
    """冷却再入记录 (§8.2): 冷却族 → pool_reentry_log (5 交易日).

    监管/逻辑闸走黑名单通道, 不入冷却 (SPEC §8.2 原文); seasonal_review
    为常规调样亦不入冷却.

    四闸退出主链已改走 ``st_pool_exit_and_log`` 单事务 (B07, 2026-09-12);
    本函数保留给非四闸调用方 (行为逐字不变)。
    """
    until = _cooldown_until(cfg, reason, exited_at)
    if until is None:
        return
    st.record_reentry(code, REENTRY_THEME, reason, exited_at, until)


def scan_and_apply_exits(
    cfg: Any,
    st: Any,
    *,
    biz_date: _dt.date,
    rows_by_code: dict[str, list[Any]],
    reg_hit_codes: set[str],
    no_bar_reason: str = UNEVALUABLE_NO_BAR,
) -> dict[str, Any]:
    """对 st.watch/st.core 活跃条目扫描四闸 → 退出/挂起 + 冷却 + 留痕.

    ``reg_hit_codes`` 必须是**监管命中集** (``regulatory_hits`` 产出), 不是待扫
    候选全集 —— 传候选全集会让候选池内的全部持仓被判成监管清仓 (独立审计实证).

    - t1 档 (T+1 买入日): 信号只记录 (payload.pending_exit), 不写 exited_at
      (§15 验收「T+1 买入日信号只记录不执行」);
    - profit_surge (t2+): 降档 ≥50% 而非整仓退出 (2026-09-12 裁决 §1.8) ——
      st_pool_mark_reduce 幂等标记 + cap_pct 减半, 不写 exited_at / 不入冷却 /
      不落 rejected 台账; 已标记条目不再重复触发;
    - t2+ 档 (其余闸): 执行退出 (st_pool_exit) + 冷却 + pool_admission_log 留痕;
      上一日挂起的 pending_exit 在本档落实 (行情缺失时以 pending 原因兜底);
    - 行情未到业务日 (该码末根 bar 早于 ``biz_date``): 价格类闸不评估 → 只计入
      ``stats.stale_skipped_n`` + ``stale_skipped`` 明细, 不写 exited_at / 冷却 /
      rejected 台账 (2026-09-11 B03 审计 P2; 陈旧收盘价不得触发不可逆状态);
    - 在册活跃码根本没有行情行 (如已不在可投域且补取失败/无 bar, ST-N10): 同样登记
      「待评估」(``reason`` = ``no_bar_reason``), 不造退出; 监管闸/T+1 pending 兜底照旧。
    返回 {"exits": [...], "pending": [...], "reduced": [...], "scanned_n": n,
    "stale_skipped": [...], "stats": {scanned_n, exits_n, pending_n,
    reduced_n, stale_skipped_n}}.
    """
    active = st.st_pool_entries(active_only=True)
    exits: list[dict[str, Any]] = []
    pending: list[dict[str, Any]] = []
    reduced: list[dict[str, Any]] = []
    stale_skipped: list[dict[str, Any]] = []
    shadow_signals: list[dict[str, Any]] = []
    for e in active:
        code = str(e["code"])
        layer = str(e["layer"])
        if layer not in ("watch", "core"):
            continue
        payload = e.get("payload") or {}
        entered_at = exit_clock_day(e.get("entered_at"), payload)
        state = t1_state(entered_at, biz_date)
        if state == "pre":
            continue  # 入池当日: 无 T+1 判定上下文
        pending_reason = str((payload.get("pending_exit") or {}).get("reason") or "")
        code_rows = rows_by_code.get(code) or []
        reason = scan_exit_gates(
            cfg,
            play_type=str(payload.get("play_type") or ""),
            rows=code_rows,
            entry_ref=e.get("entry_ref"),
            entered_at=entered_at,
            reg_hit=code in reg_hit_codes,
            biz_date=biz_date,
        )
        # S7/S8 影子离场信号 (SPEC §10.4): 只落盘, 不参与上面的退出判定
        shadow_new = scan_shadow_signals(
            cfg,
            play_type=str(payload.get("play_type") or ""),
            rows=code_rows,
            entry_ref=e.get("entry_ref"),
            entered_at=entered_at,
            payload=payload,
            biz_date=biz_date,
        )
        if shadow_new:
            seen = {
                str(item.get("reason")): str(item.get("at") or "")
                for item in (payload.get("exit_signals") or [])
                if isinstance(item, dict)
            }
            fresh = [s for s in shadow_new if str(s.get("reason")) not in seen]
            if fresh:
                records = [dict(item, at=biz_date.isoformat()) for item in fresh]
                st.st_pool_patch_payload(
                    code,
                    layer,
                    {"exit_signals": [*payload.get("exit_signals", []), *records]},
                )
                shadow_signals.extend({"code": code, "layer": layer, **rec} for rec in records)
        if reason is None:
            reason = pending_reason  # T+1 记录的信号在 T+2 落实 (行情缺失兜底)
        if reason == EXIT_PROFIT_SURGE and payload.get("profit_surge_reduced"):
            continue  # 已降档 (幂等标记), 防每日反复减半 (§8.3 动作 = 降档非清仓)
        if not reason:
            # 价格类闸因行情未到业务日而未评估 → 只留痕 (计数 + 明细), 绝不写
            # exited_at/冷却/台账; pending 兜底路径不在此列 (T+1 语义优先)。
            if not code_rows:
                stale_skipped.append(
                    {"code": code, "layer": layer, "last_bar_day": "", "reason": no_bar_reason}
                )
            elif _price_gates_stale(code_rows, biz_date):
                stale_skipped.append(
                    {
                        "code": code,
                        "layer": layer,
                        "last_bar_day": str(getattr(code_rows[-1], "biz_date", "")),
                        "reason": UNEVALUABLE_STALE_BAR,
                    }
                )
            continue
        if state == "t1":
            st.st_pool_mark_pending(code, layer, reason, biz_date.isoformat())
            pending.append({"code": code, "layer": layer, "reason": reason})
            continue
        # profit_surge (§8.3 动作列): 「无条件降档 ≥50%」= 减仓非清仓
        # (2026-09-12 裁决 §1.8)。执行降档: 幂等标记 + cap_pct 减半, 不写
        # exited_at / 不入冷却 / 不落 rejected 台账 (回撤 15% 非逻辑证伪,
        # 骑乘族仍可持有半仓等修复)。退出/冷却仅对真正退出族生效。
        if reason == EXIT_PROFIT_SURGE:
            st.st_pool_mark_reduce(code, layer, biz_date.isoformat())
            reduced.append({"code": code, "layer": layer, "reason": reason})
            continue
        # B07 收敛 (2026-09-12): 退出 / 冷却 / 台账三写单事务 —— 原三方法各自
        # commit, 中断窗口可致「退出生效而台账缺行」或「冷却未登」(ms 同型已修)。
        iso = biz_date.isoformat()
        st.st_pool_exit_and_log(
            code,
            layer,
            reason,
            exited_at=iso,
            admission_biz_date=iso,
            admission_reason=reason,
            admission_payload=json.dumps({"layer": layer}, ensure_ascii=False, allow_nan=False),
            theme_id=REENTRY_THEME,
            reenterable_at=_cooldown_until(cfg, reason, iso),
        )
        # B08 G9 遗留④ (2026-09-12): 逻辑闸 = **逻辑证伪** → hypotheses 状态
        # 流转 falsified (其余价格/时间闸是技术性退出, 不构成逻辑证伪, 保持 active)。
        hyp_id = str(e.get("hypothesis_id") or "")
        if hyp_id and reason == EXIT_REGULATORY:
            st.st_hypothesis_set_status(hyp_id, "falsified")
        exits.append({"code": code, "layer": layer, "exit_reason": reason})
    return {
        "exits": exits,
        "pending": pending,
        "reduced": reduced,
        "scanned_n": len(active),
        "stale_skipped": stale_skipped,
        "shadow_signals": shadow_signals,
        "stats": {
            "scanned_n": len(active),
            "exits_n": len(exits),
            "pending_n": len(pending),
            "reduced_n": len(reduced),
            "stale_skipped_n": len(stale_skipped),
            "shadow_signals_n": len(shadow_signals),
        },
    }


def _with_active_bars(
    rows_by_code: dict[str, list[Any]],
    active_codes: set[str],
    biz_date: _dt.date,
    load_missing: Callable[[list[str], _dt.date], dict[str, Any]] | None,
) -> tuple[dict[str, list[Any]], str]:
    """退出视图 = 评分行情 + 在册活跃码补取行情 (ST-N10), 返回 (视图, 缺 bar 原因).

    活跃在册码可能已不在可投域/涨停池, 评分批次不会为它请求行情; 退出链独立于评分域,
    故只为「评分行情里没有行」的活跃码单独补取, 结果**只进退出视图**, 不并入评分、
    环境与广度样本。补取失败 (异常) 与「确实无 bar」分开登记原因, 均不造退出。
    """
    missing = sorted(c for c in active_codes if not rows_by_code.get(c))
    reason = UNEVALUABLE_NO_BAR
    view = rows_by_code
    if missing and load_missing is not None:
        try:
            extra = (load_missing(missing, biz_date) or {}).get("rows_by_code") or {}
            view = {**rows_by_code, **{c: extra[c] for c in missing if extra.get(c)}}
        except Exception as exc:
            logger.warning("st_scan 退出视图补取在册码行情失败 (%d 只): %r", len(missing), exc)
            reason = UNEVALUABLE_LOAD_FAILED
    return view, reason


def run_close_exit_scan(
    cfg: Any,
    st: Any,
    biz_date: _dt.date,
    rows_by_code: dict[str, list[Any]],
    *,
    skip: bool = False,
    load_missing: Callable[[list[str], _dt.date], dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """st_scan 收盘批的退出扫描入口：与评分解耦，失败只留痕不吞成功。

    审计 ST-04（2026-11-24）：四闸只依赖行情与在册条目，旧实现排在评分之后，
    因子/评分异常会连带跳过当日退出，T+1/T+2 时钟随之漂移。现由 st_scan 在评分
    之前调用；本函数自身异常不阻断评分发布，但以 ``error`` 回报，调用方据此不报绿。

    监管命中集 (§8.3 逻辑闸) = documents 实际命中的码, 由 ``regulatory_hits``
    单一权威产出；扫描对象是活跃持仓，故命中集须覆盖活跃码（不得用候选全集，
    否则候选集里的存量持仓会被全判成监管清仓，独立审计 P1 修复）。

    ``load_missing(codes, biz_date)`` 给出时 (ST-N10)，评分行情里没有行的活跃码单独补取
    行情只入退出视图；仍无当日 bar 的登记「待评估」(stale_skipped.reason)，不造退出。
    """
    empty: dict[str, Any] = {"exits": [], "pending": [], "stats": {"stale_skipped_n": 0}}
    if skip:
        return empty
    from my_trader_pkg.intel.st.regulatory import regulatory_hits

    try:
        active_codes = {str(e["code"]) for e in st.st_pool_entries(active_only=True)}
        reg_hit_codes = (
            {str(h["code"]) for h in regulatory_hits(st, biz_date, active_codes)}
            if active_codes
            else set()
        )
        view, no_bar_reason = _with_active_bars(rows_by_code, active_codes, biz_date, load_missing)
        return scan_and_apply_exits(
            cfg,
            st,
            biz_date=biz_date,
            rows_by_code=view,
            reg_hit_codes=reg_hit_codes,
            no_bar_reason=no_bar_reason,
        )
    except Exception as exc:
        logger.exception("st_scan 四闸退出扫描失败 (%s)", biz_date)
        return {**empty, "error": repr(exc)}


__all__ = [
    "EXIT_BREAK_SUPPORT",
    "EXIT_CROWDING_REVERSE",
    "EXIT_ENV_RETREAT",
    "EXIT_LOGIC_BROKEN",
    "EXIT_NEXT_DAY_FLAT",
    "EXIT_PROFIT_SURGE",
    "EXIT_REASONS",
    "EXIT_REGULATORY",
    "EXIT_SEASONAL_REVIEW",
    "EXIT_TARGET_REACHED",
    "REENTRY_THEME",
    "UNEVALUABLE_LOAD_FAILED",
    "UNEVALUABLE_NO_BAR",
    "UNEVALUABLE_STALE_BAR",
    "record_exit_cooldown",
    "run_close_exit_scan",
    "scan_and_apply_exits",
    "scan_exit_gates",
    "exit_clock_day",
    "t1_state",
]
