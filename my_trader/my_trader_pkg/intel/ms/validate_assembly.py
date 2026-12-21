"""ms 验证批次读数装配 (外部 IO 采样 / PIT 序列对齐) —— 纯函数权威仍在 ``validate_metrics``.

2026-09-12 自 ``ms.validate`` 拆出 (质量棘轮 ``python_large_files`` 零豁免: 宿主
拆分前 1057 行 > 1000 行阈值)。拆分**只搬装配件**, 口径与读数一字不改:

- :func:`_sampled_baseline_returns` —— 同可投域随机抽同规模基线样本的**单一抽样
  实现**: ``ms.validate._random_baseline`` (分层 cohort 基线) 与 §10.1「各层期望
  超额收益 / 右尾厚度」两侧共用同一循环, 不再各写一份抽样 (authority_sources 禁
  「同语义、双实现」; 拆出前两者是同一规则的两个副本)。
- :func:`_break_ma_recoveries` —— §10.1 三快闸质量「break_ma 后 10 日收回比例」的
  逐事件 0/1 装配; 判据纯函数在 ``validate_metrics.break_ma_recovery``, 不在此重写。

纪律 (与既有批一致): 样本未成熟 / 数据缺失 / 取数失败一律**不进分母** (诚实降级),
不按「未收回」「收益为 0」编造读数; 去重单一权威 = ``cohort.admission_events``
(经 ``validate._admission_events`` 转发), 本模块不静默折叠重复入参。
"""

from __future__ import annotations

import datetime as _dt
import logging
import random
from collections import Counter, defaultdict
from functools import cache
from typing import Any, Callable

# cohort 骨架件 (2026-09-16 大文件棘轮 python_large_files 清偿, 纯搬运) —— 成熟
# 样本窗口判据 / 随机基线聚合与三口径常量 (前向口径 + 基线种子), 自
# ``ms/validate.py`` 外迁 (宿主 1010 行越线); 宿主保留同名再导出, 既有
# ``ms_validate._forward_window_mature`` 等调用面与 patch 目标不变。
# 注: `_admission_events` **不外迁** —— 测试以 monkeypatch.setattr(ms.validate,
# "admission_events", spy) 钉其转发, 外迁即悄悄改掉该 patch 目标。
from my_trader_pkg.intel.stats_common import mean

# 指标纯函数单一权威 = ms.validate_metrics; 本模块只装配不重写判据
from my_trader_pkg.intel.ms.validate_metrics import (
    _BREAK_MA_MA_N,
    _RE_LIMIT_WINDOW_DAYS,
    _RECOVER_WINDOW_DAYS,
    _number,
    _re_limit_observation,
    break_ma_recovery,
)

# 日志名沿用宿主 ``intel.ms.validate`` (与 ms.trend_engine 拆出后沿用 catalyst 同名
# 同款): ms_validate 批的告警来源不因拆分改变, 运维侧按批名 grep 不断链。
logger = logging.getLogger("intel.ms.validate")


def _exit_re_limit_samples(
    events: list[tuple[str, str, _dt.date]],
    board_by_day: dict[_dt.date, list[dict[str, Any]]],
    *,
    as_of: _dt.date,
    xtdata: Any,
    universe_reader: Callable[[_dt.date], list[dict[str, Any]]],
) -> tuple[dict[str, list[float]], Counter[str]]:
    """按交易日历和逐码报价核实退出窗口，使用板表补充已登记的观测。"""
    from my_trader_pkg.market.trading_session import is_trading_day_strict, next_trading_day

    @cache
    def window(exit_day: _dt.date) -> tuple[_dt.date, ...]:
        days: list[_dt.date] = []
        day = exit_day
        for _ in range(_RE_LIMIT_WINDOW_DAYS):
            if day >= as_of:
                break
            candidate = next_trading_day(day)
            if candidate <= day or candidate > as_of or not is_trading_day_strict(candidate):
                break
            days.append(candidate)
            day = candidate
        return tuple(days)

    observed = {
        (day, str(row.get("code"))): bool(row["is_limit_up"])
        for day, rows in board_by_day.items()
        for row in rows
        if row.get("is_limit_up") in (0, 1)
    }
    if xtdata is not None:
        # 只按退出后的窗口取证，板表当天是否落行与报价覆盖无关。
        # 月内合批限制每次装载跨度，避免长历史把全体证券和日期做大范围笛卡尔积。
        missing_by_month: dict[tuple[int, int], set[tuple[_dt.date, str]]] = defaultdict(set)
        for _, code, exit_day in events:
            for day in window(exit_day):
                if (day, code) not in observed:
                    missing_by_month[day.year, day.month].add((day, code))
        for missing in missing_by_month.values():
            observed.update(_re_limit_quotes(xtdata, missing, universe_reader))

    samples: dict[str, list[float]] = {}
    incomplete_hits: Counter[str] = Counter()
    for reason, code, exit_day in events:
        value, incomplete_hit = _re_limit_observation(
            [observed.get((day, code)) for day in window(exit_day)]
        )
        if value is not None:
            samples.setdefault(reason, []).append(value)
        if incomplete_hit:
            incomplete_hits[reason] += 1
    return samples, incomplete_hits


def _re_limit_quotes(
    xtdata: Any,
    missing: set[tuple[_dt.date, str]],
    universe_reader: Callable[[_dt.date], list[dict[str, Any]]],
) -> dict[tuple[_dt.date, str], bool]:
    """板表是稀疏事件表。用真实日线与该日名称核实普通交易日的观测。"""
    from my_trader_pkg.adapters.common.code_resolver import route_plain_to_xt_symbol
    from my_trader_pkg.intel.board_series_common import build_board_series, is_limit_up_bar

    @cache
    def names(day: _dt.date) -> dict[str, str]:
        return {
            str(row["code"]): str(row["name"])
            for row in universe_reader(day)
            if row.get("code") and row.get("name")
        }

    start = min(day for day, _ in missing)
    end = max(day for day, _ in missing)
    symbols = sorted({sym for _, code in missing if (sym := route_plain_to_xt_symbol(code))})
    # 名称按每个交易日核实，不能用构建器默认装载的当前名称回算历史档位。
    bars, _ = build_board_series(
        xtdata, symbols, end, lookback_days=(end - start).days, name_by_code={}
    )
    observed: dict[tuple[_dt.date, str], bool] = {}
    for code, rows in bars.items():
        for row in rows:
            day = _dt.date.fromisoformat(row.biz_date)
            if (day, code) in missing and (name := names(day).get(code)):
                observed[day, code] = is_limit_up_bar(
                    row.close, row.pre_close, code, name, as_of=day
                )
    return observed


def _sampled_baseline_returns(
    events: list[tuple[_dt.date, str]],
    *,
    universe_fn: Callable[[_dt.date], list[str]],
    returns_fn: Callable[[str, _dt.date], dict[str, Any]],
    rng: random.Random,
    keys: tuple[str, ...] = ("fwd20", "fwd60"),
) -> dict[str, Any]:
    """同规模随机基线样本 (§10.1 随机基线): 逐事件同日可投域随机抽 **1** 只.

    返回 ``{"samples": {key: [样本...]}, "n_events": n, "universe_missing": m}``
    —— 均值侧 (期望超额) 与原始样本侧 (右尾分位) 都由此一份样本喂给纯函数。

    抽样规则 (本模块唯一实现, 禁止另起副本):
    - **逐事件恰抽 1 只**, 与 admitted 侧同规模配对 (不放大、不虚增; 故
      ``_BASELINE_MAX_PER_DAY`` 的单日上限**不适用**于此 —— 那是「单日抽 n 只」
      型抽法 (情绪闸基线 / 回撤治理的 ``rng.sample``) 的防全市场遍历闸, 1:1
      抽法单日样本数天然 = 该日事件数, 不遍历可投域);
    - 只从**同日**可投域抽 (可投域缺失的事件跳过, 不跨日借样本), 缺失事件数
      计 ``universe_missing`` 留痕;
    - ``rng.choice`` **有放回** (与既有 cohort 基线 ``_random_baseline`` 同口径);
      种子由 caller 传入 —— 可复算由 caller 固定种子保证, 本函数不造第二套种子;
    - 收益经 ``_number`` 归一 (非有限 / 非数值 / 缺席 → 该 horizon 不落样本);
    - **不去重**: 去重单一权威 = ``cohort.admission_events`` (重复入参即重复抽样,
      不静默折叠 —— 那会让「分母虚高」在装配侧无声变成「分母虚低」).
    """
    samples: dict[str, list[float]] = {k: [] for k in keys}
    missing_universe = 0
    for d, _code in sorted(events):
        pool = universe_fn(d)
        if not pool:
            missing_universe += 1
            continue
        pick = rng.choice(pool)
        values = returns_fn(pick, d)
        for k in keys:
            v = _number(values.get(k))
            if v is not None:
                samples[k].append(v)
    return {"samples": samples, "n_events": len(events), "universe_missing": missing_universe}


def _break_ma_recoveries(
    events: list[tuple[str, str, _dt.date]],
    *,
    price_loader: Callable[..., dict[str, list[float]]],
    biz_date: _dt.date,
    lookback_days: int,
) -> dict[str, list[float]]:
    """线闸退出事件的「10 日收回」0/1 读数 (§10.1 三快闸质量, 2026-09-12 补缺).

    ``events`` = [(code, exit_reason, exit_date)], 只收 ``break_ma10``/``break_ma20``
    (其他 reason 无「收回」语义, 见 _BREAK_MA_MA_N)。

    对齐口径: 同一 1d 收盘装载器按 **报告日** 与 **退出日 (PIT)** 各装载一次,
    两端窗口**同起点** ``[biz − lookback_days, ·]`` —— 退出日侧把 lookback 收敛
    到 ``lookback_days − (biz − 退出日)`` 天, 使 ``退出日 − lookback`` 落在
    ``biz − lookback_days`` 同一日历日。**两侧均显式传 ``lookback_days``**
    (``price_loader(codes, as_of, *, lookback_days)`` 注入契约), 不依赖装载器
    缺省值 —— 同起点由本函数构造保证, 而非「缺省恰等于 lookback_days」的巧合
    (自定义装载器缺省不等时起点错位, 长度差失效, 事件静默全判未成熟 → 读数
    恒空)。同起点下两序列差集恰为 ``(退出日, 报告日]``, 长度差 = 退出日之后该码
    已有 bar 数 (``delta``; 不假设停牌、不靠全局交易日历推算), 退出日下标 =
    ``len(now) − 1 − delta``。**两端不同起点 (各自锚定 as_of) 是错的**: 滑出窗口
    的头部 bar 会把长度差抵消掉 (连续交易日实测长度差恒 0), 事件全被判未成熟 →
    读数恒空。退出日早于报告日窗口起点 (对齐后 lookback 为负) → 该码的报告日
    序列根本不含退出 bar, 无法对齐, **跳过** (不得 clamp 成短窗口把窗内 bar 当
    「退出后」判读 —— 那是幽灵读数)。

    窗口未满 ``delta < 10`` → 该事件不进分母 (未成熟; 口径为退出日后的**该码
    bar 数**, 停牌期间不推进 —— 停牌日无 bar, 「收回」无从判定); 取数失败/该码
    序列缺失/均线历史不足 (``break_ma_recovery`` 返 None) → 同样跳过。分母只含
    可判样本, 不按「未收回」编造读数。
    """
    if not events:
        return {}
    codes = sorted({code for code, _r, _d in events})
    try:
        # 报告日侧同样**显式**传 lookback: 同起点由本函数保证, 不依赖装载器缺省值
        # (缺省与 lookback_days 不等时两窗口起点错位 → 长度差失效 → 读数恒空)。
        now = price_loader(codes, biz_date, lookback_days=int(lookback_days)) or {}
    except Exception as e:
        logger.warning("break_ma 收回读数取数失败 (按缺失, 全部不进分母): %r", e)
        return {}
    by_date: dict[_dt.date, list[str]] = {}
    for code, _reason, ex_d in events:
        by_date.setdefault(ex_d, []).append(code)
    then: dict[_dt.date, dict[str, list[float]]] = {}
    for ex_d, date_codes in sorted(by_date.items()):
        align_lookback = int(lookback_days) - (biz_date - ex_d).days  # 起点 = biz − lookback
        if align_lookback < 0:
            continue  # 退出日早于报告日窗口起点: 无重叠区, 无法对齐 (不进分母)
        try:
            then[ex_d] = (
                price_loader(sorted(set(date_codes)), ex_d, lookback_days=align_lookback) or {}
            )
        except Exception as e:
            logger.warning("break_ma 收回读数退出日取数失败 (按缺失): %s %r", ex_d, e)
            then[ex_d] = {}
    out: dict[str, list[float]] = {}
    for code, reason, ex_d in events:
        ma_n = _BREAK_MA_MA_N.get(reason)
        if ma_n is None:
            continue
        series = now.get(code)
        base = then.get(ex_d, {}).get(code)
        if not series or not base:
            continue
        delta = len(series) - len(base)
        if delta < _RECOVER_WINDOW_DAYS:
            continue  # 窗口未满 (未成熟): 不进分母
        verdict = break_ma_recovery(series, exit_idx=len(series) - 1 - delta, ma_n=ma_n)
        if verdict is None:
            continue
        out.setdefault(reason, []).append(float(verdict))
    return out


# ── cohort 骨架件 (2026-09-16 自 ms/validate.py 纯搬运; 函数体逐字节相同) ──────
# 随机基线固定种子 (SPEC §10.1: 同可投域随机抽同规模, 种子固定保证可重算)
_BASELINE_SEED = 20260909

# §10.1 前向收益口径 (中短线 10-60 交易日; fwd1/5 复用 cohort.fwd_returns)
_HORIZONS = (("fwd1", 1), ("fwd5", 5), ("fwd10", 10), ("fwd20", 20), ("fwd40", 40), ("fwd60", 60))
_FWD_KEYS = tuple(k for k, _ in _HORIZONS)


def _forward_window_mature(idx: int, n_dates: int, *, window: int = 5) -> bool:
    """score_date 后 ``window`` 个序列日是否全部落在历史窗口内 (成熟样本).

    2026-09-11 第二轮审计: 原实现窗口截断仍计 promoted=False, 未成熟样本稀释
    晋级分母且被误计「未晋级」 (与 #4997 修的晋级分母污染同族; #5019 修了
    分母去重与本键无关).
    """
    return idx >= 0 and idx + window < n_dates


def _random_baseline(
    events: list[tuple[_dt.date, str]],
    universe_fn: Callable[[_dt.date], list[str]],
    returns_fn: Callable[[str, _dt.date], dict[str, Any]],
) -> dict[str, Any]:
    """随机基线 (§10.1): 同可投域随机抽同规模, 种子固定保证可重算.

    抽样循环单一权威 = ``validate_assembly._sampled_baseline_returns`` (本函数只做
    「同种子 + 按 horizon 取均值」的聚合, 不再自带一份抽样) —— 与 §10.1「各层期望
    超额 / 右尾厚度」的基线样本同一实现, 两处读数可直接对照。
    """
    rng = random.Random(_BASELINE_SEED)
    res = _sampled_baseline_returns(
        events,
        universe_fn=universe_fn,
        returns_fn=returns_fn,
        rng=rng,
        keys=_FWD_KEYS,
    )
    return {
        "n": res["n_events"],
        "universe_missing": res["universe_missing"],
        "seed": _BASELINE_SEED,
        **{k: mean(res["samples"][k]) for k in _FWD_KEYS},
    }
