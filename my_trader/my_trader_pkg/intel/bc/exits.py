"""bc 五闸退出与作顶分档校准 (SPEC 20260912 §6.6, 判定与标定为纯函数；仅 ``refresh_overload_cache`` 读写缓存)。

五闸优先级（§6.6 表）：**逻辑闸 > 作顶闸 > 隔日闸 > 破位闸 > 环境闸(兜底)**。
环境闸在口径上是**入场闸**（退潮档 / 熔断 degraded → 不开新仓），既有持仓由
隔日/破位闸处置（§6.6 表「兜底」列原文），故 ``evaluate_exits`` 不返回 env
原因 —— 不把「不开新仓」与「清了结」混为一谈。

作顶成交额分档（§6.6/§6.9-4）：**禁直接用全典 2017 年 10/20/40 亿经验值**，
按流通市值分档 × 滚动 ``top_rolling_days`` 交易日**中位换手**校准（P0 基率报告
§3 结论：换手口径比绝对成交额更可迁移，绝对额口径因分档与记录定义差异不可与
2017 值互比）。校准表由 ``bc_validate`` 月度刷新落 ``bc_top_turnover.json``，
``bc_scan`` 只读；缓存缺失 → 作顶闸**不判定**并留痕（不编造阈值）。

「接不住」分支的阈值同理取自同一缓存（``table`` 保留键 ``OVERLOAD_TABLE_KEY``）：周批按
``bc_env.overload_index`` 近 ``top_rolling_days`` 个交易日样本的 ``top_overload_quantile`` 分位
标定（占比量纲，不是绝对值）；样本不足/缓存缺失 → 该分支跳过并记 ``overload_threshold_missing``。
"""

from __future__ import annotations

import datetime as _dt
import json
import logging
import math
from collections.abc import Mapping, Sequence
from itertools import pairwise
from pathlib import Path
from typing import Any

from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.common.stats import median_sorted, quantile_linear_interp
from my_trader_pkg.intel.bc import bars as bcbars
from my_trader_pkg.intel.bc.env import FUSING_DEGRADED, overload_index_by_day
from my_trader_pkg.intel.bc.params import BcParams
from my_trader_pkg.intel.pool_enums import STAGE_RECEDE
from my_trader_pkg.market.trading_session import previous_trading_day

logger = logging.getLogger(__name__)

#: 退出原因受控枚举（§6.6；写 pool_admission_log / bc_hypotheses.status）
EXIT_LOGIC = "logic"
EXIT_TOP_TURNOVER = "top_turnover"
EXIT_TOP_OVERLOAD = "top_overload"
EXIT_NEXT_DAY = "next_day"
EXIT_BREAK = "break"

#: 受控枚举全集（供校验/统计；环境闸为入场闸，不在此列）
EXIT_REASONS = (EXIT_LOGIC, EXIT_TOP_TURNOVER, EXIT_TOP_OVERLOAD, EXIT_NEXT_DAY, EXIT_BREAK)

#: 作顶记录最小连板数（≥2 板才构成「连板段」，与 P0 B6 口径一致）
_TOP_MIN_BOARD = 2


def top_turnover_records(
    bars_by_code: dict[str, Sequence[bcbars.Bar]],
    float_shares_by_code: dict[str, float],
    p: BcParams,
    *,
    trading_days: Sequence[str],
    as_of: str,
    diagnostics: dict[str, int] | None = None,
) -> list[dict[str, Any]]:
    """收录连板 ≥2 且紧邻交易日有有效日线确认未封板的段末日。

    ``trading_days`` 是权威升序交易日历，只使用截至 ``as_of`` 的交易日。
    可计算换手但缺次日确认的候选，按窗口尾部及次日日线缺失或无效分别计数。

    口径与 P0 基率 B6 对齐（``data/intel/reports/bc_baserate_p0_*.json`` 同源
    定义）：换手 = 成交额 ÷ **当日流通市值**；当日流通市值 = 当期流通**股本**
    × 当日收盘。故入参必须是**股本**（``float_shares_by_code``）而非市值 ——
    传市值会让价格被计两次（换手少算一个股价因子、分档整体错位；2026-09-12
    测试审计实测）。历史股本未还原的近似口径属已知局限（P0 报告 §5-2 同款声明）。
    样本不足/字段缺失的 bar 跳过，不估算补位。
    """
    days = [day for day in trading_days if day <= as_of]
    next_day_by_day: dict[str, str | None] = dict.fromkeys(days)
    next_day_by_day.update(pairwise(days))
    tail_n = missing_next_n = 0
    records: list[dict[str, Any]] = []
    for code, raw in bars_by_code.items():
        shares = float_shares_by_code.get(code)
        if shares is None or not math.isfinite(shares) or shares <= 0:
            continue
        bars_by_day = {
            bar.biz_date: bar for bar in bcbars.as_bars(raw) if bar.biz_date in next_day_by_day
        }
        for bar in bars_by_day.values():
            if bar.board_count < _TOP_MIN_BOARD:
                continue
            amount = bar.amount
            if amount is None or not math.isfinite(amount) or not bar.valid:
                continue
            mktcap = shares * bar.close  # 股本 × 当日收盘 = 当日流通市值
            if not math.isfinite(mktcap) or mktcap <= 0:
                continue
            next_day = next_day_by_day[bar.biz_date]
            if next_day is None:
                tail_n += 1
                continue
            nxt = bars_by_day.get(next_day)
            if nxt is None or not nxt.valid:
                missing_next_n += 1
                continue
            if nxt.is_limit_up or nxt.board_count != 0:
                continue
            records.append(
                {
                    "biz_date": bar.biz_date,
                    "code": code,
                    "boards": int(bar.board_count),
                    "amount": float(amount),
                    "turnover": float(amount) / mktcap,
                    "bucket": p.bucket_of(mktcap),
                }
            )
    if diagnostics is not None:
        diagnostics.update(unconfirmed_tail_n=tail_n, unconfirmed_missing_next_n=missing_next_n)
    return records


def calibrate_top_turnover(
    records: Sequence[dict[str, Any]],
    p: BcParams,
    *,
    trading_days: Sequence[str],
    as_of: str,
) -> dict[str, Any]:
    """滚动 ``top_rolling_days`` 交易日内按分档取**中位换手**作顶阈值（§6.6）。

    ``trading_days`` = 升序交易日历（末位 = ``as_of``）。窗口内样本为 0 的档
    **不产阈值**（该档作顶闸不判定，不编造）。返回 ``{"as_of", "window_days",
    "cutoff", "table": {bucket: {"turnover": x, "amount": y, "n": n}}}``。
    """
    window = int(p.top_rolling_days)
    days = list(trading_days)
    if days and days[-1] != as_of:
        days = [d for d in days if d <= as_of]
    cutoff = days[-window] if len(days) > window else (days[0] if days else as_of)
    table: dict[str, dict[str, Any]] = {}
    for name in {"unknown", *p.top_bucket_names}:
        rows = [
            r
            for r in records
            if str(r.get("bucket")) == name and cutoff <= str(r.get("biz_date")) <= as_of
        ]
        turnovers = sorted(
            float(r["turnover"])
            for r in rows
            if isinstance(r.get("turnover"), (int, float)) and math.isfinite(float(r["turnover"]))
        )
        amounts = sorted(
            float(r["amount"])
            for r in rows
            if isinstance(r.get("amount"), (int, float)) and math.isfinite(float(r["amount"]))
        )
        if not turnovers:
            continue
        table[name] = {
            "turnover": _median(turnovers),
            "amount": _median(amounts) if amounts else None,
            "n": len(turnovers),
        }
    return {
        "as_of": as_of,
        "window_days": window,
        "cutoff": cutoff,
        "table": table,
    }


#: 接不住指数阈值在 ``bc_top_turnover.json`` 的 ``table`` 中占用的保留键（非分档名）。
#: 与分档作顶值同文件、同 PIT 闸（``top_turnover_table_pit_gated`` 过闸后整表下发，
#: 文件 ``as_of`` 晚于业务日即整表弃用）；本格另带自己的 ``as_of`` 再过一道 PIT 闸
#: （周批可能只重写本格而不动分档表）。消费侧经 ``overload_threshold_from_table`` 读取。
OVERLOAD_TABLE_KEY = "__overload__"

#: 有效样本下限占窗口比例（与 ``bc.validate._CALIBRATION_MIN_DAY_COVERAGE`` 同比例）
OVERLOAD_MIN_SAMPLE_COVERAGE = 0.8


def calibrate_overload_threshold(
    overload_values: Sequence[float | None],
    p: BcParams,
    *,
    min_samples: int,
) -> dict[str, Any]:
    """接不住指数退出阈值 = ``bc_env.overload_index`` 历史样本的 ``top_overload_quantile`` 分位。

    ``overload_index`` 是占比（实测 0.01 量级），故阈值必须取自它自己的历史分布，
    不得拍绝对值。非有限/缺失样本不计；有效样本 < ``min_samples`` → ``threshold=None``
    （不产阈值，消费侧该分支跳过留痕，不编造）。线性插值分位，结果 round 8 位。
    """
    clean = sorted(
        float(v)
        for v in overload_values
        if isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(float(v))
    )
    out: dict[str, Any] = {
        "quantile": float(p.top_overload_quantile),
        "n": len(clean),
        "min_samples": int(min_samples),
        "threshold": None,
    }
    if len(clean) < max(1, int(min_samples)):
        return out
    value = quantile_linear_interp(clean, float(p.top_overload_quantile))
    if value is not None and math.isfinite(value):
        out["threshold"] = round(float(value), 8)
    return out


def _window_days(biz_date: _dt.date, n: int) -> list[str]:
    """截至业务日（含；休市日取前一交易日）的最近 ``n`` 个交易日，升序无关、只含 <= 业务日。"""
    days: list[str] = []
    cursor = previous_trading_day(biz_date + _dt.timedelta(days=1))
    for _ in range(n):
        days.append(cursor.isoformat())
        cursor = previous_trading_day(cursor)
    return days


def _is_sample(v: Any) -> bool:
    return isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(float(v))


def calibrate_overload_from_env_rows(
    env_rows: Sequence[Mapping[str, Any]],
    p: BcParams,
    *,
    biz_date: _dt.date,
    backfill: Mapping[str, float | None] | None = None,
) -> dict[str, Any]:
    """``bc_env`` 行（+ 日线回算样本）→ 接不住阈值格（PIT：只取业务日及之前的交易日）。

    窗口 = 截至业务日的最近 ``top_rolling_days`` 个交易日，与分档作顶中位同窗口。
    某交易日 ``bc_env`` 有行 → 用实测值；**无行** → 用 ``backfill[day]``（由
    ``env.overload_index_by_day`` 按同一 ``overload_index`` 回算，只用于本格，不写回 ``bc_env``）。
    格内记 ``sample_n_live`` / ``sample_n_backfill``。有效样本下限 =
    ``ceil(窗口 × OVERLOAD_MIN_SAMPLE_COVERAGE)``，不足 → ``threshold=None``。
    """
    iso = biz_date.isoformat()
    window = int(p.top_rolling_days)
    in_window = set(_window_days(biz_date, window))
    live = {
        str(r.get("biz_date")): r.get("overload_index")
        for r in env_rows
        if str(r.get("biz_date")) in in_window
    }
    filled = {d: v for d, v in (backfill or {}).items() if d in in_window and d not in live}
    live_values = [v for v in live.values() if _is_sample(v)]
    back_values = [v for v in filled.values() if _is_sample(v)]
    cell = calibrate_overload_threshold(
        [*live.values(), *back_values],
        p,
        min_samples=math.ceil(window * OVERLOAD_MIN_SAMPLE_COVERAGE),
    )
    return {
        **cell,
        "as_of": iso,
        "window_days": window,
        "sample_n_live": len(live_values),
        "sample_n_backfill": len(back_values),
    }


def refresh_overload_cache(
    cache_path: Path,
    st: Any,
    p: BcParams,
    biz_date: _dt.date,
    bars_by_code: Mapping[str, Sequence[Any]] | None = None,
) -> dict[str, Any]:
    """周批：按 ``bc_env`` 历史（缺行日用日线回算补足）重算接不住阈值格，合并写入缓存保留键。

    只改本格，不动分档表与文件 ``as_of``。缓存缺失/损坏/无分档表（作顶校准未产出）→ 不写；
    ``bc_env`` 读失败 → 保留旧格不写。两种拒写都返回 ``refreshed=False`` 与原因，不抛。
    ``bars_by_code`` 为周批已装载的 260 交易日日线；缺省则只用实测行。
    """
    try:
        payload = json.loads(cache_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as e:
        logger.warning("接不住阈值未写入：作顶校准缓存不可读 %s: %r", cache_path, e)
        return {"refreshed": False, "reason": "作顶校准缓存缺失或损坏，不附加接不住阈值"}
    table = payload.get("table") if isinstance(payload, dict) else None
    if not isinstance(table, dict) or not table:
        return {"refreshed": False, "reason": "作顶校准缓存无分档表，不附加接不住阈值"}
    reader = getattr(st, "bc_env_recent", None)
    try:
        rows = list(reader(int(p.top_rolling_days) + 30)) if callable(reader) else None
    except Exception as e:  # 环境行读失败只让本格保持旧值，不炸周批
        logger.warning("bc_env 历史读取失败，接不住阈值本轮不更新: %r", e)
        rows = None
    if rows is None:
        return {"refreshed": False, "reason": "bc_env 历史不可读，接不住阈值保持旧值"}
    backfill = None
    if bars_by_code:
        backfill = overload_index_by_day(
            bars_by_code, _window_days(biz_date, int(p.top_rolling_days))
        )
    cell = calibrate_overload_from_env_rows(rows, p, biz_date=biz_date, backfill=backfill)
    payload["table"] = {**table, OVERLOAD_TABLE_KEY: cell}
    atomic_write_json(cache_path, payload)
    return {"refreshed": True, **cell}


def overload_threshold_from_table(top_table: Any, biz_date: _dt.date | None = None) -> float | None:
    """从（已过文件级 PIT 闸的）作顶校准表读接不住阈值；缺失/非法/非正 → ``None``（不回落）。

    给出 ``biz_date`` 时再过格级 PIT 闸：格 ``as_of`` 缺失或晚于业务日 → ``None``（防前视）。
    """
    cell = top_table.get(OVERLOAD_TABLE_KEY) if isinstance(top_table, dict) else None
    if not isinstance(cell, dict):
        return None
    if biz_date is not None:
        as_of = cell.get("as_of")
        if not isinstance(as_of, str) or as_of > biz_date.isoformat():
            return None
    return _positive_finite(cell.get("threshold"))


def _positive_finite(raw: Any) -> float | None:
    if isinstance(raw, bool) or not isinstance(raw, (int, float)):
        return None
    value = float(raw)
    return value if math.isfinite(value) and value > 0 else None


def _median(sorted_values: Sequence[float]) -> float:
    # 算法体收敛 common/stats.median_sorted (RD-607, 2026-09-22); 本函数保留
    # bc/exits 侧边界契约: 输入必须已排序 (调用方 sorted() 后传入), 空集 → raise,
    # 值 round(…, 8) (作顶分档校准读数口径)。
    v = median_sorted(sorted_values)
    if v is None:  # pragma: no cover - 调用方已过滤空样本
        raise ValueError("_median 空样本")
    return round(float(v), 8)


def next_day_has_premium(
    p: BcParams, *, open_price: float | None, prev_close: float | None
) -> bool | None:
    """隔日溢价判定（§6.6 隔日闸 / §6.9-23）：T+1 开盘 ≥ 昨收 ×(1+带)。

    读数缺失/非有限 → ``None``（不可判，**不默认了结也不默认持有**；调用侧留痕）。
    """
    if open_price is None or prev_close is None:
        return None
    if not (math.isfinite(open_price) and math.isfinite(prev_close)) or prev_close <= 0:
        return None
    threshold = prev_close * (1.0 + max(0.0, p.premium_next_day_band))
    return open_price >= threshold


def evaluate_exits(
    p: BcParams,
    *,
    entry_price: float | None,
    bars: Sequence[bcbars.Bar],
    hyp_falsified: bool = False,
    top_turnover_value: float | None = None,
    overload_index: float | None = None,
    overload_threshold: float | None = None,
    next_day_check: tuple[float | None, float | None] | None = None,
) -> tuple[str | None, dict[str, Any]]:
    """五闸顺序评估（§6.6）：返回 ``(exit_reason | None, detail)``。

    - 逻辑闸：``hyp_falsified``（bc_hypotheses.falsify 命中）→ 最高优先；
    - 作顶闸：成交额 ≥ 分档作顶值（换手口径，见 ``calibrate_top_turnover``）
      **且当日未封板**；或 ``overload_index`` 超 ``overload_threshold``（周批按
      ``bc_env.overload_index`` 历史 ``top_overload_quantile`` 分位标定的缓存值，
      **缺失则该分支跳过并记 ``overload_threshold_missing``，不回落任何绝对值**）
      且个股滞涨（当日收阴）；
    - 隔日闸：``next_day_check=(T+1 开盘, 昨收)`` 且无溢价 → 了结（默认口径）；
    - 破位闸：浮亏超 ``hard_stop_pct`` 或收盘破 ``break_ma_days`` 日线。

    任一判定所需读数缺失 → 该闸**跳过**（记入 detail 的 ``skipped``），不
    fail-closed 误杀（退出判定不是安全闸，与 st 四闸的「缺失不判定」同纪律）。
    """
    detail: dict[str, Any] = {"skipped": []}
    if not bars:
        detail["skipped"].append("no_bars")
        return None, detail
    today = bars[-1]
    if hyp_falsified:
        detail["logic"] = "证伪条件命中"
        return EXIT_LOGIC, detail

    amount = today.amount
    if top_turnover_value is None:
        detail["skipped"].append("top_turnover_table_missing")
    elif amount is None or not math.isfinite(amount):
        detail["skipped"].append("amount_missing")
    elif amount >= top_turnover_value and not today.is_limit_up:
        detail["top_turnover"] = (
            f"成交额 {amount / 1e8:.2f} 亿 ≥ 分档作顶值 {top_turnover_value / 1e8:.2f} 亿 且未封板"
        )
        return EXIT_TOP_TURNOVER, detail

    day_ret: float | None = None
    if len(bars) >= 2 and bars[-2].valid and today.valid and bars[-2].close > 0:
        day_ret = today.close / bars[-2].close - 1.0
    threshold = _positive_finite(overload_threshold)
    if overload_index is None:
        detail["skipped"].append("overload_index_missing")
    elif threshold is None:
        detail["skipped"].append("overload_threshold_missing")
    elif overload_index > threshold:
        if day_ret is not None and day_ret < 0:
            detail["top_overload"] = (
                f"接不住指数 {overload_index:.4f} > 历史 "
                f"{p.top_overload_quantile:.0%} 分位阈值 {threshold:.4f} 且当日滞涨 {day_ret:.2%}"
            )
            return EXIT_TOP_OVERLOAD, detail
        detail["skipped"].append("overload_hit_but_not_stalling")

    if next_day_check is not None:
        open_px, prev_close = next_day_check
        premium = next_day_has_premium(p, open_price=open_px, prev_close=prev_close)
        if premium is None:
            detail["skipped"].append("next_day_unverifiable")
        elif not premium:
            detail["next_day"] = "T+1 开盘无溢价 → 隔日纪律了结"
            return EXIT_NEXT_DAY, detail

    ma_break = bcbars.ma(bars, int(p.break_ma_days))
    if entry_price is None or not math.isfinite(entry_price) or entry_price <= 0:
        detail["skipped"].append("entry_price_missing")
    elif today.valid:
        pnl = today.close / entry_price - 1.0
        if pnl * 100.0 <= p.hard_stop_pct:
            detail["break"] = f"浮亏 {pnl:.2%} ≤ 硬止损 {p.hard_stop_pct:g}%"
            return EXIT_BREAK, detail
    if ma_break is None:
        detail["skipped"].append("ma_missing")
    elif today.valid and today.close < ma_break:
        detail["break"] = f"收盘 {today.close:.2f} < {p.break_ma_days} 日线 {ma_break:.2f}"
        return EXIT_BREAK, detail
    return None, detail


def env_allows_new(p: BcParams, *, stage: str, fusing_state: str) -> tuple[bool, str]:
    """环境闸（入场侧，§6.6 兜底列）：退潮档或熔断 degraded → 不开新仓。"""
    if fusing_state == FUSING_DEGRADED:
        return False, "失灵熔断 degraded：环境闸只观察不输出"
    if stage == STAGE_RECEDE:
        return False, f"{STAGE_RECEDE}档空仓（§6.4 系数 0）"
    return True, ""


__all__ = [
    "EXIT_BREAK",
    "EXIT_LOGIC",
    "EXIT_NEXT_DAY",
    "EXIT_REASONS",
    "EXIT_TOP_OVERLOAD",
    "EXIT_TOP_TURNOVER",
    "OVERLOAD_MIN_SAMPLE_COVERAGE",
    "OVERLOAD_TABLE_KEY",
    "calibrate_overload_from_env_rows",
    "calibrate_overload_threshold",
    "calibrate_top_turnover",
    "env_allows_new",
    "evaluate_exits",
    "next_day_has_premium",
    "overload_threshold_from_table",
    "refresh_overload_cache",
    "top_turnover_records",
]
