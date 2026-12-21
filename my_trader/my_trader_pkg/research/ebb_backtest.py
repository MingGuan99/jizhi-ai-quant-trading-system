"""ebb 阈值离线回放回标（S5-2，用户裁决 2026-08-30 选 A：离线回放回标）。

用 THS 行业汇总历史（``ths_industry_summary`` 表，日频落库）+ xtdata 1d 历史，
重放 ebb 规则面（board 判定 → 领涨股涨幅过滤 → 追买区间），产出：

1. **基线回标**：当前阈值（IntelConfig ebb_* 段）下过去 N 交易日的 fire 集合
   与次日收益对照；
2. **阈值敏感性网格**（``--grid``）：board_pct_min / up_ratio / stock_pct_min /
   chase_max 组合扫描，每个组合的命中数与收益统计；
3. **校准建议**：样本数达标的组合中次日收益均值最优者（**只出建议，人工审批后
   生效**，题材库 SPEC §12.2 同款流程；不回写 config）。

诚实口径（与 pool_backtest 同族，rank_scan 原文约束）：
- 信号确认层（d2/d15/d1 文件）无历史保留 → 回放为**规则面近似**（board + 个股
  涨幅过滤），报告 ``data_scope`` 如实标注；
- fill = next_open_approx_d1（T 日 fire → T+1 开盘价买入，SPEC §10.3 同款口径，
  禁反向校准竞价阈值）；
- 个股-板块成员映射只有领涨匹配一条证据线，非成分级回放；
- ebb 无独立账本 → 只报规则理想化表现，与在跑仿真成交交叉验证另行对拍。

用法::

    python -m my_trader_pkg.research.ebb_backtest --start 2026-08-01 --end 2026-08-21
    python -m my_trader_pkg.research.ebb_backtest --start ... --end ... --grid
"""

from __future__ import annotations

import argparse
import datetime as _dt
import json
import logging
import math
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable

from my_trader_pkg.common.logging_setup import ensure_basic_logging

logger = logging.getLogger("research.ebb_backtest")

_REPO_ROOT = Path(__file__).resolve().parents[2]
_DEFAULT_OUT = _REPO_ROOT / "data" / "intel_replay" / "ebb_backtest"

# 网格扫描点（小网格防组合爆炸；chase_max 上限对齐追高纪律 8% 兜底）
_GRID_BOARD_PCT = (0.5, 1.0, 1.5, 2.0)
_GRID_UP_RATIO = (0.5, 0.6, 0.7)
_GRID_STOCK_PCT = (1.0, 2.0, 3.0)
_GRID_CHASE_MAX = (6.0, 7.0, 8.0)

_MIN_SAMPLE_PER_COMBO = 5  # 校准建议的最小样本数（样本 <5 不产出结论，SPEC §12 纪律）


@dataclass
class ComboResult:
    """一个阈值组合的回标统计。"""

    board_pct_min: float
    up_ratio_min: float
    stock_pct_min: float
    chase_pct_max: float
    fires_n: int
    intraday_mean: float | None
    intraday_win_rate: float | None
    overnight_mean: float | None
    overnight_win_rate: float | None
    days_with_board_data: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "board_pct_min": self.board_pct_min,
            "up_ratio_min": self.up_ratio_min,
            "stock_pct_min": self.stock_pct_min,
            "chase_pct_max": self.chase_pct_max,
            "fires_n": self.fires_n,
            "intraday_mean": self.intraday_mean,
            "intraday_win_rate": self.intraday_win_rate,
            "overnight_mean": self.overnight_mean,
            "overnight_win_rate": self.overnight_win_rate,
            "days_with_board_data": self.days_with_board_data,
        }


@dataclass
class BacktestReport:
    """回标报告容器（落盘 JSON 同构）。"""

    start: str
    end: str
    trading_days: int
    days_with_board_data: int
    data_scope: str
    baseline: ComboResult
    grid: list[dict[str, Any]] = field(default_factory=list)
    recommendation: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "start": self.start,
            "end": self.end,
            "trading_days": self.trading_days,
            "days_with_board_data": self.days_with_board_data,
            "data_scope": self.data_scope,
            "baseline": self.baseline.to_dict(),
            "grid": self.grid,
            "recommendation": self.recommendation,
        }


def _board_history_fn(db_path: Path, day: _dt.date) -> Any:
    """THS 行业历史行 → boards_fn 同构 iterable（复用 fetch_strong_boards 判定）。"""

    from my_trader_pkg.intel.store import read_only_rows

    rows = read_only_rows(
        db_path,
        "SELECT board, chg, net_inflow, up_count, down_count, leader "
        "FROM ths_industry_summary WHERE d = ?",
        (day.isoformat(),),
    )
    return ((r[0], r[1], r[2], r[3], r[4], r[5]) for r in rows)


def _replay_boards_for_day(
    db_path: Path, day: _dt.date, *, board_pct: float, up_ratio: float
) -> list[dict[str, Any]]:
    """重放 T 日 board 判定 → 强势板块列表（阈值可覆盖 = 网格扫描的判定面）。

    复用 fetch_strong_boards（boards_fn 注入历史行读取函数），判定逻辑零复制。
    """

    from my_trader_pkg.intel import config as _cfg_mod
    from my_trader_pkg.intel.ebb.rank_scan import fetch_strong_boards

    cfg = _cfg_mod.IntelConfig(
        data_dir=db_path.parent,
        ebb_board_pct_min=board_pct,
        ebb_board_up_ratio_min=up_ratio,
    )
    boards = fetch_strong_boards(cfg, boards_fn=lambda: _board_history_fn(db_path, day))
    return [dict(b) for b in boards]


def _resolve_codes_by_name(xtdata: Any, names: set[str]) -> dict[str, str]:
    """领涨股名称 → 6 位代码（全市场名称匹配，惰性；无 xtdata 返回空）。"""
    if xtdata is None or not names:
        return {}
    out: dict[str, str] = {}
    try:
        stocks = xtdata.get_stock_list_in_sector("沪深A股")
    except Exception as exc:  # 数据源异常 → 空映射（诚实降档，由调用方标注）
        logger.warning("[ebb_backtest] 股票列表获取失败: %s", exc)
        return {}
    for code in stocks or []:
        try:
            detail = xtdata.get_instrument_detail(code)
        except Exception as exc:  # 单票详情失败跳过该票（留痕非静默）
            logger.debug("[ebb_backtest] 名称反查失败 %s: %s", code, exc)
            continue
        name = (detail or {}).get("InstrumentName") or ""
        if name and name in names:
            out.setdefault(name, code.split(".")[0])
            if len(out) == len(names):
                break
    return out


def _trade_days_between(start: _dt.date, end: _dt.date) -> list[_dt.date]:
    """窗口内交易日（trading_session.is_trading_day 逐日判定）。"""
    from my_trader_pkg.market.trading_session import is_trading_day

    out: list[_dt.date] = []
    day = start
    while day <= end:
        if is_trading_day(_dt.datetime.combine(day, _dt.time(0))):
            out.append(day)
        day += _dt.timedelta(days=1)
    return out


def _xtdata_bars_fn(xtdata: Any) -> Callable[[str, _dt.date], dict[str, float] | None]:
    """生产下载器：逐股取 1d 历史，返回 {chg, open, close, next_open}（当日/次日对齐）。

    2026-08-31 24h 审计修复（#4643 落地时生产路径从未实跑, 钉子全走注入 mock）：
    - 消费走 ``df[col].tolist()``（auction_rank 先例）—— xtquant 1d 真实返回
      ``{sym: DataFrame(index=int timetag)}``, DataFrame/Series 取 bool 抛
      ValueError、负索引抛 KeyError, 原实现恒 None（fires 恒空, 全被外层吞）。
    - 日期 %Y%m%d（xtquant 约定）+ end=T+2 当日（官方文档 [start,end] 双闭
      区间；原 +1 天会把 T+3 根混入 → [-3]/[-2]/[-1] 错位一日）。
    - 后缀路由走 code_resolver 权威源（原自抄「6→SH 否则 SZ」会把北交所
      920 段错发 .SZ 静默丢数, code_resolver 明令禁止再抄）。
    """

    def _bars(code: str, day: _dt.date) -> dict[str, float] | None:
        if xtdata is None:
            return None
        try:
            from my_trader_pkg.adapters.common.code_resolver import route_plain_to_xt_symbol
            from my_trader_pkg.market.trading_session import next_trading_day

            sym = route_plain_to_xt_symbol(code)
            if not sym:
                return None
            t1 = next_trading_day(day)
            t2 = next_trading_day(t1)
            rows = xtdata.get_market_data_ex(
                ["close", "open"],
                [sym],
                period="1d",
                start_time=day.strftime("%Y%m%d"),
                end_time=t2.strftime("%Y%m%d"),
                count=-1,
                # 回测需保留停牌/缺数事实，避免合成 bar 进入形态筛选。
                fill_data=False,
            )
            df = (rows or {}).get(sym)
            if df is None or len(df) < 3:
                return None
            closes = df["close"].tolist()
            opens = df["open"].tolist()
            prev_close, o, c, n = closes[-3], opens[-2], closes[-2], opens[-1]
            if not all(math.isfinite(v) and v > 0 for v in (prev_close, o, c, n)):
                # NaN/Inf 兜底 (xtdata 停牌/缺口可下发 NaN 行, _parse_bars 同款纪律):
                # 报告 json.dumps allow_nan=False 遇 NaN 炸整轮, 必须在此拦下。
                return None
            # chg 口径 = 百分数值（与 ebb_stock_pct_min=2.0 即 +2% 同单位，THS 行业同口径）
            chg = (o / prev_close - 1.0) * 100.0
            return {"chg": chg, "open": o, "close": c, "next_open": n}
        except Exception as exc:
            logger.debug("[ebb_backtest] K 线获取失败 %s %s: %s", code, day, exc)
            return None

    return _bars


def run_ebb_backtest(
    db_path: Path,
    *,
    start: _dt.date,
    end: _dt.date,
    xtdata: Any = None,
    bars_fn: Callable[[str, _dt.date], dict[str, float] | None] | None = None,
    grid: bool = False,
    out_dir: Path | None = None,
) -> dict[str, Any]:
    """回标主流程：逐交易日重放 board 判定 → fire 集合 → 次日收益统计。

    ``bars_fn(code, day)`` 注入预下载 K 线（{open, close, next_open}），测试 mock
    与生产下载器共用同构；返回落盘 JSON dict。
    """
    days = _trade_days_between(start, end)
    cfg_baseline = (1.0, 0.6, 2.0, 8.0)
    bars = bars_fn or _xtdata_bars_fn(xtdata)

    def _combo(board_pct: float, up_ratio: float, stock_pct: float, chase: float) -> ComboResult:
        fires: list[tuple[_dt.date, str]] = []
        days_with_data = 0
        for day in days:
            try:
                boards = _replay_boards_for_day(
                    db_path, day, board_pct=board_pct, up_ratio=up_ratio
                )
            except Exception as exc:
                logger.debug("[ebb_backtest] %s 行业重放失败: %s", day, exc)
                continue
            if boards:
                days_with_data += 1
            leaders = {b["leader"] for b in boards if b.get("leader")}
            codes = _resolve_codes_by_name(xtdata, leaders)
            for code in codes.values():
                b = bars(code, day)
                if b is None:
                    continue
                chg = b.get("chg")
                if chg is None or chg < stock_pct or chg > chase:
                    continue
                fires.append((day, code))
        intra, intra_win = _stats([_ret(bars(c, d), "intraday") for d, c in fires])
        over, over_win = _stats([_ret(bars(c, d), "overnight") for d, c in fires])
        return ComboResult(
            board_pct,
            up_ratio,
            stock_pct,
            chase,
            len(fires),
            intra,
            intra_win,
            over,
            over_win,
            days_with_data,
        )

    baseline = _combo(*cfg_baseline)
    grid_results: list[dict[str, Any]] = []
    if grid:
        for bp in _GRID_BOARD_PCT:
            for ur in _GRID_UP_RATIO:
                for sp in _GRID_STOCK_PCT:
                    for ch in _GRID_CHASE_MAX:
                        if (bp, ur, sp, ch) == cfg_baseline:
                            continue
                        grid_results.append(_combo(bp, ur, sp, ch).to_dict())
    recommendation = _recommend(grid_results, baseline)
    report = BacktestReport(
        start=start.isoformat(),
        end=end.isoformat(),
        trading_days=len(days),
        days_with_board_data=baseline.days_with_board_data,
        data_scope=(
            "规则面近似回放（信号确认层 d2/d15/d1 无历史保留）；"
            "fill=next_open_approx_d1；个股-板块映射仅领涨匹配证据线"
        ),
        baseline=baseline,
        grid=grid_results,
        recommendation=recommendation,
    )
    out = Path(out_dir) if out_dir else _DEFAULT_OUT
    out.mkdir(parents=True, exist_ok=True)
    payload = report.to_dict()
    report_path = out / f"ebb_backtest_{start.isoformat()}_{end.isoformat()}.json"
    report_path.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2, allow_nan=False), encoding="utf-8"
    )
    (out / "latest.json").write_text(
        json.dumps(payload, ensure_ascii=False, indent=2, allow_nan=False), encoding="utf-8"
    )
    logger.info("[ebb_backtest] 基线 fires=%d；报告 %s", baseline.fires_n, report_path)
    return payload


def _ret(bars: dict[str, float] | None, kind: str) -> float | None:
    if not bars:
        return None
    if kind == "intraday":
        o, c = bars.get("open"), bars.get("close")
        return (c / o - 1.0) if (o and c and o > 0) else None
    o, n = bars.get("open"), bars.get("next_open")
    return (n / o - 1.0) if (o and n and o > 0) else None


def _stats(vals: list[float | None]) -> tuple[float | None, float | None]:
    xs = [v for v in vals if v is not None]
    if not xs:
        return None, None
    mean = round(sum(xs) / len(xs), 6)
    win = round(sum(1 for v in xs if v > 0) / len(xs), 4)
    return mean, win


def _recommend(grid: list[dict[str, Any]], baseline: ComboResult) -> dict[str, Any]:
    """校准建议：样本达标的组合中次日收益均值最优（只出建议，人工审批后生效）。"""
    candidates = [
        c for c in grid if c["fires_n"] >= _MIN_SAMPLE_PER_COMBO and c["intraday_mean"] is not None
    ]
    if not candidates:
        return {
            "note": "无样本达标组合（样本 <5 不产出结论，SPEC §12 纪律）；维持基线阈值",
            "baseline_fires_n": baseline.fires_n,
        }
    best = max(candidates, key=lambda c: c["intraday_mean"])
    return {
        "note": "校准建议只出建议，人工审批后改 config（独立 PR）；禁止自动生效",
        "best_combo": best,
        "baseline_fires_n": baseline.fires_n,
        "baseline_intraday_mean": baseline.intraday_mean,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="ebb 阈值离线回放回标（S5-2）")
    parser.add_argument("--start", required=True, help="YYYY-MM-DD")
    parser.add_argument("--end", required=True, help="YYYY-MM-DD")
    parser.add_argument("--grid", action="store_true", help="阈值敏感性网格扫描")
    parser.add_argument("--out", type=Path, default=None, help="报告输出目录")
    args = parser.parse_args(argv)

    ensure_basic_logging(level=logging.INFO)
    from my_trader_pkg.intel.config import IntelConfig

    cfg = IntelConfig.from_env()
    try:
        from xtquant import xtdata  # Windows 实机真包；云端/测试 mock 注入

        data = xtdata
    except Exception as exc:  # 无真包 → 收益段诚实降档（留痕非静默）
        logger.info("[ebb_backtest] xtquant 不可用，收益段降档: %s", exc)
        data = None
    run_ebb_backtest(
        cfg.db_path,
        start=_dt.date.fromisoformat(args.start),
        end=_dt.date.fromisoformat(args.end),
        xtdata=data,
        grid=args.grid,
        out_dir=args.out,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
