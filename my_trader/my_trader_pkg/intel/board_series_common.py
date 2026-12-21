"""涨停序列构建单一权威 (st/ms 两泳道共用, SPEC 20260909 §7.1).

2026-09-11 第二轮审计收敛: st/board_series.py 与 ms/board_series.py 原为
同语义双实现 (st 头注自认「ms 合入 master 时须对账合并」), 5 处分叉
(连板断层自然日 vs 交易日历 / fill_data / suspendFlag / close>0 守卫 /
is_limit_down) 已对齐收敛至此, 两泳道模块仅留薄壳 re-export; 业务差异
(ms 炸板数据面 high/touched_limit、st 跌停七指标 is_limit_down) 统一为
全量计算, 各自消费者按需取用, 不另设双实现.

权威口径收敛 (禁另写同语义双实现):
- 涨停价/分档: 复用 ``momentum_entry.limit_price`` / ``limit_pct_for``
  (唯一权威, 与温度计 C5 / d1.5 涨停判定同口径), 涨停判据 = 收盘价 ≥
  涨停价 - 0.005; 跌停判据复用已按分取整的 ``limit_down_price``.
- 行情取数: xtquant ``get_market_data_ex`` 1d 只读 (datadir 长期录制);
  裸码经 ``route_plain_to_xt_symbol`` 带后缀 (裸码批量全炸 invalid
  stockCode, lt_scan 实证).
- 连板数: 复用交易日历逐日回溯 (previous_trading_day), 长假相邻交易日延续,
  缺失交易日重启计数 (2026-09-11 第二轮审计: 原自然日间隔 >3 天判断层, 长假/
  周末相接会误断连板; 与 st/board_series.py 同源对齐).

诚实降级 (P1):
- 盘中封单字段 (first_seal/break_times/seal_amount): 恒 None (候选集快照
  P2 起采集, §14#1), 不编造.
- 换手率 turnover: 官方 1d 字段无换手率 (docs/xtdata.md 1d 仅 close/amount/
  volume/preClose 等), 需流通股本派生 → P1 恒 None, P2 接 get_instrument_detail
  流通股本派生; 成交额 amount 直接取 1d ``amount`` 列.
- 炸板 (touched_limit): 1d ``high`` 可得 —— 最高价 ≥ 涨停价 即「盘中触及未
  封住」, 无需盘中 tick (2026-09-10 补 §8.4 高位股炸板率数据面); 缺席 (帧无
  high 列) → 恒 False, 不编造炸板率.
"""

from __future__ import annotations

import datetime as _dt
import logging
import math
from dataclasses import dataclass
from typing import Any

from my_trader_pkg.intel.daily_market_data import read_daily_frames

logger = logging.getLogger("intel.board_series_common")

_LIMIT_EPS = 0.005  # 涨停判定容差 (与温度计 limit_up_count 同口径)
_BATCH = 500  # get_market_data_ex 单批代码数 (与 thermometer momentum_entry 同量级)


def _frame_day(value: Any) -> _dt.date | None:
    """1d 帧索引值 → 交易日 (索引形态归一化的**单一权威**).

    xtdata 1d 帧索引实测形态不一: ``DatetimeIndex`` / ``'20260910'`` 字符串 /
    ``'2026-09-10'`` 字符串 / ``datetime.date`` (见 docs/xtdata.md 与测试桩构形),
    行循环与 high 列取值必须走同一转换, 否则两侧键型不一致 → 静默取空。
    """
    if isinstance(value, _dt.datetime):  # 含 pandas.Timestamp (datetime 子类)
        return value.date()
    if isinstance(value, _dt.date):
        return value
    try:
        return _dt.date.fromisoformat(str(value))
    except ValueError:
        return None


def _high_by_day(highs_frame: Any) -> dict[_dt.date, float]:
    """``high`` 列 → {交易日: 最高价} (索引形态无关).

    2026-09-12 修复 (真缺陷, 非测试口径): 原实现 ``if day in highs_frame.index:
    highs_frame.loc[day]`` —— ``day`` 已归一为 ``datetime.date``, 而帧索引是
    DatetimeIndex/字符串, pandas 对 ``date in DatetimeIndex`` **不做隐式转换**
    (实测 ``date in DatetimeIndex → False`` / ``Series.loc[date] → KeyError``),
    故 ``high`` 恒 None → ``touched_limit`` 恒 False → §8.4 高位股炸板率读数
    (``ms.pools`` 的 ``today_break_rows``) 静默恒空 (2026-09-10 宣称补的
    数据面从未生效)。改为按日构建映射后取值, 与行循环同用 ``_frame_day``。
    """
    out: dict[_dt.date, float] = {}
    if highs_frame is None:
        return out
    try:
        items = highs_frame.items()
    except AttributeError:  # 桩/异常形态 → 诚实降级 (不编造 high)
        return out
    for index_value, raw in items:
        day = _frame_day(index_value)
        if day is None:
            continue
        try:
            value = float(raw)
        except (TypeError, ValueError):
            logger.debug("1d 值不可解析, 跳过该日: %r", raw)
            continue
        if math.isfinite(value) and value > 0:
            out[day] = value
    return out


def is_limit_up_bar(
    close: float,
    pre_close: float,
    code: str,
    name: str = "",
    *,
    as_of: _dt.date | None = None,
) -> bool:
    """单日收盘是否涨停 (close ≥ 涨停价 - 0.005).

    价格非法 (非有限 / pre_close ≤ 0 / close ≤ 0) → False (不置位); 档位复用
    ``momentum_entry.limit_pct_for`` 唯一权威 (板块 × 风险警示 × 日期 ——
    ``as_of`` = 该 bar 交易日, PIT 回算必传; 不传 = 现行档位).
    """
    if not (math.isfinite(close) and math.isfinite(pre_close)) or pre_close <= 0 or close <= 0:
        return False
    from my_trader_pkg.intel.momentum_entry import limit_pct_for, limit_price

    return close >= limit_price(pre_close, limit_pct_for(code, name, as_of)) - _LIMIT_EPS


def is_limit_down_bar(
    close: float,
    pre_close: float,
    code: str,
    name: str = "",
    *,
    as_of: _dt.date | None = None,
) -> bool:
    """单日收盘是否跌停（close ≤ 按分取整的跌停价 + 0.005）.

    价格非法 → False; 档位复用 ``momentum_entry.limit_pct_for`` (同一权威,
    ``as_of`` 语义同 ``is_limit_up_bar``).
    """
    if not (math.isfinite(close) and math.isfinite(pre_close)) or pre_close <= 0 or close <= 0:
        return False
    from my_trader_pkg.intel.momentum_entry import limit_down_price, limit_pct_for

    return close <= limit_down_price(pre_close, limit_pct_for(code, name, as_of)) + _LIMIT_EPS


def is_touched_limit(
    high: float | None,
    pre_close: float,
    code: str,
    name: str = "",
    *,
    as_of: _dt.date | None = None,
) -> bool:
    """单日是否「触及涨停」(最高价 ≥ 涨停价 − 容差).

    1d OHLC 即可判定 (high 是当日最高价), 无需盘中 tick —— 区分「炸板
    (触及后未封住)」与「全天未摸板」的唯一判据; 价格非法/缺席 → False;
    ``as_of`` 语义同 ``is_limit_up_bar``。
    """
    if high is None or not (math.isfinite(high) and math.isfinite(pre_close)) or pre_close <= 0:
        return False
    from my_trader_pkg.intel.momentum_entry import limit_pct_for, limit_price

    return high >= limit_price(pre_close, limit_pct_for(code, name, as_of)) - _LIMIT_EPS


def consecutive_boards(hits: list[bool], dates: list[_dt.date]) -> list[int]:
    """逐日连板数 (时间升序): 当日涨停时自当日向前连续涨停日数.

    相邻 bar 必须为相邻交易日；缺失交易日、重复或乱序日期重启为 1。
    当日未涨停 → 0；``hits``/``dates`` 必须等长 (2026-09-11 第二轮审计:
    原自然日间隔 >3 天判断层, 长假/周末相接 4+ 自然日会把两日连续涨停误断).
    """
    from my_trader_pkg.market.trading_session import previous_trading_day

    if len(hits) != len(dates):
        raise ValueError("涨停标记和交易日必须等长")
    n = len(hits)
    boards = [0] * n
    run = 0
    for i in range(n):
        if not hits[i]:
            run = 0
            continue
        if i == 0 or previous_trading_day(dates[i]) != dates[i - 1]:
            run = 1
        else:
            run += 1
        boards[i] = run
    return boards


@dataclass(frozen=True)
class BoardRow:
    """单标的一日涨停序列行 (可测纯数据)."""

    biz_date: str  # YYYY-MM-DD (归属交易日)
    code: str  # 6 位裸码
    close: float
    pre_close: float
    amount: float | None
    is_limit_up: bool
    is_limit_down: bool = False  # 收盘跌停 (七指标口径; 2026-09-11 对齐 st 版)
    board_count: int = 0
    limit_pct: float = 0.1
    high: float | None = None  # 当日最高价 (1d 可得; 缺席为 None 诚实降级)
    touched_limit: bool = False  # 盘中触及涨停但收盘未封住 (炸板, §8.4 炸板率)


def analyze_symbol(
    *,
    code: str,
    name: str,
    dates: list[_dt.date],
    closes: list[float],
    pre_closes: list[float],
    amounts: list[float | None],
    highs: list[float | None] | None = None,
) -> list[BoardRow]:
    """单标的逐日涨停/连板分析 (时间升序, 供 D 日行 + 溢价跨日对照共用).

    纯函数 (无 IO): 便于单测; 涨跌停判据/连板回溯/炸板判据均为本模块单一权威
    实现. ``highs`` 缺席 (None) 或长度与 ``pre_closes`` 不符 → ``high``/
    ``touched_limit`` 恒空 (诚实降级, 不编造炸板率). 档位**逐 bar** 取
    (窗口可能跨主板 ST 新规 2026-07-06 或 ST 状态翻转, 不得取窗口首尾单值).
    """
    from my_trader_pkg.intel.momentum_entry import limit_pct_for

    if highs is not None and len(highs) != len(pre_closes):
        logger.debug(
            "highs 长度 %d != pre_closes %d, 按缺席降级 (不编造炸板率): %s",
            len(highs),
            len(pre_closes),
            code,
        )
        highs = None
    pcts = [limit_pct_for(code, name, d) for d in dates]
    ups = [
        is_limit_up_bar(c, pc, code, name, as_of=d)
        for c, pc, d in zip(closes, pre_closes, dates, strict=True)
    ]
    downs = [
        is_limit_down_bar(c, pc, code, name, as_of=d)
        for c, pc, d in zip(closes, pre_closes, dates, strict=True)
    ]
    boards = consecutive_boards(ups, dates)
    touched = [
        is_touched_limit((highs[i] if highs is not None else None), pc, code, name, as_of=dates[i])
        for i, pc in enumerate(pre_closes)
    ]
    rows: list[BoardRow] = []
    for i in range(len(closes)):
        rows.append(
            BoardRow(
                biz_date=dates[i].isoformat(),
                code=code,
                close=closes[i],
                pre_close=pre_closes[i],
                amount=amounts[i],
                is_limit_up=ups[i],
                is_limit_down=downs[i],
                board_count=boards[i],
                limit_pct=pcts[i],
                high=(highs[i] if highs is not None else None),
                touched_limit=bool(touched[i] and not ups[i]),
            )
        )
    return rows


def load_names(xtdata: Any, symbols: list[str]) -> dict[str, str]:
    """{裸码: InstrumentName} (get_instrument_detail, 镜像 universe.py 逐只口径).

    用于 ST 名识别 (limit_pct_for 5% 档); 单只失败诚实空名 (落 10cm 档,
    与温度计 C5 同口径的已知漏判边界).
    """
    out: dict[str, str] = {}
    for sym in symbols:
        try:
            det = xtdata.get_instrument_detail(sym) or {}
            name = str(det.get("InstrumentName") or "").strip()
        except Exception as e:
            logger.debug("instrument 名称获取失败, 空名降级 %s: %r", sym, e)
            name = ""
        out[str(sym).split(".")[0]] = name
    return out


def build_board_series(
    xtdata: Any,
    codes: list[str],
    biz_date: _dt.date,
    *,
    lookback_days: int = 60,
    name_by_code: dict[str, str] | None = None,
    backfill: bool = False,
    read_evidence: dict[str, Any] | None = None,
) -> tuple[dict[str, list[BoardRow]], str]:
    """全市场涨停序列构建 → ({裸码: 逐日 BoardRow 时间升序}, 末根日期 YYYYMMDD).

    ``codes`` 传全后缀码 (get_stock_list_in_sector("沪深A股")); 行情窗口
    [biz_date-lookback, biz_date], 所有模式均截断到 biz_date 并禁填充停牌
    行情 (2026-09-11 第二轮审计: 原实现 fill_data 缺省 True 会把停牌日向后
    填充成合成 bar 产生假炸板行, 且普通扫描不截断会把未来 bar 混入序列;
    ``backfill`` 形参保留兼容)。仅经校验的真实日线参与末根日期和连板计算;
    单批失败逐只回退, 单票异常不炸全批 (与 universe/lt 同纪律). 返回末根日期
    供调用方做「本地 1d 是否覆盖目标日」freshness 校验.
    """
    rows_by_code: dict[str, list[BoardRow]] = {}
    if read_evidence is not None:
        read_evidence.clear()
        read_evidence.update(status="not_requested", successful_calls=0, failed_calls=0)
    if not codes:
        return rows_by_code, ""
    names = name_by_code if name_by_code is not None else load_names(xtdata, codes)
    start = (biz_date - _dt.timedelta(days=lookback_days)).strftime("%Y%m%d")
    stamp = biz_date.strftime("%Y%m%d")
    end_time = stamp
    last_bar_day = ""
    successful_calls = failed_calls = 0

    def _read(symbols: list[str]) -> Any:
        nonlocal successful_calls, failed_calls
        try:
            raw = read_daily_frames(
                xtdata,
                ["close", "preClose", "amount", "high", "suspendFlag"],
                symbols,
                period="1d",
                start_time=start,
                end_time=end_time,
                fill_data=False,
            )
        except Exception:
            failed_calls += 1
            raise
        successful_calls += 1  # 调用成功返回空也是成功；不把停牌/无样本猜成源故障。
        return raw

    allowed = set(codes)
    first_date = biz_date - _dt.timedelta(days=lookback_days)

    def _absorb(raw: Any) -> None:
        nonlocal last_bar_day
        for sym, frame in (raw or {}).items():
            if sym not in allowed or frame is None:
                continue
            try:
                # 先完成字段校验；坏帧不能仅凭 index[-1] 证明日线新鲜。
                # suspendFlag 缺席 (测试桩/旧帧) 按 0 (正常) 处理, 不整帧跳过
                cols = ["close", "preClose", "amount"]
                has_suspend = "suspendFlag" in frame
                if has_suspend:
                    cols.append("suspendFlag")
                values = frame[cols]
                high_by_day = _high_by_day(frame.get("high", None))
                parsed: dict[_dt.date, tuple[float, float, float | None, float | None]] = {}
                seen: set[_dt.date] = set()
                duplicates: set[_dt.date] = set()
                for row in values.itertuples():
                    try:
                        day_value = row.Index
                        close_value, pre_value, amount_value = (
                            row.close,
                            row.preClose,
                            row.amount,
                        )
                        day = _frame_day(row.Index)
                        if day is None:
                            continue
                        if not first_date <= day <= biz_date:
                            continue
                        if day in seen:
                            duplicates.add(day)
                        seen.add(day)
                        # 官方标记：0 正常、1 停牌、-1 当日起复牌。
                        suspend = float(getattr(row, "suspendFlag", 0.0) if has_suspend else 0.0)
                        if suspend not in (0.0, -1.0):
                            continue
                        close, pre_close = float(close_value), float(pre_value)
                        if not (
                            math.isfinite(close)
                            and close > 0
                            and math.isfinite(pre_close)
                            and pre_close > 0
                        ):
                            continue
                        try:
                            raw_amount = float(amount_value)
                            amount: float | None = (
                                raw_amount
                                if math.isfinite(raw_amount) and raw_amount >= 0
                                else None
                            )
                        except (TypeError, ValueError):
                            amount = None
                        high = high_by_day.get(day)
                        parsed[day] = (close, pre_close, amount, high)
                    except (TypeError, ValueError, OverflowError) as e:
                        logger.debug("1d 行解析失败, 跳过 %s %r: %r", sym, day_value, e)
                        continue
                dates = sorted(parsed.keys() - duplicates)
                if not dates:
                    continue
                plain = str(sym).split(".")[0]
                rows = analyze_symbol(
                    code=plain,
                    name=names.get(plain, ""),
                    dates=dates,
                    closes=[parsed[d][0] for d in dates],
                    pre_closes=[parsed[d][1] for d in dates],
                    amounts=[parsed[d][2] for d in dates],
                    highs=[parsed[d][3] for d in dates],
                )
                rows_by_code[plain] = rows
                last_bar_day = max(last_bar_day, dates[-1].strftime("%Y%m%d"))
            except (TypeError, ValueError, KeyError, IndexError, AttributeError) as e:
                logger.debug("1d 帧解析失败, 跳过 %s: %r", sym, e)

    for i in range(0, len(codes), _BATCH):
        batch = codes[i : i + _BATCH]
        try:
            _absorb(_read(batch))
        except Exception:
            logger.warning("1d 批量读取失败 (%s), 逐只回退重试 %d 只", batch[0], len(batch))
            for sym in batch:
                try:
                    _absorb(_read([sym]))
                except Exception as e:
                    logger.warning("单只回退失败 %s: %s", sym, str(e)[:80])
    if read_evidence is not None:
        read_evidence.update(
            status=(
                "all_failed"
                if failed_calls and not successful_calls
                else "partial_failure"
                if failed_calls
                else "read_succeeded"
            ),
            successful_calls=successful_calls,
            failed_calls=failed_calls,
        )
    return rows_by_code, last_bar_day
