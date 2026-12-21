"""ms 三快闸的板闸/线闸判定与当日 bar 证据面 (纯函数家).

2026-12-01 SM-1 拆分: ``ms/exits.py`` 逼近宿主大文件阈值 (1000 行), 把闸门判定
与当日 bar 证据装配下沉到本模块, 装配侧 (``scan_fast_exits`` / ``run_ms_fast_exits``
/ ``ms.pools.run_ms_scan``) 按原名单向导入, 不构成第二实现; 受控枚举 (闸名/动作)
唯一家随之下沉, ``ms.exits`` 只做 re-export, 既有消费方 (``ms.validate`` /
``ms.validate_metrics`` / 测试) 的导入路径与函数对象不变。
"""

from __future__ import annotations

import datetime as _dt
import logging
import math
from typing import Any, Callable, Mapping, Sequence

from my_trader_pkg.intel.board_series_common import is_limit_down_bar
from my_trader_pkg.intel.ms.cli import EXIT_BOARD_FAIL, EXIT_BREAK_MA10, EXIT_BREAK_MA20

logger = logging.getLogger("intel.ms.exits_gates")

# ---- 受控枚举 ----

# 闸门标识 (SPEC §8.3 闸名列; 落 payload.gate, 非库内受控枚举)
GATE_BOARD = "board"  # 板闸
GATE_MA = "ma"  # 线闸 (趋势型)
GATE_ENV = "env"  # 情绪闸 (环境档)
GATE_REFLEX = "reflexivity"  # 情绪闸 (反身性双确认, §8.4)

# 动作受控枚举 (SPEC §8.3「动作」列机械表达)
ACTION_NEXT_DAY_EXIT = "next_day_exit"
ACTION_CLEAR = "clear"
ACTION_HALVE = "halve"
ACTION_REDUCE_TO_ENV_COEFF = "reduce_to_env_coeff"
ACTIONS = (
    ACTION_NEXT_DAY_EXIT,
    ACTION_CLEAR,
    ACTION_HALVE,
    ACTION_REDUCE_TO_ENV_COEFF,
)


def _num(value: Any) -> float | None:
    """有限数值提取 (bool / 非数值 / NaN / Inf → None; JSON 证据禁 NaN)."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    v = float(value)
    return v if math.isfinite(v) else None


def _round(value: Any, nd: int = 4) -> float | None:
    v = _num(value)
    return round(v, nd) if v is not None else None


def _bar_day_key(value: Any) -> str:
    """bar 日期归一为 ``YYYY-MM-DD`` (date/datetime/YYYYMMDD/ISO 串; 不可解析 → "")."""
    if isinstance(value, _dt.datetime):
        return value.date().isoformat()
    if isinstance(value, _dt.date):
        return value.isoformat()
    text = str(value or "").strip()
    if len(text) == 8 and text.isdigit():
        return f"{text[:4]}-{text[4:6]}-{text[6:]}"
    return text[:10]


def _ma(closes: Sequence[float], n: int, *, offset: int = 0) -> float | None:
    """最近 n 根收盘算术平均 (offset=0 当日 / 1 前一日); 不足或含非有限 → None.

    口径与 ``ms.factors.ma_bull_4`` 的 ma5/10/20/60 一致 (简单算术均值);
    该模块未导出 ma_n 公共函数, 此处纯函数实现 (收敛点已登记回报).
    """
    if n <= 0:
        return None
    end = len(closes) - offset
    if end < n:
        return None
    vals = [v for v in (_num(c) for c in closes[end - n : end]) if v is not None]
    if len(vals) != n:
        return None
    return sum(vals) / n


def _board_gate(
    *,
    code: str,
    biz_date: _dt.date,
    today_series_known: bool,
    prev_day: _dt.date | None,
    prev_row: dict[str, Any] | None,
    today_row: dict[str, Any] | None,
    closes: Sequence[float] | None,
    trade_through_codes: set[str] | None,
    min_prev_boards: int,
    today_bar_by_code: dict[str, dict[str, Any]] | None = None,
) -> dict[str, Any] | None:
    """板闸判定 (SPEC §8.3 board_fail 三子句), 返回单条命中或 None.

    子句序 (严重度): 跌停 → 炸板未回封 → 断板。跌停卖不出 (顺延至首个非跌停
    日, 与 ``intel.board_liquidity`` 撮合口径一致), 动作同 board_fail = 次日离场。

    ``today_series_known`` = 当日 ``ms_board_series`` 序列在库 (整日缺席 = 读数
    不可得): 断板子句以「当日无该码行」为判据, 整日序列缺席时该判据不成立
    (缺数据 ≠ 未涨停) → fail-closed 不触发。

    ``today_bar_by_code`` = **当日 bar 证据面** (SM-1, 2026-12-01): ``{code:
    {"last_day", "pre_close", "is_limit_down"}}``, 由批内已载 ``rows_by_code``
    或 ``lt.factors.load_price_series_meta`` 的末根证据装配。给出该参数即按严格
    口径判定: 末根日期必须 == 业务日 (停牌/陈旧序列里的旧日跌停不得记成业务日
    事件), 跌停优先用交易所权威 ``is_limit_down``, 缺失时用交易所前收走
    ``is_limit_down_bar`` —— 不用未复权的 ``closes[-2]`` 充前收 (除权日 10转10
    会被误判跌停)。未给该参数 (旧调用契约) 时保持既有口径; 生产装配一律供给。
    """
    base = {"code": code, "gate": GATE_BOARD, "reason": EXIT_BOARD_FAIL}
    # ① 跌停 (收盘 ≤ 跌停价; 复用 board_series_common 单一权威判据)
    bar_evidence = (today_bar_by_code or {}).get(code) if today_bar_by_code is not None else None
    if today_bar_by_code is not None:
        bar_fresh = (
            bar_evidence is not None
            and _bar_day_key((bar_evidence or {}).get("last_day")) == biz_date.isoformat()
        )
        if not bar_fresh:
            logger.debug(
                "当日 bar 证据缺失或末根非业务日 (末根=%r), 跌停子句 fail-closed: %s",
                (bar_evidence or {}).get("last_day"),
                code,
            )
        close_today = _num(closes[-1]) if closes else None
        if bar_fresh and close_today is not None:
            is_limit_down = (bar_evidence or {}).get("is_limit_down")
            pre_close = _num((bar_evidence or {}).get("pre_close"))
            if isinstance(is_limit_down, bool):
                hit_limit_down = is_limit_down
            elif pre_close is None:
                hit_limit_down = False  # 无权威判据 → 不凭未复权前收误报
            else:
                hit_limit_down = is_limit_down_bar(close_today, pre_close, code)
            if hit_limit_down:
                return {
                    **base,
                    "action": ACTION_NEXT_DAY_EXIT,
                    "clause": "limit_down",
                    "evidence": {
                        "date": biz_date.isoformat(),
                        "close": round(close_today, 4),
                        "pre_close": round(pre_close, 4) if pre_close is not None else None,
                        "is_limit_down": True,
                        "note": "收盘跌停 (跌停卖不出, 次日顺延离场; 当日 bar 权威判据)",
                    },
                }
    elif closes is not None and len(closes) >= 2:
        close_today = _num(closes[-1])
        close_prev = _num(closes[-2])
        if (
            close_today is not None
            and close_prev is not None
            and close_prev > 0
            and is_limit_down_bar(close_today, close_prev, code)
        ):
            return {
                **base,
                "action": ACTION_NEXT_DAY_EXIT,
                "clause": "limit_down",
                "evidence": {
                    "date": biz_date.isoformat(),
                    "close": round(close_today, 4),
                    "pre_close": round(close_prev, 4),
                    "note": "收盘跌停 (跌停卖不出, 次日顺延离场; 1d 价格面判据)",
                },
            }
    # ② 炸板未回封 (当日触及涨停未封住; ms_board_series 炸板行)
    if today_row is not None and not bool(today_row.get("is_limit_up")):
        payload = today_row.get("payload") or {}
        touched = bool(payload.get("touched_limit")) or bool(today_row.get("touched_limit"))
        if touched:
            return {
                **base,
                "action": ACTION_NEXT_DAY_EXIT,
                "clause": "break_not_resealed",
                "evidence": {
                    "date": biz_date.isoformat(),
                    "high": _round(payload.get("high", today_row.get("high"))),
                    "close": _round(today_row.get("close")),
                    "prev_board_count": payload.get("prev_board_count"),
                    "note": "盘中触及涨停未回封 (炸板后不回封)",
                },
            }
    # ③ 断板: 前交易日连板 ≥ N 且当日未涨停 (未再涨停)
    if not today_series_known:
        logger.debug("当日涨停序列整日缺席 (读数不可得), 断板子句 fail-closed: %s", code)
        return None
    if today_row is not None and bool(today_row.get("is_limit_up")):
        return None  # 当日晋级成功 → 不断板
    if prev_row is None or not bool(prev_row.get("is_limit_up")):
        return None
    prev_boards = int(prev_row.get("board_count") or 0)
    if prev_boards < int(min_prev_boards):
        return None
    if trade_through_codes is None:
        # 承接读数不可得 → 不可判「无弱转强承接」→ fail-closed 不动作
        logger.debug("断板子句缺承接读数 (mt_signals 不可得), fail-closed 不触发: %s", code)
        return None
    if code in trade_through_codes:
        return None  # 有承接 (弱转强/竞价强势) → SPEC 豁免退出
    return {
        **base,
        "action": ACTION_NEXT_DAY_EXIT,
        "clause": "board_break",
        "evidence": {
            "date": biz_date.isoformat(),
            "prev_date": prev_day.isoformat() if prev_day else None,
            "prev_board_count": prev_boards,
            "prev_is_limit_up": True,
            "today_is_limit_up": bool(today_row.get("is_limit_up")) if today_row else False,
            "today_bar_known": today_row is not None,
            "wts_checked": True,
            "wts_hit": False,
            "min_prev_boards": int(min_prev_boards),
            "note": "断板: 前交易日连板且当日未再涨停, 无承接信号 (停牌与断板在 1d 面不可分辨)",
        },
    }


def _ma_gate(
    *,
    code: str,
    biz_date: _dt.date,
    closes: Sequence[float] | None,
    entry_price: float | None,
    ma_short: int,
    ma_long: int,
    today_bar_by_code: dict[str, dict[str, Any]] | None = None,
) -> dict[str, Any] | None:
    """线闸判定 (SPEC §8.3 趋势型): 破 10 日线减半 / 破 20 日线次日不收回清仓.

    「浮盈中」= 当日收盘 > 成本基准 (``entry_price``); 无成本基准或收盘未浮盈
    → 不动作 (fail-closed: 浮盈条件不可判, 不凭缺数据误触发)。

    ``today_bar_by_code`` (SM-1, 2026-12-01): 给出证据面时要求该码末根 bar 日期
    == 业务日 —— 陈旧/停牌序列的均线不得当作当日均线 (陈旧或除权序列会伪造
    ``break_ma20_two_day`` / ``break_ma10``)。未给该参数保持既有口径。
    """
    if not closes:
        return None
    if today_bar_by_code is not None:
        bar_evidence = today_bar_by_code.get(code)
        last_day = _bar_day_key((bar_evidence or {}).get("last_day"))
        if last_day != biz_date.isoformat():
            logger.debug(
                "线闸当日 bar 证据缺失或末根非业务日 (末根=%r), fail-closed: %s", last_day, code
            )
            return None
    close = _num(closes[-1])
    basis = _num(entry_price)
    if close is None or basis is None or basis <= 0 or close <= basis:
        return None
    close_prev = _num(closes[-2]) if len(closes) >= 2 else None
    gain_pct = round((close / basis - 1.0) * 100.0, 4)
    base_ev: dict[str, Any] = {
        "date": biz_date.isoformat(),
        "close": round(close, 4),
        "entry_price": round(basis, 4),
        "gain_pct": gain_pct,
    }
    ma_long_now = _ma(closes, ma_long, offset=0)
    ma_long_prev = _ma(closes, ma_long, offset=1)
    if (
        ma_long_now is not None
        and ma_long_prev is not None
        and close_prev is not None
        and close_prev < ma_long_prev
        and close < ma_long_now
    ):
        return {
            "code": code,
            "gate": GATE_MA,
            "reason": EXIT_BREAK_MA20,
            "action": ACTION_CLEAR,
            "clause": "break_ma20_two_day",
            "evidence": {
                **base_ev,
                "prev_close": round(close_prev, 4),
                "ma20": round(ma_long_now, 4),
                "prev_ma20": round(ma_long_prev, 4),
                "note": "破 20 日线次日未收回 (两日双破确认) → 清仓",
            },
        }
    ma_short_now = _ma(closes, ma_short, offset=0)
    if ma_short_now is not None and close < ma_short_now:
        return {
            "code": code,
            "gate": GATE_MA,
            "reason": EXIT_BREAK_MA10,
            "action": ACTION_HALVE,
            "clause": "break_ma10",
            "evidence": {
                **base_ev,
                "ma10": round(ma_short_now, 4),
                "note": "浮盈中收盘破 10 日线 → 减半",
            },
        }
    return None


def _routed_symbols(codes: list[str]) -> list[str]:
    """裸码 → 带后缀 xt 符号 (取数权威 ``route_plain_to_xt_symbol``; 失败码缺席)."""
    from my_trader_pkg.adapters.common.code_resolver import route_plain_to_xt_symbol

    syms: list[str] = []
    for c in codes:
        try:
            s = route_plain_to_xt_symbol(c)
        except Exception:
            s = ""
        if s:
            syms.append(s)
    return syms


def default_price_meta_loader(codes: list[str], biz_date: _dt.date) -> dict[str, dict[str, Any]]:
    """1d 收盘序列 + **末根真实 bar 日期 + 交易所前收** (SM-1 默认装载器).

    与 ``exits._default_price_loader`` 走同一取数实现 (``lt.factors.load_price_series_meta``
    = ``load_price_series`` 的同一 ``_load_series_impl``, 非第二套取数), 但附带
    ``last_date`` (``fill_data=False`` 的真实末根日) 与 ``pre_close`` (同一末根 bar
    的 preClose, 除权日已复权) —— 三快闸据此判「当日 bar 是否在场」并按权威前收判
    跌停, 不必再取一遍行情。
    """
    from my_trader_pkg.intel.lt.factors import load_price_series_meta

    syms = _routed_symbols(codes)
    if not syms:
        return {}
    return load_price_series_meta(syms, as_of=biz_date)


def batch_evidence_loaders(
    rows_by_code: Mapping[str, Sequence[Any]],
) -> tuple[Callable[[list[str], _dt.date], dict[str, list[float]]], Callable[..., Any]]:
    """批内已载 BoardRow → (收盘序列 loader, 当日 bar 证据 loader).

    ``rows_by_code`` 来自 ``board_series_common.build_board_series`` (批内唯一取数),
    末根三字段 (biz_date / pre_close / is_limit_down) 即当日 bar 证据面 —— 零新增
    取数, 两 loader 只回放本批已载数据 (缺码缺席 = 池外码 fail-closed 不动作)。
    """
    closes_by_code = {c: [r.close for r in rs] for c, rs in rows_by_code.items()}
    bar_evidence = {
        c: {
            "last_day": rs[-1].biz_date,
            "pre_close": rs[-1].pre_close,
            "is_limit_down": rs[-1].is_limit_down,
        }
        for c, rs in rows_by_code.items()
        if rs
    }

    def _price_loader(want: list[str], _d: _dt.date) -> dict[str, list[float]]:
        return {c: closes_by_code[c] for c in want if c in closes_by_code}

    def _today_bar_loader(want: list[str], _d: _dt.date) -> dict[str, dict[str, Any]]:
        return {c: bar_evidence[c] for c in want if c in bar_evidence}

    return _price_loader, _today_bar_loader
