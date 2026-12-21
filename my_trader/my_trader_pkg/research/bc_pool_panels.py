"""bc 池重建 · 取数与派生面板（``bc_pool_rebuild`` 的内聚子模块）。

**职责**：只做「读入 + 逐码向量化派生」——把 ``bc.bars`` / ``bc.market_loader``
等权威实现的原始行装配成本重建主流程消费的面板：日度横截面 4 件、指数 1d 面板、
财务面 PIT 行、候选三源并集与逐码派生面（一字标记 / 近 10 日涨停次数），以及
生产日对账样本的只读装载。

**为什么单独成模块**：``research/bc_pool_rebuild.py``（PR #5725 入库）1826 行，
超 ``python_large_files`` 的 1000 行硬闸。按**内聚**拆分（取数派生 / 环境回放 /
报告渲染三块成块职责各归其位），函数体与常量逐字节保留，**只做物理搬迁** ——
数据口径、日期语义、取数行为一律不变；对外名字由 ``bc_pool_rebuild`` 再导出。

**三态纪律**（``common/unknown.py`` 权威，清偿 ``code_debt_fail_open_returns``）：
取数腿**整体不可得** → ``Unknown``（读炸了）；与「确定空」（如生产日文件
**确定缺失** = ``None``、取数成功但无记录 = ``{}``）严格区分 —— 禁止把「读失败」
折叠成确定空值继续传播，否则消费方无从区分「确认无值」与「读炸了」。
"""

from __future__ import annotations

import json
import logging
from collections import defaultdict
from typing import Any

import numpy as np

from my_trader_pkg.common.unknown import Unknown
from my_trader_pkg.intel.bc import bars as bcbars
from my_trader_pkg.intel.bc.baserate_stage_stats import _rolling
from my_trader_pkg.intel.bc.market_loader import jgjj_pit_rows
from my_trader_pkg.intel.bc.params import BcParams

#: 日志名与拆分前保持一致 —— 运行时可观测口径（logger 名 / 过滤规则 / 抓取关键字）不变。
logger = logging.getLogger("research.bc_pool_rebuild")

#: 一字板价格相等容差（与 ``bc.bars.Bar.one_word`` 同量级）
_ONE_WORD_EPS = 1e-06


def _cross_sections(codes: dict[str, dict[str, Any]], n_days: int) -> dict[str, np.ndarray]:
    """逐码一趟 → 日度横截面 4 件（全向量化，无 O(n²) 内层循环）。

    - ``market_amount``: 当日有成交（amount 有限且 >0）码的成交额合计（= 两市成交额口径）；
    - ``board_amount``: 其中连板 ≥2 的成交额合计（= 高标成交额，``env.overload_index`` 分子）；
    - ``board_max``: 当日最大连板数（辨识度「高度」因子分母 ``market_max_board``）；
    - ``up_ratio``: 相邻交易日「原始收盘 今日 > 昨收」的占比（= 生产 ``scan_helpers._up_ratio``
      口径，熔断信号 ``ice_next_up_ratio`` 的唯一输入；样本 < 2 → NaN，不判定）。
    """
    market_amount = np.zeros(n_days, dtype="float64")
    board_amount = np.zeros(n_days, dtype="float64")
    board_max = np.zeros(n_days, dtype="int64")
    up_cnt = np.zeros(n_days, dtype="int64")
    tot_cnt = np.zeros(n_days, dtype="int64")
    for cd in codes.values():
        pos, close, amount, boards = (
            cd["pos"],
            cd["close"],
            cd["amount"],
            cd["boards"],
        )
        #: 可算掩码：位置有效 & 收盘价有限且为正 & 成交额有限且为正
        ok = (pos >= 0) & np.isfinite(close) & (close > 0) & np.isfinite(amount) & (amount > 0)
        if ok.any():
            np.add.at(market_amount, pos[ok], amount[ok])
            np.maximum.at(board_max, pos[ok], boards[ok])
            high = ok & (boards >= 2)
            if high.any():
                np.add.at(board_amount, pos[high], amount[high])
        #: 逐日「前收盘 < 今收盘」对（位置连续），用于 up_ratio
        pair = (
            (pos[:-1] >= 0)
            & (pos[1:] == pos[:-1] + 1)
            & np.isfinite(close[:-1])
            & (close[:-1] > 0)
            & np.isfinite(close[1:])
        )
        if not pair.any():
            continue
        nxt = pos[1:][pair]
        np.add.at(up_cnt, nxt, (close[1:][pair] > close[:-1][pair]).astype("int64"))
        np.add.at(tot_cnt, nxt, 1)
    up_ratio = np.full(n_days, np.nan, dtype="float64")
    has = tot_cnt >= 2
    up_ratio[has] = up_cnt[has] / tot_cnt[has]
    return {
        "market_amount": market_amount,
        "board_amount": board_amount,
        "board_max": board_max,
        "up_ratio": up_ratio,
    }


def _index_panel(xtdata: Any, start: str, end: str) -> list[Any]:
    """上证指数 1d 全字段面板（底部信号输入）；双候选探测，皆不可用 → 空表。

    和指数日历共用 UTC 毫秒到中国交易日的归一。保留底部信号所需的 OHLCV；
    陈旧闸仍由调用方按业务日切片保证。
    """
    from my_trader_pkg.intel.bc.fetch import INDEX_CANDIDATES, fetch_1d_frames

    fields = ("open", "high", "low", "close", "volume")
    for idx_code in INDEX_CANDIDATES:
        read = fetch_1d_frames(
            xtdata, [idx_code], start, end, fields=fields, dividend_type="none", logger=logger
        )
        frame = read.frames.get(idx_code)
        if frame is None or len(frame) < 2:
            continue
        rows: list[Any] = []
        for k in range(len(frame)):
            day = str(frame.index[k])
            row: dict[str, Any] = {"biz_date": f"{day[:4]}-{day[4:6]}-{day[6:]}"}
            for field in fields:
                row[field] = frame[field].iloc[k]
            rows.append((day, row))
        bars = [bcbars.as_bar(row) for _day, row in sorted(rows, key=lambda kv: kv[0])]
        bars = [b for b in bars if b.valid]
        if len(bars) < 2:
            continue
        logger.info("指数面板取自 %s: %d 根", idx_code, len(bars))
        return bars
    logger.warning("指数面板不可得：底部信号按不可判处理（不 fail-closed）")
    return []


def _load_jgjj_pit(
    xtdata: Any, syms_suffixed: list[str], start: str, end: str
) -> dict[str, list[tuple[str, str, float]]] | Unknown:
    """财务面 PIT 行（``bc.market_loader`` 权威；取数腿不可得 → ``Unknown``，不编造）。

    三态（``common/unknown.py`` 权威）：``{}`` = 取数成功但窗口内无已公告报告期
    （**确定空**，腿按缺读数处理）；``Unknown`` = 取数腿整体失败（**未知**，
    调用方须显式分派成「不可算」并留痕）—— 旧的 ``return {}`` 会把「读炸了」
    折叠成「全市场都没有已公告报告期」，正是 fail-open 的靶面。
    """
    if not syms_suffixed:
        return {}
    try:
        rows = jgjj_pit_rows(xtdata, list(syms_suffixed), start, end)
    except Exception as e:  # 单腿数据缺失不阻塞主流程
        logger.warning("财务面取数失败 → jgjj 腿按**不可算**处理（不加分、不估算）: %r", e)
        return Unknown(f"财务面取数失败: {e!r}")
    logger.info("财务面: %d 码有已公告报告期（取数窗 %s~%s）", len(rows), start, end)
    return rows


def _one_word_flags(cd: dict[str, Any]) -> tuple[np.ndarray, np.ndarray]:
    """``(bar_valid, one_word)`` —— 与 ``bc.bars.Bar.valid`` / ``Bar.one_word`` 同口径。"""
    open_, high, low, close = cd["open"], cd["high"], cd["low"], cd["close"]
    valid = (
        np.isfinite(open_)
        & (open_ > 0)
        & np.isfinite(high)
        & (high > 0)
        & np.isfinite(low)
        & (low > 0)
        & np.isfinite(close)
        & (close > 0)
    )
    one_word = (
        valid
        & cd["ups"]
        & (np.abs(open_ - high) < _ONE_WORD_EPS)
        & (np.abs(open_ - low) < _ONE_WORD_EPS)
        & (np.abs(open_ - close) < _ONE_WORD_EPS)
    )
    return valid, one_word


def _prefix_sum(flags: np.ndarray) -> np.ndarray:
    """布尔序列前缀和（长度 n+1，``ps[i]`` = 前 i 个为真的个数）。"""
    return np.concatenate([[0], np.cumsum(flags.astype("int64"))])


def _pattern_prefilter(cd: dict[str, Any], params: BcParams) -> np.ndarray:
    n = cd["n"]
    if n < 2:
        return np.zeros(n, dtype=bool)
    valid, one_word = _one_word_flags(cd)
    close, open_, volume, ups = cd["close"], cd["open"], cd["volume"], cd["ups"]
    idx = np.arange(n, dtype="int64")
    need = int(params.pat_reversal_days)
    ups_ps = _prefix_sum(ups)
    lo_up = np.maximum(idx - need, 0)
    ups_recent = (ups_ps[idx] - ups_ps[lo_up]) > 0
    vfin = np.isfinite(volume) & (volume >= 0)
    v_ps = np.concatenate([[0.0], np.cumsum(np.where(vfin, volume, 0.0))])
    vc_ps = _prefix_sum(vfin)
    v_lo = np.maximum(idx - 19, 0)
    vol20_ok = (idx >= 19) & ((vc_ps[idx + 1] - vc_ps[v_lo]) == 20)
    vol20 = np.zeros(n, dtype="float64")
    with np.errstate(invalid="ignore", divide="ignore"):
        vol20 = np.where(vol20_ok, (v_ps[idx + 1] - v_ps[v_lo]) / 20.0, np.nan)
    n_shape = (
        (idx + 1 >= need + 1)
        & valid
        & (~ups.astype(bool))
        & (close > open_)
        & ups_recent
        & vol20_ok
        & np.isfinite(vol20)
        & (volume >= vol20 * float(params.pat_volume_surge_ratio))
    )
    quiet_ps = _prefix_sum(one_word)
    w = np.minimum(int(params.pat_sideways_max), idx)
    hi = idx - w
    lo = np.maximum(hi - 19, 0)
    has_prior_one_word = (quiet_ps[hi + 1] - quiet_ps[lo]) > 0
    sideways = (idx + 1 >= int(params.pat_sideways_min)) & valid & (~one_word) & has_prior_one_word
    return n_shape | sideways


def _prev_one_word_streak(cd: dict[str, Any], one_word: np.ndarray, i: int) -> int:
    """当日之前连续一字根数（生产 ``pools`` 同口径：自 ``idx-1`` 向前数，遇非一字即断）。"""
    streak = 0
    back = i - 1
    while back >= 0 and one_word[back]:
        streak += 1
        back -= 1
    return streak


def _prev_board(cd: dict[str, Any], i: int) -> int:
    """前一交易日连板数（非相邻交易日 → 0，不跨缺口拼接）。"""
    if i <= 0:
        return 0
    pos = cd["pos"]
    if int(pos[i - 1]) != int(pos[i]) - 1:
        return 0
    return int(cd["boards"][i - 1])


def _counts_10d(cd: dict[str, Any]) -> np.ndarray:
    """逐日「近 10 日涨停次数」（``hit_pullback`` 的 ``board_count_10d`` 输入，生产同式）。"""
    n = cd["n"]
    lb = 10
    ups = cd["ups"].astype("int64")
    out = np.zeros(n, dtype="int64")
    if n >= lb:
        out[lb - 1 :] = _rolling(ups, lb, mode="sum")[-(n - lb + 1) :]
    return out


def _build_candidates(
    codes: dict[str, dict[str, Any]],
    params: BcParams,
    n_days: int,
    diag: dict[str, Any],
) -> tuple[dict[int, list[tuple[str, int]]], dict[str, dict[str, Any]]]:
    """候选三源并集（``pattern`` / ``board`` / ``broken``）+ 逐码派生面，按日归并。"""
    by_day: dict[int, list[tuple[str, int]]] = defaultdict(list)
    derived: dict[str, dict[str, Any]] = {}
    for seq, (code, cd) in enumerate(codes.items()):
        n = cd["n"]
        pre = _pattern_prefilter(cd, params)
        is_board = cd["ups"] | (cd["boards"] >= 1)
        broken = np.zeros(n, dtype=bool)
        if n >= 2:
            adj = cd["pos"][:-1] == (cd["pos"][1:] - 1)
            broken[1:] = adj & (cd["boards"][:-1] >= 2) & (~cd["ups"][1:])
        cand = (pre | is_board | broken) & cd["eligible"] & (cd["pos"] >= 0)
        if not cand.any():
            continue
        _valid, one_word = _one_word_flags(cd)
        derived[code] = {"one_word": one_word, "counts10": _counts_10d(cd)}
        for i in np.flatnonzero(cand).tolist():
            by_day[int(cd["pos"][i])].append((code, i))
        diag["prefilter_codes"] += 1
        diag["prefilter_pairs"] += int(cand.sum())
        if seq and seq % 1500 == 0:
            logger.info(
                "候选三源并集进度 %d/%d（候选对 %d）",
                seq,
                len(codes),
                diag["prefilter_pairs"],
            )
    if len(by_day) != n_days:
        logger.info("候选覆盖 %d/%d 个交易日（无候选的交易日按空池处理）", len(by_day), n_days)
    return by_day, derived


def _load_production(cfg: Any, day: str) -> dict[str, Any] | None | Unknown:
    """读生产日文件（只读）—— 三态：``dict`` / 确定缺失 ``None`` / 读炸了 ``Unknown``。

    **为什么必须三态**：``None`` 在本模块的语义是「`bc_primary_*.json` **确定不存在**」
    （对账段据此断言「生产没跑/无对账样本」）。旧实现把 ``OSError`` / JSON 损坏也
    折回 ``None`` ⇒ 对账段会把「文件读不到」谎报成「生产没跑」，属 fail-open
    （``code_debt_fail_open_returns`` 靶面）。现按 ``common/unknown.py`` 权威分派：
    读取事故（含 `UnicodeDecodeError`）→ ``Unknown(原因)``，由消费方显式渲染
    「读取失败」并跳过对账。

    **注意**：``allow_nan`` 是 ``json.dumps`` 专有参数（禁用 NaN 出口），``json.loads``
    无此参数（读侧拒绝 NaN 须走 ``parse_constant``）—— 本函数只读，故不传。
    """
    path = cfg.bc_dir / f"bc_primary_{day.replace('-', '')}.json"
    if not path.is_file():
        return None
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as e:
        logger.warning("生产日文件读取失败 %s: %r", path, e)
        return Unknown(f"生产日文件读取失败 {path.name}: {e!r}")
    if not isinstance(payload, dict):
        #: JSON 合法但形态不是日文件对象 ⇒ **不可知**（不是「确定缺失」）
        logger.warning("生产日文件形态非对象 %s: %s", path, type(payload).__name__)
        return Unknown(f"生产日文件形态非对象 {path.name}: {type(payload).__name__}")
    return payload
