"""退潮初级池限高闸 (2026-12-18; 2026-12-19 审计遗留修复).

``rank_scan.build_primary_pool`` 在截池上限之前调用本模块, 判定顺序:

1. 涨幅上限 (10% 档 / 20% 档分设): 超限且未贴涨停价的行做零取数预筛;
2. 触板回落 → 大跳空 → 跌破今开: 未贴涨停价的行在名称/ST/新股查询**之前**按快照字段
   先判 (零取数); 贴涨停价的行先走原有硬排除 (一字封死记 ``yizi_locked``), 未封死的
   再按 ①~④ 判。早盘 3 秒节奏下这两步把每个时点需要做详情查询的行压到少数幸存者,
   名称/ST/新股结果再按 (交易日, 行情源, 代码) 进程内记忆, 九个时点不重复查;
3. 昨日涨停 → 近 5 日累计涨幅过热 需日线: 只对前面幸存者按排名分批取数 (每批 3×池上限),
   够上限即停; 同进程按 (交易日, 行情源) 缓存**有效结论**, 缺数据/陈旧的不缓存, 下一时点重读;
4. 位置数据缺失、陈旧或取数失败 → 放行并计数留痕, 不当成 0, 不中断扫描; 过半失效记
   ``degraded``, 调用方并入 ``degraded_sources`` (心跳与池页可见)。

计数归属: 预筛与快照前移排在名称查询之前, 所以闸开启时命中这几项的 ST、新股计入对应
闸项, 不计 ``banned_name`` / ``new_listing`` (入池结果不变)。
阈值依据: docs/research/退潮池限高闸研究_20261218.md (315 个交易日回测)。
总开关 ``IntelConfig.ebb_height_gate_enabled`` 关闭时本模块不被调用。
"""

from __future__ import annotations

import datetime as _dt
import logging
import math
from collections.abc import Callable
from typing import Any

from my_trader_pkg.intel.config import IntelConfig
from my_trader_pkg.intel.ebb.rank_scan import _limit_ratio, _safe_float, instrument_name

logger = logging.getLogger("intel.ebb.height_gate")


# 计数 key 顺序 = 判定顺序 (一只票命中多项只记第一项)。
HEIGHT_GATE_KEYS = (
    "height_cap",
    "limit_touched",
    "gap_high",
    "below_open",
    "prev_limit_up",
    "gain_5d_high",
)
#: 百分数阈值比较容差: 10.00→10.50 的浮点涨幅是 5.000000000000004, 不能因此误剔 5.00%。
_PCT_EPS = 1e-9
#: 价格比较容差 (同 _is_yizi_locked)。
_PX_EPS = 1e-6
#: 主板档判定容差: ratio ≤ 0.1 (含 ST 5% 档) 用主板上限, 否则用 20%/30% 档上限。
_MAIN_RATIO_MAX = 0.1 + 1e-9
#: 位置项分批: 每批取「3 × 池上限」只幸存者的日线, 够上限即停。
_POSITION_BATCH_FACTOR = 3
#: 近 N 交易日累计涨幅窗口 (⑥): 最近 N 根有效日线的日涨幅 (close/preClose) 连乘 − 1。
_GAIN5_DAYS = 5
#: 日线读取字段 (read_daily_frames 另自动补 time 做交易日归一)。
_DAILY_FIELDS = ["close", "preClose", "suspendFlag"]
#: 进程内位置数据缓存: (交易日, 行情源对象) 变化即整体清空 (有界: 至多一日全市场)。
#: 行情源按对象身份 (``is``) 比较并持有引用, 不用 id() —— 对象回收后 id 可被复用。
#: 早盘九个时点同进程复用, 不重复读日线。只缓存有效结论: 取数异常的批次、缺数据与陈旧
#: 的票都不入缓存 (下一时点重读)。``fresh`` = 当日已确认本地日线更新到上一交易日。
_POSITION_CACHE: dict[str, Any] = {"day": None, "source": None, "data": {}, "fresh": False}
#: 进程内名称/ST/新股记忆: 同 (交易日, 行情源对象) 内结果不变, 早盘九个时点只查一次。
_DETAIL_CACHE: dict[str, Any] = {"day": None, "source": None, "data": {}}

#: 位置取数内部协议: codes → ({code: 位置数据}, 本次取数是否失败)。
_PositionSource = Callable[[list[str]], tuple[dict[str, Any], bool]]


def reset_position_cache() -> None:
    """清空位置数据缓存与名称/ST/新股记忆 (测试与换日用)."""
    _POSITION_CACHE.update(day=None, source=None, data={}, fresh=False)
    _DETAIL_CACHE.update(day=None, source=None, data={})


def memoized_detail_fns(
    xtdata: Any, today: _dt.date
) -> tuple[Callable[[str], str], Callable[[str], bool], Callable[[str], bool]]:
    """名称 / ST·含「退」/ 新股三项的进程内记忆 (只用于默认查询函数).

    每只票只取**一次** ``get_instrument_detail``, 三项都从这一份详情派生 (判据复用
    ``tradability._name_is_banned`` / ``_detail_is_new_listing``, 与默认查询函数同一口径)。
    只有取数成功且名称非空的详情才记忆: 取数异常或名称为空时三项按默认函数的失败口径
    放行 (非 ST / 非新股, 并告警), 但不记忆, 下一时点重查 —— 瞬时失败不会被记成一整天的
    「非 ST」。(交易日, 行情源对象) 变化即清空, 行情源按 ``is`` 比较并持有引用。
    """
    from my_trader_pkg.intel.tradability import (
        _detail_is_new_listing,
        _name_is_banned,
        _warn_gate_degraded,
    )

    day = today.isoformat()
    if _DETAIL_CACHE["day"] != day or _DETAIL_CACHE["source"] is not xtdata:
        _DETAIL_CACHE.update(day=day, source=xtdata, data={})
    memo: dict[str, dict[str, Any]] = _DETAIL_CACHE["data"]

    def _detail(code: str) -> dict[str, Any]:
        hit = memo.get(code)
        if hit is not None:
            return hit
        det: dict[str, Any] = {}
        try:
            det = dict(xtdata.get_instrument_detail(code) or {})
        except Exception as e:  # 同默认查询函数: 放行 + 告警, 不中断扫描; 不记忆
            _warn_gate_degraded(
                "名称/ST/新股闸",
                f"元信息取数失败 code={code} → 本时点按非禁用、非新股放行, 下一时点重查: {e!r}",
                e,
            )
        if str(det.get("InstrumentName") or "").strip():
            memo[code] = det
        return det

    def _name(code: str) -> str:
        return str(_detail(code).get("InstrumentName") or "").strip()

    def _banned(code: str) -> bool:
        return _name_is_banned(_name(code))

    def _new(code: str) -> bool:
        det = _detail(code)
        return bool(det) and _detail_is_new_listing(det, today)

    return _name, _banned, _new


def _position_name(xtdata: Any, code: str) -> str:
    """位置取数用的名称: 先读当日名称记忆 (同源), 未命中再查."""
    if _DETAIL_CACHE["source"] is xtdata:
        hit = _DETAIL_CACHE["data"].get(code)
        if hit:
            return str(hit.get("InstrumentName") or "").strip()
    return instrument_name(xtdata, code)


def _unknown_position(*, stale: bool = False, missing: bool = False) -> dict[str, Any]:
    """位置两项未知: ``stale`` = 本地日线没更新到上一交易日; ``missing`` = 缺数据/坏根."""
    return {"prev_limit_up": None, "gain_5d": None, "stale": stale, "missing": missing}


def _frame_rows(df: Any, code: str, today: _dt.date) -> list[tuple[_dt.date, float, float, bool]]:
    """归一帧 → 今日之前的 [(交易日, close, preClose, 是否停牌)] 升序.

    ``df`` 是 ``read_daily_frames`` 的归一帧 (索引 = 北京交易日 ``YYYYMMDD``)。只取今日之前
    的根 (盘中今日实时日线不得混进「截至昨收」口径); 同一交易日重复的根只留最后一根。
    无帧或坏帧返回空表 —— 调用方据此记「缺数据」(计数 + 降级判定 + 不缓存), 不当成 0。
    """
    by_day: dict[_dt.date, tuple[_dt.date, float, float, bool]] = {}
    if df is None or not len(df):
        return []
    try:
        has_suspend = "suspendFlag" in df.columns
        for label, close, pre, susp in zip(
            df.index,
            df["close"].tolist(),
            df["preClose"].tolist(),
            df["suspendFlag"].tolist() if has_suspend else [0.0] * len(df),
            strict=True,
        ):
            lab = str(label)
            day = _dt.date(int(lab[:4]), int(lab[4:6]), int(lab[6:8]))
            if day >= today:
                continue
            suspended = _safe_float(susp) not in (0.0, -1.0)  # 官方: 0 正常 / 1 停牌 / -1 复牌
            by_day[day] = (
                day,
                _safe_float(close, default=math.nan),
                _safe_float(pre, default=math.nan),
                suspended,
            )
    except (KeyError, TypeError, ValueError) as e:
        logger.warning("限高闸日线帧不可用 %s, 按缺数据处理: %r", code, e)
        by_day.clear()  # 坏帧整只记缺数据, 不取已解析的部分根
    return [by_day[d] for d in sorted(by_day)]


def _bar_valid(close: float, pre: float) -> bool:
    return close > 0 and pre > 0  # NaN 比较恒 False


def _position_from_rows(
    rows: list[tuple[_dt.date, float, float, bool]],
    code: str,
    name: str,
    prev_day: _dt.date | None,
    *,
    data_fresh: bool,
) -> dict[str, Any]:
    """今日之前的日线根 → {prev_limit_up, gain_5d(百分数, 未舍入), stale, missing, resumed}.

    - **新鲜度**: 最后一根 (含停牌根) 是上一交易日 → 正常; 早于上一交易日时, 若同批 (或
      当日更早的批次) 已确认本地日线更新到上一交易日 (``data_fresh``), 视为本票上一交易日
      及之前停牌无根 (``resumed``), 按其最近有效交易根照常判定; 否则记未知并标 ``stale``
      (陈旧日线不得冒充「昨日」);
    - 上一交易日的根非停牌却无效 (收盘/前收缺失) → 记未知 (``missing``), 不拿更早的根冒充;
    - 停牌根不参与计算; 昨日涨停用该根自带的 ``preClose`` (除权日前收已调整);
    - 累计涨幅 = 最近 5 根有效根的 close/preClose 连乘 − 1 (除权安全, 与研究口径一致)。
    缺数据/坏帧记未知 (不当 0)。
    """
    from my_trader_pkg.intel.board_series_common import is_limit_up_bar

    if not rows:
        return _unknown_position(missing=True)
    last_any_day, last_any_close, last_any_pre, last_any_susp = rows[-1]
    resumed = False
    if prev_day is None:
        return _unknown_position(stale=True)
    if last_any_day != prev_day:
        if not data_fresh:
            return _unknown_position(stale=True)
        resumed = True
    elif not last_any_susp and not _bar_valid(last_any_close, last_any_pre):
        return _unknown_position(missing=True)
    valid = [(d, c, p) for d, c, p, susp in rows if not susp and _bar_valid(c, p)]
    if not valid:
        return _unknown_position(missing=True)
    last_day, last_close, last_pre = valid[-1]
    prev_limit_up = bool(is_limit_up_bar(last_close, last_pre, code, name, as_of=last_day))
    gain: float | None = None
    if len(valid) >= _GAIN5_DAYS:
        acc = 1.0
        for _d, c, p in valid[-_GAIN5_DAYS:]:
            acc *= c / p
        gain = (acc - 1.0) * 100.0
    return {
        "prev_limit_up": prev_limit_up,
        "gain_5d": gain,
        "stale": False,
        "missing": False,
        "resumed": resumed,
        "last_close": last_close,
    }


def _corroborate_resumed(info: Any, prev_close: float) -> Any:
    """复牌结论的逐票佐证: 末根有效收盘须等于今日快照前收 (停牌期间前收不变).

    本地日线只更新了一部分时, 末根早于上一交易日的票未必是停牌 —— 也可能只是本票
    没下载到。前收对不上就改记陈旧 (未知放行 + 计数 + 参与降级判定), 不拿旧根下结论。
    复牌当日恰逢除权 (前收调整) 时同样改记陈旧, 属保守方向。
    """
    if not (isinstance(info, dict) and info.get("resumed") is True):
        return info
    last_close = info.get("last_close")
    if (
        isinstance(last_close, (int, float))
        and prev_close > 0
        and abs(float(last_close) - prev_close) <= 0.005 + _PX_EPS
    ):
        return info
    return _unknown_position(stale=True)


def fetch_position_batch(
    codes: list[str], today: _dt.date, xtdata: Any, *, data_fresh: bool = False
) -> dict[str, dict[str, Any]]:
    """限高闸位置两项 (⑤昨日涨停 / ⑥近 5 日累计涨幅) 的日线取数, 一次读取.

    走股票池日线唯一入口 ``intel.daily_market_data.read_daily_frames`` (多目录互补 +
    交易日按毫秒 time 归一 + 禁填充); 只对传入候选取数 (不发全市场请求), 窗口 = 今日前
    ``_GAIN5_DAYS*2+10`` 个自然日至今日前一天。取数异常**向上抛** (调用方记 degraded);
    单票缺数据/陈旧记未知。``data_fresh`` = 调用方已确认当日本地日线更新到上一交易日;
    本批任一只末根是上一交易日也算确认 (用于区分「整体陈旧」与「个别停牌无根」)。
    返回 {code: {"prev_limit_up", "gain_5d"(百分数), "stale", "missing", ...}}。
    """
    if not codes:
        return {}
    from my_trader_pkg.intel.daily_market_data import read_daily_frames
    from my_trader_pkg.market.trading_session import previous_trading_day

    start = (today - _dt.timedelta(days=_GAIN5_DAYS * 2 + 10)).strftime("%Y%m%d")
    end = (today - _dt.timedelta(days=1)).strftime("%Y%m%d")
    frames = read_daily_frames(
        xtdata,
        _DAILY_FIELDS,
        list(codes),
        period="1d",
        start_time=start,
        end_time=end,
        fill_data=False,
        raise_on_error=True,
    )
    prev_day = previous_trading_day(today)
    rows_by_code = {code: _frame_rows((frames or {}).get(code), code, today) for code in codes}
    fresh = data_fresh or any(rows and rows[-1][0] == prev_day for rows in rows_by_code.values())
    return {
        code: _position_from_rows(
            rows_by_code[code], code, _position_name(xtdata, code), prev_day, data_fresh=fresh
        )
        for code in codes
    }


def _cached_position_source(xtdata: Any, today: _dt.date) -> _PositionSource:
    """xtdata 位置取数的进程内缓存包装 (同日同源命中即不再读).

    取数失败时仍返回已缓存的子集 (已知「昨日涨停」的票不因别的票取数失败而放行),
    并报告本次失败; 失败批次不入缓存, 下一时点重试。缺数据/陈旧的票本次照常返回
    (按未知放行并计数), 但不入缓存 —— 本地数据之后补齐时下一时点即可判出。
    """
    day = today.isoformat()
    if _POSITION_CACHE["day"] != day or _POSITION_CACHE["source"] is not xtdata:
        _POSITION_CACHE.update(day=day, source=xtdata, data={}, fresh=False)
    cache: dict[str, dict[str, Any]] = _POSITION_CACHE["data"]

    def _fn(codes: list[str]) -> tuple[dict[str, Any], bool]:
        todo = [c for c in codes if c not in cache]
        fetched: dict[str, dict[str, Any]] = {}
        failed = False
        if todo:
            try:
                fetched = fetch_position_batch(
                    todo, today, xtdata, data_fresh=bool(_POSITION_CACHE["fresh"])
                )
            except Exception as e:  # 取数失败: 放行未知的 + degraded 留痕, 不打断扫描
                failed = True
                logger.warning("限高闸位置数据取数失败 (%d 只), 按未知放行: %r", len(todo), e)
        for code, info in fetched.items():
            # 缺数据/陈旧不缓存; 复牌结论也不缓存 —— 它还要经快照前收佐证 (在缓存之外做),
            # 佐证失败的票若入缓存, 数据补齐后也不会重读
            if info.get("stale") or info.get("missing") or info.get("resumed"):
                continue
            cache[code] = info
            _POSITION_CACHE["fresh"] = True  # 有一只末根是上一交易日 = 当日数据已更新
        out = {c: cache[c] for c in codes if c in cache}
        out.update({c: v for c, v in fetched.items() if c not in out})
        return out, failed

    return _fn


def _injected_position_source(
    position_fn: Callable[[list[str]], dict[str, dict[str, Any]]],
) -> _PositionSource:
    """注入的 position_fn 适配到内部协议: 抛异常或返回非 dict 都算本次取数失败."""

    def _fn(codes: list[str]) -> tuple[dict[str, Any], bool]:
        try:
            res: Any = position_fn(codes)
        except Exception as e:  # 同上: 不打断扫描
            logger.warning("限高闸位置数据取数失败 (%d 只), 按未知放行: %r", len(codes), e)
            return {}, True
        return (res, False) if isinstance(res, dict) else ({}, True)

    return _fn


def _norm_position(info: Any) -> tuple[bool | None, float | None, bool, bool]:
    """注入/取数结果规范化: 非 bool 的昨日涨停、非有限的涨幅一律记未知.

    返回 (昨日涨停, 累计涨幅, 是否陈旧, 是否缺数据); 拿不到该票结果 (取数失败) 算缺数据。
    """
    if not isinstance(info, dict):
        return None, None, False, True
    plu = info.get("prev_limit_up")
    gain = info.get("gain_5d")
    plu_out = plu if isinstance(plu, bool) else None
    gain_out: float | None = None
    if isinstance(gain, (int, float)) and not isinstance(gain, bool) and math.isfinite(gain):
        gain_out = float(gain)
    return plu_out, gain_out, info.get("stale") is True, info.get("missing") is True


def _over_height_cap(cfg: IntelConfig, r: dict[str, Any], name: str = "") -> bool:
    """① 涨幅上限: 涨幅超过所在档位上限即超限 (10% 档 / 20% 档分设).

    ``name`` 为空时档位只按代码段判 (零取数预筛用)。现行规则下档位只取决于代码段
    (主板 ST 自 2026-07-06 起同为 10%), 带不带名称判定一致。
    """
    ratio = _limit_ratio(r["code"], name)
    cap_pct = (
        cfg.ebb_height_pct_max_main if ratio <= _MAIN_RATIO_MAX else cfg.ebb_height_pct_max_wide
    )
    return float(r["pct"]) > cap_pct + _PCT_EPS


def _prescreen_over_cap(cfg: IntelConfig, r: dict[str, Any], today: _dt.date) -> bool:
    """① 的零取数预筛: 超限且**未贴涨停价**的行直接剔, 不做名称/ST/新股查询.

    贴涨停价的行不在此预筛 —— 它们可能是一字封死, 仍走原有硬排除记 ``yizi_locked``
    (未封死的随后在快照项里按 ``height_cap`` 剔)。早盘 3 秒节奏下超限行可达数百只,
    预筛把每个时点的同步详情查询从「每行 3 次」降到只查涨停板与未超限行。
    """
    if r["pct"] < cfg.ebb_stock_pct_min or not _over_height_cap(cfg, r):
        return False
    from my_trader_pkg.intel.board_series_common import is_limit_up_bar

    last = _safe_float(r.get("last"))
    prev = _safe_float(r.get("prev_close"))
    return not is_limit_up_bar(last, prev, r["code"], "", as_of=today)


def _snapshot_precheck(cfg: IntelConfig, r: dict[str, Any], today: _dt.date) -> str | None:
    """②③④ 的零取数前移: 未贴涨停价的行在名称/ST/新股查询之前按快照字段先判.

    贴涨停价的行返回 None —— 它们可能是一字封死, 仍先走原有硬排除记 ``yizi_locked``。
    低于涨幅下限的行也返回 None (由原有硬排除计 ``below_pct_min``)。名称为空时档位只按
    代码段判 (现行规则下与带名称一致)。
    """
    if r["pct"] < cfg.ebb_stock_pct_min:
        return None
    from my_trader_pkg.intel.board_series_common import is_limit_up_bar

    last = _safe_float(r.get("last"))
    prev = _safe_float(r.get("prev_close"))
    if prev <= 0 or last <= 0 or is_limit_up_bar(last, prev, r["code"], "", as_of=today):
        return None
    key, _ctx = _snapshot_height_check(cfg, r, "", today)
    return key if key in ("limit_touched", "gap_high", "below_open") else None


def _snapshot_height_check(
    cfg: IntelConfig, r: dict[str, Any], name: str, today: _dt.date
) -> tuple[str | None, dict[str, Any]]:
    """限高闸 ①②③④ (纯快照字段, 零 IO): 返回 (命中 key 或 None, 入池注记上下文).

    当日口径: 实时 full tick 的 ``open`` / ``tick.high`` 即当日开盘/最高; 1m 回放行带
    ``day_open`` / ``day_high`` (``_replay_day_open_high``), 改读它们 —— 单根 bar 的开/高
    不得冒充当日口径。字段缺失 (≤0/None) 的项不判、不剔, 记 ``intraday_unknown``。
    涨停价复用 ``board_series_common`` 的唯一口径 (``momentum_entry.limit_price``), 不自算。
    """
    from my_trader_pkg.intel.board_series_common import is_limit_up_bar, is_touched_limit

    code = r["code"]
    ratio = _limit_ratio(code, name)
    pct = float(r["pct"])
    last = _safe_float(r.get("last"))
    prev = _safe_float(r.get("prev_close"))
    ctx: dict[str, Any] = {
        "height_ratio": round(pct / (ratio * 100.0), 3) if ratio > 0 else None,
        "gap_pct": None,
        "intraday_unknown": False,
    }
    if _over_height_cap(cfg, r, name):  # 预筛漏下的 (贴涨停价但未封死) 在此按名称档位判
        return "height_cap", ctx
    if prev <= 0 or last <= 0:
        ctx["intraday_unknown"] = True
        return None, ctx
    if "day_open" in r:  # 1m 回放行: 当日口径
        open_px = _safe_float(r.get("day_open"))
        high = _safe_float(r.get("day_high"))
    else:
        open_px = _safe_float(r.get("open"))
        high = _safe_float((r.get("tick") or {}).get("high"))
    if high > 0:
        touched = is_touched_limit(high, prev, code, name, as_of=today)
        if touched and not is_limit_up_bar(last, prev, code, name, as_of=today):
            return "limit_touched", ctx
    else:
        ctx["intraday_unknown"] = True
    if open_px > 0:
        gap = (open_px / prev - 1.0) * 100.0
        ctx["gap_pct"] = round(gap, 2)
        if gap >= cfg.ebb_height_gap_pct_max - _PCT_EPS:
            return "gap_high", ctx
        if last < open_px - _PX_EPS:
            return "below_open", ctx
    else:
        ctx["intraday_unknown"] = True
    return None, ctx


#: 按比例判降级的最小样本: 少于此数时只有「全部失效」才降级 (单只停牌超窗等不误报)。
_DEGRADE_MIN_SAMPLE = 4


def _gap_degraded(gap: int, total: int) -> bool:
    """失效占比达到一半即降级; 样本不足 ``_DEGRADE_MIN_SAMPLE`` 时须全部失效."""
    if total <= 0 or gap <= 0:
        return False
    if total < _DEGRADE_MIN_SAMPLE:
        return gap >= total
    return gap * 2 >= total


def apply_height_gate(
    cfg: IntelConfig,
    ranked: list[dict[str, Any]],
    today: _dt.date,
    *,
    cap: int,
    xtdata: Any,
    position_fn: Callable[[list[str]], dict[str, dict[str, Any]]] | None,
    base_reject: Callable[[dict[str, Any]], tuple[str | None, str]],
    make_entry: Callable[[dict[str, Any], str], dict[str, Any]],
    entries: list[dict[str, Any]],
    excluded: dict[str, int],
) -> dict[str, Any]:
    """限高闸开启时的筛选主体: 就地填 ``entries`` / ``excluded``, 返回 ``height_gate`` 留痕块.

    判定顺序: ① 预筛 (超限且未贴涨停价) → ②③④ 前移 (未贴涨停价) → 现有硬排除
    (涨幅下限/名称/新股/一字) → ①~④ (贴涨停价未封死的行) → ⑤⑥。前两步零取数。
    计数口径: ``excluded`` 统计**已扫描**的行。位置数据按批取 (每批 3×cap 只幸存者),
    所以扫描会越过最后一只入池票至多一批 —— 这部分行的快照项排除照常计数, 批内因名额
    已满未走到 ⑤⑥ 的幸存者不计入任何项 (与无闸版本「够 cap 即停扫」的口径不同)。
    降级: 一批里缺数据或陈旧的达到一半, 或入池成员里位置数据失效的达到一半 (样本少于
    ``_DEGRADE_MIN_SAMPLE`` 时须全部失效), 或取数异常。
    """
    for key in HEIGHT_GATE_KEYS:
        excluded[key] = 0
    source: _PositionSource | None = None
    if position_fn is not None:
        source = _injected_position_source(position_fn)
    elif xtdata is not None:
        source = _cached_position_source(xtdata, today)
    skipped_items: list[dict[str, str]] = []
    if source is None:
        skipped_items = [
            {"item": "prev_limit_up", "reason": "no_position_source"},
            {"item": "gain_5d_high", "reason": "no_position_source"},
        ]
    replay_basis = bool(ranked) and "day_open" in ranked[0]
    position_unknown = 0
    position_stale = 0
    position_missing = 0
    position_resumed = 0
    intraday_unknown = 0
    degraded = False
    gain_max = cfg.ebb_height_gain5d_pct_max
    batch_n = max(1, cap * _POSITION_BATCH_FACTOR)
    rows = iter(ranked)
    exhausted = False
    while len(entries) < cap and not exhausted:
        batch: list[tuple[dict[str, Any], str, dict[str, Any]]] = []
        while len(batch) < batch_n:
            r = next(rows, None)
            if r is None:
                exhausted = True
                break
            if _prescreen_over_cap(cfg, r, today):
                excluded["height_cap"] += 1
                continue
            pre = _snapshot_precheck(cfg, r, today)
            if pre is not None:
                excluded[pre] += 1
                continue
            reason, name = base_reject(r)
            ctx: dict[str, Any] = {}
            if reason is None:
                reason, ctx = _snapshot_height_check(cfg, r, name, today)
            if reason is not None:
                excluded[reason] += 1
                continue
            batch.append((r, name, ctx))
        if not batch:
            break
        positions: dict[str, Any] = {}
        if source is not None:
            positions, failed = source([r["code"] for r, _n, _c in batch])
            degraded = degraded or failed
        batch_gap = 0
        for r, name, ctx in batch:
            info = (
                _corroborate_resumed(positions.get(r["code"]), _safe_float(r.get("prev_close")))
                if source is not None
                else {}
            )
            plu, gain, stale, missing = _norm_position(info)
            batch_gap += int(stale or missing)
            if len(entries) >= cap:
                continue
            if plu is True:
                excluded["prev_limit_up"] += 1
                continue
            if gain is not None and gain >= gain_max - _PCT_EPS:
                excluded["gain_5d_high"] += 1
                continue
            if source is not None and (plu is None or gain is None):
                position_unknown += 1
            position_stale += int(stale)
            position_missing += int(source is not None and missing)
            position_resumed += int(isinstance(info, dict) and info.get("resumed") is True)
            if ctx["intraday_unknown"]:
                intraday_unknown += 1
            entry = make_entry(r, name)
            entry.update(
                height_ratio=ctx["height_ratio"],
                gap_pct=ctx["gap_pct"],
                gain_5d=round(gain, 2) if gain is not None else None,
                prev_limit_up=plu,
            )
            entries.append(entry)
        # 一批里缺数据或陈旧的达到一半 = 位置两项实际失效 → 降级留痕
        if source is not None and _gap_degraded(batch_gap, len(batch)):
            degraded = True
    # 入池成员里位置数据失效的达到一半 (排名靠前的恰好失效时, 按批判可能漏报)
    if entries and _gap_degraded(position_stale + position_missing, len(entries)):
        degraded = True
    return {
        "enabled": True,
        "pct_max_main": cfg.ebb_height_pct_max_main,
        "pct_max_wide": cfg.ebb_height_pct_max_wide,
        "gap_pct_max": cfg.ebb_height_gap_pct_max,
        "gain5d_pct_max": gain_max,
        # 当日开盘/最高的来源: 实时 full tick 字段, 或 1m 回放的 09:30 根 open + 窗口内最高
        "intraday_basis": "1m_replay_day_open_high" if replay_basis else "full_tick_snapshot",
        # 入池成员里位置数据未知而放行的只数; 其中日线陈旧 (末根早于上一交易日且当日数据
        # 未确认更新) 的只数、缺数据/坏根 (含取数失败) 的只数; 另计按停牌复牌判定的只数
        "position_unknown": position_unknown,
        "position_stale": position_stale,
        "position_missing": position_missing,
        "position_resumed": position_resumed,
        "intraday_unknown": intraday_unknown,
        "skipped_items": skipped_items,
        "degraded": degraded,
    }


#: 并入 ``degraded_sources`` 的来源名 (心跳 / 池页 / 逐分钟报告可见)。
DEGRADED_SOURCE = "height_gate"


def with_gate_degraded(result: dict[str, Any], sources: Any) -> list[str]:
    """``sources`` 列表副本; 本池限高闸降级时追加 ``height_gate`` (去重)."""
    out = [str(x) for x in (sources or [])]
    gate = result.get("height_gate")
    if isinstance(gate, dict) and gate.get("degraded") is True and DEGRADED_SOURCE not in out:
        out.append(DEGRADED_SOURCE)
    return out


__all__ = [
    "DEGRADED_SOURCE",
    "HEIGHT_GATE_KEYS",
    "apply_height_gate",
    "fetch_position_batch",
    "memoized_detail_fns",
    "reset_position_cache",
    "with_gate_degraded",
]
