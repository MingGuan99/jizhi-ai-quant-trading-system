"""大盘方向闸记录 (CANSLIM M, SPEC 20260908 §9.3) —— 只记录不控制仓位.

§9.3: FTD 升势确立日 (指数底部反弹第 4 天起单日 ≥1.5% 且放量) → 允许开新仓;
4-5 周内累积 4-5 个派发日 (放量下跌 ≤-0.2%) → 转入防守 (总仓位 ×0.5, 停开
新仓)。P1-P3 期只记录标定、P5 生效 —— 本模块实现「记录」半边 (§12 任务裁决:
不做仓位控制): mt_validate 周批落 mt_market_gate_YYYYMMDD.json, mt_core 月批
把状态附在产物 meta 供人工审阅, 均不据此自动调仓。

数据口径: 指数 = 沪深300 (000300.SH) 1d 收盘; 量能经 xtquant 尽力获取,
不可得 → volumes=None 诚实降级 (FTD/派发日的「放量」条件无法确认, 只记
价格条件候选, confirmed=False, 不产出防守结论).
"""

from __future__ import annotations

import datetime as _dt
import json
import logging
from typing import Any

from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.common.tz_utils import as_cn as _project_as_cn
from my_trader_pkg.intel.daily_market_data import read_daily_frames
from my_trader_pkg.intel.mt.pools import payload_hash
from my_trader_pkg.intel.source_registry import business_day

logger = logging.getLogger("intel.mt.market_gate")

_INDEX_SYM = "000300.SH"
# 指数序列不足的失败形态 (不产结论; 同日重跑不得覆盖已有有效记录)
_INSUFFICIENT = "insufficient_data"
# §9.3 阈值 (标定域初值 §10.3)
_FTD_GAIN_PCT = 1.5
_FTD_MIN_RALLY_DAY = 4
_DIST_LOSS_PCT = -0.2
_DIST_WINDOW = 25  # 4-5 周 (交易日近似)
_DIST_DEFENSIVE_N = 4
_BOTTOM_WINDOW = 20  # 底部 = 近 20 交易日最低收盘


def compute_market_gate(
    closes: list[float],
    *,
    volumes: list[float] | None = None,
    ftd_gain_pct: float = _FTD_GAIN_PCT,
    ftd_min_rally_day: int = _FTD_MIN_RALLY_DAY,
    dist_loss_pct: float = _DIST_LOSS_PCT,
    dist_window: int = _DIST_WINDOW,
    dist_defensive_n: int = _DIST_DEFENSIVE_N,
    bottom_window: int = _BOTTOM_WINDOW,
) -> dict[str, Any]:
    """大盘方向闸状态机 (确定性纯函数): 逐日扫描 FTD/派发日, 输出当前状态.

    状态机: none → (FTD 确认) uptrend → (窗口内派发日 ≥4) defensive; defensive
    后再次 FTD 重新确立升势. volumes 缺失 → 放量条件无法确认: 只记价格条件
    候选 (confirmed=False), 防守结论不产出 (诚实降级, §9.3 放量口径).
    """
    n = len(closes)
    if n < max(bottom_window, dist_window) + 2:
        return {
            "state": _INSUFFICIENT,
            "defensive": False,
            "volume_available": volumes is not None and len(volumes) == n,
            "ftd_events": [],
            "distribution_days_window": dist_window,
            "distribution_days_confirmed": 0,
            "distribution_candidates_price_only": 0,
            "note": f"指数序列不足 {max(bottom_window, dist_window) + 2} 根, 不记录",
        }
    has_vol = volumes is not None and len(volumes) >= n
    # 显式 None 守卫替代布尔传播 (volumes 可为 None, has_vol 不携带静态收窄);
    # vols 注解为 list[float] | list[None] (invariance 下两分支互不相容)
    if volumes is not None and len(volumes) >= n:
        vols: list[float] | list[None] = volumes[-n:]  # 与 closes 末对齐
    else:
        vols = [None] * n
    pcts: list[float] = []
    for i in range(1, n):
        prev = closes[i - 1]
        pcts.append((closes[i] / prev - 1.0) * 100.0 if prev > 0 else 0.0)
    pcts.insert(0, 0.0)

    state = "none"
    ftd_events: list[dict[str, Any]] = []
    dist_days: list[int] = []  # 确认的派发日下标
    for i in range(n):
        # 底部: 近 bottom_window 交易日最低收盘; 反弹第 n 天 = 距底部收盘日数
        lo = max(0, i - bottom_window + 1)
        window = closes[lo : i + 1]
        bottom_idx = lo + min(range(len(window)), key=lambda j: window[j])
        rally_day = i - bottom_idx
        # 局部取值收窄: 下标访问的 None 守卫需要具名变量 (布尔链不携带收窄)
        v_cur = vols[i]
        v_prev = vols[i - 1]
        vol_up = v_cur is not None and v_prev is not None and v_cur > v_prev
        is_ftd = pcts[i] >= ftd_gain_pct and rally_day >= ftd_min_rally_day
        if is_ftd:
            ftd_events.append(
                {
                    "index": i,
                    "pct": round(pcts[i], 4),
                    "rally_day": rally_day,
                    "volume_confirmed": bool(vol_up),
                }
            )
            # 无量能时 FTD 只能记为价格候选, 不切换状态 (§9.3 放量口径)
            if has_vol and vol_up:
                # FTD 确立新升势 → 派发日计数重置, 但**只在状态真正转入** uptrend 时
                # 重置 (docstring §9.3「defensive 后再次 FTD 重新确立升势」). 已在
                # uptrend 内的放量上涨日只是升势中继, 不是「再次确立」: 原实现在每个
                # FTD 形态 bar 都 clear(), 而 rally_day 由滚动 20 日最低收盘量得、恒 ≤19,
                # 升势中任意 +1.5% 放量日都会命中 → 窗口内 4 个派发日被中继日清零 →
                # defensive 永不成立 → §8.3 弱市档 (-5%) 永不生效 (AUD-20261207-mt-pool-audit/MT-02)。
                if state != "uptrend":
                    dist_days.clear()
                state = "uptrend"
        if pcts[i] <= dist_loss_pct and has_vol and vol_up:
            dist_days.append(i)
        window_start = max(0, i - dist_window + 1)
        confirmed_n = sum(1 for d in dist_days if d >= window_start)
        if confirmed_n >= dist_defensive_n:
            state = "defensive"
    return {
        "state": state,
        "defensive": state == "defensive",
        "volume_available": has_vol,
        "ftd_events": ftd_events[-8:],
        "distribution_days_window": dist_window,
        "distribution_days_confirmed": confirmed_n if dist_days else 0,
        "distribution_candidates_price_only": (
            sum(1 for i in range(n) if pcts[i] <= dist_loss_pct) - len(dist_days)
            if not has_vol
            else 0
        ),
        "note": (
            ""
            if has_vol
            else "量能缺失, 放量条件未确认: FTD/派发日仅记价格候选, 不产结论 (§9.3 诚实降级)"
        ),
    }


def _default_index_bars(*, as_of: _dt.date | None = None) -> dict[str, Any]:
    """沪深300 1d 收盘+量能默认装载 (尽力而为): 收盘走 lt.factors 权威装载
    (000300.SH), 量能经 xtquant 直取 volume 列, 失败 → volumes=None (诚实).

    **量价对齐闸 (2026-09-12, #5058 回归修复)**: 收盘走装载器 (会截掉首尾非
    有限段)、量能走独立取数 —— 两侧截断行为可能不同。原实现用
    ``vols[-len(closes):]`` 按长度切片, 在收盘被截尾 k 根时会把量能**错配
    k 根** (closes[i] ↔ vols[i] 不同日) → 放量判定翻转 → FTD/派发日状态可
    翻转 (全局档位, 直接牵动 §8.3 弱市档止损)。修法双管齐下: ① 量能改用与
    收盘**同一窗口** (start_time = anchor - PRICE_LOOKBACK_DAYS) 使两侧候选
    区间一致; ② 长度仍不等 (装载器截断) → 诚实降级 volumes=None (无放量确认、
    不产防守结论), 禁止按长度切片错配。
    """
    from my_trader_pkg.intel.lt.factors import PRICE_LOOKBACK_DAYS, load_price_series_meta

    anchor = business_day(as_of)
    info = (load_price_series_meta([_INDEX_SYM], as_of=anchor) or {}).get("000300") or {}
    closes: list[float] = list(info.get("closes") or [])
    last_date = str(info.get("last_date") or "")
    # 指数陈旧闸 (2026-09-13 实证): 000300.SH 原不在 market_data_sync._INDEX_SYMBOLS
    # → 本批从不下载它 → 本地只靠终端自录而**滞后 12 个交易日**（同时点清单内三只
    # 指数均当日）→ 旧实现读到陈旧收盘 → FTD/派发日状态由旧数据决定 → §8.3 弱市档
    # (-5% vs -8%) 档位失真。治本 = 该码已纳入下载清单（本 PR 同批）+ 钉子
    # test_all_consumed_index_symbols_are_downloaded；本闸为纵深防御: 末根**真实**
    # 日期 (load_price_series_meta + fill_data=False, 不被合成尾污染) < 前一交易日
    # = 陈旧 ≥2 交易日 → 诚实降级 (closes 置空 → compute_market_gate 返回
    # insufficient_data, 不产防守结论)。判据缺失/日历不可用 → 不降级(不误伤)。
    if closes and last_date:
        prev = ""
        try:
            from my_trader_pkg.market.trading_session import previous_trading_day

            prev = previous_trading_day(anchor).strftime("%Y%m%d")
        except Exception:  # 日历不可用 → 不判陈旧 (诚实: 不因判据缺失而误降级)
            prev = ""
        if prev and last_date < prev:
            logger.warning(
                "大盘闸指数 %s 末根 %s 陈旧 (anchor=%s, 前一交易日=%s) → 按数据不足降级 "
                "(防 FTD/派发日与弱市档档位失真)",
                _INDEX_SYM,
                last_date,
                anchor.isoformat(),
                prev,
            )
            return {"closes": [], "volumes": None}
    volumes: list[float] | None = None
    try:
        from xtquant import xtdata

        start = (anchor - _dt.timedelta(days=PRICE_LOOKBACK_DAYS)).strftime("%Y%m%d")
        raw = read_daily_frames(
            xtdata,
            [],
            [_INDEX_SYM],
            period="1d",
            start_time=start,
            end_time=anchor.strftime("%Y%m%d"),
            fill_data=False,
        )
        df = (raw or {}).get(_INDEX_SYM)
        if df is not None and len(df):
            # vols 注解为可选 (循环内遇缺量置 None, 对齐外层 volumes 语义);
            # 追加走独立强类型列表, 防 mypy 循环 join 把 None 传播进 append
            vols_list: list[float] = []
            vols: list[float] | None = vols_list
            for r in df.itertuples():
                v = getattr(r, "volume", None)
                if v is None:
                    vols = None
                    break
                vols_list.append(float(v))
            if vols is not None and len(vols) != len(closes):
                logger.warning(
                    "大盘闸量价长度不等 (vols=%d, closes=%d) → 按量能缺失降级 "
                    "(防日期错配致 FTD/派发日翻转)",
                    len(vols),
                    len(closes),
                )
                vols = None
            volumes = vols
    except Exception as e:
        logger.debug("大盘闸量能取数失败 (按缺失): %r", e)
    return {"closes": closes, "volumes": volumes}


def load_market_gate_state(
    cfg: Any,
    *,
    index_bars: dict[str, Any] | None = None,
    as_of: _dt.date | None = None,
) -> dict[str, Any]:
    """大盘方向闸当前状态: index_bars 注入 ({closes, volumes}) 优先 (测试),
    否则默认装载 (收盘 + 尽力量能) → compute_market_gate."""
    bars = index_bars if index_bars is not None else _default_index_bars(as_of=as_of)
    return compute_market_gate(list(bars.get("closes") or []), volumes=bars.get("volumes"))


def record_market_gate(
    cfg: Any,
    biz_date: _dt.date,
    *,
    index_bars: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """周批记录落盘: mt_dir/validation/mt_market_gate_YYYYMMDD.json (含
    payload_hash). 返回 {path, state}. 只记录不控制仓位 (§9.3).

    LM-10 (股票池审计 20261124): 原实现同日重跑**无条件覆盖** —— 重跑恰逢指数取数
    失败 (``insufficient_data``) 会把早先已落盘的有效记录抹成失败形态 (数据源失败
    ≠ 结论, ``pool_write_retract_guard``)。现: 同日已有有效记录而本轮是失败形态
    → 保留原记录并返回原状态 (``kept_existing=True``); 载荷哈希未变 → 不重写。
    """
    state = load_market_gate_state(cfg, index_bars=index_bars, as_of=biz_date)
    vdir = cfg.mt_dir / "validation"
    vdir.mkdir(parents=True, exist_ok=True)
    path = vdir / f"mt_market_gate_{biz_date.strftime('%Y%m%d')}.json"
    try:
        existing = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        existing = None
    old_state = existing.get("market_gate") if isinstance(existing, dict) else None
    if isinstance(old_state, dict) and old_state.get("state") not in (None, _INSUFFICIENT):
        # 失败形态 = 取数不足, 或「旧记录有量能、本轮量能缺失」(AUD-20261207-mt-pool-audit/MT-07
        # 裁决 A)。量能缺失时 compute_market_gate 自述「不产结论」却仍返回 none/uptrend;
        # 原守卫只认 insufficient_data, 于是同日已落盘的 defensive 被降级写成 none ——
        # 失败形态不得覆盖既有结论 (pool_write_retract_guard 同族)。
        if state.get("state") == _INSUFFICIENT:
            logger.warning("大盘闸本轮取数不足, 保留同日已有有效记录不覆盖: %s", path)
            return {
                "path": path,
                "state": old_state,
                "kept_existing": True,
                "kept_reason": "insufficient_data",
            }
        if old_state.get("volume_available") and not state.get("volume_available"):
            logger.warning("大盘闸本轮量能缺失, 保留同日已有带量能记录不覆盖: %s", path)
            return {
                "path": path,
                "state": old_state,
                "kept_existing": True,
                "kept_reason": "volume_missing",
            }
        if existing.get("payload_hash") == payload_hash([state]):
            return {
                "path": path,
                "state": state,
                "kept_existing": True,
                "kept_reason": "unchanged",
            }
    record = {
        "date": biz_date.isoformat(),
        "generated_at": _project_as_cn(_dt.datetime.now(tz=_dt.UTC)).isoformat(),
        "meta": {
            "engine": "mt.market_gate",
            "index": _INDEX_SYM,
            "record_only": True,  # §9.3: P1-P3 只记录标定, 不做仓位控制
        },
        "payload_hash": payload_hash([state]),
        "market_gate": state,
    }
    atomic_write_json(path, record)
    return {"path": path, "state": state}


__all__ = ["compute_market_gate", "load_market_gate_state", "record_market_gate"]
