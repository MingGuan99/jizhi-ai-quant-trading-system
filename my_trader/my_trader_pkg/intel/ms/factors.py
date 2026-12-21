"""中短线池因子提取 (SPEC 20260909 §5.3/§6.1, P2 双引擎模型数据面).

引擎 B 趋势加速因子 (纯行情可算, 高可信度出处, §3.3): 短窗动量 (20/60 日) /
RPS 60/120/250 全市场横截面分位 / 距 52 周高点回撤 / 均线多头 (5>10>20>60) /
放量突破量比 (§5.3 引擎 B: 量比 ≥2). 引擎 A 连板型同用同一套动量/均线因子
(连板龙头亦有强短窗动量, §6.1 趋势动量维两路径同口径), 差异仅在 §6.2 权重
覆盖, 不在因子层.

复用权威单实现 (禁另写同语义双实现):
- 横截面分位 (cross_section_pctile) / 距 52 周高点回撤 (dd_52w_pct) /
  12 个月新高 (new_high_12m) 复用 ``mt.factors``;
- 1d 收盘系加载复用 ``lt.factors.load_price_series`` (带后缀合约码取数,
  返回裸码键); 成交量系本模块另立 loader (lt/mt 无成交量口径, 非双实现).

诚实降级: 序列不足 / 非有限值 / 取数失败 → None 或该 code 缺席 (评分侧记
missing), 禁止编造; 单票异常不炸全批.
"""

from __future__ import annotations

import datetime as _dt
import logging
import math
from typing import Any

from my_trader_pkg.intel.source_registry import business_day
from my_trader_pkg.intel.mt.factors import (
    cross_section_pctile,
    dd_52w_pct,
    new_high_12m,
)

from my_trader_pkg.intel.daily_market_data import read_daily_frames

logger = logging.getLogger("intel.ms.factors")

# 短窗动量 / RPS 窗口 (1d 交易日口径; SPEC §5.3 引擎 B)
_MOM_WINDOWS = (20, 60)
_RPS_WINDOWS = (60, 120, 250)
# 均线多头窗口 (§5.3: 5>10>20>60)
_MA_SHORT, _MA_MID, _MA_LONG, _MA_EXTRA = 5, 10, 20, 60
# 量比窗口 (§5.3: 量比 = 今量 / 前 5 日均量, 突破 ≥2)
_VOL_REF_DAYS = 5
_MIN_BARS_FOR_VOL = 21  # 量比需 前 5 日均量 + 当日, 留足余量


def momentum_n(closes: list[float], n: int) -> float | None:
    """n 日动量 (原始收益, 小数; §5.3: 20/60 日动量): closes[-1] / closes[-1-n] − 1.

    序列 < n+1 或端点含非有限值 / 非正收盘 (停牌占位 0、脏负值) → None (诚实,
    不把 -100% 伪动量带入横截面). 全市场分位由 cross_section_pctile
    统一处理, 本函数只给原始值.
    """
    if len(closes) < n + 1:
        return None
    ref = closes[-(n + 1)]
    price = closes[-1]
    if not (math.isfinite(ref) and math.isfinite(price)) or ref <= 0 or price <= 0:
        return None
    return round(price / ref - 1.0, 4)


def momentum_pctiles(closes_map: dict[str, list[float]], n: int) -> dict[str, float]:
    """n 日动量全市场横截面分位 (0-100; §6.1 20/60 日动量分位口径).

    = momentum_n 原始值的截面分位 (复用 mt.factors.cross_section_pctile);
    序列不足的 code 由 momentum_n 返回 None, 此处剔除.
    """
    raw: dict[str, float] = {}
    for code, closes in closes_map.items():
        v = momentum_n(closes, n)
        if v is not None:
            raw[code] = v
    return cross_section_pctile(raw)


def rps_n(codes: list[str], closes_map: dict[str, list[float]], n: int) -> dict[str, float]:
    """n 日 RPS (欧奈尔相对强度, 0-100; §5.3: RPS60/120/250).

    = closes[-1] / closes[-1-n] − 1 的全市场截面分位; 序列不足 → 该 code
    缺席 (诚实, 不补 0). ≤87/≥85 等阈值由 scoring 侧落地.
    """
    rets: dict[str, float] = {}
    for code in codes:
        v = momentum_n(closes_map.get(code) or [], n)
        if v is not None:
            rets[code] = v
    return cross_section_pctile(rets)


def ma_bull_4(closes: list[float]) -> bool | None:
    """均线多头排列 (5>10>20>60, §5.3 引擎 B / §6.2 trend_surge 判型条件).

    序列 < 61 → None (诚实); 任一均线含非有限值 → None. 收盘价 > MA5 亦为
    多头结构的一部分 (简化口径: 只判均线递次大小, 不额外判价上穿).
    """
    if len(closes) < _MA_EXTRA + 1:
        return None
    window = closes[-(_MA_EXTRA + 1) :]
    if any(not math.isfinite(c) or c <= 0 for c in window):
        return None
    ma5 = sum(closes[-_MA_SHORT:]) / _MA_SHORT
    ma10 = sum(closes[-_MA_MID:]) / _MA_MID
    ma20 = sum(closes[-_MA_LONG:]) / _MA_LONG
    ma60 = sum(closes[-_MA_EXTRA:]) / _MA_EXTRA
    return ma5 > ma10 > ma20 > ma60


def volume_ratio(volumes: list[float]) -> float | None:
    """放量量比 (§5.3: 量比 = 今量 / 前 5 日均量, 突破 ≥2 满档).

    序列 < _MIN_BARS_FOR_VOL 或前 5 日均量为 0 / 非有限 → None (诚实).
    """
    if len(volumes) < _MIN_BARS_FOR_VOL:
        return None
    today = volumes[-1]
    refs = volumes[-(_VOL_REF_DAYS + 1) : -1]
    if any(not math.isfinite(v) or v < 0 for v in (today, *refs)):
        return None
    avg = sum(refs) / _VOL_REF_DAYS
    if not math.isfinite(avg) or avg <= 0:
        return None
    return round(today / avg, 4)


def load_volume_series(
    codes: list[str],
    *,
    lookback_days: int = 1100,
    as_of: _dt.date | None = None,
) -> dict[str, list[float]]:
    """1d 成交量序列 (时间升序) → {code: [volume,...]}.

    与 ``lt.factors.load_price_series`` 同取数形态 (带后缀合约码, 裸码键),
    仅列不同 (volume vs close); 取数失败/空/非有限 → 该 code 缺席 (诚实).
    lt/mt 无成交量口径, 本 loader 非双实现 (域不同)。

    **有效段锚定 (2026-09-12 收敛)**: 取数用 ``fill_data=False``, 且有效段以
    **同帧 close 列为锚** (``lt.factors.finite_span`` 唯一权威) —— 实测 xtquant
    对 close 补 NaN (头部)、对 volume/amount 补字符串 ``'0'`` (有限值, 旧
    「任一非有限即丢」恒不触发), 故两列各自定界会得到**不同基址** (实测
    187/4176 只长度不一致, 155 种组合)。锚定后: 与 closes 同基同长、批内补零
    不计入 (``_MIN_BARS_FOR_VOL`` 闸不再被补零击穿)、单票回退路径同形
    (单票帧本就无填充)。无 close 列 → 退化为按 volume 自身定界 (诚实保底)。
    """
    from my_trader_pkg.intel.lt.factors import finite_span

    out: dict[str, list[float]] = {}
    if not codes:
        return out
    try:
        from xtquant import xtdata
    except Exception as e:
        logger.warning("xtquant 不可用, 成交量因子全缺失: %s", e)
        return out
    anchor = business_day(as_of)
    start = (anchor - _dt.timedelta(days=lookback_days)).strftime("%Y%m%d")
    end = anchor.strftime("%Y%m%d")
    batch_size = 100
    for i in range(0, len(codes), batch_size):
        batch = codes[i : i + batch_size]

        def _merge(raw: Any) -> None:
            for sym, frame in (raw or {}).items():
                if frame is None or len(frame) == 0 or "volume" not in frame:
                    continue
                try:
                    vols = [float(x) for x in frame["volume"].tolist()]
                except (KeyError, TypeError, ValueError) as e:
                    logger.debug("成交量帧解析失败, 跳过 %s: %r", sym, e)
                    continue
                if not vols:
                    continue
                # 有效段锚定: close 列同帧 (与 closes 装载器同基), 缺失/长度不等
                # → 退化为 volume 自身定界 (诚实保底, 不静默错配)
                anchors: list[float] | None = None
                if "close" in frame:
                    try:
                        anchors = [float(x) for x in frame["close"].tolist()]
                    except (KeyError, TypeError, ValueError):
                        anchors = None
                if anchors is not None and len(anchors) == len(vols):
                    lo, hi = finite_span(anchors)
                else:
                    lo, hi = finite_span(vols)
                vols = vols[lo:hi]
                if not vols or not all(math.isfinite(v) for v in vols):
                    continue
                out[str(sym).split(".")[0]] = vols

        try:
            raw = read_daily_frames(
                xtdata, [], batch, period="1d", start_time=start, end_time=end, fill_data=False
            )
            _merge(raw)
        except Exception as e:
            logger.warning(
                "1d 成交量批量读取失败 (%s), 逐只回退重试 %d 只", str(e)[:80], len(batch)
            )
            for sym in batch:
                try:
                    _merge(
                        read_daily_frames(
                            xtdata,
                            [],
                            [sym],
                            period="1d",
                            start_time=start,
                            end_time=end,
                            fill_data=False,
                        )
                    )
                except Exception as e2:
                    logger.warning("成交量单只回退失败 %s: %s", sym, str(e2)[:80])
    return out


__all__ = [
    "cross_section_pctile",
    "dd_52w_pct",
    "load_volume_series",
    "ma_bull_4",
    "momentum_n",
    "momentum_pctiles",
    "new_high_12m",
    "rps_n",
    "volume_ratio",
]
