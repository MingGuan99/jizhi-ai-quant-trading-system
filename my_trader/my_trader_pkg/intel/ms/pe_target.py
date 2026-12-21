"""ms 趋势型 PE 目标 (SPEC 20260909 §6.3, 2026-09-11 P4 接线).

用户裁决 (2026-09-11):
- **行业可比 PE 中枢** = QMT 申万一级行业 (``SW1*`` 板块, ``get_stock_list_in_sector``
  反查) 成分 PE_TTM 中位数 —— 替换「无权威行业源」时期的代理口径;
- **PE 口径 = TTM 滚动四季**: TTM EPS = 当期累计 EPS + 上年年报 EPS −
  上年同期累计 EPS (每股口径直加; 股本变动存在近似偏差, 诚实标注);
  年报期 (MMDD=1231) 本身即 TTM;
- PE_up = min(行业中枢 × 动量溢价系数 1.15, 自身 3 年 PE_TTM 分位 75%);
- PE_bear = 自身 3 年 PE_TTM 分位 10% (替换原「当前 PE × 0.5」机械代理).

PIT 纪律: 财务行按披露日 (``ann_time``) 生效 (``lt.factors.load_financial_history``
已在装载侧拦截未来披露); 逐 bar PE 分位用「该 bar 日已披露的最新 TTM EPS」,
不拿未来财报回填历史估值.

纯函数为主 (输入显式注入, 测试友好); 行情/板块取数集中在装载函数.
"""

from __future__ import annotations

import datetime as _dt
import logging
import math
from typing import Any

from my_trader_pkg.common.stats import quantile_nearest_rank

from my_trader_pkg.intel.daily_market_data import read_daily_frames
from my_trader_pkg.intel.fin_ttm import ttm_series

logger = logging.getLogger("intel.ms.pe_target")

# 自身 PE 分位所需最少有效 bar 数 (样本不足 → None 诚实降级, 不编造分位)
_MIN_PE_BARS = 60
# 行业中枢所需最少成分数 (组内样本过少 → None, 中位数不稳)
_MIN_INDUSTRY_MEMBERS = 5
# SW1 板块名前缀 (申万一级行业; 排除「加权」指数类板块)
_SW1_PREFIX = "SW1"
_SW1_EXCLUDE_SUFFIX = "加权"


def _eps_of(row: dict[str, Any]) -> float | None:
    eps = row.get("eps")
    if isinstance(eps, bool) or not isinstance(eps, (int, float)):
        return None
    if not math.isfinite(eps) or eps == 0:
        return None
    return float(eps)


def ttm_eps_series(rows: list[dict[str, Any]]) -> list[tuple[str, float | None]]:
    """最新可计算期的 TTM EPS → [(生效披露日, eps_ttm)] (按披露日升序).

    滚动四季推算 (裁决口径): 非年报期 = 当期累计 EPS + 上年年报 EPS −
    上年同期累计 EPS; 年报期 (timetag MMDD=1231) = 当期 EPS。按各披露日当时
    可见的版本取值，推不动的报告期跳过。修订后无可计算期时，该日记为 None。
    算法体收敛 ``intel.fin_ttm.ttm_series`` (股票池审计 20261124 LM-03:
    lt 估值/质量维同口径消费, 禁止同语义双实现); 本函数只保留 EPS 取值口径
    (零与非有限值视为缺失)。
    """
    return ttm_series(rows, _eps_of)


def ttm_eps_asof(rows: list[dict[str, Any]], as_of: str) -> float | None:
    """``as_of`` (YYYYMMDD) 当日已披露的最新 TTM EPS (PIT: 披露日生效)."""
    latest: float | None = None
    for ann, eps_ttm in ttm_eps_series(rows):
        if ann <= as_of:
            latest = eps_ttm
        else:
            break
    return latest


def own_pe_percentiles(
    closes: list[float],
    dates: list[_dt.date],
    rows: list[dict[str, Any]],
    *,
    quantiles: tuple[float, ...] = (0.10, 0.75),
) -> dict[str, float | None]:
    """自身 PE_TTM 分位 (3 年窗口内逐 bar).

    逐 bar: PE = close / 「该 bar 日已披露的最新 TTM EPS」; TTM EPS ≤ 0
    (亏损或推不出) 的 bar 剔除 (负 PE 无估值语义). 有效样本 < ``_MIN_PE_BARS``
    → 全部分位 None (诚实降级). 返回 {f"p{int(q*100)}": value}.
    """

    # 分位口径 = 最近秩 (取 3 年窗口内实际观测到的 PE 水平, 估值锚点语义) ——
    # 算法体收敛 common/stats.quantile_nearest_rank (RD-607 对拍裁决: 与
    # validate_metrics 的线性插值口径分叉且消费方语义确需两种, 改名区分不合并);
    # round(…, 4) 展示精度契约留在本调用侧。
    series = ttm_eps_series(rows)
    if not series or not closes:
        return {f"p{int(q * 100)}": None for q in quantiles}
    pes: list[float] = []
    cursor = 0  # series 指针: 已披露的最后一期
    eps_now: float | None = None
    for close, day in zip(closes, dates, strict=True):
        stamp = day.strftime("%Y%m%d")
        while cursor < len(series) and series[cursor][0] <= stamp:
            eps_now = series[cursor][1]
            cursor += 1
        if eps_now is None or eps_now <= 0 or not (math.isfinite(close) and close > 0):
            continue
        pes.append(close / eps_now)
    if len(pes) < _MIN_PE_BARS:
        return {f"p{int(q * 100)}": None for q in quantiles}
    # 此处 pes 必非空 (>= _MIN_PE_BARS), round 无 None 风险 (与原实现同依赖)
    out: dict[str, float | None] = {}
    for q in quantiles:
        val = quantile_nearest_rank(pes, q)
        # pes 非空 ⇒ 分位值必非 None; 显式收窄供类型检查 (运行时行为与原式一致)
        assert val is not None
        out[f"p{int(q * 100)}"] = round(val, 4)
    return out


def load_sw1_industry_map(codes: list[str]) -> dict[str, str]:
    """QMT 申万一级行业反查 → {裸码: 行业名} (85 个 SW1 板块).

    板块成员为低频静态数据, 批内实取即 PIT; 取数失败/无板块 → {} (诚实空,
    调用方行业中枢降级). 板块名如 ``SW1电子``; 去重归属冲突 (理论不存在,
    一股一业) 取首命中.
    """
    if not codes:
        return {}
    try:
        from xtquant import xtdata

        sectors = [
            n
            for n in xtdata.get_sector_list()
            if n.startswith(_SW1_PREFIX) and not n.endswith(_SW1_EXCLUDE_SUFFIX)
        ]
    except Exception as e:
        logger.warning("SW1 行业板块清单获取失败, 行业中枢降级: %s", str(e)[:120])
        return {}
    wanted = {str(c).split(".")[0] for c in codes}
    out: dict[str, str] = {}
    for name in sectors:
        try:
            members = xtdata.get_stock_list_in_sector(name)
        except Exception as e:
            logger.debug("SW1 板块成员获取失败 %s: %r", name, e)
            continue
        for sym in members or []:
            plain = str(sym).split(".")[0]
            if plain in wanted and plain not in out:
                out[plain] = name
    return out


def industry_pe_medians(
    pe_by_code: dict[str, float | None],
    industry_map: dict[str, str],
) -> dict[str, float | None]:
    """行业成分 PE_TTM 中位数 → {行业名: median}.

    ``pe_by_code`` = {裸码: PE_TTM 或 None}; 负/零 PE 剔除; 组内有效成分
    < ``_MIN_INDUSTRY_MEMBERS`` → 该行业 None (中位数不稳, 诚实降级).
    """
    by_industry: dict[str, list[float]] = {}
    for code, pe in pe_by_code.items():
        industry = industry_map.get(str(code))
        if industry is None or pe is None or not math.isfinite(pe) or pe <= 0:
            continue
        by_industry.setdefault(industry, []).append(float(pe))
    out: dict[str, float | None] = {}
    for industry, values in by_industry.items():
        if len(values) < _MIN_INDUSTRY_MEMBERS:
            out[industry] = None
            continue
        ordered = sorted(values)
        mid = len(ordered) // 2
        out[industry] = round(
            (ordered[mid] if len(ordered) % 2 else (ordered[mid - 1] + ordered[mid]) / 2), 4
        )
    return out


def load_close_dates(
    codes: list[str],
    *,
    as_of: _dt.date,
    lookback_days: int = 1150,
) -> dict[str, tuple[list[float], list[_dt.date]]]:
    """1d 收盘+日期序列 (PE 分位用; ``load_price_series`` 无日期列, 此处补).

    ``lookback_days`` 默认 1150 自然日 ≈ 3.15 年 —— 覆盖 §6.3「自身 3 年
    PE 分位」所需窗口 (实测 800 日仅 534 bar ≈ 2.2 年, 会把分位口径悄悄
    缩成 2 年, 2026-09-11 实机核对发现并修正).

    返回 {裸码: (closes, dates)} 时间升序; 取数失败/空 → 该 code 缺席 (诚实).
    批量分片 + 单只回退, 单票异常不炸全批 (与 lt/ms 装载器同纪律).
    """
    out: dict[str, tuple[list[float], list[_dt.date]]] = {}
    if not codes:
        return out
    try:
        from xtquant import xtdata
    except Exception as e:
        logger.warning("xtquant 不可用, PE 分位历史缺失: %s", e)
        return out
    start = (as_of - _dt.timedelta(days=lookback_days)).strftime("%Y%m%d")
    end = as_of.strftime("%Y%m%d")

    def _absorb(raw: Any) -> None:
        for sym, frame in (raw or {}).items():
            try:
                if frame is None or len(frame) < 1 or "close" not in frame:
                    continue
                closes = [float(x) for x in frame["close"].tolist()]
                dates = [
                    t.date() if hasattr(t, "date") else _dt.datetime.fromisoformat(str(t)).date()
                    for t in frame.index
                ]
                if len(closes) == len(dates) and closes:
                    out[str(sym).split(".")[0]] = (closes, dates)
            except (TypeError, ValueError, KeyError) as e:
                logger.debug("PE 历史 1d 帧解析失败, 跳过 %s: %r", sym, e)

    batch_size = 400
    for i in range(0, len(codes), batch_size):
        batch = codes[i : i + batch_size]
        try:
            _absorb(
                read_daily_frames(
                    xtdata, ["close"], batch, period="1d", start_time=start, end_time=end
                )
            )
        except Exception:
            for sym in batch:
                try:
                    _absorb(
                        read_daily_frames(
                            xtdata, ["close"], [sym], period="1d", start_time=start, end_time=end
                        )
                    )
                except Exception as e:
                    logger.debug("PE 历史单只回退失败 %s: %s", sym, str(e)[:80])
    return out


def pe_target_for(
    *,
    industry_pe_median: float | None,
    own_pe_p75: float | None,
    own_pe_p10: float | None,
    current_pe: float | None,
    momentum_premium: float,
) -> dict[str, float | None]:
    """§6.3 PE 目标合成 (单实现, ``_trend_odds`` 消费).

    - PE_up = min(行业中枢 × 溢价系数, 自身 p75): 双源任一在场取合成,
      仅单一在场取其唯一有效项, 双缺 → 退「当前 PE」机械代理 (payload
      留 ``degraded`` 标记, 供 §6.3 接线质量审计);
    - PE_bear = 自身 p10, 缺 → 退「当前 PE × 0.5」原代理 (degraded).
    """
    cap_industry = (
        round(industry_pe_median * momentum_premium, 4)
        if industry_pe_median is not None and industry_pe_median > 0
        else None
    )
    candidates = [v for v in (cap_industry, own_pe_p75) if v is not None and v > 0]
    degraded_up = False
    if candidates:
        pe_up: float | None = min(candidates)
    elif current_pe is not None and current_pe > 0:
        pe_up = round(current_pe, 4)
        degraded_up = True
    else:
        pe_up = None
    degraded_bear = False
    if own_pe_p10 is not None and own_pe_p10 > 0:
        pe_bear: float | None = round(own_pe_p10, 4)
    elif current_pe is not None and current_pe > 0:
        pe_bear = round(current_pe * 0.5, 4)
        degraded_bear = True
    else:
        pe_bear = None
    return {
        "pe_up": pe_up,
        "pe_bear": pe_bear,
        "pe_up_degraded": degraded_up or None,
        "pe_bear_degraded": degraded_bear or None,
    }


def sw1_industry_status(industry_map: dict[str, str], codes: list[str]) -> dict[str, Any]:
    """SW1 行业映射覆盖状态 (2026-11-30 P2 缺口②): 空表必须显式声明缺失。

    ``load_sw1_industry_map`` 取数失败/无板块时返回 ``{}`` (诚实空); 旧调用侧
    仅让 ``industry_pe_median=None``, 产物不声明「SW1 缺失」, 行业估值维无法
    与「个股无 PE」区分。本函数把覆盖度变成可留痕的状态:
    ``status='ok'`` (至少一只可映射) / ``'missing'`` (全不可映射);
    ``n_universe``/``n_mapped`` 供审计核对 (禁从结果反推)。
    """
    universe = {str(c).split(".")[0] for c in codes if str(c).strip()}
    mapped = sum(1 for code in universe if code in industry_map)
    return {
        "status": "ok" if mapped else "missing",
        "n_universe": len(universe),
        "n_mapped": mapped,
    }


__all__ = [
    "industry_pe_medians",
    "load_close_dates",
    "load_sw1_industry_map",
    "own_pe_percentiles",
    "pe_target_for",
    "sw1_industry_status",
    "ttm_eps_asof",
    "ttm_eps_series",
]
