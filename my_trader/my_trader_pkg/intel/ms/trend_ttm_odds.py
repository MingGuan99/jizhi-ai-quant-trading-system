"""ms 趋势型 AI 入 core 的空间赔率 (2026-12-18 用户确认算法: 不让模型估 EPS)。

仓库未接入一致预期 EPS (SPEC §14-4), AI 签署时三情景改由已披露事实机械推出:

- **中性** EPS = 已披露 TTM EPS (``pe_target.ttm_eps_asof``; 财务行经 ``lt.factors.load_financial_history``
  装载, 财务时间戳走 ``fin_ttm.sdk_tz_corrected``), 不外推增长; 中性上行 = TTM EPS × PE 目标 / 现价 − 1;
- **上行 (乐观)** = 巨潮 ``cninfo_rating`` 截至业务日最近一条目标价 (下限优先, 缺则上限) / 现价 − 1;
  无目标价 → 退到现有 PE 目标 (``pe_target.pe_target_for``) × TTM EPS;
- **下行 (悲观)** = 自身 PE_TTM 10% 分位 × TTM EPS / 现价 − 1 (不退「当前 PE × 0.5」代理)。

任一缺失即拒, 原因码: ``price_unavailable`` / ``ttm_eps_unavailable`` / ``pe_target_unavailable`` /
``own_pe_p10_unavailable``; 读数随后过原有 ``scoring.trend_core_gate``。百分数口径同 ``three_multiplier``。
"""

from __future__ import annotations

import datetime as _dt
import json
import logging
import math
import re
from typing import Any

logger = logging.getLogger("intel.ms.trend_ttm_odds")

#: 目标价回看窗 (自然日): 超窗的旧研报目标价不再代表当前上行空间
TARGET_LOOKBACK_DAYS = 365


_PRICE_RE = re.compile(r"\d+(?:\.\d+)?")


def _price(text: Any) -> float | None:
    """巨潮目标价字段 (字符串) → 正价; 空 / 非数字 → None (该条不提供目标价)。"""
    raw = str(text if text is not None else "").strip()
    if not _PRICE_RE.fullmatch(raw):
        return None
    value = float(raw)
    return value if math.isfinite(value) and value > 0 else None


def latest_target_price(st: Any, code: str, biz_date: _dt.date) -> dict[str, Any] | None:
    """巨潮评级截至 ``biz_date`` 的最近一条带目标价的记录 → {price, publish_date, org} 或 None。"""
    start = (biz_date - _dt.timedelta(days=TARGET_LOOKBACK_DAYS)).isoformat()
    rows = st.query_rows(
        "SELECT publish_date, symbols, extra_json FROM documents WHERE source_id='cninfo_rating' "
        "AND publish_date <= ? AND publish_date >= ? AND symbols LIKE ? "
        "ORDER BY publish_date DESC, doc_id DESC",
        (biz_date.isoformat(), start, f"%{code}%"),
    )
    best: dict[str, Any] | None = None
    for row in rows:
        day = str(row.get("publish_date") or "")
        if best is not None and day != best["publish_date"]:
            break  # 已取到最近一日; 同日多家取最低 (保守) 目标价
        try:
            symbols = {str(s).split(".")[0] for s in json.loads(row.get("symbols") or "[]")}
            extra = json.loads(row.get("extra_json") or "{}")
        except (TypeError, ValueError) as exc:  # 坏行可见留痕后跳过, 不当作「无目标价」静默
            logger.warning("巨潮评级文档解析失败 %s %s: %s", code, day, str(exc)[:80])
            continue
        if code not in symbols or not isinstance(extra, dict):
            continue
        target = _price(extra.get("目标价下限")) or _price(extra.get("目标价上限"))
        if target is not None and (best is None or target < best["price"]):
            best = {"price": target, "publish_date": day, "org": str(extra.get("研究机构") or "")}
    return best


def load_history(
    code: str, biz_date: _dt.date
) -> tuple[list[float], list[_dt.date], list[dict[str, Any]]]:
    """单票 3 年收盘 + 日期 + PIT 财务历史 (取数失败返回空序列, 由调用方拒签)。"""
    from my_trader_pkg.adapters.common.code_resolver import route_plain_to_xt_symbol
    from my_trader_pkg.intel.lt.factors import load_financial_history
    from my_trader_pkg.intel.ms.pe_target import load_close_dates

    sym = route_plain_to_xt_symbol(code) or ""
    if not sym:
        return [], [], []
    closes, dates = load_close_dates([sym], as_of=biz_date).get(code, ([], []))
    try:
        # 返回键为裸码 (lt.factors: out[plain] = rows), 不是 xt 符号
        rows = load_financial_history([sym], as_of=biz_date).get(code) or []
    except Exception as exc:  # 取数失败只降级为拒签理由
        logger.warning("趋势 TTM 赔率财务历史装载失败 %s: %s", code, str(exc)[:120])
        rows = []
    return list(closes), list(dates), list(rows)


def _pct(numerator: float, price: float) -> float:
    return round((numerator / price - 1.0) * 100.0, 4)


def trend_ttm_odds(
    cfg: Any, st: Any, *, code: str, biz_date: _dt.date, payload: dict[str, Any]
) -> tuple[str, dict[str, float | None], dict[str, Any] | None]:
    """→ (拒绝理由或空串, {bull, neutral, bear} 百分数, 口径明细供签名载荷留痕)。"""
    from my_trader_pkg.intel.ms.pe_target import own_pe_percentiles, pe_target_for, ttm_eps_asof

    closes, dates, rows = load_history(code, biz_date)
    if not closes or dates[-1] != biz_date or not (math.isfinite(closes[-1]) and closes[-1] > 0):
        return "price_unavailable", {}, None
    price = float(closes[-1])
    eps = ttm_eps_asof(rows, biz_date.strftime("%Y%m%d"))
    if eps is None or not math.isfinite(eps) or eps <= 0:
        return "ttm_eps_unavailable", {}, None
    own = own_pe_percentiles(closes, dates, rows)
    industry = payload.get("industry_pe_median")
    industry_pe = (
        float(industry)
        if isinstance(industry, (int, float)) and not isinstance(industry, bool)
        else None
    )
    pe = pe_target_for(
        industry_pe_median=industry_pe,
        own_pe_p75=own.get("p75"),
        own_pe_p10=own.get("p10"),
        current_pe=round(price / eps, 4),
        momentum_premium=float(cfg.ms_pe_momentum_premium),
    )
    if pe["pe_up"] is None or pe["pe_up_degraded"]:
        return "pe_target_unavailable", {}, None
    p10 = own.get("p10")
    if p10 is None or p10 <= 0:
        return "own_pe_p10_unavailable", {}, None
    target = latest_target_price(st, code, biz_date)
    neutral = _pct(eps * float(pe["pe_up"]), price)
    bull = _pct(target["price"], price) if target else neutral
    bear = _pct(eps * float(p10), price)
    detail = {
        "method": "ttm_eps_cninfo_target_v1",
        "price": price,
        "eps_ttm": round(eps, 6),
        "pe_target": pe["pe_up"],
        "own_pe_p10": p10,
        "target": target,
        "upside_source": "cninfo_target" if target else "pe_target",
    }
    return "", {"bull": bull, "neutral": neutral, "bear": bear}, detail


__all__ = ["TARGET_LOOKBACK_DAYS", "latest_target_price", "load_history", "trend_ttm_odds"]
