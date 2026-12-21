"""MSAS 四层温度计注记层 —— SPEC §6 (M2 行业层已实施; 其余为 M1/M3/M4 骨架).

v1 定位: 影子期注记 (零行为消费)。温度分标定 pending, 先沉淀可回放原始计数:
- 大盘层分市场切片 (M1): ms_board_series 按代码前缀切 主板/科创板/创业板
  (北交所切片 §14-7 裁决 v1 不含, 仅注记 excluded_slices)
- 行业层 (M2): 同花顺二级行业口径 (QMT THY2* 成分) —— 见 industry 模块; 原
  zt_pool 采集侧行业字段计数降为对账注记 (口径不同源, SPEC §6.3/§9.6)
- 概念层 (M3): 概念温度 (五态×生态×动量, 读 theme_stage 工件) + 题材热力图
  —— 判据与装配唯一权威 = ``market_state/concept.py`` (#5143); 本模块只透传
- 个股层 (M4): 冷热特征逐日沉淀摘要 (读 stock 模块落盘的当日工件; 零消费,
  温度分标定 pending) + stock_temp_z 量价分位纯函数 (自有价量, 调用方供序列)

权威源唯一: 全部读既有表, 不新建采集、不重算指标。
"""

from __future__ import annotations

import datetime as _dt
import json
import logging
import sqlite3
import statistics
from collections import Counter
from pathlib import Path
from typing import Any

from my_trader_pkg.intel.market_state import constants as C

logger = logging.getLogger("intel.market_state.layers")


def board_slice_for_code(code: str) -> str:
    for market, prefixes in C.MARKET_SLICES:
        if code.startswith(prefixes):
            return market
    return "主板"


def board_slice_counts(db_path: Path, biz_date: _dt.date) -> dict[str, Any]:
    """分市场切片涨停计数 (注记层): {market: {limit_up, max_board}}.

    §14-7 裁决 2026-09-11: 北交所切片 v1 不含 —— 计数落 excluded_slices 仅注记,
    不入 slices (覆盖/流动性达标后再入); 分类侧仍按前缀识别防误入主板。
    """
    from my_trader_pkg.intel.store import read_only_rows

    try:
        rows = read_only_rows(
            db_path,
            "SELECT code, is_limit_up, board_count FROM ms_board_series WHERE biz_date=?",
            (biz_date.isoformat(),),
        )
    except (sqlite3.OperationalError, sqlite3.DatabaseError):
        return {"status": "insufficient", "note": "ms_board_series 不可读"}
    if not rows:
        return {"status": "insufficient", "note": "当日无涨停序列"}
    acc: dict[str, dict[str, int]] = {
        m: {"limit_up": 0, "max_board": 0} for m, _ in C.MARKET_SLICES if m not in C.EXCLUDED_SLICES
    }
    acc["主板"] = {"limit_up": 0, "max_board": 0}
    excluded: dict[str, dict[str, int]] = {}
    for r in rows:
        code = str(r["code"] or "")
        if len(code) != 6 or not code.isdigit():
            continue
        m = board_slice_for_code(code)
        target = excluded if m in C.EXCLUDED_SLICES else acc
        b = target.setdefault(m, {"limit_up": 0, "max_board": 0})
        if int(r["is_limit_up"] or 0):
            b["limit_up"] += 1
            b["max_board"] = max(b["max_board"], int(r["board_count"] or 0))
    return {
        "status": "ok",
        "slices": acc,
        "excluded_slices": excluded,
        "note": "温度分标定 pending (注记层原始计数); 北交所切片 v1 不含仅注记 (§14-7 裁决)",
    }


def industry_limit_up(db_path: Path, biz_date: _dt.date) -> dict[str, Any]:
    """行业涨停计数 (M2 注记骨架): zt_pool 文档 extra_json.industry; 分类权威 =
    采集侧口径 (THS/东财 provider), 本函数只做计数不新建分类."""
    from my_trader_pkg.intel.store import read_only_rows

    try:
        rows = read_only_rows(
            db_path,
            "SELECT extra_json FROM documents WHERE doc_type='zt_pool' AND publish_date=?",
            (biz_date.isoformat(),),
        )
    except (sqlite3.OperationalError, sqlite3.DatabaseError):
        return {"status": "insufficient", "note": "documents 表不可读"}
    counter: Counter[str] = Counter()
    skipped_invalid = 0
    for r in rows:
        try:
            extra = json.loads(r["extra_json"] or "{}")
        except (json.JSONDecodeError, TypeError) as e:
            logger.debug("zt_pool extra_json 解析失败, 跳过: %r", e)
            skipped_invalid += 1
            continue
        if not isinstance(extra, dict):  # 合法 JSON 但根非 dict: 结构非法, 跳过
            logger.debug("zt_pool extra_json 结构非法, 跳过")
            skipped_invalid += 1
            continue
        industry = str(extra.get("industry") or "").strip()
        if industry:
            counter[industry] += 1
    # 跳过计数落产物 (2026-09-14): 让「结构损坏被跳过」与「当日本就无该字段」
    # 在读数上可判别, 不留静默降级面
    if not counter:
        return {
            "status": "insufficient",
            "note": "当日 zt_pool 文档缺失或行业字段空",
            "skipped_invalid": skipped_invalid,
        }
    top = counter.most_common(10)
    return {
        "status": "ok",
        "industry_limit_up": dict(top),
        "mainline_industry": top[0][0] if top else None,
        "skipped_invalid": skipped_invalid,
        "note": "行业温度分标定 pending (M2 注记骨架)",
    }


def stock_temp_z(closes: list[float], window: int = 250) -> dict[str, Any]:
    """个股量价分位纯函数骨架 (M4): 20 日动量 vs 自身 window 日滚动经验分布.

    z = (ret20 - μ_hist) / σ_hist; μ_hist/σ_hist = 最近 ``window`` 根 K 线内
    滚动 20 日收益的经验分布 (PIT: 样本右端点 ≤ T-1, 不含当日; 由调用方截断序列)。
    样本 < 60 → insufficient (不下结论)。

    ``window`` 是**经验样本的回看上界** (SPEC §6.5「自身 250 日滚动分位」):
    序列长于 window 时只取最近 window 根; 短于 window 时用全部可得历史 ——
    2026-09-14 修: 此前形参不参与计算 (样本恒取全史) 且内层条件恒真 (死分支)。
    """
    if len(closes) < 21:
        return {"status": "insufficient", "n": len(closes)}
    ret20 = closes[-1] / closes[-21] - 1.0
    # 经验样本: 最近 window 根 K 线内、右端点 ≤ T-1 的历史 20 日收益
    # (i ≤ len-22 ⇒ 右端点 i+20 ≤ len-2, 即不含当日收盘价; 亦不含当前 ret20 自身)
    start = max(0, len(closes) - window)
    hist_rets: list[float] = [
        closes[i + 20] / closes[i] - 1.0 for i in range(start, len(closes) - 21)
    ]
    if len(hist_rets) < 60:
        return {"status": "insufficient", "n": len(closes), "note": "经验样本 <60"}
    mu = statistics.mean(hist_rets)
    sd = statistics.pstdev(hist_rets)
    if sd <= 0:
        return {"status": "insufficient", "n": len(closes), "note": "经验分布零方差"}
    return {
        "status": "ok",
        "z": round((ret20 - mu) / sd, 4),
        "ret20": round(ret20, 4),
        "n": len(hist_rets),
    }


def build_layer_notes(cfg: Any, biz_date: _dt.date) -> dict[str, Any]:
    """四层注记装配 (每日批随快照落盘; 各层函数自带缺失守卫 → 注记层失败不炸中枢).

    2026-09-14 加固: 装配层对**每一个**子注记独立兜底 (含此前的裸调用
    ``industry_limit_up`` / ``board_slice_counts``) —— 单层异常只降级该层为
    ``error`` 注记, 不再冒泡打断整份注记装配。
    """
    from my_trader_pkg.intel.market_state import industry as _industry

    try:
        industry_note = _industry.industry_daily_metrics(cfg, biz_date)
    except Exception as e:  # 注记层失败不炸中枢 (其余层照常落盘, 显式留痕)
        logger.warning("M2 行业层注记失败: %r", e)
        industry_note = {"status": "error", "note": f"行业层异常: {e!r}"}
    from my_trader_pkg.intel.market_state import concept as _concept

    try:
        concept_note = _concept.concept_daily_metrics(cfg, biz_date)
    except Exception as e:  # 注记层失败不炸中枢 (其余层照常落盘, 显式留痕)
        logger.warning("M3 概念层注记失败: %r", e)
        concept_note = {"status": "error", "note": f"概念层异常: {e!r}"}
    from my_trader_pkg.intel.market_state import stock as _stock

    try:
        # M4 个股层: 只读**当日特征工件**摘要 (沉淀由 run 日批先行落盘); 零消费,
        # 温度分标定仍 pending (§6.5 时间域约束)
        stock_note = _stock.stock_feature_note(cfg, biz_date)
    except Exception as e:  # 注记层失败不炸中枢 (其余层照常落盘, 显式留痕)
        logger.warning("M4 个股层注记失败: %r", e)
        stock_note = {"status": "error", "note": f"个股层异常: {e!r}"}
    if industry_note.get("status") == "ok":
        # 采集侧行业字段 (东财口径) 计数对照: 与 THS 口径非同源分类, 只作一致性
        # 对账注记 (SPEC §9.6), 不参与热度/温度合成
        try:
            industry_note["collector_field_cross_check"] = industry_limit_up(cfg.db_path, biz_date)
        except Exception as e:  # 同注记层纪律: 对账注记失败不炸中枢 (其余层照常落盘)
            logger.warning("行业字段对账注记失败: %r", e)
            industry_note["collector_field_cross_check"] = {
                "status": "error",
                "note": f"行业字段对账异常: {e!r}",
            }
    try:
        # 分市场切片 (同上: 装配层逐个兜住, 单一层异常不带崩整份注记)
        board_slices = board_slice_counts(cfg.db_path, biz_date)
    except Exception as e:
        logger.warning("分市场切片注记失败: %r", e)
        board_slices = {"status": "error", "note": f"分市场切片异常: {e!r}"}
    return {
        "board_slices": board_slices,
        "industry": industry_note,
        "concept": concept_note,
        "stock": stock_note,
    }


__all__ = [
    "board_slice_for_code",
    "board_slice_counts",
    "industry_limit_up",
    "stock_temp_z",
    "build_layer_notes",
]
