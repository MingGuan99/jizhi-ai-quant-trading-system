"""lt 池上下文取数（paper 净值序列 / 准入价）.

本模块由 :mod:`my_trader_pkg.intel.lt.pools` 下沉而来；2026-11-18 把
``_lt_paper_nav_series`` / ``_lt_position_peaks`` 的读取失败从「折叠成空序列 /
逐码 None」迁移为 ``Unknown`` 三态，消费方 ``drawdown_review`` 记 unknown
（不占位、不触发假复核）。

2026-11-29 ARC-02b：``_pe_context`` / ``_lt_position_peaks`` 与包内日线解析
下沉到 :mod:`pe_context`；本模块保留壳再导出，``pools`` 与测试的导入面不变。
"""

from __future__ import annotations

import datetime as _dt
import json
import logging
import re
from typing import Any

from my_trader_pkg.common.unknown import Unknown
from my_trader_pkg.intel.lt.pe_context import (  # 壳再导出（导入面不变）
    _drawdown_positions,
    _lt_position_peaks,
    _pe_context,
)

logger = logging.getLogger("intel.lt.core_context")


def _lt_paper_nav_series(cfg: Any, biz_date: _dt.date) -> list[dict[str, Any]] | Unknown:
    """lt paper 日报 (lt_pools/paper/paper_YYYYMMDD.json) → 净值序列.

    组合回撤复核 (§9.2/REQ-L-037) 的组合净值输入: 取各日报 ``account_total``,
    时间升序且只取 ``date <= biz_date`` (回填/未来文件不消费)。目录不可读 →
    ``Unknown`` (读取失败不得折叠成确定空序列); 无文件/字段缺失 → 空序列
    (确定空), 由 ``drawdown_review`` 诚实记 unknown (不占位净值)。
    """
    try:
        files = sorted((cfg.lt_dir / "paper").glob("paper_*.json"))
    except OSError as e:
        logger.warning("lt paper 日报目录不可读（回撤复核记 unknown）: %s", e)
        return Unknown(f"lt paper 日报目录不可读: {e}")
    series: list[dict[str, Any]] = []
    for p in files:
        m = re.match(r"paper_(\d{8})\.json$", p.name)
        if not m:
            continue
        try:
            d = _dt.date(int(m.group(1)[:4]), int(m.group(1)[4:6]), int(m.group(1)[6:8]))
        except ValueError:
            logger.warning("lt paper 文件名日期非法, 跳过 %s", p.name)
            continue
        if d > biz_date:
            continue
        try:
            payload = json.loads(p.read_text(encoding="utf-8"))
        except (OSError, ValueError) as e:
            logger.warning("lt paper 日报不可读, 跳过 %s: %s", p.name, e)
            continue
        nav = payload.get("account_total") if isinstance(payload, dict) else None
        if isinstance(nav, (int, float)):
            series.append({"date": d.isoformat(), "nav": float(nav)})
    return series


def score_sector_id(score: dict[str, Any] | None) -> str:
    """评分行 payload.sector_ids[0] → 赛道身份（AUD-20261207-lt-mt-pool-audit B-03）。

    lt.primary 晋级批的 watch payload 只带溯源字段、不带 sector_id，而 lt_core 只认
    payload.sector_id 聚合行业可比 PE 与 30% 赛道帽；缺身份时上限与集中度护栏静默失效。
    """
    payload = (score or {}).get("payload")
    ids = payload.get("sector_ids") if isinstance(payload, dict) else None
    return str(ids[0]) if isinstance(ids, list) and ids else ""


def fill_missing_sector_ids(
    sector_of: dict[str, str],
    watch: list[dict[str, Any]],
    st: Any,
    biz_date: _dt.date,
) -> None:
    """对缺 sector_id 的观察条目用评分行 sector_ids 原地兜底（同一 as-of 口径）。"""
    for entry in watch:
        code = str(entry["code"])
        if sector_of.get(code):
            continue
        try:
            score_row = st.lt_latest_score(
                code, before=biz_date, written_by=biz_date + _dt.timedelta(days=1)
            )
        except Exception as exc:  # 兜底读取失败不改变主流程的评分读取与降级语义
            logger.debug("lt_core 赛道兜底读取失败 (按未知赛道): %s %r", code, exc)
            continue
        fallback = score_sector_id(score_row)
        if fallback:
            sector_of[code] = fallback


def apply_control_change_paths(packed: dict[str, Any], codes: set[str] | None) -> int:
    """控制权变更候选强制走 restructuring（仅人工通道），与因子 loader 无关。

    注入缝只在 _default_factor_loader 生效时，生产盘后批走的 pack_loader 会绕过它 ——
    接上控制权变更数据源后生产批仍是 unclassified。故在 run_lt_scan 拿到 packed 后
    统一覆盖 path_type（2026-12-09 审计 L-10 缺口）。
    """
    if not codes:
        return 0
    from my_trader_pkg.intel.lt.scoring import PATH_RESTRUCTURING

    applied = 0
    for code in codes:
        item = packed.get(code)
        if isinstance(item, dict):
            item["path_type"] = PATH_RESTRUCTURING
            applied += 1
    return applied


def lt_core_data_gaps(
    missing_price_codes: list[str], stale_codes: list[str]
) -> dict[str, Any] | None:
    """lt_core 缺价/陈旧评分的结构化缺数标注 (无缺数为 None).

    发布收缩结论时必须让下游看见「哪些候选因缺价没有参与定价」，而不是把
    「无可定价候选」当成「无候选」(2026-12-09 长线池专项审计 L-08)。
    """
    if not missing_price_codes and not stale_codes:
        return None
    return {
        "missing_price_codes": sorted(missing_price_codes),
        "stale_codes": sorted(stale_codes),
        "unpriced_candidates_n": len(missing_price_codes) + len(stale_codes),
        "reason": "部分候选缺价，按保留/退出规则发布",
    }


def core_admission_price(
    score: dict[str, Any] | None,
    biz_date: _dt.date,
    pe_entry: dict[str, Any] | None,
) -> tuple[Any, str]:
    """LT core 当期准入用的价格与缺价理由（LM-N04）。

    同一业务日的评分价即本业务日封存价（lt_scan 的 payload.price 来自
    ``price_factors`` 的 ``closes[-1]``，与 ``_pe_context`` 的 as-of 末收盘同源）；
    评分日早于业务日时，评分价是旧价，只留审计，必须改用当前 as-of 末收盘
    重算 upside。缺当日价时返回 ``(None, "no_current_price")`` 由调用侧拒新入选。
    """
    score_day = str((score or {}).get("biz_date") or "")[:10]
    score_price = (score or {}).get("payload", {}).get("price") if score else None
    if score_day == biz_date.isoformat():
        return score_price, "missing_price"
    return (pe_entry or {}).get("close"), "no_current_price"
