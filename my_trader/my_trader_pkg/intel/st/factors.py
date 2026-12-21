"""st 泳道因子库 (SPEC 20260909 v1.1 §6.1, P2 评分模型).

权威口径收敛 (禁另写同语义双实现):
- 题材强度: theme_members (code→theme) + theme_intensity 表 (theme_db 权威);
- 催化 E1/E2/E3: 复用 ``mt.catalyst.catalyst_evidence_index`` (catalyst_mapper
  权威之上的通用接线, 非 mt 专属; 跨泳道复用同 mt→lt 先例);
- 龙虎榜席位: 复用 fetchers lhb 文档 extra (P1 补齐字段, store.lhb_rows);
- 涨停/量价/位置: 复用 st.board_series 序列 (momentum_entry 涨停价权威).

全部机械可重算 (确定性, 无 LLM); 数据缺席 → 因子 None (评分侧走中性/基线
降级, 不编造).
"""

from __future__ import annotations

import datetime as _dt
import logging
import math
from typing import Any

from my_trader_pkg.intel.st import board_series as stb
from my_trader_pkg.intel.store_support import LHB_WINDOW_SINGLE_DAY
from my_trader_pkg.market.trading_session import is_trading_day, previous_trading_day

logger = logging.getLogger("intel.st.factors")

# 辨识度窗口 (20 日涨停次数, §6.1 龙头维)
_RECOGNITION_DAYS = 20
# 低吸族判定 (§6.2): 断板回调 ≤ 涨停实体 1/2 且缩量
_LOW_PULL_MAX_DD = 0.5
# ST-N07：当天及上一交易日的合格题材强度可参与评分。
_THEME_INTENSITY_MAX_AGE = 1
# ST-N06C：批级题材覆盖告警阈值 (只驱动告警, 不参与评分/准入/门禁)。
_THEME_COVERAGE_ALERT_PCT = 50.0


def _theme_members_asof(st: Any, biz_date: _dt.date) -> list[dict[str, Any]]:
    """按历史完整切片建成员索引；缺切片不回填当前成员，避免幸存者偏差。"""
    # B07/C 轨 2026-09-12: 读访问器收敛（原裸 SQL 打 _conn）；缺切片/解析失败
    # 均诚实返回空（不回填当前成员，避免幸存者偏差）。
    payload = st.chain_map_snapshot_asof(biz_date)
    if payload is None:
        return []
    members = payload.get("members") if isinstance(payload, dict) else None
    if not isinstance(members, dict):
        return []
    out: list[dict[str, Any]] = []
    for tid, nodes in sorted(members.items()):
        if not isinstance(nodes, list):
            continue
        for node in nodes:
            if not isinstance(node, dict) or node.get("status", "active") != "active":
                continue
            code = str(node.get("code") or "")
            if code:
                out.append({**node, "theme_id": str(tid), "code": code})
    return out


def theme_factors(
    st: Any,
    zt_rows: list[dict[str, Any]],
    biz_date: _dt.date,
    catalyst_idx: dict[str, dict[str, float]],
    db_path: Any,
    *,
    cluster_rows: list[dict[str, Any]] | None = None,
    members: list[dict[str, Any]] | None = None,
    allow_blocked: bool = False,
) -> dict[str, dict[str, Any]]:
    """题材维因子: {code: {theme_id, intensity, grade, cluster_n, catalyst}}.

    题材强度取 ``biz_date`` 当日及之前最后一条快照（本函数限定为收盘后
    消费，具体 PIT 边界由 theme_db 说明）；结果同时返回 ``intensity_date``，
    让已过期的来源可追溯。无映射 → theme_id=''/intensity None
    (评分侧走无主线基线); 主线地位 =
    当日同行业涨停家数 (cluster_n 按 ``cluster_rows`` 计, 缺省 zt_rows —
    低吸族断板候选复用当日涨停集群口径, 不虚增自身).

    血缘 (WO-33 下游接线, 2026-11-20; 2026-11-24 改逐码): 本函数是选股/晋级
    决策消费方 —— 某码题材实际消费的强度截面为补算/重建
    (`promotion_eligible=False`) 时, 该截面的值**绝不参与打分**, 也不静默降级为
    无主线基线: 该码 ``intensity_status="blocked"`` 并带截面日与原因码, 评分侧
    把题材维记为缺失 (``missing=['theme']``)。旧实现在批级抛
    ``ThemeIntensityBlockedError``, 一个补算截面即让整条 st 泳道停摆, 而 st_scan
    (16:30) 永远消费前一日截面、补算截面也永远不会变合格, 泳道无自愈路径
    (2026-11-23 现场实证)。仅回放诊断可显式传 `allow_blocked=True` 取回其值。

    ``intensity_status``: ``unmapped`` 无题材映射 / ``ok`` 合格截面 /
    ``missing`` 有映射但无可用截面 / ``blocked`` 截面血缘不合格 (值已剔除);
    ``allow_blocked=True`` 时，仍在有效期内的血缘不合格截面保留值并标 ``blocked_allowed``。

    ``intensity_stale_days`` 为来源截面日到 ``biz_date`` 的交易日数。超过一个交易日时，
    题材维记为 ``missing``，来源日和年龄随 ``theme_provenance`` 落入评分载荷与日文件。
    """
    from my_trader_pkg.intel.theme_db import get_theme_intensity

    member_rows = _theme_members_asof(st, biz_date) if members is None else members
    # 双形态快照统一裸码键 (2026-09-16 数据审计盲审 B-1 补): 旧实现只按带后缀
    # 形态建键 (member_index 键=快照原始码) 且查找键经 route_plain_to_xt_symbol
    # 恒带后缀 —— 存量 12,957 裸码成员行恒 miss (仅 652 带后缀行命中), 翻转后
    # 全裸码快照会 0 命中。键/查找双侧归一裸码, 与全库口径一致。
    from my_trader_pkg.intel.chain_map import norm_code

    candidates: dict[str, list[tuple[int, str]]] = {}
    rank = {"核心": 0, "主要": 1}
    for member in member_rows:
        mcode = norm_code(str(member.get("code") or ""))
        if not mcode:
            continue
        candidates.setdefault(mcode, []).append(
            (rank.get(str(member.get("relevance") or ""), 2), member["theme_id"])
        )
    member_index = {code: min(choices)[1] for code, choices in candidates.items()}
    cluster_source = cluster_rows if cluster_rows is not None else zt_rows
    cluster = {str(r.get("industry") or ""): 0 for r in cluster_source}
    for r in cluster_source:
        ind = str(r.get("industry") or "")
        if ind:
            cluster[ind] = cluster.get(ind, 0) + 1
    out: dict[str, dict[str, Any]] = {}
    for r in zt_rows:
        code = str(r["code"])
        item: dict[str, Any] = {
            "theme_id": "",
            "intensity": None,
            "intensity_date": None,
            "grade": "",
            "cluster_n": cluster.get(str(r.get("industry") or ""), 0),
            "catalyst": catalyst_idx.get(code) or {},
            "intensity_status": "unmapped",
            "intensity_stale_days": None,
        }
        theme_id = member_index.get(code)
        if theme_id:
            item["theme_id"] = theme_id
            item["intensity_status"] = "missing"
            # 恒以 allow_blocked=True 取回截面身份, 再由本函数按血缘裁决 —— 只有
            # 这样才能区分「截面不合格」与「无截面」, 两者在评分侧语义不同。
            snap = get_theme_intensity(theme_id, biz_date.isoformat(), db_path, allow_blocked=True)
            if snap:
                snap_day = str(snap.get("date") or "") or None
                age = stale_trading_days(snap_day, biz_date)
                item["intensity_stale_days"] = age
                if age is None or age > _THEME_INTENSITY_MAX_AGE:
                    item["intensity_date"] = snap_day
                elif snap.get("promotion_eligible", True) is False and not allow_blocked:
                    item.update(
                        intensity_status="blocked",
                        intensity_blocked_day=snap_day,
                        intensity_blocked_reason=str(snap.get("lineage_reason") or ""),
                    )
                else:
                    item["intensity"] = snap.get("composite")
                    item["intensity_date"] = snap_day
                    item["grade"] = str(snap.get("grade") or "")
                    item["intensity_status"] = (
                        "ok"
                        if snap.get("promotion_eligible", True) is not False
                        else "blocked_allowed"
                    )
        out[code] = item
    blocked = sorted(
        {
            (
                str(v.get("intensity_blocked_day") or ""),
                str(v.get("intensity_blocked_reason") or ""),
            )
            for v in out.values()
            if v["intensity_status"] == "blocked"
        }
    )
    if blocked:
        logger.warning(
            "题材强度截面血缘不可用, %d 只候选题材维记缺失 (不参与打分): %s",
            sum(1 for v in out.values() if v["intensity_status"] == "blocked"),
            ", ".join(f"{day}({reason})" for day, reason in blocked),
        )
    freshness = theme_freshness(out)
    if freshness["degraded"]:
        # ST-N06C 消费侧年龄告警: 整轮题材维不可用/陈旧时不得只在逐码留痕里沉默,
        # 否则「题材截面停在旧业务日」在批级不可见 (本批 0% 可用覆盖仍报 degraded=false)。
        logger.warning("题材强度截面不可用于当日评分: %s", freshness["reason"])
    return out


#: 陈旧交易日数的计数上限 (超出即按上限记, 防日历异常时无界回溯)。
_STALE_DAYS_CAP = 60


def stale_trading_days(snap_day: str | None, biz_date: _dt.date) -> int | None:
    """统计截面日之后、截至业务日的交易日数。"""
    if not snap_day:
        return None
    target = _dt.date.fromisoformat(snap_day)
    n, day = 0, biz_date
    if day > target and not is_trading_day(day):
        day = previous_trading_day(day)
    while day > target and n < _STALE_DAYS_CAP:
        day = previous_trading_day(day)
        n += 1
    return n


def theme_provenance(item: dict[str, Any]) -> dict[str, Any]:
    """保存题材强度来源日和状态，供评分载荷与日文件追溯。"""
    return {
        "intensity_date": item.get("intensity_date") or item.get("intensity_blocked_day"),
        "intensity_status": item.get("intensity_status") or "unmapped",
        "intensity_stale_days": item.get("intensity_stale_days"),
    }


def theme_freshness(theme: dict[str, dict[str, Any]]) -> dict[str, Any]:
    """批级题材强度新鲜度/覆盖读数 (ST-N06C 消费侧年龄闸的唯一判据值).

    逐码 ``theme_factors`` 输出聚合: 可用覆盖 = ``ok`` + ``blocked_allowed``;
    来源截面日取``intensity_date``/``intensity_blocked_day``; 年龄取
    ``intensity_stale_days``（交易日数）。**不改评分**: 陈旧截面在
    ``theme_factors`` 已按 ST-05 缺失归一/ST-07 过期判据记 ``missing``, 本函数
    只把「整轮题材维陈旧/低覆盖/不可用」从逐码留痕升级为批级显式读数, 供
    stats、心跳与既有告警通道消费 —— 禁止把旧截面冒充当日。

    ``status``: ``ok`` 覆盖达标且年龄合规 / ``low_coverage`` 可用覆盖低于告警
    阈值 (含全无题材映射) / ``stale`` 存在超龄来源日 (含覆盖仍部分可用) /
    ``unavailable`` 有映射但无可用截面 (含血缘不可用) 且无超龄来源 /
    ``no_candidates`` 本批无候选。
    ``alert_level`` 只驱动告警 (none/warn/critical), 不参与评分、准入或门禁。

    两个汇总值刻意取**不同方向**且互不冒充: ``source_dates``/``max_stale_days``
    分别覆盖全部逐码来源日与年龄, 故 ``source_dates[-1]`` 是最新来源日、
    ``max_stale_days`` 是最老来源年龄 —— 告警按最老年龄保守触发, 禁止用
    「最新来源日」看起来新鲜来掩盖个别码的旧截面。
    """
    counts = {key: 0 for key in ("ok", "blocked_allowed", "blocked", "missing", "unmapped")}
    dates: set[str] = set()
    ages: list[int] = []
    for item in theme.values():
        status = str(item.get("intensity_status") or "unknown")
        counts[status] = counts.get(status, 0) + 1
        day = str(item.get("intensity_date") or item.get("intensity_blocked_day") or "")
        if day:
            dates.add(day)
        age = item.get("intensity_stale_days")
        if isinstance(age, int) and not isinstance(age, bool):
            ages.append(age)
    total = len(theme)
    usable = counts["ok"] + counts["blocked_allowed"]
    max_age = max(ages) if ages else None
    source_dates = sorted(dates)
    over_age = max_age is not None and max_age > _THEME_INTENSITY_MAX_AGE
    coverage_pct = round(100.0 * usable / total, 2) if total else 0.0
    if not total:
        status, alert_level = "no_candidates", "none"
    elif usable == 0:
        if over_age:
            status, alert_level = "stale", "critical"
        elif counts["blocked"] or counts["missing"]:
            # 有映射却拿不到可用截面 (含血缘不可用) = 截面新鲜度/血缘故障, critical。
            status, alert_level = "unavailable", "critical"
        else:
            # 全部候选无题材映射: 属候选集「覆盖不足」而非截面不可用, 只按
            # 覆盖告警 (warn) —— 不把无映射冒充成题材数据故障, 也不静默。
            status, alert_level = "low_coverage", "warn"
    elif over_age:
        status, alert_level = "stale", "critical"
    elif coverage_pct < _THEME_COVERAGE_ALERT_PCT:
        status, alert_level = "low_coverage", "warn"
    else:
        status, alert_level = "ok", "none"
    if status == "stale":
        reason = (
            f"题材强度截面陈旧: 来源日 {','.join(source_dates) or '无'}, "
            f"最高年龄 {max_age} 交易日 > 允许 {_THEME_INTENSITY_MAX_AGE}; "
            f"可用覆盖 {usable}/{total} ({coverage_pct:.2f}%)"
        )
    elif status == "unavailable":
        reason = (
            f"题材强度截面不可用: 本轮 {total} 只候选无一可用强度 "
            f"(可用覆盖 {usable}/{total} ({coverage_pct:.2f}%))"
        )
    elif status == "low_coverage":
        reason = (
            f"题材强度截面低覆盖: 可用覆盖 {usable}/{total} ({coverage_pct:.2f}%) "
            f"< 告警阈值 {_THEME_COVERAGE_ALERT_PCT:.2f}%, "
            f"来源日 {','.join(source_dates) or '无'}, 年龄 {max_age}"
        )
    else:
        reason = ""
    return {
        "status": status,
        "alert_level": alert_level,
        "degraded": alert_level == "critical",
        "usable_n": usable,
        "total_n": total,
        "coverage_pct": coverage_pct,
        "counts": counts,
        "source_dates": source_dates,
        "max_stale_days": max_age,
        "allowed_max_stale_days": _THEME_INTENSITY_MAX_AGE,
        "coverage_alert_pct": _THEME_COVERAGE_ALERT_PCT,
        "reason": reason,
    }


def theme_batch_fields(theme: dict[str, dict[str, Any]]) -> dict[str, Any]:
    """st_scan 产物 meta / stats / 心跳的扁平台题新鲜度字段 (ST-N06C).

    与 :func:`theme_freshness` 同判据, 只做字段扁平化; 四个键名固定, 供既有告警
    通道 (watchdog 心跳面) 与下游看板机械消费, 缺失时不写 None 之外的推断。
    ``theme_source_date`` = 本轮候选出现的最新来源截面日; ``theme_trade_day_age``
    = 其中最老来源的交易日年龄 (保守口径, 与最新来源日不是同一码的读数)。
    """
    fresh = theme_freshness(theme)
    return {
        "theme_source_date": fresh["source_dates"][-1] if fresh["source_dates"] else None,
        "theme_trade_day_age": fresh["max_stale_days"],
        "theme_coverage_pct": fresh["coverage_pct"],
        "theme_degraded_reason": fresh["reason"] or None,
    }


def theme_stats(theme: dict[str, dict[str, Any]]) -> dict[str, Any]:
    """st_scan stats 的题材批级字段: 血缘分桶 + ST-N06C 扁平新鲜度字段.

    从 pools 内联清单外置为助手 (大文件棘轮 1000 行不越线; 语义与逐键内联等价)。
    """
    return {
        "theme_intensity_blocked": theme_block_summary(theme),
        **theme_batch_fields(theme),
    }


def scan_static_meta(cfg: Any) -> dict[str, Any]:
    """st_scan 产物 ``meta`` 的静态标记 (单源; 自 pools 内联搬出以守大文件棘轮)."""
    return {"llm_enabled": False, "shadow": bool(cfg.st_shadow)}


def theme_block_summary(theme: dict[str, dict[str, Any]]) -> dict[str, Any]:
    """题材强度血缘不合格的批级判据值 (落 st_scan stats; 防「按什么值放行」不可考).

    ``theme_factors`` 输出中 ``intensity_status == "blocked"`` 的码: 计数 + 截面
    ``日(原因码)`` 去重列表。刻意**不并入环境 degraded**: 环境读数本身有效, 并入会让
    ``read_close_scan_artifact`` 判「不是有效收盘结论」, st_review/st_core 按合同拒读、
    整链停摆 —— 与逐码降级的本意相反。批级新鲜度读数见 :func:`theme_batch_fields`
    (ST-N06C 扁平字段, 落产物 meta / stats / 心跳)。
    """
    blocked = [t for t in theme.values() if t.get("intensity_status") == "blocked"]
    sections = sorted(
        {
            f"{t.get('intensity_blocked_day') or '?'}({t.get('intensity_blocked_reason') or '?'})"
            for t in blocked
        }
    )
    return {"codes_n": len(blocked), "sections": sections}


def theme_block_note(theme: dict[str, dict[str, Any]]) -> str:
    """st_scan message 后缀: 无 blocked 码且题材截面新鲜时为空串 (不出现告警字样)."""
    summary = theme_block_summary(theme)
    freshness = theme_freshness(theme)
    notes = ""
    if freshness["alert_level"] != "none":
        # ST-N06C 消费侧年龄/覆盖告警的可见面: 陈旧/低覆盖截面必须在批消息里点名,
        # 禁止把旧截面冒充当日 (逐码评分已按 missing 口径处理, 此处只做显式披露)。
        notes += f"; {freshness['reason']}（题材维按 missing 口径, 不冒充当日）"
    if summary["codes_n"]:
        notes += (
            f"; 题材强度截面血缘不可用 {', '.join(summary['sections'])}, "
            f"{summary['codes_n']} 只题材维记缺失"
        )
    return notes


def leader_factors(
    zt_rows: list[dict[str, Any]],
    rows_by_code: dict[str, list[stb.BoardRow]],
    max_board: int,
) -> dict[str, dict[str, Any]]:
    """龙头维因子: {code: {board_ratio, theme_top, recognition, board_count}}.

    全场板高位次 = 连板数/全场最高板; 题材内梯队位 = 同行业连板数最高者
    (题材内真龙, §4 龙头层); 辨识度 = 近 20 交易日涨停次数 (§6.1).
    """
    industry_max: dict[str, int] = {}
    for r in zt_rows:
        ind = str(r.get("industry") or "")
        bc = int(r.get("board_count") or 0)
        if ind and bc > industry_max.get(ind, 0):
            industry_max[ind] = bc
    out: dict[str, dict[str, Any]] = {}
    for r in zt_rows:
        code = str(r["code"])
        bc = int(r.get("board_count") or 0)
        ind = str(r.get("industry") or "")
        rows = rows_by_code.get(code) or []
        recognition = sum(1 for x in rows[-_RECOGNITION_DAYS:] if x.is_limit_up)
        out[code] = {
            "board_count": bc,
            "board_ratio": round(bc / max_board, 4) if max_board else 0.0,
            "theme_top": bool(ind and bc > 0 and bc == industry_max.get(ind)),
            "recognition": recognition,
        }
    return out


def capital_factors(
    zt_rows: list[dict[str, Any]],
    prev_amount: dict[str, float],
    lhb_idx: dict[str, dict[str, Any]],
) -> dict[str, dict[str, Any]]:
    """量价资金维因子: {code: {seal_ratio, turnover, break_times, first_seal,
    volume_shrink, lhb_inst_net}} (封板五因子 + 量能结构 + 席位, §6.1)."""
    out: dict[str, dict[str, Any]] = {}
    for r in zt_rows:
        code = str(r["code"])
        seal = r.get("seal_amount")
        mv = r.get("float_mv")
        seal_ratio: float | None = None
        if isinstance(seal, (int, float)) and isinstance(mv, (int, float)) and mv > 0:
            seal_ratio = round(float(seal) / float(mv), 6)
        bc = int(r.get("board_count") or 0)
        out[code] = {
            "seal_ratio": seal_ratio,
            "turnover": r.get("turnover"),
            "break_times": r.get("break_times"),
            "first_seal": str(r.get("first_seal") or ""),
            "volume_shrink": (
                bc >= 3
                and code in prev_amount
                and isinstance(r.get("amount_d"), (int, float))
                and float(r["amount_d"]) < prev_amount[code]
            ),
            "lhb_inst_net": lhb_idx.get(code),
        }
    return out


def position_factors(
    zt_rows: list[dict[str, Any]],
    rows_by_code: dict[str, list[stb.BoardRow]],
    cap_floor_yi: float,
) -> dict[str, dict[str, Any]]:
    """位置维因子: {code: {pos_low_pct, dist_high_pct, cap_ok, overdraft}}.

    启动位置 = 距 20 日低点涨幅 (低位首板 > 平台突破 > 高位加速, §6.1);
    距 20 日高点距离; 流通市值容量 (下限 20 亿, §9.1); 换手透支 (>20%).
    """
    out: dict[str, dict[str, Any]] = {}
    for r in zt_rows:
        code = str(r["code"])
        rows = rows_by_code.get(code) or []
        closes = [x.close for x in rows[-_RECOGNITION_DAYS:] if x.close > 0]
        pos_low: float | None = None
        dist_high: float | None = None
        if closes:
            cur = closes[-1]
            lo = min(closes)
            hi = max(closes)
            if lo > 0:
                pos_low = round((cur / lo - 1.0) * 100.0, 2)
                dist_high = round((cur / hi - 1.0) * 100.0, 2)
        mv = r.get("float_mv")
        # 元 → 亿 (U1 落库元纪律; float_mv 落库为元, 与 bc/market_loader 同口径)
        cap_ok = isinstance(mv, (int, float)) and float(mv) / 1e8 >= cap_floor_yi
        turnover = r.get("turnover")
        # turnover 为百分数 (zt_pool 原值落库, store.py 同口径), 与 20% 阈值同比
        out[code] = {
            "pos_low_pct": pos_low,
            "dist_high_pct": dist_high,
            "cap_ok": cap_ok,
            "overdraft": isinstance(turnover, (int, float)) and float(turnover) > 20.0,
        }
    return out


def low_pull_candidates(
    zt_prev: list[dict[str, Any]],
    closes_today: dict[str, float],
    prev_rows_by_code: dict[str, list[stb.BoardRow]],
) -> list[dict[str, Any]]:
    """低吸族候选 (机械判定, §6.2): 昨日连板 ≥2 今日断板、回调 ≤ 涨停实体
    1/2、缩量 —— 华安首板回调策略的同构买点 (归档二 乔帮主 + 华安 2026-03).

    返回候选行 {code, industry, prev_board_count, dd_pct, ...} (字段口径与
    zt 行对齐, 供统一评分装配).
    """
    out: list[dict[str, Any]] = []
    for r in zt_prev:
        code = str(r["code"])
        bc = int(r.get("board_count") or 0)
        if bc < 2:
            continue
        rows = prev_rows_by_code.get(code) or []
        if len(rows) < 2:
            continue
        d_row, prev_row = rows[-1], rows[-2]
        yesterday = previous_trading_day(_dt.date.fromisoformat(d_row.biz_date)).isoformat()
        if prev_row.biz_date != yesterday or not prev_row.is_limit_up:
            continue
        close = closes_today.get(code)
        if close is None or not math.isfinite(close) or close <= 0 or d_row.is_limit_up:
            continue
        # 回调幅度 = 今日收盘距昨日收盘 (涨停日实体基准 = 昨日涨停价涨幅)
        if not math.isfinite(prev_row.close) or prev_row.close <= 0:
            continue
        dd = 1.0 - close / prev_row.close
        if dd < 0 or dd > _LOW_PULL_MAX_DD * d_row.limit_pct:
            continue
        if (
            d_row.amount is None
            or prev_row.amount is None
            or not math.isfinite(d_row.amount)
            or not math.isfinite(prev_row.amount)
            or not 0 < d_row.amount < prev_row.amount
        ):
            continue
        out.append(
            {
                "code": code,
                "name": str(r.get("name") or ""),
                "industry": str(r.get("industry") or ""),
                "board_count": 0,  # 断板日非涨停
                "break_times": None,
                "seal_amount": None,
                "first_seal": "",
                "turnover": r.get("turnover"),
                "float_mv": r.get("float_mv"),
                "prev_board_count": bc,
                "dd_pct": round(dd * 100.0, 2),
            }
        )
    return out


def build_factor_packs(
    cfg: Any,
    st: Any,
    *,
    biz_date: _dt.date,
    zt_today: list[dict[str, Any]],
    zt_prev: list[dict[str, Any]],
    rows_by_code: dict[str, list[stb.BoardRow]],
    closes_today: dict[str, float],
) -> dict[str, Any]:
    """P2 因子装配 (批内实跑; 测试经 pools.run_st_scan 注入整体 fake 或
    直接单测纯函数). 返回 {"catalyst_idx", "leader", "capital", "theme",
    "position", "low_pull", "prev_amount"}.
    """
    iso = biz_date.isoformat()
    rows_by_code = {
        code: [row for row in rows if row.biz_date <= iso] for code, rows in rows_by_code.items()
    }
    current_rows = {
        code: rows for code, rows in rows_by_code.items() if rows and rows[-1].biz_date == iso
    }
    low_pull = low_pull_candidates(zt_prev, closes_today, current_rows)
    all_rows = [dict(row) for row in zt_today] + low_pull
    codes = sorted({str(r["code"]) for r in all_rows})
    # 催化 E1/E2/E3 (catalyst_mapper 权威; 复用 mt 通用接线, 非 mt 专属)
    from my_trader_pkg.intel.mt.catalyst import catalyst_evidence_index

    members = _theme_members_asof(st, biz_date)
    catalyst_idx = catalyst_evidence_index(
        cfg,
        st,
        codes,
        biz_date,
        e3_members=[(r["theme_id"], r["code"], str(r.get("name") or "")) for r in members],
    )
    # ST 盘后扫描按上一交易日取榜，只消费存储层判定的单日机构净额。
    lhb_idx: dict[str, dict[str, Any]] = {}
    prev_bd = previous_trading_day(biz_date)
    lhb_nets: dict[str, set[float]] = {}
    for row in st.lhb_rows(prev_bd):
        if row.get("榜单口径") != LHB_WINDOW_SINGLE_DAY:
            continue
        values = lhb_nets.setdefault(str(row["code"]), set())
        net = row.get("机构买入净额")
        if isinstance(net, (int, float)) and not isinstance(net, bool) and math.isfinite(net):
            values.add(float(net))
    # 多种上榜原因可能覆盖同一交易，禁止重复累加；缺测不覆盖已知，冲突则缺失。
    for code, values in lhb_nets.items():
        lhb_idx[code] = {
            "机构买入净额": next(iter(values)) if len(values) == 1 else None,
            "report_date": prev_bd.isoformat(),
        }
        if len(values) > 1:
            logger.warning("龙虎榜机构净额冲突 %s %s，席位因子降级为缺失", prev_bd, code)
    # 缩量加速判定需要 D-1 成交额 (来自序列)
    prev_amount: dict[str, float] = {}
    for code, rows in current_rows.items():
        if len(rows) >= 2 and rows[-2].biz_date == prev_bd.isoformat():
            amount = rows[-2].amount
            if amount is not None and math.isfinite(amount) and amount > 0:
                prev_amount[code] = amount
    # zt 行的 amount_d 注入 (capital 因子消费)
    for r in all_rows:
        rows = current_rows.get(str(r["code"])) or []
        r["amount_d"] = rows[-1].amount if rows else None
    max_board = max((int(r.get("board_count") or 0) for r in zt_today), default=0)
    return {
        "catalyst_idx": catalyst_idx,
        "leader": leader_factors(zt_today, rows_by_code, max_board),
        "capital": capital_factors(all_rows, prev_amount, lhb_idx),
        "theme": theme_factors(
            st,
            all_rows,
            biz_date,
            catalyst_idx,
            cfg.db_path,
            cluster_rows=zt_today,
            members=members,
        ),
        "position": position_factors(all_rows, rows_by_code, float(cfg.st_float_mv_floor_yi)),
        "low_pull": low_pull,
    }


__all__ = [
    "build_factor_packs",
    "capital_factors",
    "leader_factors",
    "low_pull_candidates",
    "position_factors",
    "scan_static_meta",
    "theme_block_note",
    "theme_block_summary",
    "theme_batch_fields",
    "theme_factors",
    "theme_freshness",
    "theme_stats",
    "stale_trading_days",
    "theme_provenance",
]
