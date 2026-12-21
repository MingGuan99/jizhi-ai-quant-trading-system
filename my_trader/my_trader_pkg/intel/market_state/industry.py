"""MSAS 行业层温度计 (M2) —— SPEC docs/市场状态自适应系统_SPEC_20260910.md §6.3.

行业划分权威 = 同花顺行业二级口径 (§14-4 已裁决 2026-09-11)。成分通道 =
QMT 板块 ``THY2*`` (同花顺二级行业): 实测 98 个板块、5636 只标的,
``ths_industry_summary`` 全部 90 个行业名 ⊆ THY2 名; 一次约 6s 取全, 落盘缓存
(TTL 见 ``constants.INDUSTRY_MEMBERS_TTL_DAYS``)。权威文档依据 ``docs/xtdata.md``
「获取板块列表 / 获取板块成分股列表」。

数据面 (全部只读聚合, 零新增采集):
- 涨停生态: zt_pool 行 (``store.parse_zt_pool_doc`` 权威解析) × THY2 成分 →
  行业内涨停家数 / 最高连板 / 开板占比 (口径 = ``st/indicators.py`` 的 break_rate
  按行业切片, 禁另立) + 行业内晋级率 (码集口径, 见 ``industry_limit_up_ecology``)
- 资金流/广度: ``ths_industry_summary`` (主源) + ``ths_flow_summary``(kind='industry',
  备源, 同 F 面 ``_ths_net_inflow`` 双源兜底纪律)
- 量能比 / 20 日新高新低差: ``market_breadth`` 表 (st 泳道批 16:30 顺带落盘逐票
  事实; 判据在泳道侧 = ``thermometer.new_high_low_flags`` C2 单一权威) → 按 THY2
  成分归并, 见 ``industry_breadth_metrics``
- 热度排行: 当日行业间横截面等权分位 (对标机构 sector heatmap; SPEC §6.3 产出)

PIT 诚实边界 (缺口登记, SPEC §6.3/§9.8):
- **板块成分历史不可得**: ``get_stock_list_in_sector(name, real_timetag)`` 实测对
  2019/2022/2024/2025 各时点恒返回当前成分 (官方参数语义见 ``docs/xtdata.md``,
  本地仅存当前快照) → 历史回放用当前成分近似 (落盘 ``membership_asof`` 标注),
  当日读数无偏; 成分变更季度级, 影子期可接受
- **温度分标定 pending**: ``ths_industry_summary`` 史仅 9 日 (2026-08-19 起) <
  ``INDUSTRY_MIN_BASELINE`` → 时序分位/z 诚实 None, 只出横截面热度; 每日
  ``layers/industry_YYYYMMDD.json`` 落原始计数 —— 该序列自身即未来标定基线
- **广度事实积累自 2026-09-12 起**: ``market_breadth`` 由 st 泳道批逐日落盘
  (中枢不读行情: 禁自读 5200 码, 250 日回放同理) → 更早历史日无行, 量能比/
  新高新低差记 None; 250 日回放深度 = 表内积累起点起算, 缺口台账逐面登记

影子期纪律: 只落盘 + 注记, 零行为消费 (SPEC §6.1 uncalibrated 硬标记)。
"""

from __future__ import annotations

import datetime as _dt
import json
import logging
import math
import sqlite3
from pathlib import Path
from typing import Any

from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.common.tz_utils import now_cn
from my_trader_pkg.intel.source_registry import business_day
from my_trader_pkg.intel.market_state import constants as C
from my_trader_pkg.intel.thermometer import _rank_in

logger = logging.getLogger("intel.market_state.industry")
BANK_INDUSTRY_ID = "THY2银行"

# 静态 SQL (禁动态拼表名/条件 —— SAST B608 纪律)
_SQL_FLOW_MAIN = (
    "SELECT d, board, chg, net_inflow, up_count, down_count FROM ths_industry_summary "
    "WHERE d<=? AND d>=? ORDER BY d"
)
_SQL_FLOW_ALT = (
    "SELECT d, board, chg, net_inflow FROM ths_flow_summary "
    "WHERE kind='industry' AND d<=? AND d>=? ORDER BY d"
)


# ---------------------------------------------------------------------------
# 成分装载 (QMT THY2* = 同花顺二级行业; 缓存 + 诚实降级)
# ---------------------------------------------------------------------------


def members_cache_path(cfg: Any) -> Path:
    return Path(cfg.market_state_dir) / "industry" / "members.json"


def build_industry_members(
    sectors: dict[str, list[str]],
) -> tuple[dict[str, str], dict[str, Any]]:
    """纯函数: {THY2 板块名: [带后缀码]} → ({裸码: 行业名}, meta)。

    多归属 (实测 821/5636 码属 >1 个二级行业) 取**行业名升序首个** —— 确定性
    口径, 跨日/跨次重跑结果一致 (禁随板块返回顺序漂移); 计数落 meta 供审计。
    """
    prefix = C.THS_INDUSTRY_SECTOR_PREFIX
    owners: dict[str, list[str]] = {}
    for sector, codes in sectors.items():
        industry = sector[len(prefix) :] if sector.startswith(prefix) else sector
        if not industry:
            continue
        for code in codes:
            bare = str(code).split(".")[0]
            if len(bare) != 6 or not bare.isdigit():
                continue
            owners.setdefault(bare, []).append(industry)
    members = {code: sorted(v)[0] for code, v in owners.items()}
    meta = {
        "n_sectors": len(sectors),
        "n_codes": len(members),
        "n_multi_owner": sum(1 for v in owners.values() if len(v) > 1),
        "industries": sorted(set(members.values())),
    }
    return members, meta


def fetch_industry_sectors() -> tuple[dict[str, list[str]] | None, str]:
    """QMT THY2* 板块成分直取 → ({板块名: [码]}, note); 不可用 → (None, 原因)。"""
    try:
        from xtquant import xtdata

        names = [
            str(n)
            for n in (xtdata.get_sector_list() or [])
            if str(n).startswith(C.THS_INDUSTRY_SECTOR_PREFIX)
        ]
        if not names:
            return None, "QMT 板块列表无 THY2* (板块分类信息未下载?)"
        sectors: dict[str, list[str]] = {}
        for name in names:
            sectors[name] = [str(c) for c in (xtdata.get_stock_list_in_sector(name) or [])]
        return sectors, "ok"
    except Exception as e:  # xtquant 不可用/QMT 未连接 → 回落缓存 (标 stale)
        logger.debug("THY2 成分装载失败: %r", e)
        return None, f"xtdata 不可用: {e!r}"


def _read_members_cache(path: Path) -> dict[str, Any] | None:
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as e:
        logger.debug("行业成分缓存读取失败 %s: %r", path, e)
        return None
    if not isinstance(payload, dict) or not isinstance(payload.get("members"), dict):
        return None
    return payload


def load_industry_members(
    cfg: Any,
    *,
    ttl_days: int = C.INDUSTRY_MEMBERS_TTL_DAYS,
    refresh: bool = False,
) -> dict[str, Any]:
    """行业成分装载 (TTL 缓存优先, 过期重取; xtdata 不可用回落陈旧缓存并标 stale)。

    缓存 ``asof`` 一律取**取数当刻** (``now_cn``), 与回放业务日无关 —— 历史回放
    与当日跑共用同一份当前成分快照 (板块成分历史不可得, 缺口已登记); 若按回放日
    盖戳, 会把「当前成分」伪装成历史成分, 污染 PIT 审计。
    """
    today = business_day(now=now_cn())
    path = members_cache_path(cfg)
    cached = _read_members_cache(path)
    if not refresh and cached is not None:
        asof = str(cached.get("asof") or "")
        age = _age_days(asof, today)
        if age is not None and 0 <= age <= ttl_days:
            return {**cached, "status": "ok", "stale": False, "cache_age_days": age}

    sectors, note = fetch_industry_sectors()
    if sectors is not None:
        members, meta = build_industry_members(sectors)
        if not members:
            return {
                "status": "insufficient",
                "members": {},
                "meta": meta,
                "note": "THY2 板块成分全空 (板块分类信息未下载?)",
            }
        payload = {
            "asof": today.isoformat(),
            "source": "xtdata:get_stock_list_in_sector(THY2*)",
            "members": members,
            "meta": meta,
        }
        path.parent.mkdir(parents=True, exist_ok=True)
        atomic_write_json(path, payload)
        return {**payload, "status": "ok", "stale": False, "cache_age_days": 0}
    if cached is not None:
        asof = str(cached.get("asof") or "")
        return {
            **cached,
            "status": "ok",
            "stale": True,
            "note": f"xtdata 不可用, 沿用 {asof} 成分缓存 ({note})",
        }
    return {"status": "insufficient", "members": {}, "meta": {}, "note": note}


def _age_days(asof: str, today: _dt.date) -> int | None:
    try:
        return (today - _dt.date.fromisoformat(asof)).days
    except ValueError as e:
        logger.debug("成分缓存 asof 非法 %r: %r", asof, e)
        return None


# ---------------------------------------------------------------------------
# 行业切片聚合 (纯函数; 口径 = st/indicators.py 按行业切片)
# ---------------------------------------------------------------------------


def industry_limit_up_ecology(
    zt_today: list[dict[str, Any]],
    zt_prev: list[dict[str, Any]],
    members: dict[str, str],
    *,
    min_promotion_sample: int = C.INDUSTRY_PROMOTION_MIN_SAMPLE,
    today_available: bool = True,
) -> dict[str, dict[str, Any]]:
    """行业内涨停生态切片 (zt_pool 行 × THY2 成分)。

    - ``limit_up_cnt``: 行业内当日涨停家数
    - ``max_board``: 行业内最高连板数
    - ``break_rate``: 开板占比 = 炸板次数≥1 的涨停股 / 行业内涨停家数 (st
      ``break_rate`` 切片; 任一 ``break_times`` 缺失 → None, 与 st 同纪律
      「未知炸板次数不能当作 0」)
    - ``promotion_rate``: 行业内晋级率 = |D-1 行业涨停 ∩ D 行业涨停| / |D-1 行业
      涨停|; **码集口径** (st 同名字段是「D-1 首板/二板中 D 收盘可算者」收盘样本
      口径, 分母语义不同, 故此处显式命名口径); D-1 样本 < ``min_promotion_sample``
      → None (小样本不下结论)

    ``today_available=False`` (当日 zt 数据面不可读) 时**不为 D-1 行业补零行** ——
    「采集缺失」与「当日真无涨停」不可区分, 补 0 会把缺数据伪装成读数。
    ``today_available=True`` 时, D-1 样本达标的行业若当日无涨停行 (冷日), 显式补
    ``limit_up_cnt=0 / promotion_rate=0.0`` —— 否则整行缺失, 下游回退成 None,
    把「昨日热、今日零晋级」误记为「无数据」并污染基线与研究。
    **但当日桶必须非空**: 若当日行全在无成分归属的码上 (或损坏文档被解析层跳过),
    ``today_bucket`` 为空, 补 0 同样是「无依据的猜测」→ 不补。
    """
    today_bucket = _bucket_by_industry(zt_today, members)
    prev_bucket = _bucket_by_industry(zt_prev, members)
    out: dict[str, dict[str, Any]] = {}
    for industry, rows in today_bucket.items():
        codes = {str(r.get("code") or "") for r in rows}
        boards = [int(r.get("board_count") or 0) for r in rows]
        breaks = [r.get("break_times") for r in rows]
        break_rate: float | None = None
        if all(v is not None and math.isfinite(float(v)) and float(v) >= 0 for v in breaks):
            broken = sum(1 for v in breaks if v is not None and float(v) >= 1)
            break_rate = broken / len(rows) if rows else None
        prev_codes = {str(r.get("code") or "") for r in prev_bucket.get(industry, [])}
        promotion: float | None = None
        if len(prev_codes) >= min_promotion_sample:
            promotion = sum(1 for c in prev_codes if c in codes) / len(prev_codes)
        out[industry] = {
            "limit_up_cnt": len(rows),
            "max_board": max(boards, default=0),
            "break_rate": break_rate,
            "promotion_rate": promotion,
        }
    if today_available and today_bucket:
        for industry, prev_rows in prev_bucket.items():
            if industry in out:
                continue
            prev_codes = {str(r.get("code") or "") for r in prev_rows}
            if len(prev_codes) < min_promotion_sample:
                continue
            out[industry] = {
                "limit_up_cnt": 0,
                "max_board": 0,
                "break_rate": None,
                "promotion_rate": 0.0,
            }
    return out


def _bucket_by_industry(
    rows: list[dict[str, Any]], members: dict[str, str]
) -> dict[str, list[dict[str, Any]]]:
    """按 THY2 成分归行业 (无成分归属的码诚实丢弃, 不猜行业)。"""
    out: dict[str, list[dict[str, Any]]] = {}
    for r in rows:
        industry = members.get(str(r.get("code") or ""))
        if not industry:
            continue
        out.setdefault(industry, []).append(r)
    return out


# ---------------------------------------------------------------------------
# 行业资金流/广度 (THS 双源; 时序分位诚实 pending)
# ---------------------------------------------------------------------------


def industry_flow_series(
    db_path: Path, biz_date: _dt.date, *, lookback_days: int = C.INDUSTRY_FLOW_LOOKBACK_DAYS
) -> dict[str, dict[str, Any]]:
    """每行业 THS 资金流/广度序列 (PIT: 只取 ``d <= biz_date``)。

    返回 ``{行业: {today, today_date, source, hist, hist_n}}``: ``today`` = 当日
    读数 (缺失 → None), ``hist`` = **严格早于当日**的历史行 (分位基线右端点 =
    T−1, SPEC §6.1 C11)。主源 ``ths_industry_summary`` 优先, 备源
    ``ths_flow_summary(kind='industry')`` 补主源断供日 (同 F 面双源纪律)。
    两源均不可读 → 空 dict (调用侧诚实降级)。
    """
    start = (biz_date - _dt.timedelta(days=lookback_days)).isoformat()
    end = biz_date.isoformat()
    from my_trader_pkg.intel.store import read_only_rows

    main: dict[str, dict[str, dict[str, Any]]] = {}
    for sql, source in (
        (_SQL_FLOW_MAIN, "ths_industry_summary"),
        (_SQL_FLOW_ALT, "ths_flow_summary"),
    ):
        try:
            rows = read_only_rows(db_path, sql, (end, start))
        except (sqlite3.OperationalError, sqlite3.DatabaseError) as e:
            logger.debug("行业资金流查询失败 (换备源): %r", e)
            continue
        for r in rows:
            row = dict(r)  # sqlite3.Row → dict: 备源无 up_count/down_count 列时 .get 诚实 None
            board = str(row.get("board") or "").strip()
            if not board:
                continue
            day = str(row.get("d") or "")
            per_day = main.setdefault(board, {})
            if day in per_day:  # 主源优先, 备源不覆盖
                continue
            per_day[day] = {
                "d": day,
                "chg": row.get("chg"),
                "net_inflow": row.get("net_inflow"),
                "up_count": row.get("up_count"),
                "down_count": row.get("down_count"),
                "source": source,
            }
    out: dict[str, dict[str, Any]] = {}
    for board, per_day in main.items():
        days = sorted(per_day)
        today = per_day.get(end)
        hist = [per_day[d] for d in days if d < end]
        out[board] = {
            "today": today,
            "today_date": day_of(today),
            "hist": hist,
            "hist_n": len(hist),
        }
    return out


def day_of(row: dict[str, Any] | None) -> str | None:
    return str(row["d"]) if row else None


def _finite(value: Any) -> float | None:
    try:
        v = float(value)
    except (TypeError, ValueError):
        return None
    return v if math.isfinite(v) else None


def industry_flow_metrics(
    series: dict[str, dict[str, Any]], *, min_baseline: int = C.INDUSTRY_MIN_BASELINE
) -> dict[str, dict[str, Any]]:
    """行业资金流/广度读数 + 时序分位 (基线不足 → 分位 None, 诚实)。

    分位 = ``thermometer._rank_in`` (分位权威, SPEC §6.1 复用); 基线样本
    < ``min_baseline`` → 不下结论 (与 U4/C3 样本门槛同口径)。
    """
    out: dict[str, dict[str, Any]] = {}
    for board, s in series.items():
        today = s.get("today") or {}
        chg = _finite(today.get("chg"))
        net = _finite(today.get("net_inflow"))
        up = _finite(today.get("up_count"))
        down = _finite(today.get("down_count"))
        breadth: float | None = None
        if up is not None and down is not None and (up + down) > 0:
            breadth = up / (up + down)
        hist = s.get("hist") or []
        hist_n = len(hist)
        pct: dict[str, float | None] = {"chg": None, "net_inflow": None}
        if hist_n >= min_baseline:
            for key, value in (("chg", chg), ("net_inflow", net)):
                vals = [v for v in (_finite(h.get(key)) for h in hist) if v is not None]
                if value is not None and len(vals) >= min_baseline:
                    pct[key] = round(_rank_in(vals, value), 4)
        out[board] = {
            "chg": chg,
            "net_inflow_yi": net,
            "up_count": up,
            "down_count": down,
            "breadth": breadth,
            "flow_date": s.get("today_date"),
            "flow_source": today.get("source"),
            "hist_n": hist_n,
            "chg_pct": pct["chg"],
            "net_inflow_pct": pct["net_inflow"],
        }
    return out


# ---------------------------------------------------------------------------
# 横截面热度 (当日行业间分位; SPEC §6.3 热度排行)
# ---------------------------------------------------------------------------


def cross_section_heat(
    rows: dict[str, dict[str, Any]],
    *,
    dims: tuple[str, ...] = C.INDUSTRY_HEAT_DIMS,
    min_pool: int = C.INDUSTRY_HEAT_MIN_POOL,
) -> dict[str, float]:
    """横截面热度分 (0-100): 各维在当日行业间分位 (等权初版, §6.1) 的均值 ×100。

    全部维度「越大越热」(涨停家数/最高连板/净流入/涨跌幅/广度); 缺维跳过 (诚实),
    某维横截面样本 < ``min_pool`` 该维不参与; 全维缺失 → 该行业无热度分。
    """
    pools: dict[str, dict[str, float]] = {}
    for dim in dims:
        pool: dict[str, float] = {}
        for name, rec in rows.items():
            v = _finite(rec.get(dim))
            if v is not None:
                pool[name] = v
        if len(pool) >= min_pool:
            pools[dim] = pool
    out: dict[str, float] = {}
    for name in rows:
        ranks = [
            _rank_in(list(pool.values()), pool[name]) for dim, pool in pools.items() if name in pool
        ]
        if ranks:
            out[name] = round(100.0 * sum(ranks) / len(ranks), 2)
    return out


def industry_artifact_path(cfg: Any, biz_date: _dt.date) -> Path:
    return Path(cfg.market_state_dir) / "layers" / f"industry_{biz_date.strftime('%Y%m%d')}.json"


# ---------------------------------------------------------------------------
# 行业内 20 日新高新低差 + 行业量能比 (st 泳道落盘事实的只读切片)
# ---------------------------------------------------------------------------


def industry_breadth_metrics(
    db_path: Path,
    biz_date: _dt.date,
    members: dict[str, str],
    *,
    min_members: int = C.INDUSTRY_BREADTH_MIN_MEMBERS,
) -> dict[str, Any]:
    """行业内 20 日新高新低差 + 行业量能比 (只读切片, 不重算指标)。

    数据面 = ``market_breadth`` 表 (st 泳道批 16:30 顺带落盘, 见
    ``intel/market_breadth.py``): 中枢**不读行情** (禁自读 5200 码, 250 日回放
    同理), 只按 THY2 成分把泳道判定好的逐票事实归并计数/求和。

    口径 (判据在泳道侧, 中枢只做行业切片):
    - ``nh_cnt`` / ``nl_cnt`` / ``nh_nl_diff``: 行业内创 20 日新高/新低家数及差
      (逐票判据 = ``thermometer.new_high_low_flags`` C2 单一权威); 行业内**可判
      样本** (窗口完整) 为 0 → 三者 None —— 空样本 ≠ 无新高 (与 M1
      ``board_slice_counts`` / ``industry_limit_up_ecology`` 的「空池不记 0」同纪律)。
    - ``vol_ratio``: 行业当日成交额合计 ÷ 行业基线额合计, 基线 = **同票同窗**
      前 20 根 bar 均额 (Σ当日 ÷ Σ基线; 线性恒等 = 逐票量比按额加权); 可用成员
      < ``min_members`` → None (小样本不下结论)。

    返回 ``{"status", "note", "rows": {行业: {...}}, "n_codes", "n_industries",
    "date"}``; 表不可读 → status="unreadable", 表存在但当日无行 (批次未覆盖/接线前
    历史日) → status="insufficient" (两者都只注记, 禁把缺数据记 0)。
    """
    from my_trader_pkg.intel import store as _store

    empty: dict[str, Any] = {
        "status": "insufficient",
        "rows": {},
        "n_codes": 0,
        "n_industries": 0,
        "date": biz_date.isoformat(),
    }
    try:
        breadth = _store.read_market_breadth(db_path, biz_date)
    except (sqlite3.OperationalError, sqlite3.DatabaseError) as e:
        logger.warning("广度事实读取失败 (行业量能比/新高新低差降级): %r", e)
        return {**empty, "status": "unreadable", "note": f"market_breadth 不可读: {e!r}"}
    if not breadth:
        return {
            **empty,
            "note": "当日无广度事实 (st 泳道批未覆盖/本表接线前的历史日) → 记 None 不记 0",
        }

    buckets: dict[str, list[dict[str, Any]]] = {}
    n_mapped = 0
    for r in breadth:
        industry = members.get(str(r.get("code") or ""))
        if not industry:
            continue  # 无成分归属的码诚实丢弃 (不猜行业, 同 _bucket_by_industry)
        buckets.setdefault(industry, []).append(r)
        n_mapped += 1

    rows: dict[str, dict[str, Any]] = {}
    for industry, items in buckets.items():
        evaluated = [r for r in items if r.get("is_new_high_20") is not None]
        nh: int | None = None
        nl: int | None = None
        if evaluated:
            nh = sum(1 for r in evaluated if int(r["is_new_high_20"]) == 1)
            nl = sum(1 for r in evaluated if int(r["is_new_low_20"] or 0) == 1)
        pairs = [
            (float(r["amount"]), float(r["amount_base_20"]))
            for r in items
            if r.get("amount") is not None
            and r.get("amount_base_20") is not None
            and float(r["amount_base_20"]) > 0
        ]
        vol_ratio: float | None = None
        vol_n = len(pairs)
        if vol_n >= min_members:
            base_sum = sum(p[1] for p in pairs)
            if base_sum > 0:
                vol_ratio = round(sum(p[0] for p in pairs) / base_sum, 4)
        rows[industry] = {
            "nh_cnt": nh,
            "nl_cnt": nl,
            "nh_nl_diff": (nh - nl) if nh is not None and nl is not None else None,
            "vol_ratio": vol_ratio,
            "vol_n": vol_n,
            "breadth_n": len(items),
            "breadth_eval_n": len(evaluated),
        }
    return {
        "status": "ok",
        "rows": rows,
        "n_codes": len(breadth),
        "n_mapped": n_mapped,
        "n_industries": len(rows),
        "date": biz_date.isoformat(),
        "note": "st 泳道批顺带落盘事实 (market_breadth) 的行业切片; 判据在泳道侧, 中枢只归并",
    }


# ---------------------------------------------------------------------------
# 主入口 (日频批调用; 任何一段缺失都不炸中枢)
# ---------------------------------------------------------------------------


def _bank_reading(
    rows: dict[str, dict[str, Any]],
    ranked: list[dict[str, Any]],
    members: dict[str, str],
    membership: dict[str, Any],
    biz_date: _dt.date,
) -> dict[str, Any] | None:
    name = BANK_INDUSTRY_ID.removeprefix("THY2")
    row = rows.get(name)
    if row is None:
        return None
    codes = sorted(code for code, industry in members.items() if industry == name)
    heat = row.get("heat") if row["status"] == "ok" else None
    rank = next((rank for rank, item in enumerate(ranked, 1) if item["industry"] == name), None)
    return {
        **row,
        "kind": "industry",
        "qualified_id": BANK_INDUSTRY_ID,
        "name": "银行股温度（同花顺二级行业热度）",
        "source_date": biz_date.isoformat(),
        "available_at": now_cn().isoformat(),
        "metric_version": "ths_industry_heat_v1",
        "metric_unit": "0-100",
        "source_cutoff_proven": False,
        "status": "ok" if heat is not None else "insufficient",
        "heat": heat,
        "heat_rank": rank if heat is not None else None,
        "ranked_n": len(ranked),
        "membership": membership,
        "member_codes": codes,
        "coverage": {
            "expected_n": len(codes),
            "breadth_n": row["breadth_n"],
            "breadth_eval_n": row["breadth_eval_n"],
            "vol_n": row["vol_n"],
        },
    }


def industry_daily_metrics(cfg: Any, biz_date: _dt.date) -> dict[str, Any]:
    """M2 行业层日频装配: 成分 × (涨停生态 + 资金流/广度) → 热度排行 + 全行业表落盘。

    返回状态 dict 进状态快照 ``layers.industry``; 全行业明细落
    ``layers/industry_YYYYMMDD.json`` (状态快照保持精简, 研究侧读明细)。
    影子期: ``calibration`` 恒 uncalibrated (温度分标定 pending, 零行为消费)。
    """
    members_ctx = load_industry_members(cfg)
    members: dict[str, str] = members_ctx.get("members") or {}
    if not members:
        return {
            "status": "insufficient",
            "note": str(members_ctx.get("note") or "THS 行业成分不可得"),
            "calibration": "uncalibrated",
        }

    from my_trader_pkg.intel import store as _store

    zt_status = "ok"
    try:
        zt_today = _store.read_zt_pool_rows(cfg.db_path, biz_date)
    except (sqlite3.OperationalError, sqlite3.DatabaseError) as e:
        logger.warning("zt_pool 行读取失败 (行业涨停生态降级): %r", e)
        zt_today = []
        zt_status = "unreadable"
    # 空池 ≠ 无涨停 (M1 board_slice_counts/industry_limit_up 同口径): 采集缺失与
    # 「当日真无涨停」在文档层面不可区分 → 一律按缺数据 (limit_up_cnt=None), 禁记 0
    if not zt_today and zt_status == "ok":
        zt_status = "insufficient"
    try:
        prev_date = _store.read_zt_pool_prev_date(cfg.db_path, biz_date)
    except (sqlite3.OperationalError, sqlite3.DatabaseError) as e:
        logger.debug("zt_pool 前日锚读取失败: %r", e)
        prev_date = None
    zt_prev: list[dict[str, Any]] = []
    if prev_date is not None:
        try:
            zt_prev = _store.read_zt_pool_rows(cfg.db_path, prev_date)
        except (sqlite3.OperationalError, sqlite3.DatabaseError) as e:
            logger.debug("zt_pool 前日行读取失败: %r", e)
            zt_prev = []

    ecology = industry_limit_up_ecology(
        zt_today, zt_prev, members, today_available=(zt_status == "ok")
    )
    series = industry_flow_series(cfg.db_path, biz_date)
    flows = industry_flow_metrics(series)
    breadth_ctx = industry_breadth_metrics(cfg.db_path, biz_date, members)
    breadth: dict[str, dict[str, Any]] = breadth_ctx["rows"]

    no_lu = {"limit_up_cnt": 0, "max_board": 0, "break_rate": None, "promotion_rate": None}
    unknown_lu: dict[str, Any] = dict.fromkeys(no_lu)
    fallback = no_lu if zt_status == "ok" else unknown_lu
    # 广度维缺数据 → 全 None (空样本 ≠ 无新高/无成交, 禁记 0; 与 unknown_lu 同纪律)
    no_breadth: dict[str, Any] = {
        "nh_cnt": None,
        "nl_cnt": None,
        "nh_nl_diff": None,
        "vol_ratio": None,
        "vol_n": 0,
        "breadth_n": 0,
        "breadth_eval_n": 0,
    }

    industries = sorted(set(members.values()))
    rows: dict[str, dict[str, Any]] = {}
    for industry in industries:
        rec: dict[str, Any] = {"industry": industry}
        rec.update(ecology.get(industry, fallback))
        flow = flows.get(industry)
        if flow is not None:
            rec.update(flow)
        rec.update(breadth.get(industry, no_breadth))
        has_any = bool(
            (
                flow
                and flow.get("flow_date")
                and any(flow.get(key) is not None for key in ("chg", "net_inflow_yi", "breadth"))
            )
            or ecology.get(industry)
            or rec.get("nh_nl_diff") is not None
            or rec.get("vol_ratio") is not None
        )
        rec["status"] = "ok" if has_any else "no_data"
        rows[industry] = rec

    heat = cross_section_heat(rows)
    for name, score in heat.items():
        rows[name]["heat"] = score

    ranked = sorted(
        ({"industry": k, **v} for k, v in rows.items() if "heat" in v),
        key=lambda r: (-float(r["heat"]), str(r["industry"])),
    )
    baseline_n = max((int(v.get("hist_n") or 0) for v in flows.values()), default=0)
    leaders: list[dict[str, Any]] = []
    for name, rec in rows.items():
        count = rec.get("limit_up_cnt")
        if isinstance(count, int) and count > 0:
            leaders.append(
                {"industry": name, "limit_up_cnt": count, "max_board": rec.get("max_board")}
            )
    limit_up_leaders = sorted(leaders, key=lambda r: (-int(r["limit_up_cnt"]), str(r["industry"])))
    membership: dict[str, Any] = {
        "asof": members_ctx.get("asof"),
        "stale": bool(members_ctx.get("stale")),
        "source": members_ctx.get("source"),
        "n_codes": (members_ctx.get("meta") or {}).get("n_codes"),
        "n_multi_owner": (members_ctx.get("meta") or {}).get("n_multi_owner"),
        "n_industries": len(industries),
        "pit_membership": False,
        "note": "板块成分历史不可得 → 历史回放用当前成分近似 (SPEC §6.3 缺口)",
    }
    artifact = {
        "date": biz_date.isoformat(),
        "schema_version": C.SCHEMA_VERSION,
        "calibration": "uncalibrated",
        "industry_authority": "THS 二级行业 (QMT THY2* 成分, §14-4 裁决)",
        "membership": membership,
        "zt_status": zt_status,
        "breadth": {
            "source": "market_breadth (st 泳道批 16:30 顺带落盘, SPEC §6.3 缺口接线)",
            "status": breadth_ctx["status"],
            "date": breadth_ctx["date"],
            "n_codes": breadth_ctx["n_codes"],
            "n_mapped": breadth_ctx.get("n_mapped", 0),
            "n_industries": breadth_ctx["n_industries"],
            "note": breadth_ctx.get("note", ""),
        },
        "baseline": {"n": baseline_n, "need": C.INDUSTRY_MIN_BASELINE, "unit": "交易日"},
        "rows": rows,
    }
    path = industry_artifact_path(cfg, biz_date)
    bank = _bank_reading(rows, ranked, members, membership, biz_date)
    has_facts = any(rec["status"] == "ok" for rec in rows.values())
    if has_facts:
        if bank is not None:
            artifact["bank"] = bank
        atomic_write_json(path, artifact)

    gaps = [
        "板块成分历史不可得 → 历史回放成分近似 (membership_asof 标注)",
        "广度事实 (量能比/新高新低差) 自 2026-09-12 接线起逐日积累: 更早历史日无行 → 记 None"
        " (250 日回放深度 = 表内积累起点起算, SPEC §9.8 逐面登记)",
    ]
    if breadth_ctx["status"] != "ok":
        gaps.append(
            f"当日广度事实缺数据 ({breadth_ctx['status']}) → 量能比/新高新低差记 None (不记 0)"
        )
    if zt_status != "ok":
        gaps.append(f"当日 zt_pool 涨停生态缺数据 ({zt_status}) → 行业涨停维记 None (不记 0)")
    if members_ctx.get("note"):
        gaps.append(str(members_ctx["note"]))

    return {
        "status": "ok" if has_facts else "insufficient",
        "calibration": "uncalibrated",
        "industry_authority": "THS 二级行业 (QMT THY2* 成分)",
        "n_industries": len(industries),
        "n_with_limit_up": len(limit_up_leaders),
        "n_with_flow": sum(1 for v in flows.values() if v.get("flow_date")),
        "n_with_breadth": sum(1 for v in breadth.values() if v.get("nh_nl_diff") is not None),
        "breadth_status": breadth_ctx["status"],
        "zt_status": zt_status,
        "mainline_industry": limit_up_leaders[0]["industry"] if limit_up_leaders else None,
        "industry_limit_up": {r["industry"]: r["limit_up_cnt"] for r in limit_up_leaders[:10]},
        "limit_up_leaders": limit_up_leaders[: C.INDUSTRY_TOP_N],
        # 热度榜字段名用 heat_rank (非 top): 与概念层 (M3) 的题材榜 (temperature_rank)
        # 区分 —— 两层共用同一前端 MsasLayerNote 类型, 同名异形易误读
        # (概念层曾有 legacy `top`=theme_intensity 头部, 2026-09-13 已随死代码清除)
        "heat_rank": ranked[: C.INDUSTRY_TOP_N],
        "temperature": {
            "status": "pending_calibration",
            "baseline_n": baseline_n,
            "need": C.INDUSTRY_MIN_BASELINE,
            "note": "时序温度待标定，横截面热度按当日可得事实计算",
        },
        "membership": artifact["membership"],
        "bank": bank,
        "gaps": gaps,
        "artifact": path.relative_to(Path(cfg.market_state_dir)).as_posix() if has_facts else None,
    }


__all__ = [
    "BANK_INDUSTRY_ID",
    "members_cache_path",
    "build_industry_members",
    "fetch_industry_sectors",
    "load_industry_members",
    "industry_limit_up_ecology",
    "industry_flow_series",
    "industry_flow_metrics",
    "industry_breadth_metrics",
    "cross_section_heat",
    "industry_artifact_path",
    "industry_daily_metrics",
]
