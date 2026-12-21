"""股票池 UI 分析查询 —— 漏斗 / 差集 / 溯源 / 证据 / 分布 / 容量 / cohort / 跨户持仓.

自 ``pools_ui.py`` 第二刀拆出（P2-17 大文件拆分, 2026-10-24）; 唯一消费入口仍是
``my_trader_pkg.intel.pools_ui`` 薄壳的 re-export, 外部禁止直连本模块.

缝约定: 测试面大量经 ``pools_ui.<name>`` 做 monkeypatch（``load_members`` /
``diff_pools`` / ``_read_json`` 等）。凡属缝符号, 本模块内调用点一律写成函数级
``from my_trader_pkg.intel.pools_ui import <缝>`` —— 调用时取壳属性现值, 补丁可见;
禁止裸名调用（补丁不可见）, 禁止模块级导入壳（回环）。本模块自有函数互调
（evidence→funnel/pool_conflicts、capacity→_parse_position_cap、attach→sim_holders）
保持裸名直调, 与拆分前同模块语义一致; 测试对这些名字无 setattr 缝（已核）.
"""

from __future__ import annotations

import logging
import time as _time
from datetime import date
from typing import Any

from my_trader_pkg.intel.config import IntelConfig
from my_trader_pkg.intel.pools_ui_registry import (
    POOL_REGISTRY,
    PoolUiError,
    get_spec,
    normalize_code,
)

logger = logging.getLogger("intel.pools_ui")


def _load_view(pool_id: str, d: date | None, cfg: IntelConfig) -> dict[str, Any]:
    """分析接口与目录/成员页同口径取数。

    RD-09（2026-11-24 审计）：省略日期 = 默认视图，逐池取使用日 T 与来源日 D
    （``load_current_members``，与 ``/api/pools/members`` 同一函数）；显式日期按该日读取。
    旧实现默认把今天的 T 直传 ``load_members``，盘前 D 盘后产物被读成「缺失」。
    """
    from my_trader_pkg.intel.pools_ui import load_current_members, load_members

    if d is None:
        return load_current_members(pool_id, cfg=cfg)
    return load_members(pool_id, d, cfg=cfg)


def _use_day(d: date | None, node: dict[str, Any]) -> date:
    """默认视图的使用日取自节点（读取时刻已定），显式日期原样返回。"""
    if d is not None:
        return d
    stamp = node.get("use_biz_date") or node.get("biz_date")
    if isinstance(stamp, str) and len(stamp) == 8 and stamp.isdigit():
        return date(int(stamp[:4]), int(stamp[4:6]), int(stamp[6:8]))
    from my_trader_pkg.intel.pools_ui import now_cn
    from my_trader_pkg.intel.source_registry import business_day

    return business_day(now=now_cn())


def funnel(d: date | None, *, cfg: IntelConfig | None = None) -> dict[str, Any]:
    cfg = cfg or IntelConfig.from_env()
    primary = _load_view("chain.primary", d, cfg)["node"]
    mid = _load_view("chain.mid", d, cfg)["node"]
    high = _load_view("chain.high", d, cfg)["node"]
    day = _use_day(d, primary)
    p, m, h = primary["count"], mid["count"], high["admitted_n"]

    def _rate(num: int, den: int) -> float | None:
        if den <= 0:
            return None
        return round(num / den, 4)

    def _produced(node: dict[str, Any]) -> bool:
        """RDC-01（20261203 主链审计）：缺失/不可用/降级不是「0 条」。

        旧实现只判分母 >0，把「中级池当日未产出」渲染成 0/229=0% 转化 ——
        用户/每日验收会读成「中级池把候选全淘汰了」，实际是槽位漏跑。
        阶段产物不可用时该段转化率返回 None（未知），不应以 0 冒充结论。
        """
        if not node.get("exists"):
            return False
        if node.get("load_error") or node.get("degraded"):
            return False
        return node.get("sla_state") not in {"缺失", "不可用", "降级"}

    mid_ok = _produced(mid)
    high_ok = _produced(high)
    return {
        "date": day.strftime("%Y%m%d"),
        "primary": primary,
        "mid": mid,
        "high": high,
        "rates": {
            "primary_to_mid": _rate(m, p) if mid_ok else None,
            "mid_to_high": _rate(h, m) if (mid_ok and high_ok) else None,
            "primary_to_high": _rate(h, p) if high_ok else None,
        },
    }


def diff_pools(
    left_id: str,
    right_id: str,
    d: date | None,
    *,
    cfg: IntelConfig | None = None,
) -> dict[str, Any]:
    cfg = cfg or IntelConfig.from_env()
    left = _load_view(left_id, d, cfg)
    right = _load_view(right_id, d, cfg)
    left_map = {r["code"]: r for r in left["members"] if r.get("code")}
    right_map = {r["code"]: r for r in right["members"] if r.get("code")}
    entered = sorted(set(right_map) - set(left_map))
    stayed = sorted(set(left_map) & set(right_map))
    exited = sorted(set(left_map) - set(right_map))
    return {
        "date": _use_day(d, left["node"]).strftime("%Y%m%d"),
        "left": left["node"],
        "right": right["node"],
        "entered": [right_map[c] for c in entered],
        "stayed": [right_map[c] for c in stayed],
        "exited": [left_map[c] for c in exited],
        "counts": {"entered": len(entered), "stayed": len(stayed), "exited": len(exited)},
    }


def member_trace(code: str, d: date | None, *, cfg: IntelConfig | None = None) -> dict[str, Any]:
    bare, instrument_id, unresolved = normalize_code(code)
    if not bare:
        raise PoolUiError("code 必须是 6 位 A 股代码")
    cfg = cfg or IntelConfig.from_env()
    hits: list[dict[str, Any]] = []
    use_day = d
    for spec in POOL_REGISTRY:
        if spec.source_kind in {"frontend", "universes"}:
            continue
        loaded = _load_view(spec.pool_id, d, cfg)
        use_day = use_day or _use_day(d, loaded["node"])
        row = next((r for r in loaded["members"] if r.get("code") == bare), None)
        if row is not None:
            hits.append({"pool_id": spec.pool_id, "lane": spec.lane, "family": spec.family, **row})
    return {
        "date": _use_day(use_day, {}).strftime("%Y%m%d"),
        "code": bare,
        "instrument_id": instrument_id,
        "unresolved": unresolved,
        "pools": hits,
    }


def evidence(pool_id: str, d: date | None, *, cfg: IntelConfig | None = None) -> dict[str, Any]:
    from my_trader_pkg.intel.pools_ui import _read_json

    cfg = cfg or IntelConfig.from_env()
    loaded = _load_view(pool_id, d, cfg)
    node = loaded["node"]
    d = _use_day(d, node)
    # B06 审计 A-B06-2: scale 帽按域取 —— pool_soft_cap/hard_cap 是情报新闻池纪律
    # (config 注释自证), st 泳道从未定义 30/200; st.scan 36 只正常初筛曾被标
    # 「已超过软上限」。st.core 的域级纪律 = st_core_max (§8.2 头部容量)。
    # bc 泳道同构沿用 (SPEC 20260912 §6.9: 初筛层无只数帽, 核心池 3~8 是 P4 域),
    # 否则 bc_scan 正常初筛会被同一误报标「已超过软上限 30」。
    _ST_CORE_ID = "st.core"
    if pool_id in ("st.scan", "st.watch", "bc.scan"):
        scale: dict[str, Any] = {"count": node["count"], "soft_cap": None, "hard_cap": None}
    elif pool_id == _ST_CORE_ID:
        scale = {
            "count": node["count"],
            "soft_cap": int(cfg.st_core_max),
            "hard_cap": None,
        }
    else:
        scale = {
            "count": node["count"],
            "soft_cap": cfg.pool_soft_cap,
            "hard_cap": cfg.pool_hard_cap,
        }
    out: dict[str, Any] = {
        "pool_id": pool_id,
        "date": d.strftime("%Y%m%d"),
        "node": node,
        "reconcile": {"available": False, "reason": "无对账样本"},
        "validate": {"available": False, "reason": "报告缺失"},
        "calibrate": {"available": False, "reason": "报告缺失"},
        "scale": scale,
        "exits": [],
        "funnel": None,
    }
    if cfg.db_path.exists():
        try:
            from my_trader_pkg.intel.store import IntelStore

            # RD-N01：GET 读取不得建库、迁移或切 WAL；未初始化库按读失败返回。
            with IntelStore.open_read_only(cfg.db_path) as store:
                daily = store.reconcile_daily(d, window=20)
                acc = store.rolling_accuracy(d, window=20)
                if daily:
                    last = daily[-1]
                    out["reconcile"] = {
                        "available": True,
                        "today_n": last["n"],
                        "today_hits": last["hits"],
                        "rolling": daily,
                        "rolling_accuracy": acc if acc >= 0 else None,
                    }
                else:
                    out["reconcile"] = {"available": False, "reason": "无对账样本"}
                if pool_id == "chain.primary":
                    out["exits"] = store.exited_on(d)
        except Exception as exc:
            logger.warning("pools_ui: 对账读取失败: %r", exc)
            out["reconcile"] = {"available": False, "reason": "对账读取失败"}
    vpath = cfg.report_dir / f"validate_P2_{d.isoformat()}.json"
    cpath = cfg.report_dir / f"calibrate_P2_{d.isoformat()}.json"
    vp, verr = _read_json(vpath)
    if verr:
        logger.warning("pools_ui: validate 报告不可读: %r", verr)
        out["validate"] = {"available": False, "reason": "报告不可读"}
    elif vp is None:
        out["validate"] = {"available": False, "reason": "报告缺失"}
    else:
        ready = bool(vp.get("conclusion_ready"))
        out["validate"] = {
            "available": True,
            "conclusion_ready": ready,
            "snapshot_days": vp.get("snapshot_days"),
            "ic_1d": vp.get("ic_1d") if ready else None,
            "excess_1d_pp": vp.get("excess_1d_pp") if ready else None,
            "baseline_mean": vp.get("baseline_mean") if ready else None,
            "verdict": vp.get("verdict") or vp.get("note") or "样本不足，不下结论",
            "reason": None if ready else (vp.get("verdict") or "样本不足，不下结论"),
        }
    cp, cerr = _read_json(cpath)
    if cerr:
        logger.warning("pools_ui: calibrate 报告不可读: %r", cerr)
        out["calibrate"] = {"available": False, "reason": "报告不可读"}
    elif cp is None:
        out["calibrate"] = {"available": False, "reason": "报告缺失"}
    else:
        ready = bool(cp.get("conclusion_ready"))
        out["calibrate"] = {
            "available": True,
            "conclusion_ready": ready,
            "snapshot_days": cp.get("snapshot_days"),
            "payload": cp if ready else None,
            "reason": None if ready else (cp.get("verdict") or "样本不足，不下结论"),
        }
    if pool_id.startswith("chain."):
        out["funnel"] = funnel(d, cfg=cfg)
    rows = loaded["members"]
    out["theme_hhi"] = theme_concentration(rows)
    out["industry"] = industry_distribution(rows)
    out["position_overlap"] = {"available": False, "reason": "持仓通道未接入"}
    out["conflicts"] = pool_conflicts(pool_id, rows, d, cfg=cfg)
    out["cohort"] = {"available": False, "reason": "无行情，无法计算淘汰组表现"}
    out["universe"] = universe_summary(d, cfg=cfg)
    out["cohort_stats"] = cohort_evidence(d, cfg=cfg)
    out["capacity"] = {"available": False, "reason": "无组合规模或当日可投域快照"}
    _soft = scale.get("soft_cap")
    _hard = scale.get("hard_cap")
    out["scale"]["truncated_n"] = (
        max(0, int(node["count"]) - int(_hard)) if _hard is not None else 0
    )
    out["scale"]["over_soft"] = _soft is not None and int(node["count"]) > int(_soft)
    return out


def industry_distribution(rows: list[dict[str, Any]]) -> dict[str, Any]:
    """行业分布 + 映射覆盖率; 覆盖率为 0 则不下结论, 禁止占位数字."""
    from collections import Counter

    try:
        from my_trader_pkg.market.sector_map import get_sector
    except Exception as exc:
        return {"available": False, "reason": f"行业映射不可用: {exc}"}
    labels: list[str] = []
    mapped = 0
    for row in rows:
        inst = str(row.get("instrument_id") or "")
        code = str(row.get("code") or "")
        key = inst or code
        if not key:
            continue
        sector = get_sector(key)
        labels.append(sector)
        if sector != "其他":
            mapped += 1
    n = len(labels)
    if n == 0:
        return {"available": False, "reason": "无成分可映射"}
    if mapped == 0:
        return {
            "available": False,
            "reason": f"行业映射覆盖率 0/{n}，不下结论",
            "coverage": 0.0,
            "n": n,
        }
    counts = Counter(labels)
    return {
        "available": True,
        "coverage": round(mapped / n, 4),
        "n": n,
        "mapped": mapped,
        "top": [
            {"industry": name, "n": cnt, "share": round(cnt / n, 4)}
            for name, cnt in counts.most_common(8)
        ],
    }


def theme_concentration(rows: list[dict[str, Any]]) -> dict[str, Any]:
    """题材集中度 HHI; 无 theme_id 则不可用, 禁止占位数字."""
    from collections import Counter

    themes = [str(r.get("theme_id")) for r in rows if r.get("theme_id")]
    if not themes:
        return {"available": False, "reason": "无 theme_id"}
    counts = Counter(themes)
    n = len(themes)
    hhi = sum((v / n) ** 2 for v in counts.values())
    top = counts.most_common(5)
    return {
        "available": True,
        "hhi": round(hhi, 4),
        "n_themes": len(counts),
        "concentrated": hhi >= 0.25,
        "top": [{"theme_id": k, "n": v, "share": round(v / n, 4)} for k, v in top],
    }


def universe_summary(d: date, *, cfg: IntelConfig | None = None) -> dict[str, Any]:
    """可投域规模/排除分布/覆盖率 (股票池建设 SPEC 20260824 §7, /api/pools/universe)."""
    cfg = cfg or IntelConfig.from_env()
    if not cfg.db_path.exists():
        return {"available": False, "reason": "无本地库"}
    from my_trader_pkg.intel.store import read_universe_summary

    # P2-38 扩面：只读走 read_only_rows 短命连接，不构造 IntelStore（写副作用/锁等待面）。
    try:
        return read_universe_summary(
            cfg.db_path, d, detail_coverage_floor=cfg.universe_detail_coverage_floor
        )
    except Exception as exc:
        # B2-02 (J4 切片6, 2026-10-25): 异常原文（库路径/SQL/OSError 细节）不得经
        # reason 原样回传前端；固定 reason + 原文只进 WARNING 日志。
        logger.warning("universe_summary 只读查询失败 (biz_date=%s): %s", d, exc)
        return {"available": False, "reason": "本地库读取失败"}


def cohort_evidence(
    d: date,
    *,
    layer: str | None = None,
    cfg: IntelConfig | None = None,
) -> dict[str, Any]:
    """淘汰 cohort 周度统计 (SPEC §9.2, /api/pools/cohorts); 无样本诚实不可用."""
    cfg = cfg or IntelConfig.from_env()
    if not cfg.db_path.exists():
        return {"available": False, "reason": "无本地库"}
    from my_trader_pkg.intel.store import read_cohort_rows

    # P2-38 扩面：只读走 read_only_rows 短命连接，不构造 IntelStore。
    try:
        rows = read_cohort_rows(cfg.db_path, layer)
    except Exception as exc:
        # B2-02: 同 universe_summary——固定 reason + 原文只进日志。
        logger.warning("cohort_evidence 只读查询失败 (biz_date=%s, layer=%r): %s", d, layer, exc)
        return {"available": False, "reason": "本地库读取失败"}
    return {
        "available": bool(rows),
        "reason": None if rows else "周度 cohort 尚未积累 (样本不足)",
        "date": d.isoformat(),
        "layer": layer,
        "rows": rows,
    }


def position_overlap(
    rows: list[dict[str, Any]], positions: list[dict[str, Any]] | None, *, detail: bool = True
) -> dict[str, Any]:
    """池成员与当前持仓的重叠 (detail=False 时只出计数, 不列具体票 —— viewer 脱敏)."""
    if positions is None:
        return {"available": False, "reason": "持仓通道未接入"}
    pool_codes = {str(r.get("code") or "") for r in rows if r.get("code")}
    held: list[dict[str, Any]] = []
    for pos in positions:
        raw = pos.get("instrument_id") or pos.get("code") or pos.get("symbol")
        code, inst, _ = normalize_code(raw)
        if code and code in pool_codes:
            held.append(
                {
                    "code": code,
                    "instrument_id": inst or pos.get("instrument_id"),
                    "quantity": pos.get("quantity") or pos.get("qty"),
                }
            )
    out: dict[str, Any] = {"available": True, "count": len(held)}
    if detail:
        out["items"] = held
    return out


def pool_conflicts(
    pool_id: str,
    rows: list[dict[str, Any]],
    d: date,
    *,
    cfg: IntelConfig,
) -> dict[str, Any]:
    """同代码在本池准入、在限制名单或另一池否决."""
    from my_trader_pkg.intel.pools_ui import load_members

    items: list[dict[str, Any]] = []
    admitted_codes = {
        str(r.get("code") or "") for r in rows if r.get("code") and r.get("admitted") is not False
    }
    if not admitted_codes:
        return {"available": True, "count": 0, "items": []}
    try:
        from my_trader_pkg.risk.restricted_list import get_restricted_list_manager

        mgr = get_restricted_list_manager()
        for row in rows:
            code = str(row.get("code") or "")
            inst = row.get("instrument_id")
            if not code or code not in admitted_codes or not inst:
                continue
            result = mgr.check(instrument_id=str(inst), side="BUY")
            if not result.allowed:
                items.append(
                    {
                        "code": code,
                        "kind": "restricted",
                        "reason": result.reason or "限制名单",
                    }
                )
    except Exception as exc:
        logger.warning("pools_ui: 限制名单不可用: %r", exc)
        return {"available": False, "reason": "限制名单不可用"}
    others = ("chain.high", "ebb.mid", "chain.mid")
    for other_id in others:
        if other_id == pool_id:
            continue
        try:
            other = load_members(other_id, d, cfg=cfg)
        except PoolUiError as exc:
            logger.info("池间冲突: %s 不可用: %s", other_id, exc)
            continue
        for row in other["members"]:
            code = str(row.get("code") or "")
            if code and code in admitted_codes and row.get("veto"):
                items.append(
                    {
                        "code": code,
                        "kind": "cross_pool_veto",
                        "reason": f"{other_id} 否决",
                    }
                )
    return {"available": True, "count": len(items), "items": items}


def cohort_performance(
    pool_id: str,
    d: date,
    *,
    cfg: IntelConfig | None = None,
    quote_lookup: Any | None,
) -> dict[str, Any]:
    """上层淘汰 vs 准入组当日涨跌均值; 无行情则不可用."""
    from my_trader_pkg.intel.pools_ui import diff_pools

    spec = get_spec(pool_id)
    if not spec.upstream:
        return {"available": False, "reason": "无上一层, 无法做淘汰对照"}
    if quote_lookup is None:
        return {"available": False, "reason": "无行情，无法计算淘汰组表现"}
    cfg = cfg or IntelConfig.from_env()
    try:
        body = diff_pools(spec.upstream[0], pool_id, d, cfg=cfg)
    except PoolUiError as exc:
        return {"available": False, "reason": str(exc)}
    admitted_rows = body.get("stayed") or []
    exited_rows = body.get("exited") or []
    if not admitted_rows and not exited_rows:
        return {"available": False, "reason": "无对照样本"}

    def _mean_pct(group: list[dict[str, Any]]) -> tuple[float | None, int, int]:
        vals: list[float] = []
        missing = 0
        for row in group:
            inst = row.get("instrument_id")
            quote = quote_lookup(inst) if inst else None
            if quote is None:
                missing += 1
                continue
            last = float(getattr(quote, "last_price", 0) or 0)
            prev = float(getattr(quote, "pre_close", 0) or 0)
            if last <= 0 or prev <= 0:
                missing += 1
                continue
            vals.append((last / prev - 1.0) * 100.0)
        if not vals:
            return None, 0, missing
        return round(sum(vals) / len(vals), 4), len(vals), missing

    adm_mean, adm_n, adm_miss = _mean_pct(admitted_rows)
    ex_mean, ex_n, ex_miss = _mean_pct(exited_rows)
    if adm_mean is None and ex_mean is None:
        return {"available": False, "reason": "对照样本无可用行情"}
    return {
        "available": True,
        "upstream": spec.upstream[0],
        "admitted": {"mean_pct": adm_mean, "n": adm_n, "missing": adm_miss},
        "exited": {"mean_pct": ex_mean, "n": ex_n, "missing": ex_miss},
        "spread_pp": (
            round(adm_mean - ex_mean, 4) if adm_mean is not None and ex_mean is not None else None
        ),
    }


def capacity_vs_turnover(
    rows: list[dict[str, Any]],
    *,
    d: date,
    cfg: IntelConfig | None = None,
    portfolio_nav: float | None,
) -> dict[str, Any]:
    """单票容量预检 (股票池建设 SPEC 20260824 §10.3): 仓位金额 vs
    ADV 参与度预算 (adv_20d × participation_limit), 数据源 = 可投域
    快照 (有历史, 无实时行情依赖); 快照缺失/无组合规模诚实不可用."""
    cfg = cfg or IntelConfig.from_env()
    if portfolio_nav is None or portfolio_nav <= 0:
        return {"available": False, "reason": "无组合规模"}
    if not cfg.db_path.exists():
        return {"available": False, "reason": "无本地库"}
    from my_trader_pkg.intel.store import IntelStore

    try:
        with IntelStore.open_read_only(cfg.db_path) as store:
            adv = {str(r["code"]): r.get("adv_20d") for r in store.universe_rows(d)}
    except Exception as exc:
        logger.warning("pools_ui: 可投域读取失败: %r", exc)
        return {"available": False, "reason": "可投域读取失败"}
    if not adv:
        return {"available": False, "reason": "无当日可投域快照"}
    items: list[dict[str, Any]] = []
    usable = 0
    for row in rows:
        cap = _parse_position_cap(row.get("position_cap"))
        code = str(row.get("code") or "")
        a = adv.get(code)
        if cap is None or a is None or a <= 0:
            continue
        usable += 1
        notional = portfolio_nav * cap
        budget = a * 1e8 * cfg.participation_limit
        items.append(
            {
                "code": code,
                "position_cap": row.get("position_cap"),
                "notional": round(notional, 2),
                "adv_20d_yi": round(a, 4),
                "participation_budget": round(budget, 2),
                "tight": notional > budget,
            }
        )
    if usable == 0:
        return {"available": False, "reason": "无可用成交额或仓位上限"}
    return {
        "available": True,
        "portfolio_nav": portfolio_nav,
        "participation_limit": cfg.participation_limit,
        "tight_n": sum(1 for i in items if i["tight"]),
        "items": items[:50],
    }


def _parse_position_cap(raw: Any) -> float | None:
    if raw is None or raw == "":
        return None
    text = str(raw).strip()
    has_percent_sign = text.endswith(("%", "％"))
    text = text.rstrip("%％").strip()
    val: float | None
    try:
        val = float(text)
    except ValueError:
        logger.warning("pools_ui: 仓位上限不可解析 (raw=%r)，按未设上限处理", raw)
        val = None
    if val is None:
        return None
    if val < 0:
        return None
    if has_percent_sign:
        # 带 % 一律按百分数换算："1%" 是 0.01，不是小数 1.0。
        return val / 100.0
    return val / 100.0 if val > 1 else val


# 跨户持仓索引 TTL 缓存（2026-09-15）：collect_nt_sim_accounts 对每个仿真户
# 探活都要起一次 tasklist 子进程（Windows 全进程枚举 ~1s+/次，机器重载时更久），
# members 轮询每次全量收集会把请求拖 ~10s（股票池界面打不开的直接根因之一）。
# 持仓归属属展示性信息，容忍分钟级陈旧；异常不缓存（保持降级语义）。
_SIM_HOLDERS_CACHE: dict[date, tuple[float, dict[str, list[str]]]] = {}
_SIM_HOLDERS_TTL_SEC = 300.0


def clear_sim_holders_cache() -> None:
    """清空跨户持仓索引缓存（测试隔离 / 手动刷新入口）。"""
    _SIM_HOLDERS_CACHE.clear()


def sim_holders_by_code(d: date) -> dict[str, list[str]]:
    """跨户持仓索引: 裸码 → 账户 id 列表."""
    from my_trader_pkg.intel.nt_sim_accounts import collect_nt_sim_accounts

    now = _time.monotonic()
    hit = _SIM_HOLDERS_CACHE.get(d)
    if hit is not None and (now - hit[0]) < _SIM_HOLDERS_TTL_SEC:
        return hit[1]
    snap = collect_nt_sim_accounts(today=d)
    out: dict[str, list[str]] = {}
    for acc in snap.get("accounts") or []:
        aid = str(acc.get("id") or "")
        if not aid:
            continue
        for pos in acc.get("positions") or []:
            if not isinstance(pos, dict):
                continue
            raw = pos.get("code") or pos.get("instrument_id") or pos.get("symbol")
            code, _inst, _ = normalize_code(raw)
            if not code:
                continue
            bucket = out.setdefault(code, [])
            if aid not in bucket:
                bucket.append(aid)
    _SIM_HOLDERS_CACHE[d] = (now, out)
    return out


def attach_sim_holders(rows: list[dict[str, Any]], d: date) -> list[dict[str, Any]]:
    try:
        index = sim_holders_by_code(d)
    except Exception as exc:
        logger.info("跨户持仓不可用: %s", exc)
        return rows
    for row in rows:
        holders = index.get(str(row.get("code") or ""), [])
        row["holders"] = holders
        row["holders_n"] = len(holders)
    return rows


__all__ = [
    "attach_sim_holders",
    "capacity_vs_turnover",
    "clear_sim_holders_cache",
    "cohort_evidence",
    "cohort_performance",
    "diff_pools",
    "evidence",
    "funnel",
    "industry_distribution",
    "member_trace",
    "pool_conflicts",
    "position_overlap",
    "sim_holders_by_code",
    "theme_concentration",
    "universe_summary",
]
