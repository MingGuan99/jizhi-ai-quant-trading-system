"""长线池组合引擎 (SPEC 20260908 §9.1/§9.2/§9.3 + §8.3/§6.3 权威单实现).

纯函数模块 (无 IO / 无网络 / 无下单): 数据全部由调用方注入, 输出
「组合权重 + 行业暴露 + 风格结构 + 权益仓位带 + ADV 容量」完整结果,
外加违规留痕 (violations) 与缺数据留痕 (unknown) —— 不止于 warnings.

四个入口:
- ``build_lt_portfolio``  组合权重分配 + §9.1 五类硬约束 (持股数/单票/单赛道/
  风格结构+权益仓位带/ADV 容量) 校验与降权;
- ``review_exits``        §8.3 七类退出建议 + §6.3 兑现率连续复核实录;
- ``drawdown_review``     §9.2 组合/个股回撤 → 全持仓逻辑复核清单;
- ``staged_entry_plan``   §9.3 分批建仓台阶 (观察仓 → 验证后 → 左侧 → 右侧).

诚实纪律 (B3b 验收硬要求):
- 缺数据不假装满足约束: 无法核验的约束一律进 ``unknown`` (逐项列 codes 与原因),
  禁止用占位数字/默认值冒充 (估值分位 / adv_20d / 五查结论 / 机构持仓 / 假设路径);
- 组合回撤与个股回撤**只触发逻辑复核**: ``drawdown_review`` 恒返回
  ``orders=[]`` / ``mechanical_stop_used=False``, 代码层面不存在机械价格
  止损路径 (§9.3「无机械价格止损」);
- 退出/建仓一律建议性输出 (``suggest_only=True`` / ``auto_execute=False``,
  SPEC §9.3 真实资金红线: 实盘走人工部署通道 + dry-run 门控).

权威复用 (禁同语义双实现):
- 七类退出理由受控枚举 → ``lt.pools`` 的 ``EXIT_*`` 常量 (本模块不复制字面量);
- ADV 参与度仓位帽公式 → ``intel.capacity.participation_cap_pct`` (父 SPEC §10.3),
  lt 只覆盖参与度上限 (``lt_participation_limit`` 10% vs 父链 5%);
- 季度缓冲带选池 → ``lt.scoring.core_rebalance`` (本模块只消费其结论, 不重算)。

口径与边界 (合并核对用):
- 单赛道帽是**权重占比**语义 (该赛道市值占组合 ≤30%), 与 ``lt.pools`` 现有
  「按条目数代理占比」warnings 不同口径 —— 净值化后需 ≥4 个赛道才能配满;
- 建仓期「首期总仓 ≤50%」是组合层约束, 作为 ``equity_band.entry_phase_cap_pct``
  透出 (本模块无 phase 入参, 不假装已判定), 单票台阶只保证自身台阶 ≤ 目标仓位;
- 权重保留 4 位小数, 合计可能出现 ≤ n×5e-5 的舍入残差 (合计恒 ≤ 带上限口径内)。
"""

from __future__ import annotations
import dataclasses
import types
from typing import Any
from my_trader_pkg.intel import capacity as cap_mod

from my_trader_pkg.intel.lt.portfolio_review import (
    CYCLICAL_PATHS,  # __all__ re-export (F401 已全局豁免)
    LOGIC_CHECKS,  # __all__ re-export (F401 已全局豁免)
    LOGIC_CHECK_LABELS,  # __all__ re-export (F401 已全局豁免)
    _EPS,
    _as_map,
    _check_status,
    _first_num,
    _normalize_members,
    _num,
    _truthy,
    drawdown_review,  # __all__ re-export (F401 已全局豁免)
    review_exits,  # __all__ re-export (F401 已全局豁免)
)

STYLE_DETERMINISTIC = "deterministic"
STYLE_OFFENSIVE = "offensive"
STYLE_KEYS: tuple[str, ...] = (STYLE_DETERMINISTIC, STYLE_OFFENSIVE)
STYLE_LABELS: dict[str, str] = {
    STYLE_DETERMINISTIC: "确定性配置",
    STYLE_OFFENSIVE: "进攻弹性",
}
_TIER_STYLE: dict[str, str] = {
    "确定性配置": STYLE_DETERMINISTIC,
    "进攻核心": STYLE_OFFENSIVE,
    "事件弹性": STYLE_OFFENSIVE,
}


def style_from_tier(tier: str) -> str | None:
    """赛道 tier (``lt_sector_ratings.tier``) → 风格桶; 未识别 → None (诚实留白).

    「观察/弱化」不入风格桶 (无配置资格); 未识别 tier 同样返回 None, 由调用方
    记 unknown, 禁止默认归桶冒充风格结构达标。
    """
    return _TIER_STYLE.get(str(tier or "").strip())


def _style_key(raw: Any) -> str | None:
    """风格取值归一: 已是风格桶键则原样; 否则按 tier 标签映射."""
    v = str(raw or "").strip()
    if v in STYLE_KEYS:
        return v
    return style_from_tier(v)


def _member_fact(entry: dict[str, Any], key: str) -> Any:
    """成员条目事实取值: 顶层字段 → ``payload`` 内嵌 (store 行形状, 如
    ``lt_pool_entries.payload.sector_id``)。全缺失 → None (按缺数据处理)。
    """
    if key in entry and entry[key] is not None:
        return entry[key]
    payload = entry.get("payload")
    if isinstance(payload, dict) and payload.get(key) is not None:
        return payload[key]
    return None


def _score_evidence(score: dict[str, Any] | None) -> dict[str, Any]:
    """违规条目的审计证据 (总分/路径/假设溯源) —— 有则记, 无则空."""
    if not isinstance(score, dict):
        return {}
    out: dict[str, Any] = {}
    total = _num(score.get("total_score"))
    if total is not None:
        out["total_score"] = total
    if score.get("path_type"):
        out["path_type"] = str(score["path_type"])
    if score.get("hypothesis_id"):
        out["hypothesis_id"] = str(score["hypothesis_id"])
    return out


def _lt_capacity_cfg(cfg: Any) -> Any:
    """容量公式入参视图: 参与度公式读 ``cfg.participation_limit`` (父链 5%),
    lt 泳道按 §9.1 覆盖为 ``lt_participation_limit`` (10%).

    只换配置不改公式 —— 参与度帽唯一实现仍在 ``intel.capacity`` (父 SPEC §10.3)。
    """
    limit = float(cfg.lt_participation_limit)
    try:
        return dataclasses.replace(cfg, participation_limit=limit)
    except TypeError:  # 非 dataclass 测试替身 → 轻量视图
        return types.SimpleNamespace(participation_limit=limit)


def build_lt_portfolio(
    cfg: Any,
    members: Any,
    *,
    scores: Any = None,
    adv_map: Any = None,
    sector_map: Any = None,
    valuation_percentile: float | None = None,
    style_map: Any = None,
) -> dict[str, Any]:
    """组合权重分配 + §9.1 约束校验 (仅建议, 不产生指令).

    分配语义 (确定性, 无组合优化器 —— SPEC §1.3 明确不做):
    1. 基准等权 ``100/n``; 成员条目可给 ``target_pct`` 覆盖, ``focus=True``
       者按重点票帽 (``lt_focus_cap_pct`` 15%), 其余按单票帽 (10%);
    2. 单票/重点票帽越界 → 降到帽值并记 ``violations[kind=single_cap]``;
    3. 单赛道帽 (30%) 越界 → 赛道内等比降权至帽值 (记 sector_cap);
    4. ADV 参与度帽 → ``市场值 ≤ adv_20d × lt_participation_limit``;
    5. 权益仓位带收敛: 合计 > 上限 → 全体等比降总仓 (只降不升);
       合计 < 下限 → 记 ``equity_band_lower`` 提示, 不自动加仓 (加仓走
       ``staged_entry_plan`` + 人工审批)。

    参数:
    - ``members``: ``[code, ...]`` 或 ``[{"code","focus","target_pct","sector_id"}, ...]``;
    - ``scores``: ``{code: lt_scores 行}`` (仅作违规留痕证据, 不参与权重决定);
    - ``adv_map``: ``{code: 20 日日均成交额}`` —— **单位亿元** (口径同
      ``universe_snapshots.adv_20d`` / ``intel.capacity``), 缺失即 unknown;
    - ``sector_map``: ``{code: 赛道 id}`` (优先于成员条目内嵌 sector_id);
    - ``style_map``: ``{code: 风格桶键或赛道 tier 标签}`` (``style_from_tier`` 归一);
    - ``valuation_percentile``: 全 A 估值分位 (0-1 小数, 或 1<x≤100 百分数;
      越界/非数值诚实拒收记 unknown, 不猜单位)。

    返回 (键面为 B3b 验收面, 末尾三项为辅助):
    ``{weights, sector_exposure, style_split, equity_band, capacity,
    violations, unknown, n_positions, invested_pct, checks}``。
    """
    codes, entries = _normalize_members(members)
    score_map = _as_map(scores)
    adv = _as_map(adv_map)
    sectors = _as_map(sector_map)
    styles = _as_map(style_map)
    violations: list[dict[str, Any]] = []
    unknown: list[dict[str, Any]] = []
    n = len(codes)

    if n == 0:
        band = _equity_band(cfg, valuation_percentile)
        band["invested_pct"] = 0.0
        violations.append(
            {
                "kind": "count_min",
                "severity": "exceeded",
                "requested_n": 0,
                "limit_n": int(cfg.lt_core_min),
                "note": "无成员: 宁缺毋滥不凑池 (SPEC §8.2)",
            }
        )
        return {
            "weights": {},
            "sector_exposure": {},
            "style_split": _style_split(cfg, {}, {})[0],
            "equity_band": band,
            "capacity": _capacity_block(cfg, {}),
            "violations": violations,
            "unknown": unknown,
            "n_positions": 0,
            "invested_pct": 0.0,
            "checks": _check_status(violations, unknown),
        }

    # ① 持股数 (§9.1: 20~40 只)。越界不自动裁剪 —— 选池权威在
    #    scoring.core_rebalance, 此处重算即「同语义双实现」(留痕 + 交人工)。
    if n < int(cfg.lt_core_min):
        violations.append(
            {
                "kind": "count_min",
                "severity": "exceeded",
                "requested_n": n,
                "limit_n": int(cfg.lt_core_min),
                "note": "低于持股下限: 不自动补票 (宁缺毋滥)",
            }
        )
    elif n > int(cfg.lt_core_max):
        violations.append(
            {
                "kind": "count_max",
                "severity": "exceeded",
                "requested_n": n,
                "limit_n": int(cfg.lt_core_max),
                "note": "高于持股上限: 出池由 core_rebalance 缓冲带决定, 本模块不裁剪",
            }
        )

    # ② 基准等权 + 单票/重点票帽
    base = 100.0 / n
    weights: dict[str, float] = {}
    for c in codes:
        entry = entries[c]
        focus = _truthy(_member_fact(entry, "focus"))
        cap = float(cfg.lt_focus_cap_pct if focus else cfg.lt_single_cap_pct)
        want = _first_num(_member_fact(entry, "target_pct"))
        want = base if want is None else want
        if want > cap + _EPS:
            weights[c] = cap
            violations.append(
                {
                    "kind": "single_cap",
                    "severity": "capped",
                    "code": c,
                    "focus": focus,
                    "requested_pct": round(want, 4),
                    "limit_pct": cap,
                    **_score_evidence(score_map.get(c)),
                }
            )
        else:
            weights[c] = float(want)

    # ③ 单赛道帽 (§9.1 30%): 越界赛道内等比降权 (不改其他赛道)
    groups: dict[str, list[str]] = {}
    sector_missing: list[str] = []
    for c in codes:
        sid = str(sectors.get(c) or _member_fact(entries[c], "sector_id") or "").strip()
        if not sid:
            sector_missing.append(c)
            continue
        groups.setdefault(sid, []).append(c)
    if sector_missing:
        unknown.append(
            {
                "kind": "sector_map",
                "codes": sector_missing,
                "note": "无赛道归属 → 单赛道 30% 帽无法核验 (不按 0 或均值占位)",
            }
        )
    sector_cap = float(cfg.lt_sector_cap_pct)
    for sid in sorted(groups):
        grp = groups[sid]
        total = sum(weights[c] for c in grp)
        if total > sector_cap + _EPS:
            factor = sector_cap / total
            for c in grp:
                weights[c] *= factor
            violations.append(
                {
                    "kind": "sector_cap",
                    "severity": "capped",
                    "sector_id": sid,
                    "codes": grp,
                    "requested_pct": round(total, 4),
                    "limit_pct": sector_cap,
                }
            )

    # ④ ADV 容量帽 (§9.1: 单票持仓市值 ≤ adv_20d × 参与度上限)
    base_capital = float(cfg.lt_paper_cash)
    cap_cfg = _lt_capacity_cfg(cfg)
    per_code_cap: dict[str, dict[str, Any]] = {}
    cap_unknown_codes: list[str] = []
    for c in codes:
        a = _num(adv.get(c))
        cap_pct = cap_mod.participation_cap_pct(a, base_capital, cap_cfg)
        w = weights[c]
        capped = False
        if cap_pct is None:
            cap_unknown_codes.append(c)
        elif w > cap_pct + _EPS:
            weights[c] = cap_pct
            capped = True
            violations.append(
                {
                    "kind": "capacity_cap",
                    "severity": "capped",
                    "code": c,
                    "adv_20d_yi": a,
                    "requested_pct": round(w, 4),
                    "limit_pct": cap_pct,
                    "participation_limit": float(cfg.lt_participation_limit),
                    "base_capital": base_capital,
                    **_score_evidence(score_map.get(c)),
                }
            )
        per_code_cap[c] = {
            "adv_20d_yi": a,
            "cap_pct": cap_pct,
            "weight_pct": round(weights[c], 4),
            "capped": capped,
        }
    if cap_unknown_codes:
        unknown.append(
            {
                "kind": "adv_20d",
                "codes": cap_unknown_codes,
                "note": "ADV 缺失/非正 → 参与度容量无法核验 (不按占位 ADV 计算)",
            }
        )

    # ⑤ 权益仓位带 (§9.1 30~95%; 全 A 估值分位 >85% 降档 60%): 只降不升
    band = _equity_band(cfg, valuation_percentile)
    if band["status"] == "unknown":
        unknown.append(
            {
                "kind": "valuation_percentile",
                "codes": [],
                "note": (
                    "全 A 估值分位非法 (须 0-1 小数或 0-100 百分数) → 仓位带降档规则未评估"
                    if band["status_reason"] == "invalid"
                    else "全 A 估值分位缺失 → 仓位带降档规则未评估 (按基准带上限处理)"
                )
                + ", 不假装「未触发降档」",
            }
        )
    invested = sum(weights.values())
    if invested > band["upper_pct"] + _EPS:
        factor = band["upper_pct"] / invested
        weights = {c: w * factor for c, w in weights.items()}
        violations.append(
            {
                "kind": "equity_band_upper",
                "severity": "capped",
                "requested_pct": round(invested, 4),
                "limit_pct": band["upper_pct"],
                "downgraded": band["downgraded"],
            }
        )
        invested = sum(weights.values())
    if invested < band["lower_pct"] - _EPS:
        violations.append(
            {
                "kind": "equity_band_lower",
                "severity": "exceeded",
                "requested_pct": round(invested, 4),
                "floor_pct": band["lower_pct"],
                "note": "低于仓位带下限: 不自动加仓 (加仓走建仓计划 + 人工审批)",
            }
        )
    weights = {c: round(w, 4) for c, w in weights.items()}
    invested = round(sum(weights.values()), 4)
    band["invested_pct"] = invested

    # ⑥ 风格结构 (§9.1: 确定性配置 50-70% + 进攻弹性 30-50%; 按已配权益占比计)
    style_values = {
        c: _style_key(
            styles.get(c)
            or _member_fact(entries[c], "style")
            or _member_fact(entries[c], "tier")
            or ""
        )
        for c in codes
    }
    style_split, style_unknown = _style_split(cfg, weights, style_values, invested=invested)
    if style_unknown:
        unknown.append(
            {
                "kind": "style_map",
                "codes": style_unknown,
                "note": "风格归属缺失/未识别 → 风格结构 50-70/30-50 无法核验",
            }
        )
    elif style_split["status"] == "exceeded":
        violations.append(
            {
                "kind": "style_structure",
                "severity": "exceeded",
                "deterministic_pct": style_split["deterministic_pct"],
                "offensive_pct": style_split["offensive_pct"],
                "band": style_split["band"],
                "note": "风格结构越界: 由选股决定, 不自动调权 (调权改不了标的风格)",
            }
        )

    sector_exposure = {
        sid: round(sum(weights[c] for c in grp), 4) for sid, grp in sorted(groups.items())
    }
    return {
        "weights": weights,
        "sector_exposure": sector_exposure,
        "style_split": style_split,
        "equity_band": band,
        "capacity": _capacity_block(cfg, per_code_cap, unknown_codes=cap_unknown_codes),
        "violations": violations,
        "unknown": unknown,
        "n_positions": n,
        "invested_pct": invested,
        "checks": _check_status(violations, unknown),
    }


def _normalize_percentile(raw: Any) -> tuple[float | None, str]:
    """估值分位归一: 0-1 小数原样; 1< x ≤100 视作百分数并 /100.

    越界 (负数 / >100) 与非数值 → (None, "invalid"): 不猜单位、不按 0 占位 ——
    否则「50」(50% 分位) 会被误读成 50 而触发降档 (静默错判)。
    """
    p = _num(raw)
    if p is None:
        return None, "missing"
    if 0.0 <= p <= 1.0:
        return p, "fraction"
    if 1.0 < p <= 100.0:
        return round(p / 100.0, 6), "percent"
    return None, "invalid"


def _equity_band(cfg: Any, valuation_percentile: float | None) -> dict[str, Any]:
    """权益仓位带 (§9.1): 30~95%; 全 A 估值分位 **严格 >** 85% 时上限降档 60%.

    估值分位缺失/非法 → ``status="unknown"`` (降档规则未评估), 按基准带上限
    处理, 并由调用方记 unknown 留痕 —— 不假装「未触发降档」。
    """
    lo = float(cfg.lt_equity_band_min_pct)
    hi = float(cfg.lt_equity_band_max_pct)
    thr = float(cfg.lt_equity_downgrade_percentile)
    pct, unit = _normalize_percentile(valuation_percentile)
    band: dict[str, Any] = {
        "lower_pct": lo,
        "base_upper_pct": hi,
        "upper_pct": hi,
        "downgraded": False,
        "downgrade_applicable": None,
        "valuation_percentile": pct,
        "percentile_input_unit": unit,
        "downgrade_threshold": thr,
        "entry_phase_cap_pct": float(cfg.lt_entry_phase_cap_pct),
        "invested_pct": None,
        "status": "unknown",
        "status_reason": unit,
    }
    if pct is None:
        return band
    downgraded = pct > thr + _EPS
    band["downgraded"] = downgraded
    band["downgrade_applicable"] = downgraded
    if downgraded:
        band["upper_pct"] = float(cfg.lt_equity_downgrade_max_pct)
    band["status"] = "downgraded" if downgraded else "ok"
    band["status_reason"] = "ok"
    return band


def _style_split(
    cfg: Any,
    weights: dict[str, float],
    style_values: dict[str, str | None],
    *,
    invested: float = 0.0,
) -> tuple[dict[str, Any], list[str]]:
    """风格结构占比 (按已配权益占比) + 未识别 codes; 缺风格 → status=unknown."""
    band = {
        STYLE_DETERMINISTIC: [
            float(cfg.lt_style_core_min_pct),
            float(cfg.lt_style_core_max_pct),
        ],
        STYLE_OFFENSIVE: [
            float(cfg.lt_style_offensive_min_pct),
            float(cfg.lt_style_offensive_max_pct),
        ],
    }
    totals: dict[str, float] = dict.fromkeys(STYLE_KEYS, 0.0)
    unclassified: list[str] = []
    for c, w in weights.items():
        key = style_values.get(c)
        if key is None:
            unclassified.append(c)
            continue
        totals[key] += w
    out: dict[str, Any] = {
        "deterministic_pct": None,
        "offensive_pct": None,
        "unclassified_pct": None,
        "band": band,
        "unclassified_codes": sorted(unclassified),
        "status": "unknown",
    }
    if invested <= 0:
        return out, unclassified
    classified = totals[STYLE_DETERMINISTIC] + totals[STYLE_OFFENSIVE]
    if classified <= 0:
        # 全部未归类 → 结构性占比不可核验 (返回 None, 不拿 0% 冒充「0% 确定性配置」)
        out["unclassified_pct"] = 100.0
        return out, unclassified
    det = round(totals[STYLE_DETERMINISTIC] / invested * 100.0, 4)
    off = round(totals[STYLE_OFFENSIVE] / invested * 100.0, 4)
    out["deterministic_pct"] = det
    out["offensive_pct"] = off
    out["unclassified_pct"] = round(sum(weights[c] for c in unclassified) / invested * 100.0, 4)
    if unclassified:
        return out, unclassified
    det_lo, det_hi = band[STYLE_DETERMINISTIC]
    off_lo, off_hi = band[STYLE_OFFENSIVE]
    ok = (det_lo - _EPS <= det <= det_hi + _EPS) and (off_lo - _EPS <= off <= off_hi + _EPS)
    out["status"] = "ok" if ok else "exceeded"
    return out, unclassified


def _capacity_block(
    cfg: Any,
    per_code: dict[str, dict[str, Any]],
    *,
    unknown_codes: list[str] | None = None,
) -> dict[str, Any]:
    """容量块: 账户基准/参与度上限/逐票 ADV 与帽值 (缺 ADV 逐票 cap_pct=None)."""
    missing = list(unknown_codes or [])
    if missing:
        status = "unknown"
    elif any(bool(row.get("capped")) for row in per_code.values()):
        status = "capped"
    elif per_code:
        status = "ok"
    else:
        status = "unknown"  # 无成员 = 无容量可核验 (不宣称达标)
    return {
        "base_capital": float(cfg.lt_paper_cash),
        "participation_limit": float(cfg.lt_participation_limit),
        "adv_unit": "亿元",
        "formula": "cap_pct = adv_20d(亿) × participation_limit / base_capital",
        "per_code": per_code,
        "unknown_codes": missing,
        "status": status,
    }


def staged_entry_plan(
    cfg: Any,
    target_weight: float,
    *,
    price: float | None = None,
    drawdown_pct: float | None = None,
) -> dict[str, Any]:
    """§9.3 分批建仓台阶 (建议性输出, 不自动执行).

    台阶 (SPEC 原文顺序): 观察仓 ≤2% → 逻辑验证后 5-10% → 左侧每跌 15-20%
    加一批 (金字塔) → 右侧业绩拐点验证后加重仓 (补足至目标仓位)。

    - 「逻辑验证后」级别 = 目标 × 50%, 夹逼到 ``[lt_entry_verified_min_pct,
      lt_entry_verified_max_pct]`` 且不超目标 (对标研究基础「建仓安全垫半仓」);
    - 左侧批次档距 = ``lt_entry_left_drop_min_pct`` (15, 标定域区间 15-20),
      批数上限 ``lt_entry_left_max_batches`` (3); 份额 SPEC 未量化 → 剩余
      仓位在「左侧各批 + 右侧确认批」间等分 (标定域, 不编造比例);
    - ``price`` 给定时按档距折算每批价格位; ``drawdown_pct`` (**正数=已回撤
      幅度**) 给定时标记各批是否已触发 (``hit``), 非回撤触发档为 None。

    ``entry_phase_cap_pct`` (§9.1 建仓期总仓 ≤50%) 是**组合层**约束, 由
    ``build_lt_portfolio`` 的 ``equity_band.entry_phase_cap_pct`` 承载;
    单票计划无法单独核验, 故只随结果透出, 不做假判定。
    """
    target = _num(target_weight)
    if target is None or target <= 0:
        raise ValueError("target_weight 必须是正数 (百分比数值)")

    violations: list[dict[str, Any]] = []
    unknown: list[dict[str, Any]] = []
    focus_cap = float(cfg.lt_focus_cap_pct)
    if target > focus_cap + _EPS:
        violations.append(
            {
                "kind": "target_exceeds_focus_cap",
                "severity": "exceeded",
                "target_pct": target,
                "limit_pct": focus_cap,
                "note": "单票目标仓位超过重点票帽 (§9.1), 需人工裁决",
            }
        )

    observe_cap = float(cfg.lt_entry_observe_cap_pct)
    v_lo = float(cfg.lt_entry_verified_min_pct)
    v_hi = float(cfg.lt_entry_verified_max_pct)
    lvl1 = min(observe_cap, target)
    lvl2 = min(target, max(v_lo, min(v_hi, target * 0.5)))
    lvl2 = max(lvl2, lvl1)

    stages: list[dict[str, Any]] = [
        {
            "stage": "observe",
            "label": "观察仓",
            "level_pct": round(lvl1, 4),
            "tranche_pct": round(lvl1, 4),
            "trigger": f"入池即建, 单票 ≤{observe_cap:g}%",
            "drop_pct": None,
            "price_level": None,
            "hit": None,
        },
        {
            "stage": "logic_verified",
            "label": "逻辑验证后建仓",
            "level_pct": round(lvl2, 4),
            "tranche_pct": round(lvl2 - lvl1, 4),
            "trigger": f"逻辑五查通过 (§9.3), 级别落在 {v_lo:g}-{v_hi:g}%",
            "drop_pct": None,
            "price_level": None,
            "hit": None,
        },
    ]

    remaining = target - lvl2
    n_left = int(cfg.lt_entry_left_max_batches) if remaining > _EPS else 0
    drops = [float(cfg.lt_entry_left_drop_min_pct) * k for k in range(1, n_left + 1)]
    px = _num(price)
    dd_now = _num(drawdown_pct)
    if remaining > _EPS:
        slice_pct = remaining / (n_left + 1)
        for k, drop in enumerate(drops, start=1):
            level = lvl2 + slice_pct * k
            stages.append(
                {
                    "stage": f"left_{k}",
                    "label": f"左侧加仓 第 {k} 批",
                    "level_pct": round(level, 4),
                    "tranche_pct": round(slice_pct, 4),
                    "trigger": f"较建仓价回撤 -{drop:g}%",
                    "drop_pct": drop,
                    "price_level": None if px is None else round(px * (1 - drop / 100.0), 4),
                    "hit": None if dd_now is None else bool(dd_now >= drop - _EPS),
                }
            )
        stages.append(
            {
                "stage": "right_confirm",
                "label": "右侧业绩拐点验证后加重仓",
                "level_pct": round(target, 4),
                "tranche_pct": round(slice_pct, 4),
                "trigger": "业绩拐点确认 (右侧), 补足至目标仓位",
                "drop_pct": None,
                "price_level": None,
                "hit": None,
            }
        )
    if px is None:
        unknown.append(
            {
                "kind": "price",
                "codes": [],
                "note": "未给现价 → 左侧批次价格位不可计算 (不占位)",
            }
        )
    if dd_now is None:
        unknown.append(
            {
                "kind": "drawdown_pct",
                "codes": [],
                "note": "未给当前回撤幅度 → 左侧批次是否已触发不可判定",
            }
        )

    return {
        "target_weight_pct": round(target, 4),
        "stages": stages,
        "final_level_pct": stages[-1]["level_pct"],
        "observe_cap_pct": observe_cap,
        "verified_band_pct": [v_lo, v_hi],
        "left_drop_basis_pct": float(cfg.lt_entry_left_drop_min_pct),
        "left_drop_band_pct": [
            float(cfg.lt_entry_left_drop_min_pct),
            float(cfg.lt_entry_left_drop_max_pct),
        ],
        "entry_phase_cap_pct": float(cfg.lt_entry_phase_cap_pct),
        "suggest_only": True,
        "auto_execute": False,
        "orders": [],
        "violations": violations,
        "unknown": unknown,
    }


__all__ = [
    "CYCLICAL_PATHS",
    "LOGIC_CHECKS",
    "LOGIC_CHECK_LABELS",
    "STYLE_DETERMINISTIC",
    "STYLE_KEYS",
    "STYLE_LABELS",
    "STYLE_OFFENSIVE",
    "build_lt_portfolio",
    "drawdown_review",
    "review_exits",
    "staged_entry_plan",
    "style_from_tier",
]
