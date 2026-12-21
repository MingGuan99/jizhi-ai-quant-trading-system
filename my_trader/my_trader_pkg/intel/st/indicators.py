"""涨停生态七指标引擎 (SPEC 20260909 v1.1 §3.2/§7.1: zt_pool + 1d 自算).

七指标 (研究归档一 §3 口径, 阈值全部标定域):
1. 涨停家数/跌停家数    zt_pool 文档数 (1d 复算对照在批侧) / 1d 跌停判定
2. 最高板高度           当日 zt_pool 连板数最大值
3. 晋级率分层           一进二 = D-1 首板中 D 再涨停占比; 二进三 = D-1 二板中
                        D 再涨停占比; 总晋级率 = D-1 涨停中 D 再涨停占比
4. 炸板率               zt_pool 口径: 炸板次数 ≥1 的涨停股 / 当日涨停总数
                        (诚实标注: 全市场口径需「触及未封回」名单, akshare
                        涨停池无此切片, P1 用涨停池口径近似)
5. 昨日涨停今表现       D-1 涨停码 D 日收盘收益均值; 连板溢价 = D-1 连板(≥2)
                        码子集均值 (§6.4 强制修正主输入)
6. 五档档位             st.env 自算 (env.py, st 域权威; 不在此模块)
7. 主线集中度           涨停股按所属行业 top1 占比 (zt_pool industry 字段)

纯函数无 IO, 输入显式 (测试友好); 可算样本 < ``min_samples`` → 相关指标
None (情绪闸侧 fail-closed 按冰点档, §6.4).
"""

from __future__ import annotations

import math
from collections import Counter
from typing import Any

_ZERO_DIV: float = 0.0


def _valid_close(value: float | None) -> bool:
    """缺失、非有限及非正价格都不属于可算样本。"""
    return value is not None and math.isfinite(value) and value > 0


def _rate(hit: int, valid: int) -> float | None:
    """命中占比 (分母为 0 → None, 情绪闸侧 fail-closed 消费)."""
    if valid <= 0:
        return None
    return hit / valid


def _finite_nonneg(value: Any) -> bool:
    """非负有限数 (bool 不属于读数)."""
    return (
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        and math.isfinite(value)
        and value >= 0
    )


def _clip01(value: float) -> float:
    return max(0.0, min(float(value), 1.0))


def break_rate_from_rows(rows: list[dict[str, Any]]) -> tuple[float | None, int, int]:
    """涨停池明细 → (炸板率, 口径样本数, 炸板次数未知行数).

    单一权威口径: 只在对**同一批明细行**的 ``break_times`` 全部已知时计算,
    分母 = 该批行数。任一行未知 → None (不以「已知子集」冒充全池, 禁跨口径混算)。
    """
    if not rows:
        return None, 0, 0
    unknown = sum(1 for r in rows if not _finite_nonneg(r.get("break_times")))
    if unknown:
        return None, len(rows), unknown
    broken = sum(1 for r in rows if r["break_times"] >= 1)
    return broken / len(rows), len(rows), 0


#: 生态温度分五分量权重 (和 = 1.0; 分量缺输入时按剩余权重归一, 不置 0 冒充).
_THERMO_WEIGHTS: dict[str, float] = {
    "limit_up_cnt": 0.30,
    "limit_down_cnt": 0.20,
    "break_rate": 0.20,
    "max_board": 0.15,
    "promote_rate": 0.15,
}


def thermo_temperature_score(
    *,
    limit_up_cnt: int | None,
    limit_down_cnt: int | None,
    break_rate: float | None,
    max_board: int | None,
    promote_rate: float | None,
    hot_cnt: float = 70.0,
    dt_cnt: float = 10.0,
    break_recede: float = 40.0,
    promo_floor: float = 10.0,
    board_high: int = 7,
) -> tuple[float | None, list[str]]:
    """生态温度分 (0~1, 有界可解释) + 实际参与计算的输入字段名.

    0.30×clip(涨停/hot_cnt) + 0.20×(1−clip(跌停/dt_cnt))
    + 0.20×(1−clip(炸板率百分比/break_recede)) + 0.15×clip((最高板−1)/(board_high−1))
    + 0.15×clip(晋级率百分比/promo_floor)。任一分量输入缺失/越界 → 该分量不参与,
    权重按剩余分量归一; 五分量全缺 → None (不得置 0)。
    """
    candidates: dict[str, float] = {}
    if limit_up_cnt is not None and _finite_nonneg(limit_up_cnt) and hot_cnt > 0:
        candidates["limit_up_cnt"] = _clip01(limit_up_cnt / hot_cnt)
    if limit_down_cnt is not None and _finite_nonneg(limit_down_cnt) and dt_cnt > 0:
        candidates["limit_down_cnt"] = 1.0 - _clip01(limit_down_cnt / dt_cnt)
    if (
        break_rate is not None
        and _finite_nonneg(break_rate)
        and break_rate <= 1.0
        and break_recede > 0
    ):
        candidates["break_rate"] = 1.0 - _clip01(break_rate * 100.0 / break_recede)
    if max_board is not None and _finite_nonneg(max_board) and board_high > 1:
        candidates["max_board"] = _clip01((max_board - 1) / (board_high - 1))
    if (
        promote_rate is not None
        and _finite_nonneg(promote_rate)
        and promote_rate <= 1.0
        and promo_floor > 0
    ):
        candidates["promote_rate"] = _clip01(promote_rate * 100.0 / promo_floor)
    if not candidates:
        return None, []
    weight = sum(_THERMO_WEIGHTS[name] for name in candidates)
    score = sum(_THERMO_WEIGHTS[name] * value for name, value in candidates.items()) / weight
    return round(score, 4), list(candidates)


def premium_indicators(
    *,
    prev_limit_codes: list[str],
    prev_close: dict[str, float],
    today_close: dict[str, float],
    today_limit_codes: set[str],
    prev_board: dict[str, int] | None = None,
    min_samples: int = 5,
    min_prev_cov: float = 0.8,
) -> dict[str, Any]:
    """昨日涨停池 → 今日表现 (平均溢价 / 晋级率 / 连板溢价).

    ``prev_limit_codes`` = D-1 涨停码; ``prev_close``/``today_close`` = 各码
    D-1/D 收盘; ``today_limit_codes`` = D 涨停码集; ``prev_board`` = D-1 连板数
    映射 (连板溢价子集分母, 缺省空). 收盘缺失/非法 → 该码剔除 (不编造).
    样本 < ``min_samples`` (绝对量) 或 D-1 涨停池收盘覆盖率 < ``min_prev_cov``
    (2026-09-12 裁决: 覆盖率下限闸, 防「12 只仅 5 只可算」出失真档位) → 指标全
    None (诚实降级, 情绪闸侧 fail-closed 按冰点档).
    """
    rets: list[float] = []
    board_rets: list[float] = []
    promoted = 0
    valid = 0
    for code in prev_limit_codes:
        pc = prev_close.get(code)
        tc = today_close.get(code)
        if pc is None or tc is None:
            continue
        if not (_valid_close(pc) and _valid_close(tc)):
            continue
        ret = tc / pc - 1.0
        if not math.isfinite(ret):
            continue
        valid += 1
        rets.append(ret)
        if code in today_limit_codes:
            promoted += 1
        if prev_board and (prev_board.get(code) or 0) >= 2:
            board_rets.append(ret)
    d1_total = len(prev_limit_codes)
    d1_cov = (valid / d1_total) if d1_total else None
    d1_insufficient = d1_cov is not None and d1_cov < min_prev_cov
    if valid < min_samples or d1_insufficient:
        return {
            "yest_board_prem": None,
            "board_prem": None,
            "promotion_rate": None,
            "samples": valid,
            "d1_cov": d1_cov,
            "d1_total": d1_total,
            "d1_insufficient": d1_insufficient,
        }
    return {
        "yest_board_prem": sum(rets) / valid,
        "board_prem": (sum(board_rets) / len(board_rets)) if board_rets else None,
        "promotion_rate": promoted / valid,
        "samples": valid,
        "d1_cov": d1_cov,
        "d1_total": d1_total,
        "d1_insufficient": False,
    }


def daily_limit_rows(
    market: dict[str, Any],
    day: Any,
    external: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], dict[str, Any] | None]:
    """优先消费日线真实封板集合，外部文档只补匹配股票的可选日内字段。"""
    info = (market.get("daily_limits") or {}).get(day.isoformat())
    if (
        not isinstance(info, dict)
        or info.get("date") != day.isoformat()
        or info.get("status") != "ok"
    ):
        return external, None
    if type(info.get("classified_n")) is not int or info["classified_n"] <= 0:
        return external, None
    extras = {str(r["code"]): r for r in external}
    rows = []
    for row in info.get("rows", []):
        extra = extras.get(str(row["code"]), {})
        merged = {**extra, **row}
        if "break_times" in extra:
            merged["break_times"] = extra["break_times"]
        rows.append(merged)
    return rows, info


def resolve_limit_rows(
    market: dict[str, Any],
    day: Any,
    external: list[dict[str, Any]],
    closes: dict[str, float],
    *,
    current: bool,
) -> tuple[list[dict[str, Any]], str, dict[str, Any] | None]:
    """日线事实优先；旧注入/文档合同只在未提供新日线身份时按原规则回退。"""
    rows, info = daily_limit_rows(market, day, external)
    if info is not None:
        return rows, "daily_1d", info
    board_key = "boards_today" if current else "boards_prev"
    counts = market.get(board_key) or {
        code: row.board_count
        for code, history in (market.get("rows_by_code") or {}).items()
        for row in history
        if row.biz_date == day.isoformat()
    }
    source = "zt_pool" if external else "missing"
    if not rows:
        codes = (
            set(market.get("limit_up_codes_1d") or set()) & set(closes)
            if current
            else {code for code, count in counts.items() if count > 0 and code in closes}
        )
        rows = [
            {
                "code": code,
                "board_count": counts.get(code),
                "break_times": None,
                "source": "1d_fallback",
            }
            for code in sorted(codes)
        ]
        if rows:
            source = "1d"
    for row in rows:
        if row.get("board_count") is None:
            row["board_count"] = counts.get(row["code"])
    return rows, source, None


def board_ecology(
    *,
    zt_today: list[dict[str, Any]],
    zt_prev: list[dict[str, Any]],
    closes_today: dict[str, float],
    closes_prev: dict[str, float],
    limit_down_codes: set[str],
    min_samples: int = 5,
    min_mainline: int = 3,
    min_prev_cov: float = 0.8,
    break_rate_detail: list[dict[str, Any]] | None = None,
    thermo_scale: tuple[float, float, float, float] = (70.0, 10.0, 40.0, 10.0),
    thermo_board_high: int = 7,
) -> dict[str, Any]:
    """涨停生态七指标聚合 (zt_pool 行 + 1d 收盘 + 1d 跌停集 → 指标 dict).

    zt 行契约: {code, industry, board_count:int, break_times:int|None} (其余
    字段批侧透传 payload); 晋级率三口径 = 总晋级 / 一进二 / 二进三。
    ``min_mainline`` 为行业集中度独立样本门槛 (涨停 4 只即可算集中度, 溢价
    类指标仍走 ``min_samples`` 更保守的 5 只门槛); ``min_prev_cov`` 为 D-1
    涨停池收盘覆盖率下限 (2026-09-12 裁决, 透传 premium_indicators).

    炸板率唯一权威口径 = ``break_rate_detail`` (当日 limit_pool 明细): 传 ``None``
    表示调用方沿用 ``zt_today`` 且不标注来源; 传空列表 = 明细缺失 → 降级用
    ``zt_today`` 并标 ``break_rate_source=daily_1d``; 非空明细 → ``limit_pool``。
    ``thermo_scale`` = (hot_cnt, dt_cnt, break_recede, promo_floor), 温度分阈值
    由调用方从配置透传, 不在本模块硬编码。
    """
    today_codes = {str(r["code"]) for r in zt_today}
    prev_codes = [str(r["code"]) for r in zt_prev]
    prev_board = {str(r["code"]): int(r.get("board_count") or 0) for r in zt_prev}
    prev_close = {c: closes_prev[c] for c in prev_codes if _valid_close(closes_prev.get(c))}
    today_close = {
        c: closes_today[c]
        for c in set(prev_codes) | today_codes
        if _valid_close(closes_today.get(c))
    }
    prem = premium_indicators(
        prev_limit_codes=prev_codes,
        prev_close=prev_close,
        today_close=today_close,
        today_limit_codes=today_codes,
        prev_board=prev_board,
        min_samples=min_samples,
        min_prev_cov=min_prev_cov,
    )

    # 晋级率分层: 一进二/二进三 分母 = D-1 首板/二板中 D 收盘可算者
    one_valid = two_valid = 0
    one_hit = two_hit = 0
    for code in prev_codes:
        bc = prev_board.get(code) or 0
        if bc not in (1, 2):
            continue
        if code not in today_close or code not in prev_close:
            continue
        if bc == 1:
            one_valid += 1
            one_hit += int(code in today_codes)
        else:
            two_valid += 1
            two_hit += int(code in today_codes)

    n_today = len(today_codes)
    # 炸板率唯一权威口径: 优先当日 limit_pool 明细, 1d 自算仅在明细缺失时降级,
    # 且分母始终取该口径自身的行数 (禁跨口径混算)。
    if break_rate_detail is None:
        rate_rows, break_rate_source = zt_today, ""
    else:
        rate_rows = break_rate_detail or zt_today
        break_rate_source = "limit_pool" if break_rate_detail else "daily_1d"
    break_rate, break_rate_samples, break_rate_unknown_n = break_rate_from_rows(rate_rows)
    max_board = max((int(r.get("board_count") or 0) for r in zt_today), default=0)

    industries = [str(r.get("industry") or "") for r in zt_today]
    industries = [i for i in industries if i]
    mainline_conc: float | None = None
    mainline_industry = ""
    if len(industries) >= min_mainline:
        top, top_n = Counter(industries).most_common(1)[0]
        mainline_conc = top_n / len(industries)
        mainline_industry = top

    hot_cnt, dt_cnt, break_recede, promo_floor = thermo_scale
    thermo_score, thermo_inputs = thermo_temperature_score(
        limit_up_cnt=n_today,
        limit_down_cnt=len(limit_down_codes),
        break_rate=break_rate,
        max_board=max_board,
        promote_rate=prem["promotion_rate"],
        hot_cnt=hot_cnt,
        dt_cnt=dt_cnt,
        break_recede=break_recede,
        promo_floor=promo_floor,
        board_high=thermo_board_high,
    )
    return {
        "limit_up_cnt": n_today,
        "limit_down_cnt": len(limit_down_codes),
        "max_board": max_board,
        "promotion_rate": prem["promotion_rate"],
        "one_to_two": _rate(one_hit, one_valid),
        "two_to_three": _rate(two_hit, two_valid),
        "break_rate": break_rate,
        "break_rate_source": break_rate_source,
        "break_rate_samples": break_rate_samples,
        "break_rate_unknown_n": break_rate_unknown_n,
        "thermo_score": thermo_score,
        "thermo_inputs": thermo_inputs,
        "yest_board_prem": prem["yest_board_prem"],
        "board_prem": prem["board_prem"],
        "mainline_conc": mainline_conc,
        "mainline_industry": mainline_industry,
        "samples": prem["samples"],
        "prem_samples": prem["samples"],
        "d1_cov": prem["d1_cov"],
        "d1_total": prem["d1_total"],
        "d1_insufficient": prem["d1_insufficient"],
    }


def cross_check(zt_codes: set[str], d1_limit_codes: set[str]) -> dict[str, Any]:
    """zt_pool 涨停集 vs 1d 自算涨停集 复算对照 (P1 验收「互相复算一致」留痕).

    返回 match/only_zt/only_d1/match_rate; 不设硬闸 (阈值标定域, §12 P1 验收
    为 ≥3 历史日人工抽核一致, 批侧每日留痕供对账).
    """
    inter = zt_codes & d1_limit_codes
    union = zt_codes | d1_limit_codes
    return {
        "match_n": len(inter),
        "only_zt": sorted(zt_codes - d1_limit_codes),
        "only_d1": sorted(d1_limit_codes - zt_codes),
        "match_rate": len(inter) / len(union) if union else _ZERO_DIV,
    }


__all__ = [
    "board_ecology",
    "cross_check",
    "premium_indicators",
]


def scan_input_readiness(
    cfg: Any,
    biz_date: Any,
    rows: list[dict[str, Any]],
    external_today: list[dict[str, Any]],
    external_prev: list[dict[str, Any]],
    market: dict[str, Any],
    *,
    closed: bool,
) -> dict[str, Any]:
    """ST 输入硬线唯一判据；业务写方与只读派发探针共用，不评可选评分因子。"""
    import math
    from my_trader_pkg.market.trading_session import previous_trading_day

    prev_date = previous_trading_day(biz_date)
    zt_today, zt_prev = external_today, external_prev
    # 当日 limit_pool 明细 (回退前) —— 炸板率唯一权威口径, 1d 自算仅作降级。
    limit_pool_rows = list(zt_today)
    codes = sorted({str(r["code"]) for r in rows if r.get("in_investable")})
    investable_codes = set(codes)
    data_notes: list[str] = []
    hard_notes: list[str] = []

    def _note(msg: str, *, hard: bool = False) -> None:
        data_notes.append(msg)
        if hard:
            hard_notes.append(msg)

    if not rows:
        _note(f"无可投域快照: {biz_date}", hard=True)
    if not closed:
        _note("目标交易日尚未收盘，禁止生成盘后信号", hard=True)
    last_bar_day = str(market.get("last_bar_day") or "")
    # B01 审计 A-B01-4 修复: 优先用数据源「有效数据日」众数 (feed_day) 判新鲜度;
    # 注入 loader (测试桩) 未提供时回退 last_bar_day, 保持既有口径兼容。
    feed_day = str(market.get("feed_day") or "") or last_bar_day
    market_fresh = feed_day == biz_date.strftime("%Y%m%d")
    closes_today = {
        c: v
        for c, v in (market.get("closes_today") or {}).items()
        if isinstance(v, (int, float)) and math.isfinite(v) and v > 0 and market_fresh
    }
    closes_prev = {
        c: v
        for c, v in (market.get("closes_prev") or {}).items()
        if isinstance(v, (int, float)) and math.isfinite(v) and v > 0
    }
    d1_limit_codes = set(market.get("limit_up_codes_1d") or set()) & set(closes_today)
    unknown_today = {
        str(r["code"])
        for r in market.get("limit_identity_unknown", [])
        if r.get("date") == biz_date.isoformat()
    }
    limit_closes = {c: v for c, v in closes_today.items() if c not in unknown_today}
    # 覆盖缺口分档 (2026-09-12 裁决 §1.5, 修正版): st_scan 侧只落**硬线 50%**
    # (对齐 lt/mt 池语义 `covered < len(codes) * 0.5` → degraded) —— 低于硬线
    # 时「从市场的一小半建池」比保留旧数据更差, 并入撤回守卫早退面;
    # 中间带 [50%, 95%) 保持数字化软 note (B02 语义: 停牌缺口不降级), 不设
    # 第二道 95% 降级线 —— 数据层就绪线 95% 的权威实现是 market_data_sync
    # (独立批 + 独立告警), 池层重复实现 = 同语义双实现 (规则 authority_sources)
    # + 与 B01「不引入覆盖率阈值」既有决定冲突。
    n_cov = len(investable_codes & closes_today.keys())
    if rows and not investable_codes:
        # 可投域快照有行、但没有任何 in_investable 码 = 可投域事实缺失 (2026-12-07 复审
        # S-01)。旧口径 `else 100.0` 把「0 只可投」算成满覆盖, 既不落硬 note 也不触发
        # 撤回守卫, 空结论以 ok/degraded=false 发布 —— 与「零候选看起来像正常空结论」
        # 同型。这里按 0% 覆盖记硬失败, 走既有 unavailable 早退面。
        _note("可投域快照有行但无任何可投码", hard=True)
        cov_pct = 0.0
    else:
        cov_pct = (n_cov / len(investable_codes) * 100.0) if investable_codes else 100.0
    cov_hard = float(cfg.st_cov_hard_pct)
    cov_ready = float(cfg.st_cov_degrade_pct)
    cov_hard_fail = cov_pct < cov_hard
    if not market_fresh or not closes_today:
        _note(f"当日行情缺失或日期不匹配 (1d 有效数据日 {feed_day or '无'})", hard=True)
    # 覆盖硬线 (2026-09-12 裁决 §1.5 修正版): 低于硬线并入撤回守卫早退面
    if cov_hard_fail:
        _note(
            f"可投域当日 1d 覆盖 {cov_pct:.1f}% < 硬线 {cfg.st_cov_hard_pct:g}% "
            f"(覆盖 {n_cov}/{len(investable_codes)}), 判定数据源不可用",
            hard=True,
        )
    if investable_codes - closes_today.keys():
        # 数字化留痕 (B01 审计 A-B01-4): 「部分」曾把 8/4195 的覆盖也写作
        # 「部分」—— 99.8% 缺失的幅度不可见, 无法从心跳判断严重程度。
        # 软 note (B02 A-B02-1): 覆盖率非 100% 属停牌等常态缺口, 只留痕不降级。
        # 中间带 [硬线, 就绪线) 显式点名 (2026-09-12 裁决 §1.5 修正版):
        # 不设第二道降级线, 只把「落在中间带」这件事写进 note 与 stats。
        band_note = (
            f", 处于中间带 [{cfg.st_cov_hard_pct:g}%, {cfg.st_cov_degrade_pct:g}%)"
            if cov_hard <= cov_pct < cov_ready
            else ""
        )
        _note(f"可投标的缺少当日有效收盘: 覆盖 {n_cov}/{len(investable_codes)}{band_note}")
    source_zt_codes = {str(r["code"]) for r in zt_today}
    source_prev_missing = not zt_prev
    zt_today, zt_source, daily_today = resolve_limit_rows(
        market,
        biz_date,
        zt_today,
        closes_today,
        current=True,
    )
    zt_prev, zt_prev_source, daily_prev = resolve_limit_rows(
        market,
        prev_date,
        zt_prev,
        closes_prev,
        current=False,
    )
    if not source_zt_codes and daily_today is None:
        _note("当日涨停池缺失", hard=True)
    if source_prev_missing and daily_prev is None:
        _note(f"前一交易日涨停池缺失: {prev_date}", hard=True)
    if daily_today is not None:
        _note(f"日线涨停自算；日内次数/封单/首次封板可缺，分类未知 {daily_today['unknown_n']} 只")

    # D-1 (`closes_prev`) 覆盖缺口留痕 (B03 审计 A-B03-5): 「昨日涨停股缺前收盘」
    # 会让晋级率/溢价类指标样本静默缩水 (独立盲审实测 2026-09-11 缺口 4/35), 旧
    # 实现零留痕 → 复盘时「指标为什么样本不足」不可考。只做数字化留痕 (软 note +
    # stats), **不设覆盖率下限阈值** (阈值口径属裁决域, 与本批无关)。
    d1_codes = [str(r["code"]) for r in zt_prev]
    d1_covered_n = sum(1 for c in d1_codes if c in closes_prev)
    if d1_covered_n < len(d1_codes):
        _note(f"前一交易日涨停股前收盘缺失: D-1 覆盖 {d1_covered_n}/{len(d1_codes)}")

    cross = cross_check(
        source_zt_codes,
        d1_limit_codes,
    )
    # 源缺失时复检不成立 (2026-09-15): ``source_zt_codes`` 取的是**回退前**的
    # zt_pool 文档集, 而 zt_today 在源缺失时已被 1d 自算回退填充 (见上方
    # ``if not zt_today`` 分支)。旧实现在这种情况下仍走同一句 message, 把
    # 「只有一个口径可用」渲染成「两口径交集 0 / 匹配率 0.00%」—— 读起来像
    # 相互矛盾, 复盘时会误判为复检失败 (2026-09-15 afterclose 挂死实证:
    # message 报「匹配率 0.00%」, 真因是当日涨停池文档未落库)。
    # 故显式分档: 源缺失 → 复检不参与, match_rate 置 None 并由 message 点名。
    cross_source_missing = not source_zt_codes and bool(d1_limit_codes)
    if cross_source_missing:
        cross["match_rate"] = None
        cross["source_missing"] = True
    # 复检自证失败 (B03 审计 A-B03-3): 两个涨停口径 (zt_pool 文档 vs 1d 自算) 都
    # 给出非空涨停集却交集为 0 = 相互矛盾, 既不是口径差异也不是「当日无候选」。
    # 旧实现静默放行, 且下游 break_board 把「不在 1d 涨停集」当「今日未涨停」的
    # 证明 → 把昨日连板股全量灌成伪断板。此处硬 note 数字化 + 降级 (行情面本身
    # 可用, 故不进 A-B03-1 的撤回守卫早退分支 —— 该分支只对「数据源不可用」生效)。
    cross_mismatch = bool(source_zt_codes) and bool(d1_limit_codes) and cross["match_n"] == 0
    if cross_mismatch:
        _note(
            f"涨停复检交集 0 (zt_pool {len(source_zt_codes)} 只 / 1d 复算 "
            f"{len(d1_limit_codes)} 只, only_zt {len(cross['only_zt'])} / "
            f"only_d1 {len(cross['only_d1'])}), 复检自证失败",
            hard=True,
        )
    return {
        "codes": codes,
        "investable_codes": investable_codes,
        "last_bar_day": last_bar_day,
        "feed_day": feed_day,
        "market_fresh": market_fresh,
        "closes_today": closes_today,
        "closes_prev": closes_prev,
        "limit_closes": limit_closes,
        "n_cov": n_cov,
        "cov_pct": cov_pct,
        "d1_limit_codes": d1_limit_codes,
        "cov_hard_fail": cov_hard_fail,
        "zt_today": zt_today,
        "zt_prev": zt_prev,
        "zt_source": zt_source,
        "zt_prev_source": zt_prev_source,
        "limit_pool_rows": limit_pool_rows,
        "thermo_scale": (
            float(cfg.st_zt_cnt_hot),
            float(cfg.st_dt_cnt_recede),
            float(cfg.st_break_rate_recede),
            float(cfg.st_promo_floor),
        ),
        "daily_today": daily_today,
        "daily_prev": daily_prev,
        "d1_codes": d1_codes,
        "d1_covered_n": d1_covered_n,
        "cross": cross,
        "cross_mismatch": cross_mismatch,
        "data_notes": data_notes,
        "hard_notes": hard_notes,
    }
