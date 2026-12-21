"""bc P2 基率校验 —— 人读报告渲染层（SPEC 20260912 §3.4）。

职责: 把 ``baserate_stage.run`` 装配好的 payload 渲染 Markdown 人读报告 —— ``_tbl``（表格骨架）、
``_stat_row`` / ``_count_row``（分布行与日数行）、``_bucket_gap``（分档样本不足标注）、
``_gaps``（未获支持 / 样本不足 / 未产出显式清单）、``render_md``（报告正文）。

分层分工:
- ``baserate_stage_stats``: 纯函数统计层（读数计算 + 共享常量）—— 本层只消费其读数与
  ``_pct`` / ``_threshold_key`` 等格式化函数，不重算任何口径；
- ``baserate_stage_md``（本模块）: 渲染；不取数、不落盘（落盘与命名在 ``baserate_stage.run``）；
- ``baserate_stage``: 取数、回放、装配 payload、原子写盘与 CLI，并再导出前两层名字。

纪律: 数字全部来自实跑 payload；未产出/样本不足项显式标注，不预填结论、不用观感补空白。
"""

from __future__ import annotations

import json
from collections.abc import Iterable, Sequence
from typing import Any

from my_trader_pkg.intel.bc import factors as bcfactors
from my_trader_pkg.intel.bc.baserate_stage_stats import (
    _ACTIVE_LIMIT_DAYS,
    _FOCUS_MONTHS,
    _ICE_GROUPS,
    _MIN_BUCKET_SAMPLES,
    _NEW_LISTING_SKIP_DAYS,
    _PATTERN_KEYS,
    _pct,
    _threshold_key,
)


def _tbl(headers: Sequence[str], rows: Iterable[Sequence[str]]) -> list[str]:
    """Markdown 表（表头 + 右对齐分隔行 + 数据行）；空样本行照实输出「—」。"""
    return ["", "| " + " | ".join(headers) + " |", "| :--- |" + " ---: |" * (len(headers) - 1)] + [
        "| " + " | ".join(str(c) for c in row) + " |" for row in rows
    ]


def _stat_row(label: str, stat: dict[str, Any] | None) -> list[str]:
    """「样本/均值/中位/胜率/p10」行（空样本 → 「—」）。

    缺键同样渲染「—」：B1 对照基线（``_baseline_stats``）只聚合 count/mean/win_rate
    三键（逐样本中位/分位不在聚合数组里），**取不到就不印数字** —— 原实现直取
    ``stat["median"]`` 会让任何有数据的窗口在渲染时 KeyError 崩掉（2026-09-12 实测）。
    """
    stat = stat or {}
    if not stat.get("count"):
        return [label, "0", "—", "—", "—", "—"]
    return [
        label,
        str(stat["count"]),
        _pct(stat.get("mean")),
        _pct(stat.get("median")),
        _pct(stat.get("win_rate")),
        _pct(stat.get("p10")),
    ]


def _count_row(
    label: str, stat: dict[str, Any] | None, keys: Sequence[str], count_key: str
) -> list[str]:
    """「日数/信号数 + 均值 + 中位 + 占比列」行（B2 与 B10 共用）。"""
    stat = stat or {}
    if not stat.get(count_key):
        return [label, "0", "—", "—", *("—" for _ in keys)]
    mean_key = "mean" if count_key == "days" else "mean_up_ratio"
    med_key = "median" if count_key == "days" else "median_up_ratio"
    return [
        label,
        str(stat[count_key]),
        _pct(stat.get(mean_key)),
        _pct(stat.get(med_key)),
        *(_pct(stat.get(k)) for k in keys),
    ]


def _bucket_gap(label: str, count: int) -> str:
    """分档样本量 → 样本不足标注（0 样本单列「未产出」；达标 → 空串由调用方滤除）。"""
    if count == 0:
        return f"{label}：0 事件，未产出。"
    return (
        f"{label}：样本 {count} < {_MIN_BUCKET_SAMPLES}，样本不足。"
        if count < _MIN_BUCKET_SAMPLES
        else ""
    )


def _return_gaps(
    label: str,
    cell: dict[str, Any],
    metrics: Sequence[tuple[str, str]],
) -> list[str]:
    return [
        _bucket_gap(f"{label}（{title}）", int((cell.get(key) or {}).get("count") or 0))
        for key, title in metrics
    ]


def _gaps(payload: dict[str, Any]) -> list[str]:
    """「未获支持 / 样本不足 / 未产出」显式清单（机械判定，不靠观感书写）。"""
    gaps: list[str] = []
    for label, key in (("冰点日", "after_ice_first_day"), ("双冰点及以上", "after_double_or_more")):
        if not ((payload.get("b2_continuation") or {}).get(key) or {}).get("days"):
            gaps.append(f"B2 续冰率（{label}）：0 样本日，未产出。")
    for month in _FOCUS_MONTHS:
        cell = ((payload.get("b10") or {}).get("focus_months") or {}).get(month) or {}
        if not cell.get("signals"):
            gaps.append(
                f"B10 失效窗口 {month}：该月无可用的冰点次日广度样本，未产出读数 —— "
                "不可据此判该段有效或失效。"
            )
    returns = (("r1_next", "次日收益"), ("r3_next", "3 日收益"))
    b3 = payload.get("b3") or {}
    for name, area in (("连板分档", "by_board"), ("辨识度分档", "by_recog_quintile")):
        for key, cell in (b3.get(area) or {}).items():
            label = f"B3 {name} {key}"
            events = int(cell.get("events") or 0)
            gaps.append(_bucket_gap(label, events))
            if events:
                metrics = (("r_open_next", "次日开盘溢价"), *returns)
                gaps.extend(_return_gaps(label, cell, metrics))
    for key, cell in (payload.get("patterns") or {}).items():
        hits = int(cell.get("hits") or 0)
        if not hits:
            gaps.append(
                f"B4/B5 形态 {key}：0 次触发（评估 {cell.get('evaluated', 0)} 样本），未产出。"
            )
        else:
            gaps.append(_bucket_gap(f"B4/B5 形态 {key}（触发）", hits))
            gaps.extend(_return_gaps(f"B4/B5 形态 {key}", cell, returns[:1]))
        if not (cell.get("r3_next") or {}).get("count"):
            gaps.append(f"B4/B5 形态 {key}：3 日收益无样本（相邻交易日缺失），3 日胜率未产出。")
        elif hits:
            gaps.extend(_return_gaps(f"B4/B5 形态 {key}", cell, returns[1:]))
    for quintile, cell in ((payload.get("b7") or {}).get("by_quintile") or {}).items():
        label = f"B7 五分位 {quintile}"
        events = int(cell.get("events") or 0)
        gaps.append(_bucket_gap(label, events))
        if events:
            b7_metrics = (*returns, ("excess_r1", "次日超额"), ("excess_r3", "3 日超额"))
            gaps.extend(_return_gaps(label, cell, b7_metrics))
    for key in bcfactors.BONUS_KEYS:
        cell = (payload.get("b8") or {}).get(key) or {}
        hit_n = int((cell.get("hit") or {}).get("count") or 0)
        miss_n = int((cell.get("miss") or {}).get("count") or 0)
        if not (hit_n and miss_n):
            gaps.append(f"B8 副属性 {key}：命中侧 n={hit_n} / 未命中侧 n={miss_n}，增量未产出。")
        else:
            gaps.append(_bucket_gap(f"B8 副属性 {key}（命中侧次日收益）", hit_n))
            gaps.append(_bucket_gap(f"B8 副属性 {key}（未命中侧次日收益）", miss_n))
    diag = payload.get("diag") or {}
    sr_days = int(diag.get("b8_sr_window_days") or 0)
    eq_days = int(diag.get("b8_equity_window_days") or 0)
    jgjj_n = int(diag.get("b8_jgjj_codes") or 0)
    if sr_days or eq_days or jgjj_n:
        b8_gap = (
            "B8 送转(bonus_share)/股权(equity)/超跌(oversold)：三腿 2026-09-13 已接线"
            "（财务按**公告日 PIT** / 披露日历 / 股权公告）；**数据源覆盖之外的日子记为"
            "「不可算」计入 uncomputable 列，不冒充「未命中」** —— "
            f"送转可算 {sr_days} 日、股权可算 {eq_days} 日、财务读数 {jgjj_n} 码。"
        )
    else:
        b8_gap = (
            "B8 送转(bonus_share)/股权(equity)/超跌(oversold)：三腿读数不可得（本 payload 无"
            "覆盖 diag），本轮未产出（见 uncomputable 列）。"
        )
    gaps += [
        "B11 人气因子：**未验证**（无人气榜历史回补，禁代理伪造，SPEC §3.4-B11）——"
        "本轮不产出任何数字。",
        b8_gap,
        "B4/B5 另三形态（一字开板 open_board / 横盘断档 sideways_gap / 尾盘反包 tail_reversal）："
        "本轮未产出 —— 尾盘反包无分时/Level2 读数（§1.3 不可判），另两形态不在 §3.4 B4/B5 清单"
        "点名范围。",
    ]
    return [g for g in gaps if g]


def render_md(payload: dict[str, Any]) -> str:
    """人读报告（数字全部来自实跑；未产出/样本不足项显式标注，不预填结论）。"""
    p = payload.get("params") or {}
    fusing = payload.get("b10") or {}
    b2, b3 = payload.get("b2") or {}, payload.get("b3") or {}
    b7 = payload.get("b7") or {}
    pats, base = payload.get("patterns") or {}, payload.get("baseline") or {}
    cont, rolling = payload.get("b2_continuation") or {}, fusing.get("rolling") or {}
    unknown_days = (payload.get("diag") or {}).get("days_stage_unknown")
    ku = [_threshold_key("share_ge", fusing.get(k) or 0.0) for k in ("up_min", "recover_ratio")]
    so = _threshold_key("share_open_ge", p.get("premium_next_day_min") or 0.0)

    def cell(group: str) -> dict[str, Any]:
        return (b2.get(group) or {}).get("breadth_next") or {}

    def idx(group: str) -> dict[str, Any]:
        return (b2.get(group) or {}).get("index_ret_next") or {}

    def sig(stat: dict[str, Any], label: str) -> list[str]:
        return _count_row(label, stat, ku, "signals")

    def opt(cell_dict: dict[str, Any], block: str, key: str) -> Any:
        return (cell_dict.get(block) or {}).get(key)

    out = [
        f"# bc P2 基率校验 {payload.get('start')}~{payload.get('end')}",
        "",
        f"- 窗口: {payload.get('window_note')}",
        f"- 交易日 {payload.get('calendar_days')} / 标的池 {payload.get('symbols')} / 有效码 "
        f"{payload.get('codes_kept')} / 本地 1d 末根 {payload.get('last_bar_day')}",
        "- 纪律: 只出数据不出结论；不引用未核实外部基率（SPEC §3.4）；未扣交易成本（毛收益）",
        "- 数据源：xtdata 日线（原始价判定、前复权收益），可选同日封存涨停池的盘中观测。",
        f"- 排除: E1 名称含 ST/退（当前名称近似历史）、E2 上市未满 {_NEW_LISTING_SKIP_DAYS} 交易日、"
        "E3 当日无成交、E4 一字板（仅「买不进」类统计：B3/B4/B5/B7/B8 触发日）",
        f"- 诊断: {json.dumps(payload.get('diag') or {}, ensure_ascii=False, allow_nan=False)}",
        "",
        "## 1. B1 对照基线（本窗口实测；P0 全窗口标尺 = 次日均值 +0.0551% / 胜率 48.05%）",
    ]
    out += _tbl(
        ["口径", "样本", "均值", "中位", "胜率", "p10"],
        [
            _stat_row(lbl, base.get(k))
            for lbl, k in (
                ("全市场次日 r1（E4 已剔，B1 口径）", "r1"),
                ("全市场次日 r1（含一字板，广度口径）", "r1_wide"),
            )
        ],
    )
    out += [
        "",
        "## 2. B2 冰点次日效应",
        "",
        "**定义**: 五档取 ``intel.st.env.classify_stage``（指标由 ``st.indicators.board_ecology`` "
        "按日线及已核盘中观测聚合）；「次日」= 紧邻交易日；上涨家数占比 = 次日 r1>0 家数 ÷ 可算家数"
        "（E4 不剔除，与 P0-B9 广口径一致）。",
        "全部交易日保留有效日线的广度和收益。阶段分组只纳入已确认样本，"
        "连续冰点遇未知中断，续冰要求本日和紧邻次日均已确认。",
    ]
    if unknown_days is not None:
        out.append(f"本轮有效日线中有 {unknown_days} 日的正式阶段未知。")
    out += _tbl(
        ["分层", "日数", "次日广度均值", "中位", "p10", "p90"],
        [
            [
                g,
                str(cell(g).get("days", 0)),
                _pct(cell(g).get("mean")),
                _pct(cell(g).get("median")),
                _pct(cell(g).get("p10")),
                _pct(cell(g).get("p90")),
            ]
            for g in _ICE_GROUPS
        ],
    )
    out += _tbl(
        ["分层", "样本", "次日指数收益均值", "中位", "胜率", "p10"],
        [_stat_row(g, idx(g)) for g in _ICE_GROUPS],
    )
    out += [
        "",
        "**续冰实测率**（对照全典 §4.5「冰点后再冰点 ≈10% / 双冰点后再冰点 ≈1%」假设 —— "
        "只报实测，不宣称验证/证伪）:",
    ]
    coverage = cont.get("coverage")
    if coverage is not None:
        sessions = coverage["sessions"]
        out.append(
            f"本日档位覆盖 {coverage['current_observed']}/{sessions} 日，"
            f"次日档位覆盖 {coverage['next_observed']}/{sessions} 日。"
        )
    out += _tbl(
        ["条件", "本日符合", "次日已观测", "次日仍冰点", "实测率"],
        [
            [
                lbl,
                str(((coverage or {}).get("condition_days") or {}).get(key, "—")),
                str((cont.get(key) or {}).get("days", 0)),
                str((cont.get(key) or {}).get("next_ice", 0)),
                _pct((cont.get(key) or {}).get("rate")),
            ]
            for lbl, key in (
                ("冰点日（连续第 1 日）", "after_ice_first_day"),
                ("双冰点及以上", "after_double_or_more"),
            )
        ],
    )
    out += [
        "",
        "## 3. B10 失灵窗口（冰点信号滚动窗口成功率，熔断阈值校准）",
        "",
        f"**口径**: 已确认冰点日中，取紧邻次日有市场上涨家数占比的样本；熔断门槛 "
        f"up_min={fusing.get('up_min')}、恢复线={fusing.get('recover_ratio')}（参数表值）；滚动窗口="
        f"{fusing.get('window')} 个信号（轨迹见 JSON ``b10.rolling.trace``）。",
        "### 3.1 按年",
    ]
    out += _tbl(
        ["年", "广度样本数", "次日广度均值", "中位", "≥门槛占比", "≥恢复线占比"],
        [sig(stat, year) for year, stat in sorted((fusing.get("by_year") or {}).items())],
    )
    out += ["", "### 3.2 按月（★ = SPEC 指认的量化时代失效段）"]
    out += _tbl(
        ["月", "广度样本数", "次日广度均值", "中位", "≥门槛占比", "≥恢复线占比"],
        [
            sig(stat, f"{month}{' ★' if month in _FOCUS_MONTHS else ''}")
            for month, stat in sorted((fusing.get("by_month") or {}).items())
        ],
    )
    out += [
        "",
        f"**滚动窗口**: 可算窗口 {rolling.get('windows', 0)} 个；均值低于门槛的窗口 "
        f"**{rolling.get('below_up_min', 0)}** 个；窗口均值区间 "
        f"[{_pct(rolling.get('min_mean'))}, {_pct(rolling.get('max_mean'))}]；最新窗口均值 "
        f"{_pct(rolling.get('last_mean'))}。（构造一个窗口需 {fusing.get('window')} 个信号，信号"
        "不足则不判定 —— 与 ``bc.env.evaluate_fusing`` 同口径。）",
        "",
        "## 4. B3 隔日溢价（涨停股次日开盘溢价，前复权）",
        "",
        "**口径**: ``r_open = open[T+1]/close[T] − 1``（T = 涨停日；E1/E2/E3/E4 已剔；相邻性 = T+1 "
        "必须紧邻交易日）；达标线取参数表 ``premium.next_day_min = "
        f"{p.get('premium_next_day_min')}``。",
        "### 4.1 连板数分档",
    ]
    out += _tbl(
        ["档", "事件", "开盘溢价均值", "中位", "胜率(>0)", "达标占比", "次日收益均值", "3 日均值"],
        [
            [
                lbl,
                str(c.get("events", 0)),
                _pct(opt(c, "r_open_next", "mean")),
                _pct(opt(c, "r_open_next", "median")),
                _pct(opt(c, "r_open_next", "win_rate")),
                _pct(c.get(so)),
                _pct(opt(c, "r1_next", "mean")),
                _pct(opt(c, "r3_next", "mean")),
            ]
            for lbl, c in [
                ("全部", b3.get("all") or {}),
                *sorted((b3.get("by_board") or {}).items()),
            ]
        ],
    )
    out += [
        "",
        "### 4.2 辨识度五分位分档",
        "",
        "**辨识度** = ``bc.factors.recognizability``（人气取参数表中性值、席位恒 0 —— 无历史人气榜/"
        "席位数据，禁代理伪造）；分位边界 = "
        f"{json.dumps(b3.get('recog_quintile_edges'), ensure_ascii=False, allow_nan=False)}。",
    ]
    out += _tbl(
        ["分位", "事件", "开盘溢价均值", "中位", "胜率(>0)", "次日收益均值"],
        [
            [
                q,
                str(c.get("events", 0)),
                _pct(opt(c, "r_open_next", "mean")),
                _pct(opt(c, "r_open_next", "median")),
                _pct(opt(c, "r_open_next", "win_rate")),
                _pct(opt(c, "r1_next", "mean")),
            ]
            for q, c in sorted((b3.get("by_recog_quintile") or {}).items())
        ],
    )
    out += [
        "",
        "## 5. B4 断板回踩 / B5 揉搓线·N 字（形态触发后收益）",
        "",
        "**降级标注**: 题材/行业映射不可得 → ① B4 ``hit_pullback`` 的 ``theme_rank`` 一律传 1"
        "（**不筛板块龙头**），退化为「近 10 日 ≥3 板 + 断板状态 + 当日最低 ≤12 日线×(1+容差) 且"
        "收盘站上 6 日线」；② B5 ``hit_rub_line`` 的 ``theme_alive`` 一律 True（纯 K 线口径）；"
        f"③ 评估域 = 近 {_ACTIVE_LIMIT_DAYS} 日 ≥1 次涨停的活跃子集（非全市场）；④ 候选预筛只放"
        "形态函数的必要条件，命中判定由 ``bc.patterns`` 给出。",
    ]
    out += _tbl(
        [
            "形态",
            "评估样本",
            "触发数",
            "触发率",
            "次日收益均值",
            "次日胜率",
            "3 日收益均值",
            "3 日胜率",
        ],
        [
            [
                key,
                str(c.get("evaluated", 0)),
                str(c.get("hits", 0)),
                _pct(c.get("hit_rate")),
                _pct(opt(c, "r1_next", "mean")),
                _pct(opt(c, "r1_next", "win_rate")),
                _pct(opt(c, "r3_next", "mean")),
                _pct(opt(c, "r3_next", "win_rate")),
            ]
            for key in _PATTERN_KEYS
            for c in [pats.get(key) or {}]
        ],
    )
    out += [
        "",
        "## 6. B7 辨识度五分位（次日/3 日收益与超额）",
        "",
        "**超额基准**取同一持有期的全市场可投域等权收益。3 日基准要求连续四个交易日收盘齐备，"
        "缺少该窗口市场收益时，3 日超额记为不可算。分位边界 = "
        f"{json.dumps(b7.get('edges'), ensure_ascii=False, allow_nan=False)}。",
    ]
    out += _tbl(
        [
            "分位",
            "事件",
            "次日收益均值",
            "次日超额均值",
            "次日超额中位",
            "3 日收益均值",
            "3 日超额均值",
        ],
        [
            [
                q,
                str(c.get("events", 0)),
                _pct(opt(c, "r1_next", "mean")),
                _pct(opt(c, "excess_r1", "mean")),
                _pct(opt(c, "excess_r1", "median")),
                _pct(opt(c, "r3_next", "mean")),
                _pct(opt(c, "excess_r3", "mean")),
            ]
            for q, c in sorted((b7.get("by_quintile") or {}).items())
        ],
    )
    out += [
        "",
        "## 7. B8 副属性增量（命中 vs 未命中次日收益差）",
        "",
        "**口径**: 仅可算该属性的事件进入两侧；``uncomputable`` = 该属性**读数不可得**的事件数"
        "—— 含「数据源覆盖之外」的日子（送转=披露日历快照年外，股权=``documents`` 最早发布日"
        "之前），这些日子记为不可算而**不是**「未命中」（覆盖范围见 §9 缺口清单与 ``diag``）。",
    ]
    out += _tbl(
        [
            "副属性",
            "命中样本",
            "命中均值",
            "未命中样本",
            "未命中均值",
            "差(均值)",
            "差(中位)",
            "不可算",
        ],
        [
            [
                key,
                str((c.get("hit") or {}).get("count", 0)),
                _pct((c.get("hit") or {}).get("mean")),
                str((c.get("miss") or {}).get("count", 0)),
                _pct((c.get("miss") or {}).get("mean")),
                _pct(c.get("delta_mean")),
                _pct(c.get("delta_median")),
                str(c.get("uncomputable", 0)),
            ]
            for key in bcfactors.BONUS_KEYS
            for c in [(payload.get("b8") or {}).get(key) or {}]
        ],
    )
    out += [
        "",
        "## 8. B11 人气因子（SPEC §3.4-B11 特殊条款）",
        "",
        f"**{payload.get('b11_note')}**",
        "",
        "## 9. 未获支持 / 样本不足 / 本轮未产出（显式清单）",
        "",
        *[f"- {line}" for line in payload.get("gaps") or []],
        "",
        "## 10. 已知局限（必读）",
        "",
        "1. **回放输入**：日线重建收盘涨停、跌停和连板。"
        "炸板次数来自同日封存涨停池，需核过盘中来源和收盘后的观测时点。"
        "只要有收盘涨停股缺少次数，当日炸板率就记为未知。",
        "2. **触板未封研究计数**：日线最高价触及涨停且收盘未封的股票数，"
        "只计入 ``touch_unsealed`` 诊断及日度 ``touch_unsealed_cnt``。"
        "炸板率的分母为收盘涨停股票数。",
        "3. **行业/题材映射缺位**: ``mainline_conc`` 为 None → §6.4 第三条强制修正（指数红 + 主线"
        "集中度骤降 → 降一档）在回放中不触发，档位分布与实盘日批可能有别。",
        "4. **E1 用当前名称近似历史 ST 状态**: 2023 年正常、2026 年成 ST 的标的被整段剔除（方向偏"
        "保守，但引入幸存者偏差风险）。",
        "5. **B4/B5 评估域为活跃子集**（近 10 日 ≥1 涨停），触发率不可与全市场口径混读；板块龙头/"
        "题材前置条件按 §5 降级标注。",
        "6. **分档与阈值均为自定义/初值**（连板 1/2/≥3、五分位边界、熔断门槛、隔日达标线），非外部"
        "权威；读数仅作标定输入。",
        "7. **未扣交易成本**（佣金/印花税/冲击成本），全部为毛收益；涨停股真实成本更高。",
        "8. **日线来源为本机 MiniQMT 数据目录**，未做第二日线数据源交叉校验。",
        "9. **本报告不含任何有效性/显著性结论**: 表中数字均为描述性读数，不构成投资建议，也不作为"
        "参数定稿依据（参数标定属 §12 P2 及以后，且须走棘轮收紧纪律）。",
        "",
        "## 11. 产物与复现",
        "",
        "| 项 | 位置 |",
        "| :--- | :--- |",
        "| 脚本 | ``my_trader_pkg/intel/bc/baserate_stage.py`` |",
        f"| 命令 | ``python -m my_trader_pkg.intel.bc.baserate_stage --start {payload.get('start')} "
        f"--end {payload.get('end')}`` |",
        f"| 机器可读产物 | ``{payload.get('json_path')}`` |",
        f"| 自动摘要 | ``{payload.get('md_path')}`` |",
        f"| 参数表 | ``configs/bc_params.toml``（schema v{p.get('schema_version')}） |",
        "",
    ]
    if payload.get("limit_pool_packs"):
        out.append(
            "复现时按机器可读产物的 ``limit_pool_packs`` 逐组追加 "
            "``--limit-pool-pack YYYYMMDD PATH SHA256 QUALITY_ROOT``，质量原件目录须用绝对路径。"
        )
    return "\n".join(out) + "\n"


__all__ = [
    "_bucket_gap",
    "_count_row",
    "_gaps",
    "_stat_row",
    "_tbl",
    "render_md",
]
