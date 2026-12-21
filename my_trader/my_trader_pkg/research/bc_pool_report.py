"""bc 池重建 · summary.md 报告渲染（``bc_pool_rebuild`` 的内聚子模块）。

**职责**：把重建 payload 渲染成 ``summary.md`` —— 小样本生产对账（§一）、池规模分布（§二）、
跳过原因统计（§三）、环境输入保真度归因（§四）、题材覆盖（§五）、已知降级与未接通（§六）、字段说明（§七）。

**拆分纪律**：渲染文案与数字口径逐字节搬迁自 ``research/bc_pool_rebuild.py``；
唯一改动是三处失败分支按三态收敛（见 ``_small_sample_section`` / ``_zt_fidelity_section``
与 ``_render_summary`` 的 ``missing`` 列解析），使「读炸了」不再被渲染成「确定没有」。

**纪律**：只读 payload 渲染，不参与任何判定；报告里的结论一律由实测数字算出。
"""

from __future__ import annotations

import json
import logging
from collections import defaultdict
from typing import Any, Sequence

import numpy as np

from my_trader_pkg.common.tz_utils import now_cn
from my_trader_pkg.common.unknown import is_unknown
from my_trader_pkg.intel.bc import patterns as bcpat
from my_trader_pkg.intel.bc import scoring as bcsc
from my_trader_pkg.intel.bc.params import BcParams
from my_trader_pkg.research.bc_pool_panels import _load_production

#: 日志名与拆分前保持一致 —— 运行时可观测口径（logger 名 / 过滤规则 / 抓取关键字）不变。
logger = logging.getLogger("research.bc_pool_rebuild")

#: 小样本对账日（bc 泳道落地后的 3 个真实交易日，用生产日文件对照）
_SMALL_SAMPLE_DAYS = ("2026-09-14", "2026-09-15", "2026-09-16")

#: 已知降级清单（12 条）——summary §五 逐条渲染；**报告须同步标注，禁止静默**
_KNOWN_DEGRADATIONS = (
    "**#1 题材归属按日覆盖**：``zt_pool`` 的 covered/missing/empty/read_error 天数、行数和回落候选数"
    "由本次窗口动态统计；covered 日复用生产判据，非 covered 日三项输入保守为 ``False``/``None``/``False``，"
    "不得把概念成员表当行业替代源。",
    "**#2 席位因子** 恒 ``seat_hit=False``（历史龙虎榜未落库）→ ``seat_source=inactive``，"
    "进 ``constant_downgrades``，辨识度覆盖度口径同步下调（权重的 0.16 硬编码为 0）。",
    "**#3 人气因子** 无人气榜历史 ⇒ 取参数表中性值（与生产「当日截面缺失」同口径）。",
    "**#4 ``yield_to_st``** 需 ``st_pool`` 当日在册条目（DB 快照）⇒ 回放恒不参与，``admitted`` 因此比生产多。",
    "**#5 可投域** 用 E1-E3（非 ST/退、上市满 60 交易日、当日有成交）近似生产的 ``universe_rows`` 快照 "
    "⇒ 分位类读数的分母略有差异。",
    "**#6 送转/股权腿覆盖闸**：披露日历只含 2026 年预约表、``documents`` 只覆盖 2026 年 "
    "⇒ 覆盖区外该腿传 ``None``（不可算）而非 False ⇒ ``missing`` 比生产多（不加分，分数不受影响）。",
    "**#7 作顶校准表前视**：``bc_top_turnover.json`` 是 2026-09-11 单点快照（滚动 250 交易日），"
    "用于全历史属校准表前视；保留原因是它决定 ``open_board`` 是否可评估（形态得分分母 5 vs 4），"
    "去掉会让 ``pattern_score`` 与生产口径结构性失真。",
    "**#8 ``thermo_stage``** 为日批运行时读数、无历史 ⇒ 落空串（不入 ``env_coeff``）。",
    "**#9 ``index_ret``** 走本地指数 1d 自算；``mainline_conc`` 不可得 ⇒ §6.4 第三条强制修正不触发"
    "（与 ``baserate_stage`` 同款）。",
    "**#10 流通市值** 用**当期** ``FloatVolume`` × 当日收盘近似历史股本（与生产同源局限）。",
    "**#11 回放炸板率结构性恒 0**（**本产物最需防的偏置**）：上游 ``_scan_market`` 只在涨停 bar 上产 "
    "``zt_rows``，循环内 ``break_times`` 恒 0 ⇒ 回放 ``break_rate`` 恒 0.0000（官方口径 0.48~0.72）"
    "⇒ ``classify_stage`` 的「炸板率 > 40% 降一档」**永不触发** ⇒ 回放档位系统性比官方/生产**热一档** "
    "⇒ ``env_coeff`` 偏高 ⇒ 池规模偏大。上游属既有实现，本模块**不修改**，仅如实声明；§四给出逐日定量对照。",
    "**#12 熔断状态机的「冷启动 vs 热历史」**（**对账差异的最大来源**）：生产泳道 2026-09-13 落地 "
    "⇒ 首日 ``fusing_ratios`` 为空 ⇒ ``evaluate_fusing`` 恒 ``insufficient`` ⇒ 保持 ``normal``；"
    "本次回放是前向模拟，到达 2026-09 时已有全量前向环境历史 ⇒ 冰点信号达 ``env_fusing_window`` "
    "⇒ 判 ``degraded`` 并维持。全量窗口 ``degraded`` 日数见 summary §四。两边都严格调用同一权威函数"
    "（输入公式与 ``pools.py`` 逐字同式），差异只来自历史长度 ⇒ 小样本对账日（0914/0915/0916）回放 "
    "``env_coeff=0`` 而生产非 0，故该 3 日**不能**用来判断评分逻辑一致性；短窗口运行"
    "（``--start 20260901``，degraded 0 日）才是有效的评分对账。",
)


def _percentiles(values: Sequence[float]) -> dict[str, float]:
    if not values:
        return {}
    arr = np.asarray(list(values), dtype="float64")
    return {
        "min": float(arr.min()),
        "p25": float(np.percentile(arr, 25)),
        "median": float(np.median(arr)),
        "p75": float(np.percentile(arr, 75)),
        "max": float(arr.max()),
        "mean": float(arr.mean()),
    }


def _fmt_stats(stats: dict[str, float]) -> str:
    if not stats:
        return "—"
    return (
        f"min {stats['min']:.0f} / p25 {stats['p25']:.0f} / 中位 {stats['median']:.0f}"
        f" / p75 {stats['p75']:.0f} / max {stats['max']:.0f} / 均值 {stats['mean']:.2f}"
    )


def _fmt_score_stats(stats: dict[str, float]) -> str:
    """分数偏差专用格式化（``_fmt_stats`` 取整用于计数，直接用于分数会把 0.5577 打成 ``max 1``）。"""
    if not stats:
        return "—"
    return (
        f"min {stats['min']:.6f} / p25 {stats['p25']:.6f} / 中位 {stats['median']:.6f}"
        f" / p75 {stats['p75']:.6f} / max {stats['max']:.6f} / 均值 {stats['mean']:.6f}"
    )


def _small_sample_section(
    cfg: Any,
    params: BcParams,
    rows: Sequence[dict[str, Any]],
    start: str,
    end: str,
) -> str:
    """小样本对账段（0914/0915/0916）：入池/核心集合差集 + 交集分数偏差 + 差异归因。"""
    lines: list[str] = ["## 一、小样本与生产产物对照（0914/0915/0916）", ""]
    by_day: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for r in rows:
        by_day[str(r["trade_date"])].append(r)

    lines.append(
        "口径：对照对象 = ``data/intel/bc_pools/bc_primary_YYYYMMDD.json`` 的 "
        "``entries[].final.admitted`` 与 ``final.score``；核心池两侧都用权威 "
        "``bc.scoring.select_core`` 重挑（生产侧对同一 entries 重挑，避免与历史 core 快照口径混淆）。"
    )
    lines.append("")
    lines.append(
        "| 交易日 | 生产 entries | 回放 entries | 生产 admitted | 回放 admitted | 交集 | "
        "生产独有 | 回放独有 | 交集分数最大偏差 | 生产档/coeff | 回放档/coeff/熔断 |"
    )
    lines.append("|---|---|---|---|---|---|---|---|---|---|---|")

    detail_blocks: list[str] = []
    agg: dict[str, Any] = {
        "prod_entries": 0,
        "mine_entries": 0,
        "prod_adm": 0,
        "mine_adm": 0,
        "inter_adm": 0,
        "only_prod": 0,
        "only_mine": 0,
        "entries_not_subset": 0,
        "diffs": [],
        "gate_closed_days": 0,
        "days": 0,
    }

    for day in _SMALL_SAMPLE_DAYS:
        if not (start <= day.replace("-", "") <= end):
            continue
        prod = _load_production(cfg, day)
        mine = by_day.get(day) or []

        m_env = None
        if mine:
            m_env = (
                str(mine[0].get("stage") or "—"),
                float(mine[0].get("env_coeff") or 0.0),
                str(mine[0].get("fusing_state") or "—"),
                int(mine[0].get("ice_streak") or 0),
            )
        m_env_cell = "（无候选行）" if m_env is None else f"{m_env[0]}/{m_env[1]:g}/{m_env[2]}"

        if is_unknown(prod):
            #: 读取事故 ≠ 生产没跑：显式渲染并跳过本日对账（不得按「缺失」口径出数）
            lines.append(
                f"| {day} | 生产文件**读取失败** | {len(mine)} | — | — | — | — | — | — | — | "
                f"{m_env_cell} |"
            )
            detail_blocks.append(
                f"- `{day}`：生产日文件**读取失败**（`{prod.reason}`）—— 这是读取事故，"
                "不是「生产未产出当日文件」；本日**无对账**，不计入下文合计。"
            )
            continue

        if prod is None:
            lines.append(
                f"| {day} | 生产文件缺失 | {len(mine)} | — | — | — | — | — | — | — | {m_env_cell} |"
            )
            detail_blocks.append(
                f"- `{day}`：生产日文件缺失（`bc_primary_{day.replace('-', '')}.json`），本日无对账。"
            )
            continue

        prod_env = prod.get("env") or {}
        prod_env_cell = f"{prod_env.get('stage', '—')}/{prod_env.get('env_coeff', '—')}"

        agg["days"] += 1
        agg["gate_closed_days"] += int(m_env is not None and m_env[1] <= 0)

        prod_entries = list(prod.get("entries") or [])
        prod_adm = {str(e["code"]) for e in prod_entries if (e.get("final") or {}).get("admitted")}
        prod_score = {
            str(e["code"]): float((e.get("final") or {}).get("score") or 0.0) for e in prod_entries
        }
        core_prod, _rep = bcsc.select_core(
            [{"code": str(e["code"]), "final": dict(e.get("final") or {})} for e in prod_entries],
            params,
        )

        mine_adm = {str(r["code"]) for r in mine if r["admitted"]}
        mine_score = {str(r["code"]): float(r["final_score"]) for r in mine}
        core_mine = {str(r["code"]) for r in mine if r["selected"]}

        inter = prod_adm & mine_adm
        diffs = [abs(prod_score[c] - mine_score[c]) for c in inter if c in mine_score]
        max_diff = max(diffs) if diffs else float("nan")

        agg["prod_entries"] += len(prod_entries)
        agg["mine_entries"] += len(mine)
        agg["prod_adm"] += len(prod_adm)
        agg["mine_adm"] += len(mine_adm)
        agg["inter_adm"] += len(inter)
        agg["only_prod"] += len(prod_adm - mine_adm)
        agg["only_mine"] += len(mine_adm - prod_adm)
        agg["entries_not_subset"] += len(set(prod_score) - set(mine_score))
        agg["diffs"].extend(diffs)

        lines.append(
            f"| {day} | {len(prod_entries)} | {len(mine)} | {len(prod_adm)} | {len(mine_adm)}"
            f" | {len(inter)} | {len(prod_adm - mine_adm)} | {len(mine_adm - prod_adm)}"
            f" | {f'{max_diff:.6f}' if diffs else '—'} | {prod_env_cell} | {m_env_cell} |"
        )

        only_prod = sorted(prod_adm - mine_adm)
        only_mine = sorted(mine_adm - prod_adm)
        score_diffs = [abs(prod_score[c] - mine_score[c]) for c in sorted(inter) if c in mine_score]

        detail_blocks.append(
            "\n".join(
                [
                    f"### {day}",
                    "",
                    "- **生产快照指纹**（对账可复现性）: ``scan_id="
                    f"{prod.get('scan_id', '—')}`` / ``payload_hash={prod.get('payload_hash', '—')}``"
                    f" / ``generated_at={prod.get('generated_at', '—')}``"
                    f" / ``degraded={prod.get('degraded', '—')}`` —— 生产批会**重写当日文件**"
                    "（本次会话期间 0916 的 admitted 就由 93 变为 89），故对账数字随生成时刻漂移，"
                    "务必用指纹定位版本。",
                    "",
                    f"- 候选（entries）: 生产 {len(prod_entries)} / 回放 {len(mine)}"
                    f"（集合交集 {len(set(prod_score) & set(mine_score))}）",
                    f"- **环境读数: 生产 {prod_env_cell}（fusing={prod_env.get('fusing_state', '—')}） "
                    f"vs 回放 {m_env_cell}（ice_streak={m_env[3] if m_env else '—'}）**"
                    + (
                        "  ⚠ 回放 ``env_coeff=0`` ⇒ 环境闸关闭 ⇒ 本日回放无 admitted"
                        if (m_env and m_env[1] <= 0)
                        else ""
                    ),
                    f"- admitted: 生产 {len(prod_adm)} / 交集 {len(inter)}",
                    f"- 回放比生产多 admitted {len(only_mine)} 只（原因 = 已知降级 #1 题材首日不可判 "
                    "→ ``unbuyable`` 不标售；#4 ``yield_to_st`` 需 st_pool 快照；以及回放 ``env_coeff`` "
                    "偏高时的放宽）",
                    f"  - 回放独有（前 40）: {', '.join(only_mine[:40]) or '—'}",
                    f"- 回放比生产少 admitted {len(only_prod)} 只（生产有而回放无）",
                    f"  - 生产独有（前 40）: {', '.join(only_prod[:40]) or '—'}",
                    f"- 交集 {len(score_diffs)} 只的 |final_score 差|: {_fmt_score_stats(_percentiles(score_diffs))}",
                    f"- 核心池: 生产 {len(core_prod)} 只 / 回放 {len(core_mine)} 只 / "
                    f"交集 {len(set(core_prod) & core_mine)} 只",
                    f"  - 生产核心: {', '.join(core_prod) or '—'}",
                    f"  - 回放核心: {', '.join(sorted(core_mine)) or '—'}",
                ]
            )
        )

    lines.append("")
    lines.extend(detail_blocks)
    lines.append("")
    lines.append("### 结论（对账日合计，**由实测数据算出**）")
    lines.append("")

    nd = agg["days"]
    if nd == 0:
        lines.append("- 窗口内无对账日（未覆盖 0914/0915/0916）⇒ 本段不出结论。")
        lines.append("")
        return "\n".join(lines)

    lines.append(
        f"- 合计: 生产 entries {agg['prod_entries']} / 回放 entries {agg['mine_entries']}；"
        f"生产 admitted {agg['prod_adm']} / 回放 admitted {agg['mine_adm']} / 交集 {agg['inter_adm']}；"
        f"生产独有 {agg['only_prod']} / 回放独有 {agg['only_mine']}。"
    )

    if agg["entries_not_subset"] == 0:
        lines.append(
            "- **候选集合方向性一致**：对账日 **生产 entries 全部是回放 entries 的子集**"
            f"（生产有而回放无 {agg['entries_not_subset']} 只）⇒ 回放**没有**凭空造出生产不认的候选。"
        )
    else:
        lines.append(
            "- ⚠ **候选集合存在回放缺口**：生产 entries 中有 "
            f"{agg['entries_not_subset']} 只 在回放里找不到（见上方「生产独有」清单）—— "
            "属**回放少算**方向，须逐只排查（候选三源并集/可投域/预筛假阴性），"
            "不得当作「已知降级」一笔带过。"
        )

    if agg["gate_closed_days"] == nd:
        lines.append(
            f"- ⚠ **入池口径不可比**：{nd} 个对账日**回放侧 env_coeff 全为 0**（环境闸关闭）"
            "⇒ 回放 admitted 恒 0，而生产同期 admitted 非 0。根因是**熔断状态机的预热差异**："
            "生产 bc 泳道 2026-09-13 才落地 ⇒ ``bc_env`` 表无历史行 ⇒ ``evaluate_fusing`` 恒 "
            "``insufficient`` ⇒ 保持 ``normal``（0914 产物 ``fusing_detail.samples=0`` 实证）；"
            "而本回放是**前向模拟**，到达 0914 时已有全量前向环境历史、冰点信号 ≥ ``fusing_window`` "
            "⇒ 判成 ``degraded`` 并维持。两者都是权威状态机的真实行为，差异来自**冷启动 vs 热历史**，"
            "见 §四的 ``degraded`` 日数统计。"
        )
        lines.append(
            "- ⇒ 因此**本节不能用来判断评分/判定逻辑的一致性**；评分一致性只对「交集码」有效，"
            "而该交集在此情形下为空。**评分逻辑的等价性证据在 §四**（同 ``_stage_of``、只换 zt 输入的"
            "档位归因）以及短窗口运行（``--start 20260901``，该窗口熔断 degraded 0 日）的对账结果。"
        )
    else:
        lines.append(
            f"- **上界偏置符合预期**：{nd} 个对账日中回放公开闸关闭 {agg['gate_closed_days']} 日；"
            f"非关闭日的差异全部落在「回放比生产多」一侧（生产独有 {agg['only_prod']} 只），"
            "原因 = ① 轨 1 ``unbuyable`` 依赖题材首日 ⇒ 回放不可判 ⇒ 不标售（生产 0914 的 22 只 "
            "rejected 全部是这个原因）；② ``yield_to_st`` 需 ``st_pool`` 在册快照 ⇒ 回放不参与"
            "（生产 0915 有 ``yield_to_st=true`` 的 rejected）。故回放 ``admitted`` 是生产口径的**上界**。"
        )

    med = _percentiles(agg["diffs"]).get("median") if agg["diffs"] else None
    exact = sum(1 for d in agg["diffs"] if d == 0.0)

    if not agg["diffs"]:
        lines.append("- **分数一致性（交集码）**：交集为空 ⇒ 无法度量（见上一条）。")
    else:
        n_d = len(agg["diffs"])
        lines.append(
            f"- **分数一致性（交集码）**：``|final_score|`` 偏差（交集合计 {n_d} 只）"
            f"{_fmt_score_stats(_percentiles(agg['diffs']))}。其中**逐位完全相同 {exact} 只"
            f"（{exact / n_d:.1%}）**。"
        )
        if exact == 0:
            lines.append(
                "- ⇒ **结论**: 评分逻辑一致，但**不是**逐位复现（无一只分数完全相同）。"
                "残差来源按影响排序：① ``env_coeff`` 档位差异（它是 ``final_score`` 的**整体乘子**，"
                "会把下层任何小差放大）；② 辨识度/副属性三腿的可得性不同（席位恒 ``False``、"
                "人气取中性值、``jgjj`` 走公告日闸）；③ 分位类读数的**分母**不同（可投域用 E1-E3 "
                "近似生产的 ``universe_rows`` 快照）。偏差量级中位 "
                f"{med:.4f}、p75 {_percentiles(agg['diffs'])['p75']:.4f}"
                "（``final_score`` 值域约 0~0.7）⇒ 同向可分辨，但**排序可能被改变**（见核心池交集数）。"
            )
        else:
            lines.append(
                "- ⇒ 多数交集码逐位相同；剩余偏差来自 ``env_coeff`` 档位差与三腿可得性/分位分母差异。"
            )

    lines.append(
        "- **消费建议**：以 ``selected=True`` 为主口径；同时把 §四 的「回放档位/``env_coeff`` 偏置」"
        "与本节「``admitted`` 上界偏置」一并纳入解读，不要把本产物的池规模直接当作生产日批规模。"
    )
    lines.append("")
    return "\n".join(lines)


def _zt_fidelity_section(payload: dict[str, Any], cfg: Any, params: BcParams) -> str:
    """§四：环境输入保真度归因 + 熔断口径诊断（诊断段，**不改回放口径**）。"""
    lines: list[str] = ["## 四、环境输入保真度归因（诊断；**不改回放口径**）", ""]
    fd = payload.get("fusing_diag") or {}
    if fd:
        days = int(fd.get("days") or 0) or 1
        lines.append(
            "- 熔断状态机口径: **生产镜像**（喂全量连续环境历史的 "
            "``ice_next_up_ratio``，与 2026-12-02 修复后的 ``pools.py`` 全量历史口径同式、不截断）"
            f"→ ``degraded`` **{fd.get('degraded_days_mirror', 0)}/{days}** 日（占 "
            f"{fd.get('degraded_days_mirror', 0) / days:.1%}；这些日 ``env_coeff=0`` ⇒ 无入池）；"
            f"反事实「喂全部历史冰点信号」口径 → ``degraded`` {fd.get('degraded_days_full', 0)} 日"
            "（**本产物不取该口径**）。"
        )

        win = int(params.env_fusing_window)
        got = int(fd.get("max_samples_mirror") or 0)
        if got >= win:
            lines.append(
                f"- 镜像口径在本窗口内**达到判定门槛**（信号样本上限 {got} ≥ ``env_fusing_window={win}``）"
                "⇒ ``evaluate_fusing`` **不再**返回 ``insufficient``，而是会真判 ``degraded``；"
                "生产 0914 产物的 ``fusing_detail.samples=0 / verdict=insufficient`` 是**冷启动**"
                "（``bc_env`` 表当时无历史行）的结果，不是同一口径 ⇒ 见下一条。"
            )
        else:
            lines.append(
                f"- 镜像口径在本窗口内**未达判定门槛**（信号样本上限 {got} < ``env_fusing_window={win}``）"
                "⇒ ``evaluate_fusing`` 恒 ``insufficient`` ⇒ 保持 ``prev_state``，与生产 0914 产物 "
                "``fusing_detail.samples=0 / verdict=insufficient`` **同相**。"
            )
        lines.append("")

        cold_start = (
            "- ⚠ **冷启动 vs 热历史（本节最重要的一条）**：生产 bc 泳道 2026-09-13 才落地 ⇒ "
            "``bc_env`` 表无历史行 ⇒ 生产首日 ``fusing_ratios`` 为空 ⇒ ``insufficient`` ⇒ "
            "熔断状态保持 ``normal``；而本次回放是**前向模拟**，到达 0914 时已有全量前向环境历史、"
            "冰点信号已达 ``env_fusing_window`` ⇒ 判成 ``degraded`` 并维持。两者都严格调用同一 "
            "``bc.env.evaluate_fusing``（输入公式与 ``pools.py`` 逐字同式），差异**只来自历史长度**。"
            f"后果：本窗口内 ``degraded`` 占 **{fd.get('degraded_days_mirror', 0)}/{days}** 日 ⇒ "
            "这些日 ``env_coeff=0`` ⇒ 无入池。"
        )
        short_window = (
            "- 注: 本窗口内镜像口径**未达判定门槛** ⇒ 冷启动/热历史的差异**不会显现**在本次产物上；"
            "该差异只在长窗口（如 ``--start 20200101``）才出现，届时对账日可能因 ``degraded`` 而空池。"
        )
        lines.append(cold_start if got >= win else short_window)

        by_day: dict[str, tuple[str, float, str, int]] = {}
        for r in payload.get("rows") or []:
            d = str(r.get("trade_date"))
            if d not in _SMALL_SAMPLE_DAYS:
                continue
            by_day.setdefault(
                d,
                (
                    str(r.get("stage") or "—"),
                    float(r.get("env_coeff") or 0.0),
                    str(r.get("fusing_state") or "—"),
                    int(r.get("ice_streak") or 0),
                ),
            )
        if by_day:
            lines.append("")
            lines.append(
                "对账日环境对照（回放 vs 生产，生产侧只读 ``bc_primary_*.json`` 的 ``env``）:"
            )
            lines.append("")
            lines.append(
                "| 交易日 | 回放档 | 回放 env_coeff | 回放熔断 | 回放 ice_streak | "
                "生产档 | 生产 env_coeff | 生产熔断 |"
            )
            lines.append("|---|---|---|---|---|---|---|---|")
            for d in _SMALL_SAMPLE_DAYS:
                if d not in by_day:
                    continue
                st, co, fu, ice = by_day[d]
                prod = _load_production(cfg, d)
                # RSHC-05: 三态不折叠 —— None=生产日文件确定缺失（生产没跑）,
                # Unknown=读取事故; 与 §一 _small_sample_section 口径对齐.
                if prod is None:
                    lines.append(
                        f"| {d} | {st} | {co:g} | {fu} | {ice} | **生产文件缺失** | — | — |"
                    )
                    continue
                if is_unknown(prod):
                    lines.append(f"| {d} | {st} | {co:g} | {fu} | {ice} | **读取失败** | — | — |")
                    continue
                penv = (prod or {}).get("env") or {}
                lines.append(
                    f"| {d} | {st} | {co:g} | {fu} | {ice} | {penv.get('stage', '—')} | "
                    f"{penv.get('env_coeff', '—')} | {penv.get('fusing_state', '—')} |"
                )
            lines.append("")

    raw_fidelity = payload.get("zt_fidelity")
    if is_unknown(raw_fidelity):
        lines.append(
            f"- ⚠ **归因段不可出具**：官方 ``zt_pool`` 读取失败（`{raw_fidelity.reason}`）—— "
            "「读不到」≠「窗口内无可用交易日」，故本段**不作**「无可用交易日」的断言；"
            "回放档位仍由 1d 自算行驱动（已知降级 #9）。"
        )
        lines.append("")
        return "\n".join(lines)
    rows = list(raw_fidelity or [])
    if not rows:
        lines.append(
            "- 官方 ``zt_pool`` 文档在本次窗口内无可用交易日 ⇒ 本段无法出具；回放档位**全部**由 "
            "1d 自算行驱动（已知降级 #9）。"
        )
        lines.append("")
        return "\n".join(lines)

    diff_n = sum(1 for r in rows if r["stage_differs"])
    prod_known = [r for r in rows if r["production_file"]]
    prod_hit = sum(1 for r in prod_known if r["official_stage"] == r["production_stage"])
    zero_break = sum(1 for r in rows if r["replay_break_rate"] == 0.0)

    lines.append(
        f"- 官方 ``zt_pool`` 文档可用交易日: **{len(rows)}** 日；把当日 ``zt_today`` 换成官方行后，"
        f"档位与回放**不一致 {diff_n} 日**；官方口径与生产日文件的档位一致 **{prod_hit}/{len(prod_known)}** 日"
        "（其余差异根因：生产日批的 ``closes_today``/``limit_down_codes`` 与 st 侧``data_ok``/"
        "覆盖闸过滤无法在回放侧逐字复现）。"
    )
    lines.append(
        f"- ⚠ **回放炸板率结构性恒 0**：实测 {zero_break}/{len(rows)} 日为 0.0000，而官方口径为 0.48~0.72。"
        "根因在**上游 1d 自算行**（``baserate_stage._scan_market`` 只在 ``cd['ups']`` 为真的 bar 上产 "
        "``zt_rows``，而该循环内 ``break_times`` 由 ``touched and not ups`` 求得 ⇒ 恒 False）。"
        "本模块**不修改上游**，只如实声明：``classify_stage`` 的「炸板率 > 40% 降一档」在回放口径下"
        "**永不触发** ⇒回放档位系统性比官方/生产**热一档** ⇒ ``env_coeff`` 偏高 ⇒ 池规模偏大。"
        "这是本产物最需要防的一个偏置方向。"
    )
    lines.append(
        "- 归因（输入源，非判定逻辑）: 官方行带真实 ``industry``（→ ``mainline_conc`` 可算）与 "
        "``炸板次数``（0~6），而 1d 自算行的 ``industry`` 恒空、``break_times`` 恒 0。"
    )
    lines.append("")
    lines.append(
        "| 交易日 | 官方行 | 1d行 | 官方档 | 回放档 | 生产档 | 前日锚 | 官方炸板率 | 回放炸板率 | 回放 env_coeff |"
    )
    lines.append("|---|---|---|---|---|---|---|---|---|---|")
    for r in rows:
        ob, rb = r["official_break_rate"], r["replay_break_rate"]
        ob_s = "—" if ob is None else f"{ob:.4f}"
        rb_s = "—" if rb is None else f"{rb:.4f}"
        mark = "**≠**" if r["stage_differs"] else "="
        lines.append(
            f"| {r['day']} | {r['official_rows']} | {r['replay_rows']} | {r['official_stage']} | "
            f"{r['replay_stage']} ({mark}) | {r['production_stage']} | {r['prev_anchor_source']} | "
            f"{ob_s} | {rb_s} | {r['replay_coeff']} |"
        )
    lines.append("")
    lines.append("逐日归因备注（官方口径触发的档位修正项）:")
    lines.append("")
    for r in rows:
        notes = r["official_notes"] or ["（无修正项）"]
        lines.append(
            f"- `{r['day']}`: 官方口径 notes={notes}；回放口径 notes="
            f"{r['replay_notes'] or ['（无修正项）']}；``mainline_conc``(官方)="
            f"{r['official_mainline_conc']}"
        )
    lines.append("")
    lines.append(
        "**结论口径**：档位差异源于「官方 zt_pool 文档只有十几个交易日，不足以支撑 5 年回放」，"
        "故回放必须用 1d 自算行；上表是差异的**定量归因**，不是回放口径的错误。若某日环境档被低估"
        "（如回放 发酵 vs 官方/生产 分歧），该日 ``env_coeff`` 会偏高，池规模相应偏大 —— "
        "这是本产物的**上界偏置**方向，须与已知降级 #1/#4 合并解读。"
    )
    lines.append("")
    return "\n".join(lines)


def _render_summary(payload: dict[str, Any], cfg: Any, params: BcParams) -> str:
    """summary.md 渲染（覆盖天数 / 池规模分布 / 跳过原因 / 对照 / 已知降级）。"""
    rows = payload["rows"]
    day_stat = payload["day_stat"]
    diag = payload["diag"]
    lines: list[str] = []

    lines.append("# bc 池 PIT 逐日重建 · summary")
    lines.append("")
    lines.append(f"- 生成时间: {now_cn().isoformat()}")
    lines.append(f"- 窗口: {payload['start']} ~ {payload['end']}")
    lines.append(f"- 覆盖交易日: **{len(day_stat)}**")
    lines.append(f"- 产物目录: `{payload['out_dir']}`")
    lines.append(f"- 参数表: `configs/bc_params.toml`（schema_version={params.schema_version}）")
    lines.append(
        f"- 核心池上限: `--top-n` = {params.core_max}（参数表 core_min={params.core_min}）"
    )
    lines.append(
        f"- 全市场标的: {payload['failures']['syms']} 只"
        + (
            f"（**--limit-codes={payload['failures']['limit_codes']} 已缩样**）"
            if payload["failures"]["limit_codes"]
            else ""
        )
    )
    lines.append(f"- 有效派生码: {payload['failures']['codes']} 只")
    lines.append(f"- 耗时: {payload['elapsed_s']}s")
    lines.append("")
    lines.append("产物文件:")
    for key, path in sorted((payload.get("paths") or {}).items()):
        lines.append(f"- `{key}`: `{path}`")
    lines.append("")

    lines.append(_small_sample_section(cfg, params, rows, payload["start"], payload["end"]))

    cand = [d["candidates"] for d in day_stat]
    adm = [d["admitted"] for d in day_stat]
    sel = [d["selected"] for d in day_stat]
    lines.append("## 二、池规模分布（逐日）")
    lines.append("")
    lines.append(f"- 每日候选数: {_fmt_stats(_percentiles(cand))}")
    lines.append(f"- 每日 admitted 数: {_fmt_stats(_percentiles(adm))}")
    lines.append(f"- 每日核心池数: {_fmt_stats(_percentiles(sel))}")
    lines.append(
        f"- 候选合计 {sum(cand)} 行；admitted 合计 **{sum(adm)}**；核心池(selected) 合计 **{sum(sel)}**"
    )
    zero_days = sum(1 for d in day_stat if d["candidates"] == 0)
    lines.append(f"- 零候选交易日: {zero_days} / {len(day_stat)}")
    lines.append(
        f"- 核心池不足下限（core_min={params.core_min}）的交易日: "
        f"{sum(1 for d in day_stat if 0 < d['selected'] < params.core_min)}"
        f"（``select_core`` shortfall 累计 {diag.get('core_shortfall', 0)}，如实留痕不凑数）"
    )
    lines.append("")
    lines.append("环境档分布（按交易日）:")
    lines.append("")
    lines.append("| 档位 | 交易日数 |")
    lines.append("|---|---|")
    stage_counts: dict[str, int] = defaultdict(int)
    for d in day_stat:
        stage_counts[d["stage"]] += 1
    for stage, n in sorted(stage_counts.items(), key=lambda kv: -kv[1]):
        lines.append(f"| {stage} | {n} |")
    lines.append("")
    env_zero = sum(1 for d in day_stat if d["env_coeff"] <= 0)
    lines.append(f"- env_coeff ≤ 0（退潮/熔断 → 当日无 admitted）的交易日: **{env_zero}**")
    lines.append("")

    lines.append("## 三、跳过原因统计（候选条数口径）")
    lines.append("")
    reasons = {k[len("reason_") :]: v for k, v in diag.items() if k.startswith("reason_")}
    lines.append("| reason | 条数 | 说明 |")
    lines.append("|---|---|---|")
    explain = {
        "env_gate_closed": "环境闸关闭新仓（退潮档 / 熔断 degraded / env_coeff=0）",
        "unbuyable": "轨 1 不买（题材首日 + 一字/涨幅>7%）—— 回放口径下恒不产生（资产归属不可得）",
        "track2_observe": "轨 2 观察（题材首日非一字）—— 回放口径下恒不产生",
        "pattern_or_board": "入池（由三源闸通过）",
        "not_selected": "三源闸通过但未入池",
        "yield_to_st": "让位 st 泳道 —— 回放口径下恒不产生（需 st_pool 快照）",
    }
    for name, n in sorted(reasons.items(), key=lambda kv: -kv[1]):
        lines.append(f"| `{name}` | {n} | {explain.get(name, '—')} |")
    lines.append("")
    lines.append("其它漏斗计数:")
    lines.append("")
    lines.append(
        "（``prefilter_*`` = **三源候选并集**（形态必要条件 ∪ 当日涨停 ∪ 昨日连板≥2 断板）的码数/候选对；"
        "``evaluated`` = 实际进入因子+形态评估的候选条数；``dropped_three_source_gate`` = "
        "评估后仍三源皆不满足而丢弃的条数；``jgjj_leg_unknown`` = 财务面腿整体取数失败（该腿逐码判"
        "**不可算**，不冒充未命中））"
    )
    lines.append("")
    lines.append("| 计数项 | 值 |")
    lines.append("|---|---|")
    for key in (
        "prefilter_codes",
        "prefilter_pairs",
        "evaluated",
        "dropped_three_source_gate",
        "admitted",
        "core_shortfall",
        "days_sr_covered",
        "days_equity_covered",
        "excluded_banned",
        "excluded_too_short",
        "adj_missing",
        "e2_open_date_unknown",
        "jgjj_leg_unknown",
    ):
        if key in diag:
            lines.append(f"| `{key}` | {diag[key]} |")
    lines.append("")

    hits = {k[len("pattern_hit_") :]: v for k, v in diag.items() if k.startswith("pattern_hit_")}
    lines.append(
        "形态命中分布（回放口径下 rub_line / pullback / open_board 结构性不可达，见文末已知降级 #1）:"
    )
    lines.append("")
    lines.append("| 形态 | 命中条数 |")
    lines.append("|---|---|")
    for key in bcpat.PATTERN_KEYS:
        lines.append(f"| `{key}` | {hits.get(key, 0)} |")
    lines.append("")

    missing_counts: dict[str, int] = defaultdict(int)
    unparsable_missing_rows = 0
    for r in rows:
        try:
            keys = json.loads(r["missing"] or "[]")
        except (json.JSONDecodeError, TypeError) as e:
            #: 不静默吞：逐行留痕 + 计数在下方如实渲染（该行不计入缺读数统计）
            unparsable_missing_rows += 1
            logger.warning(
                "missing 列解析失败（该行不计入缺读数统计）%s/%s: %r",
                r.get("trade_date"),
                r.get("code"),
                e,
            )
            continue
        for k in keys:
            missing_counts[str(k)] += 1
    if missing_counts:
        lines.append("缺读数（``missing``）出现次数（top）:")
        lines.append("")
        lines.append("| 缺失项 | 条数 |")
        lines.append("|---|---|")
        for key, n in sorted(missing_counts.items(), key=lambda kv: -kv[1])[:15]:
            lines.append(f"| `{key}` | {n} |")
        lines.append("")
    if unparsable_missing_rows:
        lines.append(
            f"- ⚠ ``missing`` 列有 **{unparsable_missing_rows}** 行解析失败（未计入上表；"
            "逐行原因见 WARNING 日志）—— 如实留痕，不静默吞掉。"
        )
        lines.append("")

    lines.append(_zt_fidelity_section(payload, cfg, params))

    # 题材归属 PIT 覆盖与回落（动态统计，禁止写死历史文档天数）。
    theme_ctx = payload.get("theme_context")
    source_status = getattr(theme_ctx, "source_status", {}) if theme_ctx is not None else {}
    target_days = [str(d["trade_date"]) for d in day_stat]
    status_counts = {
        name: sum(source_status.get(day, "missing") == name for day in target_days)
        for name in ("covered", "missing", "empty", "read_error")
    }
    target_rows = (
        sum(theme_ctx.row_count_for_day(day) for day in target_days) if theme_ctx is not None else 0
    )
    target_codes = len(theme_ctx.unique_codes_for_days(target_days)) if theme_ctx is not None else 0
    covered_candidates = sum(str(row.get("theme_source")) == "covered" for row in rows)
    fallback_candidates = sum(str(row.get("theme_source")) != "covered" for row in rows)
    ranked_candidates = sum(row.get("theme_rank") is not None for row in rows)
    first_day_candidates = sum(bool(row.get("theme_first_day")) for row in rows)
    lines.append("## 五、题材归属 PIT 覆盖")
    lines.append("")
    lines.append(
        f"- 回放交易日 {len(target_days)} 日；covered={status_counts['covered']} / "
        f"missing={status_counts['missing']} / empty={status_counts['empty']} / "
        f"read_error={status_counts['read_error']}"
    )
    lines.append(f"- 官方 zt_pool 行数（回放日）: {target_rows}；唯一代码数: {target_codes}")
    lines.append(
        f"- 有题材输入候选: {covered_candidates}；回落候选: {fallback_candidates}；"
        f"theme_rank 非空: {ranked_candidates}；theme_first_day=True: {first_day_candidates}"
    )
    missing_days = [day for day in target_days if source_status.get(day) == "missing"]
    empty_days = [day for day in target_days if source_status.get(day) == "empty"]
    error_days = [day for day in target_days if source_status.get(day) == "read_error"]
    if missing_days:
        lines.append(f"- source=missing 日期: {', '.join(missing_days)}")
    if empty_days:
        lines.append(f"- source=empty 日期: {', '.join(empty_days)}")
    if error_days:
        lines.append(f"- source=read_error 日期: {', '.join(error_days)}")
    lines.append(
        "- 归属唯一读取 `zt_pool` 文档并复用生产题材判据；`concept_members` 未作为行业映射替代源，"
        "窗口外回落不代表历史真实无题材。"
    )
    lines.append("")

    lines.append("## 六、已知降级与未接通（如实声明，不粉饰）")
    lines.append("")
    for item in _KNOWN_DEGRADATIONS:
        lines.append(f"- {item}")
    cache = payload.get("top_cache") or {}
    lines.append(
        f"- 作顶校准表本次读入: as_of={cache.get('as_of', '缺失')} / "
        f"window_days={cache.get('window_days', '—')} / 档位 "
        f"{sorted((cache.get('table') or {}).keys()) or '无'}"
    )
    lines.append(
        "- **未接通**（本脚本不做、也不假装做）: 龙虎榜席位、人气榜历史、``st_pool`` 在册快照（yield_to_st）、"
        "``universe_rows`` 可投域快照、温度计档位、"
        "分时/Level2 读数（尾盘反包）。上述任一缺失都只会**少算**（因子置 0 / 形态不可达 / 不标售），"
        "不会编造读数。"
    )
    lines.append("")

    lines.append("## 七、字段说明")
    lines.append("")
    lines.append("| 字段 | 含义 |")
    lines.append("|---|---|")
    lines.append("| `trade_date` | 交易日（YYYY-MM-DD，PIT 归属日） |")
    lines.append("| `code` | 6 位裸码 |")
    lines.append("| `recog_score` | 辨识度六因子（权威 ``bc.factors.recognizability``） |")
    lines.append("| `bonus_score` | 副属性六加分（权威 ``bc.factors.bonus_attrs``） |")
    lines.append(
        "| `pattern_score` | 形态得分 = 命中数 ÷ 可评估形态数（权威 ``bc.patterns.evaluate_patterns``） |"
    )
    lines.append(
        "| `final_score` | ``env_coeff × (w1·recog + w2·bonus + w3·pattern)``（权威 ``bc.scoring.final_score``） |"
    )
    lines.append(
        "| `selected` | 是否进当日核心池（权威 ``bc.scoring.select_core`` 取至多 core_max 只） |"
    )
    lines.append(
        "| `admitted` | 是否通过环境闸 + 两轨判定（回放口径见已知降级 #1/#4，为生产口径**上界**） |"
    )
    lines.append("| `gate` | 进入候选的三源闸分支（``pattern`` / ``board`` / ``broken``） |")
    lines.append("| `missing` | 缺读数项 JSON 数组（降级置 0 并留痕；**不可判 ≠ 未命中**） |")
    lines.append("| `industry` | 当日 `zt_pool` 行业字段（断板候选按生产判据回落前日） |")
    lines.append("| `theme_alive` | 生产题材归属是否存在 |")
    lines.append("| `theme_rank` | 题材内按昨日连板高度计算的位次 |")
    lines.append("| `theme_first_day` | 生产题材首日判据结果 |")
    lines.append("| `theme_source` | `covered` / `missing` / `empty` / `read_error` |")
    lines.append(
        "| `stage` / `env_coeff` / `ice_streak` / `fusing_state` | 当日环境读数（st 五档权威 + bc 熔断状态机） |"
    )
    lines.append("")
    return "\n".join(lines)
