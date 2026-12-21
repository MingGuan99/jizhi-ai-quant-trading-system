"""长线池赛道评级层 (SPEC 20260908 §5.2/§11.1, P3).

- SECTOR_SEED: 15 赛道三维打分种子 (研究归档三 §11.1, 2026-09-08 研究版,
  季度 re-rank 经 lt_cli 人工确认后覆盖; 打分口径 0.4×空间+0.4×确定性+0.2×估值).
- SECTOR_THEME_MAP: 赛道 → 题材库真实 theme_id (生产库 100 题材核对,
  2026-09-08); 产业维的 code→赛道 归属经 theme_members 反查.
- ensure_lt_theme_chains: 三个补链题材 (6g/ai-power/synthetic-biology) 幂等
  保障 —— 生产库已存在则零动作; 全新环境缺失时以 observed 态建题材
  (成员未核实的留空节点, 禁止编造 business_pct).
"""

from __future__ import annotations

import datetime as _dt
import logging
from typing import Any
from my_trader_pkg.intel.source_registry import business_day

logger = logging.getLogger("intel.lt.sectors")

# (sector_id, name, space, certainty, valuation, tier, path_hint, policy_bonus, themes, catalysts, notes)
SECTOR_SEED: tuple[tuple[Any, ...], ...] = (
    (
        "humanoid-robot",
        "人形机器人",
        5,
        4,
        2,
        "进攻核心",
        "tech_cycle",
        0.05,
        ("humanoid-robot",),
        [
            "特斯拉 Optimus 采购指引 9 月提至 1000 台/周",
            "智元量产破 1.5 万台",
            "优必选 U1 订单 1.3 万台",
        ],
        "2026 为 0→1 兑现+1→10 爬坡元年; 零部件机器人收入占比仍低, 估值先行",
    ),
    (
        "ai-compute",
        "AI算力与国产链",
        4,
        5,
        2,
        "进攻核心",
        "growth_boom",
        0.05,
        ("cpo", "ai-chip", "copper-link", "pcb", "liquid-cooling", "idc-compute", "storage"),
        ["1.6T 光模块规模化兑现", "字节 2026 capex 上调至 2000 亿", "国产 AI 芯片份额破 41%"],
        "龙头估值处历史高位 (旭创破万亿), 买点纪律优先于赛道选择",
    ),
    (
        "ai-application",
        "AI应用与端侧",
        5,
        3,
        3,
        "进攻核心",
        "tech_cycle",
        0.10,
        ("ai-agent", "ai-glasses", "ai-video", "multimodal-ai", "consumer-electronics"),
        [
            "AI 眼镜 2026H1 出货 870 万台 (+322%)",
            "智能眼镜首次纳入以旧换新补贴",
            "Agent 收入兑现 (WPS365 +60.84%)",
        ],
        "渗透率个位数起步, 确定性中等; Agent 收入占比仍低",
    ),
    (
        "innovative-drug",
        "创新药出海与合成生物",
        4,
        4,
        3,
        "进攻核心",
        "tech_cycle",
        0.05,
        ("innovative-drug", "glp1-weight-loss", "synthetic-biology", "cxo"),
        ["2026H1 License-out 约 997 亿美元", "恒瑞×BMS 152 亿美元", "9 月医保国谈"],
        "BD 首付+里程碑现金流可验证; 警惕 BD 公告审美疲劳",
    ),
    (
        "semi-equipment",
        "半导体设备材料",
        3,
        5,
        2,
        "确定性配置",
        "policy",
        0.10,
        ("semiconductor-equipment", "semiconductor-materials", "advanced-packaging", "storage"),
        ["长鑫+长存 2026 新增 10-12 万片/月产能", "国产化率 26%→43% (2026-2028)", "招标量 +35%"],
        "国产替代国策; 龙头市值近 5000 亿, 光刻环节瓶颈制约天花板",
    ),
    (
        "commercial-space",
        "商业航天与卫星互联网",
        5,
        3,
        2,
        "事件弹性",
        "policy",
        0.10,
        ("commercial-space", "satellite-internet"),
        [
            "长十乙 2026-07 完成全球首次网系回收",
            "朱雀三号 Q4 力争回收复用首飞",
            "2026 计划发射卫星超 500 颗",
        ],
        "A 股纯正整机标的稀缺; 催化依赖火箭回收节点",
    ),
    (
        "export-chain",
        "出海链",
        2,
        5,
        4,
        "确定性配置",
        "growth_boom",
        0.0,
        ("power-equipment-export", "cross-border-ecommerce"),
        [
            "变压器 2026H1 出口 397.92 亿 (+26.78%)",
            "美国交付周期拉长至 160 周",
            "工程机械出口 +20.8%",
        ],
        "关税/地缘/汇率风险; 高确定性中弹性",
    ),
    (
        "agriculture",
        "农业生物育种",
        4,
        3,
        4,
        "确定性配置",
        "policy",
        0.10,
        ("agriculture",),
        [
            "转基因推广面积 2026 预计破 8000 万亩",
            "73 个转基因玉米品种过审初审",
            "种业振兴连续三年一号文件",
        ],
        "渗透率 4-7% 对标美国 5 年到 70-90%; 极端天气/粮价下行风险",
    ),
    (
        "solid-state-battery",
        "固态电池",
        4,
        3,
        3,
        "事件弹性",
        "tech_cycle",
        0.10,
        ("solid-state-battery", "lithium-battery"),
        ["全球首部固态电池国标 7/1 实施", "宁德 2027 小批量/2028 量产", "国轩金石 2GWh 年底小批量"],
        "全固态成本为铁锂 3-5 倍; 量产时间表历史多次跳票",
    ),
    (
        "mil-new",
        "军工新域新质",
        3,
        4,
        3,
        "确定性配置",
        "policy",
        0.10,
        ("mil-electronics", "aero-engine"),
        [
            "十五五开局+2027 建军百年",
            "26Q1 合同负债 556 亿 (+14.6%)",
            "军贸订单落地 (中无人机 2025 营收 +340%)",
        ],
        "订单节奏不透明; 军品价格谈判压利",
    ),
    (
        "fusion-nuclear",
        "核聚变与核电",
        5,
        2,
        3,
        "事件弹性",
        "policy",
        0.10,
        ("fusion-power", "nuclear-power"),
        ["7/31 国常会核准十五五首批 8 台核电机组", "聚变 2026H2 招标密集释放", "BEST 2027 建成"],
        "核电订单能见度 10 年+; 聚变为主题弹性 (示范堆 2030 才演示发电)",
    ),
    (
        "data-elements",
        "数据要素",
        4,
        2,
        4,
        "事件弹性",
        "policy",
        0.10,
        ("data-elements",),
        [
            "数据产权登记工作指引落地",
            "公共数据资源登记破 28 万项",
            "青岛首例数据资产信托 ABS 10 亿",
        ],
        "纯正运营标的稀缺; 数据收入占比普遍极低",
    ),
    (
        "low-altitude",
        "低空经济",
        4,
        2,
        3,
        "观察",
        "policy",
        0.10,
        ("low-altitude",),
        ["民航法入法 (低空首次)", "2030 年 7 万亿目标", "监管收紧后适航证节奏待恢复"],
        "亿航撤回全年收入指引已证伪一轮预期; 大众化运营尚需 3-5 年",
    ),
    (
        "new-frontier",
        "新线索(量子/6G/深海/小金属/AI电力)",
        4,
        2,
        3,
        "观察",
        "tech_cycle",
        0.05,
        ("quantum-computing", "6g", "deep-sea", "minor-metals", "ai-power"),
        ["十五五列量子/生物制造/核聚变/具身智能/6G 为新增长点", "算力设施 800V 高压直流供电探索"],
        "个股多未核实; 主题弹性大、业绩兑现远",
    ),
    (
        "ice-snow",
        "冰雪经济",
        2,
        2,
        4,
        "弱化",
        "policy",
        0.05,
        ("ice-snow",),
        ["国办 49 号文 2030 年 1.5 万亿目标"],
        "冬奥兑现完毕, 缺 1-3 年翻倍增量催化; 降级为季节事件 (Q4-Q1 雪季)",
    ),
)

SECTOR_THEME_MAP: dict[str, tuple[str, ...]] = {s[0]: s[8] for s in SECTOR_SEED}

# 补链题材 (研究归档三 §4.4 提议; 2026-09-08 生产库核对: 三个主题均已存在,
# 本表为全新环境幂等保障 —— 成员未核实的留空节点, 禁编造 business_pct)
_SUPPLEMENT_THEMES: tuple[dict[str, Any], ...] = (
    {
        "theme_id": "ai-power",
        "name": "AI服务器电源（HVDC/电源模块）",
        "keywords": ["HVDC", "800V", "服务器电源", "算力供电"],
        "description": "算力设施 800V 高压直流供电探索 (七部门发文); 成员待核验 (研究归档三标注未核实)",
        "nodes": (),
    },
    {
        "theme_id": "6g",
        "name": "6G通信（6G研发/星地融合）",
        "keywords": ["6G", "星地融合", "太赫兹"],
        "description": "十五五未来产业培育清单; 与商业航天/卫星互联网交叉, 成员待映射",
        "nodes": (),
    },
    {
        "theme_id": "synthetic-biology",
        "name": "合成生物（氨基酸/中间体/生物基材料）",
        "keywords": ["合成生物", "生物制造", "生物基材料", "氨基酸"],
        "description": "CBAM 碳关税 2026 实施 + 生物制造入十五五; 成员按研究归档三 (business_pct 待核验)",
        "nodes": (
            {"code": "688065.SH", "name": "凯赛生物", "relevance": "核心"},
            {"code": "688639.SH", "name": "华恒生物", "relevance": "主要"},
        ),
    },
)


def ensure_lt_theme_chains(st: Any) -> dict[str, Any]:
    """补链题材幂等保障: 已存在 → 零动作; 缺失 → observed 态建题材
    (成员留空/待核验, verified=0). 返回 {theme_id: action}."""
    result: dict[str, Any] = {}
    for t in _SUPPLEMENT_THEMES:
        tid = t["theme_id"]
        if st.theme_detail(tid) is not None:
            result[tid] = "exists"
            continue
        st.upsert_theme(
            tid,
            t["name"],
            keywords=list(t["keywords"]),
            status="observed",
            status_reason="长线池补链 (SPEC 20260908 §5.2) 待人工双签转正",
            description=t["description"],
            source="lt_sector_20260908",
        )
        for n in t["nodes"]:
            st.upsert_member(
                tid,
                {
                    "code": n["code"],
                    "name": n["name"],
                    "relevance": n["relevance"],
                    "evidence": [{"source": "research_20260908", "snippet": "研究归档三 §6/§2"}],
                },
            )
        result[tid] = "created"
    return result


def ensure_sector_ratings(st: Any, review_date: _dt.date) -> int:
    """评级种子按完整赛道键集只补缺 (同 review_date 幂等). 返回新落盘赛道数.

    已存在的赛道行一律不动 (人工改过的评级不被覆盖)；上次写到一半崩溃后重试只补剩余
    赛道，不因该评级日「已有任一行」整批跳过。
    """
    from my_trader_pkg.intel.lt.scoring import sector_composite_raw

    existing = {str(row["sector_id"]) for row in st.lt_sector_ratings(review_date)}
    n = 0
    for s in SECTOR_SEED:
        (
            sid,
            name,
            space,
            certainty,
            valuation,
            tier,
            path_hint,
            policy_bonus,
            _themes,
            cats,
            notes,
        ) = s
        if str(sid) in existing:
            continue
        st.lt_sector_upsert(
            review_date,
            sid,
            name,
            space_score=float(space),
            certainty_score=float(certainty),
            valuation_score=float(valuation),
            # 落库口径走 scoring 权威单实现 (禁止内联重算 0.4/0.4/0.2)
            composite=sector_composite_raw(float(space), float(certainty), float(valuation)),
            tier=tier,
            catalysts=list(cats),
            notes=notes,
        )
        n += 1
    return n


def latest_sector_scores(
    st: Any, review_date: _dt.date | None = None, *, as_of: _dt.date | None = None
) -> dict[str, float]:
    """{sector_id: composite 0-1}. 无评级 → 空 (产业维诚实 None).

    - ``as_of`` (PIT 首选): 取 review_date ≤ as_of 的**最近一期**评级 ——
      回填/补跑历史业务日时不会用到当时尚未存在的季度评级 (前视拦截)。
    - ``review_date``: 精确取该期 (人工复核/测试用)。
    - 两者均缺: 取库内最新一期 (当日实跑语义)。

    0-1 归一走 ``scoring.normalize_sector_composite`` 唯一实现
    (2026-09-09 #4910 独立审计 P2: 原内联 raw/5.0 与 scoring 的 (raw-1)/4
    同语义双实现且口径冲突, raw/5 给最弱赛道 0.2 地板分)。
    """
    from my_trader_pkg.intel.lt.scoring import normalize_sector_composite

    if as_of is not None:
        rows = st.lt_sector_ratings_asof(as_of)
    else:
        rows = st.lt_sector_ratings(review_date)
    out: dict[str, float] = {}
    for row in rows:
        c = row.get("composite")
        if c is None:
            continue
        out[str(row["sector_id"])] = normalize_sector_composite(float(c))
    return out


def run_lt_sector(cfg: Any, today: _dt.date | None = None, *, store: Any = None) -> dict[str, Any]:
    """lt_sector 批主函数: 评级种子落盘 (季度 re-rank) + 补链题材保障.

    评级变更经 lt_cli 人工确认后覆盖 (种子是基线不是权威); 本批幂等可重跑.
    """
    from my_trader_pkg.intel.store import IntelStore

    review_date = business_day(today)
    own = store is None
    st = store or IntelStore(cfg.db_path)
    try:
        n = ensure_sector_ratings(st, review_date)
        themes = ensure_lt_theme_chains(st)
    finally:
        if own:
            st.close()
    theme_note = "; ".join(f"{k}:{v}" for k, v in sorted(themes.items()))
    if n:
        message = (
            f"赛道评级落盘 {n} 条 (review_date={review_date.isoformat()}); 补链题材 {theme_note}"
        )
    else:
        message = f"赛道评级已存在 (review_date={review_date.isoformat()}, 幂等跳过); 补链题材 {theme_note}"
    return {
        "ok": True,
        "degraded": False,
        "message": message,
        "stats": {"sectors_n": n, "themes": themes},
    }


# 环节加成映射 (原 lt/pools._CHAIN_BONUS, 2026-09-14 语义归位到 sectors 域):
# 核心 0.15 / 主要 0.08, 未知 0.0。**本模块为该映射唯一权威家**。
CHAIN_BONUS = {"核心": 0.15, "主要": 0.08}


def _theme_member_tuples(rows: Any) -> set[tuple[str, str]]:
    """题材成员行 → {(裸码, relevance)}；显式 removed 行不计入。"""
    out: set[tuple[str, str]] = set()
    for m in rows or []:
        if not isinstance(m, dict):
            continue
        if m.get("status") == "removed":
            continue
        out.add((str(m.get("code") or "").split(".")[0], str(m.get("relevance") or "")))
    return out


def _asof_theme_members(st: Any, theme_id: str, as_of: _dt.date) -> set[tuple[str, str]]:
    """历史题材成员：只认归属日已封存的 chain_map 切片；缺失显式空。"""
    from my_trader_pkg.intel.theme_db import load_chain_map_snapshot

    snap = load_chain_map_snapshot(st, as_of)
    if snap is None:
        return set()
    nodes = (snap.get("members") or {}).get(theme_id)
    return _theme_member_tuples(nodes)


def preload_theme_members_asof(st: Any, as_of: _dt.date) -> dict[str, set[tuple[str, str]]]:
    """一次性预装 as_of 的历史成员缓存；切片缺失 → 全部赛道显式空（防回退活表）。"""
    from my_trader_pkg.intel.theme_db import load_chain_map_snapshot

    snap = load_chain_map_snapshot(st, as_of)
    if snap is None:
        logger.warning("题材历史封存切片缺失 (as_of=%s)，题材归属显式留空", as_of)
        return {tid: set() for themes in SECTOR_THEME_MAP.values() for tid in themes}
    members = snap.get("members") or {}
    return {
        tid: _theme_member_tuples(members.get(tid))
        for themes in SECTOR_THEME_MAP.values()
        for tid in themes
    }


def seed_theme_members_asof(
    st: Any,
    cache: dict[str, set[tuple[str, str]]],
    as_of: _dt.date | None,
) -> _dt.date | None:
    """as_of 早于当前业务日时预装历史成员缓存，返回生效 as_of；否则 None（走活表）。"""
    if as_of is None or as_of >= business_day(None):
        return None
    cache.update(preload_theme_members_asof(st, as_of))
    return as_of


def sector_of(
    st: Any,
    code: str,
    sector_scores: dict[str, float],
    member_cache: dict[str, set[tuple[str, str]]],
    *,
    as_of: _dt.date | None = None,
) -> tuple[list[tuple[str, str]], float, float, float | None]:
    """code → [(sector_id, path_hint)] 按赛道综合分降序; 环节加成取最高 relevance;
    政策加成取命中最强赛道. 全部未映射 → 产业维 None (诚实).

    ``as_of`` 非空时只认该归属日已封存的题材切片（``load_chain_map_snapshot``）；
    历史切片缺失 → 成员显式空，绝不回退当前活表（防 D+1 新成员给 D 加分）。
    """
    from my_trader_pkg.intel.lt.sectors import SECTOR_SEED, SECTOR_THEME_MAP

    path_by_sector = {s[0]: s[6] for s in SECTOR_SEED}
    policy_by_sector = {s[0]: float(s[7]) for s in SECTOR_SEED}
    hits: list[tuple[str, str]] = []
    best_chain = 0.0
    best_policy = 0.0
    for sid, themes in SECTOR_THEME_MAP.items():
        matched = False
        for tid in themes:
            members = member_cache.get(tid)
            if members is None:
                members = (
                    _asof_theme_members(st, tid, as_of)
                    if as_of is not None
                    else _theme_member_tuples(st.theme_members(tid, include_removed=False))
                )
                member_cache[tid] = members
            # 审计 2026-09-13 · D-1: 双形态行使同一裸码在集合里有**两个** relevance
            # (裸码恒「沾边」、带后缀「核心/主要」; 生产 63 题材 / 363 码)。旧实现
            # ``next((r for c, r in members if c == code), None)`` 取「集合迭代序里第一个」
            # —— 集合序随 PYTHONHASHSEED 逐进程变化, 同码 best_chain 在 0.0/0.15 间跳
            # (实证: 5 个 seed 得 {0.0, 0.15}), 传导至 dim_industry → lt 五维总分非确定。
            # 改为对该码**全部** relevance 取环节加成上确界 —— 取值口径仍唯一由
            # ``CHAIN_BONUS`` 承载 (本模块即该映射唯一权威家, 且其 核心 0.15 > 主要 0.08
            # > 未知 0.0 与该映射是单调整序), 故不另立第二套 relevance 排序表。
            bonuses = [CHAIN_BONUS.get(r, 0.0) for c, r in members if c == code]
            if bonuses:
                matched = True
                best_chain = max(best_chain, max(bonuses))
        if matched:
            hits.append((sid, path_by_sector.get(sid, "")))
            best_policy = max(best_policy, policy_by_sector.get(sid, 0.0))
    hits.sort(key=lambda x: -sector_scores.get(x[0], 0.0))
    comp = sector_scores.get(hits[0][0]) if hits else None
    return hits, best_chain, best_policy, comp


__all__ = [
    "CHAIN_BONUS",
    "sector_of",
    "SECTOR_SEED",
    "SECTOR_THEME_MAP",
    "ensure_lt_theme_chains",
    "ensure_sector_ratings",
    "latest_sector_scores",
    "run_lt_sector",
]
