"""题材日频强度快照 (SPEC §9, G2) — 热度/资金/趋势/纯度 → 综合强度/分级.

指标口径 (SPEC 2026-08-24 §9, 参数初值, 一律经 §12 标定闭环修订):
- heat:     Σ 事件类型权重 × 涉及面系数 × 半衰期衰减 (§9.1); 来源权威度
            events 未落库, 统一记 1.0 (口径留痕于 meta)
- fund_flow / trend: THS 板块汇总 (board 与题材名/别名 exact 匹配) 的
            净流入 / 涨跌幅; 概念板 (ths_flow_summary kind='concept') 优先、
            行业板 (ths_industry_summary → ths_flow_summary kind='industry')
            兜底 —— 题材是概念口径, 只查行业板时 97/100 题材恒不命中 (2026-09-14
            接线前实证)。别名两档 (SPEC §7.3): exact=1 按原值、exact=0 按 0.7
            折扣合并 (折扣态落 meta.board_source 后缀 `·partial0.7`)。单题材
            无匹配记 0 + meta.ths_unmapped=1 (§9.2/9.3 降级); **整日全未命中**
            → 批次 degraded=true (源断供/映射缺口的机械可见性, 见 run_intensity_batch)
- 上游就绪闸 (2026-09-29 P0): 当日 THS 板块行由**盘后批尾部** ``_collect_ths`` 落库
            (``run_batch.py``), 盘后批晚收/失败时本批 (17:50) 读到的三源全空 ⇒ 100
            个题材 trend/fund_flow 恒 0、composite 退化 heat-only。故当日截面模式
            新增前置闸: 三源当日行全空 → **fail-closed** (不写退化截面, 返回
            ok=False + blocked + 三源读数), 上游就绪后重跑即恢复; 回补路径不受闸约束
- purity:   核心成分成交额 / 全部成分成交额 (§9.4); 成交额取 universe adv_20d
            作代理 (全市场单日额无仓), 成分走 chain_map as-of 切片 (缺切片
            不回填当前成员); 该维可用时进 composite 且 meta.composite_dims=4
- composite: 四维截面 z-score 加权 (§9.6); grade 按当日截面分位 80/65/50
- PIT 纪律: T 日快照在 T 日收盘后生成, T 日盘中不得读 T 日 (store 侧
  intensity_on_or_before 严格早于当日)
"""

from __future__ import annotations

import json
import logging
import math
import statistics
import uuid
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import Any

from my_trader_pkg.intel.source_registry import business_day
from my_trader_pkg.intel.config import IntelConfig
from my_trader_pkg.intel.store import IntelStore

logger = logging.getLogger("intel.theme_intensity")

# 事件类型权重 / 半衰期 (天), SPEC §9.1 初值 (子串匹配, 顺序即优先级)
_KIND_RULES: tuple[tuple[str, float, float], ...] = (
    ("技术突破", 0.9, 5.0),
    ("涨价", 0.9, 3.0),
    ("政策", 1.0, 3.0),
    ("产业", 0.8, 5.0),
    ("订单", 0.7, 1.0),
    ("业绩", 0.7, 1.0),
    ("资金面", 0.5, 0.5),
    ("其他", 0.3, 1.0),
)

_MAG_FACTOR = {"国家级": 1.5, "行业级": 1.2, "公司级": 1.0}

_HEAT_WINDOW_DAYS = 30  # 事件回看窗口 (半衰期最长 5d, 30d 后残值 < 2%)


def _kind_params(kind: str) -> tuple[float, float]:
    k = str(kind or "")
    for name, w, tau in _KIND_RULES:
        if name == "其他":
            continue
        if name in k:
            return w, tau
    return 0.3, 1.0  # 其他


def compute_heat(st: IntelStore, theme_id: str, d: date) -> tuple[float, int]:
    """事件热度 (SPEC §9.1). 返回 (heat, 参与事件数)."""
    since = (d - timedelta(days=_HEAT_WINDOW_DAYS)).isoformat()
    rows = st._conn.execute(
        "SELECT created_at, verdict_json FROM events "
        "WHERE theme_id=? AND created_at>=? AND created_at<=?",
        (theme_id, since, d.isoformat() + "T99"),
    ).fetchall()
    heat = 0.0
    n = 0
    for r in rows:
        try:
            edate = date.fromisoformat(str(r["created_at"])[:10])
        except ValueError:
            logger.debug("事件 created_at 非法, 跳过: %s", r["created_at"])
            continue
        if edate > d:
            continue  # 未来事件不参与 (防御)
        age = max(0, (d - edate).days)
        try:
            verdict = json.loads(r["verdict_json"] or "{}")
        except json.JSONDecodeError:
            verdict = {}
        kind = str(verdict.get("kind") or "其他")
        w, tau = _kind_params(kind)
        mag = _MAG_FACTOR.get(str(verdict.get("magnitude") or "公司级"), 1.0)
        heat += w * mag * math.exp(-math.log(2) * age / tau)
        n += 1
    return round(heat, 4), n


# 板块匹配源 SQL (B608 纪律: 静态常量, 禁动态拼接; 逐名逐查, 候选名 ~个位数)
_SQL_BOARD_INDUSTRY = (
    "SELECT chg, net_inflow FROM ths_industry_summary WHERE d=? AND board=? "
    "ORDER BY chg DESC LIMIT 1"
)
_SQL_BOARD_FLOW = (
    "SELECT chg, net_inflow FROM ths_flow_summary WHERE d=? AND kind=? AND board=? "
    "ORDER BY chg DESC LIMIT 1"
)
# 当日 THS 三源行数 (就绪闸读数; 静态常量 SQL, 走既有 store 连接 —— 不新开连接方式)
_SQL_THS_FLOW_ROWS_ON = "SELECT kind, COUNT(*) AS c FROM ths_flow_summary WHERE d=? GROUP BY kind"


def ths_board_source_rows(st: IntelStore, d: date) -> dict[str, int]:
    """当日 THS 三源板块行数 —— 板块匹配实际读取的三个来源的就绪读数.

    键与 ``_ths_board`` 的源标签一一对应 (口径不另立):
    ``ths_flow_concept`` = ``ths_flow_summary`` kind='concept' (概念口径主源) /
    ``ths_industry_summary`` = 行情端行业汇总 /
    ``ths_flow_industry`` = ``ths_flow_summary`` kind='industry' (行业备源)。

    三源全 0 = **当日 THS 行缺失** (由盘后批尾部 ``_collect_ths`` 落库的当日行
    尚未在场, 见 ``run_intensity_batch`` 的上游就绪闸)。判据只认**当日** ``d``:
    表是跨日累积表, 「表非空」不等于「当日就绪」(PIT 错位防线)。
    """
    by_kind = {
        str(r["kind"]): int(r["c"])
        for r in st._conn.execute(_SQL_THS_FLOW_ROWS_ON, (d.isoformat(),)).fetchall()
    }
    return {
        "ths_flow_concept": by_kind.get("concept", 0),
        "ths_industry_summary": st.ths_industry_rows_on(d),
        "ths_flow_industry": by_kind.get("industry", 0),
    }


def _best_board(
    st: IntelStore, sql: str, params: tuple[str, ...], names: set[str]
) -> tuple[float, float] | None:
    """候选名逐个精确匹配, 取 chg 最大的一行; 参数绑定 (value,) 纪律。

    ``sql`` 只接受本模块静态常量 (禁外部传入拼接)——由调用点字面量保证。

    非有限防线 (2026-09-28 上游异常传播审计 UF-2): chg/net 任一非有限
    (含修复前落下的历史污染行, NaN 在 SQLite 落 NULL) 按无效候选跳过 ——
    旧口径 ``float(row["net_inflow"] or 0.0)`` 把 NULL/Inf 冒充 0.0 消费,
    inf 更使截面 z-score 的 ``statistics.pstdev`` 崩溃 (基线 A02 实证)。
    跳过即落下一来源/未命中 (ths_unmapped) 的既有诚实降级。
    """
    best: tuple[float, float] | None = None
    for name in sorted(names):
        row = st._conn.execute(sql, (*params, name)).fetchone()
        if not row or row["chg"] is None:
            continue
        chg = float(row["chg"])
        net = row["net_inflow"]
        if not math.isfinite(chg) or net is None or not math.isfinite(float(net)):
            continue
        if best is None or chg > best[0]:
            best = (chg, float(net))
    return best


# SPEC §7.3 别名两档: exact=1 严格同义按原值; exact=0 部分相关按 0.7 折扣合并
_PARTIAL_ALIAS_DISCOUNT = 0.7
_PARTIAL_TAG = "·partial0.7"  # 拼在 source 后缀, 使 meta.board_source 自证折扣态


def _ths_board(st: IntelStore, theme_id: str, d: date) -> tuple[float | None, float | None, str]:
    """THS 板块三源匹配: 题材名 + 别名 → (chg, net_inflow, source).

    **概念板优先** (2026-09-14 接线, 审计 R3-A-01 后果面): 题材是概念口径,
    而本函数 2026-09-14 前只查行业板 (`ths_industry_summary`, 90 个行业名),
    与 131 个题材名仅 3 个同名 ⇒ 97/100 题材的 ``trend``/``fund_flow`` 恒 0,
    四维加权退化为 heat-only。概念板 (``ths_flow_summary`` kind='concept',
    387 板/日) 是题材的语义对应源, 故置于首位。

    三源顺序与故障面:
    ① ``ths_flow_concept`` 数据中心概念资金流 (data.10jqka.com.cn) —— 概念口径主源;
    ② ``ths`` 行情端行业汇总 (q.10jqka.com.cn) —— 概念未命中时的行业兜底,
       亦承接 2026-08-27~09-04 行情端断供前的既有命中面;
    ③ ``ths_flow`` 数据中心行业资金流 —— 行情端 DNS 抖动/反爬时的行业备源。

    **别名两档** (SPEC §7.3, 2026-09-14 补实现): ``exact=1`` 严格同义按原值合并;
    ``exact=0`` 部分相关按 **0.7 折扣**合并。此前本函数只查 ``exact=1``, 而库内
    别名绝大多数是 ``exact=0`` (61/66) ⇒ SPEC 明文规定的折扣合并路径从未生效,
    生产命中面停在 8/100。两档分轮而非混排: 先在全三源上找严格同义, 全落空才用
    部分相关 (严格命中恒压过部分命中), 避免近似映射抢答精确映射。

    返回 (None, None, '') 表示三源全未命中 (调用方记 0 + meta.ths_unmapped)。
    三源净额同为亿元量级、chg 同为百分数 (同花顺口径, 2026-09-14 实测 90/387 板)。
    """
    theme_row = st._conn.execute("SELECT name FROM themes WHERE theme_id=?", (theme_id,)).fetchone()
    strict = {theme_id}
    if theme_row:
        strict.add(str(theme_row["name"]))
    partial: set[str] = set()
    for r in st._conn.execute(
        "SELECT alias, exact FROM theme_aliases WHERE theme_id=?", (theme_id,)
    ):
        alias = str(r["alias"] or "")
        if not alias:
            continue
        (strict if int(r["exact"]) == 1 else partial).add(alias)
    strict = {n for n in strict if n}
    partial -= strict
    day = d.isoformat()
    rounds = [(strict, 1.0, ""), (partial, _PARTIAL_ALIAS_DISCOUNT, _PARTIAL_TAG)]
    for names, factor, suffix in rounds:
        if not names:
            continue
        for tag, sql, params in (
            ("ths_flow_concept", _SQL_BOARD_FLOW, (day, "concept")),
            ("ths", _SQL_BOARD_INDUSTRY, (day,)),
            ("ths_flow", _SQL_BOARD_FLOW, (day, "industry")),
        ):
            hit = _best_board(st, sql, params, names)
            if hit is not None:
                return hit[0] * factor, hit[1] * factor, tag + suffix
    return None, None, ""


def _ths_concept_drivers(st: IntelStore, d: date) -> dict[str, tuple[str, str]]:
    """当日 THS 概念汇总的驱动事件/龙头股 → theme_id 映射 (经 theme_aliases).

    ths_concept_summary 由采集层落库 (SPEC §13.3 契约), 本函数完成
    「概念名 → 题材」归一后供强度 meta 富化 —— #4075 遗留休眠接线收口.
    别名未命中 (未归一概念) 静默跳过, 不阻断强度批.
    """
    out: dict[str, tuple[str, str]] = {}
    rows = st._conn.execute(
        "SELECT name, driver_event, leader FROM ths_concept_summary WHERE d=?",
        (d.isoformat(),),
    ).fetchall()
    for r in rows:
        hit = st.alias_theme(str(r["name"] or ""))
        if hit is None:
            continue
        out[hit[0]] = (str(r["driver_event"] or ""), str(r["leader"] or ""))
    return out


def _zscore(vals: list[float]) -> list[float]:
    if not vals:
        return []
    sd = statistics.pstdev(vals)
    if sd == 0:
        return [0.0] * len(vals)
    mu = statistics.fmean(vals)
    return [round((v - mu) / sd, 4) for v in vals]


def _grade_by_rank(vals: list[float], idx: int) -> str:
    """当日截面分位分级: >p80 S / >p65 A / >p50 B / 其余 C (SPEC §9.6)."""
    v = vals[idx]
    ge = sum(1 for x in vals if x >= v)
    pct = ge / len(vals) if vals else 1.0
    if pct <= 0.2:
        return "S"
    if pct <= 0.35:
        return "A"
    if pct <= 0.5:
        return "B"
    return "C"


@dataclass
class IntensityDay:
    date: date
    rows: list[dict[str, Any]]  # 落库行 (date/theme_id/heat/.../grade/meta)


def compute_day(st: IntelStore, cfg: IntelConfig, d: date, *, persist: bool = True) -> IntensityDay:
    """单日截面: 全部 active 题材 → 四维 → z-score → 综合分 → 分级 → 落库."""
    themes = st.get_themes(status="active")
    heats: list[float] = []
    funds: list[float] = []
    trends: list[float] = []
    metas: list[dict[str, Any]] = []
    concept_drivers = _ths_concept_drivers(st, d)
    # 纯度输入 (SPEC §9.4, 2026-09-14): 整日取一次 as-of 成分切片 + 当日 adv 索引。
    # 缺切片/缺行情 → 该日纯度维整体缺席, 逐题材记 purity_pending 而非写 0 冒充。
    purity_members, purity_adv = purity_inputs(st, d)
    purities = purity_by_theme(purity_members, purity_adv) if purity_members else {}
    for t in themes:
        h, n = compute_heat(st, t["theme_id"], d)
        chg, inflow, board_src = _ths_board(st, t["theme_id"], d)
        meta: dict[str, Any] = {"events_n": n}
        if board_src:
            # 板块来源留痕 (2026-09-14): 三源各自可审计 —— 只记非空来源,
            # 未命中由下面的 ths_unmapped 标记, 两者互斥
            meta["board_source"] = board_src
        drv = concept_drivers.get(t["theme_id"])
        if drv and drv[0]:
            meta["ths_driver_event"] = drv[0]
        if drv and drv[1]:
            meta["ths_leader"] = drv[1]
        if chg is None:
            chg = 0.0
            meta["ths_unmapped"] = 1
        if inflow is None:
            inflow = 0.0
        if t["theme_id"] in purities:
            meta["purity_basis"] = "adv_20d"
            # as-of 切片自带的 relevance (PIT), 不从 themes 表另取
            nodes = purity_members.get(t["theme_id"]) or []
            meta["core_n"] = sum(1 for x in nodes if str(x.get("relevance") or "") == "核心")
        else:
            meta["purity_pending"] = 1
        heats.append(h)
        funds.append(float(inflow))
        trends.append(float(chg))
        metas.append(meta)
    z_h = _zscore(heats)
    z_f = _zscore(funds)
    z_t = _zscore(trends)
    # 纯度维: 只对「当日有纯度」的题材参与截面 z-score; 缺值题材 z 记 0
    # (= 截面均值/中位语义, 不因缺席被惩罚); 整日全缺 → 该维整体不进 composite
    # (维数落 meta, 见下)。
    # 2026-09-15 增量审计 IH-01: 旧实现把缺值填 **raw 0.0** 再过 _zscore ——
    # 纯度是 (0,1] 内的比值, 填 0 恒得截面最负 z (探针 -1.6868), 与注释宣称的
    # 「不因缺席被惩罚」相反。改为缺值不进截面、事后补 z=0 (真正中性)。
    purity_vals = [purities.get(t["theme_id"]) for t in themes]
    have_purity = any(v is not None for v in purity_vals)
    if have_purity:
        z_p_present = _zscore([float(v) for v in purity_vals if v is not None])
        z_p = [0.0] * len(themes)
        j = 0
        for i, v in enumerate(purity_vals):
            if v is not None:
                z_p[i] = z_p_present[j]
                j += 1
    else:
        z_p = [0.0] * len(themes)
    comps: list[float] = []
    for i in range(len(themes)):
        comp = (
            cfg.intensity_w_heat * z_h[i]
            + cfg.intensity_w_fund * z_f[i]
            + cfg.intensity_w_trend * z_t[i]
            + (cfg.intensity_w_purity * z_p[i] if have_purity else 0.0)
        )
        comps.append(round(comp, 4))
    rows: list[dict[str, Any]] = []
    for i, t in enumerate(themes):
        meta = dict(metas[i])
        meta["composite_dims"] = 4 if have_purity else 3
        row = {
            "date": d.isoformat(),
            "theme_id": t["theme_id"],
            "heat": heats[i],
            "fund_flow": funds[i],
            "trend": trends[i],
            "purity": round(float(purity_vals[i] or 0.0), 4),
            "composite": comps[i],
            "grade": _grade_by_rank(comps, i),
            "meta": meta,
        }
        rows.append(row)
    if persist:
        st.upsert_intensity_rows(rows)
    return IntensityDay(date=d, rows=rows)


def board_coverage(rows: list[dict[str, Any]]) -> tuple[int, int]:
    """同一截面日的板块命中面: 返回 (命中数, 总数).

    判据是本批 ``compute_day`` 的落库行 (meta 为 dict), 命中即 meta 无
    ``ths_unmapped`` 标记。整日为 0 命中时调用方上抛批次 degraded
    (2026-09-14 审计 R3-A-01 的可见性抓手)。
    """
    matched = sum(1 for r in rows if "ths_unmapped" not in (r.get("meta") or {}))
    return matched, len(rows)


def _bare(code: str) -> str:
    """裸码归一.

    题材成员行是**双形态**: 652 行带交易所后缀 (人工/curated 那批)、13328 行裸码
    (P6 补员那批), 而 ``universe_snapshots`` 一律裸码。不归一时按后缀 join 的
    命中率是 0/410 (核心成员恰好全在带后缀那批), 归一后 410/410 —— 见
    审计 TH2-E-01/TH2-O-E03 族「双形态行」。
    """
    return str(code).split(".")[0].strip()


# relevance 强度序 (SPEC §7.2 三档): 同裸码多形态行合并时取更强者
_RELEVANCE_RANK = {"核心": 0, "主要": 1, "沾边": 2}


def _merge_node_rows(nodes: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    """同题材成分按裸码合并多形态行, 取「更强」的一条 (核心 > 主要 > 沾边).

    **必须合并而非先见者胜** (2026-09-14 实测): 历史切片里同一只票同时存在
    人工 curated 行 (带后缀, ``relevance='核心'``) 与 P6 补员行 (裸码,
    ``relevance='沾边'``), 而裸码按字典序排在带后缀之前 ⇒ 「先见者胜」会把
    curated 行丢掉、纯度分子恒 0 —— 生产 100 个题材里 56 个因此读 0。
    (当前 ``theme_members`` 已被 #5329 清掉双形态, 但 as-of 切片保留当年形态,
    PIT 口径下必须能处理历史形态。)
    同级取 ``verified`` 者; 仍同级取先出现者 (确定性)。
    """
    best: dict[str, dict[str, Any]] = {}
    for node in nodes:
        if str(node.get("status", "active")) != "active":
            continue
        bare = _bare(str(node.get("code") or ""))
        if not bare:
            continue
        cur = best.get(bare)
        if cur is None:
            best[bare] = node
            continue
        new_rank = _RELEVANCE_RANK.get(str(node.get("relevance") or ""), 3)
        cur_rank = _RELEVANCE_RANK.get(str(cur.get("relevance") or ""), 3)
        if new_rank < cur_rank or (
            new_rank == cur_rank
            and int(bool(node.get("verified"))) > int(bool(cur.get("verified")))
        ):
            best[bare] = node
    return best


def purity_by_theme(
    members: dict[str, list[dict[str, Any]]],
    adv: dict[str, float],
) -> dict[str, float]:
    """纯度 = Σ核心成分成交额 / Σ全部成分成交额 (SPEC §9.4), 纯函数便于钉.

    与 SPEC 的两处口径差异**显式登记** (2026-09-14):

    - 成交额取 ``universe_snapshots.adv_20d`` (20 日日均成交额, 亿元) 作为
      ``amt(i,t)`` 的**代理**: intel 库里没有全市场日频单日成交额的仓
      (``ms_board_series`` 只盖涨停票 59~120 码/日), 逐码取当日单日额要给强度批
      新增 xtquant 取数依赖。``adv_20d`` 是按 ``biz_date`` 落库的 PIT 快照值,
      且平滑掉单日脉冲 —— 对这个比率口径更稳。meta 落 ``purity_basis`` 留痕。
    - 分子按 §9.4 字面取 ``relevance='核心'`` **全部**成员: §7.2 的 verified 闸
      约束的是受益**权重**口径, 不是纯度; verified 分布另落 meta 供审计。

    分母为 0 (成分全无行情) → 该题材不进结果, 调用方记降级标记 (不写 0 冒充)。
    """
    out: dict[str, float] = {}
    for tid, nodes in members.items():
        merged = _merge_node_rows(nodes)
        total = 0.0
        core = 0.0
        for bare, node in merged.items():
            amt = adv.get(bare)
            if amt is None or not math.isfinite(float(amt)):
                continue
            total += float(amt)
            if str(node.get("relevance") or "") == "核心":
                core += float(amt)
        if total > 0:
            out[tid] = round(core / total, 4)
    return out


def purity_inputs(
    st: IntelStore, d: date
) -> tuple[dict[str, list[dict[str, Any]]], dict[str, float]]:
    """纯度输入: PIT as-of 成分切片 + 当日 ``adv_20d`` 索引.

    成分走 ``chain_map_snapshot_asof`` (``d <= biz_date`` 最近一期完整切片) ——
    **缺切片不回填当前成员**, 对齐 ``st/factors._theme_members_asof`` 的防幸存者
    偏差纪律。副作用: 切片由强度批自身在算完之后落盘, 故当日纯度用的是最近一期
    切片 (滞后 ≤1 个交易日; 成员名册变动低频, 可接受且 PIT 干净)。

    行情走 ``universe_rows(d)`` 当日快照的 ``adv_20d``。任一为空 → 返回空,
    调用方记降级标记。
    """
    payload = st.chain_map_snapshot_asof(d)
    members = payload.get("members") if isinstance(payload, dict) else None
    if not isinstance(members, dict) or not members:
        return {}, {}
    adv: dict[str, float] = {}
    for row in st.universe_rows(d):
        code = _bare(str(row.get("code") or ""))
        val = row.get("adv_20d")
        if not code or val is None:
            continue
        try:
            f = float(val)
        except (TypeError, ValueError):
            logger.debug("adv_20d 读数非法, 跳过: %s=%r", code, val)
            continue
        if math.isfinite(f):
            adv[code] = f
    if not adv:
        return {}, {}
    return members, adv


def business_dates(st: IntelStore) -> list[date]:
    """强度可计算的历史**交易日**: events 与 THS 汇总的日期并集, 再过交易日闸 (回补用).

    **必须过闸 (审计 R3-A-02, 2026-09-14 实测坐实)**: 三个来源里 ``events`` 是
    **任意日**都可能有行 (批在周末/节假日跑就会落), 而 ``backfill=True`` 路径
    **按设计绕过批次级交易日闸** —— 原实现直接并入 events 日期, 于是
    ``--backfill`` (含 ``--rebuild``) 会给非交易日写出**全零垃圾截面**。
    实测生产副本: 回补产出多出 08-29(六)/09-12(六)/09-13(日) 三天, 三天均
    ``is_trading_day=False`` 且仅有 events 行、无 universe 快照、无 THS ——
    这类截面会污染节后 ``intensity_on_or_before`` 的 PIT 读取。

    闸的取向: 交易日历不可用 → **保留该日** (与批次内闸的 fail-open 同口径,
    宁可多算不可漏算; 漏算会让真实交易日整日缺截面)。
    """
    import contextlib

    def _load_gate() -> tuple[Any, Any] | None:
        """取 (is_trading_day, CN_TZ); 日历/时区不可用 → None (该日不过滤).

        用「函数对 或 None」表达闸可用性, 而非给导入名回填 None —— 后者必须挂
        ``type: ignore`` 才过 mypy, 而每一条 ignore 都是棘轮 ``python_type_ignore``
        上的新增债 (2026-09-14 清偿: 本函数原带 2 条, 使 master 259 > 257)。
        """
        try:
            from my_trader_pkg.common.tz_utils import CN_TZ
            from my_trader_pkg.market.trading_session import is_trading_day
        except Exception:  # 日历/时区不可用 → 不做过滤 (fail-open, 与批次内闸一致)
            return None
        return is_trading_day, CN_TZ

    _gate = _load_gate()

    def _keep(d: date) -> bool:
        if _gate is None:
            return True
        _is_td, _tz = _gate
        try:
            from datetime import datetime as _dt

            return bool(_is_td(_dt(d.year, d.month, d.day, tzinfo=_tz)))
        except Exception:
            return True

    ds: set[date] = set()
    for r in st._conn.execute("SELECT DISTINCT substr(created_at,1,10) d FROM events").fetchall():
        with contextlib.suppress(ValueError):
            ds.add(date.fromisoformat(str(r["d"])))
    for r in st._conn.execute("SELECT DISTINCT d FROM ths_industry_summary").fetchall():
        with contextlib.suppress(ValueError):
            ds.add(date.fromisoformat(str(r["d"])))
    # R2-B4 (B4-F10): 双源兜底日期面 —— 行情端 (ths_industry_summary) 断供
    # 窗口内仅数据中心备源 (ths_flow_summary) 有数据的交易日也须进回补名单
    for r in st._conn.execute("SELECT DISTINCT d FROM ths_flow_summary").fetchall():
        with contextlib.suppress(ValueError):
            ds.add(date.fromisoformat(str(r["d"])))
    return sorted(d for d in ds if _keep(d))


def _today_cn() -> date:
    """CN 时区当日 (24h 审计 20260825): 15:50 计划任务在非 CN 时区主机上
    date.today() 会取错日; 与 run_batch._cn_today / universe 同纪律."""
    from my_trader_pkg.common.tz_utils import now_cn

    return business_day(now=now_cn())


class IntensityTargetDateExceeded(ValueError):
    """回补日期集越过目标日 (上游契约破坏或截断层被回退) —— 拒绝静默丢弃/跨日写入."""


def _truncate_at_target(candidates: list[date], today: date) -> list[date]:
    """回补日期面截断到目标日 (含): **回补永不越过本次目标日** (主修).

    2026-11-19 生产事故: 历史日重建 ``--date 20250610`` 传 ``today=2025-06-10``,
    旧实现直接返回全库业务日, 43 个 2026 年截面 (08-19～11-19) 被按当前名册重算
    覆盖 (28 日 2797 行前视污染)。截断必须发生在计算与写入之前。
    """
    return [d for d in candidates if d <= today]


def _assert_dates_within_target(dates: list[date], today: date) -> None:
    """不变量 (第二层): 待计算/写入的日期集不得越过目标日, 违反即带上下文拒绝.

    截断层 ``_truncate_at_target`` 是主修; 本断言保证即使截断层被回退或改写, 越过
    目标日的日期也不会进入 ``compute_day`` 与 ``upsert_intensity_rows``。**不静默
    过滤**: 静默过滤会把「日期面异常」变成「什么都没写」的无声事故 —— 2026-11-19
    的收据正是用 PIT 读回的 ``rows:0`` 掩盖了 4300 行的实际写入。
    """
    beyond = [d for d in dates if d > today]
    if not beyond:
        return
    sample = ", ".join(d.isoformat() for d in beyond[:5])
    suffix = "" if len(beyond) <= 5 else f" 等共 {len(beyond)} 日"
    raise IntensityTargetDateExceeded(
        f"intensity 回补日期越过目标日 {today.isoformat()}: {sample}{suffix} —— "
        "回补/历史重建只能重算目标日及更早的截面, 不得跨目标日改写其它交易日"
    )


def run_intensity_batch(
    cfg: IntelConfig,
    *,
    store: IntelStore | None = None,
    today: date | None = None,
    backfill: bool = False,
    force_rebuild: bool = False,
    theme_input_receipt: dict[str, Any] | None = None,
    theme_quality_store: Any = None,
    lineage: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """强度批 (afterclose 之后 17:50): 当日截面落库; backfill=True 回补目标日及更早历史日.

    血缘 (WO-33): 成功写入后对本次**实际写入**的每个业务日写一行
    theme_intensity_lineage; lineage 可显式给 run_kind / pack_id / target_cutoff /
    execution_blocked / promotion_eligible / pit_approximations / writer。
    run_kind 逐业务日推导 (``theme_intensity_lineage.derive_run_kind``): 显式阻断优先;
    force_rebuild → rebuild; 更早业务日 → backfill; 当日按契约/派发身份/来源分
    scheduled / manual_contract / manual_source (降级) / manual_no_contract (裸跑)。
    资格由当批证据和 run_kind 决定, 显式标记可进一步阻断;
    被闸拦下或零行时不写血缘行。

    **回补日期面 (2026-11-19 生产事故)**: ``backfill=True`` 只回补
    ``business_dates()`` 中 ``<= today`` 的日期, 永不越过本次目标日 —— 历史日重建
    (``today=<过去日>``) 曾经丢弃目标日、把全库业务日按当前名册重算覆盖。日期集
    计算后还有第二层不变量 (``_assert_dates_within_target``), 越过目标日即抛
    ``IntensityTargetDateExceeded``, 不静默过滤。收据同时给 ``dates`` /
    ``dates_n`` / ``rows_written``, 实际写入行数不再被 PIT 读回的 ``rows`` 掩盖。

    当日截面模式有交易日闸 (24h 审计 20260825): 法定节假日落在工作日时
    schtasks 照常触发, THS 行业汇总当日无行 → 落 fund/trend=0 的假日垃圾
    截面, 污染节后晨报 intensity_on_or_before 的 PIT 读取; backfill 回补
    的是历史业务日, 不受闸影响。

    当日截面模式另有**上游就绪闸** (2026-09-29 P0 批序倒置, fail-closed): 当日
    THS 三源板块行全空 (盘后批尾部 ``_collect_ths`` 尚未落库/失败) → 返回
    ``ok=False`` + ``blocked="ths_board_rows_missing"`` + ``ths_source_rows`` 读数,
    **不写** heat-only 退化截面; 上游就绪后重跑本批即恢复 (当日截面无防覆盖守卫,
    幂等重跑)。判据是**当日**行数, 不是「表非空」。

    **闸的作用域 (2026-09-29 盲审 B1-2 修正)**: 本闸只管**当日截面语义** —— 默认
    路径 (``today=None`` ⇒ 当日) 与 ``--date <今日>`` 补跑; 显式
    ``--date <过去日>`` 是**生产补算 (回补语义)**, 与「当日盘后批序」无关, 不受本闸
    约束 (此前实现只判 ``backfill``, 把显式历史日当当日拦死: ``rc=2`` 零行, 停机
    断档反而永远补不回来 —— 与本节「回补不受闸约束」的承诺相反)。过去日补算的
    诚实性由**板块命中面**承担: 整日未命中 THS 板块 ⇒ ``degraded=True`` (rc=1),
    不假装完整。

    ``force_rebuild=True``: 显式重算既有历史截面 (绕过下面的防覆盖守卫)。
    默认 False —— 守卫存在的原因是 PIT 保护 (名册变化后用当前名册重算会改写
    历史真实截面), 故只能由操作者显式指定, 且重算留 WARNING 级清单。
    典型用途: 修完提取口径后修复「用旧口径落下的历史截面」。
    """
    today = today or _today_cn()
    # 未来日守卫 (2026-09-06 24h 审计): --date 补算「今天」时多打一位即得未来
    # 交易日 —— 交易日闸照过 (未来日在日历里 is_trading_day=True), 当日空数据
    # 落 trend/fund=0 垃圾截面 + 未来日 chain 快照, 污染节后 intensity_on_or_before
    # 的 PIT 读取。入口级拒绝, 不靠操作员细心。
    if today > _today_cn():
        raise ValueError(
            f"intensity 目标日不得晚于今日 (got {today.isoformat()}, "
            f"today={_today_cn().isoformat()}) —— 未来日无数据, 补算被拒绝"
        )
    cfg.ensure_dirs()
    own_store = store is None
    st = store or IntelStore(cfg.db_path)
    try:
        with st.intensity_batch_transaction():
            from my_trader_pkg.env_utils import env_str_raw

            auto_invocation_id = env_str_raw("MT_PROJECT_INVOCATION_ID").strip()
            if auto_invocation_id and theme_input_receipt is None:
                return {
                    "batch": "intensity",
                    "ok": False,
                    "degraded": True,
                    "blocked": "theme_input_contract_missing",
                    "preserve_previous": True,
                    "executable_set": [],
                    "dates": [],
                    "dates_n": 0,
                    "rows_written": 0,
                    "rows": 0,
                }
            calendar_unavailable = False
            if not backfill:
                try:
                    from my_trader_pkg.market.trading_session import is_trading_day
                    from my_trader_pkg.common.tz_utils import CN_TZ

                    not_trading = not is_trading_day(
                        datetime(today.year, today.month, today.day, tzinfo=CN_TZ)
                    )
                except Exception:
                    # 日历不可用 → 降级照跑 (与 is_trading_day fail-open 同口径), 留痕告警。
                    # 同时把状态返回给 CLI/心跳，不能只靠日志让下游猜测。
                    calendar_unavailable = True
                    logger.warning("交易日历不可用, intensity 当日闸降级照跑", exc_info=True)
                    not_trading = False
                if not_trading:
                    # 同花顺接口可能在休市日返回上一交易日行情；行存在不能推翻日历。
                    logger.warning("intensity 跳过非交易日 %s（不以 THS 行数覆盖日历）", today)
                    return {
                        "batch": "intensity",
                        "ok": True,
                        "skipped": "non_trading_day",
                        "calendar_unavailable": calendar_unavailable,
                        "dates": [],
                        "dates_n": 0,
                        "rows_written": 0,
                        "rows": 0,
                        "themes_n": 0,
                        "ths_industry_rows": st.ths_industry_rows_on(today),
                    }
            day_gate = not backfill and today >= _today_cn()
            contract: Mapping[str, Any] | None = None
            if theme_input_receipt is not None:
                # 预读只保持旧闸放行后的种子维护边界，不是正式输入就绪证据。
                # 种子与输出共用事务，维护至多一次，不能提交调用方的已有变更。
                if not day_gate or any(ths_board_source_rows(st, today).values()):
                    cfg.ensure_knowledge_seeds(st)
                # 与算法后续所有输入读取共用快照，写锁阻止核验后的输入漂移。
                from my_trader_pkg.common.tz_utils import now_cn
                from my_trader_pkg.intel.theme_input_contract import validate_theme_input

                try:
                    if backfill or today != _today_cn() or theme_quality_store is None:
                        raise ValueError("题材生产输入仅绑定同日单日批，且必须提供质量收据库")
                    contract = validate_theme_input(
                        theme_input_receipt,
                        store=st,
                        business_day=today,
                        quality_store=theme_quality_store,
                        now=now_cn(),
                        expected_invocation_id=auto_invocation_id or None,
                    )
                except (ValueError, RuntimeError, OSError, KeyError, TypeError) as exc:
                    return {
                        "batch": "intensity",
                        "ok": False,
                        "degraded": True,
                        "blocked": "theme_input_contract_rejected",
                        "preserve_previous": True,
                        "executable_set": [],
                        "message": str(exc),
                        "dates": [],
                        "dates_n": 0,
                        "rows_written": 0,
                        "rows": 0,
                    }
            # ── 上游就绪闸 (2026-09-29 P0 批序倒置) ─────────────────────────────
            # 当日 THS 板块行由**盘后批尾部** ``run_batch._collect_ths`` 落库
            # (run_batch.py:2646)。2026-09-28 实机: afterclose 15:45 实例崩于
            # ``sqlite3.OperationalError: database is locked``
            # (logs/run_batch_afterclose_20260928.log:229-231) → 17:16 重试 → 20:40:35
            # 才结束 (:463); 而 intensity 三次 (17:50/18:04/18:19) 读到的当日 THS 三源
            # 全空 ⇒ ``ths_unmapped=1``/``with_src=0``, 板块命中 0/100, 100 个题材的
            # trend/fund_flow 两维恒 0、composite 退化为 heat-only, 并污染
            # ``intel/st/factors.py`` 的题材强度因子。近 6 个交易日 5 日 0/100, 与
            # 「afterclose 晚收」强相关 (早收的日子均 91/100)。
            # 取向 = **fail-closed**: 不就绪即不写当日截面 —— 旧实现只标 degraded=True
            # 而照写退化截面, 下游无从等待/重跑, 退化值被当真数据消费。判据是**当日**
            # 三源行数 (跨日累积表, 「表非空」不等于「当日就绪」)。
            # 作用域 (2026-09-29 盲审 B1-2): 本闸只管**当日截面语义** —— 默认路径
            # (today=None ⇒ 当日) 与 --date <今日> 补跑; 回补 (backfill=True) 与**显式
            # --date <过去日>** 都是历史日重算, 与「当日盘后批序」无关, 不受本闸约束
            # (此前只判 backfill ⇒ 显式历史日被当日闸拦死, rc=2 零行, 停机断档补算
            # 永远做不成)。未来日已在入口 raise 拒绝 (today > _today_cn()), 故此处的
            # 当日判据等价于 today == _today_cn()。
            ths_rows: dict[str, int] = {}
            if day_gate:
                ths_rows = ths_board_source_rows(st, today)
                if not any(ths_rows.values()):
                    detail = ", ".join(f"{k}={v}" for k, v in ths_rows.items())
                    message = (
                        f"intensity 当日 THS 行缺失 (fail-closed, 不写 heat-only 退化截面): "
                        f"{today.isoformat()} 三源板块行数 {detail} —— 当日 THS 行由盘后批"
                        "(afterclose) 尾部落库, 盘后批未完成/失败时本批不得落退化截面; "
                        "待上游就绪后重跑本批即恢复 (当日截面无防覆盖守卫)"
                    )
                    logger.error("%s", message)
                    return {
                        "batch": "intensity",
                        "ok": False,
                        "degraded": True,  # run_batch 唯一透传到心跳/退出码的字段
                        "blocked": "ths_board_rows_missing",
                        "calendar_unavailable": calendar_unavailable,
                        "message": message,
                        "dates": [],
                        "dates_n": 0,
                        "rows_written": 0,
                        "rows": 0,
                        "themes_n": st.theme_count(),
                        "board_matched": 0,
                        "board_total": 0,
                        "ths_source_rows": ths_rows,
                    }
            if theme_input_receipt is None:
                cfg.ensure_knowledge_seeds(st)
            # 回补日期面必须按**本次目标日**截断 (2026-11-19 生产事故的根因):
            # backfill 旧实现直接返回全库业务日并丢弃 today, 历史日重建/补算传入过去日时
            # 越过目标日, 把目标日之后的真实截面按当前名册重算覆盖 (前视污染)。
            dates = _truncate_at_target(business_dates(st), today) if backfill else [today]
            # 不变量 (第二层): 越过目标日的日期不得进入 compute_day/写入, 违反即抛异常。
            _assert_dates_within_target(dates, today)
            # R2-B4 (B4-F1): 历史日防覆盖 —— 截面按当前 active 名册重算, 名册已变
            # (观察池转正/休眠) 时 REPLACE 会改写历史真实截面 (回测读到与当时不同
            # 的数)。对齐 chain_map 切片 allow_overwrite 同款纪律: 既有行的历史日
            # 跳过、只补缺失日 —— 停机断档补算 (行不存在) 场景不受影响。
            existing = set(st.intensity_dates())
            _skip_existing = [d for d in dates if d < today and d.isoformat() in existing]
            if _skip_existing and not force_rebuild:
                logger.warning(
                    "intensity 历史日防覆盖: %d 个已有截面日跳过重算 (%s)",
                    len(_skip_existing),
                    ", ".join(d.isoformat() for d in _skip_existing[:5]),
                )
                dates = [d for d in dates if d not in _skip_existing]
            elif _skip_existing and force_rebuild:
                # force_rebuild 是显式操作者动作: 覆盖历史真实截面不可默不作声 ——
                # 列出将被改写的日子, 使日志能独立回答「谁在什么时候重算了哪些日」
                logger.warning(
                    "intensity 历史日强制重算 (--rebuild): %d 个已有截面日将被覆盖 (%s)",
                    len(_skip_existing),
                    ", ".join(d.isoformat() for d in _skip_existing[:5]),
                )
            # 先计算完整批次，再一次原子写入；跨日回补也不能提前提交部分日期。
            # 有输入合同时，核验建立的读快照一直保留到整批输出提交。
            days = [compute_day(st, cfg, d, persist=False) for d in dates]
            today_rows = next((x.rows for x in days if x.date == today), [])
            board_matched, board_total = board_coverage(today_rows)
            board_missing = board_total > 0 and board_matched == 0
            batch_rows = [row for day in days for row in day.rows]
            publication_id = uuid.uuid4().hex
            st.upsert_intensity_rows(batch_rows)
            # WO-33 血缘: 本批实际写入的业务日逐日落一行来源标记, 与截面行同一事务
            # 提交; 零行日不写 (闸拦下的路径已提前 return, 走不到这里)。
            from my_trader_pkg.common.tz_utils import now_cn
            from my_trader_pkg.intel.theme_intensity_lineage import (
                derive_run_kind,
                run_kind_eligible,
            )

            lineage_opts: Mapping[str, Any] = lineage or {}
            degraded_sources = list((contract or {}).get("degraded_sources") or ())
            manual_source_verified = (
                bool(degraded_sources) and board_matched > 0 and not calendar_unavailable
            )
            today_cn = _today_cn()
            written_at = now_cn().isoformat()
            for day_row in days:
                if not day_row.rows:
                    continue
                run_kind = derive_run_kind(
                    day_row.date,
                    today_cn,
                    explicit=lineage_opts.get("run_kind"),
                    force_rebuild=force_rebuild,
                    contract_checked=contract is not None,
                    invoked=bool(auto_invocation_id),
                    degraded=bool(degraded_sources),
                )
                eligible = run_kind_eligible(
                    run_kind, manual_source_verified=manual_source_verified
                )
                st.upsert_intensity_lineage(
                    day_row.date,
                    run_kind=run_kind,
                    written_at=written_at,
                    writer=str(lineage_opts.get("writer") or "run_intensity_batch"),
                    pack_id=str(lineage_opts.get("pack_id", "")),
                    target_cutoff=str(lineage_opts.get("target_cutoff", "")),
                    execution_blocked=not eligible or bool(lineage_opts.get("execution_blocked")),
                    promotion_eligible=eligible
                    and bool(lineage_opts.get("promotion_eligible", True)),
                    pit_approximations=tuple(lineage_opts.get("pit_approximations", ())),
                    publication_id=publication_id,
                    publication_members=(str(row["theme_id"]) for row in day_row.rows),
                )
            witness: dict[str, Any] = {}
            input_ref = theme_input_receipt.get("receipt") if theme_input_receipt else None
            if auto_invocation_id and isinstance(input_ref, dict) and today_rows:
                from my_trader_pkg.intel.theme_input_contract import theme_intensity_output

                witness = {
                    "theme_input": input_ref,
                    "theme_intensity_output": theme_intensity_output(
                        st, today, [row["theme_id"] for row in today_rows]
                    ),
                }
            latest = st.intensity_on_or_before(today + timedelta(days=1))
            # 板块覆盖率可见性 (2026-09-14, 审计 R3-A-01): 板块三源当日全未命中
            # (ths_unmapped=1) 时 trend/fund_flow 两维对全部题材恒 0, composite 退化
            # 为 heat-only —— 该形态此前只落 meta 标记、心跳仍 ok/degraded=false,
            # 生产连续 18 个交易日无人发现。此处按「板块数据整日缺席」上抛 degraded,
            # 由 run_batch 尾转退出码 1 → intel_batch_watchdog「批次降级」告警。
            # 判据只取**当日**截面 (回补历史日 THS 本就可能缺, 不构成批序错位信号);
            # 且判据是「整日全未命中」而非「部分未命中」—— 部分未命中属 SPEC
            # §9.2/9.3 明文的逐题材诚实降级, 不升级为批次降级。
            # 口径注意: 逐行判据取本批 compute_day 的返回值, 不用 intensity_on_or_before
            # (后者是「严格早于 + 逐题材 MAX(date)」, 题材缺当日行时会跨日混行)。
            if board_missing:
                logger.warning(
                    "intensity 板块数据整日缺席: %s 日 %d 个题材全部未命中 THS 板块"
                    " (概念/行业三源皆空) —— trend/fund_flow 两维恒 0, composite 退化为"
                    " heat-only; 若此时盘后批尚未落 THS 则为批序错位 (见排程)",
                    today.isoformat(),
                    board_total,
                )
            return {
                "batch": "intensity",
                "ok": True,
                "degraded": board_missing or calendar_unavailable or bool(degraded_sources),
                "calendar_unavailable": calendar_unavailable,
                **({"degraded_sources": degraded_sources} if degraded_sources else {}),
                "dates": [d.isoformat() for d in dates],
                "dates_n": len(dates),
                "rows_written": len(batch_rows),
                "rows": len(latest),
                "themes_n": st.theme_count(),
                "board_matched": board_matched,
                "board_total": board_total,
                **witness,
                # 当日 THS 三源读数 (就绪闸的数据面留痕; 回补路径无「当日」语义, 不带)
                **({"ths_source_rows": ths_rows} if ths_rows else {}),
            }
    finally:
        if own_store:
            st.close()


__all__ = [
    "INTENSITY_READY_DAYS",
    "IntensityDay",
    "IntensityTargetDateExceeded",
    "board_coverage",
    "purity_by_theme",
    "purity_inputs",
    "compute_day",
    "compute_heat",
    "business_dates",
    "main",
    "readiness_report",
    "run_intensity_batch",
    "ths_board_source_rows",
]


# ───────────────────── J-02 就绪度探针 (执行方案 SPEC §3.2 轨B) ─────────────────────

INTENSITY_READY_DAYS = 120  # 标定/研究消费闸: ≥120 交易日 (mc 研究就绪度同口径)


def readiness_report(
    store: IntelStore, *, as_of: datetime | None = None, theme_ids: list[str] | None = None
) -> dict[str, Any]:
    """严格就绪只计有资格证明且截点可见的交易日，旧件权限单列。"""
    from my_trader_pkg.intel.store import intensity_readiness_report

    return intensity_readiness_report(
        store, required_days=INTENSITY_READY_DAYS, as_of=as_of, theme_ids=theme_ids
    )


def main(argv: list[str] | None = None) -> int:
    """就绪度探针 CLI: python -m my_trader_pkg.intel.theme_intensity --readiness.

    产出 JSON 报告到 stdout —— 消费方 = J-02 标定启动闸 (数据达标才能跑标定)
    与 mc 研究重检时间表 (2027-02)。强度批主链仍走 run_batch --batch intensity,
    本入口只做就绪度可见性。
    """
    import argparse

    from my_trader_pkg.common.logging_setup import (
        _INTEL_BATCH_LOG_FORMAT,
        ensure_basic_logging,
    )

    parser = argparse.ArgumentParser(description="题材强度批 (intensity) 就绪度探针")
    parser.add_argument("--readiness", action="store_true", help="只读输出就绪度 JSON 报告")
    args = parser.parse_args(argv)
    if not args.readiness:
        parser.error("本入口仅提供 --readiness (强度批主链走 run_batch --batch intensity)")
    ensure_basic_logging(fmt=_INTEL_BATCH_LOG_FORMAT, datefmt=None)
    cfg = IntelConfig.from_env()
    st = IntelStore(cfg.db_path)
    try:
        print(json.dumps(readiness_report(st), ensure_ascii=False, allow_nan=False))
    finally:
        st.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
