"""中短线池启动信号引擎 + 因子装载 (SPEC 20260909 §5.3/§7.2, P2).

- 启动信号三型 (§7.2 复用 mt_signals 拓展 signal_type 枚举): ``weak_to_strong``
  (弱转强) / ``board_promotion`` (晋级) / ``theme_resonance`` (题材共振).
  信号只打标不进五维评分 (§14 裁决 #4 精神: 信号是 DSH 快评上下文, 不跨口径
  加分)——引擎内确定性机械产出, 不可得诚实降级 (不编造).
- 引擎 B (run_ms_trend, 周五盘后) 与趋势型赔率已拆出 → ``ms.trend_engine``
  (2026-09-12 大文件棘轮清偿; 本模块保留 ``run_ms_trend`` 顶层再导出,
  公共 API 不迁移). 双引擎共用的因子装载器 ``_default_ms_factor_loader`` /
  覆盖率闸 ``pack_coverage_gate`` / 题材上下文 ``build_theme_context`` 仍在
  本模块 (装载面权威), 由各引擎模块消费.

权威收敛 (禁同语义双实现):
- 行情加载复用 ``lt.factors.load_price_series`` / ``mt.factors`` (PEAD/财务);
- 龙虎榜机构净买走 store 公共 API ``lhb_rows`` 榜单级读取 (见
  ``_lhb_inst_net_wan_by_code``; ``mt.factors.lhb_inst_net_buy`` 探测的席位表
  ``lhb_seats``/``lhb`` 生产中不存在, 恒 None, 不再作为 ms Flow 维来源);
- 短窗动量/RPS/均线/量能复用 ``ms.factors``;
- 催化证据复用 ``mt.catalyst.catalyst_evidence_index``;
- 评分/分型/赔率复用 ``ms.scoring``;
- 题材映射复用 store.theme_dicts (theme_members 单一权威源).
"""

from __future__ import annotations

import datetime as _dt
import logging
import math
from typing import Any, cast

from my_trader_pkg.common.tz_utils import parse_iso_cn
from my_trader_pkg.common.num_utils import to_finite_float as _num

from my_trader_pkg.intel.daily_market_data import read_daily_frames

logger = logging.getLogger("intel.ms.catalyst")

# 启动信号受控枚举 (§7.2; 复用 mt_signals.signal_type 拓展, 新增值走 schema 评审)
SIGNAL_WEAK_TO_STRONG = "weak_to_strong"
SIGNAL_BOARD_PROMOTION = "board_promotion"
SIGNAL_THEME_RESONANCE = "theme_resonance"
SIGNAL_AUCTION_STRENGTH = "auction_strength"
SIGNAL_TYPES = (
    SIGNAL_WEAK_TO_STRONG,
    SIGNAL_BOARD_PROMOTION,
    SIGNAL_THEME_RESONANCE,
    SIGNAL_AUCTION_STRENGTH,
)

# 弱转强信号阈值 (§8.3/§3.5 弱转强口径; 初值标定域): 昨日涨停今日「低开
# >阈值」且「收涨停」 = 低开转强封板 (1d 降级口径, 竞价快照积累后转 PIT 强口径)
_WTS_LOW_OPEN_PCT = -0.03  # 低开 ≥ -3% (open 较前收)
# 题材共振阈值: 同题材当日涨停家数 ≥ 此值 (游资板块共振口径, 软因子只排序)
_RESONANCE_MIN = 3

# 龙虎榜 extra_json 机构净买字段名 (store.lhb_rows 解析后的键; 单位: 元)
_LHB_INST_NET_KEY = "机构买入净额"
# store.lhb_rows 透出的榜单统计窗口 (store_support.lhb_reason_window 唯一判定);
# Flow 维只消费单日榜 (审计 MS-01)
_LHB_WINDOW_KEY = "榜单口径"
_LHB_SINGLE_DAY = "single_day"

# 题材 tier (库属性 S/A/B/C) → 题材级别 (SPEC §6.1 顶级/中级/小题材 映射)
_THEME_LEVEL = {"S": "顶级", "A": "顶级", "B": "中级", "C": "小题材"}
# relevance → tier_position (SPEC §6.1 龙头/跟风/补涨)
_RELEVANCE_TIER = {"核心": "leader", "主要": "follower", "沾边": "laggard"}
_TIER_ORDER = {"leader": 0, "follower": 1, "laggard": 2}

# 候选取数覆盖率闸阈值 (审计 2026-09-11 N4 建议值): **取数失败**候选占比超此即视为
# 「数据源部分失败」→ 整批不替换 (撤回守卫, 权威 pool_write_retract_guard.md:
# 「取数失败 vs 当日确实无结果」不可区分时不得撤回); 阈值内少量失败属正常
# (新股/停牌/历史不足), 照常替换 + 留痕. 引擎 A/B 同一权威复用 (引擎 C 的 ms/event.py
# 走单点 upsert、按设计不撤回, 故不适用本闸).
MS_PACK_COVERAGE_MAX_MISSING_RATIO = 0.2

# 取数面判别信号取值 (默认装载器逐包落戳 ``packs[code]["data_state"]``):
#   ``ok``        —— 该码价量数据面到位 (closes 非空);
#   ``no_symbol`` —— 码 → xt 合约路由失败, 取数请求根本发不出;
#   ``no_price``  —— 已发出请求但返回的价量序列为空 (取数失败 ≠ 当日无结论).
# 权威 pool_write_retract_guard.md §3「取数函数全失败必须返回可判别的失败信号」;
# 键恒在 (下游按 code 取 pack), 失败形态由**值**承载, 禁从结果 (有无行/空非空) 反推.
DATA_STATE_OK = "ok"
DATA_STATE_NO_SYMBOL = "no_symbol"
DATA_STATE_NO_PRICE = "no_price"


def pack_data_ok(pack: object | None) -> bool:
    """单包取数面判别: 非 ``ok`` 即「取数失败」形态 (撤回守卫分子之一).

    缺省 (无 ``data_state`` 键) 视为 ok —— 测试替身注入的 pack 与历史包不因此假红。
    默认装载器**恒**落戳, 由 ``test_default_loader_stamps_data_state`` 机械保证
    「信号真在生产路径产出」; 若该钉失守, 本闸会退回「恒放行」空转 (§3 铁律:
    护栏不空转比没有护栏更危险).

    仅适用于**默认装载器产出的 pack**; 非 Mapping 的 pack 属结构异常 (默认装载器
    恒写 dict) → **fail-closed** 计入取数失败, 不据此放行.
    """
    if pack is None:
        return True  # 无 pack 对象: 不据此判失败 (调用方已按 keys 过滤)
    if not isinstance(pack, dict):
        return False
    return str(pack.get("data_state") or DATA_STATE_OK) == DATA_STATE_OK


def pack_coverage_gate(
    candidates: list[str],
    packs: dict[str, Any],
    *,
    max_missing_ratio: float = MS_PACK_COVERAGE_MAX_MISSING_RATIO,
) -> dict[str, Any]:
    """候选取数覆盖率闸 (撤回守卫语义扩展, 2026-09-11 审计 N4; 2026-09-12 复核修正).

    分子 = **取数失败**候选, 两形态合并计数:

    ① ``pack_key_missing`` —— 候选无 pack 键 (旧判据);
    ② ``no_data`` —— 有 pack 键但数据面为空 (``pack_data_ok`` 为假)。

    ② 是 2026-09-12 独立复核补的判别维: 默认装载器对每个候选**无条件**写键, 只按
    ① 判则 ``missing`` 恒空 → 闸在生产恒放行、stats 恒 0, 是「假健康读数」(接线完成
    ≠ 闸可触发)。两形态合并后闸才真能拦住「取数失败 → 该码当日旧分被当『当日无评分』
    撤回」; 阈值内少量失败仍照常原子替换 + 留痕。

    判据值全部落进返回值与 ``message`` (``missing_n`` / ``pack_key_missing_n`` /
    ``no_data_n`` / ``ratio``) 供 stats 消费 —— 「闸放行了」不得从结果反推
    (权威 ``pool_write_retract_guard.md`` §2.6)。

    **判据范围**: 只判**价量面** (closes 序列 + 码路由)。财务 / 证据 / 龙虎榜等维缺失
    只降级个别子因子、不改变「评不评分」结论, 故不纳入本闸 —— 勿据此宣称全数据面已判。

    空候选放行 (无评分对象 = 有效结论, 由调用方自行撤回)。
    """
    missing = [c for c in candidates if c not in packs]
    no_data = [c for c in candidates if c in packs and not pack_data_ok(packs[c])]
    failed = len(missing) + len(no_data)
    ratio = failed / max(1, len(candidates))
    ok = ratio <= max_missing_ratio
    detail = f"无pack {len(missing)} + 数据面空 {len(no_data)}"
    if ok:
        message = ""
    elif candidates and failed >= len(candidates):
        message = f"因子取数全失败 ({failed}/{len(candidates)} 只均无可用数据; {detail})"
    else:
        message = f"候选取数失败比例 {ratio:.1%} 超闸 ({failed}/{len(candidates)}; {detail})"
    return {
        "ok": ok,
        "degraded": not ok,
        # 字段名沿用既有消费面, 语义 = 取数失败总数 (键缺失 ∪ 数据面空); 分解见下两键
        "missing_n": failed,
        "pack_key_missing_n": len(missing),
        "no_data_n": len(no_data),
        # 精度单点定在此处 (引擎 A/B 共用, 调用侧勿二次 round)。取 6 位: 2 位会让
        # 「刚好压线」的分数被显示成与阈值相等 (如 839/4194 = 0.2000 显示为 20.0%),
        # 而判定用的是未舍入值 → 报表与裁决自相矛盾 (2026-09-12 复核 F2)
        "ratio": round(ratio, 6),
        "message": message,
    }


def build_theme_context(st: Any, *, as_of: _dt.date) -> dict[str, Any]:
    """题材映射上下文 (store.theme_dicts 单一权威源): cycle 一次装配, 供引擎 A
    评分 / 引擎 B 评分 / theme_resonance 信号共用。当前日读取活表，历史日
    复用题材库完整快照；无有效 PIT 快照则留空并告警，禁止拿当前题材回填。

    返回:
    - ``theme_of``: {裸码: theme_id} (多题材归属取 relevance 最高者)
    - ``tier_of``: {裸码: leader/follower/laggard}
    - ``level_of``: {theme_id: 顶级/中级/小题材}
    - ``themes_of``: {裸码: [theme_id,...]} (全归属, 共振计数用)
    """
    theme_of: dict[str, str] = {}
    tier_of: dict[str, str] = {}
    level_of: dict[str, str] = {}
    themes_of: dict[str, list[str]] = {}
    context = {
        "theme_of": theme_of,
        "tier_of": tier_of,
        "level_of": level_of,
        "themes_of": themes_of,
    }
    try:
        from my_trader_pkg.common.tz_utils import now_cn
        from my_trader_pkg.intel.theme_db import load_chain_map_snapshot

        if as_of == now_cn().date():
            themes = st.theme_dicts(status="active")
        else:
            snapshot = load_chain_map_snapshot(st, as_of)
            if snapshot is None:
                logger.warning("历史题材快照缺失 (%s)，题材节奏/级别/共振诚实留空", as_of)
                return context
            themes = snapshot["themes"]
        for t in themes:
            tid = str(t.get("theme_id") or "")
            if not tid:
                continue
            level = _THEME_LEVEL.get(str(t.get("tier") or ""), "")
            if level:
                level_of[tid] = level
            for n in t.get("nodes") or []:
                code = str(n.get("code") or "").split(".")[0]
                if len(code) != 6 or not code.isdigit():
                    continue
                # 审计 2026-09-13 · TH2-E-01: theme_members 内同一 (题材, 股票)
                # 存在裸码与带后缀码两种形态 (P6 概念补员按裸码写入, 迁移行为
                # ``-- 带交易所后缀 (zygc 纪律)``), 归一身后的 code 会对同一 tid
                # append 两次 → limit_up_by_theme 双计可跨越 FERMENT_LU_MIN 等阈值
                # (实证 copper-link lu 3 vs 2 → 发酵 vs 启动)。themes_of 语义是
                # 集合 (全归属), 重复 tid 无意义, 故同码同题材只记一次。
                bucket = themes_of.setdefault(code, [])
                if tid not in bucket:
                    bucket.append(tid)
                tier = _RELEVANCE_TIER.get(str(n.get("relevance") or ""), "laggard")
                prev = tier_of.get(code)
                if prev is None or _TIER_ORDER[tier] < _TIER_ORDER[prev]:
                    theme_of[code] = tid
                    tier_of[code] = tier
    except Exception as e:  # 题材库不可用 → 空上下文 (节奏/辨识/共振诚实降级)
        logger.warning("题材映射上下文装配失败, 相关维度诚实 None: %s", e)
        return {key: {} for key in context}
    return context


def _load_open_preclose(
    codes: list[str], biz_date: _dt.date
) -> tuple[dict[str, float], dict[str, float]]:
    """1d 开盘价/昨收 (弱转强低开判定用; board_series 只取 close/preClose/amount
    做涨停序列, 无持仓列, 此处补 open 与 preClose). 取数失败 → 该 code 缺席 (诚实).

    返回 ({裸码: open}, {裸码: pre_close}) 两图.
    """
    from xtquant import xtdata

    from my_trader_pkg.adapters.common.code_resolver import route_plain_to_xt_symbol

    opens: dict[str, float] = {}
    precloses: dict[str, float] = {}
    if not codes:
        return opens, precloses
    syms: list[str] = []
    for c in codes:
        try:
            s = route_plain_to_xt_symbol(c)
        except Exception:
            s = ""
        if s:
            syms.append(s)
    start = (biz_date - _dt.timedelta(days=10)).strftime("%Y%m%d")
    end = biz_date.strftime("%Y%m%d")

    def _merge(raw: Any) -> None:
        for sym, frame in (raw or {}).items():
            if frame is None or len(frame) < 1:
                continue
            try:
                o = frame["open"].tolist() if "open" in frame else []
                pc = frame["preClose"].tolist() if "preClose" in frame else []
            except (KeyError, TypeError, ValueError) as e:
                logger.debug("open/preClose 帧解析失败, 跳过 %s: %r", sym, e)
                continue
            if not o or not pc:
                continue
            ov, pv = float(o[-1]), float(pc[-1])
            if not (math.isfinite(ov) and math.isfinite(pv)):
                continue
            code = str(sym).split(".")[0]
            opens[code] = ov
            precloses[code] = pv

    for i in range(0, len(syms), 100):
        batch = syms[i : i + 100]
        try:
            _merge(
                read_daily_frames(xtdata, [], batch, period="1d", start_time=start, end_time=end)
            )
        except Exception:
            logger.debug("open 批量读取失败, 逐只回退 %d 只", len(batch))
            for sym in batch:
                try:
                    _merge(
                        read_daily_frames(
                            xtdata, [], [sym], period="1d", start_time=start, end_time=end
                        )
                    )
                except Exception as e:
                    logger.debug("open 单只回退失败 %s: %s", sym, str(e)[:80])
                    continue
    return opens, precloses


def compute_ms_signals(
    cfg: Any,
    st: Any,
    biz_date: _dt.date,
    *,
    data: dict[str, Any] | None = None,
    codes: list[str] | None = None,
    data_source: Any = None,
) -> list[dict[str, Any]]:
    """弱转强/晋级/共振三型信号 (确定性纯机械, 确定性保证重跑一致).

    ``data`` 注入合成数据 (测试用); 缺省据 ``_signal_data`` 装载今日/昨日涨停
    序列 + 开盘价 + 题材上下文. 返回 [{biz_date, code, signal_type, strength,
    payload}] 待落 mt_signals (复用, §7.2 裁决). 不可得 → 不产出 (诚实).
    """
    if data is None:
        data = _signal_data(
            st,
            biz_date,
            codes or _signal_candidates(st, biz_date),
            cfg=cfg,
            data_source=data_source,
        )
    prev_limit: set[str] = set(data.get("prev_limit") or [])
    if data.get("prev_board_gap") is True:
        prev_limit.clear()
        logger.warning("%s 涨停序列缺证，跳过依赖上一交易日的信号", data.get("prev_board_day"))
    today_limit: dict[str, int] = data.get("today_limit") or {}  # code -> board_count
    opens: dict[str, float] = data.get("opens") or {}
    prev_close: dict[str, float] = data.get("prev_close") or {}
    themes_of: dict[str, list[str]] = data.get("themes_of") or {}
    auction: dict[str, dict[str, Any]] = data.get("auction") or {}
    prev_amount: dict[str, float] = data.get("prev_amount") or {}
    auction_strong_pct = float(cfg.ms_auction_strong_open_pct)

    def _auction_facts(code: str) -> dict[str, Any]:
        """竞价快照事实 (PIT 强口径): 竞价涨幅/竞价额/买卖失衡/竞价额占昨日成交额比.

        auction_full 缺席 (该日未采集) → {} (调用方落 1d 降级标记, 不编造).
        """
        snap = auction.get(code)
        if not snap:
            return {}
        facts: dict[str, Any] = {"auction_open_pct": snap.get("open_pct")}
        if snap.get("amount") is not None:
            facts["auction_amount"] = snap["amount"]
            prev_amt = prev_amount.get(code)
            if prev_amt:
                facts["auction_amount_ratio"] = round(snap["amount"] / prev_amt, 4)
        if snap.get("imbalance") is not None:
            facts["auction_imbalance"] = snap["imbalance"]
        return facts

    signals: list[dict[str, Any]] = []
    for code, board_count in today_limit.items():
        # 1) board_promotion: 昨日涨停今日再涨停 (连板晋级成功, board_count ≥2)
        if code in prev_limit and board_count >= 2:
            signals.append(
                {
                    "biz_date": biz_date.isoformat(),
                    "code": code,
                    "signal_type": SIGNAL_BOARD_PROMOTION,
                    "strength": min(1.0, 0.5 + 0.1 * board_count),
                    "payload": {"board_count": board_count, "from": "board_series"},
                }
            )
        # 2) weak_to_strong: 昨日涨停, 今日低开 (open ≤ 前收×(1−3%)) 且收涨停
        o = opens.get(code)
        pc = prev_close.get(code)
        if (
            code in prev_limit
            and o is not None
            and pc is not None
            and pc > 0
            and o / pc - 1.0 <= _WTS_LOW_OPEN_PCT
        ):
            facts = _auction_facts(code)
            signals.append(
                {
                    "biz_date": biz_date.isoformat(),
                    "code": code,
                    "signal_type": SIGNAL_WEAK_TO_STRONG,
                    "strength": round(min(1.0, abs(o / pc - 1.0) * 10.0), 4),
                    "payload": {
                        "open_pct": round(o / pc - 1.0, 4),
                        "board_count": board_count,
                        # 竞价快照在场 → PIT 强口径 (真实竞价成交价/量能/买卖盘),
                        # 缺席 → 1d 降级口径 (诚实标记, 不冒充强口径)
                        "scope": "auction_pit" if facts else "1d_degraded",
                        **facts,
                    },
                }
            )

    # 2b) auction_strength: 昨日涨停股今日竞价高开 (§3.1 口径: 涨停次日平均高开
    # 3%~5%; 阈值 config ms_auction_strong_open_pct, 标定域) —— 竞价强度是
    # 次日承接的 PIT 读数 (09:25 可得), 只打标不进五维评分 (§14-4 判决精神).
    for code in sorted(prev_limit):
        facts = _auction_facts(code)
        open_pct = facts.get("auction_open_pct")
        if open_pct is None or open_pct * 100.0 < auction_strong_pct:
            continue
        signals.append(
            {
                "biz_date": biz_date.isoformat(),
                "code": code,
                "signal_type": SIGNAL_AUCTION_STRENGTH,
                "strength": round(min(1.0, open_pct * 100.0 / 10.0), 4),
                "payload": {
                    "board_count": today_limit.get(code, 0),
                    "scope": "auction_pit",
                    "threshold_pct": auction_strong_pct,
                    **facts,
                },
            }
        )

    # 3) theme_resonance: 当日同题材涨停家数 ≥ 阈值 → 该题材全部涨停股共振
    theme_count: dict[str, int] = {}
    for code in today_limit:
        for tid in themes_of.get(code) or []:
            theme_count[tid] = theme_count.get(tid, 0) + 1
    resonated: set[str] = set()
    for tid, n in theme_count.items():
        if n >= _RESONANCE_MIN:
            for code in today_limit:
                if tid in (themes_of.get(code) or []):
                    resonated.add(code)
    for code in sorted(resonated):
        members = [
            tid for tid in (themes_of.get(code) or []) if theme_count.get(tid, 0) >= _RESONANCE_MIN
        ]
        signals.append(
            {
                "biz_date": biz_date.isoformat(),
                "code": code,
                "signal_type": SIGNAL_THEME_RESONANCE,
                "strength": round(min(1.0, max(theme_count.get(t, 0) for t in members) / 10.0), 4),
                "payload": {
                    "theme_ids": members,
                    "theme_limit_n": {t: theme_count.get(t, 0) for t in members},
                },
            }
        )
    return signals


def _signal_candidates(st: Any, biz_date: _dt.date) -> list[str]:
    """信号候选域: 当日涨停码 ∪ ms 漏斗活跃条目 ∪ 最近一期 ms_scores (去重升序)."""
    codes: set[str] = set()
    for row in st.ms_board_series_rows(biz_date):
        if row.get("is_limit_up"):
            codes.add(str(row["code"]))
    for layer in ("watch", "core"):
        for e in st.ms_pool_entries(layer=layer, active_only=True):
            codes.add(str(e["code"]))
    for d in st.ms_score_dates(limit=1):
        for row in st.ms_scores_rows(d):
            codes.add(str(row["code"]))
    return sorted(codes)


def load_auction_snapshot(cfg: Any, biz_date: _dt.date) -> dict[str, dict[str, float | None]]:
    """09:25 全市场竞价快照 (SPEC §7.1: ``data/intel/auction_full/YYYYMMDD.parquet``).

    返回 {裸码: {auction_open, pre_close, open_pct, amount, bid1_vol, ask1_vol,
    imbalance}}; 文件缺席/解析失败/字段缺失 → {} (诚实降级, 不编造竞价读数).
    PIT: 源事件为当日09:25，原子产物最迟09:30可得；文件缺席时不可假定已落盘。
    """
    path = cfg.auction_full_dir / f"{biz_date.strftime('%Y%m%d')}.parquet"
    if not path.exists():
        return {}
    try:
        import pandas as pd

        frame = pd.read_parquet(path, columns=None)
    except Exception as e:  # 依赖缺席/坏文件 → 诚实空 (与既有 parquet 读取同纪律)
        logger.warning("竞价快照读取失败 (%s): %s", path.name, str(e)[:120])
        return {}
    out: dict[str, dict[str, float | None]] = {}
    try:
        cols = {str(c): c for c in frame.columns}
        if not {"code", "auction_status", "tick_timetag", "ts"} <= cols.keys():
            return {}
        for _, row in frame.iterrows():
            code = str(row[cols["code"]]).split(".")[0]
            if len(code) != 6 or not code.isdigit():
                continue
            source_at = parse_iso_cn(str(row[cols["tick_timetag"]]))
            requested_at = parse_iso_cn(str(row[cols["ts"]]))
            if (
                row[cols["auction_status"]] != "final"
                or source_at is None
                or source_at.date() != biz_date
                or source_at.time() != _dt.time(9, 25)
                or requested_at is None
                or requested_at.date() != biz_date
                or not _dt.time(9, 25, 3) <= requested_at.time() <= _dt.time(9, 25, 5)
            ):
                continue
            pc = _num(row[cols["last_close"]]) if "last_close" in cols else None
            # 仅显式确认的目标秒成交价可消费，不能用旧报价或 open 补造 final。
            price = _num(row[cols["last_price"]]) if "last_price" in cols else None
            if price is None or price <= 0 or pc is None or pc <= 0:
                # price=0 (停牌/无竞价成交) 是生产者契约里的有效事实但不可当读数:
                # 0/pc-1 = -100% 会伪造「竞价跌停」事实 (2026-09-11 审计 E1);
                # 跳过该行, 不用零价造 open_pct.
                continue
            item: dict[str, float | None] = {
                "auction_open": price,
                "pre_close": pc,
                "open_pct": round(price / pc - 1.0, 4),
            }
            amount = _num(row[cols["amount"]]) if "amount" in cols else None
            if amount is not None and amount >= 0:
                item["amount"] = amount
            bid = _num(row[cols["bid1_vol"]]) if "bid1_vol" in cols else None
            ask = _num(row[cols["ask1_vol"]]) if "ask1_vol" in cols else None
            if bid is not None and ask is not None and bid >= 0 and ask >= 0:
                item["bid1_vol"] = bid
                item["ask1_vol"] = ask
                item["imbalance"] = round(bid / (bid + ask), 4) if bid + ask > 0 else None
            out[code] = item
    except (KeyError, TypeError, ValueError) as e:
        logger.warning("竞价快照解析失败 (%s): %r", path.name, e)
        return {}
    return out


def _signal_data(
    st: Any, biz_date: _dt.date, codes: list[str], *, cfg: Any = None, data_source: Any = None
) -> dict[str, Any]:
    """信号输入装载: 今日涨停序列 (board_count) + 昨日涨停池 + 开盘价 + 题材映射
    + 09:25 竞价快照 (SPEC §7.1, 缺席诚实空)."""
    today_limit: dict[str, int] = {}
    prev_limit: set[str] = set()
    prev_amount: dict[str, float] = {}
    # 今日涨停行 (板高) 从 ms_board_series (当日落库) 直接读
    today_rows = st.ms_board_series_rows(biz_date)
    for row in today_rows:
        if row.get("is_limit_up"):
            code = str(row["code"])
            today_limit[code] = int(row.get("board_count") or 0)
    prev_day = previous_trading_day(biz_date)
    prev_rows = st.ms_board_series_rows(prev_day)
    prev_board_gap = not prev_rows
    if prev_board_gap:
        # 已核验的空发布有效。缺失、损坏和无发布证明的空结果仍是缺证。
        read_envelope = getattr(st, "ms_generation_envelope", None)
        envelope = read_envelope(prev_day) if callable(read_envelope) else None
        prev_board_gap = not (isinstance(envelope, dict) and envelope.get("board_rows") == [])
    for row in prev_rows:
        if row.get("is_limit_up"):
            code = str(row["code"])
            prev_limit.add(code)
            amount = _num(row.get("amount"))
            if amount is not None and amount > 0:
                prev_amount[code] = amount  # 竞价额占昨日成交额比 (承接强度事实)
    opens, prev_close = (
        data_source.open_preclose(codes, biz_date)
        if data_source is not None
        else _load_open_preclose(codes, biz_date)
    )
    ctx = build_theme_context(st, as_of=biz_date)
    return {
        "prev_limit": sorted(prev_limit),
        "prev_board_day": prev_day.isoformat(),
        "prev_board_gap": prev_board_gap,
        "today_limit": today_limit,
        "opens": opens,
        "prev_close": prev_close,
        "themes_of": ctx["themes_of"],
        "prev_amount": prev_amount,
        "auction": load_auction_snapshot(cfg, biz_date) if cfg is not None else {},
    }


def _lhb_inst_net_wan_by_code(st: Any, biz_date: _dt.date) -> dict[str, float | None]:
    """龙虎榜「机构专用」净买入 (万元) 榜单级读取 (SPEC §5.3 引擎 A 第 5 步 /
    §6.1 Flow 维, v1 只用机构专用口径).

    来源 = store 公共 API ``lhb_rows(biz_date)`` (documents doc_type='lhb' 的
    ``extra_json`` 解析: 「机构买入净额」/「买方机构数」/「卖方机构数」/「上榜
    原因」)。**单位**: 落库为**元** (生产样本 "-26491964.0"), ``score_flow`` 入参
    为**万元** (scoring.py: 0→30000.0 万元即 0→3 亿线性) → 此处 /10000 归一,
    单位口径不一致是历史缺陷根因之一 (原实现恒 None 才未暴露)。

    口径纪律 (审计 MS-01, 2026-11-24): 只取 ``榜单口径 == single_day`` 的榜单。
    「连续三个交易日……累计」等多日榜的机构净额是**窗口累计值**, 不是 D 日单日
    读数 —— 旧实现把它与单日榜混在一起: 同码同上两种榜时数值必然不同, 被误判
    冲突整码置 None; 只上多日榜的码则把三日累计值当单日值喂给 Flow 维。现多日榜
    与口径未知 (上榜原因缺失) 的行一律不计入; 只上多日榜的码 → 键缺席 (缺测)。

    去重纪律 (单日榜子集内): 同一 code 可能有多条单日榜 (不同「上榜原因」覆盖同一
    交易), **禁止重复累加** (同笔成交算两次会虚增机构净买); 机构净额一致 → 取该值;
    出现 >1 个不同值 (冲突) → None 并告警 (缺测不覆盖已知, 冲突则缺失); 非有限值/
    字段缺失 → 不计入。``st/factors.py`` 龙虎榜段仍是同型旧口径, 对齐须复用同一
    ``榜单口径`` 字段 (另案, 禁另写判定)。

    诚实边界 (SPEC「初版只用机构专用口径」): 本函数只出**榜单级机构聚合**读数;
    「知名游资席位识别」「量化换手过滤」(开源证券金工口径, mt.factors 的目标形态)
    需席位级采集 —— 现无席位表、无采集、无白名单, 已登记 P2 backlog, 本版不做、
    不编造 (不拿榜单净买冒充席位级机构专用净买)。

    PIT: 榜单 D 日盘后公布 (18:00 后), 引擎 A/B 均在盘后批次消费 (ms_scan 16:25
    时段只读得到 D-1 榜单时, 该日 ``lhb_rows`` 诚实空 → 该码缺席)。返回
    ``{code: 万元 | None}``: 键在场且值 None = 该码当日榜单机构净额冲突; 键缺席
    (含文档缺失/字段缺失/读取异常/返回非序列) = 无该码读数 —— 调用方统一降级为
    flow 子因子缺失 (None), 不记 0。
    """
    out: dict[str, float | None] = {}
    try:
        rows = st.lhb_rows(biz_date)
    except Exception as e:  # 数据源异常 ≠ 空结论: 整体缺席诚实降级 (不撤旧分)
        logger.warning("龙虎榜读取异常 (%s), 机构净买因子诚实降级: %s", biz_date, str(e)[:120])
        return out
    if not isinstance(rows, (list, tuple)):
        # 非序列返回 = store 接口不匹配 / 桩对象 (真 store 契约恒为 list[dict]):
        # 迭代未知对象 (Mock 等迭代即 TypeError) 会击穿整批评分, 故按数据源故障
        # 同纪律整体缺席诚实降级 (2026-09-11 审计: pr4944_scoring 回归用例的
        # 裸 Mock store 暴露的契约越界路径; 不撤旧分, 不编造读数)。
        logger.warning(
            "龙虎榜读取返回非序列 (%s: %s), 机构净买因子诚实降级", biz_date, type(rows).__name__
        )
        return out
    yuan_by_code: dict[str, set[float]] = {}
    for row in rows or []:
        if not isinstance(row, dict):  # 非映射行 (坏文档/坏桩) 跳过: 不猜字段
            continue
        code = str(row.get("code") or "")
        if not code:
            continue
        if row.get(_LHB_WINDOW_KEY) != _LHB_SINGLE_DAY:  # 多日累计榜/口径未知不计入
            continue
        net = row.get(_LHB_INST_NET_KEY)
        # 拒绝 bool (int 子类) 与非有限值: 只接受真实数值读数
        if type(net) not in (int, float):
            continue
        # type() 已排除 bool/非数值, 但 mypy 不认该收窄 (Any | None) —— 显式标注对齐运行时口径
        net_value = cast(float, net)
        if not math.isfinite(net_value):
            continue
        yuan_by_code.setdefault(code, set()).add(float(net_value))
    for code, values in yuan_by_code.items():
        if len(values) == 1:
            out[code] = round(next(iter(values)) / 10000.0, 4)
        else:
            out[code] = None
            logger.warning("龙虎榜机构净额冲突 %s %s, 机构净买因子降级为缺失", biz_date, code)
    return out


def lhb_day_available(st: Any, biz_date: _dt.date) -> bool:
    """当轮是否拿到 D 日龙虎榜 (审计 MS-06, 2026-11-24; ms_scan 产物侧标注).

    口径 = store 公共 API ``lhb_rows(biz_date)`` 非空 (与 Flow 维同一来源)。ms_scan
    16:25 早于 lhb_refresh 17:20 时当日榜未入库 → False: 该轮 Flow 维龙虎榜子因子
    整体缺测, 与晚补跑分数不可直接比较。读取异常 / 非序列同按「未拿到」标注。
    """
    try:
        rows = st.lhb_rows(biz_date)
    except Exception as e:  # 数据源异常 ≠ 拿到: 标注未拿到并留痕
        logger.warning("龙虎榜可得性读取异常 (%s): %s", biz_date, str(e)[:120])
        rows = None
    return isinstance(rows, (list, tuple)) and bool(rows)


def _default_ms_factor_loader(
    cfg: Any,
    st: Any,
    universe_codes: list[str],
    candidate_codes: list[str],
    *,
    biz_date: _dt.date,
    board_counts: dict[str, int] | None = None,
    resonance: dict[str, int] | None = None,
    forced_path: dict[str, str] | None = None,
    data_source: Any = None,
    require_current_price: bool = False,
) -> dict[str, Any]:
    """双引擎共享因子装载器 (批内实跑; 测试注入 fake): {code: {dims, path_type,
    factors, data_state}} + {"env": {...}, "feed_day_counts": {日期: 码数}}.

    - ``universe_codes`` = 全市场可投域 (短窗动量/RPS 横截面分位在此计算, 保证
      分位口径全市场一致); ``candidate_codes`` = 需产出 packs 的候选子集 (引擎 B
      = 全可投域; 引擎 A = 当日涨停候选).
    - ``board_counts``/``resonance`` 传入时 (引擎 A) 判型走 board_leader/trend_surge
      (type_path_from_signals) 且龙头辨识维用连板高度 + 板块共振; 不传 (引擎 B)
      判型恒 trend_surge, 龙头辨识维仅用题材级别.
    - ``forced_path`` (2026-09-10 补缺 §5.3 引擎 C): {code: path_type} 覆盖机械
      判型 —— 事件脉冲型由人工立项指定 (§6.2 优先级最高), 不由连板/趋势信号推断.
    - 每包顶层 ``data_state`` = **取数面可判别信号** (价量面): ``ok`` / ``no_symbol``
      / ``no_price`` (定义见文件头常量)。这是 ``pack_coverage_gate`` 的真判据来源 ——
      没有它, 闸会因「键恒齐全」而恒放行 (2026-09-12 复核).
    - 周趋势严格模式先剔除末柱不在业务日的价格，再计算横截面因子，同时返回逐股证据。

    复用权威装载: closes (lt), volumes (ms), 财务 hist (mt), 市场收盘 (PEAD),
    催化证据 (mt.catalyst), 题材上下文 (本模块); 评分复用 ms.scoring.
    """
    from my_trader_pkg.adapters.common.code_resolver import route_plain_to_xt_symbol
    from my_trader_pkg.intel.lt.factors import load_price_series_meta
    from my_trader_pkg.intel.ms import factors as msf
    from my_trader_pkg.intel.ms import pe_target as pet
    from my_trader_pkg.intel.ms.scoring import (
        score_catalyst,
        score_flow,
        score_identity,
        score_momentum,
        score_rhythm,
        type_path_from_signals,
    )
    from my_trader_pkg.intel.mt import factors as mtf
    from my_trader_pkg.intel.mt.catalyst import catalyst_evidence_index
    from my_trader_pkg.intel.theme_stage import (
        members_by_theme,
        stage_map_for_batch,
        theme_amount_share_pct,
    )

    if data_source is not None:
        load_price_series_meta = data_source.load_price_series_meta
    volume_loader = (
        data_source.load_volume_series if data_source is not None else msf.load_volume_series
    )
    financial_loader = (
        data_source.load_financial_history
        if data_source is not None
        else mtf.load_financial_history
    )
    sym_by_code: dict[str, str] = {}
    for c in universe_codes:
        try:
            s = route_plain_to_xt_symbol(c)
        except Exception:
            s = ""
        if s:
            sym_by_code[c] = s
    closes_map: dict[str, list[float]] = {}
    hist_map: dict[str, list[dict[str, Any]]] = {}
    market_closes: list[float] = []
    vols_map: dict[str, list[float]] = {}
    price_meta: dict[str, Any] = {}
    # 新鲜度材料 (2026-09-13): 逐码**有效段末根真实 bar 日** → 按日计数, 供消费侧
    # ``market_data_sync.feed_freshness`` 判「行情覆盖到业务日没有」—— 引擎 B 此前
    # 完全缺这条判据 (2026-09-11 实证: 引擎 A 因陈旧拒写而引擎 B 仍评 4176 只)。
    # 取数走 ``load_price_series_meta`` (与 ``load_price_series`` 同一实现
    # ``_load_series_impl``, 不多发请求); ``last_date`` = 该码有效段末根真实 bar 日
    # (fill_data=False, 不与批次并集日历对齐 —— 按日历对齐会让「陈旧」读不出来)。
    feed_day_counts: dict[str, int] = {}
    if sym_by_code:
        syms = list(sym_by_code.values())
        price_meta = load_price_series_meta(syms, as_of=biz_date)
        closes_map = {c: (v.get("closes") or []) for c, v in price_meta.items()}
        for _meta in price_meta.values():
            _d = str(_meta.get("last_date") or "")
            if _d:
                feed_day_counts[_d] = feed_day_counts.get(_d, 0) + 1
        vols_map = volume_loader(syms, as_of=biz_date)
        hist_map = financial_loader(syms, as_of=biz_date)
        try:
            idx_meta = load_price_series_meta(["000300.SH"], as_of=biz_date).get("000300") or {}
            if not require_current_price or idx_meta.get("last_date") == biz_date.strftime(
                "%Y%m%d"
            ):
                market_closes = idx_meta.get("closes") or []
        except Exception:
            market_closes = []

    price_freshness: dict[str, dict[str, Any]] = {}
    if require_current_price:
        from collections import Counter

        from my_trader_pkg.intel.market_data.provider import CANONICAL_HISTORY_SOURCE_KIND
        from my_trader_pkg.intel.market_data.stock_freshness import current_stock_price_evidence

        source = (
            data_source.stock_price_source
            if data_source is not None
            else {"mode": "sdk_local_history", "source_kind": CANONICAL_HISTORY_SOURCE_KIND}
        )
        price_freshness = current_stock_price_evidence(
            universe_codes, price_meta, decision_day=biz_date, source=source
        )
        current = {code for code, item in price_freshness.items() if item["missing_reason"] is None}
        closes_map = {code: values for code, values in closes_map.items() if code in current}
        vols_map = {code: values for code, values in vols_map.items() if code in current}
        feed_day_counts = dict(
            Counter(
                item["last_bar_day"].replace("-", "")
                for item in price_freshness.values()
                if item["missing_reason"] in (None, "stale_price_bar")
            )
        )

    evidence_idx = catalyst_evidence_index(cfg, st, candidate_codes, biz_date)
    ctx = build_theme_context(st, as_of=biz_date)
    # 龙虎榜机构专用净买 (万元, 榜单级; 一次读取全码再按码取用, 避免逐票扫全表):
    # 单一来源 —— 原 ``mtf.lhb_inst_net_buy`` 探测席位表 (lhb_seats/lhb), 生产中
    # 该表不存在 → 恒 None (生产实证: ms_scores.dim_flow 全 NULL, payload
    # missing=["flow"]), 故此处不再调用, 也不保留第二来源 (2026-09-11 审计)。
    lhb_inst_net_wan = _lhb_inst_net_wan_by_code(st, biz_date)

    mom20 = msf.momentum_pctiles(closes_map, 20)
    mom60 = msf.momentum_pctiles(closes_map, 60)
    rps120 = msf.rps_n(list(closes_map), closes_map, 120)
    rps250 = msf.rps_n(list(closes_map), closes_map, 250)

    # 题材发酵五态 (MSAS SPEC §6.4 / §14-5 前置；2026-09-12 (b) 直通裁决):
    # 当日/前日 ms_board_series 涨停生态 × 成员等权动量 → 五态, 唯一权威在
    # intel/theme_stage.py (本处只读)。生态缺数据 → 空 dict → 传 None (诚实降级,
    # 禁把「取不到」当冰点把节奏维静默打到 0.1)。
    stage_by_theme = stage_map_for_batch(
        cfg=cfg,
        st=st,
        biz_date=biz_date,
        themes_of=ctx["themes_of"],
        closes_map=closes_map,
        # 本批 1d 自算涨停行 (引擎 A 传入) 作为第三兜底源: ms 日批在落
        # ms_board_series 之前就要判五态, zt_pool 缺采时两库源皆空 —— 但本批
        # 已算出涨停行, 不能当「缺数据」把全题材打成 None (2026-11-30 实证)。
        today_limit_rows=board_counts,
    )
    # 题材拥挤度 (score_rhythm 的 crowding 子因子): 成员成交额代理占比的**当日题材间
    # 横截面分位** (0-100, 越高越拥挤); 时序分位待 250 日基线积累后替换 (口径登记于
    # theme_stage.theme_amount_share_pct 文档)。
    crowd_by_theme = theme_amount_share_pct(
        closes_map, vols_map, members_by_theme(ctx["themes_of"])
    )

    # PE_TTM 行业中枢 (§6.3, 2026-09-11 P4 接线): 全可投域 TTM PE (滚动四季,
    # 裁决口径) 按 SW1 申万一级行业分组取中位数 —— 行业映射批内实取 (低频静态
    # 数据即 PIT), 取数失败整体降级 (诚实空, 候选 factors.industry_pe_median=None).
    stamp = biz_date.strftime("%Y%m%d")
    pe_by_code: dict[str, float | None] = {}
    for code in universe_codes:
        closes_u = closes_map.get(code) or []
        eps_ttm = pet.ttm_eps_asof(hist_map.get(code) or [], stamp)
        if closes_u and eps_ttm is not None and eps_ttm > 0 and closes_u[-1] > 0:
            pe_by_code[code] = round(closes_u[-1] / eps_ttm, 4)
        else:
            pe_by_code[code] = None
    try:
        industry_map = (
            data_source.load_sw1_industry_map(universe_codes)
            if data_source is not None
            else pet.load_sw1_industry_map(universe_codes)
        )
        industry_pe = pet.industry_pe_medians(pe_by_code, industry_map)
    except Exception as e:
        logger.warning("SW1 行业中枢装载失败 (整体降级): %s", str(e)[:120])
        industry_map, industry_pe = {}, {}
    # 2026-11-30 P2 缺口②: 空表(取数失败/无板块)必须显式声明, 不能只让
    # industry_pe_median=None —— 否则「SW1 缺失」与「个股无 PE」在产物中不可区分。
    industry_map_ctx = pet.sw1_industry_status(industry_map, universe_codes)

    packs: dict[str, Any] = {}
    for code in candidate_codes:
        closes = closes_map.get(code) or []
        vols = vols_map.get(code) or []
        rows = hist_map.get(code) or []
        fin = mtf.financial_factors(rows)
        ann_date = mtf.latest_ann_date(rows)
        # as_of 必须传业务日: pead_proxy 无 bar_dates 时按 as_of 从序列末尾回数
        # (缺省 today 会让回填/跨日跑的回数基准落在错误日; 2026-09-12 审计)。
        pead = mtf.pead_proxy(closes, ann_date, market_closes=market_closes or None, as_of=biz_date)
        # flow 子因子输入: 龙虎榜机构专用净买 (万元). 缺席/字段缺失/冲突 → None
        # (诚实降级, score_flow 按可用子因子重归, 不记 0 也不编造)。
        lhb = lhb_inst_net_wan.get(code)
        ma_bull = msf.ma_bull_4(closes)
        dd_52w = msf.dd_52w_pct(closes)
        vr = msf.volume_ratio(vols)
        tier_pos = ctx["tier_of"].get(code)
        theme_id = ctx["theme_of"].get(code)
        theme_level = ctx["level_of"].get(theme_id or "", "") or None
        bc = (board_counts or {}).get(code)
        rc = (resonance or {}).get(code)
        forced = (forced_path or {}).get(code)
        if forced:
            path_type = forced
        elif board_counts is not None:
            path_type = type_path_from_signals(
                current_board_count=bc or 0,
                recent_limit_days=0,
                recent_5d_limit_driven=False,
                active_theme=theme_id is not None,
                ma_bull=ma_bull is True,
                rps120=rps120.get(code),
                dd_52w=dd_52w,
            )
        else:
            path_type = "trend_surge"
        dims: dict[str, float | None] = {
            "momentum": score_momentum(
                mom20.get(code) if code in mom20 else mom60.get(code),
                rps120.get(code),
                rps250.get(code),
                dd_52w,
                ma_bull,
                vr,
            ),
            "identity": score_identity(
                board_count=bc, first_seal_order=None, resonance_count=rc, theme_level=theme_level
            ),
            "rhythm": score_rhythm(
                theme_stage=stage_by_theme.get(theme_id) if theme_id else None,
                tier_position=tier_pos,
                theme_crowding_pct=crowd_by_theme.get(theme_id) if theme_id else None,
            ),
            "catalyst": score_catalyst(
                evidence_idx.get(code) or None, baseline=float(cfg.ms_catalyst_baseline)
            ),
            "flow": score_flow(lhb, None, None),
        }
        # 取数面判别信号 (权威 pool_write_retract_guard.md §3: 取数失败必须与「当日
        # 确实无数据」可判别, 禁与正常空结果同形): pack 键恒写 (下游按 code 取包),
        # 失败形态由**值**承载 —— 路由失败 = ``no_symbol`` (请求发不出), 已请求但
        # 价量序列为空 = ``no_price``。消费方 = ``pack_coverage_gate`` (引擎 A/B 同一
        # 实现)。**键位在 pack 顶层而非 factors 内**: ``factors`` 会被原样写进
        # ms_scores.payload, 顶层戳不污染落盘载荷与 payload_hash。
        data_state = (
            DATA_STATE_OK
            if (price_meta.get(code) or {}).get("closes")
            else (DATA_STATE_NO_PRICE if code in sym_by_code else DATA_STATE_NO_SYMBOL)
        )
        packs[code] = {
            "dims": dims,
            "path_type": path_type,
            "data_state": data_state,
            "factors": {
                "mom20": mom20.get(code),
                "mom60": mom60.get(code),
                "rps120": rps120.get(code),
                "rps250": rps250.get(code),
                "dd_52w_pct": dd_52w,
                "ma_bull": ma_bull,
                "volume_ratio": vr,
                "pead": pead,
                "np_accel": fin.get("np_accel"),
                "eps": fin.get("eps"),
                # 商誉/净资产 (lt.factors.financial_factors 的 goodwill_ratio, 商誉
                # 减值排雷闸 ④ 消费键: packs[code]["factors"]["goodwill_ratio"]);
                # 财务行缺 goodwill/total_equity → 如实 None (不编造)
                "goodwill_ratio": fin.get("goodwill_ratio"),
                "eps_ttm": pet.ttm_eps_asof(rows, stamp),
                "industry": industry_map.get(code),
                "industry_pe_median": (
                    industry_pe.get(industry_map.get(code) or "")
                    if industry_map.get(code)
                    else None
                ),
                "lhb_inst_net_wan": lhb,
                "board_count": bc,
                "resonance": rc,
                "theme_id": theme_id,
                "tier_position": tier_pos,
                "theme_level": theme_level,
                "catalyst_evidence": evidence_idx.get(code) or {},
                "price": closes[-1] if closes else None,
            },
        }
    result = {
        "packs": packs,
        "env": {},
        "feed_day_counts": feed_day_counts,
        "industry_map": industry_map_ctx,
    }
    if require_current_price:
        result["price_freshness"] = price_freshness
        result["trend_price_history"] = {
            code: {"bar_dates": meta.get("bar_dates"), "closes": meta.get("closes")}
            for code, meta in price_meta.items()
        }
    return result


# ---------------------------------------------------------------------------
# 引擎 B 兼容再导出 (2026-09-12 大文件拆分: 权威实现已迁至 ms.trend_engine)
# ---------------------------------------------------------------------------

# 公共 API 保持: run_ms_trend 拆分前在 ms.catalyst, 消费方与审计回归用例不迁移即
# 续用 (同一函数对象, 非双实现). F401 已全局豁免 (与 lt.pit_series 的桥再导出
# 同口径). trend_engine 对本模块的引用全为函数内懒导入 (无模块级边), 故此处顶层
# import 在「先 catalyst / 先 trend_engine」两种导入顺序下均安全.
from my_trader_pkg.intel.ms.trend_engine import run_ms_trend
from my_trader_pkg.market.trading_session import previous_trading_day


def refresh_ms_signals(cfg: Any, st: Any, biz_date: Any, file_source: Any) -> int:
    """重算并落盘当日 ms 四型信号 (从 pools 下沉); 失败不阻断日批."""
    signals: list[Any] = []
    try:
        signals = (
            compute_ms_signals(cfg, st, biz_date, data_source=file_source)
            if file_source is not None
            else compute_ms_signals(cfg, st, biz_date)
        )
        st.mt_signals_replace(biz_date, list(SIGNAL_TYPES), signals)
    except Exception as e:
        logger.warning("ms 启动信号计算/落库失败 (不阻断日批): %s", str(e)[:120])
        signals = []
    return len(signals)
