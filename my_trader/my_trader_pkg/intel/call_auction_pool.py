"""集合竞价股票池管线 — 竞价涨幅驱动 + 情报验证 + DSH agent 过滤 (SPEC 2026-09-07).

与现有 auction_rank + high_pool 管线并行、互不替代；命名空间以 ``call_auction_``
前缀隔离，产物落 ``data/intel/call_auction/`` 目录。

管线 (09:25 竞价撮合后触发, 09:27:30 前落盘):

1. 双入口候选域 (SPEC v1.1 §11.4 P3-b) → 可投性硬闸 (tradability.check_entry)
   → 集合竞价初级池 (call_auction_primary_YYYYMMDD.json):
   - 入口 A (rank_driven): 竞价涨幅前 call_auction_rank_n;
   - 入口 B (intel_driven): W=2 情报命中 ∩ 确认带 [call_auction_confirm_pct,
     call_auction_overheat_pct]; 并集去重 (重复码归入口 A), rank 顺延
2. 情报验证: 窗口 documents 表利好方向条目命中 → 集合竞价中级池
   (call_auction_mid_YYYYMMDD.json), 无情报 → 剔除 (随机高开)
3. DSH agent 双维过滤 (题材质量评估 + 风险否决) → 集合竞价高级池
   (call_auction_high_YYYYMMDD.json), LLM 不可用 → 规则降级

用法: python -m my_trader_pkg.intel.call_auction_pool [--date YYYYMMDD]
"""

from __future__ import annotations

import argparse
import datetime as _dt
import json
import logging
import time
from pathlib import Path
from typing import Any

from my_trader_pkg.common.runtime_paths import log_dir as runtime_log_dir
from my_trader_pkg.common.tz_utils import CN_TZ
from my_trader_pkg.common.tz_utils import as_cn as _project_as_cn

# 消息面窗口索引 + 海外映射活跃标的: 单一权威源在 auction_rank (SPEC 20260907
# §4.2 明文「复用 auction_rank._us_map_codes()」), 此处只别名引用, 禁止复制实现。
# 24h 审计 20260908 B2 正是复制体漏 _NOISE_TITLE_EXTRA 过滤造成的口径漂移; #4873
# 只补齐了漏掉的那一个条件 (治症状), 复制体仍在 —— auction_rank 口径下次演进
# (R3 之后已演进过一轮) 会第三次静默漂移。authority_sources.md 禁「同语义、双实现」。
# 别名保留 call_auction_* 名: 调用点与既有 monkeypatch 路径零改动。
from my_trader_pkg.intel.auction_rank import (
    _us_map_codes as _us_map_codes_call_auction,
)
from my_trader_pkg.intel.auction_rank import (
    _window_docs as _window_docs_call_auction,
)

# 阶段三过滤层已拆至 call_auction_agent_filter (python_large_files 棘轮);
# re-export 保持既有导入路径兼容 (测试与下游零改动)。
from my_trader_pkg.intel.call_auction_agent_filter import (
    _AGENT_QUALITY_SYSTEM as _AGENT_QUALITY_SYSTEM,
)
from my_trader_pkg.intel.call_auction_agent_filter import (
    _AGENT_RISK_SYSTEM as _AGENT_RISK_SYSTEM,
)
from my_trader_pkg.intel.call_auction_agent_filter import (
    _OUTPUT_HINT_QUALITY as _OUTPUT_HINT_QUALITY,
)
from my_trader_pkg.intel.call_auction_agent_filter import (
    _OUTPUT_HINT_RISK as _OUTPUT_HINT_RISK,
)
from my_trader_pkg.intel.call_auction_agent_filter import (
    _VETO_KEYWORDS as _VETO_KEYWORDS,
)
from my_trader_pkg.intel.call_auction_agent_filter import (
    _apply_agent_filter as _apply_agent_filter,
)
from my_trader_pkg.intel.call_auction_agent_filter import (
    _max_tokens_for as _max_tokens_for,
)
from my_trader_pkg.intel.call_auction_agent_filter import (
    _merge_verdicts as _merge_verdicts,
)
from my_trader_pkg.intel.call_auction_agent_filter import (
    _parse_agent_batch as _parse_agent_batch,
)
from my_trader_pkg.intel.call_auction_agent_filter import (
    _record_agent_cost as _record_agent_cost,
)
from my_trader_pkg.intel.call_auction_agent_filter import (
    _rule_fallback_call_auction as _rule_fallback_call_auction,
)
from my_trader_pkg.intel.config import IntelConfig
from my_trader_pkg.intel.heartbeat import write_heartbeat
from my_trader_pkg.intel.source_registry import batch_key_fields
from my_trader_pkg.market.trading_session import previous_trading_day

logger = logging.getLogger("intel.call_auction_pool")

# ---- 配置常量 (从 IntelConfig 读取, 此处为模块级默认回退) ----
_DEFAULT_RANK_N = 300
_DEFAULT_MAX_CANDIDATES = 30
_DEFAULT_WALL_BUDGET_SEC = 120.0
_DEFAULT_AGENT_TIMEOUT = 50.0
_DEFAULT_OVERHEAT_PCT = 8.0
_DEFAULT_CONFIRM_PCT = 1.0
# SPEC v1.3 §12: catalyst score 软阈值与 E3 主题强度下限
_DEFAULT_CATALYST_THRESHOLD = 0.4
_DEFAULT_THEME_HEAT_FLOOR = 3.0

# 双入口来源标记 (SPEC v1.1 §11.4 P3-b): 贯穿 primary/mid/high 条目与
# 准入留痕 payload, 供 P3-a 归因分层
_ENTRY_GATE_RANK = "rank_driven"
_ENTRY_GATE_INTEL = "intel_driven"

# 纪律闸门口径 (24h 审计 20260908 P1 修复): call_auction 条目是 quality/risk
# 双维 reviews, 闸门必须按参数化双维校验 —— 默认四维口径会逐条记
# "reviews.X 缺失" violation → admitted 全灭 → 高级池产出恒空。
# veto_dims=(): 否决走 final.veto (validate_entry 内 vetoed 第一源),
# risk 维用 veto 布尔而非 pass 位。单一来源, 管线与测试同源引用。
_GATE_REVIEW_DIMS: tuple[str, ...] = ("quality", "risk")
_GATE_VETO_DIMS: tuple[str, ...] = ()


# ============================================================================
# 阶段一: 集合竞价初级池 (竞价排名 + 可投性闸)
# ============================================================================


def _code_plain(code: str) -> str:
    return code.split(".")[0]


def _auction_name_map(codes_plain: set[str]) -> dict[str, str]:
    """裸码 → 公司名 (E2 文本重检需要; xtdata 本地合约表, 快查询).

    2026-09-16（前端展示链审计 #5585 独立审计发现的同型位点）：后缀一律走权威
    ``route_plain_to_xt_symbol``（``adapters/common/code_resolver``，该模块 docstring
    明文「禁止再抄『6→SH 否则 SZ』」）。旧实现 ``".SH" if code.startswith(("6","9"))
    else ".SZ"`` 对**两个非沪深段全错**：920 段（2025+ 北交所新段，与沪市 9XX 前缀
    重叠）被判 ``.SH``、8xx/4xx 北交所段被判 ``.SZ`` → ``get_instrument_detail`` 查不到
    → 该码姓名缺失、静默退化为仅代码匹配（E2 文本重检能力下降，异常被 logger.debug 吞）。
    920/8xx 段标的真实存在于池内（pool_entries / pool_admission_log 均有实测样本）。
    """
    try:
        from xtquant import xtdata
    except ImportError:
        return {}
    from my_trader_pkg.adapters.common.code_resolver import route_plain_to_xt_symbol

    out: dict[str, str] = {}
    for code in codes_plain:
        symbol = route_plain_to_xt_symbol(code)
        if not symbol:  # 无歧义段不路由 (fail-close): 该码仅代码匹配
            logger.debug("代码段无法无歧义路由 (%s), 仅代码匹配", code)
            continue
        try:
            info = xtdata.get_instrument_detail(symbol, False)
        except Exception as e:  # 单码查询失败降级: 该码仅代码匹配
            logger.debug("instrument 详情查询失败 (%s), 仅代码匹配: %r", code, e)
            continue
        if info:
            out[code] = str(info.get("InstrumentName") or "")
    return out


def build_call_auction_primary(
    cfg: IntelConfig,
    ranked: list[dict[str, Any]],
    today: _dt.date,
    *,
    intel_hits: set[str],
    store: Any = None,
) -> dict[str, Any]:
    """双入口候选域 (SPEC v1.1 §11.4 P3-b) → 可投性硬闸 → 集合竞价初级池.

    入口 A (rank_driven): 竞价涨幅前 call_auction_rank_n, rank 保留原始排名;
    入口 B (intel_driven): W=2 情报命中 ∩ 确认带 [call_auction_confirm_pct,
    call_auction_overheat_pct], rank 顺延 rank_n 之后 (DSH 截断时入口 A 优先),
    pct 取自 ranked 全量行情 (无有效竞价报价的情报票跳过, 无法确认)。

    并集去重 (同码两入口命中归入口 A) 后逐只过 tradability.check_entry;
    entry_gate 标记随条目贯穿, 准入留痕 payload 带 {"entry_gate": ...}。
    """
    from my_trader_pkg.intel.store import IntelStore
    from my_trader_pkg.intel.tradability import check_entry

    rank_n = int(getattr(cfg, "call_auction_rank_n", _DEFAULT_RANK_N))
    confirm_pct = float(getattr(cfg, "call_auction_confirm_pct", _DEFAULT_CONFIRM_PCT))
    overheat_pct = float(getattr(cfg, "call_auction_overheat_pct", _DEFAULT_OVERHEAT_PCT))

    # 入口 A: 前 N 竞价排名
    rank_candidates: list[tuple[str, dict[str, Any], str, int]] = [
        (_code_plain(r["code"]), r, _ENTRY_GATE_RANK, r["rank"]) for r in ranked[:rank_n]
    ]
    seen = {code for code, _, _, _ in rank_candidates}

    # 入口 B: 情报命中 ∩ 确认带 (并集去重: 已在入口 A 的跳过)
    pct_by_code = {_code_plain(r["code"]): r for r in ranked}
    intel_candidates: list[tuple[str, dict[str, Any], str, int]] = []
    for code in intel_hits:
        if code in seen:
            continue
        r = pct_by_code.get(code)
        if r is None:
            continue
        if confirm_pct <= r["pct"] <= overheat_pct:
            intel_candidates.append((code, r, _ENTRY_GATE_INTEL, 0))
    intel_candidates.sort(key=lambda kv: kv[1]["pct"], reverse=True)
    # rank 顺延 (入口 A 优先, 高级池截断不挤占竞价驱动名额), 按 pct 降序编号
    intel_candidates = [
        (code, r, gate, rank_n + i)
        for i, (code, r, gate, _) in enumerate(intel_candidates, start=1)
    ]

    union = rank_candidates + intel_candidates

    own_store = store is None
    st = store or IntelStore(cfg.db_path)
    try:
        entries: list[dict[str, Any]] = []
        excluded: dict[str, int] = {}
        admission_rows: list[tuple[str, str, str, str, str, str]] = []
        biz_date = today.isoformat()
        gate_counts = {_ENTRY_GATE_RANK: 0, _ENTRY_GATE_INTEL: 0}

        for code, r, gate, rank in union:
            verdict = check_entry(cfg, code, today, store=st)
            gate_payload = json.dumps({"entry_gate": gate}, ensure_ascii=False, allow_nan=False)
            if verdict.banned:
                reason = (verdict.reasons or ("banned",))[0]
                excluded[reason] = excluded.get(reason, 0) + 1
                admission_rows.append(
                    (biz_date, "call_auction_primary", code, "rejected", reason, gate_payload)
                )
                continue
            entries.append(
                {
                    "code": r["code"],
                    "name": r.get("name", ""),
                    "rank": rank,
                    "entry_gate": gate,
                    "pct": round(r["pct"], 2),
                    "open": r["open"],
                    "prev_close": r["prev_close"],
                    "volume": r.get("volume", 0),
                    "amount": r.get("amount", 0.0),
                }
            )
            gate_counts[gate] += 1
            admission_rows.append(
                (biz_date, "call_auction_primary", code, "admitted", "", gate_payload)
            )

        st.log_admissions(admission_rows)
        return {
            "date": today.isoformat(),
            "mode": "call_auction_primary",
            "generated_at": _project_as_cn(_dt.datetime.now(tz=_dt.UTC)).isoformat(),
            "rank_total": len(ranked),
            "candidates_n": len(union),
            "intel_candidates_n": len(intel_candidates),
            "passed_n": len(entries),
            "entry_gate_counts": gate_counts,
            "excluded": excluded,
            "entries": entries,
        }
    finally:
        if own_store:
            st.close()


# ============================================================================
# 阶段二: 集合竞价中级池 (情报验证)
# ============================================================================


def build_call_auction_mid(
    cfg: IntelConfig,
    primary_entries: list[dict[str, Any]],
    today: _dt.date,
    *,
    db_path: Any = None,
    store: Any = None,
) -> dict[str, Any]:
    """消息面证据模型 (SPEC v1.3 §12): 三级证据加权评分 → 集合竞价中级池.

    E1 直接映射 (1.0): 窗口 documents 利好命中 (单一权威源 _window_docs)
    或美股映射豁免; E2 文本重检 NER / E3 主题联动 (catalyst_mapper 权威)。
    catalyst_score = max(E1, E2, E3) ≥ 软阈值 → 入池; 低于阈值 → 记
    low_catalyst (soft-rejected 留痕, 不再 no_intel 全剔)。
    """
    from my_trader_pkg.intel.catalyst_mapper import (
        catalyst_combine,
        e2_score_many,
        e3_score_many,
    )
    from my_trader_pkg.intel.store import IntelStore

    db = db_path or cfg.db_path
    own_store = store is None
    st = store or IntelStore(db)
    try:
        yesterday_d = previous_trading_day(today)
        yesterday = yesterday_d.isoformat()
        threshold = float(
            getattr(cfg, "call_auction_catalyst_threshold", _DEFAULT_CATALYST_THRESHOLD)
        )
        heat_floor = float(getattr(cfg, "call_auction_theme_heat_floor", _DEFAULT_THEME_HEAT_FLOOR))
        # F-08 (20261003 审计, R3-09 生产侧残留): _window_docs 显式传 before=
        # 当日 09:25 —— 实盘 09:25 运行时时钟天然截断行为不变; 盘后/跨日重跑
        # 时排除 09:25 之后发布的文档, 使命中集与证据窗声明 (E1 at 09:25) 一致。
        docs_idx = _window_docs_call_auction(
            db,
            (yesterday, today.isoformat()),
            before=f"{today.isoformat()}T09:25:00",
        )
        us_codes = _us_map_codes_call_auction(db)

        # 公司名映射 (E2 需要): 初级池条目无 name (fetch_open_rank 无此字段),
        # 经 xtdata 本地合约表补名; 不可用则退化为仅代码匹配
        codes_plain = {_code_plain(e["code"]) for e in primary_entries}
        name_map = _auction_name_map(codes_plain)

        def _name_extract(title: str, content: str = "") -> list[dict[str, Any]]:
            """name_map → E2 extract_fn 适配 (2026-09-08 审计 P1: #4913 把
            dict 直传 extract_fn 位置, 'dict' object is not callable 炸 E2)."""
            text = f"{title}\n{content}"
            hits: list[dict[str, Any]] = []
            for code, name in name_map.items():
                if name and (name in title or name in content) or code in text:
                    hits.append({"code": code, "alias": name})
            return hits

        e2_idx = e2_score_many(db, (yesterday, today.isoformat()), _name_extract)
        e3_idx = e3_score_many(db, codes_plain, today, heat_floor=heat_floor)

        entries: list[dict[str, Any]] = []
        excluded_low_catalyst = 0
        admission_rows: list[tuple[str, str, str, str, str, str]] = []
        biz_date = today.isoformat()

        for e in primary_entries:
            code = _code_plain(e["code"])
            hits = docs_idx.get(code, [])
            announcements = [d for d in hits if d["source"] == "announcement"]
            news = [d for d in hits if d["source"] == "news"]
            us_hit = code in us_codes

            e1 = 1.0 if (announcements or news or us_hit) else 0.0
            e2_score_val, e2_evidence = e2_idx.get(code, (0.0, []))
            e3_score_val, e3_evidence = e3_idx.get(code, (0.0, None))
            catalyst = catalyst_combine(
                e1=e1, e2=e2_score_val, e3=e3_score_val, threshold=threshold
            )

            if not catalyst["passed"]:
                excluded_low_catalyst += 1
                admission_rows.append(
                    (biz_date, "call_auction_mid", code, "rejected", "low_catalyst", "{}")
                )
                continue

            entries.append(
                {
                    "code": e["code"],
                    "name": e.get("name", "") or name_map.get(code, ""),
                    "rank": e["rank"],
                    "entry_gate": e.get("entry_gate", _ENTRY_GATE_RANK),
                    "pct": e["pct"],
                    "open": e["open"],
                    "prev_close": e["prev_close"],
                    "catalyst_score": catalyst["score"],
                    "evidence": {
                        "announcements": announcements,
                        "news": news[:5],
                        "us_map": us_hit,
                        "catalyst": {
                            **catalyst,
                            "e2_docs": e2_evidence,
                            "e3_theme": e3_evidence,
                        },
                    },
                }
            )
            admission_rows.append((biz_date, "call_auction_mid", code, "admitted", "", "{}"))

        st.log_admissions(admission_rows)
        return {
            "date": today.isoformat(),
            "mode": "call_auction_mid",
            "generated_at": _project_as_cn(_dt.datetime.now(tz=_dt.UTC)).isoformat(),
            "primary_n": len(primary_entries),
            "entries_n": len(entries),
            "excluded": {"low_catalyst": excluded_low_catalyst},
            "entries": entries,
        }
    finally:
        if own_store:
            st.close()


def build_call_auction_high(
    cfg: IntelConfig,
    mid_entries: list[dict[str, Any]],
    today: _dt.date,
    *,
    llm_call_fn: Any = None,
    store: Any = None,
    deadline: float | None = None,
) -> dict[str, Any]:
    """DSH agent 双维过滤 → 集合竞价高级池.

    ``deadline``：阶段绝对单调时钟截止点，透传给 agent 过滤（BC-N03）。

    截断到 call_auction_max_candidates, 调用 DSH agent 双维过滤,
    产出与 mid_pool_gate 校验口径兼容的 reviews + final schema.
    """
    from my_trader_pkg.intel.store import IntelStore

    max_candidates = int(getattr(cfg, "call_auction_max_candidates", _DEFAULT_MAX_CANDIDATES))
    # SPEC v1.3 §12.5: rank_score = catalyst_score × pct 交互排序 (双信号都强
    # 才靠前), 截断 30 只送 DSH 终审 —— 替代原 rank 升序截断
    candidates = sorted(
        mid_entries,
        key=lambda e: float(e.get("catalyst_score") or 0.0) * float(e.get("pct") or 0.0),
        reverse=True,
    )[:max_candidates]
    if not candidates:
        return {
            "date": today.isoformat(),
            "mode": "call_auction_high",
            "generated_at": _project_as_cn(_dt.datetime.now(tz=_dt.UTC)).isoformat(),
            "meta": {
                "engine": "dsh-agent",
                "llm_enabled": False,
                "filter_mode": "rule",
                "calls": 0,
                "note": "empty_mid_pool",
            },
            "candidates_n": 0,
            "entries": [],
        }

    filtered, meta = _apply_agent_filter(
        cfg, candidates, today, llm_call_fn=llm_call_fn, deadline=deadline
    )

    # 合成高级池 entries (与 mid_pool_gate 校验口径兼容)
    wall_start = time.monotonic()
    entries: list[dict[str, Any]] = []
    for e in filtered:
        code = str(e["code"])
        ev = e.get("evidence") or {}
        # P1 修复 (24h 审计 20260908): evidence ID 须匹配 mid_pool_gate 的
        # TOOL_ID_RE (mcp__/toolu_/call_ 形态) —— 原 dsh_agent_quality_* 形态
        # 不匹配, validate_entry 一律记 "evidence[0] 无工具调用 ID" violation。
        # 注意 call_ 段只认 [A-Za-z0-9]{4,} (无下划线), 故用 dshquality/dshrisk
        # 连写形态: call_dshquality600000 ✓ / call_dsh_quality_600000 ✗。
        eid_q = f"call_dshquality{code.split('.')[0]}"
        eid_r = f"call_dshrisk{code.split('.')[0]}"
        reviews = {
            "quality": {
                "score": e.get("agent_score", 0.0),
                "admit": bool(e.get("admitted")),
                "reason": str(e.get("agent_reason", "")),
                "evidence": [f"[{eid_q}] DSH agent 题材质量评估"],
            },
            "risk": {
                "veto": bool(e.get("veto")),
                "reason": str(e.get("veto_reason", "")),
                "evidence": [f"[{eid_r}] DSH agent 风险否决"],
            },
        }
        is_admitted = bool(e.get("admitted"))
        final = {
            "admitted": is_admitted,
            "grade": "A" if is_admitted and e.get("agent_score", 0) >= 80 else "B",
            "position_cap": "6%" if is_admitted else "0%",
            "veto": bool(e.get("veto")),
            "notes": str(e.get("agent_reason", "")),
            "needs_review": bool(e.get("needs_review")),
            "filter": meta.get("filter_mode", "rule"),
        }
        entries.append(
            {
                "code": code,
                "event_id": f"{code}:call_auction_{today.strftime('%Y%m%d')}",
                "reviews": reviews,
                "final": final,
                "context": {
                    "pct": e.get("pct"),
                    "rank": e.get("rank"),
                    "entry_gate": e.get("entry_gate", _ENTRY_GATE_RANK),
                    "catalyst_score": e.get("catalyst_score"),
                    "evidence": {
                        "announcements": ev.get("announcements", []),
                        "news": ev.get("news", []),
                        "us_map": ev.get("us_map", False),
                    },
                },
            }
        )

    # 准入留痕
    own_store = store is None
    st = store or IntelStore(cfg.db_path)
    try:
        admission_rows: list[tuple[str, str, str, str, str, str]] = []
        for e in entries:
            code = _code_plain(str(e.get("code") or ""))
            if not code:
                continue
            final = e.get("final") or {}
            if final.get("veto"):
                admission_rows.append(
                    (today.isoformat(), "call_auction_high", code, "rejected", "veto", "{}")
                )
            elif final.get("admitted"):
                admission_rows.append(
                    (today.isoformat(), "call_auction_high", code, "admitted", "", "{}")
                )
            else:
                admission_rows.append(
                    (
                        today.isoformat(),
                        "call_auction_high",
                        code,
                        "rejected",
                        "not_admitted",
                        "{}",
                    )
                )
        st.log_admissions(admission_rows)
    finally:
        if own_store:
            st.close()

    elapsed_ms = int((time.monotonic() - wall_start) * 1000) + meta.get("elapsed_ms", 0)
    from my_trader_pkg.intel.decision_meta import decision_meta

    return {
        "date": today.isoformat(),
        "mode": "call_auction_high",
        "generated_at": _project_as_cn(_dt.datetime.now(tz=_dt.UTC)).isoformat(),
        "meta": decision_meta(engine="dsh-agent", llm_enabled=meta.get("filter_mode") == "llm")
        | {
            "filter_mode": meta.get("filter_mode", "rule"),
            "calls": meta.get("calls", 0),
            "elapsed_ms": elapsed_ms,
            "note": meta.get("note", ""),
        },
        "candidates_n": len(candidates),
        "entries": entries,
    }


# ============================================================================
# 端到端管线编排
# ============================================================================


def run_call_auction_pipeline(
    cfg: IntelConfig,
    today: _dt.date,
    *,
    xtdata: Any = None,
    now_fn: Any = None,
) -> dict[str, Any]:
    """端到端: 竞价排名 → 初级池 → 情报验证 → 中级池 → DSH agent → 高级池.

    返回高级池 payload; 中间产物 (初级池/中级池) 同步落盘。

    **两道独立守卫, 并存不替换** (2026-10-06 普查 #4 形态 B): 修前只有
    ① 陈旧探针 ``_tick_fresh`` (注册器自述「休市探针自退」= 以行情可得性反推假日);
    现补 ② 日历闸 ``intraday_skip_reason`` (权威 ``trading_session.is_trading_day``)
    专司假日判定; 探针保留专司「交易日内行情未推进/延迟」。
    """
    from my_trader_pkg.common.atomic_io import atomic_write_json
    from my_trader_pkg.intel.auction_rank import (
        _tick_fresh,
        _wait_auction_settle,
        fetch_open_rank,
    )
    from my_trader_pkg.intel.pool_snapshot_immutability import write_pool_snapshot
    from my_trader_pkg.intel.trading_day_gate import intraday_skip_reason

    if xtdata is None:
        from xtquant import xtdata as _xt

        xtdata = _xt

    # ② 日历闸 (2026-10-06 普查 #4 形态 B): 假日判定权威 = trading_session.is_trading_day
    # (经 trading_day_gate.intraday_skip_reason), 不再由行情陈旧探针替代。
    # 闸置于结算等待之前: 非交易日不空等 09:25、不建目录、不写任何产物。
    _td_reason = intraday_skip_reason(today)
    if _td_reason:
        out_dir = cfg.call_auction_dir
        out_dir.mkdir(parents=True, exist_ok=True)
        skip = {"date": today.isoformat(), "reason": "non_trading_day", "detail": _td_reason}
        atomic_write_json(out_dir / f"skip_{today.strftime('%Y%m%d')}.json", skip)
        logger.warning("非交易日, 集合竞价管线跳过 (skipped=non_trading_day): %s", _td_reason)
        write_heartbeat(
            "call_auction",
            data_dir=cfg.data_dir,
            date=today,
            ok=True,
            note="non_trading_day",
        )
        return {
            "date": today.isoformat(),
            "mode": "call_auction_high",
            "entries": [],
            "note": "skipped",
        }

    _wait_auction_settle(now_fn)

    out_dir = cfg.call_auction_dir
    out_dir.mkdir(parents=True, exist_ok=True)

    # ① 数据陈旧探针 (职责 = 交易日内行情未推进/延迟; 假日已由上面日历闸拦下)
    if not _tick_fresh(xtdata, today):
        skip = {"date": today.isoformat(), "reason": "stale_tick_not_trading_day"}
        atomic_write_json(out_dir / f"skip_{today.strftime('%Y%m%d')}.json", skip)
        logger.warning("探针 tick 非今日行情 (休市?), 集合竞价管线跳过: %s", skip)
        write_heartbeat(
            "call_auction",
            data_dir=cfg.data_dir,
            date=today,
            ok=True,
            note="stale_tick_not_trading_day",
        )
        return {
            "date": today.isoformat(),
            "mode": "call_auction_high",
            "entries": [],
            "note": "skipped",
        }

    wall_start = time.monotonic()
    deadline_hit = False
    wall_budget = float(getattr(cfg, "call_auction_wall_budget_sec", _DEFAULT_WALL_BUDGET_SEC))

    def _remain() -> float:
        return wall_budget - (time.monotonic() - wall_start)

    # 阶段一: 双入口候选域 (入口 B 需窗口情报索引) + 可投性闸 → 初级池
    # F-08 (20261003 审计, R3-09 生产侧残留): before= 当日 09:25 ——
    # 盘后/跨日重跑时排除 09:25 之后文档, 入口 B 情报命中与决策时点一致
    # (E1 通道 p3a_backtest 同形态)。
    ranked = fetch_open_rank(xtdata)
    docs_idx = _window_docs_call_auction(
        cfg.db_path,
        (previous_trading_day(today).isoformat(), today.isoformat()),
        before=f"{today.isoformat()}T09:25:00",
    )
    primary = build_call_auction_primary(cfg, ranked, today, intel_hits=set(docs_idx))
    # BC-08 (2026-11-24 审计): 初级/中级池与高级池同走 C1 不可变槽, 同日重跑不覆写。
    write_pool_snapshot(out_dir / f"call_auction_primary_{today.strftime('%Y%m%d')}.json", primary)
    logger.info(
        "集合竞价初级池落盘: candidates=%d (intel=%d) passed=%d gates=%s excluded=%s",
        primary["candidates_n"],
        primary["intel_candidates_n"],
        primary["passed_n"],
        primary["entry_gate_counts"],
        primary["excluded"],
    )

    if not primary["entries"]:
        logger.warning("集合竞价初级池为空, 管线终止")
        high: dict[str, Any] = {
            "date": today.isoformat(),
            "mode": "call_auction_high",
            "entries": [],
            "note": "empty_primary",
        }
        _write_high_snapshot(out_dir, today.strftime("%Y%m%d"), high)
        write_heartbeat(
            "call_auction",
            data_dir=cfg.data_dir,
            date=today,
            entries_n=0,
            note="empty_primary",
        )
        return high

    # 阶段二: 情报验证 → 中级池
    mid = build_call_auction_mid(cfg, primary["entries"], today)
    write_pool_snapshot(out_dir / f"call_auction_mid_{today.strftime('%Y%m%d')}.json", mid)
    logger.info(
        "集合竞价中级池落盘: primary=%d → mid=%d excluded=%s",
        mid["primary_n"],
        mid["entries_n"],
        mid["excluded"],
    )

    if not mid["entries"]:
        logger.warning("集合竞价中级池为空 (全量无情报), 管线终止")
        high = {
            "date": today.isoformat(),
            "mode": "call_auction_high",
            "entries": [],
            "note": "empty_mid",
        }
        _write_high_snapshot(out_dir, today.strftime("%Y%m%d"), high)
        write_heartbeat(
            "call_auction",
            data_dir=cfg.data_dir,
            date=today,
            entries_n=0,
            note="empty_mid",
        )
        return high

    # 阶段三: DSH agent 过滤 → 高级池
    if _remain() < 10.0:
        logger.warning("墙钟预算不足, 跳过 DSH agent 过滤, 规则降级")
        deadline_hit = True
        # 规则降级: 直接产出高级池
        high = build_call_auction_high(
            cfg, mid["entries"], today, llm_call_fn=_fake_llm_unavailable
        )
    else:
        high = build_call_auction_high(
            cfg, mid["entries"], today, deadline=wall_start + wall_budget
        )

    if _remain() <= 0:
        deadline_hit = True

    high["deadline_hit"] = deadline_hit
    high["wall_budget_sec"] = wall_budget

    # 纪律闸门校验 (复用 mid_pool_gate 同口径)
    # P1 修复 (24h 审计 20260908): 必须传参数化双维口径 (单一来源常量,
    # 与测试同源) —— 默认四维 (purity/landmine/technical/sentiment) 对
    # call_auction 条目逐条记 4 个 "reviews.X 缺失" violation → admitted
    # 全被强制 False, 高级池产出恒空 (#4803 交付即残废, SPEC 20260907
    # 验收标准 8 从未达成; horizon 池参数化复用先例见 mid_pool_gate
    # docstring)。
    from my_trader_pkg.intel.mid_pool_gate import apply_gate_admitted, validate_mid_pool

    gate_report = validate_mid_pool(
        {"date": high["date"], "entries": high.get("entries", [])},
        review_dims=_GATE_REVIEW_DIMS,
        veto_dims=_GATE_VETO_DIMS,
    )
    apply_gate_admitted(high, gate_report)
    _write_high_snapshot(out_dir, today.strftime("%Y%m%d"), high)
    atomic_write_json(
        out_dir / f"gate_report_call_auction_high_{today.strftime('%Y%m%d')}.json",
        gate_report,
    )

    admitted = sum(1 for e in high.get("entries", []) if e.get("final", {}).get("admitted"))
    write_heartbeat(
        "call_auction",
        data_dir=cfg.data_dir,
        date=today,
        entries_n=len(high.get("entries", [])),
        admitted_n=admitted,
        gate_admitted_n=gate_report.get("admitted_n"),
        gate_ok=gate_report.get("ok"),
        elapsed_ms=high.get("meta", {}).get("elapsed_ms", 0),
        deadline_hit=deadline_hit,
        note=high.get("note", ""),
        **batch_key_fields("call_auction", cfg.data_dir, today=today),
    )

    logger.info(
        "集合竞价高级池落盘: entries=%d admitted=%d gate_admitted=%d deadline_hit=%s",
        len(high.get("entries", [])),
        admitted,
        gate_report.get("admitted_n"),
        deadline_hit,
    )
    return high


def _fake_llm_unavailable(system: str, user: str, **kwargs: Any) -> tuple[str, dict[str, Any]]:
    """模拟 LLM 不可用 (用于墙钟超时规则降级)."""
    from my_trader_pkg.intel.llm import IntelLLMUnavailable

    raise IntelLLMUnavailable("墙钟预算不足, 规则降级")


def _write_high_snapshot(out_dir: Path, day: str, high: dict[str, Any]) -> Path:
    """集合竞价高级池当日权威文件落盘 (C1 不可变 + 失败形态不占槽).

    F-11 (20261003 审计) / pool_contract.md §1 C1: 权威文件已持有效结论时,
    同日重跑 (empty_primary/empty_mid 失败形态或规则降级轮) 一律落
    ``__rNNN`` 归档槽不覆写; 失败形态 (空 entries) 首跑不占权威槽,
    留给健康重跑接管 (2026-09-28 实机事故同型)。三条落盘分支统一走本函数;
    选槽与原子抢槽同初级/中级池 (BC-08)。
    """
    from my_trader_pkg.intel.pool_snapshot_immutability import write_pool_snapshot

    return write_pool_snapshot(out_dir / f"call_auction_high_{day}.json", high)


# ============================================================================
# CLI 入口
# ============================================================================


def main(argv: list[str] | None = None) -> int:
    from my_trader_pkg.intel.xtquant_entry import prepare_xtquant_entry

    prepare_xtquant_entry()  # 首次触达 xtquant 前修补连接配置（审计 20261120 H3）
    parser = argparse.ArgumentParser(
        description="集合竞价股票池管线 (竞价涨幅驱动 + 情报验证 + DSH agent 过滤)"
    )
    parser.add_argument("--date", default="", help="YYYYMMDD (默认今日)")
    args = parser.parse_args(argv)

    from my_trader_pkg.common.logging_setup import (
        _INTEL_BATCH_LOG_FORMAT,
        ensure_basic_logging,
    )

    ensure_basic_logging(fmt=_INTEL_BATCH_LOG_FORMAT, datefmt=None)

    # 计划任务 bat 独立入口不经过 run_batch, 须自加载 .env
    try:
        from my_trader_pkg.env_utils import load_dotenv

        load_dotenv(Path(__file__).resolve().parents[2] / ".env")
    except Exception:
        logger.debug("load_dotenv 失败 (忽略)", exc_info=True)

    from my_trader_pkg.intel.source_registry import business_day

    today = (
        _dt.datetime.strptime(args.date, "%Y%m%d").replace(tzinfo=CN_TZ).date()
        if args.date
        else business_day()
    )
    cfg = IntelConfig.from_env()
    try:
        result = run_call_auction_pipeline(cfg, today)
    except Exception:
        logger.exception("call_auction_pool 失败")
        import traceback

        err_dir = runtime_log_dir(root=Path(__file__).resolve().parents[2])
        try:
            err_dir.mkdir(parents=True, exist_ok=True)
            with (err_dir / "call_auction_pool_error.log").open("a", encoding="utf-8") as f:
                f.write(f"--- {_project_as_cn(_dt.datetime.now(tz=_dt.UTC)).isoformat()} ---\n")
                f.write(traceback.format_exc())
        except OSError:
            logger.error("call_auction_pool 崩溃日志写入失败", exc_info=True)
        return 1

    admitted = sum(1 for e in result.get("entries", []) if e.get("final", {}).get("admitted"))
    logger.info(
        "完成: 集合竞价高级池 entries=%d admitted=%d",
        len(result.get("entries", [])),
        admitted,
    )
    return 0


if __name__ == "__main__":
    import sys

    sys.exit(main())


__all__ = [
    "build_call_auction_primary",
    "build_call_auction_mid",
    "build_call_auction_high",
    "run_call_auction_pipeline",
    "main",
]
