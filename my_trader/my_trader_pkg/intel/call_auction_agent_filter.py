"""集合竞价池 DSH agent 双维过滤 —— 从 call_auction_pool.py 拆出的纯过滤层.

含: agent 系统提示词 / 输出提示 / 规则降级否决关键词 / 条目摘要与 user 载荷
构造 / 宽容 JSON 提取 / 类型矫正 / 预算护栏 + 双 agent 调用编排 / 裁决合并 /
成本记账。拆分动机: python_large_files 棘轮 (≤1000 行/文件); 语义零变化,
``call_auction_pool`` 顶部 re-export 保持既有导入路径兼容。

SPEC: docs/call_auction_pool_SPEC (阶段三); 设计集 2026-09-07 卫生清偿。
"""

from __future__ import annotations

import concurrent.futures
import datetime as _dt
import json
import logging
import time
from typing import Any

from my_trader_pkg.common.tz_utils import as_cn as _project_as_cn
from my_trader_pkg.intel.agent_verdicts import (
    max_tokens_for as _max_tokens_for,
)
from my_trader_pkg.intel.agent_verdicts import (
    merge_verdicts as _merge_verdicts,
)
from my_trader_pkg.intel.agent_verdicts import (
    parse_batch as _parse_agent_batch,
)
from my_trader_pkg.intel.agent_verdicts import (
    to_bool as _to_bool,
)
from my_trader_pkg.intel.agent_verdicts import (
    to_score as _parse_score,
)
from my_trader_pkg.intel.agent_verdicts import (
    to_veto as _to_veto,
)
from my_trader_pkg.intel.config import IntelConfig

logger = logging.getLogger("intel.call_auction_agent_filter")

# ---- 配置常量 (模块级默认回退, 与 call_auction_pool 同源) ----
_DEFAULT_AGENT_TIMEOUT = 50.0
_DEFAULT_OVERHEAT_PCT = 8.0

# ---- DSH agent 系统提示词 ----
_AGENT_QUALITY_SYSTEM = (
    "你是A股集合竞价题材股质量评估器。输入为集合竞价高开标的列表"
    "（含竞价涨幅/排名/情报证据/题材联动）。你的任务：对每只标的评估"
    "「高开是否有基本面/消息面支撑、题材质量与可交易性」。"
    "证据分层: 条目标注「题材联动」且主题强度≥3 时, 视为有效支撑 "
    "(score≥60 可 admit), 按主题热度与板块地位评分, 不得以「无公告/"
    "新闻」为由判无支撑; 公告/新闻证据仍按原标准评估。"
    "只输出一个JSON对象（键为完整代码），不要输出任何其他文字。"
)
_AGENT_RISK_SYSTEM = (
    "你是A股集合竞价风险否决器。输入为集合竞价高开标的列表"
    "（含竞价涨幅/排名/情报证据/题材联动）。你的任务：对每只标的判断"
    "是否存在应一票否决的硬风险（利好兑现/个股高位过热/利空未消化/"
    "退市风险提示）。否决边界: 仅「个股自身」高位过热 (连板≥3 或竞价"
    "涨幅>8%) 构成过热否决; 「板块整体过热/题材普涨」不算否决理由"
    " (板块热度是题材联动信号, 由质量分承载); 题材退潮须有明确板块"
    "性利空证据。只输出一个JSON对象（键为完整代码），不要输出任何其他文字。"
)
_OUTPUT_HINT_QUALITY = (
    '输出格式: {"代码": {"score": 0-100整数, "admit": true|false, "reason": "≤20字"}}'
)
_OUTPUT_HINT_RISK = '输出格式: {"代码": {"veto": true|false, "reason": "≤20字"}}'

# 规则降级否决关键词 (reason_summary / title 命中即否决)
_VETO_KEYWORDS = (
    "减持",
    "立案",
    "退市",
    "警示",
    "监管函",
    "问询",
    "处罚",
    "冻结",
    "爆仓",
    "违规",
)


# ============================================================================
# 阶段三: DSH agent 双维过滤 → 集合竞价高级池
# ============================================================================


def _to_score(v: Any) -> float:
    """非法 score 按本泳道既有准入政策记 0 分。"""
    try:
        return _parse_score(v)
    except (TypeError, ValueError):
        return 0.0


def _entry_brief(e: dict[str, Any]) -> dict[str, Any]:
    """提示词用条目摘要 (字段裁剪, 控 token)."""
    ev = e.get("evidence") or {}
    ann_titles = "; ".join(d.get("title", "") for d in (ev.get("announcements") or [])[:2])
    news_titles = "; ".join(d.get("title", "") for d in (ev.get("news") or [])[:2])
    cat = ev.get("catalyst") or {}
    theme = cat.get("e3_theme") or {}
    theme_brief = ""
    if theme and cat.get("channel") == "E3":
        theme_brief = f"{theme.get('theme_name', '')}(强度{theme.get('heat', '')})"
    return {
        "code": e["code"],
        "name": str(e.get("name", ""))[:20],
        "pct": e.get("pct"),
        "rank": e.get("rank"),
        "announcements": ann_titles[:120],
        "news": news_titles[:120],
        "us_map": bool(ev.get("us_map")),
        "theme": theme_brief[:60],
    }


def _build_agent_user(entries: list[dict[str, Any]], output_hint: str, date: _dt.date) -> str:
    payload = {
        "date": date.isoformat(),
        "stocks": [_entry_brief(e) for e in entries],
    }
    return json.dumps(payload, ensure_ascii=False, allow_nan=False) + "\n" + output_hint


def _rule_fallback_call_auction(
    entries: list[dict[str, Any]], overheat_pct: float
) -> dict[str, dict[str, Any]]:
    """确定性规则降级 (SPEC §5.3): 竞价过热 / 情报含否决关键词 → 否决; 其余按情报强度保守放行."""
    out: dict[str, dict[str, Any]] = {}
    for e in entries:
        pct = float(e.get("pct") or 0.0)
        ev = e.get("evidence") or {}
        anns = ev.get("announcements") or []
        news = ev.get("news") or []
        has_ann = bool(anns)
        has_news = bool(news)
        # SPEC §4.3.4/§5.3 机械否决兜底: 情报标题命中否决关键词 (减持/立案/退市/...)
        # → 一票否决 (direction=利好 预筛之外的纵深防御, 挡混合/误标标题)
        titles = " ".join(str(d.get("title", "")) for d in (*anns, *news))
        kw_hit = next((k for k in _VETO_KEYWORDS if k in titles), "")
        if pct > overheat_pct:
            out[str(e["code"])] = {
                "score": 40.0,
                "admit": False,
                "reason": "竞价过热",
                "veto": True,
                "veto_reason": f"竞价涨幅>{overheat_pct}%",
            }
        elif kw_hit:
            out[str(e["code"])] = {
                "score": 30.0,
                "admit": False,
                "reason": f"命中否决词:{kw_hit}",
                "veto": True,
                "veto_reason": f"情报含否决关键词「{kw_hit}」",
            }
        elif has_ann:
            out[str(e["code"])] = {
                "score": 80.0,
                "admit": True,
                "reason": "公告支撑",
                "veto": False,
                "veto_reason": "",
            }
        elif has_news:
            out[str(e["code"])] = {
                "score": 70.0,
                "admit": True,
                "reason": "新闻支撑",
                "veto": False,
                "veto_reason": "",
            }
        elif (ev.get("catalyst") or {}).get("e3_theme"):
            # P0 修复: 题材联动证据 (E3) 是合法支撑, 不再落入「无消息」低分
            out[str(e["code"])] = {
                "score": 65.0,
                "admit": True,
                "reason": "题材联动",
                "veto": False,
                "veto_reason": "",
            }
        else:
            out[str(e["code"])] = {
                "score": 60.0,
                "admit": True,
                "reason": "美股映射",
                "veto": False,
                "veto_reason": "",
            }
    return out


def _apply_agent_filter(
    cfg: IntelConfig,
    entries: list[dict[str, Any]],
    today: _dt.date,
    *,
    llm_call_fn: Any = None,
    deadline: float | None = None,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """DSH agent 双维过滤: 题材质量评估 + 风险否决.

    返回 (附 verdict 字段的条目列表, meta).
    meta: {filter_mode, calls, budget_capped, parse_failed, note, elapsed_ms}.

    ``deadline`` 为阶段绝对单调时钟截止点（``time.monotonic()`` 口径，BC-N03）。给定时：
    两个 agent 按剩余预算分配、在 future 上有界等待、关闭重试；任一逾限只视为该 agent
    不可用并走规则降级，不阻塞管线、不产生超时结论。未给定时保持原单次调用口径。
    """
    from my_trader_pkg.intel import llm as llm_mod

    if llm_call_fn is None:
        llm_call_fn = llm_mod.call_usage

    agent_timeout = float(getattr(cfg, "call_auction_agent_timeout", _DEFAULT_AGENT_TIMEOUT))
    overheat_pct = float(getattr(cfg, "call_auction_overheat_pct", _DEFAULT_OVERHEAT_PCT))

    meta: dict[str, Any] = {
        "filter_mode": "rule",
        "calls": 0,
        "budget_capped": False,
        "parse_failed": False,
        "note": "",
    }

    def _note(tag: str) -> None:
        meta["note"] = f"{meta['note']};{tag}" if meta["note"] else tag

    if not entries:
        _note("empty_entries")
        return [], meta

    codes = [str(e["code"]) for e in entries]

    def _degrade(tag: str) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        meta["parse_failed"] = True
        _note(tag)
        return (
            _merge_verdicts(entries, _rule_fallback_call_auction(entries, overheat_pct)),
            meta,
        )

    # 预算护栏: 月预算硬顶 (复用 IntelConfig 现有护栏)
    try:
        from my_trader_pkg.intel.store import IntelStore

        st = IntelStore(cfg.db_path)
        ym = today.strftime("%Y-%m")
        month_cost = 0.0
        try:
            rows = st.month_cost_by_model(ym)
        except Exception as e:
            logger.debug("call_auction 月成本查询失败 (按 0 计): %r", e)
            rows = {}
        for model, (_calls, in_tok, out_tok) in rows.items():
            if "glm" in str(model).lower():
                pin, pout = cfg.glm_price_in, cfg.glm_price_out
            else:
                pin, pout = cfg.ds_price_in, cfg.ds_price_out
            month_cost += (in_tok * pin + out_tok * pout) / 1_000_000.0
        st.close()
        if month_cost >= cfg.monthly_budget_yuan:
            meta["budget_capped"] = True
            _note("monthly_budget_capped")
            return _degrade("monthly_budget_capped")
    except Exception as e:
        # store 不可用 → 不拦 (让 LLM 调用自己去判断); 留痕防静默吞
        logger.debug("call_auction 月预算护栏 store 不可用 (跳过判定): %r", e)

    # 日上限检查
    try:
        st2 = IntelStore(cfg.db_path)
        today_count = int(st2.count_cost_on(today, "CALL_AUCTION"))
        st2.close()
        if today_count >= int(cfg.llm_daily_cap):
            meta["budget_capped"] = True
            _note("daily_cap_reached")
            return _degrade("daily_cap_reached")
    except Exception as e:
        logger.debug("call_auction 日上限查询失败 (跳过判定): %r", e)

    t0 = time.monotonic()

    def _call_agent(system: str, user: str, *, max_tokens: int, share: float) -> Any:
        """单个 agent 调用；有 deadline 时在剩余预算内有界等待且不重试（BC-N03）。"""
        if deadline is None:
            return llm_call_fn(
                system,
                user,
                tier="flash",
                max_tokens=max_tokens,
                timeout=agent_timeout,
                retries=1,
                temperature=0.0,
            )
        budget = min(agent_timeout, (deadline - time.monotonic()) * share)
        if budget <= 0.5:
            raise TimeoutError("阶段预算已耗尽，不再发起 agent 调用")
        pool = concurrent.futures.ThreadPoolExecutor(max_workers=1)
        try:
            fut = pool.submit(
                llm_call_fn,
                system,
                user,
                tier="flash",
                max_tokens=max_tokens,
                timeout=budget,
                retries=0,
                temperature=0.0,
            )
            return fut.result(timeout=budget)
        finally:
            pool.shutdown(wait=False, cancel_futures=True)

    # Agent A: 题材质量评估
    verdicts_quality: dict[str, Any] | None = None
    try:
        text_q, usage_q = _call_agent(
            _AGENT_QUALITY_SYSTEM,
            _build_agent_user(entries, _OUTPUT_HINT_QUALITY, today),
            max_tokens=_max_tokens_for(len(entries), per_entry=35, floor=2048),
            share=0.5,
        )
        verdicts_quality = _parse_agent_batch(text_q)
        meta["calls"] += 1
        _record_agent_cost(cfg, today, usage_q, "CALL_AUCTION")
    except Exception as e:
        logger.warning("DSH agent 题材质量评估失败, 降级规则版: %r", e)
        _note("agent_quality_failed")

    if verdicts_quality is None:
        return _degrade("agent_quality_unusable")

    # Agent B: 风险否决
    verdicts_risk: dict[str, Any] | None = None
    try:
        text_r, usage_r = _call_agent(
            _AGENT_RISK_SYSTEM,
            _build_agent_user(entries, _OUTPUT_HINT_RISK, today),
            max_tokens=_max_tokens_for(len(entries), per_entry=25, floor=1024),
            share=1.0,
        )
        verdicts_risk = _parse_agent_batch(text_r)
        meta["calls"] += 1
        _record_agent_cost(cfg, today, usage_r, "CALL_AUCTION")
    except Exception as e:
        logger.warning("DSH agent 风险否决失败, 降级规则版: %r", e)
        _note("agent_risk_failed")

    if verdicts_risk is None:
        return _degrade("agent_risk_unusable")

    # 裁决命中率守卫
    if not any(isinstance(verdicts_quality.get(c), dict) for c in codes):
        return _degrade("zero_verdict_hit")

    # 机械否决兜底
    mechanical = _rule_fallback_call_auction(entries, overheat_pct)

    # 逐条目类型校验合并
    merged: dict[str, dict[str, Any]] = {}
    risk_missing_codes: list[str] = []
    for code in codes:
        vq = verdicts_quality.get(code) or {}
        vr_raw = verdicts_risk.get(code)
        vr = vr_raw if isinstance(vr_raw, dict) else {}
        admit = _to_bool(vq.get("admit"))
        mech_veto = bool((mechanical.get(code) or {}).get("veto"))
        veto = _to_veto(vr.get("veto")) or mech_veto
        # BC-N11：风险代理对该标的没有给出否决位（缺条目 / 缺键 / null）是「未知」，
        # 不是「明确未否决」：该标的转待复核、不进有效批准；机械否决与明确否决照旧优先。
        risk_unknown = vr.get("veto") is None
        if risk_unknown:
            risk_missing_codes.append(code)
        if "admit" in vq and not isinstance(vq.get("admit"), (bool, str)):
            admit = False
        raw_score = vq.get("score")
        if raw_score is not None and not isinstance(raw_score, (int, float)):
            admit = False
        veto_reason = str(vr.get("reason") or "")[:40]
        if mech_veto and not veto_reason:
            veto_reason = f"机械否决(竞价过热>{overheat_pct}%)"
        merged[code] = {
            "score": round(_to_score(raw_score), 1),
            "admit": admit and not veto and not risk_unknown,
            "reason": str(vq.get("reason") or "")[:40],
            "veto": veto,
            "veto_reason": veto_reason,
            **({"needs_review": True} if risk_unknown and not veto else {}),
        }

    # 任一标的风险裁决缺项 → 不记完整 LLM 成功（下游 llm_enabled 据此为假）
    meta["filter_mode"] = "llm_partial" if risk_missing_codes else "llm"
    if risk_missing_codes:
        meta["risk_missing"] = risk_missing_codes
        _note("risk_verdict_missing")
    meta["elapsed_ms"] = int((time.monotonic() - t0) * 1000)
    return _merge_verdicts(entries, merged), meta


def _record_agent_cost(cfg: IntelConfig, today: _dt.date, usage: dict[str, Any], tier: str) -> None:
    """记账 (失败只告警不阻断)."""
    try:
        from my_trader_pkg.intel.store import IntelStore

        st = IntelStore(cfg.db_path)
        st.insert_cost(
            model=str(usage.get("model", "")),
            tier=tier,
            cluster_id=f"call_auction_{today.strftime('%Y%m%d')}",
            prompt_tokens=int(usage.get("input_tokens") or 0),
            completion_tokens=int(usage.get("output_tokens") or 0),
            latency_ms=int(usage.get("latency_ms") or 0),
            ts=_project_as_cn(_dt.datetime.now(tz=_dt.UTC)).isoformat(timespec="seconds"),
        )
        st.close()
    except Exception as e:
        logger.warning("DSH agent 成本记账失败 (不阻断): %r", e)
