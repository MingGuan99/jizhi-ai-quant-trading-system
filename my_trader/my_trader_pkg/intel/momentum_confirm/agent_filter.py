"""动能确认高级池专用过滤 agent (2026-08-21).

「一个或多个专用 agent」的落地: 默认双 agent 批量过滤 ——

- Agent A 题材质量评估: 全部中级池条目一次批量调用 →
  {code: {score: 0-100, admit: bool, reason}};
- Agent B 风险否决: 一次批量调用 → {code: {veto: bool, reason}}
  (识别: 高位过热/题材退潮/利空公告/退市风险提示/待人工复核条目);

预算护栏与 intel.run_batch 同源: 共享 cost_ledger 月预算硬顶
(IntelConfig.monthly_budget_yuan) + 本子系统日上限 mc_llm_daily_cap,
超限自动降级规则版 (不视为故障); LLM 结果按 (日期+标的集内容指纹)
入 llm_cache 防重复扣费。**规则降级不写缓存** (不冒充 llm 裁决, 便于
LLM 恢复后重试); 畸形 JSON 逐条目类型校验, 畸形条目默认不 admit。

降级触发 (任一 → 规则版且不写缓存, 留痕 filter_mode=rule + note):
LLM 不可用 / 超预算 / Agent A 解析失败 / **Agent B 不可用** (风控维度不得
缺席) / **裁决零命中** (解析成功但池内标的一条都没命中, 多为代码键格式不一致)。
否决位一律 fail-closed (``_to_veto``), 且 needs_review / 否决关键词的机械
判定在 LLM 路径同样兜底 —— 不允许「越高级越宽松」(审计 2026-08-22)。
"""

from __future__ import annotations

import datetime as _dt
import hashlib
import json
import logging
from typing import Any

from my_trader_pkg.intel.agent_verdicts import (
    parse_batch as _parse_batch,
    to_bool as _to_bool,
    to_veto as _to_veto,
    to_score as _parse_score,
    max_tokens_for as _max_tokens_for,
    merge_verdicts as _merge,
)
from my_trader_pkg.intel.config import IntelConfig
from my_trader_pkg.intel.momentum_confirm.config import McConfig

logger = logging.getLogger("intel.momentum_confirm.agent_filter")

# 规则降级否决关键词 (reason_summary 命中即否决, 保守向安全)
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

_AGENT_A_SYSTEM = (
    "你是A股题材股质量评估器。输入为消息面主题池（中级池）的全部候选标的及其"
    "题材/业务/事件信息。你的任务：对每只标的评估「题材质量与可交易性」。"
    "只输出一个JSON对象（键为6位代码+交易所后缀的完整代码），不要输出任何其他文字。"
)

_AGENT_B_SYSTEM = (
    "你是A股题材股风险否决器。输入为消息面主题池（中级池）的全部候选标的及其"
    "题材/业务/事件信息。你的任务：对每只标的判断是否存在应一票否决的硬风险"
    "（重大利空公告、退市/立案/监管风险、题材已退潮高位过热、信息明显不可靠）。"
    "只输出一个JSON对象（键为完整代码），不要输出任何其他文字。"
)

_OUTPUT_HINT_A = '输出格式: {"代码": {"score": 0-100整数, "admit": true|false, "reason": "≤20字"}}'
_OUTPUT_HINT_B = '输出格式: {"代码": {"veto": true|false, "reason": "≤20字"}}'

# 判定口径版本: 改 veto/机械否决/降级语义时手工 +1, 使 llm_cache 自然失效
_CALIBER_VERSION = "2026-08-22.1"


def _to_score(v: Any) -> float:
    """非法 score 按本泳道既有准入政策记 0 分。"""
    try:
        return _parse_score(v)
    except (TypeError, ValueError):
        return 0.0


def _entry_brief(e: dict[str, Any]) -> dict[str, Any]:
    """提示词用条目摘要 (字段裁剪, 控 token)."""
    return {
        "code": e["code"],
        "name": str(e.get("name", ""))[:20],
        "theme": str(e.get("theme_id", "")),
        "pool_tag": str(e.get("pool_tag", "")),
        "relevance": str(e.get("relevance", "")),
        "business_pct": e.get("business_pct"),
        "grade": str(e.get("event_grade", "")),
        "reason": str(e.get("reason_summary", ""))[:80],
        "magnitude": str(e.get("magnitude", "")),
        "source_count": int(e.get("source_count") or 0),
        "needs_review": int(e.get("needs_review") or 0),
    }


def _build_user(entries: list[dict[str, Any]], output_hint: str, date: _dt.date) -> str:
    payload = {
        "date": date.isoformat(),
        "stocks": [_entry_brief(e) for e in entries],
    }
    return json.dumps(payload, ensure_ascii=False, allow_nan=False) + "\n" + output_hint


def _rule_fallback(entries: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    """确定性规则降级: S/A 全收, B 级仅核心题材且业务占比明确, 否决词硬排除."""
    out: dict[str, dict[str, Any]] = {}
    for e in entries:
        reason = str(e.get("reason_summary") or "")
        veto = bool(e.get("needs_review")) or any(k in reason for k in _VETO_KEYWORDS)
        grade = str(e.get("event_grade") or "")
        if grade == "S":
            score, admit = 90, True
        elif grade == "A":
            score, admit = 80, True
        elif grade == "B":
            try:
                biz_pct = float(e.get("business_pct") or 0)
            except (TypeError, ValueError):
                biz_pct = 0.0
            admit = str(e.get("relevance") or "") == "核心" and biz_pct >= 10.0
            score = 65 if admit else 50
        else:
            score, admit = 40, False
        out[str(e["code"])] = {
            "score": score,
            "admit": admit and not veto,
            "reason": "规则降级",
            "veto": veto,
            "veto_reason": "规则降级",
        }
    return out


def _month_cost_yuan(st: Any, intel_cfg: IntelConfig, today: _dt.date) -> float:
    """月预算估算: cost_ledger 按模型 token 数 × 单价表 (与 run_batch 同口径)."""
    ym = today.strftime("%Y-%m")
    total = 0.0
    try:
        rows = st.month_cost_by_model(ym)
    except Exception as e:
        # 查询失败按 0 计但必须留痕 (护栏静默失效是隐患, 仅剩日上限兜底)
        logger.warning("月成本查询失败, 按 0 计 (预算护栏降级为仅日上限): %r", e)
        return 0.0
    for model, (_calls, in_tok, out_tok) in rows.items():
        if "glm" in str(model).lower():
            pin, pout = intel_cfg.glm_price_in, intel_cfg.glm_price_out
        else:
            pin, pout = intel_cfg.ds_price_in, intel_cfg.ds_price_out
        total += (in_tok * pin + out_tok * pout) / 1_000_000.0
    return total


def _cost_ts(now: _dt.datetime | None = None) -> str:
    """成本台账时间戳 = 真实调用时刻 (CN 时区).

    原实现硬编码 ``f"{today}T09:26:00"``: ① 审计留痕失真; ② 日上限与月成本都按 ts
    前缀匹配, 故 ``pool_chain advanced --date <过去日>`` 会把今天的费用记到那一天并
    占用那天的额度, 今天的额度反而不涨 —— 护栏可被回填参数绕过 (审计 2026-08-22)。
    """
    if now is None:
        from my_trader_pkg.common.tz_utils import now_cn

        now = now_cn()
    return now.isoformat(timespec="seconds")


def _prompt_fingerprint() -> str:
    """提示词/判定口径指纹: 改 prompt 或输出格式后缓存自然失效.

    原缓存键只含日期 + 条目内容 —— 改了 system prompt / 输出约定后同日重跑会吃到
    旧裁决, 新口径当天不生效 (审计 2026-08-22)。
    """
    blob = "|".join(
        (_AGENT_A_SYSTEM, _AGENT_B_SYSTEM, _OUTPUT_HINT_A, _OUTPUT_HINT_B, _CALIBER_VERSION)
    )
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()[:12]


def _cache_key(today: _dt.date, entries: list[dict[str, Any]]) -> str:
    """缓存键 = 日期 + 提示词/口径指纹 + 条目内容指纹 (任一变化即不吃旧裁决)."""
    fingerprint = json.dumps(
        [_entry_brief(e) for e in entries],
        ensure_ascii=False,
        sort_keys=True,
        allow_nan=False,
    )
    raw = f"{today.isoformat()}:{_prompt_fingerprint()}:{fingerprint}"
    return hashlib.sha256(raw.encode()).hexdigest()[:32]


def _daily_cap_reached(st: Any, mc_cfg: McConfig, today: _dt.date) -> bool:
    """本子系统当日 LLM 调用是否已达上限 (store 查询失败按未达, 留痕)."""
    try:
        return int(st.count_cost_on(today, "MC_AGENT")) >= int(mc_cfg.llm_daily_cap)
    except Exception as e:
        logger.warning("日上限查询失败, 按未超限继续 (仅月预算兜底): %r", e)
        return False


def _record_cost(st: Any, key: str, usage: dict[str, Any], meta: dict[str, Any]) -> None:
    """记账单独包异常: 记账失败**不得**被当成「LLM 调用失败」.

    原实现把 insert_cost 与 LLM 调用放在同一个 try 里 —— DB 锁/磁盘满导致记账抛错时
    会把 note 写成 agent_a_failed, 而裁决其实已生效并被采用 (留痕说谎), 同时这次调用
    不进 cost_ledger, 月成本与日 cap 双护栏都少算一次 (审计 2026-08-22)。
    """
    try:
        st.insert_cost(
            model=str(usage.get("model", "")),
            tier="MC_AGENT",
            cluster_id=key,
            prompt_tokens=int(usage.get("input_tokens") or 0),
            completion_tokens=int(usage.get("output_tokens") or 0),
            latency_ms=int(usage.get("latency_ms") or 0),
            ts=_cost_ts(),
        )
    except Exception as e:
        logger.warning("LLM 成本记账失败 (裁决仍生效, 护栏本次少算一笔): %r", e)
        meta["note"] = (
            f"{meta['note']};cost_record_failed" if meta["note"] else "cost_record_failed"
        )


def filter_entries(
    mc_cfg: McConfig,
    intel_cfg: IntelConfig,
    today: _dt.date,
    entries: list[dict[str, Any]],
    *,
    st: Any = None,
    llm_call_fn: Any = None,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """对中级池条目执行双 agent 过滤.

    返回 (附 verdict 字段的条目列表, meta)。条目新增字段:
    agent_score / agent_reason / veto / veto_reason / admitted。
    meta: {filter_mode: llm|llm_partial|llm_cache|rule, calls, budget_capped, parse_failed, note}。
    ``llm_partial`` = Agent B 未逐票覆盖 (缺码/缺否决位/空值): 缺项票 needs_review、
    不准入 (无机械否决时 veto=None 记未知), 并在 meta.agent_b_missing_codes 留痕;
    整批不写成功缓存。
    """
    store_broken = False
    if st is None:
        try:
            from my_trader_pkg.intel.store import IntelStore

            st = IntelStore(intel_cfg.db_path)
        except Exception as e:
            # B8-W6 (2026-08-28): intel.sqlite 短锁/磁盘故障时构造即抛, 原实现
            # 直接炸穿 build_advanced → pool_chain rc=1。缓存不可用 = 不查不写
            # 缓存, 直连 LLM (预算护栏 _month_cost_yuan/_daily_cap_reached/
            # _record_cost 各自已有守卫, st=None 时按各自降级口径留痕)。
            st = None
            store_broken = True
            logger.warning("IntelStore 构造失败, 本轮绕过 llm_cache: %r", e)
    if llm_call_fn is None:
        from my_trader_pkg.intel.llm import call_usage as llm_call_fn

    meta: dict[str, Any] = {
        "filter_mode": "rule",
        "calls": 0,
        "budget_capped": False,
        "parse_failed": False,
        "note": "",
    }

    def _note(tag: str) -> None:
        meta["note"] = f"{meta['note']};{tag}" if meta["note"] else tag

    if store_broken:
        _note("store_unavailable")
    if not entries:
        _note("empty_intermediate")
        return [], meta

    key = _cache_key(today, entries)
    cached = None
    if st is not None:
        try:
            cached = st.llm_cache_get(key)
        except Exception as e:
            # B8-W6: 短锁下的 cache 读失败按 miss 处理 (直连 LLM), 不炸链
            logger.warning("llm_cache_get 失败, 按 cache miss 处理 (直连 LLM): %r", e)
            _note("cache_read_failed")
    if isinstance(cached, dict) and cached.get("verdicts"):
        meta["filter_mode"] = "llm_cache"
        meta["note"] = "cache_hit"
        return _merge(entries, cached["verdicts"]), meta

    codes = [str(e["code"]) for e in entries]

    def _degrade(tag: str) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        """规则降级出口: 不写缓存 (不冒充 llm 裁决, LLM 恢复后可重试)."""
        meta["parse_failed"] = True
        _note(tag)
        return _merge(entries, _rule_fallback(entries)), meta

    # 预算护栏: 月预算硬顶 + 本子系统日上限 (超限降级规则版, 不视为故障)
    if _month_cost_yuan(st, intel_cfg, today) >= intel_cfg.monthly_budget_yuan:
        meta["budget_capped"] = True
        meta["note"] = "monthly_budget_capped"
        return _merge(entries, _rule_fallback(entries)), meta
    if _daily_cap_reached(st, mc_cfg, today):
        meta["budget_capped"] = True
        meta["note"] = "daily_cap_reached"
        return _merge(entries, _rule_fallback(entries)), meta

    verdicts_a: dict[str, Any] | None = None
    verdicts_b: dict[str, Any] | None = None
    try:
        text_a, usage_a = llm_call_fn(
            _AGENT_A_SYSTEM,
            _build_user(entries, _OUTPUT_HINT_A, today),
            tier="flash",
            max_tokens=_max_tokens_for(len(entries), per_entry=35, floor=2048),
            timeout=mc_cfg.agent_timeout,
            retries=1,
            temperature=0.0,
        )
        verdicts_a = _parse_batch(text_a)
        meta["calls"] += 1
        _record_cost(st, key, usage_a, meta)
    except Exception as e:
        # IntelLLMUnavailable 或网络/解析异常 → 降级 (留痕)
        logger.warning("Agent A (题材质量) 调用失败, 降级规则版: %r", e)
        _note("agent_a_failed")
    # 两次调用之间复检日上限: 护栏是 check-then-use (store 无预留行), 并发的
    # 09:20 计划任务与手工 `pool_chain advanced` 可能各自判「未超限」→ 调用数翻倍。
    # 复检把窗口从「两次调用」收窄到「一次调用」, 真正的原子预留需 store 支持
    # (审计 2026-08-22, 已在 note 留痕)。
    if verdicts_a is not None and _daily_cap_reached(st, mc_cfg, today):
        meta["budget_capped"] = True
        logger.warning("日 LLM 上限在 Agent A 之后被触及 → 风控 agent 缺席, 降级规则版")
        return _degrade("agent_b_skipped_budget")
    if verdicts_a is not None:
        try:
            text_b, usage_b = llm_call_fn(
                _AGENT_B_SYSTEM,
                _build_user(entries, _OUTPUT_HINT_B, today),
                tier="flash",
                max_tokens=_max_tokens_for(len(entries), per_entry=25, floor=1024),
                timeout=mc_cfg.agent_timeout,
                retries=1,
                temperature=0.0,
            )
            verdicts_b = _parse_batch(text_b)
            meta["calls"] += 1
            _record_cost(st, key, usage_b, meta)
        except Exception as e:
            logger.warning("Agent B (风险否决) 调用失败, 降级规则版 (风控不可缺席): %r", e)
            _note("agent_b_failed")

    if verdicts_a is None:
        return _degrade("agent_a_unusable")
    if verdicts_b is None:
        # 风险否决 agent 缺席 = 风控维度当日整体失守。原实现按「零否决」放行且
        # 照标 filter_mode=llm 写缓存, 当日任何重跑都命中缓存 → LLM 恢复也永不
        # 补跑 B (审计 2026-08-22)。降级规则版并放弃缓存, 保留重试可能。
        return _degrade("agent_b_unusable")
    # 裁决命中率守卫: 解析成功但池内标的一条都没命中 (值非 dict, 或模型返裸 6 位
    # 代码而池内是 000001.SZ 这类键格式不一致) —— 与解析失败同等对待, 否则当日
    # admitted_n=0 会被当作正常裁决写进缓存并固化 (审计 2026-08-22)。
    if not any(isinstance(verdicts_a.get(c), dict) for c in codes):
        return _degrade("zero_verdict_hit")

    # 机械否决与规则降级同源 (needs_review / 否决关键词): LLM 路径同样兜底 ——
    # 否则「越高级越宽松」, 与 high_pool / horizon_pools 的风控机械优先纪律相反。
    mechanical = _rule_fallback(entries)

    # 逐条目类型校验合并 (畸形条目默认不 admit, 防 float()/bool() 陷阱炸链)
    merged: dict[str, dict[str, Any]] = {}
    # MC-N07: Agent B 逐票覆盖核验。共享 ``_to_veto`` 把 None 读成「不否决」, 只对
    # 「有值」的否决位成立; 缺码 / 缺否决位 / 空值是**未知**, 不得记成明确放行或否决。
    b_missing_codes: list[str] = []
    for code in codes:
        va = verdicts_a.get(code) or {}
        vb = verdicts_b.get(code) or {}
        admit = _to_bool(va.get("admit"))
        mech_veto = bool((mechanical.get(code) or {}).get("veto"))
        raw_veto = vb.get("veto")
        b_missing = raw_veto is None or (isinstance(raw_veto, str) and not raw_veto.strip())
        if b_missing:
            b_missing_codes.append(code)
        if b_missing and not mech_veto:
            # 机械否决是已知否决, 优先保留; 其余缺项票待复核、不准入、否决位未知
            merged[code] = {
                "score": round(_to_score(va.get("score")), 1),
                "admit": False,
                "reason": str(va.get("reason") or "")[:40],
                "veto": None,
                "veto_reason": "风险代理未覆盖(待复核)",
            }
            continue
        veto = mech_veto or _to_veto(raw_veto)
        if "admit" in va and not isinstance(va.get("admit"), (bool, str)):
            admit = False
        raw_score = va.get("score")
        if raw_score is not None and not isinstance(raw_score, (int, float)):
            admit = False  # 畸形 score = 裁决不可信, 默认不 admit
        veto_reason = str(vb.get("reason") or "")[:40]
        if mech_veto and not veto_reason:
            veto_reason = "机械否决(待复核/否决关键词)"
        merged[code] = {
            "score": round(_to_score(raw_score), 1),
            "admit": admit and not veto,
            "reason": str(va.get("reason") or "")[:40],
            "veto": veto,
            "veto_reason": veto_reason,
        }
    if b_missing_codes:
        # 部分覆盖 ≠ 完整 llm 成功: 不写成功缓存 (LLM 恢复后同日可重试补齐 B)
        meta["filter_mode"] = "llm_partial"
        meta["parse_failed"] = True
        meta["agent_b_missing_codes"] = b_missing_codes
        _note("agent_b_partial_coverage")
        out = _merge(entries, merged)
        missing = set(b_missing_codes)
        for row in out:
            code = str(row["code"])
            if code not in missing:
                continue
            row["needs_review"] = 1
            row["admitted"] = False
            if merged[code]["veto"] is None:
                row["veto"] = None  # _merge 会把 None 强转 False, 此处还原为未知
        return out, meta
    meta["filter_mode"] = "llm"
    if st is not None:
        try:
            st.llm_cache_set(key, {"verdicts": merged})
        except Exception as e:
            # B8-W6 (2026-08-28): 短锁下的 cache 写失败只放弃缓存, 裁决仍生效
            logger.warning("llm_cache_set 失败, 放弃缓存 (裁决仍生效): %r", e)
            _note("cache_write_failed")
    return _merge(entries, merged), meta


__all__ = ["filter_entries"]
