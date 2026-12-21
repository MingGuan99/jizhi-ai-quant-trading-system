"""长线池初筛候选晋级批 (SPEC 20260908 §5.1/§5.3/§8.1/§6.2, §12 P4-P5).

补三个已判缺口 (2026-09-11 补充实施清单 REQ-L-012 / REQ-L-011 / REQ-L-023):

- **REQ-L-012 晋级链路**: 此前只有 ``lt.pools.seed_watch`` 能把 §11.2 首批
  种子送进 lt.watch, ``lt_scan`` 每周产出的 ``lt_primary_<YYYYMMDD>.json``
  入围候选**没有任何消费链** (文件写完即沉底)。本批按漏斗把它们常态化送进
  六维快审 → 过 ``watch_gate`` → 双签齐备才落 lt.watch, 其余**全量**写
  ``pool_admission_log`` (层 ``lt_watch``) 可审计; 纪律与 ``seed_watch``
  同源: 已人工退出的**不复活**、冷却期内的不入 (SPEC §8.2)。
- **REQ-L-011 双签与版本绑定**: 第一签 = 六维研究结论 (本批过审即落痕
  ``lt_approvals.stage='first'``), 第二签 = 人工入口 ``lt cli sign``
  (``stage='second'``); 两签一律绑定假设版本指纹
  ``store.lt_hypothesis_version`` (= ``lt_hypotheses.updated_at``, 未修订
  取 ``created_at``) —— 假设一经修订, 旧签版本不匹配即失效, 不得转正。
- **REQ-L-023 重组并购仅人工通道**: 路径 ∈ ``PATH_MANUAL_ONLY`` 的标的
  自动通道恒拒 (留痕 ``manual_only_channel``); 仅当**六维全绿 + 双签齐备**
  才走人工通道入池, 且入池即登记**兑现时点** (``next_review`` = 下一季度
  兑现对照日) 与兑现不达标退出理由 (``earnings_miss``, SPEC §6.3/§8.3),
  条目标 ``observe_only``/``manual_only`` 防自动部署。

诚实降级纪律: 无候选 / 无假设 / LLM 未产出一律**不伪造结论、**不写"实质否决"
台账 (对齐 lt_review 2026-09-09 #4910 P2: 基础设施故障不是淘汰), 只进产物文件
与 stats; ``degraded`` 显式标注。幂等: 已在 watch 的活跃条目跳过, 同日同层同
码同决定不重复留痕, 重跑不重复入池。

只出池成员变更 (研究域), 绝不触达下单 (lt.* 全部 deployable=False)。
"""

from __future__ import annotations

import datetime as _dt
import json
import logging
from typing import Any, Callable

from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.common.tz_utils import as_cn as _project_as_cn
from my_trader_pkg.intel.lt.pools import EXIT_EARNINGS_MISS, REENTRY_THEME
from my_trader_pkg.intel.lt.scoring import PATH_MANUAL_ONLY, three_multiplier, watch_gate
from my_trader_pkg.intel.pool_core_commit import STALE_SCORE, score_is_stale
from my_trader_pkg.intel.source_registry import business_day

logger = logging.getLogger("intel.lt.promotion")

# 审批签受控枚举 (lt_approvals.stage/decision; store DDL 注释同口径)
APPROVAL_STAGE_FIRST = "first"
APPROVAL_STAGE_SECOND = "second"
APPROVAL_STAGES = (APPROVAL_STAGE_FIRST, APPROVAL_STAGE_SECOND)
APPROVAL_DECISIONS = ("approve", "reject")
# 第一签的署名者 = 研究六维快审通道 (非人工); 人工第二签的 signer 由 cli 强制非空
FIRST_SIGNER = "dsh_review"

# 拒绝/放行原因受控枚举 (全量写 pool_admission_log, 禁自由文本)
REASON_NO_HYPOTHESIS = "no_hypothesis"  # 无活跃逻辑假设: 研究无从开展 (非淘汰)
REASON_REVIEW_REJECTED = "review_rejected"  # 六维快审 fit=False
REASON_NO_SECOND_SIGNATURE = "no_second_signature"  # 缺人工第二签或旧签失效
REASON_MANUAL_ONLY = "manual_only_channel"  # 重组并购型自动通道拒 (§6.2/§14-6)
REASON_COOLDOWN = "cooldown"  # 再入冷却期内 (§8.2)
REASON_ADMITTED_MANUAL = "manual_only_dual_sign"  # 人工通道准入 (六维全绿+双签)
REASON_SKIP_ALREADY = "already_watch"  # 已在 watch 活跃 (跳过, 不写台账)
REASON_SKIP_EXIT = "exit_respected"  # 已人工退出, 不复活 (跳过, 不写台账)
# watch_gate 拒因原样前缀化 (gate_insufficient_hypothesis / gate_upside_below_threshold),
# 与 scoring 的唯一权威口径同源, 不另抄一份阈值文案
GATE_REASON_PREFIX = "gate_"

# 六维 (SPEC §5.3 DS H 模板): 快审结论齐备且每维不构成短板 = "六维全绿"
SIX_DIMS = ("purity", "landmine", "technical", "sentiment", "fundamental", "valuation")
# v1 初值: dims 为 0-1 评分, 0.5 是"过半即不构成短板"的下限 (SPEC §5.3 未给数值,
# 收紧走标定域; 仅用于重组并购人工通道的"全绿"判定, 不参与自动通道)
SIX_DIM_GREEN_MIN = 0.5

# 候选回看窗口 (日): 覆盖最近两次周度初筛 (周五批 + 跨周补跑/回填)
PRIMARY_LOOKBACK_DAYS = 10
# 月度晋级批回看窗口 (日, SPEC §8.1 lt.watch 月度转正): 覆盖整月 5 个周五
# 初筛 + 跨周补跑/回填余量; CLI 缺省仍 PRIMARY_LOOKBACK_DAYS (逐次人工跑,
# 10 日已覆盖最近两次), 月度调度批用本常量防漏中旬候选
MONTHLY_LOOKBACK_DAYS = 35
# 常态晋级条目的下次复核日 (与 seed_watch/lt_review 月度节奏同口径)
DEFAULT_NEXT_REVIEW_DAYS = 30
# 重组并购人工通道的兑现时点 (E 兑现对照 = 下一季度, SPEC §6.3 兑现率复核)
MANUAL_ONLY_REALIZE_DAYS = 90

_REVIEW_PRESET = "h4_long_deep.md"
_REVIEW_ROLE = "长线初筛候选六维快审官"
_REVIEW_TEMPERATURE = 0.0
_REVIEW_INSTRUCTION = (
    '输出 {"verdicts":[{"code","fit":true|false,"score":0.0-1.0,'
    '"dims":{"purity":0-1,"landmine":0-1,"technical":0-1,"sentiment":0-1,'
    '"fundamental":0-1,"valuation":0-1},"reason":"≤60字"}]} —— 逐只判定长线'
    "翻倍逻辑适配性; 证据不足的维度保守给低分并在 reason 注明, 禁止编造."
)


# ---------------------------------------------------------------------------
# 双签与人工通道判定 (run_lt_core 与 cli 共用, 单一权威)
# ---------------------------------------------------------------------------
def manual_only_path(path_type: str | None) -> bool:
    """路径是否属"仅人工通道" (SPEC §6.2 重组并购型; PATH_MANUAL_ONLY 权威)."""
    return str(path_type or "") in PATH_MANUAL_ONLY


def six_dim_green(verdict: dict[str, Any] | None) -> bool:
    """六维全绿 (REQ-L-023 人工通道前置): fit=True 且六维齐备且每维 ≥ 下限.

    布尔值不得冒充分数 (``type(v)`` 判定, True/False 直接拒); 缺维/非数值一律
    视为未全绿 —— 证据不足的候选不得借"人工通道"名义入池。
    """
    if not isinstance(verdict, dict) or verdict.get("fit") is not True:
        return False
    dims = verdict.get("dims")
    if not isinstance(dims, dict):
        return False
    values: list[float] = []
    for dim in SIX_DIMS:
        value = dims.get(dim)
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            return False
        values.append(float(value))
    return min(values) >= SIX_DIM_GREEN_MIN


def second_signature_gap(
    st: Any, code: str, hyp: dict[str, Any] | None, *, as_of: _dt.date | None = None
) -> str | None:
    """人工第二签硬闸: 齐备返回 None, 否则返回 ``no_second_signature``.

    绑定当前假设版本 —— 假设修订后旧第二签版本不匹配即失效, 必须重新签署
    (REQ-L-011「假设更新后旧签失效」)。

    ``as_of`` 透传 ``IntelStore.lt_second_signature_ok`` 的历史时点窗口
    (pit-repro-20260928 F-1④): 历史回放须传 biz_date, 免吸入之后补签的第二签;
    不传时行为与历史版本逐字节一致 (生产前向零变化)。
    """
    from my_trader_pkg.intel.store import lt_hypothesis_version

    hypothesis_id = str((hyp or {}).get("hypothesis_id") or "")
    version = lt_hypothesis_version(hyp)
    if not hypothesis_id or not version:
        return REASON_NO_SECOND_SIGNATURE
    if st.lt_second_signature_ok(code, hypothesis_id, version, as_of=as_of):
        return None
    return REASON_NO_SECOND_SIGNATURE


def manual_only_gap(
    entry_payload: dict[str, Any] | None, score: dict[str, Any] | None
) -> str | None:
    """自动通道的重组并购型结构闸 (SPEC §6.2/§14-6, REQ-L-023).

    评分行 path_type ∈ ``PATH_MANUAL_ONLY`` 或条目 payload 已标 ``manual_only``
    → 自动通道恒拒 (原因 ``manual_only_channel``); 人工通道见本模块晋级批
    (六维全绿 + 双签齐备)。None = 非人工通道标的, 自动通道可继续判定。
    """
    payload = entry_payload or {}
    if bool(payload.get("manual_only")) or manual_only_path(
        str((score or {}).get("path_type") or "")
    ):
        return REASON_MANUAL_ONLY
    return None


# ---------------------------------------------------------------------------
# 初筛候选收集 (近 N 日 lt_primary 文件 + 库内 lt_primary admitted 留痕)
# ---------------------------------------------------------------------------
def _normalize_code(value: Any) -> str:
    return str(value or "").split(".")[0].strip()


def collect_primary_candidates(
    cfg: Any,
    st: Any,
    biz_date: _dt.date,
    *,
    lookback_days: int = PRIMARY_LOOKBACK_DAYS,
) -> dict[str, Any]:
    """近 N 日 lt_primary 入围候选 (文件为准, 库内 admit 留痕补缺).

    只取 ``final.admitted is True`` 的入围条目 (软上限外观察者不在此列);
    同码多日命中取最近一日读数; 文件缺失 (未跑 lt_scan/产物被清) 时以库内
    ``pool_admission_log`` 的 lt_primary admitted 行兜底, 兜底行无评分/路径
    读数 (诚实留空, 由评分行补齐), 返回:
    ``{"candidates": [...], "files_n": n, "ledger_n": n, "degraded_reason": str}``。
    """
    window = max(1, int(lookback_days))
    cutoff = (biz_date - _dt.timedelta(days=window - 1)).isoformat()
    candidates: dict[str, dict[str, Any]] = {}
    files_n = 0
    for offset in range(window):
        day = biz_date - _dt.timedelta(days=offset)
        path = cfg.lt_dir / f"lt_primary_{day.strftime('%Y%m%d')}.json"
        if not path.exists():
            continue
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError) as e:
            logger.warning("lt_primary 产物不可读, 跳过 %s: %r", path.name, e)
            continue
        entries = payload.get("entries") if isinstance(payload, dict) else None
        if not isinstance(entries, list):
            logger.warning("lt_primary 产物 entries 非列表, 跳过 %s", path.name)
            continue
        files_n += 1
        for item in entries:
            if not isinstance(item, dict):
                continue
            raw_final = item.get("final")
            final: dict[str, Any] = raw_final if isinstance(raw_final, dict) else {}
            if final.get("admitted") is not True:
                continue
            code = _normalize_code(item.get("code"))
            if len(code) != 6 or not code.isdigit():
                continue
            raw_reviews = item.get("reviews")
            reviews: dict[str, Any] = raw_reviews if isinstance(raw_reviews, dict) else {}
            raw_scan = reviews.get("lt_scan")
            scan: dict[str, Any] = raw_scan if isinstance(raw_scan, dict) else {}
            # 先到先得: 外层 offset 升序 → 同码保留最近一日的读数
            candidates.setdefault(
                code,
                {
                    "code": code,
                    "primary_date": day.isoformat(),
                    "score": scan.get("score"),
                    "path_type": str(scan.get("path_type") or ""),
                    "needs_review": bool(final.get("needs_review")),
                    "source": "primary_file",
                },
            )
    ledger_n = 0
    # 同码多日命中取**最近一日**（与文件通道同口径）：admission_dates 升序返回，
    # 倒序遍历后 setdefault 先到先得 = 最近一日（AUD-20261207-lt-mt-pool-audit B-02）。
    for day in reversed(st.admission_dates(limit=window)):
        if day.isoformat() < cutoff:
            continue
        for row in st.admission_rows(day, "lt_primary"):
            if str(row.get("decision") or "") != "admitted":
                continue
            ledger_n += 1
            code = _normalize_code(row.get("code"))
            if len(code) != 6 or not code.isdigit() or code in candidates:
                continue
            candidates[code] = {
                "code": code,
                "primary_date": str(row.get("biz_date") or day.isoformat()),
                "score": None,
                "path_type": "",
                "needs_review": None,
                "source": "admission_ledger",
            }
    ordered = sorted(
        candidates.values(), key=lambda c: (str(c["primary_date"]), c["code"]), reverse=True
    )
    degraded_reason = ""
    if not ordered:
        degraded_reason = (
            f"近 {window} 日无 lt_primary 入围候选 (未跑 lt_scan 或产物已过期)"
            if files_n == 0
            else f"近 {window} 日 lt_primary 产物均无入围候选 (admitted)"
        )
    return {
        "candidates": ordered,
        "files_n": files_n,
        "ledger_n": ledger_n,
        "degraded_reason": degraded_reason,
    }


def candidate_scope(
    cfg: Any,
    st: Any,
    biz_date: _dt.date,
    *,
    lookback_days: int = PRIMARY_LOOKBACK_DAYS,
) -> dict[str, str]:
    """第二签可签域 (cli sign 校验用): code → 域描述.

    活跃 watch/core 条目 + 近 N 日 lt.primary 入围候选 (含库内留痕兜底) ——
    第二签只对长线池域内标的开放, 防止对无关代码刷签污染审批台账。
    """
    scope: dict[str, str] = {}
    for entry in st.lt_pool_entries(active_only=True):
        scope[str(entry["code"])] = f"lt.{entry['layer']} 活跃条目"
    for cand in collect_primary_candidates(cfg, st, biz_date, lookback_days=lookback_days)[
        "candidates"
    ]:
        scope.setdefault(cand["code"], f"lt.primary 入围候选 ({cand['primary_date']})")
    return scope


# ---------------------------------------------------------------------------
# 六维快审 (默认真实实现; 测试注入假函数)
# ---------------------------------------------------------------------------
def _candidate_pack(code: str, hyp: dict[str, Any] | None, score: dict[str, Any] | None) -> str:
    """初筛候选证据包: 只喂库内真实读数 (评分行 + 人工假设), 无读数即留白."""
    parts: list[str] = [code]
    if score is not None:
        total = score.get("total_score")
        total_text = f"{float(total):.1f}" if isinstance(total, (int, float)) else "缺"
        parts.append(f"五维总分 {total_text} 路径 {score.get('path_type') or '?'}")
    if hyp is not None:
        parts.append(f"逻辑: {str(hyp.get('thesis') or '')[:120]}")
        catalysts = hyp.get("catalysts") or []
        if catalysts:
            parts.append("催化剂: " + "; ".join(str(c) for c in catalysts[:4]))
        falsify = hyp.get("falsify") or []
        if falsify:
            parts.append("证伪条件: " + "; ".join(str(f) for f in falsify[:4]))
    return " | ".join(parts)


def default_review_fn(
    cfg: Any,
) -> Callable[[str, dict[str, Any] | None, dict[str, Any] | None], dict[str, Any] | None]:
    """默认真实六维快审: 逐只候选的 DSH 快审 (tier=flash, temperature=0).

    口径来源: ``lt.review.run_lt_review`` 是**批形态**公开入口 (面向 lt.watch
    常驻成员), 没有单码快审 API; 本函数按该模块的公开行为同口径实现初筛候选
    的逐只快审 (同 preset ``h4_long_deep`` / 同六维 / 同诚实降级), 权威口径仍在
    review 模块 —— 若 review 后续提供单码入口, 本函数应改为委托。
    LLM 不可用/解析失败 → 返回 None (调用方诚实降级, 不伪造判定)。
    """
    timeout = float(getattr(cfg, "lt_review_timeout", 120.0))

    def review(
        code: str, hyp: dict[str, Any] | None, score: dict[str, Any] | None
    ) -> dict[str, Any] | None:
        import my_trader_pkg.intel.llm as llm
        from my_trader_pkg.intel.high_pool import load_preset, parse_research_verdicts

        preset = load_preset(_REVIEW_PRESET)
        system = (
            f"{preset}\n\n长线初筛候选六维快审 (盘后, 无时限压力): 零工具调用, "
            f"只基于下方候选证据包逐只输出六维判定; 证据不足如实保守, 禁止编造。"
            f"{_REVIEW_INSTRUCTION}"
        )
        try:
            text = llm.call(
                system,
                "候选证据包:\n" + _candidate_pack(code, hyp, score),
                tier="flash",
                max_tokens=2048,
                timeout=timeout,
                temperature=_REVIEW_TEMPERATURE,
                retries=0,
            )
        except llm.IntelLLMUnavailable as e:
            logger.warning("%s LLM 不可用: %s", _REVIEW_ROLE, e)
            return None
        return parse_research_verdicts(text, required_dims=SIX_DIMS).get(code)

    return review


def _active_hypothesis(st: Any, code: str) -> dict[str, Any] | None:
    """code 的活跃逻辑假设 (最近登记者优先); 无 → None (无假设不入研究)."""
    rows = st.lt_hypotheses_list(code=code, status="active")
    return rows[-1] if rows else None


def promote_primary_candidates(
    cfg: Any,
    today: _dt.date | None = None,
    *,
    store: Any = None,
    review_fn: Callable[[str, dict[str, Any] | None, dict[str, Any] | None], dict[str, Any] | None]
    | None = None,
    lookback_days: int = PRIMARY_LOOKBACK_DAYS,
    max_candidates: int | None = None,
) -> dict[str, Any]:
    """lt_primary 入围候选 → 六维快审 → watch 门槛 → 双签 → lt.watch 晋级批.

    review_fn 为逐只快审注入点 (测试注入假函数; 缺省走 ``default_review_fn``)。
    返回 ``{ok, degraded, message, stats}`` (与 lt_scan/lt_core 同形态), 产物
    ``lt_dir/lt_promote_<YYYYMMDD>.json`` 记录每只候选的走向 (含跳过与降级)。
    """
    from my_trader_pkg.intel.store import IntelStore, lt_hypothesis_version

    biz_date = business_day(today)
    own = store is None
    st = store or IntelStore(cfg.db_path)
    review = review_fn or default_review_fn(cfg)
    try:
        collected = collect_primary_candidates(
            cfg, st, biz_date, lookback_days=max(1, int(lookback_days))
        )
        candidates: list[dict[str, Any]] = collected["candidates"]
        limit = int(max_candidates if max_candidates is not None else cfg.lt_primary_soft_cap)

        watch_all = st.lt_pool_entries(layer="watch", active_only=False)
        active_codes = {str(e["code"]) for e in watch_all if not e.get("exited_at")}
        exited_codes = {str(e["code"]) for e in watch_all if e.get("exited_at")}
        # 同日同层留痕去重 (重跑不刷噪声): (decision, reason) 未变不重复写
        previous = {
            str(row["code"]): (str(row["decision"]), str(row["reason"]))
            for row in st.admission_rows(biz_date, "lt_watch")
        }
        counts = {
            "candidates_n": 0,
            "already_watch": 0,
            "exit_respected": 0,
            "cooldown": 0,
            "no_hypothesis": 0,
            "no_score": 0,
            STALE_SCORE: 0,
            "review_rejected": 0,
            "review_failed": 0,
            "manual_only_rejected": 0,
            "gate_rejected": 0,
            "no_second_signature": 0,
            "admitted": 0,
            "admitted_manual": 0,
        }
        entries: list[dict[str, Any]] = []
        pending: list[tuple[str, str, str, str, str, str]] = []
        review_attempts = 0
        review_ok = 0

        def _record(
            cand: dict[str, Any], decision: str, reason: str, **extra: Any
        ) -> dict[str, Any]:
            item = {
                "code": cand["code"],
                "primary_date": cand["primary_date"],
                "source": cand["source"],
                "decision": decision,
                "reason": reason,
            }
            item.update(extra)
            entries.append(item)
            return item

        def _log(code: str, decision: str, reason: str, payload: dict[str, Any]) -> None:
            """准入/淘汰留痕 (层 lt_watch); 同日同码同决定同原因不重复写."""
            if previous.get(code) == (decision, reason):
                return
            previous[code] = (decision, reason)
            pending.append(
                (
                    biz_date.isoformat(),
                    "lt_watch",
                    code,
                    decision,
                    reason,
                    json.dumps(payload, ensure_ascii=False, allow_nan=False, sort_keys=True),
                )
            )

        for cand in candidates:
            # 缺分与陈旧只记待复核，不占可继续判定候选的名额。
            if counts["candidates_n"] >= limit + counts["no_score"] + counts[STALE_SCORE]:
                break
            counts["candidates_n"] += 1
            code = cand["code"]
            if code in active_codes:
                counts["already_watch"] += 1
                _record(cand, "skipped", REASON_SKIP_ALREADY)
                continue
            # 已人工退出 → 保留退出态与留痕, 不复活 (纪律同 seed_watch)
            if code in exited_codes:
                counts["exit_respected"] += 1
                logger.info("lt.watch 晋级跳过 %s: 已人工退出, 不复活 (留痕保留)", code)
                _record(cand, "skipped", REASON_SKIP_EXIT)
                continue
            # 冷却期内 → 不入池 (§8.2)
            blocked_until = st.reentry_blocked(code, REENTRY_THEME, biz_date.isoformat())
            if blocked_until:
                counts["cooldown"] += 1
                _record(cand, "rejected", REASON_COOLDOWN, detail=f"再入冷却至 {blocked_until}")
                _log(code, "rejected", REASON_COOLDOWN, {"cooldown_until": blocked_until})
                continue

            hyp = _active_hypothesis(st, code)
            score = st.lt_latest_score(code, before=biz_date)
            path_type = str(cand.get("path_type") or (score or {}).get("path_type") or "")
            if hyp is None:
                # 无逻辑假设 = 研究无从开展 (thesis/催化剂/证伪条件全缺), 诚实不入;
                # 这是需要人工补假设的真实阻塞, 不是基础设施故障 → 留痕可审计
                counts["no_hypothesis"] += 1
                _record(cand, "rejected", REASON_NO_HYPOTHESIS, path_type=path_type)
                _log(code, "rejected", REASON_NO_HYPOTHESIS, {"path_type": path_type})
                continue
            if score is not None and score_is_stale(
                score, biz_date, cfg.lt_core_score_max_age_days
            ):
                counts[STALE_SCORE] += 1
                _record(cand, "degraded", STALE_SCORE)
                continue
            score_payload = (score or {}).get("payload") or {}
            manual_only = manual_only_gap(score_payload, {"path_type": path_type}) is not None
            if score is None or score.get("total_score") is None:
                if not manual_only:
                    counts["no_score"] += 1
                    _record(cand, "degraded", "no_score", path_type=path_type)
                    continue
                score = None

            verdict: dict[str, Any] | None
            review_attempts += 1
            try:
                verdict = review(code, hyp, score)
            except Exception as e:  # 注入/LLM 边界异常一律降级, 不炸整批也不当否决
                logger.warning("六维快审异常 (%s): %s", type(e).__name__, e)
                verdict = None
            if verdict is None:
                # 未做实质判定 (LLM 不可用/解析失败) → 不进台账、不判淘汰
                # (对齐 lt_review 2026-09-09 #4910 P2 纪律)
                counts["review_failed"] += 1
                _record(
                    cand,
                    "degraded",
                    "review_no_verdict",
                    detail="六维快审未产出 (LLM 不可用/解析失败), 未做实质判定",
                )
                continue
            review_ok += 1
            fit = verdict.get("fit") is True
            dims = verdict.get("dims") if isinstance(verdict.get("dims"), dict) else {}
            review_out = {
                "fit": fit,
                "score": verdict.get("score"),
                "dims": dims,
                "reason": str(verdict.get("reason") or ""),
                "manual_only": bool(manual_only),
            }
            if not fit:
                counts["review_rejected"] += 1
                _record(cand, "rejected", REASON_REVIEW_REJECTED, review=review_out)
                _log(code, "rejected", REASON_REVIEW_REJECTED, {"review": review_out})
                continue
            if manual_only and not six_dim_green(verdict):
                # 重组并购型仅人工通道: 六维未全绿 → 自动通道与人工通道都不放行
                counts["manual_only_rejected"] += 1
                _record(
                    cand,
                    "rejected",
                    REASON_MANUAL_ONLY,
                    detail="重组并购型仅人工通道 (§6.2): 六维未全绿",
                    review=review_out,
                )
                _log(
                    code,
                    "rejected",
                    REASON_MANUAL_ONLY,
                    {"review": review_out, "detail": "six_dim_not_green"},
                )
                continue

            price = score_payload.get("price")
            upside = three_multiplier(
                eps_bull=hyp.get("eps_bull"),
                eps_neutral=hyp.get("eps_neutral"),
                eps_bear=hyp.get("eps_bear"),
                pe_target=hyp.get("pe_target"),
                pe_bear=hyp.get("pe_bear"),
                price=price if isinstance(price, (int, float)) else None,
            )
            if not manual_only:
                passed, gate_reason = watch_gate(cfg, upside.get("neutral"))
                if not passed:
                    reason = f"{GATE_REASON_PREFIX}{gate_reason}"
                    counts["gate_rejected"] += 1
                    _record(cand, "rejected", reason, review=review_out, upside=upside)
                    _log(code, "rejected", reason, {"review": review_out, "upside": upside})
                    continue

            hypothesis_id = str(hyp.get("hypothesis_id") or "")
            version = lt_hypothesis_version(hyp)
            # 第一签 = 六维研究结论 (过审且已过门槛才落痕: 台账里的 approve
            # 一律表示"研究侧通过, 待人工第二签", 不混淆"研究通过"与"已转正")
            first_id = st.lt_approval_add(
                code,
                hypothesis_id=hypothesis_id,
                hypothesis_version=version,
                stage=APPROVAL_STAGE_FIRST,
                decision="approve",
                signer=FIRST_SIGNER,
                layer="watch",
                note=(
                    f"六维快审通过 (score={review_out['score']})"
                    + ("; 重组并购人工通道" if manual_only else "")
                ),
            )
            gap = second_signature_gap(st, code, hyp)
            if gap:
                counts["no_second_signature"] += 1
                _record(
                    cand,
                    "rejected",
                    gap,
                    hypothesis_id=str(hyp.get("hypothesis_id") or ""),
                    detail="六维/门槛已过, 缺人工第二签 (lt cli sign) 或旧签已随假设修订失效",
                    review=review_out,
                    approvals={"first": first_id},
                )
                _log(
                    code,
                    "rejected",
                    gap,
                    {"review": review_out, "hypothesis_version": version, "first_sign": first_id},
                )
                continue

            second_ids = [
                str(row["approval_id"])
                for row in st.lt_approvals_list(code=code, stage=APPROVAL_STAGE_SECOND)
            ]
            # 赛道身份随晋级写入（AUD-20261207-lt-mt-pool-audit B-03）：lt_core 只认
            # payload.sector_id 聚合行业可比 PE 与 30% 赛道帽，缺键会让该成员的上限
            # 与集中度护栏静默失效（评分行 sector_ids[0] 是唯一来源）。
            sector_ids = score_payload.get("sector_ids")
            payload: dict[str, Any] = {
                "promoted_from": "lt_primary",
                "sector_id": str(sector_ids[0])
                if isinstance(sector_ids, list) and sector_ids
                else "",
                "primary_date": cand["primary_date"],
                "promoted_at": biz_date.isoformat(),
                "path_type": path_type,
                "manual_only": bool(manual_only),
                # lt.watch 是「长线深度研究观察池」(SPEC §5.1; lt.* 全部
                # deployable=False): 观察语义恒真 —— 部署只走 lt.core → paper
                # → 人工四眼, 恒 True 防条目被误读为「已可部署」
                "observe_only": True,
                "promotion": "dual_signed",
                "review": review_out,
                "upside": upside,
                "price": price,
                "approvals": {"first": first_id, "second": second_ids},
                "hypothesis_version": version,
            }
            if manual_only:
                realize_due = (biz_date + _dt.timedelta(days=MANUAL_ONLY_REALIZE_DAYS)).isoformat()
                next_review = realize_due
                # 兑现时点退出登记 (REQ-L-023): next_review=兑现对照日,
                # 兑现不达标 (连续 2 季 <70%) 走 §8.3 earnings_miss 复核
                payload["realize_due"] = realize_due
                payload["exit_reason_on_realize_miss"] = EXIT_EARNINGS_MISS
                payload["numeric_gate"] = "exempt_manual_channel"
            else:
                next_review = (biz_date + _dt.timedelta(days=DEFAULT_NEXT_REVIEW_DAYS)).isoformat()
            st.lt_pool_upsert(
                code,
                "watch",
                hypothesis_id=hypothesis_id,
                entered_at=biz_date.isoformat(),
                next_review=next_review,
                payload=payload,
            )
            reason = REASON_ADMITTED_MANUAL if manual_only else ""
            counts["admitted"] += 1
            if manual_only:
                counts["admitted_manual"] += 1
            _record(
                cand,
                "admitted",
                reason,
                hypothesis_id=hypothesis_id,
                review=review_out,
                next_review=next_review,
                approvals={"first": first_id, "second": second_ids},
            )
            _log(
                code,
                "admitted",
                reason,
                {
                    "review": review_out,
                    "next_review": next_review,
                    "manual_only": bool(manual_only),
                },
            )

        if pending:
            st.log_admissions(pending)
        overflow = len(candidates) - counts["candidates_n"]
        cfg.lt_dir.mkdir(parents=True, exist_ok=True)
        path = cfg.lt_dir / f"lt_promote_{biz_date.strftime('%Y%m%d')}.json"
        # 整批无实质判定 (无候选 / 快审全线未产出) → degraded 显式标注
        missing_input = counts["no_score"] + counts[STALE_SCORE]
        no_verdict = review_attempts > 0 and review_ok == 0
        degraded = counts["candidates_n"] == 0 or bool(missing_input) or no_verdict
        atomic_write_json(
            path,
            {
                "date": biz_date.isoformat(),
                "generated_at": _project_as_cn(_dt.datetime.now(tz=_dt.UTC)).isoformat(),
                "meta": {
                    "engine": "lt.promotion",
                    "llm_enabled": review_ok > 0,
                    "lookback_days": max(1, int(lookback_days)),
                    "primary_files_n": collected["files_n"],
                    "primary_ledger_rows_n": collected["ledger_n"],
                },
                "degraded": degraded,
                "counts": counts,
                "entries": entries,
            },
        )
        degrade_note = collected["degraded_reason"]
        if missing_input:
            degrade_note = (
                f"缺评分 {counts['no_score']} 只，评分陈旧 {counts[STALE_SCORE]} 只，待复核"
            )
        elif no_verdict:
            degrade_note = "六维快审全线未产出 (LLM 不可用/解析失败), 本批未做实质判定"
        rejected_total = (
            counts["cooldown"]
            + counts["no_hypothesis"]
            + counts["review_rejected"]
            + counts["manual_only_rejected"]
            + counts["gate_rejected"]
            + counts["no_second_signature"]
        )
        message = (
            f"lt_promote 完成: 初筛候选 {counts['candidates_n']} 只"
            + (f" (上限外 {overflow} 只待下批)" if overflow else "")
            + f", 晋级 lt.watch {counts['admitted']} 只"
            f" (人工通道 {counts['admitted_manual']}), 拒 {rejected_total} 只,"
            f" 降级 {counts['review_failed']} 只, 跳过 {counts['already_watch'] + counts['exit_respected']} 只"
            f" → {path}"
        )
        if degrade_note:
            message = f"{message}; {degrade_note}"
        return {
            "ok": True,
            "degraded": degraded,
            "message": message,
            "stats": {
                **counts,
                "overflow": overflow,
                "primary_files_n": collected["files_n"],
                "primary_ledger_rows_n": collected["ledger_n"],
                "llm_used": review_ok > 0,
                "path": str(path),
                "degraded_reason": degrade_note,
            },
        }
    finally:
        if own:
            st.close()


__all__ = [
    "APPROVAL_DECISIONS",
    "APPROVAL_STAGE_FIRST",
    "APPROVAL_STAGE_SECOND",
    "APPROVAL_STAGES",
    "DEFAULT_NEXT_REVIEW_DAYS",
    "FIRST_SIGNER",
    "MANUAL_ONLY_REALIZE_DAYS",
    "MONTHLY_LOOKBACK_DAYS",
    "PRIMARY_LOOKBACK_DAYS",
    "REASON_ADMITTED_MANUAL",
    "REASON_COOLDOWN",
    "REASON_MANUAL_ONLY",
    "REASON_NO_HYPOTHESIS",
    "REASON_NO_SECOND_SIGNATURE",
    "REASON_REVIEW_REJECTED",
    "REASON_SKIP_ALREADY",
    "REASON_SKIP_EXIT",
    "SIX_DIMS",
    "SIX_DIM_GREEN_MIN",
    "candidate_scope",
    "collect_primary_candidates",
    "default_review_fn",
    "manual_only_gap",
    "manual_only_path",
    "promote_primary_candidates",
    "second_signature_gap",
    "six_dim_green",
]
