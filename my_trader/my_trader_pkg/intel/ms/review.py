"""中短线池周度快评批 (SPEC 20260909 §5.4/§7.3, P3).

对 ms.scan 候选 (引擎 A/B 评分命中) ∪ 信号命中 (弱转强/晋级/共振) ∪ H2 快审
admitted (origin=h2) 跑 DSH 五维快评 (purity/landmine/emotion/identity/catalyst
口径), 输出 fit 判定 → 双签第一签建议. 复用高级池证据包模式, 零工具调用单次
批量判定; LLM 不可用/解析失败 → failed=True 诚实降级 (与 mt_review 同纪律).

候选域截断口径 (2026-09-11 审计 §7#6 / N9): 候选按**分层优先级**排序
(池 core > 池 watch > active 假设 > H2 快审 > 信号命中 > ms_scores 总分降序 >
码序兜底), 截断只丢最低层 —— 禁止按码序截断 (60/68 开头系统性最后入选,
科创板 20cm 恰是连板龙头高发区); 截断发生即 logger.warning + 落
``n_candidates_total`` / ``n_truncated`` 留痕 (防「静默丢样本」)。

H2 快审产物接线 (§14#4 裁决, 去重合并 + 只打标不加分): H2 (horizon 中线池,
09:29 前高级池 admitted 的零工具极简快审) 当日 admitted 码并入候选, 打
``origin=h2`` 标记写入该候选 ``payload.evidence`` (作 DSH 快评上下文)；
同票当日已被引擎 A/B 独立命中 → 合并为一条候选 (防双重计数)；
H2 记录**不进五维评分** (不改 dims/total_score)；产物读不到 → 诚实跳过。

双签语义 (§5.4): fit=True 不改变任何池成员；人工 approve 校验同一假设与
评分后才进入 watch/core。event_pulse 仅从已有人工假设进入复核。

另含**排雷否决闸 ①–④ 机械判定** (§6.1, 2026-09-11 第二轮审计补生产者):
``landmine_verdicts`` / ``landmine_document_hits`` / ``landmine_payload_fields``
/ ``landmine_admission_row`` —— 与 DSH 快评的 landmine 维共用同一 payload
字段口径 (``landmine_hit``), 由 ms_scan 装配消费 (见各函数 docstring)。

产物: ms_reviews 事实表 + ms_dir/reviews/ms_review_YYYYMMDD.json 投影。
"""

from __future__ import annotations

import datetime as _dt
import hashlib
import json
import logging
import math
from contextlib import ExitStack
from typing import Any, Callable, Iterable, cast

from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.intel.pool_core_commit import score_is_stale
from my_trader_pkg.intel.source_registry import business_day
from my_trader_pkg.intel.high_pool import load_preset
from my_trader_pkg.intel.ms.review_publication import (
    ms_review_publication_lock,
    read_review_failure,
    review_failure_path,
    update_review_key_hold,
)

logger = logging.getLogger("intel.ms.review")

_PRESET = "ms_review.md"
_ROLE_NAME = "中短线五维快评官"
_TEMPERATURE = 0.0
_INSTRUCTION = (
    '输出 {"verdicts":[{"code","fit":true|false,"score":0.0-1.0,'
    '"dims":{"purity":0-1,"landmine":0-1,"emotion":0-1,"identity":0-1,'
    '"catalyst":0-1},"landmine_hit":true|false,"evidence":["候选证据ID"],'
    '"reason":"≤60字"}]} —— 逐只判定中短线翻倍逻辑适配性; '
    "证据不足的维度保守给低分并在 reason 注明, 禁止编造; 事件脉冲型标 "
    "人工立项的事件脉冲型可以复核；所有 fit 仅为建议，入池仍需人工审批。"
)


def _evidence_id(code: str) -> str:
    return f"call_rule_ms_review_{code.split('.')[0]}"


def _hypothesis_visible(hypothesis: dict[str, Any], biz_date: _dt.date) -> bool:
    """仅返回当时已存在的当前版本；无版本历史时不把后来的修订冒充旧事实。"""
    try:
        created = _dt.date.fromisoformat(str(hypothesis.get("created_at") or "")[:10])
        updated_at = hypothesis.get("updated_at")
        # store 的首次创建 updated_at=NULL，表示尚未发生修订。
        updated = created if updated_at is None else _dt.date.fromisoformat(str(updated_at)[:10])
    except ValueError:
        logger.debug("假设时间缺失或非法，按不可见处理: %s", hypothesis.get("hypothesis_id"))
        return False
    return created <= updated <= biz_date


# 候选分层 (N9, 2026-09-11 审计 §7#6): 层序即截断优先级 —— 池成员 > active 假设
# > H2 快审 > 信号命中 > 机械总分降序. 机械可解释, 不引入新口径.
_LAYER_POOL_CORE = "pool_core"
_LAYER_POOL_WATCH = "pool_watch"
_LAYER_HYPOTHESIS = "hypothesis"
_LAYER_H2 = "h2"
_LAYER_SIGNAL = "signal"
_LAYER_SCORE = "score"
_LAYER_ORDER = (
    _LAYER_POOL_CORE,
    _LAYER_POOL_WATCH,
    _LAYER_HYPOTHESIS,
    _LAYER_H2,
    _LAYER_SIGNAL,
    _LAYER_SCORE,
)
# H2 = horizon 中线池 (h2_mid.md 中线催化官, hold_hint 2-8w; SPEC §14#4)
_H2_HORIZON = "mid"
_H2_ORIGIN = "h2"


def _h2_evidence(cfg: Any, biz_date: _dt.date) -> dict[str, dict[str, Any]]:
    """H2 仅从显式时点的同一份已验证文档取得准入和展示证据。"""
    from my_trader_pkg.intel.pool_universe_provider import load_universe

    result = load_universe(
        "horizon_mid",
        biz_date,
        data_dir=cfg.data_dir,
        as_of=_dt.datetime.now(tz=_dt.UTC),
        selection="as_of",
    )
    if not result.usable:
        logger.info("H2 快审来源不可用: status=%s note=%s", result.status.value, result.note)
        return {}
    selected = {record.code for record in result.records}
    return {
        entry["code"].split(".")[0]: {
            "origin": _H2_ORIGIN,
            "hold_hint": entry["final"].get("hold_hint"),
            "grade": entry["final"].get("grade"),
            "position_cap": entry["final"].get("position_cap"),
            "source": result.provenance["file_name"],
            "snapshot_id": result.provenance["snapshot_id"],
            "payload_hash": result.provenance["payload_hash"],
        }
        for entry in result.entries
        if entry["code"].split(".")[0] in selected
    }


def _candidate_layers(
    st: Any, biz_date: _dt.date, *, h2_codes: Iterable[str] = (), max_age: int | None = None
) -> dict[str, list[str]]:
    """候选域分层收集 (层序 = 截断优先级; 跨层去重保留首次出现)。

    ① 池成员 (core > watch) 与 active 假设命中 (已准入/已立项 = 最强信号);
    ② H2 快审 admitted (上游池准入衍生, 同属「已准入」类);
    ③ 信号命中 (弱转强/晋级/共振, 命中种类多者先, 同数按码序);
    ④ ms_scores 最近一期总分降序 (排序权威 = ``_rank_candidates``;
       无评分码按码序排尾; 评分超龄 max_age 者不入层, 码入 ``score_stale``)。无候选 → 各层空 (诚实空跑)。
    """
    from my_trader_pkg.intel.ms.catalyst import SIGNAL_TYPES

    iso = biz_date.isoformat()
    layers: dict[str, list[str]] = {name: [] for name in _LAYER_ORDER}
    seen: set[str] = set()

    def push(layer: str, code: Any) -> None:
        text = str(code or "")
        if text and text not in seen:
            seen.add(text)
            layers[layer].append(text)

    entries = st.ms_pool_entries(active_only=True)
    core = [e for e in entries if str(e.get("layer")) == "core"]
    watch = [e for e in entries if str(e.get("layer")) != "core"]
    for e in (*core, *watch):
        if str(e.get("entered_at") or "")[:10] <= iso:
            push(
                _LAYER_POOL_CORE if str(e.get("layer")) == "core" else _LAYER_POOL_WATCH,
                e.get("code"),
            )
    for h in st.ms_hypotheses_list(status="active"):
        if _hypothesis_visible(h, biz_date):
            push(_LAYER_HYPOTHESIS, h.get("code"))
    for code in h2_codes:
        push(_LAYER_H2, code)
    hits: dict[str, int] = {}
    for stype in SIGNAL_TYPES:
        for r in st.mt_signals_rows(signal_type=stype, since=biz_date - _dt.timedelta(days=7)):
            if str(r["biz_date"])[:10] <= iso:
                code = str(r["code"])
                hits[code] = hits.get(code, 0) + 1
    for code in sorted(hits, key=lambda c: (-hits[c], c)):
        push(_LAYER_SIGNAL, code)
    scored = [
        str(row["code"])
        for d in st.ms_score_dates(limit=1, before=biz_date)
        for row in st.ms_scores_rows(d)
    ]
    ranked = _rank_candidates(st, scored, before=biz_date, max_age_days=max_age)
    for code in ranked:
        push(_LAYER_SCORE, code)
    layers["score_stale"] = sorted(set(scored) - set(ranked))  # MS-N05 评分过期
    return layers


def _candidate_codes(
    st: Any,
    biz_date: _dt.date,
    *,
    h2_codes: Iterable[str] = (),
    max_age: int | None = None,
    stale_out: list[str] | None = None,
) -> list[str]:
    """候选域 = 分层优先级拼接去重 (N9 截断口径见 ``_candidate_layers``)."""
    layers = _candidate_layers(st, biz_date, h2_codes=h2_codes, max_age=max_age)
    if stale_out is not None:
        stale_out.extend(layers["score_stale"])
    return [code for name in _LAYER_ORDER for code in layers[name]]


def review_binding(score: dict[str, Any] | None, hyp: dict[str, Any] | None) -> dict[str, str]:
    """两签共用内容指纹：修订假设或评分后，旧复核不能继续授权。"""

    def digest(value: Any) -> str:
        return hashlib.sha256(
            json.dumps(value, ensure_ascii=False, sort_keys=True, allow_nan=False).encode("utf-8")
        ).hexdigest()

    return {
        "hypothesis_id": str((hyp or {}).get("hypothesis_id") or ""),
        "hypothesis_hash": digest(hyp),
        "score_date": str((score or {}).get("biz_date") or ""),
        "score_hash": digest({k: v for k, v in (score or {}).items() if k != "snapshot_at"}),
    }


def _hypothesis(st: Any, code: str, biz_date: _dt.date) -> dict[str, Any] | None:
    candidates = [
        h
        for h in st.ms_hypotheses_list(code=code, status="active")
        if _hypothesis_visible(h, biz_date)
    ]
    return candidates[-1] if candidates else None


def _score_and_hypothesis(
    st: Any, code: str, biz_date: _dt.date
) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
    """单码的 (评分行, 假设) —— 评分按假设路径分型过滤取最新.

    双引擎 + 事件引擎同日同码可各留一行 (ms_scores 主键含 engine 维): 不按
    路径过滤会取到另一引擎的行, 使 ``review_binding`` 与审批期 (cli 按
    hypothesis.path_type 取行) 各自绑定不同快照, 复核恒判 binding_changed.
    """
    hyp = _hypothesis(st, code, biz_date)
    path_type = str((hyp or {}).get("path_type") or "")
    score = st.ms_latest_score(code, before=biz_date, path_type=path_type or None)
    return score, hyp


def _verdict(code: str, value: Any) -> dict[str, Any]:
    """不把字符串真假、非有限分数或无证据结论当成有效签名。"""
    failed: dict[str, Any] = {
        "fit": False,
        "score": None,
        "dims": {},
        "landmine_hit": None,
        "reason": "复核缺失或格式非法",
        "failed": True,
        "evidence": [],
    }
    if not isinstance(value, dict) or type(value.get("fit")) is not bool:
        return failed
    dims = value.get("dims")
    evidence = value.get("evidence")
    if not isinstance(dims, dict) or type(value.get("landmine_hit")) is not bool:
        return failed
    numbers: list[Any] = [
        value.get("score"),
        *(dims.get(k) for k in ("purity", "landmine", "emotion", "identity", "catalyst")),
    ]
    if any(type(v) not in (int, float) or not math.isfinite(v) or not 0 <= v <= 1 for v in numbers):
        return failed
    if not isinstance(evidence, list) or _evidence_id(code) not in evidence:
        return failed
    return {
        "fit": value["fit"] and not value["landmine_hit"],
        "score": float(numbers[0]),
        "dims": {
            k: float(dims[k]) for k in ("purity", "landmine", "emotion", "identity", "catalyst")
        },
        "landmine_hit": value["landmine_hit"],
        "reason": str(value.get("reason") or ""),
        "failed": False,
        "evidence": [_evidence_id(code)],
    }


def _candidate_pack(
    code: str,
    score: dict[str, Any] | None,
    hyp: dict[str, Any] | None,
    h2_ev: dict[str, Any] | None = None,
) -> str:
    """候选证据包 (五维快评输入): 机械评分/路径 + 逻辑假设 + 连板/题材/信号标记.

    H2 快审批注只作快评上下文 (SPEC §14#4: 只打标不加分) —— 不写入
    机械五维 dims/total_score。
    """
    parts: list[str] = [f"[{_evidence_id(code)}] {code}"]
    if score is not None:
        parts.append(
            f"总分 {float(score.get('total_score') or 0):.1f} 路径 {score.get('path_type') or '?'}"
        )
    payload = (score or {}).get("payload") or {}
    parts.append("机械事实: " + json.dumps(payload, ensure_ascii=False, allow_nan=False))
    if payload.get("board_count"):
        parts.append(f"连板 {payload.get('board_count')} 板")
    if payload.get("resonance"):
        parts.append(f"板块共振 {payload.get('resonance')} 只")
    if payload.get("theme_id"):
        parts.append(f"题材 {payload.get('theme_id')}")
    if h2_ev:
        parts.append("H2 快审批注: " + json.dumps(h2_ev, ensure_ascii=False, allow_nan=False))
    if hyp is not None:
        parts.append("假设事实: " + json.dumps(hyp, ensure_ascii=False, allow_nan=False))
        parts.append(f"逻辑: {str(hyp.get('thesis') or '')[:120]}")
        cats = hyp.get("catalysts") or []
        if cats:
            parts.append("催化剂: " + "; ".join(str(c) for c in cats[:4]))
    return " | ".join(parts)


# ============================================================================
# 排雷否决闸 ①–④ 机械判定 (SPEC §6.1「独立于评分, 一票否决, 不占权重」)
# ============================================================================
# 2026-09-11 第二轮审计缺口: 闸的**生产者**缺失 —— ``landmine_hit`` 只有
# review/cli 两个消费点 (DSH 定性 ⑤ 与审批闸), 扫描侧无机械判定, 候选可带着
# 立案/减持/质押公告进 watch/core。本节补机械半边: 逐码判定 → 命中写
# ``ms_scores.payload.landmine_hit=1`` (§6.1 原文留痕形态) + 准入留痕 rejected。
#
# 判据权威 (禁另立第二套关键词表):
# - ① 可投性 = ``tradability.check_entry`` 单实现 (与 cli 审批闸同源);
# - ②③④ = ``documents`` 表的 ``event_kind``/``direction`` —— 由 ``rules.py``
#   事件分类表 (含 B3 质押让渡守卫) 产出落库, ms 只消费已分类字段, 不做二次
#   关键词匹配 (口径与 ``st.regulatory`` 利空三族同源, 窗口同口径)。
#
# 诚实边界 (与 st.regulatory 同):
# - ③「重点监控/停牌核查」**公告文字口径无 rules 词表** (实测近 45 天含
#   「停牌/核查/重点监控」的标题均落「快讯/其他」中性档) → 机械可得面只有
#   「风险警示」kind 与 ① 的停牌/ST 事实; 文字口径仍由 DSH ⑤ 定性复核。
# - ④「接近警戒线」的量化阈值需持股/质押比例数据 (未接线) → 现为「有相关
#   公告即警戒」的粗口径, 登记为待数据面就绪的升级项。
# - ②「财务造假嫌疑」由「立案处罚」kind 覆盖 (立案调查类); 无独立人造词表。
# - 历史行按**当时分类器版本**落库: B3 质押让渡守卫 (2026-09-09) 之前的行可能
#   残留误标 (实机 603065 于 2026-08-20 的「解除质押」公告即被标 质押/利空) ——
#   闸只消费 PIT 窗口 [D-2, D] 的新行, 存量回补/重分类另议。

# 受控原因码 (SPEC §6.1 ①②③④ 一一对应; 落 log_admissions.reason 与 payload)
LANDMINE_TRADABILITY = "landmine_tradability"  # ① 可投性硬闸不通过
LANDMINE_INVESTIGATION = "landmine_investigation"  # ② 立案调查 / 财务造假嫌疑
LANDMINE_REGULATORY = "landmine_regulatory"  # ③ 监管重点监控 / 停牌核查
LANDMINE_HOLDING = "landmine_holding"  # ④ 商誉 / 质押 / 减持警戒
# 固定优先级 (① > ② > ③ > ④): 多命中时 ``reasons[0]`` 即准入留痕主因 (确定性)
LANDMINE_REASON_ORDER = (
    LANDMINE_TRADABILITY,
    LANDMINE_INVESTIGATION,
    LANDMINE_REGULATORY,
    LANDMINE_HOLDING,
)

# documents.event_kind → 受控原因码 (kind 词表 = rules.py 事件分类表, 不复制正文)
_LANDMINE_KIND_REASON: dict[str, str] = {
    # 立案调查 / 警示函 / 行政处罚 / 监管措施 / 问询函 (rules 归族口径)
    "立案处罚": LANDMINE_INVESTIGATION,
    "监管处罚": LANDMINE_INVESTIGATION,
    # 风险警示 (被实施风险警示及其进展) = ③ 机械可得面
    "风险警示": LANDMINE_REGULATORY,
    # 控股股东/董监高减持
    "减持": LANDMINE_HOLDING,
    # 质押 (含对外提供质押) / 商誉与资产减值
    "质押": LANDMINE_HOLDING,
    "资产减值": LANDMINE_HOLDING,
    "减值计提": LANDMINE_HOLDING,
    "计提减值": LANDMINE_HOLDING,
}
_LANDMINE_NEGATIVE_DIRECTION = "利空"
# 「成员资格类」可投性原因: 由调用方候选域 (in_investable 过滤) 承担, 本闸不据此
# 否决 (2026-09-11 轨道 C 装配接线: 快照行 PK 缺失在测试桩/并发重写态会误否决全
# 候选; 本闸补的是黑名单/限制名单/名称三闸, 见本节段首)。保留常量供审计追溯。
_LANDMINE_MEMBERSHIP_REASONS = frozenset({"not_in_universe", "not_investable", "detail_missing"})
# 窗口 [D-2 日历日, D] (下界取 min(D-2, 前一交易日): 长假后覆盖前一交易日)
_LANDMINE_WINDOW_DAYS = 2
# 情报源停更判定 (降级可观测): documents 最新 publish_date 早于 D-N 自然日 → 闸已暗
_LANDMINE_FEED_STALE_DAYS = 10


def _landmine_window_dates(biz_date: _dt.date) -> list[_dt.date]:
    """窗口日期列表 [min(D-2 日历日, 前一交易日), D] (与 st.regulatory 同口径)."""
    from my_trader_pkg.market.trading_session import previous_trading_day

    start = min(
        biz_date - _dt.timedelta(days=_LANDMINE_WINDOW_DAYS), previous_trading_day(biz_date)
    )
    dates: list[_dt.date] = []
    d = start
    while d <= biz_date:
        dates.append(d)
        d += _dt.timedelta(days=1)
    return dates


def _landmine_feed_stale(st: Any, biz_date: _dt.date) -> bool:
    """情报文档源是否疑似停更 (闸已暗 → 必须可观测).

    只读走 store 访问器 ``latest_document_publish_date`` (2026-09-12 收敛:
    原注释引的 ``st.regulatory`` ``st._conn`` 先例已被 B07/C 轨收敛, 本处
    同款收口 —— ms 域自此零 ``_conn``); 查询失败 → False (判不出停更就不
    声称停更, 不制造假告警); 表空 → True (源确实无产出)。
    """
    try:
        latest = st.latest_document_publish_date()
    except Exception:
        return False
    if not latest:
        return True
    try:
        return _dt.date.fromisoformat(latest[:10]) < (
            biz_date - _dt.timedelta(days=_LANDMINE_FEED_STALE_DAYS)
        )
    except ValueError:
        return False


def landmine_document_hits(
    st: Any, biz_date: _dt.date, codes: set[str]
) -> tuple[dict[str, list[dict[str, Any]]], tuple[str, ...]]:
    """②③④ 情报侧机械命中 ([D-2, D] 窗口, ``documents`` 已分类字段单权威).

    返回 ``(hits, skipped)``: ``hits`` = {code: [{reason, kind, title, publish_date}]};
    ``skipped`` 非空 (文档不可读 / 源停更) = 该闸本批已暗, 调用侧按 **fail-open**
    处理 (2026-08-21 用户裁决「不因数据缺失误杀」), 但已 WARNING 留痕 (降级可观测)。
    """
    hits: dict[str, list[dict[str, Any]]] = {}
    if not codes:
        return hits, ()
    if _landmine_feed_stale(st, biz_date):
        logger.warning(
            "排雷闸 ②③④ 情报源疑似停更 (documents 最新 publish_date < D-%d, biz_date=%s) "
            "→ 本批不否决 (fail-open), 该闸已暗",
            _LANDMINE_FEED_STALE_DAYS,
            biz_date.isoformat(),
        )
        return hits, ("documents_stale",)
    try:
        rows: list[dict[str, Any]] = []
        for d in _landmine_window_dates(biz_date):
            rows.extend(st.documents_on(d, direction=_LANDMINE_NEGATIVE_DIRECTION))
    except Exception as e:
        logger.warning(
            "排雷闸 ②③④ 情报读取失败 (biz_date=%s) → 本批不否决 (fail-open), 该闸已暗: %r",
            biz_date.isoformat(),
            e,
        )
        return hits, ("documents",)
    for r in rows:
        reason = _LANDMINE_KIND_REASON.get(str(r.get("event_kind") or ""))
        if reason is None:
            continue
        for sym in r.get("symbols") or []:
            code = str(sym).split(".")[0]
            if code in codes:
                hits.setdefault(code, []).append(
                    {
                        "reason": reason,
                        "kind": str(r.get("event_kind") or ""),
                        "title": str(r.get("title") or "")[:80],
                        "publish_date": str(r.get("publish_date") or ""),
                    }
                )
    return hits, ()


def landmine_verdicts(
    cfg: Any,
    st: Any,
    biz_date: _dt.date,
    codes: Any,
    *,
    xtdata: Any = None,
    packs: dict[str, dict[str, Any]] | None = None,
) -> dict[str, dict[str, Any]]:
    """排雷否决闸 ①–④ 逐码机械判定 (SPEC §6.1; 扫描侧生产者).

    - ① = ``tradability.check_entry`` (权威单实现): 扫描候选虽已过可投域快照
      (``in_investable``), 但快照**不含**黑名单/限制名单/名称三闸 (见
      ``tradability`` 模块 docstring「黑名单/限制名单闸不随快照降级」) —— 本闸
      补的正是这段;
    - ②③④ = ``landmine_document_hits`` (窗口内利空事件, 见上)。

    方向纪律 (**硬约束**): 只有机械命中证据才否决 (``hit=True``); 任一读数缺失/
    降级 → ``hit=False`` + ``degraded=True`` (fail-open, 不因数据缺失误杀), 同时
    已 WARNING 留痕。返回逐码 {hit, reasons, evidence, degraded, skipped},
    ``reasons`` 按 ``LANDMINE_REASON_ORDER`` 固定优先级去重排序。

    键 = **6 位裸码** (传入 ``600001.SH`` 亦归一; 与 ms_scores/pool_admission_log
    的裸码主键一致); ``degraded`` 只表示有闸降级, 与 ``hit`` 相互独立 (降级不否决)。
    """
    out: dict[str, dict[str, Any]] = {}
    normalized = {str(c).split(".")[0]: str(c) for c in codes if str(c)}
    if not normalized:
        return out
    doc_hits, doc_skipped = landmine_document_hits(st, biz_date, set(normalized))
    gw_thr = _landmine_goodwill_threshold(cfg)
    # ① 可投性: 取数/快照降级由 check_entry 自行 WARNING (tradability 纪律), 此处
    # 只把 skipped 汇总进逐码 degraded, 不改否决方向。
    from my_trader_pkg.intel.tradability import check_entry

    failed_n = 0
    first_err: Exception | None = None
    for code in sorted(normalized):
        reasons: set[str] = set()
        evidence: list[dict[str, Any]] = []
        skipped: list[str] = list(doc_skipped)
        try:
            verdict = check_entry(cfg, code, biz_date, store=st, xtdata=xtdata)
        except Exception as e:
            # ① 判不出 ≠ 命中: 记降级 + 批末 WARNING, 不否决 (fail-open) 且不抛穿
            # (调用侧日批纪律「失败不阻断」; 每码逐条告警会刷屏 → 批末聚合一次)
            failed_n += 1
            first_err = first_err if first_err is not None else e
            skipped.append("tradability")
        else:
            if verdict.banned:
                # 成员资格类原因 (not_in_universe/not_investable/detail_missing) 由
                # 调用方候选域 (ms_scan 的 in_investable 过滤, 同一 tradability 权威
                # _name_is_banned 产出) 承担 —— 本闸补的正是「快照不含」的黑名单/
                # 限制名单/名称三闸 (见本节段首 docstring)。universe_row PK 查与域
                # 读是同一事实的第二条取数路径, 快照一致时二者恒同; 快照被并发重写
                # 等不一致态下按 fail-open 不误杀 (与全闸「数据缺失不否决」同向)。
                real_reasons = [
                    r for r in verdict.reasons if str(r) not in _LANDMINE_MEMBERSHIP_REASONS
                ]
                if real_reasons:
                    reasons.add(LANDMINE_TRADABILITY)
                    evidence.extend(
                        {"kind": "tradability", "title": f"tradability:{r}", "publish_date": ""}
                        for r in real_reasons
                    )
                else:
                    logger.debug(
                        "排雷 ① 仅命中成员资格类原因 (候选域已承担), 不否决: code=%s reasons=%r",
                        code,
                        list(verdict.reasons),
                    )
            skipped.extend(verdict.skipped)
        for hit in doc_hits.get(code) or []:
            reasons.add(str(hit["reason"]))
            evidence.append(hit)
        # ④ 商誉腿 (SPEC §6.1 ④「商誉」; 2026-09-11 轨道 C 装配侧补): 数据源 =
        # 调用侧已加载的财务因子 packs[code]["factors"]["goodwill_ratio"]
        # (ms_scan 的 ms/catalyst.py 装载, 零新增 IO)。阈值缺失 / 因子非有限 /
        # 码不在 packs → 跳过该腿 (数据缺失不误杀, 与全闸 fail-open 同方向)。
        gw = _landmine_goodwill_ratio(packs, code)
        if gw_thr is not None and gw is not None and gw > gw_thr:
            reasons.add(LANDMINE_HOLDING)
            evidence.append(
                {
                    "kind": "goodwill",
                    "title": f"商誉/净资产 {gw:.4f} > {gw_thr}",
                    "publish_date": "",
                }
            )
        ordered = tuple(r for r in LANDMINE_REASON_ORDER if r in reasons)
        out[code] = {
            "hit": bool(ordered),
            "reasons": ordered,
            "evidence": tuple(evidence),
            "degraded": bool(skipped),
            "skipped": tuple(dict.fromkeys(skipped)),
        }
    if failed_n:
        logger.warning(
            "排雷闸 ① 可投性判定异常 %d/%d 码 (biz_date=%s) → 不否决 (fail-open), 该闸已暗: %r",
            failed_n,
            len(normalized),
            biz_date.isoformat(),
            first_err,
        )
    return out


def _landmine_goodwill_threshold(cfg: Any) -> float | None:
    """商誉/净资产 排雷阈值 (config ``ms_landmine_goodwill_ratio_max``; 标定域).

    缺键/非数值 → None (该腿跳过, 不因配置缺失误杀)。阈值档位复用 lt.scoring
    商誉 0.30 先例 (lt 质量维扣分口径), 独立性由本键保有。
    """
    try:
        thr = float(cfg.ms_landmine_goodwill_ratio_max)
    except (AttributeError, TypeError, ValueError):
        logger.debug("商誉阈值不可用, 排雷 ④ 商誉腿跳过")
        return None
    if not math.isfinite(thr) or thr <= 0:
        return None
    return thr


def _landmine_goodwill_ratio(packs: dict[str, dict[str, Any]] | None, code: str) -> float | None:
    """packs → 该码商誉/净资产比 (非有限/非数值/缺字段 → None, 诚实跳过)."""
    pack = (packs or {}).get(code)
    factors = pack.get("factors") if isinstance(pack, dict) else None
    ratio = factors.get("goodwill_ratio") if isinstance(factors, dict) else None
    if type(ratio) not in (int, float):
        return None
    # type() 已排除 bool/非数值, 但 mypy 不认该收窄 (Any | None) —— 显式标注对齐运行时口径
    value = cast(float, ratio)
    if not math.isfinite(value):
        return None
    return float(value)


def landmine_payload_fields(verdict: dict[str, Any] | None) -> dict[str, Any]:
    """排雷判定 → ``ms_scores.payload`` 字段 (SPEC §6.1 命中留痕, 不进加权总分).

    - ``landmine_hit``: 1/0 整数 (SPEC 原文落库形态; 消费侧 review/cli 按真值读);
    - ``landmine_reasons``: 受控原因码列表 (主因在首位, 固定优先级 ①>②>③>④);
    - ``landmine_degraded``: 本批有闸降级 (读数不可得 → 未否决但可观测)。

    三键**恒在** (跨模块契约键位齐全, 防下游按固定键读时缺键)。
    """
    v = verdict or {}
    reasons = [str(r) for r in (v.get("reasons") or ())]
    return {
        "landmine_hit": 1 if v.get("hit") else 0,
        "landmine_reasons": reasons,
        "landmine_degraded": bool(v.get("degraded")),
    }


def landmine_admission_row(
    biz_date: _dt.date,
    code: str,
    verdict: dict[str, Any] | None,
    *,
    layer: str = "ms_scan",
) -> tuple[str, str, str, str, str, str] | None:
    """命中 → ``log_admissions`` 行 (decision=rejected, reason=主因码); 其余 → None.

    调用侧 (扫描装配): ``rows = [r for r in map(...) if r]; st.log_admissions(rows)``。
    reason 取 ``reasons[0]`` = 固定优先级主因, 属受控枚举 (新增值走 schema 评审)。
    """
    v = verdict or {}
    reasons = [str(r) for r in (v.get("reasons") or ())]
    if not v.get("hit") or not reasons:
        return None
    return (
        biz_date.isoformat(),
        layer,
        str(code).split(".")[0],
        "rejected",
        reasons[0],
        json.dumps(
            {
                "landmine_reasons": reasons,
                "event_kind": [str(e.get("kind") or "") for e in (v.get("evidence") or ())],
            },
            ensure_ascii=False,
            allow_nan=False,
        ),
    )


def _call_review(
    packs: list[str],
    *,
    llm_call_fn: Callable[..., str] | None,
    timeout: float,
) -> dict[str, dict[str, Any]]:
    """快审薄壳 → intel.review_common.call_review (C-09, 2026-09-13 收敛).

    本函数保留旧签名 (调用方/测试 monkeypatch 不迁移), 只传 ms 泳道常量.
    """
    from my_trader_pkg.intel.review_common import call_review

    return call_review(
        packs,
        llm_call_fn=llm_call_fn,
        timeout=timeout,
        preset_text=load_preset(_PRESET),
        system_intro=(
            "中短线周度快评 (盘后, 无时限压力): 零工具调用, "
            "只基于下方候选证据包逐只输出五维判定; 证据不足如实保守, 禁止编造。"
        ),
        instruction=_INSTRUCTION,
        role_name=_ROLE_NAME,
        temperature=_TEMPERATURE,
    )


def _rank_candidates(
    st: Any, codes: list[str], *, before: _dt.date, max_age_days: int | None = None
) -> list[str]:
    """按最新评分降序排列候选 (高分优先进 DSH 复核, 无评分码排尾).

    MS-N05: 给定 max_age_days 时, 评分超龄 (日历日, 上限日有效, 同 score_is_stale)
    的码不参与排序也不造零分, 由调用方标「评分过期」.

    2026-09-11 审计: 原按裸码升序截断 (60/68 开头沪市优先丢), 与「按信号
    强度取舍」意图不符.
    """

    latest = {c: st.ms_latest_score(c, before=before) for c in codes}

    def _rank(code: str) -> tuple[float, str]:
        total = (latest[code] or {}).get("total_score")
        v = total if isinstance(total, (int, float)) else 0.0
        return (-float(v), code)

    fresh = [
        c
        for c in codes
        if max_age_days is None or not score_is_stale(latest[c], before, max_age_days)
    ]
    return sorted(fresh, key=_rank)


def run_ms_review(
    cfg: Any,
    today: _dt.date | None = None,
    *,
    store: Any = None,
    llm_call_fn: Callable[..., str] | None = None,
) -> dict[str, Any]:
    """快评只持久化建议与签名事实；人工 approve 才改变 watch/core 成员。"""
    from my_trader_pkg.common.tz_utils import now_cn
    from my_trader_pkg.intel.store import IntelStore

    biz_date = business_day(today, now=None if today is not None else now_cn())
    own = store is None
    st = store or IntelStore(cfg.db_path)
    publication = ExitStack()
    try:
        # H2 快审产物接线 (§14#4): 当日 admitted 码并入候选 (origin=h2 只打标),
        # 同票当日已被引擎 A/B 命中 → 分层去重天然合并为一条候选 (防双重计数)。
        h2_evidence = _h2_evidence(cfg, biz_date)
        age = int(cfg.ms_review_score_max_age_days)
        stale: list[str] = []  # MS-N05 评分过期码: 未复核也未淘汰, 周报留痕
        all_candidates = _candidate_codes(
            st, biz_date, h2_codes=tuple(h2_evidence), max_age=age, stale_out=stale
        )
        truncated_n = max(len(all_candidates) - cfg.ms_review_max_candidates, 0)
        candidates = all_candidates[: cfg.ms_review_max_candidates]
        if truncated_n > 0:
            # N9 留痕 (2026-09-11 审计 §7#6): 截断按分层优先级 (非码序), 且必须
            # 落痕 —— 与 validate 「静默丢样本」同源教训, 禁止无声丢候选。
            logger.warning(
                "ms_review 候选截断: %d/%d 入选, %d 只按分层优先级丢弃 "
                "(池成员>假设>H2>信号>总分, 上限 ms_review_max_candidates=%s)",
                len(candidates),
                len(all_candidates),
                truncated_n,
                cfg.ms_review_max_candidates,
            )
        facts = {code: _score_and_hypothesis(st, code, biz_date) for code in candidates}
        packs = [_candidate_pack(code, *facts[code], h2_evidence.get(code)) for code in candidates]
        verdicts = (
            _call_review(packs, llm_call_fn=llm_call_fn, timeout=cfg.ms_review_timeout)
            if packs
            else {}
        )
        entries_out: list[dict[str, Any]] = []
        fit_n = failed_n = 0
        for code in candidates:
            v = _verdict(code, verdicts.get(code))
            score, hyp = facts[code]
            # 结构化否决高于语言模型判定，不允许高分稀释硬雷。
            if (score or {}).get("payload", {}).get("landmine_hit"):
                v.update(fit=False, landmine_hit=True, reason="机械排雷否决")
            v.update(review_binding(score, hyp))
            h2_ev = h2_evidence.get(code)
            if h2_ev:
                # 只打标不加分: H2 记录落 payload.evidence (快评上下文 + 影子期
                # 「H2∩ms.scan 交集」可回溯), 不进 dims/total_score。
                v["payload"] = {"evidence": [h2_ev]}
            failed_n += int(v["failed"])
            fit_n += int(v["fit"])
            entry: dict[str, Any] = {
                "code": code,
                "reviews": {"ms_review": v},
                "final": {
                    "admitted": False,
                    "needs_review": True,
                    "notes": "复核建议；须人工 approve 完成第二签后入池",
                },
            }
            if h2_ev:
                entry["payload"] = {"evidence": [h2_ev]}
            entries_out.append(entry)
        try:
            publication.enter_context(ms_review_publication_lock(cfg))
        except OSError:
            return {"ok": False, "degraded": True, "message": "无法取得同日周复核发布锁"}
        failure_path = review_failure_path(cfg, biz_date)
        try:
            failure = read_review_failure(failure_path, biz_date)
        except (OSError, ValueError):
            failure = {"uncertain": True}
            logger.warning("无法读取同日历史周复核故障收据")
        if failure.get("pending") is True:
            failure.update(uncertain=True, verified_codes=[])
        blocked_codes = set(failure.get("blocked_codes", ()))
        failed_entries = [e for e in entries_out if e["reviews"]["ms_review"]["failed"]]
        all_failed = bool(candidates) and failed_n == len(candidates)
        missing_key = False
        if all_failed and llm_call_fn is None:
            from my_trader_pkg.intel.llm import is_available

            missing_key = not is_available()
        clock = now_cn()
        current_day = business_day(now=clock) == biz_date
        blocked_codes.update(e["code"] for e in failed_entries)
        failure.update(
            date=biz_date.isoformat(),
            pending=True,
            blocked_codes=sorted(blocked_codes),
            missing_key=missing_key or failure.get("missing_key") is True,
        )
        if failed_entries:
            failure.update(
                generated_at=clock.isoformat(),
                entries=failed_entries,
                candidates={
                    "total": len(all_candidates),
                    "selected": len(candidates),
                    "truncated": truncated_n,
                    "h2_n": len(h2_evidence),
                },
            )
            logger.warning("中短线周复核失败 %d 只，诊断收据 %s", failed_n, failure_path)
        if missing_key and current_day:
            update_review_key_hold(cfg, biz_date, unavailable=True)
        atomic_write_json(failure_path, failure)
        published_entries = []
        valid_codes = set()
        for entry in entries_out:
            code = entry["code"]
            decision = entry["reviews"]["ms_review"]
            st.ms_review_upsert(biz_date, code, verdict=decision)
            if not decision["failed"]:
                valid_codes.add(code)
                published_entries.append(entry)
            elif not all_failed:
                prior = st.ms_latest_review(code, before=biz_date) or {}
                previous = prior.get("verdict") or {}
                if (
                    prior.get("biz_date") == biz_date.isoformat()
                    and previous.get("failed") is False
                ):
                    published_entries.append(
                        {
                            **entry,
                            "reviews": {"ms_review": previous},
                            "final": {**entry["final"], "notes": "同日上次有效复核，待复核"},
                        }
                    )
        reviews_dir = cfg.ms_dir / "reviews"
        path = failure_path if all_failed else reviews_dir / f"ms_review_{biz_date:%Y%m%d}.json"
        # 周批装配: 跨泳道移交提示 (§8.5) + 反身性慢环 + 快慢环双确认动作 (§8.4)。
        # 装配段逐项异常隔离 (2026-09-11 审计 C6): 任一辅助装配抛出不得阻断主交付
        # (各码 ms_review_upsert 已提交, 周报 JSON 半成品缺失会掩盖复核事实);
        # 与 pools.run_ms_scan 对同一函数「失败不阻断日批」的隔离纪律对齐。
        from my_trader_pkg.intel.ms.reflexivity import (
            read_latest_quick,
            reflexivity_signal,
            run_ms_reflexivity_slow,
        )
        from my_trader_pkg.intel.ms.transfer import run_ms_transfer_suggest

        try:
            transfer = run_ms_transfer_suggest(cfg, st, biz_date)
        except Exception as e:
            logger.warning("跨泳道移交提示装配失败 (不阻断周批): %s", str(e)[:120])
            transfer = {
                "date": biz_date.isoformat(),
                "ms_to_mt": [],
                "mt_lt_to_ms": [],
                "note": f"装配失败降级为空: {str(e)[:80]}",
            }
        try:
            slow = run_ms_reflexivity_slow(cfg, st, biz_date)
        except Exception as e:
            logger.warning("反身性慢环装配失败 (不阻断周批): %s", str(e)[:120])
            slow = {
                "dulled": False,
                "lhb_active_n": None,
                "momentum_pctile_change": None,
                "notes": f"装配失败降级为空: {str(e)[:80]}",
            }
        # §8.4 双确认动作接线 (2026-09-11 审计 B1): 日批快环读数内嵌 ms_env 落盘,
        # 周批在此与慢环汇合 —— 旧实现两个半边从不汇合, board_exit_and_trend_half
        # 分支在生产构造性不可达、快环产物只写不读。
        try:
            quick = read_latest_quick(cfg, biz_date) or {}
        except Exception as e:
            logger.warning("快环读数装配失败 (不阻断周批): %s", str(e)[:120])
            quick = {}
        reflex_action = reflexivity_signal(quick, slow)
        projection = {
            "date": biz_date.isoformat(),
            "generated_at": now_cn().isoformat(),
            "meta": {
                "engine": "intel.llm-batch",
                "llm_enabled": bool(verdicts),
                "role": _ROLE_NAME,
                "preset": _PRESET,
                "dual_sign": "pending_human_approval",
                "shadow": True,
            },
            "entries": published_entries,
            # N9 留痕: 候选域总量/入选/截断必须随批产物可回溯 (非静默丢样本)
            "candidates": {
                "total": len(all_candidates),
                "selected": len(candidates),
                "truncated": truncated_n,
                "h2_n": len(h2_evidence),
            },
            "score_freshness": {"max_age_days": age, "stale_codes": stale, "label": "评分过期"},
            "transfer": transfer,
            "reflexivity_slow": slow,
            "reflexivity": reflex_action,
        }
        if all_failed:
            failure = {**projection, **failure}
        else:
            atomic_write_json(path, projection)
        if failure.get("entries") or failure.get("uncertain"):
            failure.update(
                pending=False,
                missing_key=failure.get("missing_key") is True and not valid_codes,
                blocked_codes=sorted(blocked_codes - valid_codes),
            )
            if failure.get("uncertain") and valid_codes:
                failure["verified_codes"] = sorted(
                    set(failure.get("verified_codes", ())) | valid_codes
                )
            atomic_write_json(failure_path, failure)
        else:
            failure_path.unlink()
        if valid_codes and current_day:
            update_review_key_hold(cfg, biz_date, unavailable=False)
        return {
            "ok": not missing_key,
            "degraded": failed_n > 0,
            "message": (
                ("当前进程无法读取评审密钥，暂停新增审批与部署。 " if missing_key else "")
                + f"ms_review 完成: 候选 {len(candidates)}/{len(all_candidates)} 只"
                f" (截断 {truncated_n}), 建议 {fit_n} 只, "
                f"复核失败 {failed_n} 只；反身性动作 {reflex_action['action']}"
                f"；未改变池成员 → {path}"
            ),
            "stats": {
                "candidates_n": len(candidates),
                # N9 留痕 (2026-09-11 审计 §7#6): 截断口径可观测, 防静默丢样本
                "n_candidates_total": len(all_candidates),
                "n_truncated": truncated_n,
                "candidates_truncated": truncated_n,  # #5049 已落字段, 同值保留
                "h2_candidates_n": len(h2_evidence),
                "score_stale_n": len(stale),
                "fit_n": fit_n,
                "failed_n": failed_n,
                "llm_used": bool(verdicts),
                "path": str(path),
                "transfer_ms_to_mt_n": len(transfer["ms_to_mt"]),
                "transfer_mt_lt_to_ms_n": len(transfer["mt_lt_to_ms"]),
                "reflexivity_slow_dulled": bool(slow.get("dulled")),
                "lhb_active_n": slow.get("lhb_active_n"),
                "momentum_pctile_change": slow.get("momentum_pctile_change"),
                "financing_wow_c4": slow.get("financing_wow"),
                "theme_amount_pctile": slow.get("theme_amount_pctile"),
                "reflexivity_action": reflex_action["action"],
                "reflexivity_fast_exhausted": reflex_action["fast_exhausted"],
                # MS-V2-03: 快环来源/年龄/状态随周报可追溯, 过期快环不冒充当日读数
                "reflexivity_fast_status": reflex_action["fast_status"],
                "reflexivity_fast_source_day": reflex_action["fast_source_day"],
                "reflexivity_fast_age_days": reflex_action["fast_age_days"],
            },
        }
    finally:
        publication.close()
        if own:
            st.close()


__all__ = [
    "LANDMINE_HOLDING",
    "LANDMINE_INVESTIGATION",
    "LANDMINE_REASON_ORDER",
    "LANDMINE_REGULATORY",
    "LANDMINE_TRADABILITY",
    "landmine_admission_row",
    "landmine_document_hits",
    "landmine_payload_fields",
    "landmine_verdicts",
    "review_binding",
    "run_ms_review",
]
