"""intel 批处理文档-评分管线 —— LLM 升级/成本月闸/事件入池/海外/新闻/竞拍盯盘.

自 ``run_batch.py`` 拆分第二刀 R2 迁出（P2-17 大文件拆分, 2026-10-25）: K2 文档-评分
管线（``_process_doc`` 咽喉/``_llm_escalate``/``_month_cost_yuan`` LLM 成本月闸/
``_write_auction_watch``/``_insert_data_plane_docs`` 数据面直插）与 K3 事件入池/海外/
新闻（``_enter_event``/``_l3_enrich``/``_process_overseas``/``_falsify_downgrade``/
``_process_news``/``insert_document_deduped``）同刀拆出 —— ``_process_doc →
_enter_event → _l3_enrich`` 与 ``_process_news → _enter_event`` 强耦合, 不设刀间缝.

唯一消费入口仍是 ``my_trader_pkg.intel.run_batch`` 薄壳的 re-export, 外部禁止直连本
模块（live_scan / attribution 等反向依赖亦经壳解析）; ``python -m
my_trader_pkg.intel.run_batch`` 五批次调度契约不变.

缝约定: ``_process_doc``/``_get_attr_engine``/``_month_cost_yuan`` 的测试 patch 落壳
命名空间（``setattr(run_batch, ...)``）; 生产调用点在本模块内的（``_get_attr_engine``
×2、``_month_cost_yuan`` ×1、``classify`` ×1（test_intel_r2_b1 利空键集用例经壳缝喂
``RuleVerdict``）、``score_news`` ×1（source_recovery maintenance 防误触守卫循环
patch 落壳, 触碰即 fail 的语义要求调用点经壳））与跨刀支撑名（``_biz_ts``/
``_cn_today``/``_shadow_gate``/``_doc_published_at``/``_doc_source_meta``/
``_filter_raws_window``, R1 迁 run_batch_ingest_support）一律经壳函数级延迟导入取
现值, 缝可见性保持; 本模块内部互调（``_process_doc → _enter_event → _l3_enrich``
等）保持裸名直调; 禁止模块级导入壳（回环）.
"""

from __future__ import annotations

import hashlib
import json
import logging
import time
from collections.abc import Callable, Iterable, Iterator
from dataclasses import replace
from datetime import date
from typing import TYPE_CHECKING, Any, TypeVar

from my_trader_pkg.intel import capacity as cap_mod
from my_trader_pkg.intel import cluster as intel_cluster
from my_trader_pkg.intel import llm as intel_llm
from my_trader_pkg.intel import pool as pool_mod
from my_trader_pkg.intel import tradability
from my_trader_pkg.intel.chain_map import ChainMap, ChainNode, norm_code
from my_trader_pkg.intel.config import IntelConfig
from my_trader_pkg.intel.decision_meta import decision_meta
from my_trader_pkg.intel.rules import RuleVerdict, classify_policy
from my_trader_pkg.intel.scoring import composite, four_q, grade, needs_review
from my_trader_pkg.intel.store import IntelStore, PoolEntry

if TYPE_CHECKING:
    from my_trader_pkg.knowledge.ingestion.base import Document

# 与壳同一 logger 名（logging 按名单例, 两处 getLogger 返回同一对象）——
# 拆出后日志记录器、handler 与传播行为与原先完全一致。
logger = logging.getLogger("intel.run_batch")


def _write_auction_watch(
    cfg: IntelConfig,
    st: IntelStore,
    today: date,
    curr: list[PoolEntry],
    as_of: str,
) -> None:
    """竞价监控清单 (P4 第一刀): mid_pool 优先, 无评审产物时初级池
    S/A 前 10 降级. as_of 版本化落盘 auction_watch_{YYYYMMDD}_{HHMM}.json
    (采集 SPEC §12.3: 07:30/09:15 两截面共存, 回测取 as-of).

    股票池建设 SPEC 20260824 扩展 (§10.1/§10.3):
    - 单题材霸榜防制: 按 theme_id 分组 Top-N (cfg.theme_top_n) 截断,
      无题材组独立通道上限 N, 全局上限 10;
    - 回退路径挂可投性统一闸 (与中级池同源, XP-029 收口);
    - position_cap 走 ADV 参与度容量模型, 快照缺失回退 6% (fail-visible).
    """
    from my_trader_pkg.common.paper_account import PAPER_SIM_INITIAL_CASH

    entries: list[dict[str, Any]] = []
    mid_path = cfg.data_dir / "mid_pool" / f"mid_pool_{today.strftime('%Y%m%d')}.json"
    if mid_path.exists():
        try:
            from my_trader_pkg.intel.mid_pool_gate import as_bool_strict

            mid = json.loads(mid_path.read_text(encoding="utf-8"))
            mid_mode = str(mid.get("mode") or "")
            n_rule = 0
            for item in mid.get("entries", []):
                final = item.get("final")
                if isinstance(final, dict):
                    if not as_bool_strict(final.get("admitted"), default=False):
                        continue
                    grade = final.get("grade", "A")
                    pos_cap = final.get("position_cap", "")
                elif mid_mode == "auction_rule":
                    # 审计 F-20 (2026-09-15): auction_rank 规则版产物无 DSH final 契约
                    # (键仅 code/name/rank/pct/open/prev_close/in_primary_pool), 旧实现
                    # 统一按 item["final"]["admitted"] 取值 → 全条目判非 admitted →
                    # 本清单静默回退初级池 S/A 前 10。生产实证 (2026-09-14/15):
                    # auction_watch 三截面 source 全为 primary_pool, mid_pool 零命中。
                    # 规则版 entries 即规则层准入集 → 纳入候选, 由下方题材 Top-N +
                    # 全局 10 席截断收口。
                    grade = "A"
                    pos_cap = ""
                    n_rule += 1
                else:
                    continue  # 形态未知 (非规则版且无 final) → 不猜
                entries.append(
                    {
                        "code": str(item.get("code") or "").split(".")[0],
                        "grade": grade,
                        "position_cap": pos_cap,
                        "source": "mid_pool",
                        "theme_id": "",
                        "grade_score": 0.0,
                        # SPEC 20260907 B2: mid_pool 为当日评审产物, 视作今日证据
                        "_evidence_date": today.isoformat(),
                    }
                )
            if n_rule:
                logger.info(
                    "auction_watch: 规则版 mid_pool %d 条纳入清单 (无 DSH final 契约)", n_rule
                )
        # mid_pool 是 DSH/AI 落盘产物: 顶层非 dict (mid.get) 或 entries 混入
        # 非 dict 元素 (item.get) 抛 AttributeError —— 旧异常面不含它,
        # 会炸穿 run_preopen/run_preauction 整批 (24h 审计 R6); 全部降级
        # 初级池并在日志留痕.
        except (OSError, ValueError, AttributeError, TypeError) as e:
            logger.warning("mid_pool 消费失败, 降级初级池: %s", e)
            entries = []
    if not entries:
        # XP-029 (24h 审计 2026-08-21): 回退路径零拦截 —— 用户裁决「池不含
        # ST 类与含退字标的」只落在中级池单点, 初级池 S/A 回退 (每日常态:
        # 07:30/09:15 时当日 mid_pool 尚未产出) 会把 ST/新股标的写进
        # auction_watch 直供竞价 worker/D1。2026-08-24 起回退路径挂
        # 可投性统一闸 (tradability.check_entry, 与中级池同源同语义).
        # SPEC 20260907 B2: 同级 (S/A) 内「今日有证据」优先 —— 排序键
        # (今日有证据, composite, freshness); 老票仅在容量充裕时进入观察
        ranked = sorted(
            (e for e in curr if e.event_grade in ("S", "A") and not e.needs_review),
            key=lambda e: (
                0 if str(e.last_renewed_at or "")[:10] == today.isoformat() else 1,
                -e.composite,
                -e.freshness,
            ),
        )[:10]
        for pe in ranked:
            v = tradability.check_entry(cfg, pe.code, today, store=st)
            if v.banned:
                st.log_admissions(
                    [
                        (
                            today.isoformat(),
                            "auction_watch",
                            pe.code,
                            "rejected",
                            (v.reasons or ("banned",))[0],
                            "{}",
                        )
                    ]
                )
                continue
            entries.append(
                {
                    "code": pe.code,
                    "grade": pe.event_grade,
                    "position_cap": "",
                    "source": "primary_pool",
                    "theme_id": pe.theme_id or "",
                    "grade_score": pe.composite,
                    "_evidence_date": str(pe.last_renewed_at or "")[:10],
                }
            )
    # 单题材霸榜防制 (SPEC §10.1): 题材分组 Top-N → 全局上限 10
    try:
        cm = ChainMap.from_store(st)
    except Exception:
        # fail-visible: 静默降级会让霸榜防制无痕失效 (2026-08-28 审计)
        logger.warning("ChainMap 加载失败, 单题材霸榜防制降级 (无主题分组)", exc_info=True)
        cm = None

    def _theme_of(code: str) -> list[str]:
        if cm is None:
            return []
        return [n.theme_id for n in cm.match_code(code)]

    entries = cap_mod.group_top_n(entries, cfg, theme_of=_theme_of, score_key="grade_score")
    # SPEC 20260907 B2: 题材截断后稳定排序 —— 今日有证据优先占全局 10 席,
    # 组内分数序不变 (python sort 稳定)
    entries.sort(key=lambda e: 0 if str(e.get("_evidence_date") or "") == today.isoformat() else 1)
    entries = entries[:10]
    # ADV 参与度容量模型 (SPEC §10.3): adv 读可投域快照 (有历史无实时行情依赖),
    # 快照缺失 → fallback 6% 且 cap_source 显式标注 (fail-visible)
    adv_map: dict[str, float | None] = {}
    if st.universe_snapshot_exists(today):
        adv_map = {r["code"]: r.get("adv_20d") for r in st.universe_rows(today)}
    for we in entries:
        label, src = cap_mod.position_cap_label(
            adv_map.get(we["code"]),
            PAPER_SIM_INITIAL_CASH,
            cfg,
            cap_mod.parse_cap_pct(we.get("position_cap") or ""),
        )
        we["position_cap"] = label
        we["cap_source"] = src
    from my_trader_pkg.intel.time_axis import watch_path

    path = watch_path(cfg, today, as_of)
    payload = {
        "date": today.isoformat(),
        "available_at": f"{today.isoformat()}T{as_of}:00+08:00",
        "meta": decision_meta(engine="rules", llm_enabled=False),
        "entries": entries,
    }
    from my_trader_pkg.intel.store import snapshot_payload_hash
    from my_trader_pkg.intel.time_axis import normalize_as_of

    payload["snapshot_id"] = f"watch:{today.isoformat()}:{normalize_as_of(as_of)}"
    payload["payload_hash"] = snapshot_payload_hash(payload)
    st.snapshot_watch(today, as_of, payload, file_path=path)
    # 成功发布后才记成功准入；记账故障可由同内容重试补齐。
    st.log_admissions(
        [(today.isoformat(), "auction_watch", we["code"], "admitted", "", "{}") for we in entries]
    )
    logger.info(
        "竞价监控清单(%s): %s (%d 只, 来源 %s)",
        as_of,
        path.name,
        len(entries),
        entries[0]["source"] if entries else "无",
    )


def _month_cost_yuan(st: IntelStore, cfg: IntelConfig, today: date | None = None) -> float:
    """当月 LLM 估算成本 (¥): 按模型前缀套 config 单价表 (glm=订阅 0, ds 按量).

    必须用批次 ``today``，禁止跟墙钟 ``_cn_today()``：全量套件若泄漏
    ``MT_TEST_NOW_CN`` 会把月账算到别的月，月预算硬顶被静默绕过。
    """
    # P2-17 R2: setattr 缝落壳命名空间 / 跨刀支撑名在壳 —— 经壳函数级延迟导入取现值
    from my_trader_pkg.intel.run_batch import _biz_ts, _cn_today

    ym = _biz_ts(today or _cn_today())[:7]
    total = 0.0
    for model, (_calls, in_tok, out_tok) in st.month_cost_by_model(ym).items():
        if model.startswith("glm"):
            p_in, p_out = cfg.glm_price_in, cfg.glm_price_out
        else:
            p_in, p_out = cfg.ds_price_in, cfg.ds_price_out
        total += (in_tok * p_in + out_tok * p_out) / 1_000_000
    return round(total, 4)


def _verdict_from_l2(l2: dict[str, Any]) -> RuleVerdict:
    """L2 JSON → RuleVerdict (verifiability L2 不判, 按中性预期型保守取值)."""
    return RuleVerdict(
        is_noise=bool(l2.get("is_noise")),
        event_kind=str(l2.get("event_kind") or "其他")[:12],
        direction=str(l2.get("direction") or "中性"),
        verifiability="预期型",
        magnitude="公司级",
        matched_keyword="L2",
        confidence=min(1.0, max(0.0, float(l2.get("confidence", 0.5)))),
    )


def _llm_escalate(
    st: IntelStore,
    cfg: IntelConfig,
    title: str,
    content: str,
    verdict: RuleVerdict,
    today: date,
    stats: dict[str, Any],
) -> RuleVerdict:
    """L2 分流 (v11 §5.1/§5.2/§5.4): 缓存 → 月预算 → 日上限 → 调用 → 记账.

    任一护栏不通过即原样返回规则 verdict (保守降级, 不视为故障).
    """
    # 复合键 (标题+内容头): 同标题不同内容不再共享缓存结论 (§9.1 C 档禁用)
    # P2-17 R2: setattr 缝落壳命名空间 / 跨刀支撑名在壳 —— 经壳函数级延迟导入取现值
    from my_trader_pkg.intel.run_batch import _biz_ts, _month_cost_yuan

    cache_key = hashlib.sha256(f"{title}|{content[:200]}".encode()).hexdigest()[:32]
    hit = st.llm_cache_get(cache_key)
    if hit is not None:
        stats["llm_cache_hit"] = stats.get("llm_cache_hit", 0) + 1
        return _verdict_from_l2(hit)
    if _month_cost_yuan(st, cfg, today) >= cfg.monthly_budget_yuan:
        # §12.1 二次裁决: 月预算 ¥300 硬顶, 超限全线降级规则版
        stats["llm_budget_capped"] = stats.get("llm_budget_capped", 0) + 1
        return verdict
    if st.count_cost_on(today, "L2") >= cfg.llm_daily_cap:
        stats["llm_capped"] = stats.get("llm_capped", 0) + 1
        return verdict
    l2, usage = intel_llm.classify_l2(title, content, max_tokens=cfg.llm_max_output)
    if l2 is None:
        # 拒收/不可用: 重试已耗 tokens 仍入账 (月预算硬顶不因拒收低估)
        intel_llm.record_cost(
            st,
            usage,
            tier="L2",
            cluster_id=cache_key,
            ts=_biz_ts(today),
            exit_code="error",
            default_model=intel_llm.model_name(),
        )
        stats["llm_error"] = stats.get("llm_error", 0) + 1
        return verdict
    intel_llm.record_cost(st, usage, tier="L2", cluster_id=cache_key, ts=_biz_ts(today))
    st.llm_cache_set(cache_key, l2)
    stats["llm_upgraded"] = stats.get("llm_upgraded", 0) + 1
    return _verdict_from_l2(l2)


def _doc_rec(
    doc: Document, *, sid: str, dt: str, event_kind: str, direction: str, authority: float
) -> dict[str, Any]:
    """Document → documents 行 dict (单一权威; _process_doc 与数据面直插共用)."""
    # P2-17 R2: setattr 缝落壳命名空间 / 跨刀支撑名在壳 —— 经壳函数级延迟导入取现值
    from my_trader_pkg.intel.run_batch import _doc_published_at
    from my_trader_pkg.intel.source_registry import SOURCES, extra_json_for

    spec = SOURCES.get(sid)
    return {
        "doc_id": doc.doc_id,
        "source": doc.source,
        "url": doc.url,
        "title": doc.title,
        "content": doc.content,
        "publish_date": doc.publish_date.isoformat(),
        "published_at": _doc_published_at(doc),
        "symbols": list(doc.symbols),
        "event_kind": event_kind,
        "direction": direction,
        "source_id": sid,
        "doc_type": dt,
        "authority": authority,
        "author": getattr(doc, "author", "") or "",
        "extra_json": extra_json_for(spec, getattr(doc, "extra", None) or {}) if spec else {},
    }


def _insert_data_plane_docs(
    st: IntelStore,
    source_id: str,
    raws: list[dict[str, Any]],
    today: date,
    stats: dict[str, Any],
    *,
    is_replay: bool,
    batch: str,
) -> None:
    """数据面文档直插 documents (2026-09-15 审计修复 A4; 不分类/不聚簇/不入事件池).

    #5467 曾把数据面源连 documents 表一并跳过, 而 lt ``store.position_facts``
    (#5454) 恰从 documents 读 fund_hold/cninfo_rating → Position 维生产数据链
    断供 (institution_ratio / report_count 恒 None)。事件面仍零接触:
    ``rules._KIND_RULES`` 对数据面标题 (含公司名) 的子串误判正是
    ``_DATA_PLANE_SOURCES`` 存在的理由, event_kind 固定「噪音」+ direction
    「中性」保证任何按事件面过滤的下游都不采。幂等: INSERT OR IGNORE。
    """
    # P2-17 R2: setattr 缝落壳命名空间 / 跨刀支撑名在壳 —— 经壳函数级延迟导入取现值
    from my_trader_pkg.intel.run_batch import _filter_raws_window
    from my_trader_pkg.intel.source_registry import SOURCES
    from my_trader_pkg.intel.time_axis import sorted_docs
    from my_trader_pkg.knowledge.ingestion.base import SOURCE_RESEARCH, raw_to_document

    spec = SOURCES.get(source_id)
    authority = float(spec.authority) if spec else 0.5
    for raw in sorted_docs(_filter_raws_window(raws, batch, today) if is_replay else raws):
        doc = raw_to_document(SOURCE_RESEARCH, raw)
        rec = _doc_rec(
            doc,
            sid=source_id,
            dt=spec.doc_type if spec else "",
            event_kind="噪音",
            direction="中性",
            authority=authority,
        )
        if st.insert_document(rec):
            stats["data_plane_docs_new"] = stats.get("data_plane_docs_new", 0) + 1


#: 走关联管道 (dict+theme, 零 LLM) 的文档类型 —— **快讯类** (缺口① 分档关联:
#: L 级快讯只跑 dict+theme)。结构化/数据面源 (announcement/irm/lhb/zt_pool/…) 的
#: 标的自带, 不在本集合内, 故 ``_process_doc`` 补线对它们零开销。
_ASSOC_DOC_TYPES: tuple[str, ...] = ("flash", "policy")


def _note_embedder_degraded(stats: dict[str, Any], *, doc_id: str) -> None:
    """首次观测到聚簇降级时, 把 embedding 可用性快照写进批 stats（既有通道）。

    只在 assign_cluster 返回 None（embed 降级）时调用, 且每批只解析一次
    （stats["embedder"] 已在即直接返回）, 避免逐文档重复解析缓存路径。
    该键由 run_batch._write_heartbeat 透传进既有心跳通道 —— 降级不再只表现为
    clustered=0 的「看起来正常」, 也不新造第二套健康账本。
    """
    if "embedder" in stats:
        return
    try:
        status = intel_cluster.embedder_status()
    except Exception as exc:  # 诊断自身绝不炸批
        status = {
            "available": False,
            "reason": f"embedder_status 自身失败: {type(exc).__name__}: {exc}",
            "model": "",
            "cache_dir": "",
        }
    stats["embedder"] = status
    reason = str(status.get("reason") or "")
    if not status.get("available"):
        stats["embedder_unavailable"] = reason
    logger.warning(
        "语义聚簇降级: embedding 不可用, 本批文档不入簇（clustered 恒 0; doc=%s）: %s",
        doc_id,
        reason,
    )


#: 盘后批「公告 + 互动易」两段逐文档处理的**累计**时间预算（秒，冰川池审计 B-01 步骤 3）。
#: 现场：公告抓取只需约 98 秒，逐文档处理却 25–46 分钟、互动易约 25 分钟，均无预算，
#: 排在其后的源整批被拖过业务窗口。超出预算的文档本批不处理、留待下一批：对应水位
#: 不推进（下一批回看窗口仍含它们），已处理的文档靠 doc_id 幂等跳过。
AFTERCLOSE_DOC_BUDGET_S = 25 * 60

#: 各源的保底处理时长（秒）。公告先跑、常态就能吃满总预算；无保底时互动易每批 0 篇、
#: irm 水位永不推进（独立审计探针连跑三天复现）。互动易保底 5 分钟：B-05 之后已在库
#: 文档按 doc_id 毫秒级跳过，5 分钟足够越过回看窗口里的存量、处理到新文档；该份额从
#: 总预算里预留（公告上限 = 总预算 − 尚未开跑源的保底），正常情况下总耗时不超总预算。
#: 保底按本源自身耗时计，与总预算是否用尽无关 —— 单篇超长的公告也挤不掉它。
AFTERCLOSE_DOC_FLOOR_S: dict[str, float] = {"irm": 5 * 60}

#: 预算计时时钟（单调钟；模块级名供测试注入假时钟）。
_budget_clock: Callable[[], float] = time.monotonic

_T = TypeVar("_T")


class DocProcessingBudget:
    """逐文档处理的累计时间预算：只计处理耗时，不计抓取耗时。

    用法是把逐文档循环的可迭代对象包一层 ``iterate``；每取下一篇前核预算，
    用尽即停止迭代并登记该源的「已处理 / 留待下一批」条数。调用方据
    ``is_truncated`` 决定水位不推进，据 ``receipt`` 在批 stats 留痕。

    份额：``floors`` 里的源在本源耗时未达保底前恒可继续；其他源的可用上限是
    总预算减去尚未开跑的保底源份额。一篇要么完整处理、要么不碰。
    """

    def __init__(
        self,
        limit_s: float | None = None,
        *,
        floors: dict[str, float] | None = None,
        clock: Callable[[], float] | None = None,
    ):
        self.limit_s = float(AFTERCLOSE_DOC_BUDGET_S if limit_s is None else limit_s)
        self.floors = dict(AFTERCLOSE_DOC_FLOOR_S if floors is None else floors)
        self._clock = clock if clock is not None else _budget_clock
        self.spent_s = 0.0
        self._spent_by: dict[str, float] = {}
        self._started: set[str] = set()
        self._truncated: dict[str, dict[str, int]] = {}

    def _may_continue(self, source_id: str) -> bool:
        if self._spent_by.get(source_id, 0.0) < self.floors.get(source_id, 0.0):
            return True
        reserved = sum(
            floor
            for sid, floor in self.floors.items()
            if sid != source_id and sid not in self._started
        )
        return self.spent_s < self.limit_s - reserved

    def iterate(self, source_id: str, docs: Iterable[_T]) -> Iterator[_T]:
        items = list(docs)
        self._started.add(source_id)
        for index, item in enumerate(items):
            if not self._may_continue(source_id):
                remaining = len(items) - index
                self._truncated[source_id] = {"processed": index, "remaining": remaining}
                logger.warning(
                    "逐文档处理预算用尽 (%.0fs/%.0fs): %s 已处理 %d 篇, %d 篇留待下一批 (水位不推进)",
                    self.spent_s,
                    self.limit_s,
                    source_id,
                    index,
                    remaining,
                )
                return
            started = self._clock()
            try:
                yield item
            finally:
                cost = self._clock() - started
                self.spent_s += cost
                self._spent_by[source_id] = self._spent_by.get(source_id, 0.0) + cost

    def is_truncated(self, source_id: str) -> bool:
        return source_id in self._truncated

    def receipt(self) -> dict[str, Any] | None:
        """截断留痕（未截断返回 None，批 stats 不写键）。"""
        if not self._truncated:
            return None
        return {
            "budget_s": self.limit_s,
            "spent_s": round(self.spent_s, 1),
            "sources": {sid: dict(v) for sid, v in self._truncated.items()},
        }


def _process_doc(
    st: IntelStore,
    cfg: IntelConfig,
    cm: ChainMap,
    doc: Document,
    today: date,
    stats: dict[str, Any],
    negatives: list[str],
    llm_active: bool,
    *,
    source_id: str = "",
    doc_type: str = "",
) -> None:
    """单文档 → 分类(含 L2 分流) → 映射 → 打分 → 入池. 公告/纪要共用."""
    # P2-17 R2: setattr 缝落壳命名空间 / 跨刀支撑名在壳 —— 经壳函数级延迟导入取现值
    from my_trader_pkg.intel.run_batch import (
        _doc_source_meta,
        _get_attr_engine,
        _shadow_gate,
        classify,
    )
    from my_trader_pkg.intel.source_registry import SOURCES, authority_for

    sid, dt = _doc_source_meta(doc, source_id=source_id)
    if _shadow_gate(sid, cfg, today, stats):
        return
    # 冰川池审计 B-05: doc_id 已在库 ⇒ 下方 insert_document 必返 False 即 return, 分类与
    # L2 升级的结果全被丢弃。先判存在再分类: 回看窗口内的重复文档不再占用 L2 日上限与
    # 月预算 (生产库实测 12-01/12-03 当日 60 次 L2 调用全部落在早先已入库的文档上)。
    # 首次入库文档的分类/记录/入池路径逐字不变。
    if st.document_rec_for_attribution(doc.doc_id) is not None:
        stats["docs_known_skipped"] = stats.get("docs_known_skipped", 0) + 1
        return
    verdict = classify(doc.title, doc.content)
    if llm_active and not verdict.is_noise and verdict.confidence < 0.6:
        verdict = _llm_escalate(st, cfg, doc.title, doc.content, verdict, today, stats)
    if doc_type:
        dt = doc_type
    spec = SOURCES.get(sid)
    doc_authority = authority_for(
        str(getattr(doc, "author", "") or ""), spec.authority if spec else 0.5
    )
    rec = _doc_rec(
        doc,
        sid=sid,
        dt=dt,
        event_kind=verdict.event_kind if not verdict.is_noise else "噪音",
        direction=verdict.direction if not verdict.is_noise else "中性",
        authority=doc_authority,
    )
    if not st.insert_document(rec):
        return  # 幂等: 已处理过的 doc 不重复入池
    stats["docs_new"] += 1
    # 缺口① 分档关联回写 (phase2/公告链): 快讯类文档此前在这条直插链上
    # **完全不进关联管道** —— 关联只在 `_process_news` (live 与
    # preopen/preauction 快讯链) 与 `live_scan` 两条链接线。此处补 dict+theme
    # 两层 (**零 LLM**: phase2 非盘中链恒 llm=False), 命中即回写
    # documents.symbols。结构化源 (announcement/irm/lhb/…) 由 doc_type 闸排除,
    # 不引入索引/查询成本。
    if dt in _ASSOC_DOC_TYPES and not list(getattr(doc, "symbols", None) or []):
        try:
            from my_trader_pkg.intel.attribution import association_codes

            attr_out = _get_attr_engine(st, cfg, cm).attribute(
                rec, today=today, llm=False, stats=stats
            )
            stats["attr_docs"] = stats.get("attr_docs", 0) + 1
            codes = association_codes(attr_out)
            if codes:
                st.update_document_symbols(doc.doc_id, codes)
                stats["attr_symbols_written"] = stats.get("attr_symbols_written", 0) + 1
        except Exception:
            logger.warning("phase2 关联失败 (跳过): %s", doc.doc_id, exc_info=True)
    # 语义聚簇 (1C-⑥): embedding 不可用在 embed() 内降级并告警;
    # 此处只兜非预期异常 (库/向量错误) —— 不炸批, 但须在默认日志级可见
    if cfg.clustering_enabled:
        try:
            cluster_id = intel_cluster.assign_cluster(
                st, doc.doc_id, f"{doc.title}\n{doc.content[:600]}"
            )
            if cluster_id:
                stats["clustered"] = stats.get("clustered", 0) + 1
            else:
                # embed() 返回 None（模型不可用）: 把降级事实接进 stats→心跳
                _note_embedder_degraded(stats, doc_id=doc.doc_id)
        except Exception:
            logger.warning("语义聚簇非预期失败, 跳过该文档 (%s)", doc.doc_id, exc_info=True)
    if verdict.is_noise:
        stats["noise"] += 1
        return
    if verdict.direction == "利空":
        # 利空不入池: 只进利空清单 (喂 gate0910 闸门与持仓红线)
        # R2-B1 同款防御: 调用方 stats 键集不一 (run_irm_full 初版缺本键,
        # 裸 += 一条利空即炸整批 —— 2026-09-14 互动易恢复出数后连炸一周实锤).
        stats["negatives"] = stats.get("negatives", 0) + 1
        negatives.append(
            f"{doc.symbols[0] if doc.symbols else '?'} {verdict.event_kind}: {doc.title[:50]}"
        )
        return
    if verdict.direction != "利好":
        return  # 中性 (定增/分红等) 不入池
    code = norm_code(doc.symbols[0]) if doc.symbols else ""
    if not code:
        # R2-B1: 防御式递增 —— 各调用方 stats 初始化键集不一 (preopen T+0 曾缺
        # 本键), 裸 += 一条脏码利好就炸整批; 与上方 clustered 同款配方
        stats["no_code"] = stats.get("no_code", 0) + 1  # 政策/宏观类无标的 → Phase 2 LLM 映射
        return
    nodes = cm.match_code(code)
    node = max(
        nodes,
        key=lambda n: {"核心": 3, "主要": 2, "沾边": 1}.get(n.relevance, 0),
        default=None,
    )
    _enter_event(
        st,
        cfg,
        cm,
        verdict,
        code,
        node,
        doc.doc_id,
        today,
        stats,
        title_content=f"{doc.title}\n{doc.content[:500]}",
        llm_active=llm_active,
        source_url=doc.url,
        doc_authority=doc_authority,
    )


def _enter_event(
    st: IntelStore,
    cfg: IntelConfig,
    cm: ChainMap,
    verdict: RuleVerdict,
    code: str,
    node: ChainNode | None,
    doc_id: str,
    today: date,
    stats: dict[str, Any],
    *,
    title_content: str = "",
    llm_active: bool = False,
    source_url: str = "",
    doc_authority: float = 0.5,
) -> None:
    """已知标的+可选节点 → 新颖度→事件→四问→分级→入池 (三入口共用)."""
    theme_id = node.theme_id if node else None
    event_key = f"{code}:{verdict.event_kind}"
    # 新颖度须在入库前查询 (题材优先, 标的兜底; 排除自身)
    novelty_days = st.last_seen_days(
        today, theme_id=theme_id, code=code, exclude_event_key=event_key
    )
    # SPEC 20260907 A1/B1: 标题语义指纹 (归一化) + 首证判定 —— 重复宣导
    # (同题近窗) 不计证据不续期; 每自然日每簇最多 1 次证据增长
    fp = hashlib.sha256(
        f"{verdict.event_kind}|{verdict.matched_keyword}|{theme_id or ''}|"
        f"{title_content.strip()[:60]}".encode()
    ).hexdigest()[:16]
    evidence, is_first_today = st.upsert_event(
        event_key,
        code,
        theme_id,
        doc_id,
        {
            "kind": verdict.event_kind,
            "direction": verdict.direction,
            "verifiability": verdict.verifiability,
            "magnitude": verdict.magnitude,
        },
        doc_authority=doc_authority,
        today=today,
        title_fp=fp,
        fp_window_days=cfg.renew_fp_window_days,
    )
    scores = four_q(
        verdict,
        theme_id=theme_id,
        code=code,
        evidence_count=evidence,
        theme_nodes=cm.theme_size(theme_id) if theme_id else 0,
        novelty_days=novelty_days,
        novelty_known=True,
    )
    comp = composite(scores, cfg)
    g = grade(comp, cfg)
    if g == "C":
        stats["grade_c_rejected"] += 1
        st.log_admissions([(today.isoformat(), "primary", code, "rejected", "grade_c", "{}")])
        return
    if needs_review(verdict, scores):
        # v4 §3.3 硬规则 3: confidence<0.6 (规则与 L2 双低) 永不自动入池
        stats["needs_review_skipped"] = stats.get("needs_review_skipped", 0) + 1
        st.log_admissions([(today.isoformat(), "primary", code, "rejected", "needs_review", "{}")])
        return
    # 可投性硬闸 (股票池建设 SPEC §7.2): 黑名单/限制名单/可投域五道闸,
    # 禁入者不落池只留痕 (fail-closed); 快照缺失时该闸自动降级跳过.
    verdict_gate = tradability.check_entry(cfg, code, today, store=st)
    if verdict_gate.banned:
        stats["gate_rejected"] = stats.get("gate_rejected", 0) + 1
        st.log_admissions(
            [
                (
                    today.isoformat(),
                    "primary",
                    code,
                    "rejected",
                    (verdict_gate.reasons or ("banned",))[0],
                    json.dumps(
                        {"event_key": event_key, "grade": g}, ensure_ascii=False, allow_nan=False
                    ),
                )
            ]
        )
        return
    # 再入冷却 (SPEC §8.2): 证伪/利空除名后冷却期内禁再入, 拦截留痕
    # 冷却判定用批同源时间(today)而非真墙钟(_now()) —— 批内一切判定以 biz_date
    # 为准(可回放性); 混用真墙钟会让回放/补算批的冷却语义随跑批时刻漂移
    # (2026-09-06 时间炸弹实测: 测试世界 reenterable_at=08-29 被真墙钟 09-06 判过期)。
    block_until = st.reentry_blocked(code, theme_id or "", today.isoformat())
    if block_until:
        stats["cooldown_rejected"] = stats.get("cooldown_rejected", 0) + 1
        st.log_admissions(
            [
                (
                    today.isoformat(),
                    "primary",
                    code,
                    "rejected",
                    "cooldown",
                    json.dumps(
                        {"reenterable_at": block_until}, ensure_ascii=False, allow_nan=False
                    ),
                )
            ]
        )
        return
    # SPEC 20260907 A1: 续期门槛 —— 新入=1.0; 今日首证=回补上限 0.8;
    # 同日重复证据=不续期 (freshness 与 last_renewed_at 均透传原值)
    existing = st.pool_entry_by_key(event_key)
    # J-02 轨A 入池前置题材占比判据 (执行方案 SPEC 20260913 §3.4): 新候选入池前
    # 按「当日已入池集合 ∪ 候选」计算题材占比, 超 hard 线逐笔拒入 (续期不增加
    # 题材份额, 不过此闸); 事后 enforce_theme_share 保留为兜底 (收盘溢出)。
    if existing is None and theme_id:
        ok_share, share_reason = cap_mod.theme_share_preadmit(st.load_active_pool(), theme_id, cfg)
        if not ok_share:
            stats["theme_share_pre_rejected"] = stats.get("theme_share_pre_rejected", 0) + 1
            st.log_admissions(
                [
                    (
                        today.isoformat(),
                        "primary",
                        code,
                        "rejected",
                        "theme_share_cap_pre",
                        json.dumps(
                            {"event_key": event_key, "theme_id": theme_id, "detail": share_reason},
                            ensure_ascii=False,
                            allow_nan=False,
                        ),
                    )
                ]
            )
            return
    if existing is None:
        freshness = 1.0
        last_renewed_at = None
    elif is_first_today:
        freshness = max(existing.freshness, cfg.freshness_renew_ceiling)
        last_renewed_at = None
    else:
        freshness = existing.freshness
        last_renewed_at = existing.last_renewed_at
    entry = PoolEntry(
        event_key=event_key,
        code=code,
        name=node.name if node else "",
        theme_id=theme_id,
        relevance=node.relevance if node else "主体",
        business_pct=node.business_pct if node else None,
        reason_summary=(
            verdict.event_kind
            + (f"·{verdict.matched_keyword}" if verdict.matched_keyword else "")
            + (f"·{cm.theme_name(theme_id)}" if theme_id else "")
        )[:60],
        source_url=source_url[:300],
        four_q=scores,
        composite=comp,
        event_grade=g,
        freshness=freshness,
        needs_review=needs_review(verdict, scores),
        magnitude=verdict.magnitude,
    )
    added = st.upsert_pool_entry(entry, last_renewed_at=last_renewed_at)
    st.log_admissions(
        [
            (
                today.isoformat(),
                "primary",
                code,
                "admitted",
                "",
                json.dumps(
                    {"event_key": event_key, "grade": g, "composite": comp, "theme_id": theme_id},
                    ensure_ascii=False,
                    allow_nan=False,
                ),
            )
        ]
    )
    if added:
        stats["added"] += 1
    elif is_first_today:
        stats["renewed"] += 1
    else:
        # B3 证据性质指标: 重复宣导免计次数 (晨报池周转段消费)
        stats["renew_skipped_dup"] = stats.get("renew_skipped_dup", 0) + 1
    if added and g in ("S", "A") and llm_active:
        _l3_enrich(st, cfg, entry, title_content, today, stats)


def _l3_enrich(
    st: IntelStore,
    cfg: IntelConfig,
    entry: PoolEntry,
    title_content: str,
    today: date,
    stats: dict[str, Any],
) -> None:
    """L3 深抽富化 (1C-⑦): 仅新增 S/A 条目; 日上限/缓存/记账三护栏.

    span 逐字校验在 llm.extract_l3 内机械强制; confidence<0.6 → 翻转
    needs_review (v4 硬规则 3 的 L3 版: 低置信深抽结论永不免检).
    """
    # P2-17 R2: setattr 缝落壳命名空间 / 跨刀支撑名在壳 —— 经壳函数级延迟导入取现值
    from my_trader_pkg.intel.run_batch import _biz_ts

    if st.count_cost_on(today, "L3") >= cfg.l3_daily_cap:
        stats["l3_capped"] = stats.get("l3_capped", 0) + 1
        return
    l3, usage = intel_llm.extract_l3(title_content, max_tokens=1024)
    if l3 is None:
        # 拒收/不可用: 重试已耗 tokens 仍入账 (月预算硬顶不因拒收低估)
        intel_llm.record_cost(
            st,
            usage,
            tier="L3",
            cluster_id=entry.event_key,
            ts=_biz_ts(today),
            exit_code="error_or_rejected",
            default_model=intel_llm.model_name(),
        )
        stats["l3_rejected"] = stats.get("l3_rejected", 0) + 1
        return
    intel_llm.record_cost(st, usage, tier="L3", cluster_id=entry.event_key, ts=_biz_ts(today))
    st.attach_l3(entry.event_key, l3)
    stats["l3_enriched"] = stats.get("l3_enriched", 0) + 1
    if float(l3.get("confidence", 0.0)) < 0.6:
        # 低置信: 翻 needs_review (不除名, 人工审边界样本)
        st.mark_needs_review(entry.event_key)
        stats["l3_low_confidence"] = stats.get("l3_low_confidence", 0) + 1


def _process_overseas(
    st: IntelStore,
    cfg: IntelConfig,
    cm: ChainMap,
    doc: Document,
    today: date,
    stats: dict[str, Any],
    negatives: list[str],
) -> None:
    """美股隔夜文档 → 题材映射链 (1B-⑤ v3, 方向分流):

    - 大涨 (pct ≥ 阈值) → 「海外映射」利好事件, 核心/主要节点入池
      (v4 §1: 美股龙头暴涨→A股映射);
    - 大跌 (pct ≤ -阈值) → 利空/证伪信号: 不入池, 进利空清单喂
      gate0910 与 v9 §4.3 瓦解判别器; 与大涨题材重叠时证伪优先.
    """
    # P2-17 R2: setattr 缝落壳命名空间 / 跨刀支撑名在壳 —— 经壳函数级延迟导入取现值
    from my_trader_pkg.intel.run_batch import _doc_published_at, _shadow_gate

    if _shadow_gate("overseas_us", cfg, today, stats):
        return
    movers = (getattr(doc, "extra", None) or {}).get("movers") or []
    up_themes: list[str] = []
    down_themes: set[str] = set()
    down_names: list[str] = []
    top_up = ""
    for m in movers:
        pct = float(m.get("pct", 0.0))
        themes = [t for t in m.get("themes", []) if cm.theme_nodes(t)]
        if pct < 0:
            down_names.append(f"{m.get('name')} {pct:+.2f}%")
            down_themes.update(themes)
        else:
            if not top_up:
                top_up = str(m.get("name") or "")
            for tid in themes:
                if tid not in up_themes:
                    up_themes.append(tid)
    # 入 documents 表 (方向随涨跌), 晨报利空清单/证伪通道经此持久化; 幂等
    from my_trader_pkg.intel.source_registry import SOURCES, extra_json_for

    if not st.insert_document(
        {
            "doc_id": doc.doc_id,
            "source": doc.source,
            "url": doc.url,
            "title": doc.title,
            "content": doc.content,
            "publish_date": doc.publish_date.isoformat(),
            "published_at": _doc_published_at(doc),
            "symbols": list(doc.symbols),
            "event_kind": "海外映射",
            "direction": "利空" if down_themes else "利好",
            "source_id": "overseas_us",
            "doc_type": "market",
            "authority": 0.7,
            "extra_json": extra_json_for(SOURCES["overseas_us"], getattr(doc, "extra", None) or {}),
        }
    ):
        return  # 幂等: 同日重跑不重复处理
    if down_themes:
        stats["overseas_negative"] = stats.get("overseas_negative", 0) + 1
        negatives.append(
            f"美股隔夜大跌: {', '.join(down_names[:3])} → 题材 "
            f"{sorted(down_themes)[:3]} (证伪信号, v9 §4.3)"
        )
    # 证伪联动降权 (8-19 复盘缺口): 大跌题材的池内存量条目同批降权,
    # 与利空清单/gate0910 并行 (后者按标的, 此处按题材)
    _falsify_downgrade(st, cfg, down_themes, today, stats)
    theme_ids = [t for t in up_themes if t not in down_themes]  # 证伪优先
    if not theme_ids and not movers:
        # 无关注清单命中时回退文本匹配 (指数事实兜底)
        hits = cm.match_text(doc.title + "\n" + doc.content[:1500], limit=2)
        theme_ids = [tid for tid, _n, _h in hits if tid not in down_themes]
    if not theme_ids:
        stats["overseas_no_theme"] = stats.get("overseas_no_theme", 0) + 1
        return
    verdict = RuleVerdict(
        is_noise=False,
        event_kind="海外映射",
        direction="利好",
        verifiability="预期型",
        magnitude="行业级",
        matched_keyword=f"美股:{top_up or '隔夜异动'}",
        confidence=0.75,
    )
    for theme_id in theme_ids[:3]:
        for node in cm.theme_nodes(theme_id):
            if node.relevance not in ("核心", "主要"):
                continue  # 沾边节点不参与题材级事件
            _enter_event(
                st,
                cfg,
                cm,
                verdict,
                node.code,
                node,
                doc.doc_id,
                today,
                stats,
                source_url=doc.url,
                doc_authority=0.7,
            )


def _falsify_downgrade(
    st: IntelStore,
    cfg: IntelConfig,
    down_themes: set[str],
    today: date,
    stats: dict[str, Any],
) -> None:
    """证伪联动降权 (8-19 复盘缺口收口, v9 §4.3 瓦解判别器).

    美股隔夜大跌证伪的题材 → 同题材存量活跃条目 composite ×factor
    并按同一口径重算分级; 降至 C 级 (< grade_b) 即出池 —— C 级本不
    入池, 证伪后不再满足准入. 批内幂等由 insert_document 守卫
    (同文档只处理一次), 不叠加连环降权.
    降权/出池判定下沉到 store.downgrade_entry 的原子 SQL (库内现值),
    防并发批次 renewal 后的应用级 lost update (2026-08-21 审计).
    """
    if not down_themes:
        return
    downgraded = exited = 0
    today_iso = today.isoformat()
    for e in st.load_active_pool():
        if not e.theme_id or e.theme_id not in down_themes:
            continue
        d, x = st.downgrade_entry(
            e.event_key,
            cfg.falsify_downgrade_factor,
            "·证伪降权",
            cfg.grade_s,
            cfg.grade_a,
            cfg.grade_b,
        )
        downgraded += d
        exited += x
        if x:
            # 再入冷却 (SPEC §8.2): 证伪出池 → cooldown_falsify 交易日禁再入
            # 写侧与读侧 (_enter_event) 同源锚批 today —— 真墙钟会让跨零点
            # 批的 reenterable_at 锚到 T+1, 冷却多拦一天 (2026-09-07 写侧清偿)
            ra = pool_mod.reenterable_at("falsify_downgrade", today_iso, cfg)
            if ra:
                st.record_reentry(e.code, e.theme_id or "", "falsify_downgrade", today_iso, ra)
            st.log_admissions(
                [(today_iso, "primary", e.code, "rejected", "falsify_downgrade", "{}")]
            )
    if downgraded or exited:
        logger.info(
            "证伪联动降权: 题材 %s → 降权 %d 条, 降至C出池 %d 条",
            sorted(down_themes),
            downgraded,
            exited,
        )
    stats["falsify_downgraded"] = downgraded
    stats["falsify_exited"] = exited


_ATTR_ENGINES: dict[int, Any] = {}


def _get_attr_engine(st: IntelStore, cfg: IntelConfig, cm: ChainMap) -> Any:
    """批进程内 AttributionEngine 单实例缓存 (索引构建一次, 归因 N 次)."""
    key = id(st)
    eng = _ATTR_ENGINES.get(key)
    if eng is None:
        from my_trader_pkg.intel.attribution import AttributionEngine

        eng = AttributionEngine(st, cfg, cm)
        _ATTR_ENGINES[key] = eng
    return eng


# ---- #4 阶段 3 (2026-10-06 上收): 批链写库侧只剩**薄封装**, 判据在咽喉 ----
#
# 判据的唯一权威是 :func:`my_trader_pkg.intel.store.content_identity` ——
# ``(source_id, url, title, content)`` 四项**逐字节全同**才判「同一篇文档」⇒ 复用已在
# 库 ``doc_id``、本链零写入; **任一不同一律两条都留**。
#
# 2026-10-06 阶段 3 把判据从两条链**上收到唯一咽喉**
# ``IntelStore.insert_document``: 本模块原先自建的预装索引 (``_IDENTITY_INDEX`` /
# ``_IDENTITY_QUERIED_URLS`` / ``preload_content_identity`` / ``_existing_identity_doc_id``)
# 已**整体删除** —— 它既是同一判据的第二份实现, 又依赖 ``documents.url`` 上的全表扫
# (生产库**只读副本**实测 ``WHERE url=?`` 中位 133.5ms、最坏 395ms), 而咽喉侧现在走
# ``idx_documents_source_url`` 精查 (同一副本实测中位 **0.030ms**), 预装在语义与性能上
# 都已多余。
#
# 为什么"上收"而不是"两链各自查": 判据此前只在 live 快讯链与 ``_process_news`` 两处
# 生效, 另外四个批链写库点 (``_insert_data_plane_docs`` / ``_process_doc`` /
# ``_process_overseas`` / ``_insert_market_doc``) 与**任何未来新链**结构上拦不到。
# 收口到咽喉后, 判据覆盖面 = 「所有经 ``insert_document`` 写库的链」, 且全仓只有一处实现。


def insert_document_deduped(
    st: Any, rec: dict[str, Any], stats: dict[str, Any] | None = None
) -> bool:
    """批链写库入口 —— **薄封装**, 判据在咽喉 (本函数不含判据).

    保留本名与本签名只为契约兼容: 调用方一律 ``if not ...: return``, 与
    ``insert_document`` 的「重复采集 / PIT 拒收 / 保守内容同一性命中」三者同观感
    (返回 False ⇒ 不入池/不归因/不重复计 ``docs_new``)。``stats`` 给定时命中计数进
    ``dup_merged`` (键名、语义、出现条件与上收前逐字一致 —— 由咽喉计数器
    ``identity_merged_docs`` 的差值导出, 不再由本模块自行判定)。
    """
    from my_trader_pkg.intel.store import insert_document_tracked

    return insert_document_tracked(st, rec, stats)


def _process_news(
    st: IntelStore,
    cfg: IntelConfig,
    cm: ChainMap,
    doc: Document,
    today: date,
    stats: dict[str, Any],
    negatives: list[str],
    llm_active: bool,
    *,
    source_id: str = "",
) -> None:
    """政策新闻文档 (无标的) → 影响力打分 → 政策分类 → 题材映射 → 入池.

    新闻与公告不同: 「谁说的 / 说多大的事」由 news_impact 打分
    (权威度×涉及面), 低分只落库留痕不进池; 高分政策利好按知识库
    关键词映射题材, 核心/主要节点入池 (与美股题材映射链同构).

    source_id 显式传入时 (sina_roll/pbc_omo 独立记账源) 直接取注册表
    doc_type, 不走 url scheme 推导.
    """
    # P2-17 R2: setattr 缝落壳命名空间 / 跨刀支撑名在壳 —— 经壳函数级延迟导入取现值
    from my_trader_pkg.intel.run_batch import (
        _doc_published_at,
        _get_attr_engine,
        _shadow_gate,
        score_news,
    )

    if source_id:
        from my_trader_pkg.intel.source_registry import SOURCES

        spec = SOURCES.get(source_id)
        sid, dt = source_id, spec.doc_type if spec else "flash"
    else:
        # URL 归属**唯一权威** (2026-10-06 决策 1): 原实现在此处硬编码
        # cctv/jin10 + 其余一律 gov_flash, 与 live_scan 的同名推导**互不相同**
        # (后者另认 xinhua) ⇒ 同一 raw 走两链得不同 source_id/doc_type。现两链
        # 同调 sid_from_url, 残余仍归 gov_flash (本通道的合并聚合桶); doc_type
        # 取注册表 (禁硬编码)。
        from my_trader_pkg.intel.source_registry import SOURCES, sid_from_url

        sid = sid_from_url(str(doc.url or "")) or "gov_flash"
        _spec = SOURCES.get(sid)
        dt = _spec.doc_type if _spec else "flash"
    if _shadow_gate(sid, cfg, today, stats):
        return
    impact = score_news(
        doc.title,
        author=doc.author,
        content=doc.content,
        important=bool((getattr(doc, "extra", None) or {}).get("important")),
    )
    verdict = classify_policy(doc.title, doc.content)
    from my_trader_pkg.intel.source_registry import SOURCES, authority_for, extra_json_for

    spec = SOURCES.get(sid)
    doc_authority = authority_for(
        str(getattr(doc, "author", "") or ""), spec.authority if spec else 0.5
    )
    rec = {
        "doc_id": doc.doc_id,
        "source": doc.source,
        "url": doc.url,
        "title": doc.title,
        "content": doc.content,
        "publish_date": doc.publish_date.isoformat(),
        "published_at": _doc_published_at(doc),
        "symbols": list(doc.symbols),
        "event_kind": verdict.event_kind if not verdict.is_noise else "噪音",
        "direction": verdict.direction if not verdict.is_noise else "中性",
        "source_id": sid,
        "doc_type": dt,
        "authority": doc_authority,
        "author": getattr(doc, "author", "") or "",
        "extra_json": extra_json_for(spec, getattr(doc, "extra", None) or {}) if spec else {},
    }
    if not insert_document_deduped(st, rec, stats):
        # 幂等: 已处理过; 或四项逐字节全同 (跨链/重复采集) ⇒ 复用已在库 doc_id,
        # 本链零写入 (不入池/不归因/不重复计 docs_new), 与 live 链同语义
        return
    stats["docs_new"] += 1
    # 归因 (信息源扩容 SPEC §9.6): L1 词典直提 + L2 题材成分 → doc_attribution;
    # L3 仅 S 级/政策类触发, 预算护栏在 attribution.run_l3 内; 归因是增强层,
    # 失败只告警不炸基础入池链路
    try:
        from my_trader_pkg.intel.attribution import association_codes, is_s_level

        attr_engine = _get_attr_engine(st, cfg, cm)
        s_level = is_s_level(doc.title, doc.content)
        # 分档关联 (缺口①): S/A 级走全层 (dict+theme+§9.4 既有 L3 触发面),
        # L 级只走 dict+theme。**LLM 触发面 = §9.4 原文, 一字未改** ——
        # 旧实现即 ``dt == "policy" or is_s_level(...)``, 本次不新增调用点、
        # 不提高任何上限 (attribution_daily_cap / l3_daily_cap /
        # monthly_budget_yuan 全部不动), 分级只用于回写与观测。
        attr_out = attr_engine.attribute(
            rec,
            today=today,
            llm=(dt == "policy" or s_level),
            stats=stats,
        )
        stats["attr_news"] = stats.get("attr_news", 0) + 1
        level = (
            "S" if attr_out.get("s_level") else ("A" if attr_out.get("priority") == "H" else "L")
        )
        stats[f"attr_news_{level}"] = stats.get(f"attr_news_{level}", 0) + 1
        # documents.symbols 回写**全层**关联码 (L1 词典提及 + L2 题材受益标的;
        # L3 产物同经 beneficiaries 并入)。旧实现只回写 L1 mentions ⇒ 生产实测
        # 近 7 日快讯里 64.4% 有 code 级归因的文档 symbols 恒空 (jin10 73.6%),
        # SPEC §9.7「快讯 symbols 不再恒空」契约在题材层失效。
        codes = association_codes(attr_out)
        if codes:
            st.update_document_symbols(doc.doc_id, codes)
            stats["attr_symbols_written"] = stats.get("attr_symbols_written", 0) + 1
    except Exception:
        logger.warning("新闻归因失败 (跳过): %s", doc.url[:80], exc_info=True)
    # sid 推导 = sid_from_url (2026-10-06 决策 1) ⇒ 本链可产生快讯族全景
    # (cctv/jin10 + sina/ths_flash/wscn/xinhua_roll) 与残余 gov_flash。
    # 分钟级 published_at 兜底告警面**按源族**判: 凡注册表 doc_type=flash 的源
    # (含四路归位后的 sina/ths_flash/wscn) 缺 published_at 都应告警 —— 保留
    # 原 jin10/gov_flash 两值以免扩大告警面 (源族判据的放宽另案评估)。
    if sid in ("jin10", "gov_flash") and not (getattr(doc, "extra", None) or {}).get(
        "published_at"
    ):
        # 快讯分钟级 PIT 兜底为日期精度 → 近似口径标注 (§9.3 告警面)
        logger.warning("快讯 published_at 缺失, 日期精度兜底 (近似口径): %s", doc.url[:80])
        stats["news_date_fallback"] = stats.get("news_date_fallback", 0) + 1
    if verdict.is_noise:
        stats["noise"] += 1
        return
    if impact.score < cfg.news_impact_min:
        # 低影响新闻: 只落库留痕 (审计/回查), 不进池不烧 LLM
        stats["news_low_impact"] = stats.get("news_low_impact", 0) + 1
        return
    if llm_active and verdict.confidence < 0.6:
        verdict = _llm_escalate(st, cfg, doc.title, doc.content, verdict, today, stats)
    if (
        verdict.confidence < 0.6
        and verdict.direction == "中性"
        and impact.magnitude != "公司级"
        and (impact.authority >= 0.9 or bool((getattr(doc, "extra", None) or {}).get("important")))
    ):
        # 宣导默认利好: 央媒权威源的行业/国家级报道无政策动词也默认利好
        # (「织密农村物流网」类), 或源站编辑人工标定 important 的金十重磅
        # 快讯 (如「朱雀三号回收」) —— 外交/仪式类为 公司级 已被排除,
        # 假阳性在题材匹配层自然淘汰
        verdict = RuleVerdict(
            is_noise=False,
            event_kind="政策动态",
            direction="利好",
            verifiability="预期型",
            magnitude="行业级",
            matched_keyword="重磅宣导",
            confidence=0.6,
        )
    if verdict.direction == "利空":
        stats["negatives"] += 1
        negatives.append(f"政策利空: {doc.title[:50]}")
        return
    if verdict.direction != "利好":
        stats["news_neutral"] = stats.get("news_neutral", 0) + 1
        return
    if impact.magnitude == "国家级":
        # 政策定调 → 兑现风险分加成 (scoring 国家级 +0.15)
        verdict = replace(verdict, magnitude="国家级")
    themes = cm.match_text(f"{doc.title}\n{doc.content[:1500]}", limit=3)
    if not themes:
        stats["news_no_theme"] = stats.get("news_no_theme", 0) + 1
        return
    for theme_id, _name, _hits in themes:
        for node in cm.theme_nodes(theme_id):
            if node.relevance not in ("核心", "主要"):
                continue
            _enter_event(
                st,
                cfg,
                cm,
                verdict,
                node.code,
                node,
                doc.doc_id,
                today,
                stats,
                title_content=f"{doc.title}\n{doc.content[:500]}",
                llm_active=llm_active,
                source_url=doc.url,
                doc_authority=doc_authority,  # B3: 新闻通道权威落 events.authority
            )
