"""公告事件 → KG Event 节点 + ``has_event`` 边 (Sprint 3-A).

数据源
======
1. **主路径** — :class:`knowledge.ingestion.AnnouncementIngestor`:
   把巨潮公告标题 / 类型 / 日期抽成 Event, 滚动入库.
2. **fixture 兜底** — ``corporate_events.json`` 12 个种子事件, 保证 DoD
   "≥ 10 Event" 在 announcement ETL 不可达时仍能达成.

事件类型抽取启发式
==================
从 ``Document.title`` 关键词分类:
- 季报 / 半年报 / 年报 → ``periodic_report``
- 分红 / 派息 → ``dividend``
- 股东大会 / 临时大会 → ``corporate_action``
- 高管 / 董事 / 监事 → ``executive_change``
- 监管 / 处罚 / 问询 → ``regulatory``
- 其他 → ``corporate_action``

边
==
- ``Company  --has_event-->  Event``  (按 Document.symbols 关联;
  一个事件可挂多个 Company, 多 symbol 公告)

Returns
-------
``ingest_event()`` 返回 ``{"new_entities": int, "new_triples": int,
"sources": {"fixture": int, "etl": int}, "by_type": dict, "duration_sec": float}``.
"""

from __future__ import annotations

import contextlib
import datetime as _dt
import json
import logging
import os
from collections.abc import Iterable
from pathlib import Path
from typing import Any

# 与 knowledge.ingestion.fetchers._TRUTHY 同口径的 env 真值集合（import 失败
# 路径下无法调用其 live_mode_enabled，直读 env 时用，禁止双语义）。
_LIVE_TRUTHY = frozenset({"1", "true", "yes", "on"})

from my_trader_pkg.common.clock import clock
from my_trader_pkg.kg.store import KGStore
from my_trader_pkg.common.tz_utils import cn_trading_day
from my_trader_pkg.kg.types import (
    ENTITY_COMPANY,
    ENTITY_EVENT,
    PRED_HAS_EVENT,
    KGEntity,
    KGTriple,
)

logger = logging.getLogger(__name__)

_FIXTURE_PATH = Path(__file__).resolve().parent / "fixtures" / "corporate_events.json"

# 启发式关键词 → event_type
_EVENT_TYPE_KEYWORDS: tuple[tuple[str, str], ...] = (
    ("季度报告", "periodic_report"),
    ("季报", "periodic_report"),
    ("半年报", "periodic_report"),
    ("年度报告", "periodic_report"),
    ("年报", "periodic_report"),
    ("利润分配", "dividend"),
    ("现金红利", "dividend"),
    ("分红", "dividend"),
    ("派息", "dividend"),
    ("派发现金", "dividend"),
    ("股东大会", "corporate_action"),
    ("董事会", "corporate_action"),
    ("监管", "regulatory"),
    ("处罚", "regulatory"),
    ("问询函", "regulatory"),
    ("辞任", "executive_change"),
    ("聘任", "executive_change"),
    ("辞职", "executive_change"),
    ("高管", "executive_change"),
    ("董事", "executive_change"),
    ("发行", "corporate_action"),
    ("环评", "corporate_action"),
)


def classify_event_type(title: str) -> str:
    """从标题猜事件类型. 命中第一条返回; 都不命中给 ``corporate_action`` 兜底."""
    for kw, etype in _EVENT_TYPE_KEYWORDS:
        if kw in title:
            return etype
    return "corporate_action"


def ingest_event(
    store: KGStore,
    *,
    since: _dt.date | None = None,
    fixture_path: Path | None = None,
    enable_fixture: bool = True,
    enable_etl: bool = True,
    source_tag: str = "announcement_event",
) -> dict[str, Any]:
    """从 fixture + announcement ETL 抽 Event 节点 + Company has_event 边.

    Parameters
    ----------
    store : KGStore
    since : datetime.date, optional
        ETL 滚动入库的截取日期 (默认 7 天前). fixture 不受此影响 (一次性).
    fixture_path : Path, optional
    enable_fixture : bool
    enable_etl : bool
        ``False`` 跳过 announcement ETL (单测默认), 只跑 fixture.
    """
    start = clock.perf_sec()
    fixture_count = 0
    etl_count = 0
    new_triples = 0
    by_type: dict[str, int] = {}

    # H-213 修复：直调路径（非 CLI）自带 batch——此前只有 kg.cli 层包裹，
    # ingest/__init__ 推荐用法直调时每实体全量 JSON 写盘 O(N²)（千级事件分钟级卡顿）。
    with store.batch():
        if enable_fixture:
            fixture_count, fix_triples, fix_by_type = _ingest_fixture_events(
                store, fixture_path or _FIXTURE_PATH, source_tag
            )
            new_triples += fix_triples
            for k, v in fix_by_type.items():
                by_type[k] = by_type.get(k, 0) + v

        if enable_etl:
            if since is None:
                since = cn_trading_day() - _dt.timedelta(days=7)
            etl_count, etl_triples, etl_by_type = _ingest_etl_events(store, since, source_tag)
            new_triples += etl_triples
            for k, v in etl_by_type.items():
                by_type[k] = by_type.get(k, 0) + v

    duration = clock.perf_sec() - start
    return {
        "new_entities": fixture_count + etl_count,
        "new_triples": new_triples,
        "sources": {"fixture": fixture_count, "etl": etl_count},
        "by_type": by_type,
        "duration_sec": round(duration, 3),
    }


# ──────────────────────────────────────────────────────────────────────────────
# fixture 路径
# ──────────────────────────────────────────────────────────────────────────────


def _ingest_fixture_events(
    store: KGStore,
    path: Path,
    source_tag: str,
) -> tuple[int, int, dict[str, int]]:
    if not path.exists():
        logger.warning("[kg.ingest.event] fixture 缺失: %s", path)
        return 0, 0, {}
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        logger.warning("[kg.ingest.event] fixture 读取失败: %s", exc)
        return 0, 0, {}
    items = raw.get("events") if isinstance(raw, dict) else raw
    if not isinstance(items, list):
        return 0, 0, {}
    n = 0
    n_triples = 0
    by_type: dict[str, int] = {}
    for item in items:
        if not isinstance(item, dict):
            continue
        event_id = str(item.get("event_id") or "").strip()
        symbol = str(item.get("symbol") or "").strip()
        etype = str(item.get("event_type") or "").strip() or "corporate_action"
        name = str(item.get("name") or "").strip()
        publish_date = str(item.get("publish_date") or "").strip()
        summary = str(item.get("summary") or "").strip()
        if not event_id or not symbol:
            continue
        try:
            entity = KGEntity(
                entity_id=event_id,
                entity_type=ENTITY_EVENT,
                name=name or event_id,
                description=summary,
                properties={
                    "event_type": etype,
                    "symbol": symbol,
                    "publish_date": publish_date,
                    "source": "fixture",
                },
            )
        except ValueError as exc:
            logger.debug("[kg.ingest.event] 跳过非法 event: %s (%s)", event_id, exc)
            continue
        existed = store.get_entity(event_id) is not None
        store.upsert_entity(entity)
        # KG-A-07 (2026-09-30 首审): 只计真正新增 (对齐 ETL 路径范本) —— 重跑不虚增
        if not existed:
            n += 1
            by_type[etype] = by_type.get(etype, 0) + 1
        # 确保 Company 节点存在 (announcement 提到的公司可能 fixture 未覆盖)
        _ensure_company_node(store, symbol)
        canonical = _normalize_company_id(symbol)
        had_edge = (PRED_HAS_EVENT, event_id) in store.out_edges(canonical)
        try:
            if not had_edge and store.add_triple(
                KGTriple(
                    # 审计补漏（2026-08-17）：与 ETL 路径（H-202 归一化）对称——
                    # 边主体统一用 canonical id，防 fixture 混入裸码时再造孤儿边。
                    subject=canonical,
                    predicate=PRED_HAS_EVENT,
                    object=event_id,
                    source=source_tag,
                )
            ):
                n_triples += 1
        except ValueError as exc:
            logger.debug("[kg.ingest.event] 跳过非法 has_event: %s", exc)
    logger.info("[kg.ingest.event] fixture 事件入库 entities=%d triples=%d", n, n_triples)
    return n, n_triples, by_type


# ──────────────────────────────────────────────────────────────────────────────
# ETL 路径 — 走 AnnouncementIngestor
# ──────────────────────────────────────────────────────────────────────────────


def _ingest_etl_events(
    store: KGStore,
    since: _dt.date,
    source_tag: str,
) -> tuple[int, int, dict[str, int]]:
    """从 :class:`knowledge.ingestion.AnnouncementIngestor` 抽 Event."""
    try:
        from my_trader_pkg.knowledge.ingestion.announcement import AnnouncementIngestor
    except ImportError as exc:
        logger.warning("[kg.ingest.event] knowledge.ingestion 不可导入: %s", exc)
        return 0, 0, {}
    # live 模式 (env MT_KNOWLEDGE_LIVE) 注入巨潮公告真实 fetcher —— 与
    # knowledge.cli 共用同一开关, 一处 env 让 RAG 与 KG 双双切到真实数据.
    fetcher = None
    try:
        from my_trader_pkg.knowledge.ingestion.fetchers import build_fetcher, live_mode_enabled

        if live_mode_enabled():
            fetcher = build_fetcher("announcement")
            logger.info("[kg.ingest.event] live 模式: 注入巨潮公告真实 fetcher")
    except ImportError as exc:
        # H-107 修复：live 模式下 fetchers 不可导入是依赖异常——红线「绝不静默回退
        # fixture 假数据」（fetchers 包自declare）禁止把演示数据当真实事件入库；
        # 记 error 并返回空（本源失败），非 live 模式才允许 fixture 兜底。
        # 2026-08-17 独立审计修复：live_mode_enabled 只在 try 内导入，import 失败
        # 落到本分支时名字未绑定，调用必 UnboundLocalError（H-107 要处理的场景
        # 自身崩溃）。改为直读同一 env（与 fetchers.live_mode_enabled 同口径，
        # cli_flag 路径在 KG ETL 不适用），不依赖未绑定名。
        _live = os.environ.get("MT_KNOWLEDGE_LIVE", "").strip().lower() in _LIVE_TRUTHY
        if _live:
            logger.error(
                "[kg.ingest.event] live 模式下 fetchers 不可导入, 本事件源返回空 "
                "(绝不回退 fixture 假数据): %s",
                exc,
            )
            return 0, 0, {}
        logger.warning(
            "[kg.ingest.event] fetchers 不可导入, 非 live 模式允许 fixture 兜底: %s", exc
        )
    try:
        ingestor = AnnouncementIngestor(fetcher=fetcher)
        docs: Iterable = ingestor.fetch_since(since)
    except Exception as exc:
        logger.warning("[kg.ingest.event] AnnouncementIngestor 异常: %s", exc)
        return 0, 0, {}
    n = 0
    n_triples = 0
    by_type: dict[str, int] = {}

    # KG-A-04 (2026-09-30 首审): fetch_since 是生成器 —— live 模式翻页/网络错误
    # 在**迭代中**抛出, 上方构造期 try 接不到, 旧实现直接炸穿 ingest_event (红线
    # R1「announcement ETL 报错不应阻断 ingest」失守)。包装为安全迭代: 中断按已
    # 产出部分收尾; 单 doc 处理异常只跳过该条; close 移入 finally 兑现 H-112
    # (原实现 close 在循环后, 中断路径连接池泄漏)。
    def _safe_docs() -> Iterable:
        try:
            yield from docs
        except Exception as exc:
            logger.warning(
                "[kg.ingest.event] ETL 迭代中断 (上游翻页/网络错误), 返回已处理部分: %s", exc
            )

    try:
        for doc in _safe_docs():
            try:
                title = str(getattr(doc, "title", "") or "").strip()
                symbols = list(getattr(doc, "symbols", ()) or ())
                doc_id = str(getattr(doc, "doc_id", "") or "").strip()
                pub_date = getattr(doc, "publish_date", None)
                extra = getattr(doc, "extra", {}) or {}
            except Exception as exc:
                logger.debug("[kg.ingest.event] 跳过 doc: %s", exc)
                continue
            if not doc_id or not title or not symbols:
                continue
            # 优先复用公告自带的 announcement_type, 否则启发式
            etype = str(extra.get("announcement_type") or "").strip() or classify_event_type(title)
            if etype == "periodic":  # AnnouncementIngestor 用 "periodic" 短名
                etype = "periodic_report"
            elif etype == "corporate":
                etype = "corporate_action"

            event_id = f"evt-{doc_id}"
            publish_iso = ""
            if isinstance(pub_date, _dt.date):
                publish_iso = pub_date.isoformat()
            try:
                entity = KGEntity(
                    entity_id=event_id,
                    entity_type=ENTITY_EVENT,
                    name=title,
                    properties={
                        "event_type": etype,
                        "symbol": symbols[0],
                        "publish_date": publish_iso,
                        "source": "announcement_etl",
                        "all_symbols": symbols,
                    },
                )
            except ValueError as exc:
                logger.debug("[kg.ingest.event] 跳过 ETL 非法 event: %s", exc)
                continue
            existed = store.get_entity(event_id) is not None
            store.upsert_entity(entity)
            if not existed:
                n += 1
                by_type[etype] = by_type.get(etype, 0) + 1
            for sym in symbols:
                sym = str(sym).strip()
                if not sym:
                    continue
                # H-202 修复：边主体与公司节点同一归一化口径——此前 _ensure_company_node
                # 建 600519.SH 节点但边挂在原始 "600519" 上，live 公告事件全部成为
                # 孤儿边（enrich 检索不可见，真实事件全灭）。
                canonical = _normalize_company_id(sym)
                _ensure_company_node(store, sym)
                # KG-A-07: had_edge 只计真正新增, 重跑不虚增
                had_edge = (PRED_HAS_EVENT, event_id) in store.out_edges(canonical)
                try:
                    if not had_edge and store.add_triple(
                        KGTriple(
                            subject=canonical,
                            predicate=PRED_HAS_EVENT,
                            object=event_id,
                            source=source_tag,
                        )
                    ):
                        n_triples += 1
                except ValueError:
                    logger.debug("事件边三元组入库被拒按跳过处理: %r", event_id, exc_info=True)
                    continue
    finally:
        # KG-A-04: close 移入 finally —— H-112「关闭 fetcher 连接池」在迭代
        # 中断路径也必须兑现。
        close_fn = getattr(ingestor, "close", None)
        if callable(close_fn):
            with contextlib.suppress(Exception):
                close_fn()
    logger.info("[kg.ingest.event] ETL 事件入库 entities=%d triples=%d", n, n_triples)
    return n, n_triples, by_type


def _ensure_company_node(store: KGStore, symbol: str) -> None:
    """announcement 里出现的公司若没在 universe ingest 阶段建过, 先补一个空节点."""
    canonical = _normalize_company_id(symbol)
    if store.get_entity(canonical) is not None:
        return
    with contextlib.suppress(ValueError):
        store.upsert_entity(
            KGEntity(
                entity_id=canonical,
                entity_type=ENTITY_COMPANY,
                name=canonical,
                properties={"source": "event_backfill"},
            )
        )


def _normalize_company_id(symbol: str) -> str:
    """``600519`` → ``600519.SH``; 已带后缀的原样返回. 简化版, 不查 exchange API."""
    sym = symbol.strip()
    if "." in sym:
        return sym
    # A 股裸码固定 6 位：非 6 位裸码不加后缀原样返回 —— 5 位码（如 HK "00700"）
    # 会被下方 ``sym[0] in ("0","3","2")`` 误加 .SZ 制造口径分裂实体（2026-09-28
    # 24h 审计：chain_map H-202 同族收口复用本函数后此面进入题材成员链路）。
    if len(sym) != 6:
        return sym
    # H-208 修复（2026-08-17 审计再修）：按交易所前缀标准补后缀，与平台其他
    # 口径（universe/REST/用户查询）一致——
    #   6xx → .SH（沪A）；900 → .SH（沪B，标准 ID 本就带 .SH，此前 H-208 第一版
    #        把 9 开头不加后缀，理由写反了：900901.SH 才是真实 B 股 ID，裸码
    #        反而制造口径分裂，恰是 H-202 要消灭的孤儿边问题）；
    #   0xx/3xx/2xx → .SZ（深A / 深B 200）；
    #   8xx/4xx/920 → .BJ（北交所 83/87/43/920）；
    #   其余不能确定的保底原样返回。
    if sym[:3] == "920":
        return f"{sym}.BJ"
    if sym and sym[0] in ("6", "9"):
        return f"{sym}.SH"
    if sym and sym[0] in ("0", "3", "2"):
        return f"{sym}.SZ"
    if sym and sym[0] in ("8", "4"):
        return f"{sym}.BJ"
    return sym


__all__ = ["classify_event_type", "ingest_event"]
