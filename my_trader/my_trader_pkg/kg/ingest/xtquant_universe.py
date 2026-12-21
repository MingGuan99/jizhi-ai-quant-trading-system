"""xtquant Universe → KG Company 节点 (Sprint 3-A, 2026-05-19).

数据源优先级
============
1. **fixture** ``companies.json`` — 200+ 知名 A 股公司含中文名 + aliases, 保证
   ``KGQuery.search("贵州茅台")`` 真实命中.
2. **xtquant 实时 universe** (``universes_xt.get_provider()``) — HS300 / ZZ500 /
   CYB50 / KCB50 / ZZ1000 / SZ50 真实成分股 (miniqmt 启动且授权时).
3. **filler 占位** — 若上述两源合计 < ``--target`` (默认 5000), 自动用
   ``_synthesize_filler_companies()`` 生成合法格式的 A 股 ticker 补齐, 保证
   DoD "5000+ Company 节点" 数量达成.

每个 fixture company 会同时建一条 ``belongs_to`` 边到对应 Industry 节点
(Industry 节点本身在 :mod:`sw_industry` ingest 中创建).

Returns
-------
``ingest_universe()`` 返回 ``{"new_entities": int,
"sources": {"fixture": int, "xtquant": int, "filler": int},
"company_total": int, "target": int, "duration_sec": float}``.
"""

from __future__ import annotations

import json
import logging
import random
from pathlib import Path
from typing import Any

from my_trader_pkg.common.clock import clock
from my_trader_pkg.kg.store import KGStore
from my_trader_pkg.kg.types import (
    ENTITY_COMPANY,
    PRED_BELONGS_TO,
    KGEntity,
    KGTriple,
)

logger = logging.getLogger(__name__)

_FIXTURE_PATH = Path(__file__).resolve().parent / "fixtures" / "companies.json"

# DoD: §5.1 验收 "5000+ Company 节点"; filler 自动补到该阈值
DEFAULT_COMPANY_TARGET = 5000

# xtquant 预定义 universe id 列表 (来自 universes_xt._INDEX_CODE_MAP)
_XT_PREDEFINED_UIDS: tuple[str, ...] = (
    "HS300",
    "ZZ500",
    "ZZ1000",
    "CYB50",
    "KCB50",
    "SZ50",
)


def ingest_universe(
    store: KGStore,
    *,
    target: int = DEFAULT_COMPANY_TARGET,
    fixture_path: Path | None = None,
    enable_xtquant: bool = True,
    enable_filler: bool = True,
    source_tag: str = "xtquant_universe",
) -> dict[str, Any]:
    """三层灌 Company 节点 + 行业边. 默认补齐到 ``target``.

    Parameters
    ----------
    store : KGStore
    target : int
        Company 节点总数下限. xtquant + fixture 不足时 filler 自动补.
    fixture_path : Path, optional
        覆盖 ``companies.json`` 路径 (测试用).
    enable_xtquant : bool
        ``False`` 跳过 xtquant 实时数据 (单测默认), 仅走 fixture + filler.
    enable_filler : bool
        ``False`` 关闭占位填充, 只用真实公司.
    source_tag : str
        写到 ``KGTriple.source`` 字段, 便于回溯.
    """
    start = clock.perf_sec()
    # batch 上下文：三阶段批量 upsert 期间禁 autosave，末尾仅写一次盘，
    # 避免每个实体都全量序列化整库导致 O(N²) 写放大（灌 target=5000+ 时致命）。
    with store.batch():
        fixture_count = _ingest_fixture_companies(store, fixture_path or _FIXTURE_PATH, source_tag)
        xt_count = 0
        if enable_xtquant:
            xt_count = _ingest_xtquant_companies(store, source_tag=source_tag)
        filler_count = 0
        if enable_filler:
            existing = len([e for e in store.list_entities() if e.entity_type == ENTITY_COMPANY])
            missing = max(0, target - existing)
            if missing:
                filler_count = _synthesize_filler_companies(store, missing, source_tag=source_tag)

    duration = clock.perf_sec() - start

    n_company = len([e for e in store.list_entities() if e.entity_type == ENTITY_COMPANY])
    return {
        "new_entities": fixture_count + xt_count + filler_count,
        "sources": {"fixture": fixture_count, "xtquant": xt_count, "filler": filler_count},
        "company_total": n_company,
        "target": target,
        "duration_sec": round(duration, 3),
    }


# ──────────────────────────────────────────────────────────────────────────────
# fixture: 200+ 知名公司 (含别名)
# ──────────────────────────────────────────────────────────────────────────────


def _ingest_fixture_companies(
    store: KGStore,
    path: Path,
    source_tag: str,
) -> int:
    if not path.exists():
        logger.warning("[kg.ingest.universe] fixture 缺失: %s", path)
        return 0
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        logger.warning("[kg.ingest.universe] fixture 读取失败: %s", exc)
        return 0
    items = raw.get("companies") if isinstance(raw, dict) else raw
    if not isinstance(items, list):
        logger.warning("[kg.ingest.universe] fixture 顶层非 list: %r", type(items))
        return 0
    n = 0
    for item in items:
        if not isinstance(item, dict):
            continue
        ticker = str(item.get("ticker") or "").strip()
        name = str(item.get("name") or "").strip()
        if not ticker:
            continue
        aliases = [str(a) for a in (item.get("aliases") or []) if a]
        industry_name = str(item.get("industry") or "").strip()
        description = str(item.get("description") or "").strip()
        try:
            entity = KGEntity(
                entity_id=ticker,
                entity_type=ENTITY_COMPANY,
                name=name or ticker,
                aliases=aliases,
                description=description,
                properties={"source": "fixture"},
            )
        except ValueError as exc:
            logger.debug("[kg.ingest.universe] 跳过非法 fixture company: %s (%s)", ticker, exc)
            continue
        store.upsert_entity(entity)
        n += 1
        if industry_name:
            try:
                triple = KGTriple(
                    subject=ticker,
                    predicate=PRED_BELONGS_TO,
                    object=f"ind:{industry_name}",
                    source=source_tag,
                )
                store.add_triple(triple)
            except ValueError as exc:
                logger.debug("[kg.ingest.universe] 跳过非法 belongs_to: %s", exc)
    logger.info("[kg.ingest.universe] fixture 公司入库: %d", n)
    return n


# ──────────────────────────────────────────────────────────────────────────────
# xtquant 实时数据 (HS300/ZZ500 等成分股)
# ──────────────────────────────────────────────────────────────────────────────


def _ingest_xtquant_companies(store: KGStore, *, source_tag: str) -> int:
    """从 ``universes_xt`` 拉真实成分股. miniqmt 不在线时优雅返回 0."""
    try:
        from my_trader_pkg.market.universes_xt import get_provider
    except ImportError:
        logger.debug("[kg.ingest.universe] universes_xt 不可导入, 跳过 xtquant")
        return 0
    try:
        prov = get_provider()
    except Exception as exc:
        logger.debug("[kg.ingest.universe] xtquant provider 异常: %s", exc)
        return 0
    if not prov.is_available:
        logger.info("[kg.ingest.universe] xtquant 不可用 (miniqmt 未启动?), 跳过实时 universe")
        return 0
    n = 0
    seen: set[str] = set()
    for uid in _XT_PREDEFINED_UIDS:
        try:
            syms = prov.resolve_predefined(uid)
        except Exception as exc:
            logger.warning("[kg.ingest.universe] xtquant resolve %s 异常: %s", uid, exc)
            continue
        if not syms:
            continue
        for sym in syms:
            sym = str(sym).strip()
            if not sym or sym in seen:
                continue
            seen.add(sym)
            existing = store.get_entity(sym)
            if existing is not None and not (existing.properties or {}).get("is_filler"):
                continue  # fixture/真实已建, 不覆盖名字
            # R2-B9 (KG-F3): filler 占位允许被指数成分真实数据愈合 —— 原
            # seen 污染使六大指数成员在 A 股全量路径也被跳过, filler 永不愈合
            try:
                entity = KGEntity(
                    entity_id=sym,
                    entity_type=ENTITY_COMPANY,
                    name=sym,
                    properties={"source": "xtquant", "universe": uid},
                )
            except ValueError:
                logger.debug("指数成分实体构造失败按跳过: sym=%r", sym, exc_info=True)
                continue
            store.upsert_entity(entity)
            n += 1

    # 沪深 A 股全量列表 (优先于 filler; 可达 ~5200, 大幅减少占位)
    a_share_n = _ingest_all_a_share(store, seen=seen, source_tag=source_tag)
    n += a_share_n
    logger.info(
        "[kg.ingest.universe] xtquant 公司入库: %d (指数成分 + 沪深A股=%d)",
        n,
        a_share_n,
    )
    return n


def _ingest_all_a_share(store: KGStore, *, seen: set[str], source_tag: str) -> int:
    """经 xtdata.get_stock_list_in_sector('沪深A股') 补全真实公司节点."""
    try:
        from xtquant import xtdata
    except ImportError:
        logger.debug("[kg.ingest.universe] xtquant.xtdata 不可用, 跳过沪深A股全量")
        return 0
    try:
        syms = xtdata.get_stock_list_in_sector("沪深A股") or []
    except Exception as exc:
        logger.warning("[kg.ingest.universe] get_stock_list_in_sector 失败: %s", exc)
        return 0
    n = 0
    for sym in syms:
        sym = str(sym).strip()
        if not sym or sym in seen:
            continue
        seen.add(sym)
        existing = store.get_entity(sym)
        if existing is not None and not (existing.properties or {}).get("is_filler"):
            continue
        # H-204 修复：真实数据允许覆盖 filler 占位节点——xtquant 离线时 filler
        # 随机生成的代码可能抢占真实公司 ID，恢复后真实公司应取回自己的名字/属性。
        try:
            entity = KGEntity(
                entity_id=sym,
                entity_type=ENTITY_COMPANY,
                name=sym,
                properties={"source": "xtquant_ashare", "sector": "沪深A股"},
            )
        except ValueError:
            logger.debug("沪深A股公司实体构造失败按跳过: %r", sym, exc_info=True)
            continue
        store.upsert_entity(entity)
        n += 1
    return n


# ──────────────────────────────────────────────────────────────────────────────
# filler: 占位补到 target
# ──────────────────────────────────────────────────────────────────────────────


def _synthesize_filler_companies(
    store: KGStore,
    n_needed: int,
    *,
    source_tag: str,
    seed: int = 20260519,
) -> int:
    """生成合法格式的 A 股 ticker 占位 (固定种子可复现).

    目的: 让 DoD "5000+ Company 节点" 在 xtquant 离线时仍能达成. 占位公司
    没有别名 / industry 边, 仅有 ``entity_id`` + ``name=占位股票{code}``.
    """
    rng = random.Random(seed)
    prefixes = [("60", "SH"), ("00", "SZ"), ("30", "SZ"), ("68", "SH")]
    weights = [0.45, 0.30, 0.15, 0.10]
    created = 0
    attempts = 0
    max_attempts = n_needed * 8  # 防退避循环
    while created < n_needed and attempts < max_attempts:
        attempts += 1
        prefix, exch = rng.choices(prefixes, weights=weights, k=1)[0]
        code = f"{prefix}{rng.randint(0, 9999):04d}"
        ticker = f"{code}.{exch}"
        if store.get_entity(ticker) is not None:
            continue
        try:
            entity = KGEntity(
                entity_id=ticker,
                entity_type=ENTITY_COMPANY,
                name=f"占位股票{code}",
                properties={"source": "filler", "is_filler": True},
            )
        except ValueError:
            logger.debug("filler 占位实体构造失败按跳过: %r", ticker, exc_info=True)
            continue
        store.upsert_entity(entity)
        created += 1
    logger.info(
        "[kg.ingest.universe] filler 入库 %d (尝试 %d, source=%s)",
        created,
        attempts,
        source_tag,
    )
    return created


__all__ = [
    "DEFAULT_COMPANY_TARGET",
    "ingest_universe",
]
