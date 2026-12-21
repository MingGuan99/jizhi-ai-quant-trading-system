"""kg CLI — entity / triple CRUD + 查询 + 三源 ingest (Phase 4 S4.5 / Sprint 3-A)."""

from __future__ import annotations

import contextlib

import argparse
import datetime as _dt
import json
import logging
import sys

from .query import KGQuery
from .rag import enrich_query
from .store import KGStore, _resolve_default_path
from .types import KGEntity, KGTriple

logger = logging.getLogger("hx.kg.cli")


def _cmd_add_entity(args: argparse.Namespace) -> int:
    store = KGStore(path=args.store_path)
    try:
        entity = KGEntity(
            entity_id=args.entity_id,
            entity_type=args.entity_type,
            name=args.name or "",
            description=args.description or "",
            aliases=args.aliases.split(",") if args.aliases else [],
        )
    except ValueError as exc:
        sys.stderr.write(f"[kg.cli] {exc}\n")
        return 2
    store.upsert_entity(entity)
    sys.stdout.write(
        json.dumps(entity.to_dict(), indent=2, ensure_ascii=False, allow_nan=False) + "\n"
    )
    return 0


def _cmd_add_triple(args: argparse.Namespace) -> int:
    store = KGStore(path=args.store_path)
    try:
        triple = KGTriple(
            subject=args.subject,
            predicate=args.predicate,
            object=args.object,
            # KG-A-08: 显式 --confidence 0 是合法值 (闭区间), `or 1.0` 会把
            # 用户显式的 0 吞成最大置信度 —— None 判空保边界。
            confidence=float(args.confidence) if args.confidence is not None else 1.0,
            source=args.source or "",
        )
    except ValueError as exc:
        sys.stderr.write(f"[kg.cli] {exc}\n")
        return 2
    if not store.add_triple(triple, strict=args.strict):
        sys.stderr.write(f"[kg.cli] add_triple 失败 (strict={args.strict}, entities 缺失)\n")
        return 2
    sys.stdout.write(
        json.dumps(triple.to_dict(), indent=2, ensure_ascii=False, allow_nan=False) + "\n"
    )
    return 0


def _cmd_list(args: argparse.Namespace) -> int:
    store = KGStore(path=args.store_path)
    entities = store.list_entities(entity_type=args.entity_type)
    triples = store.triples() if args.with_triples else []
    out = {
        "entities": [e.to_dict() for e in entities],
        "triples": [t.to_dict() for t in triples],
    }
    sys.stdout.write(json.dumps(out, indent=2, ensure_ascii=False, allow_nan=False) + "\n")
    return 0


def _cmd_neighbors(args: argparse.Namespace) -> int:
    store = KGStore(path=args.store_path)
    q = KGQuery(store)
    # H-206 审计补漏（2026-08-17）：透传 --limit 并输出 truncated 标志——
    # 此前吃默认 20 静默截断，脚本消费方无从得知结果不完整。
    pairs, truncated = q.neighbors_with_meta(
        args.entity_id,
        max_hop=args.max_hop,
        predicates=args.predicates.split(",") if args.predicates else None,
        directed=args.directed,
        limit=args.limit,
    )
    sys.stdout.write(
        json.dumps(
            {"neighbors": pairs, "truncated": truncated, "limit": args.limit},
            indent=2,
            ensure_ascii=False,
            allow_nan=False,
        )
        + "\n"
    )
    return 0


def _cmd_search(args: argparse.Namespace) -> int:
    store = KGStore(path=args.store_path)
    matches = store.search_entities(args.keyword)
    sys.stdout.write(
        json.dumps(
            [e.to_dict() for e in matches],
            indent=2,
            ensure_ascii=False,
            allow_nan=False,
        )
        + "\n"
    )
    return 0


def _cmd_enrich(args: argparse.Namespace) -> int:
    store = KGStore(path=args.store_path)
    chunks = enrich_query(args.query, store=store, max_entities=args.max_entities)
    sys.stdout.write(json.dumps(chunks, indent=2, ensure_ascii=False, allow_nan=False) + "\n")
    return 0


def _cmd_stats(args: argparse.Namespace) -> int:
    store = KGStore(path=args.store_path)
    sys.stdout.write(
        json.dumps(store.stats(), indent=2, ensure_ascii=False, allow_nan=False) + "\n"
    )
    return 0


def _cmd_ingest(args: argparse.Namespace) -> int:
    """多源 ingest: ``--source={universe|industry|event|chain_map|all}``."""
    from .ingest import (
        ingest_chain_map,
        ingest_event,
        ingest_industry,
        ingest_universe,
    )

    store = KGStore(path=args.store_path)
    source = args.source
    results: dict[str, object] = {}

    # batch: 把(可能多源的)整批 ingest 包进一次写盘, 消除 ingest_industry(~415 次)/
    # ingest_event 逐实体全量写整库的 O(N²) 写放大(ingest_universe 内部已自带 batch,
    # 嵌套安全)。生产灌 target=5000+ 时尤为关键。
    with store.batch():
        if source in ("universe", "all"):
            results["universe"] = ingest_universe(
                store,
                target=args.target,
                enable_xtquant=not args.no_xtquant,
                enable_filler=not args.no_filler,
            )
        if source in ("industry", "all"):
            results["industry"] = ingest_industry(store)
        if source in ("event", "all"):
            since = None
            if args.since:
                try:
                    since = _dt.date.fromisoformat(args.since)
                except ValueError:
                    sys.stderr.write(f"[kg.cli] --since 不是 YYYY-MM-DD: {args.since!r}\n")
                    return 2
            results["event"] = ingest_event(
                store,
                since=since,
                enable_etl=not args.no_etl,
                enable_fixture=not args.no_event_fixture,
            )
        if source in ("chain_map", "all"):
            results["chain_map"] = ingest_chain_map(store)

    if not results:
        sys.stderr.write(f"[kg.cli] 未知 --source={source!r}\n")
        return 2

    results["stats"] = store.stats()
    sys.stdout.write(json.dumps(results, indent=2, ensure_ascii=False, allow_nan=False) + "\n")
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="kg.cli", description="Knowledge Graph 管理")
    parser.add_argument(
        "--store-path", default=None, help=f"图谱存储 (默认 {_resolve_default_path()})"
    )
    sub = parser.add_subparsers(dest="cmd", required=True)

    pe = sub.add_parser("add-entity", help="新增 / 覆盖实体")
    pe.add_argument("--entity-id", required=True)
    pe.add_argument("--entity-type", required=True, choices=["Company", "Industry", "Event"])
    pe.add_argument("--name", default="")
    pe.add_argument("--description", default="")
    pe.add_argument("--aliases", default=None, help="逗号分隔")
    pe.set_defaults(func=_cmd_add_entity)

    pt = sub.add_parser("add-triple", help="新增 / 覆盖边")
    pt.add_argument("--subject", required=True)
    pt.add_argument("--predicate", required=True)
    pt.add_argument("--object", required=True)
    pt.add_argument("--confidence", type=float, default=1.0)
    pt.add_argument("--source", default="")
    pt.add_argument("--strict", action="store_true", help="两端实体必须已存在")
    pt.set_defaults(func=_cmd_add_triple)

    pl = sub.add_parser("list", help="列实体 + 可选 triple")
    pl.add_argument("--entity-type", default=None, choices=[None, "Company", "Industry", "Event"])
    pl.add_argument("--with-triples", action="store_true")
    pl.set_defaults(func=_cmd_list)

    pn = sub.add_parser("neighbors", help="多跳邻居")
    pn.add_argument("--entity-id", required=True)
    pn.add_argument("--max-hop", type=int, default=1)
    pn.add_argument("--predicates", default=None, help="逗号分隔")
    pn.add_argument("--directed", action="store_true")
    pn.add_argument("--limit", type=int, default=20, help="结果上限 (H-206)")
    pn.set_defaults(func=_cmd_neighbors)

    ps = sub.add_parser("search", help="关键词搜实体")
    ps.add_argument("--keyword", required=True)
    ps.set_defaults(func=_cmd_search)

    pen = sub.add_parser("enrich", help="给 RAG 出文本块")
    pen.add_argument("--query", required=True)
    pen.add_argument("--max-entities", type=int, default=3)
    pen.set_defaults(func=_cmd_enrich)

    pst = sub.add_parser("stats", help="图谱统计")
    pst.set_defaults(func=_cmd_stats)

    pin = sub.add_parser("ingest", help="多源回灌 (Sprint 3-A + P3 知识库)")
    pin.add_argument(
        "--source",
        choices=["universe", "industry", "event", "chain_map", "all"],
        required=True,
        help="universe = xtquant + fixture 公司; industry = 申万 + 概念; "
        "event = 公告事件; chain_map = 产业链知识库; all = 全跑",
    )
    pin.add_argument("--target", type=int, default=5000, help="universe 节点下限 (filler 自动补)")
    pin.add_argument("--no-xtquant", action="store_true", help="跳过 xtquant 实时数据")
    pin.add_argument("--no-filler", action="store_true", help="关闭 universe 占位填充")
    pin.add_argument("--no-etl", action="store_true", help="跳过 announcement ETL")
    pin.add_argument("--no-event-fixture", action="store_true", help="跳过 event fixture")
    pin.add_argument("--since", default=None, help="event ETL 起始日 YYYY-MM-DD (默认 7 天前)")
    pin.set_defaults(func=_cmd_ingest)

    return parser


def main(argv: list[str] | None = None) -> int:
    # H-214 修复：Windows GBK 终端无法打印中文 JSON——强制 UTF-8
    # （与 knowledge/cli.py 对齐；此前 kg.cli 打中文可崩）。
    for stream in (sys.stdout, sys.stderr):
        reconfigure = getattr(stream, "reconfigure", None)
        if callable(reconfigure):
            with contextlib.suppress(AttributeError, OSError):
                reconfigure(encoding="utf-8", errors="replace")
    parser = build_parser()
    args = parser.parse_args(argv)
    return int(args.func(args) or 0)


if __name__ == "__main__":  # pragma: no cover
    # B9-K1 (2026-08-28): 收尾防挂死 —— kg ingest 路径会调 akshare 拉数, 墙钟
    # 超时留下的孤儿 akshare 线程会让一次性 CLI 进程在解释器退出阶段 (工作
    # 线程 join) 永久挂起。knowledge/cli.py 同款套用; 仅 CLI 入口启用, 长驻
    # 进程 (如 run_ai_service) 内嵌调 main() 不走此处。
    from my_trader_pkg.knowledge.ingestion.fetchers.akshare_source import force_exit_if_orphaned

    raise SystemExit(force_exit_if_orphaned(main()))
