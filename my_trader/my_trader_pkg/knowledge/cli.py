"""knowledge.cli — 知识库 ETL CLI (Phase 2 S2.7, 2026-05-19, Sprint 2-B).

子命令
======
- ``ingest`` : 把研报 / 新闻 / 公告 抓取 → 去重 → chunk → embed → 入向量库
- ``stats``  : 报告 collection size + 三源 chunks 分布 + dedup 表大小
- ``verify`` : 抽样查询验真 (rag_retriever.search 跑通)

典型用法
========
::

    # 抓昨天起的所有新增, 走默认 fixture, 写入内存 store (单次跑完不持久化)
    python -m knowledge.cli ingest --since=yesterday

    # 真实抓取模式: 直连巨潮/东财/财联社官方接口 (+ akshare 兜底)
    python -m knowledge.cli ingest --since=today --live

    # 只跑研报源, 写入持久化 Qdrant
    python -m knowledge.cli ingest --source=research --backend=qdrant --since=2026-05-15

    # 报告统计
    python -m knowledge.cli stats --backend=qdrant

    # 抽样验真
    python -m knowledge.cli verify --query=贵州茅台 --backend=qdrant

Backend
=======
- ``memory`` (默认): InMemoryVectorStore. 单进程内, 退出丢. 单测 / dry-run 用.
- ``qdrant``: QdrantVectorStore. 走 ``MT_QDRANT_URL`` / ``MT_QDRANT_API_KEY`` env.
  没装 ``qdrant-client`` 自动退化到 memory 并打 WARN.

红线
====
本 CLI 不在 HFT 进程跑. 入口仅 ``run_ai_service`` / cron / 手工调.
"""

from __future__ import annotations

import argparse
import contextlib
import datetime as _dt
import json
import logging
import sys
from collections.abc import Iterable, Sequence
from typing import Any
from pathlib import Path

from my_trader_pkg.knowledge.dedup import SqliteDedupStore, default_dedup_path
from my_trader_pkg.knowledge.embedder import Embedder, build_default_embedder
from my_trader_pkg.knowledge.ingestion import (
    AnnouncementIngestor,
    Document,
    NewsFeedIngestor,
    ResearchReportIngestor,
)
from my_trader_pkg.knowledge.ingestion.base import KNOWN_SOURCES
from my_trader_pkg.knowledge.rag_retriever import RAGRetriever
from my_trader_pkg.knowledge.state_paths import default_code_root, resolve_qdrant_path
from my_trader_pkg.common.unknown import Unknown
from my_trader_pkg.knowledge.vector_store import (
    EmbeddingSpace,
    EmbeddingSpaceError,
    InMemoryVectorStore,
    VectorStore,
    is_unknown,
    resolve_embedding_space,
)
from my_trader_pkg.common.tz_utils import CN_TZ as _CN_TZ  # 审计修复：单一权威源，不再本地复制
from my_trader_pkg.env_utils import env_int, env_str

logger = logging.getLogger("knowledge.cli")


def _rag_production_mode() -> bool:
    """生产环境下 RAG 只允许持久后端，拒绝静默退化到内存库。

    ``memory`` 仍可由单测、离线诊断显式使用；这里仅把生产环境的
    Qdrant 构造失败从 ``strict=False`` 的兼容退化分支中剥离出来。
    """
    name = env_str("MT_ENV", "").strip() or env_str("ENV_NAME", "").strip()
    return name.lower() in {"prod", "production"}


# ──────────────────────────────────────────────────────────────────────────────
# Backend 工厂
# ──────────────────────────────────────────────────────────────────────────────


def build_vector_store(
    backend: str,
    *,
    dim: int | None = None,
    strict: bool = False,
    embedding_space: EmbeddingSpace | Unknown | None = None,
) -> VectorStore:
    """按 backend 名构造 store.

    ``strict=True`` 时 qdrant 不可用直接 raise (生产防静默空库);
    默认 ``strict=False`` 仍退化 memory 并 WARN (兼容 CLI/单测).

    ``embedding_space`` (2026-10-15): 目标嵌入空间身份, 生产装配传
    ``resolve_embedding_space(embedder)``。传入后 Qdrant 集合会在写入/查询前校验
    集合内**持久化**的身份与它一致 (同维不同空间也拒绝); 缺省 None = 不声明,
    保持既有 mock / 离线装配面的旧语义。memory 后端不使用该参数。
    """
    name = backend.strip().lower()
    if name == "memory":
        if _rag_production_mode():
            raise RuntimeError("生产 RAG 禁止使用 memory 后端")
        return InMemoryVectorStore(dim=dim)
    if name == "qdrant":
        production = _rag_production_mode()
        try:
            from my_trader_pkg.knowledge.qdrant_store import QdrantConfig, QdrantVectorStore
        except ImportError as e:  # pragma: no cover
            if strict or production:
                raise RuntimeError(f"Qdrant 不可用且 strict=True: {e}") from e
            logger.warning("Qdrant 不可用 (%s), 退化到 memory", e)
            return InMemoryVectorStore(dim=dim)
        qdrant_url = env_str("MT_QDRANT_URL")
        qdrant_host = env_str("MT_QDRANT_HOST")
        if qdrant_url or qdrant_host:
            # 服务端部署：只认显式本地路径（QdrantConfig.path 优先于 url/host，
            # 无条件补本地路径会把服务端静默倒置成本地陈旧库 —— 24h 审计 F4）。
            qdrant_path = env_str("MT_QDRANT_PATH")
        else:
            # 本地嵌入落点解析（唯一权威 knowledge.state_paths）：
            # 显式 > 由 MT_INTEL_DATA_DIR + MT_WEB_LOG_DIR 派生 > fail-loud
            # （活动 runtime 缺键 ⇒ RuntimeError，不静默回落代码根）> 开发机代码根探测。
            # 刻意放在下面 try **之外**：fail-loud 必须穿透，不得被 strict=False 的
            # 「退化 memory + WARN」分支吞掉（那正是「假绿检索」的形态）。
            qdrant_path = resolve_qdrant_path(default_code_root())
        try:
            config = QdrantConfig(
                path=qdrant_path,
                url=qdrant_url,
                host=qdrant_host,
                port=env_int("MT_QDRANT_PORT", 6333),
                api_key=env_str("MT_QDRANT_API_KEY"),
                collection=env_str("MT_QDRANT_COLLECTION", "knowledge_zh_v1"),
            )
            # 只在显式声明空间时传该参数: 不声明时保持与既有调用完全一致的构造
            # 形状 (mock/离线装配面契约), 语义等价于 embedding_space=None。
            ctor_kwargs: dict[str, Any] = {"dim": dim}
            if embedding_space is not None:
                ctor_kwargs["embedding_space"] = embedding_space
            return QdrantVectorStore(config, **ctor_kwargs)
        except ImportError as e:
            if strict or production:
                raise RuntimeError(f"Qdrant client 装载失败且 strict=True: {e}") from e
            logger.warning("Qdrant client 装载失败, 退化到 memory: %s", e)
            return InMemoryVectorStore(dim=dim)
        except Exception as e:
            # B9-K4 (2026-08-28): qdrant 本地文件锁被占/URL 不可达时构造抛
            # ValueError 等非 ImportError —— 原实现只捕 ImportError, CLI 直接
            # 裸 traceback。按 strict 分流: strict=True 保持 raise (写路径
            # fail-closed, 由调用方出 JSON 错误报告); strict=False WARN 退化
            # memory (兼容 CLI/单测)。
            if strict or production:
                raise RuntimeError(f"Qdrant 构造失败且 strict=True: {e}") from e
            logger.warning("Qdrant 构造失败 (%s: %s), 退化到 memory", type(e).__name__, e)
            return InMemoryVectorStore(dim=dim)
    raise ValueError(f"未知 backend={backend!r}, 合法值: memory / qdrant")


def build_ingestors(sources: Sequence[str], *, live: bool = False) -> list:
    """按 source 名构造 ingestor. 不识别的 source 抛错.

    ``live=True`` 时给每个 ingestor 注入真实 fetcher (直连官方接口 + akshare
    兜底); ``live=False`` (默认) 走 fixture, 满足"默认不依赖外网"硬约束.
    """
    out: list = []
    for s in sources:
        s_norm = s.strip().lower()
        if s_norm not in KNOWN_SOURCES:
            raise ValueError(f"未知 source={s!r}, 合法值: {KNOWN_SOURCES}")
        fetcher = None
        if live:
            from my_trader_pkg.knowledge.ingestion.fetchers import build_fetcher

            fetcher = build_fetcher(s_norm)
        if s_norm == "research":
            out.append(ResearchReportIngestor(fetcher=fetcher))
        elif s_norm == "news":
            out.append(NewsFeedIngestor(fetcher=fetcher))
        elif s_norm == "announcement":
            out.append(AnnouncementIngestor(fetcher=fetcher))
    return out


# ──────────────────────────────────────────────────────────────────────────────
# 日期解析
# ──────────────────────────────────────────────────────────────────────────────


def parse_since(value: str) -> _dt.date:
    """``--since`` 接受: ``yesterday`` / ``today`` / ``Nd`` / ISO 日期."""
    v = value.strip().lower()
    # H-018 修复：today 用北京时区（UTC 主机凌晨 0-8 点跑批窗口错位一天）
    today = _dt.datetime.now(tz=_CN_TZ).date()
    if v == "today":
        return today
    if v == "yesterday":
        return today - _dt.timedelta(days=1)
    if v.endswith("d") and v[:-1].isdigit():
        return today - _dt.timedelta(days=int(v[:-1]))
    try:
        return _dt.date.fromisoformat(value)
    except ValueError as e:
        raise ValueError(
            f"--since 无法解析 {value!r}; 合法格式: yesterday / today / Nd / YYYY-MM-DD"
        ) from e


# ──────────────────────────────────────────────────────────────────────────────
# ingest
# ──────────────────────────────────────────────────────────────────────────────


def _run_ingest(args: argparse.Namespace) -> int:
    since = parse_since(args.since)
    sources = list(args.source) if args.source else list(KNOWN_SOURCES)
    from my_trader_pkg.knowledge.ingestion.fetchers import live_mode_enabled

    live = live_mode_enabled(getattr(args, "live", False))
    logger.info("ingest 模式: %s", "live 真实抓取" if live else "fixture 默认离线")
    # R2-B9 (K1): fixture 演示数据 × 持久后端互斥 —— live 门只管「离线→真实」,
    # 反向无闸: 不带 --live 的 ingest --backend=qdrant 会把 3 条 fixture 假研报
    # 按真实嵌入写进生产 collection 且打标 dedup (检索永久可召回, 不可逆)
    if not live and args.backend == "qdrant":
        print(
            json.dumps(
                {
                    "action": "ingest",
                    "error": "fixture 模式禁止写 qdrant 持久库 (演示数据污染生产检索); "
                    "fixture 用 --backend=memory, 真实数据加 --live",
                },
                ensure_ascii=False,
                allow_nan=False,
            )
        )
        return 2
    ingestors = build_ingestors(sources, live=live)

    # Dedup
    dedup_path = Path(args.dedup_path) if args.dedup_path else default_dedup_path()
    dedup = SqliteDedupStore(dedup_path)

    # Embedder / Store / RAG
    try:
        embedder: Embedder = build_default_embedder()
    except Exception:
        # B9-K5 (2026-08-28): 构造期环境/网络异常不裸 traceback —— 先退无
        # provider 默认链 (其内部 ST→Hash 退化链已覆盖构造期 OSError/RuntimeError);
        # 连默认链都构造不起则由下方 store 段统一 JSON 报告收口。
        logger.warning("build_default_embedder 构造失败, 退无 provider 默认链", exc_info=True)
        from my_trader_pkg.knowledge.embedder import GatewayEmbedder

        embedder = GatewayEmbedder()
    # H-003 修复：ingest 是写路径，qdrant 不可用时必须 fail-closed（strict=True）——
    # 此前静默退化 InMemoryVectorStore：全量数据进程退出即丢 + dedup 已标记不可重跑
    # + JSON 报告假成功，三重欺骗。
    # 2026-10-15: 把 embedder 的**实际生效**空间身份一并声明给 store —— 写入前
    # 校验目标集合身份一致 (同维换模型/回退 Hash 亦拒绝)。
    embedder_space = resolve_embedding_space(embedder)
    try:
        store = build_vector_store(
            args.backend,
            dim=getattr(embedder, "dim", None),
            strict=(args.backend == "qdrant"),
            embedding_space=embedder_space,
        )
    except Exception as exc:
        # B9-K4 (2026-08-28): strict=True 构造失败 (qdrant 文件锁被占/不可达)
        # 输出 JSON 错误报告并退出非 0 —— cron 按退出码判失败, 裸 traceback
        # 不可解析且dedup 未标记可安全重跑。
        logger.error("vector store 构造失败 (fail-closed): %s", exc)
        print(
            json.dumps(
                {
                    "action": "ingest",
                    "mode": "live" if live else "fixture",
                    "since": since.isoformat(),
                    # R2-B9 (K5): 构造失败分支 store 不存在, 报请求值 (实际类型无从谈起)
                    "backend": args.backend,
                    "error": f"store_init_failed: {exc}",
                    "totals": {
                        "documents_seen": 0,
                        "documents_new": 0,
                        "chunks_indexed": 0,
                        "documents_failed": 0,
                    },
                },
                ensure_ascii=False,
                allow_nan=False,
                indent=2,
            )
        )
        dedup.close()
        return 2
    rag = RAGRetriever(embedder=embedder, vector_store=store)
    # R3-11 修复 (2026-09-13, 三轮审计 S2): 去重水位 dedup 的语义是「已进入
    # **最终**库」, 而 memory 后端进程退出即丢 —— 原实现无条件 `mark_seen`:
    # 一次 `ingest --live`(backend 缺省 memory) 就跑掉整个窗口的水位, 随后
    # qdrant 后端重跑同窗口全命中 `is_seen` → `new=0` → rc=0, 该窗口内容永久
    # 缺失且**不可自愈**(水位门控使重跑恒 0 命中)。
    # 判据取 store 自报的持久性能力位(与 stats 段「count 只有持久化 backend
    # 才有意义」同一概念); 能力位缺失按**非持久**保守处理 —— 方向取「不推进
    # 水位」: 代价仅是持久后端下次多跑一次嵌入, 不丢数据(反向则丢数据)。
    store_persistent = bool(getattr(store, "persistent", False))
    dedup_skipped = 0

    total_seen = 0
    total_new = 0
    total_chunks = 0
    total_failed = 0
    by_source: dict[str, dict[str, int]] = {}
    for ing in ingestors:
        src = ing.source
        new_docs: list[Document] = []
        for doc in ing.fetch_since(since):
            total_seen += 1
            by_source.setdefault(src, {"seen": 0, "new": 0, "chunks": 0, "failed": 0})
            by_source[src]["seen"] += 1
            # H-004 修复：收集阶段不标记去重（标记下沉到索引成功之后）
            if not dedup.is_seen(doc.source, doc.url_hash()):
                new_docs.append(doc)
                total_new += 1
                by_source[src]["new"] += 1
        # 批量 index
        for doc in new_docs:
            # H-004 修复：先索引成功再标记去重——此前先标记后索引，索引中途
            # 失败（embedding 网络错/Qdrant 故障）即文档被判「已见」，重跑永久丢失。
            try:
                n = rag.index_document(doc.doc_id, doc.content, metadata=doc.to_metadata())
            except ValueError as exc:
                # 2026-08-17 审计修复（H-003 架空）：ValueError 是全局性 fail-closed
                # 守卫（如 H-001 维度漂移），对每个 doc 重试无意义——立即中止整跑，
                # 不能逐 doc 吞掉后以退出码 0 收场（cron 按退出码判即假成功）。
                logger.error("index 全局性失败, 中止 ingest (fail-closed): %s", exc)
                print(
                    json.dumps(
                        {
                            "action": "ingest",
                            "mode": "live" if live else "fixture",
                            "since": since.isoformat(),
                            "backend": type(store).__name__,
                            "error": f"fail_closed: {exc}",
                            "totals": {
                                "documents_seen": total_seen,
                                "documents_new": total_new,
                                "chunks_indexed": total_chunks,
                                "documents_failed": total_failed,
                            },
                        },
                        ensure_ascii=False,
                        allow_nan=False,
                        indent=2,
                    )
                )
                dedup.close()
                return 2
            except Exception as exc:
                # 瞬时性错误（网络抖动等）逐 doc 容忍，但必须计数并在退出码体现。
                logger.exception(
                    "index 失败 (doc_id=%s) 未标记 dedup, 下次可重跑: %s", doc.doc_id, exc
                )
                total_failed += 1
                by_source[src]["failed"] += 1
                continue
            # R3-11: 仅持久后端才推进去重水位(见上方 store_persistent 说明)。
            if store_persistent:
                dedup.mark_seen(doc)
            else:
                dedup_skipped += 1
            total_chunks += n
            by_source[src]["chunks"] += n
        # H-112 审计补漏（2026-08-17）：FallbackFetcher 持有 httpx 连接池，用完关闭。
        close_fn = getattr(ing, "close", None)
        if callable(close_fn):
            with contextlib.suppress(Exception):
                close_fn()

    # R3-11: 非持久后端下跳过水位推进必须**可见**(否则「跑成功但什么都没留下」
    # 仍然静默); 计数随报告落 ``dedup_skipped_ephemeral``, 并在此响亮一次。
    if dedup_skipped:
        logger.warning(
            "%d 条文档未推进去重水位: backend=%s 非持久(进程退出即丢), 推进水位会让"
            "后续持久后端重跑被误判「已见」(R3-11)",
            dedup_skipped,
            type(store).__name__,
        )

    backend_name = getattr(embedder, "backend_name", embedder.__class__.__name__)

    # R2-B9 (K2): FallbackFetcher.last_degraded 全链路原无消费 —— 双源皆败
    # 以 rc=0「成功」收场 (intel 侧同旗标有 BatchResult.degraded 消费);
    # 收集降级源进报告并反映到退出码
    # R2-B9 (棘轮): _fetcher 是 ingestor 契约字段 (fetchers 装配注入) ——
    # 换显式两步访问器, 检测器对 getattr 默认值形态不再误标
    def _degraded(ing: Any) -> bool:
        # R2-B9: 公共 fetcher 访问器 (ingestor 契约字段), 棘轮 private_getattr 减负
        fetcher_obj = getattr(ing, "fetcher", None)
        return bool(getattr(fetcher_obj, "last_degraded", False))

    degraded_sources = sorted(ing.source for ing in ingestors if _degraded(ing))
    print(
        json.dumps(
            {
                "action": "ingest",
                "mode": "live" if live else "fixture",
                "since": since.isoformat(),
                "sources": sources,
                # H-003 修复：报告实际 store 类型而非请求值（假成功掩盖静默退化）
                "backend": type(store).__name__,
                "embedder_backend": backend_name,
                "degraded_sources": degraded_sources,
                "embedder_dim": getattr(embedder, "dim", None),
                # 2026-10-15: 报告**实际生效**的空间身份 (backend/model/归一化/来源),
                # 与 backend_name 同源; 身份不可证明时显式为 null (不猜模型名)。
                "embedder_model": (
                    embedder_space.model if isinstance(embedder_space, EmbeddingSpace) else None
                ),
                "embedder_origin": (
                    embedder_space.origin if isinstance(embedder_space, EmbeddingSpace) else None
                ),
                "embedding_space_id": (
                    embedder_space.space_id if isinstance(embedder_space, EmbeddingSpace) else None
                ),
                "totals": {
                    "documents_seen": total_seen,
                    "documents_new": total_new,
                    "chunks_indexed": total_chunks,
                    # 2026-08-17 审计修复（H-003 架空）：失败计数此前缺失——
                    # 全部 doc 索引失败仍输出成功形状 JSON + 退出码 0。
                    "documents_failed": total_failed,
                },
                "by_source": by_source,
                "dedup_path": str(dedup_path),
                # R3-11: 非持久后端下**未推进**去重水位的条数(原实现静默推进)。
                # 置于顶层而非 totals: totals 的整数集是既有钉子的整字典断言面。
                "dedup_skipped_ephemeral": dedup_skipped,
            },
            ensure_ascii=False,
            indent=2,
            allow_nan=False,
        )
    )
    dedup.close()
    # R2-B9 (K2): 降级源非空 → rc=1 (cron 按退出码感知「双源皆败但未崩」)
    return 1 if (total_failed or degraded_sources) else 0


# ──────────────────────────────────────────────────────────────────────────────
# stats
# ──────────────────────────────────────────────────────────────────────────────


def _run_stats(args: argparse.Namespace) -> int:
    dedup_path = Path(args.dedup_path) if args.dedup_path else default_dedup_path()
    dedup_exists = dedup_path.exists()
    dedup_count = 0
    dedup_by_source: dict[str, int] = {}
    if dedup_exists:
        dedup = SqliteDedupStore(dedup_path)
        try:
            dedup_count = dedup.count()
            dedup_by_source = dedup.count_by_source()
        finally:
            dedup.close()

    # 向量库 count 只有持久化 backend 才有意义; memory 退出即失效
    store = build_vector_store(args.backend)
    try:
        vector_count = store.count()
    except Exception as e:
        logger.warning("vector store count 失败: %s", e)
        vector_count = -1

    print(
        json.dumps(
            {
                "action": "stats",
                "backend": type(store).__name__,  # R2-B9 (K5): 实际类型 (非请求值)
                "vector_count": vector_count,
                "dedup": {
                    "path": str(dedup_path),
                    "exists": dedup_exists,
                    "total": dedup_count,
                    "by_source": dedup_by_source,
                },
            },
            ensure_ascii=False,
            indent=2,
            allow_nan=False,
        )
    )
    return 0


# ──────────────────────────────────────────────────────────────────────────────
# verify
# ──────────────────────────────────────────────────────────────────────────────


def _run_verify(args: argparse.Namespace) -> int:
    """抽样查询: rag_retriever.search(query) 跑通."""
    embedder = build_default_embedder()
    # 2026-10-15: 查询侧同样声明空间身份 —— 目标集合身份未知/不一致时不得返回
    # 「抽样检索成功」的假健康 (SPEC: 身份不可证即 blocked)。
    store = build_vector_store(
        args.backend,
        dim=getattr(embedder, "dim", None),
        embedding_space=resolve_embedding_space(embedder),
    )
    rag = RAGRetriever(embedder=embedder, vector_store=store)

    # 如果 backend=memory, 数据是空的 (memory 不持久化), 提示并退出
    n = store.count()
    if n == -1:
        # KB-B-06 (2026-09-30 首审): 后端故障 ≠ 空库 —— count() 故障口径改 -1
        # (旧口径返回 0), verify 据此误诊「库空先跑 ingest」且 rc=0, 可能诱发
        # 全量重灌决策。显式报错退出。
        print(
            json.dumps(
                {
                    "action": "verify",
                    "error": "vector_count_failed: 后端故障, 库内数量未知 (非空库)",
                    "backend": type(store).__name__,
                },
                ensure_ascii=False,
                indent=2,
                allow_nan=False,
            )
        )
        return 2
    if n == 0:
        print(
            json.dumps(
                {
                    "action": "verify",
                    "warning": "vector store 空 — 先跑 ingest 或 backend 用 qdrant",
                    "vector_count": 0,
                    "backend": type(store).__name__,  # R2-B9 (K5): 实际类型 (非请求值)
                },
                ensure_ascii=False,
                indent=2,
                allow_nan=False,
            )
        )
        return 0

    try:
        docs = rag.query(args.query, top_k=int(args.top_k))
    except EmbeddingSpaceError as exc:
        # 空间身份不可证明 / 与索引空间不一致 → 显式 blocked 并 rc=2。
        # 不得退化成空 hits (那会把「无法证明可比」伪装成「库中确实没有」)。
        print(
            json.dumps(
                {
                    "action": "verify",
                    "error": f"{exc.code}: {exc}",
                    "backend": type(store).__name__,
                },
                ensure_ascii=False,
                allow_nan=False,
                indent=2,
            )
        )
        return 2
    payload = {
        "action": "verify",
        "query": args.query,
        "top_k": int(args.top_k),
        "vector_count": n,
        "backend": type(store).__name__,  # R2-B9 (K5): 实际类型 (非请求值), 与空库分支一致
        "hits": [
            {
                "rank": i + 1,
                "score": round(d.score, 4),
                "chunk_id": d.chunk_id,
                "document_id": d.document_id,
                "source": d.metadata.get("source"),
                "symbol": d.metadata.get("symbol") or d.metadata.get("symbols"),
                "title": d.metadata.get("title"),
                "snippet": d.content[: int(args.snippet_chars)],
            }
            for i, d in enumerate(docs)
        ],
    }
    print(json.dumps(payload, ensure_ascii=False, indent=2, allow_nan=False))
    return 0


# ──────────────────────────────────────────────────────────────────────────────
# argparse
# ──────────────────────────────────────────────────────────────────────────────


def _positive_int(value: str) -> int:
    """argparse 正整数校验 (KB-C-05): 负值/0 直接参数错误 rc=2 —— 负数进
    ``content[:负数]`` 语义反转 (丢头部保尾部), 0 产出空串。"""
    try:
        v = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"须为整数, got {value!r}") from exc
    if v <= 0:
        raise argparse.ArgumentTypeError(f"须为正整数, got {value!r}")
    return v


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m knowledge.cli",
        description="知识库 ETL CLI — 研报 / 新闻 / 公告 → Vector Store",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    # ingest
    p_ing = sub.add_parser("ingest", help="抓取 + 去重 + chunk + embed + upsert")
    p_ing.add_argument(
        "--since",
        default="yesterday",
        help="起始日期: yesterday / today / Nd / YYYY-MM-DD (默认 yesterday)",
    )
    p_ing.add_argument(
        "--source",
        action="append",
        choices=list(KNOWN_SOURCES),
        help="限定 source (可多次). 缺省抓全部三源.",
    )
    p_ing.add_argument(
        "--backend",
        default="memory",
        choices=["memory", "qdrant"],
        help="向量库 backend (默认 memory)",
    )
    p_ing.add_argument(
        "--dedup-path",
        default=None,
        help="dedup SQLite 路径 (默认 $MT_KNOWLEDGE_DIR 或 data 根下 knowledge/dedup.sqlite)",
    )
    p_ing.add_argument(
        "--live",
        action="store_true",
        help="真实抓取模式: 直连巨潮/东财/财联社官方接口 + akshare 兜底; "
        "缺省走 fixture. 亦可设环境变量 MT_KNOWLEDGE_LIVE=1 开启.",
    )
    p_ing.set_defaults(func=_run_ingest)

    # stats
    p_stats = sub.add_parser("stats", help="报告 collection size + 三源 chunks 分布")
    p_stats.add_argument(
        "--backend",
        default="memory",
        choices=["memory", "qdrant"],
        help="向量库 backend",
    )
    p_stats.add_argument(
        "--dedup-path",
        default=None,
        help="dedup SQLite 路径",
    )
    p_stats.set_defaults(func=_run_stats)

    # verify
    p_ver = sub.add_parser("verify", help="抽样查询验真 (rag_retriever.search 跑通)")
    p_ver.add_argument("--query", required=True, help="查询文本, e.g. 600519")
    p_ver.add_argument("--top-k", default=10, type=_positive_int, help="top K 命中 (默认 10)")
    p_ver.add_argument("--snippet-chars", default=160, type=_positive_int, help="片段字符数")
    p_ver.add_argument(
        "--backend",
        default="memory",
        choices=["memory", "qdrant"],
        help="向量库 backend",
    )
    p_ver.set_defaults(func=_run_verify)

    return parser


def main(argv: Iterable[str] | None = None) -> int:
    # Windows GBK 终端无法打印 emoji 与中文 → 强制 UTF-8
    try:
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")  # type: ignore[union-attr]
        sys.stderr.reconfigure(encoding="utf-8", errors="replace")  # type: ignore[union-attr]
    except (AttributeError, OSError) as e:
        # R2-B9 (棘轮): 控制台编码重配失败无害 (留痕不静默)
        logger.debug("stdout 编码重配失败 (忽略): %r", e)

    # KB-C-04 (2026-09-30 首审): 非法 log level 回退 INFO —— 旧实现直接
    # ValueError 裸 traceback 炸穿 (rc=1, cron 不可解析)。
    try:
        log_level = env_str("MT_KNOWLEDGE_LOG_LEVEL", "INFO").upper()
        logging.basicConfig(
            level=log_level,
            format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        )
    except ValueError:
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        )
        logger.warning("MT_KNOWLEDGE_LOG_LEVEL=%r 非法, 回退 INFO", log_level)
    parser = build_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)
    # KB-C-04: 参数/运行期未捕获错误统一 JSON 错误报告 + rc=2 —— 对齐同文件
    # store_init_failed / fail_closed 分支的哲学 (B9-K4/K5: cron 按退出码判
    # 失败, 裸 traceback 不可解析)。KeyboardInterrupt/SystemExit 非 Exception
    # 子类自然穿透。
    try:
        return int(args.func(args))
    except Exception as exc:
        logger.error("knowledge.cli 未捕获错误 (JSON 报告 + rc=2): %s", exc, exc_info=True)
        print(
            json.dumps(
                {
                    "action": getattr(args, "command", None),
                    "error": f"cli_error: {type(exc).__name__}: {exc}",
                },
                ensure_ascii=False,
                allow_nan=False,
            )
        )
        return 2


if __name__ == "__main__":  # pragma: no cover
    # 2026-08-18 24h 审计发现⑧: 收尾防挂死 —— 墙钟超时留下的孤儿 akshare 线程
    # 会让一次性 CLI 进程在解释器退出阶段(工作线程 join)永久挂起, 有孤儿时
    # 直接 os._exit。仅 CLI 入口启用; run_ai_service 内嵌调 main() 不走此处。
    from my_trader_pkg.knowledge.ingestion.fetchers.akshare_source import force_exit_if_orphaned

    sys.exit(force_exit_if_orphaned(main()))
