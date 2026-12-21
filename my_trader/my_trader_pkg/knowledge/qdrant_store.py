"""QdrantVectorStore — Qdrant 适配 (Phase 2 S2.7, 2026-05-19, Sprint 2-B).

定位
====
满足 ``VectorStore`` Protocol, 后端用 Qdrant 向量数据库. 单测 / 没装 Qdrant
client 时, 调用方可继续用 ``InMemoryVectorStore``.

部署模式
========
- **本地嵌入**: ``QdrantConfig(path=...)`` / ``MT_QDRANT_PATH`` —— 单机目录持久化,
  无需任何服务 (DSH 研究侧单机场景首选; 写入与读取勿跨进程并发)
- **本地服务**: ``docker run -p 6333:6333 qdrant/qdrant`` (开发 / 演示)
- **生产**: Qdrant Cloud / 自托管集群; 通过 ``url + api_key`` 参数注入

设计要点
========
- ``payload`` 直接落 ``VectorRecord.metadata`` + ``content`` (做 ``text`` 字段)
- filter 协议: 简单 ``{"symbol": "600519"}`` 走 Qdrant ``FieldCondition`` AND
- 维度从首次 upsert 推断; 也可显式 ``dim=`` 提前校验
- collection 不存在时自动创建 (cosine + 指定维度)

依赖处理
========
``qdrant-client`` 是 optional dependency. 没装直接 ``ImportError`` —
调用方应在工厂里 try/except 后退化到 InMemoryVectorStore.
"""

from __future__ import annotations

import logging
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from typing import Any

from my_trader_pkg.common.unknown import Unknown, is_unknown
from my_trader_pkg.knowledge.vector_store import (
    FILTER_OPERATORS,
    EmbeddingSpace,
    EmbeddingSpaceMismatch,
    EmbeddingSpaceUnavailable,
    EmbeddingSpaceUnknown,
    FilterUnsupported,
    VectorRecord,
    VectorSearchResult,
    assert_space_compatible,
    normalize_distance_name,
    normalize_filter,
)

logger = logging.getLogger(__name__)


# 默认 collection 名 (路线图 §4.2 committed 命名)
DEFAULT_COLLECTION = "knowledge_zh_v1"

# ── 嵌入空间身份在集合侧的落点 (2026-10-15) ─────────────────────────────────
# Qdrant collection metadata (qdrant-client>=1.9 / server>=1.15) 承载身份, 而不是
# 往点流里插「标记点」—— 标记点会污染 count()/search 结果, 且每次 upsert 都得多写。
# 身份随 collection 持久化, 因此**新进程 / 重启 / 配置切换**后仍可校验。
_SPACE_METADATA_PRODUCER = "knowledge.qdrant_store.embedding_space"
_IDENTITY_READABLE = "readable"
_IDENTITY_UNREADABLE = "unreadable"


@dataclass(frozen=True)
class QdrantConfig:
    """Qdrant 连接配置.

    Parameters
    ----------
    path : str, optional
        **本地嵌入模式** (qdrant-client ``QdrantClient(path=...)``): 向量库落
        单机本地目录, 无需 Qdrant 服务. 与 ``url``/``host``/``port`` 互斥,
        存在时优先. 注意本地模式为进程级文件锁, 写入 (ingest) 与读取
        (rag_search) 不要跨进程并发.
    url : str, optional
        Qdrant URL. 与 ``host``/``port`` 二选一. 例: ``http://localhost:6333``.
    host : str, optional
        Qdrant host (与 ``port`` 搭配).
    port : int, optional
        Qdrant HTTP port (默认 6333).
    api_key : str, optional
        Qdrant Cloud 需要; 自托管可空.
    prefer_grpc : bool
        生产建议开 (低延迟). 单机 dev 不必.
    collection : str
        collection 名. 默认 ``knowledge_zh_v1``.
    distance : str
        ``cosine`` / ``dot`` / ``euclid``. 默认 cosine, 配合 L2-normalized embedding.
    """

    path: str | None = None
    url: str | None = None
    host: str | None = None
    port: int = 6333
    api_key: str | None = None
    prefer_grpc: bool = False
    collection: str = DEFAULT_COLLECTION
    distance: str = "cosine"


class QdrantVectorStore:
    """Qdrant-backed ``VectorStore``.

    Parameters
    ----------
    config : QdrantConfig
        连接配置.
    client : object, optional
        预构造的 QdrantClient (单测注入).
    dim : int, optional
        预期向量维度. 如指定, ``upsert`` 时强校验. 否则以第一条 upsert 维度为准.
    auto_create : bool
        collection 不存在时是否自动创建. 缺省 True.
    """

    # 持久化能力位 (R3-11, 2026-09-13): 远端 collection, 进程退出不丢 ——
    # 去重水位 dedup 可安全推进。见 ``knowledge.cli._run_ingest`` 的消费点。
    filter_operators = FILTER_OPERATORS
    persistent: bool = True

    def __init__(
        self,
        config: QdrantConfig | None = None,
        *,
        client: Any | None = None,
        dim: int | None = None,
        auto_create: bool = True,
        embedding_space: EmbeddingSpace | Unknown | None = None,
    ) -> None:
        self._config = config or QdrantConfig()
        self._dim = dim
        self._auto_create = auto_create
        # 调用方**声明**的目标空间身份 (生产装配传 ``resolve_embedding_space(embedder)``)。
        # None = 未声明 (既有 mock / 离线装配面, 保持只做维度校验的旧语义);
        # UNKNOWN = 声明了但身份不可证明 → 写/查一律 fail-closed。
        self._declared_space: EmbeddingSpace | Unknown | None = _normalize_declared_space(
            embedding_space
        )
        # 集合内**持久化**的空间身份 (None = 未读取或集合无标记)
        self._collection_space: EmbeddingSpace | Unknown | None = None
        self._space_verified = False
        if client is not None:
            self._client = client
        else:
            try:
                from qdrant_client import QdrantClient
            except ImportError as e:  # pragma: no cover
                raise ImportError(
                    "QdrantVectorStore 需要 qdrant-client; pip install qdrant-client"
                ) from e
            kwargs: dict[str, Any] = {}
            if self._config.path:
                # 本地嵌入模式: 单机目录持久化, 无需 Qdrant 服务 (DSH 研究侧单机场景)
                kwargs["path"] = self._config.path
            elif self._config.url:
                kwargs["url"] = self._config.url
            else:
                kwargs["host"] = self._config.host or "localhost"
                kwargs["port"] = self._config.port
            if self._config.api_key:
                kwargs["api_key"] = self._config.api_key
            kwargs["prefer_grpc"] = self._config.prefer_grpc
            self._client = QdrantClient(**kwargs)
        self._collection_ready = False

    @property
    def dim(self) -> int | None:
        return self._dim

    @property
    def collection(self) -> str:
        return self._config.collection

    @property
    def embedding_space(self) -> EmbeddingSpace | Unknown | None:
        """调用方声明的目标空间身份 (None = 未声明)。"""
        return self._declared_space

    @property
    def collection_space(self) -> EmbeddingSpace | Unknown | None:
        """集合内持久化的空间身份 (None = 尚未读取 / 集合无标记)。

        读自 collection metadata —— 因此**跨进程/重启后**仍可得, 不是本进程内存标记。
        """
        return self._collection_space

    def declare_embedding_space(self, space: EmbeddingSpace) -> None:
        """**显式人工**为既有 collection 登记空间身份 (自动路径一律不调用)。

        用途: 运维已确认既有 collection 内的向量全部出自 ``space`` 时, 手工登记
        身份以解除「身份未知 → 拒绝写入」。本方法不抽样证明向量来源、不改维度、
        不重建集合 —— 误用等于把不可比向量标成同一空间, 因此只允许在显式人工
        流程中使用 (SPEC 禁止自动认可未知集合兼容)。
        """
        if not space.known:
            raise EmbeddingSpaceUnknown(f"待登记的空间身份不可用: {space.describe()}")
        self._declared_space = space
        self._write_space_metadata()
        self._collection_space = space
        self._space_verified = True
        logger.warning(
            "Qdrant: 人工登记 collection=%s 空间身份 %s (未做向量来源抽样证明)",
            self._config.collection,
            space.space_id,
        )

    def _ensure_collection(self, vector_dim: int) -> None:
        """首次写入时按 vector_dim 创建 collection 并校验/落地嵌入空间身份 (幂等)。"""
        if self._collection_ready:
            return
        if self._dim is None:
            self._dim = vector_dim
        elif vector_dim != self._dim:
            raise ValueError(f"vector dim 不一致: store expected={self._dim} got={vector_dim}")
        if is_unknown(self._declared_space):
            # 声明了空间但身份不可证明 (缺 model / 自定义替身): 连维度都不足以
            # 证明目标可比, 直接拒绝写入而不是把向量灌进无法校验的集合。
            raise EmbeddingSpaceUnknown(
                f"写入目标声明了嵌入空间但身份不可证明: collection={self._config.collection} "
                f"({self._declared_space.reason}); 拒绝写入 (不得默认认可兼容)"
            )
        if not self._auto_create:
            # H-001 修复：只读/非自动创建模式下同样校验已存在 collection 的维度——
            # 维度漂移时 fail-closed（此前直接跳过所有校验）。
            identity = self._read_collection_identity()
            self._check_collection_dim(identity)
            self._verify_or_declare_space(identity, allow_declare=False)
            self._collection_ready = True
            return
        # 把 vectors_config 构造抽出来 — 如果 qdrant_client 安装了用 SDK 模型,
        # 否则降级到 dict (单测/mock client 场景, 不需要真 SDK).
        vectors_config = self._build_vectors_config(self._dim, self._config.distance)
        existing = {c.name for c in self._client.get_collections().collections}
        if self._config.collection not in existing:
            self._create_collection_with_space(vectors_config)
        else:
            # H-001 修复：collection 已存在时校验实际维度 vs 期望维度——换 embedding
            # 模型/改维度后旧向量混库（同维度换模型亦不可比），检索静默劣化零告警。
            # 此处 fail-closed 拒绝写入并指引重建库或换 collection。
            # 2026-10-15 补：同维换模型/回退另一空间同样必须拒绝 —— size 相等不是
            # 兼容依据, 故再校验集合内持久化的空间身份。
            identity = self._read_collection_identity()
            self._check_collection_dim(identity)
            self._verify_or_declare_space(identity, allow_declare=True)
        self._collection_ready = True

    def _create_collection_with_space(self, vectors_config: Any) -> None:
        """建集合: 有声明空间时把身份写进 collection metadata (qdrant 1.15+)。"""
        metadata = self._space_metadata_or_none()
        if metadata is None:
            self._client.create_collection(
                collection_name=self._config.collection,
                vectors_config=vectors_config,
            )
        else:
            try:
                self._client.create_collection(
                    collection_name=self._config.collection,
                    vectors_config=vectors_config,
                    metadata=metadata,
                )
            except TypeError as exc:
                # 客户端/服务端不支持 collection metadata → 身份无法持久化, 跨进程
                # 校验就是空的; 有声明空间时显式失败, 不建一个「身份不可知」的库。
                raise EmbeddingSpaceUnavailable(
                    f"Qdrant 不支持 collection metadata, 无法持久化嵌入空间身份 "
                    f"(collection={self._config.collection}): {exc}"
                ) from exc
            # 2026-10-15 补: **回读**校验。老服务端 (<1.15) 对不认识的请求字段是
            # 静默忽略 (200 OK), 只在写入端自认成功会留下「身份已落地」的假象 ——
            # 换进程后同一集合反而被判身份未知, 运维会去人工登记而登记同样落空。
            self._assert_metadata_persisted(metadata)
            self._collection_space = self._declared_space
            self._space_verified = True
        logger.info(
            "Qdrant: 创建 collection=%s dim=%d distance=%s space_id=%s",
            self._config.collection,
            self._dim,
            self._config.distance,
            metadata.get("space_id") if metadata else None,
        )
        self._index_payload_fields()

    def _check_collection_dim(self, identity: _CollectionIdentity) -> None:
        """既有集合实际维度 vs 期望维度; 不可读 (mock/老客户端) 时保持旧语义不阻断。"""
        if identity.dim is None or identity.dim == self._dim:
            return
        raise ValueError(
            f"Qdrant collection {self._config.collection} 维度 {identity.dim} 与当前 "
            f"embedding 维度 {self._dim} 不一致——疑似 embedding 模型/维度漂移,"
            "旧向量与当前模型不可比;请重建 collection 或改用新 collection 名"
        )

    def _verify_or_declare_space(
        self, identity: _CollectionIdentity, *, allow_declare: bool
    ) -> None:
        """校验集合内持久化身份 vs 调用方声明; 未标记时按条件落地身份。"""
        if identity.state != _IDENTITY_READABLE:
            # 读不到 collection 元信息 (mock / 老客户端): 未声明时保持旧行为;
            # 有声明时不得假装校验通过。
            if self._declared_space is None:
                return
            raise EmbeddingSpaceUnknown(
                f"无法读取 collection {self._config.collection} 的身份信息, "
                f"不能证明写入目标空间一致 (声明={_describe_space(self._declared_space)})"
            )
        existing = _space_from_metadata(identity.metadata)
        self._collection_space = existing
        if self._declared_space is None:
            # 调用方未声明: 仅记录集合侧身份供查询侧/报告消费, 不做判定。
            return
        if not is_unknown(existing):
            assert_space_compatible(
                self._declared_space, existing, context=f"写入目标 {self._config.collection}"
            )
            self._check_distance(identity)
            self._space_verified = True
            return
        # 无标记 (或标记不可解析) —— 既有集合身份未知
        if not allow_declare:
            raise EmbeddingSpaceUnknown(
                f"collection {self._config.collection} 无嵌入空间标记且当前为只读模式, "
                # _declared_space 三态含 Unknown: 展示统一走 _describe_space 显式渲染
                # 未知原因 (同上 306 行), 不得直接 .describe() 或折叠成确定值;
                # 未知声明的 fail-closed 已由 _ensure_collection 前置上抛兜住。
                f"不能证明与声明空间一致 (声明={_describe_space(self._declared_space)})"
            )
        count = self.count()
        if count < 0:
            raise EmbeddingSpaceUnknown(
                f"collection {self._config.collection} 无嵌入空间标记且点数未知 —— "
                "无法证明集合为空, 拒绝自动落地身份标记 (不得自动认可兼容)"
            )
        if count == 0:
            self._write_space_metadata()
            self._collection_space = self._declared_space
            self._space_verified = True
            return
        raise EmbeddingSpaceUnknown(
            f"collection {self._config.collection} 已有 {count} 个点但无嵌入空间标记 —— "
            "既有集合身份未知, 不自动认可兼容; 请人工确认后用 "
            "declare_embedding_space() 显式登记, 或重建目标集合并全量重嵌入"
        )

    def _check_distance(self, identity: _CollectionIdentity) -> None:
        """距离度量漂移同样要停 (换距离 = 换可比性, 必须新 collection)。"""
        if identity.distance is None:
            return
        expected = self._effective_distance()
        if identity.distance != expected:
            raise EmbeddingSpaceMismatch(
                f"collection {self._config.collection} 距离度量 {identity.distance} 与当前 "
                f"配置 {expected} 不一致 —— 变更距离度量必须新建 collection 并全量重嵌入"
            )

    def _effective_distance(self) -> str:
        """当前配置**实际生效**的距离度量 (经 ``_build_vectors_config`` 映射归一)。"""
        built = self._build_vectors_config(1, self._config.distance)
        raw = built.get("distance") if isinstance(built, dict) else getattr(built, "distance", None)
        return normalize_distance_name(raw)

    def _space_metadata_or_none(self) -> dict[str, Any] | None:
        """声明空间 → collection metadata; 未声明/未知身份 → None (不写标记)。"""
        space = self._declared_space
        if space is None or is_unknown(space):
            return None
        metadata = space.to_metadata()
        metadata["distance"] = self._effective_distance()
        metadata["producer"] = _SPACE_METADATA_PRODUCER
        return metadata

    def _write_space_metadata(self) -> None:
        """把声明空间写进 collection metadata (仅显式声明/人工登记路径调用)。"""
        metadata = self._space_metadata_or_none()
        # 不变量（非兜底分支）：本方法的两个调用点都先证明过声明空间可用
        # （``declare_embedding_space`` 前置 ``space.known`` 检查；``_verify_or_declare_space``
        # 只在 ``count == 0`` 且已声明非未知身份时调用）。真值断言替代静默分支：
        # 构造链被改坏时以断言失败暴露，而不是悄悄写一份无身份的标记。
        assert metadata is not None, "无可用嵌入空间身份, 拒绝写标记"
        try:
            self._client.update_collection(
                collection_name=self._config.collection, metadata=metadata
            )
        except TypeError as exc:
            raise EmbeddingSpaceUnavailable(
                f"Qdrant 不支持 collection metadata, 无法落地嵌入空间身份: {exc}"
            ) from exc
        # 写入后回读 (同 _create_collection_with_space): 服务端静默丢弃 metadata 时
        # 必须显式失败, 不能把「没写进去」当成「已登记」。
        self._assert_metadata_persisted(metadata)
        logger.info(
            "Qdrant: collection=%s 落地嵌入空间身份 space_id=%s",
            self._config.collection,
            metadata.get("space_id"),
        )

    def _assert_metadata_persisted(self, expected: dict[str, Any]) -> None:
        """回读校验: 刚写入的 collection metadata 必须能从集合上读回来。

        老/精简服务端会把不认识的字段静默丢弃而仍返回 200 —— 此时「写入成功」是
        假象: 本进程以为身份已落地, 换进程后同一集合被判身份未知。身份必须**可
        回读**才算落地, 否则显式 fail-closed (要求 qdrant>=1.15 / 支持 metadata)。
        """
        identity = self._read_collection_identity()
        persisted = _space_from_metadata(identity.metadata)
        expected_id = expected.get("space_id")
        if (
            identity.state != _IDENTITY_READABLE
            or is_unknown(persisted)
            or persisted.space_id != expected_id
        ):
            raise EmbeddingSpaceUnavailable(
                f"collection {self._config.collection} 的嵌入空间身份写入后无法回读 "
                f"(服务端可能不支持或静默丢弃 collection metadata, 需 qdrant>=1.15): "
                f"期望 space_id={expected_id}, 回读="
                f"{None if identity.state != _IDENTITY_READABLE else identity.metadata}"
            )

    def _read_collection_identity(self) -> _CollectionIdentity:
        """读取 collection 的维度 / 空间标记 / 距离; 不可读 → ``state=unreadable``。

        不可读 (mock client / 无 ``get_collection`` 能力) 时返回 unreadable 而不是
        折叠成「已知空」—— 由调用方决定是否 fail-closed。
        """
        try:
            info = self._client.get_collection(self._config.collection)
        except Exception as exc:
            logger.debug("Qdrant get_collection 不可用 (mock/老客户端), 身份不可读: %s", exc)
            return _CollectionIdentity(state=_IDENTITY_UNREADABLE, dim=None, metadata=None)
        config = getattr(info, "config", None)
        metadata = getattr(config, "metadata", None)
        if not isinstance(metadata, dict):
            metadata = None
        vectors = getattr(getattr(config, "params", None), "vectors", None)
        return _CollectionIdentity(
            state=_IDENTITY_READABLE,
            dim=_vector_size_of(vectors),
            metadata=metadata,
            distance=_vector_distance_of(vectors),
        )

    def _ensure_query_space(self) -> None:
        """查询前校验: 声明空间必须与集合内持久化身份一致。

        校验读的是集合 metadata (持久化), 因此**新进程重启 / 配置切换**后同样成立;
        一个进程内校验成功后缓存 (``_space_verified``), 避免每次检索多一次元信息往返。
        """
        if self._declared_space is None:
            return
        if is_unknown(self._declared_space):
            raise EmbeddingSpaceUnknown(
                f"查询声明了嵌入空间但身份不可证明: collection={self._config.collection} "
                f"({self._declared_space.reason}); 拒绝在该目标上检索"
            )
        if self._space_verified:
            return
        identity = self._read_collection_identity()
        if identity.state != _IDENTITY_READABLE:
            raise EmbeddingSpaceUnknown(
                f"无法读取 collection {self._config.collection} 的身份信息, "
                "不能证明查询空间与索引空间一致"
            )
        existing = _space_from_metadata(identity.metadata)
        self._collection_space = existing
        assert_space_compatible(
            self._declared_space, existing, context=f"查询目标 {self._config.collection}"
        )
        self._check_distance(identity)
        self._space_verified = True

    def _index_payload_fields(self) -> None:
        """H-016 修复：为 symbol 等过滤字段建 payload index（等值过滤全扫 → 索引）。"""
        try:
            from qdrant_client.http.models import PayloadSchemaType

            for field in ("symbol", "source"):
                self._client.create_payload_index(
                    collection_name=self._config.collection,
                    field_name=field,
                    field_schema=PayloadSchemaType.KEYWORD,
                )
        except Exception:
            logger.debug("Qdrant payload index 创建跳过（mock/不支持）: %s", exc_info=False)

    @staticmethod
    def _build_vectors_config(dim: int, distance: str) -> Any:
        """构造 vectors_config — SDK 装了用 ``VectorParams``, 否则用 dict (mock 场景)."""
        try:
            from qdrant_client.http.models import Distance, VectorParams
        except ImportError:
            # mock client / 单测路径 — 用 dict 形式
            return {"size": dim, "distance": distance}
        distance_map = {
            "cosine": Distance.COSINE,
            "dot": Distance.DOT,
            "euclid": Distance.EUCLID,
        }
        return VectorParams(
            size=dim,
            distance=distance_map.get(distance.lower(), Distance.COSINE),
        )

    def upsert(self, records: Iterable[VectorRecord]) -> int:
        recs = list(records)
        if not recs:
            return 0
        # 推断维度 + 创建 collection
        self._ensure_collection(len(recs[0].vector))
        # PointStruct 同样做 SDK / dict 双形式 — 单测注入 mock 时不强依赖 SDK
        try:
            from qdrant_client.http.models import PointStruct

            point_cls: Any = PointStruct
        except ImportError:
            point_cls = _DictPoint
        points: list[Any] = []
        for r in recs:
            if self._dim is not None and len(r.vector) != self._dim:
                raise ValueError(
                    f"vector dim 不一致: expected={self._dim} got={len(r.vector)} id={r.id}"
                )
            payload = dict(r.metadata)
            # KB-B-09 (2026-09-30 首审): text/_id 是存储保留键, 用户 metadata 同名
            # 键会被静默覆盖 (回吐时原值丢失) —— 旧实现零观测。warning 保留可
            # 感知性, 覆盖行为本身保持 (检索回吐契约依赖这两个键)。
            for _reserved in ("text", "_id"):
                if _reserved in r.metadata:
                    logger.warning(
                        "Qdrant upsert: metadata 保留键 %r 被存储字段覆盖 (record id=%s)",
                        _reserved,
                        r.id,
                    )
            payload["text"] = r.content  # 把 content 放进 payload 给检索回吐
            payload["_id"] = r.id  # 保留原 string id (Qdrant point id 可能是 int)
            points.append(
                point_cls(
                    id=_to_qdrant_point_id(r.id),
                    vector=list(r.vector),
                    payload=payload,
                )
            )
        # H-016 修复：upsert 失败复位 collection_ready——外部删库/服务重启后
        # 可自动重建，此前 ready 永真导致后续写操作对已消失的 collection 静默失效。
        try:
            self._client.upsert(collection_name=self._config.collection, points=points)
        except Exception:
            self._collection_ready = False
            raise
        return len(points)

    def search(
        self,
        vector: Sequence[float],
        *,
        top_k: int = 10,
        filter: dict[str, Any] | None = None,
    ) -> list[VectorSearchResult]:
        if self._dim is not None and len(vector) != self._dim:
            raise ValueError(f"查询向量维度 {len(vector)} ≠ store dim {self._dim}")
        # 2026-10-15: 查询前校验空间身份 (声明空间时) —— 换模型/Hash 回退后即使维度
        # 相同, 也不得继续拿该向量在原空间检索。校验在 try 之外, 不被下面的
        # 「检索基础设施异常 → []」兜底吞掉 (身份不符不是「没检索到」)。
        self._ensure_query_space()
        qfilter = _build_filter(filter)
        try:
            search_fn = getattr(self._client, "search", None)
            if callable(search_fn):
                # 服务器模式 (及单测 mock client) 传统 API
                hits = search_fn(
                    collection_name=self._config.collection,
                    query_vector=list(vector),
                    limit=int(top_k),
                    query_filter=qfilter,
                    with_payload=True,
                    with_vectors=False,
                )
            else:
                # 本地嵌入模式 (qdrant-client local): 无 search, 走 query_points
                resp = self._client.query_points(
                    collection_name=self._config.collection,
                    query=list(vector),
                    limit=int(top_k),
                    query_filter=qfilter,
                    with_payload=True,
                    with_vectors=False,
                )
                hits = list(resp.points)
        except Exception as e:  # qdrant-client 多种内部异常, 统一吞
            # H-002 修复：升级 exception 带堆栈——检索基础设施故障与「确实无知识」
            # 不可区分且零观测，至少让运维能归因（返回语义不变）。
            logger.exception("Qdrant search 失败: %s", e)
            return []
        out: list[VectorSearchResult] = []
        for h in hits:
            payload = dict(h.payload or {})
            content = str(payload.pop("text", ""))
            orig_id = str(payload.pop("_id", h.id))
            out.append(
                VectorSearchResult(
                    record=VectorRecord(
                        id=orig_id,
                        vector=(),  # search 不带回 vector (with_vectors=False)
                        content=content,
                        metadata=payload,
                    ),
                    score=float(h.score),
                )
            )
        return out

    def delete(self, ids: Iterable[str]) -> int:
        """按 point id 删点, 返回**请求数**口径 —— 含不存在的 id (Qdrant delete
        API 不回报实际删除数)。

        KB-B-07 (2026-09-30 首审): 与 ``InMemoryVectorStore.delete`` 的「真实
        删除数」口径不同 (同输入含不存在 id 时 InMemory=2 / Qdrant=3); 需要跨
        后端可比的真实口径时以 ``delete_by_document_id`` 的返回值为准。
        """
        ids_list = list(ids)
        if not ids_list:
            return 0
        try:
            from qdrant_client.http.models import PointIdsList

            selector_cls: Any = PointIdsList
        except ImportError:
            selector_cls = _DictIdsList
        point_ids = [_to_qdrant_point_id(i) for i in ids_list]
        self._client.delete(
            collection_name=self._config.collection,
            points_selector=selector_cls(points=point_ids),
        )
        return len(ids_list)

    def delete_by_document_id(
        self,
        document_id: str,
        *,
        keep_ids: Iterable[str] | None = None,
    ) -> int:
        """按 ``metadata.document_id`` 删除该文档 chunk 点（H-007 审计修复）。

        payload 里 metadata 平铺在顶层（见 upsert），过滤键即 ``document_id``；
        原始 string chunk id 另存 ``_id`` 字段（Qdrant point id 是哈希 int）。

        ``keep_ids`` = **排除集**（2026-10-15 同文档重索引中断窗口修复）:
        ``rag_retriever`` 在 upsert 成功后传入本次新 chunk_id 集，清理只删
        「不在新集内」的旧切片（经 ``must_not`` + ``MatchAny(_id)`` 下发，单次
        delete 调用完成）；不再「无差别删该 doc 全部点 → 重写新集」—— 旧实现在
        删除与重写之间进程退出即整篇文档变空。缺省 ``None`` = 不排除，
        语义等同「删该文档全部点」，显式删除路径 ``delete_document`` 依赖该缺省。

        实现走 scroll 收集点 id → 按 id 批删，返回删除点数；client 无 scroll
        （单测 mock）时退化为 Filter 选择器整批删，返回 -1 表示数量未知。
        """
        qfilter = _build_filter(
            {"document_id": document_id},
            exclude_field="_id",
            exclude_values=keep_ids,
        )
        if qfilter is None:  # qdrant-client 不可导入（纯 dict mock 环境）
            return -1
        try:
            from qdrant_client.http.models import PointIdsList

            selector_cls: Any = PointIdsList
        except ImportError:
            selector_cls = _DictIdsList
        scroll_fn = getattr(self._client, "scroll", None)
        if callable(scroll_fn):
            point_ids: list[Any] = []
            offset: Any = None
            try:
                while True:
                    points, offset = scroll_fn(
                        collection_name=self._config.collection,
                        scroll_filter=qfilter,
                        limit=256,
                        offset=offset,
                        with_payload=False,
                    )
                    point_ids.extend(p.id for p in points)
                    if not offset:
                        break
            except ValueError as exc:
                # 2026-08-18 修复: qdrant-client 本地嵌入模式 (path=) 下,
                # collection 尚未创建时 scroll 抛 ValueError("Collection
                # ... not found")。RAGRetriever._index_chunks 先删后插 →
                # 首次 ingest 即被 fail-closed 中止。collection 不存在 =
                # 无点可删, 语义等同返回 0, 不得上抛。
                if "not found" in str(exc):
                    logger.debug(
                        "delete_by_document_id: collection %s 不存在, 视为无点可删: %s",
                        self._config.collection,
                        exc,
                    )
                    return 0
                raise
            if point_ids:
                self._client.delete(
                    collection_name=self._config.collection,
                    points_selector=selector_cls(points=point_ids),
                )
            return len(point_ids)
        self._client.delete(
            collection_name=self._config.collection,
            points_selector=qfilter,
        )
        return -1

    def count(self) -> int:
        """库内点数。collection 不存在视为空库返回 0; **其他后端故障返回 -1**
        (数量未知, 与 ``delete_by_document_id`` 的 -1 口径一致)。

        KB-B-06 (2026-09-30 首审): 旧实现故障统一返回 0 —— 与真空库不可区分,
        verify/stats 据此误诊「库空, 先跑 ingest」且 rc=0, 可能诱发全量重灌。
        消费方 (cli verify/stats / count_chunks) 对 -1 应走显式故障路径。
        """
        try:
            info = self._client.count(collection_name=self._config.collection, exact=True)
            return int(info.count)
        except Exception as e:
            if "not found" in str(e).lower():
                # collection 不存在 = 空库 (同 delete_by_document_id 的 2026-08-18
                # 裁决)。不限定异常类型 —— qdrant-client 本地模式抛 ValueError,
                # 服务器/其他版本形态不保证 (KB-B-06 测试面实证 RuntimeError 形态)。
                logger.debug(
                    "Qdrant count: collection %s 不存在, 视为空库: %s",
                    self._config.collection,
                    e,
                )
                return 0
            logger.exception("Qdrant count 失败 (数量未知, 返回 -1): %s", e)
            return -1

    def close(self) -> None:
        """释放底层客户端 (本地嵌入模式 = 释放进程级文件锁; 服务模式通常 no-op)。

        ``QdrantConfig(path=...)`` 本地模式对同目录持有**进程级文件锁** (见类
        docstring「写入与读取勿跨进程并发」)—— 需要「关掉再重开」以验证持久化身份
        (或做写入→读取交接) 时先调用本方法。注入 client 无 ``close`` 能力
        (单测替身) 时跳过, 不构造额外异常。
        """
        close_fn = getattr(self._client, "close", None)
        if callable(close_fn):
            close_fn()
        # 关掉后句柄失效: 集合身份缓存与「已校验」状态一并复位, 下次操作重新读取
        self._collection_ready = False
        self._collection_space = None
        self._space_verified = False

    def clear(self) -> None:
        """删整个 collection (危险!). 给 verify / 测试用."""
        try:
            self._client.delete_collection(collection_name=self._config.collection)
        except Exception as e:
            logger.warning("Qdrant clear 失败: %s", e)
        self._collection_ready = False
        # 集合已删 → 集合侧身份与「本进程已校验」状态一并作废, 下次操作重新读取
        self._collection_space = None
        self._space_verified = False


@dataclass(frozen=True)
class _CollectionIdentity:
    """collection 侧身份读数 (三态: readable / unreadable)。

    ``_IDENTITY_UNREADABLE`` 表示读不到元信息 (mock client / 无 ``get_collection``
    能力 / 老客户端), **不等于**「集合为空」—— 调用方据此决定是否 fail-closed。
    """

    state: str
    dim: int | None
    metadata: dict[str, Any] | None
    distance: str | None = None


def _vector_size_of(vectors: Any) -> int | None:
    """从 collection 的 ``config.params.vectors`` 取向量维度; 不可读/多向量取首个。"""
    if vectors is None:
        return None
    if isinstance(vectors, dict):
        for value in vectors.values():
            size = getattr(value, "size", None)
            if isinstance(size, int):
                return size
        return None
    size = getattr(vectors, "size", None)
    return int(size) if isinstance(size, int) else None


def _vector_distance_of(vectors: Any) -> str | None:
    """从 collection 的 ``config.params.vectors`` 取距离度量 (归一为小写名)。"""
    if vectors is None:
        return None
    if isinstance(vectors, dict):
        for value in vectors.values():
            raw = getattr(value, "distance", None)
            if raw is not None:
                return normalize_distance_name(raw)
        return None
    raw = getattr(vectors, "distance", None)
    return normalize_distance_name(raw) if raw is not None else None


def _normalize_declared_space(space: Any) -> EmbeddingSpace | Unknown | None:
    """构造参数归一: 字段不完整的身份 / 非本契约类型 → ``UNKNOWN`` (fail-closed)。

    ``None`` 保留「未声明」语义 (既有 mock / 离线装配面); 其余无法证明的输入一律
    折成 ``UNKNOWN``, 而不是让后续检查误以为拿到了可用身份。
    """
    if space is None:
        return None
    if is_unknown(space):
        return space
    if isinstance(space, EmbeddingSpace):
        if space.known:
            return space
        return Unknown(f"声明空间身份字段不完整 ({space.backend}/{space.model}/dim={space.dim})")
    return Unknown(f"不支持的嵌入空间身份类型: {type(space).__name__}")


def _space_from_metadata(metadata: Any) -> EmbeddingSpace | Unknown:
    """collection metadata → 空间身份; 非本契约标记 → ``UNKNOWN`` (不猜兼容)。"""
    if not isinstance(metadata, dict):
        return Unknown("collection 无嵌入空间标记")
    if metadata.get("producer") != _SPACE_METADATA_PRODUCER:
        return Unknown("collection metadata 非本契约标记 (producer 不符)")
    return EmbeddingSpace.from_metadata(metadata)


def _describe_space(space: EmbeddingSpace | Unknown) -> str:
    if is_unknown(space):
        return f"UNKNOWN({space.reason})"
    return space.describe()


@dataclass(frozen=True)
class _DictPoint:
    """fallback Point — qdrant_client.http.models.PointStruct 的最小镜像 (单测用)."""

    id: int | str
    vector: list[float] = field(default_factory=list)
    payload: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class _DictIdsList:
    """fallback PointIdsList — qdrant_client.http.models.PointIdsList 的镜像 (单测用)."""

    points: list[int | str] = field(default_factory=list)


def _to_qdrant_point_id(string_id: str) -> int | str:
    """Qdrant point id 接受 int 或 UUID 字符串. 我们的 chunk_id (``doc-abc#0``)
    既不是 int 也不是 UUID, 取 sha1 hex 转 64bit int.

    冲突概率: 64bit 哈希在 1k 条目级别 ~ 0, 1B 级别 ~ 1e-12. 实际使用足够.
    """
    import hashlib

    h = hashlib.sha1(string_id.encode("utf-8"), usedforsecurity=False).digest()
    # 取 64bit 低位
    return int.from_bytes(h[:8], "little", signed=False)


def _build_filter(
    filter: dict[str, Any] | None,
    *,
    exclude_field: str | None = None,
    exclude_values: Iterable[str] | None = None,
) -> Any | None:
    """按共享契约构造查询；只有调用方既未给条件、也无排除集时才允许返回 None。

    ``exclude_field`` / ``exclude_values``（2026-10-15）: 追加一条 ``must_not``
    集合否定条件（``MatchAny``）—— 供 ``delete_by_document_id`` 的同文档重索引
    清理排除**刚写入的新切片 id**，使清理单次调用即「只删旧」。``exclude_values``
    为空/None 时不追加，filter 形状与既有调用完全一致。
    """
    clauses = normalize_filter(filter)
    exclude_ids = [str(v) for v in exclude_values] if exclude_values else []
    if not clauses and not exclude_ids:
        return None
    try:
        from qdrant_client.http.models import FieldCondition, Filter, MatchValue
    except ImportError as exc:
        raise FilterUnsupported("", "Qdrant 过滤模型不可用") from exc
    must: list[Any] = []
    for key, op, operand in clauses:
        if op == "eq":
            must.append(FieldCondition(key=key, match=MatchValue(value=operand)))
        elif op == "contains_all":
            must.extend(FieldCondition(key=key, match=MatchValue(value=value)) for value in operand)
        else:
            try:
                from qdrant_client.http.models import MatchAny
            except ImportError as exc:
                raise FilterUnsupported(key, "Qdrant 集合过滤模型不可用") from exc
            # MatchAny([]) 为不匹配任何文档，不能变成 query_filter=None。
            must.append(FieldCondition(key=key, match=MatchAny(any=operand)))
    must_not: list[Any] = []
    if exclude_ids:
        try:
            from qdrant_client.http.models import MatchAny
        except ImportError as exc:
            raise FilterUnsupported(exclude_field or "", "Qdrant 集合过滤模型不可用") from exc
        must_not.append(FieldCondition(key=exclude_field, match=MatchAny(any=exclude_ids)))
    return Filter(must=must or None, must_not=must_not or None)


__all__ = [
    "DEFAULT_COLLECTION",
    "QdrantConfig",
    "QdrantVectorStore",
]
