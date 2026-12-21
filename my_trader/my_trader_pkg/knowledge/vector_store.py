"""Vector Store — 向量库抽象 + 内存实现 (Phase 2 S2.7, 2026-05-15).

设计
====
- ``VectorStore`` Protocol: upsert / search / delete / count 四个核心方法
- ``InMemoryVectorStore``: 用 numpy 矩阵 + 字典存 metadata, cosine 相似度精确搜索
- 后续 Qdrant / Milvus 适配器只需要实现同一个 Protocol

不引入 numpy 之外的依赖. Qdrant 用 IVF / HNSW 拿亚毫秒, 我们这里是 MVP,
1k 文档量级足够; 真实生产换 Qdrant 时 ``RAGRetriever`` 调用层不变.
"""

from __future__ import annotations

import hashlib
import json
import math
import threading
import uuid
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from typing import Any, Protocol, runtime_checkable

from my_trader_pkg.common.unknown import Unknown, is_unknown

FILTER_OPERATORS = frozenset({"eq", "in", "contains_any", "contains_all"})


class FilterUnsupported(ValueError):
    """查询条件无法执行；调用方可直接序列化错误，禁止降级成无过滤查询。"""

    code = "filter_unsupported"

    def __init__(self, field: str, reason: str) -> None:
        self.field = field
        self.reason = reason
        super().__init__(f"{self.code}: {field}: {reason}")

    def to_dict(self) -> dict[str, str]:
        return {"code": self.code, "field": self.field, "reason": self.reason}


def normalize_filter(flt: dict[str, Any] | None) -> list[tuple[str, str, Any]]:
    """两个后端共用条件校验，集合空值保留其数学语义。"""
    if flt is None:
        return []
    if not isinstance(flt, dict):
        raise FilterUnsupported("", "条件必须为字段映射")
    clauses: list[tuple[str, str, Any]] = []
    for key, value in flt.items():
        if not isinstance(key, str) or not key:
            raise FilterUnsupported(str(key), "字段名必须为非空字符串")
        operations = (
            value
            if isinstance(value, dict)
            else {"contains_any" if isinstance(value, (list, tuple, set)) else "eq": value}
        )
        if not operations or set(operations) - FILTER_OPERATORS:
            raise FilterUnsupported(key, "未知或空操作符")
        for op, operand in operations.items():
            if op == "eq":
                if type(operand) not in (str, int, bool):
                    raise FilterUnsupported(key, "eq 只接受字符串、整数或布尔值")
            else:
                if not isinstance(operand, (list, tuple, set)):
                    raise FilterUnsupported(key, "集合操作符必须接收列表、元组或集合")
                operand = list(operand)
                if (
                    any(type(item) not in (str, int) for item in operand)
                    or len({type(item) for item in operand}) > 1
                ):
                    raise FilterUnsupported(key, "集合元素必须为同类型的字符串或整数")
            clauses.append((key, op, operand))
    return clauses


def _match_clauses(metadata: dict[str, Any], clauses: list[tuple[str, str, Any]]) -> bool:
    for key, op, expected in clauses:
        actual = metadata.get(key)
        values = actual if isinstance(actual, (list, tuple, set)) else (actual,)

        # 保留旧等值查询的标量比较行为。
        def has_value(wanted: Any, values: Any = values) -> bool:
            return any(value == wanted for value in values)

        if op == "eq":
            matched = has_value(expected)
        elif op == "contains_all":
            matched = all(has_value(value) for value in expected)
        else:
            matched = any(has_value(value) for value in expected)
        if not matched:
            return False
    return True


# ──────────────────────────────────────────────────────────────────────────────
# 嵌入空间身份契约 (2026-10-15)
# ──────────────────────────────────────────────────────────────────────────────
#
# 「向量维度相同」不等于「向量空间相同」: 同一个 384 维里, 本地语义模型与
# HashEmbedder 产出的方向毫无可比性, cosine 跨空间无意义。既有守卫只比维度
# (``GatewayEmbedder._assert_no_dim_drift`` / 集合 size 校验), 同维换模型或
# provider 故障后回落本地/Hash 会**静默**混库 (审计发现见
# ``docs/audit-archive/batch-20260930/manual_review_ai_layer_20260816_H组_发现清单.md:35``)。
#
# 本契约把「嵌入空间」显式化为可比较、可持久化的身份:
#
# - ``EmbeddingSpace``: backend + model + dim + 归一化 + 来源(production/synthetic);
#   ``space_id`` 是其规范化指纹 —— 只覆盖身份字段, 不含端点/密钥, 可安全落库与落日志。
# - 兼容判定**只认** ``space_id`` 相等; 任一侧身份未知一律不认可兼容 (fail-closed),
#   由 ``common.unknown.UNKNOWN`` 三态权威承载「未知」, 不折叠成空值。
# - 身份随集合持久化 (Qdrant collection metadata), 新进程 / 配置切换后仍可校验,
#   不依赖本进程内存标记。
#
# 权威: ``docs/A股单机投研数据平台一步到位升级_SPEC_20261007.md:359,1022,1082-1090``
# (RAG embedding 合同: 生产固定 provider/model/dimension/距离; 同源重试失败即
#  blocked, 不切本地/Hash; 换 profile 必须新 collection + 全量重嵌入 + 新 manifest)。

#: 身份 schema 版本 —— 字段语义变更时必须递增 (旧版本标记一律判「身份未知」)
EMBEDDING_SPACE_SCHEMA = 1

#: 来源标记: 生产 provider 产出
ORIGIN_PRODUCTION = "production"
#: 来源标记: 本地模型 / Hash 等离线替身 (不得写入生产集合)
ORIGIN_SYNTHETIC = "synthetic"

#: 取不到身份字段时的占位值 (配合 ``EmbeddingSpace.known`` 判未知)
SPACE_UNKNOWN_TOKEN = "unknown"  # nosec B105 —— 占位标记常量, 非口令字面量

_KNOWN_DISTANCES = ("cosine", "dot", "euclid")


class EmbeddingSpaceError(ValueError):
    """嵌入空间契约失败基类 —— 继承 ``ValueError``。

    继承 ``ValueError`` 是硬约定: ``knowledge.cli._run_ingest`` 的全局
    fail-closed 分支按 ``except ValueError`` 中止整跑 (rc=2), 新错误类型必须被
    它接住, 否则会退化成逐 doc 吞错或裸 traceback。
    """

    code = "embedding_space_error"


class EmbeddingSpaceMismatch(EmbeddingSpaceError):
    """两侧身份都确定但**不相等** —— 即使维度相同也不得混用。"""

    code = "embedding_space_mismatch"


class EmbeddingSpaceUnknown(EmbeddingSpaceError):
    """任一侧身份未知 —— 明确报告未知, 不默认认可兼容。"""

    code = "embedding_space_unknown"


class EmbeddingSpaceUnavailable(EmbeddingSpaceError):
    """已选定空间不可用且没有**同空间**备用后端 —— 整批拒绝 (不切空间)。"""

    code = "embedding_space_unavailable"


@dataclass(frozen=True)
class EmbeddingSpace:
    """一次嵌入产出的语义空间身份 (不可变、可落库)。

    Parameters
    ----------
    backend : str
        实际生效的后端标识 (``openai`` / ``dashscope`` / ``sentence-transformers``
        / ``hash`` / ``mock``)。取自**实际生效**的后端, 不是配置里的期望值。
    model : str
        实际生效的模型标识 (provider 的 ``model`` / ST 的 ``model_name`` /
        Hash 的算法版本)。取不到时用 ``unknown`` 表达, 并由 ``known`` 判未知。
    dim : int
        向量维度。
    normalization : str
        归一化方式 (``l2`` / ``none``) —— 同一模型换归一化同样不可比。
    origin : str
        ``production`` / ``synthetic``; synthetic 向量不得写生产集合。
    """

    backend: str
    model: str
    dim: int
    normalization: str = "l2"
    origin: str = ORIGIN_SYNTHETIC
    schema: int = EMBEDDING_SPACE_SCHEMA

    @property
    def known(self) -> bool:
        """身份字段是否齐备。任一字段缺失即未知 —— 未知不得用于兼容判定。"""
        return (
            self.schema == EMBEDDING_SPACE_SCHEMA
            and self.backend not in ("", SPACE_UNKNOWN_TOKEN)
            and self.model not in ("", SPACE_UNKNOWN_TOKEN)
            and self.dim > 0
        )

    @property
    def space_id(self) -> str:
        """空间指纹 ``emb<schema>:<16hex>``; 未知身份返回 ``emb-unknown``。

        指纹只覆盖身份字段 (含 schema / origin), 因此 synthetic 与 production
        永远不可能相同 —— 替身向量不会被误认可为生产空间。
        """
        if not self.known:
            return "emb-unknown"
        payload = {
            "schema": self.schema,
            "backend": self.backend,
            "model": self.model,
            "dim": self.dim,
            "normalization": self.normalization,
            "origin": self.origin,
        }
        canonical = json.dumps(
            payload,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        )
        digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:16]
        return f"emb{self.schema}:{digest}"

    def describe(self) -> str:
        """单行身份描述 (无密钥/端点), 直接进错误消息与 JSON 报告。"""
        return (
            f"space_id={self.space_id} backend={self.backend} model={self.model} "
            f"dim={self.dim} normalization={self.normalization} origin={self.origin}"
        )

    def to_metadata(self) -> dict[str, Any]:
        """落集合 metadata 的字段集 (含冗余 ``space_id`` 供篡改自检)。"""
        return {
            "schema": self.schema,
            "backend": self.backend,
            "model": self.model,
            "dim": self.dim,
            "normalization": self.normalization,
            "origin": self.origin,
            "space_id": self.space_id,
        }

    @classmethod
    def from_metadata(cls, meta: Any) -> EmbeddingSpace | Unknown:
        """从集合 metadata 还原身份; 结构不合法 / schema 不符 / 指纹不符 → ``UNKNOWN``。

        宁可报未知 (上层 fail-closed) 也不猜: 集合里写入过跨版本或人工改过的
        标记时, 猜测兼容正是本契约要禁止的行为。
        """
        if not isinstance(meta, dict):
            return Unknown("集合无嵌入空间标记")
        try:
            space = cls(
                backend=str(meta["backend"]),
                model=str(meta["model"]),
                dim=int(meta["dim"]),
                normalization=str(meta.get("normalization", "l2")),
                origin=str(meta.get("origin", ORIGIN_SYNTHETIC)),
                schema=int(meta.get("schema", 0)),
            )
        except (KeyError, TypeError, ValueError) as exc:
            return Unknown(f"集合嵌入空间标记不可解析: {type(exc).__name__}")
        if not space.known:
            return Unknown("集合嵌入空间标记字段不完整")
        recorded = meta.get("space_id")
        if recorded is not None and str(recorded) != space.space_id:
            return Unknown("集合嵌入空间标记指纹自校验不符 (疑似人工改动)")
        return space


def resolve_embedding_space(embedder: Any) -> EmbeddingSpace | Unknown:
    """求某个 embedder 的**实际生效**空间身份。

    - ``EmbeddingSpace`` 实例本身 → 原样返回 (调用方显式声明场景)
    - 带 ``space_identity`` 属性的实现 (本包各 embedder / provider) → 取其值
    - 其余 (自定义 duck-type / 单测替身) → ``UNKNOWN``: 无法证明其语义空间,
      生产绑定会 fail-closed, 不得默认当作兼容。
    """
    if isinstance(embedder, EmbeddingSpace):
        return embedder if embedder.known else Unknown("声明的空间身份字段不完整")
    candidate = getattr(embedder, "space_identity", None)
    if isinstance(candidate, EmbeddingSpace):
        if candidate.known:
            return candidate
        return Unknown(
            f"{type(embedder).__name__}.space_identity 字段不完整 (缺 backend/model/dim)"
        )
    if is_unknown(candidate):
        return candidate
    return Unknown(f"{type(embedder).__name__} 未声明 space_identity")


def assert_space_compatible(
    expected: EmbeddingSpace | Unknown | None,
    actual: EmbeddingSpace | Unknown | None,
    *,
    context: str,
) -> None:
    """校验两侧空间身份一致; 任一未知或不一致即抛 ``EmbeddingSpaceError``。

    ``None`` = 该侧调用方未声明身份 (既有 mock / 离线装配面), 不做判定 ——
    生产装配 (``build_vector_store`` / ``ai_tools``) 一律显式传入, 不留空。
    """
    if expected is None or actual is None:
        return
    if is_unknown(expected) or is_unknown(actual):
        raise EmbeddingSpaceUnknown(
            f"{context}: 嵌入空间身份未知, 不得默认兼容 "
            f"expected=({_describe_space(expected)}) actual=({_describe_space(actual)})"
        )
    if expected.space_id != actual.space_id:
        raise EmbeddingSpaceMismatch(
            f"{context}: 嵌入空间不兼容 (同维亦不可混用) "
            f"expected=({expected.describe()}) actual=({actual.describe()})"
        )


def _describe_space(space: EmbeddingSpace | Unknown) -> str:
    if is_unknown(space):
        return f"UNKNOWN({space.reason})"
    return space.describe()


def normalize_distance_name(raw: Any) -> str:
    """把 distance 配置/枚举归一到 ``cosine`` / ``dot`` / ``euclid``。

    与 ``qdrant_store._build_vectors_config`` 的映射表同语义 (未知值回退
    ``cosine``); 后者是建集合时的唯一权威, 本函数只做**取值回读**归一。
    """
    name = str(getattr(raw, "name", raw)).strip().lower()
    if "." in name:  # 枚举形态 (如 "Distance.COSINE") 取末段
        name = name.rsplit(".", 1)[-1]
    return name if name in _KNOWN_DISTANCES else "cosine"


# ──────────────────────────────────────────────────────────────────────────────
# 数据类型
# ──────────────────────────────────────────────────────────────────────────────


@dataclass(frozen=True)
class VectorRecord:
    """单条 (id, vector, metadata) 三元组. ``content`` 是原始文本切片."""

    id: str
    vector: tuple[float, ...]
    content: str = ""
    metadata: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class VectorSearchResult:
    record: VectorRecord
    score: float  # cosine ∈ [-1, 1]; 1 = 完全相同方向


# ──────────────────────────────────────────────────────────────────────────────
# VectorStore Protocol
# ──────────────────────────────────────────────────────────────────────────────


@runtime_checkable
class VectorStore(Protocol):
    """向量库抽象. 实现需保证线程安全 (生产 DB 自然满足)."""

    def upsert(self, records: Iterable[VectorRecord]) -> int: ...

    def search(
        self,
        vector: Sequence[float],
        *,
        top_k: int = 10,
        filter: dict[str, Any] | None = None,
    ) -> list[VectorSearchResult]: ...

    def delete(self, ids: Iterable[str]) -> int: ...

    def count(self) -> int: ...

    def clear(self) -> None: ...


# ──────────────────────────────────────────────────────────────────────────────
# In-Memory 实现
# ──────────────────────────────────────────────────────────────────────────────


def _cosine(a: Sequence[float], b: Sequence[float]) -> float:
    """cosine 相似度. 零向量退化为 0."""
    if len(a) != len(b):
        raise ValueError(f"向量维度不匹配: len(a)={len(a)} len(b)={len(b)}")
    s, na, nb = 0.0, 0.0, 0.0
    for x, y in zip(a, b, strict=False):
        s += x * y
        na += x * x
        nb += y * y
    if na == 0.0 or nb == 0.0:
        return 0.0
    return s / (math.sqrt(na) * math.sqrt(nb))


class InMemoryVectorStore:
    """单进程内存向量库. 适用 MVP / 单测 / < 10k 条目场景.

    线程安全 (用 ``RLock`` 保护内部 dict). 不持久化.
    """

    # 持久化能力位 (R3-11, 2026-09-13): 去重水位 dedup 的语义是「已进入**最终**
    # 库」, 只有持久后端才成立 —— 见 ``knowledge.cli._run_ingest`` 的消费点。
    filter_operators = FILTER_OPERATORS
    persistent: bool = False

    def __init__(self, *, dim: int | None = None) -> None:
        """
        Parameters
        ----------
        dim : int, optional
            如指定, ``upsert`` 时强校验向量维度. 否则以第一条 upsert 的维度为准.
        """
        self._dim = dim
        self._records: dict[str, VectorRecord] = {}
        self._lock = threading.RLock()

    @property
    def dim(self) -> int | None:
        return self._dim

    def upsert(self, records: Iterable[VectorRecord]) -> int:
        # KB-B-08 (2026-09-30 首审): 两段式 —— 先全量校验维度再统一写入。旧实现
        # 批次中途维度不符抛 ValueError 时前序记录已写入 (半写残留, count 虚高
        # 且脏记录滞留内存)。
        recs = list(records)
        with self._lock:
            if self._dim is None and recs:
                self._dim = len(recs[0].vector)
            for r in recs:
                vec_dim = len(r.vector)
                if vec_dim != self._dim:
                    raise ValueError(
                        f"vector dim 不一致: expected={self._dim} got={vec_dim} (record id={r.id})"
                    )
            n = 0
            for r in recs:
                # 自动 id
                rid = r.id or str(uuid.uuid4())
                if rid != r.id:
                    r = VectorRecord(
                        id=rid, vector=r.vector, content=r.content, metadata=r.metadata
                    )
                self._records[rid] = r
                n += 1
        return n

    def search(
        self,
        vector: Sequence[float],
        *,
        top_k: int = 10,
        filter: dict[str, Any] | None = None,
    ) -> list[VectorSearchResult]:
        """精确 cosine 搜索. 时间 O(N*D).

        ``filter`` 支持 eq/in/contains_any/contains_all，字段之间为 AND。例:
        ``filter={"source": "research", "year": 2026}``.
        """
        if self._dim is not None and len(vector) != self._dim:
            raise ValueError(f"查询向量维度 {len(vector)} ≠ store dim {self._dim}")
        clauses = normalize_filter(filter)
        with self._lock:
            cands: list[VectorSearchResult] = []
            for r in self._records.values():
                if not _match_clauses(r.metadata, clauses):
                    continue
                score = _cosine(vector, r.vector)
                cands.append(VectorSearchResult(record=r, score=score))
        cands.sort(key=lambda x: x.score, reverse=True)
        return cands[: max(0, int(top_k))]

    def delete(self, ids: Iterable[str]) -> int:
        n = 0
        with self._lock:
            for i in ids:
                if i in self._records:
                    self._records.pop(i)
                    n += 1
        return n

    def delete_by_document_id(
        self,
        document_id: str,
        *,
        keep_ids: Iterable[str] | None = None,
    ) -> int:
        """按 ``metadata.document_id`` 删除该文档 chunk, 返回删除条数。

        ``keep_ids`` = **排除集**（2026-10-15 同文档重索引中断窗口修复）: 只删
        ``document_id`` 匹配且 **id 不在 keep_ids 内**的记录。``rag_retriever``
        在 upsert 成功后把本次新 chunk_id 集传入, 清理因此**只作用于旧切片**,
        不会删掉刚确认写入的新切片。缺省 ``None`` = 无排除集, 语义等同「删该
        文档全部切片」—— 显式删除路径 ``RAGRetriever.delete_document`` 依赖该
        缺省语义, 不得改。``QdrantVectorStore.delete_by_document_id`` 同签名同义。

        H-007 能力位 (2026-09-17): ``rag_retriever`` 以
        ``getattr(store, "delete_by_document_id", None)`` 做**可选能力探测**,
        探测得到即走 store 级 filter 删除（重启安全: 不依赖进程内存
        ``_doc_chunks``）。

        旧版本类缺该方法 → 一律落 ``else`` 分支的 ``_doc_chunks`` 差集兜底, 而该
        差集依赖**进程内存**: 重启后 ``_doc_chunks`` 为空 → 差集恒空 → 缩量重索引
        (旧 10 chunk → 新 5) 时高序号旧 chunk 永残留且与新版本同权被检索
        (H-007 复活)。Qdrant 后端因有本方法而免疫, 唯独 InMemory(单测/MVP 后端)
        暴露 —— 补上后两端能力位对齐, 主路径统一。

        不假设 chunk_id 命名 (``f"{document_id}#{index}"`` 是实现细节), 一律按
        metadata 匹配, 与 Qdrant 侧的 filter 语义保持一致。

        退化入参防御 (盲审 P2-1, 2026-09-17): ``document_id`` 为 ``None`` / 非字符串 /
        空串时**直接返回 0**, 不做任何删除。本实现按
        ``r.metadata.get("document_id") == document_id`` 匹配, 若 ``document_id`` 为
        ``None``, 则所有**未携带该键**的记录都会被 ``dict.get`` 返回 ``None`` 而命中
        → 无差别批量删; 空串同理命中同值记录。对照 ``QdrantVectorStore`` 同法调用:
        它经 ``normalize_filter`` 的 ``eq`` 操作数白名单 ``(str, int, bool)`` 会
        ``raise FilterUnsupported`` —— 两端在退化入参上一个**静默多删**、一个结构化
        **报错**, 方向相反。本仓为实盘系统, "静默多删" 属高危方向, 故此处与
        「无匹配点可删 → 0」的值域对齐 (fail-safe), 不抛异常以免打断
        ``rag_retriever`` 的清理主流程。
        """
        if not isinstance(document_id, str) or not document_id:
            return 0
        keep = frozenset(keep_ids) if keep_ids is not None else None
        with self._lock:
            doomed = [
                rid
                for rid, r in self._records.items()
                if r.metadata.get("document_id") == document_id
                and (keep is None or rid not in keep)
            ]
            for rid in doomed:
                self._records.pop(rid, None)
            return len(doomed)

    def count(self) -> int:
        with self._lock:
            return len(self._records)

    def clear(self) -> None:
        with self._lock:
            self._records.clear()

    def all_records(self) -> list[VectorRecord]:
        """主要给调试 / 单测用."""
        with self._lock:
            return list(self._records.values())

    @staticmethod
    def _match_filter(metadata: dict[str, Any], flt: dict[str, Any]) -> bool:
        """兼容直接调用；搜索入口在遍历前统一校验条件。"""
        return _match_clauses(metadata, normalize_filter(flt))


__all__ = [
    "InMemoryVectorStore",
    "VectorRecord",
    "VectorSearchResult",
    "VectorStore",
]
