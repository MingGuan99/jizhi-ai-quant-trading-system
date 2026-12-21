"""Embedder — 文本 → 向量 (Phase 2 S2.7, Sprint 2-B 扩展至生产路径 2026-05-19).

定位
====
单一 ``Embedder`` Protocol, 多个实现 (按依赖重量级排序):

- ``HashEmbedder``           : 纯哈希, 确定性, 离线 / 单测 / 没 API key 时
- ``MockEmbedder``           : 受控向量, 单测断言用
- ``SentenceTransformerEmbedder`` : 本地模型 (HF), 中文支持 paraphrase-multilingual-MiniLM-L12-v2
- ``GatewayEmbedder``        : 生产级入口, 调统一的 ``EmbeddingProvider``
  (OpenAI / DashScope / 本地 ST 适配为 provider)

Sprint 2-B 新增 (2026-05-19)
============================
- ``EmbeddingProvider`` Protocol — 给 ``GatewayEmbedder`` 注入真实 backend
- ``OpenAIEmbeddingProvider`` — lazy import openai, 用 text-embedding-3-small 默认 1536d
- ``DashScopeEmbeddingProvider`` — lazy import dashscope, 用 text-embedding-v3 1024d
- ``SentenceTransformerEmbedder`` — 退化路径, 本地模型不依赖外部 API
- ``GatewayEmbedder`` — provider 路由 + sentence-transformers 退化

设计取舍
========
HashEmbedder 用 hash 把 token → 维度桶, 桶 ++. 然后 L2 normalize. 与真实
embedding 比, 语义粒度差很多, 但**任何一个 query 含相同 token 的文档**会被
召回到前面 — 足以让 RAG 流水线 / 检索单测有意义.

为什么走 EmbeddingProvider 而不是复用 chat 网关?
==================================================
embedding API 在 OpenAI / DashScope 是单独的端点 (``embeddings.create``),
与 chat completions 语义不同. DSH 迁移 (2026-08-17) 后 ``ml.llm_gateway``
已退役, 本模块以独立 ``EmbeddingProvider`` Protocol 承接 provider 抽象 —
后续如果需要加 quota / cache 治理, 可以在 GatewayEmbedder 内补.
"""

from __future__ import annotations

import hashlib
import logging
import math
import time
from collections.abc import Sequence
from typing import Any, Protocol, runtime_checkable

from my_trader_pkg.env_utils import env_int, env_str
from my_trader_pkg.knowledge.vector_store import (
    ORIGIN_PRODUCTION,
    ORIGIN_SYNTHETIC,
    SPACE_UNKNOWN_TOKEN,
    EmbeddingSpace,
    EmbeddingSpaceError,
    EmbeddingSpaceMismatch,
    EmbeddingSpaceUnavailable,
    is_unknown,
    resolve_embedding_space,
)

logger = logging.getLogger(__name__)

# KB-B-04 (2026-09-30 首审): provider 单批分片上限 —— DashScope text-embedding-v3
# 单批上限 10 条, 单 doc 全部 chunks 一次 embed_many 常态超限。env 可覆盖。
PROVIDER_BATCH_LIMIT_DEFAULT = 10
PROVIDER_RETRY_BACKOFF_SEC = 0.5


# ──────────────────────────────────────────────────────────────────────────────
# Protocol
# ──────────────────────────────────────────────────────────────────────────────


@runtime_checkable
class Embedder(Protocol):
    """文本 → 浮点向量. ``embed_one`` 返回单条, ``embed_many`` 批量优化."""

    dim: int

    def embed_one(self, text: str) -> tuple[float, ...]: ...

    def embed_many(self, texts: Sequence[str]) -> list[tuple[float, ...]]: ...


@runtime_checkable
class EmbeddingProvider(Protocol):
    """Embedding API provider 鸭子类型协议.

    实现者
    ------
    - ``OpenAIEmbeddingProvider``
    - ``DashScopeEmbeddingProvider``
    - 自定义 mock

    定位是"调外部 API 的最小抽象".
    """

    name: str
    dim: int

    def embed_batch(self, texts: Sequence[str]) -> list[tuple[float, ...]]: ...


# ──────────────────────────────────────────────────────────────────────────────
# HashEmbedder / MockEmbedder (MVP 离线)
# ──────────────────────────────────────────────────────────────────────────────


class HashEmbedder:
    """token hash → dim 桶, L2 normalize. 默认 256 维.

    特性
    ----
    - 完全确定性 (相同输入 → 相同向量)
    - 共享 token 的文档 cosine 相似度高
    - 无外部依赖 (stdlib only)
    """

    def __init__(self, dim: int = 256) -> None:
        if dim <= 0:
            raise ValueError("dim 必须 > 0")
        self.dim = dim

    @property
    def space_identity(self) -> EmbeddingSpace:
        """离线哈希空间身份 (``synthetic``) —— 与任何真实模型空间都不可比。"""
        return EmbeddingSpace(
            backend="hash",
            model="md5-bucket-l2-v1",
            dim=self.dim,
            normalization="l2",
            origin=ORIGIN_SYNTHETIC,
        )

    def embed_one(self, text: str) -> tuple[float, ...]:
        buckets = [0.0] * self.dim
        if not text:
            return tuple(buckets)
        for tok in self._tokenize(text):
            h = hashlib.md5(tok.encode("utf-8"), usedforsecurity=False).digest()
            idx = int.from_bytes(h[:4], "little") % self.dim
            sign = 1.0 if (h[4] & 1) == 0 else -1.0
            buckets[idx] += sign
        norm = math.sqrt(sum(b * b for b in buckets))
        if norm == 0.0:
            return tuple(buckets)
        return tuple(b / norm for b in buckets)

    def embed_many(self, texts: Sequence[str]) -> list[tuple[float, ...]]:
        return [self.embed_one(t) for t in texts]

    @staticmethod
    def _tokenize(text: str) -> list[str]:
        """简单分词: 按空白 + 单字 (中文按字粒度)."""
        tokens: list[str] = []
        buf: list[str] = []
        for ch in text:
            if ch.isspace():
                if buf:
                    tokens.append("".join(buf))
                    buf.clear()
                continue
            if "一" <= ch <= "鿿" or "぀" <= ch <= "ヿ":
                if buf:
                    tokens.append("".join(buf))
                    buf.clear()
                tokens.append(ch)
            else:
                buf.append(ch.lower())
        if buf:
            tokens.append("".join(buf))
        return tokens


class MockEmbedder:
    """预置向量字典. 缺省命中走 HashEmbedder fallback. 单测用."""

    def __init__(
        self,
        *,
        dim: int = 256,
        mapping: dict[str, Sequence[float]] | None = None,
        fallback: Embedder | None = None,
    ) -> None:
        self.dim = dim
        self._mapping = {k: tuple(v) for k, v in (mapping or {}).items()}
        for k, v in self._mapping.items():
            if len(v) != dim:
                raise ValueError(f"mapping[{k!r}] 维度 {len(v)} ≠ dim={dim}")
        self._fallback = fallback or HashEmbedder(dim=dim)
        if self._fallback.dim != dim:
            raise ValueError("fallback dim 与 MockEmbedder dim 不一致")

    @property
    def space_identity(self) -> EmbeddingSpace:
        """单测替身空间身份 (``synthetic``): 预置向量 + 哈希兜底的混合空间。

        显式标注 ``mock`` 且 ``synthetic`` —— 替身不得冒充真实模型空间参与
        生产集合的兼容判定。
        """
        return EmbeddingSpace(
            backend="mock",
            model="mock-mapping-hash-v1",
            dim=self.dim,
            normalization="mixed",
            origin=ORIGIN_SYNTHETIC,
        )

    def embed_one(self, text: str) -> tuple[float, ...]:
        if text in self._mapping:
            return self._mapping[text]
        return self._fallback.embed_one(text)

    def embed_many(self, texts: Sequence[str]) -> list[tuple[float, ...]]:
        return [self.embed_one(t) for t in texts]


# ──────────────────────────────────────────────────────────────────────────────
# Sentence-Transformers (本地, Sprint 2-B 退化路径)
# ──────────────────────────────────────────────────────────────────────────────


class SentenceTransformerEmbedder:
    """本地 sentence-transformers 适配 (lazy import).

    默认模型: ``paraphrase-multilingual-MiniLM-L12-v2`` (中英文双语, 384 维, 60MB).

    Parameters
    ----------
    model_name : str
        HF model id. 中文场景默认值已选好.
    device : str
        ``cpu`` / ``cuda`` / ``cuda:0`` 等. 缺省 ``cpu`` (不强依赖 GPU).
    model : object, optional
        预加载的 model 实例 (单测注入, 跳过下载).

    Raises
    ------
    ImportError
        若 sentence-transformers 未安装 (需 ``pip install sentence-transformers``).
    """

    def __init__(
        self,
        *,
        model_name: str = "paraphrase-multilingual-MiniLM-L12-v2",
        device: str = "cpu",
        model: Any | None = None,
    ) -> None:
        self.model_name = model_name
        self.device = device
        if model is not None:
            self._model = model
        else:
            try:
                from sentence_transformers import SentenceTransformer
            except ImportError as e:  # pragma: no cover
                raise ImportError(
                    "SentenceTransformerEmbedder 需要 sentence-transformers; "
                    "pip install sentence-transformers"
                ) from e
            self._model = SentenceTransformer(model_name, device=device)
        # 模型给出 dim
        try:
            self.dim = int(self._model.get_sentence_embedding_dimension())
        except AttributeError:
            # 兼容注入 mock model (无 get_sentence_embedding_dimension), 试探一条
            sample = self._model.encode(["x"], normalize_embeddings=True)
            self.dim = len(sample[0])

    @property
    def space_identity(self) -> EmbeddingSpace:
        """本地模型空间身份 (``synthetic``)。

        SPEC 只允许 local 模型用于 ``synthetic_test`` / 离线诊断, 故来源固定为
        ``synthetic`` —— 该空间向量不得写入生产集合。
        """
        return EmbeddingSpace(
            backend="sentence-transformers",
            model=str(self.model_name),
            dim=self.dim,
            normalization="l2",
            origin=ORIGIN_SYNTHETIC,
        )

    def embed_one(self, text: str) -> tuple[float, ...]:
        return self.embed_many([text])[0]

    def embed_many(self, texts: Sequence[str]) -> list[tuple[float, ...]]:
        if not texts:
            return []
        arr = self._model.encode(
            list(texts),
            normalize_embeddings=True,
            show_progress_bar=False,
        )
        # arr 可能是 numpy array / list, 统一转 tuple
        return [tuple(float(x) for x in row) for row in arr]


# ──────────────────────────────────────────────────────────────────────────────
# Embedding Provider 适配器 (生产)
# ──────────────────────────────────────────────────────────────────────────────


def _provider_space_identity(provider: Any) -> EmbeddingSpace:
    """provider 的空间身份 —— 取**实际生效**的后端/模型, 取不到即标未知。

    ``EmbeddingProvider`` Protocol 只声明 ``name`` / ``dim``; ``model`` 是身份
    的必要字段, 缺失时不得猜测 (猜出来的模型名会让不同空间误判兼容), 一律标
    ``unknown`` 并由上层 fail-closed。
    """
    name = getattr(provider, "name", None)
    model = getattr(provider, "model", None)
    dim = getattr(provider, "dim", 0)
    normalization = getattr(provider, "normalization", "none")
    return EmbeddingSpace(
        backend=name if isinstance(name, str) and name else SPACE_UNKNOWN_TOKEN,
        model=model if isinstance(model, str) and model else SPACE_UNKNOWN_TOKEN,
        dim=dim if isinstance(dim, int) else 0,
        normalization=normalization if isinstance(normalization, str) else "none",
        origin=ORIGIN_PRODUCTION,
    )


class OpenAIEmbeddingProvider:
    """OpenAI Embeddings API 适配 (lazy import).

    默认 model ``text-embedding-3-small`` (1536 维, $0.02 per 1M tokens).
    """

    name = "openai"

    def __init__(
        self,
        *,
        model: str = "text-embedding-3-small",
        dim: int = 1536,
        client: Any | None = None,
        api_key: str | None = None,
    ) -> None:
        self.model = model
        self.dim = dim
        self._client = client
        self._api_key = api_key

    @property
    def space_identity(self) -> EmbeddingSpace:
        """生产 provider 的空间身份 (backend + 实际 model + dim)。"""
        return _provider_space_identity(self)

    def _ensure_client(self) -> Any:
        if self._client is not None:
            return self._client
        try:
            import openai
        except ImportError as e:  # pragma: no cover
            raise ImportError("OpenAIEmbeddingProvider 需要 openai; pip install openai") from e
        if self._api_key:
            self._client = openai.OpenAI(api_key=self._api_key)
        else:
            self._client = openai.OpenAI()
        return self._client

    def embed_batch(self, texts: Sequence[str]) -> list[tuple[float, ...]]:
        if not texts:
            return []
        client = self._ensure_client()
        resp = client.embeddings.create(model=self.model, input=list(texts))
        out: list[tuple[float, ...]] = []
        for item in resp.data:
            v = tuple(float(x) for x in item.embedding)
            if len(v) != self.dim:
                raise ValueError(
                    f"OpenAI 返回向量维度 {len(v)} ≠ 期望 {self.dim} (model={self.model})"
                )
            out.append(v)
        return out


class DashScopeEmbeddingProvider:
    """阿里 DashScope (千问) Embeddings 适配 (lazy import).

    默认 ``text-embedding-v3`` (1024 维, 中文表现优于 OpenAI multilingual).
    """

    name = "dashscope"

    def __init__(
        self,
        *,
        model: str = "text-embedding-v3",
        dim: int = 1024,
        client: Any | None = None,
        api_key: str | None = None,
    ) -> None:
        self.model = model
        self.dim = dim
        self._client = client
        self._api_key = api_key

    @property
    def space_identity(self) -> EmbeddingSpace:
        """生产 provider 的空间身份 (backend + 实际 model + dim)。"""
        return _provider_space_identity(self)

    def _ensure_client(self) -> Any:
        if self._client is not None:
            return self._client
        try:
            import dashscope
        except ImportError as e:  # pragma: no cover
            raise ImportError(
                "DashScopeEmbeddingProvider 需要 dashscope; pip install dashscope"
            ) from e
        # dashscope SDK 用模块级 api_key
        if self._api_key:
            dashscope.api_key = self._api_key
        self._client = dashscope
        return self._client

    def embed_batch(self, texts: Sequence[str]) -> list[tuple[float, ...]]:
        if not texts:
            return []
        client = self._ensure_client()
        resp = client.TextEmbedding.call(model=self.model, input=list(texts))
        if getattr(resp, "status_code", 200) != 200:
            raise RuntimeError(f"DashScope embedding 失败: {resp}")
        out: list[tuple[float, ...]] = []
        for item in resp.output["embeddings"]:
            v = tuple(float(x) for x in item["embedding"])
            if len(v) != self.dim:
                raise ValueError(
                    f"DashScope 返回向量维度 {len(v)} ≠ 期望 {self.dim} (model={self.model})"
                )
            out.append(v)
        return out


class GatewayEmbedder:
    """生产级 embedder. 走 ``EmbeddingProvider`` 协议, 自带**同空间守卫**.

    运行期回退策略 (2026-10-15 空间兼容性修复 —— 取代旧的跨空间静默退化)
    ================================================================
    1) 优先用注入的 ``provider`` (OpenAI / DashScope / 等); 同一 provider 内只做
       **同源**有界重试 (分片 + 退避重试 1 次, KB-B-04)
    2) provider / 本地模型**运行期失败** → 只有备用后端的空间身份与主空间
       ``space_id`` 完全一致时才允许接管; 否则抛 ``EmbeddingSpaceUnavailable``
       (``ValueError`` 子类, 由 cli ingest 的 fail-closed 分支接住: JSON 错误
       报告 + rc=2), **绝不**拿另一个空间 (本地模型 / Hash) 的向量冒充原空间结果
    3) 构造期 (尚未选定任何空间) 的离线链仍是 ST → Hash: ST 不可用则空间本来就
       是 Hash, 身份自洽且标 ``synthetic`` —— 这不是「运行期跨空间回退」
    4) ``offline_hash=True`` = 显式离线 Hash 模式: 直接以 Hash 为**主空间**, 配
       独立 (synthetic) 目标使用, 不做任何模型回退

    维度 / 取值守卫
    ==============
    每个返回批次都过 ``_assert_no_dim_drift``: 维度不符 (B9-K6)、返回条数不符或
    含非有限值 → 整批拒绝, 调用方不得推进 dedup、不得写库。

    为什么不做跨空间回退
    ==================
    「同维不同空间」的向量 cosine 无意义 (审计发现:
    ``docs/audit-archive/batch-20260930/manual_review_ai_layer_20260816_H组_发现清单.md:35``);
    SPEC ``docs/A股单机投研数据平台一步到位升级_SPEC_20261007.md:1082-1090`` 规定
    同源重试仍失败即 blocked, 不切本地/Hash; 换 profile 必须新 collection +
    全量重嵌入 + 新 manifest。

    使用
    ----
    生产::

        provider = OpenAIEmbeddingProvider(api_key=os.environ.get("OPENAI_API_KEY", ""))
        emb = GatewayEmbedder(provider=provider)   # 空间身份 = provider/model/dim

    单测 / 离线::

        emb = GatewayEmbedder()                    # ST 可用则 ST, 否则 Hash (synthetic)
        emb = GatewayEmbedder(offline_hash=True)   # 显式离线 Hash 空间

    Parameters
    ----------
    provider : EmbeddingProvider, optional
        主 provider. None → 走离线链 (ST → Hash).
    fallback_local_model : str, optional
        ST 模型名. 缺省 multilingual MiniLM.
    fallback_hash_dim : int
        离线链兜底 HashEmbedder 维度 (``offline_hash=True`` 时即主空间维度).
    local_embedder : SentenceTransformerEmbedder, optional
        预注入本地模型 (跳过 lazy 构造; 单测注入替身).
    hash_embedder : HashEmbedder, optional
        预注入 Hash 后端.
    offline_hash : bool
        显式离线 Hash 模式 —— 以 Hash 为主空间, 不构造 ST、不使用 provider.
    """

    def __init__(
        self,
        *,
        provider: EmbeddingProvider | None = None,
        fallback_local_model: str = "paraphrase-multilingual-MiniLM-L12-v2",
        fallback_hash_dim: int = 384,
        local_embedder: SentenceTransformerEmbedder | None = None,
        hash_embedder: HashEmbedder | None = None,
        offline_hash: bool = False,
    ) -> None:
        self._offline_hash = offline_hash
        # offline_hash 是显式离线模式: 拒绝 provider / 本地模型, 主空间就是 Hash
        self._provider = None if offline_hash else provider
        self._fallback_local_model = fallback_local_model
        self._fallback_hash_dim = fallback_hash_dim
        self._local: SentenceTransformerEmbedder | None = None if offline_hash else local_embedder
        self._hash: HashEmbedder | None = hash_embedder
        self._backend = self._resolve_backend()
        self.dim = self._current_dim()
        # 主空间身份构造期一次定死; 运行期回退不得改变它 (改了就 fail-closed)
        self._space = self._resolve_space()

    @property
    def backend_name(self) -> str:
        """当前生效的 backend 名 (``openai`` / ``dashscope`` / ``sentence-transformers`` / ``hash``).

        与旧实现的关键差异: backend 不再在运行期静默改变 —— 走到 ``hash`` 只可能
        是构造期就不存在别的后端 (或显式 ``offline_hash``), 不会出现「报
        sentence-transformers 却返回 Hash 向量」的错报。
        """
        return self._backend

    @property
    def space_identity(self) -> EmbeddingSpace:
        """实际生效的嵌入空间身份 (backend/model/dim/归一化/来源)。

        调用方应把它绑定到持久集合 (``build_vector_store(..., embedding_space=...)``),
        使跨进程 / 配置切换后仍能校验写入与查询目标是否同一空间。
        """
        return self._space

    def embed_one(self, text: str) -> tuple[float, ...]:
        return self.embed_many([text])[0]

    def embed_many(self, texts: Sequence[str]) -> list[tuple[float, ...]]:
        if not texts:
            return []
        # Provider 优先 (不限 name, 兼容自定义 provider — e.g. 单测 fake provider)
        if self._provider is not None:
            try:
                # KB-B-04 (2026-09-30 首审): 分片发送 —— 旧实现整批一次性
                # ``embed_batch(texts)``, provider 单批上限 (DashScope v3=10 条)
                # 低于单 doc chunk 数 (万字研报 ~20 片) 时常态即整批失败。
                # 按批上限分片循环聚合 (保序); 瞬时失败退避重试 1 次 (同源重试)。
                limit = env_int("MT_EMBED_PROVIDER_BATCH_LIMIT", PROVIDER_BATCH_LIMIT_DEFAULT)
                out: list[tuple[float, ...]] = []
                for i in range(0, len(texts), max(1, limit)):
                    out.extend(self._embed_provider_batch_retry(texts[i : i + max(1, limit)]))
                return self._assert_no_dim_drift(out, expected_count=len(texts))
            except EmbeddingSpaceError:
                # 自己的契约错误 (维度/条数/取值/无同空间备用) 直接上抛, 不得被
                # 下面的宽捕获当成「provider 失败」再走一次回退判定。
                raise
            # P2-20260522-01 的承诺保留: provider SDK 懒加载抛的 ImportError 不再
            # 逃逸成裸异常 —— 但**不再**借此回落到另一个嵌入空间 (H-006 旧行为在
            # 「同维不同空间」下会静默混库)。统一转成带根因的领域错误。
            except Exception as e:
                # H-006 修复保留: openai SDK 异常家族 (APIConnectionError/
                # RateLimitError 等) 继承 openai.APIError → Exception, 不命中内建
                # ConnectionError/TimeoutError; 宽捕获保证任何 provider 失败都不
                # 逃逸成裸 SDK 异常 (KeyboardInterrupt/SystemExit 自然穿透)。
                logger.warning("GatewayEmbedder provider=%s 失败: %s", self._provider.name, e)
                fallback = self._compatible_fallback(exclude=self._provider)
                if fallback is None:
                    raise EmbeddingSpaceUnavailable(
                        "嵌入空间不可用 (provider 失败且无同空间备用后端, 拒绝跨空间回落): "
                        f"backend={self._backend} space_id={self._space.space_id} "
                        f"dim={self.dim} 原因={type(e).__name__}: {e}"
                    ) from e
                return self._assert_no_dim_drift(
                    fallback.embed_many(texts), expected_count=len(texts)
                )
        if self._local is not None:
            try:
                return self._assert_no_dim_drift(
                    self._local.embed_many(texts), expected_count=len(texts)
                )
            except EmbeddingSpaceError:
                raise
            except (RuntimeError, OSError) as e:
                # B9-K6 (2026-08-28) 由「错维回落 Hash」升级为「同空间才回落」:
                # 本地模型故障时若没有身份一致的备用后端, 整批拒绝而非产出另一个
                # 空间的向量 (两者维度可能恰好相同 — 那正是旧实现静默混库的形态)。
                logger.warning("SentenceTransformer 失败: %s", e)
                fallback = self._compatible_fallback(exclude=self._local)
                if fallback is None:
                    raise EmbeddingSpaceUnavailable(
                        "嵌入空间不可用 (本地模型失败且无同空间备用后端, 拒绝跨空间回落): "
                        f"backend={self._backend} space_id={self._space.space_id} "
                        f"dim={self.dim} 原因={type(e).__name__}: {e}"
                    ) from e
                return self._assert_no_dim_drift(
                    fallback.embed_many(texts), expected_count=len(texts)
                )
        # 不变量（非兜底分支）：``_resolve_backend`` 的每条 return 路径都已确保
        # 离线链有 Hash 后端 —— offline_hash 分支与 ST 构造失败分支各自构造，
        # ST 可用分支经 ``_current_dim`` 构造。此处是真值断言而非静默补建，
        # 若哪天构造链被改坏，以断言失败暴露而不是悄悄换一个后端。
        assert self._hash is not None, "离线链不变量失效: Hash 后端未在构造期建立"
        return self._assert_no_dim_drift(self._hash.embed_many(texts), expected_count=len(texts))

    def _compatible_fallback(self, *, exclude: Any) -> Any | None:
        """返回与主空间身份**完全一致**的备用后端; 无则 None (调用方 fail-closed)。

        只有 ``space_id`` 相等才允许接管 —— **维度相同不是依据** (这正是本契约要
        禁止的判据); 未声明身份的同进程替身同样不予信任。
        """
        if not self._space.known:
            return None
        for candidate in (self._local, self._hash):
            if candidate is None or candidate is exclude:
                continue
            space = resolve_embedding_space(candidate)
            if is_unknown(space) or space.space_id != self._space.space_id:
                continue
            logger.warning(
                "GatewayEmbedder: 备用后端与主空间身份一致 (%s), 本批由它接管",
                space.space_id,
            )
            return candidate
        return None

    def _embed_provider_batch_retry(self, batch: Sequence[str]) -> list[tuple[float, ...]]:
        """单分片发送 + 瞬时失败退避重试一次 (KB-B-04). 二次失败上抛由调用方回落."""
        provider = self._provider
        # 失败可见（本方法不做覆盖率豁免）：``embed_many`` 只在 provider 非 None 时
        # 调本方法，但「调用点保证」不是可回读的证据 —— 这里保持真实失败路径，
        # 由 ``test_provider_batch_retry_without_provider_fails_loud`` 直接覆盖。
        if provider is None:
            raise RuntimeError("provider 未注入")
        try:
            return provider.embed_batch(batch)
        except Exception:
            time.sleep(PROVIDER_RETRY_BACKOFF_SEC)
            return provider.embed_batch(batch)

    def _assert_no_dim_drift(
        self,
        vectors: list[tuple[float, ...]],
        *,
        expected_count: int | None = None,
    ) -> list[tuple[float, ...]]:
        """维数 / 条数 / 有限性守卫 (B9-K6 语义扩展: 错维或坏值一律拒收整批)。

        Parameters
        ----------
        vectors : list[tuple[float, ...]]
            后端返回的向量批次。
        expected_count : int, optional
            期望条数; 上游少返 / 多返即抛 (SPEC: 返回数量不一致 → blocked)。
        """
        if expected_count is not None and len(vectors) != expected_count:
            raise EmbeddingSpaceUnavailable(
                f"embedder 返回条数不一致: backend={self._backend} "
                f"expected={expected_count} got={len(vectors)} dim={self.dim}"
            )
        for idx, row in enumerate(vectors):
            if len(row) != self.dim:
                raise EmbeddingSpaceMismatch(
                    f"embedder 维度漂移: backend={self._backend} expected_dim={self.dim} "
                    f"got_dim={len(row)} (第 {idx} 条; 拒绝错维灌库)"
                )
            try:
                finite = all(math.isfinite(value) for value in row)
            except (TypeError, ValueError) as exc:
                raise EmbeddingSpaceUnavailable(
                    f"embedder 返回非数值向量 (第 {idx} 条): backend={self._backend} dim={self.dim}"
                ) from exc
            if not finite:
                raise EmbeddingSpaceUnavailable(
                    f"embedder 返回非有限向量 (第 {idx} 条): backend={self._backend} dim={self.dim}"
                )
        return vectors

    def _resolve_space(self) -> EmbeddingSpace:
        """主空间身份 —— 构造期一次定死, 运行期回退不得改变它。

        provider 形态取 provider 的**实际** name/model/dim; 离线形态取实际生效的
        ST / Hash 实现自报身份。取不到身份字段时不猜模型名 (也不改取另一个后端
        的身份), 一律标 ``unknown`` —— 上层据此 fail-closed。
        """
        if self._provider is not None:
            return _provider_space_identity(self._provider)
        primary: Any = None
        if self._local is not None:
            primary = self._local
        elif self._hash is not None:
            primary = self._hash
        if primary is not None:
            resolved = resolve_embedding_space(primary)
            if not is_unknown(resolved):
                return resolved
        return EmbeddingSpace(
            backend=SPACE_UNKNOWN_TOKEN,
            model=SPACE_UNKNOWN_TOKEN,
            dim=self.dim,
            origin=ORIGIN_SYNTHETIC,
        )

    def _resolve_backend(self) -> str:
        # 0) 显式离线 Hash 模式: 不构造 ST、不使用 provider
        if self._offline_hash:
            if self._hash is None:
                self._hash = HashEmbedder(dim=self._fallback_hash_dim)
            return "hash"
        # 1) 显式 provider
        if self._provider is not None:
            return self._provider.name
        # 2) ST 已注入 → 直接用
        if self._local is not None:
            return "sentence-transformers"
        # 3) 试 ST (lazy import)
        try:
            self._local = SentenceTransformerEmbedder(model_name=self._fallback_local_model)
            return "sentence-transformers"
        except (ImportError, OSError, RuntimeError) as e:
            # B9-K5 (2026-08-28): ST 构造不只抛 ImportError —— 模型下载失败
            # (网络断/镜像不可达) 抛 OSError/ConnectionError/requests 家族
            # (IOError 别名) 乃至 RuntimeError, 原实现让其逃逸 → CLI 裸
            # traceback。统一纳入退化链 → Hash 兜底 + WARN。
            logger.warning(
                "sentence-transformers 不可用 (%s: %s), GatewayEmbedder 退化到 "
                "HashEmbedder; pip install sentence-transformers 且网络可达时启用真实嵌入",
                type(e).__name__,
                e,
            )
        # 4) Hash 兜底
        self._hash = HashEmbedder(dim=self._fallback_hash_dim)
        return "hash"

    def _current_dim(self) -> int:
        # Provider 优先 (任意 name)
        if self._provider is not None:
            return self._provider.dim
        if self._local is not None:
            return self._local.dim
        if self._hash is None:
            self._hash = HashEmbedder(dim=self._fallback_hash_dim)
        return self._hash.dim


# ──────────────────────────────────────────────────────────────────────────────
# 工厂 — 按 env 决定 backend
# ──────────────────────────────────────────────────────────────────────────────


def build_default_embedder() -> Embedder:
    """从环境变量自动选 backend.

    优先级
    ------
    1. ``MT_EMBED_PROVIDER=hash`` → **显式离线 Hash 空间** (``synthetic``):
       以 Hash 为主空间, 不做任何模型回退; 只能绑独立/离线目标, 不得写生产集合
    2. ``MT_EMBED_PROVIDER=openai`` + ``OPENAI_API_KEY`` 存在 → OpenAIEmbeddingProvider
    3. ``MT_EMBED_PROVIDER=dashscope`` + ``DASHSCOPE_API_KEY`` 存在 → DashScopeEmbeddingProvider
    4. 否则走 GatewayEmbedder 默认链 (ST → Hash) —— 两者都是 ``synthetic`` 空间

    第 2/3 条的空间身份 = 实际 provider + ``model``; 第 4 条没有生产 provider,
    故身份必为 ``synthetic`` (SPEC: 生产向量必须绑定固定 provider profile)。
    单测 / CI 走第 4 条, 无需 API key.
    """
    provider_name = env_str("MT_EMBED_PROVIDER", "").strip().lower()
    openai_key = env_str("OPENAI_API_KEY", "")
    dashscope_key = env_str("DASHSCOPE_API_KEY", "")
    if provider_name in ("hash", "offline_hash", "offline"):
        logger.info("MT_EMBED_PROVIDER=hash: 显式离线 Hash 空间 (synthetic, 不得写生产集合)")
        return GatewayEmbedder(offline_hash=True)
    if provider_name == "openai" and openai_key:
        try:
            provider: EmbeddingProvider = OpenAIEmbeddingProvider(api_key=openai_key)
            return GatewayEmbedder(provider=provider)
        except ImportError as e:
            logger.warning("OpenAI provider 不可用: %s — 走默认链", e)
    if provider_name == "dashscope" and dashscope_key:
        try:
            provider = DashScopeEmbeddingProvider(api_key=dashscope_key)
            return GatewayEmbedder(provider=provider)
        except ImportError as e:
            logger.warning("DashScope provider 不可用: %s — 走默认链", e)
    return GatewayEmbedder()


__all__ = [
    "DashScopeEmbeddingProvider",
    "Embedder",
    "EmbeddingProvider",
    "GatewayEmbedder",
    "HashEmbedder",
    "MockEmbedder",
    "OpenAIEmbeddingProvider",
    "SentenceTransformerEmbedder",
    "build_default_embedder",
]
