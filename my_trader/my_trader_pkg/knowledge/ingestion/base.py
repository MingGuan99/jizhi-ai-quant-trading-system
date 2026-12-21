"""Document + Ingestor 抽象 (Phase 2 S2.7, 2026-05-19).

设计
====
- ``Document``: 一篇研报 / 新闻 / 公告的标准化产物
- ``Ingestor`` Protocol: 三源 ingestor 共同接口
- 字段尽量贴近 Qdrant payload — 后续直接写入向量库 metadata, 不再做映射

数据模型 (与 RAGRetriever / VectorStore metadata 对齐)
====================================================
``Document.to_metadata()`` 输出 dict 直接喂 ``RAGRetriever.index_document(metadata=...)``,
后者切 chunk 后会把 ``document_id`` / ``chunk_index`` / ``chunk_offset`` 自动补进去.

为什么 ``symbols`` 是列表
=========================
公告 (尤其是行业研报) 可能同时涉及多支股票, 单值字段会丢信息.
``Document.to_metadata()`` 同时写入:
- ``symbols``: list (完整多标的)
- ``symbol``: 首个代码字符串, 供 ``filter={"symbol": "600519"}`` **精确等值**命中

``InMemoryVectorStore`` / 当前 filter 协议仅支持 metadata **精确等值** (AND),
对 ``symbols`` list 做「包含匹配」尚未实现; 多标的文档请用首码 ``symbol``
快查, 或等 store 层补 contains / MatchAny 语义后再按 list 过滤.
"""

from __future__ import annotations

import datetime as _dt
import hashlib
from collections.abc import Iterable
from dataclasses import dataclass, field
from typing import Any, Protocol, runtime_checkable

# 三源来源标签 (str 字面量, 写入 Qdrant payload 时按字符串匹配)
SOURCE_RESEARCH = "research"
SOURCE_NEWS = "news"
SOURCE_ANNOUNCEMENT = "announcement"

KNOWN_SOURCES: tuple[str, ...] = (
    SOURCE_RESEARCH,
    SOURCE_NEWS,
    SOURCE_ANNOUNCEMENT,
)


@dataclass(frozen=True)
class Document:
    """标准化文档. 三个 ingestor 共用此类.

    Parameters
    ----------
    doc_id : str
        全局唯一 ID. 缺省由 ``(source, url_hash)`` 派生, 调用方也可显式传入.
    source : str
        来源标签 (``research`` / ``news`` / ``announcement``).
    url : str
        原始来源 URL. 用于去重 + 引用追溯.
    title : str
        标题.
    content : str
        正文 (已抽取纯文本). chunker 拿这个切.
    publish_date : datetime.date
        发布日期. 用于按 ``--since`` 增量过滤.
    symbols : tuple[str, ...]
        涉及股票代码列表. 例: ``("600519", "000001")``. 检索按 symbol 过滤用.
    author : str
        作者 / 发布机构 (券商名 / 媒体名). 可空.
    extra : dict[str, Any]
        provider 特定字段 (例: 研报的 "评级" / 公告的 "公告类型").
    """

    doc_id: str
    source: str
    url: str
    title: str
    content: str
    publish_date: _dt.date
    symbols: tuple[str, ...] = ()
    author: str = ""
    extra: dict[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if self.source not in KNOWN_SOURCES:
            raise ValueError(f"未知 source={self.source!r}, 合法值: {KNOWN_SOURCES}")
        if not self.doc_id:
            raise ValueError("doc_id 不能为空")
        if not self.url:
            raise ValueError("url 不能为空")

    @classmethod
    def make_doc_id(cls, source: str, url: str) -> str:
        """从 (source, url) 派生稳定 doc_id (16 hex)."""
        h = hashlib.sha256(f"{source}::{url}".encode()).hexdigest()
        return f"{source}-{h[:16]}"

    def url_hash(self) -> str:
        """去重指纹 (32 hex): url + title + publish_date + 首 symbol 复合.

        B9-K3 (2026-08-28): 纯 url 指纹对公告双形态 (直连详情页 URL vs
        ``akshare://announcement/{hash}`` 兜底口径) 判重失效 —— 同一公告跨源
        切换时 url 不同即重复入库。改为复合内容指纹: 同 url 且同
        title/date/symbol 才判「已见」; 公告两形态经 canonical url
        (``cninfo.announcement_canonical_url`` 两侧同口径构造) 已同 url,
        复合键再吸收 title/date/symbol 残差。url 唯一的源 (research/news)
        重抓时 title/date/symbol 不变, 判重行为与纯 url 等价。
        """
        blob = "|".join(
            (
                self.url,
                self.title,
                self.publish_date.isoformat(),
                self.symbols[0] if self.symbols else "",
            )
        )
        return hashlib.sha256(blob.encode("utf-8")).hexdigest()[:32]

    def to_metadata(self) -> dict[str, Any]:
        """转 Qdrant / VectorStore metadata. 与 RAGRetriever.index_document 兼容.

        H-109 修复：标准字段后置覆盖——extra 中同名键（source/symbol 等）不得
        覆盖保留字段（此前 ``**self.extra`` 尾部展开可静默改写来源/标的标签）。
        """
        merged: dict[str, Any] = dict(self.extra)
        merged.update(
            {
                "doc_id": self.doc_id,
                "source": self.source,
                "url": self.url,
                "title": self.title,
                "publish_date": self.publish_date.isoformat(),
                "symbols": list(self.symbols),
                "symbol": self.symbols[0] if self.symbols else "",  # 单值快查
                "author": self.author,
            }
        )
        return merged


def normalize_symbols(raw: Any) -> tuple[str, ...]:
    """H-110 修复：symbols 归一化——str 包成单元素（此前逐字符迭代成 ('6','0',...)），
    非 list/tuple 抛错让记录被跳过并告警。"""
    if raw is None:
        return ()
    if isinstance(raw, str):
        s = raw.strip()
        return (s,) if s else ()
    if isinstance(raw, (list, tuple)):
        out: list[str] = []
        for x in raw:
            # 2026-08-17 审计补漏：int 元素（如 akshare df 列 dtype 混入 int64）
            # 此前被静默丢弃 → 文档失去 symbol 过维；str() 容忍而非整条丢。
            if isinstance(x, int) and not isinstance(x, bool):
                out.append(str(x))
            elif isinstance(x, str) and x.strip():
                out.append(x.strip())
        return tuple(out)
    raise ValueError(f"symbols 类型非法: {type(raw).__name__}")


def raw_to_document(source: str, raw: dict[str, Any]) -> Document:
    """H-121 修复：三 ingestor 的 ``_raw_to_document`` 收敛为单一权威实现。

    契约字段: url / title / content / publish_date / symbols / author。
    """
    url = str(raw["url"])
    return Document(
        doc_id=raw.get("doc_id") or Document.make_doc_id(source, url),
        source=source,
        url=url,
        title=str(raw.get("title") or "").strip(),
        content=str(raw.get("content") or "").strip(),
        publish_date=_dt.date.fromisoformat(str(raw["publish_date"])),
        symbols=normalize_symbols(raw.get("symbols")),
        author=str(raw.get("author") or ""),
        extra={
            k: v
            for k, v in raw.items()
            if k
            not in {
                "doc_id",
                "url",
                "title",
                "content",
                "publish_date",
                "symbols",
                "author",
            }
        },
    )


@runtime_checkable
class Ingestor(Protocol):
    """三源 ingestor 共同接口.

    实现者
    ------
    - ``ResearchReportIngestor``
    - ``NewsFeedIngestor``
    - ``AnnouncementIngestor``

    幂等
    ----
    ``fetch_since(date)`` 每次调用返回 ≥ ``date`` 当天起的所有可见文档,
    不做去重 (去重交给 ``SqliteDedupStore``). 这样 ingestor 是无状态的,
    便于单测和回放.
    """

    source: str

    def fetch_since(self, since: _dt.date) -> Iterable[Document]:  # Protocol 桩：省略号体默认已排除
        ...


__all__ = [
    "KNOWN_SOURCES",
    "SOURCE_ANNOUNCEMENT",
    "SOURCE_NEWS",
    "SOURCE_RESEARCH",
    "Document",
    "Ingestor",
]
