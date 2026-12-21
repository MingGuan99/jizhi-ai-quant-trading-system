"""Text Chunker — 文本切片 (Phase 2 S2.7, 2026-05-15).

为什么需要 chunking
===================
1. 单篇研报 / 公告动辄上万字, 单向量代表不了内容粒度
2. RAG 检索粒度太粗会拉回无关段落, 太细会丢失上下文
3. 经验值: 中文 300-800 字 / 英文 200-600 token + 50-100 overlap

设计
====
- ``chunk_text(text, *, chunk_size, overlap)``: 函数式 API, 一次性切完
- ``TextChunker``: 对象式 API, 重复使用时少传参数

策略
====
- 优先在段落边界 (``\\n\\n``) 切, 次优在句末 (``.!?。!?``) 切, 兜底硬切
- ``overlap`` 保证相邻 chunk 有重叠, 避免句子被腰斩
- 不对超长单段做内部强切, 这种文档 (e.g. PDF OCR 出来一坨) 由调用方预清洗
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass, field
from typing import Any

# 句末符号集 (中英文)。KB-B-01 (2026-09-30 首审): 旧元组半角 "!"/"?" 重复登记、
# 全角 "！"(U+FF01)/"？"(U+FF1F) 缺失 —— 中文感叹句/疑问句被腰斩 (片尾落在
# 字中间)。六符号各登记一次。
_SENTENCE_ENDS = ("。", "！", "？", ".", "!", "?")
_PARAGRAPH_SEP = "\n\n"
# KB-B-02: Windows CRLF 文本的段落分隔形态 (探两种, 见 _snap_to_boundary)
_PARAGRAPH_SEP_CRLF = "\r\n\r\n"


@dataclass(frozen=True)
class TextChunk:
    """切片产物. ``index`` 是在原文中的序号 (0-based), ``offset`` 是字符起点.

    Sprint 2-B (2026-05-19) 新增 ``metadata`` 字段
    ----------------------------------------------
    给 ingestion pipeline 用 — 让 chunker 在分段时直接打 ``{source, symbol, date}``
    到每个 chunk 上, ``RAGRetriever`` 写入 VectorStore 时不会丢. 旧调用方
    (不传 metadata) 走默认 ``{}``, 兼容不破.
    """

    text: str
    index: int
    offset: int
    metadata: dict[str, Any] = field(default_factory=dict)


class TextChunker:
    """字符级切片器.

    Parameters
    ----------
    chunk_size : int
        目标切片大小 (字符). 实际可能 ±20% 浮动以贴段落/句末.
    overlap : int
        相邻 chunk 重叠字符数. 必须 < chunk_size.
    min_chunk_size : int
        小于此值不单独成一片 (合并到前一片). 防止尾部碎片.
    """

    def __init__(
        self,
        *,
        chunk_size: int = 512,
        overlap: int = 64,
        min_chunk_size: int = 128,
    ) -> None:
        if chunk_size <= 0:
            raise ValueError("chunk_size 必须 > 0")
        if overlap < 0:
            raise ValueError("overlap 不能 < 0")
        if overlap >= chunk_size:
            raise ValueError("overlap 必须 < chunk_size")
        if min_chunk_size < 0:
            raise ValueError("min_chunk_size 不能 < 0")
        self.chunk_size = chunk_size
        self.overlap = overlap
        self.min_chunk_size = min_chunk_size

    def chunk(
        self,
        text: str,
        *,
        base_metadata: dict[str, Any] | None = None,
    ) -> list[TextChunk]:
        """切片. ``base_metadata`` 注入到**每个** chunk 上 (Sprint 2-B, 2026-05-19).

        典型用法 (ingestion pipeline)::

            chunker.chunk(doc.content, base_metadata={
                "symbol": "600519", "source": "research", "date": "2026-05-18"
            })

        旧调用方不传则各 chunk 走 ``metadata={}``.
        """
        if not text:
            return []
        bm: dict[str, Any] = dict(base_metadata or {})
        chunks: list[TextChunk] = []
        n = len(text)
        offset = 0
        idx = 0
        while offset < n:
            end = min(n, offset + self.chunk_size)
            # 还没到结尾时尝试在边界切
            if end < n:
                end = self._snap_to_boundary(text, offset, end)
            piece = text[offset:end].strip()
            if piece:
                # 尾部太短就合并到上一片
                if end >= n and chunks and len(piece) < self.min_chunk_size:
                    last = chunks[-1]
                    # H-014 修复：中文尾片合并不加空格（破坏原文）
                    merged_text = (last.text + piece).strip()
                    chunks[-1] = TextChunk(
                        text=merged_text,
                        index=last.index,
                        offset=last.offset,
                        metadata=last.metadata,
                    )
                else:
                    chunks.append(
                        TextChunk(text=piece, index=idx, offset=offset, metadata=dict(bm))
                    )
                    idx += 1
            if end >= n:
                break
            # 下一段起点回退 overlap
            offset = max(offset + 1, end - self.overlap)
        return chunks

    def _snap_to_boundary(self, text: str, start: int, end: int) -> int:
        """尝试把 ``end`` 调到段落 → 句末 → 原位 的就近边界."""
        # 1) 段落分隔符 (window: end ± chunk_size/4)
        # KB-B-02 (2026-09-30 首审): LF/CRLF 两种形态都探 —— 旧实现只找
        # "\n\n", Windows 文本 (\r\n\r\n) 永不命中, 段落边界全部失效退化为
        # 句末/硬切。取两者中更近 end 的命中; offset 保持原文坐标系 (不做
        # 全文归一化, 免 offset 错位)。
        win = max(self.chunk_size // 4, 32)
        search_end = min(end + win, len(text))
        para_pos = -1
        para_len = 0
        for sep, slen in (
            (_PARAGRAPH_SEP, len(_PARAGRAPH_SEP)),
            (_PARAGRAPH_SEP_CRLF, len(_PARAGRAPH_SEP_CRLF)),
        ):
            p = text.rfind(sep, start, search_end)
            if p != -1 and p > start + self.min_chunk_size and p > para_pos:
                para_pos = p
                para_len = slen
        if para_pos != -1:
            return para_pos + para_len
        # 2) 句末符号
        for sep in _SENTENCE_ENDS:
            spos = text.rfind(sep, start, end + 1)
            if spos == -1 or spos <= start + self.min_chunk_size:
                continue
            # H-005 修复：ASCII 小数点几乎只出现在小数/版本号中（中文句末是「。」），
            # 前后均为数字时不是句末——「12345.67 万元」被切成「12345.」会令
            # RAG 断章取义（研报数字腰斩）。
            if sep == ".":
                prev_ch = text[spos - 1] if spos > 0 else ""
                next_ch = text[spos + 1] if spos + 1 < len(text) else ""
                if prev_ch.isdigit() and next_ch.isdigit():
                    continue
            return spos + 1
        return end


def chunk_text(
    text: str,
    *,
    chunk_size: int = 512,
    overlap: int = 64,
    min_chunk_size: int = 128,
    base_metadata: dict[str, Any] | None = None,
) -> list[TextChunk]:
    """函数式 API. 内部一次性创建 ``TextChunker`` 并调 ``chunk``.

    ``base_metadata`` 透传给 chunker, 注入到每个 chunk (Sprint 2-B).
    """
    return TextChunker(
        chunk_size=chunk_size,
        overlap=overlap,
        min_chunk_size=min_chunk_size,
    ).chunk(text, base_metadata=base_metadata)


def iter_chunks(
    chunks: Iterable[TextChunk],
) -> Iterable[tuple[int, int, str]]:
    """便利迭代器: (index, offset, text) 三元组."""
    for c in chunks:
        yield c.index, c.offset, c.text


__all__ = ["TextChunk", "TextChunker", "chunk_text", "iter_chunks"]
