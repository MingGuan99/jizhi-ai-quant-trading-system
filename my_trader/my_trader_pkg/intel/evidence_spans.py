"""原文逐字证据校验 (span ∈ source text) —— 情报域**唯一**实现.

口径 (**不得放宽**)
====================
判据 = Python ``str.__contains__`` **精确子串**, 大小写敏感, 且:

- **不做** Unicode 归一化 (NFC/NFD/NFKC)、**不折叠**空白、**不做**全半角转换、
  **不做**大小写折叠、**不做**模糊 / 相似度 / 分词匹配;
- 非 ``str`` 与**空白串**一律判**无效** —— ``"" in text`` 恒真、原文恒含
  ``"\\n"``, 把空白串当有效证据会让幻觉防线被一行空串穿透 (R4Z2-01 实证);
- 返回**不匹配清单**而非布尔: 调用方要写「哪几条坏了」的拒收原因, 且
  **任一条不匹配即整条拒收** (禁止丢掉坏引用后继续接受)。

唯一家理由 (禁同语义双实现)
============================
``intel/llm.py::extract_l3`` (L3 旗舰深抽) 与本模块同语义 —— 逐字证据校验
**只有这一份实现**, llm 侧改为消费本模块; 纪要深读入库边界
(``intel/minutes_pipeline.py``) 同样消费本模块, **不得**再自写 ``s in text``
或任何收窄/放宽判据的变体。

边界 (不得夸大)
================
本模块只回答「该引用是否是给定文本的逐字子串」= **可追溯性**。
它**不**证明引用足以支撑研究结论正确, 也**不**校验引用与 ``code`` /
``direction`` 的语义一致性 —— 那是人工/审计面, 不得由本函数冒充。
"""

from __future__ import annotations

from collections.abc import Iterable
from typing import Any

__all__ = ["find_unmatched_spans"]


def find_unmatched_spans(spans: Iterable[Any], source_text: str) -> list[Any]:
    """返回 ``spans`` 中**不满足原文逐字子串**的条目 (原序, 允许重复)。

    判据: ``isinstance(s, str) and s.strip() and s in source_text``。
    返回空清单 = 全部通过。

    Args:
        spans: 待校验引用 (任意可迭代; 非 ``str`` 条目一律判无效)。
        source_text: 被核原文 (调用方须传入**同一次读取**解码后的文本)。
    """
    return [s for s in spans if not (isinstance(s, str) and s.strip() and s in source_text)]
