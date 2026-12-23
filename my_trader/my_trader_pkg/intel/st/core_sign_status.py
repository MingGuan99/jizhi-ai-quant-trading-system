"""st.core 二签判据的唯一实现：页面核心行、同日回退投影与盘前简报共用。

2026-12-19 用户裁决 J-10①：短线核心池未二签版本在晨报与开盘建议里「只计已签通过的，
待定单列」。判据只看读结果，不改读入口七态语义：

- ``signed``：发布可用且带 ``second_sign_source``（二签已发布）；
- ``approved``：已签版本中、读侧已选记录里二签结论为 ``approve`` 的条数；
- ``pending``：已选记录中其余条数（未签版本全部计入待定）。

只读：不写库、不写文件。
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class StCoreSignStatus:
    """一份 st.core 读结果的二签口径。"""

    signed: bool
    approved: int
    pending: int


def _bare(code: Any) -> str:
    return str(code).split(".")[0]


def st_core_sign_status(result: Any) -> StCoreSignStatus:
    """输入 ``load_universe`` 读结果，输出是否已签、已签通过数与待定数。

    计数以读侧已选记录（``result.records``，与 ``selected_count`` 同源）为域；
    不可用的读结果两项均为 0 且视为未签。
    """
    if not result.usable:
        return StCoreSignStatus(signed=False, approved=0, pending=0)
    payload = getattr(result, "payload", None)
    payload = payload if isinstance(payload, dict) else {}
    signed = bool(payload.get("second_sign_source"))
    selected = [record.code for record in getattr(result, "records", ())]
    if not signed:
        return StCoreSignStatus(signed=False, approved=0, pending=len(selected))
    decisions: dict[str, Any] = {}
    for entry in getattr(result, "entries", ()):
        reviews = entry.get("reviews")
        review = reviews.get("st_second_sign") if isinstance(reviews, dict) else None
        decision = review.get("decision") if isinstance(review, dict) else None
        decisions[_bare(entry.get("code"))] = decision
    approved = sum(1 for code in selected if decisions.get(code) == "approve")
    return StCoreSignStatus(signed=True, approved=approved, pending=len(selected) - approved)
