"""lt 假设行解码与版本指纹纯搬运件.

本模块是从 :mod:`my_trader_pkg.intel.store_pool_lt` 逐字下沉的纯搬运件：
``_lt_hypothesis_out`` / ``_LT_VERSION_FIELDS`` / ``lt_hypothesis_version``
的函数体、docstring 与注释逐字保留，``store_pool_lt.py`` 壳再导出保持导入面不变。
"""

from __future__ import annotations

import hashlib
import json
from typing import Any, Mapping


def _lt_hypothesis_out(row: Any) -> dict[str, Any]:
    """lt_hypotheses 行 → dict (catalysts/falsify JSON 反序列化)."""
    item = dict(row)
    for key in ("catalysts", "falsify"):
        try:
            item[key] = json.loads(item.get(key) or "[]")
        except json.JSONDecodeError:
            item[key] = []
    return item


# 版本指纹覆盖的假设字段 (双签绑定内容面; 只增不删, 改动即视为假设改版)
_LT_VERSION_FIELDS = (
    "code",
    "thesis",
    "catalysts",
    "falsify",
    "eps_bull",
    "eps_neutral",
    "eps_bear",
    "pe_target",
    "pe_bear",
    "horizon_months",
    "status",
)


def lt_hypothesis_version(hyp: Mapping[str, Any] | None) -> str:
    """长线假设版本指纹 —— 双签绑定的**唯一权威实现** (REQ-L-011).

    指纹 = 修订时点 + 假设内容摘要 (``<updated_at|created_at>#<sha256 前 8 位>``):

    - ``updated_at`` 优先 (``lt_hypothesis_upsert`` 每次修订刷新), 未修订过取
      ``created_at``; 两者皆空 (异常行) → 返回空串, 调用方一律拒签;
    - ``as_of`` 历史版本行走 ``lt_hypothesis_get`` 显式携带当时的 ``content_sha8``
      （版本行已存内容摘要），此时直接绑定该摘要，不用当前行字段重算 —— 修订后
      当前正文/updated_at 已变，重算会把旧签判成失效；
    - 内容摘要覆盖逻辑/催化剂/证伪条件/EPS 三情景/PE/期限/状态 —— 只按时点
      绑定会在「同一秒内两次修订」漏判, 且时点可被后来的 upsert 覆写;
      内容绑定的语义更硬: **假设内容一变, 旧签立即失效**, 必须重新签署。

    两侧 (cli sign / promotion 晋级批 / run_lt_core 硬闸) 一律调用本函数,
    禁各自拼口径 (版本口径漂移 = 双签闸形同虚设)。
    """
    if hyp is None:
        return ""
    stamped = ""
    for key in ("updated_at", "created_at"):
        value = hyp.get(key)
        if isinstance(value, str) and value.strip():
            stamped = value.strip()
            break
    if not stamped:
        return ""
    explicit = hyp.get("content_sha8")
    if isinstance(explicit, str) and explicit.strip():
        return f"{stamped}#{explicit.strip()}"
    content = {key: hyp.get(key) for key in _LT_VERSION_FIELDS}
    digest = hashlib.sha256(
        json.dumps(
            content, ensure_ascii=False, sort_keys=True, default=str, allow_nan=False
        ).encode("utf-8")
    ).hexdigest()[:8]
    return f"{stamped}#{digest}"
