"""长线池因子输入身份指纹 (fin_provenance)。

抽取背景 (2026-09-29): lt/pools.py 越过 1000 行棘轮上限, 把本函数逐字搬迁到此,
语义/判据/顺序零改动; lt/pools.py 侧保留同名再导出
(from my_trader_pkg.intel.lt.pools import fin_provenance 入口不变)。
"""

from __future__ import annotations

import hashlib
import json
from typing import Any


def fin_provenance(rows: list[dict[str, Any]] | None) -> dict[str, Any] | None:
    """财务原始读取 digest (pit-repro-20260928 F-2): 当批因子输入的身份指纹.

    xtdata 财务原始返回不入持久层 ⇒ 因子层历史不可重算 (审计 EVIDENCE_GAP);
    本 digest 把「当批消费了哪些原始行」钉进 lt_scores.payload —— 行集或任一
    字段变化指纹必变 (DR-14 同判据), 使未来批的因子输入可对拍、可发现静默
    改写。digest 是身份指纹不是内容本身: 取回原始行仍需 xtdata 当期数据。
    """
    if not rows:
        return None
    canon = json.dumps(rows, sort_keys=True, ensure_ascii=False, default=str, allow_nan=False)
    anns = sorted({str(r.get("ann_time") or "") for r in rows if r.get("ann_time")})
    return {
        "digest": hashlib.sha256(canon.encode("utf-8")).hexdigest()[:16],
        "rows_n": len(rows),
        "ann_min": anns[0] if anns else "",
        "ann_max": anns[-1] if anns else "",
    }
