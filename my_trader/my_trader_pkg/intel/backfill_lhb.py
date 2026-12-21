"""历史回补的龙虎榜席位落库与健康记账（从 backfill.py 拆出，受 1000 行形状档约束）。

- 席位：回补写库循环对 ``doc_type='lhb'`` 的行调用与实时链 ``run_batch`` 同一个
  ``store.upsert_lhb_seats``（同字段映射、PK 幂等）。文档幂等重复时同样补写，旧回补日
  重跑即可补齐席位。席位表的消费者是中线 mt 的席位因子（``mt/factors.py`` 的
  ``lhb_seat_rows``）；冰川读的是 documents 中的「营业部席位」字段，不经本表。
- 席位写入中途抛错时，``upsert_lhb_seats`` 已执行的行会随下一次提交入库（该股留下
  部分席位）；本批已染红，重跑按 PK 幂等补齐。
- 健康：回补的 source_health 落在回补业务日（窗口终止日，单日回补即目标日），不落在
  运行日；多日窗口只在终止日记一行，n_rows 为整窗抓取数。同一业务日按「最近一次运行」
  记账，唯一例外是失败结果不覆盖已有的 ok=1 回补记录：幂等写入后数据仍在库里，失败
  覆盖会把「该日已在库」误报成缺失；失败本身照常体现在 BatchResult 与日志。不比较
  计数：多日窗口的整窗计数与单日重跑不可比。实时链 run_kind 不同，主键隔离不受影响。
"""

from __future__ import annotations

import logging
from datetime import date
from typing import Any

logger = logging.getLogger("intel.backfill")


def upsert_raw_seats(st: Any, raw: dict[str, Any], default_day: date) -> int | None:
    """写入一条 lhb raw 的席位明细；非 lhb 行返回 0，写入失败返回 None（调用方计错染红）。"""
    extra = raw.get("extra") or {}
    if extra.get("doc_type") != "lhb":
        return 0
    symbols = raw.get("symbols") or []
    rows: int | None
    try:
        rows = int(
            st.upsert_lhb_seats(
                raw.get("publish_date") or default_day,
                str(symbols[0]) if symbols else "",
                extra.get("营业部席位"),
            )
        )
    except Exception as e:
        logger.warning("回补席位落库失败: %s: %s", type(e).__name__, str(e)[:200])
        rows = None
    return rows


def _keeps_prior_success(st: Any, source_id: str, biz_day: date, ok: bool) -> bool:
    reader = getattr(st, "source_health_for", None)
    if reader is None:
        return False
    for row in reader(biz_day):
        if row.get("source_id") != source_id or row.get("run_kind") != "backfill":
            continue
        keep = bool(row.get("ok")) and not ok
        if keep:
            logger.warning(
                "回补健康记账保留 %s %s 的既有成功记录 (n_rows=%s); 本次失败只记日志与结果",
                source_id,
                biz_day,
                row.get("n_rows"),
            )
        return keep
    return False


def record_backfill_health(
    st: Any,
    source_id: str,
    biz_day: date,
    ok: bool,
    *,
    latency_ms: int,
    n_rows: int | None,
    note: str,
) -> None:
    """回补 source_health 记账（getattr 守卫：store 无 record_source_health 时跳过）。"""
    if st is None or not hasattr(st, "record_source_health"):
        return
    try:
        if _keeps_prior_success(st, source_id, biz_day, ok):
            return
        st.record_source_health(
            source_id,
            "backfill",
            biz_day,
            ok,
            latency_ms=latency_ms,
            n_rows=n_rows,
            watermark="",  # 不推进生产 watermark (backfill 语义)
            note=note[:200],
            # 六缺口⑤(b): ok=True 的「抓取 0 条」落独立列, 不靠读 message 文本辨识。
            silent_empty=bool(ok) and n_rows == 0,
        )
    except Exception:
        logger.exception("source_health 记账失败 (backfill)")
