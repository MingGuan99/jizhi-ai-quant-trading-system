"""东财个股人气榜采集 —— bc 泳道新增源 (source_id=``hot_rank``, SPEC 20260912 §5.5).

数据源 (akshare 1.18.64 本机实测 2026-09-12):
- 人气榜 ``stock_hot_rank_em`` —— 东方财富股吧人气榜 (全市场 100 名,
  榜单接口 ``emappdata.eastmoney.com/stockrank/getAllCurrentList``);
- 飙升榜 ``stock_hot_up_em`` —— 同榜系 ``getAllHisRcList`` (多一列「排名较昨日变动」,
  本模块输出契约不取该列)。

工程纪律 (§5.5-④ 强制复用 ``ths_fetch`` 既有模式, 禁另起 HTTP 层):
- 取数唯一咽喉 = ``intel.ths_fetch._call`` (akshare 懒加载 + 4 次指数退避重试 +
  headless stdio 守卫), 本模块不 import requests/httpx, 不自建会话与重试;
- 失败**不吞没** (silent_swallow 零容忍): 网络异常 / 空表 / 列缺失 / 全行非法
  一律抛 :class:`HotRankFetchError`, 由调用方记 ``source_health`` ok=0 ——
  **空结果 ≠ 成功**;
- NaN/Inf 防护 (对齐 ``ths_fetch._safe_int``): 排名经 ``pd.to_numeric(errors='coerce')``
  可为 NaN, 非有限值行丢弃并告警, 不静默归零 (排名 0 属伪数据);
- 输出结构化行 ``{code, rank, name, ts}``; ``ts`` = 采集时刻 (本机东八区秒级,
  榜单接口本身不返回截面时间戳 —— 不臆造源时间).

历史可得性结论 (2026-09-12 实测, 已回填 SPEC §5.4):
- **全市场截面仅当日**: ``getAllCurrentList`` 无日期参数, 无历史截面接口 →
  本源 ``incremental=snapshot_full`` / ``backfill=L3``;
- **单股日频排名历史可得 1 年**: ``stock_hot_rank_detail_em(symbol)`` 实测返回
  366 行 (2025-09-12 → 2026-09-12, 全市场名次); 即全市场 PIT 截面理论上可由
  「逐股回补」重建 (~5400 请求/日), 本次**不建** (超出 §5.5 范围) —— 回放期
  bc 人气因子按 §3.4-B11 / §6.9-27 置中性 0.5, **禁代理变量伪造榜单序列**。
"""

from __future__ import annotations

import logging
import math
from datetime import datetime
from typing import Any

from my_trader_pkg.common.tz_utils import now_cn
from my_trader_pkg.intel.ths_fetch import _call

logger = logging.getLogger("intel.hot_rank_fetch")

#: 榜单类型 → akshare 函数名 (受控枚举; 新增榜单一律先登记此表)
KINDS: dict[str, str] = {
    "rank": "stock_hot_rank_em",
    "up": "stock_hot_up_em",
}
#: 榜单类型 → 中文名 (标题/正文留痕用)
KIND_LABELS: dict[str, str] = {
    "rank": "人气榜",
    "up": "飙升榜",
}

DOC_TYPE = "hot_rank"
"""documents.doc_type (受控枚举, 与 source_registry.DOC_TYPES 同源同值)."""

VENDOR = "东方财富"
"""来源机构名 (documents.author; 权威度走注册表 authority_for 子串命中)."""

DEFAULT_TOP_N = 100
"""默认取榜单前 100 名 (§6.9-26 人气榜窗口 N 初值 = 100)."""

MAX_TOP_N = 100
"""单次可见名次上限: akshare 包装器 pageSize 固定 100 (§5.5-④ 禁自建 HTTP 层翻页)."""

_RANK_COL = "当前排名"
_CODE_COL = "代码"
_NAME_COL = "股票名称"
_EXCHANGE_PREFIXES = ("SH", "SZ", "BJ")


class HotRankFetchError(RuntimeError):
    """人气榜取数/解析失败 (网络重试耗尽 / 空表 / 列缺失 / 全行非法)."""


def _clean_code(v: Any) -> str:
    """东财代码 → 6 位裸码 (剥 ``SZ``/``SH``/``BJ`` 市场前缀), 非法 → 空串.

    与 ``ths_fetch`` 家族口径一致 (裸码入 symbols; 前缀形式是东财特有呈现),
    非法值不猜市场归属, 返回空串交调用方丢行.
    """
    s = str(v or "").strip().upper()
    for pre in _EXCHANGE_PREFIXES:
        if s.startswith(pre) and len(s) == len(pre) + 6:
            s = s[len(pre) :]
            break
    return s if len(s) == 6 and s.isdigit() else ""


def _rank_int(v: Any) -> int | None:
    """名次 → 正整数; 非有限值 (NaN/Inf/字符串/None) → None 由调用方丢行.

    NaN/Inf 防护是硬要求 (对齐 ``ths_fetch._safe_int``): pandas 缺测列产出
    ``float('nan')``, ``isinstance(v, float)`` 会放行 —— 直接 ``int(nan)`` 抛
    ValueError / ``int(inf)`` 抛 OverflowError, 整表解析炸穿.
    """
    if isinstance(v, bool) or not isinstance(v, (int, float)) or not math.isfinite(v):
        return None
    rank = int(v)
    return rank if rank > 0 else None


def fetch_hot_rank(
    top_n: int = DEFAULT_TOP_N,
    *,
    kind: str = "rank",
    ts: datetime | None = None,
) -> list[dict[str, Any]]:
    """东财人气榜当日截面 → ``[{code, rank, name, ts}, ...]`` (按名次升序, 前 top_n 名).

    Parameters
    ----------
    top_n : int
        截取名次数 (默认 100 = 接口单次上限; >100 按上限截断并告警, <1 抛错).
    kind : str
        榜单类型, 受控枚举见 :data:`KINDS` (``rank`` 人气榜 / ``up`` 飙升榜).
    ts : datetime | None
        采集时刻覆盖 (测试注入用); 缺省取 ``now_cn()``.

    Raises
    ------
    HotRankFetchError
        接口重试耗尽 / 空表 / 缺列 / 全部行非法 (空结果 ≠ 成功, 绝不返回 ``[]``
        冒充成功).
    """
    fn_name = KINDS.get(kind)
    if fn_name is None:
        raise HotRankFetchError(f"未知榜单类型 {kind!r} (受控枚举 {sorted(KINDS)})")
    if int(top_n) < 1:
        raise HotRankFetchError(f"top_n 须 ≥ 1, 实得 {top_n!r}")
    if int(top_n) > MAX_TOP_N:
        logger.warning(
            "%s top_n=%s 超过接口单次上限 %d, 按上限截断", KIND_LABELS[kind], top_n, MAX_TOP_N
        )
        top_n = MAX_TOP_N
    try:
        df = _call(fn_name)
    except Exception as e:  # _call 内 4 次重试耗尽 (网络/反爬/接口变更)
        logger.error("%s 取数失败 (%s 重试耗尽): %s", KIND_LABELS[kind], fn_name, e)
        raise HotRankFetchError(f"{fn_name} 取数失败: {e}") from e
    if df is None or getattr(df, "empty", True):
        logger.error("%s 空表返回 (%s) —— 空结果不计成功", KIND_LABELS[kind], fn_name)
        raise HotRankFetchError(f"{fn_name} 返回空表 (可能被限流/接口变更, 空结果 ≠ 成功)")
    missing = [c for c in (_RANK_COL, _CODE_COL, _NAME_COL) if c not in df.columns]
    if missing:
        logger.error(
            "%s 缺列 %s (实际列 %s) —— akshare schema 变更需重核",
            KIND_LABELS[kind],
            missing,
            list(df.columns),
        )
        raise HotRankFetchError(f"{fn_name} 缺列 {missing} (实际列 {list(df.columns)})")

    stamp = (ts or now_cn()).isoformat(timespec="seconds")
    rows: list[dict[str, Any]] = []
    dropped = 0
    for _, r in df.iterrows():
        code = _clean_code(r.get(_CODE_COL))
        rank = _rank_int(r.get(_RANK_COL))
        if not code or rank is None:
            dropped += 1
            continue
        rows.append(
            {
                "code": code,
                "rank": rank,
                "name": str(r.get(_NAME_COL) or "").strip(),
                "ts": stamp,
            }
        )
    if dropped:
        logger.warning(
            "%s %d/%d 行丢弃 (代码非 6 位裸码或名次非有限正数)", KIND_LABELS[kind], dropped, len(df)
        )
    if not rows:
        raise HotRankFetchError(f"{fn_name} 全表无有效行 (代码/名次解析后为空)")
    rows.sort(key=lambda x: (x["rank"], x["code"]))
    return rows[: int(top_n)]


def to_raws(rows: list[dict[str, Any]], day: Any, *, kind: str = "rank") -> list[dict[str, Any]]:
    """结构化行 → knowledge ``Document`` 契约 raw (documents 表直插口径, 不另立表).

    每只标的一行 (per-stock, 对齐 ``block_trade`` 等 per-stock 源的既有落法):
    ``symbols`` 载裸码, 名次收 ``extra`` 并由注册表 ``extra_fields`` 白名单
    落到 ``extra_json`` (查询面: ``doc_type='hot_rank' AND publish_date=?``); ``observed_at``
    同路落库, 记来源观测时刻 (采集批时点)。
    业务字段同时摊到 raw 顶层 —— ``raw_to_document`` 只收顶层非契约键进
    ``Document.extra``, 仅嵌套会让白名单得到空 dict (第七圈 F0 实证)。
    """
    label = KIND_LABELS.get(kind, kind)
    iso_day = day.isoformat()
    out: list[dict[str, Any]] = []
    for row in rows:
        code = str(row["code"])
        rank = int(row["rank"])
        name = str(row.get("name") or code)
        # observed_at = 来源观测时刻 (B-02 步骤 3): 榜单截面随时点变化且接口不返回截面时间,
        # 本方取数时刻即该名次的观测时刻; 经注册表 extra_fields 白名单落 extra_json。
        extra = {"doc_type": DOC_TYPE, "rank": rank, "observed_at": str(row.get("ts") or "")}
        out.append(
            {
                "url": f"hotrank://em/{kind}/{iso_day}/{code}",
                "title": f"{label}第 {rank} 名: {name}",
                "content": f"{code} {name} {iso_day} {label}第 {rank} 名 (采集 {row.get('ts') or ''})",
                "publish_date": iso_day,
                "published_at": str(row.get("ts") or ""),
                "symbols": [code],
                "author": VENDOR,
                "extra": extra,
                **{k: v for k, v in extra.items() if k != "doc_type"},
            }
        )
    return out


__all__ = [
    "DOC_TYPE",
    "DEFAULT_TOP_N",
    "KINDS",
    "KIND_LABELS",
    "MAX_TOP_N",
    "VENDOR",
    "HotRankFetchError",
    "fetch_hot_rank",
    "to_raws",
]
