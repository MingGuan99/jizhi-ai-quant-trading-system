"""龙虎榜备源 (AKShare 新浪每日详情) —— ``lhb`` 候选链第二源 (2026-11-29 用户裁决).

## 用户裁决与职责边界

- 2026-11-29 用户裁决: 龙虎榜 (D 榜) **改用 AKShare 备选数据源**作为候选链备源;
  **不接任何券商终端/交易通道取龙虎榜**(通道边界 2026-11-09 裁决不修订)。
- 主源 = ``intel.fetchers_phase2:fetch_zt_lhb`` 的 lhb 腿 (akshare ``stock_lhb_detail_em``);
  备源 = ``akshare.stock_lhb_detail_daily_sina`` (新浪龙虎榜每日详情, 独立供应商/独立端点)。
- **候选链语义**: 主源成功 → 备源一次都不调用; 主源空/异常 → 才调用本模块;
  两源皆空 → 不产出任何行 (下游 ``not_collected`` 语义不变, 不写 0、不伪造行)。
- **字段级诚实降级**: 备源缺的字段一律显式 ``None`` + ``degraded_fields`` 清单,
  **禁止**用 0 或主源历史值填充 (``upstream_parse_zero_guard``)。

## 字段口径 (探测证据见 ``D:/temp/lhb-2src/probe.md``, 2026-11-27 实测)

| 新浪列 | 落点 | 口径 |
| :-- | :-- | :-- |
| ``股票代码`` | ``symbols[0]`` / ``url`` | 6 位裸码 (akshare 已 ``zfill(6)``) |
| ``股票名称`` | ``extra.名称`` | 文本 |
| ``指标`` | ``extra.上榜原因`` | 上榜原因; 上游 6/12 张分表标题为空 ⇒ 32/77 行为 NaN, 按未披露处理 |
| ``对应值`` | ``extra.换手率`` | **仅当** ``指标`` 含「换手率」时才是换手率(百分比数值); 其余口径(涨跌幅/振幅)不冒充 |
| ``成交额`` | ``extra.市场总成交额`` | **万元 → 元** (×10000); 该列是**全市场成交额**口径 (与主源 ``市场总成交额`` 逐值吻合), **不是**龙虎榜席位成交额 |

备源**恒缺**字段 (逐行写 ``None`` 并入 ``degraded_fields``): ``龙虎榜净买额`` /
``流通市值`` / ``机构买入净额`` / ``买方机构数`` / ``卖方机构数`` / ``营业部席位``。

## 行身份与关联键

业务关联键与主源一致 = ``(biz_date, code, 上榜原因)``; 同日同码多条上榜原因各成一行
(2026-11-27 实测 65 码 / 77 行, 10 码多行)。``url`` 沿用主源 ``lhb://<code>/<day>/<digest>``
形状, digest = sha256(上榜原因); 上榜原因未披露时用 ``对应值+成交量`` 做技术区分,
避免同码两行 doc_id 碰撞 —— 业务键在原因缺失时只能退化为 ``(biz_date, code)``, 不冒充。

## 同日对拍 (只观察, 不切口径)

``compare_lhb_sources`` 为纯函数: 给出两源同日条数差与净买额差; 备源无净买额 ⇒
``netbuy_diff=None`` + 原因 (不写 0, 不拿别的字段冒充)。候选链批统计
``backup_batch_stats`` 直接复用该权威算差值 (不另写第二份)。**不参与候选链判定**,
不自动切换口径 —— 阈值与切换仍待用户裁决。
"""

from __future__ import annotations

import datetime as _dt
import hashlib
import logging
import math
from collections.abc import Callable
from typing import Any

logger = logging.getLogger("intel.fetchers_lhb_backup")

#: 备源标识 (写入每条备用行的 ``extra.source_used``, 供统计与读面区分口径)
BACKUP_SOURCE_ID = "lhb_backup"
#: health note 前缀: 「主源不可得但备源已供数」= 已采到(字段降级), **不是**失败腿。
#: ``run_batch`` 据此不把该 note 当失败; 无前缀的 note 仍按真失败计。
NOTE_PREFIX = "lhb_backup:"
#: 主源 lhb 行的 extra 契约键 (备源逐键给出: 有值给值, 缺则 None)
PRIMARY_FIELD_KEYS: tuple[str, ...] = (
    "上榜原因",
    "名称",
    "龙虎榜净买额",
    "换手率",
    "流通市值",
    "机构买入净额",
    "买方机构数",
    "卖方机构数",
    "营业部席位",
)
#: 备源**恒缺**的主源字段 (无一例外; 逐行 None + degraded_fields)
ALWAYS_DEGRADED: tuple[str, ...] = (
    "龙虎榜净买额",
    "流通市值",
    "机构买入净额",
    "买方机构数",
    "卖方机构数",
    "营业部席位",
)
#: 新浪 ``成交额`` 单位 = 万元; 主源 ``市场总成交额`` 单位 = 元
_WAN_TO_YUAN = 10000.0


def _text(value: Any) -> str:
    """任意值 → 去空白文本; None/NaN/``<NA>`` → 空串 (不落字面量 ``nan``)."""
    if value is None:
        return ""
    if isinstance(value, float) and not math.isfinite(value):
        return ""
    text = str(value).strip()
    return "" if text.lower() in {"nan", "none", "<na>"} else text


def _num_text(value: Any) -> str | None:
    """数值列 → 原值文本 (与主源 ``_num_or(..., None)`` 同口径); 缺测/非有限 → None."""
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        # 非数值不是「读失败」而是「该行无此读数」: 折叠为 NaN 后统一走下方 None 分支,
        # 不在 except 内直接 return None (code_debt_fail_open_returns 靶面)
        number = math.nan
    return str(value) if math.isfinite(number) else None


def _float_or_none(value: Any) -> float | None:
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        number = math.nan
    return number if math.isfinite(number) else None


def _clean_code(value: Any) -> str:
    """任意值 → 6 位裸码; 非法 → 空串 (与主源 ``fetchers_phase2._clean`` 同判据)."""
    text = _text(value).upper()
    if text.endswith(".0"):  # pandas 数值列偶发 float 形态
        text = text[:-2]
    for suffix in (".SH", ".SZ", ".BJ"):
        if text.endswith(suffix):
            text = text[: -len(suffix)]
            break
    return text if len(text) == 6 and text.isdigit() else ""


def build_backup_raws(
    frame: Any,
    day: _dt.date,
    *,
    cause: str,
) -> list[dict[str, Any]]:
    """新浪每日详情 DataFrame → 与主源 lhb raw 同形 (可被既有入库路径直接消费).

    ``cause`` = 主源不可得的原因, 原样写进每行 ``extra.backup_reason``
    (逐行可追溯「这行是备源、因何而来」)。无有效代码的行丢弃 (不猜)。
    """
    raws: list[dict[str, Any]] = []
    ds = day.strftime("%Y%m%d")
    reason_text = cause[:200]
    for _, row in frame.iterrows():
        code = _clean_code(row.get("股票代码"))
        if not code:
            continue
        name = _text(row.get("股票名称"))
        reason = _text(row.get("指标"))
        # 对应值只在「换手率」口径下是换手率; 涨跌幅/振幅口径不冒充
        turnover = _num_text(row.get("对应值")) if "换手率" in reason else None
        amount_wan = _float_or_none(row.get("成交额"))
        market_amount = None if amount_wan is None else str(round(amount_wan * _WAN_TO_YUAN, 2))
        degraded: list[str] = list(ALWAYS_DEGRADED)
        if not reason:
            degraded.append("上榜原因")
        if turnover is None:
            degraded.append("换手率")
        if market_amount is None:
            degraded.append("市场总成交额")
        extra: dict[str, Any] = {
            "doc_type": "lhb",
            "上榜原因": reason or None,
            "名称": name,
            "龙虎榜净买额": None,
            "换手率": turnover,
            "流通市值": None,
            "机构买入净额": None,
            "买方机构数": None,
            "卖方机构数": None,
            "营业部席位": None,
            # 备源可得的唯一量额字段: 全市场成交额 (元), 不是龙虎榜席位成交额
            "市场总成交额": market_amount,
            "source_used": BACKUP_SOURCE_ID,
            "backup_reason": reason_text,
            "degraded_fields": sorted(set(degraded)),
        }
        # 行身份: 业务键含上榜原因; 未披露时用对应值+成交量做技术区分 (防同码多行 doc_id 碰撞)
        identity = reason or f"未披露:{_text(row.get('对应值'))}:{_text(row.get('成交量'))}"
        digest = hashlib.sha256(identity.encode("utf-8")).hexdigest()[:8]
        content = f"上榜原因 {reason}"[:600] if reason else "上榜原因 未披露 (备源新浪分表无标题)"
        raw: dict[str, Any] = {
            "url": f"lhb://{code}/{ds}/{digest}",
            "title": f"龙虎榜: {name} {reason}".strip()[:80],
            "content": content,
            "publish_date": day.isoformat(),
            "symbols": [code],
            "author": "龙虎榜",
            "extra": extra,
        }
        # 与主源 _top_extra 同款: 注册表 extra_fields 需摊到 raw 顶层才被 raw_to_document 收进
        raw.update({k: v for k, v in extra.items() if k != "doc_type"})
        raws.append(raw)
    return raws


def _default_fetch(ds: str) -> Any:
    """生产取数: akshare 新浪每日详情 (延迟 import, 保持离线可测)."""
    import akshare as ak

    return ak.stock_lhb_detail_daily_sina(date=ds)


def fetch_lhb_backup_day(
    day: _dt.date,
    *,
    cause: str,
    fetch_fn: Callable[[str], Any] | None = None,
) -> tuple[list[dict[str, Any]], str]:
    """抓取单日备源; 返回 ``(raws, error_note)``, **不抛异常** (失败即空行 + 原因).

    ``fetch_fn`` 供离线测试注入 (注入时只调用一次, 不走注册表重试); 生产路径按
    ``SOURCES["lhb"]`` 的 retry 策略有界重试 (与主源同一策略, 不新造第二套)。
    """
    ds = day.strftime("%Y%m%d")
    try:
        if fetch_fn is not None:
            frame = fetch_fn(ds)
        else:
            from my_trader_pkg.intel.source_registry import SOURCES, retry_call

            def _call() -> Any:
                return _default_fetch(ds)

            frame = retry_call(SOURCES["lhb"], _call)
    except Exception as e:  # 备源任何失败都只能降级为「不可得」, 不得炸主链
        logger.warning("龙虎榜备源采集失败 (%s): %s: %s", ds, type(e).__name__, str(e)[:200])
        return [], f"备源 {type(e).__name__}: {str(e)[:200]}"
    try:
        raws = build_backup_raws(frame, day, cause=cause)
    except Exception as e:  # 结构坏 (非 DataFrame/列缺失) 同样诚实不可得
        logger.warning("龙虎榜备源解析失败 (%s): %s: %s", ds, type(e).__name__, str(e)[:200])
        return [], f"备源解析 {type(e).__name__}: {str(e)[:200]}"
    if not raws:
        return [], "备源空表或无可解析代码"
    logger.warning(
        "龙虎榜备源供数 %s: %d 行 (字段降级: %s)", ds, len(raws), "/".join(ALWAYS_DEGRADED)
    )
    return raws, ""


def _row_extra(row: dict[str, Any]) -> dict[str, Any]:
    extra = row.get("extra")
    return extra if isinstance(extra, dict) else row


def _netbuy_total(rows: list[dict[str, Any]]) -> tuple[float | None, int]:
    """净买额合计 (元) 与有效读数条数; 无有限读数 ⇒ (None, 0) —— 0 与缺测不可混."""
    total = 0.0
    count = 0
    for row in rows:
        if not isinstance(row, dict):
            continue
        value = _float_or_none(_row_extra(row).get("龙虎榜净买额"))
        if value is None:
            continue
        total += value
        count += 1
    return (total if count else None), count


def compare_lhb_sources(
    primary_rows: list[dict[str, Any]],
    backup_rows: list[dict[str, Any]],
) -> dict[str, Any]:
    """同日对拍 (**只观察, 不自动切换口径**): 条数差 + 净买额差.

    - ``row_count_diff`` = 备源行数 − 主源行数 (原始行数, 不做键去重);
    - ``netbuy_diff`` 仅在**两源都有有限净买额读数**时给出; 任一源无读数 ⇒ ``None`` +
      ``netbuy_diff_unavailable_reason`` (绝不用 0 或其它字段冒充)。
    """
    primary_n = len(primary_rows)
    backup_n = len(backup_rows)
    primary_total, primary_reads = _netbuy_total(primary_rows)
    backup_total, backup_reads = _netbuy_total(backup_rows)
    netbuy_diff: float | None = None
    netbuy_reason: str | None = None
    if primary_reads and backup_reads and primary_total is not None and backup_total is not None:
        netbuy_diff = round(backup_total - primary_total, 2)
    else:
        missing: list[str] = []
        if primary_reads == 0:
            missing.append("主源无有限净买额读数")
        if backup_reads == 0:
            missing.append("备源无龙虎榜净买额字段")
        netbuy_reason = "；".join(missing)
    return {
        "primary_rows": primary_n,
        "backup_rows": backup_n,
        "row_count_diff": backup_n - primary_n,
        "netbuy_primary": None if primary_total is None else round(primary_total, 2),
        "netbuy_backup": None if backup_total is None else round(backup_total, 2),
        "netbuy_primary_reads": primary_reads,
        "netbuy_backup_reads": backup_reads,
        "netbuy_diff": netbuy_diff,
        "netbuy_diff_unavailable_reason": netbuy_reason,
    }


def backup_batch_stats(raws: list[dict[str, Any]], day: _dt.date) -> dict[str, Any]:
    """批统计口径: 仅当本批**当日**行里含备源行时返回非空 dict (供 run_batch stats 落账).

    条数差与净买额差直接复用候选链对拍权威 :func:`compare_lhb_sources` —— 主源行与备源
    行同时出现在本批时给出真实两源差值; 只有备源行时主源侧读数为 0 行 ⇒ ``lhb_netbuy_diff``
    仍为 ``None`` + 原因 (不写 0)。键义: ``lhb_source_used`` / ``lhb_backup_rows`` /
    ``lhb_primary_rows`` / ``lhb_row_count_diff`` / ``lhb_netbuy_diff`` /
    ``lhb_netbuy_diff_reason`` / ``lhb_degraded_fields`` / ``lhb_backup_reason``。
    """
    ds = day.isoformat()
    day_lhb = [
        row
        for row in raws
        if (row.get("extra") or {}).get("doc_type") == "lhb" and row.get("publish_date") == ds
    ]
    backup_rows = [
        row for row in day_lhb if (row.get("extra") or {}).get("source_used") == BACKUP_SOURCE_ID
    ]
    if not backup_rows:
        return {}
    primary_rows = [
        row for row in day_lhb if (row.get("extra") or {}).get("source_used") != BACKUP_SOURCE_ID
    ]
    cross = compare_lhb_sources(primary_rows, backup_rows)
    degraded: set[str] = set()
    reasons: set[str] = set()
    for row in backup_rows:
        extra = row.get("extra") or {}
        degraded.update(str(field) for field in (extra.get("degraded_fields") or []))
        reason = _text(extra.get("backup_reason"))
        if reason:
            reasons.add(reason[:200])
    return {
        "lhb_source_used": BACKUP_SOURCE_ID,
        "lhb_backup_rows": cross["backup_rows"],
        "lhb_primary_rows": cross["primary_rows"],
        "lhb_row_count_diff": cross["row_count_diff"],
        "lhb_netbuy_diff": cross["netbuy_diff"],
        "lhb_netbuy_diff_reason": cross["netbuy_diff_unavailable_reason"] or "",
        "lhb_degraded_fields": sorted(degraded),
        "lhb_backup_reason": "; ".join(sorted(reasons))[:300],
    }


__all__ = [
    "ALWAYS_DEGRADED",
    "BACKUP_SOURCE_ID",
    "NOTE_PREFIX",
    "PRIMARY_FIELD_KEYS",
    "backup_batch_stats",
    "build_backup_raws",
    "compare_lhb_sources",
    "fetch_lhb_backup_day",
]
