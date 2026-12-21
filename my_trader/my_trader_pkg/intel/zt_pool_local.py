"""涨停池本地 1d 自算兜底 (2026-10-29 用户裁决).

外部涨停池 (东财 push2ex / akshare ``stock_zt_pool_em``) 不可用或返回空表时,
用本机已录制的 1d 行情按 ``board_series_common`` 的**唯一权威口径**自算涨停与
连板, 产出与 ``fetchers_phase2.fetch_zt_lhb`` 的 zt_pool 腿**同形状** raw dict,
使池序列链路不因外部源不可达而缺数据。

诚实边界 (不编造、不伪装):
- 纯本地: 只经官方 xtdata 读 1d 帧 (``fill_data=False``), 不联网、不读 DAT、
  不写库、不落盘; 涨停/连板/炸板判定全部复用 ``board_series_common``, 不另写
  同语义双实现。
- 不可得字段 (炸板次数/封板资金/首次封板时间/换手率/流通市值) 恒 None —— 本地
  1d 帧无这些列, 不填 0 也不猜。
- freshness: 逐码取末根 BoardRow, 必须归属目标日 (``biz_date == day``); 末根是
  更早日期 (停牌/缓存陈旧) 一律不计入, 不拿旧 bar 冒充当日涨停。
- 外部不可用原因写进 ``extra.provider="local_1d"`` 与 ``extra.external_error``,
  由调用方记 ``health["zt_pool"] = "fallback_local_1d: <cause>"`` 并可追溯。
"""

from __future__ import annotations

import datetime as _dt
import logging
from collections import Counter
from typing import Any

from my_trader_pkg.intel.board_series_common import build_board_series, load_names
from my_trader_pkg.intel.market_data_sync import feed_freshness

logger = logging.getLogger("intel.zt_pool_local")

#: 本地 1d 回看窗口 (自然日): 覆盖长假空档 + 连板回溯, 与 st/ms 扫描同量级.
LOCAL_LOOKBACK_DAYS = 30

#: 写进 extra 的外部失败原因截断长度.
EXTERNAL_ERROR_MAX = 200

#: 全 A 板块名 (与 universe / board_series 消费点同源写法).
SECTOR_ALL_A = "沪深A股"


def _sector_codes(xtdata: Any) -> list[str]:
    """SDK 全 A 名单 (全后缀码); 空名单视为本地源不可用, 交由调用方保持失败语义."""
    raw = xtdata.get_stock_list_in_sector(SECTOR_ALL_A) or []
    codes = [str(item) for item in raw if str(item).strip()]
    if not codes:
        raise ValueError(f"本地涨停池兜底: SDK {SECTOR_ALL_A} 名单为空")
    return codes


def _as_date(day: Any) -> _dt.date:
    """接受 date / datetime, 统一归一为交易日 (避免 datetime 直接 isoformat 带时间)."""
    if isinstance(day, _dt.datetime):
        return day.date()
    if isinstance(day, _dt.date):
        return day
    return _dt.date.fromisoformat(str(day))


def build_local_zt_pool(
    xtdata: Any,
    day: _dt.date,
    *,
    codes: list[str] | None = None,
    lookback_days: int = LOCAL_LOOKBACK_DAYS,
    external_error: str = "",
    read_evidence: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    """本机 1d 自算当日涨停池 → 与外部 zt_pool 同形状的 raw list.

    Args:
        xtdata: 官方 xtdata 句柄 (调用方注入, 测试可替身).
        day: 归属交易日; 调用方须已过「已完成交易日」闸.
        codes: 全后缀码清单; None 时取 ``get_stock_list_in_sector("沪深A股")``.
        lookback_days: 1d 回看自然日数 (连板回溯窗口).
        external_error: 外部源失败/空表原因, 原样(截断)写入 extra 便于追溯.
        read_evidence: 可选输出字典，记录读取状态、同日覆盖和是否足量.

    Returns:
        按 6 位裸码升序的 raw dict 列表; 无当日涨停则为空列表 (不伪造行).
    """
    biz_date = _as_date(day)
    stamp = biz_date.isoformat()
    if read_evidence is not None:
        # 名单读取也可能失败；不得留下上一次的完整结论。
        read_evidence.clear()
    universe = [str(code) for code in codes] if codes is not None else _sector_codes(xtdata)
    if not universe:
        if read_evidence is not None:
            read_evidence.update(
                status="not_requested",
                successful_calls=0,
                failed_calls=0,
                freshness=feed_freshness({}, biz_date.strftime("%Y%m%d"), expected_n=0),
                complete=False,
            )
        return []
    if read_evidence is None:
        rows_by_code, _last_bar_day = build_board_series(
            xtdata, universe, biz_date, lookback_days=lookback_days
        )
    else:
        rows_by_code, _last_bar_day = build_board_series(
            xtdata, universe, biz_date, lookback_days=lookback_days, read_evidence=read_evidence
        )
        # 与共享读取器的 rows_by_code 一致，按去后缀的裸码去重。
        requested = {str(sym).split(".")[0] for sym in universe}
        day_counts = Counter(
            rows[-1].biz_date.replace("-", "")
            for plain, rows in rows_by_code.items()
            if plain in requested and rows
        )
        freshness = feed_freshness(
            day_counts, biz_date.strftime("%Y%m%d"), expected_n=len(requested)
        )
        read_evidence.update(
            freshness=freshness,
            complete=read_evidence.get("status") == "read_succeeded" and freshness["ok"],
        )
    matched: list[tuple[str, Any]] = []
    for plain in sorted(rows_by_code):
        rows = rows_by_code[plain]
        if not rows:
            continue
        last = rows[-1]
        # freshness: 末根非目标日 (停牌/陈旧帧) 或当日未涨停 → 不计入.
        if last.biz_date != stamp or not last.is_limit_up:
            continue
        matched.append((plain, last))
    if not matched:
        return []
    symbol_by_plain = {str(sym).split(".")[0]: str(sym) for sym in universe}
    names = load_names(xtdata, [symbol_by_plain.get(plain, plain) for plain, _ in matched])
    cause = str(external_error or "").strip()[:EXTERNAL_ERROR_MAX]
    out: list[dict[str, Any]] = []
    for plain, last in matched:
        name = names.get(plain, "")
        extra: dict[str, Any] = {
            "doc_type": "zt_pool",
            # 本地 1d 帧无行业列: 空串与外部缺失同形, 不猜行业.
            "industry": "",
            "名称": name,
            "连板数": last.board_count,
            # 以下为外部涨停池才有、本地 1d 不可得的列: 恒 None, 不编造.
            "炸板次数": None,
            "封板资金": None,
            "首次封板时间": None,
            "换手率": None,
            "流通市值": None,
            "provider": "local_1d",
            "external_error": cause,
        }
        out.append(
            {
                "url": f"zt://{plain}/{stamp}",
                "title": f"涨停: {name} ({last.board_count}板)"[:80],
                "content": (
                    f"本地 1d 自算 (外部涨停池不可用: {cause[:80]}); "
                    f"收盘 {last.close}; 前收 {last.pre_close}; "
                    f"涨停幅 {last.limit_pct}; 连板 {last.board_count}"
                )[:800],
                "publish_date": stamp,
                "symbols": [plain],
                "author": "涨停池",
                "extra": extra,
                # 顶层摊平口径与 fetchers_phase2._top_extra 一致 (只去 doc_type,
                # 嵌套 extra 保留); 该摊平是形状约定, 不是涨停判定语义.
                **{key: value for key, value in extra.items() if key != "doc_type"},
            }
        )
    logger.info("本地涨停池自算: %s 命中 %d 只 (外部原因: %s)", stamp, len(out), cause[:80] or "无")
    return out


__all__ = ["EXTERNAL_ERROR_MAX", "LOCAL_LOOKBACK_DAYS", "SECTOR_ALL_A", "build_local_zt_pool"]
