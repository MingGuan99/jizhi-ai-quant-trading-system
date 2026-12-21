"""bc 扫描的周批校准 / 日历缓存读取（2026-12-04 调度域合集自 ``bc.scan_helpers`` 外迁）。

``bc_validate`` 周批刷新、``run_bc_scan`` 与研究重建消费的两份缓存：作顶成交额分档校准表
（PIT 闸 + 陈旧留痕）与披露日历（新鲜度闸）。只读缓存文件，不写库、不碰执行与资金；判定式
逐字搬迁，``bc.scan_helpers`` / ``bc.pools`` 同名再导出，既有导入面不变。
"""

from __future__ import annotations

import datetime as _dt
import json
import logging
from typing import Any

from my_trader_pkg.intel.bc import disclosure as bcdis

# 日志名沿用宿主 ``intel.bc.pools``：日志渠道不因拆分改道。
logger = logging.getLogger("intel.bc.pools")

#: 作顶成交额分档校准缓存（由 bc_validate 月度刷新；缺失 → 作顶闸不判定）
TOP_TURNOVER_CACHE = "bc_top_turnover.json"


def load_top_turnover_cache(cfg: Any) -> dict[str, Any] | None:
    """读作顶分档校准缓存（bc_validate 月度刷新）；缺失/损坏 → None（不编造阈值）。"""
    path = cfg.bc_dir / TOP_TURNOVER_CACHE
    if not path.is_file():
        return None
    payload: Any = None
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as e:
        # 损坏/不可读 → 不编造阈值; except 内不裸 return (棘轮 fail_open_returns 判定形态)
        logger.warning("作顶校准缓存读取失败 %s: %r", path, e)
        payload = None
    return payload if isinstance(payload, dict) else None


def top_turnover_table_pit_gated(cfg: Any, biz_date: _dt.date) -> tuple[dict[str, Any], str]:
    """读作顶分档校准表并过 PIT 闸 → ``(table, note)``；note 非空即调用方须留痕。

    三态（20261003 泳道审计 PS-04-F001，同型参照 = 席位名册 PIT 闸 S2-3）：
    - 表缺失 → 空表 + 「校准表缺失」note（作顶闸不判定，不编造阈值）；
    - ``as_of`` 晚于业务日（``--date`` 补算历史日读到当前滚动重算的校准表）→
      空表 + 「防前视弃用」note —— 阈值含业务日之后的信息，直接消费即前视；
    - 正常 → 表 + 空 note。
    """
    cache = load_top_turnover_cache(cfg)
    table = (cache or {}).get("table") or {}
    if not isinstance(table, dict) or not table:
        return {}, "作顶分档校准表缺失（bc_validate 未刷新）：作顶闸不判定"
    raw_as_of = (cache or {}).get("as_of")
    if not isinstance(raw_as_of, str):
        return {}, (
            f"作顶校准缓存 as_of={raw_as_of!r} 缺失或非法（需 YYYY-MM-DD）"
            "：本批不使用该校准表，作顶闸不判定"
        )
    try:
        cache_as_of = _dt.date.fromisoformat(raw_as_of)
    except ValueError:
        cache_as_of = None
    if cache_as_of is None or cache_as_of.isoformat() != raw_as_of:
        return {}, (
            f"作顶校准缓存 as_of={raw_as_of!r} 缺失或非法（需 YYYY-MM-DD）"
            "：本批不使用该校准表，作顶闸不判定"
        )
    if cache_as_of > biz_date:
        return {}, (
            f"作顶校准缓存 as_of={raw_as_of} 晚于业务日 {biz_date}"
            "（--date 补算历史日）：本批不使用该校准表（防前视），作顶闸不判定"
        )
    age = (biz_date - cache_as_of).days
    if age > CACHE_CONSUMER_STALE_DAYS:
        # 校准是 250 交易日滚动中位，旧表仍近似可用；弃表会让作顶退出闸整体失效，
        # 故沿用但必须显式留痕，不再静默消费（2026-11-25 bc 端到端保障）。
        return table, (
            f"作顶校准缓存陈旧 (as_of={raw_as_of} 距业务日 {age} 天 > "
            f"{CACHE_CONSUMER_STALE_DAYS} 天，bc_validate 周批未刷新)：作顶闸沿用旧校准判定（降级）"
        )
    return table, ""


#: 周批缓存（作顶校准 / 披露日历）的消费侧陈旧阈值 = 刷新侧周期 30 天
#: （``validate._CALIBRATION_REFRESH_DAYS``）+ 一个周批间隔 7 天；正常运转时周批必在
#: 此前刷新，超过即说明刷新链断了（测试以 30/37/38 天字面边界钉住，改阈值须同步刷新侧）。
CACHE_CONSUMER_STALE_DAYS = 37


def _cache_as_of(path: Any) -> _dt.date | None:
    """读周批缓存的 ``as_of``；缺失 / 损坏 / 非法格式 → None。"""
    day: _dt.date | None
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
        raw = payload.get("as_of") if isinstance(payload, dict) else None
        day = _dt.date.fromisoformat(raw) if isinstance(raw, str) else None
    except (OSError, json.JSONDecodeError, ValueError) as e:
        logger.warning("周批缓存 as_of 读取失败 %s: %r", path, e)
        day = None
    return day


def disclosure_calendar_gated(cfg: Any, biz_date: _dt.date) -> tuple[dict[str, list[str]], str]:
    """读披露日历并过新鲜度闸 → ``(calendar, note)``；note 非空即调用方须留痕。

    陈旧日历缺新发布的预约披露日，``in_sr_window`` 会把「未知」误判成「不在窗口」，
    故超阈值按缺失处理（送转窗口腿不可判、加分置 0），不静默消费。
    """
    # 同一份缓存字节同时取日历与 as_of（BC-N13），不再分两次读
    calendar, raw_as_of = bcdis.read_disclosure_snapshot(cfg)
    if not calendar:
        return {}, "披露日历缓存缺失（bc_validate 未刷新）：送转预期加分项按缺读数置 0"
    as_of: _dt.date | None = None
    if isinstance(raw_as_of, str):
        try:
            as_of = _dt.date.fromisoformat(raw_as_of)
        except ValueError:
            as_of = None
        if as_of is not None and as_of.isoformat() != raw_as_of:
            as_of = None
    if as_of is None:
        return {}, "披露日历缓存 as_of 缺失或非法：本批不使用，送转预期加分项按缺读数置 0"
    if as_of > biz_date:
        return {}, (
            f"披露日历缓存 as_of={raw_as_of} 晚于业务日 {biz_date}"
            "（--date 补算历史日）：本批不使用（防前视），送转预期加分项按缺读数置 0"
        )
    age = (biz_date - as_of).days
    if age > CACHE_CONSUMER_STALE_DAYS:
        return {}, (
            f"披露日历缓存陈旧 (as_of={as_of} 距业务日 {age} 天 > {CACHE_CONSUMER_STALE_DAYS} 天，"
            "bc_validate 周批未刷新)：本批不使用，送转预期加分项按缺读数置 0（降级）"
        )
    return calendar, ""


__all__ = [
    "CACHE_CONSUMER_STALE_DAYS",
    "TOP_TURNOVER_CACHE",
    "disclosure_calendar_gated",
    "load_top_turnover_cache",
    "top_turnover_table_pit_gated",
]
