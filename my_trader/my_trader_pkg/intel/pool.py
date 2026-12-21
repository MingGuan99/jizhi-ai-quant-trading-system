"""intel 池生命周期 — freshness 分池衰减 / 出池三条件 / 规模上限 (v11 §4.6)
+ 退出理由受控枚举与再入冷却 (股票池建设方案 SPEC 20260824 §8)."""

from __future__ import annotations

import datetime as _dt

from my_trader_pkg.intel.source_registry import business_day
from my_trader_pkg.intel.config import IntelConfig
from my_trader_pkg.intel.store import PoolEntry
from my_trader_pkg.intel.thermometer import mainline_online
from my_trader_pkg.common.tz_utils import cn_trading_day, CN_TZ

# 主线在线时趋势容量池冻结衰减 (v9 趋势还在逻辑就没过期).
# Phase 1 已接线 (裁-14 终裁 2026-09-06): 总开关 True + 每日读数动态判定
# (thermometer.mainline_online: 上半场一致/高潮=在线豁免; 分歧/瓦解/读数
# 缺失或过期 = fail-closed 离线衰减)。运维 kill-switch: 置 False 回到恒衰减。
MAINLINE_ONLINE = True

# 退出理由受控枚举 (SPEC §8.1 收口; 新增值走 schema 评审, 禁自由文本)
EXIT_REASONS = frozenset(
    {
        "freshness_exhausted",
        "falsify_downgrade",
        "gate0910_negative",
        "manual_veto",
        "pool_cap_overflow",
        "theme_share_cap",
        "risk_restricted",
        "blacklist",
        "suspended",
        "data_revoked",
        "evidence_stale",
        "tenure_exhausted",
    }
)


def cooldown_days(exit_reason: str, cfg: IntelConfig) -> int | None:
    """退出理由 → 再入冷却期 (交易日); None = 永久禁再入 (须人工/权威源解除)."""
    return {
        "freshness_exhausted": 0,
        "falsify_downgrade": cfg.cooldown_falsify,
        "gate0910_negative": cfg.cooldown_gate0910,
        "manual_veto": None,
        "risk_restricted": None,
        "blacklist": None,
        "pool_cap_overflow": 0,
        "theme_share_cap": 0,
        "suspended": 0,
        "data_revoked": 0,
        "evidence_stale": 0,
        "tenure_exhausted": 0,
    }.get(exit_reason, 0)


def _plus_trading_days(base: _dt.date, days: int) -> _dt.date:
    """base 之后第 N 个 A 股交易日 (含调休; 24h 审计 20260825 修复自然日语义).

    交易日判定走 market.trading_session.is_trading_day (exchange_calendars
    XSHG 权威源); 日历不可用时其降级恒 True → 退化为自然日推进
    (不短于旧实现, 绝不更长冷却之外的更弱口径)。
    """
    cur = base
    left = days
    while left > 0:
        cur += _dt.timedelta(days=1)
        try:
            from my_trader_pkg.market.trading_session import is_trading_day

            if is_trading_day(_dt.datetime(cur.year, cur.month, cur.day, tzinfo=CN_TZ)):
                left -= 1
        except Exception:
            left -= 1
    return cur


def as_date(s: str | None) -> _dt.date | None:
    """ISO 前缀 → date (静默容错助手的唯一权威形态; 解析失败返回 None 而非吞异常)."""
    if not s:
        return None
    try:
        return _dt.date.fromisoformat(str(s)[:10])
    except ValueError:
        return None


def _trading_days_between(start: _dt.date, end: _dt.date) -> int:
    """(start, end] 区间内的 A 股交易日数 (start 当日不计, end 当日计入).

    交易日判定走 market.trading_session.is_trading_day (与 _plus_trading_days
    同源); 日历不可用退化自然日 (不短于旧口径, 绝不更弱)。SPED 20260907
    证据窗口/硬寿命的计数基础。
    """
    if end <= start:
        return 0
    n = 0
    cur = start + _dt.timedelta(days=1)
    while cur <= end:
        try:
            from my_trader_pkg.market.trading_session import is_trading_day

            if is_trading_day(_dt.datetime(cur.year, cur.month, cur.day, tzinfo=CN_TZ)):
                n += 1
        except Exception:
            n += 1
        cur += _dt.timedelta(days=1)
    return n


def reenterable_at(exit_reason: str, exited_at_iso: str, cfg: IntelConfig) -> str | None:
    """exited_at (ISO 前缀 'YYYY-MM-DD') + 冷却期 → 可再入时刻 (ISO 日期).

    冷却期按**交易日**推进 (cooldown_days 注释口径; 周五出池 + 5 交易日 →
    下周五, 自然日语义只拦到下周三属系统性缩水)。冷却 0 日 → 返回 None
    (不落冷却记录); 永久禁 → 返回 '9999-12-31'.
    """
    days = cooldown_days(exit_reason, cfg)
    if days is None:
        return "9999-12-31"
    if days <= 0:
        return None
    try:
        base = _dt.date.fromisoformat(str(exited_at_iso)[:10])
    except ValueError:
        return None
    return _plus_trading_days(base, days).isoformat()


def decay(entries: list[PoolEntry], cfg: IntelConfig) -> list[tuple[PoolEntry, float]]:
    """对活跃池执行日衰减, 返回 (entry, 衰减后 freshness) 列表 (不落盘).

    趋势容量池在主线在线 (总开关 + 温度计上半场) 时豁免衰减 —— v9
    「趋势还在逻辑就没过期」; 离线/读数缺失 fail-closed 照常衰减。
    """
    online = MAINLINE_ONLINE and mainline_online(cfg.data_dir / "thermometer")
    out: list[tuple[PoolEntry, float]] = []
    for e in entries:
        factor = (
            cfg.freshness_decay_trend if e.pool_tag == "趋势容量" else cfg.freshness_decay_sentiment
        )
        if e.pool_tag == "趋势容量" and online:
            factor = 1.0
        out.append((e, round(e.freshness * factor, 4)))
    return out


def should_exit(
    entry: PoolEntry,
    freshness: float,
    cfg: IntelConfig,
    *,
    today: _dt.date | None = None,
) -> str | None:
    """出池判定, 返回原因或 None. 五条件 (SPEC 20260907 §5):

    衰减耗尽 → 证伪/人工否决 (上游写入) → 证据窗口 (A2) → 硬寿命 (A3).
    today=None 时退化取本地今日 (生产批恒传 biz_date, 回放/回补语义一致).
    """
    if freshness < cfg.freshness_exit:
        return "freshness_exhausted"
    if entry.exit_reason:
        return entry.exit_reason  # 证伪事件 / 人工否决由上游写入
    if today is None:
        today = business_day()
    trend = entry.pool_tag == "趋势容量"
    gap_limit = cfg.max_evidence_gap_trend if trend else cfg.max_evidence_gap_sentiment
    tenure_limit = cfg.max_tenure_trend if trend else cfg.max_tenure_sentiment
    # A2 证据新鲜度窗口: 距上次新证据超过 N 交易日 → evidence_stale
    last_ev = as_date(entry.last_renewed_at)
    if last_ev is not None and _trading_days_between(last_ev, today) > gap_limit:
        return "evidence_stale"
    # A3 硬寿命: 驻留超过 N 交易日 → tenure_exhausted (兜底每天全量更新)
    entered = as_date(entry.entered_at)
    if entered is not None and _trading_days_between(entered, today) > tenure_limit:
        return "tenure_exhausted"
    return None


def enforce_cap(
    entries: list[PoolEntry],
    cfg: IntelConfig,
) -> tuple[list[PoolEntry], list[PoolEntry]]:
    """规模纪律: 硬上限截断, 返回 (保留, 溢出).

    SPEC 20260907 A4: 排名键 composite × freshness —— 同分先挤谷底老票,
    新票在容量竞争中获得结构优势 (「每天全量更新」的规模层体现).
    """
    ranked = sorted(entries, key=lambda e: -e.composite * e.freshness)
    if len(ranked) <= cfg.pool_hard_cap:
        return ranked, []
    return ranked[: cfg.pool_hard_cap], ranked[cfg.pool_hard_cap :]


def renew(entry: PoolEntry, cfg: IntelConfig) -> None:
    """簇证据增长触发续期: freshness 回补上限 (SPEC 20260907 A1).

    重复宣导不能续满 1.0 —— 无增量证据时每天最多维持
    freshness_renew_ceiling (0.8), 衰减后 3 交易日必触窗口出池。
    """
    entry.freshness = max(entry.freshness, cfg.freshness_renew_ceiling)


__all__ = [
    "EXIT_REASONS",
    "MAINLINE_ONLINE",
    "cooldown_days",
    "decay",
    "enforce_cap",
    "reenterable_at",
    "renew",
    "should_exit",
]
